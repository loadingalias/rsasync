//! The steering of a listener group (`Handle::tcp_group`). Each pinned worker takes the connections
//! whose packets arrive on its CPU (`SO_INCOMING_CPU`), so one CPU does the network work and the
//! task of a connection.
//!
//! The kernel gives a steered connection to its worker also when that worker has too many. So the
//! group counts where its connections arrive, and it steers only while each worker gets its share.
//! Else the kernel spreads the connections by their addresses. The interrupts of the network can
//! move at any time, so the group never stops counting.

use alloc::boxed::Box;
use core::alloc::Layout;
use core::ffi::c_int;
use core::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, Ordering};

use rssocket::option;
use rssocket::sys::{SO_INCOMING_CPU, SOL_SOCKET};

use super::{Borrowed, Driver, Resource, Resources, TcpListener};
use crate::capacity::{Budget, Exhausted, Permit};
use crate::memory::items;
use crate::sync::{Arc, arc_size, try_arc};

/// The connections for each worker between two decisions.
const EPOCH: u32 = 32;
/// The connections for each worker after which a decision halves the counts, so that the next ones
/// follow a change.
const MEMORY: u32 = 32 * EPOCH;
/// No CPU: the worker of a listener is not pinned, or the listener does not steer.
const NO_CPU: c_int = -1;

/// Where the connections of a group arrive.
#[derive(Debug)]
pub(crate) struct Spread {
    /// The CPU of each worker, and the connections that arrived there.
    workers: Box<[(AtomicI32, AtomicU32)]>,
    all: AtomicU32,
    steers: AtomicBool,
    _charge: Permit,
}

impl Spread {
    /// The arrivals of a group of `workers` workers, which `budget` pays for. `None` says that the
    /// allocator refused.
    pub(crate) fn new(workers: u32, budget: &Budget) -> Result<Option<Arc<Self>>, Exhausted> {
        let list = Layout::array::<(AtomicI32, AtomicU32)>(workers as usize).map_or(usize::MAX, |list| list.size());
        let charge = budget.reserve(list.saturating_add(arc_size::<Self>()) as u64)?;
        let workers = items(workers, |_| (AtomicI32::new(NO_CPU), AtomicU32::new(0)));
        Ok(workers.ok().and_then(|workers| {
            try_arc(Self {
                workers,
                all: AtomicU32::new(0),
                steers: AtomicBool::new(false),
                _charge: charge,
            })
            .ok()
        }))
    }

    /// Counts a connection that arrived on `cpu`. Gives whether the listeners steer.
    fn count(&self, cpu: c_int) -> bool {
        let own = |(own, _): &&(AtomicI32, AtomicU32)| own.load(Ordering::Relaxed) == cpu;
        if let Some((_, arrived)) = self.workers.iter().find(own) {
            arrived.fetch_add(1, Ordering::Relaxed);
        }
        let all = self.all.fetch_add(1, Ordering::Relaxed) + 1;
        let workers = u32::try_from(self.workers.len()).unwrap_or(u32::MAX);
        if all.is_multiple_of(workers * EPOCH) {
            self.decide(all, workers);
        }
        self.steers.load(Ordering::Relaxed)
    }

    /// Steers when at least half of the connections arrive on the CPUs of the workers, and each of
    /// these CPUs gets as many as the others. The kernel spreads the connections that arrive on
    /// another CPU. The numbers of a fair spread differ by chance, and 4 standard deviations cover
    /// that.
    fn decide(&self, all: u32, workers: u32) {
        let arrived = || self.workers.iter().map(|(_, arrived)| arrived);
        let counts = || arrived().map(|arrived| f64::from(arrived.load(Ordering::Relaxed)));
        let share = f64::from(all) / f64::from(workers);
        let mean = counts().sum::<f64>() / f64::from(workers);
        let steers = 2.0 * mean >= share && counts().all(|count| (count - mean).powi(2) <= 16.0 * share);
        self.steers.store(steers, Ordering::Relaxed);
        if all >= workers * MEMORY {
            for count in arrived().chain([&self.all]) {
                count.fetch_sub(count.load(Ordering::Relaxed) / 2, Ordering::Relaxed);
            }
        }
    }
}

/// A listener of a group whose worker is pinned to `cpu`.
#[derive(Debug)]
pub(super) struct Steered {
    pub(super) listener: Resource,
    cpu: c_int,
    steers: bool,
    spread: Arc<Spread>,
}

impl Driver {
    /// Steers `listener` with the others of its group, whose connections `spread` counts. The
    /// thread of the driver runs `worker`, which is pinned to `cpu`.
    pub(crate) fn steer(&mut self, listener: &TcpListener, worker: u32, cpu: u32, spread: &Arc<Spread>) {
        let (Some((own, _)), Ok(cpu)) = (spread.workers.get(worker as usize), c_int::try_from(cpu)) else {
            return;
        };
        if self.resources.steered.try_reserve(1).is_ok() {
            own.store(cpu, Ordering::Relaxed);
            self.resources.steered.push(Steered {
                listener: listener.resource(),
                cpu,
                steers: false,
                spread: Arc::clone(spread),
            });
        }
    }
}

impl Resources {
    /// Counts `connection`, which `listener` accepted, and starts or stops the steering of a listener
    /// of a group. A kernel before Linux 6.2 with no backport takes the option with no effect.
    pub(super) fn arrived(&mut self, listener: Resource, connection: Borrowed<'_>) {
        let Some(at) = self.steered.iter().position(|steered| steered.listener == listener) else {
            return;
        };
        let steered = &self.steered[at];
        let steers =
            option::get(connection, SOL_SOCKET, SO_INCOMING_CPU).is_ok_and(|cpu: c_int| steered.spread.count(cpu));
        if steers != steered.steers
            && let Some(listener) = self.borrow(listener)
        {
            let cpu = if steers { steered.cpu } else { NO_CPU };
            drop(option::set(listener, SOL_SOCKET, SO_INCOMING_CPU, &cpu));
            self.steered[at].steers = steers;
        }
    }
}
