//! A worker: its driver and its tables, which the thread of the start or its own thread makes, and then its tasks or
//! its pool.

use core::num::NonZeroU32;
use core::time::Duration;
use std::io;

use rscrypto::ChaCha20Rng;

use super::placement::{CpuSet, Fallback, Placed, Selection};
use super::{Active, Mode, ReceiveBuffers, WorkerError, WorkerReport, sys};
use crate::blocking::Submitter;
use crate::buffer::LocalPool;
#[cfg(feature = "movable")]
use crate::buffer::Pool;
use crate::capacity::Budget;
use crate::channel::oneshot;
use crate::clock::NativeClock;
use crate::driver::plan::Tickets;
use crate::driver::{Config, Driver, WakeHandle};
use crate::memory::Space;
use crate::sync::Arc;
#[cfg(feature = "movable")]
use crate::task;
use crate::task::{Ended, Failure, Resting, RingOwner, Route};
use crate::timer::{self, Timers};

/// What a worker runs.
pub(super) enum Role {
    /// Its own tasks, and the factories that handles spawn on it.
    Local,
    /// The turns of `lane` of the movable pool.
    #[cfg(feature = "movable")]
    Movable(u32),
}

/// The label of the generator of each worker.
const LABEL: &[u8; 8] = b"worker\0\0";

/// The time slice of a worker. Linux can wake a thread on a busy CPU, where the one with the shorter slice runs
/// first. With the default slice, a worker waited there for up to 2.8 ms.
#[cfg(linux_kernel)]
const SLICE: Duration = Duration::from_micros(100);

/// What a worker needs to start.
pub(super) struct Start {
    pub(super) index: u32,
    pub(super) plan: Placed,
    pub(super) selection: Selection,
    pub(super) budget: Budget,
    pub(super) slots: u32,
    pub(super) driver: Config,
    pub(super) timers: (NonZeroU32, Duration),
    /// The clock of the timers and of the pool.
    pub(super) clock: NativeClock,
    /// The generator of the runtime, from which the worker derives its own.
    pub(super) generator: Arc<ChaCha20Rng>,
    /// The blocking service of the runtime, which the driver uses.
    pub(super) blocking: Option<Submitter>,
    /// The provided buffers of the driver.
    pub(super) receive_buffers: Option<ReceiveBuffers>,
    /// The tickets of the connections of the driver.
    pub(super) tickets: Option<Tickets>,
    /// The CPUs of the worker that another worker can also run on.
    pub(super) shared: CpuSet,
}

/// The report of a worker, the way of the handles to it, and the wake handle of its driver.
pub(super) type Report = (WorkerReport, Route, WakeHandle);

/// The report of a worker that its thread made, or the failure that stopped the start.
pub(super) type Ready = Result<Report, WorkerError>;

/// Gives `owner` its timers, which `clock` drives.
pub(super) fn use_timers(
    owner: &mut RingOwner,
    budget: &Budget,
    (capacity, resolution): (NonZeroU32, Duration),
    clock: NativeClock,
) -> Result<(), timer::Error> {
    let timers = Timers::new(capacity, resolution, clock.now(), budget)?;
    owner
        .use_timers(timers, clock)
        .expect("the timers are on the domain of their own clock");
    Ok(())
}

/// What the start gives the thread of a worker.
#[expect(
    clippy::large_enum_variant,
    reason = "a start moves one job for each worker, and a box would allocate"
)]
pub(super) enum Job {
    /// The worker, which the start made.
    Run(Worker),
    /// The plan of a worker, when the workers have CPUs. Its thread makes it on them, so its memory is local to their node.
    Make(Start, Role, Active, oneshot::Sender<Ready>),
}

/// The body of the thread of a worker, which waits for its job. A start that fails gives none.
pub(super) fn run(mut job: oneshot::Receiver<Job>) -> io::Result<Ended> {
    let worker = match job.recv_blocking() {
        Ok(Job::Run(worker)) => worker,
        Ok(Job::Make(start, role, active, ready)) => {
            let (worker, report) = match Worker::new(start, role, active, None) {
                Ok((worker, report)) => (Some(worker), Ok(report)),
                Err(error) => (None, Err(error)),
            };
            // The start reads each report.
            let _sent = ready.send(report);
            let Some(worker) = worker else {
                return Ok(Ended::default());
            };
            worker
        }
        Err(_) => return Ok(Ended::default()),
    };
    worker.run()
}

/// A worker before its thread runs it.
pub(super) struct Worker {
    owner: Resting,
    active: Active,
    #[cfg(any(feature = "movable", feature = "hook"))]
    index: u32,
    role: Role,
    /// The clock of the pool, and the generator of the runtime, from which the one of the steals comes.
    #[cfg(feature = "movable")]
    pool: (NativeClock, Arc<ChaCha20Rng>),
}

impl Worker {
    /// Makes the worker of `start` on this thread. The tables of its driver are in `space`, or in a space of its own.
    pub(super) fn new(
        start: Start,
        role: Role,
        active: Active,
        space: Option<&mut Space>,
    ) -> Result<(Self, Report), WorkerError> {
        #[cfg(any(feature = "movable", feature = "hook"))]
        let index = start.index;
        let budget = start.budget.clone();
        #[cfg(feature = "movable")]
        let pool = (start.clock, Arc::clone(&start.generator));
        let (owner, report, wake) = prepare(start, &role, &active, space)?;
        let report = (report, owner.route(&budget), wake);
        let worker = Self {
            owner: Resting::new(owner),
            active,
            #[cfg(any(feature = "movable", feature = "hook"))]
            index,
            role,
            #[cfg(feature = "movable")]
            pool,
        };
        Ok((worker, report))
    }

    /// Runs the worker on its thread. It gives the cleanup outcome: what its end did, or the failure of the
    /// teardown of its driver.
    fn run(self) -> io::Result<Ended> {
        hook!(set_worker(super::WorkerId(self.index)));
        #[cfg(linux_kernel)]
        sys::slice(SLICE);
        let (owner, lifecycle) = (self.owner.start(), self.active.lifecycle());
        #[cfg(feature = "movable")]
        let _none = task::use_pool(lifecycle.pool.clone());
        // The start sets the routes when each worker is ready. So the workers begin at the same time, after one wake.
        crate::sync::wait(&lifecycle.routes);
        // Wait after releasing all tasks and the driver, including on failure or unwind.
        let _exit = core::mem::DropGuard::new(&lifecycle, |state| {
            crate::sync::wait(&state.done);
        });
        let served = match self.role {
            Role::Local => {
                let root = owner.until_closed();
                owner.serve(self.active, root)
            }
            #[cfg(feature = "movable")]
            Role::Movable(lane) => {
                let pool = lifecycle.pool.as_ref().expect("a movable worker has a pool");
                let (clock, generator) = self.pool;
                let mut steal = (generator.child(LABEL, u64::from(self.index))).child(b"steal\0\0\0", 0);
                owner.serve(self.active, task::serve_pool(pool, lane, clock, || steal.next_u32()))
            }
        };
        served.map_err(|failure| match failure {
            Failure::Driver(error) => error,
            Failure::Start(error) => io::Error::other(error),
        })
    }
}

/// Applies the placement of the worker to this thread, if it has one, and makes its driver, its tables, and its
/// timers.
fn prepare(
    start: Start,
    role: &Role,
    active: &Active,
    space: Option<&mut Space>,
) -> Result<(RingOwner, WorkerReport, WakeHandle), WorkerError> {
    let Start {
        index,
        mut plan,
        selection,
        budget,
        slots,
        driver,
        timers,
        clock,
        generator,
        blocking,
        receive_buffers,
        tickets,
        shared,
    } = start;
    if let Some(target) = &plan.target {
        match sys::bind(target) {
            Ok(()) => plan.applied = sys::affinity().ok(),
            Err(error) if selection == Selection::Strict => return Err(WorkerError::Placement(error)),
            Err(error) => plan.fallback = Some(Fallback::Refused(error.raw_os_error().unwrap_or(0))),
        }
    }
    // The ring of a movable worker can be turned by a parked worker of the pool.
    #[cfg(all(linux_kernel, feature = "movable"))]
    let driver = match role {
        Role::Movable(_) => driver.issuers(crate::driver::Issuers::Any),
        Role::Local => driver,
    };
    let driver = match space {
        Some(space) => Driver::with_space(driver, space),
        None => Driver::charged(driver, &budget),
    };
    let mut driver = driver.map_err(WorkerError::Driver)?;
    driver.use_tickets(tickets).map_err(WorkerError::Driver)?;
    if let Some(submitter) = blocking {
        driver.use_blocking(submitter);
    }
    if let Some(buffers) = receive_buffers {
        match role {
            Role::Local => buffers.provide(&mut driver, &budget, LocalPool::new)?,
            // Another worker can turn this driver while a task of this worker drops a slot.
            #[cfg(feature = "movable")]
            Role::Movable(_) => ReceiveBuffers {
                streams: None,
                ..buffers
            }
            .provide(&mut driver, &budget, |budget, slots, slot| {
                Pool::new(budget, slots, slot).map(LocalPool::from)
            })?,
        }
    }
    let report = driver.report();
    let wake = driver.wake_handle();
    let mut owner = RingOwner::new(&budget, slots, driver).map_err(WorkerError::Owner)?;
    use_timers(&mut owner, &budget, timers, clock).map_err(WorkerError::Timers)?;
    owner.use_generator(&generator, LABEL, u64::from(index));
    #[cfg(feature = "movable")]
    if let (Role::Movable(lane), Some(pool)) = (role, &active.0.pool) {
        owner
            .attach(pool, *lane)
            .map_err(|error| WorkerError::Driver(crate::driver::Error::System(error)))?;
    }
    #[cfg(not(feature = "movable"))]
    let _ = active;
    let report = WorkerReport {
        mode: match role {
            Role::Local => Mode::Local,
            #[cfg(feature = "movable")]
            Role::Movable(_) => Mode::Movable,
        },
        placement: plan,
        shared,
        driver: report,
    };
    Ok((owner, report, wake))
}
