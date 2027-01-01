//! The runtime: local workers, each a thread that owns its tasks and its driver, movable workers,
//! which poll the tasks of one pool and steal them from each other
//! ([`spawn_movable`](crate::task::spawn_movable)), and [`Runtime::block_on`], which makes the
//! calling thread a local owner for the call.
//!
//! [`Builder::build`] validates the plan, places the workers, and starts them at the same time. The
//! calling thread makes the driver, the tables, and the timers of each worker while its thread starts.
//! With a placement that binds, the worker makes them on its bound thread, so their memory is local to
//! its node. No worker runs a task before each one is ready. A failure stops and joins each worker that
//! started, and the [`StartError`] gives the cause and the cleanup outcome of each one. No thread of a
//! failed start remains, and a failed start leaves nothing to reuse.
//!
//! ```no_run
//! use std::rc::Rc;
//!
//! use rsasync::runtime::{Placement, Runtime, Selection, WorkerId};
//! use rsasync::task::spawn_local;
//!
//! type Error = Box<dyn std::error::Error + Send + Sync>;
//!
//! let runtime = Runtime::builder()
//!     .local_workers(4)
//!     .placement(Placement::Dedicated, Selection::Permissive)
//!     .build()?;
//! let mut handle = runtime.handle()?;
//! let sum = runtime.block_on(async move {
//!     // The factory moves to worker 2, which makes the future there, so the future can hold an
//!     // `Rc` and spawn local tasks on that worker.
//!     let task = handle.spawn_on(WorkerId::new(2), || async {
//!         let shared = Rc::new(20);
//!         let local = spawn_local({
//!             let shared = Rc::clone(&shared);
//!             async move { *shared + 1 }
//!         })
//!         .map_err(|refused| refused.reason())?;
//!         Ok::<_, Error>(local.await? + *shared)
//!     })?;
//!     task.await?
//! })??;
//! assert_eq!(sum, 41);
//! # Ok::<(), Error>(())
//! ```
//!
//! # Placement
//!
//! [`Placement`] selects where each worker runs, and [`Startup::workers`] reports what each worker
//! asked for, what the plan resolved, and what its thread applied. The default, `Domain`, binds each
//! worker to the CPUs that share one last-level cache and leaves the core to the kernel. On a host
//! with one such domain, it binds nothing. `Dedicated` pins each worker to one CPU, for a host or
//! a CPU set that the process owns. [`Host::read`] gives the facts of the host, and
//! [`Host::shows_dedication`] says when they show such a set.
//!
//! # Random values
//!
//! The runtime has one generator, rscrypto's [`ChaCha20Rng`], from [`Builder::seed`],
//! [`Builder::generator`], or the operating system. Worker `i` takes the child `worker\0\0` with
//! index `i`, and call `n` of `block_on` takes the child `block_on` with index `n`. So one seed
//! gives each owner the same values again, and no two owners share a stream.
//! [`generator()`](crate::task::generator) gives a task a child of the generator of its owner,
//! which the task owns, so no task can read or replace the generator of its owner.

mod entropy;
// Windows has no reuse-port group: there one acceptor gives each connection to a worker
// (`local::TcpStream::detach` and `local::TcpStream::attach`).
#[cfg(unix)]
mod group;
mod placement;
mod sys;
mod topology;
mod worker;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::alloc::Layout;
use core::cell::Cell;
use core::fmt;
use core::future::Future;
use core::num::{NonZeroU32, NonZeroU64};
use core::pin::Pin;
use core::time::Duration;
use std::io;
use std::sync::OnceLock;

#[cfg(unix)]
pub use group::{Group, GroupError};
pub use placement::{CpuSet, Fallback, MAX_CPUS, Oversubscription, Placed, Placement, PlanError, Request, Selection};
pub use rscrypto::ChaCha20Rng;
pub use topology::{Host, Quota};

use crate::blocking::{self, Service, Submitter};
use crate::buffer::{LocalPool, PoolError};
use crate::capacity::{Budget, Exhausted};
use crate::channel;
use crate::clock::{self, NativeClock, Until};
#[cfg(all(feature = "movable", unix))]
use crate::driver::ReadyQueue;
use crate::driver::plan::Tickets;
use crate::driver::{self, Config, WakeHandle};
use crate::memory::{Space, room};
use crate::sync::atomic::{AtomicU32, Ordering};
use crate::sync::thread::{self, JoinHandle as Thread};
use crate::sync::{self, Arc, try_arc};
#[cfg(feature = "movable")]
use crate::task::Pool;
use crate::task::{self, Drain, Ended, JoinHandle, RingOwner, Route, SpawnRefused};
use crate::time::Suspend;
use crate::timer;
use topology::Limits;
use worker::Role;

/// The task slots of each owner that [`Builder::task_slots`] did not change: one for each resource of
/// its driver ([`Config::new`]).
pub const DEFAULT_TASK_SLOTS: u32 = 4096;
/// The bytes of the budget that [`Builder::budget`] did not change, on a system that does not give its
/// memory: 1 GiB. On Linux, that budget is half of the physical memory, or a quarter of the limit of
/// the control group of the process.
pub const DEFAULT_BUDGET: u64 = 1 << 30;
/// The timers of each owner that [`Builder::timers`] did not change: one for each of its task slots.
pub const DEFAULT_TIMERS: u32 = 4096;
/// The resolution of the timers that [`Builder::timers`] did not change: 1 ms.
pub const DEFAULT_TIMER_RESOLUTION: Duration = Duration::from_millis(1);
/// The handles that [`Builder::handles`] did not change.
pub const DEFAULT_HANDLES: u32 = 64;
/// The grace period that [`Builder::grace_period`] did not change: 5 s, inside the 10 s stop timeout
/// of `docker stop` and the 30 s default grace of Kubernetes.
pub const DEFAULT_GRACE: Duration = Duration::from_secs(5);
/// The provided buffers of each worker that [`Builder::receive_buffers`] did not change: 128 slots
/// of 4096 bytes, 512 KiB, which the budget charges.
pub const DEFAULT_RECEIVE_BUFFERS: ReceiveBuffers = ReceiveBuffers {
    slots: NonZeroU32::new(128).expect("the default is not zero"),
    streams: None,
    slot: match Layout::from_size_align(4096, 64) {
        Ok(slot) => slot,
        Err(_) => panic!("the default slot has a layout"),
    },
};
/// The most workers of one runtime: its local and its movable workers together.
pub const MAX_WORKERS: u32 = placement::MAX_CPUS;

/// The memory that this process can use, in bytes. On Linux, it is the smallest of the physical memory
/// and each `memory.max` and `memory.high` on the cgroup v2 path of the process, such as the limit of
/// its container. `None` if the system did not say, as on macOS and Windows.
///
/// Size a budget that you share with the runtime from it. Leave room for the memory that no budget
/// charges: the heap of the application, the buffers of the kernel and the touched stacks.
#[must_use]
pub fn memory_limit() -> Option<u64> {
    topology::limits(0).ok().and_then(memory)
}

/// The smaller of the memory of the machine and the limit of the group.
fn memory(limits: Limits) -> Option<u64> {
    limits.group.or(limits.machine)
}

/// The settings of a runtime, from [`Runtime::builder`].
pub struct Builder {
    local_workers: u32,
    movable_workers: u32,
    task_slots: u32,
    budget: Option<Budget>,
    connections: Option<NonZeroU32>,
    socket_memory: Option<NonZeroU64>,
    driver: Config,
    timers: (NonZeroU32, Duration),
    placement: Placement,
    selection: Selection,
    generator: Option<ChaCha20Rng>,
    handles: u32,
    blocking: Option<blocking::Config>,
    compute: Option<blocking::Config>,
    grace: Duration,
    receive_buffers: Option<ReceiveBuffers>,
    oversubscription: Oversubscription,
}

/// The provided buffers of each worker ([`Builder::receive_buffers`]): a pool of `slots` buffers
/// with the size and the alignment of `slot`. A receive into a selected buffer, such as
/// [`local::TcpStream::recv_selected`](crate::local::TcpStream::recv_selected), takes one when its
/// bytes come, so a receive that waits holds no buffer. When each one is in use, the budget of the
/// runtime pays for further ones, each until it drops ([`driver::Driver::provide`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReceiveBuffers {
    slots: NonZeroU32,
    slot: Layout,
    streams: Option<(NonZeroU32, Layout)>,
}

impl ReceiveBuffers {
    /// `slots` buffers of the size and the alignment of `slot`.
    #[must_use]
    pub const fn new(slots: NonZeroU32, slot: Layout) -> Self {
        Self {
            slots,
            slot,
            streams: None,
        }
    }

    /// Adds a charged pool for incremental receives on local io_uring stream sockets.
    /// The original pool still supplies whole slots for datagrams and pipes. Each stream receive
    /// uses one submission. Other backends and movable workers keep only the original pool.
    /// Check [`driver::Report::incremental_streams`] on each worker.
    #[must_use]
    pub const fn with_stream_regions(self, slots: NonZeroU32, slot: Layout) -> Self {
        Self {
            streams: Some((slots, slot)),
            ..self
        }
    }

    /// Charge both pools of `make` before registering either one.
    pub(crate) fn provide(
        self,
        driver: &mut driver::Driver,
        budget: &Budget,
        make: fn(&Budget, NonZeroU32, Layout) -> Result<LocalPool, PoolError>,
    ) -> Result<(), WorkerError> {
        let pool = |slots, slot| make(budget, slots, slot).map_err(WorkerError::Buffers);
        let whole = pool(self.slots, self.slot)?;
        let result = if let Some((slots, slot)) = self.streams
            && driver
                .report()
                .probed()
                .contains(driver::Feature::IncrementalBufferRings)
            && driver.control().is_none()
        {
            driver.provide_with_regions(whole, pool(slots, slot)?)
        } else {
            driver.provide(whole)
        };
        result.map_err(|error| WorkerError::Driver(driver::Error::System(error)))
    }
}

impl Builder {
    /// No local worker, no movable worker, [`DEFAULT_TASK_SLOTS`], the budget, the connections and the
    /// socket memory that fit this system, the driver of [`Config::new`], [`DEFAULT_TIMERS`] at
    /// [`DEFAULT_TIMER_RESOLUTION`], `Domain` placement that is permissive, a seed from the operating
    /// system, [`DEFAULT_HANDLES`], a blocking service of [`blocking::Config::new`], no compute
    /// service, [`DEFAULT_GRACE`], and [`DEFAULT_RECEIVE_BUFFERS`].
    fn new() -> Self {
        Self {
            local_workers: 0,
            movable_workers: 0,
            task_slots: DEFAULT_TASK_SLOTS,
            budget: None,
            connections: None,
            socket_memory: None,
            driver: Config::new(),
            timers: (
                NonZeroU32::new(DEFAULT_TIMERS).expect("the default is not zero"),
                DEFAULT_TIMER_RESOLUTION,
            ),
            placement: Placement::Domain,
            selection: Selection::Permissive,
            generator: None,
            handles: DEFAULT_HANDLES,
            blocking: Some(blocking::Config::new()),
            compute: None,
            grace: DEFAULT_GRACE,
            receive_buffers: Some(DEFAULT_RECEIVE_BUFFERS),
            oversubscription: Oversubscription::Refuse,
        }
    }

    /// The local workers: threads that each own their tasks and their driver. With the movable
    /// workers, at most [`MAX_WORKERS`].
    #[must_use]
    pub fn local_workers(self, workers: u32) -> Self {
        Self {
            local_workers: workers,
            ..self
        }
    }

    /// The movable workers: threads that poll the tasks of one movable pool, which an idle worker
    /// steals ([`spawn_movable`](crate::task::spawn_movable)). A build with no `movable` feature
    /// has none. They start after the local workers,
    /// so their [`WorkerId`]s follow those of the local workers. The local and the movable workers
    /// together are at most [`MAX_WORKERS`]. Two or more movable workers also start the monitor
    /// of the pool, one more thread ([`Startup::monitor`]).
    #[must_use]
    #[cfg(feature = "movable")]
    pub fn movable_workers(self, workers: u32) -> Self {
        Self {
            movable_workers: workers,
            ..self
        }
    }

    /// The task slots of each owner: each worker, and each call of [`Runtime::block_on`]. At least
    /// 1, and at most 2^16. The movable pool has this number of slots for each movable worker.
    #[must_use]
    pub fn task_slots(self, slots: u32) -> Self {
        Self {
            task_slots: slots,
            ..self
        }
    }

    /// Each owner charges its task tables, driver tables, timers and tasks to this budget.
    /// Workers reserve their driver tables at startup. [`Runtime::block_on`] reserves them at first I/O.
    /// If the budget refuses a table, the driver gives [`driver::Error::Budget`].
    ///
    /// A start refuses a budget and [socket memory](Builder::socket_memory) above the [`memory_limit`]
    /// together with [`PlanError::BudgetAboveMemory`].
    #[must_use]
    pub fn budget(self, budget: Budget) -> Self {
        Self {
            budget: Some(budget),
            ..self
        }
    }

    /// The most connections that the listeners accept at one time. A further accept waits until one closes, and an
    /// accept that waits for a client counts as a connection. The start gives the workers the resource slots,
    /// the task slots and the timers for this number, and raises the soft limit of the descriptors
    /// (`RLIMIT_NOFILE`). It refuses a number that the process cannot have, with
    /// [`PlanError::TooManyConnections`].
    ///
    /// The default is the number that three quarters of the [socket memory](Builder::socket_memory) hold while each
    /// one is full. Give more to a service whose connections are idle most of the time: an idle one takes 4 KiB. If
    /// more of them are full at one time than the memory holds, Linux can kill the process. Give fewer to leave more
    /// memory for large buffers.
    #[must_use]
    pub fn connections(self, connections: NonZeroU32) -> Self {
        Self {
            connections: Some(connections),
            ..self
        }
    }

    /// The memory of the connections in the system, which the budget does not hold. The default is a quarter of
    /// the memory limit of the control group, or less if the budget leaves less, and no bound with no such limit.
    ///
    /// A full connection takes 160 KiB. A connect with no memory gives [`Reason::Budget`](driver::Reason::Budget)
    /// on Linux. There, the buffers of a connection start small, and they grow while they limit it. The memory
    /// that the [accepted connections](Builder::connections) do not need pays for both.
    #[must_use]
    pub fn socket_memory(self, bytes: NonZeroU64) -> Self {
        Self {
            socket_memory: Some(bytes),
            ..self
        }
    }

    /// The limits and the requirements of the driver of each owner.
    #[must_use]
    pub fn driver(self, config: Config) -> Self {
        Self { driver: config, ..self }
    }

    /// The timers of each owner, at `resolution`, on the native clock that pauses while the system
    /// is suspended.
    #[must_use]
    pub fn timers(self, capacity: NonZeroU32, resolution: Duration) -> Self {
        Self {
            timers: (capacity, resolution),
            ..self
        }
    }

    /// Whether the local and the movable workers together can outnumber the CPUs that the process
    /// can use. [`Oversubscription::Refuse`], the default, refuses such a plan before a worker
    /// starts with [`PlanError::Oversubscribed`], so a sharing of CPUs is always your choice.
    #[must_use]
    pub fn oversubscription(self, oversubscription: Oversubscription) -> Self {
        Self {
            oversubscription,
            ..self
        }
    }

    /// Where the workers run. [`Selection::Strict`] refuses a plan that falls back, before a
    /// worker starts. [`Selection::Permissive`] runs each such worker unpinned, and the report
    /// gives the [`Fallback`].
    #[must_use]
    pub fn placement(self, placement: Placement, selection: Selection) -> Self {
        Self {
            placement,
            selection,
            ..self
        }
    }

    /// Seeds the generator of the runtime with `seed`, so a second runtime with the same seed gives
    /// each owner the same values. Use it to replay a run. Keep a production seed secret.
    #[must_use]
    pub fn seed(self, seed: [u8; ChaCha20Rng::SEED_SIZE]) -> Self {
        self.generator(ChaCha20Rng::from_seed(seed))
    }

    /// Uses `generator` as the generator of the runtime, from which each owner derives its own.
    #[must_use]
    pub fn generator(self, generator: ChaCha20Rng) -> Self {
        Self {
            generator: Some(generator),
            ..self
        }
    }

    /// The handles ([`Runtime::handle`]) that can exist at one time.
    #[must_use]
    pub fn handles(self, handles: u32) -> Self {
        Self { handles, ..self }
    }

    /// The blocking service of the runtime, which each driver of the runtime uses: the spawn of a
    /// child runs on it, and each file call that the backend has no operation for
    /// ([`Route::BlockingService`](driver::Route::BlockingService)), such as each file call on
    /// epoll. The budget charges it, and [`Handle::blocking`] gives its submitter for your own
    /// blocking jobs. Its threads start as [`blocking::Config::started`] says: by default, each one
    /// when a job finds no idle thread. `None` starts no service: those calls then refuse with
    /// [`Reason::Blocking`](driver::Reason::Blocking).
    #[must_use]
    pub fn blocking(self, config: impl Into<Option<blocking::Config>>) -> Self {
        Self {
            blocking: config.into(),
            ..self
        }
    }

    /// The provided buffers of each worker, which its receives into a selected buffer take. Each
    /// worker makes its pool at its start, and the budget charges it. `None` gives a worker no
    /// buffers: such a receive then refuses with [`Reason::Buffers`](driver::Reason::Buffers).
    #[must_use]
    pub fn receive_buffers(self, buffers: impl Into<Option<ReceiveBuffers>>) -> Self {
        Self {
            receive_buffers: buffers.into(),
            ..self
        }
    }

    /// The compute service of the runtime: bounded threads for CPU work that cannot yield, such as
    /// a hash of a large file or a compression, so that it never blocks a worker. Its threads run
    /// on the CPUs of the process with the workers, so the plan counts them as it counts the
    /// workers ([`Builder::oversubscription`]), and the report gives them
    /// ([`Startup::compute_threads`]). [`Handle::compute`] gives its submitter, and a full service
    /// gives the job back with its reason. The budget charges it. Its threads start as the blocking
    /// service's do. `None`, the default, starts no service.
    #[must_use]
    pub fn compute(self, config: impl Into<Option<blocking::Config>>) -> Self {
        Self {
            compute: config.into(),
            ..self
        }
    }

    /// The grace period of [`Runtime::shutdown`]: the time from the request until the end of the
    /// wait for the operations to end by themselves.
    #[must_use]
    pub fn grace_period(self, grace: Duration) -> Self {
        Self { grace, ..self }
    }

    /// Validates the plan, places the workers, and starts them at the same time. The runtime is
    /// ready after each worker has its driver, its tables, and its placement.
    ///
    /// The plan reads the CPU set of the process and the facts of the host that its placement uses,
    /// and the seed of the generator from the operating system, unless [`Builder::seed`] gives one.
    /// The start reads the limits of the system while it makes the workers, and no worker serves
    /// before the plan fits them.
    ///
    /// # Errors
    ///
    /// [`StartError`] with the [`Cause`] and the cleanup outcome of each worker that started.
    pub fn build(mut self) -> Result<Runtime, StartError> {
        let fail = |cause| StartError {
            cause,
            cleanup: Vec::new(),
        };
        if self.task_slots == 0 || self.task_slots > task::MAX_SLOTS {
            return Err(fail(Cause::Plan(PlanError::TaskSlots)));
        }
        let workers = self.local_workers.saturating_add(self.movable_workers);
        if workers > MAX_WORKERS {
            return Err(fail(Cause::Plan(PlanError::TooManyWorkers)));
        }
        if let Some(connections) = self.connections {
            // The connections of a service can all be in one mode, and its workers do not get the same number.
            let serving = match (self.local_workers, self.movable_workers) {
                (0, workers) | (workers, 0) => workers.max(1),
                (local, movable) => local.min(movable),
            };
            let slots = (4 * u64::from(connections.get())).div_ceil(3 * u64::from(serving));
            self.driver = self.driver.raise_resources(u32::try_from(slots).unwrap_or(u32::MAX));
            let slots = self.driver.resource_slots();
            self.task_slots = self.task_slots.max(slots.min(task::MAX_SLOTS));
            self.timers.0 = self.timers.0.max(NonZeroU32::new(slots).unwrap_or(NonZeroU32::MIN));
        }
        // The budget and the tickets get the limits of this system from `limit`, before a worker serves.
        let budget = match &self.budget {
            Some(budget) => budget.clone(),
            None => Budget::try_new(NonZeroU64::MAX).map_err(|_| fail(Cause::Allocation))?,
        };
        // The clock of the timers, of the pool, and of the grace period of the shutdown.
        let clock = NativeClock::new(Suspend::Pauses).map_err(|error| fail(Cause::Clock(error)))?;
        // The drain limit of a stream that closes with a pending zero-copy release is the grace
        // period, on the same clock, so the runtime adds no setting.
        #[cfg(linux_kernel)]
        let mut drivers = self.driver.drain_limit(self.grace, Suspend::Pauses);
        #[cfg(not(linux_kernel))]
        let drivers = self.driver;
        // The tickets depend on the limits of this system, and a replay runs on each one.
        let tickets = (!sync::replaying())
            .then(Tickets::new)
            .transpose()
            .map_err(|_| fail(Cause::Allocation))?;
        // One kernel thread polls for the drivers of all workers.
        #[cfg(linux_kernel)]
        let poll_thread = drivers.start_poll_thread().map_err(|error| {
            fail(Cause::Worker {
                index: 0,
                error: WorkerError::Driver(error),
            })
        })?;
        let polled: Option<u32> = cfg_select! {
            linux_kernel => poll_thread
                .as_ref()
                .and_then(|_| drivers.poll_thread())
                .map(|thread| thread.cpu),
            _ => None,
        };
        let placement = if workers == 0 {
            &Placement::Unpinned
        } else {
            &self.placement
        };
        let mut host = topology::discover(Some(placement)).map_err(|_| fail(Cause::Allocation))?;
        // The compute threads run their jobs on the CPUs of the workers.
        let compute_threads = self.compute.map_or(0, blocking::Config::thread_count);
        let threads = workers
            .saturating_add(compute_threads)
            .saturating_add(u32::from(polled.is_some()));
        let fits = |host: &Host| placement::check(threads, host, self.oversubscription).map_err(Cause::Plan);
        fits(&host).map_err(fail)?;
        // The plan binds no worker to the CPU that polls.
        let allowed = host.allowed.clone();
        if let (Some(allowed), Some(cpu)) = (&mut host.allowed, polled) {
            allowed.remove(cpu);
        }
        let plans = placement::resolve(placement, self.selection, workers, &host).map_err(fail)?;
        host.allowed = allowed;
        let shared = placement::shared(&plans, &host, compute_threads, polled).map_err(|_| fail(Cause::Allocation))?;
        // The thread of the first worker reads the limits of this system while this one makes the workers: that
        // takes it 40 to 80 µs.
        let limits = try_arc(OnceLock::new()).map_err(|_| fail(Cause::Allocation))?;
        let limit = |host: &mut Host| {
            let limits = limits
                .get_or_init(|| topology::limits(threads))
                .map_err(|_| Cause::Allocation)?;
            if self.budget.is_none() {
                let half = limits.machine.map_or(DEFAULT_BUDGET, |machine| machine / 2);
                let bound = NonZeroU64::new(limits.group.map_or(half, |limit| limit / 4));
                budget.lower(bound.unwrap_or(NonZeroU64::MIN)).map_err(Cause::Budget)?;
            }
            let bound = budget.bound();
            let sockets = self.socket_memory.map(NonZeroU64::get);
            let sockets = sockets.or_else(|| limits.group.map(|limit| limit.saturating_sub(bound).min(limit / 4)));
            if let Some(memory) = memory(limits)
                && bound.saturating_add(sockets.unwrap_or(0)) > memory
            {
                return Err(Cause::Plan(PlanError::BudgetAboveMemory {
                    budget: bound,
                    sockets: sockets.unwrap_or(0),
                    memory,
                }));
            }
            host.quota = limits.quota;
            fits(host)?;
            let most = tickets.as_ref().map_or(u64::MAX, |tickets| {
                tickets.limit(&drivers, workers, self.connections, sockets)
            });
            match self.connections.map(NonZeroU32::get) {
                Some(connections) if u64::from(connections) > most => {
                    Err(Cause::Plan(PlanError::TooManyConnections { connections, most }))
                }
                _ => Ok(most),
            }
        };
        // A driver can also refuse the slots of too many connections, so this check comes before it.
        let known = (self.connections.map(|_| limit(&mut host)).transpose()).map_err(fail)?;
        let generator = match self.generator {
            Some(generator) => generator,
            None => entropy::generator().map_err(|error| fail(Cause::Seed(error)))?,
        };
        let generator = try_arc(generator).map_err(|_| fail(Cause::Allocation))?;
        let mut started =
            Started::new(plans.len(), self.local_workers as usize).map_err(|_| fail(Cause::Allocation))?;
        let service = self
            .blocking
            .map(|config| Service::new(&budget, config))
            .transpose()
            .map_err(|error| fail(Cause::Blocking(error)))?;
        let submitter = service.as_ref().map(Service::submitter);
        let compute = match self
            .compute
            .map(|config| Service::named(&budget, config, "rsasync-compute"))
        {
            Some(Err(error)) => {
                if let Some(service) = service {
                    let _teardown = service.teardown();
                }
                return Err(fail(Cause::Compute(error)));
            }
            started => started.transpose().ok().flatten(),
        };
        // The pool, with the cache domain of each movable worker for the order of its steals.
        #[cfg(feature = "movable")]
        let pool = match self.movable_workers {
            0 => None,
            movable => {
                let mut domains = room(movable as usize).map_err(|_| fail(Cause::Allocation))?;
                domains.extend(plans[self.local_workers as usize..].iter().map(|plan| {
                    let cpu = plan.target.as_ref().and_then(|cpus| cpus.iter().next());
                    cpu.and_then(|cpu| host.domain.get(cpu as usize).copied().flatten())
                }));
                let slots = self.task_slots.saturating_mul(movable);
                let pool = Pool::new(&budget, slots, &domains).map_err(|error| fail(Cause::Pool(error)))?;
                // The queue watches sockets of the kernel, and a replay has none.
                #[cfg(unix)]
                let pool = if sync::replaying() {
                    pool
                } else {
                    let sockets = ReadyQueue::sockets(&drivers, movable);
                    let charge = budget
                        .reserve(ReadyQueue::size(sockets))
                        .map_err(|exhausted| fail(Cause::Pool(task::Error::Budget(exhausted))))?;
                    let queue = ReadyQueue::new(sockets, movable, charge).map_err(|error| {
                        fail(Cause::Worker {
                            index: self.local_workers,
                            error: WorkerError::Driver(driver::Error::System(error)),
                        })
                    })?;
                    pool.with_ready(queue).map_err(|_| fail(Cause::Allocation))?
                };
                Some(try_arc(pool).map_err(|_| fail(Cause::Allocation))?)
            }
        };
        let lifecycle = try_arc(Lifecycle::new(
            self.handles,
            #[cfg(feature = "movable")]
            pool,
        ))
        .map_err(|_| fail(Cause::Allocation))?;
        // The monitor of a pool with two or more workers. It starts before them, so each worker
        // that comes back from its park can wake it.
        #[cfg(feature = "movable")]
        let monitor = match &lifecycle.pool {
            Some(pool) if pool.lanes() > 1 => Some(Monitor::start(pool).map_err(fail)?),
            _ => None,
        };
        // This thread makes the workers, with their tables in one space. When one has CPUs, each thread makes its own
        // worker, so the reports stay in the order of the indexes.
        let mut space = (workers > 0 && plans.iter().all(|plan| plan.target.is_none()))
            .then(|| Space::charged(&budget))
            .transpose()
            .map_err(|_| fail(Cause::Allocation))?;
        let refused = (0..).zip(plans).zip(shared).try_for_each(|((index, plan), shared)| {
            let start = worker::Start {
                index,
                plan,
                selection: self.selection,
                budget: budget.clone(),
                slots: self.task_slots,
                driver: drivers,
                timers: self.timers,
                clock,
                generator: Arc::clone(&generator),
                blocking: submitter.clone(),
                receive_buffers: self.receive_buffers,
                tickets: tickets.clone(),
                shared,
            };
            let reader = (index == 0 && space.is_some()).then(|| Arc::clone(&limits));
            started.spawn(start, self.local_workers, &lifecycle, space.as_mut(), move || {
                reader.map(|limits| limits.get_or_init(|| topology::limits(threads)).is_ok());
            })
        });
        // The worker that the system did not start comes after each one that it started.
        let most =
            (started.wait(self.local_workers).and(refused)).and_then(|()| known.map_or_else(|| limit(&mut host), Ok));
        if most.is_err() {
            lifecycle.close(Drain::Now);
        }
        // Each worker waits for the routes before it serves.
        assert!(lifecycle.routes.set(started.routes.into_boxed_slice()).is_ok());
        let most = match most {
            Ok(most) => most,
            Err(cause) => {
                stop(lifecycle.routes());
                started
                    .cleanup
                    .extend((0..).zip(started.threads).map(|(index, thread)| join(index, thread)));
                // No thread of the start remains, also no thread of a service. The return drops the
                // monitor, which joins its thread.
                for service in [compute, service].into_iter().flatten() {
                    let _teardown = service.teardown();
                }
                return Err(StartError {
                    cause,
                    cleanup: started.cleanup,
                });
            }
        };
        let mut workers = started.workers;
        let threads = started.threads.into_iter().zip(started.wakes);
        workers.extend(threads.map(|(thread, wake)| Worker { thread, wake, mark: 0 }));
        hook!(emit(crate::hook::Event::Started));
        Ok(Runtime {
            workers: workers.into_boxed_slice(),
            lifecycle,
            blocking: service,
            compute,
            grace: self.grace,
            clock,
            budget,
            slots: self.task_slots,
            driver: drivers,
            receive_buffers: self.receive_buffers,
            timers: self.timers,
            generator,
            calls: Cell::new(0),
            resting: Cell::new(None),
            report: Startup {
                workers: started.reports.into_boxed_slice(),
                connections: most,
                compute_threads,
                #[cfg(linux_kernel)]
                polled,
                #[cfg(feature = "movable")]
                monitor: monitor.is_some(),
                #[cfg(not(feature = "movable"))]
                monitor: false,
            },
            #[cfg(feature = "movable")]
            monitor,
            #[cfg(linux_kernel)]
            _poll_thread: poll_thread,
            tickets,
        })
    }
}

impl fmt::Debug for Builder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The generator is secret.
        f.debug_struct("Builder")
            .field("local_workers", &self.local_workers)
            .field("movable_workers", &self.movable_workers)
            .field("task_slots", &self.task_slots)
            .field("budget", &self.budget)
            .field("connections", &self.connections)
            .field("socket_memory", &self.socket_memory)
            .field("driver", &self.driver)
            .field("timers", &self.timers)
            .field("placement", &self.placement)
            .field("selection", &self.selection)
            .field("handles", &self.handles)
            .field("blocking", &self.blocking)
            .field("grace", &self.grace)
            .finish_non_exhaustive()
    }
}

/// One admission gate and one drain deadline. Count workers so task polls and
/// completions need no shared counter.
pub(crate) struct Lifecycle {
    routes: OnceLock<Box<[Route]>>,
    handles: AtomicU32,
    #[cfg(feature = "movable")]
    pool: Option<Arc<Pool>>,
    pub(crate) drain: OnceLock<Drain>,
    active: AtomicU32,
    pub(crate) done: OnceLock<()>,
}

impl Lifecycle {
    fn new(handles: u32, #[cfg(feature = "movable")] pool: Option<Arc<Pool>>) -> Self {
        Self {
            routes: OnceLock::new(),
            handles: AtomicU32::new(handles),
            #[cfg(feature = "movable")]
            pool,
            drain: OnceLock::new(),
            // Startup holds one place until close, even if every ready worker fails.
            active: AtomicU32::new(1),
            done: OnceLock::new(),
        }
    }

    fn routes(&self) -> &[Route] {
        self.routes
            .get()
            .expect("startup publishes all routes before the first handle")
    }

    fn close(&self, drain: Drain) {
        self.drain.set(drain).expect("the runtime closes once");
        #[cfg(feature = "movable")]
        if let Some(pool) = &self.pool {
            pool.close();
        }
        self.leave();
    }

    /// In mixed mode the pool's closed bit stops both modes. Check the deadline first
    /// so a pool failure alone leaves local workers open.
    pub(crate) fn closed(&self) -> bool {
        let closing = self.drain.get().is_some();
        #[cfg(feature = "movable")]
        if let Some(pool) = &self.pool {
            return closing && pool.closed();
        }
        closing
    }

    fn leave(&self) {
        // Each release publishes the end of one owner's tasks to the last owner.
        if self.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.done.set(()).expect("only the last owner signals");
        }
    }
}

/// The place of a worker in the count. The start takes it before the thread of the worker starts. The worker releases it
/// after the owner drops its tasks, also on failure and unwind.
pub(crate) struct Active(Arc<Lifecycle>);

impl Active {
    fn new(lifecycle: &Arc<Lifecycle>) -> Self {
        // The thread of the start also closes the runtime. MAX_WORKERS bounds the count.
        lifecycle.active.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(lifecycle))
    }

    pub(crate) fn lifecycle(&self) -> Arc<Lifecycle> {
        Arc::clone(&self.0)
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        self.0.leave();
    }
}

/// The shutdown thread uses the driver's wake handle both to end its wait and to read
/// the count of bytes that dropped sends transferred since shutdown started.
struct Worker {
    thread: Thread<io::Result<Ended>>,
    wake: WakeHandle,
    mark: u64,
}

/// The workers of a start, by index. Startup reserves each table before it creates any thread.
struct Started {
    threads: Vec<Thread<io::Result<Ended>>>,
    /// The ways of the reports of the workers that their own threads make.
    ready: Vec<(u32, channel::oneshot::Receiver<worker::Ready>)>,
    wakes: Vec<WakeHandle>,
    workers: Vec<Worker>,
    routes: Vec<Route>,
    reports: Vec<WorkerReport>,
    cleanup: Vec<Cleanup>,
}

impl Started {
    fn new(workers: usize, locals: usize) -> Result<Self, core::alloc::AllocError> {
        Ok(Self {
            threads: room(workers)?,
            ready: room(workers)?,
            wakes: room(workers)?,
            workers: room(workers)?,
            routes: room(locals)?,
            reports: room(workers)?,
            cleanup: room(workers)?,
        })
    }

    /// Starts the thread of the worker of `start`, and gives it the worker, which this thread makes with its tables in
    /// `space` while the new one starts: that takes 40 to 100 µs, and a worker takes 20 to 30 µs. With no `space`, the new
    /// thread makes its worker. It calls `first` before it takes its job.
    fn spawn(
        &mut self,
        start: worker::Start,
        locals: u32,
        lifecycle: &Arc<Lifecycle>,
        space: Option<&mut Space>,
        first: impl FnOnce() + Send + 'static,
    ) -> Result<(), Cause> {
        let index = start.index;
        let failed = |error| Cause::Worker { index, error };
        let (role, name) = match index.checked_sub(locals) {
            #[cfg(feature = "movable")]
            Some(lane) => (Role::Movable(lane), alloc::format!("rsasync-movable-{lane}")),
            _ => (Role::Local, alloc::format!("rsasync-local-{index}")),
        };
        let (seat, job) =
            channel::oneshot::channel(&start.budget).map_err(|refused| failed(WorkerError::Channel(refused)))?;
        let builder = thread::Builder::new().name(name);
        let body = move || {
            first();
            worker::run(job)
        };
        let thread = sync::spawn(builder, body).map_err(|error| failed(WorkerError::Thread(error)))?;
        self.threads.push(thread);
        let active = Active::new(lifecycle);
        let job = if space.is_some() {
            let (worker, report) = worker::Worker::new(start, role, active, space).map_err(failed)?;
            self.keep(index < locals, report);
            worker::Job::Run(worker)
        } else {
            let (ready, report) =
                channel::oneshot::channel(&start.budget).map_err(|refused| failed(WorkerError::Channel(refused)))?;
            self.ready.push((index, report));
            worker::Job::Make(start, role, active, ready)
        };
        let _sent = seat.send(job);
        Ok(())
    }

    fn keep(&mut self, local: bool, (report, route, wake): worker::Report) {
        self.wakes.push(wake);
        self.reports.push(report);
        if local {
            self.routes.push(route);
        }
    }

    /// Waits for each worker that its own thread makes. Gives the first failure by index.
    fn wait(&mut self, locals: u32) -> Result<(), Cause> {
        let mut result = Ok(());
        for (index, mut report) in core::mem::take(&mut self.ready) {
            // A thread that ends with no report panicked.
            match report.recv_blocking().unwrap_or(Err(WorkerError::Ended)) {
                Ok(report) => self.keep(index < locals, report),
                Err(error) => result = result.and(Err(Cause::Worker { index, error })),
            }
        }
        result
    }
}

/// Closes each local worker to other threads, which ends its root.
fn stop(routes: &[Route]) {
    for route in routes {
        route.close();
    }
}

/// Joins the thread of worker `index`, and gives its cleanup outcome.
fn join(index: u32, thread: Thread<io::Result<Ended>>) -> Cleanup {
    let (outcome, _ended) = finish(thread);
    Cleanup {
        worker: WorkerId(index),
        outcome,
    }
}

/// Joins `thread`, and gives its outcome and what its end did.
fn finish(thread: Thread<io::Result<Ended>>) -> (Outcome, Ended) {
    match sync::join(thread) {
        Ok(Ok(ended)) => (Outcome::Joined, ended),
        Ok(Err(error)) => (Outcome::Failed(error), Ended::default()),
        Err(_payload) => (Outcome::Panicked, Ended::default()),
    }
}

/// A runtime with local workers, movable workers and [`Runtime::block_on`].
///
/// [`Runtime::shutdown`] stops it with a report. Drop uses zero grace and gives no
/// report. Both wait for every task and the terminal event of each operation.
pub struct Runtime {
    workers: Box<[Worker]>,
    lifecycle: Arc<Lifecycle>,
    budget: Budget,
    slots: u32,
    driver: Config,
    /// The provided buffers of the driver of each call of `block_on`.
    receive_buffers: Option<ReceiveBuffers>,
    /// The tickets of the connections of each driver.
    tickets: Option<Tickets>,
    timers: (NonZeroU32, Duration),
    generator: Arc<ChaCha20Rng>,
    /// The calls of `block_on` so far: the index of the generator of the next call.
    calls: Cell<u64>,
    /// The owner of the last call of `block_on`, for the next one.
    resting: Cell<Option<task::Resting>>,
    report: Startup,
    /// The blocking service of each driver of the runtime ([`Builder::blocking`]).
    blocking: Option<Service>,
    /// The compute service of the runtime ([`Builder::compute`]).
    compute: Option<Service>,
    /// The grace period of [`Runtime::shutdown`].
    grace: Duration,
    /// The clock of the timers and of the grace period.
    clock: NativeClock,
    /// The monitor of the movable pool, which the drop joins after the workers.
    #[cfg(feature = "movable")]
    monitor: Option<Monitor>,
    /// The ring that `driver` names for its kernel thread.
    #[cfg(linux_kernel)]
    _poll_thread: Option<std::os::fd::OwnedFd>,
}

/// The monitor thread of the movable pool ([`Pool::monitor`]). Its drop closes the pool, which ends
/// the monitor, and joins its thread, so a failed start and a runtime that ended leave no thread.
#[cfg(feature = "movable")]
struct Monitor {
    pool: Arc<Pool>,
    /// The thread, until the drop joins it.
    thread: Option<Thread<()>>,
}

#[cfg(feature = "movable")]
impl Monitor {
    /// Starts the monitor of `pool`, and gives the pool its thread.
    fn start(pool: &Arc<Pool>) -> Result<Self, Cause> {
        let own = Arc::clone(pool);
        let builder = thread::Builder::new().name("rsasync-monitor".into());
        let thread = sync::spawn(builder, move || own.monitor()).map_err(Cause::Monitor)?;
        let handle = try_arc(thread.thread().clone());
        let monitor = Self {
            pool: Arc::clone(pool),
            thread: Some(thread),
        };
        // A refusal drops the monitor, which joins its thread.
        pool.attach_monitor(handle.map_err(|_| Cause::Allocation)?);
        Ok(monitor)
    }
}

#[cfg(feature = "movable")]
impl Drop for Monitor {
    fn drop(&mut self) {
        self.pool.close();
        if let Some(thread) = self.thread.take() {
            // The monitor polls no task, so the close ends it. A panic of it is a defect, which
            // the panic hook of the process reports.
            let _ended = sync::join(thread);
        }
    }
}

impl Runtime {
    /// The builder of a runtime, with the defaults of each setting.
    #[must_use]
    pub fn builder() -> Builder {
        Builder::new()
    }

    /// The budget that the owners charge ([`Builder::budget`]). Share it with the channels and the
    /// caches of the application, so that one bound holds for all of them.
    #[must_use]
    pub const fn budget(&self) -> &Budget {
        &self.budget
    }

    /// What the start found and applied: the placement and the driver of each worker.
    #[must_use]
    pub const fn report(&self) -> &Startup {
        &self.report
    }

    /// Gives a handle that spawns on the workers. The handle can move to another thread, also to a
    /// task of a worker.
    ///
    /// # Errors
    ///
    /// [`HandleError::TooMany`] when [`Builder::handles`] handles exist.
    pub fn handle(&self) -> Result<Handle, HandleError> {
        Handle::new(
            &self.lifecycle,
            self.blocking.as_ref().map(Service::submitter),
            self.compute.as_ref().map(Service::submitter),
        )
    }

    /// Makes the calling thread a local owner for the call, and polls `root` there until it gives
    /// its output. `root` and the tasks that it spawns with
    /// [`spawn_local`](crate::task::spawn_local) can hold `!Send` state. The first operation that
    /// needs a home makes the driver of the owner, so a root that only waits starts none. The types
    /// of [`rsasync::local`](crate::local) run their operations on that driver.
    ///
    /// After `root` gives its output, `block_on` cancels each task that is still on the owner and
    /// waits until each one ended. It then cancels each operation that the driver homes, drives the
    /// driver until each one reaches its terminal event, closes each resource that remains, and
    /// returns. Work that outlives the root belongs on a worker. A waker of the call that the caller
    /// keeps holds no descriptor of the driver after the return, and a wake through it does nothing.
    ///
    /// The owner polls `root` in the place where the call put it, so the call holds no copy of it
    /// on the stack, also in a debug build. The value of `root` drops at the return, after that
    /// teardown.
    ///
    /// # Errors
    ///
    /// [`BlockOnError`] when the owner gets no tables or timers, or when its driver fails. A refusal
    /// of the tables or the timers comes before the first poll of `root`. To run the root later, pin
    /// it, and give `root.as_mut()`. A driver failure during the loop ends each live task with
    /// [`OwnerFailed`](crate::task::JoinError::OwnerFailed). A failure of the final teardown drops
    /// the output of `root`.
    pub fn block_on<F: Future>(&self, mut root: F) -> Result<F::Output, BlockOnError> {
        let owner = self.owner()?;
        // The owner polls the root in its place, with no copy: `pin!` moves it, and in a debug
        // build that move holds two more copies of the root in this frame.
        // SAFETY: this call owns `root`, and it names it no more after this pin. So the root does
        // not move again, and it drops in its place at the return of the call or at a panic.
        #[expect(unsafe_code, reason = "the root stays in its place until its drop")]
        let root = unsafe { Pin::new_unchecked(&mut root) };
        // The pool of the thread comes back also when the root panics.
        #[cfg(feature = "movable")]
        let _restore = core::mem::DropGuard::new(task::use_pool(self.lifecycle.pool.clone()), |before| {
            task::use_pool(before);
        });
        let output = owner.block_on(root).map_err(|failure| match failure {
            task::Failure::Start(error) => BlockOnError::Start(error),
            task::Failure::Driver(error) => BlockOnError::Driver(error),
        })?;
        self.resting.set(owner.rest());
        Ok(output)
    }

    /// The owner of one call of `block_on`, with its timers and its generator: the one of the last call on this thread,
    /// or a new one.
    fn owner(&self) -> Result<RingOwner, BlockOnError> {
        let owner = match self.resting.take().and_then(task::Resting::resume) {
            Some(owner) => owner,
            None => self.new_owner()?,
        };
        let call = self.calls.get();
        self.calls.set(call.wrapping_add(1));
        owner.use_generator(&self.generator, b"block_on", call);
        Ok(owner)
    }

    fn new_owner(&self) -> Result<RingOwner, BlockOnError> {
        let blocking = self.blocking.as_ref().map(Service::submitter);
        let tickets = self.tickets.clone();
        let mut owner = RingOwner::lazy(
            &self.budget,
            self.slots,
            self.driver,
            blocking,
            self.receive_buffers,
            tickets,
        )
        .map_err(BlockOnError::Owner)?;
        worker::use_timers(&mut owner, &self.budget, self.timers, self.clock).map_err(BlockOnError::Timers)?;
        Ok(owner)
    }
}

impl Runtime {
    /// The stop of the runtime: each spawn refuses from now, the pool cancels each of its tasks, and
    /// each worker stops with `drain`.
    fn close(&self, drain: Drain) {
        if self.lifecycle.closed() {
            return;
        }
        hook!(emit(crate::hook::Event::Stopping));
        self.lifecycle.close(drain);
        stop(self.lifecycle.routes());
    }

    /// Stops the runtime and returns one [`Shutdown`] report for both modes.
    ///
    /// 1. The runtime refuses new tasks with [`Reason::Closed`](crate::task::Reason::Closed)
    ///    and returns each future or factory. Queued factories end with
    ///    [`JoinError::Cancelled`](task::JoinError::Cancelled).
    /// 2. It requests cancellation of all tasks. Each worker drops cancelled futures at a poll boundary.
    /// 3. Each worker keeps driving I/O for other workers until the shared [grace period](Builder::grace_period)
    ///    ends or all tasks and its operations finish.
    /// 4. At the deadline, each worker closes remaining resources, cancels outstanding operations
    ///    and kills children with `End::Kill`. [`Shutdown::expired`] reports outstanding operations at the deadline.
    /// 5. Each worker waits for terminal release of its operations and the end of every runtime task before it exits.
    /// 6. The runtime joins the workers and stops the compute and blocking services.
    ///
    /// A poll that never returns prevents shutdown. No deadline frees a buffer that the kernel can still use.
    /// To finish application work gracefully, signal and join those tasks before you call `shutdown`.
    #[must_use]
    pub fn shutdown(mut self) -> Shutdown {
        // One deadline for each worker, which no step restarts. A grace period too long for the
        // clock has no deadline.
        let drain = self
            .clock
            .now()
            .checked_add(self.grace)
            .map_or(Drain::Unbounded, |deadline| {
                Drain::Until(Until::new(deadline, self.clock))
            });
        // The report counts the bytes of the sends that the shutdown drops, from here: the close
        // of the pool cancels the movable tasks, and their sends end at their homes, on any worker.
        for worker in &mut self.workers {
            worker.mark = worker.wake.dropped_sent();
        }
        self.close(drain);
        if self.workers.len() > 1 {
            // The last owner can end while a peer waits in an otherwise idle driver.
            sync::wait(&self.lifecycle.done);
            for worker in &self.workers {
                worker.wake.wake();
            }
        }
        let workers = core::mem::take(&mut self.workers)
            .into_iter()
            .zip(0..)
            .map(|(worker, index)| {
                let (outcome, ended) = finish(worker.thread);
                let sent = match outcome {
                    Outcome::Joined => worker.wake.dropped_sent().saturating_sub(worker.mark),
                    _ => 0,
                };
                WorkerShutdown {
                    worker: WorkerId(index),
                    outcome,
                    ended,
                    sent,
                }
            })
            .collect();
        #[cfg(feature = "movable")]
        let movable_cancelled = self.lifecycle.pool.as_ref().map_or(0, |pool| pool.cancelled());
        #[cfg(not(feature = "movable"))]
        let movable_cancelled = 0;
        // The tasks ended, so no task waits for a job: the compute service ends after them, when
        // each of its running jobs returned.
        let compute = self.compute.take().map(Service::teardown);
        let blocking = self.blocking.take().map(Service::teardown);
        Shutdown {
            workers,
            movable_cancelled,
            compute,
            blocking,
        }
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        // A backstop: the teardown of each worker comes at once.
        self.close(Drain::Now);
        for (index, worker) in (0..).zip(core::mem::take(&mut self.workers)) {
            // `Runtime::shutdown` reports these outcomes.
            let _outcome = join(index, worker.thread);
        }
        // After the workers, whose tasks and drivers submit to them.
        for service in [self.compute.take(), self.blocking.take()].into_iter().flatten() {
            let _teardown = service.teardown();
        }
        #[cfg(feature = "movable")]
        drop(self.monitor.take());
        hook!(emit(crate::hook::Event::Stopped));
    }
}

impl fmt::Debug for Runtime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime")
            .field("workers", &self.workers.len())
            .field("report", &self.report)
            .finish_non_exhaustive()
    }
}

/// The index of a local worker, from 0 to the number of workers less 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkerId(u32);

impl WorkerId {
    /// The worker with `index`.
    #[must_use]
    pub const fn new(index: u32) -> Self {
        Self(index)
    }

    /// The index of the worker.
    #[must_use]
    pub const fn index(self) -> u32 {
        self.0
    }
}

/// Spawns from any thread. Handles share the routes that startup publishes.
pub struct Handle {
    blocking: Option<Submitter>,
    compute: Option<Submitter>,
    /// The runtime stops: each spawn refuses.
    lifecycle: Arc<Lifecycle>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.lifecycle.handles.fetch_add(1, Ordering::Relaxed);
    }
}

impl Handle {
    fn new(
        lifecycle: &Arc<Lifecycle>,
        blocking: Option<Submitter>,
        compute: Option<Submitter>,
    ) -> Result<Self, HandleError> {
        // The count transfers no data. Only a handle that took a place gives it back.
        lifecycle
            .handles
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |free| free.checked_sub(1))
            .map_err(|_| HandleError::TooMany)?;
        Ok(Self {
            lifecycle: Arc::clone(lifecycle),
            blocking,
            compute,
        })
    }

    /// The local workers of the runtime.
    #[must_use]
    pub fn workers(&self) -> u32 {
        u32::try_from(self.lifecycle.routes().len()).expect("a runtime has at most MAX_WORKERS workers")
    }

    /// Spawns the future that `factory` makes on `worker`. The factory moves to the worker, which
    /// calls it there, so the future can hold `!Send` state, such as an `Rc`. The output moves back
    /// to the caller, so it is `Send`.
    ///
    /// The spawn takes a free slot of the worker and the charge of the task on this thread, so the
    /// worker starts the task with no wait. A panic of the factory
    /// ends the task with [`JoinError::Panicked`](task::JoinError::Panicked). A factory that the worker
    /// did not call when it stopped ends with [`JoinError::Cancelled`](task::JoinError::Cancelled).
    ///
    /// # Errors
    ///
    /// [`SpawnRefused`] with the factory and the [`Reason`](crate::task::Reason): `NoWorker`,
    /// `NoSlot` (each free slot of the worker is reserved), `Budget`, or `Closed` (the worker
    /// stopped). A refusal keeps no reservation.
    pub fn spawn_on<Fa, F>(&mut self, worker: WorkerId, factory: Fa) -> Result<JoinHandle<F::Output>, SpawnRefused<Fa>>
    where
        Fa: FnOnce() -> F + Send + 'static,
        F: Future + 'static,
        F::Output: Send + 'static,
    {
        if self.lifecycle.closed() {
            return SpawnRefused::err(task::Reason::Closed, factory);
        }
        match self.lifecycle.routes().get(worker.0 as usize) {
            Some(route) => route.spawn(factory),
            None => SpawnRefused::err(task::Reason::NoWorker, factory),
        }
    }

    /// Spawns `future` in the movable pool of the runtime, from any thread, as
    /// [`spawn_movable`](crate::task::spawn_movable) does.
    ///
    /// # Errors
    ///
    /// [`SpawnRefused`] with the future and the [`Reason`](crate::task::Reason): `NoPool` (the
    /// runtime has no movable worker), `NoSlot`, `Budget`, `Allocation`, or `Closed` (the runtime
    /// stops). A refusal keeps no charge and no reservation.
    #[cfg(feature = "movable")]
    pub fn spawn_movable<F>(&self, future: F) -> Result<JoinHandle<F::Output>, SpawnRefused<F>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        task::Pool::spawn(self.lifecycle.pool.as_deref(), future, task::Place::Here)
    }

    /// Gives another handle without allocating memory.
    ///
    /// # Errors
    ///
    /// [`HandleError::TooMany`] when [`Builder::handles`] handles exist.
    pub fn try_clone(&self) -> Result<Self, HandleError> {
        Self::new(&self.lifecycle, self.blocking.clone(), self.compute.clone())
    }

    /// The submitter of the blocking service of the runtime ([`Builder::blocking`]), for blocking
    /// jobs of your own, or `None` when the runtime has no service.
    #[must_use]
    pub const fn blocking(&self) -> Option<&Submitter> {
        self.blocking.as_ref()
    }

    /// The submitter of the compute service of the runtime ([`Builder::compute`]), for CPU work
    /// that cannot yield, or `None` when the runtime has no compute service. A task waits for the
    /// result of a job with [`Waiter::wait`](crate::blocking::Waiter::wait), so its worker runs
    /// other tasks meanwhile.
    #[must_use]
    pub const fn compute(&self) -> Option<&Submitter> {
        self.compute.as_ref()
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle").field("workers", &self.workers()).finish()
    }
}

/// Why the runtime gave no handle. Nothing changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum HandleError {
    /// [`Builder::handles`] handles exist, so no other one can.
    TooMany,
}

impl fmt::Display for HandleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the runtime has reached its handle limit")
    }
}

impl core::error::Error for HandleError {}

/// What a start found and applied.
#[derive(Debug)]
pub struct Startup {
    workers: Box<[WorkerReport]>,
    connections: u64,
    compute_threads: u32,
    #[cfg(linux_kernel)]
    polled: Option<u32>,
    monitor: bool,
}

impl Startup {
    /// The report of each worker, by index.
    #[must_use]
    pub const fn workers(&self) -> &[WorkerReport] {
        &self.workers
    }

    /// The most connections that the listeners of the runtime accept at one time: the number that
    /// [`Builder::connections`] set, or its default. Three quarters of the resource slots of the workers
    /// ([`Config::resources`]) and of the descriptors that the process can open also limit the default.
    #[must_use]
    pub const fn connections(&self) -> u64 {
        self.connections
    }

    /// The threads of the compute service ([`Builder::compute`]), 0 with no service. Each one runs
    /// unpinned on the CPUs of the process, so it shares each CPU of each worker
    /// ([`WorkerReport::shared`]).
    #[must_use]
    pub const fn compute_threads(&self) -> u32 {
        self.compute_threads
    }

    /// The CPU of the kernel thread that polls for the workers
    /// ([`FileWait::PolledOn`](driver::FileWait::PolledOn)), or `None` with no such thread. The plan counts
    /// the thread ([`Builder::oversubscription`]) and binds no worker to that CPU.
    #[cfg(linux_kernel)]
    #[must_use]
    pub const fn polled_cpu(&self) -> Option<u32> {
        self.polled
    }

    /// Whether the runtime runs the monitor of its movable pool: one more thread, named
    /// `rsasync-monitor`, in a runtime with two or more movable workers
    /// ([`Builder::movable_workers`]). While a movable worker runs, it wakes each millisecond and
    /// gives a task that waited a whole millisecond at a busy worker to a parked worker. In an idle
    /// pool it waits with no deadline. It runs unpinned, and the plan does not count it with the
    /// workers ([`Builder::oversubscription`]), because it uses only a small part of one CPU.
    #[must_use]
    pub const fn monitor(&self) -> bool {
        self.monitor
    }
}

/// The mode of a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// A local worker: it owns its tasks and its driver ([`Builder::local_workers`]).
    Local,
    /// A movable worker: it polls the tasks of the movable pool, which an idle worker steals
    /// ([`Builder::movable_workers`]).
    Movable,
}

/// What one worker found and applied when it started.
#[derive(Debug)]
pub struct WorkerReport {
    pub(super) mode: Mode,
    pub(super) placement: Placed,
    /// The CPUs of the worker that another worker of the runtime can also run on.
    pub(super) shared: CpuSet,
    pub(super) driver: driver::Report,
}

impl WorkerReport {
    /// The mode of the worker.
    #[must_use]
    pub const fn mode(&self) -> Mode {
        self.mode
    }

    /// The CPUs that the worker can run on and that another worker of the runtime, of either
    /// mode, can also run on: the CPUs of the host plan that the two share. Empty when no other
    /// worker runs there, and when the host gave no CPU set. An unpinned worker can run on each
    /// CPU of the process.
    #[must_use]
    pub const fn shared(&self) -> &CpuSet {
        &self.shared
    }

    /// The requested, resolved, and applied placement of the worker.
    #[must_use]
    pub const fn placement(&self) -> &Placed {
        &self.placement
    }

    /// What the driver of the worker found and applied.
    #[must_use]
    pub const fn driver(&self) -> &driver::Report {
        &self.driver
    }
}

/// A start that failed: its cause, and the cleanup outcome of each worker that started, by index.
#[derive(Debug)]
pub struct StartError {
    cause: Cause,
    cleanup: Vec<Cleanup>,
}

impl StartError {
    /// The failure that ended the start.
    #[must_use]
    pub const fn cause(&self) -> &Cause {
        &self.cause
    }

    /// The cleanup outcome of each worker whose thread started, the failed one too.
    #[must_use]
    pub const fn cleanup(&self) -> &[Cleanup] {
        self.cleanup.as_slice()
    }
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the runtime did not start: {}", self.cause)?;
        let failed = self
            .cleanup
            .iter()
            .filter(|cleanup| cleanup.outcome != Outcome::Joined)
            .count();
        if failed > 0 {
            write!(f, "; the cleanup of {failed} workers failed")?;
        }
        Ok(())
    }
}

impl core::error::Error for StartError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        Some(&self.cause)
    }
}

/// Why a start failed. No thread of the start remains.
#[derive(Debug)]
#[non_exhaustive]
pub enum Cause {
    /// The plan is invalid or does not fit this system, or a strict placement fell back.
    Plan(PlanError),
    /// The operating system gave no seed.
    Seed(io::Error),
    /// The allocator did not give the tables of the start.
    Allocation,
    /// A worker did not start.
    Worker {
        /// The worker.
        index: u32,
        /// Its failure.
        error: WorkerError,
    },
    /// The blocking service did not start ([`Builder::blocking`]).
    Blocking(blocking::Error),
    /// The compute service did not start ([`Builder::compute`]).
    Compute(blocking::Error),
    /// The system has no native clock that pauses while it is suspended, which measures the grace
    /// period.
    Clock(clock::Unsupported),
    /// The movable pool did not start: the budget or the allocator refused its tables.
    Pool(task::Error),
    /// The services and the workers take more than the default budget of this system. Give the runtime fewer slots, or a
    /// budget of its own ([`Builder::budget`]).
    Budget(Exhausted),
    /// The system did not start the monitor thread of the movable pool ([`Startup::monitor`]).
    Monitor(io::Error),
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plan(error) => write!(f, "the plan is invalid: {error}"),
            Self::Seed(error) => write!(f, "the system gave no seed: {error}"),
            Self::Allocation => f.write_str("the allocator did not give the tables of the start"),
            Self::Worker { index, error } => write!(f, "worker {index} did not start: {error}"),
            Self::Blocking(error) => write!(f, "the blocking service did not start: {error}"),
            Self::Compute(error) => write!(f, "the compute service did not start: {error}"),
            Self::Clock(error) => write!(f, "no native clock: {error}"),
            Self::Pool(refused) => write!(f, "the movable pool did not start: {refused}"),
            Self::Budget(refused) => write!(
                f,
                "the services and the workers take {} bytes, and the default budget of this system has {}",
                refused.requested, refused.available
            ),
            Self::Monitor(error) => write!(f, "the monitor of the movable pool did not start: {error}"),
        }
    }
}

impl core::error::Error for Cause {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Plan(error) => Some(error),
            Self::Seed(error) | Self::Monitor(error) => Some(error),
            Self::Allocation => None,
            Self::Worker { error, .. } => Some(error),
            Self::Blocking(error) | Self::Compute(error) => Some(error),
            Self::Clock(error) => Some(error),
            Self::Pool(refused) => Some(refused),
            Self::Budget(refused) => Some(refused),
        }
    }
}

/// What [`Runtime::shutdown`] did.
#[derive(Debug)]
pub struct Shutdown {
    workers: Box<[WorkerShutdown]>,
    movable_cancelled: u32,
    compute: Option<blocking::Teardown>,
    blocking: Option<blocking::Teardown>,
}

impl Shutdown {
    /// What each worker did, in the order of their indexes.
    #[must_use]
    pub fn workers(&self) -> &[WorkerShutdown] {
        &self.workers
    }

    /// The movable tasks that the shutdown cancelled: a worker dropped each one at a poll
    /// boundary. A task in its last poll at the shutdown completes, and it does not count. The count
    /// of each worker ([`WorkerShutdown::cancelled`]) holds only its local tasks.
    #[must_use]
    pub const fn movable_cancelled(&self) -> u32 {
        self.movable_cancelled
    }

    /// Whether the grace period ended while an operation of a worker still ran, so that the worker
    /// closed its resources and cancelled its operations at that time.
    #[must_use]
    pub fn expired(&self) -> bool {
        self.workers.iter().any(WorkerShutdown::expired)
    }

    /// What the teardown of the compute service did, or `None` for a runtime with no compute
    /// service. The shutdown ends the service after the workers, and it waits for each running job
    /// to return: [`blocking::Teardown::running`] counts them, and
    /// [`blocking::Teardown::dropped`] the jobs of its queue that did not run.
    #[must_use]
    pub const fn compute(&self) -> Option<blocking::Teardown> {
        self.compute
    }

    /// What the teardown of the blocking service did, or `None` for a runtime with no service.
    #[must_use]
    pub const fn blocking(&self) -> Option<blocking::Teardown> {
        self.blocking
    }
}

/// What the shutdown did on one worker ([`Shutdown::workers`]).
#[derive(Debug)]
pub struct WorkerShutdown {
    worker: WorkerId,
    outcome: Outcome,
    ended: Ended,
    sent: u64,
}

impl WorkerShutdown {
    /// The worker.
    #[must_use]
    pub const fn worker(&self) -> WorkerId {
        self.worker
    }

    /// How its thread ended. A failure or a panic gives 0 for each count below.
    #[must_use]
    pub const fn outcome(&self) -> &Outcome {
        &self.outcome
    }

    /// The local tasks that shutdown cancelled, including queued factories that never ran.
    #[must_use]
    pub const fn cancelled(&self) -> u32 {
        self.ended.cancelled
    }

    /// The operations that still ran at the end of the grace period. The worker cancelled each
    /// one then, and each one reached its terminal event before the shutdown returned.
    #[must_use]
    pub const fn debt(&self) -> u32 {
        self.ended.debt
    }

    /// The bytes that dropped sends had sent when the shutdown closed their resources: of the
    /// resources of the tasks of this worker, and of the movable resources whose sends this worker
    /// started.
    #[must_use]
    pub const fn sent(&self) -> u64 {
        self.sent
    }

    /// The children with `End::Keep` that still ran. They run on, and nothing reaps them now.
    #[must_use]
    pub const fn kept(&self) -> u32 {
        self.ended.kept
    }

    /// The closes of streams of this worker that returned while a zero-copy send still waited for
    /// its release, with the streams that the shutdown closed in that state.
    #[cfg(linux_kernel)]
    #[must_use]
    pub const fn detached(&self) -> u32 {
        self.ended.detached
    }

    /// The resets that ended the wait of such a stream for its peer: one grace period after its
    /// close, or at the shutdown.
    #[cfg(linux_kernel)]
    #[must_use]
    pub const fn resets(&self) -> u32 {
        self.ended.resets
    }

    /// Whether the grace period ended while an operation of this worker still ran.
    #[must_use]
    pub const fn expired(&self) -> bool {
        self.ended.expired
    }
}

/// Why a worker did not start.
#[derive(Debug)]
#[non_exhaustive]
pub enum WorkerError {
    /// The system did not start its thread.
    Thread(io::Error),
    /// The system refused its strict placement.
    Placement(io::Error),
    /// Its driver did not start.
    Driver(driver::Error),
    /// Its task tables did not fit.
    Owner(task::Error),
    /// The channel of its ready report did not fit.
    Channel(channel::Error),
    /// Its timers did not start.
    Timers(timer::Error),
    /// The pool of its provided buffers did not fit ([`Builder::receive_buffers`]).
    Buffers(PoolError),
    /// Its thread ended with no report.
    Ended,
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Thread(error) => write!(f, "the system did not start its thread: {error}"),
            Self::Placement(error) => write!(f, "the system refused its placement: {error}"),
            Self::Driver(error) => write!(f, "its driver did not start: {error}"),
            Self::Owner(refused) => write!(f, "its task tables did not fit: {refused}"),
            Self::Channel(refused) => write!(f, "the channel of its ready report did not fit: {refused}"),
            Self::Timers(error) => write!(f, "its timers did not start: {error}"),
            Self::Buffers(refused) => write!(f, "the pool of its provided buffers did not fit: {refused}"),
            Self::Ended => f.write_str("its thread ended with no report"),
        }
    }
}

impl core::error::Error for WorkerError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Thread(error) | Self::Placement(error) => Some(error),
            Self::Driver(error) => Some(error),
            Self::Owner(refused) => Some(refused),
            Self::Channel(refused) => Some(refused),
            Self::Timers(error) => Some(error),
            Self::Buffers(refused) => Some(refused),
            Self::Ended => None,
        }
    }
}

/// The cleanup outcome of one worker of a failed start.
#[derive(Debug)]
pub struct Cleanup {
    worker: WorkerId,
    outcome: Outcome,
}

impl Cleanup {
    /// The worker.
    #[must_use]
    pub const fn worker(&self) -> WorkerId {
        self.worker
    }

    /// How its cleanup ended.
    #[must_use]
    pub const fn outcome(&self) -> &Outcome {
        &self.outcome
    }
}

/// How the cleanup of one worker ended.
#[derive(Debug)]
#[non_exhaustive]
pub enum Outcome {
    /// The worker tore its driver down, and its thread ended.
    Joined,
    /// The teardown of its driver failed: the kernel can still own its buffers, which then leak.
    Failed(io::Error),
    /// Its thread panicked.
    Panicked,
}

impl PartialEq for Outcome {
    fn eq(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (Self::Joined, Self::Joined) | (Self::Failed(_), Self::Failed(_)) | (Self::Panicked, Self::Panicked)
        )
    }
}

/// Why [`Runtime::block_on`] failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum BlockOnError {
    /// The task tables of the owner did not fit. The root was not polled.
    Owner(task::Error),
    /// The timers of the owner did not start. The root was not polled.
    Timers(timer::Error),
    /// The driver of the owner did not start at the first operation that needed it, for example at
    /// the limit of open files.
    Start(driver::Error),
    /// The driver of the owner failed.
    Driver(io::Error),
}

impl fmt::Display for BlockOnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Owner(error) => write!(f, "the task tables of the owner did not fit: {error}"),
            Self::Timers(error) => write!(f, "the timers of the owner did not start: {error}"),
            Self::Start(error) => write!(f, "the driver of the owner did not start: {error}"),
            Self::Driver(error) => write!(f, "the driver of the owner failed: {error}"),
        }
    }
}

impl core::error::Error for BlockOnError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Owner(error) => Some(error),
            Self::Timers(error) => Some(error),
            Self::Start(error) => Some(error),
            Self::Driver(error) => Some(error),
        }
    }
}

#[cfg(all(test, loom))]
mod explore;
// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(not(loom))]
pub(crate) mod tests;
