//! Each worker creates its driver and tables on its own thread, then runs its inbox or pool.

use core::num::NonZeroU32;
use core::time::Duration;
use std::io;

use rscrypto::ChaCha20Rng;

use super::placement::{CpuSet, Fallback, Placed, Selection};
use super::{Mode, ReceiveBuffers, TimersError, WorkerError, WorkerReport, sys};
use crate::blocking::Submitter;
use crate::capacity::Budget;
use crate::channel::{mpsc, oneshot};
use crate::clock::NativeClock;
use crate::driver::{Config, Driver, WakeHandle};
use crate::sync::Arc;
#[cfg(feature = "movable")]
use crate::task::{self, Pool};
use crate::task::{Active, Ended, Failure, Job, Lifecycle, Placer, RingOwner};
use crate::time::Suspend;
use crate::timer::Timers;

/// What a worker runs.
pub(super) enum Role {
    /// Its own tasks, and the factory spawns of its inbox.
    Local(mpsc::Receiver<Job>),
    /// The turns of `lane` of the movable pool.
    #[cfg(feature = "movable")]
    Movable(u32),
}

/// What a worker needs to start.
pub(super) struct Start {
    /// The movable pool of the runtime, if it has one: the pool of `task::spawn_movable` on this
    /// thread.
    #[cfg(feature = "movable")]
    pub(super) pool: Option<Arc<Pool>>,
    pub(super) index: u32,
    pub(super) plan: Placed,
    pub(super) selection: Selection,
    pub(super) budget: Budget,
    pub(super) slots: u32,
    pub(super) driver: Config,
    pub(super) timers: (NonZeroU32, Duration),
    pub(super) generator: ChaCha20Rng,
    /// The blocking service of the runtime, which the driver uses.
    pub(super) blocking: Option<Submitter>,
    /// The provided buffers of the driver.
    pub(super) receive_buffers: Option<ReceiveBuffers>,
    /// The CPUs of the worker that another worker can also run on.
    pub(super) shared: CpuSet,
}

/// The ready report and the driver's wake handle, or the failure that stopped startup.
pub(super) type Ready = Result<(WorkerReport, Placer, WakeHandle), WorkerError>;

/// The timer storage of an owner, and the native clock that pauses while the system is
/// suspended, which drives it.
pub(super) fn timers(
    budget: &Budget,
    (capacity, resolution): (NonZeroU32, Duration),
) -> Result<(Timers, NativeClock), TimersError> {
    let clock = NativeClock::new(Suspend::Pauses).map_err(TimersError::Clock)?;
    let timers = Timers::new(capacity, resolution, clock.now(), budget).map_err(TimersError::Storage)?;
    Ok((timers, clock))
}

/// The body of the thread of a worker. It gives the cleanup outcome: what its end did, or the
/// failure of the teardown of its driver, or `Ok` with nothing if it did not start.
pub(super) fn run(
    start: Start,
    lifecycle: Arc<Lifecycle>,
    role: Role,
    ready: oneshot::Sender<Ready>,
) -> io::Result<Ended> {
    hook!(set_worker(super::WorkerId(start.index)));
    let budget = start.budget.clone();
    #[cfg(feature = "movable")]
    let mut steal = start.generator.child(b"steal\0\0\0", 0);
    #[cfg(feature = "movable")]
    let pool = start.pool.clone();
    let (owner, report, wake) = match prepare(start, &role) {
        Ok(prepared) => prepared,
        Err(error) => {
            let _unreported = ready.send(Err(error));
            return Ok(Ended::default());
        }
    };
    #[cfg(feature = "movable")]
    let mut owner = owner;
    #[cfg(feature = "movable")]
    {
        if let (Role::Movable(lane), Some(pool)) = (&role, &pool) {
            owner.attach(pool, *lane);
        }
        let _none = task::use_pool(pool.clone());
    }
    let active = Active::new(&lifecycle);
    if ready.send(Ok((report, owner.placer(&budget), wake))).is_err() {
        return Ok(Ended::default());
    }
    // Wait after releasing all tasks and the driver, including on failure or unwind.
    let _exit = core::mem::DropGuard::new(&lifecycle, |state| {
        state.done.wait();
    });
    let served = match (role, active) {
        (Role::Local(mut inbox), active) => owner.serve(active, async move {
            // After close, each job releases its reservation without calling the factory.
            while let Ok(job) = inbox.recv().await {
                job.run();
            }
        }),
        #[cfg(feature = "movable")]
        (Role::Movable(lane), active) => {
            let pool = pool.expect("a movable worker has a pool");
            owner.serve(active, task::serve_pool(&pool, lane, || steal.next_u32()))
        }
    };
    served.map_err(|failure| match failure {
        Failure::Driver(error) => error,
        Failure::Start(error) => io::Error::other(error),
    })
}

/// Applies the placement of the worker, and makes its driver, its tables, and its timers on this
/// thread, so that their memory is local to its node.
fn prepare(start: Start, role: &Role) -> Result<(RingOwner, WorkerReport, WakeHandle), WorkerError> {
    let Start {
        #[cfg(feature = "movable")]
            pool: _,
        index: _,
        mut plan,
        selection,
        budget,
        slots,
        driver,
        timers: limits,
        generator,
        blocking,
        receive_buffers,
        shared,
    } = start;
    if let Some(target) = &plan.target {
        match sys::bind(target) {
            Ok(()) => plan.applied = sys::affinity().ok(),
            Err(error) if selection == Selection::Strict => return Err(WorkerError::Placement(error)),
            Err(error) => plan.fallback = Some(Fallback::Refused(error.raw_os_error().unwrap_or(0))),
        }
    }
    // The driver runs io_uring or epoll on Linux, and kqueue on macOS. The home of an owner runs on
    // each.
    // The ring of a movable worker can be turned by a parked worker of the pool.
    #[cfg(all(linux_kernel, feature = "movable"))]
    let driver = match role {
        Role::Movable(_) => driver.issuers(crate::driver::Issuers::Any),
        Role::Local(_) => driver,
    };
    let mut driver = Driver::new(driver).map_err(WorkerError::Driver)?;
    if let Some(submitter) = blocking {
        driver.use_blocking(submitter);
    }
    if let Some(buffers) = receive_buffers {
        let buffers = match role {
            Role::Local(_) => buffers,
            #[cfg(feature = "movable")]
            Role::Movable(_) => ReceiveBuffers {
                streams: None,
                ..buffers
            },
        };
        buffers.provide(&mut driver, &budget)?;
    }
    let report = driver.report();
    let wake = driver.wake_handle();
    let mut owner = RingOwner::new(&budget, slots, driver).map_err(WorkerError::Owner)?;
    let (timers, clock) = timers(&budget, limits).map_err(WorkerError::Timers)?;
    owner
        .use_timers(timers, clock)
        .expect("the timers are on the domain of their own clock");
    owner.use_generator(generator);
    let report = WorkerReport {
        mode: match role {
            Role::Local(_) => Mode::Local,
            #[cfg(feature = "movable")]
            Role::Movable(_) => Mode::Movable,
        },
        placement: plan,
        shared,
        driver: report,
    };
    Ok((owner, report, wake))
}
