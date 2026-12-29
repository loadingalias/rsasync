//! Each worker creates its driver and tables on its own thread, then runs its tasks or its pool.

use core::num::NonZeroU32;
use core::time::Duration;
use std::io;

use rscrypto::ChaCha20Rng;

use super::placement::{CpuSet, Fallback, Placed, Selection};
use super::{Active, Lifecycle, Mode, ReceiveBuffers, WorkerError, WorkerReport, sys};
use crate::blocking::Submitter;
use crate::buffer::LocalPool;
#[cfg(feature = "movable")]
use crate::buffer::Pool;
use crate::capacity::Budget;
use crate::channel::oneshot;
use crate::clock::NativeClock;
use crate::driver::plan::Tickets;
use crate::driver::{Config, Driver, WakeHandle};
use crate::sync::Arc;
#[cfg(feature = "movable")]
use crate::task;
use crate::task::{Ended, Failure, RingOwner, Route};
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

/// The ready report, the way of the handles to the worker, and the driver's wake handle, or the failure that
/// stopped startup.
pub(super) type Ready = Result<(WorkerReport, Route, WakeHandle), WorkerError>;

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
    let clock = start.clock;
    #[cfg(feature = "movable")]
    let mut steal = (start.generator)
        .child(LABEL, u64::from(start.index))
        .child(b"steal\0\0\0", 0);
    let prepared = prepare(start, &role);
    #[cfg(feature = "movable")]
    let prepared = prepared.and_then(|(mut owner, report, wake)| {
        if let (Role::Movable(lane), Some(pool)) = (&role, &lifecycle.pool) {
            owner
                .attach(pool, *lane)
                .map_err(|error| WorkerError::Driver(crate::driver::Error::System(error)))?;
        }
        Ok((owner, report, wake))
    });
    let (owner, report, wake) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            let _unreported = ready.send(Err(error));
            return Ok(Ended::default());
        }
    };
    #[cfg(feature = "movable")]
    let _none = task::use_pool(lifecycle.pool.clone());
    let active = Active::new(&lifecycle);
    if ready.send(Ok((report, owner.route(&budget), wake))).is_err() {
        return Ok(Ended::default());
    }
    // Wait after releasing all tasks and the driver, including on failure or unwind.
    let _exit = core::mem::DropGuard::new(&lifecycle, |state| {
        crate::sync::wait(&state.done);
    });
    let served = match role {
        Role::Local => {
            let root = owner.until_closed();
            owner.serve(active, root)
        }
        #[cfg(feature = "movable")]
        Role::Movable(lane) => {
            let pool = lifecycle.pool.as_ref().expect("a movable worker has a pool");
            owner.serve(active, task::serve_pool(pool, lane, clock, || steal.next_u32()))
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
    #[cfg(linux_kernel)]
    sys::slice(SLICE);
    // The driver runs io_uring or epoll on Linux, and kqueue on macOS. The home of an owner runs on
    // each.
    // The ring of a movable worker can be turned by a parked worker of the pool.
    #[cfg(all(linux_kernel, feature = "movable"))]
    let driver = match role {
        Role::Movable(_) => driver.issuers(crate::driver::Issuers::Any),
        Role::Local => driver,
    };
    let mut driver = Driver::new(driver).map_err(WorkerError::Driver)?;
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
