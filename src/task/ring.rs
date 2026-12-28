//! A home whose owner waits in its driver (`Driver::wait_in`). A signal of the home ends that wait at once, from
//! each thread (`driver::Shared::wake`).
//!
//! The driver is in the owner, so a task reaches it with `with_driver`. A worker has its driver
//! from its start. The owner of `block_on` makes its driver at the first operation that needs a
//! home, and its home gets its ring then (`slot`).

use core::future::Future;
use core::pin::{Pin, pin};
use core::task::Poll;
use std::io;

use rscrypto::ChaCha20Rng;

use super::Error;
use super::owner::{Awaited, Enter, Local, Park, Source, Thread};
use super::slot::Home;
use crate::buffer::LocalPool;
use crate::capacity::Budget;
use crate::clock::{NativeClock, Until};
use crate::driver::{self, Config, Driver};
use crate::memory::Rc;
use crate::runtime::Active;
use crate::sync::{Arc, thread};
use crate::time::TimeError;
use crate::timer::Timers;

/// A local owner whose home waits in the ring of its driver.
pub(crate) struct RingOwner {
    local: Rc<Local>,
}

impl RingOwner {
    /// Makes an owner with `slots` task slots, on this thread, whose home is `driver`.
    pub(crate) fn new(budget: &Budget, slots: u32, mut driver: Driver) -> Result<Self, Error> {
        let local = Local::new(budget, slots, Home::new(thread::current(), Some(driver.home())))?;
        local.driver.replace(Some(driver));
        Ok(Self {
            local: Rc::try_new(local).map_err(|_| Error::Allocation)?,
        })
    }

    /// Makes an owner with `slots` task slots, on this thread, that makes its driver with `config`
    /// at the first operation that needs a home (`with_driver`). The driver uses the blocking
    /// service of `blocking`.
    pub(crate) fn lazy(
        budget: &Budget,
        slots: u32,
        config: Config,
        blocking: Option<crate::blocking::Submitter>,
        buffers: Option<crate::runtime::ReceiveBuffers>,
        tickets: Option<driver::plan::Tickets>,
    ) -> Result<Self, Error> {
        let local = Local::new(budget, slots, Home::new(thread::current(), None))?;
        local.lazy.set(Some(super::owner::Lazy {
            config,
            blocking,
            buffers: buffers.map(|buffers| (buffers, budget.clone())),
            tickets,
        }));
        Ok(Self {
            local: Rc::try_new(local).map_err(|_| Error::Allocation)?,
        })
    }

    /// Gives the owner a timer storage, which `clock` drives, as `LocalOwner::use_timers` does.
    pub(crate) fn use_timers(&mut self, timers: Timers, clock: NativeClock) -> Result<(), TimeError> {
        self.local.use_timers(timers, clock)
    }

    /// Gives the owner its generator, from which it derives the generator of each caller of
    /// `task::generator`: the child of the one of the `runtime` with `label` and `index`.
    pub(crate) fn use_generator(&self, runtime: &Arc<ChaCha20Rng>, label: &'static [u8; 8], index: u64) {
        *self.local.generator.borrow_mut() = Some(Source {
            runtime: Arc::clone(runtime),
            label,
            index,
            own: None,
            next: 0,
        });
    }

    /// Makes this owner worker `lane` of `pool`: a push to the list of the worker wakes the root
    /// future of this owner, each park of this owner counts the worker parked, and a parked worker
    /// can harvest its driver while it does not use it. On Linux, its driver joins the readiness
    /// queue of the pool.
    ///
    /// # Errors
    ///
    /// The kernel refused the registration of the driver in the readiness queue.
    #[cfg(feature = "movable")]
    pub(crate) fn attach(&mut self, pool: &Arc<super::Pool>, lane: u32) -> io::Result<()> {
        #[cfg(linux_kernel)]
        if let (Some(queue), Some(driver)) = (pool.ready(), self.local.driver.borrow_mut().as_mut()) {
            driver.join(Arc::clone(queue), lane)?;
        }
        pool.attach(lane, Arc::clone(self.local.shared()));
        pool.gate(lane).publish(self.local.driver.as_ptr());
        let _set = self.local.worker.set((Arc::clone(pool), lane));
        Ok(())
    }

    /// The way of other threads to this owner.
    pub(crate) fn route(&self, budget: &Budget) -> super::Route {
        super::Route::new(self.local.shared(), budget)
    }

    /// The root future of a local worker, which only runs its tasks until its route closes.
    pub(crate) fn until_closed(&self) -> impl Future<Output = ()> + use<> {
        let shared = Arc::clone(self.local.shared());
        core::future::poll_fn(move |_| {
            if shared.table.is_closed() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
    }

    /// Runs the worker until its tasks end. Drive its I/O while another worker has tasks,
    /// up to the shared deadline. Neither the deadline nor teardown permits an early exit.
    ///
    /// # Errors
    ///
    /// As for [`RingOwner::block_on`].
    pub(crate) fn serve(self, active: Active<'_>, root: impl Future<Output = ()>) -> Result<Ended, Failure> {
        let lifecycle = self.local.lifecycle.get_or_init(|| active.lifecycle());
        // On failure, hand off movable work after local cleanup and before releasing this owner.
        #[cfg(feature = "movable")]
        let lane = core::mem::DropGuard::new(self.local.worker.get(), |worker| {
            if let Some((pool, lane)) = worker {
                pool.detach(*lane);
            }
        });
        let mut enter = Enter::new(&self.local);
        let mut drive = Drive {
            #[cfg(feature = "movable")]
            worker: self.local.worker.get().map(|(pool, lane)| (&**pool, *lane)),
            #[cfg(all(feature = "movable", linux_kernel))]
            events: driver::Events::new(),
            _pool: core::marker::PhantomData,
        };
        let output = self.local.block_on(pin!(root), &mut drive);
        #[cfg(feature = "movable")]
        self.local.withdraw();
        enter.ended = output.is_ok();
        output?;
        drop(enter);
        #[cfg(feature = "movable")]
        drop(lane);
        drop(active);
        let drain = *crate::sync::wait(&lifecycle.drain);
        let cancelled = self.local.cancelled.get();
        let mut driver = self.local.driver.take().expect("a worker starts with its driver");
        let needed = |driver: &Driver| driver.busy() || lifecycle.done.get().is_none();
        let mut expired = false;
        while needed(&driver) {
            let until = match drain {
                Drain::Until(until) if !until.remaining().is_zero() => Some(until),
                Drain::Now | Drain::Until(_) => {
                    expired = driver.busy();
                    break;
                }
                Drain::Unbounded => None,
            };
            // The turn can consume the last worker's wake. Check again before parking.
            if !driver.turn().map_err(Failure::Driver)?.more() && needed(&driver) {
                wait(&mut driver, until).map_err(Failure::Driver)?;
            }
        }
        let teardown = driver.teardown().map_err(Failure::Driver)?;
        Ok(Ended {
            cancelled,
            debt: teardown.cancelled(),
            kept: teardown.kept(),
            expired,
            #[cfg(linux_kernel)]
            detached: teardown.detached(),
            #[cfg(linux_kernel)]
            resets: teardown.resets(),
        })
    }

    /// Makes this thread the owner, and polls `root`, the tasks of the owner, and the driver until
    /// `root` gives its output, as `LocalOwner::block_on` does. Then it tears the driver down: it
    /// cancels each operation that the driver homes, drives it until each terminal event, and
    /// closes each resource that remains. The owner makes no other driver.
    ///
    /// # Errors
    ///
    /// A failure of the driver, or of its start. If it ends the loop, each live task ends with
    /// `OwnerFailed`. If the teardown fails, the output of `root` drops.
    pub(crate) fn block_on<F: Future>(&self, root: Pin<&mut F>) -> Result<F::Output, Failure> {
        let mut enter = Enter::new(&self.local);
        let output = self.local.block_on(
            root,
            &mut Drive {
                #[cfg(feature = "movable")]
                worker: None,
                #[cfg(all(feature = "movable", linux_kernel))]
                events: driver::Events::new(),
                _pool: core::marker::PhantomData,
            },
        );
        enter.ended = output.is_ok();
        let output = output?;
        // The slot stays borrowed through the teardown: a waker that the teardown calls and that asks
        // for the driver gets `InUse`.
        let mut slot = self.local.driver.borrow_mut();
        if let Some(driver) = slot.take() {
            // The report counts the operations that the teardown cancelled, which their futures saw.
            let _cancelled = driver.teardown().map_err(Failure::Driver)?;
        }
        Ok(output)
    }

    /// The owner for a later `block_on`, when the last one left nothing in it. Else the owner ends: its driver
    /// started, or a timer or a spawn that waits is still somewhere.
    pub(crate) fn rest(self) -> Option<Resting> {
        let lazy = self.local.lazy.take();
        let started = lazy.is_none();
        self.local.lazy.set(lazy);
        let unused = !started
            && Rc::strong_count(&self.local) == 1
            && (self.local.timers.borrow().as_ref()).is_none_or(|(timers, _)| timers.is_unused());
        unused.then_some(Resting(self))
    }
}

/// An owner between two calls of `block_on` on one thread.
pub(crate) struct Resting(RingOwner);

#[expect(
    unsafe_code,
    clippy::non_send_fields_in_send_ty,
    reason = "a resting owner has one pointer"
)]
// SAFETY: nothing else points to the owner ([`RingOwner::rest`]), so it moves whole. Another thread can only drop it.
unsafe impl Send for Resting {}

impl Resting {
    /// The owner, on the thread that made it.
    pub(crate) fn resume(self) -> Option<RingOwner> {
        self.0.local.shared().home.is_here().then_some(self.0)
    }
}

/// How long the operations of a worker can end by themselves after its tasks ended, before its
/// teardown cancels them ([`RingOwner::serve`]).
#[derive(Debug, Clone, Copy)]
pub(crate) enum Drain {
    /// No time: the teardown comes at once.
    Now,
    /// Until the deadline.
    Until(Until),
    /// Until each operation ended.
    Unbounded,
}

/// What the end of a worker did ([`RingOwner::serve`]).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Ended {
    /// The local tasks and queued factories that shutdown cancelled.
    pub(crate) cancelled: u32,
    /// The operations that still ran at the deadline, which the teardown cancelled.
    pub(crate) debt: u32,
    /// The children with `End::Keep` that still ran at the teardown.
    pub(crate) kept: u32,
    /// The deadline came while an operation still ran.
    pub(crate) expired: bool,
    /// The closes that returned while a zero-copy send of the stream waited for its release.
    #[cfg(linux_kernel)]
    pub(crate) detached: u32,
    /// The resets that ended the wait of such a stream for its peer.
    #[cfg(linux_kernel)]
    pub(crate) resets: u32,
}

/// Waits in `driver`, at most until `until`.
#[inline(always)]
fn wait(driver: &mut Driver, until: Option<Until>) -> io::Result<()> {
    // A detached stream at its drain limit needs a turn, which resets it.
    #[cfg(linux_kernel)]
    let until = earliest(until, driver.drain_until());
    driver.wait_in(until)
}

/// The earlier end of two waits.
#[cfg(linux_kernel)]
#[inline(always)]
fn earliest(first: Option<Until>, second: Option<Until>) -> Option<Until> {
    match (first, second) {
        (Some(first), Some(second)) if second.remaining() < first.remaining() => Some(second),
        (first, second) => first.or(second),
    }
}

/// Why the owner of a home that can have a ring failed.
#[derive(Debug)]
pub(crate) enum Failure {
    /// The driver did not start at its first use.
    Start(driver::Error),
    /// The driver failed.
    Driver(io::Error),
}

impl Drop for RingOwner {
    /// Detaches the ring of the home: a waker that the caller keeps holds no descriptor of it. The
    /// driver of a movable worker leaves the harvests first.
    fn drop(&mut self) {
        #[cfg(feature = "movable")]
        self.local.withdraw();
        self.local.shared().detach_ring();
    }
}

/// The work and the wait of a home that can have a ring: the driver of the owner, while it has
/// one, and else its thread.
struct Drive<'a> {
    /// The pool and the lane of a movable worker.
    #[cfg(feature = "movable")]
    worker: Option<(&'a super::Pool, u32)>,
    /// The events that this worker took from the readiness queue of its pool.
    #[cfg(all(feature = "movable", linux_kernel))]
    events: driver::Events,
    /// The lifetime of the pool, which a build with no pool has too.
    _pool: core::marker::PhantomData<&'a ()>,
}

impl Park for Drive<'_> {
    type Error = Failure;

    fn drive(&mut self, local: &Local) -> Result<(), Failure> {
        let mut driver = local.driver.borrow_mut();
        let Some(driver) = driver.as_mut() else {
            return self.check(local);
        };
        #[cfg(feature = "movable")]
        let _use = local.use_driver();
        self.harvest_given();
        #[cfg(all(feature = "movable", linux_kernel))]
        self.look(driver)?;
        driver.turn().map_err(Failure::Driver)?;
        self.end();
        Ok(())
    }

    fn check(&mut self, local: &Local) -> Result<(), Failure> {
        local.failure.take().map_or(Ok(()), |error| Err(Failure::Start(error)))
    }

    fn park(&mut self, local: &Local, until: Option<Until>, awaited: Awaited) -> Result<(), Failure> {
        let mut driver = local.driver.borrow_mut();
        let Some(driver) = driver.as_mut() else {
            drop(driver);
            self.check(local)?;
            let Ok(()) = Thread.park(local, until, awaited);
            return Ok(());
        };
        #[cfg(feature = "movable")]
        if let Some((pool, lane)) = self.worker {
            pool.looks(lane);
        }
        #[cfg(feature = "movable")]
        let _use = local.use_driver();
        self.harvest_given();
        #[cfg(all(feature = "movable", linux_kernel))]
        let mut waited = false;
        let turned = driver.turn_around(|driver| {
            #[cfg(all(feature = "movable", linux_kernel))]
            {
                waited = true;
            }
            // The work before the wait can wake a task. The home can have got its ring in this turn:
            // a wake that did not see the ring unparked the thread, so the next turn takes the list
            // and the root flag before a wait in the ring.
            if local.woken(awaited) || local.switched.take() {
                return Ok(());
            }
            #[cfg(feature = "movable")]
            if self.worker.is_some() {
                return self.park_worker(driver, until);
            }
            wait(driver, until)
        });
        turned.map_err(Failure::Driver)?;
        // A driver with more work does not wait, and its worker reads the readiness queue here.
        #[cfg(all(feature = "movable", linux_kernel))]
        if !waited {
            self.look(driver)?;
        }
        self.end();
        Ok(())
    }
}

impl Drive<'_> {
    /// Turns the driver of a busy worker that the monitor gave this worker. A failure of that turn
    /// comes again at the next turn of its owner.
    #[inline(always)]
    fn harvest_given(&self) {
        #[cfg(feature = "movable")]
        if let Some((pool, lane)) = self.worker {
            pool.harvest(lane, Driver::turn);
        }
    }

    /// Ends a drive or a park: a worker of a pool shares the tasks that it made ready.
    #[inline(always)]
    fn end(&self) {
        #[cfg(feature = "movable")]
        if let Some((pool, lane)) = self.worker {
            pool.drove(lane);
        }
    }

    /// The park of a worker of a pool. The worker counts itself parked only for this wait, so a
    /// balance wake of the pool goes to a worker that waits, not to one that harvests or runs a
    /// local task. It is out of line, so the park of a local worker stays short.
    #[cfg(feature = "movable")]
    #[inline(never)]
    fn park_worker(&mut self, driver: &mut Driver, until: Option<Until>) -> io::Result<()> {
        let Some((pool, lane)) = self.worker else {
            return Ok(());
        };
        if !pool.park(lane) {
            return Ok(());
        }
        #[cfg(linux_kernel)]
        let waited = if driver.reads_queue()
            && let Some(limit) = pool.sit(lane, driver::Events::MOST)
        {
            let waited = driver.lead(earliest(until, driver.drain_until()), &mut self.events, limit);
            pool.rise(lane, self.events.count(), limit);
            waited
        } else {
            wait(driver, until)
        };
        #[cfg(not(linux_kernel))]
        let waited = wait(driver, until);
        pool.unpark(lane);
        #[cfg(linux_kernel)]
        driver.publish(&mut self.events);
        // The driver of a busy worker that the monitor gave this worker, as in `drive`.
        pool.harvest(lane, Driver::turn);
        waited
    }

    /// A worker with work reads the readiness queue of its pool with no wait, when no other worker
    /// holds the seat.
    #[cfg(all(feature = "movable", linux_kernel))]
    #[inline(always)]
    fn look(&mut self, driver: &mut Driver) -> Result<(), Failure> {
        if let Some((pool, lane)) = self.worker
            && driver.reads_queue()
            && let Some(limit) = pool.sit(lane, driver::Events::MOST)
        {
            let looked = driver.look(&mut self.events, limit);
            pool.rise(lane, self.events.count(), limit);
            driver.publish(&mut self.events);
            looked.map_err(Failure::Driver)?;
        }
        Ok(())
    }
}

/// One use of the driver of a movable worker: no harvest holds the driver until its drop
/// ([`Gate`](super::gate::Gate)).
#[cfg(feature = "movable")]
struct Use<'a>(Option<&'a super::gate::Gate<Option<Driver>>>);

#[cfg(feature = "movable")]
impl Drop for Use<'_> {
    #[inline(always)]
    fn drop(&mut self) {
        if let Some(gate) = self.0 {
            gate.leave();
        }
    }
}

#[cfg(feature = "movable")]
impl Local {
    /// Enters the gate of the driver of a movable worker for one use, after the borrow of the
    /// driver. The owner of `block_on` has no gate.
    #[inline(always)]
    fn use_driver(&self) -> Use<'_> {
        Use(self.worker.get().map(|(pool, lane)| {
            let gate = pool.gate(*lane);
            gate.enter();
            gate
        }))
    }

    /// The driver of a movable worker leaves the harvests, before its teardown: a harvest that
    /// runs ends first, and a later one finds no driver.
    fn withdraw(&self) {
        if let Some((pool, lane)) = self.worker.get() {
            let gate = pool.gate(*lane);
            gate.publish(core::ptr::null_mut());
            gate.enter();
            gate.leave();
        }
    }
}

impl Local {
    /// Calls `f` with the driver of this owner and `value`, or gives `value` back. The owner of
    /// `block_on` makes its driver here the first time, and its home gets its ring. A driver that
    /// does not start fails the owner: the next turn gives its error (`Drive`). It is inline in each
    /// call of the driver: the access is a few loads, and a call costs a frame.
    #[inline(always)]
    pub(super) fn with_driver<V, R>(&self, value: V, f: impl FnOnce(&mut Driver, V) -> R) -> Result<R, V> {
        let Ok(mut slot) = self.driver.try_borrow_mut() else {
            return Err(value);
        };
        // After the borrow: a call in a use of the driver refuses above, and leaves the gate.
        #[cfg(feature = "movable")]
        let _use = self.use_driver();
        // The start is one call of its own: inline, each instance kept a stack frame for a driver.
        if slot.is_none() {
            self.start_driver(&mut slot);
        }
        match slot.as_mut() {
            Some(driver) => Ok(f(driver, value)),
            None => Err(value),
        }
    }

    /// Budget pressure at an admission of the driver of this owner (`Driver::relieve`). A driver
    /// that did not start has no detached stream, and a call in a use of the driver resets none.
    #[cfg(all(movable_io, linux_kernel))]
    pub(super) fn relieve(&self, amount: u64) {
        let Ok(mut slot) = self.driver.try_borrow_mut() else {
            return;
        };
        #[cfg(feature = "movable")]
        let _use = self.use_driver();
        if let Some(driver) = slot.as_mut() {
            driver.relieve(amount);
        }
    }

    /// Makes the driver of the owner of `block_on` in `slot`, at its first use, and gives its home
    /// the ring. A driver that does not start stores its failure, and `slot` stays empty.
    #[cold]
    #[inline(never)]
    fn start_driver(&self, slot: &mut Option<Driver>) {
        let Some(super::owner::Lazy {
            config,
            blocking,
            buffers,
            tickets,
        }) = self.lazy.take()
        else {
            return;
        };
        let started = Driver::new(config).and_then(|mut driver| {
            driver.use_tickets(tickets)?;
            // The budget charges the pool, and a refusal fails the owner as its driver would.
            if let Some((buffers, budget)) = buffers {
                buffers
                    .provide(&mut driver, &budget, LocalPool::new)
                    .map_err(|error| match error {
                        crate::runtime::WorkerError::Driver(error) => error,
                        other => driver::Error::System(io::Error::other(other)),
                    })?;
            }
            Ok(driver)
        });
        match started {
            Ok(mut driver) => {
                if let Some(submitter) = blocking {
                    driver.use_blocking(submitter);
                }
                self.shared().set_ring(driver.home());
                self.switched.set(true);
                *slot = Some(driver);
            }
            Err(error) => self.failure.set(Some(error)),
        }
    }
}

// Two attributes, so that Clippy sees the test module. The loom build runs only the exploration
// tests, and the driver tests that these use are not in it.
#[cfg(test)]
#[cfg(not(loom))]
mod tests;
