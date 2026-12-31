//! The home of a task owner on a driver, and the closes that the drops of local resources record there. Only the
//! owners of `rsasync::task` and the types of `rsasync::local` (the `local` feature) use them.

use core::alloc::AllocError;

use super::{Consumer, Driver, Resource, Shared};
use crate::memory::{List, Space, reach};
use crate::sync::Arc;
use crate::table::OpId;

/// What a local type records at the home of its resource when it cannot reach the driver, in a turn
/// of the driver ([`Cleanup::post`]). The home keeps the records as it keeps the requests for its
/// operations, with an entry for each resource slot, so a record needs no free slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u64)]
pub(crate) enum Mark {
    /// The owner of the resource dropped it.
    Closed = 1,
    /// The local receive ended its wait.
    Reader = 1 << 1,
    /// The future of the send dropped.
    SendDropped = 1 << 2,
    /// The future of the send asked for a cancel.
    SendCancelled = 1 << 3,
}

/// A task of the local owner of a driver: its slot and its generation. A completion wakes it in the
/// cells of the owner of this thread ([`Waiter::wake`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LocalTask {
    pub(crate) slot: u32,
    pub(crate) generation: u64,
}

/// The waiter of a home operation ([`Consumer::Home`]), or of a local receive
/// of a stream that waits for its multishot receive with no operation.
#[derive(Debug, Default)]
pub(crate) enum Waiter {
    /// No consumer waits.
    #[default]
    None,
    /// The task that the local owner polled, with its own waker.
    Task(LocalTask),
    /// Another waker, such as the waker of a child future of a task.
    Waker(core::task::Waker),
}

impl Waiter {
    /// Records `task` when the waker of the poll is the task's own waker, and else a clone of
    /// `waker`, unless the waiter wakes it already.
    #[inline]
    pub(super) fn set(&mut self, task: Option<LocalTask>, waker: &core::task::Waker) {
        match (task, &*self) {
            (Some(task), _) => *self = Self::Task(task),
            (None, Self::Waker(old)) if old.will_wake(waker) => {}
            (None, _) => *self = Self::Waker(waker.clone()),
        }
    }

    /// Wakes the waiter now: a task goes to the ready queue of the owner of this thread, with no
    /// atomic change, also during a turn of its driver.
    #[inline]
    pub(crate) fn wake(self) {
        match self {
            Self::Task(task) => crate::task::wake_local(task),
            Self::Waker(waker) => waker.wake(),
            Self::None => {}
        }
    }
}

/// The consumers of the home operations of a driver: a waiter for each operation slot, whose room the
/// driver takes at its start, so a wake needs no allocation.
pub(super) struct Consumers {
    /// The consumer of each operation that starts now: at the home while a local type calls the
    /// driver.
    pub(super) consumer: Consumer,
    waiters: List<Waiter>,
}

impl Consumers {
    /// No waiter, for `operations` operation slots.
    pub(super) fn new(operations: usize, space: &mut Space) -> Result<Self, AllocError> {
        Ok(Self {
            consumer: Consumer::Any,
            waiters: space.room(operations)?,
        })
    }

    /// Records the waiter of the home operation `id` ([`Waiter::set`]).
    #[inline]
    pub(super) fn wait(&mut self, id: OpId, task: Option<LocalTask>, waker: &core::task::Waker) {
        if let Some(waiter) = reach(&mut self.waiters, id.index(), Waiter::default) {
            waiter.set(task, waker);
        }
    }

    /// Wakes the waiter of the home operation `id`, which ended.
    #[inline]
    pub(super) fn wake(&mut self, id: OpId) {
        if let Some(waiter) = self.waiters.get_mut(id.index() as usize).map(core::mem::take) {
            waiter.wake();
        }
    }

    /// Forgets the waiter of the operation `id`, whose consumer ended its interest.
    pub(super) fn clear(&mut self, id: OpId) {
        if let Some(waiter) = self.waiters.get_mut(id.index() as usize) {
            *waiter = Waiter::None;
        }
    }

    /// Wakes each waker that waits, at the end of the driver: its consumer then gets `Gone`.
    pub(super) fn end(&mut self) {
        for waiter in &mut self.waiters {
            if let Waiter::Waker(waker) = core::mem::take(waiter) {
                waker.wake();
            }
        }
    }
}

/// The home of a resource that a local type owns: the drop of the type closes the resource there.
#[derive(Debug)]
pub(crate) struct Cleanup {
    shared: Arc<Shared>,
    resource: Resource,
}

impl Cleanup {
    /// The home of `resource`, a resource of the driver with the state `shared`, for the local type
    /// that owns it.
    pub(crate) fn new(shared: &Arc<Shared>, resource: Resource) -> Self {
        assert_eq!(shared.driver, resource.driver);
        Self {
            shared: Arc::clone(shared),
            resource,
        }
    }

    /// The resource of the home.
    pub(crate) const fn resource(&self) -> Resource {
        self.resource
    }

    /// Records `mark` at the home. The caller runs on the thread of the home, whose owner turns its
    /// driver before it waits, and that turn applies the mark ([`Driver::take_closes`]). A home that
    /// ended closed the resource at its teardown, and nothing reads the record.
    pub(crate) fn post(&self, mark: Mark) {
        let id = OpId::new(self.resource.index(), self.resource.generation());
        self.shared.closes.post_bits(id, mark as u64);
    }
}

impl Driver {
    /// The home of `resource`, which this driver adopted, for the local type that owns it.
    pub(crate) fn cleanup(&self, resource: Resource) -> Cleanup {
        Cleanup::new(&self.shared, resource)
    }
}

impl Driver {
    /// The home of a task owner, which alone uses this driver from now on. A wake of the owner then makes a system
    /// call only during a wait ([`Sleep`](super::sleep::Sleep)).
    pub(crate) fn home(&mut self) -> Arc<Shared> {
        self.shared.sleep.run();
        #[cfg(linux_kernel)]
        {
            self.private = true;
        }
        Arc::clone(&self.shared)
    }

    /// Starts the close of the resource of `cleanup` with no operation, when this driver is its
    /// home. Gives `cleanup` back when it is not.
    pub(crate) fn close_dropped(&mut self, cleanup: Cleanup) -> Result<(), Cleanup> {
        if !Arc::ptr_eq(&cleanup.shared, &self.shared) {
            return Err(cleanup);
        }
        self.close_dropped_resource(cleanup.resource());
        Ok(())
    }

    /// Applies each mark that a local type recorded ([`Cleanup::post`]).
    #[inline(always)]
    pub(super) fn take_closes(&mut self) {
        // A load first: a turn with no record changes no shared line.
        if !self.shared.closes.is_empty() {
            self.apply_closes();
        }
    }

    /// The work of [`take_closes`](Self::take_closes) after a record.
    #[inline(never)]
    fn apply_closes(&mut self) {
        let closes = self.shared.closes.clone();
        closes.take_bits(|id, bits| {
            let resource = Resource::new(self.resources.driver, id.index(), id.generation());
            let has = |mark: Mark| bits & mark as u64 != 0;
            // A close ends the wait of a receive and the interest of a send too.
            if has(Mark::Closed) {
                self.close_dropped_resource(resource);
                return;
            }
            if has(Mark::Reader) {
                self.end_reading(resource).wake();
            }
            // A full queue asks again at the next turn.
            if has(Mark::SendCancelled) && self.cancel_record_send(resource).is_err() {
                closes.post_bits(id, Mark::SendCancelled as u64);
            }
            if has(Mark::SendDropped) {
                self.end_send(resource);
            }
        });
    }

    /// Calls `f` with this driver in the mode of a call of a local type: each operation that
    /// starts has its consumer at the home ([`Consumer::Home`]).
    pub(crate) fn home_call<R>(&mut self, f: impl FnOnce(&mut Self) -> R) -> R {
        let before = core::mem::replace(&mut self.consumers.consumer, Consumer::Home);
        let output = f(self);
        self.consumers.consumer = before;
        output
    }
}
