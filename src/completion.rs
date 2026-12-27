//! The completion entry of one operation slot: the home of the operation writes its resources and
//! its result, and the consumer of the operation, on any thread, takes them.
//!
//! One word, `state`, gives each of the two its turn:
//!
//! | Phase | Owner of the resources | Next phase |
//! | --- | --- | --- |
//! | `RUNNING` | The home, which keeps them while the kernel can use them | `READY` at the terminal event; or the home takes them back at the terminal event when the consumer ended its interest |
//! | `READY` | The consumer, which takes them with a change to `TAKEN`; or the home, which takes them back with a change to `EMPTY` after the consumer ended its interest | `TAKEN`, `EMPTY`, or `CLOSED` |
//! | `TAKEN` | The consumer | The next operation of the slot |
//! | `CLOSED` | Nobody: the driver ended | None |
//!
//! The upper 32 bits of `state` hold the generation of the operation, so a consumer of another
//! generation takes nothing. The operation table keeps the slot of an operation until its
//! consumer ended its interest, so the next operation starts only after the consumer is done.
//!
//! Orderings: the home writes the resources and the result, then sets `READY` with a release. The
//! consumer's change from `READY` to `TAKEN` acquires that release, so it reads both. The home's
//! change from `READY` and the consumer's change to `TAKEN` are both read-modify-write changes
//! from the one value `READY`, so only one of the two succeeds, and only that one takes the
//! resources. The waiter of the entry gives the wake: the home sets `READY` before it wakes, and
//! the consumer rechecks after it registers ([`crate::wait`]).

#[cfg(all(test, loom))]
mod explore;

use core::marker::PhantomData;
use core::mem::{DropGuard, ManuallyDrop};
use core::task::{Context, Poll, ready};

use crate::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use crate::sync::{MutPtr, UnsafeCell};
use crate::table::OpId;
use crate::wait::Waiter;

const EMPTY: u64 = 0;
const RUNNING: u64 = 1;
const READY: u64 = 2;
const TAKEN: u64 = 3;
const CLOSED: u64 = 4;
const PHASE: u64 = 0xFF;

/// The driver ended before the operation gave its result to its consumer, so the consumer gets
/// none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Gone;

/// The completion entry of one slot, with the resources `T` of its operation.
// The order of the fields and the alignment are stated: the phase, the result, and the waiter are
// on the first cache line of the entry, with the start of the resources, so an operation of a cold
// connection touches as few lines as it can.
#[repr(C, align(64))]
pub(crate) struct Entry<T> {
    state: AtomicU64,
    result: AtomicI32,
    waiter: Waiter,
    held: UnsafeCell<Option<T>>,
}

fn word(id: OpId, phase: u64) -> u64 {
    u64::from(id.generation()) << 32 | phase
}

impl<T> Entry<T> {
    pub(crate) fn new() -> Self
    where
        T: Send,
    {
        Self {
            state: AtomicU64::new(EMPTY),
            result: AtomicI32::new(0),
            held: UnsafeCell::new(None),
            waiter: Waiter::new(),
        }
    }

    /// The home starts the operation `id` of this slot, and makes its resources in the place that
    /// this gives ([`Place::fill`]). The table gave the slot to a new operation: the consumer of its
    /// last operation took its resources or ended, and no consumer of `id` exists yet. A consumer
    /// reads the resources only after it sees `READY`, which the home sets later with a release.
    #[inline(always)]
    pub(crate) fn start(&self, id: OpId) -> Place<'_, T> {
        self.state.store(word(id, RUNNING), Ordering::Release);
        self.place()
    }

    /// The place of the resources, for the one that the phase gives them to.
    #[inline(always)]
    fn place(&self) -> Place<'_, T> {
        Place {
            cell: self.held.get_mut(),
            entry: PhantomData,
        }
    }

    /// The home changes the resources of `id` while the operation runs: it alone owns them then.
    #[expect(unsafe_code, reason = "the home owns the cell while the operation runs")]
    #[inline(always)]
    pub(crate) fn update(&self, id: OpId, f: impl FnOnce(&mut Option<T>)) {
        debug_assert_eq!(self.state.load(Ordering::Relaxed), word(id, RUNNING));
        let cell = self.held.get_mut();
        // SAFETY: the phase is `RUNNING`, so only the home uses the cell, and only on its thread.
        f(unsafe { cell.deref() });
    }

    /// The home publishes the result of the terminal event of `id`, then wakes the consumer.
    pub(crate) fn publish(&self, id: OpId, result: i32) {
        self.result.store(result, Ordering::Relaxed);
        // Release: see the module docs.
        self.state.store(word(id, READY), Ordering::Release);
        self.waiter.wake();
    }

    /// The home publishes the result of the terminal event of `id`, whose consumer polls on the
    /// thread of the home through its driver ([`Entry::take_home`]): no waiter of the entry wakes.
    /// The `Release` keeps the phase a valid order for each later reader, such as the close.
    #[cfg(local_io)]
    pub(crate) fn publish_home(&self, id: OpId, result: i32) {
        self.result.store(result, Ordering::Relaxed);
        self.state.store(word(id, READY), Ordering::Release);
    }

    /// The consumer of `id` takes the result on the thread of the home, with exclusive access to
    /// its driver. Gives `Pending` while the operation runs, and [`Gone`] for another generation or
    /// an ended driver.
    #[cfg(local_io)]
    #[inline(always)]
    pub(crate) fn take_home(&self, id: OpId) -> Poll<Result<Taken<'_, T>, Gone>> {
        // The home publishes with the same exclusive access, also a harvest on another worker, whose
        // release of the driver gives the order. So this load needs none.
        let state = self.state.load(Ordering::Relaxed);
        if state == word(id, RUNNING) {
            return Poll::Pending;
        }
        if state != word(id, READY) {
            return Poll::Ready(Err(Gone));
        }
        self.state.store(word(id, TAKEN), Ordering::Relaxed);
        Poll::Ready(Ok(Taken {
            result: self.result.load(Ordering::Relaxed),
            place: self.place(),
        }))
    }

    /// After the terminal event of `id` and the end of interest of its consumer, the home takes
    /// back the resources, for the abandoned rule. A consumer that took them first keeps them, and
    /// then the home gets `None`.
    pub(crate) fn reclaim(&self, id: OpId) -> Option<T> {
        let state = self.state.load(Ordering::Relaxed);
        let ready = word(id, READY);
        let home = state == word(id, RUNNING)
            || (state == ready
                && self
                    .state
                    .compare_exchange(ready, word(id, EMPTY), Ordering::Acquire, Ordering::Relaxed)
                    .is_ok());
        if home { self.take() } else { None }
    }

    /// The driver ends: no consumer takes anything from now on, and each waiting consumer wakes
    /// and gets [`Gone`]. The resources of a running operation leak, because the kernel can still
    /// use them.
    pub(crate) fn close(&self) {
        let state = self.state.swap(CLOSED, Ordering::Acquire);
        match state & PHASE {
            READY => drop(self.take()),
            RUNNING => {
                let _leaked = ManuallyDrop::new(self.take());
            }
            _ => {}
        }
        self.waiter.wake();
    }

    /// Claims the ready slot, makes the output in place, and drops the remaining resources.
    /// The home can reuse the slot after the consumer ends its interest.
    #[expect(
        unsafe_code,
        reason = "the successful claim gives this consumer exclusive access until it ends interest"
    )]
    pub(crate) fn poll_take<R>(
        &self,
        cx: &Context<'_>,
        id: OpId,
        take: impl FnOnce(i32, &mut T) -> R,
    ) -> Poll<Result<R, Gone>> {
        let result = ready!(self.waiter.poll_wait(cx, || self.claim(id)))?;
        Poll::Ready(self.held.with_mut(|cell| {
            // SAFETY: the consumer claimed READY and still holds its interest.
            let held = unsafe { &mut *cell };
            let mut held = DropGuard::new(held, |held| *held = None);
            held.as_mut().map(|held| take(result, held)).ok_or(Gone)
        }))
    }

    /// The consumer of `id` ends its wait: no later wake reaches its waker.
    pub(crate) fn cancel_wait(&self) {
        self.waiter.cancel();
    }

    fn claim(&self, id: OpId) -> Option<Result<i32, Gone>> {
        let state = self.state.load(Ordering::Acquire);
        let ready = word(id, READY);
        if state == ready
            && self
                .state
                .compare_exchange(ready, word(id, TAKEN), Ordering::Acquire, Ordering::Acquire)
                .is_ok()
        {
            return Some(Ok(self.result.load(Ordering::Relaxed)));
        }
        (state != word(id, RUNNING)).then_some(Err(Gone))
    }

    /// Takes the resources out of the cell.
    #[expect(unsafe_code, reason = "the caller owns the cell by the phase that it changed")]
    fn take(&self) -> Option<T> {
        // SAFETY: each caller owns the cell: the home while `RUNNING`, and the one whose change
        // from `READY` succeeded.
        self.held.with_mut(|cell| unsafe { (*cell).take() })
    }
}

/// The resources of an operation in their slot, for the one that the phase gives them to: the home
/// at a start, or a consumer at the home after the result.
pub(crate) struct Place<'e, T> {
    cell: MutPtr<Option<T>>,
    entry: PhantomData<&'e Entry<T>>,
}

impl<T> Place<'_, T> {
    #[expect(unsafe_code, reason = "the phase gives the cell to the owner of this value")]
    #[inline(always)]
    pub(crate) fn held(&mut self) -> &mut Option<T> {
        // SAFETY: at a start, no consumer of the operation exists. After the result, only this
        // consumer took the slot: its future is at the home, and the slot frees after this value
        // drops. So no other access runs.
        unsafe { self.cell.deref() }
    }

    /// The empty resources of an operation that starts.
    #[inline(always)]
    pub(crate) fn fill(&mut self) -> &mut T
    where
        T: Default,
    {
        self.held().get_or_insert_default()
    }
}

/// The result of a home operation that ended, and its resources in their slot
/// ([`Entry::take_home`]). The drop of this value drops the resources that the consumer left. The
/// slot frees only after it, so the next operation finds the slot empty.
#[cfg(local_io)]
pub(crate) struct Taken<'e, T> {
    pub(crate) result: i32,
    pub(crate) place: Place<'e, T>,
}

#[cfg(local_io)]
impl<T> Drop for Taken<'_, T> {
    #[inline(always)]
    fn drop(&mut self) {
        *self.place.held() = None;
    }
}

impl<T> core::fmt::Debug for Entry<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Entry")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

// `Entry::new` asks for `T: Send`, so these two do not. The compiler proves the future of a user `Send` only to a
// limited depth, and each movable handle holds the entries of its driver.
#[expect(
    unsafe_code,
    clippy::non_send_fields_in_send_ty,
    reason = "the only constructor takes a `T` that is `Send`"
)]
// SAFETY: the cell holds a `T`, which is `Send`. The other fields are atomics and a waiter, which are `Send`.
unsafe impl<T> Send for Entry<T> {}

#[expect(unsafe_code, reason = "the phase word gives the cell to one owner at a time")]
// SAFETY: the cell holds a `T`, which is `Send`, and each access to it holds the phase that the
// module docs give: the home while `RUNNING`, and the one whose change from `READY` succeeded. The
// other fields are atomics and a waiter, which are `Sync`.
unsafe impl<T> Sync for Entry<T> {}
