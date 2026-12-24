//! The one-shot channel: one value from one sender to one receiver, such as a reply, a join
//! result, or a startup outcome.
//!
//! [`channel`] makes a [`Sender`] and a [`Receiver`]. [`Sender::send`] takes the sender, so it
//! sends at most one value, and it never waits: the channel has room for the one value.
//!
//! ```
//! use core::num::NonZeroU64;
//! use std::thread;
//!
//! use rsasync::capacity::Budget;
//! use rsasync::channel::{Closed, oneshot};
//!
//! let budget = Budget::new(NonZeroU64::new(4096).unwrap());
//! let (sender, mut receiver) = oneshot::channel::<u32>(&budget)?;
//!
//! let worker = thread::spawn(move || sender.send(7));
//! assert_eq!(receiver.recv_blocking(), Ok(7));
//! assert!(worker.join().expect("the worker does not panic").is_ok());
//! // The one value is taken, and no other can come.
//! assert_eq!(receiver.recv_blocking(), Err(Closed));
//! # Ok::<(), rsasync::channel::Refused>(())
//! ```
//!
//! # One reply after the other
//!
//! A receiver can make its next sender when the last one ended. So a client that sends one request
//! after the other allocates and charges one time, and its later requests cannot fail for memory:
//!
//! ```
//! use core::num::NonZeroU64;
//! use std::thread;
//!
//! use rsasync::capacity::Budget;
//! use rsasync::channel::{mpmc, oneshot};
//!
//! let budget = Budget::new(NonZeroU64::new(4096).unwrap());
//! let (requests, inbox) = mpmc::channel::<(u32, oneshot::Sender<u32>)>(&budget, 4)?;
//! let server = thread::spawn(move || {
//!     while let Ok((value, reply)) = inbox.recv_blocking() {
//!         let _sent = reply.send(value * 2);
//!     }
//! });
//!
//! let mut answer = oneshot::Receiver::new(&budget)?;
//! for value in 1..=3 {
//!     let reply = answer.sender().expect("the last sender ended with its answer");
//!     requests.send_blocking((value, reply))?;
//!     assert_eq!(answer.recv_blocking(), Ok(value * 2));
//! }
//! drop(requests);
//! server.join().expect("the server does not panic");
//! # Ok::<(), Box<dyn core::error::Error>>(())
//! ```
//!
//! # Value ownership
//!
//! | Outcome | Owner of the value |
//! | --- | --- |
//! | [`Sender::send`] succeeds | The channel, until the receiver takes it or the receiver drops |
//! | [`Sender::send`] finds the receiver gone | The caller: [`SendError`] gives it back |
//! | The receiver drops, or makes its next sender, before it takes a sent value | The receiver drops the value |
//! | A [`RecvFuture`] drops | The channel keeps the value: a later receive takes it |
//!
//! A drop of the sender with no send closes the channel: a receive then gives [`Closed`]. After
//! the receiver took the value, a receive gives [`Closed`] too.
//!
//! The charge of the channel ends when both endpoints dropped.
//!
//! # Orderings
//!
//! One word, `state`, holds four flags: `VALUE`, `ENDED`, `STORED`, and `RECEIVER_GONE`. The endpoint
//! that ends last frees the shared state, on its own thread.
//!
//! - The sender ends with one change that sets `ENDED`, and `VALUE` after it wrote the slot. When no
//!   other flag was set, that change is its last access.
//! - When `STORED` was set, that change gives the waker cell to the sender. The sender takes the
//!   waker, and a store that clears `STORED` is its last access. Then it wakes the waker.
//! - When `RECEIVER_GONE` was set, the sender frees the shared state. A send then gives back its
//!   value, which no receive saw.
//! - The receiver holds the cell while `ENDED` and `STORED` are clear. It writes its waker, and then
//!   sets `STORED` with an exchange, which fails only on an end of the sender. To change a stored
//!   waker, it first clears `STORED` with an exchange.
//! - A receiver that finds both `ENDED` and `STORED` changes nothing until the store of the sender,
//!   which comes after a few instructions.
//! - Each last access of an endpoint is a `Release` change, and the other endpoint reads it with
//!   `Acquire` before it takes the value or frees the state. The exchange that sets `STORED` gives
//!   the waker to the sender in the same way.

use alloc::boxed::Box;
use core::alloc::AllocError;
use core::fmt;
use core::future::Future;
use core::mem::{ManuallyDrop, MaybeUninit};
use core::pin::Pin;
use core::ptr::NonNull;
use core::task::{Context, Poll, Waker};

use super::{Closed, Refused, SendError, TryRecvError};
use crate::capacity::{Budget, Permit};
use crate::sync::{
    UnsafeCell,
    atomic::{AtomicU32, Ordering, fence},
    pause,
};
#[cfg(feature = "std")]
use crate::wait::block;

/// The slot holds the sent value. The sender sets it with `ENDED`.
const VALUE: u32 = 1;
/// The sender ended: it sent its value, or it dropped with no send. While `STORED` is set too, it
/// still takes the waker. A new receiver has no sender, so it starts with this flag.
const ENDED: u32 = 1 << 1;
/// The receiver is gone.
const RECEIVER_GONE: u32 = 1 << 2;
/// The cell holds the waker of a waiting receive. The change that sets `ENDED` gives the cell to
/// the sender.
const STORED: u32 = 1 << 3;

struct Shared<T> {
    state: AtomicU32,
    /// The waker of a waiting receive. The flags of `state` give the cell to one endpoint at a
    /// time.
    waker: UnsafeCell<Option<Waker>>,
    slot: UnsafeCell<MaybeUninit<T>>,
    _charge: Permit,
}

impl<T> Shared<T> {
    /// Moves `value` into the slot.
    ///
    /// # Safety
    ///
    /// The slot is empty, and only the caller has access to it.
    #[expect(unsafe_code, reason = "the caller has the only access to the empty slot")]
    unsafe fn write(&self, value: T) {
        // SAFETY: only the caller has access to the slot.
        self.slot.with_mut(|slot| unsafe { (*slot).write(value) });
    }

    /// Moves the value out of the slot. The slot is then empty.
    ///
    /// # Safety
    ///
    /// The slot holds the value, and only the caller has access to it.
    #[expect(unsafe_code, reason = "the caller has the only access to the written slot")]
    unsafe fn take(&self) -> T {
        // SAFETY: the slot holds the value, and only the caller has access to it.
        self.slot.with(|slot| unsafe { (*slot).assume_init_read() })
    }

    /// Gives `f` the waker cell.
    ///
    /// # Safety
    ///
    /// The flags of `state` give the cell to the caller.
    #[expect(
        unsafe_code,
        reason = "the flags of the state word give the caller the only access to the cell"
    )]
    unsafe fn with_waker<R>(&self, f: impl FnOnce(&mut Option<Waker>) -> R) -> R {
        // SAFETY: the caller holds the cell, so no other access to it runs.
        self.waker.with_mut(|cell| f(unsafe { &mut *cell }))
    }
}

/// Ends the sender of `shared` with `ended`: `ENDED`, and `VALUE` when the slot holds a sent
/// value. Wakes a stored waker after the last access. When the receiver is gone, frees the shared
/// state, and gives back the value, which no receive saw.
///
/// # Safety
///
/// `shared` is the shared state of a sender that did not end, and the slot holds a value exactly
/// when `ended` has `VALUE`.
#[expect(
    unsafe_code,
    reason = "the state word gives the cell, and the last access, to one endpoint at a time"
)]
unsafe fn end<T>(shared: NonNull<Shared<T>>, ended: u32) -> Option<T> {
    // SAFETY: the sender did not end, so the shared state lives.
    let channel = unsafe { shared.as_ref() };
    // Each flag of `ended` is clear, so the addition sets it. Ordering: `Release` (module docs).
    let state = channel.state.fetch_add(ended, Ordering::Release);
    if state == 0 {
        // The receiver lives and does not wait: that change was the last access.
        return None;
    }
    // Ordering: reads the stored waker, or the last access of the receiver.
    fence(Ordering::Acquire);
    if state & RECEIVER_GONE == 0 {
        // SAFETY: the change set `ENDED` while `STORED` was set, so it gave the cell to the sender.
        let waker = unsafe { channel.with_waker(Option::take) };
        // Ordering: `Release` (module docs).
        channel.state.store(ended, Ordering::Release);
        if let Some(waker) = waker {
            waker.wake();
        }
        return None;
    }
    // SAFETY: the receiver is gone, and `VALUE` says that the slot holds the value.
    let value = (ended & VALUE != 0).then(|| unsafe { channel.take() });
    // SAFETY: the receiver is gone, and the slot is empty.
    unsafe { free(shared) };
    value
}

/// Frees the shared state `shared`, and so ends its charge. A waker in the cell drops with it.
///
/// # Safety
///
/// `shared` is from [`with_charge`], each other access to it ended, and the slot is empty.
#[expect(unsafe_code, reason = "the caller makes the last access")]
unsafe fn free<T>(shared: NonNull<Shared<T>>) {
    // SAFETY: `with_charge` made `shared` with `Box::leak`, and no access follows.
    drop(unsafe { Box::from_raw(shared.as_ptr()) });
}

/// A value that a sender wrote to its channel, and that the receiver does not see yet. The drop
/// shows the value to the receiver and wakes it, or drops the value when the receiver is gone, so
/// the sender frees other resources first. The owner of a task stages its outcome so, and a join
/// sees the outcome only after the memory, the charge, and the slot of the task are free.
#[cfg(feature = "local")]
pub(crate) struct Staged {
    /// The shared state of the channel, with no type.
    shared: NonNull<()>,
    /// [`deliver_staged`] of the type of the value.
    deliver: unsafe fn(NonNull<()>),
}

/// Ends the sender of the shared state `shared` of a channel of `T`, as a send does, and drops
/// the value when the receiver is gone.
///
/// # Safety
///
/// `shared` is the shared state of a channel of `T` whose sender wrote its slot and did not end.
#[cfg(feature = "local")]
#[expect(
    unsafe_code,
    reason = "the caller gives the shared state of a sender that wrote its slot"
)]
unsafe fn deliver_staged<T>(shared: NonNull<()>) {
    // SAFETY: see the contract.
    drop(unsafe { end(shared.cast::<Shared<T>>(), ENDED | VALUE) });
}

#[cfg(feature = "local")]
impl Drop for Staged {
    #[expect(unsafe_code, reason = "a `Staged` delivers its written value once, at its drop")]
    fn drop(&mut self) {
        // SAFETY: `stage` made `shared` and `deliver` from one channel whose slot it wrote, and
        // only this drop delivers it.
        unsafe { (self.deliver)(self.shared) };
    }
}

#[cfg(feature = "local")]
impl fmt::Debug for Staged {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Staged").finish_non_exhaustive()
    }
}

/// Makes a one-shot channel. It charges the shared state to `budget`, at its size in memory, before
/// it allocates. The charge ends when both endpoints dropped.
///
/// # Errors
///
/// [`Refused::Budget`] when the budget has fewer free units than the size of the shared state, and
/// [`Refused::Allocation`] when the allocator does not give it.
pub fn channel<T>(budget: &Budget) -> Result<(Sender<T>, Receiver<T>), Refused> {
    let receiver = Receiver::new(budget)?;
    Ok((receiver.start(), receiver))
}

/// The size of the shared state of a one-shot channel of `T`, which its charge pays for.
pub(crate) const fn size<T>() -> usize {
    size_of::<Shared<T>>()
}

/// Makes a one-shot channel whose shared state `charge` pays for. The caller reserved at least
/// [`size`] units for it. A refusal of the allocator ends the charge.
#[cfg(feature = "local")]
pub(crate) fn with_charge<T>(charge: Permit) -> Result<(Sender<T>, Receiver<T>), AllocError> {
    let receiver = Receiver::with_charge(charge)?;
    Ok((receiver.start(), receiver))
}

/// The sending endpoint. Its drop with no send closes the channel: a receive then gives
/// [`Closed`].
pub struct Sender<T> {
    /// The shared state. A send or a stage ends the sender with no drop.
    shared: NonNull<Shared<T>>,
}

impl<T> Sender<T> {
    /// Sends `value`, and ends the sender. It never waits.
    ///
    /// # Errors
    ///
    /// [`SendError`] with the value when the receiver is gone.
    #[expect(unsafe_code, reason = "before `ENDED`, only the sender has the slot")]
    pub fn send(self, value: T) -> Result<(), SendError<T>> {
        let shared = ManuallyDrop::new(self).shared;
        // SAFETY: the sender did not end, so the shared state lives. The slot is empty, and no
        // receive reads it before `ENDED`.
        unsafe { shared.as_ref().write(value) };
        // SAFETY: the sender did not end, and the slot holds the value.
        match unsafe { end(shared, ENDED | VALUE) } {
            Some(value) => Err(SendError(value)),
            None => Ok(()),
        }
    }
}

// `T: 'static`: a `Staged` names no lifetime, so it must not outlive data that the value borrows.
#[cfg(feature = "local")]
impl<T: 'static> Sender<T> {
    /// Writes `value` to the slot, and ends the sender. The receiver sees the value at the drop of
    /// the [`Staged`].
    #[expect(unsafe_code, reason = "before `ENDED`, only the sender has the slot")]
    pub(crate) fn stage(self, value: T) -> Staged {
        let shared = ManuallyDrop::new(self).shared;
        // SAFETY: as in `send`.
        unsafe { shared.as_ref().write(value) };
        Staged {
            shared: shared.cast(),
            deliver: deliver_staged::<T>,
        }
    }
}

impl<T> Drop for Sender<T> {
    #[expect(unsafe_code, reason = "a sender that drops did not end")]
    fn drop(&mut self) {
        // SAFETY: a send and a stage end the sender with no drop, so it did not end, and the slot
        // is empty.
        unsafe { end(self.shared, ENDED) };
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender").finish_non_exhaustive()
    }
}

/// The receiving endpoint. Its drop drops a sent value that it did not take, and a later send
/// gives its value back.
pub struct Receiver<T> {
    shared: NonNull<Shared<T>>,
}

impl<T> Receiver<T> {
    /// Makes a receiver with no sender, for the replies of one request after the other
    /// ([`Receiver::sender`]). It charges the shared state as [`channel`] does.
    ///
    /// # Errors
    ///
    /// As for [`channel`].
    pub fn new(budget: &Budget) -> Result<Self, Refused> {
        let charge = u64::try_from(size::<T>()).map_err(|_| Refused::TooLarge)?;
        let charge = budget.reserve(charge).map_err(Refused::Budget)?;
        Self::with_charge(charge).map_err(|_| Refused::Allocation)
    }

    fn with_charge(charge: Permit) -> Result<Self, AllocError> {
        let shared = Box::leak(Box::try_new(Shared {
            state: AtomicU32::new(ENDED),
            waker: UnsafeCell::new(None),
            slot: UnsafeCell::new(MaybeUninit::uninit()),
            _charge: charge,
        })?);
        Ok(Self {
            shared: NonNull::from(shared),
        })
    }

    #[expect(unsafe_code, reason = "a receiver keeps the shared state alive")]
    fn channel(&self) -> &Shared<T> {
        // SAFETY: the sender frees the shared state only after the drop of the receiver.
        unsafe { self.shared.as_ref() }
    }

    /// Makes the sender of the next value, in the memory of this channel. A sent value that no
    /// receive took drops.
    ///
    /// Gives `None` while the last sender lives, for example while a server still works on a request
    /// that the client gave up. Make a new channel then.
    pub fn sender(&mut self) -> Option<Sender<T>> {
        // Ordering: `Acquire` reads the last access of the sender (module docs).
        let state = self.channel().state.load(Ordering::Acquire);
        if state & ENDED == 0 {
            return None;
        }
        drop(self.take(state));
        Some(self.start())
    }

    /// Makes a sender. The last one left, and the slot is empty.
    fn start(&self) -> Sender<T> {
        // Ordering: `Relaxed`: the move of the sender to its thread orders this store.
        self.channel().state.store(0, Ordering::Relaxed);
        Sender { shared: self.shared }
    }

    /// Takes the value, with no wait.
    ///
    /// # Errors
    ///
    /// [`TryRecvError::Empty`] when no value is sent yet, and [`TryRecvError::Closed`] when the
    /// sender dropped with no send, or the receiver took the value.
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        // Ordering: `Acquire` reads the last access of the sender (module docs).
        let state = self.channel().state.load(Ordering::Acquire);
        if state & (ENDED | STORED) == ENDED {
            return self.take(state).map_err(|Closed| TryRecvError::Closed);
        }
        Err(TryRecvError::Empty)
    }

    /// Gives a future that waits for the value. It gives [`Closed`] when the sender dropped with
    /// no send, or the receiver took the value.
    pub fn recv(&mut self) -> RecvFuture<'_, T> {
        RecvFuture { receiver: self }
    }

    /// Waits on this thread for the value. It gives [`Closed`] when the sender dropped with no
    /// send, or the receiver took the value.
    #[cfg(feature = "std")]
    pub fn recv_blocking(&mut self) -> Result<T, Closed> {
        block(|waker| match waker {
            Some(waker) => self.poll_recv(&Context::from_waker(waker)),
            None => match self.try_recv() {
                Err(TryRecvError::Empty) => Poll::Pending,
                received => Poll::Ready(received.map_err(|_| Closed)),
            },
        })
    }

    /// The handshake of a waiting receive, for a future that holds the receiver. After a
    /// `Pending`, a future that drops before its result calls [`Receiver::unwait`], unless the
    /// receiver drops too.
    #[expect(unsafe_code, reason = "the state word gives the cell to one endpoint at a time")]
    pub(crate) fn poll_recv(&mut self, cx: &Context<'_>) -> Poll<Result<T, Closed>> {
        let channel = self.channel();
        // Ordering: `Acquire` reads the last access of the sender (module docs). Only the receiver
        // wrote a waker that it takes back, so the first exchange orders nothing on success.
        let mut state = channel.state.load(Ordering::Acquire);
        if state == STORED {
            let taken = channel
                .state
                .compare_exchange(STORED, 0, Ordering::Relaxed, Ordering::Acquire);
            state = taken.map_or_else(|now| now, |_| 0);
        }
        if state == 0 {
            // SAFETY: `ENDED` and `STORED` are clear, so the cell is the receiver's.
            unsafe {
                channel.with_waker(|cell| {
                    cell.get_or_insert_with(|| cx.waker().clone()).clone_from(cx.waker());
                });
            }
            match channel
                .state
                .compare_exchange(0, STORED, Ordering::Release, Ordering::Acquire)
            {
                Ok(_) => return Poll::Pending,
                Err(now) => {
                    state = now;
                    // SAFETY: the sender ended with `STORED` clear, so the cell stays the receiver's.
                    drop(unsafe { channel.with_waker(Option::take) });
                }
            }
        }
        Poll::Ready(self.take(state))
    }

    /// Ends the interest of a waiting receive that gave `Pending`: takes its waker back, unless the
    /// sender ended.
    #[expect(
        unsafe_code,
        reason = "the exchange that clears `STORED` gives the cell back to the receiver"
    )]
    pub(crate) fn unwait(&mut self) {
        let channel = self.channel();
        // Ordering: `Relaxed`, as for each take back. A failure takes nothing.
        if channel.state.load(Ordering::Relaxed) == STORED
            && channel
                .state
                .compare_exchange(STORED, 0, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            // SAFETY: the exchange cleared `STORED` with `ENDED` clear, so the cell is the
            // receiver's.
            drop(unsafe { channel.with_waker(Option::take) });
        }
    }

    /// Takes the value of the sender, which ended in `state`, or gives [`Closed`] when there is
    /// none.
    #[expect(unsafe_code, reason = "after the sender left, only the receiver has the slot")]
    fn take(&self, mut state: u32) -> Result<T, Closed> {
        let channel = self.channel();
        let mut round = 0;
        while state & STORED != 0 {
            // The sender leaves the waker cell after a few instructions.
            pause(round);
            round += 1;
            // Ordering: `Acquire` reads the last access of the sender (module docs).
            state = channel.state.load(Ordering::Acquire);
        }
        if state & VALUE == 0 {
            return Err(Closed);
        }
        // Ordering: `Relaxed`: only the receiver uses the word now.
        channel.state.store(ENDED, Ordering::Relaxed);
        // SAFETY: the sender left with `VALUE`, so the slot holds the value, and only the receiver
        // has it. The store above says that the slot is empty.
        Ok(unsafe { channel.take() })
    }
}

impl<T> Drop for Receiver<T> {
    #[expect(unsafe_code, reason = "the endpoint that ends last frees the shared state")]
    fn drop(&mut self) {
        self.unwait();
        let channel = self.channel();
        // Ordering: `Acquire` reads the last access of the sender (module docs).
        let mut state = channel.state.load(Ordering::Acquire);
        if state & ENDED == 0 {
            // Ordering: `Release` gives the last access of the receiver to the sender. `Acquire`, as
            // above.
            state = channel.state.fetch_add(RECEIVER_GONE, Ordering::AcqRel);
            if state & ENDED == 0 {
                // The sender frees the shared state at its end.
                return;
            }
        }
        let value = self.take(state);
        // SAFETY: the sender left, this receiver makes no access after it, and the slot is empty.
        unsafe { free(self.shared) };
        // The drop of a value can panic, so it comes last.
        drop(value);
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver").finish_non_exhaustive()
    }
}

#[expect(
    unsafe_code,
    reason = "the state word gives the slot and the cell to one endpoint at a time"
)]
// SAFETY: the endpoints move the value and a waker between threads, so `T` is `Send`. A shared
// endpoint gives no access to the shared state.
unsafe impl<T: Send> Send for Sender<T> {}

#[expect(unsafe_code, reason = "a shared sender gives no access to the shared state")]
// SAFETY: as for `Send`.
unsafe impl<T: Send> Sync for Sender<T> {}

#[expect(
    unsafe_code,
    reason = "the state word gives the slot and the cell to one endpoint at a time"
)]
// SAFETY: as for the sender.
unsafe impl<T: Send> Send for Receiver<T> {}

#[expect(unsafe_code, reason = "a shared receiver gives no access to the shared state")]
// SAFETY: as for the sender.
unsafe impl<T: Send> Sync for Receiver<T> {}

/// A waiting receive, from [`Receiver::recv`]. A drop of the future takes no value: a later
/// receive takes it.
#[must_use = "a future does nothing unless you poll it"]
pub struct RecvFuture<'a, T> {
    receiver: &'a mut Receiver<T>,
}

impl<T> Future for RecvFuture<'_, T> {
    type Output = Result<T, Closed>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        crate::coop::poll(cx, |cx| this.receiver.poll_recv(cx))
    }
}

impl<T> Drop for RecvFuture<'_, T> {
    fn drop(&mut self) {
        self.receiver.unwait();
    }
}

impl<T> fmt::Debug for RecvFuture<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecvFuture").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, loom))]
mod explore;
