//! The bounded channel with any number of senders and receivers. Each value goes to one receiver.
//!
//! [`channel`] makes a [`Sender`] and a [`Receiver`], and a clone makes one more endpoint. With one
//! receiver, it is the channel of many senders to one owner (MPSC). With many receivers, it is a job
//! queue: they compete for the values. For one sender and one receiver, [`spsc`](super::spsc) moves a
//! long stream of values faster. To give each consumer its own stream, give each its own channel.
//!
//! ```
//! use core::num::NonZeroU64;
//! use std::thread;
//!
//! use rsasync::capacity::Budget;
//! use rsasync::channel::mpmc;
//!
//! type Error = Box<dyn core::error::Error + Send + Sync>;
//!
//! let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
//! let (jobs, receiver) = mpmc::channel::<u32>(&budget, 8)?;
//!
//! let workers: Vec<_> = [receiver.clone(), receiver.clone(), receiver]
//!     .into_iter()
//!     .map(|receiver| {
//!         thread::spawn(move || {
//!             // Each worker takes the next job, until the channel is closed and empty.
//!             let mut total = 0;
//!             while let Ok(job) = receiver.recv_blocking() {
//!                 total += job;
//!             }
//!             total
//!         })
//!     })
//!     .collect();
//!
//! for job in 1..=100 {
//!     jobs.send_blocking(job)?;
//! }
//! // The drop of the last sender closes the channel. The workers take the rest, and then end.
//! drop(jobs);
//!
//! let total: u32 = workers
//!     .into_iter()
//!     .map(|worker| worker.join().expect("a worker does not panic"))
//!     .sum();
//! // Each job went to exactly one worker.
//! assert_eq!(total, (1..=100).sum());
//! # Ok::<(), Error>(())
//! ```
//!
//! # Capacity
//!
//! The channel holds at most `capacity` values and reserved slots. Only a value for a receiver that
//! waits needs no free slot: up to 4 such values can be in the channel above its capacity, and its
//! charge has the room for them. So a sender and a receiver that take turns do not wait for each other
//! twice for each value, also at a capacity of 1.
//!
//! # Order
//!
//! The channel has one order. The receivers take the values in the order in which the channel accepted
//! them, so also in the order of the sends of each sender. Each receiver works on its own, so the
//! channel states no order in which the receivers handle the values.
//!
//! - The waiting sends are served first in, first out, in the order of their first polls. A receive
//!   that frees a slot moves the value of the first one into the channel, so that send is complete
//!   before its task runs. No later send passes a waiting one.
//! - Each value wakes the receiver that waits the longest. A receive that does not wait can take the
//!   value first. The woken receiver then waits again.
//!
//! # Cancellation
//!
//! - A drop of a [`SendFuture`] that waits drops its value, which was never sent.
//!   [`SendFuture::cancel`] gives the value back.
//! - A drop of a [`RecvFuture`] loses no value. If a value woke it, the drop wakes the next waiting
//!   receiver.
//! - A future that its owner forgets, for example with `mem::forget`, keeps its place. The value of a
//!   forgotten send can still be sent, and a value can wake a forgotten receive and no other one.
//!
//! # Close
//!
//! - The drop of the last sender closes the channel. The receivers get each value that is in the
//!   channel, and then [`Closed`].
//! - [`Receiver::close`], from any receiver, is the drain. Later sends and reservations fail, and each
//!   waiting send ends with its value. A [`Reservation`] can still send. The receivers get [`Closed`]
//!   when the channel is empty and no slot is reserved.
//! - The drop of the last receiver is the abort. It drops the values that are in the channel. Each
//!   later send fails with its value, also that of a [`Reservation`].
//!
//! # Cost
//!
//! A send or a receive that does not wait takes one short lock and allocates nothing. The place of a
//! wait is in its future, so any number of tasks can wait. No foreign code runs under the lock: no
//! waker is cloned, woken, or dropped, and no value is dropped. When the system stops a thread that
//! holds the lock, the other endpoints wait until that thread runs again. They spin for some
//! microseconds, and then sleep for a short time between two looks.

use core::alloc::Layout;
use core::fmt;
use core::future::Future;
use core::mem;
use core::pin::Pin;
#[cfg(feature = "std")]
use core::pin::pin;
use core::task::{Context, Poll, Waker};

use alloc::collections::VecDeque;

use super::{Closed, Refused, ReserveError, SendError, TryRecvError, TrySendError};
use crate::capacity::{Budget, Permit};
use crate::sync::{Arc, Guard, Mutex, arc_size, try_arc};
#[cfg(feature = "std")]
use crate::wait::block;
use crate::wait::list::{Join, List, Node, attempt, serve};

/// The most values above the capacity: each is for a receiver that waits (module docs). In the cell of
/// R806 with 4 senders, 4 receivers, and one slot, 4 take 0.4 times the time of none, and 16 save no
/// more.
const EXTRA: usize = 4;

struct Shared<T> {
    state: Mutex<State<T>>,
    _charge: Permit,
}

/// While the lock is free, a send waits only without room, and a receive only while each value has a
/// woken receiver ([`State::end_wait`]).
struct State<T> {
    values: VecDeque<T>,
    capacity: usize,
    /// The slots of the reservations.
    reserved: usize,
    /// The receives whose wait ended, and that did not run since.
    woken: usize,
    /// No new send or reservation can start.
    closed: bool,
    senders: usize,
    receivers: usize,
    sends: List<Option<T>>,
    receives: List<()>,
    /// Where a waiting receive joins.
    join: Join,
}

impl<T> State<T> {
    /// Whether the channel has room for one more value.
    fn room(&self) -> bool {
        let wanted = self.woken + usize::from(!self.receives.is_empty());
        self.values.len() + self.reserved < self.capacity + wanted.min(EXTRA)
    }

    /// Whether a new send can put its value in the channel. It does not pass a waiting one.
    fn free(&self) -> bool {
        self.sends.is_empty() && self.room()
    }

    /// Whether no value is left, and none can still come.
    fn ended(&self) -> bool {
        self.closed && self.values.is_empty() && self.reserved == 0
    }

    /// Ends the first wait that the state permits to end, and gives its waker.
    fn end_wait(&mut self) -> Option<Waker> {
        if self.closed
            && let Some(((), waker)) = self.sends.end(|_| Some(()))
        {
            return Some(waker);
        }
        if self.room()
            && let Some((value, waker)) = self.sends.end(|value| Some(value.take()))
        {
            self.values.extend(value);
            return Some(waker);
        }
        if (self.values.len() > self.woken || self.ended())
            && let Some(((), waker)) = self.receives.end(|()| Some(()))
        {
            self.woken += 1;
            return Some(waker);
        }
        None
    }
}

impl<T> Shared<T> {
    /// Changes the state, and then ends each wait that the new state permits to end.
    #[inline]
    fn change<R>(&self, change: impl FnOnce(&mut State<T>) -> R) -> R {
        let mut state = self.state.lock();
        let result = change(&mut state);
        self.settle(state);
        result
    }

    /// Ends each wait that `state` permits to end, and frees the lock.
    #[inline]
    fn settle(&self, state: Guard<'_, State<T>>) {
        if !(state.sends.is_empty() && state.receives.is_empty()) {
            serve(&self.state, state, State::end_wait);
        }
    }

    fn close(&self) {
        self.change(|state| state.closed = true);
    }
}

/// Makes a channel of `capacity` slots. It charges the slots and the shared state to `budget`, at
/// their size in memory, before it allocates. The charge ends when each endpoint has dropped.
///
/// ```
/// use core::num::NonZeroU64;
///
/// use rsasync::capacity::Budget;
/// use rsasync::channel::{Refused, TryRecvError, mpmc};
///
/// let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
/// assert_eq!(mpmc::channel::<u64>(&budget, 0).unwrap_err(), Refused::Zero);
///
/// let (sender, first) = mpmc::channel(&budget, 4)?;
/// let second = first.clone();
/// sender.try_send(1)?;
/// sender.try_send(2)?;
/// drop(sender);
/// // Each value goes to one receiver.
/// assert_eq!(first.try_recv(), Ok(1));
/// assert_eq!(second.try_recv(), Ok(2));
/// assert_eq!(first.try_recv(), Err(TryRecvError::Closed));
/// # Ok::<(), Box<dyn core::error::Error>>(())
/// ```
pub fn channel<T>(budget: &Budget, capacity: u32) -> Result<(Sender<T>, Receiver<T>), Refused> {
    with_join(budget, capacity, Join::Last)
}

/// [`channel`], in which each waiting receive joins the others at `join`. With [`Join::First`], a value
/// wakes the receiver that waited last, whose memory is the warmest.
pub(crate) fn with_join<T>(budget: &Budget, capacity: u32, join: Join) -> Result<(Sender<T>, Receiver<T>), Refused> {
    if capacity == 0 {
        return Err(Refused::Zero);
    }
    let capacity = usize::try_from(capacity).map_err(|_| Refused::TooLarge)?;
    let slots = capacity.checked_add(EXTRA).ok_or(Refused::TooLarge)?;
    let size = Layout::array::<T>(slots)
        .ok()
        .and_then(|slots| slots.size().checked_add(arc_size::<Shared<T>>()))
        .and_then(|size| u64::try_from(size).ok())
        .ok_or(Refused::TooLarge)?;
    let charge = budget.reserve(size).map_err(Refused::Budget)?;
    let mut values = VecDeque::new();
    values.try_reserve_exact(slots).map_err(|_| Refused::Allocation)?;
    let shared = try_arc(Shared {
        state: Mutex::new(State {
            values,
            capacity,
            reserved: 0,
            woken: 0,
            closed: false,
            senders: 1,
            receivers: 1,
            sends: List::new(),
            receives: List::new(),
            join,
        }),
        _charge: charge,
    })
    .map_err(|_| Refused::Allocation)?;
    Ok((Sender(Arc::clone(&shared)), Receiver(shared)))
}

/// A sending endpoint. A clone is one more sender of the channel, and allocates nothing. The drop of
/// the last sender closes the channel: the receivers get the values that are left, and then [`Closed`].
pub struct Sender<T>(Arc<Shared<T>>);

impl<T> Sender<T> {
    /// Sends `value` if a slot is free and the channel is open. Otherwise the value comes back.
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        self.0.change(|state| {
            if state.closed {
                return Err(TrySendError::Closed(value));
            }
            if !state.free() {
                return Err(TrySendError::Full(value));
            }
            state.values.push_back(value);
            Ok(())
        })
    }

    /// Gives a future that waits for a free slot and then sends `value`. The future holds the value
    /// until the send: a drop of the future drops it, and [`SendFuture::cancel`] gives it back. A
    /// closed channel gives the value back in [`SendError`].
    pub fn send(&self, value: T) -> SendFuture<'_, T> {
        SendFuture {
            shared: &self.0,
            node: Node::new(Some(value)),
        }
    }

    /// Waits on this thread for a free slot, and then sends `value`. A closed channel gives the value
    /// back.
    #[cfg(feature = "std")]
    pub fn send_blocking(&self, value: T) -> Result<(), SendError<T>> {
        let mut send = pin!(self.send(value));
        block(|waker| send.as_mut().step(waker.cloned()))
    }

    /// Reserves `slots` free slots, for sends that never wait and that a drain does not refuse. It
    /// refuses when fewer slots are free.
    ///
    /// ```
    /// use core::num::NonZeroU64;
    ///
    /// use rsasync::capacity::Budget;
    /// use rsasync::channel::{ReserveError, TrySendError, mpmc};
    ///
    /// let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
    /// let (sender, receiver) = mpmc::channel(&budget, 2)?;
    /// let mut reservation = sender.try_reserve(2)?;
    /// assert_eq!(sender.try_send(9), Err(TrySendError::Full(9)));
    ///
    /// // Each send of a reservation is in the channel at once.
    /// reservation.send(1)?;
    /// assert_eq!(receiver.try_recv(), Ok(1));
    /// // The drop gives back the slot that is left.
    /// drop(reservation);
    /// assert_eq!(sender.try_reserve(3).unwrap_err(), ReserveError::TooLarge);
    /// sender.try_reserve(2)?;
    /// # Ok::<(), Box<dyn core::error::Error>>(())
    /// ```
    pub fn try_reserve(&self, slots: u32) -> Result<Reservation<'_, T>, ReserveError> {
        self.0.change(|state| {
            let count = usize::try_from(slots).map_err(|_| ReserveError::TooLarge)?;
            if count > state.capacity {
                return Err(ReserveError::TooLarge);
            }
            if state.closed {
                return Err(ReserveError::Closed);
            }
            if !state.sends.is_empty() || state.values.len() + state.reserved + count > state.capacity {
                return Err(ReserveError::Full);
            }
            state.reserved += count;
            Ok(())
        })?;
        Ok(Reservation {
            shared: &self.0,
            left: slots,
        })
    }

    /// Closes the channel for each sender, as [`Receiver::close`] does.
    #[cfg(feature = "local")]
    pub(crate) fn close(&self) {
        self.0.close();
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.0.change(|state| state.senders += 1);
        Self(Arc::clone(&self.0))
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        self.0.change(|state| {
            state.senders -= 1;
            state.closed |= state.senders == 0;
        });
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender").finish_non_exhaustive()
    }
}

/// A send that waits for a free slot, from [`Sender::send`]. Pin it before you poll it, for example
/// with `.await` or `pin!`.
#[must_use = "a future does nothing unless you poll it"]
pub struct SendFuture<'a, T> {
    shared: &'a Shared<T>,
    /// It holds the value until the channel takes it.
    node: Node<Option<T>>,
}

impl<T> SendFuture<'_, T> {
    /// Stops the send, and gives the value back, or `None` when the value is in the channel.
    ///
    /// ```
    /// use core::num::NonZeroU64;
    /// use core::pin::pin;
    /// use core::task::{Context, Waker};
    ///
    /// use rsasync::capacity::Budget;
    /// use rsasync::channel::mpmc;
    ///
    /// let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
    /// let (sender, _receiver) = mpmc::channel(&budget, 1)?;
    /// sender.try_send(1)?;
    ///
    /// let mut send = pin!(sender.send(2));
    /// assert!(send.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
    /// // For example, a deadline came first.
    /// assert_eq!(send.cancel(), Some(2));
    /// # Ok::<(), Box<dyn core::error::Error>>(())
    /// ```
    #[expect(unsafe_code, reason = "the node of a pinned future does not move")]
    pub fn cancel(self: Pin<&mut Self>) -> Option<T> {
        // SAFETY: nothing moves out of the future but the value, which no pointer of a list needs.
        let this = unsafe { self.get_unchecked_mut() };
        this.leave();
        this.node.carried(Option::take).flatten()
    }

    #[expect(unsafe_code, reason = "the node is in the list of this channel or in none")]
    fn leave(&mut self) {
        if !self.node.idle() {
            // SAFETY: only this channel has a list for the node.
            drop(self.shared.change(|state| unsafe { state.sends.leave(&mut self.node) }));
        }
    }

    /// Sends the value, or waits with `waker`. With no waker, it only looks.
    #[expect(unsafe_code, reason = "the node of a pinned future joins the list")]
    fn step(self: Pin<&mut Self>, mut waker: Option<Waker>) -> Poll<Result<(), SendError<T>>> {
        // SAFETY: as in `cancel`.
        let Self { shared, node } = unsafe { self.get_unchecked_mut() };
        let mut guard = shared.state.lock();
        let state = &mut *guard;
        // SAFETY: only this channel has a list for the node.
        let ended = unsafe { state.sends.take_end(node) };
        let result = node.carried(|value| {
            if ended && value.is_none() {
                // The channel took the value during the wait.
                Some(Ok(()))
            } else if state.closed {
                value.take().map(|value| Err(SendError(value)))
            } else if state.free() {
                value.take().map(|value| {
                    state.values.push_back(value);
                    Ok(())
                })
            } else {
                None
            }
        });
        let result = result.flatten();
        // The drop of a waker comes after the end of the lock.
        let _old = if result.is_some() {
            None
        } else if let Some(waker) = waker.take() {
            // SAFETY: the future is pinned, and its drop calls `leave`.
            unsafe { state.sends.wait(node, Join::Last, waker) }
        } else {
            // A look that finds no room changes nothing that ends a wait.
            return Poll::Pending;
        };
        shared.settle(guard);
        result.map_or(Poll::Pending, Poll::Ready)
    }
}

impl<T> Future for SendFuture<'_, T> {
    type Output = Result<(), SendError<T>>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        crate::coop::poll(cx, |cx| attempt(cx, |waker| self.as_mut().step(waker)))
    }
}

impl<T> Drop for SendFuture<'_, T> {
    fn drop(&mut self) {
        self.leave();
    }
}

impl<T> fmt::Debug for SendFuture<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendFuture").finish_non_exhaustive()
    }
}

/// Free slots that a sender holds, from [`Sender::try_reserve`]. Its drop gives back the slots that are
/// left.
pub struct Reservation<'a, T> {
    shared: &'a Shared<T>,
    left: u32,
}

impl<T> Reservation<'_, T> {
    /// The slots that are left.
    pub const fn left(&self) -> u32 {
        self.left
    }

    /// Sends `value` in one of the slots. It never waits, and it works also after
    /// [`Receiver::close`]. The value comes back in [`TrySendError::Full`] when no slot is left, and in
    /// [`TrySendError::Closed`] when the last receiver dropped.
    pub fn send(&mut self, value: T) -> Result<(), TrySendError<T>> {
        if self.left == 0 {
            return Err(TrySendError::Full(value));
        }
        self.shared.change(|state| {
            if state.receivers == 0 {
                return Err(TrySendError::Closed(value));
            }
            state.reserved -= 1;
            state.values.push_back(value);
            Ok(())
        })?;
        self.left -= 1;
        Ok(())
    }
}

impl<T> Drop for Reservation<'_, T> {
    fn drop(&mut self) {
        if self.left > 0 {
            self.shared.change(|state| state.reserved -= self.left as usize);
        }
    }
}

impl<T> fmt::Debug for Reservation<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reservation")
            .field("left", &self.left)
            .finish_non_exhaustive()
    }
}

/// A receiving endpoint. A clone is one more receiver, which competes for the same values, and
/// allocates nothing. The drop of the last receiver is the abort: it drops the values that are in the
/// channel, and later sends fail.
pub struct Receiver<T>(Arc<Shared<T>>);

impl<T> Receiver<T> {
    /// Takes the next value, if one is ready.
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.0.change(|state| {
            state.values.pop_front().ok_or_else(|| {
                if state.ended() {
                    TryRecvError::Closed
                } else {
                    TryRecvError::Empty
                }
            })
        })
    }

    /// Gives a future that waits for the next value. It gives [`Closed`] when the channel is closed,
    /// and no value is left or can still come.
    pub fn recv(&self) -> RecvFuture<'_, T> {
        RecvFuture {
            shared: &self.0,
            node: Node::new(()),
        }
    }

    /// Waits on this thread for the next value. It gives [`Closed`] when the channel is closed, and no
    /// value is left or can still come.
    #[cfg(feature = "std")]
    pub fn recv_blocking(&self) -> Result<T, Closed> {
        let mut receive = pin!(self.recv());
        block(|waker| receive.as_mut().step(waker.cloned()))
    }

    /// The drain: later sends and reservations fail, and each waiting send ends with its value. The
    /// receivers still get each value that is in the channel or that a reservation sends.
    pub fn close(&self) {
        self.0.close();
    }
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        self.0.change(|state| state.receivers += 1);
        Self(Arc::clone(&self.0))
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        // The values drop with the lock free.
        drop(self.0.change(|state| {
            state.receivers -= 1;
            (state.receivers == 0).then(|| {
                state.closed = true;
                mem::take(&mut state.values)
            })
        }));
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver").finish_non_exhaustive()
    }
}

/// A receive that waits for a value, from [`Receiver::recv`]. A drop of the future takes no value. Pin
/// it before you poll it, for example with `.await` or `pin!`.
#[must_use = "a future does nothing unless you poll it"]
pub struct RecvFuture<'a, T> {
    shared: &'a Shared<T>,
    node: Node<()>,
}

impl<T> RecvFuture<'_, T> {
    /// Takes a value, or waits with `waker`. With no waker, it only looks.
    #[expect(unsafe_code, reason = "the node of a pinned future joins the list")]
    fn step(self: Pin<&mut Self>, mut waker: Option<Waker>) -> Poll<Result<T, Closed>> {
        // SAFETY: nothing moves out of the future.
        let Self { shared, node } = unsafe { self.get_unchecked_mut() };
        let mut guard = shared.state.lock();
        let state = &mut *guard;
        // SAFETY: only this channel has a list for the node.
        state.woken -= usize::from(unsafe { state.receives.take_end(node) });
        let value = state.values.pop_front();
        let ready = value.is_some() || state.ended();
        // The drop of a waker comes after the end of the lock.
        let _old = if ready {
            // SAFETY: only this channel has a list for the node.
            unsafe { state.receives.leave(node) }
        } else if let Some(waker) = waker.take() {
            // SAFETY: the future is pinned, and its drop calls `leave`.
            unsafe { state.receives.wait(node, state.join, waker) }
        } else {
            // A look that finds no value changes nothing that ends a wait.
            return Poll::Pending;
        };
        shared.settle(guard);
        if ready {
            Poll::Ready(value.ok_or(Closed))
        } else {
            Poll::Pending
        }
    }
}

impl<T> Future for RecvFuture<'_, T> {
    type Output = Result<T, Closed>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        crate::coop::poll(cx, |cx| attempt(cx, |waker| self.as_mut().step(waker)))
    }
}

impl<T> Drop for RecvFuture<'_, T> {
    #[expect(unsafe_code, reason = "the node is in the list of this channel or in none")]
    fn drop(&mut self) {
        if !self.node.idle() {
            let (shared, node) = (self.shared, &mut self.node);
            // A value that woke this receive then wakes the next one.
            // SAFETY: only this channel has a list for the node.
            drop(shared.change(|state| unsafe {
                state.woken -= usize::from(state.receives.take_end(node));
                state.receives.leave(node)
            }));
        }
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
