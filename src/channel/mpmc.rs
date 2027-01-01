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
//!   value first. The woken receiver then waits again. Among movable tasks that work for less than 0.5 µs
//!   with a value, one wake is for up to 4 values.
//!
//! # Cancellation
//!
//! - A drop of a [`SendFuture`] that waits drops its value, which was never sent.
//!   [`SendFuture::cancel`] gives the value back.
//! - A drop of a [`RecvFuture`] loses no value. If a value woke it, the drop wakes the next waiting
//!   receiver.
//! - A future that its owner forgets, for example with `mem::forget`, keeps its place. The value of a
//!   forgotten send can still be sent, and up to 4 values can wake a forgotten receive and no other one.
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
//! While no endpoint waits, a send or a receive takes its position with one atomic exchange, and it takes
//! no lock. A wait, a reservation and a close take one short lock. Then each operation takes it too,
//! until at most 8 operations in a row find no such state. When a movable task works for 0.5 to 4 µs with a
//! value, a receive looks again for some microseconds before it waits, and so does a send with at most 8 slots.
//! A close ends the search for room. Once the drain ends, a receive with poll budget left returns
//! [`Closed`] without a wake.
//!
//! No operation allocates. The place of a wait is in its future, so any number of tasks can wait. No
//! foreign code runs under the lock: no waker is cloned, woken, or dropped, and no value is dropped. When
//! the system stops a thread that holds the lock or moves a value, the other endpoints wait until that
//! thread runs again. They spin for some microseconds, and then sleep for a short time between two looks.
//!
//! A send that finds less than a quarter of the channel free spends more of the poll budget of its task. So a
//! task that sends faster than the receivers take yields its worker before the channel is full.

use core::fmt;
use core::future::Future;
use core::pin::Pin;
#[cfg(feature = "std")]
use core::pin::pin;
use core::task::{Context, Poll, Waker};

use super::ring::{Miss, Ring};
use super::{Closed, Error, ReserveError, SendError, TryRecvError, TrySendError};
use crate::capacity::{Budget, Permit};
use crate::coop::{self, Pace};
use crate::sync::{Arc, Guard, Mutex, PARK_US, arc_size, spin, try_arc};
#[cfg(feature = "std")]
use crate::wait::block;
use crate::wait::list::{Join, List, Node, serve};

/// The most values above the capacity: each is for a receiver that waits (module docs). With
/// 4 senders, 4 receivers, and one slot, 4 take 0.4 times the time of none, and 16 save no more.
const EXTRA: u32 = 4;
/// The most slots of a channel in which a send looks for a place before it waits. With more, the receivers have enough
/// values until a wake brings the sender back, and with 64, the looks took 14% of the time of the workers.
const SMALL: u32 = 8;
/// The operations in a row that need no lock, after which the next ones take none, while the tasks have little work.
/// With 2, a channel of 4 slots changed its form for each burst, which took 1.3 times the time. With 16, a channel of 16
/// slots took 1.2 times the time. A change costs little when the tasks work for longer.
const QUIET: u32 = 8;

struct Shared<T> {
    ring: Ring<T>,
    state: Mutex<State<T>>,
    _charge: Permit,
}

/// What the endpoints share under the lock. While the lock is free, a send waits only without room, and a receive only
/// while each value has a woken receiver ([`Shared::end_wait`]).
struct State<T> {
    /// The operations in a row that need no lock. At `QUIET`, the words of the ring have no mark, and `len` and `woken`
    /// tell nothing.
    quiet: u32,
    /// The values in the ring.
    len: u32,
    /// The slots of the reservations.
    reserved: u32,
    /// The receives whose wait ended, and that did not run since.
    woken: u32,
    senders: usize,
    receivers: usize,
    sends: List<Option<T>>,
    receives: List<()>,
    /// Where a waiting receive joins.
    join: Join,
}

impl<T> Shared<T> {
    /// Whether no value is left, and none can still come.
    fn ended(&self, state: &State<T>) -> bool {
        self.ring.closed() && state.len == 0 && state.reserved == 0
    }

    /// Takes the lock. From now on, each operation takes it.
    #[inline]
    fn lock(&self) -> Guard<'_, State<T>> {
        let mut state = self.state.lock();
        if state.quiet == QUIET {
            (state.quiet, state.len, state.woken) = (0, self.ring.hold(), 0);
        }
        state
    }

    /// Whether the channel has room for one more value.
    fn room(&self, state: &State<T>) -> bool {
        let wanted = state.woken + state.receives.len();
        state.len + state.reserved < self.ring.capacity() + wanted.min(EXTRA)
    }

    /// Takes `value` into the ring, if the channel has room for a new send, which passes no waiting one.
    fn add(&self, state: &mut State<T>, value: &mut Option<T>) -> bool {
        let free = state.sends.is_empty() && self.room(state);
        if free && let Some(value) = value.take() {
            self.push(state, value);
        }
        free
    }

    fn push(&self, state: &mut State<T>, value: T) {
        state.len += 1;
        self.ring.push(value);
    }

    fn take(&self, state: &mut State<T>) -> Option<T> {
        state.len = state.len.checked_sub(1)?;
        Some(self.ring.take())
    }

    /// Ends the first wait that the state permits to end, and gives its waker.
    fn end_wait(&self, state: &mut State<T>) -> Option<Waker> {
        if self.ring.closed()
            && let Some(((), waker)) = state.sends.end(|_| Some(()))
        {
            return Some(waker);
        }
        if !state.sends.is_empty()
            && self.room(state)
            && let Some((value, waker)) = state.sends.end(Option::take)
        {
            self.push(state, value);
            return Some(waker);
        }
        if state.receives.is_empty() {
            return None;
        }
        // A receiver with little work takes some values in one poll, before the next one would run.
        let each = if coop::pace() == Pace::Brief { EXTRA } else { 1 };
        if (state.len > state.woken * each || self.ended(state))
            && let Some(((), waker)) = state.receives.end(|()| Some(()))
        {
            state.woken += 1;
            return Some(waker);
        }
        None
    }

    /// Changes the state, and then ends each wait that the new state permits to end.
    #[inline]
    fn change<R>(&self, change: impl FnOnce(&mut State<T>) -> R) -> R {
        let mut state = self.lock();
        let result = change(&mut state);
        self.settle(state);
        result
    }

    /// Ends each wait that `state` permits to end, and frees the lock. After `QUIET` operations in a row that need no
    /// lock, or after one of a task that works for longer, the next ones take none.
    #[inline]
    fn settle(&self, mut state: Guard<'_, State<T>>) {
        if !(state.sends.is_empty() && state.receives.is_empty()) {
            state.quiet = 0;
            serve(&self.state, state, |state| self.end_wait(state));
        } else if !self.ring.closed() && state.reserved == 0 {
            state.quiet = if matches!(coop::pace(), Pace::Looks { .. } | Pace::Long { .. }) {
                QUIET
            } else {
                state.quiet + 1
            };
            if state.quiet == QUIET {
                self.ring.free();
            }
        }
    }
}

/// Makes a channel of `capacity` slots. It charges the slots and the shared state to `budget`, at
/// their size in memory, before it allocates. The charge ends when each endpoint has dropped.
///
/// ```
/// use core::num::NonZeroU64;
///
/// use rsasync::capacity::Budget;
/// use rsasync::channel::{Error, TryRecvError, mpmc};
///
/// let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
/// assert_eq!(mpmc::channel::<u64>(&budget, 0).unwrap_err(), Error::Zero);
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
pub fn channel<T>(budget: &Budget, capacity: u32) -> Result<(Sender<T>, Receiver<T>), Error> {
    with_join(budget, capacity, Join::Last)
}

/// [`channel`], in which each waiting receive joins the others at `join`. With [`Join::First`], a value
/// wakes the receiver that waited last, whose memory is the warmest.
pub(crate) fn with_join<T>(budget: &Budget, capacity: u32, join: Join) -> Result<(Sender<T>, Receiver<T>), Error> {
    if capacity == 0 {
        return Err(Error::Zero);
    }
    let slots = capacity.checked_add(EXTRA).ok_or(Error::TooLarge)?;
    let size = Ring::<T>::size(slots)
        .and_then(|size| size.checked_add(arc_size::<Shared<T>>()))
        .and_then(|size| u64::try_from(size).ok())
        .ok_or(Error::TooLarge)?;
    let charge = budget.reserve(size).map_err(Error::Budget)?;
    let ring = Ring::new(capacity, slots).map_err(|_| Error::Allocation)?;
    let shared = try_arc(Shared {
        ring,
        state: Mutex::new(State {
            quiet: QUIET,
            len: 0,
            reserved: 0,
            woken: 0,
            senders: 1,
            receivers: 1,
            sends: List::new(),
            receives: List::new(),
            join,
        }),
        _charge: charge,
    })
    .map_err(|_| Error::Allocation)?;
    Ok((Sender(Arc::clone(&shared)), Receiver(shared)))
}

/// A sending endpoint. A clone is one more sender of the channel, and allocates nothing. The drop of
/// the last sender closes the channel: the receivers get the values that are left, and then [`Closed`].
pub struct Sender<T>(Arc<Shared<T>>);

impl<T> Sender<T> {
    /// Sends `value` if a slot is free and the channel is open. Otherwise the value comes back.
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        let shared = &*self.0;
        let mut value = Some(value);
        if shared.ring.send(&mut value).is_ok() {
            return Ok(());
        }
        let closed = shared.change(|state| {
            let closed = shared.ring.closed();
            if !closed {
                shared.add(state, &mut value);
            }
            closed
        });
        match value {
            None => Ok(()),
            Some(value) if closed => Err(TrySendError::Closed(value)),
            Some(value) => Err(TrySendError::Full(value)),
        }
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
        block(|waker| match waker {
            None => send.as_mut().look(),
            waker => send.as_mut().step(waker.cloned()),
        })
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
        let capacity = self.0.ring.capacity();
        self.0.change(|state| {
            if slots > capacity {
                return Err(ReserveError::TooLarge);
            }
            if self.0.ring.closed() {
                return Err(ReserveError::Closed);
            }
            if !state.sends.is_empty() || state.len + state.reserved > capacity - slots {
                return Err(ReserveError::Full);
            }
            state.reserved += slots;
            Ok(())
        })?;
        Ok(Reservation {
            shared: &self.0,
            left: slots,
        })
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
            if state.senders == 0 {
                self.0.ring.close();
            }
        });
    }
}

opaque!(impl<T> Sender<T>);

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
    fn step(self: Pin<&mut Self>, waker: Option<Waker>) -> Poll<Result<(), SendError<T>>> {
        // SAFETY: as in `cancel`.
        let Self { shared, node } = unsafe { self.get_unchecked_mut() };
        if !node.take_end() {
            if waker.is_none() {
                match node.carried(|value| shared.ring.send(value)) {
                    Some(Ok(())) => return Poll::Ready(Ok(())),
                    Some(Err(Miss::Held)) => {}
                    Some(Err(Miss::Wait)) | None => return Poll::Pending,
                }
            }
            let mut guard = shared.lock();
            let state = &mut *guard;
            // The wait can have ended since the look above.
            let ended = node.take_end() || shared.ring.closed();
            if node.carried(|value| ended || shared.add(state, value)) != Some(true) {
                // The start of this wait ends no other one, and a look changes nothing.
                let _old = waker.map(|waker| {
                    state.quiet = 0;
                    // SAFETY: only this channel has a list for the node. The future is pinned, and its drop calls `leave`.
                    unsafe { state.sends.wait(node, Join::Last, waker) }
                });
                // The drop of the old waker comes after the end of the lock.
                drop(guard);
                return Poll::Pending;
            }
            shared.settle(guard);
        }
        // The channel took the value, or it closed.
        let left = node.carried(Option::take).flatten();
        Poll::Ready(left.map_or(Ok(()), |value| Err(SendError(value))))
    }

    /// A look at a full, open channel takes no lock.
    fn look(self: Pin<&mut Self>) -> Poll<Result<(), SendError<T>>> {
        if self.node.idle() && self.shared.ring.is_full() && !self.shared.ring.closed() {
            Poll::Pending
        } else {
            self.step(None)
        }
    }

    /// Joins the waiting sends. A task that works for some microseconds with a value first looks for a place for as long. It
    /// looks in this poll: with no place in the list between two polls, a later send could pass it.
    #[inline(never)]
    fn wait(mut self: Pin<&mut Self>, cx: &Context<'_>) -> Poll<Result<(), SendError<T>>> {
        if self.shared.ring.capacity() <= SMALL
            && self.node.idle()
            && coop::look(u8::MAX)
            && let ready @ Poll::Ready(_) = spin::<PARK_US, _>(|| self.as_mut().look())
        {
            return ready;
        }
        self.step(Some(cx.waker().clone()))
    }
}

impl<T> Future for SendFuture<'_, T> {
    type Output = Result<(), SendError<T>>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        coop::meet(cx, |cx| match self.as_mut().step(None) {
            Poll::Pending => self.wait(cx),
            ready => ready,
        })
    }
}

impl<T> Drop for SendFuture<'_, T> {
    fn drop(&mut self) {
        self.leave();
    }
}

opaque!(impl<T> SendFuture<'_, T>);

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
            self.shared.push(state, value);
            Ok(())
        })?;
        self.left -= 1;
        Ok(())
    }
}

impl<T> Drop for Reservation<'_, T> {
    fn drop(&mut self) {
        if self.left > 0 {
            self.shared.change(|state| state.reserved -= self.left);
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
        let shared = &*self.0;
        shared.ring.receive().or_else(|_| {
            shared.change(|state| match shared.take(state) {
                Some(value) => Ok(value),
                None if shared.ended(state) => Err(TryRecvError::Closed),
                None => Err(TryRecvError::Empty),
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
        block(|waker| match waker {
            None => receive.as_mut().look(),
            waker => receive.as_mut().step(waker.cloned()),
        })
    }

    /// The drain: later sends and reservations fail, and each waiting send ends with its value. The
    /// receivers still get each value that is in the channel or that a reservation sends.
    pub fn close(&self) {
        self.0.change(|_| self.0.ring.close());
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
        let last = self.0.change(|state| {
            state.receivers -= 1;
            if state.receivers == 0 {
                self.0.ring.close();
            }
            state.receivers == 0
        });
        // The values drop with the lock free.
        while last && self.0.change(|state| self.0.take(state)).is_some() {}
    }
}

opaque!(impl<T> Receiver<T>);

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
    fn step(self: Pin<&mut Self>, waker: Option<Waker>) -> Poll<Result<T, Closed>> {
        // SAFETY: nothing moves out of the future.
        let Self { shared, node } = unsafe { self.get_unchecked_mut() };
        if waker.is_none() {
            // While the node is in the list, the words have their mark.
            match shared.ring.receive() {
                Ok(value) => {
                    node.take_end();
                    return Poll::Ready(Ok(value));
                }
                Err(Miss::Held) if !shared.ring.is_empty() || shared.ring.closed() => {}
                Err(_) => return Poll::Pending,
            }
        }
        let mut guard = shared.lock();
        let state = &mut *guard;
        // `lock` can have started the count again after the end of this wait. With one less, a value only wakes one
        // receive too many.
        state.woken = state.woken.saturating_sub(node.take_end().into());
        let value = shared.take(state);
        let ready = value.is_some() || shared.ended(state);
        // The drop of a waker comes after the end of the lock.
        let _old = if ready {
            // SAFETY: only this channel has a list for the node.
            unsafe { state.receives.leave(node) }
        } else if let Some(waker) = waker {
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

    /// A look at an empty, open channel takes no lock and reads no word of the sends.
    #[cfg(feature = "std")]
    fn look(self: Pin<&mut Self>) -> Poll<Result<T, Closed>> {
        if self.shared.ring.is_ready() || self.shared.ring.closed() {
            self.step(None)
        } else {
            Poll::Pending
        }
    }

    /// Joins the waiting receives, or looks again in the next poll when the task works for some microseconds with a value.
    #[inline(never)]
    fn wait(self: Pin<&mut Self>, cx: &Context<'_>) -> Poll<Result<T, Closed>> {
        // With no place in the list, the operations of the channel still take no lock.
        if self.node.idle() && coop::look(1) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.step(Some(cx.waker().clone()))
    }
}

impl<T> Future for RecvFuture<'_, T> {
    type Output = Result<T, Closed>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let ring = &self.shared.ring;
        coop::take(
            cx,
            || !ring.has(EXTRA),
            |cx| match self.as_mut().step(None) {
                Poll::Pending => self.wait(cx),
                ready => ready,
            },
        )
    }
}

impl<T> Drop for RecvFuture<'_, T> {
    #[expect(unsafe_code, reason = "the node is in the list of this channel or in none")]
    fn drop(&mut self) {
        if !self.node.idle() {
            let (shared, node) = (self.shared, &mut self.node);
            // A value that woke this receive then wakes the next one.
            drop(shared.change(|state| {
                state.woken = state.woken.saturating_sub(node.take_end().into());
                // SAFETY: only this channel has a list for the node.
                unsafe { state.receives.leave(node) }
            }));
        }
    }
}

opaque!(impl<T> RecvFuture<'_, T>);

#[cfg(test)]
mod tests;

#[cfg(all(test, loom))]
mod explore;
