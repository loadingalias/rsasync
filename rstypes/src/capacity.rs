//! Capacity permits, and the caller-owned budget that contains them.
//!
//! A [`Budget`] holds a fixed number of capacity units, for example bytes of memory. The caller
//! makes it and gives clones of it to the runtime, to each library, and to its own code. Thus all of
//! their charges come from one total. Each charge is a [`Permit`], which releases its units one
//! time: when it drops, or when [`Permit::release`] ends it. A permit can split, and its parts move
//! to other owners and threads. A [`Credit`] lets one worker or session charge many small amounts
//! with no update of the shared budget, and it returns its unused units in batches.
//!
//! Units are `u64` on every target, also on 32-bit targets, so a total never depends on the pointer
//! width.
//!
//! When too few units are free, [`Budget::reserve`] refuses, and [`Budget::acquire`] waits.
//!
//! ```
//! # extern crate rstypes as rsasync;
//! use core::num::NonZeroU64;
//!
//! use rsasync::capacity::{Budget, Exhausted, Permit};
//!
//! /// A library that charges the memory of each connection that it accepts.
//! struct Server {
//!     budget: Budget,
//! }
//!
//! impl Server {
//!     fn accept(&self) -> Result<Permit, Exhausted> {
//!         self.budget.reserve(16 * 1024)
//!     }
//! }
//!
//! // The application makes the one budget, and gives a clone to each library.
//! let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
//! let server = Server { budget: budget.clone() };
//! let cache = budget.clone(); // a second library
//!
//! let connection = server.accept()?;
//! let entry = cache.reserve(40 * 1024)?;
//! assert_eq!(budget.available(), 8 * 1024);
//!
//! // The next connection does not fit. The refusal tells what is free, and nothing changes.
//! let refused = server.accept().unwrap_err();
//! assert_eq!((refused.requested, refused.available), (16 * 1024, 8 * 1024));
//!
//! // A release makes the units free again, one time.
//! drop(entry);
//! connection.release();
//! assert_eq!(budget.available(), 64 * 1024);
//! # Ok::<(), Exhausted>(())
//! ```
//!
//! # Wait for units
//!
//! [`Budget::acquire`] waits for its units, and then gives their permit. A release gives its units
//! to the waiters and wakes them, so a wait has no timed retry. The wait works with any executor, and
//! it allocates nothing, so any number of tasks can wait. A state machine that polls by hand, such as
//! a connection, keeps an [`Acquirer`] between its polls. In a task of rsasync that used up its poll
//! budget, a poll wakes the task and gives `Pending`, with no wait in the order.
//!
//! ```
//! # extern crate rstypes as rsasync;
//! use rsasync::capacity::{AboveBound, Budget};
//!
//! /// Does the work of one connection when the budget has a unit for it.
//! async fn serve(connections: &Budget) -> Result<(), AboveBound> {
//!     let permit = connections.acquire(1).await?;
//!     // The work of the connection. The drop of the permit then gives the unit to the next waiter.
//!     drop(permit);
//!     Ok(())
//! }
//! ```
//!
//! A release never waits for another thread. A poll that starts a wait and a drop that stops one can
//! wait for a thread that changes the order of the waiters at that moment. That takes some tens of
//! nanoseconds, or until the system runs a stopped thread again. While an acquirer waits, a
//! reservation and [`Budget::available`] can wait in the same way. They can also wake a waiter, for
//! which a release gave the units at that moment.
//!
//! ## Order
//!
//! 1. Waiters are served first in, first out: in the order in which their waits started. A wait
//!    starts at its first poll.
//! 2. A release gives its units to the first waiter as soon as enough are free for it, then to the
//!    next one, and so on. It wakes these waiters and no other one. The units then belong to them: no
//!    other request can take them before the next poll of the waiter.
//! 3. A new wait goes behind each waiter in the order, also when its units are free. Thus smaller
//!    waits do not pass a large one. A new wait takes free units at once only when no waiter is in
//!    the order.
//! 4. A reservation that does not wait, such as [`Budget::reserve`] or a charge of a credit, takes
//!    free units at once, also when waiters are in the order. Thus a stream of small reservations
//!    that do not wait can delay a large waiter for as long as the stream continues.
//!
//! A wait for zero units ends at once, also when waiters are in the order.
//!
//! ## Cancellation
//!
//! A drop of the future or of the acquirer stops its wait. Units that a release gave to it go to the
//! next waiters, or they are free again. When it was the first waiter, the next one gets its units if
//! enough are free.
//!
//! A future or an acquirer that its owner forgets, for example with `mem::forget`, keeps its place or
//! the units that it got. The waiters behind a forgotten waiter then wait too.

use core::alloc::{AllocError, Layout};
use core::fmt;
use core::future::poll_fn;
use core::num::NonZeroU64;
use core::pin::pin;
use core::ptr::NonNull;

use crate::coop;
use crate::sync::atomic::{AtomicU64, Ordering, fence};
use crate::sync::{UnsafeCell, back_off, load_to_exchange, try_box, unbox};

mod order;

pub use order::{AboveBound, Acquirer};
use order::{Order, Wait};

/// The word of a budget from which a thread has the lock of the order of its acquirers.
const LOCKED: u64 = 1 << 62;

/// The word of a budget with no handle, no held unit, no waiter, and no lock: the state ends.
const LAST: u64 = 1 << 61;

/// The state of a budget, in one allocation. Its handles and its held units keep it alive.
///
/// # The word
///
/// The range of one number tells what the budget does:
///
/// | `word` | The order | The number |
/// | --- | --- | --- |
/// | up to [`LAST`] | No acquirer waits | The free units |
/// | up to [`LOCKED`] | An acquirer waits | `LOCKED` minus the units that the first acquirer lacks |
/// | from `LOCKED` | A thread has the lock | `LOCKED` plus the units that came since |
///
/// So a release is one addition, with no look at the word before it. When the addition gives the first
/// acquirer its last missing unit, the word reaches `LOCKED`. The thread of the release then has the
/// lock, and it gives the units to the order. A look after the addition cannot replace this: another
/// thread can free the state directly after a change of `word`. So the owner of a share uses nothing of
/// the state after the change that gives its share up, unless that change took the lock.
///
/// # The lock of the order
///
/// The holder of the lock has the order of the acquirers, and all free units. An acquirer that joins or
/// leaves the order takes the lock, and it waits while another thread has it. While an acquirer waits,
/// a reservation does the same, because the free units are what the first acquirer waits for minus what
/// it lacks. A release never waits: while a thread has the lock, it adds its units and leaves.
///
/// The holder gives units to the first acquirers while they are enough. Then it frees the lock with one
/// addition, which gives the rest back. If units came meanwhile that complete the need of the first
/// acquirer, the word stays at `LOCKED` or above. Then the holder still has the lock, and it goes on.
///
/// Thus while the lock is free, too few units are free for the first acquirer.
///
/// # The last use
///
/// A permit counts no reference: the units that it holds are its share of the state. A permit of zero
/// units holds no share, so it never uses the state.
///
/// - While a handle exists, the free units are at most the bound, which is below `LAST`.
/// - The drop of the last handle adds `LAST - bound`. From then on, the free units are `LAST` minus the
///   held units.
/// - The change that gives exactly `LAST` is the last use, and it frees the state.
///
/// Each acquirer in the order has a handle or borrows one. So the last handle goes while no acquirer
/// waits, but another thread can have the lock then. The exception is a forgotten future of
/// [`Budget::acquire`], which borrows its handle. Its word never gives `LAST`, so the state leaks with
/// the future.
///
/// # Orderings
///
/// Each change of `word` is a read-modify-write, so the changes have one total order, and each one
/// continues the release sequence of the changes before it. A change that gives units or the lock up
/// is `Release`, and a change that takes them is `Acquire`, or an `Acquire` fence follows it. So each use
/// of units before their release happens before each use after a new reservation of them, and each
/// holder of the lock sees the order of the holder before it. The `Acquire` fence of the last use reads
/// each change that gave a share up. Thus each access to the state happens before its end. The handles
/// do the same with their count.
struct State {
    /// The free units, the wait of the first acquirer, or the lock (type docs).
    word: AtomicU64,
    /// The handles: each [`Budget`], also those in the credits and the acquirers. A count of 64 bits
    /// cannot overflow: one clone each nanosecond takes 584 years.
    handles: AtomicU64,
    bound: AtomicU64,
    /// The acquirers that wait. Only the holder of the lock uses it.
    order: UnsafeCell<Order>,
}

impl State {
    /// Gives back units that the caller holds.
    ///
    /// # Safety
    ///
    /// The caller holds `amount` units of the state, at least one. This call ends its hold.
    #[inline]
    #[expect(unsafe_code, reason = "the held units keep the state alive")]
    unsafe fn give(state: NonNull<Self>, amount: u64) {
        // SAFETY: the held units keep the state alive until the addition below gives them back. The
        // reference is only to the word, so nothing borrows the state when another thread frees it.
        let word = unsafe { &(*state.as_ptr()).word };
        let after = word.fetch_add(amount, Ordering::Release) + amount;
        if after >= LAST {
            // SAFETY: this addition gave `after`.
            unsafe { Self::given(state, after, amount) }
        }
    }

    /// Frees the state.
    ///
    /// # Safety
    ///
    /// The caller made the change of the word that gave [`LAST`].
    #[cold]
    #[expect(unsafe_code, reason = "the last use owns the state")]
    unsafe fn end(state: NonNull<Self>) {
        // Ordering: `Acquire` reads each change that gave a share up (type docs).
        fence(Ordering::Acquire);
        // SAFETY: no handle, no held unit, no waiter, and no lock is left, so this is the only access
        // to the state, and each earlier one happens before it. `Budget::try_new` made the allocation.
        let state = unsafe { unbox(state) };
        assert!(
            state.word.into_inner() == LAST && state.handles.into_inner() == 0,
            "a budget ends with no handle and no held unit"
        );
    }
}

/// A pointer to the state of a budget, in a handle or with held units.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Shared(NonNull<State>);

#[expect(unsafe_code, reason = "each thread can use and free the state")]
// SAFETY: its atomic words order each use of the state, and its last use can free it on each thread.
unsafe impl Send for Shared {}

#[expect(unsafe_code, reason = "a shared pointer gives only shared access to the state")]
// SAFETY: as for `Send`.
unsafe impl Sync for Shared {}

/// A caller-owned budget of capacity units. Each clone shares the same units.
///
/// The bound is not zero. A reservation of zero units gives an empty permit, also when no unit is
/// free.
pub struct Budget {
    state: Shared,
}

/// A refusal: the source has fewer units than the request. A refusal changes nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Exhausted {
    /// The units that the request asked for.
    pub requested: u64,
    /// The units that were free in the source when it refused.
    pub available: u64,
}

impl fmt::Display for Exhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the request needs {} capacity units, but only {} are free",
            self.requested, self.available
        )
    }
}

impl core::error::Error for Exhausted {}

impl Budget {
    /// The bytes of the one allocation of a budget, which a charge of a budget counts.
    pub const ALLOCATION_BYTES: u64 = size_of::<State>() as u64;

    /// Makes a budget of `bound` units, all of them free. A bound above 2^61 - 1 counts as 2^61 - 1.
    pub fn new(bound: NonZeroU64) -> Self {
        Self::try_new(bound).unwrap_or_else(|AllocError| alloc::alloc::handle_alloc_error(Layout::new::<State>()))
    }

    /// Makes a budget as [`Budget::new`] does, for a path that can refuse: a refusal of the
    /// allocator gives `AllocError`.
    pub fn try_new(bound: NonZeroU64) -> Result<Self, AllocError> {
        let bound = bound.get().min(LAST - 1);
        let state = try_box(State {
            word: AtomicU64::new(bound),
            handles: AtomicU64::new(1),
            bound: AtomicU64::new(bound),
            order: UnsafeCell::new(Order::new()),
        })?;
        Ok(Self { state: Shared(state) })
    }

    #[inline]
    #[expect(unsafe_code, reason = "a handle keeps the state alive")]
    const fn state(&self) -> &State {
        // SAFETY: this handle keeps the state alive.
        unsafe { self.state.0.as_ref() }
    }

    /// The number of units in the budget.
    pub fn bound(&self) -> u64 {
        // Ordering: `Relaxed`: the word orders the units.
        self.state().bound.load(Ordering::Relaxed)
    }

    /// Lowers the bound to `bound` units, for an owner that learns it after the first charges. A bound that is not
    /// lower changes nothing. Call it before the first wait: a wait for more than the new bound never ends.
    ///
    /// # Errors
    ///
    /// [`Exhausted`], with the units that the owners hold, when they are more than `bound`. The bound then stays.
    #[doc(hidden)]
    pub fn lower(&self, bound: NonZeroU64) -> Result<(), Exhausted> {
        let less = self.bound().saturating_sub(bound.get());
        let mut gone = self.reserve(less).map_err(|refused| Exhausted {
            requested: self.bound().saturating_sub(refused.available),
            available: bound.get(),
        })?;
        // The bound loses exactly the units that this call took, also while another call lowers it.
        self.state().bound.fetch_sub(less, Ordering::Relaxed);
        gone.amount = 0;
        Ok(())
    }

    /// The number of free units now. Other owners can change it at any time.
    pub fn available(&self) -> u64 {
        // No budget has so many units, and the refusal tells how many are free.
        self.reserve(u64::MAX)
            .map_or_else(|refused| refused.available, |all| all.amount)
    }

    /// Reserves `amount` units, or refuses if fewer are free.
    #[inline]
    pub fn reserve(&self, amount: u64) -> Result<Permit, Exhausted> {
        self.reserve_between(amount, amount)
    }

    /// Waits for `amount` units, in the order of the waits, and then gives their permit (see
    /// [Wait for units](self#wait-for-units)). A wait for zero units ends at once.
    ///
    /// ```
    /// # extern crate rstypes as rsasync;
    /// use core::num::NonZeroU64;
    /// use core::pin::pin;
    /// use core::task::{Context, Poll, Waker};
    ///
    /// use rsasync::capacity::Budget;
    ///
    /// // A budget of 8 connections.
    /// let connections = Budget::new(NonZeroU64::new(8).unwrap());
    /// let held = connections.reserve(8)?;
    ///
    /// // An async function awaits the future. This example polls it by hand.
    /// let mut wait = pin!(connections.acquire(2));
    /// let mut cx = Context::from_waker(Waker::noop());
    /// assert!(wait.as_mut().poll(&mut cx).is_pending());
    ///
    /// // The release gives 2 units to the waiter and wakes it. Its next poll gives the permit.
    /// drop(held);
    /// let Poll::Ready(Ok(permit)) = wait.as_mut().poll(&mut cx) else { panic!("the units are free") };
    /// assert_eq!((permit.amount(), connections.available()), (2, 6));
    /// # Ok::<(), rsasync::capacity::Exhausted>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`AboveBound`] when `amount` is above the bound of the budget: no release can make the wait
    /// end.
    pub async fn acquire(&self, amount: u64) -> Result<Permit, AboveBound> {
        let wait = pin!(Wait::new(self));
        poll_fn(|cx| coop::meet(cx, |cx| wait.as_ref().poll(cx, amount))).await
    }

    /// Makes an acquirer: a wait for units that a state machine keeps between its polls.
    pub fn acquirer(&self) -> Acquirer {
        Acquirer::new(self.clone())
    }

    /// Makes an empty credit that keeps at most `idle_bound` idle units.
    pub fn credit(&self, idle_bound: u64) -> Credit {
        Credit {
            held: self.permit(0),
            budget: self.clone(),
            charged: 0,
            idle_bound,
        }
    }

    /// Makes the permit of `amount` units that the caller took from the word.
    #[inline]
    const fn permit(&self, amount: u64) -> Permit {
        Permit {
            state: self.state,
            amount,
        }
    }

    /// Reserves as many free units as possible, up to `max`, but at least `min`. Refuses, and
    /// reserves none, if fewer than `min` are free.
    #[inline]
    fn reserve_between(&self, min: u64, max: u64) -> Result<Permit, Exhausted> {
        if max == 0 {
            return Ok(self.permit(0));
        }
        let word = &self.state().word;
        let mut round = 0;
        loop {
            let free = load_to_exchange(word);
            if free >= LAST {
                return self.reserve_in_order(min, max);
            }
            if free < min {
                return Err(Exhausted {
                    requested: min,
                    available: free,
                });
            }
            let amount = free.min(max);
            // Ordering: the compare and exchange is one atomic update, so two owners cannot take the
            // same units. `Acquire` on success pairs with the `Release` of a release ([`State`]).
            if word
                .compare_exchange_weak(free, free - amount, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                return Ok(self.permit(amount));
            }
            back_off(round);
            round += 1;
        }
    }

    /// Reserves `amount` units as a new wait does: only when no acquirer waits. Zero units need no
    /// place in the order.
    #[inline]
    fn reserve_first(&self, amount: u64) -> Option<Permit> {
        // Ordering: `Relaxed`: an old value only selects the order, and the holder of its lock looks at
        // the free units again.
        if amount > 0 && self.state().word.load(Ordering::Relaxed) >= LAST {
            return None;
        }
        self.reserve(amount).ok()
    }
}

impl Clone for Budget {
    fn clone(&self) -> Self {
        // Ordering: `Relaxed`: this handle, not the change, orders the uses of the new one.
        self.state().handles.fetch_add(1, Ordering::Relaxed);
        Self { state: self.state }
    }
}

impl Drop for Budget {
    #[expect(unsafe_code, reason = "the handle, and then the word, keep the state alive")]
    fn drop(&mut self) {
        let state = self.state.0;
        // SAFETY: this handle keeps the state alive until this change ends it. As in `State::give`,
        // the reference is only to the count.
        // Ordering: `Release` orders the uses of this handle before the last use.
        if unsafe { &(*state.as_ptr()).handles }.fetch_sub(1, Ordering::Release) != 1 {
            return;
        }
        // Ordering: `Acquire` reads the drop of each other handle, so the change of the word below
        // publishes their uses too.
        fence(Ordering::Acquire);
        // SAFETY: the word of a budget is below `LAST` until the change below, so the state is alive.
        let (word, bound) = unsafe { (&(*state.as_ptr()).word, &(*state.as_ptr()).bound) };
        let rest = LAST - bound.load(Ordering::Relaxed);
        if word.fetch_add(rest, Ordering::Release) + rest == LAST {
            // SAFETY: this change gave `LAST`.
            unsafe { State::end(state) }
        }
    }
}

impl fmt::Debug for Budget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Budget")
            .field("bound", &self.bound())
            .field("available", &self.available())
            .finish()
    }
}

/// Units that one owner holds from a budget.
///
/// A permit releases its units one time, when it drops or when [`release`](Self::release) ends
/// it. It can move to a different owner or thread, and it then releases there. A part that
/// [`split`](Self::split) gives is a separate permit: it releases its own units, also after the
/// permit that it came from drops.
///
/// The units keep the budget alive, so a permit counts no reference: a split or a move changes nothing
/// that other threads share.
pub struct Permit {
    /// The state is alive only while `amount` is not zero.
    state: Shared,
    amount: u64,
}

impl Permit {
    /// The number of units that the permit holds.
    pub fn amount(&self) -> u64 {
        self.amount
    }

    /// Moves `amount` of the units into a new permit, or refuses if the permit holds fewer.
    #[inline]
    pub fn split(&mut self, amount: u64) -> Result<Self, Exhausted> {
        let Some(rest) = self.amount.checked_sub(amount) else {
            return Err(Exhausted {
                requested: amount,
                available: self.amount,
            });
        };
        self.amount = rest;
        Ok(Self {
            state: self.state,
            amount,
        })
    }

    /// Moves the units of `other`, a permit of the same budget, into this one.
    fn join(&mut self, mut other: Self) {
        assert!(self.state == other.state, "a permit joins a permit of its own budget");
        self.amount += core::mem::take(&mut other.amount);
    }

    /// Releases the units now. A drop does the same.
    pub fn release(self) {
        drop(self);
    }
}

impl Drop for Permit {
    #[inline]
    #[expect(unsafe_code, reason = "the permit holds its units")]
    fn drop(&mut self) {
        if self.amount > 0 {
            // SAFETY: the permit holds its units, and its drop ends the hold.
            unsafe { State::give(self.state.0, self.amount) }
        }
    }
}

impl fmt::Debug for Permit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Permit")
            .field("amount", &self.amount)
            .finish_non_exhaustive()
    }
}

/// Credit of one worker or session: units that it holds from a budget and charges with no update
/// of the budget.
///
/// A charge takes units from the idle units of the credit. When too few are idle, the credit takes
/// more from the budget in one batch: what the charge needs, and more up to its idle bound if the
/// budget has them. A refund makes charged units idle again, and the credit gives the idle units
/// above its idle bound back to the budget. Only [`join`](Self::join) takes it above that bound. The
/// idle units stay reserved in the budget.
///
/// Charges end with the credit: when it drops, it releases its charged and idle units. A charge
/// that can outlive the credit takes a permit with [`split`](Self::split) instead.
///
/// ```
/// # extern crate rstypes as rsasync;
/// use core::num::NonZeroU64;
///
/// use rsasync::capacity::Budget;
///
/// let budget = Budget::new(NonZeroU64::new(1024 * 1024).unwrap());
///
/// // A session charges each frame to its credit, and keeps at most 64 KiB idle.
/// let mut session = budget.credit(64 * 1024);
/// for _ in 0..100 {
///     session.charge(512)?; // only the first charge takes units from the budget
/// }
/// assert_eq!(session.charged(), 100 * 512);
///
/// // The refund keeps 64 KiB idle, and they stay reserved in the budget.
/// session.refund(100 * 512)?;
/// assert_eq!(session.idle(), 64 * 1024);
/// assert_eq!(budget.available(), 1024 * 1024 - 64 * 1024);
///
/// drop(session);
/// assert_eq!(budget.available(), 1024 * 1024);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct Credit {
    /// All of the units of the credit: the charged units, and then the idle units.
    held: Permit,
    budget: Budget,
    charged: u64,
    idle_bound: u64,
}

/// A refusal of a refund: the credit has fewer charged units than the refund. A refusal changes
/// nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotCharged {
    /// The units that the refund gave back.
    pub refunded: u64,
    /// The units that the credit had charged.
    pub charged: u64,
}

impl fmt::Display for NotCharged {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the refund gives back {} capacity units, but only {} are charged",
            self.refunded, self.charged
        )
    }
}

impl core::error::Error for NotCharged {}

impl Credit {
    /// The number of charged units.
    pub fn charged(&self) -> u64 {
        self.charged
    }

    /// The number of idle units, which the credit holds and has not charged.
    pub fn idle(&self) -> u64 {
        self.held.amount - self.charged
    }

    /// Charges `amount` units, or refuses if the idle units and the budget together have fewer.
    #[inline]
    pub fn charge(&mut self, amount: u64) -> Result<(), Exhausted> {
        if amount > self.idle() {
            self.take_batch(amount)?;
        }
        self.charged += amount;
        Ok(())
    }

    /// Takes the units that a charge of `amount` units needs from the budget, and more up to the idle
    /// bound if the budget has them.
    #[cold]
    fn take_batch(&mut self, amount: u64) -> Result<(), Exhausted> {
        let idle = self.idle();
        let need = amount - idle;
        let taken = self
            .budget
            .reserve_between(need, need.saturating_add(self.idle_bound))
            .map_err(|refused| Exhausted {
                requested: amount,
                available: idle + refused.available,
            })?;
        self.held.join(taken);
        Ok(())
    }

    /// Makes `amount` charged units idle again, and gives the idle units above the idle bound back
    /// to the budget. Refuses if fewer units are charged.
    #[inline]
    pub fn refund(&mut self, amount: u64) -> Result<(), NotCharged> {
        let Some(charged) = self.charged.checked_sub(amount) else {
            return Err(NotCharged {
                refunded: amount,
                charged: self.charged,
            });
        };
        self.charged = charged;
        // The permit holds the idle units, so the split does not refuse. Its drop gives them back.
        drop(self.held.split(self.idle().saturating_sub(self.idle_bound)));
        Ok(())
    }

    /// Takes `amount` units into a separate permit, as [`charge`](Self::charge) takes them. The
    /// permit releases them to the budget, also after the credit drops.
    pub fn split(&mut self, amount: u64) -> Result<Permit, Exhausted> {
        self.charge(amount)?;
        self.charged -= amount;
        self.held.split(amount)
    }

    /// Takes the units of `permit` as idle units, for the next charges. The next
    /// [`refund`](Self::refund) gives the idle units above the idle bound back.
    ///
    /// So a session that waited for units, for example with [`Acquirer::poll_acquire`], charges them. A
    /// release before the charge would give them to the next waiter.
    ///
    /// # Errors
    ///
    /// The permit, when it is of another budget.
    pub fn join(&mut self, permit: Permit) -> Result<(), Permit> {
        if permit.state != self.held.state {
            return Err(permit);
        }
        self.held.join(permit);
        Ok(())
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, loom))]
mod explore;
