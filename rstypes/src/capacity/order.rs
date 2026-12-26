//! The order of the acquirers that wait for units of a budget, first in, first out.
//!
//! The node of an acquirer lives in the acquirer, so a wait allocates nothing and has no count to
//! size: the owners of the acquirers bound the waiters. The word of the budget has the lock of the order
//! ([`State`]). Its holder runs no foreign code: it clones, drops, and wakes no waker.
//!
//! # Soundness
//!
//! The order holds pointers to its nodes. It uses a pointer only while the node is valid:
//!
//! - A node joins the order only while its acquirer is pinned. The drop guarantee of `Pin` keeps the
//!   memory of a pinned value valid until its drop. Thus an acquirer that never drops, such as a
//!   forgotten one, keeps a valid node in the order.
//! - The drop of an acquirer takes its node out of the order under the lock, before the memory goes.
//! - A holder of the lock that gives units to an acquirer first takes its node out of the order. Its
//!   store of `READY` is its last use of the node.

use core::borrow::Borrow;
use core::fmt;
use core::marker::PhantomPinned;
use core::mem::{self, MaybeUninit};
use core::pin::Pin;
use core::ptr::NonNull;
use core::task::{Context, Poll, Waker};

use super::{Budget, Exhausted, LAST, LOCKED, Permit, State};
use crate::coop;
use crate::sync::atomic::{AtomicU8, Ordering, fence};
use crate::sync::{UnsafeCell, back_off, pause};

/// The most acquirers that get their units in one hold of the lock. When enough units for one more are
/// free then, the holder wakes these acquirers, and takes the lock again.
const GRANTS: usize = 16;

/// A refusal of a wait: it asks for more units than the bound of the budget, so it could never end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AboveBound {
    /// The units that the wait asked for.
    pub requested: u64,
    /// The bound of the budget.
    pub bound: u64,
}

impl fmt::Display for AboveBound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the wait asks for {} capacity units, but the bound of the budget is {}",
            self.requested, self.bound
        )
    }
}

impl core::error::Error for AboveBound {}

/// A wait for units of a budget that a state machine keeps between its polls, for example the state
/// of a connection. [`Budget::acquirer`] makes it. An async function uses [`Budget::acquire`].
///
/// The first [`poll_acquire`](Self::poll_acquire) that finds too few free units starts the wait: the
/// acquirer takes its place in the order (see [Wait for units](super#wait-for-units)). It keeps that
/// place until a poll gives the permit, until [`stop`](Self::stop), or until its drop. Then a later
/// poll can start a new wait. Pin the acquirer, because the order points to it.
///
/// ```
/// # extern crate rstypes as rsasync;
/// use core::num::NonZeroU64;
/// use core::pin::pin;
/// use core::task::{Context, Poll, Waker};
///
/// use rsasync::capacity::Budget;
///
/// let memory = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
/// let held = memory.reserve(60 * 1024)?;
///
/// // A connection makes its acquirer one time, and polls it in each turn that lacks memory.
/// let mut acquirer = pin!(memory.acquirer());
/// let mut cx = Context::from_waker(Waker::noop());
/// assert!(acquirer.as_mut().poll_acquire(&mut cx, 16 * 1024).is_pending());
///
/// // The next turn needs less. The wait keeps its place in the order.
/// let Poll::Ready(Ok(permit)) = acquirer.as_mut().poll_acquire(&mut cx, 4 * 1024) else {
///     panic!("4 KiB are free")
/// };
/// assert_eq!((permit.amount(), memory.available()), (4 * 1024, 0));
/// # drop(held);
/// # Ok::<(), rsasync::capacity::Exhausted>(())
/// ```
pub struct Acquirer {
    wait: Wait<Budget>,
}

impl Acquirer {
    pub(super) fn new(budget: Budget) -> Self {
        Self {
            wait: Wait::new(budget),
        }
    }

    /// Polls for a permit of `amount` units. `Pending` starts or continues the wait: the budget gives
    /// the units to the acquirer in its turn, and wakes the waker of the latest poll. The amount can
    /// change between two polls, and the wait keeps its place.
    ///
    /// # Errors
    ///
    /// [`AboveBound`] when `amount` is above the bound of the budget: no release can make the wait
    /// end. It also stops the wait of an earlier poll.
    #[expect(unsafe_code, reason = "the wait of a pinned acquirer is pinned")]
    pub fn poll_acquire(self: Pin<&mut Self>, cx: &mut Context<'_>, amount: u64) -> Poll<Result<Permit, AboveBound>> {
        // SAFETY: the acquirer never moves its wait, and no safe code reaches the field.
        let wait = unsafe { self.into_ref().map_unchecked(|acquirer| &acquirer.wait) };
        coop::poll(cx, |cx| wait.poll(cx, amount))
    }

    /// Stops the wait, if a poll started one. The acquirer gives up its place in the order. Units that
    /// the budget gave to it go to the next waiter.
    pub fn stop(self: Pin<&mut Self>) {
        self.wait.leave();
    }
}

impl fmt::Debug for Acquirer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Acquirer")
            .field("budget", &self.wait.budget)
            .finish_non_exhaustive()
    }
}

/// A wait for units of a budget, which it owns or borrows. A drop stops it.
pub(super) struct Wait<B: Borrow<Budget>> {
    budget: B,
    node: Node,
}

impl<B: Borrow<Budget>> Wait<B> {
    pub(super) fn new(budget: B) -> Self {
        Self {
            budget,
            node: Node {
                stage: AtomicU8::new(OUT),
                place: UnsafeCell::new(Place {
                    prev: None,
                    next: None,
                    amount: 0,
                    waker: None,
                }),
                _pinned: PhantomPinned,
            },
        }
    }

    /// [`Acquirer::poll_acquire`] with no look at the poll budget.
    #[inline]
    pub(super) fn poll(self: Pin<&Self>, cx: &Context<'_>, amount: u64) -> Poll<Result<Permit, AboveBound>> {
        let budget = self.budget.borrow();
        // Free units with no waiter need no place in the order.
        if self.node.stage.load(Ordering::Relaxed) == OUT
            && let Some(permit) = budget.reserve_first(amount)
        {
            return Poll::Ready(Ok(permit));
        }
        self.poll_in_order(cx, amount)
    }

    /// The poll of a wait that has a place in the order, or needs one.
    #[cold]
    #[expect(unsafe_code, reason = "the node of a pinned wait joins the order")]
    fn poll_in_order(self: Pin<&Self>, cx: &Context<'_>, amount: u64) -> Poll<Result<Permit, AboveBound>> {
        let (budget, node) = (self.budget.borrow(), NonNull::from(&self.node));
        let (state, bound) = (budget.state(), budget.bound());
        if amount == 0 || amount > bound {
            self.leave();
            return Poll::Ready(if amount == 0 {
                Ok(budget.permit(0))
            } else {
                Err(AboveBound {
                    requested: amount,
                    bound,
                })
            });
        }
        let mut waker = None;
        loop {
            // The units that a release gave to an earlier poll. When this poll asks for less, the drop
            // of the split part gives the rest back.
            let mut held = self.take();
            if let Ok(permit) = held.split(amount) {
                return Poll::Ready(Ok(permit));
            }
            // No foreign code runs under the lock: this clone comes before it, and the drop of the
            // waker of an earlier poll comes after it.
            waker.get_or_insert_with(|| cx.waker().clone());
            let free = state.lock();
            // SAFETY: this call holds the lock. The node is pinned, and the drop of the wait takes it
            // out of the order.
            let old = unsafe {
                state.order.with_mut(|order| {
                    let stage = self.node.stage.load(Ordering::Relaxed);
                    if stage == OUT {
                        // Units that are too few keep their place: the front of the order.
                        (*order).insert(node, held.amount > 0);
                        self.node.stage.store(WAITS, Ordering::Relaxed);
                    }
                    (stage != READY).then(|| {
                        place(node, |place| {
                            place.amount = amount;
                            mem::replace(&mut place.waker, waker.take())
                        })
                    })
                })
            };
            // SAFETY: this call holds the lock and the units.
            unsafe { State::unlock(budget.state.0, free + mem::take(&mut held.amount), Some(node)) };
            // A release that came before the lock gave the amount of an earlier poll. Look at it.
            if old.is_some() && self.node.stage.load(Ordering::Relaxed) != READY {
                return Poll::Pending;
            }
        }
    }

    /// Takes the units that a release gave to this wait, or none.
    #[expect(unsafe_code, reason = "a node with units is out of the order")]
    fn take(&self) -> Permit {
        let node = &self.node;
        // Ordering: `Acquire` reads the `Release` of the grant, so each use of the units before their
        // release happens before each use after it.
        let amount = if node.stage.load(Ordering::Acquire) == READY {
            node.stage.store(OUT, Ordering::Relaxed);
            // SAFETY: the node is out of the order, so only its owner uses its place.
            unsafe { place(NonNull::from(node), |place| place.amount) }
        } else {
            0
        };
        self.budget.borrow().permit(amount)
    }

    /// Stops the wait, and gives back the units that a release gave to it.
    #[expect(unsafe_code, reason = "the node is in the order of its budget, or in none")]
    fn leave(&self) {
        let budget = self.budget.borrow();
        // Ordering: `Relaxed`: only the owner starts a wait, and the lock orders the rest.
        if self.node.stage.load(Ordering::Relaxed) == WAITS {
            let state = budget.state();
            let free = state.lock();
            // SAFETY: this call holds the lock, and the node is in the order while its stage is `WAITS`.
            let _waker = unsafe {
                state.order.with_mut(|order| {
                    (self.node.stage.load(Ordering::Relaxed) == WAITS).then(|| {
                        self.node.stage.store(OUT, Ordering::Relaxed);
                        (*order).remove(NonNull::from(&self.node))
                    })
                })
            };
            // SAFETY: this call holds the lock and the free units.
            unsafe { State::unlock(budget.state.0, free, None) };
        }
        drop(self.take());
    }
}

impl<B: Borrow<Budget>> Drop for Wait<B> {
    #[inline]
    fn drop(&mut self) {
        if self.node.stage.load(Ordering::Relaxed) != OUT {
            self.leave();
        }
    }
}

impl Budget {
    /// [`Self::reserve_between`] while an acquirer waits, for at least one unit.
    #[cold]
    #[expect(unsafe_code, reason = "this call takes the lock and frees it")]
    pub(super) fn reserve_in_order(&self, min: u64, max: u64) -> Result<Permit, Exhausted> {
        let free = self.state().lock();
        let amount = if free < min { 0 } else { free.min(max) };
        // SAFETY: this call holds the lock and the free units, and it keeps `amount` of them.
        unsafe { State::unlock(self.state.0, free - amount, None) };
        if amount == 0 {
            return Err(Exhausted {
                requested: min,
                available: free,
            });
        }
        Ok(self.permit(amount))
    }
}

/// The stage of an acquirer that does not wait and has no units.
const OUT: u8 = 0;
/// The stage of an acquirer whose node is in the order.
const WAITS: u8 = 1;
/// The stage of an acquirer that got its units: the amount of its place.
const READY: u8 = 2;

/// The node of an acquirer.
struct Node {
    /// `OUT`, `WAITS`, or `READY`. Only the owner changes `OUT` and `READY`, and only the holder of
    /// the lock of the order changes `WAITS`.
    stage: AtomicU8,
    /// In the stage `WAITS`, only the holder of the lock uses it. In the other stages, only the owner
    /// does.
    place: UnsafeCell<Place>,
    _pinned: PhantomPinned,
}

#[expect(
    unsafe_code,
    clippy::non_send_fields_in_send_ty,
    reason = "the stage and the lock give the place to one thread at a time"
)]
// SAFETY: the stage and the lock give the place to one thread at a time, and its waker is `Send`.
unsafe impl Send for Node {}

#[expect(
    unsafe_code,
    reason = "the stage and the lock give the place to one thread at a time"
)]
// SAFETY: as for `Send`.
unsafe impl Sync for Node {}

/// The place of an acquirer in the order.
struct Place {
    prev: Option<NonNull<Node>>,
    next: Option<NonNull<Node>>,
    /// The units that the acquirer waits for, and then the units that it got.
    amount: u64,
    /// The waker of the latest poll.
    waker: Option<Waker>,
}

/// Gives `f` the place of `node`.
///
/// # Safety
///
/// `node` is valid, and its stage gives its place to the caller ([`Node`]).
#[expect(unsafe_code, reason = "the caller has the place")]
unsafe fn place<R>(node: NonNull<Node>, f: impl FnOnce(&mut Place) -> R) -> R {
    // SAFETY: the contract of this call.
    unsafe { node.as_ref() }
        .place
        .with_mut(|place| f(unsafe { &mut *place }))
}

/// The acquirers that wait. Only the holder of the lock uses it, so each of its nodes gives its place
/// to that holder.
pub(super) struct Order {
    first: Option<NonNull<Node>>,
    last: Option<NonNull<Node>>,
}

#[expect(unsafe_code, reason = "each pointer of the order is to a valid node (module docs)")]
impl Order {
    pub(super) const fn new() -> Self {
        Self {
            first: None,
            last: None,
        }
    }

    /// The units that the first acquirer waits for, or [`LOCKED`] when none waits. So a free lock has the
    /// word `LOCKED` plus the free units minus this need in both cases.
    fn need(&self) -> u64 {
        // SAFETY: the node is in the order.
        self.first
            .map_or(LOCKED, |node| unsafe { place(node, |place| place.amount) })
    }

    /// Adds `node` at the front or at the end.
    ///
    /// # Safety
    ///
    /// `node` is in no order, and it meets the rules of the module docs.
    unsafe fn insert(&mut self, node: NonNull<Node>, front: bool) {
        let (prev, next) = if front { (None, self.first) } else { (self.last, None) };
        // SAFETY: the caller has the place of the node, and each neighbour is in the order.
        unsafe {
            place(node, |place| (place.prev, place.next) = (prev, next));
            match prev {
                Some(prev) => place(prev, |place| place.next = Some(node)),
                None => self.first = Some(node),
            }
            match next {
                Some(next) => place(next, |place| place.prev = Some(node)),
                None => self.last = Some(node),
            }
        }
    }

    /// Takes `node` out, and gives its waker.
    ///
    /// # Safety
    ///
    /// `node` is in this order.
    unsafe fn remove(&mut self, node: NonNull<Node>) -> Option<Waker> {
        // SAFETY: the node and its neighbours are in the order.
        unsafe {
            let (prev, next, waker) = place(node, |place| (place.prev, place.next, place.waker.take()));
            match prev {
                Some(prev) => place(prev, |place| place.next = next),
                None => self.first = next,
            }
            match next {
                Some(next) => place(next, |place| place.prev = prev),
                None => self.last = prev,
            }
            waker
        }
    }

    /// Takes the first node out, and tells its acquirer that it has its units. Gives the node and its
    /// waker.
    fn grant(&mut self) -> Option<(NonNull<Node>, Option<Waker>)> {
        let node = self.first?;
        // SAFETY: the node is in the order.
        let waker = unsafe { self.remove(node) };
        // SAFETY: the node is valid until this store: its owner can drop it directly after.
        // Ordering: `Release` gives the place and the earlier uses of the units to the owner.
        unsafe { node.as_ref() }.stage.store(READY, Ordering::Release);
        Some((node, waker))
    }
}

/// The lock of the order.
#[expect(unsafe_code, reason = "the holder of the lock has the order")]
impl State {
    /// [`Order::need`].
    ///
    /// # Safety
    ///
    /// The caller holds the lock.
    unsafe fn need(&self) -> u64 {
        // SAFETY: the contract of this call.
        self.order.with_mut(|order| unsafe { (*order).need() })
    }

    /// Takes the lock, and gives all free units with it. A release never calls it, because it can wait
    /// for the lock.
    fn lock(&self) -> u64 {
        let mut round = 0;
        // Ordering: `Relaxed`: the exchange checks the value.
        let mut now = self.word.load(Ordering::Relaxed);
        loop {
            if now >= LOCKED {
                pause(round);
                now = self.word.load(Ordering::Relaxed);
            } else {
                // Ordering: `Acquire` reads the `Release` of the last holder, and of each release ([`State`]).
                match self
                    .word
                    .compare_exchange_weak(now, LOCKED, Ordering::Acquire, Ordering::Relaxed)
                {
                    // SAFETY: this call holds the lock.
                    Ok(_) => return now + unsafe { self.need() } - LOCKED,
                    // The next exchange starts from this value. A new load would only move the cache line again.
                    Err(seen) => now = seen,
                }
                back_off(round);
            }
            round = round.saturating_add(1);
        }
    }

    /// Ends a release whose addition of `amount` units gave `after`, which is at least `LAST`.
    ///
    /// # Safety
    ///
    /// The caller made this addition of units that it held.
    #[cold]
    pub(super) unsafe fn given(state: NonNull<Self>, mut after: u64, mut amount: u64) {
        while after >= LOCKED && after - amount < LOCKED {
            // Ordering: the addition took the lock, and the fence makes it an `Acquire` too ([`State`]).
            fence(Ordering::Acquire);
            let came = after - LOCKED;
            // SAFETY: this call holds the lock, which keeps the state alive.
            let need = unsafe { state.as_ref().need() };
            // SAFETY: this call holds the lock, and with it the units that complete the need.
            amount = unsafe { Self::serve(state, need + came, came, None) };
            if amount == 0 {
                return;
            }
            // SAFETY: `serve` kept these units for this call, and they keep the state alive.
            let word = unsafe { &(*state.as_ptr()).word };
            after = word.fetch_add(amount, Ordering::Release) + amount;
        }
        if after == LAST {
            // SAFETY: the addition of this call gave `LAST`.
            unsafe { Self::end(state) }
        }
    }

    /// Serves the order for a caller of [`State::lock`] with all `units` that it holds, and frees the
    /// lock. The acquirer of `own` gets no wake: its poll makes this call.
    ///
    /// # Safety
    ///
    /// The caller holds the lock and the units. This call ends both holds.
    unsafe fn unlock(state: NonNull<Self>, units: u64, own: Option<NonNull<Node>>) {
        // SAFETY: the contract of this call. The word counts no unit of the caller.
        let kept = unsafe { Self::serve(state, units, 0, own) };
        if kept > 0 {
            // SAFETY: `serve` kept these units for this call.
            unsafe { Self::give(state, kept) }
        }
    }

    /// Gives `units` to the first acquirers while they are enough, frees the lock, and wakes these
    /// acquirers. `came` of these units came after the lock, so the word counts them too.
    ///
    /// After `GRANTS` acquirers, enough units for one more can be left. The call then keeps some of them, so
    /// that this acquirer lacks one unit, and gives their number. The caller gives them with
    /// [`State::give`], which takes the lock again.
    ///
    /// # Safety
    ///
    /// As for [`State::unlock`].
    unsafe fn serve(state: NonNull<Self>, mut units: u64, mut came: u64, own: Option<NonNull<Node>>) -> u64 {
        // SAFETY: the word is at least `LOCKED` while the lock is held, so the state is alive until the
        // change below that frees the lock.
        let this = unsafe { state.as_ref() };
        let mut woken = [const { MaybeUninit::<Waker>::uninit() }; GRANTS];
        let mut grants = 0;
        let mut own_waker = None;
        let kept = loop {
            // SAFETY: this call holds the lock.
            let need = unsafe { this.need() };
            if need <= units
                && grants < GRANTS
                // SAFETY: as above.
                && let Some((node, waker)) = this.order.with_mut(|order| unsafe { (*order).grant() })
            {
                units -= need;
                if own == Some(node) {
                    own_waker = waker;
                } else if let Some(waker) = waker {
                    woken[grants].write(waker);
                    grants += 1;
                }
                continue;
            }
            let kept = (units + 1).saturating_sub(need);
            let change = (units - kept).wrapping_sub(need).wrapping_sub(came);
            // Ordering: `Release` gives the order to the next holder, and the units to their next owner.
            let after = this.word.fetch_add(change, Ordering::Release).wrapping_add(change);
            if after == LAST {
                // SAFETY: this change gave `LAST`.
                unsafe { Self::end(state) }
            }
            if after < LOCKED {
                break kept;
            }
            // The units that came complete the need of the first acquirer, so the lock is still held.
            // Ordering: `Acquire` reads the `Release` of these units, which this call can give away.
            fence(Ordering::Acquire);
            came = after - LOCKED;
            units = kept + need + came;
        };
        // The lock is free now, so foreign code can run.
        drop(own_waker);
        for waker in &woken[..grants] {
            // SAFETY: the loop above wrote the first `grants` wakers, and this read takes each one time.
            unsafe { waker.assume_init_read() }.wake();
        }
        kept
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, loom))]
mod explore;
