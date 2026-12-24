//! The order of the acquirers that wait for units of a budget, first in, first out.
//!
//! The node of an acquirer lives in the acquirer, so a wait allocates nothing and has no count to
//! size: the owners of the acquirers bound the waiters. The bit `LOCKED` of the word of the budget is
//! the lock of the order ([`State`]). Its holder runs no foreign code: it clones, drops, and wakes no
//! waker.
//!
//! The holder that frees the lock first gives units to each acquirer at the front of the order for
//! which enough are free. So while the lock is free, too few units are free for the first acquirer.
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

use super::{Budget, LAST, LOCKED, Permit, State, UNITS, WAITING};
use crate::coop;
use crate::sync::atomic::{AtomicU8, Ordering};
use crate::sync::{UnsafeCell, pause};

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
            let now = state.lock();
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
            unsafe { State::unlock(budget.state.0, now, mem::take(&mut held.amount), Some(node)) };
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
            let now = state.lock();
            // SAFETY: this call holds the lock, and the node is in the order while its stage is `WAITS`.
            let _waker = unsafe {
                state.order.with_mut(|order| {
                    (self.node.stage.load(Ordering::Relaxed) == WAITS).then(|| {
                        self.node.stage.store(OUT, Ordering::Relaxed);
                        (*order).remove(NonNull::from(&self.node))
                    })
                })
            };
            // SAFETY: this call holds the lock.
            unsafe { State::unlock(budget.state.0, now, 0, None) };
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

    /// The first node, and the units that its acquirer waits for.
    fn first(&self) -> Option<(NonNull<Node>, u64)> {
        // SAFETY: the node is in the order.
        self.first
            .map(|node| (node, unsafe { place(node, |place| place.amount) }))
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

    /// Takes `node` out, and tells its acquirer that it has its units. Gives its waker.
    ///
    /// # Safety
    ///
    /// `node` is in this order.
    unsafe fn grant(&mut self, node: NonNull<Node>) -> Option<Waker> {
        // SAFETY: the contract of this call.
        let waker = unsafe { self.remove(node) };
        // SAFETY: the node is valid until this store: its owner can drop it directly after.
        // Ordering: `Release` gives the place and the earlier uses of the units to the owner.
        unsafe { node.as_ref() }.stage.store(READY, Ordering::Release);
        waker
    }
}

/// The lock of the order.
impl State {
    /// Takes the lock, and gives the word with it. Only an acquirer calls it: a release never waits
    /// for the lock.
    fn lock(&self) -> u64 {
        let mut round = 0;
        loop {
            // Ordering: `Relaxed`: the look only spares a change of a word that has the bit. `Acquire` reads
            // the `Release` of the last holder ([`State`]).
            if self.word.load(Ordering::Relaxed) & LOCKED == 0 {
                let before = self.word.fetch_or(LOCKED, Ordering::Acquire);
                if before & LOCKED == 0 {
                    return before | LOCKED;
                }
            }
            pause(round);
            round = round.saturating_add(1);
        }
    }

    /// Gives `amount` units to the order for a release, if the lock is free. Gives the units that the caller
    /// still holds: all of them when another thread has the lock, else the ones of [`State::serve`].
    ///
    /// # Safety
    ///
    /// As for [`State::give`].
    #[cold]
    #[expect(unsafe_code, reason = "the held units, and then the lock, keep the state alive")]
    pub(super) unsafe fn give_in_order(state: NonNull<Self>, amount: u64) -> u64 {
        // SAFETY: the held units keep the state alive.
        let word = unsafe { &(*state.as_ptr()).word };
        // Ordering: `Acquire` reads the `Release` of the last holder of the lock.
        let before = word.fetch_or(LOCKED, Ordering::Acquire);
        if before & LOCKED != 0 {
            return amount;
        }
        // SAFETY: this call holds the lock and the units.
        unsafe { Self::serve(state, before | LOCKED, amount, None) }
    }

    /// Serves the order for an acquirer that has the lock, and frees the lock.
    ///
    /// # Safety
    ///
    /// As for [`State::serve`].
    #[expect(unsafe_code, reason = "the lock, and then the kept units, keep the state alive")]
    unsafe fn unlock(state: NonNull<Self>, now: u64, units: u64, own: Option<NonNull<Node>>) {
        // SAFETY: the contract of this call.
        let kept = unsafe { Self::serve(state, now, units, own) };
        if kept > 0 {
            // SAFETY: `serve` kept these units for this call.
            unsafe { Self::give(state, kept) }
        }
    }

    /// Gives `units` and the free units to the first acquirers while they are enough, adds the rest to
    /// the free units, frees the lock, and wakes these acquirers. The acquirer of `own` gets no wake: its
    /// poll makes this call.
    ///
    /// When enough units for one more acquirer are free after `GRANTS` of them, it keeps at least one
    /// unit for the caller, and gives the number. The caller gives them with [`State::give`].
    ///
    /// # Safety
    ///
    /// The caller holds the lock and the units, and `now` is a value of the word under this lock.
    /// This call ends both holds.
    #[expect(unsafe_code, reason = "the lock keeps the state alive")]
    unsafe fn serve(state: NonNull<Self>, mut now: u64, mut units: u64, own: Option<NonNull<Node>>) -> u64 {
        // SAFETY: the word is not `LAST` while the lock is held, so the state is alive until the change
        // below that frees the lock.
        let this = unsafe { state.as_ref() };
        let mut woken = [const { MaybeUninit::<Waker>::uninit() }; GRANTS];
        let mut grants = 0;
        let mut own_waker = None;
        let kept = loop {
            let free = now & UNITS;
            // SAFETY: this call holds the lock.
            let first = this.order.with_mut(|order| unsafe { (*order).first() });
            let fits = first.filter(|&(_, need)| need <= free + units);
            if let Some((node, need)) = fits
                && grants < GRANTS
            {
                let missing = need.saturating_sub(units);
                if missing > 0 {
                    // Ordering: `Acquire`, as for a reservation.
                    if let Err(seen) =
                        this.word
                            .compare_exchange_weak(now, now - missing, Ordering::Acquire, Ordering::Relaxed)
                    {
                        now = seen;
                        continue;
                    }
                    now -= missing;
                }
                units = units + missing - need;
                // SAFETY: this call holds the lock, and the node is in the order.
                let waker = this.order.with_mut(|order| unsafe { (*order).grant(node) });
                if own == Some(node) {
                    own_waker = waker;
                } else if let Some(waker) = waker {
                    woken[grants].write(waker);
                    grants += 1;
                }
                continue;
            }
            let kept = if fits.is_some() { units.max(1) } else { 0 };
            let next = (free + units - kept) | if first.is_some() { WAITING } else { 0 };
            // Ordering: `Release` gives the order to the next holder, and the units to their next
            // owner. When a release added units meanwhile, the exchange fails, and the loop looks again.
            match this
                .word
                .compare_exchange_weak(now, next, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => {
                    if next == LAST {
                        // SAFETY: this change gave `LAST`.
                        unsafe { Self::end(state) }
                    }
                    break kept;
                }
                Err(seen) => now = seen,
            }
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
