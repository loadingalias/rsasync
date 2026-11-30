//! Waiting reservations: a future that waits until a budget has the units that it asks for.
//!
//! [`budget`] makes a [`Budget`] and an [`Acquirer`] of it. Give clones of the budget to the
//! runtime, to each library, and to the application, as for a budget from [`Budget::new`].
//! [`Acquirer::acquire`] gives a future that waits until the budget has the units, and then gives
//! their [`Permit`]. The wait has no spin and no timed retry: the budget wakes a waiter when units
//! return to it.
//!
//! A future borrows its acquirer mutably, so an acquirer has at most one wait at a time. Clone the
//! acquirer for each task that waits. The waiter of a wait lives in its future, so a wait allocates
//! nothing, and any number of tasks can wait. Pin the future before you poll it, for example with
//! `pin!` or `.await`.
//!
//! ```
//! use core::num::NonZeroU64;
//! use core::pin::pin;
//! use core::task::{Context, Poll, Waker};
//!
//! use rsasync::acquire;
//!
//! // A budget of 8 connections.
//! let (connections, mut acquirer) = acquire::budget(NonZeroU64::new(8).unwrap())?;
//!
//! let held = connections.reserve(8)?;
//! let mut cx = Context::from_waker(Waker::noop());
//! let mut wait = pin!(acquirer.acquire(2)?);
//! assert!(wait.as_mut().poll(&mut cx).is_pending());
//!
//! // The release wakes the waiter, and its next poll gives the permit.
//! drop(held);
//! let Poll::Ready(permit) = wait.as_mut().poll(&mut cx) else { panic!("the units are free") };
//! assert_eq!((permit.amount(), connections.available()), (2, 6));
//! # Ok::<(), Box<dyn core::error::Error>>(())
//! ```
//!
//! # Order
//!
//! 1. Waiters are served first in, first out: in the order in which their waits started. Only the
//!    first waiter takes units. When units return to the budget, the budget wakes the first
//!    waiter. When the first waiter gets its units or stops its wait, it wakes the next one.
//! 2. A new wait goes behind each waiter in the order, also when its units are free. Thus smaller
//!    requests do not pass a large one. A new wait takes free units at once only when no waiter is
//!    in the order.
//! 3. A reservation that does not wait, such as [`Budget::reserve`] or a charge of a credit, takes
//!    free units at once, also when waiters are in the order. The budget wakes the first waiter
//!    after the units return, so such a reservation can take them before the poll of the waiter.
//!    The woken waiter then finds too few units and waits again at its place. Thus a stream of
//!    small reservations that do not wait can delay a large waiter for as long as the stream
//!    continues.
//!
//! A wait for zero units ends at once, also when waiters are in the order.
//!
//! # Cancellation
//!
//! A drop of a future stops its wait. A future holds no units before it is ready, so a drop
//! releases nothing and changes no total. When the future was the first waiter, the drop wakes the
//! next one, also when a release woke the dropped future first.
//!
//! A forgotten future keeps its place in the order. The next wait of its acquirer continues at that
//! place, and a drop of the acquirer removes it.
//!
//! # Orderings
//!
//! The order of the waiters is a list under a short lock (`crate::wait::list`). The word `head`
//! holds the address of the first waiter, or 0. Each change of `head` is a read-modify-write, so the
//! changes have one total order, and each reads the change before it. The holder of the lock writes
//! `head` each time that the first waiter changes. It takes the waker of the new first waiter, and
//! wakes it after it frees the lock.
//!
//! - A release gives its units back with a `Release` change of the counter of the budget, and then
//!   calls [`ReleaseListener::released`]. That changes `head` with a `Release` read-modify-write,
//!   which reads the latest first waiter. When a waiter is in the order, the release takes the lock
//!   and the waker of the first waiter, and wakes it after it frees the lock. A release with no
//!   waiter takes no lock. The release cannot reach a waiter without the lock, because the drop of
//!   the future of the waiter removes it under the lock.
//! - A first waiter that `head` gets after that change: the change that writes it is `Acquire`, so it
//!   reads the release. Thus the release happens before the wake of the new first waiter, and
//!   before its recheck.
//! - A first waiter that the release reads: the wake goes through the handshake of its waiter
//!   (`crate::wait`). The waiter sees the units at its recheck, or the wake reaches its waker.
//!
//! Thus a release that comes before, during, or after a wait, a cancel, or a change of the first
//! waiter reaches the first waiter. A plain load of `head` in the release would not do: the release
//! and a new first waiter each write one word and then read the other, and on a weak memory model
//! both reads can miss the other write. The first waiter reads `head` with `Relaxed`. It wrote
//! `head` itself, or the waiter before it wrote it and then woke it, so the read sees its place.
//!
//! The exploration tests check these orders for the words of this module. The counter of the budget
//! is in `rstypes`, and its exploration tests check its own orders.

use core::alloc::AllocError;
use core::fmt;
use core::future::Future;
use core::num::NonZeroU64;
use core::pin::Pin;
use core::ptr::{self, NonNull};
use core::task::{Context, Poll};

use crate::capacity::{Budget, Permit, ReleaseListener};
use crate::sync::{
    Mutex,
    atomic::{AtomicPtr, AtomicUsize, Ordering},
};
use crate::wait::list::{List, Node};

/// A refusal of a wait: it asks for more units than the bound of the budget, so it could never end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

/// Makes a budget of `bound` units whose futures wait in order, and an acquirer of it.
///
/// # Errors
///
/// [`AllocError`] when the allocator refuses the memory of the budget. A refusal keeps no memory.
pub fn budget(bound: NonZeroU64) -> Result<(Budget, Acquirer), AllocError> {
    let queue = alloc::sync::Arc::try_new(Queue {
        head: AtomicUsize::new(0),
        order: Mutex::new(List::new()),
    })?;
    let budget = Budget::with_listener(bound, queue.clone())?;
    let acquirer = Acquirer {
        budget: budget.clone(),
        queue,
        linked: AtomicPtr::new(ptr::null_mut()),
    };
    Ok((budget, acquirer))
}

/// The order of the waiters of a budget. The budget holds it as its release listener.
struct Queue {
    /// The address of the first waiter of the order, or 0. Each change is a read-modify-write
    /// (module docs).
    head: AtomicUsize,
    order: Mutex<List<()>>,
}

impl Queue {
    /// Whether `node` is the first waiter of the order.
    fn is_first(&self, node: &Node<()>) -> bool {
        // Ordering: `Relaxed`: the waiter wrote `head` itself, or the waiter before it wrote it and
        // then woke it (module docs).
        self.head.load(Ordering::Relaxed) == node.addr()
    }

    /// Changes the order with `change` under the lock. When the first waiter changes, it writes
    /// `head`, and wakes the new first waiter after the lock is free.
    fn change(&self, change: impl FnOnce(&mut List<()>)) {
        let woken = {
            let mut order = self.order.lock();
            let before = order.first().map_or(0, Node::addr);
            change(&mut order);
            let first = order.first();
            let after = first.map_or(0, Node::addr);
            if after == before {
                return;
            }
            // Ordering: `Acquire` reads each release before it, so a release happens before the
            // wake of the new first waiter and its recheck. No reader of `head` acquires, so the
            // change needs no `Release`: the lock orders the changes, and a new first waiter gets
            // its wake.
            self.head.swap(after, Ordering::Acquire);
            first.and_then(|node| node.waiter.take())
        };
        if let Some(wake) = woken {
            wake.wake();
        }
    }
}

impl ReleaseListener for Queue {
    fn released(&self) {
        // Ordering: `Release` orders the release of the units before a later change of `head`.
        // The read-modify-write reads the latest first waiter (module docs).
        if self.head.fetch_or(0, Ordering::Release) == 0 {
            return;
        }
        let woken = self.order.lock().first().and_then(|node| node.waiter.take());
        if let Some(wake) = woken {
            wake.wake();
        }
    }
}

/// An acquirer of a budget from [`budget`]. Its futures wait for units of that budget, one at a
/// time. A clone is an acquirer of the same budget.
pub struct Acquirer {
    budget: Budget,
    queue: alloc::sync::Arc<Queue>,
    /// The waiter of the wait of this acquirer in the order, or null: of the future that waits,
    /// or of a forgotten one. It is atomic so that a pinned future can change it through a shared
    /// borrow. Only the owner of the acquirer, or its one future, uses it, so its accesses are
    /// `Relaxed`.
    linked: AtomicPtr<Node<()>>,
}

impl Acquirer {
    /// Gives a future that waits until the budget has `amount` free units, in the order of the
    /// waits, and then gives a permit of them. A wait for zero units ends at once.
    ///
    /// ```
    /// use core::num::NonZeroU64;
    ///
    /// use rsasync::acquire;
    /// use rsasync::capacity::Budget;
    /// use rsasync::task::{LocalOwner, Outcome, spawn_local};
    ///
    /// // A budget of 4 connections, and a memory budget for the tasks.
    /// let (connections, mut acquirer) = acquire::budget(NonZeroU64::new(4).unwrap())?;
    /// let memory = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
    /// let mut owner = LocalOwner::new(&memory, 4)?;
    ///
    /// let all = connections.reserve(4)?;
    /// let amount = owner.block_on(async move {
    ///     let waiter = spawn_local(async move {
    ///         // When no unit is free, the task waits until a release wakes it.
    ///         let permit = acquirer.acquire(1).expect("1 is not above the bound").await;
    ///         permit.amount()
    ///     })
    ///     .expect("the owner has a free slot");
    ///     // A second task releases the units.
    ///     let _releaser = spawn_local(async move { drop(all) }).expect("the owner has a free slot");
    ///     match waiter.join().await {
    ///         Outcome::Completed(amount) => amount,
    ///         Outcome::Cancelled | Outcome::Panicked(_) | Outcome::OwnerFailed(_) => 0,
    ///     }
    /// });
    /// assert_eq!((amount, connections.available()), (1, 4));
    /// # Ok::<(), Box<dyn core::error::Error>>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`AboveBound`] when `amount` is above the bound of the budget: no release can make the
    /// wait end.
    pub fn acquire(&mut self, amount: u64) -> Result<Acquire<'_>, AboveBound> {
        let bound = self.budget.bound();
        if amount > bound {
            return Err(AboveBound {
                requested: amount,
                bound,
            });
        }
        Ok(Acquire {
            acquirer: self,
            amount,
            node: Node::new(()),
        })
    }

    /// Whether `node` is the waiter of this acquirer in the order.
    fn waits(&self, node: &Node<()>) -> bool {
        // Ordering: `Relaxed`: only this thread uses the word now (the field docs).
        ptr::eq(self.linked.load(Ordering::Relaxed), node)
    }

    /// Ends the wait of `node`: removes its waker, and removes it from the order. When it was the
    /// first waiter, the next waiter gets the wake.
    #[expect(unsafe_code, reason = "the node is the waiter of this acquirer in the order")]
    fn stop(&self, node: &Node<()>) {
        node.waiter.cancel();
        // Ordering: as in `waits`.
        self.linked.store(ptr::null_mut(), Ordering::Relaxed);
        // SAFETY: the node is valid, and it is in this order.
        self.queue.change(|order| unsafe { order.remove(NonNull::from(node)) });
    }
}

impl Clone for Acquirer {
    fn clone(&self) -> Self {
        Self {
            budget: self.budget.clone(),
            queue: self.queue.clone(),
            linked: AtomicPtr::new(ptr::null_mut()),
        }
    }
}

impl Drop for Acquirer {
    #[expect(unsafe_code, reason = "the waiter of a forgotten future stays valid")]
    fn drop(&mut self) {
        // Ordering: as in `waits`.
        if let Some(forgotten) = NonNull::new(self.linked.load(Ordering::Relaxed)) {
            // SAFETY: the future of the waiter never dropped, so the waiter is valid (the drop
            // guarantee of `Pin`), and only this acquirer removes it from the order.
            self.queue.change(|order| unsafe { order.remove(forgotten) });
        }
    }
}

impl fmt::Debug for Acquirer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Acquirer")
            .field("budget", &self.budget)
            .finish_non_exhaustive()
    }
}

/// A future that waits for units of a budget, from [`Acquirer::acquire`]. It gives their permit.
///
/// A drop stops the wait. The future holds no units before it is ready, so the drop releases none.
#[must_use = "a future does nothing unless you poll it"]
pub struct Acquire<'a> {
    acquirer: &'a mut Acquirer,
    amount: u64,
    /// The waiter of this wait. It joins the order at the first poll that cannot take the units.
    node: Node<()>,
}

impl Future for Acquire<'_> {
    type Output = Permit;

    #[expect(unsafe_code, reason = "the node of a pinned future joins the order")]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Permit> {
        let this = self.into_ref().get_ref();
        crate::coop::poll(cx, |cx| {
            let (acquirer, amount, node) = (&*this.acquirer, this.amount, &this.node);
            let queue = &*acquirer.queue;
            if !acquirer.waits(node) {
                // With no waiter in the order, take the units now if they are free.
                // Ordering: `Relaxed`: an old value only selects the order, which a waiter then
                // rechecks.
                if (amount == 0 || queue.head.load(Ordering::Relaxed) == 0)
                    && let Ok(permit) = acquirer.budget.reserve(amount)
                {
                    return Poll::Ready(permit);
                }
                // Ordering: as in `waits`.
                let forgotten = acquirer.linked.swap(ptr::from_ref(node).cast_mut(), Ordering::Relaxed);
                // The new first waiter of the change can only be this node, which has no waker yet.
                queue.change(|order| match NonNull::new(forgotten) {
                    // SAFETY: the future of the waiter of the acquirer never dropped, so that
                    // waiter is valid, and it is in this order. This node is pinned, and the drop
                    // of this future takes the lock.
                    Some(forgotten) => unsafe { order.replace(forgotten, node) },
                    // SAFETY: as above, for this node.
                    None => unsafe { order.push(node) },
                });
            }
            let polled = node.waiter.poll_wait(cx, || {
                if queue.is_first(node) {
                    acquirer.budget.reserve(amount).ok()
                } else {
                    None
                }
            });
            if polled.is_ready() {
                acquirer.stop(node);
            }
            polled
        })
    }
}

impl Drop for Acquire<'_> {
    fn drop(&mut self) {
        if self.acquirer.waits(&self.node) {
            self.acquirer.stop(&self.node);
        }
    }
}

impl fmt::Debug for Acquire<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Acquire")
            .field("amount", &self.amount)
            .field("waits", &self.acquirer.waits(&self.node))
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, loom))]
mod explore;
