//! The waits of an event or of a channel, in the order in which they started.
//!
//! The [`Node`] of a wait lives in the future that waits. Thus a wait allocates nothing and has no
//! count to size: the owners of the futures bound the waits. A [`List`] lives under the short lock of
//! its primitive. No foreign code runs under that lock: a waker is cloned before it, and is woken or
//! dropped after it ([`attempt`], [`serve`]).
//!
//! # Soundness
//!
//! The list holds pointers to its nodes. It uses a pointer only while the node is valid:
//!
//! - A node joins a list only while its future is pinned. The drop guarantee of `Pin` keeps the
//!   memory of a pinned value valid until its drop. Thus a future that never drops, such as a
//!   forgotten one, keeps a valid node in the list.
//! - The drop of the future takes its node out of the list under the lock, before the memory goes.
//! - From the start of a wait to its end, only the holder of the lock uses the place of the node. Its last
//!   use is the store that tells the end. The owner reads it, with no lock, before it uses or drops the node.
//!
//! [`List::wait`] states the first two rules as its safety contract.

use core::marker::PhantomPinned;
use core::mem::ManuallyDrop;
use core::ptr::NonNull;
use core::task::{Context, Poll, Waker};

use crate::sync::atomic::{AtomicBool, Ordering};
use crate::sync::{Guard, Mutex, UnsafeCell};

/// The node of a wait. `T` is what the wait carries for its primitive, for example the value of a send.
pub(crate) struct Node<T> {
    /// A wait started, and the owner does not know yet that it ended. Only the owner uses it.
    waits: bool,
    /// A holder of the lock ended the wait, and uses the node no more.
    ended: AtomicBool,
    /// While `waits` is set and `ended` is not, only the holder of the lock uses it. Else, only the owner does.
    place: UnsafeCell<Place<T>>,
    _pinned: PhantomPinned,
}

struct Place<T> {
    prev: Option<NonNull<Node<T>>>,
    next: Option<NonNull<Node<T>>>,
    /// The waker of the latest poll, exactly while the node is in a list. So a node that drops has none, and its drop
    /// does not look for one.
    waker: ManuallyDrop<Option<Waker>>,
    carried: T,
}

#[expect(
    unsafe_code,
    clippy::non_send_fields_in_send_ty,
    reason = "the lock gives the place to one thread at a time"
)]
// SAFETY: the lock gives the place to one thread at a time, and its waker is `Send`.
unsafe impl<T: Send> Send for Node<T> {}

#[expect(unsafe_code, reason = "a shared node gives no access to its place")]
// SAFETY: a shared node tells only whether it is idle.
unsafe impl<T: Send> Sync for Node<T> {}

impl<T> Node<T> {
    pub(crate) fn new(carried: T) -> Self {
        Self {
            waits: false,
            ended: AtomicBool::new(false),
            place: UnsafeCell::new(Place {
                prev: None,
                next: None,
                waker: ManuallyDrop::new(None),
                carried,
            }),
            _pinned: PhantomPinned,
        }
    }

    /// Whether no wait started, or the owner knows that the last one ended.
    pub(crate) const fn idle(&self) -> bool {
        !self.waits
    }

    /// Tells the owner one time that a holder of the lock ended its wait. The owner needs no lock for it.
    pub(crate) fn take_end(&mut self) -> bool {
        // Ordering: `Acquire` reads the last use of the node by the holder of the lock.
        let ended = self.waits && self.ended.load(Ordering::Acquire);
        // Before the end, the holder of the lock can have a reference to the node, so there is no write.
        if ended {
            self.waits = false;
        }
        ended
    }

    /// Gives `f` what the wait carries, if the node is idle.
    #[expect(unsafe_code, reason = "an idle node gives its place to its owner")]
    pub(crate) fn carried<R>(&mut self, f: impl FnOnce(&mut T) -> R) -> Option<R> {
        self.idle()
            // SAFETY: the node is idle, so it is in no list, and `&mut` gives the only access.
            .then(|| self.place.with_mut(|place| f(unsafe { &mut (*place).carried })))
    }
}

/// Where a wait joins a list. The first wait of a list ends first.
#[derive(Clone, Copy)]
pub(crate) enum Join {
    /// Before each wait of the list, so the newest wait ends first.
    #[cfg_attr(
        not(any(feature = "std", test)),
        expect(dead_code, reason = "only the blocking service uses it")
    )]
    First,
    /// After each wait of the list.
    Last,
}

/// The waits of a primitive.
pub(crate) struct List<T> {
    first: Option<NonNull<Node<T>>>,
    last: Option<NonNull<Node<T>>>,
    len: u32,
}

#[expect(unsafe_code, reason = "a list moves between threads only under its lock")]
// SAFETY: the list gives the places of its nodes to the holder of its lock on each thread, which
// `T: Send` permits.
unsafe impl<T: Send> Send for List<T> {}

#[expect(unsafe_code, reason = "each pointer of the list is to a valid node (module docs)")]
impl<T> List<T> {
    pub(crate) const fn new() -> Self {
        Self {
            first: None,
            last: None,
            len: 0,
        }
    }

    /// The number of the waits.
    pub(crate) const fn len(&self) -> u32 {
        self.len
    }

    pub(crate) const fn is_empty(&self) -> bool {
        self.first.is_none()
    }

    /// Gives `f` the place of `node`.
    ///
    /// # Safety
    ///
    /// `node` is in this list, or it joins or leaves it in this call.
    unsafe fn place<R>(&mut self, node: NonNull<Node<T>>, f: impl FnOnce(&mut Place<T>) -> R) -> R {
        // SAFETY: the node is valid (module docs), and the `&mut` list holds the lock that orders each
        // access to its place.
        unsafe { node.as_ref() }
            .place
            .with_mut(|place| f(unsafe { &mut *place }))
    }

    /// Starts the wait of `node`, or continues it in its place. `waker` replaces the waker of an earlier
    /// poll, which the caller drops after it frees the lock.
    ///
    /// # Safety
    ///
    /// The future of `node` is pinned, and `node` is in this list or in none. The drop of that future
    /// calls [`List::leave`] under the lock of this list, unless the node is idle.
    pub(crate) unsafe fn wait(&mut self, node: &mut Node<T>, join: Join, waker: Waker) -> Option<Waker> {
        if !node.waits {
            node.waits = true;
            // Ordering: `Relaxed`: the lock publishes the node.
            node.ended.store(false, Ordering::Relaxed);
        }
        let node = NonNull::from(node);
        // SAFETY: the node meets the contract of the caller, and each neighbour is in this list.
        unsafe {
            let old = self.place(node, |place| place.waker.replace(waker));
            if old.is_none() {
                let (prev, next) = match join {
                    Join::First => (None, self.first),
                    Join::Last => (self.last, None),
                };
                self.len += 1;
                self.place(node, |place| (place.prev, place.next) = (prev, next));
                self.join(prev, Some(node));
                self.join(Some(node), next);
            }
            old
        }
    }

    /// Ends the wait of `node` for its owner. Gives the waker of a wait that no holder of the lock ended,
    /// which the caller drops after it frees the lock.
    ///
    /// # Safety
    ///
    /// `node` is in this list or in none.
    pub(crate) unsafe fn leave(&mut self, node: &mut Node<T>) -> Option<Waker> {
        if node.idle() {
            return None;
        }
        node.waits = false;
        // SAFETY: the contract of the caller.
        unsafe { self.unlink(NonNull::from(node)) }
    }

    /// Ends the first wait, if `take` gives a result for what it carries. Gives the result, and the
    /// waker, which the caller wakes after it frees the lock.
    pub(crate) fn end<R>(&mut self, take: impl FnOnce(&mut T) -> Option<R>) -> Option<(R, Waker)> {
        let node = self.first?;
        // SAFETY: the node is in this list.
        let (taken, waker) = unsafe { (self.place(node, |place| take(&mut place.carried))?, self.unlink(node)) };
        // Ordering: `Release` gives the place to the owner, which can drop the node from now on.
        // SAFETY: the owner waits for this store, so the node is valid.
        unsafe { node.as_ref() }.ended.store(true, Ordering::Release);
        Some((taken, waker.expect("a node in a list has a waker")))
    }

    /// Takes `node` out of the list, and gives its waker. A node in no list has none.
    ///
    /// # Safety
    ///
    /// `node` is valid, and it is in this list or in none.
    unsafe fn unlink(&mut self, node: NonNull<Node<T>>) -> Option<Waker> {
        // SAFETY: the node is valid, and its neighbours are in this list.
        unsafe {
            let (prev, next, waker) = self.place(node, |place| (place.prev, place.next, place.waker.take()));
            if waker.is_some() {
                self.len -= 1;
                self.join(prev, next);
            }
            waker
        }
    }

    /// Makes `prev` and `next` neighbours. `None` is the end of the list.
    ///
    /// # Safety
    ///
    /// Each node is in this list.
    unsafe fn join(&mut self, prev: Option<NonNull<Node<T>>>, next: Option<NonNull<Node<T>>>) {
        // SAFETY: the contract of the caller.
        unsafe {
            match prev {
                Some(prev) => self.place(prev, |place| place.next = next),
                None => self.first = next,
            }
            match next {
                Some(next) => self.place(next, |place| place.prev = prev),
                None => self.last = prev,
            }
        }
    }
}

/// Ends waits with `end` until it gives no waker, and wakes them. It frees the lock of `state` after each
/// two, so a hold is short, and it needs no memory for the wakers.
pub(crate) fn serve<'a, S>(lock: &'a Mutex<S>, mut state: Guard<'a, S>, mut end: impl FnMut(&mut S) -> Option<Waker>) {
    while let Some(first) = end(&mut state) {
        let second = end(&mut state);
        drop(state);
        first.wake();
        let Some(second) = second else {
            return;
        };
        second.wake();
        state = lock.lock();
    }
}

/// Polls `step`, which takes the lock of a primitive. When it has to wait, runs it again with a clone of
/// the waker of `cx` for its node. So the clone, which is foreign code, runs with the lock free.
#[inline]
pub(crate) fn attempt<R>(cx: &Context<'_>, mut step: impl FnMut(Option<Waker>) -> Poll<R>) -> Poll<R> {
    match step(None) {
        Poll::Pending => step(Some(cx.waker().clone())),
        ready => ready,
    }
}
