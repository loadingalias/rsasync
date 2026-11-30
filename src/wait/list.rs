//! The waiter list: the waiters of an event or of a waiting reservation, in the order in which they
//! joined it.
//!
//! Each [`Node`] lives in the future that waits. Thus a wait allocates nothing and has no count to
//! size: the owners of the futures bound the waiters. A [`List`] lives under the short lock of its
//! primitive, and each access to the links of a node holds that lock through `&mut List`.
//!
//! # Soundness
//!
//! The list holds pointers to its nodes. It uses a pointer only while the node is valid:
//!
//! - A node joins a list only while its future is pinned. The drop guarantee of `Pin` keeps the
//!   memory of a pinned value valid until its drop. Thus a future that never drops, such as a
//!   forgotten one, keeps a valid node in the list forever.
//! - The owner of a node takes the lock in the drop of its future, before the memory goes. When the
//!   node is in the list, the owner removes it. When a publisher took the node out of the list, the
//!   lock waits for that publisher, which can use the node while it holds the lock.
//!
//! [`List::push`] and [`List::replace`] state these two rules as their safety contract. The waker of
//! a node goes through the handshake of its [`Waiter`]. A publisher takes the waker under the lock
//! with [`Waiter::take`], and wakes it after it frees the lock, so no waker runs under the lock.

use core::marker::PhantomPinned;
use core::ptr::{self, NonNull};

use super::Waiter;
use crate::sync::UnsafeCell;

/// A waiter of a list, which lives in the future that waits. `T` is the state of the waiter that
/// its primitive keeps.
pub(crate) struct Node<T> {
    pub(crate) waiter: Waiter,
    pub(crate) data: T,
    /// The holder of the lock of the list uses them.
    links: UnsafeCell<Links<T>>,
    _pinned: PhantomPinned,
}

struct Links<T> {
    prev: Option<NonNull<Node<T>>>,
    next: Option<NonNull<Node<T>>>,
    /// The node is in a list.
    linked: bool,
}

impl<T> Links<T> {
    const OUT: Self = Self {
        prev: None,
        next: None,
        linked: false,
    };
}

impl<T> Node<T> {
    pub(crate) fn new(data: T) -> Self {
        Self {
            waiter: Waiter::new(),
            data,
            links: UnsafeCell::new(Links::OUT),
            _pinned: PhantomPinned,
        }
    }

    /// The address of the node, which identifies it while it is in a list.
    pub(crate) fn addr(&self) -> usize {
        ptr::from_ref(self).addr()
    }
}

#[expect(
    unsafe_code,
    clippy::non_send_fields_in_send_ty,
    reason = "the lock of the list orders each access to the links"
)]
// SAFETY: only the holder of the lock of the list uses the links, and the waiter is `Send`.
unsafe impl<T: Send> Send for Node<T> {}

#[expect(unsafe_code, reason = "the lock of the list orders each access to the links")]
// SAFETY: a shared node gives its links only to the holder of the lock of its list, and the waiter
// is `Sync`.
unsafe impl<T: Sync> Sync for Node<T> {}

/// The nodes of a list, first in, first out. It lives under the lock of its primitive.
pub(crate) struct List<T> {
    first: Option<NonNull<Node<T>>>,
    last: Option<NonNull<Node<T>>>,
}

#[expect(unsafe_code, reason = "a list moves between threads only under its lock")]
// SAFETY: the list gives its nodes to the holder of its lock on each thread, so a node is shared
// between threads, which `T: Sync` permits.
unsafe impl<T: Sync> Send for List<T> {}

#[expect(unsafe_code, reason = "each pointer of the list is to a valid node (module docs)")]
impl<T> List<T> {
    pub(crate) const fn new() -> Self {
        Self {
            first: None,
            last: None,
        }
    }

    /// Gives `f` the links of `node`.
    ///
    /// # Safety
    ///
    /// `node` is valid: it is in this list, or it meets the contract of [`List::push`].
    unsafe fn links<R>(&mut self, node: NonNull<Node<T>>, f: impl FnOnce(&mut Links<T>) -> R) -> R {
        // SAFETY: the node is valid (the caller), and the `&mut` list holds the lock that orders
        // each access to the links.
        unsafe { node.as_ref() }
            .links
            .with_mut(|links| f(unsafe { &mut *links }))
    }

    /// The first node of the list.
    pub(crate) fn first(&self) -> Option<&Node<T>> {
        // SAFETY: a node in the list is valid (module docs).
        self.first.map(|node| unsafe { node.as_ref() })
    }

    /// Takes the first node out of the list when `take` gives `true` for it. The node stays valid
    /// while the caller holds the lock (module docs).
    pub(crate) fn pop_if(&mut self, take: impl FnOnce(&Node<T>) -> bool) -> Option<&Node<T>> {
        let first = self.first?;
        // SAFETY: a node in the list is valid (module docs).
        if !take(unsafe { first.as_ref() }) {
            return None;
        }
        // SAFETY: the node is in this list.
        unsafe { self.remove(first) };
        // SAFETY: the owner of the node takes the lock before the memory goes (module docs).
        Some(unsafe { first.as_ref() })
    }

    /// Takes the first node out of the list, as [`List::pop_if`] does.
    pub(crate) fn pop(&mut self) -> Option<&Node<T>> {
        self.pop_if(|_| true)
    }

    /// Adds `node` at the end of the list.
    ///
    /// # Safety
    ///
    /// `node` is in no list, and its future is pinned. The drop of that future takes the lock of
    /// this list (module docs).
    pub(crate) unsafe fn push(&mut self, node: &Node<T>) {
        let (node, last) = (NonNull::from(node), self.last);
        // SAFETY: the node meets the contract of `push` (the caller).
        unsafe {
            self.links(node, |links| {
                assert!(!links.linked, "a node joins one list at a time");
                *links = Links {
                    prev: last,
                    next: None,
                    linked: true,
                };
            });
        }
        match last {
            // SAFETY: the last node is in this list.
            Some(last) => unsafe { self.links(last, |links| links.next = Some(node)) },
            None => self.first = Some(node),
        }
        self.last = Some(node);
    }

    /// Removes `node` from the list, if it is in it.
    ///
    /// # Safety
    ///
    /// `node` is valid, and it is in this list or in none.
    pub(crate) unsafe fn remove(&mut self, node: NonNull<Node<T>>) {
        // SAFETY: the node is valid (the caller).
        let Links { prev, next, linked } = unsafe { self.links(node, |links| core::mem::replace(links, Links::OUT)) };
        if !linked {
            return;
        }
        match prev {
            // SAFETY: a neighbour of a node in this list is in this list.
            Some(prev) => unsafe { self.links(prev, |links| links.next = next) },
            None => self.first = next,
        }
        match next {
            // SAFETY: as above.
            Some(next) => unsafe { self.links(next, |links| links.prev = prev) },
            None => self.last = prev,
        }
    }

    /// Puts `new` at the place of `old` in the list, or at the end when `old` is in no list.
    ///
    /// # Safety
    ///
    /// `old` is valid, and it is in this list or in none. `new` meets the contract of
    /// [`List::push`].
    pub(crate) unsafe fn replace(&mut self, old: NonNull<Node<T>>, new: &Node<T>) {
        // SAFETY: `old` is valid (the caller).
        let Links { prev, next, linked } = unsafe { self.links(old, |links| core::mem::replace(links, Links::OUT)) };
        if !linked {
            // SAFETY: `new` meets the contract of `push` (the caller).
            return unsafe { self.push(new) };
        }
        let new = NonNull::from(new);
        // SAFETY: `new` meets the contract of `push`, and each neighbour of `old` is in this list.
        unsafe {
            self.links(new, |links| {
                assert!(!links.linked, "a node joins one list at a time");
                *links = Links {
                    prev,
                    next,
                    linked: true,
                };
            });
            match prev {
                Some(prev) => self.links(prev, |links| links.next = Some(new)),
                None => self.first = Some(new),
            }
            match next {
                Some(next) => self.links(next, |links| links.prev = Some(new)),
                None => self.last = Some(new),
            }
        }
    }
}
