//! An event: a notification with no value, which wakes waiting tasks.
//!
//! [`Event::wait`] gives a [`Wait`] future. [`Event::notify_one`] wakes the first waiter, or keeps
//! one permit for the next wait when no task waits. [`Event::notify_all`] wakes each waiter that
//! waits at its call, and keeps no permit.
//!
//! A wait counts from the call of [`Event::wait`], not from its first poll. Thus a notification of
//! all after that call ends the future, also before its first poll. Make the future before you
//! check the condition that you wait for, and then await it. A notification that comes between the
//! check and the first poll then ends the wait.
//!
//! ```
//! use core::pin::pin;
//! use core::task::{Context, Poll, Waker};
//!
//! use rsasync::event::Event;
//!
//! let event = Event::new();
//! let mut cx = Context::from_waker(Waker::noop());
//!
//! // A notification of one with no waiter keeps one permit, and the next wait takes it.
//! event.notify_one();
//! assert_eq!(pin!(event.wait()).poll(&mut cx), Poll::Ready(()));
//!
//! // A notification of all ends each wait that started before it.
//! let mut first = pin!(event.wait());
//! let mut second = pin!(event.wait());
//! assert!(first.as_mut().poll(&mut cx).is_pending());
//! event.notify_all();
//! assert_eq!(first.poll(&mut cx), Poll::Ready(()));
//! assert_eq!(second.poll(&mut cx), Poll::Ready(()));
//! ```
//!
//! # Order and cancellation
//!
//! - The waiters are in the order of their first polls. A notification of one wakes the first
//!   waiter. A future that finds a permit at its first poll takes it and does not wait.
//! - A permit holds at most one notification: a second notification of one with no waiter keeps no
//!   second permit.
//! - A drop of a future stops its wait. When a notification of one chose the future, and the future
//!   did not give `Ready`, the drop gives the notification to the next waiter. With no waiter, it
//!   keeps the notification as the permit.
//! - A forgotten future keeps its place. A notification of one can choose it, and that notification
//!   is then lost. Drop a future that you do not poll again.
//!
//! # Memory
//!
//! The waiter of a wait lives in its future, so a wait allocates nothing. The owners of the
//! futures bound the waiters, so the event has no count to size and no refusal for too many
//! waiters. A notification of all wakes its waiters in groups of 32: it frees the lock of the event
//! between two groups, and wakes each group with the lock free.
//!
//! # Orderings
//!
//! A short lock orders the list of the waiters, the permit, and the count of the notifications of
//! all. A notifier takes a waiter out of the list and changes its state under the lock. It takes the
//! waker of the waiter under the lock too, and wakes it after it frees the lock (`crate::wait::list`).
//! The waiter reads its state without the lock, and the handshake of its waker orders that read
//! (`crate::wait`): the waiter sees the new state at its recheck, or the wake reaches its waker. A
//! notifier can use a waiter until it frees the lock, so a waiter that a notification ended takes
//! the lock one time before its memory can go.

use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

use crate::sync::{
    Mutex,
    atomic::{AtomicU8, Ordering},
};
use crate::wait::Wake;
use crate::wait::list::{List, Node};

/// The most waiters that a notification of all wakes for one hold of the lock. The wakers wait on
/// the stack of the notifier, so the bound keeps that stack small.
const WAKES_PER_LOCK: usize = 32;

/// The state of a waiter: the wait has not joined the list.
const IDLE: u8 = 0;
/// The waiter is in the list.
const WAITING: u8 = 1;
/// A notification of one took the waiter out of the list.
const ONE: u8 = 2;
/// A notification of all took the waiter out of the list.
const ALL: u8 = 3;
/// The future gave `Ready`, and no notifier can use its waiter.
const DONE: u8 = 4;

/// An event that wakes waiting tasks. Share it with a reference or an `Arc`.
pub struct Event {
    inner: Mutex<Inner>,
}

struct Inner {
    waiters: List<Notice>,
    /// A notification of one that found no waiter.
    permit: bool,
    /// The number of the notifications of all, which wraps.
    generation: u64,
}

/// The state of one waiter.
struct Notice {
    /// The generation of the event at the call of [`Event::wait`].
    generation: u64,
    /// `IDLE`, `WAITING`, `ONE`, `ALL`, or `DONE`. Each change of a waiter that is in the list
    /// holds the lock. Each access is `Relaxed`: the lock and the handshake of the waker order them
    /// (module docs).
    state: AtomicU8,
}

/// Whether a waiter of generation `waiter` waited before the notification of all that made
/// generation `notification`. The generations wrap, and a waiter in the list is at most a few
/// generations old, so a distance of up to half the range is a waiter before.
fn before(waiter: u64, notification: u64) -> bool {
    (1..=1 << 63).contains(&notification.wrapping_sub(waiter))
}

impl Inner {
    /// Takes the first waiter out of the list for a notification of one, and gives its waker to
    /// wake after the lock is free. With no waiter, it keeps the permit.
    fn notify_one(&mut self) -> Option<Wake> {
        let Some(node) = self.waiters.pop() else {
            self.permit = true;
            return None;
        };
        node.data.state.store(ONE, Ordering::Relaxed);
        node.waiter.take()
    }
}

impl Event {
    /// Makes an event with no waiter and no permit.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                waiters: List::new(),
                permit: false,
                generation: 0,
            }),
        }
    }

    /// Gives the future of a wait. The wait counts from this call: a later [`Event::notify_all`]
    /// ends it, also before its first poll.
    pub fn wait(&self) -> Wait<'_> {
        let generation = self.inner.lock().generation;
        Wait {
            event: self,
            node: Node::new(Notice {
                generation,
                state: AtomicU8::new(IDLE),
            }),
        }
    }

    /// Wakes the first waiter. With no waiter, keeps one permit, which the next wait takes at its
    /// first poll.
    pub fn notify_one(&self) {
        let woken = self.inner.lock().notify_one();
        if let Some(wake) = woken {
            wake.wake();
        }
    }

    /// Wakes each waiter that waits at this call, and keeps no permit. A wait that starts after
    /// this call does not end.
    pub fn notify_all(&self) {
        let mut inner = self.inner.lock();
        inner.generation = inner.generation.wrapping_add(1);
        let generation = inner.generation;
        loop {
            let mut woken = [const { None }; WAKES_PER_LOCK];
            let mut full = true;
            for wake in &mut woken {
                // A waiter joins with the generation of its join, so the list holds the waiters
                // in the order of their generations.
                let Some(node) = inner.waiters.pop_if(|node| before(node.data.generation, generation)) else {
                    full = false;
                    break;
                };
                node.data.state.store(ALL, Ordering::Relaxed);
                *wake = node.waiter.take();
            }
            drop(inner);
            woken.into_iter().flatten().for_each(Wake::wake);
            if !full {
                return;
            }
            inner = self.inner.lock();
        }
    }
}

impl Default for Event {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Event").finish_non_exhaustive()
    }
}

/// The future of a wait of an [`Event`], from [`Event::wait`]. It gives `()` when a notification
/// ends the wait.
///
/// A drop stops the wait. Pin the future before you poll it, for example with `pin!` or `.await`.
#[must_use = "a future does nothing unless you poll it"]
pub struct Wait<'a> {
    event: &'a Event,
    node: Node<Notice>,
}

impl Future for Wait<'_> {
    type Output = ();

    #[expect(unsafe_code, reason = "the node of a pinned future joins the list")]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.into_ref().get_ref();
        let (node, state) = (&this.node, &this.node.data.state);
        crate::coop::poll(cx, |cx| {
            // Ordering: each access to the state is `Relaxed` (the field docs).
            match state.load(Ordering::Relaxed) {
                DONE => return Poll::Ready(()),
                IDLE => {
                    let mut inner = this.event.inner.lock();
                    if inner.generation != node.data.generation || core::mem::take(&mut inner.permit) {
                        state.store(DONE, Ordering::Relaxed);
                        return Poll::Ready(());
                    }
                    // SAFETY: the node is in no list, this future is pinned, and its drop takes
                    // the lock when the node joined.
                    unsafe { inner.waiters.push(node) };
                    state.store(WAITING, Ordering::Relaxed);
                }
                _ => {}
            }
            let polled = node
                .waiter
                .poll_wait(cx, || matches!(state.load(Ordering::Relaxed), ONE | ALL).then_some(()));
            if polled.is_ready() {
                // The notifier can use the node until it frees the lock. Wait for it, so that the
                // drop needs no lock.
                drop(this.event.inner.lock());
                state.store(DONE, Ordering::Relaxed);
            }
            polled
        })
    }
}

impl Drop for Wait<'_> {
    #[expect(unsafe_code, reason = "the node is in the list of the event or in none")]
    fn drop(&mut self) {
        let state = &self.node.data.state;
        // Ordering: as in `poll`. Only this future changes `IDLE` and `DONE`.
        if matches!(state.load(Ordering::Relaxed), IDLE | DONE) {
            return;
        }
        let woken = {
            let mut inner = self.event.inner.lock();
            match state.load(Ordering::Relaxed) {
                WAITING => {
                    // SAFETY: the node is valid, and it is in the list of this event.
                    unsafe { inner.waiters.remove((&self.node).into()) };
                    None
                }
                // A notification of one chose this wait, which did not use it.
                ONE => inner.notify_one(),
                _ => None,
            }
        };
        if let Some(wake) = woken {
            wake.wake();
        }
    }
}

impl fmt::Debug for Wait<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Wait").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, loom))]
mod explore;
