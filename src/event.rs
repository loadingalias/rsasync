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
//! waiters. A notification of all frees the lock of the event after each two waiters, and wakes them with
//! the lock free.
//!
//! # Orderings
//!
//! A short lock orders the list of the waiters, the permit, and the count of the notifications of all
//! (`crate::wait::list`). A notifier takes a waiter out of the list, ends its wait, and takes its waker
//! under the lock, and wakes it after it frees the lock.

use core::fmt;
use core::future::Future;
use core::mem;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};

use crate::sync::Mutex;
use crate::wait::list::{Join, List, Node, attempt, serve};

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

/// What a wait carries.
struct Notice {
    /// The generation of the event at the call of [`Event::wait`].
    generation: u64,
    /// A notification of one ended the wait.
    one: bool,
}

/// Whether a waiter of generation `waiter` waited before the notification of all that made
/// generation `notification`. The generations wrap, and a waiter in the list is at most a few
/// generations old, so a distance of up to half the range is a waiter before.
fn before(waiter: u64, notification: u64) -> bool {
    (1..=1 << 63).contains(&notification.wrapping_sub(waiter))
}

impl Inner {
    /// Ends the first wait for a notification of one, and gives its waker to wake after the lock is
    /// free. With no waiter, it keeps the permit.
    fn notify_one(&mut self) -> Option<Waker> {
        let woken = self.waiters.end(|notice| {
            notice.one = true;
            Some(())
        });
        self.permit |= woken.is_none();
        woken.map(|((), waker)| waker)
    }
}

impl Event {
    crate::sync::const_fn! {
        /// Makes an event with no waiter and no permit, for example for a `static`.
        #[must_use]
        pub fn new() -> Self {
            Self::with(false)
        }
    }

    crate::sync::const_fn! {
        /// Makes an event with no waiter, and with a permit if `permit` is set.
        pub(crate) fn with(permit: bool) -> Self {
            Self { inner: Mutex::new(Inner { waiters: List::new(), permit, generation: 0 }) }
        }
    }

    /// Gives the future of a wait. The wait counts from this call: a later [`Event::notify_all`]
    /// ends it, also before its first poll.
    pub fn wait(&self) -> Wait<'_> {
        let generation = self.inner.lock().generation;
        Wait {
            event: self,
            node: Node::new(Notice { generation, one: false }),
        }
    }

    /// Wakes the first waiter. With no waiter, keeps one permit, which the next wait takes at its
    /// first poll.
    pub fn notify_one(&self) {
        let woken = self.inner.lock().notify_one();
        if let Some(waker) = woken {
            waker.wake();
        }
    }

    /// Wakes each waiter that waits at this call, and keeps no permit. A wait that starts after
    /// this call does not end.
    pub fn notify_all(&self) {
        let mut inner = self.inner.lock();
        inner.generation = inner.generation.wrapping_add(1);
        let generation = inner.generation;
        // A waiter joins with the generation of its join, so the list holds the waiters in the order of
        // their generations.
        serve(&self.inner, inner, |inner| {
            let ended = inner
                .waiters
                .end(|notice| before(notice.generation, generation).then_some(()));
            ended.map(|((), waker)| waker)
        });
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

impl Wait<'_> {
    /// Takes the end of the wait, or waits with `waker`.
    #[expect(unsafe_code, reason = "the node of a pinned future joins the list")]
    fn step(self: Pin<&mut Self>, waker: Option<Waker>) -> Poll<()> {
        // SAFETY: nothing moves out of the future.
        let Self { event, node } = unsafe { self.get_unchecked_mut() };
        let mut inner = event.inner.lock();
        // SAFETY: only this event has a list for the node.
        let ended = unsafe { inner.waiters.take_end(node) }
            || node
                .carried(|notice| notice.generation != inner.generation || mem::take(&mut inner.permit))
                .unwrap_or(false);
        if ended {
            return Poll::Ready(());
        }
        // SAFETY: the future is pinned, and its drop calls `leave`.
        let _old = waker.and_then(|waker| unsafe { inner.waiters.wait(node, Join::Last, waker) });
        // The drop of the old waker comes after the end of the lock.
        drop(inner);
        Poll::Pending
    }
}

impl Future for Wait<'_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        crate::coop::poll(cx, |cx| attempt(cx, |waker| self.as_mut().step(waker)))
    }
}

impl Drop for Wait<'_> {
    #[expect(unsafe_code, reason = "the node is in the list of the event or in none")]
    fn drop(&mut self) {
        if self.node.idle() {
            return;
        }
        let (_old, next) = {
            let mut inner = self.event.inner.lock();
            let (waiters, node) = (&mut inner.waiters, &mut self.node);
            // SAFETY: only this event has a list for the node.
            let (ended, old) = unsafe { (waiters.take_end(node), waiters.leave(node)) };
            // A notification of one that this wait did not use goes to the next waiter.
            let unused = ended && node.carried(|notice| notice.one) == Some(true);
            (old, if unused { inner.notify_one() } else { None })
        };
        if let Some(waker) = next {
            waker.wake();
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
