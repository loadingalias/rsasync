use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::task::Wake;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::{Pin, pin};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};

use super::{Event, Wait};
use crate::wait::tests::counter;

/// Polls `wait` one time with `waker`.
fn poll(wait: Pin<&mut Wait<'_>>, waker: &Waker) -> Poll<()> {
    wait.poll(&mut Context::from_waker(waker))
}

/// 10,000 waiters: more than one group of wakes for each hold of the lock.
#[test]
fn a_notification_of_all_wakes_each_of_ten_thousand_waiters_once_and_no_later_wait() {
    const MANY: usize = 10_000;
    let event = Event::new();
    let wakers: Vec<_> = (0..MANY).map(|_| counter()).collect();
    let (later_count, later_waker) = counter();
    let mut waits: Vec<_> = (0..MANY).map(|_| Box::pin(event.wait())).collect();

    #[cfg(feature = "std")]
    let before = crate::table::tests::allocations::count();
    for (wait, (_, waker)) in waits.iter_mut().zip(&wakers) {
        assert!(poll(wait.as_mut(), waker).is_pending());
    }
    event.notify_all();
    let mut later = pin!(event.wait());
    assert!(poll(later.as_mut(), &later_waker).is_pending());

    for (index, (wait, (count, waker))) in waits.iter_mut().zip(&wakers).enumerate() {
        assert_eq!(count.get(), 1, "the waiter {index} got one wake");
        assert!(poll(wait.as_mut(), waker).is_ready());
    }
    drop(waits);
    #[cfg(feature = "std")]
    assert_eq!(crate::table::tests::allocations::count() - before, 0);
    // The later wait started after the notification, so it still waits.
    assert_eq!((later_count.get(), poll(later, &later_waker)), (0, Poll::Pending));
}

/// A task in a loop waits again at once. A notification that ended this wait too could run for ever.
#[cfg(feature = "std")]
#[test]
fn a_wait_that_starts_while_a_notification_of_all_runs_does_not_end() {
    use std::sync::Barrier;

    /// Its wake runs from one meeting at the barrier to the next one.
    struct Meet(Barrier);

    impl Wake for Meet {
        fn wake(self: Arc<Self>) {
            self.0.wait();
            self.0.wait();
        }
    }

    let event = Event::new();
    let meet = Arc::new(Meet(Barrier::new(2)));
    let (count, waker) = counter();
    // The notification looks for more waiters only after the wakes of two.
    let (mut first, mut second) = (pin!(event.wait()), pin!(event.wait()));
    assert!(poll(first.as_mut(), &Waker::from(Arc::clone(&meet))).is_pending());
    assert!(poll(second.as_mut(), Waker::noop()).is_pending());
    std::thread::scope(|scope| {
        let notifier = scope.spawn(|| event.notify_all());
        meet.0.wait();
        let mut later = pin!(event.wait());
        let start = poll(later.as_mut(), &waker);
        meet.0.wait();
        notifier.join().unwrap();
        assert_eq!(
            (start, count.get(), poll(later, &waker)),
            (Poll::Pending, 0, Poll::Pending)
        );
    });
}

/// The pattern of a waiter: make the future, check the condition, then await. A notification
/// between the check and the first poll ends the wait.
#[test]
fn a_wait_counts_from_its_call_so_a_notification_of_all_before_its_first_poll_ends_it() {
    let event = Event::new();
    let (_, waker) = counter();
    let mut wait = pin!(event.wait());
    event.notify_all();
    assert!(poll(wait.as_mut(), &waker).is_ready());
}

#[test]
fn a_notification_of_one_with_no_waiter_keeps_one_permit_and_no_second() {
    let event = Event::new();
    let (_, waker) = counter();
    event.notify_one();
    event.notify_one();
    assert!(poll(pin!(event.wait()), &waker).is_ready());
    assert!(poll(pin!(event.wait()), &waker).is_pending());
}

#[test]
fn a_dropped_waiter_that_a_notification_of_one_chose_gives_it_to_the_next_waiter() {
    let event = Event::new();
    let (a, waker_a) = counter();
    let (b, waker_b) = counter();
    let mut wait_b = pin!(event.wait());
    {
        let mut wait_a = pin!(event.wait());
        assert!(poll(wait_a.as_mut(), &waker_a).is_pending());
        assert!(poll(wait_b.as_mut(), &waker_b).is_pending());
        event.notify_one();
        assert_eq!((a.get(), b.get()), (1, 0));
    }
    // The drop of the chosen waiter gave its notification to the next one.
    assert_eq!(b.get(), 1);
    assert!(poll(wait_b.as_mut(), &waker_b).is_ready());

    // With no next waiter, the drop keeps the notification as the permit.
    {
        let mut wait = pin!(event.wait());
        assert!(poll(wait.as_mut(), &waker_a).is_pending());
        event.notify_one();
    }
    assert!(poll(pin!(event.wait()), &waker_a).is_ready());
}

/// A waker that notifies all waiters of its event again when it wakes.
struct Again {
    event: Event,
    wakes: AtomicUsize,
}

impl Wake for Again {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::Relaxed);
        self.event.notify_all();
    }
}

#[test]
fn a_waker_that_notifies_the_event_again_does_not_deadlock() {
    let again = Arc::new(Again {
        event: Event::new(),
        wakes: AtomicUsize::new(0),
    });
    let waker = Waker::from(Arc::clone(&again));
    for notify in [Event::notify_one, Event::notify_all] {
        let mut wait = pin!(again.event.wait());
        assert!(poll(wait.as_mut(), &waker).is_pending());
        notify(&again.event);
        assert!(poll(wait, &waker).is_ready());
    }
    assert_eq!(again.wakes.load(Ordering::Relaxed), 2);
}
