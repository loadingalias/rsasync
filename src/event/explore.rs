//! The named risks: a notification of one that races the drop of the waiter that it chose, and a
//! notification of all that races the first poll of a wait that started before it, lose a wake. A
//! lost wake shows as a waiter that a notification must end, and that stays pending with no wake.

use core::future::Future;
use core::pin::pin;
use core::task::Context;

use super::Event;
use crate::sync::Arc;
use crate::wait::tests::counter;

/// Checks `f` in each thread order within a preemption bound of 3.
fn model(f: impl Fn() + Sync + Send + 'static) {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(f);
}

#[test]
fn a_notification_of_one_that_races_a_drop_of_the_first_waiter_reaches_the_next() {
    model(|| {
        let event = Arc::new(Event::new());
        let (_, waker_a) = counter();
        let (b, waker_b) = counter();
        let mut wait_b = pin!(event.wait());
        let notifier = {
            let mut wait_a = pin!(event.wait());
            assert!(wait_a.as_mut().poll(&mut Context::from_waker(&waker_a)).is_pending());
            assert!(wait_b.as_mut().poll(&mut Context::from_waker(&waker_b)).is_pending());
            let event = Arc::clone(&event);
            loom::thread::spawn(move || event.notify_one())
            // The first waiter drops here, while the notification can choose it.
        };
        notifier.join().unwrap();
        // The notification chose the dropped waiter, which gave it to the next one, or it chose the
        // next one after the drop.
        assert_eq!(b.get(), 1);
        assert!(wait_b.as_mut().poll(&mut Context::from_waker(&waker_b)).is_ready());
    });
}

#[test]
fn a_notification_of_all_that_races_the_first_poll_of_an_earlier_wait_ends_it() {
    model(|| {
        let event = Arc::new(Event::new());
        let (_, waker_a) = counter();
        let (b, waker_b) = counter();
        let mut wait_a = pin!(event.wait());
        assert!(wait_a.as_mut().poll(&mut Context::from_waker(&waker_a)).is_pending());
        let mut wait_b = pin!(event.wait());
        let notifier = {
            let event = Arc::clone(&event);
            loom::thread::spawn(move || event.notify_all())
        };
        let first = wait_b.as_mut().poll(&mut Context::from_waker(&waker_b));
        notifier.join().unwrap();
        // The second wait started before the notification: it ended at its first poll, or the
        // notification woke it.
        assert!(
            first.is_ready() || (b.get() == 1 && wait_b.as_mut().poll(&mut Context::from_waker(&waker_b)).is_ready())
        );
        assert!(wait_a.as_mut().poll(&mut Context::from_waker(&waker_a)).is_ready());
    });
}
