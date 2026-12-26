//! The named risks: a release that races a new wait, a new waker, a cancel, another release, or a
//! reservation leaves a waiter with no units and no wake, and a release that serves a waiter uses the
//! state of the budget after its last use. A lost wake shows as a waiter that has no units and whose
//! waker no wake reached. Loom reports a state that nothing frees or that two uses free, and an access
//! that does not happen before the end of the state.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::pin::pin;

use loom::sync::atomic::Ordering;

use super::GRANTS;
use super::tests::{budget, poll, wakes};
use crate::capacity::explore::{model, release};

#[test]
fn a_release_that_races_a_new_wait_reaches_it() {
    model(|| {
        let budget = budget(1);
        let (releaser, used) = release(budget.reserve(1).unwrap());

        let (count, waker) = wakes();
        let mut acquirer = pin!(budget.acquirer());
        // The first poll takes the free unit or waits. The second one finds the unit that the release
        // gave, or waits again.
        let ready = (0..2).any(|_| poll(acquirer.as_mut(), &waker, 1).is_ready());
        assert!(!ready || used.load(Ordering::Relaxed));
        releaser.join().unwrap();
        assert!(ready || (count.get() == 1 && poll(acquirer, &waker, 1).is_ready()));
        assert_eq!(budget.available(), 1);
    });
}

#[test]
fn a_release_that_races_a_new_waker_wakes_it() {
    model(|| {
        let budget = budget(1);
        let held = budget.reserve(1).unwrap();
        let ((_, old), (count, new)) = (wakes(), wakes());
        let mut acquirer = pin!(budget.acquirer());
        assert!(poll(acquirer.as_mut(), &old, 1).is_pending());

        let releaser = loom::thread::spawn(move || drop(held));
        let ready = poll(acquirer.as_mut(), &new, 1).is_ready();
        releaser.join().unwrap();
        assert!(ready || (count.get() == 1 && poll(acquirer, &new, 1).is_ready()));
    });
}

#[test]
fn a_release_that_races_a_cancel_of_the_first_waiter_reaches_the_next() {
    model(|| {
        let budget = budget(1);
        let held = budget.reserve(1).unwrap();
        let ((_, waker_a), (b, waker_b)) = (wakes(), wakes());
        let mut first = pin!(budget.acquirer());
        let mut second = pin!(budget.acquirer());
        assert!(poll(first.as_mut(), &waker_a, 1).is_pending());
        assert!(poll(second.as_mut(), &waker_b, 1).is_pending());

        let releaser = loom::thread::spawn(move || drop(held));
        first.stop();
        releaser.join().unwrap();
        assert_eq!((b.get(), poll(second, &waker_b, 1).is_ready()), (1, true));
        assert_eq!(budget.available(), 1);
    });
}

/// One of the releases can find the lock taken. The other one then serves the waiter with the units of
/// both.
#[test]
fn two_releases_that_race_reach_a_waiter_that_needs_both() {
    model(|| {
        let budget = budget(2);
        let mut held = budget.reserve(2).unwrap();
        let other = held.split(1).unwrap();
        let (count, waker) = wakes();
        let mut acquirer = pin!(budget.acquirer());
        assert!(poll(acquirer.as_mut(), &waker, 2).is_pending());

        let (releaser, used) = release(other);
        drop(held);
        let ready = poll(acquirer.as_mut(), &waker, 2).is_ready();
        assert!(!ready || used.load(Ordering::Relaxed));
        releaser.join().unwrap();
        assert!(ready || (count.get() == 1 && poll(acquirer, &waker, 2).is_ready()));
        assert_eq!(budget.available(), 2);
    });
}

/// The waiter needs the free unit too. A reservation of one unit can take it first, and its release then
/// serves the waiter. The budget refuses a reservation of two units. That reservation has the lock for a
/// moment, so it can be the one that serves the waiter.
#[test]
fn a_reservation_that_races_a_release_leaves_the_waiter_its_units() {
    for amount in [1, 2] {
        model(move || reservation_against_release(amount));
    }
}

fn reservation_against_release(amount: u64) {
    let budget = budget(2);
    let held = budget.reserve(1).unwrap();
    let (count, waker) = wakes();
    let mut acquirer = pin!(budget.acquirer());
    assert!(poll(acquirer.as_mut(), &waker, 2).is_pending());

    let other = budget.clone();
    let reserver = loom::thread::spawn(move || drop(other.reserve(amount)));
    drop(held);
    reserver.join().unwrap();
    assert_eq!((count.get(), poll(acquirer, &waker, 2).is_ready()), (1, true));
    assert_eq!(budget.available(), 2);
}

/// One hold of the lock serves `GRANTS` waiters. A release with units for one more then wakes them, and
/// takes the lock again for the last one, unless the other release did.
#[test]
fn two_releases_that_race_reach_more_waiters_than_one_hold_of_the_lock_serves() {
    const WAITERS: usize = GRANTS + 1;
    const BOUND: u64 = WAITERS as u64 + 1;
    model(|| {
        let budget = budget(BOUND);
        let mut held = budget.reserve(BOUND).unwrap();
        let other = held.split(1).unwrap();
        let mut waiters: Vec<_> = (0..WAITERS).map(|_| (Box::pin(budget.acquirer()), wakes())).collect();
        for (acquirer, (_, waker)) in &mut waiters {
            assert!(poll(acquirer.as_mut(), waker, 1).is_pending());
        }

        let releaser = loom::thread::spawn(move || drop(held));
        drop(other);
        releaser.join().unwrap();
        for (mut acquirer, (count, waker)) in waiters {
            assert_eq!((count.get(), poll(acquirer.as_mut(), &waker, 1).is_ready()), (1, true));
        }
        assert_eq!(budget.available(), BOUND);
    });
}

/// The waiter can take its unit and go, and with it the last handle, before the release that served it
/// frees the lock. The release then ends the budget.
#[test]
fn a_release_that_serves_a_waiter_uses_nothing_of_the_budget_after_its_end() {
    model(|| {
        let budget = budget(1);
        let held = budget.reserve(1).unwrap();
        let (_, waker) = wakes();
        let mut acquirer = Box::pin(budget.acquirer());
        drop(budget);
        assert!(poll(acquirer.as_mut(), &waker, 1).is_pending());

        let releaser = loom::thread::spawn(move || drop(held));
        drop(poll(acquirer.as_mut(), &waker, 1));
        drop(acquirer);
        releaser.join().unwrap();
    });
}
