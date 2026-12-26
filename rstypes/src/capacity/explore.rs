//! The named risks: a double release in a concurrent split and release, units whose earlier use does not
//! happen before their next use, and a last use that frees the state of a budget too early, two times,
//! or never. A double release shows as a total above the bound at the end of a model. Loom tracks the
//! allocation of the state, and it reports an access that does not happen before the end of the state.

use core::num::NonZeroU64;

use loom::sync::Arc;
use loom::sync::atomic::{AtomicBool, Ordering};

use super::{Budget, Permit};

fn budget(bound: u64) -> Budget {
    Budget::new(NonZeroU64::new(bound).unwrap())
}

/// Checks `f` in each thread order within a preemption bound of 3.
pub(super) fn model(f: impl Fn() + Sync + Send + 'static) {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(f);
}

/// Uses `held` on another thread, and then releases it. The use is a `Relaxed` store of `true` in the
/// value that it gives. The next owner of the units must read `true`.
pub(super) fn release(held: Permit) -> (loom::thread::JoinHandle<()>, Arc<AtomicBool>) {
    let used = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&used);
    let releaser = loom::thread::spawn(move || {
        used.store(true, Ordering::Relaxed);
        drop(held);
    });
    (releaser, seen)
}

/// A caller can take one unit as the right to change shared data.
#[test]
fn the_use_of_a_unit_happens_before_its_next_reservation() {
    model(|| {
        let budget = budget(1);
        let (releaser, used) = release(budget.reserve(1).unwrap());
        assert!(budget.reserve(1).is_err() || used.load(Ordering::Relaxed));
        releaser.join().unwrap();
    });
}

#[test]
fn a_concurrent_split_and_release_never_releases_twice() {
    model(|| {
        let budget = budget(4);
        let mut whole = budget.reserve(4).unwrap();
        let mut moved = whole.split(2).unwrap();

        let splitter = loom::thread::spawn(move || {
            let part = moved.split(1).unwrap();
            part.release();
            drop(moved);
        });
        let other = budget.clone();
        let reserver = loom::thread::spawn(move || {
            // It races with the releases, so it gets its units only if they are free.
            if let Ok(permit) = other.reserve(3) {
                assert_eq!(permit.amount(), 3);
            }
        });
        drop(whole);
        splitter.join().unwrap();
        reserver.join().unwrap();

        assert_eq!(budget.available(), 4);
    });
}

#[test]
fn a_credit_batch_and_a_reservation_never_take_the_budget_above_its_bound() {
    model(|| {
        let budget = budget(4);
        let mut credit = budget.credit(1);

        let other = budget.clone();
        let reserver = loom::thread::spawn(move || {
            if let Ok(permit) = other.reserve(2) {
                permit.release();
            }
        });
        if credit.charge(2).is_ok() {
            credit.refund(2).unwrap();
            assert_eq!(credit.idle(), 1);
        }
        drop(credit);
        reserver.join().unwrap();

        assert_eq!(budget.available(), 4);
    });
}

/// The last handle and the last units go on three threads at once. One of them, and no other, frees
/// the state.
#[test]
fn the_last_of_a_handle_and_two_permits_frees_the_budget_once() {
    model(|| {
        let budget = budget(2);
        let mut one = budget.reserve(2).unwrap();
        let two = one.split(1).unwrap();
        let first = loom::thread::spawn(move || drop(one));
        let second = loom::thread::spawn(move || drop(two));
        drop(budget);
        first.join().unwrap();
        second.join().unwrap();
    });
}

/// A clone of the budget reserves and releases while the other handle goes.
#[test]
fn a_handle_that_goes_during_a_reservation_of_another_one_ends_nothing() {
    model(|| {
        let budget = budget(1);
        let other = budget.clone();
        let reserver = loom::thread::spawn(move || {
            let permit = other.reserve(1).unwrap();
            drop(other);
            assert_eq!(permit.amount(), 1);
        });
        drop(budget);
        reserver.join().unwrap();
    });
}
