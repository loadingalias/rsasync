use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::task::Wake;
use alloc::vec::Vec;
use core::assert_matches;
use core::num::NonZeroU64;
use core::pin::{Pin, pin};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};

use super::{AboveBound, Acquirer};
use crate::allocations::allocations;
use crate::capacity::{Budget, Permit};

/// The wakes of one waiter.
pub(super) struct Wakes(AtomicUsize);

impl Wakes {
    pub(super) fn get(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// A count of wakes, and its waker.
pub(super) fn wakes() -> (Arc<Wakes>, Waker) {
    let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
    (Arc::clone(&wakes), Waker::from(wakes))
}

/// A budget of `bound` units.
pub(super) fn budget(bound: u64) -> Budget {
    Budget::new(NonZeroU64::new(bound).unwrap())
}

/// Polls `acquirer` one time for `amount` units, which the bound permits.
pub(super) fn poll(acquirer: Pin<&mut Acquirer>, waker: &Waker, amount: u64) -> Poll<Permit> {
    acquirer
        .poll_acquire(&mut Context::from_waker(waker), amount)
        .map(Result::unwrap)
}

#[test]
fn a_release_gives_its_units_to_the_first_waiters_in_order_and_wakes_only_them() {
    let budget = budget(10);
    let mut held = budget.reserve(10).unwrap();
    let ((a, waker_a), (b, waker_b), (c, waker_c)) = (wakes(), wakes(), wakes());
    let mut first = pin!(budget.acquirer());
    let mut second = pin!(budget.acquirer());
    let mut third = pin!(budget.acquirer());
    assert!(poll(first.as_mut(), &waker_a, 5).is_pending());
    assert!(poll(second.as_mut(), &waker_b, 1).is_pending());
    assert!(poll(third.as_mut(), &waker_c, 5).is_pending());

    // One free unit is enough for the second waiter. But the first one waits for 5, so no waiter
    // wakes, and a poll of the second one takes nothing.
    held.split(1).unwrap().release();
    assert_eq!((a.get(), b.get(), c.get()), (0, 0, 0));
    assert!(poll(second.as_mut(), &waker_b, 1).is_pending());
    assert_eq!(budget.available(), 1);

    // The 10 units are enough for the first two waiters. A reservation that does not wait takes only
    // the rest.
    drop(held);
    assert_eq!((a.get(), b.get(), c.get()), (1, 1, 0));
    assert_eq!(budget.reserve(5).unwrap_err().available, 4);
    let Poll::Ready(got) = poll(first, &waker_a, 5) else {
        panic!("the first waiter has its units")
    };
    assert_eq!((got.amount(), budget.available()), (5, 4));
    drop(got);
    assert_eq!((a.get(), b.get(), c.get(), budget.available()), (1, 1, 1, 4));
}

#[test]
fn a_dropped_wait_gives_its_place_and_its_units_to_the_next_waiter() {
    let budget = budget(10);
    let held = budget.reserve(6).unwrap();
    let ((a, waker_a), (b, waker_b)) = (wakes(), wakes());
    let [mut first, mut second, mut third] = [5, 4, 8].map(|amount| Box::pin(budget.acquire(amount)));
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(second.as_mut().poll(&mut Context::from_waker(&waker_a)).is_pending());
    assert!(third.as_mut().poll(&mut Context::from_waker(&waker_b)).is_pending());

    // 4 units are free, and the first waiter needs 5. After its drop, the second one gets them.
    assert_eq!((a.get(), budget.available()), (0, 4));
    drop(first);
    assert_eq!((a.get(), budget.available()), (1, 0));
    // The second waiter drops before its poll takes the units.
    drop(held);
    assert_eq!((b.get(), budget.available()), (0, 6));
    drop(second);
    assert_eq!((b.get(), budget.available()), (1, 2));
    let got = third.as_mut().poll(&mut Context::from_waker(&waker_b));
    assert_matches!(got, Poll::Ready(Ok(permit)) if permit.amount() == 8);
    assert_eq!(budget.available(), 10);
}

#[test]
fn a_wait_for_zero_units_ends_at_once_and_a_wait_above_the_bound_is_refused() {
    let budget = budget(10);
    let _held = budget.reserve(10).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let mut wait = pin!(budget.acquire(1));
    assert!(wait.as_mut().poll(&mut cx).is_pending());

    // A waiter is first, and no unit is free. A wait for zero units does not wait behind it.
    let zero = pin!(budget.acquire(0)).poll(&mut cx);
    assert_matches!(zero, Poll::Ready(Ok(permit)) if permit.amount() == 0);
    let above = pin!(budget.acquire(11)).poll(&mut cx);
    let refusal = AboveBound {
        requested: 11,
        bound: 10,
    };
    assert_matches!(above, Poll::Ready(Err(refused)) if refused == refusal);
}

/// A connection asks for a different amount in each turn. Its wait keeps its place until it gets the
/// units or stops.
#[test]
fn an_acquirer_keeps_its_place_when_its_amount_changes_and_gives_it_up_at_a_stop() {
    let budget = budget(10);
    let mut held = budget.reserve(10).unwrap();
    let ((a, waker_a), (b, waker_b)) = (wakes(), wakes());
    let mut first = pin!(budget.acquirer());
    let mut second = pin!(budget.acquirer());
    assert!(poll(first.as_mut(), &waker_a, 8).is_pending());
    assert!(poll(second.as_mut(), &waker_b, 1).is_pending());
    held.split(3).unwrap().release();

    // The first acquirer now needs 4 units, and then 3. Its own poll gets them, so nothing wakes.
    assert!(poll(first.as_mut(), &waker_a, 4).is_pending());
    let got = poll(first.as_mut(), &waker_a, 3).map(|permit| permit.amount());
    assert_eq!((got, a.get()), (Poll::Ready(3), 0));
    // The permit is gone again, so the second acquirer has its unit. The next wait of the first one
    // goes behind it.
    assert!(poll(first.as_mut(), &waker_a, 3).is_pending());
    assert_eq!((a.get(), b.get(), budget.available()), (0, 1, 2));

    // The second acquirer needs more than it got, and it is still before the first one.
    assert!(poll(second.as_mut(), &waker_b, 4).is_pending());
    assert_eq!((a.get(), budget.available()), (0, 3));
    held.split(1).unwrap().release();
    assert_eq!((a.get(), b.get(), budget.available()), (0, 2, 0));
    // It needs less than it got, and it takes only that.
    let Poll::Ready(got) = poll(second, &waker_b, 2) else {
        panic!("the second acquirer has 4 units")
    };
    assert_eq!((got.amount(), budget.available()), (2, 2));

    // A stop gives the units back that the acquirer did not take. A second stop changes nothing.
    drop(got);
    assert_eq!((a.get(), budget.available()), (1, 1));
    first.as_mut().stop();
    first.stop();
    assert_eq!(budget.available(), 4);
}

/// Two tasks poll one connection. The last poll gives the waker that counts.
#[test]
fn a_release_wakes_only_the_waker_of_the_latest_poll() {
    let budget = budget(1);
    let held = budget.reserve(1).unwrap();
    let ((a, waker_a), (b, waker_b)) = (wakes(), wakes());
    let mut acquirer = pin!(budget.acquirer());
    assert!(poll(acquirer.as_mut(), &waker_a, 1).is_pending());
    assert!(poll(acquirer.as_mut(), &waker_b, 1).is_pending());
    drop(held);
    assert_eq!((a.get(), b.get()), (0, 1));
}

/// A task of rsasync that loops on free units yields when its poll budget ends.
#[cfg(feature = "poll-budget")]
#[test]
fn an_acquisition_with_no_poll_budget_left_wakes_its_task_and_takes_no_units() {
    let budget = budget(2);
    let (count, waker) = wakes();
    let mut cx = Context::from_waker(&waker);
    let mut acquirer = pin!(budget.acquirer());
    let ready = crate::coop::with(&mut crate::coop::Terms::new(1), || {
        [
            pin!(budget.acquire(1)).poll(&mut cx).is_ready(),
            pin!(budget.acquire(1)).poll(&mut cx).is_ready(),
            acquirer.as_mut().poll_acquire(&mut cx, 1).is_ready(),
        ]
    });
    assert_eq!(
        (ready.unwrap(), count.get(), budget.available()),
        ([true, false, false], 2, 2)
    );
    assert!(acquirer.poll_acquire(&mut cx, 1).is_ready());
}

/// 10,000 waiters, and one in the middle that drops. Two releases give the units to the two halves in
/// the order of the waits. No wait, wake, or drop allocates.
#[test]
fn ten_thousand_waiters_get_their_units_in_order_with_no_allocation() {
    // Miri interprets each step.
    const MANY: usize = if cfg!(miri) { 100 } else { 10_000 };
    let budget = budget(MANY as u64);
    let wakers: Vec<_> = (0..MANY).map(|_| wakes()).collect();
    let mut waits: Vec<Option<Pin<Box<Acquirer>>>> = (0..MANY).map(|_| Some(Box::pin(budget.acquirer()))).collect();
    let mut held = budget.reserve(MANY as u64).unwrap();

    let ((), made) = allocations(|| {
        for (wait, (_, waker)) in waits.iter_mut().zip(&wakers) {
            assert!(poll(wait.as_mut().unwrap().as_mut(), waker, 1).is_pending());
        }
        let dropped = MANY / 4;
        waits[dropped] = None;
        let woken = |index: usize| wakers[index].0.get();
        // One unit less than half, because the dropped waiter needs none.
        held.split(MANY as u64 / 2 - 1).unwrap().release();
        for index in 0..MANY {
            assert_eq!(
                woken(index),
                usize::from(index < MANY / 2 && index != dropped),
                "the waiter {index}"
            );
        }
        drop(held);
        assert_eq!(budget.available(), 1);
        for (index, wait) in waits.iter_mut().enumerate() {
            assert_eq!(woken(index), usize::from(index != dropped), "the waiter {index}");
            if let Some(mut wait) = wait.take() {
                assert!(poll(wait.as_mut(), &wakers[index].1, 1).is_ready());
            }
        }
    });
    assert_eq!((made, budget.available()), (0, MANY as u64));
}
