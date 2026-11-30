use alloc::boxed::Box;
use alloc::vec::Vec;
use core::assert_matches;
use core::future::Future;
use core::num::NonZeroU64;
use core::pin::{Pin, pin};
use core::task::{Context, Poll};

use super::{AboveBound, Acquire, Acquirer, budget};
use crate::capacity::Budget;
use crate::wait::tests::counter;

/// A budget of `bound` units, and its acquirer.
fn waiting(bound: u64) -> (Budget, Acquirer) {
    budget(NonZeroU64::new(bound).unwrap()).unwrap()
}

#[test]
fn a_release_wakes_the_waiters_in_the_order_of_their_waits() {
    let (budget, mut first) = waiting(10);
    let (mut second, mut third) = (first.clone(), first.clone());
    let mut held = budget.reserve(10).unwrap();

    let (a, waker_a) = counter();
    let (b, waker_b) = counter();
    let (c, waker_c) = counter();
    let mut wait_a = pin!(first.acquire(5).unwrap());
    let mut wait_b = pin!(second.acquire(1).unwrap());
    let mut wait_c = pin!(third.acquire(5).unwrap());
    assert!(wait_a.as_mut().poll(&mut Context::from_waker(&waker_a)).is_pending());
    assert!(wait_b.as_mut().poll(&mut Context::from_waker(&waker_b)).is_pending());
    assert!(wait_c.as_mut().poll(&mut Context::from_waker(&waker_c)).is_pending());

    // One free unit is enough for the second waiter, but the first waits for 5, so it stays
    // first, and the second does not take the unit.
    held.split(1).unwrap().release();
    assert_eq!((a.get(), b.get(), c.get()), (1, 0, 0));
    assert!(wait_a.as_mut().poll(&mut Context::from_waker(&waker_a)).is_pending());
    assert!(wait_b.as_mut().poll(&mut Context::from_waker(&waker_b)).is_pending());
    assert_eq!(budget.available(), 1);

    // Each waiter that gets its units wakes the next one.
    drop(held);
    assert_eq!((a.get(), b.get(), c.get()), (2, 0, 0));
    let Poll::Ready(got_a) = wait_a.as_mut().poll(&mut Context::from_waker(&waker_a)) else {
        panic!("the first waiter gets its units")
    };
    assert_eq!((a.get(), b.get(), c.get()), (2, 1, 0));
    let Poll::Ready(got_b) = wait_b.as_mut().poll(&mut Context::from_waker(&waker_b)) else {
        panic!("the second waiter gets its unit")
    };
    assert_eq!((got_a.amount(), got_b.amount(), c.get()), (5, 1, 1));
    // 4 units are free, and the third waiter waits for 5.
    assert!(wait_c.as_mut().poll(&mut Context::from_waker(&waker_c)).is_pending());
    drop(got_b);
    assert!(wait_c.as_mut().poll(&mut Context::from_waker(&waker_c)).is_ready());
}

#[test]
fn a_dropped_wait_leaves_the_budget_total_unchanged_and_wakes_the_next_waiter() {
    let (budget, mut first) = waiting(10);
    let (mut second, mut third) = (first.clone(), first.clone());
    // 4 units are free.
    let held = budget.reserve(6).unwrap();

    let (a, waker_a) = counter();
    let (b, waker_b) = counter();
    let mut wait_b = pin!(second.acquire(4).unwrap());
    {
        let mut wait_a = pin!(first.acquire(5).unwrap());
        assert!(wait_a.as_mut().poll(&mut Context::from_waker(&waker_a)).is_pending());

        // A later wait goes behind the first waiter, also when its own units are free. It holds
        // none of them, so its drop changes no total.
        {
            let (_, waker_c) = counter();
            let mut wait_c = pin!(third.acquire(2).unwrap());
            assert!(wait_c.as_mut().poll(&mut Context::from_waker(&waker_c)).is_pending());
            assert_eq!(budget.available(), 4);
        }
        assert_eq!(budget.available(), 4);
        assert!(wait_b.as_mut().poll(&mut Context::from_waker(&waker_b)).is_pending());

        // The release wakes the first waiter, and it drops with no poll.
        drop(held);
        assert_eq!((a.get(), b.get()), (1, 0));
    }
    // The drop held no units, and it passed the wake to the next waiter.
    assert_eq!((budget.available(), b.get()), (10, 1));
    let Poll::Ready(permit) = wait_b.as_mut().poll(&mut Context::from_waker(&waker_b)) else {
        panic!("the next waiter gets the units")
    };
    assert_eq!((permit.amount(), budget.available()), (4, 6));
}

#[test]
fn a_wait_for_zero_units_ends_at_once_and_a_wait_above_the_bound_is_refused() {
    let (budget, mut first) = waiting(10);
    let mut second = first.clone();
    let _held = budget.reserve(10).unwrap();
    let (_, waker) = counter();
    let mut cx = Context::from_waker(&waker);

    let mut wait = pin!(first.acquire(1).unwrap());
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    // A waiter is first, and no unit is free. A wait for zero units does not wait behind it.
    let zero = pin!(second.acquire(0).unwrap()).poll(&mut cx);
    assert_matches!(zero, Poll::Ready(permit) if permit.amount() == 0);
    assert_eq!(
        second.acquire(11).unwrap_err(),
        AboveBound {
            requested: 11,
            bound: 10
        }
    );
}

/// The waiters of each test with many waiters: no count of places sizes them.
const MANY: usize = 10_000;

/// Polls `wait` one time, and checks that it waits.
fn pend(wait: Pin<&mut Acquire<'_>>, waker: &core::task::Waker) {
    assert!(wait.poll(&mut Context::from_waker(waker)).is_pending());
}

/// 10,000 waiters, and one in the middle that drops: each other waiter gets one wake, in the order
/// of the waits, and no wait, wake, or drop allocates.
#[test]
fn ten_thousand_waiters_get_their_units_in_order_with_no_allocation() {
    let (budget, acquirer) = waiting(1);
    let mut acquirers: Vec<Acquirer> = (0..MANY).map(|_| acquirer.clone()).collect();
    let wakers: Vec<_> = (0..MANY).map(|_| counter()).collect();
    let mut waits: Vec<Option<Pin<Box<Acquire<'_>>>>> = acquirers
        .iter_mut()
        .map(|acquirer| Some(Box::pin(acquirer.acquire(1).unwrap())))
        .collect();
    let held = budget.reserve(1).unwrap();
    // On macOS, the first lock of a `std::sync::Mutex` allocates.
    pend(waits[0].as_mut().unwrap().as_mut(), &wakers[0].1);

    #[cfg(feature = "std")]
    let before = crate::table::tests::allocations::count();
    for (wait, (_, waker)) in waits.iter_mut().zip(&wakers).skip(1) {
        pend(wait.as_mut().unwrap().as_mut(), waker);
    }
    // A waiter in the middle stops its wait. It is not first, so it wakes no other waiter.
    waits[MANY / 2] = None;
    drop(held);
    for (index, (count, waker)) in wakers.iter().enumerate() {
        let Some(wait) = waits[index].as_mut() else {
            assert_eq!(count.get(), 0, "the dropped waiter {index} got no wake");
            continue;
        };
        assert_eq!(count.get(), 1, "the waiter {index} is first, and it got one wake");
        let Poll::Ready(permit) = wait.as_mut().poll(&mut Context::from_waker(waker)) else {
            panic!("the waiter {index} is first, and the unit is free")
        };
        waits[index] = None;
        drop(permit);
    }
    #[cfg(feature = "std")]
    assert_eq!(crate::table::tests::allocations::count() - before, 0);
    assert_eq!(budget.available(), 1);
}

/// A forgotten future keeps its place in front of 10,000 waiters. The next wait of its acquirer
/// continues at that place, and a drop of an acquirer removes its forgotten future.
#[test]
#[expect(clippy::mem_forget, reason = "the test forgets futures that wait, as a caller can")]
fn a_forgotten_future_keeps_its_place_until_its_acquirer_waits_again_or_drops() {
    let (budget, acquirer) = waiting(1);
    let (mut lost, mut dropped) = (acquirer.clone(), Some(acquirer.clone()));
    let mut acquirers: Vec<Acquirer> = (0..MANY).map(|_| acquirer.clone()).collect();
    let wakers: Vec<_> = (0..MANY).map(|_| counter()).collect();
    let (_, waker) = counter();
    let held = budget.reserve(1).unwrap();

    // The first waiter, and the waiter in the middle, are forgotten futures. A waiter joins the
    // order at its first poll.
    let mut forgotten = Box::pin(lost.acquire(1).unwrap());
    pend(forgotten.as_mut(), &waker);
    core::mem::forget(forgotten);
    let (half, rest) = acquirers.split_at_mut(MANY / 2);
    let mut waits: Vec<_> = half
        .iter_mut()
        .map(|acquirer| Box::pin(acquirer.acquire(1).unwrap()))
        .collect();
    for (wait, (_, waker)) in waits.iter_mut().zip(&wakers) {
        pend(wait.as_mut(), waker);
    }
    let mut forgotten = Box::pin(dropped.as_mut().unwrap().acquire(1).unwrap());
    pend(forgotten.as_mut(), &waker);
    core::mem::forget(forgotten);
    waits.extend(rest.iter_mut().map(|acquirer| Box::pin(acquirer.acquire(1).unwrap())));
    for (wait, (_, waker)) in waits.iter_mut().zip(&wakers).skip(MANY / 2) {
        pend(wait.as_mut(), waker);
    }

    // The release wakes the forgotten future, which stays first.
    drop(held);
    assert_eq!(wakers[0].0.get(), 0);
    // The next wait of its acquirer takes its place, and gets the unit before each other waiter.
    let Poll::Ready(permit) = pin!(lost.acquire(1).unwrap()).poll(&mut Context::from_waker(&waker)) else {
        panic!("the next wait of the acquirer is first, and the unit is free")
    };
    assert_eq!(wakers[0].0.get(), 1);
    drop(permit);

    for (index, (wait, (count, waker))) in waits.iter_mut().zip(&wakers).enumerate() {
        if index == MANY / 2 {
            // The second forgotten future is first now. A drop of its acquirer removes it.
            assert_eq!(count.get(), 0);
            drop(dropped.take());
        }
        assert_eq!(count.get(), 1, "the waiter {index} is first, and it got one wake");
        let Poll::Ready(permit) = wait.as_mut().poll(&mut Context::from_waker(waker)) else {
            panic!("the waiter {index} is first, and the unit is free")
        };
        drop(permit);
    }
    assert_eq!(budget.available(), 1);
}

/// Each refusal of the allocator gives `AllocError`, and keeps no memory. A budget whose
/// allocation aborts the process fails.
#[cfg(feature = "std")]
#[test]
fn a_budget_that_the_allocator_refuses_keeps_no_memory() {
    use core::alloc::AllocError;

    use crate::table::tests::allocations::each_refusal;

    let bound = NonZeroU64::new(8).unwrap();
    let refusals = each_refusal(|| budget(bound));
    assert!(!refusals.is_empty());
    assert!(refusals.iter().all(|refusal| *refusal == (AllocError, 0)));
}
