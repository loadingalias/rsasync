//! The named risks: a concurrent return and acquire issues one slot twice, a return while the home
//! arms or disarms its wait loses the wake or uses the waker at the same time as the home, and a
//! return during the drop of the pool frees the pool too early or never. A slot that the pool gives
//! two times, or loses, shows as a wrong set of slots at the end of a model. A lost wake shows as a
//! count of wakes that disagrees with the result of the arm, and a shared use of the waker as a
//! data race of the loom cell. A pool that is not freed keeps its charge in the budget.

use alloc::vec::Vec;
use core::alloc::Layout;
use core::num::{NonZeroU32, NonZeroU64};

use super::{Arm, LocalPool, Pool, PoolEmpty};
use crate::buffer::{Buffer, Lease};
use crate::capacity::Budget;
use crate::sync::atomic::{AtomicUsize, Ordering};

/// A waker that counts its wakes.
struct Wakes(AtomicUsize);

impl std::task::Wake for Wakes {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// A count of wakes, and its waker.
fn wakes() -> (std::sync::Arc<Wakes>, core::task::Waker) {
    let wakes = std::sync::Arc::new(Wakes(AtomicUsize::new(0)));
    (std::sync::Arc::clone(&wakes), core::task::Waker::from(wakes))
}

/// The units of the budget of a model.
const UNITS: u64 = 4096;

fn budget() -> Budget {
    Budget::new(NonZeroU64::new(UNITS).unwrap())
}

fn pool(slots: u32) -> Pool {
    pool_of(&budget(), slots)
}

fn pool_of(budget: &Budget, slots: u32) -> Pool {
    let slot = Layout::from_size_align(8, 8).unwrap();
    Pool::new(budget, NonZeroU32::new(slots).unwrap(), slot).unwrap()
}

fn local_pool(budget: &Budget, slots: u32) -> LocalPool {
    let slot = Layout::from_size_align(8, 8).unwrap();
    LocalPool::new(budget, NonZeroU32::new(slots).unwrap(), slot).unwrap()
}

/// Checks `f` in each thread order within a preemption bound of 3.
fn model(f: impl Fn() + Sync + Send + 'static) {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(f);
}

#[test]
fn a_concurrent_return_and_acquire_never_issue_one_slot_twice() {
    model(|| {
        let mut pool = pool(2);
        let first = pool.acquire().unwrap();
        let second = Lease::from(pool.acquire().unwrap());
        let view = second.view(..).unwrap();
        let mut expected = [first.as_ptr().addr(), second.as_ptr().addr()];
        expected.sort_unstable();

        let returns_first = loom::thread::spawn(move || drop(first));
        let returns_view = loom::thread::spawn(move || drop(view));
        drop(second);
        // The home acquires while the slots return.
        let early = pool.acquire().ok();
        returns_first.join().unwrap();
        returns_view.join().unwrap();

        // Each slot comes back exactly one time.
        let late: Vec<_> = core::iter::from_fn(|| pool.acquire().ok()).collect();
        let mut issued: Vec<_> = early.iter().chain(&late).map(|slot| slot.as_ptr().addr()).collect();
        issued.sort_unstable();
        assert_eq!(issued, expected);
    });
}

#[test]
fn the_last_of_two_concurrent_views_returns_the_slot_once() {
    model(|| {
        let mut pool = pool(1);
        let lease = Lease::from(pool.acquire().unwrap());
        let (one, two) = (lease.view(..).unwrap(), lease.view(..).unwrap());
        drop(lease);

        let drops_one = loom::thread::spawn(move || drop(one));
        drop(two);
        drops_one.join().unwrap();

        let slot = pool.acquire().unwrap();
        assert_eq!(pool.acquire().unwrap_err(), PoolEmpty);
        drop(slot);
    });
}

/// The first clones of a lease that has no clone yet, on two threads at once, each count it: its
/// slot stays in use while the lease lives, and it returns once after the last owner drops.
#[test]
fn the_first_clones_of_a_lone_lease_on_two_threads_keep_its_slot_until_its_last_owner() {
    model(|| {
        let mut pool = pool(1);
        let lease = loom::sync::Arc::new(Lease::from(pool.acquire().unwrap()));
        let shared = loom::sync::Arc::clone(&lease);
        let clones = loom::thread::spawn(move || drop(Lease::clone(&shared)));
        drop(Lease::clone(&lease));
        clones.join().unwrap();

        // The lease lives, so its slot is not free.
        assert_eq!(pool.acquire().unwrap_err(), PoolEmpty);
        drop(lease);
        let slot = pool.acquire().unwrap();
        assert_eq!(pool.acquire().unwrap_err(), PoolEmpty);
        drop(slot);
    });
}

/// A return while the home arms either wakes the home one time, or makes the arm give `Returned`
/// and wakes nothing. Either way the slot comes back.
#[test]
fn a_return_while_the_home_arms_wakes_the_home_or_makes_the_arm_give_returned() {
    model(|| {
        let mut pool = pool(1);
        let slot = pool.acquire().unwrap();
        let (wakes, waker) = wakes();
        let returns = loom::thread::spawn(move || drop(slot));
        let armed = pool.arm(&waker);
        // `Returned` means that the slot is free at once.
        let early = (armed == Arm::Returned).then(|| pool.acquire().unwrap());
        returns.join().unwrap();
        let expected = usize::from(armed == Arm::Armed);
        assert_eq!(wakes.0.load(Ordering::Relaxed), expected);
        assert!(early.is_some() || pool.acquire().is_ok());
    });
}

/// The slot of the pool, after its return on another thread: the home yields until the return
/// pushes it, so the return can still hold the waker of a wait.
fn returned(pool: &mut Pool) -> crate::buffer::Backing {
    loop {
        if let Ok(slot) = pool.acquire() {
            return slot;
        }
        loom::thread::yield_now();
    }
}

/// The home takes the slot whose return holds the waker of its first wait, and waits again with a
/// second waker while no slot is free. Each waker gets one wake: the second at once, or at the next
/// return.
#[test]
fn an_arm_while_a_return_holds_the_waker_of_an_earlier_wait_wakes_the_new_waker() {
    model(|| {
        let mut pool = pool(1);
        let slot = pool.acquire().unwrap();
        let (first, waker) = wakes();
        assert_eq!(pool.arm(&waker), Arm::Armed);
        let returns = loom::thread::spawn(move || drop(slot));
        let again = returned(&mut pool);
        let (second, waker) = wakes();
        assert_eq!(pool.arm(&waker), Arm::Armed);
        returns.join().unwrap();
        drop(again);
        assert_eq!(first.0.load(Ordering::Relaxed), 1);
        assert_eq!(second.0.load(Ordering::Relaxed), 1);
    });
}

/// A return during the drop of the pool, and a return after it: the last of the pool and its slots
/// frees the pool one time, so the budget gets its charge back.
#[test]
fn a_return_during_the_drop_of_the_pool_frees_the_pool_once() {
    model(|| {
        let budget = budget();
        let mut pool = pool_of(&budget, 2);
        let (one, two) = (pool.acquire().unwrap(), pool.acquire().unwrap());
        let returns = loom::thread::spawn(move || drop(one));
        drop(pool);
        drop(two);
        returns.join().unwrap();
        assert_eq!(budget.available(), UNITS);
    });
}

/// The home takes its slot back, and drops the pool while the return of the slot can still hold
/// the waker: the pool is freed one time, after that return, and keeps no waker.
#[test]
fn a_return_that_holds_the_waker_during_the_drop_of_the_pool_frees_the_pool_once() {
    model(|| {
        let budget = budget();
        let mut pool = pool_of(&budget, 1);
        let slot = pool.acquire().unwrap();
        let (wakes, waker) = wakes();
        assert_eq!(pool.arm(&waker), Arm::Armed);
        drop(waker);
        let returns = loom::thread::spawn(move || drop(slot));
        let again = returned(&mut pool);
        drop(pool);
        drop(again);
        returns.join().unwrap();
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
        assert_eq!(std::sync::Arc::strong_count(&wakes), 1);
        assert_eq!(budget.available(), UNITS);
    });
}

/// Two concurrent returns after an arm wake the home one time, and the pool keeps no waker.
#[test]
fn two_concurrent_returns_after_an_arm_wake_the_home_once() {
    model(|| {
        let mut pool = pool(2);
        let (one, two) = (pool.acquire().unwrap(), pool.acquire().unwrap());
        let (wakes, waker) = wakes();
        assert_eq!(pool.arm(&waker), Arm::Armed);
        drop(waker);
        let returns = loom::thread::spawn(move || drop(one));
        drop(two);
        returns.join().unwrap();
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
        assert_eq!(std::sync::Arc::strong_count(&wakes), 1);
    });
}

/// A second arm, and then a disarm, while a slot returns: the return and the home never use the
/// waker at one time, the one return wakes at most once, and the pool keeps no waker.
#[test]
fn an_arm_and_a_disarm_while_a_slot_returns_share_no_waker() {
    model(|| {
        let mut pool = pool(1);
        let slot = pool.acquire().unwrap();
        let (wakes, waker) = wakes();
        assert_eq!(pool.arm(&waker), Arm::Armed);
        let returns = loom::thread::spawn(move || drop(slot));
        let _ = pool.arm(&waker);
        pool.disarm();
        returns.join().unwrap();
        assert!(wakes.0.load(Ordering::Relaxed) <= 1);
        drop((pool, waker));
        assert_eq!(std::sync::Arc::strong_count(&wakes), 1);
    });
}

/// A local pool takes one slot back on its own thread and one from another thread, while the home
/// acquires: only the home uses its free list, and each slot comes back exactly one time.
#[test]
fn returns_on_the_home_and_on_another_thread_never_issue_one_slot_of_a_local_pool_twice() {
    model(|| {
        let budget = budget();
        let mut pool = local_pool(&budget, 2);
        let (one, two) = (pool.acquire().unwrap(), pool.acquire().unwrap());
        let mut expected = [one.as_ptr().addr(), two.as_ptr().addr()];
        expected.sort_unstable();

        let returns = loom::thread::spawn(move || drop(one));
        drop(two);
        let early = pool.acquire().ok();
        returns.join().unwrap();

        let late: Vec<_> = core::iter::from_fn(|| pool.acquire().ok()).collect();
        let mut issued: Vec<_> = early.iter().chain(&late).map(|slot| slot.as_ptr().addr()).collect();
        issued.sort_unstable();
        assert_eq!(issued, expected);
    });
}

/// A local pool drops while one slot returns on another thread, and then its other slot returns
/// on its own thread: the last of them frees the pool one time.
#[test]
fn returns_on_the_home_and_on_another_thread_after_the_drop_of_a_local_pool_free_it_once() {
    model(|| {
        let budget = budget();
        let mut pool = local_pool(&budget, 2);
        let (one, two) = (pool.acquire().unwrap(), pool.acquire().unwrap());
        let returns = loom::thread::spawn(move || drop(one));
        drop(pool);
        drop(two);
        returns.join().unwrap();
        assert_eq!(budget.available(), UNITS);
    });
}
