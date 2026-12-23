//! The named risks: a worker steals a task while another worker polls it, or the location of a
//! task is not the worker that polls it; a close that races a spawn leaves the task uncancelled, or
//! the pool does not end; a cancel from another thread that races the turns of two workers is lost;
//! the monitor waits with no deadline while a worker runs, and no worker wakes it (R427); a balance
//! that races the return of a worker from its park leaves its mark with no worker on its way, so no
//! later balance wakes a parked worker (R428); each worker waits, and none of them reads the
//! readiness queue (R432).

use core::cell::Cell;
use core::future::{Future as _, pending, poll_fn};
use core::num::NonZeroU64;
use core::task::Poll;

use super::{IDLE_LOOKS, Look, Place, Pool, Target, Turn, Wait};
use crate::capacity::Budget;
use crate::sync::Arc;
use crate::sync::atomic::{AtomicU32, Ordering};
use crate::task::{JoinHandle, Outcome, Reason, SpawnRefused};

fn budget() -> Budget {
    Budget::new(NonZeroU64::new(1 << 20).unwrap())
}

/// A pool of two workers in one cache domain, with `slots` slots.
fn pool(slots: u32) -> Arc<Pool> {
    Arc::new(Pool::new(&budget(), slots, &[None, None], 128).unwrap())
}

/// The slot of the task of `handle`.
fn slot_of<T>(handle: &JoinHandle<T>) -> u32 {
    match &handle.cancel.0 {
        Target::Movable(task) => task.slot,
        _ => panic!("a pool spawn gives a movable task"),
    }
}

loom::thread_local! {
    /// The lane of the worker of this thread, which the test sets and the pool does not read.
    static WORKER: Cell<u32> = Cell::new(u32::MAX);
}

/// Runs one turn of `lane` on another thread.
fn worker(pool: &Arc<Pool>, lane: u32) -> loom::thread::JoinHandle<Turn> {
    let pool = Arc::clone(pool);
    loom::thread::spawn(move || {
        WORKER.with(|worker| worker.set(lane));
        pool.turn(lane, &mut || 0, &|| 0)
    })
}

#[test]
fn a_task_is_polled_by_one_worker_at_a_time_and_its_location_is_that_worker() {
    let mut model = loom::model::Builder::new();
    // Three threads: 2 preemptions, as the other models with three threads.
    model.preemption_bound = Some(2);
    model.check(|| {
        let pool = pool(1);
        let slot = Arc::new(AtomicU32::new(u32::MAX));
        let polls = Arc::new(AtomicU32::new(0));
        let task = {
            let (pool, slot, polls) = (Arc::clone(&pool), Arc::clone(&slot), Arc::clone(&polls));
            poll_fn(move |cx| {
                let lane = WORKER.with(Cell::get);
                let own = slot.load(Ordering::Relaxed);
                assert_eq!(pool.shared.location[own as usize].load(Ordering::Relaxed), lane);
                // The first poll wakes its task, which another worker can then steal.
                if polls.fetch_add(1, Ordering::Relaxed) == 0 {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
        };
        let handle = Pool::spawn(Some(&pool), task, Place::Here).unwrap();
        slot.store(slot_of(&handle), Ordering::Relaxed);
        let (first, second) = (worker(&pool, 0), worker(&pool, 1));
        first.join().unwrap();
        second.join().unwrap();
        // Each poll that the two turns left runs here, as lane 0.
        WORKER.with(|worker| worker.set(0));
        for _ in 0..2 {
            pool.turn(0, &mut || 0, &|| 0);
        }
        assert!(matches!(handle.join_blocking(), Outcome::Completed(())));
        assert_eq!(polls.load(Ordering::Relaxed), 2);
    });
}

/// A pending task cannot finish on its own. Only shutdown can end it.
fn check_shutdown<F>(spawn: Result<JoinHandle<()>, SpawnRefused<F>>) {
    match spawn {
        Ok(handle) => assert!(matches!(handle.join_blocking(), Outcome::Cancelled)),
        Err(refused) => assert_eq!(refused.reason(), Reason::Closed),
    }
}

#[cfg(local_io)]
#[test]
fn the_last_failed_worker_cancels_a_spawn_that_reaches_a_detached_lane() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(|| {
        let pool = pool(1);
        pool.detach(0);
        let last = {
            let pool = Arc::clone(&pool);
            loom::thread::spawn(move || pool.detach(1))
        };
        // The first external spawn goes to lane 0. No worker will take another turn.
        let spawn = Pool::spawn(Some(&pool), pending::<()>(), Place::Here);
        last.join().unwrap();
        assert!(pool.ended());
        check_shutdown(spawn);
    });
}

#[test]
fn a_close_that_races_a_spawn_cancels_its_task_and_the_pool_ends() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let pool = pool(1);
        let spawner = {
            let pool = Arc::clone(&pool);
            loom::thread::spawn(move || Pool::spawn(Some(&pool), pending::<()>(), Place::Here))
        };
        let worker = worker(&pool, 0);
        pool.close();
        let spawn = spawner.join().unwrap();
        worker.join().unwrap();
        assert!((0..3).any(|_| pool.turn(1, &mut || 0, &|| 0) == Turn::Ended));
        check_shutdown(spawn);
    });
}

#[test]
fn a_cancel_from_another_thread_that_races_a_steal_ends_the_task_once_and_the_pool_ends() {
    let mut model = loom::model::Builder::new();
    // Three threads, and each turn of a worker searches the queues of the other: 1 preemption in
    // the default suite, so it stays near the other models in time; the R407 campaign raises it.
    model.preemption_bound = Some(1);
    model.max_branches = 10_000;
    model.check(|| {
        let pool = pool(1);
        let polls = Arc::new(AtomicU32::new(0));
        let task = {
            let polls = Arc::clone(&polls);
            // The first poll wakes its task, so either worker can take it. Then it waits, and only
            // the cancel ends it.
            poll_fn(move |cx| {
                if polls.fetch_add(1, Ordering::Relaxed) == 0 {
                    cx.waker().wake_by_ref();
                }
                Poll::<()>::Pending
            })
        };
        let handle = Pool::spawn(Some(&pool), task, Place::Here).unwrap();
        // The cancel comes from this thread while both workers turn.
        let (first, second) = (worker(&pool, 0), worker(&pool, 1));
        handle.cancel_handle().cancel();
        first.join().unwrap();
        second.join().unwrap();
        // The turns after the cancel drop the future. A lost cancel leaves the task waiting, and
        // its join pending.
        for _ in 0..3 {
            pool.turn(0, &mut || 0, &|| 0);
        }
        let mut join = core::pin::pin!(handle.join());
        let mut cx = core::task::Context::from_waker(core::task::Waker::noop());
        assert!(
            matches!(join.as_mut().poll(&mut cx), Poll::Ready(Outcome::Cancelled)),
            "the cancel was lost"
        );
    });
}

/// The monitor marks the pool idle while a worker comes back from its park. The worker ends the
/// mark and wakes the monitor, or the monitor sees the worker come back and waits with its deadline.
/// A monitor that waits with no deadline and gets no wake stops the model.
#[test]
fn a_worker_that_comes_back_while_the_monitor_marks_the_pool_idle_wakes_the_monitor_or_the_monitor_keeps_its_deadline()
{
    let mut model = loom::model::Builder::new();
    // Three threads: 2 preemptions, as the other models with three threads.
    model.preemption_bound = Some(2);
    model.check(|| {
        let pool = pool(1);
        // Both workers wait for a signal, and the monitor is one look from the mark.
        assert!(matches!(pool.park(0), Wait::Signal));
        assert!(matches!(pool.park(1), Wait::Signal));
        let mut quiet = 0;
        for _ in 1..IDLE_LOOKS {
            assert_eq!(pool.look(&mut quiet, 0), Look::Busy);
        }
        // The monitor thread waits on a spawned thread, so an unpark that its park did not use
        // stays on that thread. The start of the runtime gives the pool the thread before a worker
        // parks; here the monitor gives it before its look.
        let monitor = {
            let pool = Arc::clone(&pool);
            loom::thread::spawn(move || {
                pool.attach_monitor(Arc::new(loom::thread::current()));
                if pool.look(&mut quiet, 0) == Look::Idle {
                    loom::thread::park();
                }
            })
        };
        let runner = {
            let pool = Arc::clone(&pool);
            loom::thread::spawn(move || pool.unpark(0))
        };
        runner.join().unwrap();
        monitor.join().unwrap();
    });
}

/// A balance claims worker 0 while worker 0 comes back from its park by itself. When both end, no
/// worker is on its way, so the waking mark is clear: the claimed worker clears it after the claim.
/// A mark that stays would keep each later balance from waking a parked worker, and a task in the
/// remote list of a blocked worker would wait forever.
#[test]
fn a_balance_that_races_the_return_of_a_worker_from_its_park_leaves_no_waking_mark() {
    let mut model = loom::model::Builder::new();
    // Two threads.
    model.preemption_bound = Some(3);
    model.check(|| {
        let pool = pool(1);
        assert!(matches!(pool.park(0), Wait::Signal));
        let returning = {
            let pool = Arc::clone(&pool);
            loom::thread::spawn(move || pool.unpark(0))
        };
        pool.shared.balance();
        returning.join().unwrap();
        assert!(
            !pool.shared.waking.load(Ordering::Relaxed),
            "the waking mark stayed with no worker on its way"
        );
    });
}

/// Two workers each read the readiness queue in a look and then park. When both wait, exactly one of
/// them holds the seat. With no holder, no event would wake a worker again.
#[test]
fn when_each_worker_waits_one_of_them_holds_the_seat() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(|| {
        let pool = pool(1);
        let wait = |lane: u32| {
            let pool = Arc::clone(&pool);
            loom::thread::spawn(move || {
                if pool.sit(lane, 1).is_some() {
                    pool.rise(lane, 0, 1);
                }
                pool.sit(lane, 1).is_some()
            })
        };
        let (first, second) = (wait(0), wait(1));
        assert_ne!(first.join().unwrap(), second.join().unwrap());
    });
}
