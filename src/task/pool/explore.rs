//! The named risks: a worker steals a task while another worker polls it, or the location of a
//! task is not the worker that polls it; a close that races a spawn leaves the task uncancelled, or
//! the pool does not end; a cancel from another thread that races the turns of two workers is lost;
//! the monitor waits with no deadline while a worker runs, and no worker wakes it; a balance
//! that races the return of a worker from its park leaves its mark with no worker on its way, so no
//! later balance wakes a parked worker; each worker waits, and none of them reads the
//! readiness queue; a wake of a scheduled task publishes nothing, and the poll that follows misses
//! its event; a worker reads the slot of a task that it woke after a thief freed it; two spawns get one free slot.

use alloc::vec::Vec;
use core::cell::Cell;
use core::future::{Future as _, pending, poll_fn};
use core::num::NonZeroU64;
use core::task::Poll;

use super::{IDLE_LOOKS, Look, Place, Pool, Turn};
use crate::capacity::Budget;
use crate::sync::Arc;
use crate::sync::atomic::{AtomicU32, Ordering};
use crate::task::table::Taker;
use crate::task::{JoinError, JoinHandle, Reason, SpawnRefused};

fn budget() -> Budget {
    Budget::new(NonZeroU64::new(1 << 20).unwrap())
}

/// A pool of two workers in one cache domain, with `slots` slots.
fn pool(slots: u32) -> Arc<Pool> {
    Arc::new(Pool::new(&budget(), slots, &[None, None]).unwrap())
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
        pool.turn(lane, || 0, &mut || 0)
    })
}

/// The first poll gives its waker to the thread of lane 1. The wake then races the end of that poll. It goes
/// to the list of lane 0, from which each of the two workers can take the task. The next poll sees what
/// the thread wrote before the wake.
#[test]
fn a_task_is_polled_by_one_worker_at_a_time_and_its_location_is_that_worker() {
    let mut model = loom::model::Builder::new();
    // Each turn searches the queues of the other worker: 3 preemptions take minutes.
    model.preemption_bound = Some(2);
    model.check(|| {
        let pool = pool(1);
        let event = Arc::new(AtomicU32::new(0));
        let (first_poll, started) = loom::sync::mpsc::channel();
        let task = {
            let (pool, event) = (Arc::clone(&pool), Arc::clone(&event));
            let mut first_poll = Some(first_poll);
            poll_fn(move |cx| {
                let location = pool.shared.table[0].own.lane.load(Ordering::Relaxed);
                assert_eq!(location, WORKER.with(Cell::get));
                match first_poll.take() {
                    Some(first_poll) => {
                        first_poll.send(cx.waker().clone()).unwrap();
                        Poll::Pending
                    }
                    None => {
                        assert_eq!(event.load(Ordering::Relaxed), 1);
                        Poll::Ready(())
                    }
                }
            })
        };
        let handle = Pool::spawn(Some(&pool), task, Place::Here).unwrap();
        let other = worker(&pool, 0);
        let waker = started.recv().unwrap();
        event.store(1, Ordering::Relaxed);
        waker.wake();
        WORKER.with(|worker| worker.set(1));
        pool.turn(1, || 0, &mut || 0);
        other.join().unwrap();
        // A second poll that the two turns left runs here, as lane 0.
        WORKER.with(|worker| worker.set(0));
        pool.turn(0, || 0, &mut || 0);
        assert!(matches!(handle.join_blocking(), Ok(())));
    });
}

/// The second wake can find the task scheduled by the first one. The poll that follows still sees what the
/// thread wrote before the second wake, or another poll comes.
#[test]
fn a_wake_of_a_scheduled_task_is_not_lost() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(|| {
        let pool = pool(1);
        let event = Arc::new(AtomicU32::new(0));
        let (first_poll, started) = loom::sync::mpsc::channel();
        let task = {
            let event = Arc::clone(&event);
            let mut first_poll = Some(first_poll);
            poll_fn(move |cx| {
                if let Some(first_poll) = first_poll.take() {
                    first_poll.send(cx.waker().clone()).unwrap();
                }
                if event.load(Ordering::Relaxed) == 1 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
        };
        let handle = Pool::spawn(Some(&pool), task, Place::Here).unwrap();
        pool.turn(0, || 0, &mut || 0);
        let waker = started.recv().unwrap();
        let other = loom::thread::spawn(move || {
            waker.wake_by_ref();
            event.store(1, Ordering::Relaxed);
            waker.wake();
        });
        pool.turn(0, || 0, &mut || 0);
        other.join().unwrap();
        pool.turn(0, || 0, &mut || 0);
        assert!(matches!(handle.join_blocking(), Ok(())));
    });
}

/// A worker wakes an idle task into its own queue, as at an event of a socket. The other worker can steal and end the
/// task at once, and the next spawn then writes its slot. So the wake reads the slot only before the push.
#[test]
fn the_wake_of_a_worker_does_not_read_a_slot_that_a_thief_frees() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    // Three turns and two spawns.
    model.max_branches = 2_000;
    model.check(|| {
        let pool = pool(1);
        let (first_poll, started) = loom::sync::mpsc::channel();
        let mut first_poll = Some(first_poll);
        let task = poll_fn(move |cx| {
            first_poll.take().map_or(Poll::Ready(()), |first_poll| {
                first_poll.send(cx.waker().clone()).unwrap();
                Poll::Pending
            })
        });
        let handle = Pool::spawn(Some(&pool), task, Place::Here).unwrap();
        // After its turn, this thread is still worker 0.
        pool.turn(0, || 0, &mut || 0);
        let waker = started.recv().unwrap();
        let thief = {
            let pool = Arc::clone(&pool);
            loom::thread::spawn(move || {
                pool.turn(1, || 0, &mut || 0);
                // The pool has one slot, so this spawn needs the end of the first task.
                drop(Pool::spawn(Some(&pool), async {}, Place::Here));
            })
        };
        waker.wake();
        thief.join().unwrap();
        pool.turn(0, || 0, &mut || 0);
        assert!(matches!(handle.join_blocking(), Ok(())));
    });
}

/// A pending task cannot finish on its own. Only shutdown can end it.
fn check_shutdown<F>(spawn: Result<JoinHandle<()>, SpawnRefused<F>>) {
    match spawn {
        Ok(handle) => assert!(matches!(handle.join_blocking(), Err(JoinError::Cancelled))),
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
        assert!((0..3).any(|_| pool.turn(1, || 0, &mut || 0) == Turn::Ended));
        check_shutdown(spawn);
    });
}

/// The first poll wakes its task, so the cancel finds the task in a poll, in the queue of its worker, or
/// with no wake. Only the cancel ends the task.
#[test]
fn a_cancel_from_another_thread_that_races_a_steal_ends_the_task_once_and_the_pool_ends() {
    let mut model = loom::model::Builder::new();
    // Each turn searches the queues of the other worker: 3 preemptions take minutes.
    model.preemption_bound = Some(2);
    // Four turns with measured polls.
    model.max_branches = 2_000;
    model.check(|| {
        let pool = pool(1);
        let (first_poll, started) = loom::sync::mpsc::channel();
        let mut first_poll = Some(first_poll);
        let task = poll_fn(move |cx| {
            if let Some(first_poll) = first_poll.take() {
                cx.waker().wake_by_ref();
                first_poll.send(()).unwrap();
            }
            Poll::<()>::Pending
        });
        let handle = Pool::spawn(Some(&pool), task, Place::Here).unwrap();
        let other = worker(&pool, 0);
        started.recv().unwrap();
        handle.cancel();
        pool.turn(1, || 0, &mut || 0);
        other.join().unwrap();
        // A turn after the cancel drops the future. A lost cancel leaves the task waiting, and its
        // join pending.
        pool.turn(0, || 0, &mut || 0);
        let mut join = core::pin::pin!(handle);
        let mut cx = core::task::Context::from_waker(core::task::Waker::noop());
        assert!(
            matches!(join.as_mut().poll(&mut cx), Poll::Ready(Err(JoinError::Cancelled))),
            "the cancel was lost"
        );
        pool.close();
        assert_eq!(pool.turn(0, || 0, &mut || 0), Turn::Ended);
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
        pool.park(0);
        pool.park(1);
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
        pool.park(0);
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

/// Two threads outside the pool share a stock of free slots. The first slot of the stock can go and come back while the
/// other thread takes it. No slot has two holders, and each thread gets the two slots that it needs of the four.
#[test]
fn a_free_slot_goes_to_one_spawn_at_a_time() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(|| {
        let pool = pool(4);
        // A pool of two workers has two stocks for the other threads.
        let use_slots = |pool: &Pool, thread, count| {
            let table = &pool.shared.table;
            let take = |_| {
                let slot = table.take(&pool.shared, Taker::Other(thread)).expect("a slot is free");
                assert_eq!(slot.own.lane.swap(1, Ordering::Relaxed), 0, "the slot has one holder");
                slot
            };
            for slot in (0..count).map(take).collect::<Vec<_>>() {
                slot.own.lane.store(0, Ordering::Relaxed);
                table.give(slot, Taker::Other(thread));
            }
        };
        let first = {
            let pool = Arc::clone(&pool);
            loom::thread::spawn(move || {
                use_slots(&pool, 0, 4);
                let second = {
                    let pool = Arc::clone(&pool);
                    loom::thread::spawn(move || use_slots(&pool, 2, 2))
                };
                use_slots(&pool, 0, 2);
                second.join().unwrap();
                use_slots(&pool, 0, 4);
            })
        };
        first.join().unwrap();
    });
}
