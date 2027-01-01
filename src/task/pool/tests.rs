//! The movable pool on a runtime: refusals, steals and locations, and the outcomes of its tasks.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::assert_matches;
use core::future::{pending, poll_fn};
use core::num::NonZeroU64;
use core::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::io::Write as _;
use std::sync::{Mutex, mpsc};
use std::time::Instant;

use super::{PARKED, Place, Pool, Turn, UNTOLD};
use crate::buffer::Backing;
use crate::capacity::Budget;
use crate::channel::mpmc;
use crate::driver::tests::wait_until;
use crate::driver::{Backend, Config, TcpOptions};
use crate::runtime::{Outcome, Runtime};
use crate::sync::Arc;
use crate::task::{
    JoinError, JoinHandle, POOL, Reason, Target, spawn_local, spawn_movable, spawn_movable_spread, yield_now,
};

/// The pool of this thread: a worker of a runtime with movable workers.
fn current() -> Arc<Pool> {
    POOL.with(|pool| pool.borrow().clone())
        .expect("a worker of the runtime has its pool")
}

/// The slot of the live task of `handle`.
fn slot_of<T>(handle: &JoinHandle<T>) -> u32 {
    match handle.cancel_handle().0 {
        Some(Target::Movable(slot, _)) => slot.slot().index,
        _ => panic!("the task is movable and did not end"),
    }
}

/// The lane of the worker of this thread, from the name that the runtime gives its thread.
fn lane() -> u32 {
    std::thread::current()
        .name()
        .and_then(|name| name.strip_prefix("rsasync-movable-"))
        .and_then(|lane| lane.parse().ok())
        .expect("a worker of the pool polls")
}

/// Work of `micros` microseconds on this thread with no runtime leaf: the work that a steal moves.
fn spin(micros: u64) {
    let end = Instant::now() + Duration::from_micros(micros);
    while Instant::now() < end {
        core::hint::spin_loop();
    }
}

#[test]
fn a_refused_movable_spawn_gives_its_future_back() {
    let refused = spawn_movable(async { 1 }).unwrap_err();
    assert_eq!(refused.reason(), Reason::NoPool, "this thread runs no runtime");

    let runtime = Runtime::builder().local_workers(1).build().unwrap();
    let handle = runtime.handle().unwrap();
    let refused = handle.spawn_movable(async { 1 }).unwrap_err();
    assert_eq!(refused.reason(), Reason::NoPool, "the runtime has no movable worker");
    drop(handle);
    drop(runtime.shutdown());

    let budget = Budget::new(NonZeroU64::new(crate::runtime::DEFAULT_BUDGET).unwrap());
    let runtime = Runtime::builder()
        .movable_workers(1)
        .task_slots(1)
        .budget(budget.clone())
        .build()
        .unwrap();
    let handle = runtime.handle().unwrap();
    let held = handle.spawn_movable(pending::<()>()).unwrap();
    let refused = handle.spawn_movable(async { 2 }).unwrap_err();
    assert_eq!(refused.reason(), Reason::NoSlot);
    assert_eq!(runtime.block_on(refused.into_inner()).unwrap(), 2);
    let report = runtime.shutdown();
    assert_eq!(report.movable_cancelled(), 1);
    assert_matches!(held.join_blocking(), Err(JoinError::Cancelled));
    let _all = budget.reserve(budget.available()).unwrap();
    let refused = handle.spawn_movable(async { 3 }).unwrap_err();
    assert_eq!(
        refused.reason(),
        Reason::Closed,
        "shutdown takes precedence over the budget"
    );
}

/// One worker spawns each task, so each one starts in the queue of that worker. The idle workers
/// steal them. Each poll checks that the location of its task is the worker that polls it.
#[test]
fn idle_workers_steal_an_imbalanced_load_and_each_poll_runs_at_the_location_of_its_task() {
    const WORKERS: u32 = 4;
    const TASKS: usize = 64;
    const POLLS: u32 = 8;
    let runtime = Runtime::builder().movable_workers(WORKERS).build().unwrap();
    let handle = runtime.handle().unwrap();
    let lanes = Arc::new(Mutex::new(Vec::new()));
    let producer = {
        let lanes = Arc::clone(&lanes);
        handle
            .spawn_movable(async move {
                let mut tasks = Vec::new();
                for _ in 0..TASKS {
                    let slot = Arc::new(AtomicU32::new(u32::MAX));
                    let (own, lanes) = (Arc::clone(&slot), Arc::clone(&lanes));
                    let mut polls = 0;
                    let task = poll_fn(move |cx| {
                        let pool = current();
                        let lane = lane();
                        // A poll before the spawn stored the slot has no check.
                        let slot = own.load(Ordering::Relaxed);
                        if slot != u32::MAX {
                            assert_eq!(pool.shared.table[slot].own.lane.load(Ordering::Relaxed), lane);
                            lanes.lock().unwrap().push(lane);
                        }
                        spin(100);
                        polls += 1;
                        if polls == POLLS {
                            Poll::Ready(())
                        } else {
                            cx.waker().wake_by_ref();
                            Poll::Pending
                        }
                    });
                    let task = spawn_movable(task).unwrap();
                    slot.store(slot_of(&task), Ordering::Relaxed);
                    tasks.push(task);
                }
                for task in tasks {
                    assert_matches!(task.await, Ok(()));
                }
            })
            .unwrap()
    };
    assert_matches!(producer.join_blocking(), Ok(()));
    let lanes = lanes.lock().unwrap();
    assert!(lanes.len() > TASKS, "most polls had their check: {}", lanes.len());
    let ran = (0..WORKERS).filter(|worker| lanes.contains(worker)).count();
    assert!(
        ran >= 2,
        "the idle workers stole no task: the polls ran on {ran} worker"
    );
}

/// An idle pool still accounts for a waker that an event source holds after shutdown.
#[test]
fn a_movable_waker_keeps_its_charge_after_the_idle_pool_shuts_down() {
    let budget = Budget::new(NonZeroU64::new(crate::runtime::DEFAULT_BUDGET).unwrap());
    let start = budget.available();
    let runtime = Runtime::builder()
        .movable_workers(1)
        .budget(budget.clone())
        .build()
        .unwrap();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(poll_fn(|cx| Poll::Ready(cx.waker().clone())))
        .unwrap();
    let waker = task.join_blocking().unwrap();
    drop(runtime.shutdown());
    assert!(budget.available() < start, "the waker still holds its slot");
    waker.wake();
    assert_eq!(budget.available(), start);
}

/// The outcomes of a movable task are those of a local task (`task::tests::each_outcome_is_reported`).
#[test]
fn a_movable_task_ends_with_each_outcome_of_a_local_task() {
    let runtime = Runtime::builder().movable_workers(2).build().unwrap();
    let handle = runtime.handle().unwrap();
    assert_matches!(handle.spawn_movable(async { 7 }).unwrap().join_blocking(), Ok(7));
    let panicked = handle
        .spawn_movable(async { panic!("the poll of a movable task panics") })
        .unwrap();
    assert_matches!(panicked.join_blocking(), Err(JoinError::Panicked(_)));

    let waiting = handle.spawn_movable(pending::<()>()).unwrap();
    let cancel = waiting.cancel_handle();
    std::thread::spawn(move || cancel.cancel()).join().unwrap();
    assert_matches!(waiting.join_blocking(), Err(JoinError::Cancelled));

    // The drop of a join handle does not cancel its task.
    let (sender, receiver) = mpsc::channel();
    drop(handle.spawn_movable(async move { sender.send(9).unwrap() }).unwrap());
    assert_eq!(receiver.recv().unwrap(), 9);

    let live = handle.spawn_movable(pending::<()>()).unwrap();
    let report = runtime.shutdown();
    assert_matches!(live.join_blocking(), Err(JoinError::Cancelled));
    assert_eq!(report.movable_cancelled(), 1);
    assert_eq!(report.workers().len(), 2);
    assert!(
        report
            .workers()
            .iter()
            .all(|worker| *worker.outcome() == Outcome::Joined)
    );
}

/// A worker polls its ready tasks in the order in which they became ready. So a spawn from another thread waits only
/// for the tasks before it, also when these tasks are ready again at each poll and fill the queue.
#[test]
fn tasks_that_are_always_ready_hold_back_no_spawn_from_another_thread() {
    const SPAWNS: u32 = 100;
    for busy in [1, super::TURN_TASKS + 1] {
        let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
        let pool = Pool::new(&budget, busy + SPAWNS, &[None]).unwrap();
        for _ in 0..busy {
            let always_ready = poll_fn(|cx| {
                cx.waker().wake_by_ref();
                Poll::<()>::Pending
            });
            drop(Pool::spawn(Some(&pool), always_ready, Place::Here).unwrap());
        }
        assert_eq!(pool.turn(0, || 0, &mut || 0), Turn::Busy);
        let ran = Arc::new(AtomicU32::new(0));
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..SPAWNS {
                    let ran = Arc::clone(&ran);
                    let task = async move {
                        ran.fetch_add(1, Ordering::Relaxed);
                    };
                    drop(Pool::spawn(Some(&pool), task, Place::Here).unwrap());
                }
            });
        });
        for _ in 0..(busy + SPAWNS).div_ceil(super::TURN_TASKS) {
            assert_eq!(pool.turn(0, || 0, &mut || 0), Turn::Busy);
        }
        assert_eq!(
            ran.load(Ordering::Relaxed),
            SPAWNS,
            "with {busy} tasks that are always ready"
        );
    }
}

/// Drives this worker until it has no work. Each task in these bursts needs one poll.
fn drain(pool: &Pool, lane: u32) -> Option<Turn> {
    core::iter::repeat_with(|| pool.turn(lane, || 0, &mut || 0)).find(|turn| *turn != Turn::Busy)
}

/// A close from another thread publishes every idle task while the one worker is between turns.
/// Each cancellation must remain in publication order across the capacity of the run queue.
#[test]
fn a_worker_drains_a_full_remote_list_in_publication_order_at_close() {
    struct Waiting {
        slot: u32,
        dropped: Arc<Mutex<Vec<u32>>>,
    }
    impl Drop for Waiting {
        fn drop(&mut self) {
            self.dropped.lock().unwrap().push(self.slot);
        }
    }

    let mut ordered = true;
    for slots in [1 << 14, 1 << 15, 1 << 16] {
        let budget = Budget::new(NonZeroU64::new(256 << 20).unwrap());
        let pool = Pool::new(&budget, slots, &[None]).unwrap();
        let dropped = Arc::new(Mutex::new(Vec::with_capacity(slots as usize)));
        for slot in 0..slots {
            let waiting = Waiting {
                slot,
                dropped: Arc::clone(&dropped),
            };
            drop(
                Pool::spawn(
                    Some(&pool),
                    async move {
                        pending::<()>().await;
                        drop(waiting);
                    },
                    Place::Here,
                )
                .unwrap(),
            );
        }
        assert_eq!(drain(&pool, 0), Some(Turn::Idle));
        let start = Instant::now();
        std::thread::scope(|scope| scope.spawn(|| pool.close()).join().unwrap());
        assert_eq!(drain(&pool, 0), Some(Turn::Ended));
        let elapsed = start.elapsed();
        assert_eq!(pool.cancelled(), slots);
        ordered &= dropped.lock().unwrap().iter().copied().eq(0..slots);
        writeln!(std::io::stdout().lock(), "{slots} idle tasks closed in {elapsed:?}").unwrap();
    }
    assert!(ordered, "the worker took a later cancellation before an earlier one");
}

#[test]
fn a_thief_can_finish_a_remote_burst_after_its_owner_stops_polling() {
    let slots = 2 * super::TURN_TASKS + 1;
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let pool = Pool::new(&budget, slots, &[None, None]).unwrap();
    assert_eq!(pool.turn(0, || 0, &mut || 0), Turn::Idle);
    for _ in 0..slots {
        drop(Pool::spawn(Some(&pool), pending::<()>(), Place::Here).unwrap());
    }
    assert_eq!(drain(&pool, 0), Some(Turn::Idle));
    std::thread::scope(|scope| scope.spawn(|| pool.close()).join().unwrap());
    assert_eq!(pool.turn(0, || 0, &mut || 0), Turn::Busy);
    let stolen = std::thread::scope(|scope| scope.spawn(|| drain(&pool, 1)).join().unwrap());
    assert_eq!(stolen, Some(Turn::Ended));
    assert_eq!(pool.cancelled(), slots);
}

/// While few workers run, a worker that another thread woke for a task takes it before it reads the readiness queue.
/// The events there came later, so with them first, the task would wait for one more poll.
#[cfg(all(movable_io, unix))]
#[test]
fn a_worker_takes_the_task_of_its_wake_before_new_events() {
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let pool = Pool::new(&budget, 1, &[None, None]).unwrap();
    // The workers use the readiness queue, and none of them reads it now.
    let limit = pool.sit(0, 8).unwrap();
    pool.rise(0, 1, limit);
    // Worker 0 looks for work, so it gets the spawn of this thread. Worker 1 is parked.
    assert!(pool.park(0) && pool.park(1));
    pool.unpark(0);
    let ran = Arc::new(AtomicBool::new(false));
    let task = Arc::clone(&ran);
    drop(
        Pool::spawn(
            Some(&pool),
            async move { task.store(true, Ordering::Relaxed) },
            Place::Here,
        )
        .unwrap(),
    );
    pool.shared.unpark_one();
    pool.unpark(1);
    assert_eq!(pool.turn(1, || 0, &mut || 0), Turn::Idle);
    assert!(ran.load(Ordering::Relaxed));
}

/// A task that always has work. Each of its operations takes `nanos` nanoseconds of `clock`.
async fn works(clock: Arc<AtomicU64>, nanos: u64) {
    let step = |_: &mut Context<'_>| {
        clock.fetch_add(nanos, Ordering::Relaxed);
        Poll::Ready(())
    };
    loop {
        poll_fn(|cx| crate::coop::poll(cx, step)).await;
    }
}

/// A pool of `workers` workers, and `tasks` tasks of worker 0 that always have work.
fn working(workers: usize, tasks: u32, nanos: u64) -> (Pool, Arc<AtomicU64>) {
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let pool = Pool::new(&budget, 4, &[None, None][..workers]).unwrap();
    let clock = Arc::new(AtomicU64::new(0));
    // From its first turn on, this thread is worker 0, so its spawns go to the queue of that worker.
    assert_eq!(pool.turn(0, || 0, &mut || 0), Turn::Idle);
    for _ in 0..tasks {
        drop(Pool::spawn(Some(&pool), works(Arc::clone(&clock), nanos), Place::Here).unwrap());
    }
    (pool, clock)
}

/// A task that always has work holds its worker for 128 operations or for about 10 µs, whichever comes first. The pool
/// has no measure for its first poll.
#[test]
fn a_task_with_long_operations_yields_after_ten_microseconds() {
    for (nanos, first, next) in [(10, 128, 128), (1_000, 128, 10), (20_000, 128, 4)] {
        let (pool, clock) = working(1, 1, nanos);
        assert_eq!(pool.turn(0, || clock.load(Ordering::Relaxed), &mut || 0), Turn::Busy);
        let operations = clock.load(Ordering::Relaxed) / nanos;
        assert_eq!(
            operations,
            first + u64::from(super::TURN_TASKS - 1) * next,
            "{nanos} ns"
        );
    }
}

/// Three tasks yield after 10 µs each, so no head of the queue waits for long, and the work behind the next task is
/// short. But two of them always wait, so a parked worker comes for them. With two tasks, one of them runs.
#[test]
fn a_worker_whose_tasks_always_wait_wakes_a_parked_one() {
    for (tasks, wakes) in [(2, false), (3, true)] {
        let (pool, clock) = working(2, tasks, 100);
        let now = || clock.load(Ordering::Relaxed);
        // The first turn wakes worker 1 for tasks that no worker polled yet, by another rule.
        for _ in 0..2 {
            pool.unpark(1);
            assert!(pool.park(1));
            assert_eq!(pool.turn(0, now, &mut || 0), Turn::Busy);
        }
        let parked = pool.shared.lanes[1].parked.load(Ordering::Relaxed);
        assert_eq!(parked != PARKED, wakes, "{tasks} tasks");
    }
}

/// A pool of `workers` workers. From its first turn on, this thread is worker 0, so its spawns go to the queue of that
/// worker. Also gives the time for the turns: the measures of the work use the real one.
fn timed(workers: usize) -> (Pool, impl Fn() -> u64 + Copy + Sync) {
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let pool = Pool::new(&budget, 4, &[None, None][..workers]).unwrap();
    assert_eq!(pool.turn(0, || 0, &mut || 0), Turn::Idle);
    let start = Instant::now();
    (pool, move || start.elapsed().as_nanos().try_into().unwrap())
}

/// While two tasks work between operations, each one waits for the other at each yield. A parked worker can help.
#[test]
fn two_tasks_with_work_between_operations_wake_a_parked_worker() {
    let (pool, now) = timed(2);
    for _ in 0..2 {
        let task = async {
            loop {
                poll_fn(|cx| crate::coop::meet(cx, |_| Poll::Ready(()))).await;
                spin(1);
            }
        };
        drop(Pool::spawn(Some(&pool), task, Place::Here).unwrap());
    }
    // The first turn has the wake for a new task. Only the work of the tasks can cause the second one.
    assert_eq!(pool.turn(0, now, &mut || 0), Turn::Busy);
    pool.unpark(1);
    assert!(pool.park(1));
    assert_eq!(pool.turn(0, now, &mut || 0), Turn::Busy);
    assert_ne!(pool.shared.lanes[1].parked.load(Ordering::Relaxed), PARKED);
}

/// An idle worker takes no task with little work from a worker whose tasks wake those of another one: each operation
/// takes longer on two workers. When the wakes stay on that worker, it can take them. It always takes a task that works
/// for some microseconds, and one that no worker polled yet.
#[test]
fn an_idle_worker_leaves_tasks_that_only_talk_together() {
    // The steps of a task: `o` is an operation of a channel, `w` is work of 5 µs, and `-` is a wait that is no leaf, as in
    // another crate. Then the measures since a wake that crossed the workers.
    for (steps, since, takes) in [
        ("ow", 0, true),
        ("oow", 0, true),
        ("ow-", 0, true),
        ("o-w", 0, true),
        ("-w", 0, true),
        ("o", 0, false),
        ("o", 200, true),
    ] {
        let (pool, now) = timed(2);
        let spawn = || {
            let task = async move {
                for step in steps.bytes().cycle() {
                    match step {
                        b'o' => poll_fn(|cx| crate::coop::meet(cx, |_| Poll::Ready(()))).await,
                        b'w' => spin(5),
                        _ => yield_now().await,
                    }
                }
            };
            drop(Pool::spawn(Some(&pool), task, Place::Here).unwrap());
        };
        for _ in 0..3 {
            spawn();
        }
        for _ in 0..4 {
            assert_eq!(pool.turn(0, now, &mut || 0), Turn::Busy);
        }
        if steps == "o" {
            // One operation of a debug build on a slow CPU takes longer than the limit. So the test gives this measure.
            for slot in 0..4 {
                pool.shared.table[slot].own.set_work(UNTOLD + 1, UNTOLD + 1);
            }
        }
        for near in 0..=since {
            pool.shared.lanes[0].woke(near == 0);
            pool.shared.lanes[0].measure(1_000);
        }
        let steals =
            || std::thread::scope(|scope| scope.spawn(|| pool.turn(1, now, &mut || 0)).join().unwrap()) == Turn::Busy;
        assert_eq!(steals(), takes, "{steps}, {since} measures since the wake");
        spawn();
        assert!(steals(), "no measure tells the work of a new task");
    }
}

/// A receiver that works for a microsecond with each value looks for the next one before it waits, also when its first
/// value took longer. An empty channel ends these looks, so it does not keep a worker busy.
#[test]
fn a_receiver_that_looks_for_its_next_value_soon_waits() {
    const VALUES: u32 = 8;
    const ROUNDS: u32 = 8;
    let (pool, now) = timed(1);
    let (sender, receiver) = mpmc::channel(&pool.budget, VALUES).unwrap();
    let (polls, taken) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    let (polled, took) = (Arc::clone(&polls), Arc::clone(&taken));
    let mut task = Box::pin(async move {
        while receiver.recv().await.is_ok() {
            spin(if took.fetch_add(1, Ordering::Relaxed) == 0 {
                20
            } else {
                1
            });
        }
    });
    let task = poll_fn(move |cx| {
        polled.fetch_add(1, Ordering::Relaxed);
        task.as_mut().poll(cx)
    });
    drop(Pool::spawn(Some(&pool), task, Place::Here).unwrap());
    for round in 1..=ROUNDS {
        for _ in 0..VALUES {
            sender.try_send(()).unwrap();
        }
        assert_eq!(pool.turn(0, now, &mut || 0), Turn::Idle, "it still looks");
        assert_eq!(taken.load(Ordering::Relaxed), round * VALUES);
    }
    // With no look, a round has at most one poll for each value and one that waits.
    assert!(polls.load(Ordering::Relaxed) > ROUNDS * (VALUES + 1), "it never looked");
}

/// While few values are left, a receiver that works for long with each one takes one in each poll. Else it holds values
/// that another receiver can start now.
#[test]
fn receivers_that_work_for_long_take_turns() {
    const VALUES: usize = 4;
    let (pool, now) = timed(1);
    let (sender, receiver) = mpmc::channel(&pool.budget, 8).unwrap();
    let order = Arc::new(Mutex::new(Vec::new()));
    for id in 0..2 {
        let (receiver, order) = (receiver.clone(), Arc::clone(&order));
        let task = async move {
            while receiver.recv().await.is_ok() {
                order.lock().unwrap().push(id);
                spin(200);
            }
        };
        drop(Pool::spawn(Some(&pool), task, Place::Here).unwrap());
    }
    // The first values give the measures.
    for _ in 0..3 {
        order.lock().unwrap().clear();
        for _ in 0..VALUES {
            sender.try_send(()).unwrap();
        }
        assert_eq!(pool.turn(0, now, &mut || 0), Turn::Idle);
    }
    let order = order.lock().unwrap();
    assert_eq!(order.len(), VALUES);
    assert!(order.array_windows().all(|[one, next]| one != next), "{order:?}");
}

/// The longest poll that a test of a busy worker lets run. A ready task that waits that long did
/// not move: on a working pool it runs within microseconds.
const STALL: Duration = Duration::from_secs(5);

/// Holds this thread in the poll that calls it, with no runtime leaf, until `ran` is set or
/// `STALL` passed. Gives whether `ran` came during the hold.
fn hold_until(ran: &AtomicBool) -> bool {
    let end = Instant::now() + STALL;
    while Instant::now() < end {
        if ran.load(Ordering::Acquire) {
            return true;
        }
        core::hint::spin_loop();
    }
    false
}

/// Waits until each other worker of the pool of this thread is parked, so that only a wake can
/// bring one of them to a task. A worker that still searches after an earlier wake would take the
/// task with no wake. It yields at each look, so that this worker turns its driver between the looks.
async fn others_parked() {
    let pool = current();
    let others = pool.shared.lanes.len() - 1;
    let end = Instant::now() + STALL;
    poll_fn(|cx| {
        // Ordering: `Relaxed`: the words only tell when the others parked.
        let parked = (pool.shared.lanes.iter())
            .filter(|lane| lane.parked.load(Ordering::Relaxed) == PARKED)
            .count();
        if parked == others {
            return Poll::Ready(());
        }
        assert!(
            Instant::now() < end,
            "the other workers did not park: {parked} of {others} are parked"
        );
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// The backends of the driver of this target. A parked worker waits in its driver, and a wake ends
/// that wait.
const BACKENDS: &[Backend] = cfg_select! {
    linux_kernel => &[Backend::IoUring, Backend::Epoll],
    target_os = "macos" => &[Backend::Kqueue],
    _ => &[Backend::Iocp],
};

/// A runtime with two movable workers on `backend`.
fn pair(backend: Backend) -> Runtime {
    Runtime::builder()
        .movable_workers(2)
        .driver(Config::new().backend(backend))
        .build()
        .unwrap()
}

/// A movable task that sets `ran` at its first poll.
async fn marker(ran: Arc<AtomicBool>) {
    ran.store(true, Ordering::Release)
}

/// A local task makes a movable task ready on its worker, and the next local task of the same turn
/// holds that worker. The other worker is idle, so the movable task runs during the hold, not after
/// it.
#[test]
fn a_movable_task_that_a_local_task_makes_ready_runs_while_the_next_local_task_holds_the_worker() {
    for &backend in BACKENDS {
        let runtime = pair(backend);
        let handle = runtime.handle().unwrap();
        let ran = Arc::new(AtomicBool::new(false));
        let (held, result) = mpsc::channel();
        let start = {
            let ran = Arc::clone(&ran);
            handle.spawn_movable(async move {
                others_parked().await;
                // Both local tasks stay on this worker, and its next local turn polls them in this order.
                let made = Arc::clone(&ran);
                drop(spawn_local(async move { drop(spawn_movable(marker(made)).unwrap()) }).unwrap());
                drop(spawn_local(async move { held.send(hold_until(&ran)).unwrap() }).unwrap());
            })
        };
        assert_matches!(start.unwrap().join_blocking(), Ok(()));
        assert!(
            result.recv().unwrap(),
            "on {backend:?}, the ready movable task waited for the whole hold of its worker, with an idle worker"
        );
        drop(handle);
        drop(runtime.shutdown());
    }
}

/// A movable task makes another movable task ready on its worker, and then holds that worker in the
/// same poll. The other worker is idle, so the ready task runs during the hold, not after it.
#[test]
fn a_movable_task_that_a_poll_makes_ready_runs_while_that_poll_holds_the_worker() {
    for &backend in BACKENDS {
        let runtime = pair(backend);
        let handle = runtime.handle().unwrap();
        let ran = Arc::new(AtomicBool::new(false));
        let holder = {
            let ran = Arc::clone(&ran);
            handle.spawn_movable(async move {
                others_parked().await;
                drop(spawn_movable(marker(Arc::clone(&ran))).unwrap());
                hold_until(&ran)
            })
        };
        assert_matches!(
            holder.unwrap().join_blocking(),
            Ok(true),
            "on {backend:?}, the ready movable task waited for the whole poll that made it ready, with an idle worker"
        );
        drop(handle);
        drop(runtime.shutdown());
    }
}

/// Waits until the monitor leaves the watch, after which it waits with no deadline.
fn wait_idle(pool: &Pool, backend: Backend) {
    assert!(
        wait_until(|| pool.shared.watch.is_free()),
        "on {backend:?}, the monitor of the idle pool did not wait with no deadline"
    );
}

/// The pool was idle long enough that its monitor waits with no deadline. Then a spawn from another
/// thread wakes a worker, which makes a movable task ready and holds its thread in the same poll.
/// The worker that came back set the alarm of the monitor or woke it, so the ready task runs during the hold.
#[test]
fn a_movable_task_that_a_poll_makes_ready_after_the_pool_was_idle_runs_while_that_poll_holds_the_worker() {
    for &backend in BACKENDS {
        let runtime = pair(backend);
        let handle = runtime.handle().unwrap();
        let pool = {
            let (pool, given) = mpsc::channel();
            let task = handle.spawn_movable(async move { pool.send(current()).unwrap() });
            assert_matches!(task.unwrap().join_blocking(), Ok(()));
            given.recv().unwrap()
        };
        wait_idle(&pool, backend);
        let ran = Arc::new(AtomicBool::new(false));
        let holder = {
            let ran = Arc::clone(&ran);
            handle.spawn_movable(async move {
                others_parked().await;
                drop(spawn_movable(marker(Arc::clone(&ran))).unwrap());
                hold_until(&ran)
            })
        };
        assert_matches!(
            holder.unwrap().join_blocking(),
            Ok(true),
            "on {backend:?}, the ready movable task waited for the whole poll that made it ready, after the pool was idle"
        );
        drop(pool);
        drop(handle);
        drop(runtime.shutdown());
    }
}

/// The pool was idle long enough that its monitor waits with no deadline. Then a receive on the
/// driver of a worker ends the park of that worker, with no wake from another thread, and its task
/// makes a movable task ready and holds that worker. The worker that came back set the alarm of the monitor
/// or woke it, so the ready task runs on the other worker during the hold.
#[test]
fn a_movable_task_that_a_poll_makes_ready_after_a_completion_of_its_worker_runs_while_that_poll_holds_the_worker() {
    for &backend in BACKENDS {
        let runtime = pair(backend);
        let handle = runtime.handle().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (given, pool) = mpsc::channel();
        let ran = Arc::new(AtomicBool::new(false));
        let holder = {
            let ran = Arc::clone(&ran);
            handle.spawn_movable(async move {
                given.send(current()).unwrap();
                let mut stream = crate::movable::TcpStream::connect(address, TcpOptions::default())
                    .unwrap()
                    .await
                    .unwrap()
                    .unwrap();
                let _received = stream.recv(Backing::from(Vec::with_capacity(1))).unwrap().await;
                drop(spawn_movable(marker(Arc::clone(&ran))).unwrap());
                hold_until(&ran)
            })
        };
        let pool = pool.recv().unwrap();
        let (mut peer, _) = listener.accept().unwrap();
        wait_idle(&pool, backend);
        peer.write_all(&[1]).unwrap();
        assert_matches!(
            holder.unwrap().join_blocking(),
            Ok(true),
            "on {backend:?}, the ready movable task waited for the whole poll that made it ready, after a completion of its worker"
        );
        drop(pool);
        drop(handle);
        drop(runtime.shutdown());
    }
}

/// A worker holds its thread after it made two movable tasks ready. The monitor wakes a parked worker,
/// which steals the older task, and then the other parked worker for the task that stayed. The first
/// task holds its worker until the second task ran, so both run on parked workers during the hold.
#[test]
fn two_movable_tasks_that_a_poll_makes_ready_run_on_parked_workers_while_that_poll_holds_the_worker() {
    for &backend in BACKENDS {
        let runtime = Runtime::builder()
            .movable_workers(3)
            .driver(Config::new().backend(backend))
            .build()
            .unwrap();
        let handle = runtime.handle().unwrap();
        let ran = Arc::new(AtomicBool::new(false));
        let (held, result) = mpsc::channel();
        let holder = {
            let ran = Arc::clone(&ran);
            handle.spawn_movable(async move {
                others_parked().await;
                let first = Arc::clone(&ran);
                drop(spawn_movable(async move { held.send(hold_until(&first)).unwrap() }).unwrap());
                drop(spawn_movable(marker(Arc::clone(&ran))).unwrap());
                hold_until(&ran)
            })
        };
        assert_matches!(
            holder.unwrap().join_blocking(),
            Ok(true),
            "on {backend:?}, the second ready task waited for the whole poll of the worker that made it ready"
        );
        assert!(
            result.recv().unwrap(),
            "on {backend:?}, the second ready task waited for the whole hold of the first one"
        );
        drop(handle);
        drop(runtime.shutdown());
    }
}

/// A movable task spawns 64 tasks one at a time, as an accept loop does: after each spawn, it
/// waits until that task made its first poll. Before each spawn, the three other workers of the
/// pool are parked. A spread spawn gives each first poll to a parked worker, also when the worker of
/// the spawn is idle before that worker wakes, so the first polls run on at least three workers. A
/// spawn keeps its first poll on the worker of the spawn, and wakes no worker. Only the monitor can
/// move such a task, after it waited a whole interval while the system held that worker.
#[test]
fn a_spread_spawn_makes_its_first_poll_on_a_parked_worker_and_a_spawn_on_the_worker_of_the_spawn() {
    const WORKERS: u32 = 4;
    const TASKS: usize = 64;
    for &backend in BACKENDS {
        let runtime = Runtime::builder()
            .movable_workers(WORKERS)
            .driver(Config::new().backend(backend))
            .build()
            .unwrap();
        let handle = runtime.handle().unwrap();
        for place in [Place::Spread, Place::Here] {
            let (sent, polls) = mpsc::channel();
            let accepts = handle
                .spawn_movable(async move {
                    for _ in 0..TASKS {
                        others_parked().await;
                        // The worker of the first poll, and the waker of the loop.
                        let first = Arc::new((AtomicU32::new(u32::MAX), Mutex::new(None::<Waker>)));
                        let task = {
                            let first = Arc::clone(&first);
                            async move {
                                first.0.store(lane(), Ordering::Release);
                                let waker = first.1.lock().unwrap().take();
                                if let Some(waker) = waker {
                                    waker.wake();
                                }
                            }
                        };
                        let spawner = lane();
                        let spawned = match place {
                            Place::Here => spawn_movable(task),
                            Place::Spread => spawn_movable_spread(task),
                        };
                        drop(spawned.unwrap());
                        let worker = poll_fn(|cx| {
                            *first.1.lock().unwrap() = Some(cx.waker().clone());
                            match first.0.load(Ordering::Acquire) {
                                u32::MAX => Poll::Pending,
                                worker => Poll::Ready(worker),
                            }
                        })
                        .await;
                        sent.send((spawner, worker)).unwrap();
                    }
                })
                .unwrap();
            let polls: Vec<(u32, u32)> = (0..TASKS)
                .map(|_| {
                    polls
                        .recv_timeout(STALL)
                        .unwrap_or_else(|_| panic!("on {backend:?}, a {place:?} task made no first poll"))
                })
                .collect();
            assert_matches!(accepts.join_blocking(), Ok(()));
            match place {
                Place::Spread => {
                    assert!(
                        polls.iter().all(|&(spawner, polled)| spawner != polled),
                        "on {backend:?}, a spread spawn made its first poll on the worker of the spawn, with each other worker parked: {polls:?}"
                    );
                    let workers = (0..WORKERS)
                        .filter(|&worker| polls.iter().any(|&(_, polled)| polled == worker))
                        .count();
                    assert!(
                        workers >= 3,
                        "on {backend:?}, the first polls of the spread spawns ran on {workers} workers: {polls:?}"
                    );
                }
                Place::Here => {
                    let moved = polls.iter().filter(|&&(spawner, polled)| spawner != polled).count();
                    assert!(
                        moved < TASKS / 2,
                        "on {backend:?}, {moved} of {TASKS} spawns made their first poll on another worker: {polls:?}"
                    );
                }
            }
        }
        drop(handle);
        drop(runtime.shutdown());
    }
}
