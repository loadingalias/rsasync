//! The movable pool: tasks that each worker of the pool can poll, and that an idle worker steals.
//!
//! # Slots and the slot word
//!
//! The pool has one table of task slots for all its workers. The word of a slot follows the
//! protocol of the local owner (`slot`): one read-modify-write for each change, the generation
//! check of each wake, and at most one queue entry for each slot. The worker that takes the entry
//! starts the poll, so only one worker polls a task, and a cancel drops the future at a poll
//! boundary. The location of a slot is the worker that polls its task, or polled it last; the poll
//! start records it.
//!
//! # Queues
//!
//! Each worker, a lane, has a run queue (`deque`) that only it pushes and pops, and a remote-ready
//! list, which each thread can push: a stack of slots, linked by one `next` for each slot, as the
//! list of the local owner. A wake on a worker of the pool pushes to the queue of that worker. A
//! wake on another thread pushes to the list of the location of the task, and the push that finds
//! the list empty wakes the root future of that worker: the native signal of its home ends its
//! park. So each push reaches a worker that runs or that its signal wakes, and no wake is lost. A
//! full queue gives its overflow to the list of its own worker, so no queue grows past its slots.
//!
//! # Steals
//!
//! A worker with no task searches. It steals from the workers of its cache domain first, and then
//! from the others, each time from a start of its generator. It takes the older half of a victim's
//! run queue or up to half a queue of its oldest remote-ready tasks. It polls the first task and
//! puts the others in its own queue in order. The victim keeps the rest available to other thieves.
//! The task-lifecycle model checks this steal (`Steal`). At most half of
//! the workers search at one time.
//!
//! # Parks and balance
//!
//! A worker that finds no task gives `Pending` from its root future. Its home then runs its local
//! tasks and its driver, and it parks when they have no work. At that park, and not before, the
//! worker marks its own park word, and it looks only at its own queue and list (`Pool::park`). So
//! a worker that runs a local task is not parked, and a park writes no shared line.
//!
//! A worker shares its queue at each push in a turn, after each drive, and after a steal
//! (`Shared::share`): when its tasks hold more than `WAKE_WORK` of work for each worker that runs, by
//! the mean time of its polls, it wakes one parked worker. Each push to a list wakes one too. A
//! worker that searches, or that such a wake has on its way, holds back the next one. The woken
//! worker waits in its home, so it takes the work at once. That wake only balances the work, and it
//! can miss a worker that parks at the same time: the no-loss rule above and the monitor do not need
//! it.
//!
//! A spawn on a worker puts its task in the queue of that worker, which polls it next, with no
//! wake. A spread spawn (`Place::Spread`) takes the mark of a parked worker, as a balance wake
//! selects it, puts its task in the list of that worker, and wakes it at once. Until the next turn
//! of that worker takes its list, no other worker steals from that list or counts it as work in a
//! search (`GIVEN`): the worker of the spawn is idle when its task ends its poll, and it would take
//! the task back before the woken worker runs. So the first poll, and the first operations of the
//! task, run at the driver of that worker (R426).
//!
//! # The readiness queue
//!
//! On Linux, the workers share one queue with the readiness events of the movable streams
//! (`driver::ReadyQueue`, R432). Only the worker that holds the seat reads it (`Pool::sit`). A worker
//! with work asks for the seat at each drive and looks with no wait. A worker that parks waits in the
//! queue when it gets the seat, and else in its own driver. The holder leaves the seat before it wakes
//! the tasks of its events, so another worker can read the queue while those tasks run. Each worker
//! asks for the seat again before it waits, so a pool whose workers all wait has a reader. A worker with
//! no task reads the queue before it steals (`Shared::reads_first`).
//!
//! One look takes the events of at most `LOOK_WORK`. The others stay in the queue, in order, for the
//! next worker that looks. `FULL_LOOKS` full looks in a row show that more events come than the
//! workers that run take, so the reader wakes a parked worker (`Pool::rise`). While each worker that
//! runs holds its thread in a long poll or turn, the monitor wakes one, which reads the queue.
//!
//! # The monitor
//!
//! A worker that holds its thread in a long poll wakes nobody, and a parked worker takes a task only
//! after a wake. So a pool of two or more workers has one more thread, the monitor
//! ([`Pool::monitor`]). While a worker runs, it looks at the head of each queue at each `INTERVAL`:
//! a queue whose head stayed since the last look while it held a task made that task wait a whole
//! interval, and the monitor wakes a parked worker at once, which steals it. A task that came after
//! the last look stays with its worker, which can run it next. So a ready task waits at most two
//! intervals for a busy worker while a worker is parked (R425, R427). When no worker came back from
//! its park for `IDLE_LOOKS` intervals, the monitor marks the pool idle and waits with no deadline,
//! and the first worker that comes back ends the mark and wakes it.
//!
//! # The harvest
//!
//! Only a worker turns its driver, so a completion of its ring or poller waits while that worker
//! holds its thread in a long poll or a long turn. The monitor also counts the drives of each worker:
//! the driver of a worker that ran for `STALE` with no drive waited that long. A call that a poll
//! makes to its driver takes no completion, so it does not count (R432). The monitor then gives the
//! lane of the driver to the first worker that drives or parks, and it wakes a parked worker for it.
//! That worker turns the driver under its gate (`Pool::harvest`), when the busy worker does not use
//! it. While the worker does not drive, each look gives its driver to a harvest again. Each
//! completion of the turn wakes its movable task into the queue of the harvester, and a local task
//! of the busy worker through the remote word of its owner (R537).
//!
//! # Admission and close
//!
//! One word holds the closed bit and the count of the reserved slots. A spawn reserves a slot with
//! one read-modify-write that refuses when the bit is set or each slot is reserved. It marks its
//! slot live and then reads the word again with a read-modify-write: the close sets the bit with a
//! read-modify-write and then cancels each live slot. So the close cancels a task that started
//! before that second read, and a spawn that reads the bit cancels its own task. The end of a task
//! gives its slot back. Each worker ends when the word holds the bit and no reserved slot.

use alloc::boxed::Box;
use alloc::task::Wake;
use core::alloc::AllocError;
use core::cell::Cell;
use core::future::Future;
use core::mem::MaybeUninit;
use core::pin::Pin;
use core::ptr;
use core::task::{Poll, Waker};

use super::deque::{self, Deque};
use super::gate::Gate;
use super::late::{Late, Read};
use super::owner::{End, Task, TaskCell, discard};
use super::slot::{self, Shared as Home};
use super::{CancelHandle, JoinHandle, Outcome, Reason, SpawnRefused, Target};
use crate::capacity::{Budget, Permit};
use crate::channel::oneshot::{self, Staged};
use crate::memory::init;
use crate::memory::{items, room};
use crate::sync::atomic::{self, AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use crate::sync::{Arc, arc_size, thread, try_arc};

/// The link that ends a list of slots.
const END: u32 = u32::MAX;
/// A worker holds the links of a lane's oldest remote-ready tasks. Slot indices and `END` fit in `u32`.
const TAKING: u64 = u64::MAX;
/// In the admission word: the pool closed, and it admits no task.
const CLOSED: u64 = 1 << 63;
/// The tasks that one turn of a worker polls at most, before its driver turns: one full run queue.
const TURN_TASKS: u32 = deque::CAPACITY;
/// The nanoseconds of queued work, for each worker that runs, above which a worker wakes a parked
/// one (`Shared::share`). A lower value costs more CPU for each request, and a higher one raises
/// p99 (R432).
const WAKE_WORK: u32 = 20_000;
/// The nanoseconds of work that one look at the readiness queue takes at most, by the mean time of a
/// poll. Without this limit, one worker took 64 polls of 50 µs, and the last one waited for 3 ms (R432).
#[cfg(any(all(movable_io, linux_kernel), all(test, loom)))]
const LOOK_WORK: u32 = 10 * WAKE_WORK;
/// The full looks in a row at the readiness queue after which its reader wakes a parked worker. Two
/// gave the same p99 with more CPU for each request, and four gave a higher p99 (R432).
#[cfg(any(all(movable_io, linux_kernel), all(test, loom)))]
const FULL_LOOKS: u32 = 3;
/// The interval of the looks of the monitor while a worker runs. A task that stays at the head of
/// the queue of a busy worker from one look to the next goes to a parked worker, so it waits at
/// most two of them.
#[cfg(all(
    not(all(test, loom)),
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
const INTERVAL: core::time::Duration = core::time::Duration::from_millis(1);
/// The intervals in a row in which no worker came back from its park, after which the monitor
/// waits with no deadline until a worker runs again. Fewer let a light load that parks each worker
/// between its requests pay a wake of the monitor for each request (R425).
const IDLE_LOOKS: u32 = 4;
/// The nanoseconds in which a worker runs and does not drive, after which the monitor wants its
/// driver harvested: one interval of the looks.
const STALE: u64 = 1_000_000;
/// The park word of a worker: it runs.
const AWAKE: u8 = 0;
/// The park word of a worker: it counts itself parked ([`Pool::park`]).
const PARKED: u8 = 1;
/// The park word of a worker: a spread spawn took its mark, put a task in its list, and woke it.
/// No other worker takes that list, or counts it as work, until the first take of the list in the
/// next turn of the worker, or its failure.
const GIVEN: u8 = 2;
/// The seat at the readiness queue before the first look, and always with no such queue.
const UNUSED: u32 = 0;
/// The seat at the readiness queue: no worker holds it.
const FREE: u32 = u32::MAX;

crate::sync::const_local! {
    /// The pool and the lane of this thread, if it is a worker of a pool. A wake reads only this
    /// value, which needs no destructor, so a wake from a new thread never allocates for it.
    static LANE: Cell<(*const Shared, u32)> = Cell::new((ptr::null(), 0));

    /// The worker of this thread runs a turn of its pool, so a push to its queue needs no wake of
    /// its root future.
    static TURNING: Cell<bool> = Cell::new(false);

    /// The owner of the driver that this thread harvests, or null: a completion of a local task
    /// of that owner wakes it through its remote word.
    static HARVESTED: Cell<*const Home> = Cell::new(ptr::null());
}

/// Wakes `task` through the remote word of its owner, when this thread harvests the driver of that
/// owner. Gives `false` when it harvests no driver: the task is then a task of this thread.
#[inline]
pub(super) fn wake_harvested(task: crate::driver::LocalTask) -> bool {
    let home = HARVESTED.with(Cell::get);
    #[expect(unsafe_code, reason = "the harvest keeps the owner alive while it sets the pointer")]
    // SAFETY: `Pool::harvest` sets the pointer to an owner that it holds an `Arc` of, and sets it
    // to null again before it drops that `Arc`.
    let home = unsafe { home.as_ref() };
    home.inspect(|home| home.wake(task.slot, task.generation, false))
        .is_some()
}

/// A live task in its slot: its cell, which holds its waker.
type Movable = Pin<Box<dyn Task + Send>>;

/// What a spawn reserves before it takes its future: the two ends of the channel of the outcome, the
/// charge of the task, and the memory of its cell and of its identity.
type Reserved<F> = (
    (
        oneshot::Sender<Outcome<<F as Future>::Output>>,
        oneshot::Receiver<Outcome<<F as Future>::Output>>,
    ),
    Permit,
    Box<MaybeUninit<TaskCell<F>>>,
    alloc::sync::Arc<MaybeUninit<MovableRef>>,
);

mod cells {
    use alloc::boxed::Box;
    use core::alloc::AllocError;

    use super::Movable;
    use crate::memory::items;
    use crate::sync::UnsafeCell;

    /// The task of each slot. The thread that holds a slot is its one accessor: the spawn, from its
    /// pop of the free slot to its start, and the poller, from its poll start to its poll end or to
    /// the end of the task. The slot word orders each change of holder: the start and the poll end
    /// publish with `Release`, and the poll start reads with `Acquire`.
    pub(super) struct Cells(Box<[UnsafeCell<Option<Movable>>]>);

    #[expect(unsafe_code, reason = "each cell has one accessor at a time, the holder of its slot")]
    // SAFETY: a cell is accessed only through `take` and `put`, whose callers hold its slot, so no
    // two threads access one cell at one time. Its value is `Send`.
    unsafe impl Sync for Cells {}

    impl Cells {
        pub(super) fn new(slots: u32) -> Result<Self, AllocError> {
            Ok(Self(items(slots, |_| UnsafeCell::new(None))?))
        }

        /// Takes the task of `slot`.
        ///
        /// # Safety
        ///
        /// The caller holds `slot`.
        #[expect(unsafe_code, reason = "the caller is the one accessor of the cell")]
        pub(super) unsafe fn take(&self, slot: u32) -> Option<Movable> {
            // SAFETY: the caller holds the slot, so no other access runs.
            self.0[slot as usize].with_mut(|cell| unsafe { (*cell).take() })
        }

        /// Puts `movable` in the cell of `slot`.
        ///
        /// # Safety
        ///
        /// The caller holds `slot`.
        #[expect(unsafe_code, reason = "the caller is the one accessor of the cell")]
        pub(super) unsafe fn put(&self, slot: u32, movable: Movable) {
            // SAFETY: as in `take`.
            self.0[slot as usize].with_mut(|cell| unsafe { *cell = Some(movable) });
        }
    }
}

/// One worker of the pool.
struct Lane {
    queue: Deque,
    /// The newest push since the last reversal, or `END`.
    remote: AtomicU32,
    /// The oldest slot of the reversed list, `END`, or `TAKING`.
    oldest: AtomicU64,
    /// The shared part of the owner of the worker: a wake of its root future ends its park. The
    /// worker sets it before it runs, and detaches it at its end.
    owner: Late<Home>,
    /// `AWAKE`, `PARKED`, or `GIVEN`.
    parked: AtomicU8,
    /// The cache domain of the worker: its first place in `Shared::order`, and its length.
    group: (u32, u32),
    /// The head and the tail of the queue, and the ends of the list, at the last look of the
    /// monitor. Only the monitor writes them.
    seen: AtomicU64,
    listed: AtomicU64,
    /// The drives of the worker, and its returns from its park. Only the worker writes it.
    runs: AtomicU32,
    /// `runs` at the last look of the monitor. Only the monitor writes it.
    runs_seen: AtomicU32,
    /// The mean nanoseconds of a poll of the worker. Only the worker writes it.
    poll_time: AtomicU32,
    /// The last look of the worker at the readiness queue found no event. Only the worker writes it.
    dry: AtomicBool,
    /// The driver of the worker, which a parked worker harvests while the worker runs.
    gate: Gate<Option<crate::driver::Driver>>,
    /// The time of the monitor, in nanoseconds, at the last look that saw the worker drive or park.
    /// Only the monitor writes it.
    stale_since: AtomicU64,
    /// The monitor wants a harvest of the driver of the worker, which ran for `STALE` with no drive.
    wanted: AtomicBool,
}

impl Lane {
    /// Whether a steal takes the one task of this worker: the worker did not take the head of its
    /// queue since the last look of the monitor. Else the newest task stays with its worker, where
    /// its memory is, and a task behind a long poll still moves (R427). From two tasks, the older
    /// half holds the head, so a steal moves a stuck head with no look.
    fn stuck(&self) -> bool {
        // Ordering: `Relaxed`: both are hints, and the steal reads the queue again.
        deque::waited(self.seen.load(Ordering::Relaxed), self.queue.ends())
    }

    /// Whether the queue or the list of this worker holds a task, or a thief holds its list.
    fn has_work(&self) -> bool {
        // Ordering: `Relaxed`: hints, and a take reads each word again.
        self.queue.len() > 0
            || self.remote.load(Ordering::Relaxed) != END
            || self.oldest.load(Ordering::Relaxed) != u64::from(END)
    }

    /// Counts a drive of the worker, or a return from its park.
    fn ran(&self) {
        // Ordering: `Relaxed`: only this worker writes it.
        self.runs
            .store(self.runs.load(Ordering::Relaxed).wrapping_add(1), Ordering::Relaxed);
    }

    /// Adds a turn of `polls` polls in `nanos` nanoseconds to the mean time of a poll, with a weight
    /// of 1/8.
    fn measure(&self, polls: u32, nanos: u64) {
        if let Some(time) = nanos.checked_div(u64::from(polls)) {
            // Ordering: `Relaxed`: a hint, which only this worker writes.
            let mean = self.poll_time.load(Ordering::Relaxed);
            let time = u32::try_from(time).unwrap_or(u32::MAX);
            self.poll_time.store(mean - mean / 8 + time / 8, Ordering::Relaxed);
        }
    }

    /// The ends of the list: its newest push, and the oldest slot of its reversed part.
    fn list_ends(&self) -> u64 {
        // Ordering: `Relaxed`: a hint for the look of the monitor. `TAKING` reads as `END`.
        (u64::from(self.remote.load(Ordering::Relaxed)) << 32) | (self.oldest.load(Ordering::Relaxed) & u64::from(END))
    }
}

/// The part of the pool that a waker keeps: what a wake changes.
pub(super) struct Shared {
    words: Box<[AtomicU64]>,
    /// The next slot of each slot in a remote-ready list or in the free list.
    next: Box<[AtomicU32]>,
    /// The worker that polls the task of each slot, or polled it last.
    location: Box<[AtomicU32]>,
    lanes: Box<[Lane]>,
    /// The number of lanes.
    count: u32,
    /// The workers, in the order of their cache domains.
    order: Box<[u32]>,
    /// The workers that search: a hint for balance.
    searching: AtomicU32,
    /// The next lane for a spawn or a wake of a parked worker from another thread.
    spread: AtomicU32,
    /// A balance claimed a worker that has not come back from its park yet: the claimed worker
    /// clears it in `unpark`, after the claim.
    waking: AtomicBool,
    /// The mark of an idle pool: the monitor waits with no deadline, and the next worker that comes
    /// back from its park ends the mark and wakes it.
    idle: AtomicBool,
    /// The lanes whose `wanted` is set: the next worker that drives or parks harvests each one.
    wanted: AtomicU32,
    /// The monitor found a task that waited for an interval, so the next search steals before it
    /// reads the readiness queue.
    overdue: AtomicBool,
    /// The seat at the readiness queue: the lane of its holder plus one, `FREE`, or `UNUSED`.
    seat: AtomicU32,
    /// The looks in a row that took as many events as they can. Only the holder of the seat uses it.
    #[cfg(any(all(movable_io, linux_kernel), all(test, loom)))]
    full_looks: AtomicU32,
    /// The thread of the monitor, which the start of the runtime sets before the first worker
    /// starts. The monitor marks the pool idle only while each worker is parked, so each worker
    /// that ends the mark finds the thread.
    monitor: Late<thread::Thread>,
    /// The last failed worker waits here for a spawn or wake that still owns a slot.
    cleanup: crate::wait::Waiter,
    /// The number of the pool in the identity of each of its tasks for the hook.
    #[cfg(all(
        feature = "hook",
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    number: u64,
    /// The charge of this part, which a waker can keep after the pool.
    _charge: Permit,
}

/// The identity of one movable task, for its waker and its cancel handle.
pub(super) struct MovableRef {
    shared: Arc<Shared>,
    slot: u32,
    generation: u64,
    /// The charge of this identity, which a waker or a cancel handle can keep after the task.
    _charge: Permit,
}

impl MovableRef {
    /// Requests the cancel of the task.
    pub(super) fn cancel(&self) {
        self.shared.wake(self.slot, self.generation, true);
    }
}

impl Wake for MovableRef {
    fn wake(self: alloc::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &alloc::sync::Arc<Self>) {
        self.shared.wake(self.slot, self.generation, false);
    }
}

/// The charge of the identity of a movable task.
const IDENTITY: usize = arc_size::<MovableRef>();

/// The charge of a movable task of `F`: its cell, its outcome, and its identity.
fn task_size<F: Future>() -> u64 {
    (size_of::<TaskCell<F>>() as u64)
        .saturating_add(oneshot::size::<Outcome<F::Output>>() as u64)
        .saturating_add(IDENTITY as u64)
}

impl Shared {
    fn lane_of_thread(&self) -> Option<u32> {
        let (pool, lane) = LANE.with(Cell::get);
        ptr::eq(pool, self).then_some(lane)
    }

    /// Wakes the task of `generation` in `slot`, and requests its cancel if `cancel` is true.
    fn wake(&self, slot: u32, generation: u64, cancel: bool) {
        hook!({
            if !cancel {
                crate::hook::wake(crate::hook::TaskId {
                    home: self.number,
                    slot,
                    generation,
                });
            }
        });
        if slot::wake(&self.words[slot as usize], generation, cancel) {
            self.schedule(slot);
        }
    }

    /// Pushes the one entry of the scheduled `slot`: to the queue of the worker of this thread, or
    /// else to the list of the location of the task.
    fn schedule(&self, slot: u32) {
        match self.lane_of_thread() {
            Some(lane) => self.push_local(lane, slot),
            None => {
                // Ordering: `Relaxed`: each worker is a valid place; the location only keeps the
                // task near its last worker.
                let lane = self.location[slot as usize].load(Ordering::Relaxed);
                self.push_list(lane, slot, true);
                self.balance();
            }
        }
    }

    /// Pushes `slot` to the queue of `lane`, the worker of this thread. In a turn, the worker then
    /// shares its queue. A wake outside a turn, such as from its driver or from a local task, wakes
    /// its root future, and the worker shares its queue one time after its next drive.
    fn push_local(&self, lane: u32, slot: u32) {
        self.queue(lane, slot);
        if TURNING.with(Cell::get) {
            self.share(lane);
        } else {
            let _ = self.lanes[lane as usize].owner.with(|home| home.wake_root());
        }
    }

    /// Wakes a parked worker when the queue of `lane`, the worker of this thread, holds more work
    /// than `WAKE_WORK` for each worker that runs: each of those can end its own work and come for
    /// this one with no wake. The worker polls one of its tasks next, so that one needs no other
    /// worker. It counts too when no worker reads the readiness queue: the next events then wait
    /// for each task of this queue.
    fn share(&self, lane: u32) {
        let mine = &self.lanes[lane as usize];
        // Ordering: `Relaxed`: this worker wrote the time, and the park words are hints.
        let time = u64::from(mine.poll_time.load(Ordering::Relaxed));
        let work = time * u64::from(mine.queue.len());
        let mut limit = u64::from(WAKE_WORK);
        if work > limit {
            let runs = |lane: &&Lane| lane.parked.load(Ordering::Relaxed) != PARKED;
            limit *= self.lanes.iter().filter(runs).count() as u64;
            if work > limit && (work - time > limit || self.unread()) {
                self.balance();
            }
        }
    }

    /// Pushes `slot` to the queue of `lane`, the worker of this thread, or to its list when the
    /// queue is full. The worker runs, so it needs no signal.
    fn queue(&self, lane: u32, slot: u32) {
        if let Err(slot) = self.lanes[lane as usize].queue.push(slot) {
            self.push_list(lane, slot, false);
        }
    }

    /// Pushes `slot` to the remote-ready list of `lane`. With `signal`, the push that finds the list
    /// empty wakes the root future of the worker.
    fn push_list(&self, lane: u32, slot: u32, signal: bool) {
        let target = &self.lanes[lane as usize];
        // Ordering: `Relaxed`: the compare-exchange below reads the latest head.
        let mut head = target.remote.load(Ordering::Relaxed);
        loop {
            // Ordering: `Relaxed`: the release of the change of the head publishes the link.
            self.next[slot as usize].store(head, Ordering::Relaxed);
            // Ordering: `AcqRel`: `Release` publishes the link and the slot word to the taker,
            // which swaps the head with `Acquire`. `Acquire` reads the release of that take.
            match target
                .remote
                .compare_exchange_weak(head, slot, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => head = actual,
            }
        }
        if signal && head == END && target.owner.with(|home| home.wake_root()) == Read::Detached {
            // A failed worker cannot take the list. Wake a thief or the last worker in cleanup.
            self.wake_all();
        }
    }

    /// Takes the oldest slot. A thief can also take a bounded prefix into its own queue.
    fn take_list(&self, lane: u32, into: Option<&Deque>) -> Option<u32> {
        let lane = &self.lanes[lane as usize];
        // Ordering: these loads only skip an empty or claimed list. `TAKING` is not a slot: another
        // taker holds the links.
        let observed = lane.oldest.load(Ordering::Relaxed);
        let mut first = u32::try_from(observed).ok()?;
        if first == END && lane.remote.load(Ordering::Relaxed) == END {
            return None;
        }
        // The exchange claims the links from the value that this taker read. A taker that loses
        // writes nothing and skips this lane, so the release of the holder is the last write of the
        // word. A blind swap of `TAKING` is a write that loom can order after that release: it has
        // no rule for the atomicity of a read-modify-write, and the list then stays claimed.
        // Ordering: `Acquire` reads the release of the last taker.
        lane.oldest
            .compare_exchange(observed, TAKING, Ordering::AcqRel, Ordering::Relaxed)
            .ok()?;
        if first == END {
            // Acquire reads the published links. Producers can push the next group during this reversal.
            let mut head = lane.remote.swap(END, Ordering::AcqRel);
            while head != END {
                let next = self.next[head as usize].load(Ordering::Relaxed);
                self.next[head as usize].store(first, Ordering::Relaxed);
                first = head;
                head = next;
            }
        }
        let first = (first != END).then_some(first);
        let mut rest = first.map_or(END, |slot| self.next[slot as usize].load(Ordering::Relaxed));
        if let Some(queue) = into {
            for _ in 1..deque::CAPACITY / 2 {
                if rest == END {
                    break;
                }
                // A thief of this queue can run the slot as soon as the push publishes it.
                let next = self.next[rest as usize].load(Ordering::Relaxed);
                if queue.push(rest).is_err() {
                    break;
                }
                rest = next;
            }
        }
        // Release publishes the suffix before this worker polls a task. Each link is reversed only once.
        lane.oldest.store(u64::from(rest), Ordering::Release);
        first
    }

    /// Wakes one parked worker when no worker searches, after a push: work spreads. A worker that
    /// parks at the same time can miss it. The task then runs on the worker that pushed it, or the
    /// monitor moves it within its bound, so no park pays a fence and a look at each worker.
    fn balance(&self) {
        // Ordering: `Relaxed`: hints. One woken worker at a time, which searches when it runs:
        // else each push of one harvest wakes another worker before the first one runs.
        if !self.waking.load(Ordering::Relaxed)
            && self.searching.load(Ordering::Relaxed) == 0
            && self
                .lanes
                .iter()
                .any(|lane| lane.parked.load(Ordering::Relaxed) == PARKED)
            && !self.waking.swap(true, Ordering::Relaxed)
            && self.claim_parked(AWAKE, 0).map(|lane| self.wake_lane(lane)).is_none()
        {
            self.waking.store(false, Ordering::Relaxed);
        }
    }

    /// Wakes one parked worker, as `claim_parked` selects it.
    fn unpark_one(&self) {
        if let Some(lane) = self.claim_parked(AWAKE, 0) {
            self.wake_lane(lane);
        }
    }

    /// Ends the park of the worker of `lane`, which a claim marked, at once. In a turn, the wake
    /// writes the wake descriptor: a wake in the outbox of this worker would wait for its next
    /// drive, after a long poll or a local task that blocks, and the claim took the mark that
    /// another wake would find. Outside a turn, as in a harvest, the wake goes in the outbox, and
    /// the drive sends it with one submit when its turn ends.
    fn wake_lane(&self, lane: u32) {
        let now = TURNING.with(Cell::get);
        let _ = self.lanes[lane as usize]
            .owner
            .with(|home| if now { home.wake_root_now() } else { home.wake_root() });
    }

    /// Takes the mark of one parked worker, the first from lane `start` on. The worker that waits in
    /// the readiness queue comes last, because the next event wakes it with no signal. The park word
    /// of the worker becomes `word`. Gives its lane, which the caller wakes.
    fn claim_parked(&self, word: u8, start: u32) -> Option<u32> {
        // Ordering: `Relaxed`: a load skips a worker that runs with no write to its line. The wake of
        // the root future orders the work before the next turn of the worker. The claim is
        // `Release`: the worker whose `unpark` reads its word with `Acquire` sees the waking mark
        // that a balance set before the claim, and clears it.
        let leader = self.leader();
        (0..self.count)
            .map(|index| start.wrapping_add(index) % self.count)
            .filter(|&lane| Some(lane) != leader)
            .chain(leader)
            .find(|&lane| {
                let parked = &self.lanes[lane as usize].parked;
                parked.load(Ordering::Relaxed) == PARKED
                    && parked
                        .compare_exchange(PARKED, word, Ordering::Release, Ordering::Relaxed)
                        .is_ok()
            })
    }

    /// The worker that holds the seat at the readiness queue.
    fn leader(&self) -> Option<u32> {
        // Ordering: `Relaxed`: a hint.
        match self.seat.load(Ordering::Relaxed) {
            UNUSED | FREE => None,
            holder => Some(holder - 1),
        }
    }

    /// Whether the workers use the readiness queue, and none of them reads it now.
    fn unread(&self) -> bool {
        // Ordering: `Relaxed`: a hint.
        self.seat.load(Ordering::Relaxed) == FREE
    }

    /// Whether worker `lane`, which has no task, reads the readiness queue before it steals. A
    /// thief shares one batch of events with its victim while the next events wait, so the pool
    /// took fewer events than came (R432). After a look with no event, and for a task that the
    /// monitor found, the worker steals.
    fn reads_first(&self, lane: u32) -> bool {
        // Ordering: `Relaxed`: hints.
        self.unread()
            && !self.lanes[lane as usize].dry.swap(false, Ordering::Relaxed)
            && !(self.overdue.load(Ordering::Relaxed) && self.overdue.swap(false, Ordering::Relaxed))
    }

    /// Wakes the root future of each worker: each one looks at the queues and the admission again.
    fn wake_all(&self) {
        self.cleanup.wake();
        for lane in &self.lanes {
            let _ = lane.owner.with(|home| home.wake_root());
        }
    }

    /// Whether a queue or a list of another worker holds a task that a steal takes: the look of a
    /// search, with loads only, before the worker counts itself as searching. The list of a worker
    /// that a spread spawn woke is its own. A queue counts only for what a steal takes
    /// ([`Lane::stuck`]).
    fn has_work(&self, lane: u32) -> bool {
        // Ordering: `Relaxed`: hints, and the steal reads each word again.
        (0..).zip(self.lanes.iter()).any(|(index, other)| {
            index != lane
                && (match other.queue.len() {
                    0 => false,
                    1 => other.stuck(),
                    _ => true,
                } || (other.parked.load(Ordering::Relaxed) != GIVEN
                    && (other.remote.load(Ordering::Relaxed) != END
                        || other.oldest.load(Ordering::Relaxed) != u64::from(END))))
        })
    }

    /// Ends the mark of an idle pool, after a fence, and wakes the monitor: a worker runs, so the
    /// monitor looks at each interval again.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    fn end_idle(&self) {
        // Ordering: `Relaxed`: the fence before this look orders it, and one read-modify-write takes
        // the mark, so one worker wakes the monitor for it.
        if self.idle.load(Ordering::Relaxed) && self.idle.swap(false, Ordering::Relaxed) {
            // The unpark of a thread is a system call at once, not a message of the outbox: the
            // worker of this thread can hold it in a long poll before its next drive.
            let _ = self.monitor.with(|monitor| monitor.unpark());
        }
    }
}

/// How a worker of the pool waits in the park of its home ([`Pool::park`]).
#[cfg(all(
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub(crate) enum Wait {
    /// A queue holds a task, or the pool ended: the worker turns again, with no wait.
    No,
    /// The worker waits for a signal.
    Signal,
}

/// How the monitor waits after a look ([`Pool::look`]).
#[cfg(all(
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Look {
    /// A worker runs: the monitor looks again after `INTERVAL`.
    Busy,
    /// No worker came back from its park for `IDLE_LOOKS` intervals, and the pool is marked idle:
    /// the monitor waits with no deadline, until the next worker that runs wakes it.
    Idle,
}

/// The side of the pool that its workers and its spawns use.
pub(crate) struct Pool {
    shared: Arc<Shared>,
    cells: cells::Cells,
    /// The free list: a slot in the low half, or `END`, and in the high half a tag that each change
    /// of the head adds one to, so a head that came back is not the head that a pop read.
    free: AtomicU64,
    /// The closed bit and the count of the reserved slots.
    admission: AtomicU64,
    failed: AtomicU32,
    /// The tasks that a worker dropped because the close cancelled them.
    cancelled: AtomicU32,
    slots: u32,
    budget: Budget,
    poll_budget: u32,
    /// The readiness queue of the movable streams, and the workers that no longer read it.
    #[cfg(all(movable_io, linux_kernel))]
    ready: Option<(Arc<crate::driver::ReadyQueue>, AtomicU32)>,
    _charge: Permit,
}

/// Where a worker of the pool puts a task that it spawns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Place {
    /// In its own queue: it polls the task after its current poll, and it wakes no worker.
    Here,
    /// In the list of a parked worker, which it wakes at once, when a worker is parked. Else in
    /// its own queue.
    Spread,
}

/// What a turn of a worker found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Turn {
    /// The turn polled its limit of tasks: the worker turns its driver and then runs again.
    Busy,
    /// The worker found no task. Its home can park, after [`Pool::park`].
    Idle,
    /// The pool closed and no task remains: the worker ends.
    Ended,
}

/// Why the pool did not start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PoolRefused {
    /// The budget has fewer free units than the tables of the pool.
    Budget(crate::capacity::Exhausted),
    /// The allocator did not give the memory of the tables.
    Allocation,
}

impl Pool {
    /// A pool with `slots` task slots and one lane for each entry of `domains`, the cache domain of
    /// each worker. It charges its tables to `budget`, and each task at its spawn.
    pub(crate) fn new(
        budget: &Budget,
        slots: u32,
        domains: &[Option<u32>],
        poll_budget: u32,
    ) -> Result<Self, PoolRefused> {
        // Before the threads of the runtime start, and before any harvest: the first heavy barrier
        // of a harvest would wait for the registration of the process, which in a process of one
        // thread costs no grace period of the kernel (R537).
        super::gate::prepare();
        let lanes = u32::try_from(domains.len()).map_err(|_| PoolRefused::Allocation)?;
        assert!(lanes > 0 && slots > 0, "a pool has a worker and a slot");
        let per_slot = size_of::<AtomicU64>() + 2 * size_of::<AtomicU32>();
        let shared_size = (per_slot as u64)
            .saturating_mul(u64::from(slots))
            .saturating_add(
                ((size_of::<Lane>() + deque::SIZE + size_of::<u32>()) as u64).saturating_mul(u64::from(lanes)),
            )
            .saturating_add(arc_size::<Shared>() as u64);
        let cells = (size_of::<crate::sync::UnsafeCell<Option<Movable>>>() as u64).saturating_mul(u64::from(slots));
        let mut charge = budget
            .reserve(
                shared_size
                    .saturating_add(cells)
                    .saturating_add(size_of::<Self>() as u64),
            )
            .map_err(PoolRefused::Budget)?;
        let shared_charge = charge
            .split(shared_size)
            .expect("the charge of the pool holds its shared part");
        let refused = |_: AllocError| PoolRefused::Allocation;
        // The workers in the order of their domains, and the group of each one.
        let mut order = items(lanes, |lane| lane).map_err(refused)?;
        order.sort_by_key(|&lane| domains[lane as usize]);
        let group = |lane: u32| {
            let domain = domains[lane as usize];
            let (mut first, mut length) = (None, 0);
            for (place, &other) in (0..).zip(order.iter()) {
                if domains[other as usize] == domain {
                    first.get_or_insert(place);
                    length += 1;
                }
            }
            (first.unwrap_or(0), length)
        };
        let mut built = room(lanes as usize).map_err(refused)?;
        for lane in 0..lanes {
            built.push(Lane {
                queue: Deque::new().map_err(refused)?,
                remote: AtomicU32::new(END),
                oldest: AtomicU64::new(u64::from(END)),
                owner: Late::new(None),
                parked: AtomicU8::new(AWAKE),
                seen: AtomicU64::new(0),
                listed: AtomicU64::new(u64::MAX),
                runs: AtomicU32::new(0),
                runs_seen: AtomicU32::new(0),
                // Before its first turn, a worker shares each task that waits.
                poll_time: AtomicU32::new(2 * WAKE_WORK),
                dry: AtomicBool::new(false),
                gate: Gate::new(),
                stale_since: AtomicU64::new(0),
                wanted: AtomicBool::new(false),
                group: group(lane),
            });
        }
        let next = items(slots, |slot| {
            AtomicU32::new(if slot + 1 == slots { END } else { slot + 1 })
        })
        .map_err(refused)?;
        let shared = try_arc(Shared {
            words: items(slots, |_| AtomicU64::new(0)).map_err(refused)?,
            next,
            location: items(slots, |_| AtomicU32::new(0)).map_err(refused)?,
            lanes: built.into_boxed_slice(),
            count: lanes,
            order,
            searching: AtomicU32::new(0),
            spread: AtomicU32::new(0),
            waking: AtomicBool::new(false),
            idle: AtomicBool::new(false),
            wanted: AtomicU32::new(0),
            overdue: AtomicBool::new(false),
            seat: AtomicU32::new(UNUSED),
            #[cfg(any(all(movable_io, linux_kernel), all(test, loom)))]
            full_looks: AtomicU32::new(0),
            monitor: Late::new(None),
            cleanup: crate::wait::Waiter::new(),
            #[cfg(all(
                feature = "hook",
                any(linux_kernel, target_os = "macos", target_os = "windows"),
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            number: crate::hook::home(),
            _charge: shared_charge,
        })
        .map_err(refused)?;
        Ok(Self {
            shared,
            cells: cells::Cells::new(slots).map_err(refused)?,
            free: AtomicU64::new(0),
            admission: AtomicU64::new(0),
            failed: AtomicU32::new(0),
            cancelled: AtomicU32::new(0),
            slots,
            budget: budget.clone(),
            poll_budget,
            #[cfg(all(movable_io, linux_kernel))]
            ready: None,
            _charge: charge,
        })
    }

    /// Gives the pool the readiness queue of its movable streams, before its workers start.
    #[cfg(all(movable_io, linux_kernel))]
    pub(crate) fn with_ready(self, queue: crate::driver::ReadyQueue) -> Result<Self, AllocError> {
        Ok(Self {
            ready: Some((try_arc(queue)?, AtomicU32::new(0))),
            ..self
        })
    }

    /// The readiness queue of the pool.
    #[cfg(all(movable_io, linux_kernel))]
    pub(super) fn ready(&self) -> Option<&Arc<crate::driver::ReadyQueue>> {
        self.ready.as_ref().map(|(queue, _)| queue)
    }

    /// Worker `lane` takes the seat at the readiness queue. Gives the limit of its look: the events of
    /// `LOOK_WORK`, at most `most`. Gives `None` when another worker holds the seat. A worker that
    /// leaves the seat runs, and it asks for the seat again before it waits in its own ring. So when
    /// each worker waits, one of them holds the seat.
    #[cfg(any(all(movable_io, linux_kernel), all(test, loom)))]
    pub(crate) fn sit(&self, lane: u32, most: u32) -> Option<u32> {
        let seat = &self.shared.seat;
        // Ordering: `Relaxed`: the order of the word alone gives the seat to one worker. `Acquire`
        // reads what the last holder wrote.
        let free = seat.load(Ordering::Relaxed);
        if !matches!(free, UNUSED | FREE) {
            return None;
        }
        seat.compare_exchange(free, lane + 1, Ordering::Acquire, Ordering::Relaxed)
            .ok()?;
        // Ordering: `Relaxed`: this worker wrote the time.
        let time = self.shared.lanes[lane as usize].poll_time.load(Ordering::Relaxed);
        Some(LOOK_WORK.div_ceil(time.max(1)).min(most))
    }

    /// Worker `lane`, the holder of the seat, leaves it after a look that took `count` events, with
    /// the limit of [`Pool::sit`]. The last of `FULL_LOOKS` full looks in a row wakes a parked worker.
    #[cfg(any(all(movable_io, linux_kernel), all(test, loom)))]
    pub(crate) fn rise(&self, lane: u32, count: u32, limit: u32) {
        let shared = &*self.shared;
        // Ordering: `Relaxed`: only this worker reads it.
        shared.lanes[lane as usize].dry.store(count == 0, Ordering::Relaxed);
        // Ordering: `Relaxed`: the seat orders the looks.
        let full = if count == limit {
            shared.full_looks.load(Ordering::Relaxed) + 1
        } else {
            0
        };
        shared.full_looks.store(full % FULL_LOOKS, Ordering::Relaxed);
        if full == FULL_LOOKS {
            shared.balance();
        }
        // Ordering: `Release` gives what this worker wrote to the next holder.
        shared.seat.store(FREE, Ordering::Release);
    }

    /// Worker `lane`, on this thread, ends a drive or a park, which can have given it tasks: it
    /// counts that for the monitor, and it shares its queue.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) fn drove(&self, lane: u32) {
        self.shared.lanes[lane as usize].ran();
        self.shared.share(lane);
    }

    /// The workers of the pool.
    pub(crate) fn lanes(&self) -> u32 {
        self.shared.count
    }

    /// Gives worker `lane` the shared part of its owner, whose root future runs its turns. Call it
    /// on the thread of the worker, before its first turn.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) fn attach(&self, lane: u32, owner: Arc<Home>) {
        self.shared.lanes[lane as usize].owner.set(owner);
    }

    /// The gate of the driver of worker `lane`, which its owner enters for each use of its driver.
    pub(super) fn gate(&self, lane: u32) -> &Gate<Option<crate::driver::Driver>> {
        &self.shared.lanes[lane as usize].gate
    }

    /// Worker `lane` harvests each driver that the monitor wants harvested, which no other worker
    /// took: it runs `turn` on that driver under its gate. A completion of a local task of the busy
    /// worker wakes that task through the remote word of its owner. The caller holds the borrow of
    /// its own driver, so a call of `with_driver` in the harvest refuses, as in a turn of the busy
    /// worker. A failure of `turn` comes again at the next turn of the owner of that driver.
    pub(crate) fn harvest<R>(&self, lane: u32, turn: impl Fn(&mut crate::driver::Driver) -> R) {
        let shared = &*self.shared;
        // Ordering: `Relaxed`: most drives and parks find no wanted driver, and skip the look.
        if shared.wanted.load(Ordering::Relaxed) == 0 {
            return;
        }
        for (index, busy) in (0..).zip(shared.lanes.iter()) {
            // Ordering: `Acquire` reads the store of the monitor.
            if !busy.wanted.load(Ordering::Relaxed) || !busy.wanted.swap(false, Ordering::Acquire) {
                continue;
            }
            shared.wanted.fetch_sub(1, Ordering::Relaxed);
            // The busy worker that came here uses its own driver again.
            if index == lane {
                continue;
            }
            let Read::Value(home) = busy.owner.with(Arc::clone) else {
                continue;
            };
            HARVESTED.with(|cell| cell.set(Arc::as_ptr(&home)));
            // Before the drop of `home`, also when `turn` panics.
            let _clear = core::mem::DropGuard::new((), |()| HARVESTED.with(|cell| cell.set(ptr::null())));
            let _turned = busy.gate.harvest(|driver| driver.as_mut().map(&turn));
        }
    }

    /// Gives the pool the thread of its monitor, which runs [`Pool::monitor`]. Call it before the
    /// first worker starts.
    pub(crate) fn attach_monitor(&self, monitor: Arc<thread::Thread>) {
        self.shared.monitor.set(monitor);
    }

    /// Check admission before charging storage. A closed pool always returns `Closed`,
    /// even when other work holds the entire budget.
    fn reserve<F: Future>(&self) -> Result<Reserved<F>, Reason> {
        self.admit()?;
        let slot = core::mem::DropGuard::new(self, Self::release);
        let mut charge = self.budget.reserve(task_size::<F>()).map_err(Reason::Budget)?;
        let outcome = charge
            .split(oneshot::size::<Outcome<F::Output>>() as u64)
            .map_err(Reason::Budget)?;
        let ends = oneshot::with_charge(outcome).map_err(|_| Reason::Allocation)?;
        let cell = Box::try_new_uninit().map_err(|_| Reason::Allocation)?;
        let identity = alloc::sync::Arc::try_new_uninit().map_err(|_| Reason::Allocation)?;
        core::mem::DropGuard::dismiss(slot);
        Ok((ends, charge, cell, identity))
    }

    /// Spawns `future` in `pool`, from any thread: on the worker of this thread if it is one, else
    /// on the next worker in turn. On a worker, `Place::Spread` gives the task to a parked worker
    /// when one is parked. The future moves one time on each path: a debug build keeps each use of
    /// it by value as one more copy in the frame.
    ///
    /// # Errors
    ///
    /// [`SpawnRefused`] with the future and the [`Reason`]: `NoPool` with no pool, `Budget`,
    /// `Closed`, `NoSlot`, or `Allocation`. A refusal keeps no charge and no reservation.
    pub(crate) fn spawn<F>(
        pool: Option<&Self>,
        future: F,
        place: Place,
    ) -> Result<JoinHandle<F::Output>, SpawnRefused<F>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let reserved = pool
            .ok_or(Reason::NoPool)
            .and_then(|pool| Ok((pool, pool.reserve::<F>()?)));
        let (pool, ((sender, receiver), mut charge, cell, identity)) = match reserved {
            Ok(reserved) => reserved,
            Err(reason) => return SpawnRefused::err(future, reason),
        };
        let slot = pool.pop_free();
        let identity_charge = charge
            .split(IDENTITY as u64)
            .expect("the charge of a task holds its identity");
        let word = &pool.shared.words[slot as usize];
        let identity = init(
            identity,
            MovableRef {
                shared: Arc::clone(&pool.shared),
                slot,
                generation: slot::generation(word),
                _charge: identity_charge,
            },
        );
        let waker = Waker::from(alloc::sync::Arc::clone(&identity));
        let task: Movable = TaskCell::write(cell, future, waker, sender, charge);
        #[expect(unsafe_code, reason = "the spawn holds the free slot that it popped")]
        // SAFETY: the slot was free, and this spawn popped it, so it is the one accessor of the
        // cell until its start publishes the task.
        unsafe {
            pool.cells.put(slot, task);
        }
        let lane = pool.shared.lane_of_thread();
        let claimed = lane.filter(|_| place == Place::Spread).and_then(|_| {
            // Ordering: `Relaxed`: the counter only spreads the spawns.
            let start = pool.shared.spread.load(Ordering::Relaxed);
            let claimed = pool.shared.claim_parked(GIVEN, start)?;
            pool.shared.spread.store(claimed.wrapping_add(1), Ordering::Relaxed);
            Some(claimed)
        });
        let target = claimed.or(lane).unwrap_or_else(|| {
            // Ordering: `Relaxed`: the counter only spreads the spawns.
            pool.shared.spread.fetch_add(1, Ordering::Relaxed) % pool.lanes()
        });
        // Ordering: `Relaxed`: the start below publishes it with the task.
        pool.shared.location[slot as usize].store(target, Ordering::Relaxed);
        slot::start_live(word);
        hook!(spawn(crate::hook::TaskId {
            home: pool.shared.number,
            slot,
            generation: identity.generation
        }));
        // Ordering: `AcqRel`: a close whose read-modify-write comes after this one reads the
        // start above, and cancels the task. Else this read finds the closed bit.
        if pool.admission.fetch_or(0, Ordering::AcqRel) & CLOSED != 0 {
            let _requested = slot::cancel_live(word);
        }
        match (claimed, lane) {
            (Some(claimed), _) => {
                pool.shared.push_list(claimed, slot, false);
                // At once: this thread can hold its worker in a long poll before its next drive,
                // and the monitor looks at no list.
                if pool.shared.lanes[claimed as usize]
                    .owner
                    .with(|home| home.wake_root_now())
                    == Read::Detached
                {
                    pool.shared.wake_all();
                }
            }
            (None, Some(lane)) => pool.shared.push_local(lane, slot),
            (None, None) => {
                pool.shared.push_list(target, slot, true);
                pool.shared.balance();
            }
        }
        Ok(JoinHandle {
            receiver,
            cancel: CancelHandle(Target::Movable(identity)),
        })
    }

    /// Reserves a slot for a spawn.
    fn admit(&self) -> Result<(), Reason> {
        // Ordering: `Relaxed`: the compare-exchange below reads the latest word.
        let mut current = self.admission.load(Ordering::Relaxed);
        loop {
            if current & CLOSED != 0 {
                // A later local spawn must see the deadline published before this close.
                atomic::fence(Ordering::Acquire);
                return Err(Reason::Closed);
            }
            if current >= u64::from(self.slots) {
                return Err(Reason::NoSlot);
            }
            // Ordering: `AcqRel`: the admissions and the close have one order in this word.
            match self
                .admission
                .compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => return Ok(()),
                Err(actual) => current = actual,
            }
        }
    }

    /// Gives back a reserved slot. The last one after the close wakes each worker, which ends.
    fn release(&self) {
        // Ordering: `AcqRel`, as in `admit`.
        if self.admission.fetch_sub(1, Ordering::AcqRel) == CLOSED | 1 {
            self.shared.wake_all();
        }
    }

    /// Pops a free slot. Only a spawn that reserved a slot calls it, so the list holds one: each end
    /// of a task pushes its slot before it gives its reservation back.
    fn pop_free(&self) -> u32 {
        // Ordering: `Acquire` reads the push of the head and of its link.
        let mut head = self.free.load(Ordering::Acquire);
        loop {
            #[expect(clippy::cast_possible_truncation, reason = "the low half of the head is the slot")]
            let slot = head as u32;
            assert!(slot != END, "the free list holds a slot for each reservation");
            // Ordering: `Relaxed`: the `Acquire` of the head read the push of this link. A link
            // that another pop changed meanwhile fails the exchange, because the tag changed.
            let next = self.shared.next[slot as usize].load(Ordering::Relaxed);
            let changed = (((head >> 32) + 1) << 32) | u64::from(next);
            // Ordering: `Acquire` on success reads the push of the next head.
            match self
                .free
                .compare_exchange_weak(head, changed, Ordering::Acquire, Ordering::Acquire)
            {
                Ok(_) => return slot,
                Err(actual) => head = actual,
            }
        }
    }

    /// Pushes `slot` to the free list.
    fn push_free(&self, slot: u32) {
        // Ordering: `Relaxed`: the exchange below reads the latest head.
        let mut head = self.free.load(Ordering::Relaxed);
        loop {
            #[expect(clippy::cast_possible_truncation, reason = "the low half of the head is the slot")]
            let next = head as u32;
            // Ordering: `Relaxed`: the release of the exchange publishes it.
            self.shared.next[slot as usize].store(next, Ordering::Relaxed);
            let changed = (((head >> 32) + 1) << 32) | u64::from(slot);
            // Ordering: `Release` publishes the link and the end of the task to the next pop.
            match self
                .free
                .compare_exchange_weak(head, changed, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => return,
                Err(actual) => head = actual,
            }
        }
    }

    /// Closes the pool: each spawn refuses from now, and each live task is cancelled. The workers
    /// end when the last task ends.
    pub(crate) fn close(&self) {
        // Ordering: `AcqRel`: see the admission in the module documentation.
        let before = self.admission.fetch_or(CLOSED, Ordering::AcqRel);
        if before == CLOSED {
            return;
        }
        if before != 0 {
            for slot in 0..self.slots {
                if slot::cancel_live(&self.shared.words[slot as usize]) == Some(true) {
                    self.shared.schedule(slot);
                }
            }
        }
        // Each worker looks again, also one that parked while the tasks of a worker that failed
        // wait for a thief. The monitor ends.
        self.shared.wake_all();
        let _ = self.shared.monitor.with(|monitor| monitor.unpark());
    }

    /// Give a failed worker's queue to thieves. The last failed worker must cancel
    /// the remaining tasks itself, even if a handle keeps the pool alive.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) fn detach(&self, lane: u32) {
        let shared = &*self.shared;
        let mine = &shared.lanes[lane as usize];
        LANE.with(|cell| cell.set((ptr::null(), 0)));
        mine.owner.detach();
        #[cfg(all(movable_io, linux_kernel))]
        if let Some((queue, left)) = &self.ready
            // Ordering: `Relaxed`: the count only finds the last worker.
            && left.fetch_add(1, Ordering::Relaxed) + 1 == self.lanes()
        {
            queue.end();
        }
        if self.ended() {
            return;
        }
        // No later push uses this queue. Even its last task must be available to a thief.
        mine.parked.store(AWAKE, Ordering::Relaxed);
        while let Some(slot) = mine.queue.pop() {
            shared.push_list(lane, slot, false);
        }
        // Each failure publishes its queue before the last worker takes all the lists.
        if self.failed.fetch_add(1, Ordering::AcqRel) + 1 != self.lanes() {
            shared.wake_all();
            return;
        }
        self.close();
        while !self.ended() {
            shared.cleanup.register_thread();
            if let Some(slot) = (0..self.lanes()).find_map(|index| shared.take_list(index, None)) {
                self.run(lane, slot);
            } else if !self.ended() {
                // A concurrent admission or wake still has to publish its entry or release its slot.
                thread::park();
            }
        }
        shared.cleanup.cancel();
    }

    /// The tasks that a worker dropped because the close cancelled them. A task in its last poll at
    /// the close completes, and it does not count. The count is final when each worker ended.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn cancelled(&self) -> u32 {
        // Ordering: `Relaxed`: the join of each worker orders its counts before this read.
        self.cancelled.load(Ordering::Relaxed)
    }

    /// Read the close that stops admission and wakes the monitor.
    pub(crate) fn closed(&self) -> bool {
        self.admission.load(Ordering::Acquire) & CLOSED != 0
    }

    /// Whether the pool closed and no task remains.
    fn ended(&self) -> bool {
        // Ordering: `Acquire` reads the release of the end of the last task.
        self.admission.load(Ordering::Acquire) == CLOSED
    }

    /// Worker `lane` counts itself parked, at the park of its home, and then looks one last time at
    /// each queue. Gives `Wait::No`, with the worker not parked, when a queue holds a task or the
    /// pool ended: the worker then turns again and does not wait.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn park(&self, lane: u32) -> Wait {
        let mine = &self.shared.lanes[lane as usize];
        // Ordering: `Relaxed`: the word is a hint for a balance wake (`Shared::balance`). A push to
        // the list of this worker, and the close, wake its root future.
        mine.parked.store(PARKED, Ordering::Relaxed);
        if mine.has_work() || self.ended() {
            self.unpark(lane);
            return Wait::No;
        }
        Wait::Signal
    }

    /// The loop of the monitor thread of the pool, until the pool closes. While a worker runs, it
    /// looks at the queues at each `INTERVAL` ([`Pool::look`]). In an idle pool it waits with no
    /// deadline, and the first worker that comes back from its park wakes it. It polls no task and
    /// turns no driver.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn monitor(&self) {
        let mut quiet = 0;
        let mut look = Look::Busy;
        let start = std::time::Instant::now();
        loop {
            match look {
                // The verification form has no timed park, and its models run no monitor loop.
                #[cfg(all(unix, not(all(test, loom))))]
                Look::Busy => thread::park_timeout(INTERVAL),
                // A timed park of Windows ends at the resolution of the system timer, about
                // 15.6 ms, and a sleep ends at a high-resolution timer. An unpark in the sleep
                // leaves its token, so the next park returns at once, and a close waits at most
                // one interval.
                #[cfg(all(target_os = "windows", not(all(test, loom))))]
                Look::Busy => thread::sleep(INTERVAL),
                _ => thread::park(),
            }
            if self.closed() {
                return;
            }
            look = self.look(
                &mut quiet,
                u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX),
            );
        }
    }

    /// A look of the monitor. For each queue whose head stayed since the last look while it held a
    /// task, that task waited for the whole interval at a busy worker, and the look wakes a parked
    /// worker at once, which steals it. A task that came after the last look stays with its worker,
    /// which can run it next. The driver of a worker that ran with no drive for `STALE` until
    /// `now`, the time of the monitor in nanoseconds, goes to a harvest. That worker did not read
    /// the readiness queue either, and the worker that wakes for the harvest reads it before it
    /// waits. `quiet` counts the looks in a row in which no worker came back from its park, with
    /// each one parked at the look. At `IDLE_LOOKS` of them, the look marks the pool idle.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn look(&self, quiet: &mut u32, now: u64) -> Look {
        let shared = &*self.shared;
        let mut ran = false;
        for lane in &shared.lanes {
            // Ordering: `Relaxed`: hints. Only the monitor writes `seen`, `runs_seen`, and
            // `stale_since`, a steal claims each entry again, and the harvest checks the gate again.
            let runs = lane.runs.load(Ordering::Relaxed);
            let drove = lane.runs_seen.swap(runs, Ordering::Relaxed) != runs;
            ran |= drove;
            let ends = lane.queue.ends();
            let listed = lane.list_ends();
            // A list whose ends stayed while it held a task waited too: no take came. A balance
            // wake can miss a worker that parks at the same time, so the look covers both.
            if deque::waited(lane.seen.swap(ends, Ordering::Relaxed), ends)
                || (lane.listed.swap(listed, Ordering::Relaxed) == listed && listed != u64::MAX)
            {
                shared.overdue.store(true, Ordering::Relaxed);
                shared.unpark_one();
            }
            if drove || lane.gate.used() || lane.parked.load(Ordering::Relaxed) == PARKED {
                lane.stale_since.store(now, Ordering::Relaxed);
            } else if now.saturating_sub(lane.stale_since.load(Ordering::Relaxed)) >= STALE {
                // The next worker that drives or parks harvests it, and a parked worker wakes for
                // it. A worker that holds its driver is not parked, so the look gives `Busy`.
                // Ordering: `Release`: the harvester takes the flag with `Acquire`.
                if !lane.wanted.swap(true, Ordering::Release) {
                    shared.wanted.fetch_add(1, Ordering::Release);
                }
                if let Some(parked) = shared.claim_parked(AWAKE, 0) {
                    let _ = shared.lanes[parked as usize].owner.with(|home| home.wake_root_now());
                }
            }
        }
        // Ordering: `Relaxed`: the words are hints.
        if ran
            || shared
                .lanes
                .iter()
                .any(|lane| lane.parked.load(Ordering::Relaxed) != PARKED)
        {
            *quiet = 0;
            return Look::Busy;
        }
        *quiet = quiet.saturating_add(1);
        if *quiet < IDLE_LOOKS {
            return Look::Busy;
        }
        // Ordering: `Relaxed`: the fence below orders the mark before the look at the workers.
        shared.idle.store(true, Ordering::Relaxed);
        // Ordering: see `unpark`.
        atomic::fence(Ordering::SeqCst);
        if shared.lanes.iter().any(|lane| {
            // Ordering: `Relaxed`: the fence orders it.
            lane.runs.load(Ordering::Relaxed) != lane.runs_seen.load(Ordering::Relaxed)
        }) {
            // A worker came back, and it may not have seen the mark.
            *quiet = 0;
            shared.idle.store(false, Ordering::Relaxed);
            return Look::Busy;
        }
        Look::Idle
    }

    /// The park of worker `lane` ended, or did not start. A balance wake that selected the worker
    /// took its mark already. A worker that runs after the pool was idle wakes the monitor, which
    /// then looks at each interval again.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn unpark(&self, lane: u32) {
        let shared = &*self.shared;
        let mine = &shared.lanes[lane as usize];
        // Ordering: `Relaxed`: the word is a hint, and the next turn ends the mark of a spread spawn.
        // A failure is `Acquire`: it reads the word of a claim, which `claim_parked` wrote with
        // `Release`.
        if mine
            .parked
            .compare_exchange(PARKED, AWAKE, Ordering::Relaxed, Ordering::Acquire)
            .is_err()
            && shared.waking.load(Ordering::Relaxed)
        {
            // A claim woke this worker after the mark of its balance, so this clear comes after
            // that mark, and the next balance can wake another worker. A clear before the claim
            // would leave the mark with no worker on its way, and no balance would wake one again.
            shared.waking.store(false, Ordering::Relaxed);
        }
        mine.ran();
        // Ordering: this `SeqCst` fence after the count, and the one of `look` after the mark of an
        // idle pool, order the two: the monitor sees this worker come back, or this worker sees the
        // mark.
        atomic::fence(Ordering::SeqCst);
        shared.end_idle();
    }

    /// One turn of worker `lane` on this thread: it polls at most `TURN_TASKS` tasks of its queue,
    /// of its list, or of a steal. `start` gives a random value for the order of a steal, which only
    /// a steal draws. `clock` gives the time in nanoseconds, which only the mean time of a poll uses.
    pub(crate) fn turn(&self, lane: u32, start: &mut impl FnMut() -> u32, clock: &impl Fn() -> u64) -> Turn {
        LANE.with(|cell| cell.set((Arc::as_ptr(&self.shared), lane)));
        TURNING.with(|cell| cell.set(true));
        let began = clock();
        let mut polled = 0;
        let turn = loop {
            if polled == TURN_TASKS {
                break Turn::Busy;
            }
            match self.next(lane, start, polled) {
                Ok(slot) => self.run(lane, slot),
                Err(Turn::Idle) if self.ended() => break Turn::Ended,
                Err(turn) => break turn,
            }
            polled += 1;
        };
        self.shared.lanes[lane as usize].measure(polled, clock().saturating_sub(began));
        TURNING.with(|cell| cell.set(false));
        turn
    }

    /// The scheduling choice of worker `lane`: the task that it polls next, after the `polled`
    /// tasks of this turn. The first choice of a turn is the oldest entry of its own list, so a
    /// queue that never empties does not starve the list: a spawn or a wake from another thread, or
    /// a cancel. Then come its queue, its list, and a steal. Gives the end of the turn when it finds
    /// none.
    fn next(&self, lane: u32, start: &mut impl FnMut() -> u32, polled: u32) -> Result<u32, Turn> {
        let shared = &*self.shared;
        let listed = if polled == 0 {
            let listed = shared.take_list(lane, None);
            // The task of a spread spawn is in the hands of this worker, or it came before the
            // taken one: each worker can take the list again. Only this worker ends the mark.
            let mine = &shared.lanes[lane as usize];
            // Ordering: `Relaxed`: the mark is a hint.
            if mine.parked.load(Ordering::Relaxed) == GIVEN {
                mine.parked.store(AWAKE, Ordering::Relaxed);
            }
            listed
        } else {
            None
        };
        listed
            .or_else(|| shared.lanes[lane as usize].queue.pop())
            .or_else(|| shared.take_list(lane, None))
            .map_or_else(|| self.search(lane, start), Ok)
    }

    /// Steals a task for `lane`, if fewer than half of the workers search. Gives `Turn::Busy` when
    /// the worker drives first, which reads the readiness queue, and `Turn::Idle` with no task.
    fn search(&self, lane: u32, start: &mut impl FnMut() -> u32) -> Result<u32, Turn> {
        let shared = &*self.shared;
        let lanes = self.lanes();
        // Ordering: `Relaxed`: the count is a hint. A look with loads comes first, so an idle worker
        // that finds no work writes no count.
        if lanes < 2 || 2 * shared.searching.load(Ordering::Relaxed) >= lanes || !shared.has_work(lane) {
            return Err(Turn::Idle);
        }
        if shared.reads_first(lane) {
            return Err(Turn::Busy);
        }
        shared.searching.fetch_add(1, Ordering::Relaxed);
        let found = self.steal(lane, start());
        // The last worker that searches shares what it stole, so work spreads.
        if shared.searching.fetch_sub(1, Ordering::Relaxed) == 1 && found.is_some() {
            shared.share(lane);
        }
        found.ok_or(Turn::Idle)
    }

    /// Steals from the workers of the cache domain of `lane` first, and then from the others, each
    /// time from `start`.
    fn steal(&self, lane: u32, start: u32) -> Option<u32> {
        let shared = &*self.shared;
        let total = shared.count;
        let (first, length) = shared.lanes[lane as usize].group;
        let near = (0..length).map(|index| first + start.wrapping_add(index) % length);
        let rest = total - length;
        let far = (0..rest).map(|index| (first + length + start.wrapping_add(index) % rest) % total);
        near.chain(far)
            .map(|place| shared.order[place as usize])
            .filter(|&victim| victim != lane)
            .find_map(|victim| self.steal_from(lane, victim))
    }

    /// Takes the older half of the queue of `victim`, or a batch from its remote-ready list. The
    /// list of a worker that a spread spawn woke stays with that worker until its park ends.
    fn steal_from(&self, lane: u32, victim: u32) -> Option<u32> {
        let shared = &*self.shared;
        let target = &shared.lanes[victim as usize];
        let take = if target.queue.len() == 1 && target.stuck() {
            deque::Steal::Stuck
        } else {
            deque::Steal::Surplus
        };
        if let Some(slot) = target.queue.steal_into(&shared.lanes[lane as usize].queue, take) {
            return Some(slot);
        }
        // Ordering: `Relaxed`: the mark is a hint. A thief that takes the task polls it once.
        if target.parked.load(Ordering::Relaxed) == GIVEN {
            return None;
        }
        shared.take_list(victim, Some(&shared.lanes[lane as usize].queue))
    }

    /// Polls the task in `slot`, or drops it at this poll boundary if a cancel was requested.
    fn run(&self, lane: u32, slot: u32) {
        let shared = &*self.shared;
        let word = &shared.words[slot as usize];
        let cancel = slot::poll_start(word);
        hook!(let id = TaskId {
            home: shared.number,
            slot,
            generation: slot::generation(word),
        });
        // Ordering: `Relaxed`: the poll start read the release of the end of the last poll, or of
        // the spawn, which stored the location before it.
        hook!(transfer(
            id,
            shared.location[slot as usize].load(Ordering::Relaxed) != lane
        ));
        // Ordering: `Relaxed`: a wake reads it as a hint, and this thread reads its own store.
        shared.location[slot as usize].store(lane, Ordering::Relaxed);
        #[expect(unsafe_code, reason = "the poll start made this worker the holder of the slot")]
        // SAFETY: this worker took the one queue entry of the slot, and its poll start made it the
        // poller, so it is the one accessor of the cell until the poll ends.
        let mut movable = unsafe { self.cells.take(slot) }.expect("a scheduled slot holds its task");
        if cancel {
            if slot::closing(word) {
                // Ordering: `Relaxed`: a count, which the join of the worker publishes.
                self.cancelled.fetch_add(1, Ordering::Relaxed);
            }
            let outcome = movable.as_mut().end(End::Cancelled);
            hook!(end(id, crate::hook::Ended::Cancelled));
            return self.finish(slot, movable, outcome);
        }
        hook!(let outer = poll(id));
        let polled = crate::coop::with_budget(self.poll_budget, || movable.as_mut().poll());
        hook!(polled(id, outer));
        match polled {
            Ok(Poll::Pending) => {
                #[expect(unsafe_code, reason = "the poll end has not come, so this worker holds the slot")]
                // SAFETY: as above. The put comes before the poll end, which publishes it.
                unsafe {
                    self.cells.put(slot, movable);
                }
                if slot::poll_end(word) {
                    shared.queue(lane, slot);
                }
            }
            Ok(Poll::Ready(outcome)) => {
                hook!(end(id, crate::hook::Ended::Completed));
                self.finish(slot, movable, outcome);
            }
            Err(payload) => {
                let outcome = movable.as_mut().end(End::Panicked(payload));
                hook!(end(id, crate::hook::Ended::Panicked));
                self.finish(slot, movable, outcome);
            }
        }
    }

    /// Ends the task in `slot`: frees its storage, its charge, and its slot, and then shows its
    /// `outcome` to its join handle.
    fn finish(&self, slot: u32, movable: Movable, outcome: Option<Staged>) {
        slot::end(&self.shared.words[slot as usize]);
        discard(movable);
        // The slot is free before its reservation is, so each reservation finds a free slot.
        self.push_free(slot);
        self.release();
        // A panic of the drop of an output that no join takes is contained.
        discard(outcome);
    }
}

/// The root future of worker `lane` of `pool`: it runs the turns of the worker until the pool
/// closed and no task remains. `start` gives the random start of each steal.
#[cfg(all(
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub(crate) fn serve<'a>(
    pool: &'a Pool,
    lane: u32,
    mut start: impl FnMut() -> u32 + 'a,
) -> impl Future<Output = ()> + 'a {
    let began = std::time::Instant::now();
    let clock = move || u64::try_from(began.elapsed().as_nanos()).unwrap_or(u64::MAX);
    core::future::poll_fn(move |cx| match pool.turn(lane, &mut start, &clock) {
        Turn::Busy => {
            // The driver and the local tasks of the worker turn, and then this future runs again.
            cx.waker().wake_by_ref();
            Poll::Pending
        }
        Turn::Idle => Poll::Pending,
        Turn::Ended => Poll::Ready(()),
    })
}

impl From<PoolRefused> for super::Refused {
    fn from(refused: PoolRefused) -> Self {
        match refused {
            PoolRefused::Budget(exhausted) => Self::Budget(exhausted),
            PoolRefused::Allocation => Self::Allocation,
        }
    }
}

impl core::fmt::Debug for Pool {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Pool")
            .field("lanes", &self.lanes())
            .finish_non_exhaustive()
    }
}

#[cfg(all(test, loom))]
mod explore;
// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(all(
    not(loom),
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod tests;
