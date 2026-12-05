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
//! worker counts itself parked, and then it looks one last time at each queue (`Pool::park`). So
//! a worker that runs a local task is not parked. A worker with more than one task in its queue,
//! and each push to a list, wakes one parked worker when no worker searches: that worker waits in
//! its home, so it takes the work at once. That wake only balances the work: the no-loss rule
//! above does not need it.
//!
//! A spawn on a worker puts its task in the queue of that worker, which polls it next, with no
//! wake. A spread spawn (`Place::Spread`) takes the mark of a parked worker, as a balance wake
//! selects it, puts its task in the list of that worker, and wakes it at once. Until the next turn
//! of that worker takes its list, no other worker steals from that list or counts it as work at its
//! park (`GIVEN`): the worker of the spawn is idle when its task ends its poll, and it would take
//! the task back before the woken worker runs. So the first poll, and the first operations of the
//! task, run at the driver of that worker (R426).
//!
//! # The watcher
//!
//! A worker that holds its thread in a long poll wakes nobody, and a parked worker takes a task only
//! after a wake. So while a worker runs, one parked worker, the watcher, parks with a deadline of
//! `WATCH`. At each deadline with no other work, it looks at the head of each queue: a queue whose
//! head stayed since the last look while it held a task made that task wait a whole interval, and
//! the watcher takes the older half of that queue. A task that came after the last look stays with
//! its worker, which can run it next. So a ready task waits at most two intervals for a busy worker
//! while a worker is parked (R425). A balance wake takes the watcher last. When no worker came back
//! from its park for `IDLE_WATCHES` intervals, the watcher waits with no deadline, and the first
//! worker that comes back wakes it. One word holds the lane of the watcher and that mark.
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
use core::panic::AssertUnwindSafe;
use core::pin::Pin;
use core::ptr;
use core::task::{Poll, Waker};
use std::panic::catch_unwind;

use super::deque::{self, Deque};
use super::late::Late;
use super::owner::{End, Task, TaskCell, discard};
use super::slot::{self, Shared as Home};
use super::{CancelHandle, JoinHandle, Outcome, Reason, SpawnRefused, Target};
use crate::capacity::{Budget, Permit};
use crate::channel::oneshot::{self, Staged};
use crate::memory::init;
use crate::memory::{items, room};
use crate::sync::atomic::{self, AtomicU8, AtomicU32, AtomicU64, Ordering};
use crate::sync::{Arc, arc_size, thread_local, try_arc};

/// The link that ends a list of slots.
const END: u32 = u32::MAX;
/// A worker holds the links of a lane's oldest remote-ready tasks. Slot indices and `END` fit in `u32`.
const TAKING: u64 = u64::MAX;
/// In the admission word: the pool closed, and it admits no task.
const CLOSED: u64 = 1 << 63;
/// The tasks that one turn of a worker polls at most, before its driver turns: one full run queue.
const TURN_TASKS: u32 = deque::CAPACITY;
/// The deadline of each look of the watcher while another worker runs. A task that stays at the
/// head of the queue of a busy worker from one look to the next goes to the watcher, so it waits
/// at most two of them.
pub(crate) const WATCH: core::time::Duration = core::time::Duration::from_millis(1);
/// The intervals of `WATCH` in a row in which no worker came back from its park, after which the
/// watcher waits with no deadline until a worker runs again.
const IDLE_WATCHES: u32 = 4;
/// In the watch word: no worker watches. The lane of the watcher is in the low bits.
const NO_WATCHER: u32 = IDLE - 1;
/// In the watch word: no worker came back from its park for `IDLE_WATCHES` intervals. The watcher
/// waits with no deadline, and the next worker that runs clears the mark and wakes it. One word
/// holds the mark and the watcher, so the worker that clears the mark sees the watcher that set it.
const IDLE: u32 = 1 << 31;
/// The park word of a worker: it runs.
const AWAKE: u8 = 0;
/// The park word of a worker: it counts itself parked ([`Pool::park`]).
const PARKED: u8 = 1;
/// The park word of a worker: a spread spawn took its mark, put a task in its list, and woke it.
/// No other worker takes that list, or counts it as work, until the first take of the list in the
/// next turn of the worker, or its failure.
const GIVEN: u8 = 2;

thread_local! {
    /// The pool and the lane of this thread, if it is a worker of a pool. A wake reads only this
    /// value, which needs no destructor, so a wake from a new thread never allocates for it.
    #[cfg_attr(
        not(all(test, loom)),
        expect(
            clippy::missing_const_for_thread_local,
            reason = "the loom form of the macro takes no `const` block, and both forms take this one"
        )
    )]
    static LANE: Cell<(*const Shared, u32)> = Cell::new((ptr::null(), 0));

    /// The worker of this thread runs a turn of its pool, so a push to its queue needs no wake of
    /// its root future.
    #[cfg_attr(
        not(all(test, loom)),
        expect(
            clippy::missing_const_for_thread_local,
            reason = "the loom form of the macro takes no `const` block, and both forms take this one"
        )
    )]
    static TURNING: Cell<bool> = Cell::new(false);

    /// The worker of this thread woke a parked worker. The wake waits in the outbox of the owner of
    /// this thread until the root future returns, so the turn that runs, or the next one, ends
    /// after its task.
    #[cfg_attr(
        not(all(test, loom)),
        expect(
            clippy::missing_const_for_thread_local,
            reason = "the loom form of the macro takes no `const` block, and both forms take this one"
        )
    )]
    static WOKE: Cell<bool> = Cell::new(false);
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
    /// The head and the tail of the queue at the last look of the watcher. Only the watcher
    /// writes it.
    seen: AtomicU64,
    /// The returns of the worker from its park. Only the worker writes it.
    runs: AtomicU32,
    /// `runs` at the last look of the watcher. Only the watcher writes it.
    runs_seen: AtomicU32,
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
    /// The workers that count themselves parked, and those that search: hints for balance.
    parked: AtomicU32,
    searching: AtomicU32,
    /// The next lane for a spawn or a wake of a parked worker from another thread.
    spread: AtomicU32,
    /// The lane of the watcher, the one parked worker that parks with a deadline (`WATCH`), or
    /// `NO_WATCHER`, with the `IDLE` mark.
    watch: AtomicU32,
    /// The looks of the watchers in a row after an interval in which no worker came back from its
    /// park. Only a watcher changes it.
    idle_watches: AtomicU32,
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

    /// Pushes `slot` to the queue of `lane`, the worker of this thread. A wake outside a turn, such
    /// as from its driver or from a local task, also wakes its root future. A second task in the
    /// queue wakes a parked worker: the completions of one turn of the driver can make each task of
    /// the worker ready at one time.
    fn push_local(&self, lane: u32, slot: u32) {
        self.queue(lane, slot);
        let mine = &self.lanes[lane as usize];
        if !TURNING.with(Cell::get) {
            let _ = mine.owner.with(|home| home.wake_root());
        }
        if mine.queue.len() > 1 {
            self.balance();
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
        if signal && head == END {
            let _ = target.owner.with(|home| home.wake_root());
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

    /// Wakes one parked worker when no worker searches, after a push: work spreads.
    fn balance(&self) {
        // Ordering: this `SeqCst` fence after the push, and the one of a worker that parks before
        // its last look, order the two: the push sees the parked worker, or that worker sees the
        // push. Without them, a worker could park while another holds work that it pushed.
        atomic::fence(Ordering::SeqCst);
        // Ordering: `Relaxed`: the fence orders these loads after the push.
        if self.searching.load(Ordering::Relaxed) == 0 && self.parked.load(Ordering::Relaxed) > 0 {
            self.unpark_one();
        }
    }

    /// Wakes one parked worker, as `claim_parked` selects it.
    fn unpark_one(&self) {
        if let Some(lane) = self.claim_parked(AWAKE) {
            let _ = self.lanes[lane as usize].owner.with(|home| home.wake_root());
            // Also outside a turn, for a wake from the driver: the next turn then ends after its
            // first task.
            if self.lane_of_thread().is_some() {
                WOKE.with(|woke| woke.set(true));
            }
        }
    }

    /// Takes the mark of one parked worker, from the next lane in turn, and the watcher last, so
    /// that it keeps its deadline while another worker is parked. The park word of the worker
    /// becomes `word`. Gives its lane, which the caller wakes.
    fn claim_parked(&self, word: u8) -> Option<u32> {
        // Ordering: `Relaxed`: the counts are hints, the counter only spreads the wakes, and the
        // watcher is a hint. The wake of the root future orders the work before the next turn of
        // the worker.
        if self.parked.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let count = self.count;
        let start = self.spread.fetch_add(1, Ordering::Relaxed);
        let watcher = self.watch.load(Ordering::Relaxed) & NO_WATCHER;
        let claimed = (0..count)
            .map(|index| start.wrapping_add(index) % count)
            .filter(|&lane| lane != watcher)
            .chain((watcher != NO_WATCHER).then_some(watcher))
            .find(|&lane| {
                self.lanes[lane as usize]
                    .parked
                    .compare_exchange(PARKED, word, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok()
            })?;
        self.parked.fetch_sub(1, Ordering::Relaxed);
        Some(claimed)
    }

    /// Wakes the root future of each worker: each one looks at the queues and the admission again.
    fn wake_all(&self) {
        for lane in &self.lanes {
            let _ = lane.owner.with(|home| home.wake_root());
        }
    }

    /// Whether a queue or a list of a worker holds a task that worker `lane` can take: the last
    /// look of a worker that parks. The list of a worker that a spread spawn woke is its own.
    #[cfg(all(
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    fn has_work(&self, lane: u32) -> bool {
        // Ordering: `Relaxed`: the fence before this look orders it, as in `balance`.
        (0..).zip(self.lanes.iter()).any(|(index, other)| {
            other.queue.len() > 0
                || ((index == lane || other.parked.load(Ordering::Relaxed) != GIVEN)
                    && (other.remote.load(Ordering::Relaxed) != END
                        || other.oldest.load(Ordering::Relaxed) != u64::from(END)))
        })
    }

    /// Ends the mark of an idle pool, after a fence, and wakes the watcher that set it, if it is not
    /// `lane`: a worker runs, so the watcher waits with its deadline again.
    #[cfg(all(
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    fn end_idle(&self, lane: u32) {
        // Ordering: `Relaxed`: the fence before this look orders it, and one read-modify-write takes
        // the mark with the watcher that it names.
        let watch = self.watch.load(Ordering::Relaxed);
        if watch & IDLE == 0 {
            return;
        }
        let watch = self.watch.fetch_and(!IDLE, Ordering::Relaxed);
        let watcher = watch & NO_WATCHER;
        if watch & IDLE != 0 && watcher != NO_WATCHER && watcher != lane {
            // At once: the worker of this thread can hold it in a long poll before its next drive.
            let _ = self.lanes[watcher as usize].owner.with(|home| home.wake_root_now());
        }
    }
}

/// How a worker of the pool waits in the park of its home ([`Pool::park`]).
#[cfg(all(
    any(target_os = "linux", target_os = "macos"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub(crate) enum Wait {
    /// A queue holds a task, or the pool ended: the worker turns again, with no wait.
    No,
    /// The worker waits for a signal.
    Signal,
    /// The worker is the watcher: it calls [`Pool::look`] at each `WATCH` with no other work, and
    /// [`Pool::watched`] at the end of its park.
    Watch,
}

/// The result of a look of the watcher ([`Pool::look`]).
#[cfg(all(
    any(target_os = "linux", target_os = "macos"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub(crate) enum Look {
    /// The watcher took a task that waited, into its queue: its park ends.
    Took,
    /// The watcher waits for a signal or for the next `WATCH`.
    Watch,
    /// No worker came back from its park for `IDLE_WATCHES` intervals: the watcher waits for a
    /// signal, which the next worker that runs sends.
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
    /// The tasks that a worker dropped because the close cancelled them.
    cancelled: AtomicU32,
    slots: u32,
    budget: Budget,
    poll_budget: u32,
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
                runs: AtomicU32::new(0),
                runs_seen: AtomicU32::new(0),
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
            parked: AtomicU32::new(0),
            searching: AtomicU32::new(0),
            spread: AtomicU32::new(0),
            watch: AtomicU32::new(NO_WATCHER),
            idle_watches: AtomicU32::new(0),
            _charge: shared_charge,
        })
        .map_err(refused)?;
        Ok(Self {
            shared,
            cells: cells::Cells::new(slots).map_err(refused)?,
            free: AtomicU64::new(0),
            admission: AtomicU64::new(0),
            cancelled: AtomicU32::new(0),
            slots,
            budget: budget.clone(),
            poll_budget,
            _charge: charge,
        })
    }

    /// The workers of the pool.
    pub(crate) fn lanes(&self) -> u32 {
        self.shared.count
    }

    /// Gives worker `lane` the shared part of its owner, whose root future runs its turns. Call it
    /// on the thread of the worker, before its first turn.
    #[cfg(all(
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) fn attach(&self, lane: u32, owner: Arc<Home>) {
        self.shared.lanes[lane as usize].owner.set(owner);
    }

    /// Detaches worker `lane` from its owner at its end: a later wake signals nothing.
    #[cfg(all(
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn detach(&self, lane: u32) {
        self.shared.lanes[lane as usize].owner.detach();
    }

    /// Reserves what a task of `F` needs before it takes its future: the charge, a slot, and the
    /// memory of its cell and its identity, with the channel of its outcome. A refusal keeps no
    /// charge and no reservation.
    fn reserve<F: Future>(&self) -> Result<Reserved<F>, Reason> {
        let mut charge = self.budget.reserve(task_size::<F>()).map_err(Reason::Budget)?;
        let outcome = charge
            .split(oneshot::size::<Outcome<F::Output>>() as u64)
            .map_err(Reason::Budget)?;
        self.admit()?;
        oneshot::with_charge(outcome)
            .and_then(|ends| {
                Ok((
                    ends,
                    charge,
                    Box::try_new_uninit()?,
                    alloc::sync::Arc::try_new_uninit()?,
                ))
            })
            .map_err(|_| {
                self.release();
                Reason::Allocation
            })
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
        let claimed = lane
            .filter(|_| place == Place::Spread)
            .and_then(|_| pool.shared.claim_parked(GIVEN));
        let target = claimed.or(lane).unwrap_or_else(|| {
            // Ordering: `Relaxed`: the counter only spreads the spawns.
            pool.shared.spread.fetch_add(1, Ordering::Relaxed) % pool.lanes()
        });
        // Ordering: `Relaxed`: the start below publishes it with the task.
        pool.shared.location[slot as usize].store(target, Ordering::Relaxed);
        slot::start_live(word);
        // Ordering: `AcqRel`: a close whose read-modify-write comes after this one reads the
        // start above, and cancels the task. Else this read finds the closed bit.
        if pool.admission.fetch_or(0, Ordering::AcqRel) & CLOSED != 0 {
            let _requested = slot::cancel_live(word);
        }
        match (claimed, lane) {
            (Some(claimed), _) => {
                pool.shared.push_list(claimed, slot, false);
                // At once: this thread can hold its worker in a long poll before its next drive,
                // and the watcher looks at no list.
                let _ = pool.shared.lanes[claimed as usize]
                    .owner
                    .with(|home| home.wake_root_now());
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
        self.admission.fetch_or(CLOSED, Ordering::AcqRel);
        for slot in 0..self.slots {
            if slot::cancel_live(&self.shared.words[slot as usize]) == Some(true) {
                self.shared.schedule(slot);
            }
        }
        // Each worker looks again, also one that parked while the tasks of a worker that failed
        // wait for a thief.
        self.shared.wake_all();
    }

    /// Worker `lane` of the pool ended with an error: each other worker wakes and looks at the
    /// queues again, so the tasks of that worker go to a thief, also a task of a spread spawn.
    #[cfg(all(
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn worker_failed(&self, lane: u32) {
        // Ordering: `Relaxed`: the wake of each root future orders the end of the mark before the
        // next look of each worker. The end of the park of the worker took its count.
        let _ended = self.shared.lanes[lane as usize].parked.compare_exchange(
            GIVEN,
            AWAKE,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
        self.shared.wake_all();
    }

    /// The tasks that a worker dropped because the close cancelled them. A task in its last poll at
    /// the close completes, and it does not count. The count is final when each worker ended.
    #[cfg(all(
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn cancelled(&self) -> u32 {
        // Ordering: `Relaxed`: the join of each worker orders its counts before this read.
        self.cancelled.load(Ordering::Relaxed)
    }

    /// Whether the pool closed and no task remains.
    fn ended(&self) -> bool {
        // Ordering: `Acquire` reads the release of the end of the last task.
        self.admission.load(Ordering::Acquire) == CLOSED
    }

    /// Worker `lane` counts itself parked, at the park of its home, and then looks one last time at
    /// each queue. Gives `Wait::No`, with the worker not parked, when a queue holds a task or the
    /// pool ended: the worker then turns again and does not wait. The first worker that parks while
    /// no other one watches becomes the watcher.
    #[cfg(all(
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn park(&self, lane: u32) -> Wait {
        let shared = &*self.shared;
        // Ordering: `Relaxed`: the counts are hints, and the fence orders them before the look.
        shared.lanes[lane as usize].parked.store(PARKED, Ordering::Relaxed);
        shared.parked.fetch_add(1, Ordering::Relaxed);
        // Ordering: see `balance`.
        atomic::fence(Ordering::SeqCst);
        if shared.has_work(lane) || self.ended() {
            self.unpark(lane);
            return Wait::No;
        }
        // Ordering: `Relaxed`: one worker takes the role. A word with no watcher has no mark.
        if shared
            .watch
            .compare_exchange(NO_WATCHER, lane, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return Wait::Signal;
        }
        self.record(lane);
        Wait::Watch
    }

    /// Records the head and the tail of the queue of each other worker, and the returns of each
    /// worker from its park, for the next look of the watcher `lane`.
    #[cfg(all(
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    fn record(&self, lane: u32) {
        for (index, other) in (0..).zip(self.shared.lanes.iter()) {
            if index != lane {
                // Ordering: `Relaxed`: only the watcher reads them again.
                other.seen.store(other.queue.ends(), Ordering::Relaxed);
                other
                    .runs_seen
                    .store(other.runs.load(Ordering::Relaxed), Ordering::Relaxed);
            }
        }
    }

    /// A look of the watcher `lane` at a deadline of its park with no other work. It takes the
    /// older half of each queue whose head stayed since the last look while it held a task: that
    /// task waited for the whole interval at a busy worker. A task that came after the last look
    /// stays with its worker, which can run it next. After `IDLE_WATCHES` intervals in a row in which
    /// no worker came back from its park, with each one parked at the look, it marks the pool idle.
    #[cfg(all(
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn look(&self, lane: u32) -> Look {
        let shared = &*self.shared;
        let mut took = false;
        let mut ran = false;
        for (victim, other) in (0..).zip(shared.lanes.iter()) {
            // Ordering: `Relaxed`: the watcher wrote them, and a steal claims each entry again.
            ran |= victim != lane && other.runs.load(Ordering::Relaxed) != other.runs_seen.load(Ordering::Relaxed);
            let seen = other.seen.load(Ordering::Relaxed);
            let now = other.queue.ends();
            if victim != lane
                && deque::waited(seen, now)
                && let Some(slot) = self.steal_from(lane, victim)
            {
                shared.queue(lane, slot);
                took = true;
            }
        }
        if took {
            return Look::Took;
        }
        self.record(lane);
        // Ordering: `Relaxed`: the count is a hint, and the fence below orders the mark. The
        // watcher counts itself parked.
        if ran || shared.parked.load(Ordering::Relaxed) < shared.count {
            shared.idle_watches.store(0, Ordering::Relaxed);
            return Look::Watch;
        }
        let watches = shared.idle_watches.load(Ordering::Relaxed).saturating_add(1);
        shared.idle_watches.store(watches, Ordering::Relaxed);
        if watches < IDLE_WATCHES {
            return Look::Watch;
        }
        // Ordering: `Relaxed`: the watcher holds the word, and the fence below orders the mark.
        shared.watch.fetch_or(IDLE, Ordering::Relaxed);
        // Ordering: see `unpark`.
        atomic::fence(Ordering::SeqCst);
        if shared.parked.load(Ordering::Relaxed) < shared.count {
            // A worker runs, and it may not have seen the mark.
            shared.idle_watches.store(0, Ordering::Relaxed);
            shared.end_idle(lane);
            return Look::Watch;
        }
        Look::Idle
    }

    /// The park of worker `lane` ended, or did not start. A balance wake that selected the worker
    /// took its mark already. A worker that runs after the pool was idle wakes the watcher, which
    /// then waits with its deadline again.
    #[cfg(all(
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn unpark(&self, lane: u32) {
        let shared = &*self.shared;
        let mine = &shared.lanes[lane as usize];
        // Ordering: `Relaxed`: the counts are hints. A claim took the count of a worker that it
        // marked, and the next turn ends the mark of a spread spawn.
        if mine
            .parked
            .compare_exchange(PARKED, AWAKE, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            shared.parked.fetch_sub(1, Ordering::Relaxed);
        }
        // Ordering: `Relaxed`: only this worker writes it, and the watcher reads it as a hint.
        mine.runs
            .store(mine.runs.load(Ordering::Relaxed).wrapping_add(1), Ordering::Relaxed);
        // Ordering: this `SeqCst` fence after the count, and the one of `look` after the mark of an
        // idle pool, order the two: the watcher sees this worker run, or this worker sees the mark.
        atomic::fence(Ordering::SeqCst);
        shared.end_idle(lane);
    }

    /// The park of the watcher `lane` ended, after its `unpark`: it gives up the role, so the next
    /// worker that parks takes it.
    #[cfg(all(
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn watched(&self, lane: u32) {
        // Ordering: `Relaxed`: only the watcher gives the role up, and its `unpark` ended the mark.
        let watch = self.shared.watch.swap(NO_WATCHER, Ordering::Relaxed);
        assert_eq!(watch, lane, "only the watcher ends a watch");
    }

    /// One turn of worker `lane` on this thread: it polls at most `TURN_TASKS` tasks of its queue,
    /// of its list, or of a steal. `start` is a random value for the order of the steal.
    pub(crate) fn turn(&self, lane: u32, start: u32) -> Turn {
        LANE.with(|cell| cell.set((Arc::as_ptr(&self.shared), lane)));
        TURNING.with(|cell| cell.set(true));
        let turn = self.run_turn(lane, start);
        TURNING.with(|cell| cell.set(false));
        turn
    }

    fn run_turn(&self, lane: u32, start: u32) -> Turn {
        for polled in 0..TURN_TASKS {
            let Some(slot) = self.next(lane, start, polled) else {
                return if self.ended() { Turn::Ended } else { Turn::Idle };
            };
            self.run(lane, slot);
            // A parked worker that this turn woke steals only after the flush of the wake.
            if WOKE.with(|woke| woke.replace(false)) {
                return Turn::Busy;
            }
        }
        Turn::Busy
    }

    /// The scheduling choice of worker `lane`: the task that it polls next, after the `polled`
    /// tasks of this turn. The first choice of a turn is the oldest entry of its own list, so a
    /// queue that never empties does not starve the list: a spawn or a wake from another thread, or
    /// a cancel. Then come its queue, its list, and a steal.
    fn next(&self, lane: u32, start: u32, polled: u32) -> Option<u32> {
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
            .or_else(|| self.search(lane, start))
    }

    /// Steals a task for `lane`, if fewer than half of the workers search.
    fn search(&self, lane: u32, start: u32) -> Option<u32> {
        let shared = &*self.shared;
        let lanes = self.lanes();
        // Ordering: `Relaxed`: the count is a hint.
        if lanes < 2 || 2 * shared.searching.load(Ordering::Relaxed) >= lanes {
            return None;
        }
        shared.searching.fetch_add(1, Ordering::Relaxed);
        let found = self.steal(lane, start);
        // The last worker that searches and found work wakes another one, so work spreads.
        if shared.searching.fetch_sub(1, Ordering::Relaxed) == 1 && found.is_some() {
            shared.balance();
        }
        found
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
        if let Some(slot) = target.queue.steal_into(&shared.lanes[lane as usize].queue) {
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
            return self.finish(slot, movable, outcome);
        }
        let polled = catch_unwind(AssertUnwindSafe(|| {
            crate::coop::with_budget(self.poll_budget, || movable.as_mut().poll())
        }));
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
            Ok(Poll::Ready(outcome)) => self.finish(slot, movable, outcome),
            Err(payload) => {
                let outcome = movable.as_mut().end(End::Panicked(payload));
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
    any(target_os = "linux", target_os = "macos"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub(crate) fn serve<'a>(
    pool: &'a Pool,
    lane: u32,
    mut start: impl FnMut() -> u32 + 'a,
) -> impl Future<Output = ()> + 'a {
    core::future::poll_fn(move |cx| match pool.turn(lane, start()) {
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
    any(target_os = "linux", target_os = "macos"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod tests;
