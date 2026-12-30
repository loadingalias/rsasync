//! The movable pool: tasks that each worker of the pool can poll, and that an idle worker steals.
//!
//! # Slots and the slot word
//!
//! The pool has one table of task slots for all its workers (`table`), which also holds the admission and the
//! close. The word of a slot (`slot`) has one read-modify-write for each change, the generation
//! check of each wake, and at most one queue entry for each slot. The worker that takes the entry
//! starts the poll, so only one worker polls a task, and a cancel drops the future at a poll
//! boundary. The location of a slot is the worker that polls its task, or polled it last. The poll
//! start records it.
//!
//! # Queues
//!
//! Each worker, a lane, has a run queue (`deque`) that only it pushes and pops, and a remote-ready
//! list, which each thread can push: a stack of slots, linked by one `next` for each slot, as the
//! list of the local owner. A wake on a worker of the pool pushes to the queue of that worker. A
//! wake on another thread pushes to the list of the location of the task, and then it reads the park word of
//! that worker (`Shared::push_outside`). Only a parked worker gets a native signal: a worker marks its park and
//! then reads its list, so one of the two sees the other, and no wake is lost. A
//! full queue gives its overflow to the list of its own worker, so no queue grows past its slots.
//!
//! At each poll, a worker moves its list behind its queue (`Pool::next`). So it polls the tasks in the
//! order in which they became ready, and tasks that are always ready hold back no task of another thread.
//!
//! # Steals
//!
//! A worker with no task searches. It steals from the workers of its cache domain first, and then
//! from the others, each time from a start of its generator. It takes the older half of a victim's
//! run queue or up to half a queue of its oldest remote-ready tasks. It polls the first task and
//! puts the others in its own queue in order. The victim keeps the rest available to other thieves.
//! One task alone in a queue stays with its worker, where its memory is, when that worker takes it in one to
//! three microseconds (`Shared::has_work`). The task-lifecycle model checks this steal (`Steal`). At most half of
//! the workers search at one time.
//!
//! # Parks and balance
//!
//! A worker that finds no task gives `Pending` from its root future. Its home then runs its local
//! tasks and its driver, and it parks when they have no work. At that park, and not before, the
//! worker marks its own park word, and it reads only its own queue and list (`Pool::park`). So
//! a worker that runs a local task is not parked. A worker that looks for work, before its park and after it,
//! has a mark of its own (`LOOKS`), and a spawn from another thread selects it first.
//!
//! These rules wake a parked worker for work that another one holds:
//!
//! - At each push in a turn, after each drive, and after a steal, a worker looks at the work that waits behind its
//!   next task, by its measures (`Shared::share`).
//! - Two tasks or more waited behind each measured poll of a worker for `BUSY`, so the worker does not keep up with
//!   its tasks, also when each of them is short (`Lane::is_busy`).
//! - A look at the readiness queue took as many events as it can, so more can wait there (`Pool::rise`).
//! - A worker stole a task while no worker reads that queue, so the next event waits for its poll (`Pool::search`).
//! - It offers a task that no worker polled yet, one time in each `OFFER` (`Shared::offer`): the mean time tells
//!   nothing of it.
//! - A push from another thread finds its worker in a long run (`Shared::push_outside`).
//! - A worker that another thread woke wakes a second one, one time for each look of the monitor (`Shared::relieve`).
//!
//! A worker that searches, or that such a wake has on its way, holds back the next one. The woken
//! worker waits in its home, so it takes the work at once. That wake only balances the work, and it
//! can miss a worker that parks at the same time: the no-loss rule above and the monitor do not need
//! it.
//!
//! A spawn on a worker puts its task in the queue of that worker, which polls it next.
//! A spread spawn (`Place::Spread`) takes the mark of a parked worker, as a balance wake
//! selects it, puts its task in the list of that worker, and wakes it at once. Until the next turn
//! of that worker takes its list, no other worker steals from that list or counts it as work in a
//! search (`GIVEN`): the worker of the spawn is idle when its task ends its poll, and it would take
//! the task back before the woken worker runs. So the first poll, and the first operations of the
//! task, run at the driver of that worker.
//!
//! # Measures
//!
//! A worker measures one poll for each `SLICE` of its polls (`Lane::samples`). A measure gives three things:
//!
//! - The poll budget of the task: the number of operations that fit in a `SLICE`. So a task that always has work holds
//!   its worker for a short time, also when each operation comes with a microsecond of work.
//! - The mean time of the polls, which shows the work that waits (`Lane::measure`).
//! - The work of the task between two operations ([`coop`](crate::coop)).
//!
//! # Tasks that wait for each other
//!
//! When two tasks that wake each other run on two workers, each operation moves cache lines between two CPUs. So the
//! work that comes with one operation, of the task or of the task that woke it last, decides what the pool does (`Own`):
//!
//! - **Less than `PAYS`:** another worker takes the task only while the wakes of its worker stay on that worker
//!   (`Lane::talks`). So the two stay together, and other such pairs spread to the idle workers.
//! - **Up to `LONG`:** the change that a task waits for comes sooner than a park, a wake and a steal end. So the task
//!   stays ready and looks again at each poll, up to `coop::LOOKS` times. When these looks find nothing, it waits. From
//!   the second such round in a row on, it first makes some polls with no look, twice as many after each round.
//! - **More:** while few values are left, a receive takes one value in each poll, so the other receivers get the next
//!   ones. Without this rule, one receiver held four values of 10 µs while the others slept.
//!
//! A thief also takes a task that calls the system, or that has no measure yet. These tasks do not look. The measures tell
//! nothing of a task that waits for something else, such as a channel of another crate. There, the mean poll of its worker
//! decides.
//!
//! # The readiness queue
//!
//! On Linux, the workers share one queue with the readiness events of the movable sockets
//! (`driver::ReadyQueue`). Only the worker that holds the seat reads it (`Pool::sit`). A worker
//! with work asks for the seat at each drive and looks with no wait. A worker that parks waits in the
//! queue when it gets the seat, and else in its own driver. The holder leaves the seat before it wakes
//! the tasks of its events, so another worker can read the queue while those tasks run. Each worker
//! asks for the seat again before it waits, so a pool whose workers all wait has a reader. A worker with
//! no task reads the queue before it steals, but not after a wake for a task (`Shared::reads_first`).
//!
//! One look takes the events of about `LOOK_WORK`. The others stay in the queue, in order, for the next worker that
//! looks, and the reader wakes a parked one for them (`Pool::rise`). While each worker that runs holds its thread in a
//! long poll or turn, the monitor wakes one, which reads the queue.
//!
//! # The monitor
//!
//! A worker that holds its thread in a long poll wakes nobody, and a parked worker takes a task only
//! after a wake. So a pool of two or more workers has one more thread, the monitor
//! ([`Pool::monitor`]). While a worker runs, it looks at the head of each queue at each `INTERVAL`:
//! a queue whose head stayed since the last look while it held a task made that task wait a whole
//! interval, and the monitor wakes a parked worker at once, which steals it. A task that came after
//! the last look stays with its worker, which can run it next. So a ready task waits at most two
//! intervals for a busy worker while a worker is parked. When no worker came back from
//! its park for `IDLE_LOOKS` intervals, the monitor marks the pool idle and waits with no deadline,
//! and the first worker that comes back ends the mark and wakes it.
//!
//! # The harvest
//!
//! Only a worker turns its engine, which is its driver and its timers. So a completion of its ring or
//! poller and a due timer wait while that worker holds its thread in a long poll or a long turn. The
//! monitor also counts the drives of each worker: the engine of a worker that ran for `STALE` with no
//! drive waited that long. A call that a poll makes to its driver takes no completion, so it does not
//! count. The monitor then gives the lane of the worker to the first worker that drives or parks, and
//! it wakes a parked worker for it. That worker turns the engine under its gate (`Pool::harvest`),
//! when the busy worker does not use it. While the worker does not drive, each look gives its engine
//! to a harvest again. Each completion and each timer of the turn wakes its movable task into the
//! queue of the harvester, and a local task of the busy worker through the remote word of its owner.
//!
//! # Admission and close
//!
//! The table refuses each spawn after the close, and it counts the spawns and the ends (`table`). The close cancels
//! each live slot. A spawn that finds the close after its start takes its task back, so the caller gets its
//! future. Each worker ends when the pool closed and each start has its end.

use alloc::boxed::Box;
use core::alloc::AllocError;
use core::cell::Cell;
use core::future::Future;
use core::mem::{DropGuard, MaybeUninit};
use core::ptr;
use core::task::{Poll, RawWakerVTable};
use core::time::Duration;

use super::cell;
use super::deque::{self, Deque};
use super::gate::Gate;
use super::late::{Late, Read};
use super::owner::{End, Engine, contain};
use super::slot::{self, Shared as Home};
use super::table::{self, END, Owner, Slot, SlotRef, Table, Taker};
use super::{DEFAULT_POLL_BUDGET, Error, JoinHandle, Reason, SpawnRefused, Target};
use crate::capacity::{Budget, Permit};
#[cfg(local_io)]
use crate::clock::NativeClock;
use crate::coop::{self, Pace, Terms, Work};
use crate::memory::{items, room, try_uninit};
use crate::sync::atomic::{self, AtomicBool, AtomicU8, AtomicU16, AtomicU32, AtomicU64, Ordering};
use crate::sync::{Arc, arc_size, park, park_for, pause, replaying, thread, thread_waker, try_arc, unpark};

/// A worker holds the links of a lane's oldest remote-ready tasks. Slot indices and `END` fit in `u32`.
const TAKING: u64 = u64::MAX;
/// The tasks that one turn of a worker polls at most, before its driver turns: one full run queue.
const TURN_TASKS: u32 = deque::CAPACITY;
/// The nanoseconds of polls for each measured poll: two reads of the clock take 0.5% of them. A task gets as many units of
/// poll budget as fit in this time.
const SLICE: u32 = 10_000;
/// The most polls for each measured poll. With more, a worker whose polls were short sees a change of its load late.
const SAMPLE_POLLS: u32 = 61;
/// The least poll budget of a task. With one unit, a task that receives, works and replies kept its reply until its next
/// poll.
const LEAST_BUDGET: u32 = 4;
/// The nanoseconds of work with one operation from which another worker helps. An operation takes about 250 more while a
/// second worker uses the same channel, and a wait with a wake from there about 1,000 more.
const PAYS: u16 = 500;
/// The same, from which a receive takes one value in each poll, and a task does not look. With 2.5 µs, some cells of 3 µs
/// took 1.4 times the time. With 5 µs, those of 5 µs took up to 1.15 times the time.
const LONG: u16 = 4_000;
/// The parts of a poll between two operations that one measure looks at. A task that receives a job, takes a permit, works
/// and sends the result has its work in one of three.
const PARTS: u8 = 3;
/// The poll budget above which an operation with its work takes less than `PAYS`, so its work needs no measure.
const SHORT: u32 = SLICE / PAYS as u32;
/// The rounds of looks in a row that found nothing, after which the rest of a task grows no more: 62 polls.
const FAILS_MAX: u8 = 6;
/// The work of a task that no worker polled yet.
const NEW: u16 = 0;
/// The work of a task that a worker polled one time.
const POLLED: u16 = 1;
/// The work of a task whose measured polls told nothing.
const UNTOLD: u16 = 2;
/// The work of a task that calls the system.
const SYSTEM: u16 = u16::MAX;
/// The oldest tasks of a queue whose work tells whether a steal helps.
const FIRST: u32 = 4;
/// The part of the foreign wakes of a worker from which its tasks talk with those of another one, in 1/65536: 1/8.
const TALKS: u32 = 1 << 13;
/// The nanoseconds in which two tasks or more wait behind each measured poll of a worker, after which it wakes a parked
/// one.
const BUSY: u64 = 50_000;
/// The nanoseconds of work behind the next task of a worker above which it wakes a parked one, while no other worker
/// runs (`Shared::share`). A lower value costs more CPU for each request, and a higher one raises p99.
const WAKE_WORK: u32 = 10_000;
/// The same while three or more workers run, and the nanoseconds of work that one look at the readiness queue takes, by
/// the mean time of a poll. With no such limit, one worker took 64 polls of 50 µs, and the last one waited for 3 ms.
const LOOK_WORK: u32 = 6 * WAKE_WORK;
/// The nanoseconds after which a worker can wake another one again for tasks that no worker polled yet
/// (`Shared::offer`). A wake costs a tenth of it, or less.
#[cfg(local_io)]
const OFFER: u64 = 50_000;
/// The interval of the looks of the monitor while a worker runs. A task that stays at the head of
/// the queue of a busy worker from one look to the next goes to a parked worker, so it waits at
/// most two of them.
#[cfg(local_io)]
const INTERVAL: Duration = Duration::from_millis(1);
/// The intervals in a row in which no worker came back from its park, after which the monitor
/// waits with no deadline until a worker runs again. Fewer let a light load that parks each worker
/// between its requests pay a wake of the monitor for each request.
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
/// The park word of a worker: it looks at its list again before it waits, and before it runs anything.
const LOOKS: u8 = 3;
/// The seat at the readiness queue before the first look, and always with no such queue.
const UNUSED: u32 = 0;
/// The seat at the readiness queue: no worker holds it.
const FREE: u32 = u32::MAX;

crate::sync::const_local! {
    /// The pool and the lane of this thread, if it is a worker of a pool. A wake reads only this
    /// value, which needs no destructor, so a wake from a new thread never allocates for it.
    static LANE: Cell<(*const Shared, u32)> = Cell::new((ptr::null(), 0));

    /// The work of the task that the worker of this thread polls (`Own`), in a turn of its pool. In a turn, a push to
    /// its queue needs no wake of its root future.
    static TURNING: Cell<Option<u16>> = Cell::new(None);

    /// The number of this thread among the threads that are no worker, and the worker that got its last task.
    static OUTSIDE: Cell<Option<(u32, u32)>> = Cell::new(None);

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
    home.inspect(|home| {
        let slot = &home.table[task.slot];
        home.request(slot, slot::WOKEN, |generation| generation == task.generation);
    })
    .is_some()
}

/// What a spawn reserves before it takes its future: its slot, the charge of the task, and its memory.
type Reserved<'a, F> = (&'a Slot<Shared>, Permit, Box<MaybeUninit<cell::Cell<F>>>);

/// A word that many threads change, on cache lines of its own, also on targets with lines of 128 bytes.
#[repr(align(128))]
struct Line<T>(T);

impl<T> core::ops::Deref for Line<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

/// One worker of the pool. The words that only the worker or the monitor writes come first.
#[repr(C, align(128))]
struct Lane {
    queue: Deque,
    /// The oldest slot of the reversed list, `END`, or `TAKING`.
    oldest: AtomicU64,
    /// The drives of the worker, and its returns from its park. Only the worker writes it.
    runs: AtomicU32,
    /// The mean nanoseconds of a poll of the worker ([`Lane::measure`]). Before the first measure, it is `u32::MAX`, so the
    /// worker shares each task that waits. Only the worker writes it, and the next five words.
    poll_time: AtomicU32,
    /// The polls since the last measured one, and the number of them at which the worker measures the next one.
    polls: AtomicU32,
    each: AtomicU32,
    /// The wakes in the turns of the worker since then: of tasks that another worker polled last, and of the others.
    foreign: AtomicU32,
    near: AtomicU32,
    /// The mean part of the foreign wakes, in 1/65536.
    talks: AtomicU32,
    /// The time of the last measured poll with less than two tasks behind it, or `u64::MAX` after the worker found no
    /// task.
    dry_at: AtomicU64,
    /// The next search of the worker steals with no look at the readiness queue: the last look found no event, or
    /// another thread woke the worker for a task. Only the worker writes it.
    steals: AtomicBool,
    /// The place in the queue after the newest task that no worker polled yet, or zero. Only the worker writes it.
    newest: AtomicU32,
    /// The worker can wake another one for such a task. Only the worker writes it.
    offers: AtomicBool,
    /// The monitor wants a harvest of the engine of the worker, which ran for `STALE` with no drive.
    wanted: AtomicBool,
    /// The cache domain of the worker: its first place in `Shared::order`, and its length.
    group: (u32, u32),
    /// The head and the tail of the queue at the last look of the monitor or of an idle worker.
    seen: AtomicU64,
    /// The ends of the list at the last look of the monitor. Only the monitor writes it.
    listed: AtomicU64,
    /// `runs` at the last look of the monitor. Only the monitor writes it.
    runs_seen: AtomicU32,
    /// The time of the monitor, in nanoseconds, at the last look that saw the worker drive or park.
    /// Only the monitor writes it.
    stale_since: AtomicU64,
    /// The newest push since the last reversal, or `END`.
    remote: Line<AtomicU32>,
    /// `AWAKE`, `LOOKS`, `PARKED`, or `GIVEN`.
    parked: Line<AtomicU8>,
    /// The shared part of the owner of the worker: a wake of its root future ends its park. The
    /// worker sets it before it runs, and detaches it at its end.
    owner: Late<Home>,
    /// The engine of the worker, which a parked worker harvests while the worker runs.
    gate: Gate<Engine>,
}

impl Lane {
    /// Changes the park word from `from` to `to`, on the thread of the worker.
    fn change(&self, from: u8, to: u8) {
        // Ordering: `Relaxed`: another thread changes the word only from `PARKED`, and `from` is another one.
        if self.parked.load(Ordering::Relaxed) == from {
            self.parked.store(to, Ordering::Relaxed);
        }
    }

    /// Whether a steal takes the one task of this worker: the worker did not take the head of its
    /// queue, which has the ends `ends`, since the last look. Else the newest task stays with its worker, where
    /// its memory is, and a task behind a long poll still moves. From two tasks, the older
    /// half holds the head, so a steal moves a stuck head with no look.
    fn stuck(&self, ends: u64) -> bool {
        // Ordering: `Relaxed`: a hint, and the steal reads the queue again.
        deque::waited(self.seen.load(Ordering::Relaxed), ends)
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

    /// Counts a poll of the worker, and tells whether to measure it.
    fn samples(&self) -> bool {
        // Ordering: `Relaxed`, as for each word of a measure: a hint, which only this worker writes.
        let polls = self.polls.load(Ordering::Relaxed) + 1;
        self.polls.store(polls, Ordering::Relaxed);
        polls >= self.each.load(Ordering::Relaxed)
    }

    /// Counts a wake in a turn of the worker. `foreign`: another worker polled the task last.
    fn woke(&self, foreign: bool) {
        let count = if foreign { &self.foreign } else { &self.near };
        // Ordering: `Relaxed`, as in `samples`.
        count.store(count.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
    }

    /// Adds a poll of `nanos` nanoseconds to the mean, with a weight of 1/8. The part of the foreign wakes rises fast and
    /// falls slowly, because the talk shows only while the tasks are apart.
    fn measure(&self, nanos: u32) {
        let [foreign, near] = [&self.foreign, &self.near].map(|count| {
            let counted = count.load(Ordering::Relaxed);
            count.store(0, Ordering::Relaxed);
            counted
        });
        if let Some(part) = foreign.saturating_mul(1 << 16).checked_div(foreign + near) {
            let talks = self.talks.load(Ordering::Relaxed);
            let talks = if part > talks {
                talks + (part - talks) / 4
            } else {
                talks - (talks - part) / 128
            };
            self.talks.store(talks, Ordering::Relaxed);
        }
        let old = self.poll_time.load(Ordering::Relaxed);
        let mean = if old == u32::MAX {
            nanos
        } else {
            old - old / 8 + nanos / 8
        };
        self.poll_time.store(mean, Ordering::Relaxed);
        self.polls.store(0, Ordering::Relaxed);
        // The number varies, so each task of a cycle has its turn.
        self.each
            .store((SLICE / mean).min(SAMPLE_POLLS) + nanos % 4, Ordering::Relaxed);
    }

    /// Marks the tasks that the queue has now: no worker polled some of them yet. The worker calls it.
    fn mark_new(&self) {
        // Ordering: `Relaxed`: a hint.
        self.newest.store(self.queue.tail(), Ordering::Relaxed);
    }

    /// Whether the queue has a task that no worker polled yet.
    fn has_new(&self) -> bool {
        // Ordering: `Relaxed`: a hint. Each poll looks at it, so a zero needs no look at the queue.
        let newest = self.newest.load(Ordering::Relaxed);
        newest != 0 && self.queue.has_before(newest)
    }

    /// Whether two tasks or more waited behind each measured poll for `BUSY`, up to this one, which ended at `now`.
    fn is_busy(&self, now: u64) -> bool {
        let dry_at = self.dry_at.load(Ordering::Relaxed);
        let waits = self.queue.len() > 1;
        let busy = waits && dry_at.saturating_add(BUSY) <= now;
        if busy || !waits || dry_at > now {
            self.dry_at.store(now, Ordering::Relaxed);
        }
        busy
    }

    /// The ends of the list: its newest push, and the oldest slot of its reversed part.
    fn list_ends(&self) -> u64 {
        // Ordering: `Relaxed`: a hint for the look of the monitor. `TAKING` reads as `END`.
        (u64::from(self.remote.load(Ordering::Relaxed)) << 32) | (self.oldest.load(Ordering::Relaxed) & u64::from(END))
    }
}

/// The part of the pool that a waker keeps: what a wake changes. The words that rarely change come first.
#[repr(C, align(128))]
pub(super) struct Shared {
    table: Table<Self>,
    lanes: Box<[Lane]>,
    /// The number of lanes.
    count: u32,
    /// The workers, in the order of their cache domains.
    order: Box<[u32]>,
    /// The thread of the monitor, which the start of the runtime sets before the first worker
    /// starts. The monitor marks the pool idle only while each worker is parked, so each worker
    /// that ends the mark finds the thread.
    monitor: Late<thread::Thread>,
    /// The charge of this part, which a waker can keep after the pool.
    _charge: Permit,
    /// The workers that search: a hint for balance.
    searching: Line<AtomicU32>,
    /// The next lane for a spawn or a wake of a parked worker from another thread.
    spread: AtomicU32,
    /// A balance claimed a worker that has not come back from its park yet: the claimed worker
    /// clears it in `unpark`, after the claim.
    waking: AtomicBool,
    /// The next worker that another thread wakes for a task can wake a second one ([`Shared::relieve`]). Each look of
    /// the monitor sets it.
    relief: AtomicBool,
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
    /// The last failed worker waits here for a spawn or wake that still owns a slot.
    cleanup: crate::wait::Waiter,
}

static WAKER: RawWakerVTable = table::wakers::<Shared>();

/// What the pool keeps for the task of a slot. The start of its poll orders each word, and other workers read them as
/// hints. With 32 bits for each measure, a slot would need a second cache line.
#[derive(Default)]
pub(super) struct Own {
    /// The worker that polls the task, or polled it last.
    lane: AtomicU32,
    /// The poll budget of the task: the units that fit in a `SLICE`, by its measured polls.
    units: AtomicU16,
    /// The nanoseconds of work of the task between two operations, or `NEW`, `POLLED`, `UNTOLD`, or `SYSTEM`. The upper half
    /// is the same of the task that woke this one last. So a thief reads both with one load.
    work: AtomicU32,
    /// The looks that the task has left. Above `coop::LOOKS`, each poll with no look takes one.
    looks: AtomicU8,
    /// The rounds of looks in a row that found nothing.
    fails: AtomicU8,
}

impl Own {
    /// Starts a task on worker `lane`.
    fn start(&self, lane: u32) {
        // Ordering: `Relaxed`, as each access of `Own`.
        self.lane.store(lane, Ordering::Relaxed);
        self.set_units(DEFAULT_POLL_BUDGET.get());
        self.set_work(NEW, NEW);
        self.looks.store(coop::LOOKS, Ordering::Relaxed);
        self.fails.store(0, Ordering::Relaxed);
    }

    fn set_units(&self, units: u32) {
        self.units
            .store(units.try_into().unwrap_or(u16::MAX), Ordering::Relaxed);
    }

    /// The work of the task, and of the one that woke it last.
    #[expect(clippy::cast_possible_truncation, reason = "each half of the word is one of them")]
    fn work(&self) -> (u16, u16) {
        let both = self.work.load(Ordering::Relaxed);
        (both as u16, (both >> 16) as u16)
    }

    fn set_work(&self, work: u16, peer: u16) {
        self.work
            .store(u32::from(peer) << 16 | u32::from(work), Ordering::Relaxed);
    }

    /// Whether another worker helps with the task: its work, or that of the task that woke it last, is worth the talk, or no
    /// measure tells it yet. When the measures tell nothing, the mean poll of its worker decides.
    fn pays(&self, poll_time: u32) -> bool {
        let (work, peer) = self.work();
        work < UNTOLD || work.max(peer) >= PAYS || work == UNTOLD && poll_time >= u32::from(PAYS)
    }

    /// What the leaves of the next poll know of the work.
    fn pace(&self, work: u16, peer: u16) -> Pace {
        let looks = self.looks.load(Ordering::Relaxed);
        match work.max(peer) {
            ..PAYS if work.min(peer) > UNTOLD => Pace::Brief,
            PAYS..LONG if looks <= coop::LOOKS => Pace::Looks {
                left: looks,
                found: false,
            },
            _ if (LONG..SYSTEM).contains(&work) => Pace::Long { full: false },
            _ => Pace::Unknown,
        }
    }

    /// Counts the looks of a poll that left `pace`.
    fn looked(&self, pace: Pace) {
        let looks = self.looks.load(Ordering::Relaxed);
        let left = match pace {
            Pace::Looks { left: 0, .. } => {
                let fails = (self.fails.load(Ordering::Relaxed) + 1).min(FAILS_MAX);
                self.fails.store(fails, Ordering::Relaxed);
                coop::LOOKS + (1 << fails) - 2
            }
            Pace::Looks { left, found } => {
                if found {
                    self.fails.store(0, Ordering::Relaxed);
                }
                left
            }
            _ if looks > coop::LOOKS => looks - 1,
            _ => looks,
        };
        if left != looks {
            self.looks.store(left, Ordering::Relaxed);
        }
    }

    /// Keeps the work that a poll measured, when the poll had one to measure. Before, it was `work`.
    fn worked(&self, work: u16, peer: u16, measure: Option<Work>) {
        let nanos = |took: Duration| took.as_nanos().try_into().unwrap_or(SYSTEM - 1).max(UNTOLD + 1);
        let took = match measure {
            Some(Work::Took(longest, ..PARTS)) => nanos(longest),
            // The task waits for something that is no leaf, and it can go on with a short part in its next poll.
            Some(Work::Since(start, longest, _)) => match nanos(longest.max(start.elapsed())) {
                ..PAYS if work < PAYS => UNTOLD,
                ..PAYS => work,
                long => long,
            },
            Some(Work::Unknown) => SYSTEM,
            _ if work < UNTOLD => work + 1,
            _ => work,
        };
        // The work changes in steps. So one part that the system stopped does not separate two tasks, and a task whose
        // polls differ keeps the work of the long ones.
        let known = UNTOLD + 1..SYSTEM;
        let told = if known.contains(&work) && known.contains(&took) {
            took.clamp(work / 2, work.saturating_mul(2).saturating_add(50))
        } else {
            took
        };
        if told != work {
            self.set_work(told, peer);
        }
    }
}

impl Owner for Shared {
    type Own = Own;

    const WAKER: &'static RawWakerVTable = &WAKER;

    fn table(&self) -> &Table<Self> {
        &self.table
    }

    fn wake(&self, slot: &Slot<Self>, tag: u64) {
        hook!(wake(crate::hook::TaskId {
            home: self.table.number,
            slot: slot.index,
            generation: slot::tagged(&slot.word, tag),
        }));
        if slot::wake_tagged(&slot.word, tag) {
            self.schedule(slot);
        }
    }

    fn cancel(&self, slot: &Slot<Self>, generation: u64) {
        if slot::cancel(&slot.word, generation) {
            self.schedule(slot);
        }
    }

    fn target(slot: SlotRef<Self>, generation: u64) -> Target {
        Target::Movable(slot, generation)
    }
}

impl Shared {
    fn lane_of_thread(&self) -> Option<u32> {
        let (pool, lane) = LANE.with(Cell::get);
        ptr::eq(pool, self).then_some(lane)
    }

    /// Pushes the one entry of the scheduled `slot`: to the queue of the worker of this thread, or
    /// else to the list of the location of the task.
    fn schedule(&self, slot: &Slot<Self>) {
        match self.lane_of_thread() {
            Some(lane) => {
                // With many tasks, their memory is in no cache. The tasks that this worker wakes together then
                // load together.
                #[expect(unsafe_code, reason = "the wake made this thread the holder of the slot")]
                // SAFETY: the change of the slot word took an idle task, so this thread is the one accessor
                // until the push.
                if let Some(task) = unsafe { slot.task() } {
                    task.prefetch();
                }
                if let Some(peer) = TURNING.with(Cell::get) {
                    self.lanes[lane as usize].woke(slot.own.lane.load(Ordering::Relaxed) != lane);
                    slot.own.set_work(slot.own.work().0, peer);
                }
                self.push_local(lane, slot.index);
            }
            // Ordering: `Relaxed`: each worker is a valid place; the location only keeps the
            // task near its last worker.
            None => self.push_outside(slot.own.lane.load(Ordering::Relaxed), slot.index),
        }
    }

    /// Pushes `slot` to the list of `lane` from a thread that is no worker of the pool. It wakes the worker only when
    /// the worker is parked: a worker that looks for work, or runs, finds the list before it waits. A worker that runs
    /// can hold its thread for a long time, so another one gets a wake for it.
    fn push_outside(&self, lane: u32, slot: u32) {
        self.push_list(lane, slot, false);
        let target = &self.lanes[lane as usize];
        // Ordering: `SeqCst`: this look at the park word comes after the push, and the look of the worker at its list
        // comes after its mark (`Pool::park`). So one of the two sees the other.
        atomic::fence(Ordering::SeqCst);
        let detached = match target.parked.load(Ordering::Relaxed) {
            LOOKS | GIVEN => false,
            // Ordering: `Release`, as a claim (`claim_parked`).
            PARKED => {
                (target.parked)
                    .compare_exchange(PARKED, LOOKS, Ordering::Release, Ordering::Relaxed)
                    .is_ok()
                    && target.owner.with(|home| home.wake_root()) == Read::Detached
            }
            _ if target.remote.load(Ordering::Relaxed) == END => false,
            _ => {
                self.balance();
                target.owner.with(|_| ()) == Read::Detached
            }
        };
        if detached {
            // A failed worker cannot take the list. Wake a thief or the last worker in cleanup.
            self.wake_all();
        }
    }

    /// The number of this thread, which is no worker of the pool, and the worker that got its last task.
    fn outside(&self) -> (u32, u32) {
        OUTSIDE.with(|outside| {
            outside.get().unwrap_or_else(|| {
                // Ordering: `Relaxed`: the counter only spreads the threads.
                let number = self.spread.fetch_add(1, Ordering::Relaxed);
                outside.set(Some((number, number)));
                (number, number)
            })
        })
    }

    /// The worker for a spawn from a thread that is no worker of the pool: from the last one that this thread chose,
    /// the first that looks for work, else the first of the pool that is parked, else the next one. The first workers
    /// thus get the work of a light load, and their CPUs sleep less deeply.
    fn select(&self) -> u32 {
        let (number, last) = self.outside();
        let mut lanes = (0..self.count).map(|index| last.wrapping_add(index) % self.count);
        // Ordering: `Relaxed`: the words are hints.
        let marked = |mark: u8| move |lane: &u32| self.lanes[*lane as usize].parked.load(Ordering::Relaxed) == mark;
        let lane = (lanes.find(marked(LOOKS)))
            .or_else(|| (0..self.count).find(marked(PARKED)))
            .unwrap_or_else(|| last.wrapping_add(1) % self.count);
        OUTSIDE.with(|outside| outside.set(Some((number, lane))));
        lane
    }

    /// Pushes `slot` to the queue of `lane`, the worker of this thread. In a turn, the worker then
    /// shares its queue. After a push outside a turn, such as from its driver or from a local task,
    /// the loop of its owner finds the queue ([`Pool::queued`]), and the worker shares it one time
    /// after its next drive.
    fn push_local(&self, lane: u32, slot: u32) {
        self.queue(lane, slot);
        if TURNING.with(Cell::get).is_some() {
            self.share(lane);
        }
    }

    /// Whether another worker helps with the tasks that wait in the queue of `lane`, which has the ends `ends`: the worker
    /// wakes few tasks of other workers, or one of its oldest tasks pays.
    fn pays(&self, lane: &Lane, ends: u64) -> bool {
        let mut first = lane.queue.first(ends, FIRST);
        // Ordering: `Relaxed`: hints.
        let time = lane.poll_time.load(Ordering::Relaxed);
        lane.talks.load(Ordering::Relaxed) < TALKS
            || lane.has_new()
            || first.any(|slot| self.table[slot].own.pays(time))
    }

    /// Wakes a parked worker when enough work waits in the queue of `lane`, the worker of this thread. The worker polls
    /// one of its tasks next, so that one does not count. The limit grows with the workers that run, up to three:
    /// each of those can end its own work and come for this one with no wake.
    fn share(&self, lane: u32) {
        let mine = &self.lanes[lane as usize];
        // Ordering: `Relaxed`: this worker wrote the time, and the park words are hints.
        let time = u64::from(mine.poll_time.load(Ordering::Relaxed));
        let ends = mine.queue.ends();
        let work = time * u64::from(deque::count(ends).saturating_sub(1));
        // The count reads a line of each worker, so a look with this worker alone comes first.
        if work <= u64::from(WAKE_WORK) {
            return;
        }
        let limit = match self.running().take(3).count() {
            0 | 1 => WAKE_WORK,
            2 => 3 * WAKE_WORK,
            _ => LOOK_WORK,
        };
        if work > u64::from(limit) && self.pays(mine, ends) {
            self.balance();
        }
    }

    /// Wakes a parked worker for a task that no worker polled yet, and that waits while `lane`, the worker of this
    /// thread, polls. The mean time of the polls tells nothing of such a task, and it can wait for a poll of a
    /// millisecond. A worker does this one time in each `OFFER`, so short tasks stay on few workers.
    fn offer(&self, lane: u32) {
        let mine = &self.lanes[lane as usize];
        // Ordering: `Relaxed`: only this worker uses it. A wake that is on its way already keeps the mark.
        if mine.offers.load(Ordering::Relaxed) && self.balance() {
            mine.offers.store(false, Ordering::Relaxed);
        }
    }

    /// Another thread woke the worker of this thread for a task. That task can hold its worker for a long time, and no
    /// other worker can be awake. So the worker wakes a second one, which starts the next task sooner than a worker
    /// whose CPU sleeps deeply. One wake for each look of the monitor bounds the cost.
    #[cfg(local_io)]
    fn relieve(&self) {
        // Ordering: `Relaxed`: a hint.
        if self.relief.load(Ordering::Relaxed) && self.relief.swap(false, Ordering::Relaxed) {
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
            self.table[slot].next.store(head, Ordering::Relaxed);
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

    /// Moves the oldest slots of the list of `lane` to the queue of `mine`, the worker of this thread, in their order:
    /// as many as it has room for, and at most half of a queue. A spawn on another thread comes through a list, so no
    /// worker polled some of these tasks yet.
    fn take_list(&self, lane: u32, mine: &Lane) {
        let lane = &self.lanes[lane as usize];
        // Ordering: these loads only skip an empty or claimed list. `TAKING` is not a slot: another
        // taker holds the links.
        let observed = lane.oldest.load(Ordering::Relaxed);
        let Ok(mut oldest) = u32::try_from(observed) else {
            return;
        };
        if oldest == END && lane.remote.load(Ordering::Relaxed) == END {
            return;
        }
        // The exchange claims the links from the value that this taker read. A taker that loses
        // writes nothing and skips this lane, so the release of the holder is the last write of the
        // word. A blind swap of `TAKING` is a write that loom can order after that release: it has
        // no rule for the atomicity of a read-modify-write, and the list then stays claimed.
        // Ordering: `Acquire` reads the release of the last taker.
        if (lane.oldest)
            .compare_exchange(observed, TAKING, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        if oldest == END {
            // Acquire reads the published links. Producers can push the next group during this reversal.
            let mut head = lane.remote.swap(END, Ordering::AcqRel);
            while head != END {
                let next = self.table[head].next.load(Ordering::Relaxed);
                self.table[head].next.store(oldest, Ordering::Relaxed);
                oldest = head;
                head = next;
            }
        }
        for _ in 0..deque::CAPACITY / 2 {
            if oldest == END {
                break;
            }
            // A thief of this queue can run the slot as soon as the push publishes it.
            let next = self.table[oldest].next.load(Ordering::Relaxed);
            if mine.queue.push(oldest).is_err() {
                break;
            }
            oldest = next;
        }
        // Release publishes the suffix before this worker polls a task. Each link is reversed only once.
        lane.oldest.store(u64::from(oldest), Ordering::Release);
        mine.mark_new();
    }

    /// Wakes one parked worker when no worker searches, after a push: work spreads. A worker that
    /// parks at the same time can miss it. The task then runs on the worker that pushed it, or the
    /// monitor moves it within its bound, so no park pays a fence and a look at each worker. Gives whether it
    /// woke one.
    fn balance(&self) -> bool {
        // Ordering: `Relaxed`: hints. One woken worker at a time, which searches when it runs:
        // else each push of one harvest wakes another worker before the first one runs.
        let wakes = !self.waking.load(Ordering::Relaxed)
            && self.searching.load(Ordering::Relaxed) == 0
            && self
                .lanes
                .iter()
                .any(|lane| lane.parked.load(Ordering::Relaxed) == PARKED)
            && !self.waking.swap(true, Ordering::Relaxed);
        let woke = wakes && self.claim_parked(LOOKS, 0).map(|lane| self.wake_lane(lane)).is_some();
        if wakes && !woke {
            self.waking.store(false, Ordering::Relaxed);
        }
        woke
    }

    /// Gives the engine of `lane` to a harvest of the next worker that drives or parks.
    fn want(&self, lane: &Lane) {
        // Ordering: `Release`: the harvester takes the flag with `Acquire`.
        if !lane.wanted.swap(true, Ordering::Release) {
            self.wanted.fetch_add(1, Ordering::Release);
        }
    }

    /// Wakes one parked worker, as `claim_parked` selects it.
    fn unpark_one(&self) {
        if let Some(lane) = self.claim_parked(LOOKS, 0) {
            self.wake_lane(lane);
        }
    }

    /// Ends the park of the worker of `lane`, which a claim marked.
    fn wake_lane(&self, lane: u32) {
        let _ = self.lanes[lane as usize].owner.with(|home| home.wake_root());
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

    /// The workers that are not parked. The words are hints.
    fn running(&self) -> impl Iterator<Item = &Lane> {
        // Ordering: `Relaxed`: hints.
        (self.lanes.iter()).filter(|lane| lane.parked.load(Ordering::Relaxed) != PARKED)
    }

    /// Whether at most one worker runs for each `WAKE_WORK` of the mean poll of `lane`, the worker of this thread. With
    /// more of them, one ends its poll and comes for the work that waits before a parked one is awake.
    fn few_run(&self, lane: u32) -> bool {
        // Ordering: `Relaxed`: this worker wrote the time.
        let most = self.lanes[lane as usize].poll_time.load(Ordering::Relaxed) / WAKE_WORK;
        self.running().nth(most as usize).is_none()
    }

    /// Whether worker `lane`, which has no task, reads the readiness queue before it steals. A
    /// thief shares one batch of events with its victim while the next events wait, so the pool
    /// took fewer events than came. After a look with no event, after a wake for a task, and for a task that the
    /// monitor found, the worker steals: with a newer event first, that task would wait for one more poll.
    fn reads_first(&self, lane: u32) -> bool {
        // Ordering: `Relaxed`: hints.
        self.unread()
            && !self.lanes[lane as usize].steals.swap(false, Ordering::Relaxed)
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
    /// search, before the worker counts itself as searching. The list of a worker
    /// that a spread spawn woke is its own. A queue counts only for what a steal takes
    /// ([`Lane::stuck`]).
    fn has_work(&self, lane: u32) -> bool {
        let others = || (0..).zip(self.lanes.iter()).filter(|(index, _)| *index != lane);
        let mut one = false;
        // Ordering: `Relaxed`: hints, and the steal reads each word again.
        let found = others().any(|(_, other)| {
            let ends = other.queue.ends();
            let waits = deque::count(ends);
            let pays = waits > 0 && self.pays(other, ends);
            one |= waits == 1 && pays;
            (waits > 1 && pays)
                || (waits > 0 && other.stuck(ends))
                || (other.parked.load(Ordering::Relaxed) != GIVEN
                    && (other.remote.load(Ordering::Relaxed) != END
                        || other.oldest.load(Ordering::Relaxed) != u64::from(END)))
        });
        if found || !one {
            return found;
        }
        // One task that stays in its queue for one to three microseconds waits for a poll that is longer than a steal.
        for (_, other) in others() {
            other.seen.store(other.queue.ends(), Ordering::Relaxed);
        }
        pause(2);
        others().any(|(_, other)| other.stuck(other.queue.ends()))
    }

    /// Ends the mark of an idle pool, and wakes the monitor: a worker runs, so the monitor looks at
    /// each interval again.
    #[cfg(local_io)]
    fn end_idle(&self) {
        // Ordering: `Relaxed`: the change of the park word before this look orders it, and one
        // read-modify-write takes the mark, so one worker wakes the monitor for it.
        if self.idle.load(Ordering::Relaxed) && self.idle.swap(false, Ordering::Relaxed) {
            let _ = self.monitor.with(|monitor| unpark(monitor));
        }
    }
}

/// How the monitor waits after a look ([`Pool::look`]).
#[cfg(local_io)]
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
    failed: AtomicU32,
    /// The tasks that a worker dropped because the close cancelled them.
    cancelled: AtomicU32,
    budget: Budget,
    /// The readiness queue of the movable sockets, and the workers that no longer read it.
    #[cfg(all(movable_io, linux_kernel))]
    ready: Option<(Arc<crate::driver::ReadyQueue>, AtomicU32)>,
    _charge: Permit,
}

/// Where a worker of the pool puts a task that it spawns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Place {
    /// In its own queue, where an idle worker can take the task first.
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

impl Pool {
    /// A pool with `slots` task slots and one lane for each entry of `domains`, the cache domain of
    /// each worker. It charges its tables to `budget`, and each task at its spawn.
    pub(crate) fn new(budget: &Budget, slots: u32, domains: &[Option<u32>]) -> Result<Self, Error> {
        // Before the threads of the runtime start, and before any harvest: the first heavy barrier
        // of a harvest would wait for the registration of the process, which in a process of one
        // thread costs no grace period of the kernel.
        super::gate::prepare();
        let lanes = u32::try_from(domains.len()).map_err(|_| Error::Allocation)?;
        assert!(lanes > 0 && slots > 0, "a pool has a worker and a slot");
        let shared_size = Table::<Shared>::size(slots, lanes)
            .saturating_add(
                ((size_of::<Lane>() + deque::SIZE + size_of::<u32>()) as u64).saturating_mul(u64::from(lanes)),
            )
            .saturating_add(arc_size::<Shared>() as u64);
        let mut charge = budget
            .reserve(shared_size.saturating_add(size_of::<Self>() as u64))
            .map_err(Error::Budget)?;
        let shared_charge = charge
            .split(shared_size)
            .expect("the charge of the pool holds its shared part");
        let refused = |_: AllocError| Error::Allocation;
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
                remote: Line(AtomicU32::new(END)),
                oldest: AtomicU64::new(u64::from(END)),
                owner: Late::new(None),
                parked: Line(AtomicU8::new(AWAKE)),
                seen: AtomicU64::new(0),
                listed: AtomicU64::new(u64::MAX),
                runs: AtomicU32::new(0),
                runs_seen: AtomicU32::new(0),
                poll_time: AtomicU32::new(u32::MAX),
                polls: AtomicU32::new(0),
                each: AtomicU32::new(0),
                foreign: AtomicU32::new(0),
                near: AtomicU32::new(0),
                talks: AtomicU32::new(0),
                dry_at: AtomicU64::new(u64::MAX),
                steals: AtomicBool::new(false),
                newest: AtomicU32::new(0),
                offers: AtomicBool::new(true),
                gate: Gate::new(),
                stale_since: AtomicU64::new(0),
                wanted: AtomicBool::new(false),
                group: group(lane),
            });
        }
        let shared = try_arc(Shared {
            table: Table::new(slots, lanes).map_err(refused)?,
            lanes: built.into_boxed_slice(),
            count: lanes,
            order,
            searching: Line(AtomicU32::new(0)),
            spread: AtomicU32::new(0),
            waking: AtomicBool::new(false),
            relief: AtomicBool::new(true),
            idle: AtomicBool::new(false),
            wanted: AtomicU32::new(0),
            overdue: AtomicBool::new(false),
            seat: AtomicU32::new(UNUSED),
            monitor: Late::new(None),
            cleanup: crate::wait::Waiter::new(),
            _charge: shared_charge,
        })
        .map_err(refused)?;
        Ok(Self {
            shared,
            failed: AtomicU32::new(0),
            cancelled: AtomicU32::new(0),
            budget: budget.clone(),
            #[cfg(all(movable_io, linux_kernel))]
            ready: None,
            _charge: charge,
        })
    }

    /// Gives the pool the readiness queue of its movable sockets, before its workers start.
    #[cfg(all(movable_io, linux_kernel))]
    pub(crate) fn with_ready(mut self, queue: crate::driver::ReadyQueue) -> Result<Self, AllocError> {
        self.ready = Some((try_arc(queue)?, AtomicU32::new(0)));
        Ok(self)
    }

    /// The readiness queue of the pool.
    #[cfg(all(movable_io, linux_kernel))]
    pub(super) fn ready(&self) -> Option<&Arc<crate::driver::ReadyQueue>> {
        self.ready.as_ref().map(|(queue, _)| queue)
    }

    /// Worker `lane` takes the seat at the readiness queue. Gives the limit of its look: the events of `LOOK_WORK`, at
    /// most `most`. While another worker is parked, it is two or more, so one event alone wakes nobody. While each
    /// other one runs, the pool is busy: one event can be a full look, and [`Pool::rise`] then wakes a worker that
    /// parked in the meantime. Gives `None` when another worker holds the seat. A worker that leaves the seat runs, and
    /// it asks for the seat again before it waits in its own ring. So when each worker waits, one of them holds the
    /// seat.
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
        // Ordering: `Relaxed`: this worker wrote the time, and the park words are hints.
        let time = self.shared.lanes[lane as usize].poll_time.load(Ordering::Relaxed);
        let mut others = (0..).zip(self.shared.lanes.iter()).filter(|(index, _)| *index != lane);
        let least = 1 + u32::from(others.any(|(_, other)| other.parked.load(Ordering::Relaxed) == PARKED));
        // The nearest count: one poll of 50 µs is a whole look, and with two, the second event waits for the first one.
        Some(((LOOK_WORK + time / 2) / time.max(1)).max(least).min(most))
    }

    /// Worker `lane`, the holder of the seat, leaves it after a look that took `count` events, with the limit of
    /// [`Pool::sit`]. After a full look, more events can wait, so it wakes a parked worker for them.
    #[cfg(any(all(movable_io, linux_kernel), all(test, loom)))]
    pub(crate) fn rise(&self, lane: u32, count: u32, limit: u32) {
        let shared = &*self.shared;
        // Ordering: `Relaxed`: only this worker reads it.
        shared.lanes[lane as usize].steals.store(count == 0, Ordering::Relaxed);
        if count == limit {
            shared.balance();
        }
        // Ordering: `Release` gives what this worker wrote to the next holder.
        shared.seat.store(FREE, Ordering::Release);
    }

    /// Worker `lane`, on this thread, ends a drive or a park, which can have given it tasks: it
    /// counts that for the monitor, and it shares its queue.
    #[cfg(local_io)]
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
    #[cfg(local_io)]
    pub(super) fn attach(&self, lane: u32, owner: Arc<Home>) {
        self.shared.lanes[lane as usize].owner.set(owner);
    }

    /// The gate of the engine of worker `lane`, which its owner enters for each use of its engine.
    #[inline(always)]
    pub(super) fn gate(&self, lane: u32) -> &Gate<Engine> {
        &self.shared.lanes[lane as usize].gate
    }

    /// Worker `lane` harvests each engine that the monitor wants harvested, which no other worker
    /// took: it turns that engine under its gate. A completion of a local task of the busy
    /// worker wakes that task through the remote word of its owner. The caller holds the borrow of
    /// its own engine, so a call of `with_driver` in the harvest refuses, as in a turn of the busy
    /// worker.
    #[inline(always)]
    pub(crate) fn harvest(&self, lane: u32) {
        // Ordering: `Relaxed`: most drives and parks find no wanted engine, and skip the look.
        if self.shared.wanted.load(Ordering::Relaxed) != 0 {
            self.harvest_wanted(lane);
        }
    }

    /// The work of [`Pool::harvest`] for one wanted engine or more.
    #[cold]
    fn harvest_wanted(&self, lane: u32) {
        let shared = &*self.shared;
        for (index, busy) in (0..).zip(shared.lanes.iter()) {
            // Ordering: `Acquire` reads the store of the monitor.
            if !busy.wanted.load(Ordering::Relaxed) || !busy.wanted.swap(false, Ordering::Acquire) {
                continue;
            }
            shared.wanted.fetch_sub(1, Ordering::Relaxed);
            // The busy worker that came here uses its own engine again.
            if index == lane {
                continue;
            }
            let Read::Value(home) = busy.owner.with(Arc::clone) else {
                continue;
            };
            HARVESTED.with(|cell| cell.set(Arc::as_ptr(&home)));
            // Before the drop of `home`, also when the turn panics.
            let _clear = core::mem::DropGuard::new((), |()| HARVESTED.with(|cell| cell.set(ptr::null())));
            // The next worker that drives or parks takes the rest.
            if busy.gate.harvest(Engine::turn) == Some(true) {
                shared.want(busy);
            }
        }
    }

    /// Gives the pool the thread of its monitor, which runs [`Pool::monitor`]. Call it before the
    /// first worker starts.
    pub(crate) fn attach_monitor(&self, monitor: Arc<thread::Thread>) {
        self.shared.monitor.set(monitor);
    }

    /// Check admission before charging storage. A closed pool always returns `Closed`,
    /// even when other work holds the entire budget.
    fn reserve<F: Future>(&self, thread: Taker) -> Result<Reserved<'_, F>, Reason> {
        let table = &self.shared.table;
        if table.is_closed() {
            return Err(Reason::Closed);
        }
        let slot = DropGuard::new(table.take(&self.shared, thread)?, |slot| table.give(slot, thread));
        let charge = (self.budget)
            .reserve(size_of::<cell::Cell<F>>() as u64)
            .map_err(Reason::Budget)?;
        let memory = try_uninit().map_err(|_| Reason::Allocation)?;
        Ok((DropGuard::dismiss(slot), charge, memory))
    }

    /// Spawns `future` in `pool`, from any thread: on the worker of this thread if it is one, else
    /// on the one that `Shared::select` gives. On a worker, `Place::Spread` gives the task to a parked
    /// worker when one is parked. The future moves one time on each path: a debug build keeps each use
    /// of it by value as one more copy in the frame.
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
        let reserved = pool.ok_or(Reason::NoPool).and_then(|pool| {
            let lane = pool.shared.lane_of_thread();
            let thread = lane.map_or_else(|| Taker::Other(pool.shared.outside().0), Taker::Polls);
            Ok((pool, lane, thread, pool.reserve::<F>(thread)?))
        });
        let (pool, lane, thread, (slot, charge, memory)) = match reserved {
            Ok(reserved) => reserved,
            Err(reason) => return SpawnRefused::err(reason, future),
        };
        let generation = slot::generation(&slot.word);
        let (task, join) = cell::Cell::write(memory, future, slot, generation, charge);
        #[expect(unsafe_code, reason = "the spawn holds the free slot that it took")]
        // SAFETY: the slot was free, and this spawn took it, so it is the one accessor of the
        // task until its start publishes it.
        unsafe {
            slot.put(task);
        }
        let claimed = lane.filter(|_| place == Place::Spread).and_then(|_| {
            // Ordering: `Relaxed`: the counter only spreads the spawns.
            let start = pool.shared.spread.load(Ordering::Relaxed);
            let claimed = pool.shared.claim_parked(GIVEN, start)?;
            pool.shared.spread.store(claimed.wrapping_add(1), Ordering::Relaxed);
            Some(claimed)
        });
        let target = claimed.or(lane).unwrap_or_else(|| pool.shared.select());
        slot.own.start(target);
        slot::start_live(&slot.word);
        if pool.shared.table.is_late() {
            return pool.take_back(thread, slot, join);
        }
        hook!(spawn(crate::hook::TaskId {
            home: pool.shared.table.number,
            slot: slot.index,
            generation,
        }));
        match (claimed, lane) {
            (Some(claimed), _) => {
                pool.shared.push_list(claimed, slot.index, false);
                // At once: this thread can hold its worker in a long poll before its next drive,
                // and the monitor looks at no list.
                if pool.shared.lanes[claimed as usize].owner.with(|home| home.wake_root()) == Read::Detached {
                    pool.shared.wake_all();
                }
            }
            (None, Some(lane)) => {
                pool.shared.push_local(lane, slot.index);
                pool.shared.lanes[lane as usize].mark_new();
            }
            (None, None) => pool.shared.push_outside(target, slot.index),
        }
        Ok(JoinHandle(Some(join)))
    }

    /// Takes back the task that a spawn started in `slot` while the pool closed: the workers can be gone, and no
    /// queue has an entry of the task. The spawn calls it for its return value only, so its frame holds no
    /// copy of the future for it.
    #[cold]
    fn take_back<F: Future + 'static>(
        &self,
        thread: Taker,
        slot: &Slot<Shared>,
        join: cell::Join<F::Output>,
    ) -> Result<JoinHandle<F::Output>, SpawnRefused<F>> {
        slot::end(&slot.word);
        #[expect(unsafe_code, reason = "no poll saw the future")]
        // SAFETY: `join` is of the cell of this `F`, and only a queue entry of the slot uses the task.
        let future = unsafe { cell::Cell::undo(join) };
        self.shared.table.give(slot, thread);
        self.wake_ended();
        SpawnRefused::err(Reason::Closed, future)
    }

    /// Closes the pool: each spawn refuses from now, and each live task is cancelled. The workers
    /// end when the last task ends.
    pub(crate) fn close(&self) {
        self.shared.table.close();
        for slot in self.shared.table.used() {
            if slot::cancel_live(&slot.word) == Some(true) {
                self.shared.schedule(slot);
            }
        }
        // Each worker looks again, also one that parked while the tasks of a worker that failed
        // wait for a thief. The monitor ends.
        self.shared.wake_all();
        let _ = self.shared.monitor.with(|monitor| unpark(monitor));
    }

    /// Give a failed worker's queue to thieves. The last failed worker must cancel
    /// the remaining tasks itself, even if a handle keeps the pool alive.
    #[cfg(local_io)]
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
        let waker = thread_waker();
        while !self.ended() {
            if let Some(waker) = &waker {
                shared.cleanup.register(waker);
            }
            for index in 0..self.lanes() {
                shared.take_list(index, mine);
            }
            if let Some(slot) = mine.queue.pop() {
                self.run(lane, slot, || 0);
            } else if !self.ended() {
                // A concurrent admission or wake still has to publish its entry or release its slot.
                park_for(waker.as_ref());
            }
        }
        shared.cleanup.cancel();
    }

    /// The tasks that a worker dropped because the close cancelled them. A task in its last poll at
    /// the close completes, and it does not count. The count is final when each worker ended.
    #[cfg(local_io)]
    pub(crate) fn cancelled(&self) -> u32 {
        // Ordering: `Relaxed`: the join of each worker orders its counts before this read.
        self.cancelled.load(Ordering::Relaxed)
    }

    /// Read the close that stops admission and wakes the monitor.
    pub(crate) fn closed(&self) -> bool {
        self.shared.table.is_closed()
    }

    /// Whether the pool closed and no task remains.
    fn ended(&self) -> bool {
        let table = &self.shared.table;
        table.is_closed() && table.is_late() && table.is_idle()
    }

    /// Wakes each worker after the last end of a closed pool, so each one looks again and ends.
    fn wake_ended(&self) {
        if self.ended() {
            self.shared.wake_all();
        }
    }

    /// Whether the queue or the list of worker `lane` holds a task: its root future then turns with
    /// no wake.
    #[cfg(movable_io)]
    #[inline]
    pub(super) fn queued(&self, lane: u32) -> bool {
        self.shared.lanes[lane as usize].has_work()
    }

    /// Worker `lane` counts itself parked, at the park of its home. Gives `false`, with no mark, when a task came or an
    /// engine is wanted: the worker then does not wait.
    #[cfg(local_io)]
    pub(crate) fn park(&self, lane: u32) -> bool {
        let mine = &self.shared.lanes[lane as usize];
        mine.parked.store(PARKED, Ordering::Relaxed);
        // Ordering: `SeqCst`, as in `Shared::push_outside`. A push that does not see the mark is in the list here.
        atomic::fence(Ordering::SeqCst);
        let waits = !mine.has_work() && self.shared.wanted.load(Ordering::Relaxed) == 0;
        if !waits {
            self.unpark(lane);
        }
        waits
    }

    /// Worker `lane` has nothing ready. It looks at its list again before it waits, so a push needs no wake.
    #[cfg(local_io)]
    pub(crate) fn looks(&self, lane: u32) {
        self.shared.lanes[lane as usize].change(AWAKE, LOOKS);
    }

    /// Worker `lane` runs a task, also a local one.
    #[cfg(local_io)]
    pub(crate) fn runs(&self, lane: u32) {
        self.shared.lanes[lane as usize].change(LOOKS, AWAKE);
    }

    /// The loop of the monitor thread of the pool, until the pool closes. While a worker runs, it
    /// looks at the queues at each `INTERVAL` ([`Pool::look`]). In an idle pool it waits with no
    /// deadline, and the first worker that comes back from its park wakes it. It polls no task and
    /// turns no driver.
    #[cfg(local_io)]
    pub(crate) fn monitor(&self, clock: NativeClock) {
        let mut quiet = 0;
        let mut look = Look::Busy;
        loop {
            match look {
                // A timed park of Windows ends at the resolution of the system timer, about
                // 15.6 ms, and a sleep ends at a high-resolution timer. An unpark in the sleep
                // leaves its token, so the next park returns at once, and a close waits at most
                // one interval.
                #[cfg(all(target_os = "windows", not(all(test, loom))))]
                Look::Busy => thread::sleep(INTERVAL),
                look => park((look == Look::Busy).then_some(INTERVAL)),
            }
            if self.closed() {
                return;
            }
            look = self.look(&mut quiet, clock.now().as_nanos());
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
    #[cfg(local_io)]
    pub(crate) fn look(&self, quiet: &mut u32, now: u64) -> Look {
        let shared = &*self.shared;
        let mut ran = false;
        shared.relief.store(true, Ordering::Relaxed);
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
                // A worker that holds its engine is not parked, so the look gives `Busy`.
                shared.want(lane);
                shared.unpark_one();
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
        // Ordering: `Relaxed`: the change of each park word below publishes the mark.
        shared.idle.store(true, Ordering::Relaxed);
        // The return of a worker from its park changes the same word (`unpark`). When it comes first,
        // this change fails. Else it reads this one, and the worker sees the mark.
        if shared.lanes.iter().all(|lane| {
            lane.parked
                .compare_exchange(PARKED, PARKED, Ordering::Release, Ordering::Relaxed)
                .is_ok()
        }) {
            return Look::Idle;
        }
        *quiet = 0;
        shared.idle.store(false, Ordering::Relaxed);
        Look::Busy
    }

    /// The park of worker `lane` ended. A balance wake that selected the worker took its mark
    /// already. A worker that runs after the pool was idle wakes the monitor, which then looks at
    /// each interval again.
    #[cfg(local_io)]
    pub(crate) fn unpark(&self, lane: u32) {
        let shared = &*self.shared;
        let mine = &shared.lanes[lane as usize];
        // The next turn ends the mark of a spread spawn. Ordering: `Acquire` reads the release of a
        // claim (`claim_parked`), and of the look that marked the pool idle.
        if mine
            .parked
            .compare_exchange(PARKED, LOOKS, Ordering::Acquire, Ordering::Acquire)
            .is_err()
        {
            // Another thread woke this worker for a task. Ordering: `Relaxed`: only this worker reads it.
            if shared.few_run(lane) {
                mine.steals.store(true, Ordering::Relaxed);
            }
            if shared.waking.load(Ordering::Relaxed) {
                // A claim woke this worker after the mark of its balance, so this clear comes after
                // that mark, and the next balance can wake another worker. A clear before the claim
                // would leave the mark with no worker on its way, and no balance would wake one again.
                shared.waking.store(false, Ordering::Relaxed);
            } else {
                shared.relieve();
            }
        }
        mine.ran();
        shared.end_idle();
    }

    /// One turn of worker `lane` on this thread: it polls at most `TURN_TASKS` tasks of its queue,
    /// of its list, or of a steal. `now` gives the time in nanoseconds, which only a measured poll reads. `start` gives
    /// a random value for the order of a steal, which only a steal draws.
    pub(crate) fn turn(&self, lane: u32, now: impl Fn() -> u64, start: &mut impl FnMut() -> u32) -> Turn {
        LANE.with(|cell| cell.set((Arc::as_ptr(&self.shared), lane)));
        TURNING.with(|cell| cell.set(Some(NEW)));
        let mine = &self.shared.lanes[lane as usize];
        // This turn takes the task of a spread spawn.
        mine.change(GIVEN, LOOKS);
        let mut turn = Turn::Busy;
        for polled in 0..TURN_TASKS {
            match self.next(lane, start) {
                Ok(slot) => {
                    if polled == 0 {
                        mine.change(LOOKS, AWAKE);
                    }
                    if mine.has_new() {
                        self.shared.offer(lane);
                    } else {
                        mine.newest.store(0, Ordering::Relaxed);
                    }
                    self.run(lane, slot, &now);
                }
                Err(end) => {
                    turn = end;
                    mine.dry_at.store(u64::MAX, Ordering::Relaxed);
                    break;
                }
            }
        }
        TURNING.with(|cell| cell.set(None));
        if turn == Turn::Idle && self.ended() {
            // A worker that looked before the last end was visible looks again.
            self.shared.wake_all();
            return Turn::Ended;
        }
        turn
    }

    /// The scheduling choice of worker `lane`: its oldest ready task, and then a steal. Gives the end of the
    /// turn when it finds none.
    fn next(&self, lane: u32, start: &mut impl FnMut() -> u32) -> Result<u32, Turn> {
        let mine = &self.shared.lanes[lane as usize];
        // The pop comes first, so a full queue has room for the oldest task of the list. The task of this
        // poll then goes behind it.
        let oldest = mine.queue.pop();
        self.shared.take_list(lane, mine);
        oldest
            .or_else(|| mine.queue.pop())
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
        // The last worker that searches wakes the next one while such a task waits, so work spreads.
        if shared.searching.fetch_sub(1, Ordering::Relaxed) == 1
            && let Some((_, new_wait)) = found
        {
            shared.share(lane);
            // A task waited here, so the next event can come during this poll, and no worker reads the queue then.
            if shared.unread() && shared.few_run(lane) {
                shared.balance();
            }
            if new_wait {
                shared.offer(lane);
            }
        }
        found.map(|(slot, _)| slot).ok_or(Turn::Idle)
    }

    /// Steals from the workers of the cache domain of `lane` first, and then from the others, each
    /// time from `start`. Also tells whether a task that no worker polled yet still waits there.
    fn steal(&self, lane: u32, start: u32) -> Option<(u32, bool)> {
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
    fn steal_from(&self, lane: u32, victim: u32) -> Option<(u32, bool)> {
        let shared = &*self.shared;
        let mine = &shared.lanes[lane as usize];
        let target = &shared.lanes[victim as usize];
        let ends = target.queue.ends();
        let take = if deque::count(ends) == 1 && target.stuck(ends) {
            deque::Steal::Stuck
        } else {
            deque::Steal::Surplus
        };
        let had_new = target.has_new();
        if let Some(slot) = target.queue.steal_into(&mine.queue, take) {
            if had_new {
                mine.mark_new();
            }
            return Some((slot, mine.has_new() || target.has_new()));
        }
        // Ordering: `Relaxed`: the mark is a hint. A thief that takes the task polls it once.
        if target.parked.load(Ordering::Relaxed) == GIVEN {
            return None;
        }
        shared.take_list(victim, mine);
        mine.queue.pop().map(|slot| (slot, mine.has_new()))
    }

    /// Polls the task in `slot`, or drops it at this poll boundary if a cancel was requested. `now` gives the time for a
    /// measured poll.
    fn run(&self, lane: u32, slot: u32, now: impl Fn() -> u64) {
        #[cfg(replay_io)]
        crate::replay::step();
        let shared = &*self.shared;
        let held = &shared.table[slot];
        let cancelled = slot::poll_start(&held.word);
        let generation = slot::generation(&held.word);
        // Ordering: `Relaxed`: the poll start read the release of the end of the last poll, or of
        // the spawn, which stored the location before it.
        hook!(transfer(
            crate::hook::TaskId {
                home: shared.table.number,
                slot,
                generation,
            },
            held.own.lane.load(Ordering::Relaxed) != lane
        ));
        // Ordering: `Relaxed`: a wake reads it as a hint, and this thread reads its own store.
        held.own.lane.store(lane, Ordering::Relaxed);
        if cancelled && slot::closing(&held.word) {
            // Ordering: `Relaxed`: a count, which the join of the worker publishes.
            self.cancelled.fetch_add(1, Ordering::Relaxed);
        }
        let mine = &shared.lanes[lane as usize];
        let own = &held.own;
        let (units, (work, peer)) = (u32::from(own.units.load(Ordering::Relaxed)), own.work());
        let pace = own.pace(work, peer);
        // The first polls can be long, and a send can look in its poll. So the tasks that wait share the slice of such a
        // poll: it gets about an eighth or more. The others keep it, because each end of a poll costs time.
        let budget = if work < UNTOLD || work < PAYS && matches!(pace, Pace::Looks { .. }) {
            (units >> (1 + mine.queue.len()).ilog2().min(3)).max(LEAST_BUDGET)
        } else {
            units
        };
        let began = mine.samples().then(&now);
        // Many tasks end in their first poll, so the first measure of the work is in the second one.
        let measures = (began.is_some() || work == POLLED) && !replaying();
        let mut terms = Terms {
            units: budget,
            pace,
            work: if !measures {
                Work::Unknown
            } else if work > UNTOLD && work < PAYS && units > SHORT {
                Work::Took(Duration::ZERO, 0)
            } else {
                Work::Took(Duration::ZERO, PARTS)
            },
        };
        TURNING.with(|cell| cell.set(Some(work)));
        #[expect(unsafe_code, reason = "the poll start made this worker the holder of the slot")]
        // SAFETY: this worker took the one queue entry of the slot, and its poll start made it the
        // poller, so it is the one accessor of the task until the poll ends.
        let polled = unsafe { held.run(generation, cancelled, &mut terms) };
        own.looked(terms.pace);
        own.worked(work, peer, measures.then_some(terms.work));
        if let Some(began) = began {
            let (ended, spent) = (now(), budget - terms.units);
            let nanos = u32::try_from(ended.saturating_sub(began))
                .unwrap_or(u32::MAX - 1)
                .max(1);
            mine.measure(nanos);
            if spent > 0 {
                let most = DEFAULT_POLL_BUDGET.get();
                let fits = (SLICE * spent / nanos).clamp(LEAST_BUDGET, most);
                // The first measure of a task decides. Each later one has a weight of a half.
                let units = if units == most {
                    fits
                } else {
                    (units + fits).div_ceil(2)
                };
                own.set_units(units);
            }
            // The queue does not have this task again yet, so each task in it waited.
            if mine.is_busy(ended) && shared.pays(mine, mine.queue.ends()) {
                shared.balance();
            }
        }
        let Poll::Ready(task) = polled else {
            if slot::poll_end(&held.word) {
                shared.queue(lane, slot);
            }
            return;
        };
        // The slot is free before the join handle shows the outcome.
        slot::end(&held.word);
        shared.table.give(held, Taker::Polls(lane));
        #[expect(unsafe_code, reason = "the task ended, and the slot no longer names it")]
        // SAFETY: the task ended above, and this is the last use of it. A panic of the waker of its join ends here.
        contain(|| unsafe { task.show() });
        self.wake_ended();
    }
}

impl Drop for Pool {
    /// Ends each task that no worker ran, and leaves the slots to the wakers and the cancel handles that hold them.
    fn drop(&mut self) {
        for slot in self.shared.table.used().filter(|slot| slot::live(&slot.word)) {
            slot::end(&slot.word);
            #[expect(unsafe_code, reason = "no worker runs, so the drop of the pool holds each slot")]
            // SAFETY: a live slot has its task, which no other thread polls or ends. This is the last use of it.
            unsafe {
                let task = slot.task().expect("a live slot holds its task");
                task.end(End::Failed);
                contain(|| task.show());
            }
        }
        Table::leave(&self.shared);
    }
}

/// The root future of worker `lane` of `pool`: it runs the turns of the worker until the pool
/// closed and no task remains. `clock` measures the polls, and `start` gives the random start of each
/// steal.
#[cfg(local_io)]
pub(crate) fn serve<'a>(
    pool: &'a Pool,
    lane: u32,
    clock: NativeClock,
    mut start: impl FnMut() -> u32 + 'a,
) -> impl Future<Output = ()> + 'a {
    let now = move || clock.now().as_nanos();
    // The time after which the worker can offer tasks again.
    let mut offers_at = 0;
    core::future::poll_fn(move |cx| {
        let mine = &pool.shared.lanes[lane as usize];
        // Ordering: `Relaxed`: only this worker uses it.
        if !mine.offers.load(Ordering::Relaxed) {
            let now = now();
            if now >= offers_at {
                offers_at = now + OFFER;
                mine.offers.store(true, Ordering::Relaxed);
            }
        }
        match pool.turn(lane, now, &mut start) {
            Turn::Busy => {
                // The driver and the local tasks of the worker turn, and then this future runs again.
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Turn::Idle => Poll::Pending,
            Turn::Ended => Poll::Ready(()),
        }
    })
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
#[cfg(all(not(loom), local_io))]
mod tests;
