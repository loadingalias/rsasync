//! The part of a local owner that only its thread uses: the states of its tasks, the local ready
//! queue, and the loop that polls the ready tasks.
//!
//! The ready queue is a list of slots, first in, first out, linked by one `link` for each slot. The bit
//! `QUEUED` gives each slot at most one entry, so the queue needs no memory of its own.
//!
//! Each event of a task has one code point, for the instrumentation hook: the spawn is in
//! `Local::spawn` or in `Route::spawn`, and the poll, the completion, the cancel, and the contained
//! panic are in `Slot::run`.

use alloc::boxed::Box;
use core::alloc::AllocError;
use core::any::Any;
use core::cell::{Cell, RefCell, RefMut};
use core::future::Future;
use core::mem::{DropGuard, MaybeUninit};
use core::panic::AssertUnwindSafe;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::panic::{catch_unwind, resume_unwind};

#[cfg(local_io)]
use rscrypto::ChaCha20Rng;

use super::cell::{Cell as TaskCell, Entry};
use super::slot::{self, GENERATION_SHIFT, Home, RootRef, Shared};
#[cfg(local_io)]
use super::table::TAGS;
use super::table::{END, Owner as _, Slot, Table, Taker};
use super::waiting::List;
use super::{Error, JoinError, JoinHandle, Reason, SpawnRefused};
use crate::capacity::{Budget, Permit};
use crate::clock::{NativeClock, Until};
use crate::coop::{self, Terms};
use crate::memory::{self, Rc, try_uninit};
use crate::sync::{Arc, arc_size, atomic::Ordering, park, pause, try_arc};
use crate::time::TimeError;
use crate::timer::Timers;

/// The largest number of task slots of one owner.
pub(crate) const MAX_SLOTS: u32 = 1 << 16;
/// The most timers that one turn of an owner fires. The others fire in the turns that follow.
const TIMERS_PER_TURN: u32 = 64;

/// The thread of a local owner, in the stocks of its table.
const HOME: Taker = Taker::Polls(0);

/// In the state of a slot: the task has one entry in the ready queue.
const QUEUED: u64 = 1;
/// In the state of a slot: the owner polls the task.
const RUNNING: u64 = 1 << 1;
/// In the state of a slot: a wake on the home thread came during the poll.
const NOTIFIED: u64 = 1 << 2;
/// In the state of a slot: a cancel of the task came through the harvest.
const CANCELLED: u64 = 1 << 3;
/// In the state of a slot: the slot holds a task that started.
const LIVE: u64 = 1 << 4;

/// Why a task ends with no output.
pub(super) enum End {
    Cancelled,
    Panicked(Box<dyn Any + Send>),
    /// The owner of the task failed.
    Failed,
}

impl End {
    /// The outcome of the task, after the drop of its future gave `dropped`. A panic of that drop makes a cancelled
    /// task panicked. A task that panicked already keeps the payload of its poll.
    pub(super) fn outcome(self, dropped: Result<(), Box<dyn Any + Send>>) -> JoinError {
        match (self, dropped) {
            (Self::Cancelled, Ok(())) => JoinError::Cancelled,
            (Self::Cancelled, Err(payload)) => JoinError::panicked(payload),
            (Self::Panicked(payload), dropped) => {
                contain(|| drop(dropped));
                JoinError::panicked(payload)
            }
            (Self::Failed, dropped) => {
                contain(|| drop(dropped));
                JoinError::OwnerFailed
            }
        }
    }
}

/// Runs `f`, which calls code of a user, such as the drop of an output, a waker, or the hook. A panic of `f` ends here,
/// and its payload drops in the same way. The payload of a panic of that second drop leaks: one allocation, so that
/// the runtime continues.
pub(crate) fn contain(f: impl FnOnce()) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(f))
        && let Err(second) = catch_unwind(AssertUnwindSafe(|| drop(payload)))
    {
        Box::leak(second);
    }
}

/// What ends the wait of a loop of an owner, besides a task that is ready and a signal of its home.
#[derive(Clone, Copy)]
pub(super) enum Awaited {
    /// A wake of the root future.
    Root,
    /// The end of each live task.
    Tasks,
}

/// How the home of an owner does its other work, and how it waits for a wake.
pub(super) trait Park {
    type Error;

    /// Does the other work of the home with no wait.
    fn drive(&mut self, local: &Local, engine: &mut Engine) -> Result<(), Self::Error>;

    /// Gives the failure of the home that a poll or a destructor stored, such as a driver that did
    /// not start at its first use. A home that cannot fail stores none.
    fn check(&mut self, _local: &Local) -> Result<(), Self::Error> {
        Ok(())
    }

    /// One turn of a home whose owner has nothing ready. It does the other work of the home, such
    /// as a close that a drop in a poll recorded. When that leaves none and [`Local::woken`] gives
    /// `false`, it waits until a signal of the home comes, or until `until` at the latest. Then it
    /// takes what came.
    fn park(
        &mut self,
        local: &Local,
        engine: &mut Engine,
        until: Option<Until>,
        awaited: Awaited,
    ) -> Result<(), Self::Error>;
}

/// A home with no ring: it has no other work, and it parks its thread.
pub(super) struct Thread;

impl Park for Thread {
    type Error = !;

    fn drive(&mut self, _local: &Local, _engine: &mut Engine) -> Result<(), Self::Error> {
        Ok(())
    }

    fn park(
        &mut self,
        local: &Local,
        _engine: &mut Engine,
        until: Option<Until>,
        awaited: Awaited,
    ) -> Result<(), Self::Error> {
        if !local.woken(awaited) {
            park(until.map(Until::remaining));
            local.waited();
        }
        Ok(())
    }
}

/// What a spawn reserves before it takes its future: its slot, the charge of the task, and its memory.
type Reserved<'a, F> = (&'a Slot<Shared>, Permit, Box<MaybeUninit<TaskCell<F>>>);

/// The settings of the driver that an owner makes at its first operation that needs a home
/// (`RingOwner::lazy`): its limits, the blocking service, the provided buffers, which the budget
/// charges then, and the tickets of its connections.
#[cfg(local_io)]
pub(super) struct Lazy {
    pub(super) config: crate::driver::Config,
    pub(super) blocking: Option<crate::blocking::Submitter>,
    pub(super) buffers: Option<(crate::runtime::ReceiveBuffers, crate::capacity::Budget)>,
    pub(super) tickets: Option<crate::driver::plan::Tickets>,
}

/// The generator of an owner: the child with `label` and `index` of the generator of its runtime.
#[cfg(local_io)]
pub(super) struct Source {
    pub(super) runtime: Arc<ChaCha20Rng>,
    pub(super) label: &'static [u8; 8],
    pub(super) index: u64,
    /// The generator, which the first use derives.
    pub(super) own: Option<ChaCha20Rng>,
    /// The index of its next child.
    pub(super) next: u64,
}

#[cfg(local_io)]
impl Source {
    /// The next child of the generator, with `label`.
    pub(super) fn child(&mut self, label: &[u8; 8]) -> ChaCha20Rng {
        let own = (self.own).get_or_insert_with(|| self.runtime.child(self.label, self.index));
        let child = own.child(label, self.next);
        self.next = (self.next.checked_add(1)).expect("an owner makes fewer than 2^64 generators");
        child
    }
}

/// What the turns of an owner drive. While a long poll holds a movable worker, another worker of its pool turns it
/// ([`gate`](super::gate)).
pub(super) struct Engine {
    /// The home of the operations of the tasks (`ring`).
    #[cfg(local_io)]
    pub(super) driver: Option<crate::driver::Driver>,
    /// The timer storage and the clock of its domain, from `use_timers`.
    pub(super) timers: Option<(Timers, NativeClock)>,
}

/// One use of the engine of an owner on its thread. No other worker turns the engine until the drop.
pub(super) struct Held<'a> {
    pub(super) engine: RefMut<'a, Engine>,
    /// The owner of `block_on` has no gate.
    #[cfg(movable_io)]
    _gate: Option<super::gate::Use<'a>>,
}

impl Engine {
    /// Fires the due timers, at most `TIMERS_PER_TURN`. Gives whether more timers are due, and the
    /// next turn of the timers that has work, or `None` with no waiting timer. It is at most the
    /// deadline of the next timer and the coarsening of the storage after it.
    fn fire_timers(&mut self) -> (bool, Option<Until>) {
        let Some((timers, clock)) = &mut self.timers else {
            return (false, None);
        };
        // A storage with no waiting timer needs no read of the clock.
        let Some(next) = timers.next_turn() else {
            return (false, None);
        };
        let now = clock.now();
        if !timers.has_work(next, now) {
            return (false, Some(Until::new(next, *clock)));
        }
        // No mismatch: `use_timers` checked that the clock is on the domain of the storage.
        let due = timers.turn(now, TIMERS_PER_TURN).unwrap_or(false);
        (due, timers.next_turn().map(|next| Until::new(next, *clock)))
    }

    /// A turn on the thread of another worker. Gives whether more work is ready. A failure of the driver comes again
    /// at the next turn of its owner.
    #[cfg(movable_io)]
    pub(super) fn turn(&mut self) -> bool {
        let (due, _) = self.fire_timers();
        let turned = self.driver.as_mut().map(crate::driver::Driver::turn);
        due || matches!(turned, Some(Ok(turned)) if turned.more())
    }
}

/// The state of each slot is in its `own`, which only this thread changes: the generation of its task above
/// `GENERATION_SHIFT`, which the remote word of the slot holds too, and the bits `QUEUED`, `RUNNING`, `NOTIFIED`,
/// `CANCELLED`, and `LIVE`.
pub(super) struct Local {
    shared: Arc<Shared>,
    pub(super) budget: Budget,
    /// The first and the last slot of the local ready queue. In an empty one, the first is `END`.
    ready: Cell<(u32, u32)>,
    pub(super) engine: RefCell<Engine>,
    /// The pool and the lane of a movable worker.
    #[cfg(movable_io)]
    pub(super) worker: core::cell::OnceCell<(Arc<super::Pool>, u32)>,
    /// The limits of the driver that this owner makes at the first operation that needs a home,
    /// if it has no driver.
    #[cfg(local_io)]
    pub(super) lazy: Cell<Option<Lazy>>,
    /// The local tasks and queued factories that this shutdown cancelled.
    pub(super) cancelled: Cell<u32>,
    /// Waits since the start of this call to `block_on`.
    pub(super) waits: Cell<u64>,
    /// The home got its ring after the last turn, so the next park returns at once: the turn
    /// after it takes the list and the root flag before a wait in the ring (`slot`).
    #[cfg(local_io)]
    pub(super) switched: Cell<bool>,
    /// The error of a driver that did not start, which fails the owner at its next turn (`ring`).
    #[cfg(local_io)]
    pub(super) failure: Cell<Option<crate::driver::Error>>,
    /// The generator of this owner (`task::generator`).
    #[cfg(local_io)]
    pub(super) generator: RefCell<Option<Source>>,
    /// The tasks that started and did not end.
    live: Cell<u32>,
    /// The end of `block_on` refuses new spawns.
    closed: Cell<bool>,
    /// A worker also refuses spawns from a poll that spans the shutdown request.
    #[cfg(local_io)]
    pub(super) lifecycle: core::cell::OnceCell<Arc<crate::runtime::Lifecycle>>,
    /// The waker of the root future of each `block_on`, which `new` makes once.
    root: Waker,
    /// The poll budget of each poll of a task or of the root (`crate::coop`).
    pub(super) poll_budget: Cell<u32>,
    pub(super) waiting: List,
    _charge: Permit,
}

impl Drop for Local {
    fn drop(&mut self) {
        Table::leave(&self.shared);
    }
}

impl Local {
    /// Makes the tables of an owner with `slots` task slots.
    pub(super) fn new(budget: &Budget, slots: u32, home: Home) -> Result<Self, Error> {
        if slots == 0 {
            return Err(Error::Zero);
        }
        if slots > MAX_SLOTS {
            return Err(Error::TooLarge);
        }
        let shared = Table::<Shared>::size(slots, 1) + arc_size::<Shared>() as u64;
        let own = arc_size::<Self>() + arc_size::<RootRef>();
        let mut charge = budget.reserve(shared + own as u64).map_err(Error::Budget)?;
        // The shared part, which a waker can keep after the owner drops, holds its own charge.
        let shared_charge = charge
            .split(shared)
            .expect("the charge of the owner holds its shared part");
        // A root waker, too, can outlive the owner.
        let root_charge = charge
            .split(arc_size::<RootRef>() as u64)
            .expect("the charge of the owner holds its root waker");
        let refused = |_: AllocError| Error::Allocation;
        let table = Table::new(slots, 1).map_err(refused)?;
        let root = memory::Arc::try_new(RootRef::new(home, root_charge)).map_err(refused)?;
        let shared = try_arc(Shared::new(table, root.clone(), shared_charge)).map_err(refused)?;
        Ok(Self {
            shared,
            budget: budget.clone(),
            ready: Cell::new((END, END)),
            engine: RefCell::new(Engine {
                #[cfg(local_io)]
                driver: None,
                timers: None,
            }),
            #[cfg(movable_io)]
            worker: core::cell::OnceCell::new(),
            #[cfg(local_io)]
            lazy: Cell::new(None),
            cancelled: Cell::new(0),
            waits: Cell::new(0),
            #[cfg(local_io)]
            switched: Cell::new(false),
            #[cfg(local_io)]
            failure: Cell::new(None),
            #[cfg(local_io)]
            generator: RefCell::new(None),
            live: Cell::new(0),
            closed: Cell::new(false),
            #[cfg(local_io)]
            lifecycle: core::cell::OnceCell::new(),
            root: Waker::from(root),
            poll_budget: Cell::new(super::DEFAULT_POLL_BUDGET.get()),
            waiting: List::new(),
            _charge: charge,
        })
    }

    /// Reserves what a task of `F` needs before it takes its future: the charge, a free slot, and
    /// the memory. The memory comes last, so a refusal for a slot or a charge allocates nothing. A refusal keeps
    /// no reservation.
    fn reserve<F: Future>(&self) -> Result<Reserved<'_, F>, Reason> {
        if self.closed() {
            return Err(Reason::Closed);
        }
        let charge = self
            .budget
            .reserve(size_of::<TaskCell<F>>() as u64)
            .map_err(Reason::Budget)?;
        let slot = self.shared.table.take(&self.shared, HOME)?;
        match try_uninit() {
            Ok(memory) => Ok((slot, charge, memory)),
            Err(AllocError) => {
                self.shared.table.give(slot, HOME);
                self.waiting.wake_first();
                Err(Reason::Allocation)
            }
        }
    }

    /// Spawns `future` in a free slot of `local`, the owner of this thread. A refusal gives the
    /// future back, also on a thread with no owner. The future moves one time on each path: a debug
    /// build keeps each use of it by value as one more copy in the frame.
    pub(super) fn spawn<F>(local: Option<&Self>, future: F) -> Result<JoinHandle<F::Output>, SpawnRefused<F>>
    where
        F: Future + 'static,
    {
        let reserved = local
            .ok_or(Reason::NoOwner)
            .and_then(|local| Ok((local, local.reserve::<F>()?)));
        let (local, (slot, charge, memory)) = match reserved {
            Ok(reserved) => reserved,
            Err(reason) => return SpawnRefused::err(reason, future),
        };
        // A free slot holds the generation of its next task.
        let generation = slot.own.get() >> GENERATION_SHIFT;
        let (task, join) = TaskCell::write(memory, future, slot, generation, charge);
        #[expect(unsafe_code, reason = "the spawn holds the free slot that it took")]
        // SAFETY: the slot was free, and this spawn took it.
        unsafe {
            slot.put(task);
        }
        hook!(spawn(crate::hook::TaskId {
            home: local.shared.table.number,
            slot: slot.index,
            generation
        }));
        local.start(slot, 0);
        Ok(JoinHandle(Some(join)))
    }

    /// Starts the task that a spawn put in `slot`, with the `cancel` bit.
    fn start(&self, slot: &Slot<Shared>, cancel: u64) {
        slot.own.update(|state| state | LIVE | QUEUED | cancel);
        self.live.update(|live| live + 1);
        self.push(slot);
    }

    /// The owner or its runtime stopped accepting tasks.
    pub(super) fn closed(&self) -> bool {
        #[cfg(local_io)]
        if let Some(lifecycle) = self.lifecycle.get() {
            return self.closed.get() || lifecycle.closed();
        }
        self.closed.get()
    }

    /// The task of `waker`, when this owner has it: a home operation of the task then wakes it with no clone of the
    /// waker ([`crate::driver::LocalTask`]).
    #[cfg(local_io)]
    #[inline]
    pub(super) fn task_of(&self, waker: &Waker) -> Option<crate::driver::LocalTask> {
        let (slot, tag) = Slot::<Shared>::of(waker)?;
        let generation = slot.own.get() >> GENERATION_SHIFT;
        (core::ptr::eq(slot.owner(), &raw const *self.shared) && generation % TAGS == tag).then_some(
            crate::driver::LocalTask {
                slot: slot.index,
                generation,
            },
        )
    }

    /// Wakes `task` of this owner on its thread, with no atomic change. A task of another
    /// generation does not change.
    #[cfg(local_io)]
    #[inline]
    pub(super) fn wake_task(&self, task: crate::driver::LocalTask) {
        hook!(wake(crate::hook::TaskId {
            home: self.shared.table.number,
            slot: task.slot,
            generation: task.generation
        }));
        let slot = &self.shared.table[task.slot];
        if slot.own.get() >> GENERATION_SHIFT == task.generation {
            self.schedule(slot, 0);
        }
    }

    /// Wakes the task of `slot` whose generation has `tag`, on its thread, with no atomic change.
    #[cfg(local_io)]
    #[inline]
    pub(super) fn wake(&self, slot: &Slot<Shared>, tag: u64) {
        if (slot.own.get() >> GENERATION_SHIFT) % TAGS == tag {
            self.schedule(slot, 0);
        }
    }

    /// The wake of the task in `slot` on the home thread, with the `cancel` bit: a task that
    /// a poll runs is notified, and an idle task goes to the ready queue. A free slot does not change.
    #[inline]
    fn schedule(&self, slot: &Slot<Shared>, cancel: u64) {
        let current = slot.own.get();
        if current & RUNNING != 0 {
            slot.own.set(current | NOTIFIED | cancel);
        } else if current & (LIVE | QUEUED) == LIVE {
            slot.own.set(current | QUEUED | cancel);
            self.push(slot);
            // The next turn polls the task: its memory loads meanwhile. The prefetch
            // comes last, so the wake needs no stack frame.
            #[expect(unsafe_code, reason = "the home holds each live task that no poll runs")]
            // SAFETY: the task is live, and this thread is its home.
            if let Some(task) = unsafe { slot.task() } {
                task.prefetch();
            }
        } else if current & QUEUED != 0 {
            slot.own.set(current | cancel);
        }
    }

    /// Adds `slot` to the end of the ready queue.
    #[inline]
    fn push(&self, slot: &Slot<Shared>) {
        // Ordering: `Relaxed` for each link of the queue: only this thread uses it.
        slot.link.store(END, Ordering::Relaxed);
        let (first, last) = self.ready.get();
        if first == END {
            self.ready.set((slot.index, slot.index));
        } else {
            self.shared.table[last].link.store(slot.index, Ordering::Relaxed);
            self.ready.set((first, slot.index));
        }
    }

    /// Takes the first slot of the ready queue.
    #[inline]
    fn pop(&self) -> Option<&Slot<Shared>> {
        let (first, last) = self.ready.get();
        (first != END).then(|| {
            let slot = &self.shared.table[first];
            self.ready.set((slot.link.load(Ordering::Relaxed), last));
            slot
        })
    }

    /// The part of this owner that each thread can change.
    #[cfg(local_io)]
    pub(super) fn shared(&self) -> &Arc<Shared> {
        &self.shared
    }

    /// Whether a task waits in the local ready queue or in the remote-ready list, or what the loop
    /// awaits came.
    #[inline]
    pub(super) fn woken(&self, awaited: Awaited) -> bool {
        self.ready.get().0 != END
            || self.shared.has_remote()
            || self.shared.root.is_woken()
            || match awaited {
                Awaited::Root => self.queued(),
                Awaited::Tasks => self.shared.table.is_idle(),
            }
    }

    /// Whether the pool of this worker holds a task for its root future, which a push of the worker
    /// does not wake.
    #[inline(always)]
    fn queued(&self) -> bool {
        cfg_select! {
            movable_io => self.worker.get().is_some_and(|(pool, lane)| pool.queued(*lane)),
            _ => false,
        }
    }

    /// Polls the queued task in `slot`, or drops it at this poll boundary if a cancel was
    /// requested.
    fn poll_slot(&self, slot: &Slot<Shared>) {
        #[cfg(replay_io)]
        crate::replay::step();
        let current = slot.own.get();
        // The task leaves the queue, and its poll starts.
        slot.own.set(current ^ (QUEUED | RUNNING));
        let generation = current >> GENERATION_SHIFT;
        // A cancel from another thread can come after the harvest of this turn. Ordering: `Relaxed`: it publishes no
        // data.
        let cancelled = current & CANCELLED != 0 || slot.word.load(Ordering::Relaxed) & slot::CANCEL != 0;
        #[expect(unsafe_code, reason = "the home polls each task of its queue")]
        // SAFETY: a queued task is live, and only this thread polls it.
        let polled = unsafe { slot.run(generation, cancelled, &mut Terms::new(self.poll_budget.get())) };
        let Poll::Ready(task) = polled else {
            // A wake or a cancel on the home thread during the poll queues the task again. A
            // wake from another thread waits in the remote word for the harvest.
            let current = slot.own.get();
            if current & (NOTIFIED | CANCELLED) == 0 {
                slot.own.set(current & !RUNNING);
            } else {
                slot.own.set((current & !(RUNNING | NOTIFIED)) | QUEUED);
                self.push(slot);
            }
            return;
        };
        self.free(slot, task);
    }

    /// Frees the slot of `task`, which ended, wakes a waiting spawn, and then shows the outcome. The slot gets the next
    /// generation, in its state and in its remote word: each waker of the ended task then changes nothing.
    fn free(&self, slot: &Slot<Shared>, task: Entry) {
        #[expect(unsafe_code, reason = "the task ended, and its slot no longer names it")]
        // SAFETY: this is the last use of the task, also when the waker of the waiting spawn panics.
        let _show = DropGuard::new(task, |task| unsafe { task.show() });
        let generation = (slot.own.get() >> GENERATION_SHIFT) + 1;
        slot.own.set(generation << GENERATION_SHIFT);
        slot::end_local(&slot.word, generation);
        self.live.update(|live| live - 1);
        self.shared.table.give(slot, HOME);
        self.waiting.wake_first();
    }

    /// One turn: takes the remote-ready list, and polls each task that was ready when the turn
    /// started. A task that a poll wakes waits for the next turn. The look at the queue and the
    /// list is inline.
    #[inline(always)]
    fn turn(&self) {
        if self.ready.get().0 != END || self.shared.has_remote() {
            self.turn_tasks();
        }
    }

    /// The work of [`Local::turn`] for a queue or a list with a slot.
    #[inline(never)]
    fn turn_tasks(&self) {
        #[cfg(movable_io)]
        if let Some((pool, lane)) = self.worker.get() {
            pool.runs(*lane);
        }
        self.harvest();
        // The scheduling choice: the tasks that are ready now, in the order in which they became ready. The others stay
        // in the queue, so the end of the owner finds them after a panic of a waker.
        let (_, last) = self.ready.get();
        while let Some(slot) = self.pop() {
            self.poll_slot(slot);
            if slot.index == last {
                break;
            }
        }
    }

    /// Takes the remote-ready list: starts the tasks that other threads spawned, and gives each wake to its task. The
    /// close cancels a task that starts after it.
    fn harvest(&self) {
        self.shared.harvest(|slot, bits| {
            let cancel = if bits & slot::CANCEL == 0 { 0 } else { CANCELLED };
            if bits & slot::NEW != 0 {
                let closing = cancel == 0 && self.closed();
                self.cancelled.update(|count| count + u32::from(closing));
                self.start(slot, if closing { CANCELLED } else { cancel });
            } else if bits & slot::WOKEN != 0 {
                self.schedule(slot, cancel);
            }
        });
    }

    /// The end of a loop iteration: fires the due timers, and makes one call of `home`. Work is
    /// ready when more timers are due, or at [`Local::woken`]. The home then drives with no wait.
    /// With nothing ready, the home parks, and its wait submits the pushed work in its one entry.
    /// The next turn polls the tasks of the completions.
    fn settle<P: Park>(&self, home: &mut P, awaited: Awaited) -> Result<(), P::Error> {
        let mut held = self.engine().expect("no use of the engine runs between two turns");
        let (due, until) = held.engine.fire_timers();
        if due || self.woken(awaited) {
            #[cfg(replay_io)]
            crate::replay::step();
            return home.drive(self, &mut held.engine);
        }
        home.park(self, &mut held.engine, until, awaited)
    }

    /// The engine, for one use of this thread. Gives `None` in another use, such as a turn that calls a waker. It is
    /// inline in each call of the driver: the access is a few loads, and a call costs a frame.
    #[inline(always)]
    pub(super) fn engine(&self) -> Option<Held<'_>> {
        Some(Held {
            engine: self.engine.try_borrow_mut().ok()?,
            #[cfg(movable_io)]
            _gate: (self.worker.get()).map(|(pool, lane)| pool.gate(*lane).enter()),
        })
    }

    /// Gives the owner `timers`, driven on `clock`, in place of its storage before.
    pub(super) fn use_timers(&self, timers: Timers, clock: NativeClock) -> Result<(), TimeError> {
        if timers.domain() != clock.domain() {
            return Err(TimeError::DomainMismatch);
        }
        let before = self.engine.borrow_mut().timers.replace((timers, clock));
        // The drop of the storage before closes it: each of its timers gives `Closed`.
        drop(before);
        Ok(())
    }

    /// The live tasks.
    fn tasks(&self) -> impl Iterator<Item = &Slot<Shared>> {
        self.shared.table.used().filter(|slot| slot.own.get() & LIVE != 0)
    }

    /// Close once, even if the movable pool still needs more turns.
    fn cancel_all(&self) {
        if self.closed.replace(true) {
            return;
        }
        self.shared.table.close();
        // A spawn or a cancel that came before the close is in the remote-ready list.
        self.harvest();
        if self.live.get() == 0 {
            return;
        }
        for slot in self.tasks().filter(|slot| slot.own.get() & CANCELLED == 0) {
            self.cancelled.update(|count| count + 1);
            // A cancel takes the remote word, also on the home thread, as the model has it.
            self.shared.cancel(slot, slot.own.get() >> GENERATION_SHIFT);
        }
    }

    /// Drops each live task with no outcome, after the owner failed. A join of such a task gives
    /// `OwnerFailed`.
    fn fail_all(&self) {
        // A destructor that spawns gets its future back.
        self.closed.set(true);
        self.shared.table.close();
        let mut round = 0;
        loop {
            self.harvest();
            // Each live task is in the queue, so no wake of a destructor adds one.
            for slot in self.tasks() {
                let state = slot.own.get();
                slot.own.set((state | QUEUED) & !RUNNING);
                if state & QUEUED == 0 {
                    self.push(slot);
                }
            }
            while let Some(slot) = self.pop() {
                #[expect(unsafe_code, reason = "the home holds each live task that no poll runs")]
                // SAFETY: the task is live, and this thread is its home.
                let task = unsafe {
                    let task = slot.task().expect("a live slot holds its task");
                    task.end(End::Failed);
                    task
                };
                // A panic of a waker does not stop the end of the others.
                contain(|| self.free(slot, task));
            }
            if self.shared.table.is_idle() {
                break;
            }
            // Another thread is between two steps of a spawn.
            pause(round);
            round += 1;
        }
        self.closed.set(false);
    }

    pub(super) fn waited(&self) {
        self.waits.update(|count| count.wrapping_add(1));
    }

    /// Polls `root` and the tasks of this owner on this thread until `root` gives its output.
    /// Then it cancels each task that is still live, and returns after they ended. `home` does the
    /// other work of the home in each turn, and it waits when no work is ready. A failure of `home`
    /// ends the loop.
    pub(super) fn block_on<F: Future, P: Park>(
        &self,
        mut root: Pin<&mut F>,
        home: &mut P,
    ) -> Result<F::Output, P::Error> {
        self.cancelled.set(0);
        self.waits.set(0);
        let mut cx = Context::from_waker(&self.root);
        let mut poll_root = true;
        let output = loop {
            if poll_root || self.shared.root.take() || self.queued() {
                poll_root = false;
                let polled = coop::with(&mut Terms::new(self.poll_budget.get()), || root.as_mut().poll(&mut cx))
                    .unwrap_or_else(|payload| resume_unwind(payload));
                // A failure of the home in the poll ends the loop before a task polls or the
                // cancel of the end, so each live task ends with `OwnerFailed`.
                home.check(self)?;
                if let Poll::Ready(output) = polled {
                    break output;
                }
                // A pending pool poll can depend on a local task releasing its resources.
                #[cfg(local_io)]
                if self.live.get() != 0 && self.closed() {
                    self.cancel_all();
                }
            }
            self.turn();
            self.settle(home, Awaited::Root)?;
        };
        self.cancel_all();
        loop {
            // A spawn of another thread that finds the close wakes the root after its end.
            self.shared.root.take();
            if self.shared.table.is_idle() {
                break;
            }
            self.turn();
            // The turn can end the last task, and then nothing would end the park.
            self.settle(home, Awaited::Tasks)?;
        }
        self.closed.set(false);
        // The destructor of a cancelled task can fail the home, also after the last turn.
        home.check(self)?;
        Ok(output)
    }
}

/// The owner of this thread while `block_on` runs. Its drop restores the owner before, and, when
/// `block_on` does not end normally, drops each live task with no outcome.
pub(super) struct Enter {
    local: Rc<Local>,
    previous: Option<Rc<Local>>,
    previous_home: *const RootRef,
    #[cfg(local_io)]
    previous_owner: *const Local,
    pub(super) ended: bool,
}

impl Enter {
    pub(super) fn new(local: &Rc<Local>) -> Self {
        let previous = super::CURRENT.with(|current| current.replace(Some(Rc::clone(local))));
        let previous_home = super::HOME.with(|home| home.replace(memory::Arc::as_ptr(&local.shared.root)));
        #[cfg(local_io)]
        let previous_owner = super::OWNER.with(|owner| owner.replace(Rc::as_ptr(local)));
        Self {
            local: Rc::clone(local),
            previous,
            previous_home,
            #[cfg(local_io)]
            previous_owner,
            ended: false,
        }
    }
}

impl Drop for Enter {
    fn drop(&mut self) {
        if !self.ended {
            self.local.fail_all();
        }
        super::HOME.with(|home| home.set(self.previous_home));
        #[cfg(local_io)]
        super::OWNER.with(|owner| owner.set(self.previous_owner));
        let previous = self.previous.take();
        super::CURRENT.with(|current| current.replace(previous));
    }
}
