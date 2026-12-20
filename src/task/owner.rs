//! The part of a local owner that only its thread uses: the table of tasks, the free slots, the
//! local ready queue, and the loop that polls the ready tasks.
//!
//! Each event of a task has one code point, for the instrumentation hook: the spawn is in
//! `Local::spawn`, the start and the end of a poll are in `Local::poll_slot`, and the completion,
//! the cancel, and the contained panic end in `Local::finish`. The choice of the next task is
//! `Local::next_ready`.

use alloc::boxed::Box;
use alloc::rc::Rc;
use alloc::vec::Vec;
use core::alloc::AllocError;
use core::any::Any;
use core::cell::{Cell, RefCell};
use core::future::Future;
use core::mem::MaybeUninit;
use core::panic::AssertUnwindSafe;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::panic::catch_unwind;

use super::slot::{GENERATION_SHIFT, Home, RootRef, Shared, TaskRef};
use super::waiting::List;
use super::{CancelHandle, JoinHandle, Outcome, Panic, Reason, Refused, SpawnRefused, Target};
use crate::capacity::{Budget, Permit};
use crate::channel::oneshot::{self, Staged};
use crate::clock::{NativeClock, Until};
use crate::coop;
use crate::memory::{init, items, room};
use crate::sync::{
    Arc, arc_size,
    atomic::{AtomicU32, AtomicU64},
    thread, try_arc,
};
use crate::time::TimeError;
use crate::timer::Timers;

/// The largest number of task slots of one owner.
pub(crate) const MAX_SLOTS: u32 = 1 << 16;
/// The most timers that one turn of an owner fires. The others fire in the turns that follow.
const TIMERS_PER_TURN: u32 = 64;

/// In the state of a slot: the task has one entry in the ready queue.
const QUEUED: u64 = 1;
/// In the state of a slot: the owner polls the task.
const RUNNING: u64 = 1 << 1;
/// In the state of a slot: a wake on the home thread came during the poll.
const NOTIFIED: u64 = 1 << 2;
/// In the state of a slot: a cancel of the task came through the harvest.
const CANCELLED: u64 = 1 << 3;

/// The local ready queue: a ring of slots, first in, first out. The bit `QUEUED` gives each slot
/// at most one entry, so the ring, with a place for each slot, never fills.
struct Ready {
    /// A power of two of places, at least one for each slot.
    places: Box<[Cell<u32>]>,
    /// The number of places less one: the place of a count is its low bits.
    mask: u32,
    /// The count of pops, and of pushes. Both wrap, and their difference is the length.
    head: Cell<u32>,
    tail: Cell<u32>,
}

impl Ready {
    /// A ring with a place for each of `slots` slots.
    fn new(slots: u32) -> Result<Self, AllocError> {
        let capacity = Self::capacity(slots);
        Ok(Self {
            places: items(capacity, |_| Cell::new(0))?,
            mask: capacity - 1,
            head: Cell::new(0),
            tail: Cell::new(0),
        })
    }

    /// The places of a ring for `slots` slots.
    const fn capacity(slots: u32) -> u32 {
        slots.next_power_of_two()
    }

    /// The place of the count `at`.
    fn place(&self, at: u32) -> Option<&Cell<u32>> {
        self.places.get((at & self.mask) as usize)
    }

    fn push(&self, slot: u32) {
        let tail = self.tail.get();
        if let Some(place) = self.place(tail) {
            place.set(slot);
        }
        self.tail.set(tail.wrapping_add(1));
    }

    /// The first slot, if the ring has a slot before the count `end`.
    fn pop_before(&self, end: u32) -> Option<u32> {
        let head = self.head.get();
        if head == end {
            return None;
        }
        self.head.set(head.wrapping_add(1));
        self.place(head).map(Cell::get)
    }

    fn is_empty(&self) -> bool {
        self.head.get() == self.tail.get()
    }

    /// Removes each entry.
    fn clear(&self) {
        self.head.set(self.tail.get());
    }
}

/// Why a task ends with no output.
pub(super) enum End {
    Cancelled,
    Panicked(Box<dyn Any + Send>),
}

/// A spawned future, its waker, and the sender of its outcome, behind one pointer.
///
/// A task that ends gives its outcome staged ([`Staged`]): its owner frees the memory, the charge,
/// and the slot of the task, and then drops the outcome, which shows it to the join handle. So a
/// spawn after a join finds the slot and the charge of the joined task free.
pub(super) trait Task {
    /// Polls the future with the waker of the task. When it gives its output, drops the future,
    /// and gives `Ready` with the outcome, or with `None` when the task had ended.
    fn poll(self: Pin<&mut Self>) -> Poll<Option<Staged>>;

    /// Ends the task with no output: drops the future, and gives the outcome.
    fn end(self: Pin<&mut Self>, end: End) -> Option<Staged>;
}

/// The fields drop in their order: a cell that drops with its sender, at a failure of the owner,
/// gives its charge and its waker back before its channel closes.
pub(super) struct TaskCell<F: Future> {
    /// The future, pinned in the cell. It drops in place, at the end of the task.
    pub(super) future: Option<F>,
    /// The waker of the task, which each poll gives the future. It lives with the future, so the
    /// table of the owner holds one pointer for each task.
    pub(super) waker: Waker,
    pub(super) _charge: Permit,
    pub(super) sender: Option<oneshot::Sender<Outcome<F::Output>>>,
}

impl<F: Future> TaskCell<F> {
    /// Writes the cell of a task into `memory`, each field in its place, and gives the pinned cell.
    /// A write of the whole cell by value holds four more copies of the future on the stack in a
    /// debug build.
    #[expect(
        unsafe_code,
        reason = "each field of the cell gets its value one time, before the cell is a value"
    )]
    pub(super) fn write(
        mut memory: Box<MaybeUninit<Self>>,
        future: F,
        waker: Waker,
        sender: oneshot::Sender<Outcome<F::Output>>,
        charge: Permit,
    ) -> Pin<Box<Self>> {
        #[expect(
            clippy::ptr_as_ptr,
            reason = "`cast` is a call, and after a call a debug build holds one more copy of the future in this frame"
        )]
        let cell = (&raw mut *memory) as *mut Self;
        // SAFETY: `cell` is the memory of one cell, which the box owns and no other code reads.
        // Each write names one field of that memory and reads nothing, and no write panics. After
        // the four writes each field holds a value, so the cell is initialized.
        unsafe {
            (&raw mut (*cell).future).write(Some(future));
            (&raw mut (*cell).waker).write(waker);
            (&raw mut (*cell)._charge).write(charge);
            (&raw mut (*cell).sender).write(Some(sender));
            // A cell with a field that no write above names does not compile here.
            let Self {
                future: _,
                waker: _,
                _charge: _,
                sender: _,
            } = &*cell;
            Box::into_pin(memory.assume_init())
        }
    }

    /// The pinned future, for a pinned cell.
    fn future(self: Pin<&mut Self>) -> Pin<&mut Option<F>> {
        self.parts().0
    }

    /// The pinned future and the waker, for a pinned cell.
    #[expect(unsafe_code, reason = "the cell never moves its future: the future drops in place")]
    fn parts(self: Pin<&mut Self>) -> (Pin<&mut Option<F>>, &Waker) {
        // SAFETY: the future is pinned with the cell. The cell moves no field out of it, and it
        // ends the future with `Pin::set`, which drops it in place. The waker is not pinned, and
        // this gives only a shared reference to it.
        unsafe {
            let cell = self.get_unchecked_mut();
            (Pin::new_unchecked(&mut cell.future), &cell.waker)
        }
    }

    /// Stages `outcome` in the channel of the join handle. A join handle that dropped leaves the
    /// outcome to the drop of the [`Staged`].
    #[expect(unsafe_code, reason = "the sender is not pinned: the cell moves it out")]
    fn stage(self: Pin<&mut Self>, outcome: Outcome<F::Output>) -> Option<Staged>
    where
        F::Output: 'static,
    {
        // SAFETY: the sender is not structurally pinned, and this moves only the sender.
        let sender = unsafe { &mut self.get_unchecked_mut().sender };
        sender.take().map(|sender| sender.stage(outcome))
    }
}

impl<F: Future> Task for TaskCell<F>
where
    F::Output: 'static,
{
    fn poll(mut self: Pin<&mut Self>) -> Poll<Option<Staged>> {
        let (mut future, waker) = self.as_mut().parts();
        let Some(running) = future.as_mut().as_pin_mut() else {
            return Poll::Ready(None);
        };
        let Poll::Ready(output) = running.poll(&mut Context::from_waker(waker)) else {
            return Poll::Pending;
        };
        // A panic of the drop of the future makes the task panicked, and its output drops.
        Poll::Ready(match catch_unwind(AssertUnwindSafe(|| future.set(None))) {
            Ok(()) => self.stage(Outcome::Completed(output)),
            Err(payload) => {
                discard(output);
                self.stage(Outcome::Panicked(Panic(payload)))
            }
        })
    }

    fn end(mut self: Pin<&mut Self>, end: End) -> Option<Staged> {
        // A panic of the drop of the future makes a cancelled task panicked. A task that panicked
        // already keeps the payload of its poll.
        let dropped = catch_unwind(AssertUnwindSafe(|| self.as_mut().future().set(None)));
        let outcome = match (end, dropped) {
            (End::Cancelled, Ok(())) => Outcome::Cancelled,
            (End::Cancelled, Err(payload)) => Outcome::Panicked(Panic(payload)),
            (End::Panicked(payload), dropped) => {
                if let Err(second) = dropped {
                    discard(second);
                }
                Outcome::Panicked(Panic(payload))
            }
        };
        self.stage(outcome)
    }
}

/// Drops `value`, which holds code of a task, such as an output or a panic payload. A panic of
/// that drop is contained, and its payload drops in the same way. The payload of a panic of that
/// second drop leaks: one allocation, so that the owner continues.
pub(super) fn discard<T>(value: T) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(value)))
        && let Err(second) = catch_unwind(AssertUnwindSafe(|| drop(payload)))
    {
        Box::leak(second);
    }
}

/// The memory of the task of a slot, which a wake asks the CPU to load before the poll, and the
/// identity of its waker. After the end of the task it can name freed memory: a prefetch reads
/// nothing and never faults, and no waker has that identity.
#[derive(Clone, Copy)]
struct Memory {
    start: *const u8,
    /// Asks the CPU to load the cell at `start`, whose size is a constant of the type of its task,
    /// so the prefetch makes one instruction for each line and no loop ([`prefetch_cell`]).
    prefetch: fn(*const u8),
    /// The data and the vtable of the waker of the task.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    waker: (*const (), *const core::task::RawWakerVTable),
}

/// Asks the CPU to load the lines of a cell of a task of `F` at `start`.
fn prefetch_cell<F: Future>(start: *const u8) {
    crate::prefetch::lines(start, size_of::<TaskCell<F>>());
}

/// The prefetch of a free slot, which has no cell.
const fn prefetch_none(_start: *const u8) {}

/// A live task in its slot: its cell, which holds its waker.
type Entry = Pin<Box<dyn Task>>;

/// How the home of an owner does its other work, and how it waits for a wake.
pub(super) trait Park {
    type Error;

    /// Does the other work of the home with no wait. Gives `true` if work remains for the next
    /// turn. With [`Next::Wait`], a home that waits in its driver leaves the pushed work to the
    /// wait, which submits it.
    fn drive(&mut self, local: &Local, next: Next) -> Result<bool, Self::Error>;

    /// Gives the failure of the home that a poll or a destructor stored, such as a driver that did
    /// not start at its first use. A home that cannot fail stores none.
    fn check(&mut self, _local: &Local) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Waits until a signal of the home comes, or until the instant of `until` at the latest.
    fn park(&mut self, local: &Local, until: Option<Until>) -> Result<(), Self::Error>;
}

/// What the owner does after a drive of its home.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Next {
    /// It polls a ready task, fires a timer, or polls the root, so the drive submits now.
    Work,
    /// It has nothing ready, so it parks when the drive finds no work either.
    Wait,
}

/// A home with no ring: it has no other work, and it parks its thread.
pub(super) struct Thread;

impl Park for Thread {
    type Error = !;

    fn drive(&mut self, _local: &Local, _next: Next) -> Result<bool, Self::Error> {
        Ok(false)
    }

    fn park(&mut self, _local: &Local, until: Option<Until>) -> Result<(), Self::Error> {
        match until {
            // The verification form has no timed park, and its models make no timer.
            #[cfg(not(all(test, loom)))]
            Some(until) => thread::park_timeout(until.remaining()),
            _ => thread::park(),
        }
        Ok(())
    }
}

/// The charge of the identity of a task: the reference of its waker, in its `Arc`.
const IDENTITY: usize = arc_size::<TaskRef>();

/// The charge of a task of `F`: its cell, its outcome, and its identity. A size too large for a
/// budget saturates, and the budget refuses it.
pub(super) fn task_size<F: Future>() -> u64 {
    (size_of::<TaskCell<F>>() as u64)
        .saturating_add(oneshot::size::<Outcome<F::Output>>() as u64)
        .saturating_add(IDENTITY as u64)
}

/// What a spawn reserves before it takes its future: the two ends of the channel of the outcome, the
/// charge of the task, and its memory.
type Reserved<F> = (
    (
        oneshot::Sender<Outcome<<F as Future>::Output>>,
        oneshot::Receiver<Outcome<<F as Future>::Output>>,
    ),
    Permit,
    TaskMemory<F>,
);

/// The memory of the cell and the identity of a task of `F`. A spawn allocates it before the
/// future moves, so that a refusal of the allocator can give the future back. Neither holds a
/// value until `Local::place` writes it.
pub(super) struct TaskMemory<F: Future> {
    cell: Box<MaybeUninit<TaskCell<F>>>,
    identity: alloc::sync::Arc<MaybeUninit<TaskRef>>,
}

impl<F: Future> TaskMemory<F> {
    pub(super) fn try_new() -> Result<Self, AllocError> {
        Ok(Self {
            cell: Box::try_new_uninit()?,
            identity: alloc::sync::Arc::try_new_uninit()?,
        })
    }
}

#[expect(unsafe_code, reason = "the memory of a task holds no value until its home writes it")]
#[expect(
    clippy::non_send_fields_in_send_ty,
    reason = "the cell holds no value of `F` while it can move between threads"
)]
// SAFETY: the cell holds no value of `F` until `Local::place` writes it, on the thread of the
// owner, and the identity is `Send`. A move or a drop on a different thread moves or frees only
// the memory.
unsafe impl<F: Future> Send for TaskMemory<F> {}

/// The settings of the driver that an owner makes at its first operation that needs a home
/// (`RingOwner::lazy`): its limits, the blocking service, and the provided buffers, which the budget
/// charges then.
#[cfg(all(
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub(super) struct Lazy {
    pub(super) config: crate::driver::Config,
    pub(super) blocking: Option<crate::blocking::Submitter>,
    pub(super) buffers: Option<(crate::runtime::ReceiveBuffers, crate::capacity::Budget)>,
}

pub(super) struct Local {
    shared: Arc<Shared>,
    pub(super) budget: Budget,
    /// The state of each slot, which only this thread changes: the generation of its task above
    /// `GENERATION_SHIFT`, which the remote word of the slot holds too, and the bits `QUEUED`,
    /// `RUNNING`, `NOTIFIED`, and `CANCELLED`.
    state: Box<[Cell<u64>]>,
    entries: Box<[Cell<Option<Entry>>]>,
    /// The memory of the task of each slot, in a dense table: the entries are cold when the wake
    /// comes.
    memory: Box<[Cell<Memory>]>,
    free: RefCell<Vec<u32>>,
    /// The local ready queue.
    ready: Ready,
    /// The homes with a ring that a wake on this thread signals with a message from the ring of
    /// this owner (`ring`). It has no room if this home can have no ring.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) outbox: RefCell<Vec<Arc<crate::driver::Home>>>,
    /// The driver of this owner, the home of the operations of its tasks (`ring`).
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) driver: RefCell<Option<crate::driver::Driver>>,
    /// The pool and the lane of a movable worker: a parked worker of the pool can harvest the
    /// driver while this owner does not use it (`gate`).
    #[cfg(all(
        feature = "movable",
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) worker: core::cell::OnceCell<(Arc<super::Pool>, u32)>,
    /// The limits of the driver that this owner makes at the first operation that needs a home,
    /// if it has no driver.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) lazy: Cell<Option<Lazy>>,
    /// The local tasks and queued factories that this shutdown cancelled.
    pub(super) cancelled: Cell<u32>,
    /// The owner has a driver, so the messages of its outbox go out at its next turn or wait.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) sends: Cell<bool>,
    /// The home got its ring after the last turn, so the next park returns at once: the turn
    /// after it takes the list and the root flag before a wait in the ring (`slot`).
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) switched: Cell<bool>,
    /// The error of a driver that did not start, which fails the owner at its next turn (`ring`).
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) failure: Cell<Option<crate::driver::Error>>,
    /// The generator of this owner, and the index of its next child (`task::generator`).
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) generator: RefCell<Option<(rscrypto::ChaCha20Rng, u64)>>,
    live: Cell<u32>,
    /// The end of `block_on` refuses new spawns.
    closed: Cell<bool>,
    /// A worker also refuses spawns from a poll that spans the shutdown request.
    #[cfg(local_io)]
    pub(super) lifecycle: core::cell::OnceCell<Arc<super::Lifecycle>>,
    /// The waker of the root future of each `block_on`, which `new` makes once.
    root: Waker,
    /// The poll budget of each poll of a task or of the root (`crate::coop`).
    pub(super) poll_budget: Cell<u32>,
    /// The timer storage of the owner and the clock of its domain, from `use_timers`.
    pub(super) timers: RefCell<Option<(Timers, NativeClock)>>,
    pub(super) waiting: List,
    /// The slot of the task that the owner polls: a home operation that the task's own waker
    /// polls wakes the task directly ([`crate::driver::LocalTask`]).
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    polling: Cell<Option<u32>>,
    _charge: Permit,
}

impl Local {
    /// Makes the tables of an owner with `slots` task slots, and an outbox with room for `outbox`
    /// homes: zero for a home that never has a ring.
    pub(super) fn new(budget: &Budget, slots: u32, home: Home, outbox: usize) -> Result<Self, Refused> {
        if slots == 0 {
            return Err(Refused::Zero);
        }
        if slots > MAX_SLOTS {
            return Err(Refused::TooLarge);
        }
        // Each slot has a remote word, a link, a state, an entry, and a place in the free list.
        // The ready queue has a power of two of places. Each place in the outbox is one pointer.
        let slot_size = size_of::<AtomicU64>()
            + size_of::<AtomicU32>()
            + size_of::<Cell<u64>>()
            + size_of::<Cell<Option<Entry>>>()
            + size_of::<Cell<Memory>>()
            + size_of::<u32>();
        let size = slot_size
            .checked_mul(slots as usize)
            .and_then(|size| size.checked_add(Ready::capacity(slots) as usize * size_of::<Cell<u32>>()))
            .and_then(|size| size.checked_add(arc_size::<Shared>() + arc_size::<Self>() + arc_size::<RootRef>()))
            .and_then(|size| size.checked_add(outbox * size_of::<usize>()))
            .and_then(|size| u64::try_from(size).ok())
            .ok_or(Refused::TooLarge)?;
        let mut charge = budget.reserve(size).map_err(Refused::Budget)?;
        // The shared part, which a waker can keep after the owner drops, holds its own charge.
        let shared = (size_of::<AtomicU64>() + size_of::<AtomicU32>()) * slots as usize + arc_size::<Shared>();
        let shared_charge = charge
            .split(shared as u64)
            .expect("the charge of the owner holds its shared part");
        // A root waker, too, can outlive the owner.
        let root_charge = charge
            .split(arc_size::<RootRef>() as u64)
            .expect("the charge of the owner holds its root waker");
        let refused = |_| Refused::Allocation;
        let words = items(slots, |_| AtomicU64::new(0)).map_err(refused)?;
        let next = items(slots, |_| AtomicU32::new(0)).map_err(refused)?;
        let state = items(slots, |_| Cell::new(0)).map_err(refused)?;
        let entries = items(slots, |_| Cell::new(None)).map_err(refused)?;
        let memory = items(slots, |_| {
            Cell::new(Memory {
                start: core::ptr::null(),
                prefetch: prefetch_none,
                #[cfg(all(
                    any(linux_kernel, target_os = "macos", target_os = "windows"),
                    any(target_arch = "x86_64", target_arch = "aarch64")
                ))]
                waker: (core::ptr::null(), core::ptr::null()),
            })
        })
        .map_err(refused)?;
        let mut free = room(slots as usize).map_err(refused)?;
        free.extend((0..slots).rev());
        let ready = Ready::new(slots).map_err(refused)?;
        #[cfg(all(
            any(linux_kernel, target_os = "macos", target_os = "windows"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        let outbox = RefCell::new(room(outbox).map_err(refused)?);
        let shared = try_arc(Shared::new(words, next, home, shared_charge)).map_err(refused)?;
        let root = alloc::sync::Arc::try_new(RootRef {
            shared: Arc::clone(&shared),
            _charge: root_charge,
        })
        .map_err(refused)?;
        Ok(Self {
            shared,
            budget: budget.clone(),
            state,
            entries,
            memory,
            free: RefCell::new(free),
            ready,
            #[cfg(all(
                any(linux_kernel, target_os = "macos", target_os = "windows"),
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            outbox,
            #[cfg(all(
                any(linux_kernel, target_os = "macos", target_os = "windows"),
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            driver: RefCell::new(None),
            #[cfg(all(
                feature = "movable",
                any(linux_kernel, target_os = "macos", target_os = "windows"),
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            worker: core::cell::OnceCell::new(),
            #[cfg(all(
                any(linux_kernel, target_os = "macos", target_os = "windows"),
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            lazy: Cell::new(None),
            cancelled: Cell::new(0),
            #[cfg(all(
                any(linux_kernel, target_os = "macos", target_os = "windows"),
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            sends: Cell::new(false),
            #[cfg(all(
                any(linux_kernel, target_os = "macos", target_os = "windows"),
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            switched: Cell::new(false),
            #[cfg(all(
                any(linux_kernel, target_os = "macos", target_os = "windows"),
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            failure: Cell::new(None),
            #[cfg(all(
                any(linux_kernel, target_os = "macos", target_os = "windows"),
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            generator: RefCell::new(None),
            live: Cell::new(0),
            closed: Cell::new(false),
            #[cfg(local_io)]
            lifecycle: core::cell::OnceCell::new(),
            root: Waker::from(root),
            poll_budget: Cell::new(super::DEFAULT_POLL_BUDGET.get()),
            timers: RefCell::new(None),
            waiting: List::new(),
            #[cfg(all(
                any(linux_kernel, target_os = "macos", target_os = "windows"),
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            polling: Cell::new(None),
            _charge: charge,
        })
    }

    /// Reserves what a task of `F` needs before it takes its future: the charge, a free slot, and
    /// the memory, with the channel of its outcome. Only a refusal of the allocator comes after an
    /// allocation, and it frees it. A refusal keeps no reservation.
    fn reserve<F: Future>(&self) -> Result<Reserved<F>, Reason> {
        if self.closed() {
            return Err(Reason::Closed);
        }
        let mut charge = self.budget.reserve(task_size::<F>()).map_err(Reason::Budget)?;
        let outcome = charge
            .split(oneshot::size::<Outcome<F::Output>>() as u64)
            .map_err(Reason::Budget)?;
        if !self.shared.reserve_slot() {
            return Err(Reason::NoSlot);
        }
        // The memory comes after the slot, so a refusal for a slot or a charge allocates nothing.
        // This thread is the home, so it can give the slot back to a waiting spawn.
        oneshot::with_charge(outcome)
            .and_then(|ends| Ok((ends, charge, TaskMemory::try_new()?)))
            .map_err(|_| {
                self.release_slot();
                Reason::Allocation
            })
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
        match reserved {
            Ok((local, ((sender, receiver), charge, memory))) => Ok(JoinHandle {
                receiver,
                cancel: CancelHandle(Target::Local(local.place(future, sender, charge, memory))),
            }),
            Err(reason) => SpawnRefused::err(future, reason),
        }
    }

    /// Puts `future` in a free slot, after a spawn reserved the slot (`Shared::reserve_slot`),
    /// `charge`, and `memory`, and schedules it. Gives the identity of the task, which holds its own
    /// part of the charge: a waker or a cancel handle can keep it after the task ends.
    pub(super) fn place<F>(
        &self,
        future: F,
        sender: oneshot::Sender<Outcome<F::Output>>,
        mut charge: Permit,
        memory: TaskMemory<F>,
    ) -> alloc::sync::Arc<TaskRef>
    where
        F: Future + 'static,
    {
        let identity_charge = charge
            .split(IDENTITY as u64)
            .expect("the charge of a task holds its identity");
        let slot = self
            .free
            .borrow_mut()
            .pop()
            .expect("the free list has a slot for each reservation");
        let TaskMemory { cell, identity } = memory;
        let state = &self.state[slot as usize];
        // A free slot holds the generation of its next task, and no bit.
        let generation = state.get() >> GENERATION_SHIFT;
        let identity = init(
            identity,
            TaskRef {
                shared: Arc::clone(&self.shared),
                slot,
                generation,
                _charge: identity_charge,
            },
        );
        let waker = Waker::from(alloc::sync::Arc::clone(&identity));
        #[cfg(all(
            any(linux_kernel, target_os = "macos", target_os = "windows"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        let waker_identity = (waker.data(), core::ptr::from_ref(waker.vtable()));
        let task: Entry = TaskCell::write(cell, future, waker, sender, charge);
        self.memory[slot as usize].set(Memory {
            start: (&raw const *task).cast(),
            prefetch: prefetch_cell::<F>,
            #[cfg(all(
                any(linux_kernel, target_os = "macos", target_os = "windows"),
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            waker: waker_identity,
        });
        self.entries[slot as usize].set(Some(task));
        self.live.update(|live| live + 1);
        state.set((generation << GENERATION_SHIFT) | QUEUED);
        self.ready.push(slot);
        hook!(spawn(crate::hook::TaskId {
            home: self.shared.number,
            slot,
            generation
        }));
        identity
    }

    /// The owner or its runtime stopped accepting tasks.
    pub(super) fn closed(&self) -> bool {
        #[cfg(local_io)]
        if let Some(lifecycle) = self.lifecycle.get() {
            return self.closed.get() || lifecycle.drain.get().is_some();
        }
        self.closed.get()
    }

    /// Gives back the reservation of a slot that a spawn did not take, and wakes the first waiting
    /// spawn.
    pub(super) fn release_slot(&self) {
        self.shared.release_slot();
        self.waiting.wake_first();
    }

    /// The task that this owner polls, when `waker` is that task's own waker.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    #[inline]
    pub(super) fn polling_task(&self, waker: &Waker) -> Option<crate::driver::LocalTask> {
        let slot = self.polling.get()?;
        let (data, vtable) = self.memory.get(slot as usize)?.get().waker;
        let state = self.state.get(slot as usize)?;
        (core::ptr::eq(waker.data(), data) && core::ptr::eq(waker.vtable(), vtable)).then(|| crate::driver::LocalTask {
            slot,
            generation: state.get() >> GENERATION_SHIFT,
        })
    }

    /// Wakes `task` of this owner on its thread, with no atomic change. A task of another
    /// generation does not change.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    #[inline]
    pub(super) fn wake_local(&self, task: crate::driver::LocalTask) {
        hook!(wake(crate::hook::TaskId {
            home: self.shared.number,
            slot: task.slot,
            generation: task.generation
        }));
        if let Some(state) = self.state.get(task.slot as usize)
            && state.get() >> GENERATION_SHIFT == task.generation
        {
            self.schedule(state, task.slot, 0);
        }
    }

    /// The wake of the live task in `slot` on the home thread, with the `cancel` bit: a task that
    /// a poll runs is notified, and an idle task goes to the ready queue.
    #[inline]
    fn schedule(&self, state: &Cell<u64>, slot: u32, cancel: u64) {
        let current = state.get();
        if current & RUNNING != 0 {
            state.set(current | NOTIFIED | cancel);
        } else if current & QUEUED == 0 {
            state.set(current | QUEUED | cancel);
            // The next turn polls the task: its entry and its memory load meanwhile.
            self.prefetch(slot);
            self.ready.push(slot);
        } else {
            state.set(current | cancel);
        }
    }

    /// The part of this owner that each thread can change.
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) fn shared(&self) -> &Arc<Shared> {
        &self.shared
    }

    /// Asks the CPU to load the entry and the memory of the task in `slot`, which a poll reads next.
    fn prefetch(&self, slot: u32) {
        if let (Some(entry), Some(memory)) = (self.entries.get(slot as usize), self.memory.get(slot as usize)) {
            crate::prefetch::lines(entry, size_of::<Cell<Option<Entry>>>());
            let memory = memory.get();
            (memory.prefetch)(memory.start);
        }
    }

    /// Whether a task waits in the local ready queue.
    pub(super) fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    /// The scheduling choice: the next ready task that came before the count `end`, first in,
    /// first out.
    fn next_ready(&self, end: u32) -> Option<u32> {
        self.ready.pop_before(end)
    }

    /// Polls the queued task in `slot`, or drops it at this poll boundary if a cancel was
    /// requested.
    fn poll_slot(&self, slot: u32) {
        let (Some(state), Some(cell)) = (self.state.get(slot as usize), self.entries.get(slot as usize)) else {
            return;
        };
        let Some(mut task) = cell.take() else {
            return;
        };
        let current = state.get();
        // The task leaves the queue, and its poll starts.
        state.set(current ^ (QUEUED | RUNNING));
        hook!(let id = TaskId {
            home: self.shared.number,
            slot,
            generation: current >> GENERATION_SHIFT,
        });
        if current & CANCELLED != 0 {
            let outcome = task.as_mut().end(End::Cancelled);
            hook!(end(id, crate::hook::Ended::Cancelled));
            return self.finish(slot, task, outcome);
        }
        #[cfg(all(
            any(linux_kernel, target_os = "macos", target_os = "windows"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        self.polling.set(Some(slot));
        hook!(let outer = poll(id));
        let polled = catch_unwind(AssertUnwindSafe(|| {
            coop::with_budget(self.poll_budget.get(), || task.as_mut().poll())
        }));
        hook!(polled(id, outer));
        #[cfg(all(
            any(linux_kernel, target_os = "macos", target_os = "windows"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        self.polling.set(None);
        match polled {
            Ok(Poll::Pending) => {
                cell.set(Some(task));
                // A wake or a cancel on the home thread during the poll queues the task again. A
                // wake from another thread waits in the remote word for the harvest.
                let current = state.get();
                if current & (NOTIFIED | CANCELLED) == 0 {
                    state.set(current & !RUNNING);
                } else {
                    state.set((current & !(RUNNING | NOTIFIED)) | QUEUED);
                    self.ready.push(slot);
                }
            }
            Ok(Poll::Ready(outcome)) => {
                hook!(end(id, crate::hook::Ended::Completed));
                self.finish(slot, task, outcome);
            }
            Err(payload) => {
                let outcome = task.as_mut().end(End::Panicked(payload));
                hook!(end(id, crate::hook::Ended::Panicked));
                self.finish(slot, task, outcome);
            }
        }
    }

    /// Ends the task in `slot`: frees its storage, its charge, and its slot, wakes a waiting spawn,
    /// and then shows its `outcome` to its join handle.
    fn finish(&self, slot: u32, entry: Entry, outcome: Option<Staged>) {
        self.end(slot);
        drop(entry);
        // The slot is free before its reservation is, so each reservation finds a free slot.
        self.free.borrow_mut().push(slot);
        self.shared.release_slot();
        self.live.update(|live| live - 1);
        self.waiting.wake_first();
        // A panic of the drop of an output that no join takes is contained.
        discard(outcome);
    }

    /// Gives the slot of a task that ends the next generation, in its state and in its remote
    /// word: each waker of the ended task then changes nothing.
    fn end(&self, slot: u32) {
        if let Some(state) = self.state.get(slot as usize) {
            let generation = (state.get() >> GENERATION_SHIFT) + 1;
            state.set(generation << GENERATION_SHIFT);
            self.shared.end(slot, generation);
        }
    }

    /// One turn: takes the remote-ready list, and polls each task that was ready when the turn
    /// started. Gives `false` if no task was ready. A task that a poll wakes waits for the next
    /// turn. Each loop iteration turns, mostly with no task, so the look at the queue and the list
    /// is inline.
    #[inline(always)]
    fn turn(&self) -> bool {
        if self.ready.is_empty() && !self.shared.has_remote() {
            return false;
        }
        self.turn_tasks()
    }

    /// The work of [`Local::turn`] for a queue or a list with a slot.
    #[inline(never)]
    fn turn_tasks(&self) -> bool {
        self.shared.harvest(|slot, cancel| {
            if let Some(state) = self.state.get(slot as usize) {
                self.schedule(state, slot, if cancel { CANCELLED } else { 0 });
            }
        });
        let end = self.ready.tail.get();
        let mut polled = false;
        while let Some(slot) = self.next_ready(end) {
            self.poll_slot(slot);
            polled = true;
        }
        polled
    }

    /// The end of a loop iteration: drives `home` when work is `owed` or ready, and else parks it
    /// and drives it after the wait, so the next turn polls the tasks of its completions. Work is
    /// ready when a timer is `due`, a task is in the local queue, or `woken` (the remote-ready list
    /// or the root flag of the loop). With nothing ready, the drive enters no kernel, and the wait
    /// submits the pushed work in its one entry. Gives whether a drive is owed for the next
    /// iteration.
    fn settle<P: Park>(&self, home: &mut P, due: bool, owed: bool, woken: impl Fn() -> bool) -> Result<bool, P::Error> {
        let ready = due || self.has_ready() || woken();
        let next = if ready { Next::Work } else { Next::Wait };
        let more = if owed || ready { home.drive(self, next)? } else { false };
        // The drive clears the wake descriptor. A push or a root wake that came before the clear is
        // in the list or the flag, so this look after the drive sees it, and a later one signals
        // the descriptor again.
        if ready || more || woken() {
            return Ok(more);
        }
        home.park(self, self.until())?;
        home.drive(self, Next::Wait)
    }

    /// Gives the owner `timers`, driven on `clock`, in place of its storage before.
    pub(super) fn use_timers(&self, timers: Timers, clock: NativeClock) -> Result<(), TimeError> {
        if timers.domain() != clock.domain() {
            return Err(TimeError::DomainMismatch);
        }
        let before = self.timers.replace(Some((timers, clock)));
        // The drop of the storage before closes it: each of its timers gives `Closed`.
        drop(before);
        Ok(())
    }

    /// Fires the due timers, at most `TIMERS_PER_TURN`. Gives `true` if more timers are due.
    fn fire_timers(&self) -> bool {
        // The turn wakes the tasks of the timers, and the storage stays borrowed in its place
        // meanwhile: a waker that makes a timer gets a refusal (`timer()`). No other borrow is
        // active here: each one ends in its call, and `use_timers` cannot run during `block_on`.
        let mut timers = self.timers.borrow_mut();
        let Some((timers, clock)) = timers.as_mut() else {
            return false;
        };
        // A storage with no waiting timer needs no read of the clock: `timer()` brings it to the
        // clock before its next insert.
        if timers.next_turn().is_none() {
            return false;
        }
        // No mismatch: `use_timers` checked that the clock is on the domain of the storage.
        timers.turn(clock.now(), TIMERS_PER_TURN).unwrap_or(false)
    }

    /// The next turn of the timers that has work, or `None` with no waiting timer. It is at most
    /// the deadline of the next timer and the coarsening of the storage after it.
    #[cfg_attr(
        not(any(
            target_os = "macos",
            target_os = "ios",
            all(any(linux_kernel, windows), any(target_arch = "x86_64", target_arch = "aarch64"))
        )),
        expect(
            clippy::uninhabited_references,
            reason = "with no native clock, `NativeClock` has no value, so no owner holds timers and the read never runs"
        )
    )]
    fn until(&self) -> Option<Until> {
        let timers = self.timers.borrow();
        let (timers, clock) = timers.as_ref()?;
        Some(Until::new(timers.next_turn()?, *clock))
    }

    /// Close once, even if the movable pool still needs more turns.
    fn cancel_all(&self) {
        if self.closed.replace(true) {
            return;
        }
        // A closed inbox can already have cancelled factories that never reached a task slot.
        self.cancelled.update(|queued| queued + self.live.get());
        if self.live.get() == 0 {
            return;
        }
        for ((slot, entry), state) in (0..).zip(self.entries.iter()).zip(self.state.iter()) {
            let live = entry.take();
            if live.is_some() {
                // A cancel takes the remote word, also on the home thread, as the model has it.
                self.shared.wake(slot, state.get() >> GENERATION_SHIFT, true);
            }
            entry.set(live);
        }
    }

    /// Drops each live task with no outcome, after the owner failed. A join of such a task gives
    /// `OwnerFailed`.
    fn fail_all(&self) {
        // A destructor that spawns gets its future back.
        self.closed.set(true);
        // The harvest clears the listed bit of each slot that it takes.
        self.shared.harvest(|_, _| {});
        for (slot, entry) in (0..).zip(self.entries.iter()) {
            if let Some(entry) = entry.take() {
                self.end(slot);
                // The slot is free before the drop closes the channel of the join handle.
                self.free.borrow_mut().push(slot);
                self.shared.release_slot();
                self.live.update(|live| live - 1);
                // A panic of the drop of one future does not stop the drop of the others.
                discard(entry);
            }
        }
        // Each slot is free, also a slot that a drop woke before its own end.
        self.ready.clear();
        self.closed.set(false);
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
        let mut cx = Context::from_waker(&self.root);
        let mut poll_root = true;
        // A poll or a drive since the last drive can leave work for the home, such as a close that
        // a drop recorded, so the home turns before the owner parks.
        let mut owed = true;
        let output = loop {
            if poll_root || self.shared.take_root() {
                poll_root = false;
                owed = true;
                let polled = coop::with_budget(self.poll_budget.get(), || root.as_mut().poll(&mut cx));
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
            owed |= self.turn();
            let due = self.fire_timers();
            owed = self.settle(home, due, owed, || self.shared.has_remote() || self.shared.root_woken())?;
        };
        self.cancel_all();
        owed = true;
        while self.live.get() > 0 {
            owed |= self.turn();
            let due = self.fire_timers();
            // The turn can end the last task, and then nothing would end the park.
            owed = self.settle(home, due, owed, || self.shared.has_remote() || self.live.get() == 0)?;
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
    previous_home: *const Shared,
    #[cfg(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    previous_owner: *const Local,
    pub(super) ended: bool,
}

impl Enter {
    pub(super) fn new(local: &Rc<Local>) -> Self {
        let previous = super::CURRENT.with(|current| current.replace(Some(Rc::clone(local))));
        let previous_home = super::HOME.with(|home| home.replace(Arc::as_ptr(&local.shared)));
        #[cfg(all(
            any(linux_kernel, target_os = "macos", target_os = "windows"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        let previous_owner = super::OWNER.with(|owner| owner.replace(Rc::as_ptr(local)));
        Self {
            local: Rc::clone(local),
            previous,
            previous_home,
            #[cfg(all(
                any(linux_kernel, target_os = "macos", target_os = "windows"),
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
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
        #[cfg(all(
            any(linux_kernel, target_os = "macos", target_os = "windows"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        super::OWNER.with(|owner| owner.set(self.previous_owner));
        let previous = self.previous.take();
        super::CURRENT.with(|current| current.replace(previous));
        // No later turn of this owner sends the messages of a wake that came after its last turn,
        // such as a wake from the drop of the root.
        #[cfg(all(
            any(linux_kernel, target_os = "macos", target_os = "windows"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        self.local.interrupt_outbox();
    }
}
