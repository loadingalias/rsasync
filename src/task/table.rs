//! The task slots of an owner, which is a local owner or the movable pool: the wakers and the handles of its
//! tasks, and the lists of its free slots.
//!
//! # The waker of a task
//!
//! The waker of a task is the address of its slot. The alignment of a slot leaves the low bits of that
//! address free, and they hold the low bits of the generation of the task. So a spawn makes no waker, and
//! a wake reads one cache line. A waker of an ended task finds another tag, or no live task. After 64
//! tasks in one slot, it can wake the task there with its tag: a wake with no event, which each future permits.
//!
//! A clone of a waker, and a cancel handle, count in `holders` of the slot. The memory of the slots lives
//! until the owner and each of them ended: an owner that drops leaves one count of itself for each slot
//! that something still holds, and the last holder gives it back.
//!
//! # The free slots
//!
//! Each thread that polls tasks has a stock of free slots, and the other threads share as many more. A spawn takes a
//! slot from the stock of its thread, and an end gives it back there. A thread with an empty stock takes up to `BATCH`
//! slots of another one. So a thread that spawns and ends its own tasks changes no line of another thread. The memory
//! of the slots comes in groups, at the first use of each one.
//!
//! # Admission and close
//!
//! Each stock counts the spawns that took a slot and the tasks that ended. A spawn counts its start, makes a `SeqCst`
//! fence, and reads the closed flag. The close sets the flag, makes a `SeqCst` fence, and then reads the slots and the
//! counts. The two fences have one order, so the close sees the start, or the spawn finds the close and gives its slot
//! back. The owner ends when each start has its end.

use alloc::boxed::Box;
use core::alloc::AllocError;
use core::mem::ManuallyDrop;
use core::ptr::{self, NonNull};
use core::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

use super::cell::Entry;
use super::owner::End;
use super::{Reason, Target};
use crate::memory::{GROUP, Groups, items};
use crate::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering, fence};
use crate::sync::{Arc, UnsafeCell, pause};

/// The number of the tags of a waker: the low bits of the generation that it holds.
pub(super) const TAGS: u64 = 64;
/// The link that ends a list of slots.
pub(super) const END: u32 = u32::MAX;
/// The slots that a thread takes at most from the stock of another one.
const BATCH: u32 = 32;

/// A thread that takes or gives back a slot.
#[derive(Clone, Copy)]
pub(super) enum Taker {
    /// A thread that polls tasks, which has its stock alone.
    Polls(u32),
    /// Another thread. Its number spreads such threads over their stocks.
    #[cfg(any(all(test, loom), local_io))]
    Other(u32),
}

/// The owner of a table of slots.
pub(super) trait Owner: Sized + 'static {
    /// What only this owner keeps in a slot.
    type Own: Default;
    /// The functions of its wakers, at one address, so that two wakers of one task are equal.
    const WAKER: &'static RawWakerVTable;
    fn table(&self) -> &Table<Self>;
    /// Wakes the live task of `slot` whose generation has `tag`.
    fn wake(&self, slot: &Slot<Self>, tag: u64);
    /// Requests the cancel of the task of `generation` in `slot`.
    fn cancel(&self, slot: &Slot<Self>, generation: u64);
    /// The cancel handle of the task of `generation` in the slot of `slot`.
    fn target(slot: SlotRef<Self>, generation: u64) -> Target;
}

/// A task slot. The alignment puts each on a cache line of its own, so the threads that poll two tasks
/// change two lines.
#[repr(C, align(64))]
pub(super) struct Slot<O: Owner> {
    /// The part of the state of the task that other threads change ([`slot`](super::slot)).
    pub(super) word: AtomicU64,
    /// The wakers and the cancel handles of the tasks of this slot, and one for the owner.
    holders: AtomicU64,
    /// The task. The thread that holds the slot is its one accessor: the spawn, from its take of the free
    /// slot to its start, and then the thread that polls it, or that schedules it, up to the push of its
    /// entry. The slot word orders each change of holder.
    task: UnsafeCell<Option<Entry>>,
    /// The owner, whose table holds this slot.
    owner: *const O,
    pub(super) own: O::Own,
    /// The next slot in a remote-ready list.
    pub(super) next: AtomicU32,
    /// The next slot in a list of free slots, or in the ready list of a local owner.
    pub(super) link: AtomicU32,
    pub(super) index: u32,
}

#[expect(
    unsafe_code,
    clippy::non_send_fields_in_send_ty,
    reason = "the task has one accessor at a time, the holder of its slot"
)]
// SAFETY: a task goes to another thread only when its future is `Send`, or before the first poll of its factory, which
// is `Send`. The pointer names the memory that holds the slot.
unsafe impl<O: Owner> Send for Slot<O> {}

#[expect(unsafe_code, reason = "the task has one accessor at a time, the holder of its slot")]
// SAFETY: the task is accessed only through `run`, `put` and `task`, whose callers hold the slot. `own` is atomic, or
// only the thread of a local owner uses it. The rest is atomic or never changes.
unsafe impl<O: Owner> Sync for Slot<O> {}

impl<O: Owner> Slot<O> {
    const ALIGNED: () = assert!(align_of::<Self>() as u64 == TAGS, "the tag of a waker fits the address");

    fn new(owner: *const O, index: u32) -> Self {
        const { Self::ALIGNED };
        Self {
            word: AtomicU64::new(0),
            holders: AtomicU64::new(1),
            task: UnsafeCell::new(None),
            owner,
            own: O::Own::default(),
            next: AtomicU32::new(END),
            link: AtomicU32::new(END),
            index,
        }
    }

    #[expect(unsafe_code, reason = "a slot is in the memory of its owner")]
    pub(super) const fn owner(&self) -> &O {
        // SAFETY: the table of the owner holds this slot, so the owner lives.
        unsafe { &*self.owner }
    }

    /// Puts `task` in the slot.
    ///
    /// # Safety
    ///
    /// The caller holds the slot.
    #[expect(unsafe_code, reason = "the caller is the one accessor of the task")]
    pub(super) unsafe fn put(&self, task: Entry) {
        // SAFETY: the caller holds the slot, so no other access runs.
        self.task.with_mut(|place| unsafe { *place = Some(task) });
    }

    /// The task of the slot.
    ///
    /// # Safety
    ///
    /// The caller holds the slot.
    #[expect(unsafe_code, reason = "the caller is the one accessor of the task")]
    pub(super) unsafe fn task(&self) -> Option<Entry> {
        // SAFETY: the caller holds the slot, so no write runs.
        self.task.with(|task| unsafe { *task })
    }

    /// Polls the task of `generation` with a poll budget of `units`, or ends it when its cancel was `cancelled` to this
    /// poll boundary. `units` then has what the poll left. Gives the task when it ended: the caller frees the slot, and
    /// then shows the outcome ([`Entry::show`]).
    ///
    /// # Safety
    ///
    /// The caller holds the slot, whose task did not end.
    #[expect(unsafe_code, reason = "the caller is the one accessor of the task")]
    pub(super) unsafe fn run(&self, generation: u64, cancelled: bool, units: &mut u32) -> Poll<Entry> {
        hook!(let id = TaskId {
            home: self.owner().table().number,
            slot: self.index,
            generation,
        });
        // SAFETY: the contract of the caller.
        let task = unsafe { self.task() }.expect("a scheduled slot holds its task");
        let end = if cancelled {
            Some(End::Cancelled)
        } else {
            hook!(let outer = poll(id));
            let polled = self.with_waker(generation, |waker| {
                crate::coop::with_budget(*units, || {
                    // SAFETY: the contract of the caller.
                    let polled = unsafe { task.poll(&mut Context::from_waker(waker)) };
                    *units = crate::coop::left().unwrap_or(*units);
                    polled
                })
            });
            hook!(polled(id, outer));
            match polled {
                Ok(Poll::Pending) => return Poll::Pending,
                Ok(Poll::Ready(())) => None,
                Err(payload) => Some(End::Panicked(payload)),
            }
        };
        hook!(end(
            id,
            match &end {
                None => crate::hook::Ended::Completed,
                Some(End::Panicked(_)) => crate::hook::Ended::Panicked,
                Some(_) => crate::hook::Ended::Cancelled,
            }
        ));
        if let Some(end) = end {
            // SAFETY: the contract of the caller, and the poll gave no output.
            unsafe { task.end(end) };
        }
        Poll::Ready(task)
    }

    /// Calls `f` with the waker of the task of `generation`, which has no count: `f` borrows it.
    #[expect(unsafe_code, reason = "the slot outlives the borrow of the waker")]
    fn with_waker<R>(&self, generation: u64, f: impl FnOnce(&Waker) -> R) -> R {
        let tag = (generation % TAGS) as usize;
        let data = ptr::from_ref(self).cast::<()>().map_addr(|address| address | tag);
        // SAFETY: the functions of the table keep the contract of a waker while the slot lives, and the borrow of
        // `self` outlives the one of `f`. The waker does not drop, so it gives no count back.
        let waker = ManuallyDrop::new(unsafe { Waker::from_raw(RawWaker::new(data, O::WAKER)) });
        f(&waker)
    }

    /// The slot of a task of an owner of this type, and the tag of the task, when `waker` is the waker of one.
    #[cfg(local_io)]
    #[expect(unsafe_code, reason = "a waker keeps its slot")]
    #[inline]
    pub(super) fn of(waker: &Waker) -> Option<(&Self, u64)> {
        // SAFETY: only `with_waker` and `clone` of a slot of this type make a waker with this table.
        ptr::eq(waker.vtable(), O::WAKER).then(|| unsafe { parts(waker.data()) })
    }

    /// Whether no waker and no cancel handle holds the slot. Then no other thread uses it.
    pub(super) fn is_alone(&self) -> bool {
        // Ordering: `Acquire` reads the last use of each holder.
        self.holders.load(Ordering::Acquire) == 1
    }
}

/// The slot and the tag of the data of a waker.
///
/// # Safety
///
/// `data` is of a waker of a slot of `O`, which lives.
#[expect(unsafe_code, reason = "a waker keeps its slot")]
#[inline]
unsafe fn parts<'a, O: Owner>(data: *const ()) -> (&'a Slot<O>, u64) {
    let tag = data.addr() as u64 % TAGS;
    let slot = data.map_addr(|address| address & !(align_of::<Slot<O>>() - 1));
    // SAFETY: the contract of the caller.
    (unsafe { &*slot.cast() }, tag)
}

/// The functions of the wakers of the tasks of `O`.
#[expect(
    unsafe_code,
    reason = "each function gets the data of a waker that lives, which keeps its slot"
)]
pub(super) const fn wakers<O: Owner>() -> RawWakerVTable {
    RawWakerVTable::new(
        |data| {
            // SAFETY: the data is of a waker that lives.
            let _count = ManuallyDrop::new(SlotRef::<O>::new(unsafe { parts(data) }.0));
            RawWaker::new(data, O::WAKER)
        },
        |data| {
            // SAFETY: the data is of a waker that lives.
            let (slot, tag) = unsafe { parts::<O>(data) };
            // The count of the waker ends after the wake.
            let _count = SlotRef(NonNull::from(slot));
            slot.owner().wake(slot, tag);
        },
        |data| {
            // SAFETY: the data is of a waker that lives.
            let (slot, tag) = unsafe { parts::<O>(data) };
            slot.owner().wake(slot, tag);
        },
        // SAFETY: the data is of a waker that lives.
        |data| drop(SlotRef::<O>(NonNull::from(unsafe { parts(data) }.0))),
    )
}

/// One count of a slot: of a cancel handle, or of a waker.
pub(super) struct SlotRef<O: Owner>(NonNull<Slot<O>>);

impl<O: Owner> SlotRef<O> {
    /// Adds one count to `slot`.
    pub(super) fn new(slot: &Slot<O>) -> Self {
        // Ordering: `Relaxed`: the borrow keeps the slot. The count has 64 bits, so it cannot overflow.
        slot.holders.fetch_add(1, Ordering::Relaxed);
        Self(NonNull::from(slot))
    }

    #[expect(unsafe_code, reason = "the count keeps the slot")]
    const fn slot(&self) -> &Slot<O> {
        // SAFETY: the slots live until each count ended.
        unsafe { self.0.as_ref() }
    }

    /// Requests the cancel of the task of `generation`.
    pub(super) fn cancel(&self, generation: u64) {
        let slot = self.slot();
        slot.owner().cancel(slot, generation);
    }

    /// The index of the slot.
    #[cfg(all(test, movable_io, not(loom)))]
    pub(super) const fn index(&self) -> u32 {
        self.slot().index
    }
}

impl<O: Owner> Clone for SlotRef<O> {
    fn clone(&self) -> Self {
        Self::new(self.slot())
    }
}

impl<O: Owner> Drop for SlotRef<O> {
    #[expect(unsafe_code, reason = "the last holder gives back the count that the owner left")]
    fn drop(&mut self) {
        let owner = self.slot().owner;
        // Ordering: `Release` orders each use before the free, and the fence of the last one reads it.
        if self.slot().holders.fetch_sub(1, Ordering::Release) == 1 {
            fence(Ordering::Acquire);
            // SAFETY: the owner dropped, and it left one count of itself for the last holder of this slot.
            drop(unsafe { Arc::from_raw(owner) });
        }
    }
}

#[expect(unsafe_code, reason = "each use of a slot through its count is atomic")]
// SAFETY: a `SlotRef` changes only the atomic parts of the slot.
unsafe impl<O: Owner> Send for SlotRef<O> {}

#[expect(unsafe_code, reason = "each use of a slot through its count is atomic")]
// SAFETY: as for `Send`.
unsafe impl<O: Owner> Sync for SlotRef<O> {}

/// The free slots of one thread that polls tasks, or of some of the other threads, and the counts of their tasks.
#[repr(align(128))]
struct Stock {
    /// A list of free slots: a slot in the low half, or `END`, and in the high half a tag that each change adds one to,
    /// so a head that came back is not the head that a pop read.
    free: AtomicU64,
    /// The spawns that took a slot here.
    started: AtomicU64,
    /// The tasks that ended here, and the spawns that gave their slot back.
    ended: AtomicU64,
}

/// The slot in the head of a list of free slots.
#[expect(clippy::cast_possible_truncation, reason = "the low half of the head is the slot")]
const fn first(head: u64) -> u32 {
    head as u32
}

/// The head after a change of `head` to `slot`.
const fn changed(head: u64, slot: u32) -> u64 {
    (((head >> 32) + 1) << 32) | slot as u64
}

/// The slots of an owner.
pub(super) struct Table<O: Owner> {
    slots: Groups<Slot<O>>,
    count: u32,
    /// The first of the slots that no task used yet.
    fresh: AtomicU32,
    /// The stock of each thread that polls tasks, and then as many for the other threads.
    stocks: Box<[Stock]>,
    /// The owner admits no task.
    closed: AtomicBool,
    /// The number of the owner in the identity of each of its tasks for the hook.
    #[cfg(all(feature = "hook", local_io))]
    pub(super) number: u64,
}

impl<O: Owner> Table<O> {
    /// A table of `count` free slots, for `threads` threads that poll tasks.
    pub(super) fn new(count: u32, threads: u32) -> Result<Self, AllocError> {
        Ok(Self {
            slots: Groups::new(count)?,
            count,
            fresh: AtomicU32::new(0),
            stocks: items(2 * threads, |_| Stock {
                free: AtomicU64::new(u64::from(END)),
                started: AtomicU64::new(0),
                ended: AtomicU64::new(0),
            })?,
            closed: AtomicBool::new(false),
            #[cfg(all(feature = "hook", local_io))]
            number: crate::hook::home(),
        })
    }

    /// The memory of a table with each of its slots.
    pub(super) const fn size(count: u32, threads: u32) -> u64 {
        Groups::<Slot<O>>::size(count) + size_of::<Stock>() as u64 * (2 * threads as u64)
    }

    /// The stock of `thread`.
    fn stock(&self, thread: Taker) -> usize {
        match thread {
            Taker::Polls(index) => index as usize,
            #[cfg(any(all(test, loom), local_io))]
            Taker::Other(number) => {
                let threads = self.stocks.len() / 2;
                threads + number as usize % threads
            }
        }
    }

    /// Adds one to `count` of the stock of `thread`.
    fn count(count: &AtomicU64, thread: Taker) {
        // Ordering: `Release` orders the start of each task before its end, and the end before the exit of the owner
        // (`is_idle`).
        match thread {
            Taker::Polls(_) => count.store(count.load(Ordering::Relaxed) + 1, Ordering::Release),
            #[cfg(any(all(test, loom), local_io))]
            Taker::Other(_) => _ = count.fetch_add(1, Ordering::Release),
        }
    }

    /// Takes a free slot of `owner`, whose table this is, for a spawn on `thread`: from its own stock, then a new slot
    /// of the last group, whose memory is there, then from another stock, and then the first slot of a new group.
    /// It refuses with `NoSlot` only when each slot had a task or a spawn at one time.
    pub(super) fn take(&self, owner: &Arc<O>, thread: Taker) -> Result<&Slot<O>, Reason> {
        let own = self.stock(thread);
        let stock = &self.stocks[own];
        let mut round = 0;
        let slot = loop {
            if let Some((slot, _)) = self.pop(stock, 1) {
                break slot;
            }
            // Ordering: `Relaxed`: a hint.
            let within = !self.fresh.load(Ordering::Relaxed).is_multiple_of(GROUP);
            if within && let Some(slot) = self.new_slot(owner)? {
                break slot;
            }
            // Each thread starts at another stock of a thread that polls tasks, because the tasks end there.
            let (before, from) = self.stocks.split_at((own + 1) % (self.stocks.len() / 2));
            if let Some((slot, last)) = from.iter().chain(before).find_map(|other| self.pop(other, BATCH)) {
                if slot.index != last.index {
                    // The other slots stay here for the next spawns.
                    self.push(stock, &self[slot.link.load(Ordering::Relaxed)], last);
                }
                break slot;
            }
            if let Some(slot) = self.new_slot(owner)? {
                break slot;
            }
            // Ordering: `Acquire`: the starts come before the ends here, so their difference is at most the number of
            // the slots that were in use between the two reads.
            let started = self.sum(|stock| &stock.started);
            if started.saturating_sub(self.sum(|stock| &stock.ended)) >= u64::from(self.count) {
                return Err(Reason::NoSlot);
            }
            // Another thread is between two steps of a spawn or of an end, and it has slots in its hand.
            pause(round);
            round += 1;
        };
        Self::count(&stock.started, thread);
        Ok(slot)
    }

    /// Gives back `slot`, whose task ended or did not start. The count comes first, so a spawn that finds no free slot
    /// waits for this push.
    pub(super) fn give(&self, slot: &Slot<O>, thread: Taker) {
        let stock = &self.stocks[self.stock(thread)];
        Self::count(&stock.ended, thread);
        self.push(stock, slot, slot);
    }

    /// Takes the next slot that no task used yet, or `None` when each one was used.
    fn new_slot(&self, owner: &Arc<O>) -> Result<Option<&Slot<O>>, Reason> {
        // Ordering: `Relaxed`: the exchange gives each new slot to one spawn. Its `Release` publishes the memory to a
        // close.
        let mut fresh = self.fresh.load(Ordering::Relaxed);
        while fresh < self.count {
            let slot = (self.slots)
                .reach(fresh, |index| Slot::new(Arc::as_ptr(owner), index))
                .ok_or(Reason::Allocation)?;
            match (self.fresh).compare_exchange_weak(fresh, fresh + 1, Ordering::Release, Ordering::Relaxed) {
                Ok(_) => return Ok(Some(slot)),
                Err(now) => fresh = now,
            }
        }
        Ok(None)
    }

    /// Takes the first slots of the list of `stock` with one exchange, at most `most`. Gives the first and the last
    /// one, which their links connect.
    fn pop(&self, stock: &Stock, most: u32) -> Option<(&Slot<O>, &Slot<O>)> {
        // Ordering: `Acquire` reads the push of each slot of the list.
        let mut head = stock.free.load(Ordering::Acquire);
        while first(head) != END {
            let slot = &self[first(head)];
            // Ordering: `Relaxed`: the `Acquire` of the head read the push of each link. Links that another thread
            // changed meanwhile fail the exchange, because the tag changed.
            let (mut last, mut next) = (slot, slot.link.load(Ordering::Relaxed));
            for _ in 1..most {
                if next == END {
                    break;
                }
                last = &self[next];
                next = last.link.load(Ordering::Relaxed);
            }
            // Ordering: `Acquire`, as above, for the next head.
            match (stock.free).compare_exchange_weak(head, changed(head, next), Ordering::Acquire, Ordering::Acquire) {
                Ok(_) => return Some((slot, last)),
                Err(now) => head = now,
            }
        }
        None
    }

    /// Pushes the slots from `slot` to `last`, which their links connect, to the list of `stock`.
    fn push(&self, stock: &Stock, slot: &Slot<O>, last: &Slot<O>) {
        // Ordering: `Relaxed`: the exchange reads the latest head.
        let mut head = stock.free.load(Ordering::Relaxed);
        loop {
            // Ordering: `Relaxed`: the release of the exchange publishes the links and the ends of the tasks to the
            // next pop.
            last.link.store(first(head), Ordering::Relaxed);
            match (stock.free).compare_exchange_weak(
                head,
                changed(head, slot.index),
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(now) => head = now,
            }
        }
    }

    fn sum(&self, count: fn(&Stock) -> &AtomicU64) -> u64 {
        self.stocks
            .iter()
            .map(|stock| count(stock).load(Ordering::Acquire))
            .sum()
    }

    /// Whether no slot has a task or a spawn.
    pub(super) fn is_idle(&self) -> bool {
        // Ordering: `Acquire`: the ends come before the starts, so no task was there between the two reads when they
        // are equal.
        self.sum(|stock| &stock.ended) == self.sum(|stock| &stock.started)
    }

    /// Admits no task from now. Each spawn that did not start before gives its slot back.
    pub(super) fn close(&self) {
        // Ordering: `AcqRel`: `Acquire` for a second close. The fence is in the module docs.
        self.closed.swap(true, Ordering::AcqRel);
        fence(Ordering::SeqCst);
    }

    /// Whether the table admits no task.
    #[cfg(any(all(test, loom), local_io))]
    pub(super) fn is_closed(&self) -> bool {
        // Ordering: `Acquire`: a later spawn sees what the close published before it.
        self.closed.load(Ordering::Acquire)
    }

    /// Whether a spawn that took a slot came too late, and gives it back.
    #[cfg(any(all(test, loom), local_io))]
    pub(super) fn is_late(&self) -> bool {
        // Ordering: the fence is in the module docs.
        fence(Ordering::SeqCst);
        self.is_closed()
    }

    /// Each slot that a spawn took one time or more.
    pub(super) fn used(&self) -> impl Iterator<Item = &Slot<O>> {
        // Ordering: `Acquire` reads the memory of each slot.
        (0..self.fresh.load(Ordering::Acquire)).map(|index| &self[index])
    }

    /// Ends the hold of `owner` of each of its slots, at its drop, when no task remains.
    pub(super) fn leave(owner: &Arc<O>) {
        for slot in owner.table().used().filter(|slot| !slot.is_alone()) {
            let count = Arc::clone(owner);
            // Ordering: `Release`, and `Acquire` for the last one, as the count of an `Arc`.
            if slot.holders.fetch_sub(1, Ordering::AcqRel) != 1 {
                // The last holder of the slot gives this count back.
                let _count = Arc::into_raw(count);
            }
        }
    }
}

impl<O: Owner> core::ops::Index<u32> for Table<O> {
    type Output = Slot<O>;

    #[inline(always)]
    fn index(&self, index: u32) -> &Slot<O> {
        &self.slots[index]
    }
}
