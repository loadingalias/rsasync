//! The part of a local owner that each thread can change: the remote word of each task slot, the
//! remote-ready list, and the flag of the root future. The slot word of the movable pool, which
//! `pool` keeps, is here too.
//!
//! # The remote word of a local slot
//!
//! The owner keeps the state of each local task in cells that only its thread changes
//! (`owner::Local`), so a wake on the home thread, a poll, and the end of a poll change no atomic
//! word. Another thread changes only the remote word of the slot. It holds the generation of the
//! task above `GENERATION_SHIFT`, and four bits: `LISTED` (the slot has one entry in the
//! remote-ready list, or the wake that set the bit pushes it next), `WOKEN` (a wake from another
//! thread waits for the harvest of the owner), `CANCEL` (a cancel waits for that harvest), and `NEW`
//! (another thread spawned the task, which the harvest starts).
//! Only the owner changes the generation. Each change of the word is a read-modify-write, so the
//! changes have one total order:
//!
//! - A wake from another thread, and a cancel from any thread, is one compare-exchange, which also
//!   checks the generation. It sets `WOKEN`, and `CANCEL` for a cancel. If `LISTED` was clear, it
//!   sets it, and the waker then pushes the slot. A waker of an ended task changes nothing. A wake
//!   that finds its bits set still exchanges the word: a load alone would not publish what the
//!   thread wrote before the wake, and the poll that the earlier wake started could miss it.
//! - A spawn from another thread takes a free slot, puts the task in it, and sets `NEW` and `WOKEN` in the
//!   same way.
//! - The harvest of the owner takes the list, and starts at its oldest slot. For each slot, it reads the
//!   link, and then clears the four bits and reads them in one read-modify-write. A slot with `WOKEN` gets
//!   the wake of its home, with its cancel. A wake after the clear lists the slot again, so it can write the
//!   link only after the harvest read it.
//! - The end of a task gives the word the next generation, and clears `WOKEN` and `CANCEL`, in one
//!   read-modify-write. It keeps `LISTED`: the entry of the slot can still be in the list, or its
//!   push can follow. A wake or a spawn of the next task in the slot then sets only its other bits, and the
//!   harvest of that entry finds them. An entry with no `WOKEN`, or of a free slot, changes no task.
//!
//! The design model checks this protocol (`models/task-lifecycle`).
//!
//! # The slot word of the movable pool
//!
//! The word of a slot of the pool holds the generation of its task above `GENERATION_SHIFT`, and
//! four bits: `SCHEDULED` (the task has one entry in a ready queue), `RUNNING` (a worker polls it),
//! `NOTIFIED` (a wake came during the poll), and `CANCEL` (a cancel was requested). Each change of
//! the word is a read-modify-write, so the changes have one total order:
//!
//! - A wake or a cancel from any thread is one compare-exchange, which also checks the generation.
//!   A waker of an ended task, whose slot holds a later generation, changes nothing. A wake of an
//!   idle task sets `SCHEDULED`, and the waker that set it pushes the one queue entry. A wake during
//!   a poll sets `NOTIFIED`, and the end of the poll schedules the task again. A wake that finds its
//!   bit set exchanges the word too, as in the remote word.
//! - The start of a poll changes `SCHEDULED` to `RUNNING` in one change, with `Acquire`, so the
//!   poller sees the state that the last poll left. It reads `CANCEL` in the same change: a
//!   cancelled task is dropped there, before its poll.
//! - The end of a poll clears `RUNNING`, with `Release`, and reads `NOTIFIED` and `CANCEL` in the
//!   same change. If either is set, it sets `SCHEDULED` again. Thus a wake or a cancel that comes
//!   during a poll is never lost, and the future never drops during its poll.
//! - The end of a task changes the word to the next generation with no bit.
//!
//! A load and a separate store would let a compare-exchange of another thread come between them.
//! A stale waker could then change the word of the next task, so each change is one
//! read-modify-write, as the design model requires.
//!
//! # The remote-ready list
//!
//! The list is a stack of slots, linked by one `next` index for each slot. The bit `LISTED` gives
//! each slot at most one entry, so the list needs no allocation and has a fixed bound. A push
//! is a compare-exchange of the head with `Release`, and the pusher signals the home when the list
//! was empty: one signal for each batch. The owner takes the whole list with one swap with
//! `Acquire`. A push after that swap finds the list empty, so it signals the home. A signal stays
//! until the home takes it, so a park or a wait after the push returns.
//!
//! # The signal of the home
//!
//! The signal is the native one of the home and of the sender:
//!
//! - The home itself sends no signal. Its owner looks at the list and the root flag before it
//!   parks or waits.
//! - A home with no ring parks its thread, and the signal unparks it.
//! - A home with a driver waits in the queue of the driver, and the signal writes its wake descriptor. The
//!   signal of a home that runs makes no system call (`driver::Shared::wake`).
//!
//! The owner of `block_on` gets its ring at its first operation that needs one, while a wake from
//! another thread can run. A wake that reads no ring unparks the thread, which then does not park
//! again. So the owner sets the ring, and then takes the list and the root flag with a
//! read-modify-write before it waits in the ring (`Shared::set_ring`). A push or a root wake before
//! that read-modify-write is in the order of the list or of the flag before it, so the owner sees
//! it. A push or a root wake after it reads its `Release` with `Acquire`, so it sees the ring. The
//! cell of the ring (`late`) publishes it with `Release`, so a wake that finds it with no such
//! order also sees it whole. When the owner ends, it detaches the ring: a kept waker then holds no
//! descriptor of it, and a later wake does nothing.

use core::cell::Cell;
use core::ptr;
use core::task::RawWakerVTable;

use super::Target;
#[cfg(local_io)]
use super::late::{Late, Read};
use super::table::{self, END, Owner, Slot, SlotRef, TAGS, Table};
use crate::capacity::Permit;
use crate::sync::{
    atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    const_fn, thread, unpark,
};
#[cfg(local_io)]
use crate::{driver, sync::Arc};

/// In a slot word of the pool: the task has one entry in a ready queue.
#[cfg(any(all(test, loom), movable_io))]
const SCHEDULED: u64 = 1;
/// In a slot word of the pool: a worker polls the task.
#[cfg(any(all(test, loom), movable_io))]
const RUNNING: u64 = 1 << 1;
/// In a slot word of the pool: a wake came during the poll.
#[cfg(any(all(test, loom), movable_io))]
const NOTIFIED: u64 = 1 << 2;
/// In a slot word of the pool and in a remote word: a cancel of the task was requested.
pub(super) const CANCEL: u64 = 1 << 3;
/// In a remote word: the slot has one entry in the remote-ready list, or its push follows.
const LISTED: u64 = 1;
/// In a remote word: a wake from another thread waits for the harvest.
pub(super) const WOKEN: u64 = 1 << 1;
/// In a remote word: another thread spawned the task, which did not start yet.
pub(super) const NEW: u64 = 1 << 2;
/// In a slot word of the movable pool: a task holds the slot. The close of the pool cancels each
/// such task, whatever its generation.
#[cfg(any(all(test, loom), movable_io))]
const LIVE: u64 = 1 << 4;
/// In a slot word of the movable pool: the close of the pool requested the cancel.
#[cfg(any(all(test, loom), movable_io))]
const CLOSING: u64 = 1 << 5;
/// The generation is above these bits, in a slot word, a remote word, and the state of a local
/// slot.
pub(super) const GENERATION_SHIFT: u32 = 8;

/// The native signal of the home of an owner: it ends the park or the wait of the home.
pub(super) struct Home {
    /// The thread of the owner, which parks while the owner has no ring.
    thread: thread::Thread,
    /// The ring of the driver of the owner, which the owner sets one time and detaches when it
    /// ends, so a kept waker holds no descriptor of it.
    #[cfg(local_io)]
    ring: Late<driver::Shared>,
}

impl Home {
    /// The home of an owner on `thread`, which waits in `ring` if it has one.
    pub(super) fn new(thread: thread::Thread, #[cfg(local_io)] ring: Option<Arc<driver::Shared>>) -> Self {
        Self {
            thread,
            #[cfg(local_io)]
            ring: Late::new(ring),
        }
    }

    /// Whether this is the home of an owner on this thread.
    #[cfg(local_io)]
    pub(super) fn is_here(&self) -> bool {
        self.thread.id() == thread::current().id()
    }
}

/// The part of a local owner that a task waker keeps.
pub(super) struct Shared {
    pub(super) table: Table<Self>,
    /// The first slot in the remote-ready list, or `END`.
    remote: AtomicU32,
    /// A push to an empty list uses the same signal as a wake of the root.
    pub(super) root: crate::memory::Arc<RootRef>,
    /// The charge of this part of the owner, which a waker can keep after the owner drops.
    _charge: Permit,
}

static WAKER: RawWakerVTable = table::wakers::<Shared>();

impl Owner for Shared {
    /// The state of the task, which only the home changes ([`owner`](super::owner)).
    type Own = Cell<u64>;

    const WAKER: &'static RawWakerVTable = &WAKER;

    fn table(&self) -> &Table<Self> {
        &self.table
    }

    /// Wakes the task on the home thread through the cells of the owner, and from another thread through the remote
    /// word of the slot.
    fn wake(&self, slot: &Slot<Self>, tag: u64) {
        hook!(wake(crate::hook::TaskId {
            home: self.table.number,
            slot: slot.index,
            generation: tagged(&slot.word, tag),
        }));
        #[cfg(local_io)]
        if super::at_home(self, |local| local.wake(slot, tag)) {
            return;
        }
        self.request(slot, WOKEN, |generation| generation % TAGS == tag);
    }

    /// A cancel on the home thread takes the remote word too.
    fn cancel(&self, slot: &Slot<Self>, generation: u64) {
        self.request(slot, WOKEN | CANCEL, |current| current == generation);
    }

    fn target(slot: SlotRef<Self>, generation: u64) -> Target {
        Target::Local(slot, generation)
    }
}

impl Shared {
    const_fn! {
        pub(super) fn new(table: Table<Self>, root: crate::memory::Arc<RootRef>, charge: Permit) -> Self {
            Self {
                table,
                remote: AtomicU32::new(END),
                root,
                _charge: charge,
            }
        }
    }

    /// Gives the home its ring, the first time the owner needs one. The next turn of the owner then
    /// takes the list and the root flag before it waits in the ring.
    #[cfg(local_io)]
    pub(super) fn set_ring(&self, home: Arc<driver::Shared>) {
        self.root.home.ring.set(home);
        // Ordering: `Release`, with no change of a value. Each later push and wake of the root reads
        // the list or the flag through its read-modify-write, in the release sequence of these
        // changes, so it sees the ring. Thus the takes of the owner need no `Release`, and they skip
        // an empty list and a clear flag.
        self.remote.fetch_or(0, Ordering::Release);
        self.root.woken.fetch_or(false, Ordering::Release);
    }

    /// Detaches the ring of the home when its owner ends: each later wake does nothing.
    #[cfg(local_io)]
    pub(super) fn detach_ring(&self) {
        self.root.home.ring.detach();
    }

    /// Signals the root of this worker when work arrives from another thread.
    #[cfg(any(all(test, loom), local_io))]
    pub(super) fn wake_root(&self) {
        crate::memory::Wake::wake(&*self.root);
    }

    /// Sets the bits of `flags` in the remote word of `slot`, when it `names` the generation of the task, and lists the
    /// slot: the next harvest of the owner reads them.
    pub(super) fn request(&self, slot: &Slot<Self>, flags: u64, names: impl Fn(u64) -> bool) {
        // Ordering: `AcqRel`. `Release` orders the event of the wake before the harvest, which clears the
        // bits with `Acquire`. `Acquire` reads the release of that clear, so the link that the push below
        // writes comes after the read of the link by the harvest.
        let before = slot.word.try_update(Ordering::AcqRel, Ordering::Relaxed, |word| {
            names(word >> GENERATION_SHIFT).then_some(word | flags | LISTED)
        });
        if before.is_ok_and(|before| before & LISTED == 0) {
            self.push(slot);
        }
    }

    /// Pushes `slot` to the remote-ready list, and signals the home if the list was empty.
    fn push(&self, slot: &Slot<Self>) {
        // Ordering: `Relaxed`: the compare-exchange below reads the latest head.
        let mut head = self.remote.load(Ordering::Relaxed);
        loop {
            // Ordering: `Relaxed`: the release of the change of the head publishes the link.
            slot.next.store(head, Ordering::Relaxed);
            // Ordering: `AcqRel`. `Release` publishes the link and the change of the remote word
            // to the owner, which takes the list with `Acquire`. `Acquire` reads the release of
            // `set_ring` in the release sequence of the list, so the push sees the ring.
            match self
                .remote
                .compare_exchange_weak(head, slot.index, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => head = actual,
            }
        }
        if head == END {
            self.root.signal();
        }
    }

    /// Whether the remote-ready list has a slot. Only the owner calls it, before it parks: a push
    /// that it does not see found the list empty, and that push signals the home.
    pub(super) fn has_remote(&self) -> bool {
        // Ordering: `Relaxed`: the harvest takes the list with `Acquire`.
        self.remote.load(Ordering::Relaxed) != END
    }

    /// Takes each slot of the remote-ready list, the oldest first, clears its remote word, and gives the slot and the
    /// bits to `each`. Only the owner calls it, at each turn, so the look at an empty list is inline.
    #[inline(always)]
    pub(super) fn harvest(&self, each: impl FnMut(&Slot<Self>, u64)) {
        // An empty list needs no read-modify-write, which waits for each earlier store of this
        // thread. A push that the look misses found the list empty, so it signals the home, and
        // the next turn takes it.
        if self.has_remote() {
            self.take_list(each);
        }
    }

    /// The work of [`Shared::harvest`] for a list with a slot.
    #[inline(never)]
    fn take_list(&self, mut each: impl FnMut(&Slot<Self>, u64)) {
        // Ordering: `Acquire` reads the release of each push. `set_ring` publishes the ring.
        let mut head = self.remote.swap(END, Ordering::Acquire);
        let mut oldest = END;
        // Ordering: `Relaxed` for each link: the swap above read the release of its push. The slot stays listed until
        // the clear below, so no push changes the link before it.
        while head != END {
            let link = &self.table[head].next;
            let next = link.load(Ordering::Relaxed);
            link.store(oldest, Ordering::Relaxed);
            (oldest, head) = (head, next);
        }
        while oldest != END {
            let slot = &self.table[oldest];
            oldest = slot.next.load(Ordering::Relaxed);
            // Ordering: `AcqRel`. `Acquire` reads the release of each wake that set a bit, so the
            // poll of the task sees its event. `Release` orders the read of the link above before
            // the push of a later wake, which reads this clear with `Acquire`.
            let bits = slot.word.fetch_and(!(LISTED | WOKEN | CANCEL | NEW), Ordering::AcqRel);
            each(slot, bits);
        }
    }
}

/// Ends the task of a remote word, which gets the next generation, `generation`, and no wake or cancel. It keeps
/// `LISTED`, which the harvest of its entry clears. Each waker of the ended task then changes nothing.
pub(super) fn end_local(word: &AtomicU64, generation: u64) {
    // Ordering: `Relaxed`: the end publishes no data. The change is a read-modify-write: a
    // wake between a load and a store would be lost in the order of the word, and its
    // listing with it.
    word.update(Ordering::Relaxed, Ordering::Relaxed, |word| {
        (generation << GENERATION_SHIFT) | (word & LISTED)
    });
}

/// The generation of the task of a slot word or of a remote word, or of its next task if the slot is free. Only the
/// thread that holds the slot calls it.
#[cfg(any(all(test, loom), local_io))]
pub(super) fn generation(word: &AtomicU64) -> u64 {
    // Ordering: `Relaxed`: only the caller changes the generation, and the take of the slot read the end of its last
    // task.
    word.load(Ordering::Relaxed) >> GENERATION_SHIFT
}

#[cfg(any(all(test, loom), movable_io))]
/// Starts a new task in a free slot word of the movable pool: it is scheduled and live, and its
/// spawn pushes its first entry.
pub(super) fn start_live(word: &AtomicU64) {
    // Ordering: `Relaxed`: the push of the entry publishes it. The word of a free slot has one writer, the spawn that
    // took the slot, because a stale wake changes no word with no `LIVE`. A fence of the spawn orders this store before
    // its read of the close (`pool`).
    word.store(word.load(Ordering::Relaxed) | SCHEDULED | LIVE, Ordering::Relaxed);
}

#[cfg(any(all(test, loom), movable_io))]
/// Requests the cancel of the live task of a slot word of the movable pool, whatever its
/// generation, as `wake` does with a cancel. Gives `None` if the slot is free or the cancel was
/// requested before, and else whether the task was idle: the caller then pushes its entry.
pub(super) fn cancel_live(word: &AtomicU64) -> Option<bool> {
    // Ordering: as in `wake`. The fences of the spawn and of the close order the start of each task that
    // the close must see before the load of this change (`pool`).
    word.try_update(Ordering::AcqRel, Ordering::Relaxed, |word| {
        (word & (LIVE | CANCEL) == LIVE).then_some(word | signal(word) | CANCEL | CLOSING)
    })
    .ok()
    .map(|before| before & (RUNNING | SCHEDULED) == 0)
}

/// Whether a task holds the slot of a slot word of the movable pool.
#[cfg(any(all(test, loom), movable_io))]
pub(super) fn live(word: &AtomicU64) -> bool {
    // Ordering: `Acquire` reads the start of the task.
    word.load(Ordering::Acquire) & LIVE != 0
}

/// The bit that a wake sets in a slot word of the pool.
#[cfg(any(all(test, loom), movable_io))]
const fn signal(word: u64) -> u64 {
    if word & RUNNING != 0 { NOTIFIED } else { SCHEDULED }
}

/// Whether the close of the pool requested the cancel of the task of a slot word. Only the poller
/// calls it, after its poll start found the cancel.
#[cfg(any(all(test, loom), movable_io))]
pub(super) fn closing(word: &AtomicU64) -> bool {
    // Ordering: `Relaxed`: the poll start read the change that set the bit, which no change clears
    // before the end of the task.
    word.load(Ordering::Relaxed) & CLOSING != 0
}

/// The word change of a wake of the live task whose generation has `tag` ([`TAGS`]). Gives `true` if the task was
/// idle: the caller then pushes its one entry to a queue. A free slot, and a task with another tag, do not change.
#[cfg(any(all(test, loom), movable_io))]
pub(super) fn wake_tagged(word: &AtomicU64, tag: u64) -> bool {
    signal_if(word, 0, |word| {
        word & LIVE != 0 && (word >> GENERATION_SHIFT) % TAGS == tag
    })
}

/// The word change of a cancel request for the task of `generation`, as [`wake_tagged`]. A task of another
/// generation does not change.
#[cfg(any(all(test, loom), movable_io))]
pub(super) fn cancel(word: &AtomicU64, generation: u64) -> bool {
    signal_if(word, CANCEL, |word| word >> GENERATION_SHIFT == generation)
}

/// Sets the bit of a wake and `flag` in a slot word that `names` the task, and gives whether the task was idle.
#[cfg(any(all(test, loom), movable_io))]
fn signal_if(word: &AtomicU64, flag: u64, names: impl Fn(u64) -> bool) -> bool {
    // Ordering: `AcqRel`: the change orders the event of the wake before the next poll, which starts with
    // `Acquire`, and it reads the end of the last poll.
    word.try_update(Ordering::AcqRel, Ordering::Relaxed, |word| {
        names(word).then_some(word | signal(word) | flag)
    })
    .is_ok_and(|before| before & (RUNNING | SCHEDULED) == 0)
}

/// The newest generation of a slot word that has `tag`, for the hook.
#[cfg(all(feature = "hook", local_io))]
pub(super) fn tagged(word: &AtomicU64, tag: u64) -> u64 {
    let now = generation(word);
    now - (now % TAGS + TAGS - tag) % TAGS
}

#[cfg(any(all(test, loom), movable_io))]
/// Starts a poll of the scheduled task of a slot word. Gives `true` if a cancel was requested: the
/// poller then drops the future, and does not poll it.
pub(super) fn poll_start(word: &AtomicU64) -> bool {
    // Ordering: `Acquire` reads the release of the end of the last poll and of each wake. The task
    // is scheduled and not running, so the change clears one bit and sets the other.
    let old = word.fetch_xor(SCHEDULED | RUNNING, Ordering::Acquire);
    old & CANCEL != 0
}

#[cfg(any(all(test, loom), movable_io))]
/// Ends a poll that gave `Pending`. Gives `true` if a wake or a cancel came during the poll: the
/// task is then scheduled again, and the poller pushes its entry to a queue.
pub(super) fn poll_end(word: &AtomicU64) -> bool {
    // Ordering: `Relaxed` for the first load, as in `wake`.
    let mut current = word.load(Ordering::Relaxed);
    loop {
        let again = current & (NOTIFIED | CANCEL) != 0;
        let mut next = current & !(RUNNING | NOTIFIED);
        if again {
            next |= SCHEDULED;
        }
        // Ordering: `Release` orders the poll before the next wake, which reads this change.
        match word.compare_exchange_weak(current, next, Ordering::Release, Ordering::Relaxed) {
            Ok(_) => return again,
            Err(actual) => current = actual,
        }
    }
}

#[cfg(any(all(test, loom), movable_io))]
/// Ends the task of a slot word: the slot is free, with the next generation. Each waker of the
/// ended task then changes nothing.
pub(super) fn end(word: &AtomicU64) {
    // Ordering: `Relaxed` for the first load, as in `wake`.
    let mut current = word.load(Ordering::Relaxed);
    loop {
        let next = ((current >> GENERATION_SHIFT) + 1) << GENERATION_SHIFT;
        // Ordering: `Release` orders the end of the task before a later read of the word. The
        // change is a read-modify-write: a wake between a load and a store would be lost in the
        // order of the word, and it could then change the next task.
        match word.compare_exchange_weak(current, next, Ordering::Release, Ordering::Relaxed) {
            Ok(_) => return,
            Err(actual) => current = actual,
        }
    }
}

/// The signal of the root future of `block_on`. A kept root waker needs no task table.
pub(super) struct RootRef {
    pub(super) home: Home,
    woken: AtomicBool,
    _charge: Permit,
}

impl RootRef {
    pub(super) fn new(home: Home, charge: Permit) -> Self {
        Self {
            home,
            woken: AtomicBool::new(false),
            _charge: charge,
        }
    }

    /// Ends the park or the wait of the home, after a push to an empty list or a wake of the root.
    fn signal(&self) {
        if ptr::eq(super::HOME.with(Cell::get), self) {
            return;
        }
        #[cfg(local_io)]
        match self.home.ring.with(|home| home.wake()) {
            Read::Empty => unpark(&self.home.thread),
            // A detached home has no owner that waits.
            Read::Value(()) | Read::Detached => {}
        }
        #[cfg(not(local_io))]
        unpark(&self.home.thread);
    }

    /// Takes the flag of the root future. Gives `true` if it was woken.
    pub(super) fn take(&self) -> bool {
        // A clear flag needs no read-modify-write. A wake that the look misses signals the home,
        // as a push does. Ordering: `Acquire` reads the release of the wake. `set_ring` publishes
        // the ring.
        self.is_woken() && self.woken.swap(false, Ordering::Acquire)
    }

    /// Whether the root future was woken, and no poll took the flag yet.
    pub(super) fn is_woken(&self) -> bool {
        // Ordering: `Relaxed`: the owner takes the flag with `Acquire` before it polls the root.
        self.woken.load(Ordering::Relaxed)
    }
}

impl crate::memory::Wake for RootRef {
    /// Wakes the root future of `block_on`. Only the wake that sets the flag signals the home.
    fn wake(&self) {
        // Ordering: `AcqRel`. `Release` orders the event of the wake before the poll of the root,
        // which takes the flag with `Acquire`. `Acquire` reads the release of `set_ring`, as a push
        // does, so the wake sees the ring.
        if !self.woken.swap(true, Ordering::AcqRel) {
            self.signal();
        }
    }
}
