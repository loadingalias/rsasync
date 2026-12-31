//! A pool of slots that return to their home with no allocation, no lock, and no epoch.

use alloc::alloc::Global;
use alloc::boxed::Box;
use alloc::vec::Vec;
use core::alloc::{Allocator, Layout};
use core::fmt;
#[cfg(feature = "std")]
use core::marker::PhantomData;
use core::num::NonZeroU32;
use core::ptr::NonNull;
use core::task::Waker;

use super::{Backing, Hook, Release};
use crate::capacity::{Budget, Exhausted, Permit};
use crate::memory::try_box;
use crate::sync::UnsafeCell;
use crate::sync::atomic::{AtomicU32, AtomicU64, Ordering, fence};

/// The index of no slot: the end of a list of slots. A pool has at most `u32::MAX` slots, so no
/// slot has this index.
const NONE: u32 = u32::MAX;

/// The bits of the head word of the return stack that hold the index of its first slot.
const FIRST: u64 = 0xFFFF_FFFF;

/// The mark of the head word that a wait of the home sets: the next return clears it in its
/// compare-exchange, and wakes the waker of the pool. A return with no wait does no more work.
const ARMED: u64 = 1 << 63;

/// The mark of the head word that tells that the waker cell holds a waker: the home sets it with
/// [`ARMED`], and the return that clears `ARMED` takes the waker and then clears it. The cell is
/// the home's only while the mark is clear.
const HELD: u64 = 1 << 62;

/// The mark of the head word that the drop of the pool sets. A later return pushes nothing: it
/// ends its use of the pool.
const CLOSED: u64 = 1 << 61;

/// The home of a pool that is not a [`LocalPool`]: no thread has this identity.
const MOVES: usize = 0;

/// A bounded pool of slots of one size, which it charges to a budget for its whole life.
///
/// The pool takes its memory and its charge when it is made. The charge is each allocation of the
/// pool: its slots, an entry of 12 bytes for each slot, and its shared state. The slots take the
/// slot count times the rounded slot size, which is the slot size rounded up to the slot
/// alignment. The charge includes the idle slots. The budget gets it back when the memory of the
/// pool is freed, after the pool and each slot drop.
///
/// [`acquire`](Self::acquire) gives a free slot as a [`Backing`], with no allocation. The slot is
/// exclusive: only that backing writes it. The backing can become a [`Lease`](super::Lease) whose
/// views count in the slot, so the lease needs no allocation either. When the last backing, lease,
/// or view of a slot drops, on any thread, the slot returns to the pool with no allocation and no
/// lock, and a later `acquire` can give it again. No slot waits for an epoch.
///
/// The owner of the pool is the home of its slots: only it acquires, through `&mut self`. A slot
/// that drops, on any thread, goes onto the return stack of the pool with one compare-exchange.
/// When the home has no free slot, an acquire takes the whole stack with one read-modify-write. It
/// gives the slot that came back last first, so a busy pool reuses slots whose memory is still in
/// the cache. A pool can move to another thread with its owner. A pool that stays on one thread,
/// such as the pool of a thread-per-core worker, is a [`LocalPool`]: its returns on that thread
/// use no atomic operation.
///
/// A home that finds no free slot can wait for a return: [`arm`](Self::arm) gives the next
/// return, on any thread, a waker to wake one time. A return with no armed wait does no more work.
///
/// ```
/// # extern crate rstypes as rsasync;
/// use core::alloc::Layout;
/// use core::num::{NonZeroU32, NonZeroU64};
///
/// use rsasync::buffer::{Buffer, BufferMut, Lease, Pool, PoolEmpty, WriteLoan};
/// use rsasync::capacity::Budget;
///
/// let budget = Budget::new(NonZeroU64::new(1024 * 1024).unwrap());
/// // 2 slots of 4000 bytes, aligned to 4096 bytes: the pool charges 2 rounded slots, and its
/// // entries and shared state.
/// let slot = Layout::from_size_align(4000, 4096).unwrap();
/// let mut pool = Pool::new(&budget, NonZeroU32::new(2).unwrap(), slot).unwrap();
/// assert!(budget.available() < 1024 * 1024 - 2 * 4096);
///
/// // A receive fills a slot. Its lease and views need no allocation.
/// let mut loan = WriteLoan::new(pool.acquire().unwrap());
/// loan.fill_from(b"HEAD:BODY");
/// let lease = Lease::from(loan.into_inner());
/// let body = lease.view(5..).unwrap();
/// drop(lease);
///
/// // The view keeps its slot, so one slot is free.
/// let other = pool.acquire().unwrap();
/// assert_eq!(pool.acquire().unwrap_err(), PoolEmpty);
///
/// // A view can drop on a different thread. Then its slot returns to the pool.
/// std::thread::spawn(move || assert_eq!(body.bytes(), b"BODY")).join().unwrap();
/// let again = pool.acquire().unwrap();
/// assert_eq!((again.capacity(), again.allocation_size()), (4000, 4096));
/// # drop((other, again));
/// ```
pub struct Pool {
    /// The shared state. The pool keeps it until its drop, which frees it when no slot is in use.
    shared: NonNull<Shared>,
    /// The budget and the slot layout of a pool in the global allocator, for
    /// [`acquire_extra`](Self::acquire_extra).
    extra: Option<(Budget, Layout)>,
}

/// The memory and the slots of a pool. Its pool frees it, or the last slot that returns after the
/// drop of the pool ([`end`]). No slot holds a count of it.
struct Shared {
    arena: NonNull<u8>,
    /// The rounded slot size: the distance from one slot to the next.
    stride: usize,
    /// The slot size that the caller asked for: the capacity of each backing.
    capacity: usize,
    /// The count of the owners of each slot that a clone made.
    ///
    /// The first owner of a slot, the backing that `acquire` gives, counts nothing while it has no
    /// clone ([`SlotRef::alone`]), so its drop reads no count. Its first clone counts it and itself.
    /// Thus a free slot counts 0, and `acquire` writes nothing here.
    counts: Box<[AtomicU64]>,
    /// The next slot after each slot on the return stack or on the free list of the home, or
    /// [`NONE`] at the end. A slot is on one list at most, so a link has one writer at a time.
    links: Box<[AtomicU32]>,
    /// The return stack: the index of its first slot in the [`FIRST`] bits, or [`NONE`], and the
    /// marks [`ARMED`], [`HELD`], and [`CLOSED`]. Each change of it is a read-modify-write, so the
    /// home that reads it with `Acquire` reads each return in the stack.
    head: AtomicU64,
    /// The waker of the wait of the home, while [`HELD`] is set.
    waker: UnsafeCell<Option<Waker>>,
    /// The first free slot of the home, or [`NONE`]. The link of each free slot names the next one.
    /// Only the home uses it: through `&mut Pool`, and in a return on the thread of a [`LocalPool`].
    free: UnsafeCell<u32>,
    /// The thread of a [`LocalPool`] (`crate::sync::thread`), or [`MOVES`].
    #[cfg(feature = "std")]
    home: usize,
    /// After the drop of the pool: the uses of the pool that the drop counted, less the uses that
    /// ended, modulo 2^64. An end can come before the count, so the sum is 0 only after the last
    /// use.
    uses: AtomicU64,
    /// The owner of the arena, whose drop frees it. Fields drop in order, so the charge of the pool
    /// ends after the arena is freed.
    _owner: Box<dyn Arena>,
    /// The charge of the pool.
    _charge: Permit,
}

/// The owner of the memory of the slots of a pool ([`Pool::with_arena`]): one block that the owner
/// charged, and frees in its drop. For example, a memory map of direct-I/O buffers that keeps its
/// charge while `munmap` refuses. The pool drops the owner one time, after the pool and each slot
/// drop, on the thread of the last drop.
///
/// # Safety
///
/// [`memory`](Self::memory) gives the same block at each call, valid for reads and writes until
/// the drop of the owner, and no other code uses the block.
#[expect(unsafe_code, reason = "the pool writes the block that the owner gives")]
pub unsafe trait Arena: Send + 'static {
    /// The block of the slots.
    fn memory(&self) -> NonNull<[u8]>;
}

/// The arena of [`Pool::new_in`]: a block of `allocator`, which gets it back at the drop.
struct Allocated<A: Allocator> {
    allocator: A,
    block: NonNull<[u8]>,
    layout: Layout,
}

#[expect(unsafe_code, reason = "the allocator gave the block for this owner alone")]
// SAFETY: the block is one allocation of `allocator`, which only this owner frees.
unsafe impl<A: Allocator + Send + 'static> Arena for Allocated<A> {
    fn memory(&self) -> NonNull<[u8]> {
        self.block
    }
}

#[expect(unsafe_code, reason = "the block is a pointer that only this owner uses")]
// SAFETY: the owner uses the block only to free it, with its allocator, which is `Send`.
unsafe impl<A: Allocator + Send> Send for Allocated<A> {}

impl<A: Allocator> Drop for Allocated<A> {
    #[expect(unsafe_code, reason = "the pool frees its arena after its last use")]
    fn drop(&mut self) {
        // SAFETY: `allocator` gave `block` with `layout`. The last use of the pool drops the owner,
        // so no slot is in use now.
        unsafe { self.allocator.deallocate(self.block.cast(), self.layout) };
    }
}

impl Shared {
    /// The number of slots on the list that starts at `slot`.
    fn list_len(&self, mut slot: u32) -> usize {
        let mut len = 0;
        while slot != NONE {
            // The pool puts a slot on a list only when the slot is on no list.
            assert!(len < self.links.len(), "a list of the slots of a pool has a cycle");
            len += 1;
            // Ordering: `Relaxed`: the home took each slot of the list with `Acquire`.
            slot = self.links[slot as usize].load(Ordering::Relaxed);
        }
        len
    }
}

/// The slot that the head word `head` names first.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the first slot is the low 32 bits of the head word"
)]
#[inline]
const fn first(head: u64) -> u32 {
    head as u32
}

/// Returns slot `index` of the pool at `pool`, on any thread, with no lock and no allocation. On
/// the thread of a [`LocalPool`], it pushes the slot onto the free list of the home with no atomic
/// operation. Else it pushes the slot onto the return stack ([`push`]).
///
/// # Safety
///
/// The caller is the last owner of the slot, which is in use, and nothing uses the slot after
/// this call.
#[expect(
    unsafe_code,
    reason = "a slot in use keeps its pool: the drop of the pool counts it, so the pool lives until it ends"
)]
#[inline(always)]
unsafe fn give_back(pool: NonNull<Shared>, index: u32) {
    #[cfg(feature = "std")]
    {
        // SAFETY: the slot is in use, so the pool is not freed. The reference is not used after
        // this return.
        let shared = unsafe { pool.as_ref() };
        if shared.home != MOVES
            // Ordering: `Relaxed`: on the thread of a `LocalPool`, the home set `ARMED` and
            // `CLOSED` itself, so the load sees them. On another thread, the identity differs.
            && shared.head.load(Ordering::Relaxed) & (ARMED | CLOSED) == 0
            && shared.home == crate::sync::thread()
        {
            let link = &shared.links[index as usize];
            // SAFETY: this is the thread of a `LocalPool`, which stays on it, and only that thread
            // uses the free list. Each other use of the list is a short access that runs no other
            // code. A thread with the identity of an ended home finds the pool closed, or a leaked
            // pool that no other thread uses.
            return shared.free.with_mut(|free| unsafe {
                // Ordering: `Relaxed`: only this thread reads the free list.
                link.store(*free, Ordering::Relaxed);
                *free = index;
            });
        }
    }
    // SAFETY: as for this call.
    unsafe { push(pool, index) }
}

/// Pushes slot `index` onto the return stack of the pool at `pool`, with one compare-exchange,
/// which is its last access to the pool, unless it wakes the home or the pool closed. It is out
/// of line, so a return on the thread of a `LocalPool` keeps no stack frame.
///
/// # Safety
///
/// As for [`give_back`].
#[expect(
    unsafe_code,
    reason = "a slot in use keeps its pool: the drop of the pool counts it, so the pool lives until it ends"
)]
#[inline(never)]
unsafe fn push(pool: NonNull<Shared>, index: u32) {
    // SAFETY: the slot is in use, so the pool is not freed: the drop of the pool counts the slot.
    // The references cover only the head and the links, and none is used after the last access.
    let (head, link) = unsafe { (&(*pool.as_ptr()).head, &(&(*pool.as_ptr()).links)[index as usize]) };
    let mut seen = head.load(Ordering::Relaxed);
    loop {
        if seen & CLOSED != 0 {
            // SAFETY: the drop of the pool counted this slot in use, which ends here.
            return unsafe { end(pool) };
        }
        // Ordering: `Relaxed`: the compare-exchange publishes it.
        link.store(first(seen), Ordering::Relaxed);
        // The push keeps `HELD`, clears `ARMED`, and replaces the first slot. `CLOSED` is clear.
        let pushed = (seen & HELD) | u64::from(index);
        // Ordering: `Release` publishes each use of the slot, and its link, to the `Acquire` of the
        // home that takes the stack.
        match head.compare_exchange_weak(seen, pushed, Ordering::Release, Ordering::Relaxed) {
            Ok(_) => break,
            Err(now) => seen = now,
        }
    }
    if seen & ARMED != 0 {
        // SAFETY: this return cleared `ARMED` while `HELD` was set, so it holds the waker.
        unsafe { wake(pool) };
    }
}

/// Wakes the waker of the home one time, from the return that cleared [`ARMED`].
///
/// # Safety
///
/// The caller cleared `ARMED` while [`HELD`] was set, and holds the waker cell: the drop of the
/// pool counts it, so the pool lives until it clears `HELD`.
#[expect(
    unsafe_code,
    reason = "the return that clears `ARMED` holds the waker until it clears `HELD`"
)]
#[cold]
unsafe fn wake(pool: NonNull<Shared>) {
    // Ordering: `Acquire` reads the waker that the `Release` of the arm wrote, which the
    // compare-exchange read.
    fence(Ordering::Acquire);
    // SAFETY: the caller holds the waker cell, which keeps the pool, and the home writes the cell
    // only while `HELD` is clear. The references are not used after the clear of `HELD`.
    let (cell, head) = unsafe { (&(*pool.as_ptr()).waker, &(*pool.as_ptr()).head) };
    // SAFETY: only this return uses the cell until it clears `HELD`.
    let waker = cell.with_mut(|waker| unsafe { (*waker).take() });
    // Ordering: `Release` orders the take before the next write of the home, and before the free of
    // a closed pool.
    if head.fetch_and(!HELD, Ordering::Release) & CLOSED != 0 {
        // SAFETY: the drop of the pool counted the held waker, whose use ends here.
        unsafe { end(pool) };
    }
    if let Some(waker) = waker {
        waker.wake();
    }
}

/// Ends one use of the pool at `pool` that its drop counted. The last end frees the pool.
///
/// # Safety
///
/// The drop of the pool counted the use, and the caller uses the pool no more.
#[expect(unsafe_code, reason = "the last use of a closed pool frees it")]
unsafe fn end(pool: NonNull<Shared>) {
    // SAFETY: this use keeps the pool until its subtraction, after which the reference is not used.
    let uses = unsafe { &(*pool.as_ptr()).uses };
    // Ordering: as for an `Arc`. `Release` orders each use of the pool before its free, and the
    // `Acquire` fence of the last end orders all of them before the free.
    if uses.fetch_sub(1, Ordering::Release) == 1 {
        fence(Ordering::Acquire);
        // SAFETY: this was the last use of the closed pool.
        unsafe { free(pool) };
    }
}

/// Frees the pool at `pool`: its arena, its entries, its allocator, and its charge.
///
/// # Safety
///
/// The pool is closed, and nothing uses it after this call.
#[expect(unsafe_code, reason = "`Pool::new_in` leaked the box of the shared state")]
unsafe fn free(pool: NonNull<Shared>) {
    // SAFETY: `Pool::new_in` gave the pointer from `Box::leak`, and the caller is its last user.
    drop(unsafe { Box::from_raw(pool.as_ptr()) });
}

/// The result of [`Pool::arm`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub enum Arm {
    /// No slot is free. The pool wakes the waker one time: at the next return of a slot, on any
    /// thread, or at once when a return still holds the waker of an earlier wait.
    Armed,
    /// A slot is free: the next acquire gives it. The pool keeps no waker.
    Returned,
}

/// Why a call made no pool. It keeps no charge and no memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum PoolError {
    /// The slot size is zero, or the memory of the pool is too large for its allocations.
    Layout,
    /// The budget has fewer free units than the size of all of the slots.
    Budget(Exhausted),
    /// The allocator did not give the memory.
    Allocation,
}

impl fmt::Display for PoolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Layout => f.write_str("the slots of the pool have no valid layout"),
            Self::Budget(refused) => write!(f, "the budget cannot charge the pool: {refused}"),
            Self::Allocation => f.write_str("the allocator did not give the memory of the pool"),
        }
    }
}

impl core::error::Error for PoolError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Budget(exhausted) => Some(exhausted),
            Self::Layout | Self::Allocation => None,
        }
    }
}

/// A refusal to acquire: no slot of the pool is free. A refusal allocates nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolEmpty;

impl fmt::Display for PoolEmpty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("no slot of the pool is free")
    }
}

impl core::error::Error for PoolEmpty {}

impl Pool {
    /// Makes a pool of `slots` slots, each with the size and the alignment of `slot`. It charges
    /// each allocation of the pool to `budget` before it allocates: all of the slots at their
    /// rounded size, their entries, and its shared state.
    pub fn new(budget: &Budget, slots: NonZeroU32, slot: Layout) -> Result<Self, PoolError> {
        Self::global(budget, slots, slot, MOVES)
    }

    /// Makes a pool in the global allocator, for the home thread `home`.
    fn global(budget: &Budget, slots: NonZeroU32, slot: Layout, home: usize) -> Result<Self, PoolError> {
        let mut pool = Self::make(paid_by(budget), slots, slot, allocated(Global), home)?;
        pool.extra = Some((budget.clone(), slot));
        Ok(pool)
    }

    /// Makes a pool as [`new`](Self::new) does, with all of its slots in one block from
    /// `allocator`. For example, a pool of direct-I/O buffers takes its slots from an allocator
    /// that maps memory that a child process does not inherit.
    ///
    /// The pool gives the block back to `allocator` one time, after the pool and each slot drop, on
    /// the thread of the last drop. Until then it keeps `allocator` in a box, which it charges: a
    /// zero-sized allocator needs no allocation. The charge counts the layout of the slots, not a
    /// larger block that `allocator` gives.
    pub fn new_in<A: Allocator + Send + 'static>(
        budget: &Budget,
        slots: NonZeroU32,
        slot: Layout,
        allocator: A,
    ) -> Result<Self, PoolError> {
        Self::make(paid_by(budget), slots, slot, allocated(allocator), MOVES)
    }

    /// Makes a pool as [`new`](Self::new) does, with its slots in the block of `arena`, which
    /// charged that block itself: the pool charges only its entries, its shared state, and the box
    /// of `arena`. It drops `arena` one time, after the pool and each slot drop, on the thread of
    /// the last drop. A refusal drops `arena` at once.
    ///
    /// # Errors
    ///
    /// As for [`new`](Self::new), and [`PoolError::Layout`] for a block that is too small or
    /// that does not have the alignment of `slot`.
    pub fn with_arena<A: Arena>(budget: &Budget, slots: NonZeroU32, slot: Layout, arena: A) -> Result<Self, PoolError> {
        Self::make(paid_by(budget), slots, slot, charged(arena), MOVES)
    }

    /// Makes a pool of the slots that `own` gives, for the home thread `home`. `pay` gives the permit
    /// of the units of the pool. `own` gives the size of its owner and whether the pool charges the
    /// arena, and then the owner of an arena of the layout of the slots.
    fn make<F: FnOnce(Layout) -> Owned>(
        pay: impl FnOnce(u64) -> Result<Permit, PoolError>,
        slots: NonZeroU32,
        slot: Layout,
        (owner_size, charges_arena, own): (usize, bool, F),
        #[cfg_attr(
            not(feature = "std"),
            expect(unused_variables, reason = "without `std`, no pool knows its thread")
        )]
        home: usize,
    ) -> Result<Self, PoolError> {
        let count = slots.get();
        if slot.size() == 0 {
            return Err(PoolError::Layout);
        }
        // Each slot takes its rounded size, also the last slot. `repeat` adds no padding after its
        // last copy, so it gets the rounded layout.
        let (arena_layout, stride) = slot
            .pad_to_align()
            .repeat(count as usize)
            .map_err(|_| PoolError::Layout)?;
        // The entries of the slots: a count and a link, 12 bytes for each slot.
        let entries = [
            Layout::array::<AtomicU64>(count as usize),
            Layout::array::<AtomicU32>(count as usize),
        ];
        let charge = entries
            .iter()
            .try_fold(0_usize, |sum, entry| {
                entry.as_ref().ok().and_then(|entry| sum.checked_add(entry.size()))
            })
            .and_then(|entries| entries.checked_add(if charges_arena { arena_layout.size() } else { 0 }))
            .and_then(|size| size.checked_add(owner_size))
            .and_then(|size| size.checked_add(size_of::<Shared>()))
            .and_then(|size| u64::try_from(size).ok())
            .ok_or(PoolError::Layout)?;
        let charge = pay(charge)?;

        let counts = filled(count, |_| AtomicU64::new(0))?;
        // At first, each slot is free at the home, and the first slot comes first. No index is
        // `NONE`, so the next index of each slot but the last is a slot.
        let links = filled(count, |index| {
            AtomicU32::new(if index + 1 < count { index + 1 } else { NONE })
        })?;
        let owner = own(arena_layout)?;
        let arena = owner.memory().cast();

        // A refusal drops the shared state, which frees the arena and ends the charge.
        let shared = try_box(Shared {
            arena,
            stride,
            capacity: slot.size(),
            counts,
            links,
            head: AtomicU64::new(FIRST),
            waker: UnsafeCell::new(None),
            free: UnsafeCell::new(0),
            #[cfg(feature = "std")]
            home,
            uses: AtomicU64::new(0),
            _owner: owner,
            _charge: charge,
        })
        .map_err(|_| PoolError::Allocation)?;
        Ok(Self {
            shared: NonNull::from(Box::leak(shared)),
            extra: None,
        })
    }

    /// The shared state, which the pool keeps until its drop.
    #[inline]
    #[expect(unsafe_code, reason = "the pool frees its shared state only in its drop")]
    fn shared(&self) -> &Shared {
        // SAFETY: the pool frees its shared state, or lets the last slot free it, only in its drop.
        unsafe { self.shared.as_ref() }
    }

    /// The first free slot of the home, or [`NONE`].
    #[inline]
    #[expect(unsafe_code, reason = "only the home uses its free list")]
    fn free(&mut self) -> u32 {
        // SAFETY: only the home uses the list: the owner of `&mut Pool`, and a return on the thread
        // of a `LocalPool`. Each use is a short access that runs no other code.
        self.shared().free.with_mut(|free| unsafe { *free })
    }

    /// Makes `slot` the first free slot of the home.
    #[inline]
    #[expect(unsafe_code, reason = "only the home uses its free list")]
    fn set_free(&mut self, slot: u32) {
        // SAFETY: as in `free`.
        self.shared().free.with_mut(|free| unsafe { *free = slot });
    }

    /// Gives a free slot as an exclusive backing, with no allocation, or refuses if no slot is free.
    ///
    /// The backing has the capacity of the slot size, and the allocation size of the rounded slot
    /// size. None of its bytes are initialized.
    ///
    /// It is inline: a receive path, also in another crate, writes the backing in place.
    #[inline]
    pub fn acquire(&mut self) -> Result<Backing, PoolEmpty> {
        if self.free() == NONE {
            self.take_returned()?;
        }
        Ok(self.pop())
    }

    /// Gives a buffer that is not a slot, for a home that finds no free slot: one allocation with the
    /// layout of a slot. `pay` gets the budget of the pool and the units of the buffer, and gives
    /// their permit or refuses. After the last view of the buffer drops, its memory goes back to the
    /// allocator, and its units go back to the budget.
    ///
    /// Gives `None` when `pay` or the allocator refuses, and for a pool in memory of the caller
    /// ([`new_in`](Self::new_in), [`with_arena`](Self::with_arena)).
    ///
    /// ```
    /// # extern crate rstypes as rsasync;
    /// use core::alloc::Layout;
    /// use core::num::{NonZeroU32, NonZeroU64};
    ///
    /// use rsasync::buffer::Pool;
    /// use rsasync::capacity::Budget;
    ///
    /// let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
    /// let mut pool = Pool::new(&budget, NonZeroU32::MIN, Layout::new::<[u8; 1024]>()).unwrap();
    /// let slot = pool.acquire().unwrap();
    /// let free = budget.available();
    ///
    /// // The only slot is in use, so the budget pays for one more buffer until it drops.
    /// assert!(pool.acquire().is_err());
    /// let extra = pool.acquire_extra(|budget, units| budget.reserve(units).ok()).unwrap();
    /// assert!(budget.available() < free - 1024);
    /// drop(extra);
    /// assert_eq!(budget.available(), free);
    /// # drop(slot);
    /// ```
    pub fn acquire_extra(&self, pay: impl FnOnce(&Budget, u64) -> Option<Permit>) -> Option<Backing> {
        let (budget, slot) = self.extra.as_ref()?;
        let pay = |units| pay(budget, units).ok_or(PoolError::Allocation);
        // The buffer is the only slot of a pool that ends here, so its last view frees that pool.
        let mut pool = Self::make(pay, NonZeroU32::MIN, *slot, allocated(Global), MOVES).ok()?;
        pool.acquire().ok()
    }

    /// Takes the return stack as the free list of the home, or refuses when the stack is empty. It
    /// makes no backing: with a second place that makes one, each acquire wrote its backing to
    /// memory first.
    #[inline(never)]
    fn take_returned(&mut self) -> Result<(), PoolEmpty> {
        let head = &self.shared().head;
        // Ordering: `Relaxed`: an empty stack gives nothing to read.
        if first(head.load(Ordering::Relaxed)) == NONE {
            return Err(PoolEmpty);
        }
        // Ordering: `Acquire` reads the `Release` of each return in the stack: each change of the
        // head is a read-modify-write, so the returns form one release sequence.
        let taken = first(head.fetch_or(FIRST, Ordering::Acquire));
        self.set_free(taken);
        Ok(())
    }

    /// Gives the first free slot of the home as an exclusive backing. The home has a free slot.
    #[expect(unsafe_code, reason = "the backing owns its slot until its last count drops")]
    #[inline(always)]
    fn pop(&mut self) -> Backing {
        let index = self.free();
        let shared = self.shared();
        // Ordering: `Relaxed`: the home wrote the link, or took it from the stack with `Acquire`.
        let next = shared.links[index as usize].load(Ordering::Relaxed);
        // SAFETY: the slot is in the arena: its index is less than the slot count, and
        // `Layout::repeat` made the arena of the slot count times the stride, so the product fits.
        let ptr = unsafe { shared.arena.add((index as usize).unchecked_mul(shared.stride)) };
        let (capacity, stride) = (shared.capacity, shared.stride);
        self.set_free(next);
        let count = SlotRef {
            pool: self.shared,
            index,
            alone: AtomicU32::new(1),
        };
        let release = Release(Hook::Shared(super::Shared::Slot(count)));
        // SAFETY: the slot is `capacity` bytes in the arena, which stays allocated while the slot is
        // in use: the drop of the pool counts it. The pool gives a slot again only after its last
        // count drops, so only this backing uses it. The count of the backing drops on any thread:
        // the count and the return stack are atomic.
        unsafe { Backing::from_raw_parts(ptr, capacity, 0, stride, release) }
    }

    /// Whether `lease` is the only owner of a slot of this pool. A view can own the
    /// slot alone after all other views and writable parts drop. Move the lease straight
    /// into an operation that needs the whole slot. A new clone ends exclusivity.
    #[must_use]
    pub fn owns_exclusively(&self, lease: &mut super::Lease) -> bool {
        let super::Owner::Shared(super::Shared::Slot(slot)) = &lease.owner else {
            return false;
        };
        // The exclusive borrow rules out a first clone in progress. The exchange observes
        // the latest count and acquires the last release of any other owner.
        slot.pool == self.shared
            && (slot.alone.load(Ordering::Relaxed) == 1
                || self.shared().counts[slot.index as usize]
                    .compare_exchange(1, 1, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok())
    }

    /// Asks the next return of a slot, on any thread, to wake `waker` one time, when the home
    /// finds no free slot. Gives [`Arm::Returned`] when a slot is free: then the next acquire
    /// gives it. A later arm replaces the waker, and [`disarm`](Self::disarm) or a drop of the
    /// pool ends the wait. A return with no armed wait does no more work.
    ///
    /// ```
    /// # extern crate rstypes as rsasync;
    /// use core::alloc::Layout;
    /// use core::num::{NonZeroU32, NonZeroU64};
    /// use std::sync::Arc;
    /// use std::sync::atomic::{AtomicUsize, Ordering};
    /// use std::task::{Wake, Waker};
    ///
    /// use rsasync::buffer::{Arm, Pool};
    /// use rsasync::capacity::Budget;
    ///
    /// struct Count(AtomicUsize);
    /// impl Wake for Count {
    ///     fn wake(self: Arc<Self>) {
    ///         self.0.fetch_add(1, Ordering::Relaxed);
    ///     }
    /// }
    ///
    /// let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
    /// let mut pool = Pool::new(&budget, NonZeroU32::MIN, Layout::new::<[u8; 1024]>()).unwrap();
    /// let slot = pool.acquire().unwrap();
    /// let count = Arc::new(Count(AtomicUsize::new(0)));
    ///
    /// // The only slot is in use, so the home waits for its return.
    /// assert_eq!(pool.arm(&Waker::from(Arc::clone(&count))), Arm::Armed);
    /// std::thread::spawn(move || drop(slot)).join().unwrap();
    /// assert_eq!(count.0.load(Ordering::Relaxed), 1);
    /// assert!(pool.acquire().is_ok());
    /// ```
    #[expect(unsafe_code, reason = "the home writes the waker cell only while `HELD` is clear")]
    pub fn arm(&mut self, waker: &Waker) -> Arm {
        let (head, earlier) = self.unarm();
        if self.free() != NONE || first(head) != NONE {
            return Arm::Returned;
        }
        // A return holds the waker of an earlier wait, so the cell is not free. That return can
        // come before this arm, so the pool wakes the new waker at once.
        if head & (ARMED | HELD) == HELD {
            waker.wake_by_ref();
            return Arm::Armed;
        }
        let waker = earlier
            .filter(|earlier| earlier.will_wake(waker))
            .unwrap_or_else(|| waker.clone());
        let shared = self.shared();
        // SAFETY: `HELD` is clear, so no return uses the cell.
        shared.waker.with_mut(|cell| unsafe { *cell = Some(waker) });
        // Ordering: `Release` publishes the waker to the `Acquire` of the return that clears the
        // mark.
        let head = shared.head.fetch_or(ARMED | HELD, Ordering::Release);
        // A return before the mark wakes nothing, and its slot is on the stack.
        if first(head) != NONE {
            self.disarm();
            return Arm::Returned;
        }
        Arm::Armed
    }

    /// Ends the wait of [`arm`](Self::arm): a later return wakes nothing, and the pool drops its
    /// waker. A return that took the waker before the disarm still wakes it one time.
    pub fn disarm(&mut self) {
        drop(self.unarm());
    }

    /// Ends the wait of the home. Gives the head word before the end, and the waker that the home
    /// took back. A head word with [`HELD`] and no [`ARMED`] tells that a return holds the waker.
    #[expect(unsafe_code, reason = "the home that clears `ARMED` owns the waker cell again")]
    fn unarm(&mut self) -> (u64, Option<Waker>) {
        let shared = self.shared();
        // Ordering: `Acquire` reads the take of the waker by the return that cleared the mark,
        // before the home writes the cell.
        let head = shared.head.fetch_and(!ARMED, Ordering::Acquire);
        if head & ARMED == 0 {
            return (head, None);
        }
        // SAFETY: the home cleared `ARMED` while `HELD` was set, so no return uses the cell.
        let waker = shared.waker.with_mut(|cell| unsafe { (*cell).take() });
        // Ordering: `Relaxed`: only the home uses the cell from now on.
        shared.head.fetch_and(!HELD, Ordering::Relaxed);
        (head, waker)
    }
}

/// The charge of a pool to `budget`, for [`Pool::make`].
fn paid_by(budget: &Budget) -> impl FnOnce(u64) -> Result<Permit, PoolError> {
    |units| budget.reserve(units).map_err(PoolError::Budget)
}

/// The owner of an arena that [`Pool::make`] keeps, or the refusal of the pool.
type Owned = Result<Box<dyn Arena>, PoolError>;

/// The arena of `allocator` for [`Pool::make`]: the pool charges it.
fn allocated<A: Allocator + Send + 'static>(allocator: A) -> (usize, bool, impl FnOnce(Layout) -> Owned) {
    (size_of::<Allocated<A>>(), true, move |layout| {
        let block = allocator.allocate(layout).map_err(|_| PoolError::Allocation)?;
        // A refusal drops the owner, which gives the block back.
        let owner = Allocated {
            allocator,
            block,
            layout,
        };
        try_box(owner)
            .map(|owner| owner as Box<dyn Arena>)
            .map_err(|_| PoolError::Allocation)
    })
}

/// The arena that `arena` charged, for [`Pool::make`]: the pool checks its block for the slots.
fn charged<A: Arena>(arena: A) -> (usize, bool, impl FnOnce(Layout) -> Owned) {
    (size_of::<A>(), false, move |layout: Layout| {
        let memory = arena.memory();
        if memory.len() < layout.size() || !memory.addr().get().is_multiple_of(layout.align()) {
            return Err(PoolError::Layout);
        }
        try_box(arena)
            .map(|owner| owner as Box<dyn Arena>)
            .map_err(|_| PoolError::Allocation)
    })
}

/// `count` items that `make` gives for each index, or `Allocation` when the allocator refuses.
fn filled<T>(count: u32, make: impl FnMut(u32) -> T) -> Result<Box<[T]>, PoolError> {
    let mut items = Vec::new();
    items
        .try_reserve_exact(count as usize)
        .map_err(|_| PoolError::Allocation)?;
    items.extend((0..count).map(make));
    Ok(items.into_boxed_slice())
}

impl Drop for Pool {
    /// Closes the pool, and counts the uses that still keep it: each slot in use, and a return
    /// that holds the waker. The last use frees the pool, also when it is this drop.
    #[expect(unsafe_code, reason = "the drop frees the pool when no slot uses it")]
    fn drop(&mut self) {
        self.disarm();
        // Ordering: `Acquire` reads each return in the stack, and the take of the waker by a return
        // that cleared `HELD`. The drop takes the stack, so its slots are not in use. After the mark,
        // a return on the thread of a `LocalPool` pushes nothing, so the free list stays as it is.
        let head = self.shared().head.fetch_or(CLOSED | FIRST, Ordering::Acquire);
        let home = self.free();
        let shared = self.shared();
        let idle = shared.list_len(home) + shared.list_len(first(head));
        // The disarm cleared `ARMED`, so a `HELD` mark is a return that holds the waker.
        let used = (shared.links.len() - idle) as u64 + u64::from(head & HELD != 0);
        // Ordering: `AcqRel`: `Release` orders the use of the pool by the drop before the free by
        // the last end, and `Acquire` orders each end before the free by the drop.
        if shared.uses.fetch_add(used, Ordering::AcqRel).wrapping_add(used) == 0 {
            // SAFETY: no slot and no return uses the closed pool.
            unsafe { free(self.shared) };
        }
    }
}

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shared = self.shared();
        f.debug_struct("Pool")
            .field("slots", &shared.links.len())
            .field("capacity", &shared.capacity)
            .field("allocation_size", &shared.stride)
            .finish_non_exhaustive()
    }
}

/// A pool that stays on the thread that made it, such as the home of a thread-per-core worker.
///
/// It is a [`Pool`] in each other way: its charge, its slots, and its wait are the same. A slot
/// that returns on the thread of the pool goes onto the free list of the home with no atomic
/// operation, so the next acquire gives it at once. A slot that returns on another thread goes
/// onto the return stack with one compare-exchange, as for a `Pool`. A return while the home waits
/// ([`arm`](Self::arm)), or after the drop of the pool, also takes that path.
///
/// The pool is neither `Send` nor `Sync`, so its thread never changes. Its slots are `Send`, as
/// each slot of a `Pool` is. Make a `Pool` for an owner that moves to other threads, for example
/// a connection on a work-stealing runtime.
///
/// ```
/// # extern crate rstypes as rsasync;
/// use core::alloc::Layout;
/// use core::num::{NonZeroU32, NonZeroU64};
///
/// use rsasync::buffer::{Buffer, LocalPool, PoolEmpty};
/// use rsasync::capacity::Budget;
///
/// let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
/// let mut pool = LocalPool::new(&budget, NonZeroU32::new(2).unwrap(), Layout::new::<[u8; 1024]>()).unwrap();
/// let (first, second) = (pool.acquire().unwrap(), pool.acquire().unwrap());
/// assert_eq!(pool.acquire().unwrap_err(), PoolEmpty);
///
/// // A slot that drops on the thread of the pool returns with no atomic operation.
/// let address = first.as_ptr();
/// drop(first);
/// assert_eq!(pool.acquire().unwrap().as_ptr(), address);
///
/// // A slot can also drop on another thread.
/// std::thread::spawn(move || drop(second)).join().unwrap();
/// assert!(pool.acquire().is_ok());
/// ```
#[cfg(feature = "std")]
#[derive(Debug)]
pub struct LocalPool {
    /// The pool, which never leaves this type: a `Pool` can move to another thread.
    pool: Pool,
    /// The pool stays on its thread, so it is neither `Send` nor `Sync`.
    _home: PhantomData<*const ()>,
}

#[cfg(feature = "std")]
impl LocalPool {
    /// Makes a pool of the current thread, as [`Pool::new`] does.
    pub fn new(budget: &Budget, slots: NonZeroU32, slot: Layout) -> Result<Self, PoolError> {
        Pool::global(budget, slots, slot, crate::sync::thread()).map(Self::from)
    }

    /// Makes a pool of the current thread, as [`Pool::new_in`] does.
    pub fn new_in<A: Allocator + Send + 'static>(
        budget: &Budget,
        slots: NonZeroU32,
        slot: Layout,
        allocator: A,
    ) -> Result<Self, PoolError> {
        Pool::make(
            paid_by(budget),
            slots,
            slot,
            allocated(allocator),
            crate::sync::thread(),
        )
        .map(Self::from)
    }

    /// Makes a pool of the current thread, as [`Pool::with_arena`] does.
    ///
    /// # Errors
    ///
    /// As for [`Pool::with_arena`].
    pub fn with_arena<A: Arena>(budget: &Budget, slots: NonZeroU32, slot: Layout, arena: A) -> Result<Self, PoolError> {
        Pool::make(paid_by(budget), slots, slot, charged(arena), crate::sync::thread()).map(Self::from)
    }

    /// Gives a free slot as an exclusive backing, as [`Pool::acquire`] does.
    #[inline]
    pub fn acquire(&mut self) -> Result<Backing, PoolEmpty> {
        self.home().acquire()
    }

    /// Gives a buffer that is not a slot, as [`Pool::acquire_extra`] does.
    pub fn acquire_extra(&self, pay: impl FnOnce(&Budget, u64) -> Option<Permit>) -> Option<Backing> {
        self.pool.acquire_extra(pay)
    }

    /// Asks the next return of a slot to wake `waker` one time, as [`Pool::arm`] does.
    #[inline]
    pub fn arm(&mut self, waker: &Waker) -> Arm {
        self.home().arm(waker)
    }

    /// Ends the wait of [`arm`](Self::arm), as [`Pool::disarm`] does.
    #[inline]
    pub fn disarm(&mut self) {
        self.home().disarm();
    }

    /// Makes this thread the home of the pool. Unsafe code that moved the pool here must call it before
    /// another thread gets a slot, as a runtime does for a worker that it made on the thread of the start.
    #[doc(hidden)]
    #[expect(unsafe_code, reason = "the slots of a pool also point to its shared state")]
    pub fn settle(&mut self) {
        let (home, here) = (self.pool.shared().home, crate::sync::thread());
        if home != MOVES && home != here {
            // SAFETY: safe code never gets here: its pool is at its home. No other thread has a slot, so
            // none reads the home.
            unsafe { (*self.pool.shared.as_ptr()).home = here };
        }
    }

    /// The pool, at its home. A use on another thread races with a return on the home thread.
    #[inline(always)]
    fn home(&mut self) -> &mut Pool {
        // The type is not `Send`, so only unsafe code can break this. A check in debug builds is enough.
        debug_assert!(
            [MOVES, crate::sync::thread()].contains(&self.pool.shared().home),
            "a local pool stays on its thread"
        );
        &mut self.pool
    }
}

/// Each slot returns as those of a [`Pool`] do, also on this thread. Unsafe code can thus let another
/// thread use the pool while a slot returns here, as a runtime does that turns the driver of a busy worker.
#[cfg(feature = "std")]
impl From<Pool> for LocalPool {
    fn from(pool: Pool) -> Self {
        Self {
            pool,
            _home: PhantomData,
        }
    }
}

#[expect(unsafe_code, reason = "the arena pointer of a pool is for each thread")]
// SAFETY: the shared state uses its arena only through its slots. Each slot of the arena is for the
// owners of that slot, which `Backing` and `Lease` make safe on each thread. The owner of the arena
// and a `Waker` are `Send`. The other fields are atomic, immutable, or a `Permit`, which each thread can use.
unsafe impl Send for Shared {}

#[expect(unsafe_code, reason = "the arena pointer of a pool is for each thread")]
// SAFETY: see `Send`. A shared `Shared` gives only atomic operations, immutable facts, and the waker
// cell, which one thread at a time uses: the owner of the `HELD` mark of the head word. Only the
// drop, which has the only reference, uses the owner of the arena, so it needs no `Sync`.
unsafe impl Sync for Shared {}

#[expect(unsafe_code, reason = "a pool is for each thread")]
// SAFETY: the pool holds a pointer to its `Shared`, which is `Send` and `Sync`, and its own free
// list. Only `&mut Pool` changes either, and the free of the shared state is atomic with each slot.
unsafe impl Send for Pool {}

#[expect(unsafe_code, reason = "a pool is for each thread")]
// SAFETY: see `Send`. A shared `Pool` gives only `Debug`, which reads immutable facts.
unsafe impl Sync for Pool {}

/// One count of a slot in use, which each backing, lease, and view of the slot holds. The index,
/// not the address of a region, names the slot, so each part of a split keeps the slot.
#[derive(Debug)]
pub(super) struct SlotRef {
    /// The shared state of the pool, which the slot keeps while it is in use.
    pool: NonNull<Shared>,
    index: u32,
    /// 1 when this is the first owner of the slot, which `acquire` gave, and no clone of it was made:
    /// it is the only owner, and the count of the slot does not count it. Else 0.
    // A full word: a buffer then has no byte of padding, and each load of a copy reads one store.
    alone: AtomicU32,
}

impl SlotRef {
    #[expect(unsafe_code, reason = "a slot in use keeps its pool")]
    fn shared(&self) -> &Shared {
        // SAFETY: this count keeps the slot in use, and the pool lives while a slot is in use.
        unsafe { self.pool.as_ref() }
    }

    /// The rounded slot size, which the slot keeps.
    pub(super) fn allocation_size(&self) -> usize {
        self.shared().stride
    }
}

impl Clone for SlotRef {
    fn clone(&self) -> Self {
        let count = &self.shared().counts[self.index as usize];
        // Ordering: as for an `Arc`. `self` keeps the slot in use, so a new count needs no order.
        // The clone counts itself first, and then the first owner when this is its first clone. A
        // clone that returned thus counted the first owner, so the count does not fall to 0 while
        // an owner lives. The drop of `self` comes after each clone that borrows it.
        let before = count.fetch_add(1, Ordering::Relaxed);
        if self.alone.swap(0, Ordering::Relaxed) == 1 {
            count.fetch_add(1, Ordering::Relaxed);
        }
        // Forgotten clones can raise the count without a drop. As `Arc` does, stop far below the
        // wrap, which would return the slot while a lease uses it. Other threads can each add one
        // more before they stop, which half of the range holds.
        assert!(before < u64::MAX / 2, "a slot has fewer than 2^63 counts");
        Self {
            pool: self.pool,
            index: self.index,
            alone: AtomicU32::new(0),
        }
    }
}

impl Drop for SlotRef {
    /// Drops this count. The last count returns the slot to its home.
    #[expect(unsafe_code, reason = "the last count of a slot returns it")]
    fn drop(&mut self) {
        // A first owner with no clone is the only owner: it returns the slot with no access to the
        // cold line of the count, which is 0. Each clone of it came before this drop.
        if self.alone.load(Ordering::Relaxed) == 1 {
            // SAFETY: this is the last owner of the slot, which is in use, and the slot is not used
            // after its return.
            unsafe { give_back(self.pool, self.index) };
        } else {
            // SAFETY: this owner holds one count of the slot, which is in use.
            unsafe { drop_count(self.pool, self.index) };
        }
    }
}

/// Drops one count of slot `index` of the pool at `pool`. The last count returns the slot. It is
/// out of line, so the drop of a first owner with no clone keeps no stack frame.
///
/// # Safety
///
/// The caller holds one count of the slot, which is in use, and does not use it after this call.
#[expect(unsafe_code, reason = "the last count of a slot returns it")]
#[inline(never)]
unsafe fn drop_count(pool: NonNull<Shared>, index: u32) {
    // SAFETY: the count keeps the slot in use, so the pool is not freed. The reference is not used
    // after the subtraction.
    let count = unsafe { &(&(*pool.as_ptr()).counts)[index as usize] };
    // Ordering: as for an `Arc`. `Release` orders each use of the slot by this owner before the drop
    // of its count, and the `Acquire` fence of the last owner orders all of them before the return.
    // A load could not stand in for the read-modify-write: a clone on another thread adds with no
    // order, so a load can miss it.
    if count.fetch_sub(1, Ordering::Release) != 1 {
        return;
    }
    fence(Ordering::Acquire);
    // SAFETY: this was the last count of the slot, and the slot is not used after its return.
    unsafe { give_back(pool, index) };
}

#[expect(unsafe_code, reason = "a count of a slot is for each thread")]
// SAFETY: a `SlotRef` gives reads of a slot that nothing writes while it is leased, and its clone
// and its drop use only the atomic count, the atomic `alone`, and the atomic return stack. The
// shared state is `Sync`.
unsafe impl Send for SlotRef {}

#[expect(unsafe_code, reason = "a count of a slot is for each thread")]
// SAFETY: see `Send`. A shared `SlotRef` gives only reads.
unsafe impl Sync for SlotRef {}

#[cfg(test)]
pub(super) mod tests;

#[cfg(all(test, loom))]
mod explore;
