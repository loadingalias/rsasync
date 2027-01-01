//! The fallible forms of the allocations of the state that the runtime keeps. A refusal of the
//! allocator gives `AllocError`, and each caller turns it into its typed refusal, so no allocation
//! of that state aborts the process.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::alloc::{AllocError, Allocator, Layout};
use core::ptr::{self, NonNull};
use core::sync::atomic::{AtomicPtr, AtomicUsize, Ordering};

#[cfg(local_io)]
use crate::capacity::{Budget, Credit, Exhausted};
#[cfg(local_io)]
use crate::sync::Mutex;
pub(crate) use rstypes::memory::*;

/// An empty vector with room for exactly `count` items.
pub(crate) fn room<T>(count: usize) -> Result<Vec<T>, AllocError> {
    let mut items = Vec::new();
    items.try_reserve_exact(count).map_err(|_| AllocError)?;
    Ok(items)
}

/// The memory of the tables of one or more drivers: a large part of the address space, from which each table takes
/// its room at the start. The system gives a page at its first use, and it gets the memory back after the last table
/// ended. So a start and a stop make one call of the system for many tables, and no memory has a second use.
#[derive(Clone)]
pub(crate) struct Space(Arc<Part>);

/// Why a table did not fit in a space.
#[derive(Debug)]
pub(crate) enum SpaceError {
    Allocation,
    #[cfg(local_io)]
    Budget(Exhausted),
}

impl From<AllocError> for SpaceError {
    fn from(_: AllocError) -> Self {
        Self::Allocation
    }
}

/// A list in a [`Space`], whose room never changes.
pub(crate) type List<T> = Vec<T, Space>;

/// The least bytes of a part: the tables of three default drivers.
const PART: usize = 16 << 20;

/// No two tables share a line, or the pair of lines that a CPU loads at once.
const LINES: usize = 128;

/// The owner of the memory of a part.
#[cfg(all(io_driver, linux_kernel))]
type Owned = rssocket::Mapping;
#[cfg(not(all(io_driver, linux_kernel)))]
type Owned = Vec<core::mem::MaybeUninit<u8>>;

struct Part {
    memory: NonNull<[u8]>,
    _owned: Owned,
    /// The bytes that the tables have.
    used: AtomicUsize,
    /// The last table to leave the part releases all its storage. Only construction adds charges.
    #[cfg(local_io)]
    charges: Option<(Budget, Mutex<Credit>)>,
}

#[expect(unsafe_code, reason = "a part gives each byte one time")]
// SAFETY: the part owns its memory, and only its tables use it.
unsafe impl Send for Part {}
#[expect(unsafe_code, reason = "a part gives each byte one time")]
// SAFETY: as for `Send`. The count is atomic.
unsafe impl Sync for Part {}

impl Space {
    /// A space for the tables of a driver.
    #[cfg_attr(
        not(any(io_driver, test)),
        expect(dead_code, reason = "only a driver has a space, and this target has no driver")
    )]
    pub(crate) fn new() -> Result<Self, AllocError> {
        Self::with(
            PART,
            #[cfg(local_io)]
            None,
        )
    }

    /// A runtime charges the requested tables, including those that have no live entry yet.
    #[cfg(local_io)]
    pub(crate) fn charged(budget: &Budget) -> Result<Self, AllocError> {
        Self::with(PART, Some(budget))
    }

    fn with(bytes: usize, #[cfg(local_io)] budget: Option<&Budget>) -> Result<Self, AllocError> {
        // On Linux, `malloc` of some systems asks for huge pages here, and the first use of a table then clears 2 MiB.
        #[cfg(all(io_driver, linux_kernel))]
        let (memory, owned) = {
            let owned = Owned::private(bytes).map_err(|_| AllocError)?;
            (owned.memory(), owned)
        };
        #[cfg(not(all(io_driver, linux_kernel)))]
        let (memory, owned) = {
            let mut owned: Owned = room(bytes)?;
            let start = NonNull::new(owned.as_mut_ptr().cast()).ok_or(AllocError)?;
            (NonNull::slice_from_raw_parts(start, bytes), owned)
        };
        Ok(Self(Arc::try_new(Part {
            memory,
            _owned: owned,
            used: AtomicUsize::new(0),
            #[cfg(local_io)]
            charges: budget.map(|budget| (budget.clone(), Mutex::new(budget.credit(0)))),
        })?))
    }

    /// An empty list with room for exactly `count` items. When this part of the space is full, the list and the next
    /// ones get a new part.
    pub(crate) fn room<T>(&mut self, count: usize) -> Result<List<T>, SpaceError> {
        let bytes = Layout::array::<T>(count).map_err(|_| AllocError)?.size();
        #[cfg(local_io)]
        let budget = self.0.charges.as_ref().map(|(budget, _)| budget);
        #[cfg(local_io)]
        let charge = budget
            .map(|budget| budget.reserve(bytes as u64))
            .transpose()
            .map_err(SpaceError::Budget)?;
        let mut items = Vec::new_in(self.clone());
        if items.try_reserve_exact(count).is_err() {
            *self = Self::with(
                PART.max(bytes.checked_add(LINES).ok_or(AllocError)?),
                #[cfg(local_io)]
                budget,
            )?;
            items = Vec::new_in(self.clone());
            items.try_reserve_exact(count).map_err(|_| AllocError)?;
        }
        // Only the part that gave the table its room keeps the charge. No block in it can be reused.
        #[cfg(local_io)]
        if let Some(charge) = charge {
            let (_, held) = self.0.charges.as_ref().expect("each part has the same budget");
            held.lock()
                .join(charge)
                .expect("both charges come from the budget of this part");
        }
        Ok(items)
    }
}

#[expect(
    unsafe_code,
    reason = "a block is memory of the part, which each clone of the space keeps"
)]
// SAFETY: `allocate` gives each byte of the part at most one time. The part, and so each block, lives until the last
// clone drops.
unsafe impl Allocator for Space {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let Part { memory, used, .. } = &*self.0;
        let (base, len) = (memory.cast::<u8>(), memory.len());
        let place = |used: usize| {
            let at = base.addr().get().checked_add(used)?;
            let start = at.checked_next_multiple_of(layout.align().max(LINES))? - base.addr().get();
            let end = start.checked_add(layout.size())?;
            (end <= len).then_some((start, end))
        };
        // Ordering: `Relaxed`: the count only divides the memory, whose tables go to other threads by their own ways.
        let used = used.try_update(Ordering::Relaxed, Ordering::Relaxed, |used| Some(place(used)?.1));
        let (start, _) = used.ok().and_then(place).ok_or(AllocError)?;
        let block = base.map_addr(|base| base.saturating_add(start));
        Ok(NonNull::slice_from_raw_parts(block, layout.size()))
    }

    /// Nothing: the memory goes back with the part.
    unsafe fn deallocate(&self, _block: NonNull<u8>, _layout: Layout) {}
}

/// The item of `index` of `items`, which got `room` for it. The items before it that nothing used yet
/// start as `make` gives them, so a table takes memory from the system only up to its last used
/// index. `None` outside that room.
#[cfg(io_driver)]
#[inline]
pub(crate) fn reach<T, A: Allocator>(items: &mut Vec<T, A>, index: u32, make: impl FnMut() -> T) -> Option<&mut T> {
    let index = index as usize;
    if index >= items.len() && index < items.capacity() {
        items.resize_with(index + 1, make);
    }
    items.get_mut(index)
}

/// The items of one group of [`Groups`].
pub(crate) const GROUP: u32 = 64;

/// A table of a fixed number of items that threads share. It takes memory from the system for a group
/// of items at the first use of one of them. A pointer is null before that use.
pub(crate) struct Groups<T>(Box<[AtomicPtr<[T; GROUP as usize]>]>);

#[expect(
    unsafe_code,
    reason = "each pointer owns its group, and gives only shared references to its items"
)]
// SAFETY: the table owns the items, and it gives an item only by reference.
unsafe impl<T: Send> Send for Groups<T> {}
#[expect(
    unsafe_code,
    reason = "each pointer owns its group, and gives only shared references to its items"
)]
// SAFETY: as for `Send`. A thread can also make the items that another thread drops.
unsafe impl<T: Send + Sync> Sync for Groups<T> {}

impl<T> Groups<T> {
    /// A table with room for `count` items, and no item.
    pub(crate) fn new(count: u32) -> Result<Self, AllocError> {
        Ok(Self(items(count.div_ceil(GROUP), |_| AtomicPtr::new(ptr::null_mut()))?))
    }

    /// The memory of a table of `count` items with each of its groups.
    pub(crate) const fn size(count: u32) -> u64 {
        count.div_ceil(GROUP) as u64 * (size_of::<[T; GROUP as usize]>() + size_of::<usize>()) as u64
    }

    /// The group at `place`, or `None` before its first use.
    #[expect(unsafe_code, reason = "a group lives until the drop of the table")]
    #[inline(always)]
    fn group(place: &AtomicPtr<[T; GROUP as usize]>) -> Option<&[T; GROUP as usize]> {
        // SAFETY: the pointer is null, or it owns a group that only the drop of the table frees. Ordering: `Acquire`
        // reads its items.
        unsafe { place.load(Ordering::Acquire).as_ref() }
    }

    /// The item of `index`, or `None` before the first [`reach`](Self::reach) of its group.
    #[inline(always)]
    pub(crate) fn get(&self, index: u32) -> Option<&T> {
        let group = Self::group(self.0.get((index / GROUP) as usize)?)?;
        Some(&group[(index % GROUP) as usize])
    }

    /// The item of `index`, whose group starts with the items that `make` gives for their indices. `None`
    /// when the allocator refuses the group.
    #[inline(always)]
    pub(crate) fn reach(&self, index: u32, make: impl Fn(u32) -> T) -> Option<&T> {
        self.get(index).or_else(|| self.make(index, make))
    }

    #[cold]
    fn make(&self, index: u32, make: impl Fn(u32) -> T) -> Option<&T> {
        let first = index / GROUP * GROUP;
        let group: Box<[T; GROUP as usize]> = items(GROUP, |place| make(first + place)).ok()?.try_into().ok()?;
        let group = Box::into_raw(group);
        // Ordering: `Release` publishes the items.
        let made = self.0.get((index / GROUP) as usize).is_some_and(|place| {
            place
                .compare_exchange(ptr::null_mut(), group, Ordering::Release, Ordering::Relaxed)
                .is_ok()
        });
        if !made {
            // Another thread made the group first.
            #[expect(unsafe_code, reason = "no other thread saw this group")]
            // SAFETY: the pointer is from the box above, and the table did not take it.
            drop(unsafe { Box::from_raw(group) });
        }
        self.get(index)
    }

    /// The items of each group that exists.
    #[cfg(all(movable_io, unix))]
    pub(crate) fn iter(&self) -> impl Iterator<Item = &T> {
        self.0.iter().filter_map(Self::group).flatten()
    }
}

impl<T> Drop for Groups<T> {
    #[expect(unsafe_code, reason = "the table owns its groups")]
    fn drop(&mut self) {
        for group in &mut self.0 {
            let group = *group.get_mut();
            if !group.is_null() {
                // SAFETY: the pointer is from the box of `make`, and no reference outlives the table.
                drop(unsafe { Box::from_raw(group) });
            }
        }
    }
}

impl<T> core::ops::Index<u32> for Groups<T> {
    type Output = T;

    #[inline(always)]
    fn index(&self, index: u32) -> &T {
        self.get(index).expect("the first use of an item made its group")
    }
}

/// The items that `make` gives for each index of `0..count`.
pub(crate) fn items<T>(count: u32, make: impl FnMut(u32) -> T) -> Result<Box<[T]>, AllocError> {
    let mut items = room(count as usize)?;
    items.extend((0..count).map(make));
    Ok(items.into_boxed_slice())
}

/// Puts `value` in `place`, whose value has nothing to drop, for example `None`. An assignment
/// calls the destructor of each type that can have one, and that call costs more than the write on
/// the path of each operation. A value with something to drop leaks.
#[cfg(io_driver)]
#[expect(clippy::mem_forget, reason = "the old value has nothing to drop")]
#[inline(always)]
pub(crate) fn put<T>(place: &mut T, value: T) {
    core::mem::forget(core::mem::replace(place, value));
}

/// Adds `item` to the end of `items`, which grows if it has no room.
#[cfg_attr(
    not(local_io),
    expect(
        dead_code,
        reason = "only the start of the runtime uses it, and this build has no runtime"
    )
)]
pub(crate) fn push<T>(items: &mut Vec<T>, item: T) -> Result<(), AllocError> {
    items.try_reserve(1).map_err(|_| AllocError)?;
    items.push(item);
    Ok(())
}
