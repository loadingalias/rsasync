//! The fallible forms of the allocations of the state that the runtime keeps. A refusal of the
//! allocator gives `AllocError`, and each caller turns it into its typed refusal, so no allocation
//! of that state aborts the process.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::alloc::AllocError;
use core::ptr;
use core::sync::atomic::{AtomicPtr, Ordering};

pub(crate) use rstypes::memory::*;

/// An empty vector with room for exactly `count` items.
pub(crate) fn room<T>(count: usize) -> Result<Vec<T>, AllocError> {
    let mut items = Vec::new();
    items.try_reserve_exact(count).map_err(|_| AllocError)?;
    Ok(items)
}

/// The item of `index` of `items`, which got `room` for it. The items before it that nothing used yet
/// start as `make` gives them, so a table takes memory from the system only up to its last used
/// index. `None` outside that room.
#[cfg(io_driver)]
#[inline]
pub(crate) fn reach<T>(items: &mut Vec<T>, index: u32, make: impl FnMut() -> T) -> Option<&mut T> {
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
    #[cfg(io_driver)]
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
