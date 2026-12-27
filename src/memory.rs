//! The fallible forms of the allocations of the state that the runtime keeps. A refusal of the
//! allocator gives `AllocError`, and each caller turns it into its typed refusal, so no allocation
//! of that state aborts the process.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::alloc::AllocError;
#[cfg(io_driver)]
use std::sync::OnceLock;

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
#[cfg(io_driver)]
const GROUP: u32 = 64;

/// A table of a fixed number of items that threads share. It takes memory from the system for a group
/// of items at the first use of one of them.
#[cfg(io_driver)]
pub(crate) struct Groups<T>(Box<[OnceLock<Box<[T; GROUP as usize]>>]>);

// SAFETY: these are the bounds of the lock of each group. With them here, the compiler proves the future of a user
// `Send` in fewer steps: it has a limit of 128.
#[cfg(io_driver)]
#[expect(unsafe_code, reason = "the bounds of the locks, with a short proof")]
unsafe impl<T: Send> Send for Groups<T> {}
// SAFETY: as for `Send`.
#[cfg(io_driver)]
#[expect(unsafe_code, reason = "the bounds of the locks, with a short proof")]
unsafe impl<T: Send + Sync> Sync for Groups<T> {}

#[cfg(io_driver)]
impl<T> Groups<T> {
    /// A table with room for `count` items, and no item.
    pub(crate) fn new(count: u32) -> Result<Self, AllocError> {
        Ok(Self(items(count.div_ceil(GROUP), |_| OnceLock::new())?))
    }

    /// The item of `index`, or `None` before the first [`reach`](Self::reach) of its group.
    #[inline(always)]
    pub(crate) fn get(&self, index: u32) -> Option<&T> {
        let group = self.0.get((index / GROUP) as usize)?.get()?;
        Some(&group[(index % GROUP) as usize])
    }

    /// The item of `index`, whose group starts with the items of `make`. `None` when the allocator
    /// refuses the group.
    #[inline(always)]
    pub(crate) fn reach(&self, index: u32, make: fn() -> T) -> Option<&T> {
        self.get(index).or_else(|| self.make(index, make))
    }

    #[cold]
    fn make(&self, index: u32, make: fn() -> T) -> Option<&T> {
        let group = items(GROUP, |_| make()).ok()?.try_into().ok()?;
        // Another thread can make the group first.
        let _made = self.0.get((index / GROUP) as usize)?.set(group);
        self.get(index)
    }

    /// The items of each group that exists.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &T> {
        self.0.iter().filter_map(OnceLock::get).flat_map(|group| group.iter())
    }
}

#[cfg(io_driver)]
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
