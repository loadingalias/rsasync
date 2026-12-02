//! The fallible forms of the allocations of the state that the runtime keeps. A refusal of the
//! allocator gives `AllocError`, and each caller turns it into its typed refusal, so no allocation
//! of that state aborts the process.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::alloc::AllocError;

/// An empty vector with room for exactly `count` items.
pub(crate) fn room<T>(count: usize) -> Result<Vec<T>, AllocError> {
    let mut items = Vec::new();
    items.try_reserve_exact(count).map_err(|_| AllocError)?;
    Ok(items)
}

/// The items that `make` gives for each index of `0..count`.
pub(crate) fn items<T>(count: u32, make: impl FnMut(u32) -> T) -> Result<Box<[T]>, AllocError> {
    let mut items = room(count as usize)?;
    items.extend((0..count).map(make));
    Ok(items.into_boxed_slice())
}

/// Adds `item` to the end of `items`, which grows if it has no room.
#[cfg_attr(
    not(all(
        feature = "local",
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    )),
    expect(
        dead_code,
        reason = "the start of the runtime uses it, and the runtime is on Linux and macOS only"
    )
)]
pub(crate) fn push<T>(items: &mut Vec<T>, item: T) -> Result<(), AllocError> {
    items.try_reserve(1).map_err(|_| AllocError)?;
    items.push(item);
    Ok(())
}

/// Writes `value` into `memory`, a new `Arc` with one count, which an allocation before the value
/// existed made, so that a refusal of the allocator could give the value back.
#[cfg_attr(
    not(all(
        feature = "local",
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    )),
    expect(dead_code, reason = "only the owners of the runtime write a new `Arc`")
)]
#[expect(unsafe_code, reason = "the write initializes the value of the new `Arc`")]
pub(crate) fn init<T>(mut memory: alloc::sync::Arc<core::mem::MaybeUninit<T>>, value: T) -> alloc::sync::Arc<T> {
    alloc::sync::Arc::get_mut(&mut memory)
        .expect("the memory is a new `Arc`, with one count")
        .write(value);
    // SAFETY: the write above initialized the value.
    unsafe { memory.assume_init() }
}
