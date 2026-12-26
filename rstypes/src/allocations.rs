//! The allocator of the unit tests. It counts the allocations of each thread and their bytes, so that
//! a test can show that an operation makes none, that a charge covers each byte, or that the last
//! owner frees the memory. It can also refuse allocations.

extern crate std;

use core::alloc::{GlobalAlloc, Layout};
use core::cell::Cell;
use std::alloc::System;

struct Counting;

std::thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
    static BYTES: Cell<usize> = const { Cell::new(0) };
    /// The allocator refuses each allocation from this count on.
    static REFUSE_FROM: Cell<usize> = const { Cell::new(usize::MAX) };
    /// The bytes that this thread allocated, less the bytes that it freed.
    static HELD: Cell<isize> = const { Cell::new(0) };
}

#[expect(unsafe_code, reason = "the test allocator gives each call to the system allocator")]
// SAFETY: each method gives its call to `System` with the same arguments, and only counts it.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let count = ALLOCATIONS.replace(ALLOCATIONS.get() + 1);
        if count >= REFUSE_FROM.get() {
            return core::ptr::null_mut();
        }
        BYTES.update(|bytes| bytes + layout.size());
        HELD.update(|held| held + layout.size().cast_signed());
        // SAFETY: the caller gives a layout that `GlobalAlloc::alloc` accepts.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.update(|held| held - layout.size().cast_signed());
        // SAFETY: `alloc` gave `ptr` from `System`, with `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Runs `f`, and gives its result and the number of allocations that it made on this thread.
pub(crate) fn allocations<R>(f: impl FnOnce() -> R) -> (R, usize) {
    let before = ALLOCATIONS.get();
    let result = f();
    (result, ALLOCATIONS.get() - before)
}

/// Runs `f`, and gives its result and the number of bytes that it allocated on this thread.
pub(crate) fn allocated<R>(f: impl FnOnce() -> R) -> (R, u64) {
    let before = BYTES.get();
    let result = f();
    (result, (BYTES.get() - before) as u64)
}

/// Runs `f`, which gets each allocation refused after the first `accepted` ones of this thread.
pub(crate) fn refused_after<R>(accepted: usize, f: impl FnOnce() -> R) -> R {
    REFUSE_FROM.set(ALLOCATIONS.get() + accepted);
    let result = f();
    REFUSE_FROM.set(usize::MAX);
    result
}

/// The bytes that this thread allocated and did not free.
pub(crate) fn held() -> isize {
    HELD.get()
}
