//! A hint to the CPU to load the cache lines of memory that the code reads soon. The hint changes
//! no value and never faults. So the misses of a few cold lines, which the code would else take
//! one after another, overlap: a core keeps many misses in flight.

/// The size of a cache line on each target of the runtime.
const LINE: usize = 64;

/// Asks the CPU to load the cache lines of the `bytes` bytes at `ptr`, at most 8 of them. Each line
/// is one instruction, with its offset in the instruction. It is inline, so a constant size makes
/// no test, and another size makes one test for each line.
#[inline(always)]
pub(crate) fn lines<T: ?Sized>(ptr: *const T, bytes: usize) {
    let start = ptr.cast::<u8>();
    if bytes > 0 {
        at::<0>(start);
    }
    if bytes > LINE {
        at::<LINE>(start);
    }
    if bytes > 2 * LINE {
        at::<{ 2 * LINE }>(start);
    }
    if bytes > 3 * LINE {
        at::<{ 3 * LINE }>(start);
    }
    if bytes > 4 * LINE {
        at::<{ 4 * LINE }>(start);
    }
    if bytes > 5 * LINE {
        at::<{ 5 * LINE }>(start);
    }
    if bytes > 6 * LINE {
        at::<{ 6 * LINE }>(start);
    }
    if bytes > 7 * LINE {
        at::<{ 7 * LINE }>(start);
    }
}

/// Asks the CPU to load the cache line at `OFFSET` bytes after `ptr`, for a read.
#[cfg(target_arch = "aarch64")]
#[inline(always)]
#[expect(unsafe_code, reason = "a prefetch is a hint that reads no memory and never faults")]
fn at<const OFFSET: usize>(ptr: *const u8) {
    // SAFETY: `PRFM` changes no register, no flag, and no memory, and no address makes it fault.
    unsafe {
        core::arch::asm!(
            "prfm pldl1keep, [{0}, #{1}]",
            in(reg) ptr,
            const OFFSET,
            options(nostack, readonly, preserves_flags)
        );
    }
}

/// Asks the CPU to load the cache line at `OFFSET` bytes after `ptr`, for a read.
#[cfg(target_arch = "x86_64")]
#[inline(always)]
#[expect(unsafe_code, reason = "a prefetch is a hint that reads no memory and never faults")]
fn at<const OFFSET: usize>(ptr: *const u8) {
    // SAFETY: `PREFETCHT0` changes no register, no flag, and no memory, and no address makes it
    // fault.
    unsafe {
        core::arch::asm!(
            "prefetcht0 [{0} + {1}]",
            in(reg) ptr,
            const OFFSET,
            options(nostack, readonly, preserves_flags)
        );
    }
}

/// A target with no prefetch here loads each line at its first read.
#[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
const fn at<const OFFSET: usize>(_ptr: *const u8) {}
