//! The CPU time of the process and of one thread, and the CPU that runs the thread. Linux only.

use core::ffi::{c_int, c_long};
use std::io;

/// `struct timespec` on 64-bit Linux (glibc 2.39, `bits/types/struct_timespec.h`).
#[repr(C)]
struct Timespec {
    sec: c_long,
    nsec: c_long,
}

const _: () = {
    assert!(size_of::<Timespec>() == 16);
    assert!(core::mem::offset_of!(Timespec, nsec) == 8);
};

// Linux 6.1 and 7.0, include/uapi/linux/time.h.
const CLOCK_PROCESS_CPUTIME_ID: c_int = 2;
const CLOCK_THREAD_CPUTIME_ID: c_int = 3;

#[expect(unsafe_code, reason = "the C library gives these functions")]
unsafe extern "C" {
    fn clock_gettime(clock: c_int, time: *mut Timespec) -> c_int;
    // Zig 0.17.1 headers, glibc bits/sched.h and musl sched.h. No arguments or caller obligations.
    safe fn sched_getcpu() -> c_int;
}

pub(super) fn current_cpu() -> io::Result<u32> {
    u32::try_from(sched_getcpu()).map_err(|_| io::Error::last_os_error())
}

#[expect(unsafe_code, reason = "the call writes only the `timespec` that it gets")]
fn clock_ns(clock: c_int) -> io::Result<u64> {
    let mut time = Timespec { sec: 0, nsec: 0 };
    // SAFETY: `time` is a valid `timespec` for the call to write.
    if unsafe { clock_gettime(clock, &raw mut time) } != 0 {
        return Err(io::Error::last_os_error());
    }
    u64::try_from(time.sec)
        .ok()
        .and_then(|s| s.checked_mul(1_000_000_000))
        .and_then(|ns| ns.checked_add(u64::try_from(time.nsec).ok()?))
        .ok_or_else(|| io::ErrorKind::InvalidData.into())
}

/// The CPU time of the supervisor, including service threads and excluding its children.
pub(super) fn process_cpu_ns() -> io::Result<u64> {
    clock_ns(CLOCK_PROCESS_CPUTIME_ID)
}

/// The CPU time of the thread that runs the command.
pub(super) fn thread_cpu_ns() -> io::Result<u64> {
    clock_ns(CLOCK_THREAD_CPUTIME_ID)
}
