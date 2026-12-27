//! The descriptors that the system gives this process.

use core::ffi::c_int;

/// `struct rlimit` of the 64-bit targets.
#[repr(C)]
pub(crate) struct Limit {
    pub(crate) current: u64,
    pub(crate) max: u64,
}

/// `RLIMIT_NOFILE`: of `include/uapi/asm-generic/resource.h` on Linux, which x86_64 and aarch64
/// use, and of `sys/resource.h` of the macOS 27.2 SDK, where 7 is `RLIMIT_NPROC`.
pub(crate) const RLIMIT_NOFILE: c_int = if cfg!(linux_kernel) { 7 } else { 8 };

#[expect(unsafe_code, reason = "the C library of each target gives this function")]
unsafe extern "C" {
    /// `int getrlimit(int resource, struct rlimit *rlim)`.
    pub(crate) fn getrlimit(resource: c_int, limit: *mut Limit) -> c_int;
}

/// The number of descriptors that this process can have open.
#[cfg(linux_kernel)]
pub(crate) fn descriptors() -> u32 {
    let mut limit = Limit { current: 0, max: 0 };
    // SAFETY: `limit` is one writable `rlimit`.
    #[expect(unsafe_code, reason = "the C library writes the limit")]
    let read = unsafe { getrlimit(RLIMIT_NOFILE, &raw mut limit) } == 0;
    u32::try_from(limit.current).ok().filter(|_| read).unwrap_or(u32::MAX)
}
