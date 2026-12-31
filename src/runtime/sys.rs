//! The system calls of the runtime and their safe forms: the CPU set of a thread, its binding,
//! random bytes, and on Linux the directory calls.
//!
//! On Linux, each item agrees with `sched.h`, `sys/random.h`, `dirent.h`, and `errno.h` of glibc
//! (2.25 or later) and musl (1.1.20 or later). Both wrappers of the affinity calls return 0, and the
//! one of `sched_getaffinity` clears the part of the mask that the kernel did not write. A `pid` of 0 names the calling thread. `struct sched_attr` agrees with
//! `linux/sched/types.h`, and `SCHED_FLAG_RESET_ON_FORK` with `linux/sched.h`.
//!
//! On macOS, `getentropy` and `ENOTSUP` agree with `sys/random.h` and `sys/errno.h` of the macOS
//! 27.2 SDK. macOS has no CPU set of a thread and no CPU binding.
//!
//! On Windows, `ProcessPrng` agrees with its page in the Windows documentation (it has no header,
//! and `bcryptprimitives.dll` of Windows 10 and later gives it), and `ERROR_NOT_SUPPORTED` with
//! `winerror.h` of the Windows 11 SDK. The runtime does not read or set the processor group
//! affinity of a thread.

#[cfg(linux_kernel)]
use core::ffi::{CStr, c_char};
#[cfg(unix)]
use core::ffi::{c_int, c_void};
#[cfg(linux_kernel)]
use core::ptr::NonNull;
use std::io;

use super::placement::CpuSet;

#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the C library of each Linux target gives these functions")]
unsafe extern "C" {
    /// `int sched_getaffinity(pid_t pid, size_t cpusetsize, cpu_set_t *mask)`.
    fn sched_getaffinity(pid: c_int, cpusetsize: usize, mask: *mut u64) -> c_int;
    /// `int sched_setaffinity(pid_t pid, size_t cpusetsize, const cpu_set_t *mask)`.
    fn sched_setaffinity(pid: c_int, cpusetsize: usize, mask: *const u64) -> c_int;
    /// `long syscall(long number, ...)`: `getrandom`, which Bionic gives only from API 28, and the two
    /// calls of [`slice`], which musl does not give.
    fn syscall(number: core::ffi::c_long, ...) -> core::ffi::c_long;
    /// `DIR *opendir(const char *name)`.
    fn opendir(name: *const c_char) -> *mut c_void;
    /// `struct dirent *readdir(DIR *dirp)`.
    fn readdir(dir: *mut c_void) -> *mut c_void;
    /// `int closedir(DIR *dirp)`.
    fn closedir(dir: *mut c_void) -> c_int;
    /// `int *__errno_location(void)`: the `errno` of the calling thread, `__errno` in Bionic.
    #[cfg_attr(target_os = "android", link_name = "__errno")]
    fn __errno_location() -> *mut c_int;
}

#[cfg(target_os = "macos")]
#[expect(unsafe_code, reason = "the C library of macOS gives this function")]
unsafe extern "C" {
    /// `int getentropy(void *buf, size_t buflen)`.
    fn getentropy(buf: *mut c_void, buflen: usize) -> c_int;
}

/// `ENOTSUP` of macOS: the error of a binding, which the system does not have.
#[cfg(target_os = "macos")]
const ENOTSUP: c_int = 45;

/// `ERROR_NOT_SUPPORTED` of Windows: the error of a binding, which the runtime does not make there.
#[cfg(target_os = "windows")]
const ERROR_NOT_SUPPORTED: i32 = 50;

#[cfg(target_os = "windows")]
#[expect(unsafe_code, reason = "Windows 10 and later give this function")]
#[link(name = "bcryptprimitives.dll", kind = "raw-dylib", modifiers = "+verbatim")]
unsafe extern "system" {
    /// `BOOL ProcessPrng(PBYTE pbData, SIZE_T cbData)`: it fills each byte and always returns
    /// `TRUE`.
    #[link_name = "ProcessPrng"]
    fn process_prng(data: *mut u8, len: usize) -> i32;
}

/// The most bytes of one call of `getentropy`.
#[cfg(target_os = "macos")]
const ENTROPY_BYTES: usize = 256;

/// The offset of `d_name` in `struct dirent` of glibc and musl: after
/// `d_ino` (8 bytes), `d_off` (8), `d_reclen` (2), and `d_type` (1).
#[cfg(linux_kernel)]
const NAME_OFFSET: usize = 19;

/// The most interrupted calls of `getrandom` in one fill.
#[cfg(linux_kernel)]
const INTERRUPTS: u32 = 64;

/// The CPU set of the calling thread.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the kernel writes at most the mask that the call names")]
pub(super) fn affinity() -> io::Result<CpuSet> {
    let mut set = CpuSet::new();
    let words = set.words_mut();
    // SAFETY: the mask is `size_of_val(words)` writable bytes.
    if unsafe { sched_getaffinity(0, size_of_val(words), words.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(set)
}

/// `struct sysinfo` of `linux/sysinfo.h`, on a target of 64 bits.
#[cfg(linux_kernel)]
#[repr(C)]
#[derive(Default)]
struct Memory {
    _uptime_and_loads: [u64; 4],
    /// The physical memory that the kernel can use, in units of `unit` bytes.
    total: u64,
    _other: [u64; 8],
    unit: u32,
    _end: u32,
}

/// The number of the system call `sysinfo`.
#[cfg(linux_kernel)]
const SYSINFO: core::ffi::c_long = crate::kernel::number(99, 179, 116, 116);

/// The physical memory, in bytes: `MemTotal` of `/proc/meminfo`, whose read takes 10 µs.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the kernel writes one `struct sysinfo`")]
pub(super) fn memory() -> Option<u64> {
    let mut memory = Memory::default();
    // SAFETY: the pointer names one `struct sysinfo`.
    let done = unsafe { syscall(SYSINFO, &raw mut memory) } == 0;
    memory.total.checked_mul(memory.unit.into()).filter(|_| done)
}

/// Binds the calling thread to `set`.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the kernel reads at most the mask that the call names")]
pub(super) fn bind(set: &CpuSet) -> io::Result<()> {
    let words = set.words();
    // SAFETY: the mask is `size_of_val(words)` readable bytes.
    if unsafe { sched_setaffinity(0, size_of_val(words), words.as_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// The first version of `struct sched_attr`.
#[cfg(linux_kernel)]
#[repr(C)]
#[derive(Default)]
struct Attributes {
    size: u32,
    policy: u32,
    flags: u64,
    nice: i32,
    priority: u32,
    /// The time slice of a thread of `SCHED_OTHER` in ns, since Linux 6.12.
    runtime: u64,
    deadline: u64,
    period: u64,
}

/// `SCHED_FLAG_RESET_ON_FORK`.
#[cfg(linux_kernel)]
const RESET_ON_FORK: u64 = 1;

/// The number of the system call `sched_setattr` (Linux 3.14). The next number is `sched_getattr`.
#[cfg(linux_kernel)]
const SCHED_SETATTR: core::ffi::c_long = crate::kernel::number(314, 274, 355, 345);

/// Asks for time slices of `time` for the calling thread, which Linux gives since 6.12. The threads and
/// the processes that it starts get the default slice. Their reset also ends a negative nice value, so a
/// thread that has one keeps its settings, as one with another policy than `SCHED_OTHER` does. A host
/// that refuses the call changes only the wait on a shared CPU.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the kernel writes and reads one `sched_attr`")]
pub(super) fn slice(time: core::time::Duration) {
    const SIZE: usize = size_of::<Attributes>();
    const { assert!(SIZE == 48) };
    let mut attributes = Attributes::default();
    // SAFETY: `attributes` is `SIZE` writable bytes.
    let read = unsafe { syscall(SCHED_SETATTR + 1, 0, &raw mut attributes, SIZE, 0) };
    if read == 0 && attributes.policy == 0 && attributes.nice >= 0 {
        attributes.flags = RESET_ON_FORK;
        attributes.runtime = u64::try_from(time.as_nanos()).unwrap_or(u64::MAX);
        // SAFETY: the kernel reads the `SIZE` bytes that the first field gives.
        unsafe { syscall(SCHED_SETATTR, 0, &raw const attributes, 0) };
    }
}

/// Refuses with `ENOTSUP`: macOS has no CPU set of a thread.
#[cfg(target_os = "macos")]
pub(super) fn affinity() -> io::Result<CpuSet> {
    Err(io::Error::from_raw_os_error(ENOTSUP))
}

/// Refuses the binding of the calling thread with `ENOTSUP`: macOS has no CPU binding.
#[cfg(target_os = "macos")]
pub(super) fn bind(_: &CpuSet) -> io::Result<()> {
    Err(io::Error::from_raw_os_error(ENOTSUP))
}

/// Refuses with `ERROR_NOT_SUPPORTED`: the runtime does not read the CPU set of a thread on
/// Windows.
#[cfg(target_os = "windows")]
pub(super) fn affinity() -> io::Result<CpuSet> {
    Err(io::Error::from_raw_os_error(ERROR_NOT_SUPPORTED))
}

/// Refuses the binding of the calling thread with `ERROR_NOT_SUPPORTED`: the runtime does not bind
/// a thread on Windows.
#[cfg(target_os = "windows")]
pub(super) fn bind(_: &CpuSet) -> io::Result<()> {
    Err(io::Error::from_raw_os_error(ERROR_NOT_SUPPORTED))
}

/// The system call number of `getrandom` (Linux 3.17).
#[cfg(linux_kernel)]
const SYS_GETRANDOM: core::ffi::c_long = crate::kernel::number(318, 278, 359, 349);

/// Fills `buffer` with random bytes of the kernel. The call waits until the kernel initialized
/// its generator, at boot.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the kernel writes at most the bytes that the call names")]
pub(super) fn random(buffer: &mut [u8]) -> io::Result<()> {
    let mut filled = 0;
    let mut interrupts = 0;
    while let Some(rest) = buffer.get_mut(filled..).filter(|rest| !rest.is_empty()) {
        // SAFETY: `rest` is `rest.len()` writable bytes.
        let count = unsafe { syscall(SYS_GETRANDOM, rest.as_mut_ptr(), rest.len(), 0_u32) };
        match usize::try_from(count) {
            // The kernel fills at least one byte of a nonempty buffer, so no call gives 0.
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(count) => filled += count,
            Err(_) => {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::Interrupted || interrupts == INTERRUPTS {
                    return Err(error);
                }
                interrupts += 1;
            }
        }
    }
    Ok(())
}

/// Fills `buffer` with random bytes of the kernel, in calls of at most [`ENTROPY_BYTES`]. Each call
/// fills all of its bytes or fails.
#[cfg(target_os = "macos")]
#[expect(unsafe_code, reason = "the kernel writes at most the bytes that the call names")]
pub(super) fn random(buffer: &mut [u8]) -> io::Result<()> {
    for chunk in buffer.chunks_mut(ENTROPY_BYTES) {
        // SAFETY: `chunk` is `chunk.len()` writable bytes, at most `ENTROPY_BYTES`.
        if unsafe { getentropy(chunk.as_mut_ptr().cast(), chunk.len()) } != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Fills `buffer` with random bytes of the generator of the process, which the system seeds.
#[cfg(target_os = "windows")]
#[expect(unsafe_code, reason = "the system writes at most the bytes that the call names")]
pub(super) fn random(buffer: &mut [u8]) -> io::Result<()> {
    // SAFETY: `buffer` is `buffer.len()` writable bytes.
    if unsafe { process_prng(buffer.as_mut_ptr(), buffer.len()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// A directory that is open for [`Directory::next`]. A drop closes it.
#[cfg(linux_kernel)]
pub(super) struct Directory(NonNull<c_void>);

#[cfg(linux_kernel)]
impl Directory {
    /// Opens the directory at `path`. The C library allocates its buffer, and a refusal gives
    /// `ENOMEM`.
    #[expect(unsafe_code, reason = "`opendir` reads the path up to its 0 byte")]
    pub(super) fn open(path: &CStr) -> io::Result<Self> {
        // SAFETY: `path` ends with a 0 byte.
        NonNull::new(unsafe { opendir(path.as_ptr()) })
            .map(Self)
            .ok_or_else(io::Error::last_os_error)
    }

    /// The name of the next entry, `None` after the last entry, or the error of the read. The name
    /// stays valid until the next call, which the borrow keeps.
    #[expect(unsafe_code, reason = "`readdir` gives an entry of the open directory, or null")]
    pub(super) fn next(&mut self) -> io::Result<Option<&CStr>> {
        // SAFETY: the `errno` of this thread is a valid `int`. A null result with `errno` 0 is the end.
        unsafe { __errno_location().write(0) };
        // SAFETY: the directory is open until the drop.
        let Some(entry) = NonNull::new(unsafe { readdir(self.0.as_ptr()) }) else {
            let error = io::Error::last_os_error();
            return if error.raw_os_error() == Some(0) {
                Ok(None)
            } else {
                Err(error)
            };
        };
        // SAFETY: an entry is valid until the next `readdir` or `closedir`, and its name ends with
        // a 0 byte in the entry. The record can be shorter than `struct dirent`, so only the name is
        // read, through its pointer.
        Ok(Some(unsafe {
            CStr::from_ptr(entry.as_ptr().byte_add(NAME_OFFSET).cast())
        }))
    }
}

#[cfg(linux_kernel)]
impl Drop for Directory {
    #[expect(unsafe_code, reason = "`closedir` closes the directory that `opendir` gave")]
    fn drop(&mut self) {
        // SAFETY: the directory is open, and nothing uses it after the drop. An error of the close
        // leaves nothing to release.
        let _closed = unsafe { closedir(self.0.as_ptr()) };
    }
}
