//! The shared mapping of a model file.
//!
//! The declarations agree with `include/uapi/asm-generic/mman-common.h` and `mman.h` of Linux 6.1,
//! which x86_64 and aarch64 both use. The C library, glibc or musl, gives the calls.

#![expect(unsafe_code, reason = "a model file is shared memory, which only a mapping gives")]

use core::ffi::{c_int, c_void};
use core::ptr::NonNull;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;

use super::file::{WORDS, Words};

const PROT_READ: c_int = 0x1;
const PROT_WRITE: c_int = 0x2;
const MAP_SHARED: c_int = 0x01;

unsafe extern "C" {
    /// `void *mmap(void *addr, size_t length, int prot, int flags, int fd, off_t offset)`, with a
    /// 64-bit `off_t` on both targets. It gives `MAP_FAILED`, `(void *)-1`, on failure.
    fn mmap(addr: *mut c_void, length: usize, prot: c_int, flags: c_int, fd: c_int, offset: i64) -> *mut c_void;
    /// `int munmap(void *addr, size_t length)`.
    fn munmap(addr: *mut c_void, length: usize) -> c_int;
}

/// The bytes of a model file.
const LENGTH: usize = WORDS * size_of::<u64>();

/// Whether the process may write the mapping.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Access {
    Read,
    Write,
}

/// The words of a model file, mapped from the start of the file. The mapping lives until the drop.
#[derive(Debug)]
pub(super) struct Mapping(NonNull<Words>);

// SAFETY: the mapping is memory that each thread can reach. Only atomic operations reach it, so it
// has no data race.
unsafe impl Send for Mapping {}
// SAFETY: as for `Send`: `words` gives only a shared reference to atomics.
unsafe impl Sync for Mapping {}

impl Mapping {
    /// Maps the first `LENGTH` bytes of `file`, which the caller checked is at least that long.
    /// `Access::Write` needs a file that is open for writing.
    pub(super) fn new(file: &File, access: Access) -> io::Result<Self> {
        let prot = match access {
            Access::Read => PROT_READ,
            Access::Write => PROT_READ | PROT_WRITE,
        };
        // SAFETY: a new mapping at an address that the kernel picks changes no other memory.
        let address = unsafe { mmap(core::ptr::null_mut(), LENGTH, prot, MAP_SHARED, file.as_raw_fd(), 0) };
        if address.addr() == usize::MAX {
            return Err(io::Error::last_os_error());
        }
        // With no address of the caller, the kernel never gives address 0.
        NonNull::new(address.cast::<Words>())
            .map(Self)
            .ok_or_else(|| io::Error::other("mmap gave address 0"))
    }

    /// The words. A reader that maps the file read-only uses only `Relaxed` loads, which the std
    /// rule for read-only memory permits for 64-bit atomics on x86_64 and aarch64.
    pub(super) fn words(&self) -> &Words {
        // SAFETY: the kernel gave `LENGTH` bytes at a page boundary, which is aligned for
        // `AtomicU64`, and the mapping lives as long as `self`. Each process reaches the words only
        // through atomic operations. Only a file that the trusted writer owns is mapped, and that
        // writer never makes the file shorter, so no access is past its end.
        unsafe { self.0.as_ref() }
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: `self.0` is the start of a mapping of `LENGTH` bytes, and no reference to its
        // words outlives `self`. A failure leaves the mapping, which is only a leak.
        let _unmapped = unsafe { munmap(self.0.as_ptr().cast::<c_void>(), LENGTH) };
    }
}
