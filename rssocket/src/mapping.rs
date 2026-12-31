//! The memory that the process shares with the kernel.

use core::ffi::{c_int, c_void};
use core::ptr::{self, NonNull};
use std::io;
use std::os::fd::{AsFd, AsRawFd as _};

// `include/uapi/asm-generic/mman.h` and `mman-common.h` of Linux 6.1.
const PROT_READ: c_int = 0x1;
const PROT_WRITE: c_int = 0x2;
const MAP_SHARED: c_int = 0x01;
const MAP_PRIVATE: c_int = 0x02;
const MAP_ANONYMOUS: c_int = 0x20;
const MAP_POPULATE: c_int = 0x00_8000;

/// `AT_PAGESZ` of `include/uapi/linux/auxvec.h`.
const AT_PAGESZ: usize = 6;

#[expect(unsafe_code, reason = "the C library of each Linux target gives these functions")]
unsafe extern "C" {
    /// `void *mmap(void *addr, size_t length, int prot, int flags, int fd, off_t offset)`, with a
    /// 64-bit `off_t`.
    fn mmap(addr: *mut c_void, length: usize, prot: c_int, flags: c_int, fd: c_int, offset: i64) -> *mut c_void;
    /// `int munmap(void *addr, size_t length)`.
    fn munmap(addr: *mut c_void, length: usize) -> c_int;
    /// `unsigned long getauxval(unsigned long type)`.
    safe fn getauxval(name: usize) -> usize;
}

/// The bytes of a page of the system.
#[must_use]
pub fn page_size() -> usize {
    getauxval(AT_PAGESZ)
}

/// Memory that the process shares with the kernel, such as the rings of an `AF_XDP` socket or of
/// io_uring. It unmaps on drop.
#[derive(Debug)]
pub struct Mapping {
    base: NonNull<u8>,
    len: usize,
}

#[expect(unsafe_code, reason = "a mapping belongs to the process, not to a thread")]
// SAFETY: each thread can unmap the memory. Safe code gets only its address.
unsafe impl Send for Mapping {}
#[expect(unsafe_code, reason = "a shared mapping gives only its address")]
// SAFETY: as for `Send`.
unsafe impl Sync for Mapping {}

impl Mapping {
    /// The `len` bytes of `fd` from `offset`.
    ///
    /// # Errors
    ///
    /// The error of `mmap`.
    pub fn new(fd: impl AsFd, len: usize, offset: i64) -> io::Result<Self> {
        Self::map(len, MAP_SHARED | MAP_POPULATE, fd.as_fd().as_raw_fd(), offset)
    }

    /// New zero memory of `len` bytes that starts at a page boundary. A child process shares it, so
    /// a `fork` changes no page that the kernel uses.
    ///
    /// # Errors
    ///
    /// The error of `mmap`.
    pub fn anonymous(len: usize) -> io::Result<Self> {
        Self::map(len, MAP_SHARED | MAP_ANONYMOUS, -1, 0)
    }

    /// New zero memory of `len` bytes that starts at a page boundary. A page comes from the system at its first
    /// use. A child process gets a copy of each page that the kernel uses.
    ///
    /// # Errors
    ///
    /// The error of `mmap`.
    pub fn private(len: usize) -> io::Result<Self> {
        Self::map(len, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0)
    }

    /// The address of the first byte.
    #[must_use]
    pub const fn base(&self) -> NonNull<u8> {
        self.base
    }

    /// The whole memory.
    #[must_use]
    pub const fn memory(&self) -> NonNull<[u8]> {
        NonNull::slice_from_raw_parts(self.base, self.len)
    }

    #[expect(unsafe_code, reason = "a new mapping changes no memory that Rust code uses")]
    fn map(len: usize, flags: c_int, fd: c_int, offset: i64) -> io::Result<Self> {
        let protection = PROT_READ | PROT_WRITE;
        // SAFETY: with no requested address, the kernel puts the mapping in unused address space, so
        // the call changes no memory that Rust code uses.
        let base = unsafe { mmap(ptr::null_mut(), len, protection, flags, fd, offset) };
        // `MAP_FAILED` is the address `-1`.
        if base.addr() == usize::MAX {
            return Err(io::Error::last_os_error());
        }
        NonNull::new(base.cast())
            .map(|base| Self { base, len })
            .ok_or_else(|| io::ErrorKind::AddrNotAvailable.into())
    }
}

impl Drop for Mapping {
    #[expect(unsafe_code, reason = "the mapping ends with its owner")]
    fn drop(&mut self) {
        // SAFETY: `base` and `len` are a mapping that `map` made, and its owner uses no pointer into
        // it after this drop. The kernel keeps the pages that it still uses.
        unsafe { munmap(self.base.as_ptr().cast(), self.len) };
    }
}
