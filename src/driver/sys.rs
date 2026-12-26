//! The declarations of the wake descriptor, `eventfd`, of `poll`, which the probe of the
//! descriptor and the poller use, of `fcntl`, which the adoption of a pipe end uses, of the file
//! calls, of `connect`, which the poller and IPC streams use, of `sendfile` and the signal mask,
//! which a job of a file range uses, and of `syscall`, from the C library, glibc or musl. Child
//! processes have their own declarations (`process/sys.rs`).
//!
//! Each item agrees with `sys/eventfd.h`, `poll.h`, and `fcntl.h` of glibc and musl, and with
//! `include/uapi/asm-generic/fcntl.h` and `include/uapi/asm-generic/poll.h` of Linux 6.1, which
//! x86_64 and aarch64 both use. The file items agree with `include/uapi/linux/fcntl.h` and
//! `include/uapi/linux/stat.h` of Linux 6.1 and 7.0. Two open flags have other values on aarch64,
//! from `arch/arm64/include/uapi/asm/fcntl.h`, and the numbers of `statx` and `rt_sigtimedwait` come
//! from `arch/x86/entry/syscalls/syscall_64.tbl` (x86_64) and `include/uapi/asm-generic/unistd.h`
//! (aarch64). `connect` agrees with `sys/socket.h` of glibc and musl.

use core::ffi::{c_int, c_long, c_short, c_uint, c_ulong, c_void};

#[expect(unsafe_code, reason = "the C library of each Linux target gives these functions")]
unsafe extern "C" {
    /// `int eventfd(unsigned int initval, int flags)`.
    pub(super) fn eventfd(initval: c_uint, flags: c_int) -> c_int;
    /// `int poll(struct pollfd *fds, nfds_t nfds, int timeout)`, with `nfds_t` an
    /// `unsigned long`.
    pub(super) fn poll(fds: *mut PollFd, nfds: c_ulong, timeout: c_int) -> c_int;
}

/// `struct pollfd`.
#[repr(C)]
pub(super) struct PollFd {
    pub(super) fd: c_int,
    pub(super) events: c_short,
    pub(super) revents: c_short,
}

pub(super) const POLLIN: c_short = 0x1;

const _: () = {
    assert!(size_of::<PollFd>() == 8);
    assert!(core::mem::offset_of!(PollFd, events) == 4);
    assert!(core::mem::offset_of!(PollFd, revents) == 6);
};

/// `EFD_CLOEXEC` is `O_CLOEXEC`, and `EFD_NONBLOCK` is `O_NONBLOCK`.
pub(super) const EFD_CLOEXEC: c_int = 0o2_000_000;
pub(super) const EFD_NONBLOCK: c_int = 0o4_000;

#[expect(unsafe_code, reason = "the C library of each Linux target gives this function")]
unsafe extern "C" {
    /// `int fcntl(int fd, int cmd, ...)`.
    pub(super) fn fcntl(fd: c_int, cmd: c_int, ...) -> c_int;
}

/// The commands of `fcntl` (`include/uapi/asm-generic/fcntl.h` and `include/uapi/linux/fcntl.h`):
/// read the file status flags, duplicate with close on exec, or read the capacity of a pipe.
pub(super) const F_GETFL: c_int = 3;
#[cfg(target_os = "linux")]
pub(super) const F_DUPFD_CLOEXEC: c_int = 1030;
pub(super) const F_GETPIPE_SZ: c_int = 1032;
/// The access mode of the file status flags, and its values.
pub(super) const O_ACCMODE: c_int = 0o3;
pub(super) const O_RDONLY: c_int = 0o0;
pub(super) const O_WRONLY: c_int = 0o1;
pub(super) const O_RDWR: c_int = 0o2;

/// The open flags of a file (`include/uapi/asm-generic/fcntl.h`).
pub(super) const O_CREAT: c_int = 0o100;
pub(super) const O_EXCL: c_int = 0o200;
pub(super) const O_TRUNC: c_int = 0o1_000;
pub(super) const O_CLOEXEC: c_int = 0o2_000_000;
#[cfg(target_arch = "x86_64")]
pub(super) const O_DIRECT: c_int = 0o40_000;
#[cfg(target_arch = "aarch64")]
pub(super) const O_DIRECT: c_int = 0o200_000;
#[cfg(target_arch = "x86_64")]
pub(super) const O_DIRECTORY: c_int = 0o200_000;
#[cfg(target_arch = "aarch64")]
pub(super) const O_DIRECTORY: c_int = 0o40_000;

/// The current directory as the directory of a path (`include/uapi/linux/fcntl.h`).
pub(super) const AT_FDCWD: c_int = -100;
/// A `statx` of the descriptor itself, with an empty path.
pub(super) const AT_EMPTY_PATH: c_int = 0x1000;
/// A `statx` that keeps the attributes that the kernel has, with no call to a remote server.
pub(super) const AT_STATX_DONT_SYNC: c_int = 0x4000;

/// The fields of `statx` (`include/uapi/linux/stat.h`): the type of the file, the length, and the
/// alignment of direct I/O (Linux 6.1).
pub(super) const STATX_TYPE: c_uint = 0x1;
pub(super) const STATX_SIZE: c_uint = 0x200;
pub(super) const STATX_DIOALIGN: c_uint = 0x2000;

/// `struct statx`, 256 bytes: the fields that the driver reads, and the others as spare words.
#[repr(C)]
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Statx {
    pub(super) mask: u32,
    _before_mode: [u32; 6],
    pub(super) mode: u16,
    _before_size: [u16; 5],
    pub(super) size: u64,
    _before_device: [u64; 10],
    /// The major and the minor number: of a device file, and of the file system.
    pub(super) rdev: [u32; 2],
    pub(super) dev: [u32; 2],
    _mount: u64,
    pub(super) dio_mem_align: u32,
    pub(super) dio_offset_align: u32,
    _spare: [u64; 12],
}

const _: () = {
    assert!(size_of::<Statx>() == 256);
    assert!(core::mem::offset_of!(Statx, mode) == 28);
    assert!(core::mem::offset_of!(Statx, size) == 40);
    assert!(core::mem::offset_of!(Statx, rdev) == 128);
    assert!(core::mem::offset_of!(Statx, dev) == 136);
    assert!(core::mem::offset_of!(Statx, dio_mem_align) == 152);
    assert!(core::mem::offset_of!(Statx, dio_offset_align) == 156);
};

/// The type in the mode of a file, and a block device (`include/uapi/linux/stat.h`).
pub(super) const S_IFMT: u16 = 0o170_000;
pub(super) const S_IFBLK: u16 = 0o060_000;

#[cfg(target_arch = "x86_64")]
pub(super) const SYS_STATX: c_long = 332;
#[cfg(target_arch = "aarch64")]
pub(super) const SYS_STATX: c_long = 291;

/// `rt_sigtimedwait(const sigset_t *set, siginfo_t *info, const struct timespec *timeout, size_t
/// sigsetsize)`, with a set of 8 bytes and two 64-bit words in a `struct timespec`.
#[cfg(target_arch = "x86_64")]
pub(super) const SYS_RT_SIGTIMEDWAIT: c_long = 128;
#[cfg(target_arch = "aarch64")]
pub(super) const SYS_RT_SIGTIMEDWAIT: c_long = 137;

#[expect(unsafe_code, reason = "the C library of each Linux target gives this function")]
unsafe extern "C" {
    /// `long syscall(long number, ...)`, for `statx`, which older C libraries do not have, and for
    /// `rt_sigtimedwait`, whose C function Bionic gives only from API 23. It returns -1 and sets
    /// `errno` on failure.
    pub(super) fn syscall(number: c_long, ...) -> c_long;
}

#[expect(unsafe_code, reason = "the C library of each Linux target gives this function")]
unsafe extern "C" {
    /// `int connect(int sockfd, const struct sockaddr *addr, socklen_t addrlen)`.
    pub(super) fn connect(sockfd: c_int, addr: *const c_void, addrlen: c_uint) -> c_int;

    /// `int shutdown(int sockfd, int how)`.
    pub(super) fn shutdown(sockfd: c_int, how: c_int) -> c_int;
}

/// A `sigset_t` of 1,024 bits, as glibc and musl have it. Signal `n` has the bit `n - 1`. Bionic
/// uses the first word.
pub(super) type SignalSet = [u64; 16];

/// `SIGPIPE`, and the operations of `pthread_sigmask` (`include/uapi/asm-generic/signal.h` and
/// `signal-defs.h`).
pub(super) const SIGPIPE: u32 = 13;
pub(super) const SIG_BLOCK: c_int = 0;
pub(super) const SIG_SETMASK: c_int = 2;

#[expect(unsafe_code, reason = "the C library of each Linux target gives these functions")]
unsafe extern "C" {
    /// `ssize_t sendfile(int out_fd, int in_fd, off_t *offset, size_t count)`, with a 64-bit
    /// `off_t` on both targets.
    pub(super) fn sendfile(out_fd: c_int, in_fd: c_int, offset: *mut i64, count: usize) -> isize;
    /// `int pthread_sigmask(int how, const sigset_t *set, sigset_t *oldset)`.
    pub(super) fn pthread_sigmask(how: c_int, set: *const SignalSet, oldset: *mut SignalSet) -> c_int;
}
