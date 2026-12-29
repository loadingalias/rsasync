//! The io_uring declarations in use: three system calls, and the kernel structures and constants of
//! the ring.
//!
//! Each item agrees with `include/uapi/linux/io_uring.h` of Linux 6.1 and of Linux 7.0, the kernel
//! of Ubuntu 26.04. The system call numbers come from `include/uapi/asm-generic/unistd.h`
//! (aarch64) and `arch/x86/entry/syscalls/syscall_64.tbl` (x86_64) of Linux 6.1, and they are the
//! same on both. The error constants come from `include/uapi/asm-generic/errno-base.h` and
//! `errno.h`, which x86_64 and aarch64 both use. The flag of a write and the modes of `fallocate` in
//! an entry come from `include/uapi/linux/fs.h` and `falloc.h`. The C library, glibc or musl, gives
//! the calls.

use core::ffi::{c_int, c_long};
use core::mem::{offset_of, size_of};

#[expect(unsafe_code, reason = "the C library of each Linux target gives these functions")]
unsafe extern "C" {
    /// `long syscall(long number, ...)`. It returns -1 and sets `errno` on failure.
    pub(super) fn syscall(number: c_long, ...) -> c_long;
    /// `int getpagesize(void)` from the Linux C library (`unistd.h`).
    pub(super) fn getpagesize() -> c_int;
}

pub(super) const SYS_IO_URING_SETUP: c_long = 425;
pub(super) const SYS_IO_URING_ENTER: c_long = 426;
pub(super) const SYS_IO_URING_REGISTER: c_long = 427;

pub(crate) const EPERM: i32 = 1;
pub(crate) const ENOSYS: i32 = 38;
/// The time of a wait passed (`errno.h`).
pub(super) const ETIME: i32 = 62;
/// `EAGAIN` (`include/uapi/asm-generic/errno-base.h`): the call would wait.
pub(super) const EAGAIN: i32 = 11;

/// The kernel finds the completions of the ring only when it asks the device, in an enter or in
/// the thread of the ring.
#[cfg(linux_kernel)]
pub(super) const IORING_SETUP_IOPOLL: u32 = 1 << 0;
/// A kernel thread takes the entries and asks the device.
#[cfg(linux_kernel)]
pub(super) const IORING_SETUP_SQPOLL: u32 = 1 << 1;
/// That thread runs on the CPU of `sq_thread_cpu`.
#[cfg(linux_kernel)]
pub(super) const IORING_SETUP_SQ_AFF: u32 = 1 << 2;
pub(super) const IORING_SETUP_CQSIZE: u32 = 1 << 3;
/// The ring uses the thread of the ring `wq_fd`.
#[cfg(linux_kernel)]
pub(super) const IORING_SETUP_ATTACH_WQ: u32 = 1 << 5;
pub(super) const IORING_SETUP_TASKRUN_FLAG: u32 = 1 << 9;
/// The submission entries have 128 bytes, and the completion entries 32.
#[cfg(linux_kernel)]
pub(super) const IORING_SETUP_SQE128: u32 = 1 << 10;
#[cfg(linux_kernel)]
pub(super) const IORING_SETUP_CQE32: u32 = 1 << 11;
pub(super) const IORING_SETUP_SINGLE_ISSUER: u32 = 1 << 12;
pub(super) const IORING_SETUP_DEFER_TASKRUN: u32 = 1 << 13;

pub(super) const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;
pub(super) const IORING_FEAT_NODROP: u32 = 1 << 1;
/// Send and receive bundles, Linux 6.10.
pub(super) const IORING_FEAT_RECVSEND_BUNDLE: u32 = 1 << 14;
/// The minimum time of a wait, Linux 6.12.
pub(super) const IORING_FEAT_MIN_TIMEOUT: u32 = 1 << 15;

/// The thread of the ring sleeps, and only an enter with [`IORING_ENTER_SQ_WAKEUP`] wakes it.
#[cfg(linux_kernel)]
pub(super) const IORING_SQ_NEED_WAKEUP: u32 = 1 << 0;
pub(super) const IORING_SQ_CQ_OVERFLOW: u32 = 1 << 1;
pub(super) const IORING_SQ_TASKRUN: u32 = 1 << 2;
pub(super) const IORING_ENTER_GETEVENTS: u32 = 1 << 0;
#[cfg(linux_kernel)]
pub(super) const IORING_ENTER_SQ_WAKEUP: u32 = 1 << 1;
/// The argument of the call is an `io_uring_getevents_arg`, Linux 5.11.
pub(super) const IORING_ENTER_EXT_ARG: u32 = 1 << 3;
/// The timeout of the argument is an instant of the clock of the ring, Linux 6.12.
pub(super) const IORING_ENTER_ABS_TIMER: u32 = 1 << 5;

pub(super) const IORING_OFF_SQ_RING: i64 = 0;
pub(super) const IORING_OFF_SQES: i64 = 0x1000_0000;

pub(super) const IORING_UNREGISTER_BUFFERS: u32 = 1;
/// `IORING_UNREGISTER_FILES`: the end of the file table, which drops its references of the files.
pub(super) const IORING_UNREGISTER_FILES: u32 = 3;
/// `IORING_REGISTER_FILES_UPDATE` (Linux 5.5): new descriptors for places of the file table.
pub(super) const IORING_REGISTER_FILES_UPDATE: u32 = 6;
/// `IORING_REGISTER_FILES2` (Linux 5.13): a file table from an `io_uring_rsrc_register`.
pub(super) const IORING_REGISTER_FILES2: u32 = 13;
/// `IORING_REGISTER_BUFFERS2` (Linux 5.13): a buffer table from an `io_uring_rsrc_register`.
pub(super) const IORING_REGISTER_BUFFERS2: u32 = 15;
/// `IORING_REGISTER_BUFFERS_UPDATE` (Linux 5.13): new regions for places of the buffer table.
pub(super) const IORING_REGISTER_BUFFERS_UPDATE: u32 = 16;
/// `IORING_RSRC_REGISTER_SPARSE` (Linux 5.19): each place of the table starts empty.
pub(super) const IORING_RSRC_REGISTER_SPARSE: u32 = 1;
pub(super) const IORING_REGISTER_EVENTFD: u32 = 4;
pub(super) const IORING_UNREGISTER_EVENTFD: u32 = 5;
pub(super) const IORING_REGISTER_PROBE: u32 = 8;
pub(super) const IORING_REGISTER_PBUF_RING: u32 = 22;
/// The clock of the timeouts of the waits of the ring (`struct io_uring_clock_register`), Linux
/// 6.12.
pub(super) const IORING_REGISTER_CLOCK: u32 = 29;
/// `CLOCK_MONOTONIC` and `CLOCK_BOOTTIME` (`include/uapi/linux/time.h`).
pub(super) const CLOCK_MONOTONIC: u32 = 1;
pub(super) const CLOCK_BOOTTIME: u32 = 7;
pub(super) const IORING_UNREGISTER_PBUF_RING: u32 = 23;
/// A cross-ring message from a thread with no ring, Linux 6.13.
pub(super) const IORING_REGISTER_SEND_MSG_RING: u32 = 31;

/// The kernel allocates the buffer ring, Linux 6.4.
pub(super) const IOU_PBUF_RING_MMAP: u16 = 1;
/// Incremental buffer consumption, Linux 6.12.
pub(super) const IOU_PBUF_RING_INC: u16 = 2;

pub(super) const IO_URING_OP_SUPPORTED: u16 = 1 << 0;

pub(crate) const IORING_OP_NOP: u8 = 0;
pub(crate) const IORING_OP_POLL_ADD: u8 = 6;
pub(crate) const IORING_OP_ACCEPT: u8 = 13;
pub(crate) const IORING_OP_ASYNC_CANCEL: u8 = 14;
pub(crate) const IORING_OP_READV: u8 = 1;
pub(crate) const IORING_OP_WRITEV: u8 = 2;
pub(crate) const IORING_OP_FSYNC: u8 = 3;
#[cfg(linux_kernel)]
pub(super) const IORING_OP_READ_FIXED: u8 = 4;
#[cfg(linux_kernel)]
pub(super) const IORING_OP_WRITE_FIXED: u8 = 5;
pub(crate) const IORING_OP_FALLOCATE: u8 = 17;
pub(crate) const IORING_OP_OPENAT: u8 = 18;
pub(crate) const IORING_OP_STATX: u8 = 21;
pub(crate) const IORING_OP_RENAMEAT: u8 = 35;
pub(crate) const IORING_OP_UNLINKAT: u8 = 36;
pub(crate) const IORING_OP_READ: u8 = 22;
pub(crate) const IORING_OP_WRITE: u8 = 23;
pub(crate) const IORING_OP_SENDMSG: u8 = 9;
pub(crate) const IORING_OP_RECVMSG: u8 = 10;
pub(crate) const IORING_OP_CONNECT: u8 = 16;
pub(crate) const IORING_OP_SHUTDOWN: u8 = 34;
pub(crate) const IORING_OP_SEND: u8 = 26;
pub(crate) const IORING_OP_RECV: u8 = 27;
pub(crate) const IORING_OP_MSG_RING: u8 = 40;
#[cfg(linux_kernel)]
pub(super) const IORING_OP_URING_CMD: u8 = 46;
/// `NVME_URING_CMD_IO`: `_IOWR('N', 0x80, struct nvme_uring_cmd)`.
#[cfg(linux_kernel)]
pub(super) const NVME_URING_CMD_IO: u64 = 0xC048_4E80;
/// The command names a registered buffer, in `rw_flags`.
#[cfg(linux_kernel)]
pub(super) const IORING_URING_CMD_FIXED: u32 = 1 << 0;
#[cfg(linux_kernel)]
pub(crate) const IORING_OP_SEND_ZC: u8 = 47;
#[cfg(linux_kernel)]
pub(crate) const IORING_OP_SENDMSG_ZC: u8 = 48;
/// Linux 6.7.
pub(super) const IORING_OP_WAITID: u8 = 50;
/// Linux 6.9.
pub(crate) const IORING_OP_FTRUNCATE: u8 = 55;
/// Linux 6.11.
pub(crate) const IORING_OP_BIND: u8 = 56;
/// Linux 6.11.
pub(crate) const IORING_OP_LISTEN: u8 = 57;
/// Linux 6.15.
pub(super) const IORING_OP_RECV_ZC: u8 = 58;

/// `IOSQE_IO_LINK`: the next entry starts after this one succeeds, and fails with `ECANCELED`
/// when this one fails.
pub(crate) const IOSQE_IO_LINK: u8 = 1 << 2;
/// `IOSQE_FIXED_FILE`: the `fd` of the entry is a place of the registered file table.
pub(crate) const IOSQE_FIXED_FILE: u8 = 1 << 0;
pub(crate) const IOSQE_BUFFER_SELECT: u8 = 1 << 5;
/// `IOSQE_CQE_SKIP_SUCCESS` (Linux 5.17): the entry posts a completion only when it fails.
pub(crate) const IOSQE_CQE_SKIP_SUCCESS: u8 = 1 << 6;

/// `IORING_RECVSEND_POLL_FIRST` (Linux 5.19), in the `ioprio` of a receive: the receive waits for
/// data before its first try, so a socket that has no data takes no failed call.
pub(crate) const IORING_RECVSEND_POLL_FIRST: u16 = 1 << 0;
/// `IORING_RECV_MULTISHOT` (Linux 6.0), in the `ioprio` of a receive: the receive stays armed and
/// posts one completion with `IORING_CQE_F_MORE` for each buffer that it fills.
pub(crate) const IORING_RECV_MULTISHOT: u16 = 1 << 1;
/// The kernel keeps the rest of this buffer, independently of `IORING_CQE_F_MORE`.
#[cfg(linux_kernel)]
pub(crate) const IORING_CQE_F_BUF_MORE: u32 = 1 << 4;
pub(crate) const IORING_CQE_F_BUFFER: u32 = 1 << 0;
pub(crate) const IORING_CQE_BUFFER_SHIFT: u32 = 16;
pub(crate) const IORING_CQE_F_MORE: u32 = 1 << 1;
#[cfg(linux_kernel)]
pub(crate) const IORING_CQE_F_NOTIF: u32 = 1 << 3;
#[cfg(linux_kernel)]
pub(super) const IORING_RECVSEND_FIXED_BUF: u16 = 1 << 2;
#[cfg(linux_kernel)]
pub(super) const IORING_SEND_ZC_REPORT_USAGE: u16 = 1 << 3;
#[cfg(linux_kernel)]
pub(crate) const IORING_NOTIF_USAGE_ZC_COPIED: u32 = 1 << 31;

/// `IORING_POLL_ADD_MULTI` (Linux 5.13), in the `len` of a poll: the poll stays, and each edge completes it.
pub(super) const IORING_POLL_ADD_MULTI: u32 = 1 << 0;
/// `POLLIN` (`include/uapi/asm-generic/poll.h`): the descriptor is readable.
pub(super) const POLLIN: u32 = 0x1;
/// `POLLOUT` (`include/uapi/asm-generic/poll.h`): the descriptor is writable.
pub(super) const POLLOUT: u32 = 0x4;
/// The system call number of `preadv2` (Linux 4.6), which Bionic gives only from API 33.
pub(super) const SYS_PREADV2: c_long = if cfg!(target_arch = "aarch64") { 286 } else { 327 };

/// `RWF_NOWAIT` (`include/uapi/linux/fs.h`): a read that would wait ends with `EAGAIN`.
pub(super) const RWF_NOWAIT: c_int = 0x8;
/// `MSG_NOSIGNAL` (`include/linux/socket.h`, and `sys/socket.h` of the macOS 27.2 SDK): a send to a
/// closed peer gives `EPIPE` and raises no `SIGPIPE`.
#[cfg(not(target_vendor = "apple"))]
pub(super) const MSG_NOSIGNAL: u32 = 0x4000;
#[cfg(target_vendor = "apple")]
pub(super) const MSG_NOSIGNAL: u32 = 0x8_0000;
/// The flags of a new descriptor, from their declarations in `rssocket::sys`, as the `u32`
/// flags of an entry.
#[cfg(linux_kernel)]
pub(super) const SOCK_NONBLOCK: u32 = rssocket::sys::SOCK_NONBLOCK.cast_unsigned();
#[cfg(linux_kernel)]
pub(super) const SOCK_CLOEXEC: u32 = rssocket::sys::SOCK_CLOEXEC.cast_unsigned();

/// `IORING_FSYNC_DATASYNC`: the sync of `IORING_OP_FSYNC` is `fdatasync`, not `fsync`.
pub(crate) const IORING_FSYNC_DATASYNC: u32 = 1 << 0;

/// The flag of a data-sync write (`RWF_DSYNC`), and the modes of `fallocate`, as an entry holds
/// them. The pollers of epoll and kqueue read the same entries, so these values exist on each
/// target.
pub(crate) const RWF_DSYNC: u32 = 0x2;
/// No flag of Linux: on macOS, a sync or a data-sync write with it ends with `F_BARRIERFSYNC`, which
/// orders the writes, in place of `F_FULLFSYNC`. No entry of a ring holds it.
pub(crate) const ORDERED: u32 = 1 << 31;
pub(crate) const FALLOC_FL_KEEP_SIZE: u32 = 0x1;
pub(crate) const FALLOC_FL_PUNCH_HOLE: u32 = 0x2;

/// The command of `IORING_OP_MSG_RING` that posts `len` and `off` as a completion of the target.
pub(super) const IORING_MSG_DATA: u64 = 0;

/// `struct io_sqring_offsets`. Linux 6.5 renamed `resv2` to `user_addr`.
#[repr(C)]
#[derive(Debug, Default)]
pub(super) struct SqOffsets {
    pub(super) head: u32,
    pub(super) tail: u32,
    pub(super) ring_mask: u32,
    pub(super) ring_entries: u32,
    pub(super) flags: u32,
    pub(super) dropped: u32,
    pub(super) array: u32,
    pub(super) resv1: u32,
    pub(super) user_addr: u64,
}

/// `struct io_cqring_offsets`. Linux 6.5 renamed `resv2` to `user_addr`.
#[repr(C)]
#[derive(Debug, Default)]
pub(super) struct CqOffsets {
    pub(super) head: u32,
    pub(super) tail: u32,
    pub(super) ring_mask: u32,
    pub(super) ring_entries: u32,
    pub(super) overflow: u32,
    pub(super) cqes: u32,
    pub(super) flags: u32,
    pub(super) resv1: u32,
    pub(super) user_addr: u64,
}

/// `struct io_uring_params`.
#[repr(C)]
#[derive(Debug, Default)]
pub(super) struct Params {
    pub(super) sq_entries: u32,
    pub(super) cq_entries: u32,
    pub(super) flags: u32,
    pub(super) sq_thread_cpu: u32,
    pub(super) sq_thread_idle: u32,
    pub(super) features: u32,
    pub(super) wq_fd: u32,
    pub(super) resv: [u32; 3],
    pub(super) sq_off: SqOffsets,
    pub(super) cq_off: CqOffsets,
}

/// `struct io_uring_sqe`, 64 bytes. Each field has the name of the first member of its union.
#[repr(C)]
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Sqe {
    pub(crate) opcode: u8,
    pub(crate) flags: u8,
    pub(crate) ioprio: u16,
    pub(crate) fd: i32,
    pub(crate) off: u64,
    pub(crate) addr: u64,
    pub(crate) len: u32,
    pub(crate) rw_flags: u32,
    pub(crate) user_data: u64,
    pub(crate) buf_index: u16,
    pub(crate) personality: u16,
    pub(crate) splice_fd_in: i32,
    pub(crate) addr3: u64,
    pub(crate) pad2: u64,
}

/// `struct nvme_uring_cmd` (`include/uapi/linux/nvme_ioctl.h`), 72 bytes, from byte
/// [`NVME_COMMAND_AT`] of an entry of 128 bytes. Two command words are one field here. Each target is
/// little-endian, so the first word is the low half.
#[cfg(linux_kernel)]
#[repr(C)]
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct NvmeCommand {
    pub(crate) opcode: u8,
    pub(crate) flags: u8,
    pub(crate) rsvd1: u16,
    pub(crate) nsid: u32,
    pub(crate) cdw2: u64,
    pub(crate) metadata: u64,
    pub(crate) addr: u64,
    pub(crate) metadata_len: u32,
    pub(crate) data_len: u32,
    pub(crate) cdw10: u64,
    pub(crate) cdw12: u64,
    pub(crate) cdw14: u64,
    pub(crate) timeout_ms: u32,
    pub(crate) rsvd2: u32,
}

/// The offset of `cmd` in `struct io_uring_sqe`.
#[cfg(linux_kernel)]
pub(super) const NVME_COMMAND_AT: usize = 48;

#[cfg(linux_kernel)]
const _: () = {
    assert!(NVME_COMMAND_AT + size_of::<NvmeCommand>() <= 2 * size_of::<Sqe>());
    assert!(size_of::<NvmeCommand>() == 72);
    assert!(offset_of!(NvmeCommand, addr) == 24);
    assert!(offset_of!(NvmeCommand, cdw10) == 40);
    assert!(offset_of!(NvmeCommand, timeout_ms) == 64);
};

/// `struct io_uring_rsrc_register`, the argument of `IORING_REGISTER_FILES2` and `IORING_REGISTER_BUFFERS2`.
#[repr(C)]
#[derive(Debug, Default)]
pub(super) struct RsrcRegister {
    pub(super) nr: u32,
    pub(super) flags: u32,
    pub(super) resv2: u64,
    pub(super) data: u64,
    pub(super) tags: u64,
}

/// `struct io_uring_rsrc_update`, the argument of `IORING_REGISTER_FILES_UPDATE`: the first place,
/// and the address of the descriptors for it and the places after it.
#[repr(C)]
#[derive(Debug, Default)]
pub(super) struct RsrcUpdate {
    pub(super) offset: u32,
    pub(super) resv: u32,
    pub(super) data: u64,
}

/// `struct io_uring_rsrc_update2`, the argument of `IORING_REGISTER_BUFFERS_UPDATE`: the first place, and
/// the address and the count of the regions for it and the places after it.
#[repr(C)]
#[derive(Debug, Default)]
pub(super) struct RsrcUpdate2 {
    pub(super) offset: u32,
    pub(super) resv: u32,
    pub(super) data: u64,
    pub(super) tags: u64,
    pub(super) nr: u32,
    pub(super) resv2: u32,
}

/// `struct io_uring_cqe`, 16 bytes: a ring without `IORING_SETUP_CQE32`.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Cqe {
    pub(crate) user_data: u64,
    pub(crate) res: i32,
    pub(crate) flags: u32,
}

/// `struct io_uring_probe_op`.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub(super) struct ProbeOp {
    pub(super) op: u8,
    pub(super) resv: u8,
    pub(super) flags: u16,
    pub(super) resv2: u32,
}

/// The number of entries in [`Probe`]: one for each value of the `u8` opcode.
pub(super) const PROBE_OPS: u32 = 256;

/// `struct io_uring_probe` with room for every opcode.
#[repr(C)]
#[derive(Debug)]
pub(super) struct Probe {
    pub(super) last_op: u8,
    pub(super) ops_len: u8,
    pub(super) resv: u16,
    pub(super) resv2: [u32; 3],
    pub(super) ops: [ProbeOp; PROBE_OPS as usize],
}

impl Probe {
    /// The kernel refuses a probe whose memory is not zero.
    pub(super) const ZERO: Self = Self {
        last_op: 0,
        ops_len: 0,
        resv: 0,
        resv2: [0; 3],
        ops: [ProbeOp {
            op: 0,
            resv: 0,
            flags: 0,
            resv2: 0,
        }; PROBE_OPS as usize],
    };
}

/// `struct io_uring_buf`: one buffer of a provided buffer ring, 16 bytes. Its last field, `resv`,
/// overlays the tail of the ring in the first entry, so the driver never writes it.
pub(crate) const BUF_SIZE: usize = 16;
pub(crate) const BUF_LEN: usize = 8;
pub(crate) const BUF_BID: usize = 12;
/// The byte offset of the tail in `struct io_uring_buf_ring`.
pub(crate) const BUF_RING_TAIL: usize = 14;

/// `struct io_uring_buf_reg`. Linux 6.4 renamed `pad` to `flags`.
#[repr(C)]
#[derive(Debug, Default)]
pub(super) struct BufReg {
    pub(super) ring_addr: u64,
    pub(super) ring_entries: u32,
    pub(super) bgid: u16,
    pub(super) flags: u16,
    pub(super) resv: [u64; 3],
}

/// `struct __kernel_timespec`.
#[repr(C)]
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct KernelTimespec {
    pub(super) tv_sec: i64,
    pub(super) tv_nsec: i64,
}

impl From<core::time::Duration> for KernelTimespec {
    fn from(time: core::time::Duration) -> Self {
        Self {
            tv_sec: i64::try_from(time.as_secs()).unwrap_or(i64::MAX),
            tv_nsec: i64::from(time.subsec_nanos()),
        }
    }
}

/// `struct io_uring_getevents_arg`. Linux 6.12 renamed `pad` to `min_wait_usec`. An earlier kernel
/// refuses a value other than 0.
#[repr(C)]
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct GeteventsArg {
    pub(super) sigmask: u64,
    pub(super) sigmask_sz: u32,
    pub(super) min_wait_usec: u32,
    pub(super) ts: u64,
}

const _: () = {
    assert!(size_of::<KernelTimespec>() == 16);
    assert!(offset_of!(KernelTimespec, tv_nsec) == 8);
    assert!(size_of::<GeteventsArg>() == 24);
    assert!(offset_of!(GeteventsArg, sigmask_sz) == 8);
    assert!(offset_of!(GeteventsArg, min_wait_usec) == 12);
    assert!(offset_of!(GeteventsArg, ts) == 16);
    assert!(size_of::<SqOffsets>() == 40);
    assert!(offset_of!(SqOffsets, flags) == 16);
    assert!(offset_of!(SqOffsets, array) == 24);
    assert!(offset_of!(SqOffsets, user_addr) == 32);
    assert!(size_of::<CqOffsets>() == 40);
    assert!(offset_of!(CqOffsets, cqes) == 20);
    assert!(offset_of!(CqOffsets, user_addr) == 32);
    assert!(size_of::<Params>() == 120);
    assert!(offset_of!(Params, features) == 20);
    assert!(offset_of!(Params, sq_off) == 40);
    assert!(offset_of!(Params, cq_off) == 80);
    assert!(size_of::<Sqe>() == 64);
    assert!(offset_of!(Sqe, fd) == 4);
    assert!(offset_of!(Sqe, off) == 8);
    assert!(offset_of!(Sqe, addr) == 16);
    assert!(offset_of!(Sqe, len) == 24);
    assert!(offset_of!(Sqe, rw_flags) == 28);
    assert!(offset_of!(Sqe, user_data) == 32);
    assert!(offset_of!(Sqe, buf_index) == 40);
    assert!(offset_of!(Sqe, personality) == 42);
    assert!(offset_of!(Sqe, splice_fd_in) == 44);
    assert!(offset_of!(Sqe, addr3) == 48);
    assert!(size_of::<Cqe>() == 16);
    assert!(offset_of!(Cqe, res) == 8);
    assert!(offset_of!(Cqe, flags) == 12);
    assert!(size_of::<ProbeOp>() == 8);
    assert!(offset_of!(ProbeOp, flags) == 2);
    assert!(offset_of!(Probe, ops) == 16);
    assert!(size_of::<BufReg>() == 40);
    assert!(offset_of!(BufReg, bgid) == 12);
    assert!(offset_of!(BufReg, flags) == 14);
    assert!(size_of::<RsrcUpdate2>() == 32);
    assert!(offset_of!(RsrcUpdate2, nr) == 24);
};
