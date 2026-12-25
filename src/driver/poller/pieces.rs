//! The stream sends of macOS, in calls that XNU runs whole or not at all.
//!
//! XNU `sosend` (`bsd/kern/uipc_socket.c`) gives the bytes of one call to the protocol in chunks of
//! at most `sosendmaxchain` (65536) bytes. A failed allocation of a later chunk returns `ENOBUFS`,
//! and `sosendcheck` can return `ENOMEM` before one. `sendit` (`bsd/kern/uipc_syscalls.c`) then
//! gives the error and no count, although the earlier chunks are in the stream. So each stream send
//! runs in calls of at most one chunk ([`send`]), with the send low-water mark of the socket at that
//! size ([`Mark`]). Then `sosendcheck` gives `EWOULDBLOCK` unless the whole call fits, and each call
//! sends all of its bytes or none: a refusal of memory means that no byte of the call went.
//!
//! The owner of the socket keeps the mark, and `tcp::Path` takes the size of the calls from it into
//! the entry of the send. So the poller, and a first try outside it (`poller::send_now`), run the
//! same calls.
//!
//! The calls also keep the send buffer as full as one large call does. XNU `tcp_output`
//! (`bsd/netinet/tcp_output.c`) grows the send buffer of TCP only while it is at least 7/8 full, so
//! a call is at most 1/8 of the default buffer (`net.inet.tcp.sendspace`, 128 KiB). With 64 KiB
//! calls, the buffer stays at 128 KiB.

use core::ffi::c_int;
use core::num::NonZeroU16;
use core::ptr;
use core::sync::atomic::{AtomicU16, Ordering};
use core::time::Duration;
use std::os::fd::{AsRawFd as _, BorrowedFd, RawFd};
use std::thread;

use rssocket::option;
use rssocket::sys::{IoVec, MSG_DONTWAIT, MsgHdr, SOL_SOCKET, sendmsg};

use super::{RETRY_US_FIRST, call, counted, pointer, sys};
use crate::uring::Sqe;
use crate::uring::sys as ring;

/// The most bytes of one call: 1/8 of the default send buffer of TCP, below the 64 KiB of
/// `sosendmaxchain`.
const PIECE: u16 = 16 << 10;

/// The most regions of one call. A window of more regions sends fewer bytes in its call.
const REGIONS: usize = 64;

/// The bytes after which one send step ends: 8 MiB, the largest send buffer of macOS
/// (`kern.ipc.maxsockbuf`). So a peer that reads as fast as the calls write stops no turn.
const STEP_BYTES: usize = 8 << 20;

/// `SO_SNDLOWAT` of `sys/socket.h` of the macOS 27.2 SDK.
const SO_SNDLOWAT: c_int = 0x1003;

/// The send low-water mark of a stream socket, which is also the most bytes of one of its calls: 0
/// until its first send sets it, so a stream that only receives makes no call for it.
#[derive(Debug, Default)]
pub(in crate::driver) struct Mark(AtomicU16);

impl Mark {
    /// The mark of `socket`. The first call sets it to [`PIECE`], and the kernel keeps at most the
    /// send buffer. Gives `None` when the kernel refuses it, as it does after a reset. One whole
    /// call then gives the error of the socket.
    #[inline]
    pub(in crate::driver) fn get(&self, socket: BorrowedFd<'_>) -> Option<NonZeroU16> {
        // Ordering: `Relaxed`: the mark guards no other memory, and each send can set it again.
        NonZeroU16::new(self.0.load(Ordering::Relaxed)).or_else(|| self.set(socket))
    }

    #[cold]
    fn set(&self, socket: BorrowedFd<'_>) -> Option<NonZeroU16> {
        option::set(socket, SOL_SOCKET, SO_SNDLOWAT, &c_int::from(PIECE)).ok()?;
        let kept: c_int = option::get(socket, SOL_SOCKET, SO_SNDLOWAT).ok()?;
        let mark = u16::try_from(kept).unwrap_or(PIECE).min(PIECE);
        self.0.store(mark, Ordering::Relaxed);
        NonZeroU16::new(mark)
    }

    /// Forgets the mark: the next send sets it again. The slot of the socket has another socket, or
    /// its send buffer changed.
    pub(in crate::driver) fn clear(&self) {
        self.0.store(0, Ordering::Relaxed);
    }
}

/// Runs the stream send `sqe` in calls of at most `piece` bytes, with no wait. It ends at the first
/// call that the socket does not take whole, after [`STEP_BYTES`], or at its last byte. Gives the
/// exact count of the bytes that went, or the error of the first call, of which no byte went.
///
/// # Safety
///
/// The memory that `sqe` names lives, and nothing writes it, during the call.
#[expect(unsafe_code, reason = "the entry names the regions of the send")]
pub(super) unsafe fn send(sqe: &Sqe, piece: NonZeroU16) -> Result<i32, i32> {
    // SAFETY: the contract of the caller.
    let mut pieces = unsafe { Pieces::new(sqe) };
    let mut sent = 0;
    while sent < STEP_BYTES {
        match pieces.call(piece.get().into()) {
            Ok((len, taken)) => {
                sent += taken;
                if taken < len || pieces.rest == 0 {
                    break;
                }
            }
            // The next send gives the error of the socket, after the count of this one.
            Err(_) if sent > 0 => break,
            Err(errno) => return Err(errno),
        }
    }
    Ok(i32::try_from(sent).unwrap_or(i32::MAX))
}

/// Sends at most `len` bytes of `file` from `offset` on the stream `socket`, in calls as those of
/// [`send`], with no wait for room. The thread can wait for the reads of the file. Gives the exact
/// count of the bytes that went, which is 0 at the end of the file, or the error of the first call.
///
/// The process reads the bytes, because XNU `sendfile` can stop the network of other programs. It
/// waits without a limit while the system has no free network buffer (`alloc_sendpkt` of
/// `bsd/kern/uipc_syscalls.c`). After 5 s of such a wait, the kernel disconnects all sockets of the
/// process whose sockets hold the most bytes (`mbuf_watchdog_defunct` of `bsd/kern/uipc_mbuf.c`). A
/// send gives `ENOBUFS` in place of that wait.
#[expect(unsafe_code, reason = "the read writes an array of this function")]
pub(in crate::driver) fn send_file(
    socket: BorrowedFd<'_>,
    file: BorrowedFd<'_>,
    offset: i64,
    len: u32,
) -> Result<i32, i32> {
    let mut buffer = [0_u8; PIECE as usize];
    let piece = Mark::default().get(socket).map_or(PIECE, NonZeroU16::get);
    let mut sent = 0;
    while sent < len {
        let place = offset.saturating_add(sent.into());
        let size = usize::from(piece).min((len - sent) as usize);
        // SAFETY: `size` is at most the length of the array.
        let read = counted(unsafe { sys::pread(file.as_raw_fd(), buffer.as_mut_ptr().cast(), size, place) });
        let read = match read {
            Ok(read) if read > 0 => read.cast_unsigned(),
            // The next step meets the end or the error, after the count of this one.
            Err(errno) if sent == 0 => return Err(errno),
            _ => break,
        };
        match call(&Sqe::send(socket.as_raw_fd(), buffer.as_ptr(), read), None) {
            Ok(taken) => sent += taken.cast_unsigned(),
            Err(_) if sent > 0 => break,
            // No event tells when the kernel has memory again, so this thread waits.
            Err(sys::ENOBUFS | sys::ENOMEM) => {
                thread::sleep(Duration::from_micros(RETRY_US_FIRST));
                return Err(sys::EAGAIN);
            }
            Err(errno) => return Err(errno),
        }
    }
    Ok(sent.cast_signed())
}

/// The regions of a stream send entry, and the place of its next call.
struct Pieces<'a> {
    fd: RawFd,
    flags: c_int,
    regions: Regions<'a>,
    /// The region, and the byte in it, where the next call starts.
    region: usize,
    within: usize,
    /// The bytes that no call sent.
    rest: usize,
}

/// The one region of `IORING_OP_SEND`, or the regions of the message of `IORING_OP_SENDMSG`.
enum Regions<'a> {
    One(IoVec),
    Many(&'a [IoVec]),
}

impl<'a> Pieces<'a> {
    /// The regions of the send entry `sqe`.
    ///
    /// # Safety
    ///
    /// The memory that `sqe` names lives, and nothing writes it, for `'a`.
    #[expect(unsafe_code, reason = "the entry names a message header and its regions")]
    unsafe fn new(sqe: &Sqe) -> Self {
        let regions = if sqe.opcode == ring::IORING_OP_SEND {
            Regions::One(IoVec {
                iov_base: pointer(sqe.addr),
                iov_len: sqe.len as usize,
            })
        } else {
            let header = pointer::<MsgHdr>(sqe.addr).cast_const();
            // SAFETY: the caller keeps the header and its regions for `'a`.
            let (base, count) = unsafe { ((*header).msg_iov.cast_const(), (*header).msg_iovlen) };
            let count = usize::try_from(count).unwrap_or(0);
            Regions::Many(if base.is_null() || count == 0 {
                &[]
            } else {
                // SAFETY: the header names `count` regions at `base`, which live for `'a`.
                unsafe { core::slice::from_raw_parts(base, count) }
            })
        };
        let rest = match &regions {
            Regions::One(region) => region.iov_len,
            Regions::Many(regions) => regions
                .iter()
                .fold(0_usize, |rest, region| rest.saturating_add(region.iov_len)),
        };
        Self {
            fd: sqe.fd,
            flags: sqe.rw_flags.cast_signed() | MSG_DONTWAIT,
            regions,
            region: 0,
            within: 0,
            rest,
        }
    }

    /// Sends the next bytes, at most `piece` of them in at most [`REGIONS`] regions, in one
    /// nonblocking `sendmsg`. Gives the bytes of the call and the count that the kernel took. A send
    /// of no bytes makes its one call too, so that it gives the error of the socket.
    #[expect(unsafe_code, reason = "the kernel reads the regions of the entry")]
    fn call(&mut self, piece: usize) -> Result<(usize, usize), i32> {
        let mut window = [IoVec {
            iov_base: ptr::null_mut(),
            iov_len: 0,
        }; REGIONS];
        let regions = match &self.regions {
            Regions::One(region) => core::slice::from_ref(region),
            Regions::Many(regions) => regions,
        };
        let (mut count, mut len, mut within) = (0, 0, self.within);
        for region in regions.iter().skip(self.region) {
            if count == REGIONS || len == piece {
                break;
            }
            let take = region.iov_len.saturating_sub(within).min(piece - len);
            if take > 0 {
                window[count] = IoVec {
                    iov_base: region.iov_base.cast::<u8>().wrapping_add(within).cast(),
                    iov_len: take,
                };
                count += 1;
                len += take;
            }
            within = 0;
        }
        let header = MsgHdr {
            msg_name: ptr::null_mut(),
            msg_namelen: 0,
            msg_iov: window.as_mut_ptr(),
            msg_iovlen: c_int::try_from(count).unwrap_or(0),
            msg_control: ptr::null_mut(),
            msg_controllen: 0,
            msg_flags: 0,
        };
        // SAFETY: the window names `len` bytes of the regions of the entry, which live during the
        // call, and the kernel only reads them.
        let taken = counted(unsafe { sendmsg(self.fd, &raw const header, self.flags) })?;
        let taken = usize::try_from(taken).unwrap_or(0).min(len);
        self.advance(regions.len(), taken);
        Ok((len, taken))
    }

    /// Moves the place of the next call `sent` bytes on, over the regions of the entry.
    fn advance(&mut self, regions: usize, sent: usize) {
        self.rest -= sent;
        let mut sent = sent;
        while self.region < regions {
            let len = match &self.regions {
                Regions::One(region) => region.iov_len,
                Regions::Many(many) => many[self.region].iov_len,
            };
            let left = len - self.within;
            if sent < left {
                self.within += sent;
                return;
            }
            sent -= left;
            self.region += 1;
            self.within = 0;
        }
    }
}
