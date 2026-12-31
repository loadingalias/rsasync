//! TCP on the driver: bind and listen, connect, accept, receive into an owned buffer or into a
//! buffer that the kernel selects, send from a lease or from several, half-close, the socket
//! options, and close. Each socket is nonblocking, and the driver owns its descriptor.
//!
//! Each direction of a stream, and the accepts of a listener, runs one operation at a time. The
//! home keeps the state of each direction: the operation that runs, one operation that waits for
//! it, what an abandoned receive or accept left, and the progress that dropped sends owe.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::ffi::c_int;
#[cfg(unix)]
use core::ffi::c_void;
use core::net::SocketAddr;
use core::num::{NonZeroI32, NonZeroU16, NonZeroUsize};
use core::task::{Context, Poll};
use core::{fmt, ptr};
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd as _, FromRawFd as _};

use rssocket::sys::Linger;
#[cfg(unix)]
use rssocket::sys::{self, IoVec, IoVec as Region, MsgHdr};
use rssocket::udp::Received;
use rssocket::{AF_INET6, SaFamily, SockAddrStorage, option};

#[cfg(target_os = "windows")]
use super::iocp::sys::{self, WsaBuf as Region};
use super::plan::Ticket;
#[cfg(unix)]
use super::range::{FileRange, RangeSend, Ranges};
#[cfg(unix)]
use super::udp::EMPTY_HEADER;
use super::udp::{self, Arrivals, Batch};
#[cfg(linux_kernel)]
use super::zero_copy::{Detachment, Orphan};
use super::{
    Arrival, Borrowed, Call, Completion, Driver, ECANCELED, Handle, Held, Kind, Medium, Operation, Payload, Reason,
    Refused, Resource, Resources, Route, Shot, Tag, borrow, number, share,
};
use crate::buffer::{Backing, Buffer as _, BufferMut as _, Lease, WriteLoan};
use crate::capacity::{Budget, Permit};
use crate::memory::{List, put, try_box};
#[cfg(local_io)]
use crate::sync::Arc;
#[cfg(linux_kernel)]
use crate::table::Shape;
use crate::table::{Cause, OpId};
use crate::uring::Sqe;

/// `ENOBUFS` (`include/uapi/asm-generic/errno.h`, and `sys/errno.h` of macOS), on Windows
/// `WSAENOBUFS` (`winerror.h`): a selecting receive found no free buffer, and the data stays in
/// the socket.
#[cfg(linux_kernel)]
pub(crate) const ENOBUFS: i32 = 105;
#[cfg(target_vendor = "apple")]
pub(crate) const ENOBUFS: i32 = 55;
#[cfg(target_os = "windows")]
pub(super) const ENOBUFS: i32 = 10055;
/// `EAGAIN`, on Windows `WSAEWOULDBLOCK`: a receive with no wait found no datagram.
#[cfg(linux_kernel)]
pub(super) const EAGAIN: i32 = 11;
#[cfg(target_vendor = "apple")]
pub(super) const EAGAIN: i32 = 35;
#[cfg(target_os = "windows")]
pub(super) const EAGAIN: i32 = 10035;
/// `ENOMEM`, on Windows `ERROR_NOT_ENOUGH_MEMORY`: the system did not register the socket. It reads as
/// `OutOfMemory`.
#[cfg(unix)]
const ENOMEM: i32 = 12;
#[cfg(target_os = "windows")]
const ENOMEM: i32 = 8;
/// `TCP_MAXSEG` (`include/uapi/linux/tcp.h`): the longest segment.
#[cfg(linux_kernel)]
const TCP_MAXSEG: c_int = 2;
/// `EINVAL`, on Windows `WSAEINVAL`: an option value that the kernel cannot take.
#[cfg(unix)]
const EINVAL: i32 = 22;
#[cfg(target_os = "windows")]
const EINVAL: i32 = 10022;

/// The backlog of a listener: the most that the kernel takes, `net.core.somaxconn`.
pub(super) const BACKLOG: c_int = c_int::MAX;

/// A listening TCP socket that a driver owns.
///
/// An accept borrows the listener exclusively, so one accept runs at a time. When an accept future
/// drops, the driver asks the kernel to cancel the accept. A connection that the accept took before
/// the cancel took effect stays with the listener, and the next accept gives it before it
/// submits. A close of the listener closes it.
#[derive(Debug)]
pub struct TcpListener {
    resource: Resource,
    local: SocketAddr,
}

impl TcpListener {
    /// The local address of the socket.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// The resource of the listener, whose close a local type records at its drop.
    #[cfg(local_io)]
    pub(crate) const fn resource(&self) -> Resource {
        self.resource
    }
}

/// A connected TCP socket that a driver owns: its read half and its write half.
///
/// A receive borrows the read half exclusively, and a send borrows the write half exclusively,
/// through the stream or through [`TcpStream::split`]. So each direction runs one operation at a
/// time, and when an operation starts, no future of an earlier operation in its direction exists.
/// A half has no `Clone`.
///
/// A dropped or forgotten future ends the interest, not the operation. Its direction stays busy
/// until the operation ends: an operation that starts before then waits, and the driver starts it
/// after that end. A receive or an accept that waited and whose future dropped never ran, so it
/// ends with no effect. A send that waited and whose future dropped still runs, in start order.
/// No byte is lost or reordered:
///
/// - A dropped or forgotten receive asks the driver to cancel. The bytes that it received before
///   the cancel took effect stay with the stream, in its own buffer. The next receive gives them
///   before it submits: a receive into a buffer copies as many as fit, and the stream keeps the
///   rest; a selecting receive gives that buffer. [`Driver::copied`] counts these copies. An error
///   of an abandoned receive also stays, and the next receive gives it.
/// - A send is not cancelled. If a dropped send fails, sends only part of its bytes, or was
///   cancelled, the write direction fails: the next send gives an error with [`WriteFailed`] and
///   the count of the bytes that went, and each later send gives [`WriteFailed`] with
///   [`SendCount::Settled`]. A
///   dropped send that sends all its bytes reports nothing, so a next send that succeeds shows
///   that each earlier dropped send sent all its bytes.
/// - [`Operation::cancel`] keeps the interest: the future gives the original buffer with its exact
///   progress, with no copy, and the direction stays usable.
///
/// [`Driver::close`] cancels each operation that runs, waits until each one ends, and reports the
/// progress that dropped sends owe.
///
/// An accept, a receive, a send, and a close:
///
/// ```no_run
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use rsasync::buffer::{Backing, Buffer as _, Lease};
/// use rsasync::driver::{Config, Driver, TcpOptions};
///
/// let mut driver = Driver::new(Config::new())?;
/// let bind = driver.bind("127.0.0.1:8080".parse()?, TcpOptions::default())?;
/// let mut listener = driver.block_on(bind)???;
/// let accept = driver.accept(&mut listener)?;
/// let (mut stream, peer) = driver.block_on(accept)???;
///
/// let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(4096)))?;
/// let (received, request) = driver.block_on(receive)??;
/// let count = received?;
/// assert_eq!(request.bytes().len(), count);
///
/// let send = driver.send(&mut stream, Lease::from(b"HTTP/1.1 200 OK\r\n\r\n".to_vec()))?;
/// let (sent, _response) = driver.block_on(send)??;
/// sent?;
/// let close = driver.close(stream)?;
/// driver.block_on(close)??;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct TcpStream {
    read: ReadHalf<[(); 0]>,
    write: WriteHalf<[(); 0]>,
}

impl TcpStream {
    fn new(resource: Resource) -> Self {
        Self {
            read: ReadHalf::new(resource),
            write: WriteHalf::new(resource),
        }
    }

    /// The read half and the write half, so that a receive and a send can run at one time.
    pub fn split(&mut self) -> (&mut ReadHalf, &mut WriteHalf) {
        (&mut self.read, &mut self.write)
    }

    /// The resource of the stream, whose close a local type records at its drop.
    #[cfg(local_io)]
    pub(crate) const fn resource(&self) -> Resource {
        self.read.resource
    }
}

/// The read half of a [`TcpStream`], and on Linux of a `UdpSocket` or a `PipeReader`: its receives
/// borrow it. The type is unsized, so safe code cannot swap the halves of two sockets:
///
/// ```compile_fail,E0277
/// fn swap(one: &mut rsasync::driver::TcpStream, other: &mut rsasync::driver::TcpStream) {
///     core::mem::swap(one.split().0, other.split().0);
/// }
/// ```
#[derive(Debug)]
pub struct ReadHalf<Tail: ?Sized = [()]> {
    pub(super) resource: Resource,
    /// A socket holds the sized form, and gives only the unsized one.
    _unsized: Tail,
}

/// The write half of a [`TcpStream`], and on Linux of a `UdpSocket` or a `PipeWriter`: its sends
/// borrow it. The type is unsized, as [`ReadHalf`] is.
#[derive(Debug)]
pub struct WriteHalf<Tail: ?Sized = [()]> {
    pub(super) resource: Resource,
    _unsized: Tail,
}

impl ReadHalf<[(); 0]> {
    pub(super) const fn new(resource: Resource) -> Self {
        Self { resource, _unsized: [] }
    }
}

impl WriteHalf<[(); 0]> {
    pub(super) const fn new(resource: Resource) -> Self {
        Self { resource, _unsized: [] }
    }
}

impl AsMut<ReadHalf> for TcpStream {
    fn as_mut(&mut self) -> &mut ReadHalf {
        &mut self.read
    }
}

impl AsMut<ReadHalf> for ReadHalf {
    fn as_mut(&mut self) -> &mut ReadHalf {
        self
    }
}

impl AsMut<WriteHalf> for TcpStream {
    fn as_mut(&mut self) -> &mut WriteHalf {
        &mut self.write
    }
}

impl AsMut<WriteHalf> for WriteHalf {
    fn as_mut(&mut self) -> &mut WriteHalf {
        self
    }
}

impl AsRef<WriteHalf> for TcpStream {
    fn as_ref(&self) -> &WriteHalf {
        &self.write
    }
}

impl AsRef<WriteHalf> for WriteHalf {
    fn as_ref(&self) -> &WriteHalf {
        self
    }
}

/// A TCP socket of the driver, a stream or a listener, whose options [`Driver::options`] reads and
/// [`Driver::set_options`] sets.
pub trait Socket: sealed::Sealed {}

impl Socket for TcpStream {}
impl Socket for TcpListener {}

mod sealed {
    /// The resource of a socket of the driver.
    #[derive(Debug, Clone, Copy)]
    pub struct Id(pub(in crate::driver) super::Resource);

    /// Only the sockets of the driver are sockets.
    pub trait Sealed {
        fn id(&self) -> Id;
    }

    impl Sealed for super::TcpStream {
        fn id(&self) -> Id {
            Id(self.read.resource)
        }
    }

    impl Sealed for super::TcpListener {
        fn id(&self) -> Id {
            Id(self.resource)
        }
    }
}

/// The options of a TCP socket. `None` keeps the value of the system, and a new socket has `no_delay`
/// on. A release can add an option, so end a literal with `..TcpOptions::default()`.
///
/// [`Driver::bind`] and [`Driver::connect`] set them before the bind or the connect, as
/// `reuse_port` and `only_v6` need. [`Driver::set_options`] sets them on a socket, and
/// [`Driver::options`] reads each one back, with the value of the kernel.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TcpOptions {
    /// Send small segments at once (`TCP_NODELAY`). A new socket does so, unless this is `Some(false)`:
    /// with the Nagle delay, the second part of a message can wait about 40 ms.
    pub no_delay: Option<bool>,
    /// Send keepalive probes on an idle connection (`SO_KEEPALIVE`).
    pub keepalive: Option<bool>,
    /// An IPv6 socket takes no IPv4 traffic (`IPV6_V6ONLY`). [`Driver::options`] gives `None`
    /// for an IPv4 socket.
    pub only_v6: Option<bool>,
    /// The send buffer size in bytes (`SO_SNDBUF`). Linux takes at most `net.core.wmem_max`, and
    /// it doubles the value, for its own bookkeeping: [`Driver::options`] gives the doubled value.
    /// There, a new socket sends no longer segment, because a segment that fills the buffer waits
    /// about 40 ms for its acknowledgment.
    pub send_buffer: Option<u32>,
    /// The receive buffer size in bytes (`SO_RCVBUF`). Linux takes at most `net.core.rmem_max`,
    /// and it doubles the value as for `send_buffer`.
    pub receive_buffer: Option<u32>,
    /// Sockets of one user can bind the same address, and the kernel spreads the connections
    /// between them (`SO_REUSEPORT`). Windows has no such option: a value gives the error
    /// `WSAENOPROTOOPT`, and [`Driver::options`] gives `None`.
    pub reuse_port: Option<bool>,
    /// How each later close of the stream, also at a drop, ends the connection (`SO_LINGER`).
    /// [`Driver::options`] gives `None` for a linger with a time other than 0, which the runtime
    /// never sets.
    pub close: Option<Close>,
}

/// How a close of a TCP stream ends the connection: the value of [`TcpOptions::close`].
///
/// A close of a stream with no option set is orderly. Set [`Close::Reset`] when the connection
/// has no clean end, for example when a response did not go out in full, so that the peer never
/// reads a cut as the end of a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Close {
    /// The peer reads the end of the stream after the bytes that went (`SO_LINGER` off).
    Orderly,
    /// The close resets the connection (`SO_LINGER` on, with a time of 0). The peer reads a
    /// reset, and the bytes that did not go are lost.
    Reset,
}

impl TcpOptions {
    /// Sets each option that is not `None` on `socket`.
    pub(super) fn apply(self, socket: Borrowed<'_>) -> io::Result<()> {
        #[cfg(target_os = "windows")]
        if self.reuse_port.is_some() {
            return Err(io::Error::from_raw_os_error(sys::WSAENOPROTOOPT));
        }
        let flags = [
            (self.no_delay, sys::IPPROTO_TCP, sys::TCP_NODELAY),
            (self.keepalive, sys::SOL_SOCKET, sys::SO_KEEPALIVE),
            (self.only_v6, sys::IPPROTO_IPV6, sys::IPV6_V6ONLY),
            #[cfg(unix)]
            (self.reuse_port, sys::SOL_SOCKET, sys::SO_REUSEPORT),
        ];
        for (value, level, name) in flags {
            if let Some(value) = value {
                option::set(socket, level, name, &c_int::from(value))?;
            }
        }
        let sizes = [
            (self.send_buffer, sys::SO_SNDBUF),
            (self.receive_buffer, sys::SO_RCVBUF),
        ];
        for (value, name) in sizes {
            if let Some(value) = value {
                let value = c_int::try_from(value).map_err(|_| io::Error::from_raw_os_error(EINVAL))?;
                option::set(socket, sys::SOL_SOCKET, name, &value)?;
            }
        }
        if let Some(close) = self.close {
            set_close(socket, close)?;
        }
        Ok(())
    }

    /// Reads each option of `socket`.
    pub(super) fn read(socket: Borrowed<'_>) -> io::Result<Self> {
        let flag = |level, name| option::get::<c_int>(socket, level, name).map(|value| Some(value != 0));
        let size = |name| {
            let value: c_int = option::get(socket, sys::SOL_SOCKET, name)?;
            u32::try_from(value)
                .map(Some)
                .map_err(|_| io::Error::from(io::ErrorKind::InvalidData))
        };
        let ipv6 = local_address(socket).is_some_and(|(address, _)| address.ss_family == AF_INET6);
        Ok(Self {
            no_delay: flag(sys::IPPROTO_TCP, sys::TCP_NODELAY)?,
            keepalive: flag(sys::SOL_SOCKET, sys::SO_KEEPALIVE)?,
            only_v6: if ipv6 {
                flag(sys::IPPROTO_IPV6, sys::IPV6_V6ONLY)?
            } else {
                None
            },
            send_buffer: size(sys::SO_SNDBUF)?,
            receive_buffer: size(sys::SO_RCVBUF)?,
            #[cfg(unix)]
            reuse_port: flag(sys::SOL_SOCKET, sys::SO_REUSEPORT)?,
            #[cfg(target_os = "windows")]
            reuse_port: None,
            close: close(socket)?,
        })
    }
}

/// The owned regions of a vectored send, in order, and the array that names them for the kernel.
///
/// Make it one time with [`Regions::with_capacity`], push the leases of a message, and send it
/// with [`Driver::send_vectored`]. The future gives it back, so a `Regions` that you use again
/// allocates nothing for each send. After a send that sent only part of the bytes,
/// [`Regions::advance`] drops the regions that went and keeps the rest of the partial one, so that
/// the next send continues the stream. On Linux and macOS, one operation takes only the first 1,024
/// regions.
///
/// For example:
///
/// ```no_run
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let mut driver = rsasync::driver::Driver::new(rsasync::driver::Config::new())?;
/// # let bind = driver.bind("127.0.0.1:8080".parse()?, rsasync::driver::TcpOptions::default())?;
/// # let mut listener = driver.block_on(bind)???;
/// # let accept = driver.accept(&mut listener)?;
/// # let (mut stream, _) = driver.block_on(accept)???;
/// use rsasync::buffer::Lease;
/// use rsasync::driver::Regions;
///
/// let mut regions = Regions::with_capacity(3);
/// regions.push(Lease::from(b"HTTP/1.1 200 OK\r\n".to_vec()));
/// regions.push(Lease::from(b"content-length: 5\r\n\r\n".to_vec()));
/// regions.push(Lease::from(b"hello".to_vec()));
/// while !regions.is_empty() {
///     let send = driver.send_vectored(&mut stream, regions)?;
///     let (sent, back) = driver.block_on(send)??;
///     regions = back;
///     regions.advance(sent?);
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Regions {
    leases: Vec<Lease>,
    /// The iovec array of the leases, or on Windows the `WSABUF` array, which the home writes
    /// before each submission. Its capacity is at least the number of leases.
    vectors: Vec<Region>,
    /// The message header that names `vectors`, which the home writes before each submission.
    #[cfg(unix)]
    header: MsgHdr,
}

#[expect(
    unsafe_code,
    reason = "the array and the header hold only addresses of memory that the regions own"
)]
#[expect(
    clippy::non_send_fields_in_send_ty,
    reason = "the raw pointers name only the leases and the array of this value"
)]
// SAFETY: `vectors` and `header` hold only addresses of the bytes of `leases` and of `vectors`,
// which this value owns, and only the kernel reads through them, during a send whose resources the
// home keeps. A move to another thread moves that memory with them, and a lease is `Send`.
unsafe impl Send for Regions {}

impl Regions {
    /// No regions, with room for `regions` of them.
    #[must_use]
    pub fn with_capacity(regions: usize) -> Self {
        Self {
            leases: Vec::with_capacity(regions),
            vectors: Vec::with_capacity(regions),
            #[cfg(unix)]
            header: EMPTY_HEADER,
        }
    }

    /// No regions, with room for `regions` of them, or `None` when the allocator refuses.
    pub(super) fn try_with_capacity(regions: usize) -> Option<Self> {
        let mut leases = Vec::new();
        leases.try_reserve_exact(regions).ok()?;
        let mut vectors = Vec::new();
        vectors.try_reserve_exact(regions).ok()?;
        Some(Self {
            leases,
            vectors,
            #[cfg(unix)]
            header: EMPTY_HEADER,
        })
    }

    /// Adds `lease` after the other regions. It allocates only when the regions have no room.
    pub fn push(&mut self, lease: Lease) {
        self.leases.push(lease);
        self.vectors
            .reserve(self.leases.len().saturating_sub(self.vectors.len()));
    }

    /// The regions, in order.
    #[must_use]
    pub fn leases(&self) -> &[Lease] {
        &self.leases
    }

    /// Whether there is no region.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.leases.is_empty()
    }

    /// The number of bytes of all of the regions.
    #[must_use]
    pub fn total(&self) -> usize {
        self.leases
            .iter()
            .fold(0, |total: usize, lease| total.saturating_add(lease.initialized()))
    }

    /// Takes away the first `sent` bytes, for example the count of a send that sent only part of
    /// them: each region that went drops, and a region that went only in part becomes a view of
    /// its rest, with no copy.
    pub fn advance(&mut self, sent: usize) {
        self.take_prefix(sent, drop);
    }

    /// Give each backing of the accepted prefix to its release. Only a split needs a new view.
    pub(super) fn take_prefix(&mut self, sent: usize, mut keep: impl FnMut(Lease)) {
        let (done, rest) = went(&self.leases, sent);
        self.leases.drain(..done).for_each(&mut keep);
        if rest > 0
            && let Some(first) = self.leases.first_mut()
            && let Some(suffix) = first.view(rest..)
        {
            keep(core::mem::replace(first, suffix));
        }
    }

    /// Takes away each region.
    pub fn clear(&mut self) {
        self.leases.clear();
    }

    /// Moves each lease of `leases` that has bytes after the other regions, and leaves an empty lease in
    /// its place. Gives their number. It allocates only when the regions have no room.
    pub(super) fn take(&mut self, leases: &mut [Lease]) -> usize {
        let before = self.leases.len();
        let full = leases.iter_mut().filter(|lease| lease.initialized() > 0);
        self.leases.extend(full.map(core::mem::take));
        self.leases.len() - before
    }

    /// Moves the first `count` regions of `other` after the regions of this one. It allocates only
    /// when these regions have no room.
    #[cfg(movable_io)]
    pub(super) fn append(&mut self, other: &mut Self, count: usize) {
        self.leases.extend(other.leases.drain(..count));
    }

    /// The number of the first regions that hold `bytes` bytes.
    #[cfg(unix)]
    pub(super) fn holding(&self, bytes: u64) -> usize {
        let mut held = 0;
        self.leases
            .iter()
            .take_while(|lease| {
                let more = held < bytes;
                held += lease.initialized() as u64;
                more
            })
            .count()
    }

    /// The regions, in order.
    #[must_use]
    pub fn into_leases(self) -> Vec<Lease> {
        self.leases
    }

    /// The header of a message of the regions of [`vectors`](Self::vectors), for a submission.
    #[cfg(unix)]
    pub(super) fn message(&mut self) -> *const MsgHdr {
        self.vectors();
        self.header = message(self.vectors.as_mut_ptr(), self.vectors.len());
        &raw const self.header
    }

    /// The iovec array of the regions, and its length, for a submission: at most [`GATHER_MAX`]
    /// regions on Unix. The count of the call reports the part that it took. Its capacity holds
    /// the array, so it allocates nothing.
    pub(super) fn vectors(&mut self) -> (*const Region, u32) {
        self.vectors.clear();
        #[cfg(unix)]
        self.vectors
            .extend(self.leases.iter().take(GATHER_MAX).map(|lease| IoVec {
                iov_base: lease.as_ptr().cast_mut().cast::<c_void>(),
                iov_len: lease.initialized(),
            }));
        // A `WSABUF` holds at most `u32::MAX` bytes, so a larger lease sends a prefix, and the
        // count of the send reports it.
        #[cfg(target_os = "windows")]
        self.vectors.extend(self.leases.iter().map(|lease| Region {
            len: u32::try_from(lease.initialized()).unwrap_or(u32::MAX),
            buf: lease.as_ptr().cast_mut().cast(),
        }));
        (
            self.vectors.as_ptr(),
            u32::try_from(self.vectors.len()).unwrap_or(u32::MAX),
        )
    }
}

/// The header of a message of the `count` regions at `vectors`.
#[cfg(unix)]
fn message(vectors: *mut IoVec, count: usize) -> MsgHdr {
    MsgHdr {
        msg_iov: vectors,
        #[cfg(linux_kernel)]
        msg_iovlen: count,
        // The kernel refuses a count above `IOV_MAX`, also one above `int`.
        #[cfg(target_vendor = "apple")]
        msg_iovlen: c_int::try_from(count).unwrap_or(c_int::MAX),
        ..EMPTY_HEADER
    }
}

/// The number of the first `leases` that `sent` bytes hold in full, and the bytes of the next lease that
/// they hold.
fn went(leases: &[Lease], sent: usize) -> (usize, usize) {
    let (mut rest, mut done) = (sent, 0);
    for lease in leases {
        let len = lease.initialized();
        if rest < len {
            break;
        }
        rest -= len;
        done += 1;
    }
    (done, rest)
}

/// The refusal of `leases` for `reason`: the index of the first one that has bytes.
pub(crate) fn refuse_leases(reason: Reason, leases: &[Lease]) -> Refused<usize> {
    Refused::new(reason, went(leases, 0).0)
}

/// The most regions of one call of a send queue at rest, whose array is on the stack. More of them go
/// in one operation.
#[cfg(unix)]
const AT_ONCE_MAX: usize = 16;

/// Sends the first of `leases` on the stream socket `fd` by `path`, whose send queue is at rest, in calls
/// with no wait, while the queue has room for them and the socket takes each byte. Counts the bytes in
/// `progress`. A lease that went in part keeps its rest. Gives the number of the leases that went in full,
/// which the caller drops, and the error number of the socket if a call failed. The others need an
/// operation: a lease for a zero-copy send, and more than [`AT_ONCE_MAX`] leases.
#[cfg(unix)]
#[inline(always)]
pub(super) fn send_at_once(
    (fd, path): (std::os::fd::RawFd, Path),
    progress: &mut SendProgress,
    limits: SendLimits,
    leases: &mut [Lease],
) -> (usize, Option<i32>) {
    let copied = |lease: &&Lease| {
        let large = limits.zero_copy_bytes_min;
        large.is_none_or(|min| lease.initialized() < min.get())
    };
    // A lease with no byte needs no call.
    let mut gone = went(leases, 0).0;
    while gone < leases.len() {
        let left = &mut leases[gone..];
        let (room, _) = progress.fit(limits, left);
        let group = left[..room].iter().take_while(copied).count();
        let sent = match &left[..group] {
            [] => None,
            [one] => send_slices(fd, path, &[io::IoSlice::new(one.bytes())]),
            many => {
                let mut slices = [io::IoSlice::new(&[]); AT_ONCE_MAX];
                slices.get_mut(..many.len()).and_then(|slices| {
                    for (slice, lease) in slices.iter_mut().zip(many) {
                        *slice = io::IoSlice::new(lease.bytes());
                    }
                    send_slices(fd, path, slices)
                })
            }
        };
        let sent = match sent {
            None | Some(Ok(0)) => return (gone, None),
            Some(Err(errno)) => return (gone, Some(errno)),
            Some(Ok(sent)) => sent,
        };
        progress.admitted += sent as u64;
        progress.accepted += sent as u64;
        let (done, part) = went(left, sent);
        gone += done;
        if done < group {
            left[done].narrow(part..).expect("the send fits the lease");
            break;
        }
    }
    (gone, None)
}

/// Sends the bytes of `slices` in order from the memory of the caller, as many as the stream socket
/// `fd` takes by `path` with no wait. Gives their count or the error number of the socket, or `None`
/// when it takes none now.
#[cfg(unix)]
pub(super) fn send_slices(
    fd: std::os::fd::RawFd,
    path: Path,
    slices: &[io::IoSlice<'_>],
) -> Option<Result<usize, i32>> {
    let header;
    let send = match slices {
        // At most `i32::MAX` bytes, so that the count fits the result of the call.
        [one] => {
            let len = i32::try_from(one.len()).unwrap_or(i32::MAX);
            Sqe::send(fd, one.as_ptr(), len.cast_unsigned())
        }
        // An `IoSlice` has the layout of an `iovec` (its documentation), and a send writes none.
        _ => {
            let regions = slices.as_ptr().cast::<IoVec>().cast_mut();
            header = message(regions, slices.len().min(GATHER_MAX));
            Sqe::send_message(fd, &raw const header)
        }
    };
    let sent = super::poller::send_now(&path.send(send))?;
    Some(sent.map(|sent| sent.cast_unsigned() as usize))
}

impl From<Vec<Lease>> for Regions {
    /// The regions of `leases`, in order. It allocates the array that names them.
    fn from(leases: Vec<Lease>) -> Self {
        Self {
            vectors: Vec::with_capacity(leases.len()),
            leases,
            #[cfg(unix)]
            header: EMPTY_HEADER,
        }
    }
}

/// The write direction of a stream failed: a [`Driver::send_all`] stopped after some bytes, or a send
/// whose future dropped failed, sent only part of its bytes, or was cancelled. The caller no longer
/// knows the framing of its stream. It is the payload of the `io::Error` of a send: get it with
/// [`WriteFailed::of`]. That `io::Error` has the kind of the kernel error that ended the send, such
/// as [`io::ErrorKind::ConnectionReset`], or `Other` when no error ended it.
///
/// For example:
///
/// ```no_run
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let mut driver = rsasync::driver::Driver::new(rsasync::driver::Config::new())?;
/// # let bind = driver.bind("127.0.0.1:8080".parse()?, rsasync::driver::TcpOptions::default())?;
/// # let mut listener = driver.block_on(bind)???;
/// # let accept = driver.accept(&mut listener)?;
/// # let (mut stream, _) = driver.block_on(accept)???;
/// use rsasync::buffer::Lease;
/// use rsasync::driver::WriteFailed;
///
/// let next = driver.send(&mut stream, Lease::from(b"next".to_vec()))?;
/// let (result, _lease) = driver.block_on(next)??;
/// match result {
///     Ok(_) => {} // Each earlier dropped send sent all its bytes.
///     Err(error) => match WriteFailed::of(&error) {
///         // `failed.sent()` gives the count of the bytes of the dropped sends. Close the stream.
///         Some(failed) => eprintln!("{failed}"),
///         None => return Err(error.into()),
///     },
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteFailed {
    sent: SendCount,
    /// The error of the kernel that ended the send, or `None` after a partial send or a cancel.
    error: Option<NonZeroI32>,
}

impl WriteFailed {
    /// The count of the bytes that the dropped sends sent. The first send after the failure gives
    /// [`SendCount::Sent`], or [`SendCount::Unknown`] after an abort on Windows, and each later
    /// send gives [`SendCount::Settled`].
    #[must_use]
    pub const fn sent(self) -> SendCount {
        self.sent
    }

    /// The failure that `error` carries, or `None` for each other error.
    #[must_use]
    pub fn of(error: &io::Error) -> Option<Self> {
        error.get_ref()?.downcast_ref().copied()
    }
}

impl fmt::Display for WriteFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.sent {
            SendCount::Sent(sent) => write!(f, "the write direction failed after {sent} bytes")?,
            SendCount::Unknown => f.write_str("the write direction failed after an unknown count of bytes")?,
            SendCount::Settled => f.write_str("the write direction failed at an earlier send")?,
        }
        self.error.map_or(Ok(()), |error| {
            write!(f, ": {}", io::Error::from_raw_os_error(error.get()))
        })
    }
}

impl core::error::Error for WriteFailed {}

impl From<WriteFailed> for io::Error {
    fn from(failed: WriteFailed) -> Self {
        let kind = failed.error.map_or(io::ErrorKind::Other, |error| {
            Self::from_raw_os_error(error.get()).kind()
        });
        Self::new(kind, failed)
    }
}

/// The error of the kernel in the result of an operation: none for a count and for a cancel.
fn failure(result: i32) -> Option<NonZeroI32> {
    NonZeroI32::new(result.saturating_neg()).filter(|error| error.get() > 0 && error.get() != ECANCELED)
}

/// What a close did, after each operation of its socket ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Closed {
    pub(super) sent: SendCount,
    #[cfg(linux_kernel)]
    pub(super) pending_releases: u32,
}

impl Closed {
    /// The zero-copy releases that still held buffers when close returned. A stream can close
    /// immediately. UDP close first waits up to the drain limit. Keep driving for these notices.
    #[cfg(linux_kernel)]
    #[must_use]
    pub const fn pending_releases(self) -> u32 {
        self.pending_releases
    }

    /// The count of the bytes that the dropped sends sent, when a send that the close cancelled,
    /// or a failed send, owes it: [`SendCount::Sent`], or [`SendCount::Unknown`] when the close
    /// aborted a send on Windows. [`SendCount::Settled`] when no send owes it, also when a send
    /// already gave it with [`WriteFailed`].
    #[must_use]
    pub const fn sent(self) -> SendCount {
        self.sent
    }
}

/// A connection that no driver holds, with its place in the limit of the runtime and its socket memory.
pub(crate) type Detached = (Handle, Option<Ticket>);

/// The count of the bytes that the dropped sends of a stream sent, which [`WriteFailed::sent`] and
/// [`Closed::sent`] give one time, from the first byte of the first send whose result no future
/// took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendCount {
    /// No count is owed: each dropped send sent all its bytes, or an earlier result gave the count.
    Settled,
    /// The dropped sends sent this many bytes, and the peer can have read them.
    Sent(usize),
    /// The kernel gave no count, so you cannot know which bytes reached the peer: this occurs only
    /// on IOCP, when the connection aborted while a send ran, for example at a close.
    Unknown,
}

/// The limits of the send queue of a stream ([`Driver::set_send_limits`]). The queue holds at
/// most `regions` regions that did not go in full, and at most `bytes` bytes that the kernel did
/// not take. An admission above either limit refuses with [`Reason::Full`]. A literal ends with
/// `..SendLimits::default()`: 16 regions and 1 MiB, with copy sends only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendLimits {
    /// The most regions in the queue, also those of the send that runs. On Linux and macOS, a file
    /// range is one region here (`Driver::admit_file`).
    pub regions: NonZeroU16,
    /// The most bytes in the queue that the kernel did not take. The bytes of a file range stay in
    /// their file, so they do not count.
    pub bytes: NonZeroUsize,
    /// The fewest bytes of one kernel send that the queue sends with a zero-copy send, or `None` for
    /// copy sends only. On io_uring, from 65,536 bytes, a zero-copy send used 1.8 to 2.3 times less
    /// CPU for each byte than a copy send between two hosts, on ARM64 and on x64. At 8,192 bytes and
    /// below it used more.
    ///
    /// The queue selects the send only on Linux with `Feature::ZeroCopySend`, and only for a TCP peer
    /// with no loopback address: the kernel copies on the loopback device. The queue of a movable
    /// stream also needs io_uring. Each such send holds two operation slots until its release, so the
    /// queue selects it only while more than half of the slots are free
    /// ([`Config::operations`](super::Config::operations)). A gather of small regions uses one charged
    /// array of leases until its notice. A refusal selects a copy send. After the kernel refused such
    /// a send, for example above the limit of locked memory (`RLIMIT_MEMLOCK`), the queue copies.
    ///
    /// The setting changes what a close gives. The kernel sends the bytes of a copy send after the
    /// close, also after the end of the process. The driver owns the region of a zero-copy send until
    /// the peer acknowledges its bytes, so its teardown resets a stream with such bytes, and the peer
    /// then loses them. With this setting, end the runtime with its shutdown, which waits one grace
    /// period for the releases, or wait for the end of the stream of the peer before the close.
    pub zero_copy_bytes_min: Option<NonZeroUsize>,
}

impl Default for SendLimits {
    fn default() -> Self {
        Self {
            regions: const { NonZeroU16::new(16).unwrap() },
            bytes: const { NonZeroUsize::new(1 << 20).unwrap() },
            zero_copy_bytes_min: None,
        }
    }
}

impl SendLimits {
    /// The memory of the two arrays of regions of a send queue of these limits: the regions that
    /// wait, and the regions of the send that runs.
    pub(crate) const fn rooms(self) -> usize {
        2 * self.regions.get() as usize * (size_of::<Lease>() + size_of::<Region>())
    }
}

/// The progress of the send queue of a stream ([`Driver::accepted`]).
#[derive(Debug)]
pub struct Accepted {
    /// The bytes that the kernel took, from the first byte that the queue admitted. A region
    /// went in full when this count reaches the offset that [`Driver::admit`] gave for it.
    pub bytes: u64,
    /// The bytes of zero-copy sends of the queue ([`SendLimits::zero_copy_bytes_min`]) that the kernel
    /// released with no copy.
    pub zero_copy_bytes: u64,
    /// The bytes of such sends that the kernel released with its copy flag, which does not prove a copy.
    pub copied_bytes: u64,
    /// The error of the send that failed the write direction, or `None`. The bytes before the
    /// failure went, and no later byte goes.
    pub error: Option<io::Error>,
}

/// The most regions of one call: `IOV_MAX` of Linux and macOS, which refuse a call of more. A call
/// of more regions takes the first of them, and the next call the rest.
pub(super) const GATHER_MAX: usize = 1024;

/// The send queue of the write direction of a stream ([`Driver::set_send_limits`]): the regions
/// and the file ranges that the caller admitted and that did not go in full. Its counts are in the
/// record of the stream ([`QueueHead`]). One send of the queue runs at a time, as an operation with
/// no future ([`Kind::Queued`]), and its regions are in its payload while it runs. On io_uring, a
/// send of one region of a local stream is the send of the record of the stream instead
/// ([`record_send`]), and the record holds its lease. Each `Regions` has the capacity of the limit,
/// so only the leases of a gathered zero-copy send need extra space.
#[derive(Debug)]
struct SendQueue {
    /// The regions that wait for the next send.
    waiting: Regions,
    /// Room for the regions that wait, while a send runs.
    spare: Regions,
    /// The file ranges that wait, whose offsets give their places between the regions.
    #[cfg(unix)]
    ranges: Ranges,
    /// The waker of the last poll of a wait for room or for the acceptance of bytes.
    waker: Option<core::task::Waker>,
    /// The bytes of the zero-copy sends that the kernel released: with no copy, and with its copy flag.
    #[cfg(linux_kernel)]
    released: [u64; 2],
    _charge: Permit,
    #[cfg(unix)]
    budget: Budget,
}

impl SendQueue {
    /// The memory of a queue of `limits`, which its charge counts.
    const fn size(limits: SendLimits) -> usize {
        size_of::<Self>() + limits.rooms()
    }

    /// A queue of `limits`, with the memory that `charge` holds. `None` when the allocator refuses.
    fn new(limits: SendLimits, charge: Permit, #[cfg(unix)] budget: &Budget) -> Option<Box<Self>> {
        let regions = usize::from(limits.regions.get());
        try_box(Self {
            waiting: Regions::try_with_capacity(regions)?,
            spare: Regions::try_with_capacity(regions)?,
            #[cfg(unix)]
            ranges: Ranges::default(),
            waker: None,
            #[cfg(linux_kernel)]
            released: [0; 2],
            _charge: charge,
            #[cfg(unix)]
            budget: budget.clone(),
        })
        .ok()
    }

    /// The number of the regions and the file ranges that wait.
    fn len(&self) -> usize {
        cfg_select! {
            unix => self.waiting.leases.len() + self.ranges.len(),
            _ => self.waiting.leases.len(),
        }
    }

    /// Wakes the waiter of the last poll.
    fn wake(&mut self) {
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }
}

/// The condition that ends a wait on a send queue.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Want {
    Room(usize),
    Settled(u64),
}

/// The driver and the movable queue use the same offsets and limits.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct SendProgress {
    pub(super) admitted: u64,
    pub(super) accepted: u64,
    /// The bytes of the file ranges that the queue admitted and the kernel did not take. They use no
    /// memory, so the limit of the bytes does not count them.
    pub(super) files: u64,
    /// The regions and the file ranges that did not go in full, also those of the send that runs.
    pub(super) regions: usize,
}

impl SendProgress {
    /// The next offset, or `None` while the queue can make room. No drain can undo an overflow.
    pub(super) fn room(&self, limits: SendLimits, len: usize) -> Option<io::Result<u64>> {
        let Some(end) = self
            .admitted
            .checked_add(len as u64)
            .filter(|_| len <= limits.bytes.get())
        else {
            return Some(Err(io::ErrorKind::InvalidInput.into()));
        };
        (self.regions < usize::from(limits.regions.get())
            && end - self.accepted - self.files <= limits.bytes.get() as u64)
            .then_some(Ok(end))
    }

    /// The number of the first `leases` that the queue has room for now, and the offset after their last
    /// byte. A lease with no byte needs no room.
    #[inline]
    pub(super) fn fit(&self, limits: SendLimits, leases: &[Lease]) -> (usize, u64) {
        let mut next = *self;
        let fits = |lease: &&Lease| match lease.initialized() {
            0 => true,
            len => next.room(limits, len).and_then(Result::ok).is_some_and(|end| {
                next.admitted = end;
                next.regions += 1;
                true
            }),
        };
        let count = leases.iter().take_while(fits).count();
        (count, next.admitted)
    }

    /// The offset after the last byte of `range`, when the queue admits it now, or the reason of its
    /// refusal. A range takes the place of a region, and the bytes of a file use no memory.
    #[cfg(unix)]
    pub(super) fn range_room(&self, limits: SendLimits, range: &FileRange) -> Result<u64, Reason> {
        let end = self.room(limits, 0).and_then(Result::ok);
        end.and_then(|end| end.checked_add(range.len())).ok_or(Reason::Full)
    }

    /// Counts a range of `len` bytes, which ends at the offset `end`.
    #[cfg(unix)]
    pub(super) const fn admit_range(&mut self, len: u64, end: u64) {
        self.admitted = end;
        self.files += len;
        self.regions += 1;
    }

    /// A write error prevents admission but keeps the accepted prefix.
    pub(super) fn ready(&self, limits: SendLimits, want: Want, error: Option<i32>) -> Option<io::Result<()>> {
        match (want, error) {
            (Want::Settled(end), _) if end <= self.accepted => Some(Ok(())),
            (Want::Settled(end), _) if end > self.admitted => Some(Err(io::ErrorKind::InvalidInput.into())),
            (_, Some(number)) => Some(Err(io::Error::from_raw_os_error(number))),
            (Want::Room(len), None) => self.room(limits, len).map(|end| end.map(|_| ())),
            (Want::Settled(_), None) => None,
        }
    }
}

/// The counts and the state of the send queue of a stream, in the record of the stream, after its
/// send ([`Directions::sending`]). An admission and the end of a send of one region read only these
/// and the send, and no line of the [`SendQueue`].
#[derive(Debug, Default)]
struct QueueHead {
    progress: SendProgress,
    /// The limits of the queue, or `None` for a stream with no queue. A stream that has no zero-copy
    /// send has no such limit.
    limits: Option<SendLimits>,
    /// The error number of the send that failed the write direction.
    error: Option<NonZeroI32>,
    /// A send of the queue runs.
    runs: bool,
    /// A wait of the queue set the waker of the [`SendQueue`].
    waits: bool,
}

#[cfg(linux_kernel)]
impl QueueHead {
    /// The fewest bytes of one kernel send for a zero-copy send, or `None` for copy sends only.
    #[inline]
    fn large(&self) -> Option<NonZeroUsize> {
        self.limits?.zero_copy_bytes_min
    }
}

/// One direction of a stream, or the accepts of a listener: the operation that runs or ran last,
/// and the operations that wait for it, in start order, linked through `Held::next`.
#[derive(Debug, Default)]
struct Direction {
    current: Option<OpId>,
    first: Option<OpId>,
    last: Option<OpId>,
}

/// No identifier: the end of a list of the [`Shelf`].
const NO_PLACE: u32 = u32::MAX;

/// An identifier holds a whole slot, its remaining writable suffix, or a completed multishot
/// buffer. Multishot buffers form a list per reader, oldest first. Adding a buffer moves no
/// data and allocates nothing.
#[derive(Debug, Default)]
pub(super) struct Shelf {
    pub(super) places: Vec<Place>,
    /// The identifiers with no buffer, which a refill fills, the last one first. It has room for each
    /// identifier.
    free: Vec<u16>,
}

/// The place of one identifier of the [`Shelf`].
#[derive(Debug)]
pub(super) struct Place {
    pub(super) buffer: Option<Backing>,
    /// The next identifier of its list.
    next: u32,
}

impl Place {
    const EMPTY: Self = Self {
        buffer: None,
        next: NO_PLACE,
    };
}

impl Shelf {
    /// A shelf of `count` free identifiers, which a refill takes from 0, or a refusal of the
    /// allocator.
    pub(super) fn new(count: u16) -> Result<Self, core::alloc::AllocError> {
        let mut free = crate::memory::room(usize::from(count))?;
        free.extend((0..count).rev());
        let places = crate::memory::items(u32::from(count), |_| Place::EMPTY)?.into_vec();
        Ok(Self { places, free })
    }

    /// Adds a free identifier when none is left, and gives it. The streams can keep the buffer of each
    /// one ([`KEPT_BUFFERS`](super::KEPT_BUFFERS)), and another stream still needs one. The identifiers
    /// of the kernel, 16 bits, bound them.
    #[cold]
    fn grow(&mut self) -> Option<u16> {
        let bid = u16::try_from(self.places.len()).ok()?;
        self.places.try_reserve(1).ok()?;
        self.free.try_reserve(self.places.len() + 1).ok()?;
        self.places.push(Place::EMPTY);
        self.free.push(bid);
        Some(bid)
    }

    /// Frees `bid` and drops its buffer, which goes back to its pool.
    pub(super) fn free(&mut self, bid: u16) {
        if let Some(place) = self.places.get_mut(usize::from(bid)) {
            place.buffer = None;
            // The free list has room for each identifier.
            self.free.push(bid);
        }
    }

    /// Gives the buffer of `acquire` to the last free identifier. Gives both, or `None` when no
    /// identifier is free or `acquire` has no buffer. The refill of each turn calls it inline.
    #[inline(always)]
    pub(super) fn provide(&mut self, acquire: impl FnOnce() -> Option<Backing>) -> Option<(u16, &mut Backing)> {
        let bid = match self.free.last() {
            Some(&bid) => bid,
            None => self.grow()?,
        };
        let place = self.places.get_mut(usize::from(bid))?;
        place.buffer = Some(acquire()?);
        self.free.pop();
        Some((bid, place.buffer.as_mut()?))
    }

    /// Linux released only this prefix. The same identifier still owns the writable suffix.
    #[cfg(linux_kernel)]
    #[expect(
        unsafe_code,
        reason = "the selected stream completion initialized exactly the prefix"
    )]
    pub(super) fn region(&mut self, bid: u16, len: usize) -> Option<Backing> {
        let place = self.places.get_mut(usize::from(bid))?;
        let mut buffer = place.buffer.take()?;
        assert!(len < buffer.capacity());
        // SAFETY: the receive filled len bytes starting at the previous end. No reference to
        // the suffix escapes, even if the kernel has already started the next receive.
        unsafe { buffer.set_initialized(len) };
        let (head, tail) = buffer.split_prefix(len).expect("the receive initialized the prefix");
        place.buffer = Some(tail);
        Some(head)
    }

    /// Takes the buffer of `bid`, which the kernel filled for an operation, and frees the
    /// identifier.
    #[inline(always)]
    pub(super) fn take_filled(&mut self, bid: u16) -> Option<Backing> {
        let place = self.places.get_mut(usize::from(bid))?;
        // The push comes first, so the buffer moves one time, to the operation.
        self.free.push(bid);
        place.buffer.take()
    }

    /// Puts the buffer of `bid`, which the kernel filled with the `result` bytes that a result of a
    /// receive counts, at the end of `list`. Gives whether it put it: a result with no byte frees
    /// the identifier.
    #[expect(unsafe_code, reason = "the kernel initialized the bytes that the result counts")]
    fn put(&mut self, list: &mut Shelved, bid: u16, result: i32) -> bool {
        let count = usize::try_from(result).unwrap_or(0);
        let place = u32::from(bid);
        let Some(buffer) = self
            .places
            .get_mut(usize::from(bid))
            .and_then(|slot| slot.buffer.as_mut())
            .filter(|_| count > 0)
        else {
            self.free(bid);
            return false;
        };
        // SAFETY: a buffer of the pool has no initialized bytes when the ring gets it, and the
        // kernel filled the reported extent within the slot. For UDP, multishot::prepare
        // initialized the gaps in the header. The kernel cannot write again while the identifier is not
        // in the ring until a take frees it.
        unsafe { buffer.set_initialized(count) };
        if list.first == NO_PLACE {
            list.first = place;
        } else if let Some(last) = self.places.get_mut(list.last as usize) {
            last.next = place;
        }
        list.last = place;
        list.len += 1;
        true
    }

    /// The first buffer of `list`, with the bytes that a receive took from its start.
    fn first(&self, list: &Shelved) -> Option<(&Backing, usize)> {
        let buffer = self.places.get(list.first as usize)?.buffer.as_ref()?;
        Some((buffer, list.start as usize))
    }

    /// Takes the first buffer of `list`, with the bytes that a receive took from its start, and
    /// frees its identifier. It is inline in the poll of a local receive.
    #[inline(always)]
    fn take(&mut self, list: &mut Shelved) -> Option<(Backing, usize)> {
        let bid = u16::try_from(list.first).ok()?;
        let place = self.places.get_mut(usize::from(bid))?;
        let buffer = place.buffer.take()?;
        let start = list.start as usize;
        list.first = if list.first == list.last {
            list.last = NO_PLACE;
            NO_PLACE
        } else {
            core::mem::replace(&mut place.next, NO_PLACE)
        };
        list.start = 0;
        list.len -= 1;
        // The free list has room for each identifier.
        self.free.push(bid);
        Some((buffer, start))
    }

    /// Frees each identifier of `list`, whose buffers go back to their pool.
    pub(super) fn clear(&mut self, list: &mut Shelved) {
        while self.take(list).is_some() {}
    }
}

/// The buffers that the read direction of a stream keeps on the [`Shelf`], oldest first.
#[derive(Debug, Clone, Copy)]
pub(super) struct Shelved {
    first: u32,
    last: u32,
    len: u32,
    /// The bytes of the first buffer that a receive into the caller's buffer copied. A shelved
    /// buffer holds the bytes of one result of the kernel, so they fit a `u32`.
    start: u32,
}

impl Default for Shelved {
    fn default() -> Self {
        Self {
            first: NO_PLACE,
            last: NO_PLACE,
            len: 0,
            start: 0,
        }
    }
}

impl Shelved {
    const fn is_empty(&self) -> bool {
        self.first == NO_PLACE
    }
}

/// A terminal result of the kernel, or none, in 4 bytes, so that the record of a stream keeps its
/// hot fields in two cache lines. No result of the kernel is `i32::MIN`: a count is at least 0, and
/// an error is a negated `errno`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Terminal(i32);

impl Terminal {
    /// No result.
    const NONE: Self = Self(i32::MIN);

    /// The result `result` of the kernel.
    fn of(result: i32) -> Self {
        assert_ne!(result, i32::MIN, "no result of the kernel is i32::MIN");
        Self(result)
    }

    const fn get(self) -> Option<i32> {
        if self.0 == i32::MIN { None } else { Some(self.0) }
    }

    const fn is_some(self) -> bool {
        self.0 != i32::MIN
    }

    const fn take(&mut self) -> Option<i32> {
        core::mem::replace(self, Self::NONE).get()
    }
}

impl Default for Terminal {
    fn default() -> Self {
        Self::NONE
    }
}

/// What an abandoned receive or accept left for the next one.
#[derive(Debug)]
enum Kept {
    /// Received bytes: from `start` to the end of the initialized bytes of `buffer`.
    Bytes {
        buffer: Backing,
        start: usize,
    },
    /// The error of a receive.
    Error(i32),
    /// A datagram that a receive took, with its facts.
    Datagram {
        buffer: Backing,
        received: Received,
    },
    /// The datagrams that a batch receive took, in order.
    Arrivals(Arrivals),
    Connection(Arrival),
}

/// The write direction after dropped sends.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Sent {
    /// Each dropped send sent all its bytes.
    #[default]
    Ok,
    /// The send queue of the direction holds bytes, so no other send runs until it is empty
    /// ([`Driver::admit`]).
    Queued,
    /// The direction failed, and the next send or the close gives the count.
    Owe,
    /// The direction failed, and a send gave the count.
    Reported,
    /// The direction failed, and the progress of a send is unknown: on Windows, a cancel of a send
    /// that runs aborts the connection, and the kernel gives no count. No report gives a count.
    #[cfg(target_os = "windows")]
    Lost,
}

/// The multishot receive of the read direction of a stream ([`Shot::Multi`](super::Shot::Multi)).
/// Its completions name the resource slot of the stream ([`Resource::record`]), so it holds no
/// operation slot.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Armed {
    /// No multishot receive runs.
    #[default]
    No,
    /// It runs.
    Runs,
    /// It runs, and the driver asked the kernel to cancel it.
    Ending,
}

/// Who takes the terminal event of the send of the record of a stream.
#[cfg(local_io)]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Taker {
    /// The abandoned rule: no future has interest, so the lease drops, and a send that failed, sent
    /// only part of its bytes, or was cancelled makes the write direction fail.
    #[default]
    Abandoned,
    /// The future of the send ([`Driver::poll_send`]), which takes the result and the lease.
    Future,
    /// The send queue of the stream ([`Driver::admit`]): its count goes to the queue, and the
    /// lease drops.
    Queue,
}

/// The send of a local stream in its record, with no operation ([`Driver::send_record`]), or a send
/// of its send queue ([`record_send`]): from its start to the take of its result, or to its
/// terminal event when no future has interest. It runs while it holds the lease and no result. Its
/// waiter is [`Directions::sender`], in a later line.
#[cfg(local_io)]
#[derive(Debug, Default)]
struct Sending {
    /// The lease that the kernel reads. The record holds a send while it holds the lease.
    lease: Option<Lease>,
    /// The bytes that the earlier sends of the kernel of a send of each byte sent.
    went: usize,
    /// The result of the terminal event, until the take.
    result: Terminal,
    /// Who takes the terminal event.
    taker: Taker,
    /// The driver asked the kernel to cancel the send.
    cancelled: bool,
    /// The send sends each byte of the lease, in as many sends of the kernel as it takes
    /// ([`Kind::SendAll`]).
    all: bool,
    /// A poll found no result and set [`Directions::sender`], which the terminal event wakes.
    waits: bool,
}

#[cfg(local_io)]
impl Sending {
    /// The terminal event of the send did not come.
    const fn runs(&self) -> bool {
        self.lease.is_some() && !self.result.is_some()
    }
}

/// The directions of a stream or a listener, at the home.
///
/// The order of the fields is stated: a local receive and a local send of the record of a stream
/// read only the fields before `head`, while `operated` is false, and the slot of the stream has
/// them in its first two cache lines. A send of the send queue reads `head` too, in the third line,
/// which the harvest loads with the first two. `sender` and `unreported` are read only behind a
/// flag. The state of the operations of the table comes after them.
#[derive(Debug, Default)]
#[repr(C)]
pub(super) struct Directions {
    armed: Armed,
    /// The current receive waits for a buffer of `armed`, or for its end, with no submission.
    awaiting: bool,
    /// The resource is in the pending list of the driver.
    pending: bool,
    /// A local receive waits for a buffer of `armed`, or for its end, with no operation, until its
    /// next poll ([`Driver::poll_record`]). A direct receive waits for a free buffer of the worker.
    #[cfg(local_io)]
    pub(super) reading: bool,
    sent: Sent,
    /// An operation of the table started on the resource, or its close started. Before that,
    /// `read`, `write`, `kept`, and `closing` hold nothing, so the record does not read them.
    operated: bool,
    /// The send of each byte of the write direction sent only part of its bytes, and its rest goes
    /// again at the next attend ([`Driver::resend`]): the operation that runs, or the send of the
    /// record.
    again: bool,
    /// `unreported` is above 0.
    counted: bool,
    /// The terminal result of the last multishot receive, after `shelved`: the end of the stream,
    /// or an error.
    ended: Terminal,
    /// The buffers that `armed` filled and no receive took, after `kept`.
    shelved: Shelved,
    /// The bytes that the stream receives until the next look at its receive buffer.
    #[cfg(linux_kernel)]
    receives: super::plan::Left,
    /// The waiter of the local receive that waits, which a completion of `armed` wakes, or of the
    /// poller for a direct receive.
    #[cfg(local_io)]
    pub(super) reader: super::home::Waiter,
    #[cfg(local_io)]
    sending: Sending,
    /// The counts of the send queue, after the send of the record, in the third line of the slot.
    head: QueueHead,
    /// The waiter of the future of the send of the record, while `sending.waits`.
    #[cfg(local_io)]
    sender: super::home::Waiter,
    /// The bytes that dropped sends sent, since the end of the last send whose result a future
    /// took, or since the last report.
    unreported: usize,
    read: Direction,
    write: Direction,
    kept: Option<Kept>,
    /// The close that waits for the operations of the resource.
    closing: Option<Closing>,
    /// The send queue of the write direction, after [`Driver::set_send_limits`]. It is last, so a
    /// stream with no queue reads no line of it.
    queue: Option<Box<SendQueue>>,
}

/// Who waits for the close of a resource.
#[derive(Debug, Clone, Copy)]
enum Closing {
    /// The future of the close operation, which gets the report.
    Future(OpId),
    /// A UDP close that waits for its notices until the drain limit.
    #[cfg(linux_kernel)]
    Udp(OpId),
    /// No one: a drop of a local type recorded the close.
    #[cfg(local_io)]
    Dropped,
    /// No one: the close gave its report, and the descriptor waits for the last release notice of
    /// the socket.
    #[cfg(linux_kernel)]
    Detached(Detachment),
}

#[cfg(linux_kernel)]
impl Directions {
    pub(super) const fn draining(&self) -> bool {
        matches!(
            self.closing,
            Some(Closing::Detached(Detachment::Waits | Detachment::Released) | Closing::Udp(_))
        )
    }

    /// Each later send of the send queue copies.
    pub(super) const fn stop_zero_copy(&mut self) {
        if let Some(limits) = &mut self.head.limits {
            limits.zero_copy_bytes_min = None;
        }
    }

    /// Teardown closes an open stream that waits for a release notice, with no report. Gives
    /// `false` for a stream that closes already.
    pub(super) const fn detach(&mut self) -> bool {
        let open = self.closing.is_none();
        if open {
            self.closing = Some(Closing::Detached(Detachment::Waits));
        }
        open
    }

    /// A release notice of the stream came, for `bytes` bytes of its send queue, with the copy flag
    /// of the kernel. A detached stream then gets a new drain limit.
    pub(super) fn released(&mut self, bytes: usize, copied: bool) {
        if let Some(queue) = &mut self.queue {
            queue.released[usize::from(copied)] += bytes as u64;
        }
        if let Some(Closing::Detached(detachment)) = &mut self.closing {
            detachment.released();
        }
    }

    /// Whether a release notice came since the last call, for a detached stream.
    pub(super) const fn take_released(&mut self) -> bool {
        match &mut self.closing {
            Some(Closing::Detached(detachment)) => detachment.take_released(),
            _ => false,
        }
    }

    /// Marks a detached stream reset, one time. Gives `false` for each other stream.
    pub(super) const fn reset(&mut self) -> bool {
        match &mut self.closing {
            Some(Closing::Detached(detachment)) => detachment.reset(),
            _ => false,
        }
    }
}

impl Directions {
    /// The count that the write direction owes.
    pub(super) const fn count(&self) -> SendCount {
        match self.sent {
            Sent::Ok | Sent::Queued | Sent::Reported => SendCount::Settled,
            Sent::Owe => SendCount::Sent(self.unreported),
            #[cfg(target_os = "windows")]
            Sent::Lost => SendCount::Unknown,
        }
    }

    /// The direction of an operation of `kind`.
    fn direction(&mut self, kind: Kind) -> Option<&mut Direction> {
        match kind {
            Kind::Recv | Kind::Selected | Kind::Accept | Kind::RecvFrom | Kind::RecvSelectedFrom | Kind::RecvBatch => {
                Some(&mut self.read)
            }
            Kind::Send
            | Kind::SendAll
            | Kind::Vectored
            | Kind::Queued
            | Kind::Shutdown
            | Kind::SendTo
            | Kind::SendBatch => Some(&mut self.write),
            Kind::Other | Kind::Close | Kind::Connect | Kind::Bind => None,
            Kind::File(_) => None,
            Kind::Spawn(_) | Kind::Exit(_) => None,
        }
    }

    /// Takes a completion of the multishot receive of the read direction, with the identifier
    /// `bid` of the buffer that it filled, which goes after the shelved buffers. A completion with
    /// no `more` ends the receive with `result`. Gives whether the resource now needs the home,
    /// because a receive waits, the receive ended, or the direction keeps its most buffers, and it
    /// is not in the pending list yet. A `true` puts it there: the caller pushes it.
    pub(super) fn received(&mut self, bid: Option<u16>, result: i32, more: bool, shelf: &mut Shelf) -> bool {
        let filled = bid.is_some_and(|bid| shelf.put(&mut self.shelved, bid, result));
        // The end of the stream or the error follows the buffers that the direction keeps. An
        // empty ring ends no stream: a receive that waits then waits for a buffer, and the home arms
        // again when the ring has one ([`Directions::starves`]). A cancel, at the bound or at a close,
        // gives nothing.
        if !more {
            self.armed = Armed::No;
            if !filled && result <= 0 && result != -ECANCELED && result != -ENOBUFS {
                self.ended = Terminal::of(result);
            }
        }
        let needs = (self.awaiting || !more || self.shelved.len >= super::KEPT_BUFFERS)
            && !self.pending
            && !self.starves(result, more);
        self.pending |= needs;
        needs
    }

    /// Puts the resource in the pending list of the driver, so the next attend looks at it. Gives whether
    /// the caller pushes it: it is not in the list yet.
    pub(super) fn needs_attend(&mut self) -> bool {
        !core::mem::replace(&mut self.pending, true)
    }

    /// Whether the multishot receive ended with an empty ring, `ENOBUFS`, while a receive waits
    /// for it with no buffer kept: that receive then waits until the ring has a buffer.
    pub(super) fn starves(&self, result: i32, more: bool) -> bool {
        !more && result == -ENOBUFS && self.waits() && self.shelved.is_empty()
    }

    /// Whether a receive into the buffer of its caller waits for the end of the multishot receive.
    pub(super) fn waits_with_its_buffer(&self, table: &crate::table::Table<Tag>) -> bool {
        let tag = self.read.current.and_then(|id| table.resources(id));
        self.awaiting && tag.is_some_and(|tag| !tag.kind.needs_pool())
    }

    /// Whether a receive waits for the multishot receive: an operation, or a local receive.
    const fn waits(&self) -> bool {
        #[cfg(local_io)]
        if self.reading {
            return true;
        }
        self.awaiting
    }

    /// Takes the waiter of the local receive that waits, for a wake. The receive waits until its
    /// next poll.
    #[cfg(local_io)]
    pub(super) fn take_reader(&mut self) -> super::home::Waiter {
        core::mem::take(&mut self.reader)
    }

    /// The send of each byte of the write direction goes again with its rest. Gives whether the
    /// resource now needs the home, and it is not in the pending list yet. A `true` puts it there:
    /// the caller pushes it.
    pub(super) fn send_again(&mut self) -> bool {
        self.again = true;
        let needs = !self.pending;
        self.pending = true;
        needs
    }

    /// Whether the record of the stream holds a send whose terminal event did not come
    /// ([`Driver::send_record`]).
    const fn record_sends(&self) -> bool {
        cfg_select! {
            all(local_io, unix) => self.sending.runs(),
            _ => false,
        }
    }

    /// Whether the read direction runs and keeps waiting no operation, and keeps the result of none.
    #[cfg(local_io)]
    pub(super) fn reads_free(&self, table: &crate::table::Table<Tag>) -> bool {
        !self.operated
            || self.read.first.is_none()
                && self.read.current.is_none_or(|current| !table.runs(current))
                && self.kept.is_none()
    }

    /// Whether the write direction runs and keeps waiting no operation, owes no report, and holds no
    /// byte in its send queue. Its record can still hold a send ([`Directions::record_holds`]).
    #[cfg(local_io)]
    fn writes_free(&self, table: &crate::table::Table<Tag>) -> bool {
        self.sent == Sent::Ok
            && (!self.operated
                || self.closing.is_none()
                    && self.write.first.is_none()
                    && self.write.current.is_none_or(|current| !table.runs(current)))
    }

    /// The limits of the send queue, when it can admit bytes now, or the reason of the refusal.
    #[inline(always)]
    fn admits(&self, table: &crate::table::Table<Tag>) -> Result<SendLimits, Reason> {
        let Some(limits) = self.head.limits else {
            return Err(Reason::Unsupported);
        };
        if !matches!(self.sent, Sent::Ok | Sent::Queued) {
            return Err(Reason::Failed);
        }
        // Before an operation or the close, the direction holds no operation and no close.
        let other = self.record_holds_other()
            || self.operated
                && (self.closing.is_some()
                    || self.write.first.is_some()
                    || self.sent == Sent::Ok && self.write.current.is_some_and(|id| table.runs(id)));
        if other { Err(Reason::Busy) } else { Ok(limits) }
    }

    /// Whether the record of the stream holds a send that its send queue did not start: of a future,
    /// or of a future that dropped.
    const fn record_holds_other(&self) -> bool {
        cfg_select! {
            all(local_io, unix) => self.sending.lease.is_some() && !matches!(self.sending.taker, Taker::Queue),
            _ => false,
        }
    }

    /// Whether the record of the stream holds a send: it runs, or no future took its result.
    const fn record_holds(&self) -> bool {
        cfg_select! {
            all(local_io, unix) => self.sending.lease.is_some(),
            _ => false,
        }
    }

    /// The completion of the send of the record, with `result`. At its terminal event, a future
    /// with interest takes the result later, and the caller wakes the waiter that this gives. Else
    /// the abandoned rule applies now, and the lease drops. Gives also whether the resource needs
    /// the home now, as [`Directions::needs_home`] does: the caller then pushes it.
    ///
    /// A send of each byte that sent a byte and has bytes left, with no cancel, goes again: the
    /// waiter is then `None`, the send runs on, and the resource needs the home.
    #[cfg(local_io)]
    pub(super) fn record_sent(&mut self, mut result: i32) -> (bool, Option<super::home::Waiter>) {
        if self.sending.all
            && let Ok(went) = usize::try_from(result)
        {
            let sending = &mut self.sending;
            sending.went = sending.went.saturating_add(went);
            result = 0;
            // The send queue counts each byte that the kernel took at once, also before the rest
            // of a short send.
            if sending.taker == Taker::Queue {
                self.head.progress.accepted += went as u64;
            }
            let len = sending.lease.as_ref().map_or(0, |lease| lease.initialized());
            if went > 0 && sending.went < len && !sending.cancelled {
                return (self.send_again(), None);
            }
        }
        let waiter = match self.sending.taker {
            Taker::Future => {
                self.sending.result = Terminal::of(result);
                self.take_sender()
            }
            Taker::Abandoned => {
                self.abandon_record_send(result);
                super::home::Waiter::None
            }
            Taker::Queue => {
                self.queue_sent(result);
                // Regions wait for the next send of the queue, which the home starts.
                let needs = if self.operated {
                    self.needs_home()
                } else {
                    self.sent == Sent::Queued && !self.pending
                };
                self.pending |= needs;
                return (needs, Some(super::home::Waiter::None));
            }
        };
        // With no operation and no close, nothing waits for the send.
        (self.operated && self.needs_home(), Some(waiter))
    }

    /// The terminal event of a send of the send queue in the record ([`record_send`]),
    /// with `result` after the bytes that went: the lease drops, and the queue runs no send. An
    /// error fails the write direction, as [`Directions::queued`] does for a send of an operation.
    #[cfg(local_io)]
    fn queue_sent(&mut self, result: i32) {
        // `record_sent` counted each byte that went. A record with no lease holds no send, so the
        // other fields stay until the next start writes them.
        drop(self.sending.lease.take());
        let head = &mut self.head;
        head.progress.regions -= 1;
        head.runs = false;
        if let Some(error) = failure(result) {
            head.error = Some(error);
            self.sent = Sent::Reported;
        }
        // With no send that runs, the regions of the queue wait.
        if head.progress.regions == 0 && self.sent == Sent::Queued {
            self.sent = Sent::Ok;
        }
        self.wake_queue();
    }

    /// No later send of the send queue starts, as at a teardown. Its regions drop with the stream.
    pub(super) fn stop_queue(&mut self) {
        if self.sent == Sent::Queued {
            self.sent = Sent::Reported;
        }
    }

    /// Wakes the wait of the send queue, if a wait set its waker. Else it reads no line of the
    /// queue.
    fn wake_queue(&mut self) {
        if core::mem::take(&mut self.head.waits)
            && let Some(queue) = self.queue.as_deref_mut()
        {
            queue.wake();
        }
    }

    /// The abandoned rule for the send of the record, which ended with `result`: its lease drops,
    /// and a send that failed, sent only part of its bytes, or was cancelled makes the write
    /// direction fail ([`Directions::abandon`]).
    #[cfg(local_io)]
    fn abandon_record_send(&mut self, result: i32) {
        let Sending {
            lease,
            cancelled,
            went,
            all,
            ..
        } = core::mem::take(&mut self.sending);
        if let Some(lease) = lease {
            let held = Held {
                cancelled,
                copied: went,
                payload: Payload::Lease(lease),
                ..Held::default()
            };
            self.abandon(if all { Kind::SendAll } else { Kind::Send }, result, held);
        }
    }

    /// The future of the send of the record ended its interest: it dropped, a later send of the
    /// direction started after a forget, or the stream closes. A send that ended takes the
    /// abandoned rule now, and one that runs takes it at its terminal event.
    #[cfg(local_io)]
    fn forgo_send(&mut self) {
        if self.sending.taker != Taker::Future {
            return;
        }
        match self.sending.result.get() {
            Some(result) => self.abandon_record_send(result),
            None => {
                self.sending.taker = Taker::Abandoned;
                drop(self.take_sender());
            }
        }
    }

    /// Takes the waiter of the send of the record, if a poll set it. Else it reads no line of the
    /// waiter.
    #[cfg(local_io)]
    fn take_sender(&mut self) -> super::home::Waiter {
        if core::mem::take(&mut self.sending.waits) {
            core::mem::take(&mut self.sender)
        } else {
            super::home::Waiter::None
        }
    }

    /// The take of the result of the send of the record, with its lease, after its terminal event.
    /// Before it, the record keeps the waiter, `task` or `waker`. Gives `None` when the record
    /// holds no send.
    #[cfg(local_io)]
    fn take_send(
        &mut self,
        task: Option<super::home::LocalTask>,
        waker: &core::task::Waker,
    ) -> Option<core::task::Poll<(io::Result<usize>, Lease)>> {
        use core::task::Poll;
        self.sending.lease.as_ref()?;
        let Some(result) = self.sending.result.get() else {
            self.sending.waits = true;
            self.sender.set(task, waker);
            return Some(Poll::Pending);
        };
        let Sending { lease, went, all, .. } = core::mem::take(&mut self.sending);
        // A send result that a future took reports each byte up to its end, as at
        // [`Directions::taken`].
        if self.sent == Sent::Ok {
            self.clear_unreported();
        }
        let sent = if all { all_count(result, went) } else { count(result) };
        Some(Poll::Ready((sent, lease?)))
    }

    /// Ends the records of the stream at the drop of the driver, and gives their waiters, which the
    /// caller wakes. The lease of a send that runs leaks, because the kernel can still read it.
    #[cfg(local_io)]
    pub(super) fn end_records(&mut self) -> [super::home::Waiter; 2] {
        if self.sending.runs() {
            let _leaked = core::mem::ManuallyDrop::new(self.sending.lease.take());
        }
        [self.take_reader(), self.take_sender()]
    }

    /// Gives each buffer that the direction keeps on `shelf` back to its pool.
    pub(super) fn unshelve(&mut self, shelf: &mut Shelf) {
        shelf.clear(&mut self.shelved);
    }

    /// Whether a receive of the read direction has a result here, or waits for the multishot
    /// receive: so it needs no submission, and the usual start does not apply.
    fn receives_here(&self) -> bool {
        self.armed != Armed::No || !self.shelved.is_empty() || self.ended.is_some()
    }

    /// The bytes that the stream receives until the next look at its receive buffer.
    #[cfg(linux_kernel)]
    pub(super) const fn receives(&self) -> &super::plan::Left {
        &self.receives
    }

    /// The listener keeps a connection that no accept took.
    pub(super) fn keep_connection(&mut self, arrival: Arrival) {
        self.kept = Some(Kept::Connection(arrival));
    }

    /// Takes the connection that the listener keeps, with the address of its peer.
    pub(super) fn take_connection(&mut self) -> Option<Arrival> {
        match self.kept.take() {
            Some(Kept::Connection(arrival)) => Some(arrival),
            kept => {
                self.kept = kept;
                None
            }
        }
    }

    /// Whether the directions hold nothing for a later operation: no kept result, and no failure
    /// and no count of the write direction.
    #[cfg(movable_io)]
    pub(super) fn is_clear(&self) -> bool {
        self.kept.is_none() && self.sent == Sent::Ok && self.unreported == 0
    }

    /// Whether no send failed the write direction.
    #[cfg(movable_io)]
    pub(super) fn sends(&self) -> bool {
        self.sent == Sent::Ok
    }

    /// Takes from `earlier` the state of the direction of an operation of `kind`: what its receives
    /// or accepts keep, or the progress of its sends.
    #[cfg(movable_io)]
    pub(super) fn inherit(&mut self, earlier: &mut Self, kind: Kind) {
        if kind.writes() {
            (self.sent, self.unreported, self.counted) = (earlier.sent, earlier.unreported, earlier.counted);
            self.head.error = earlier.head.error;
        } else {
            self.kept = earlier.kept.take();
        }
    }

    /// The report of a close of the resource.
    pub(super) const fn closed(&self) -> Closed {
        Closed {
            sent: self.count(),
            #[cfg(linux_kernel)]
            pending_releases: 0,
        }
    }

    /// Whether the resource now needs the home, because an operation or a close waits, and it is not
    /// in the pending list of the driver yet. A `true` puts it there: the caller pushes it, and the
    /// list holds each resource at most one time, so its capacity holds it.
    pub(super) fn needs_home(&mut self) -> bool {
        // A receive that waited for a multishot receive that ended takes its result, or arms again.
        let waits = self.read.first.is_some()
            || self.write.first.is_some()
            || self.closing.is_some()
            || (self.awaiting && self.armed == Armed::No)
            // The send queue holds regions and runs no send: the home starts the next one.
            || self.sent == Sent::Queued && !self.head.runs;
        let needs = waits && !self.pending;
        self.pending |= needs;
        needs
    }

    /// The directions have no operation that runs or waits, and no state that a later operation or
    /// the close takes. `runs` tells whether an operation still runs.
    fn idle(&self, runs: impl Fn(OpId) -> bool) -> bool {
        let free = |direction: &Direction| direction.current.is_none_or(|id| !runs(id)) && direction.first.is_none();
        free(&self.read)
            && free(&self.write)
            && matches!(self.sent, Sent::Ok | Sent::Reported)
            && self.closing.is_none()
            && !self.pending
            && self.armed == Armed::No
            && !self.record_holds()
            && self.shelved.is_empty()
            && !self.ended.is_some()
            && self.kept.is_none()
    }

    /// The consumer of the operation `id` of `kind` took its result: the direction forgets it, so
    /// the next operation does not look at it. A send result that a future took reports each byte
    /// up to its end.
    pub(super) fn taken(&mut self, kind: Kind, id: OpId) {
        if let Some(direction) = self.direction(kind)
            && direction.current == Some(id)
        {
            direction.current = None;
        }
        if matches!(kind, Kind::Send | Kind::SendAll | Kind::Vectored) && self.sent == Sent::Ok {
            self.clear_unreported();
        }
    }

    /// Adds `sent` to the bytes that dropped sends sent.
    fn count_unreported(&mut self, sent: usize) {
        self.unreported = self.unreported.saturating_add(sent);
        self.counted |= sent > 0;
    }

    /// Forgets the bytes that dropped sends sent. With no such byte, it reads no line of
    /// `unreported`.
    fn clear_unreported(&mut self) {
        if core::mem::take(&mut self.counted) {
            self.unreported = 0;
        }
    }

    /// The send of the send queue ended with `result`, and gives back its regions or its file range in
    /// `held`. Each region that went drops, a region or a range that did not go in full keeps its rest,
    /// and the rest goes first in the next send, before what the caller admitted while the send ran.
    /// A send error fails the write direction and keeps the count. The waiter wakes, and the home
    /// starts the next send ([`Directions::needs_home`]).
    fn queued(&mut self, result: i32, held: Held) {
        let Some(queue) = self.queue.as_deref_mut() else {
            return;
        };
        let sent = usize::try_from(result).unwrap_or(0);
        let head = &mut self.head;
        head.progress.accepted += sent as u64;
        match held.payload {
            Payload::Regions(mut regions) => {
                // A zero-copy result already moved the accepted prefix to its release slot.
                if held.copied == 0 {
                    regions.advance(sent);
                }
                regions.leases.append(&mut queue.waiting.leases);
                queue.spare = core::mem::replace(&mut queue.waiting, regions);
            }
            #[cfg(unix)]
            Payload::Range(send) => {
                head.progress.files -= sent as u64;
                if let Some(rest) = send.sent(sent) {
                    queue.ranges.put_back(head.progress.accepted, rest);
                }
            }
            _ => return,
        }
        head.progress.regions = queue.len();
        head.runs = false;
        if let Some(error) = failure(result) {
            head.error = Some(error);
            self.sent = Sent::Reported;
        }
        if head.progress.regions == 0 && self.sent == Sent::Queued {
            self.sent = Sent::Ok;
        }
        self.wake_queue();
    }

    /// The abandoned rule for the result of an operation of `kind` whose consumer ended its
    /// interest, with its resources `held`. Received bytes, the error of a receive, and an accepted
    /// connection stay for the next operation of the direction. A send that failed, sent only part
    /// of its bytes, or was cancelled makes the write direction fail.
    pub(super) fn abandon(&mut self, kind: Kind, result: i32, held: Held) {
        match kind {
            Kind::Queued => self.queued(result, held),
            Kind::Recv | Kind::Selected => {
                let buffer = held.loan.map(WriteLoan::into_inner);
                if held.copied > 0
                    && let Some(Kept::Bytes { start, .. }) = &mut self.kept
                {
                    // The receive copied its bytes from the kept buffer, which still holds them.
                    *start -= held.copied;
                } else if let Ok(copied) = u32::try_from(held.copied)
                    && copied > 0
                    && kind == Kind::Recv
                    && self.shelved.start >= copied
                {
                    // The receive copied its bytes from the first shelved buffer, which still
                    // holds them: a later buffer starts with no copied byte.
                    self.shelved.start -= copied;
                } else if let (Ok(received), Some(buffer)) = (usize::try_from(result), buffer)
                    && received > 0
                {
                    let start = buffer.initialized() - received;
                    self.kept = Some(Kept::Bytes { buffer, start });
                } else if result < 0 && result != -ECANCELED && result != -ENOBUFS {
                    self.kept = Some(Kept::Error(result));
                }
            }
            Kind::Send | Kind::SendAll | Kind::Vectored | Kind::Shutdown => {
                if let Some(failed) = held.failed {
                    // The future did not take the failure: the next send gives it.
                    self.head.error = failed.error;
                    match failed.sent {
                        SendCount::Sent(sent) => {
                            self.count_unreported(sent);
                            self.sent = Sent::Owe;
                        }
                        #[cfg(target_os = "windows")]
                        SendCount::Unknown => self.sent = Sent::Lost,
                        _ => {}
                    }
                    return;
                }
                if kind == Kind::Shutdown {
                    return;
                }
                // A send of each byte that a cancel or a failure ended counts the bytes that went.
                let sent = if kind == Kind::SendAll {
                    held.copied
                } else {
                    usize::try_from(result).unwrap_or(0)
                };
                let len = held.payload.sent_len();
                self.count_unreported(sent);
                self.head.error = self.head.error.or_else(|| failure(result));
                #[cfg(target_os = "windows")]
                if result == -sys::WSAECONNABORTED {
                    self.sent = Sent::Lost;
                    return;
                }
                let short = sent < len || kind != Kind::SendAll && (result < 0 || held.cancelled);
                if short && self.sent == Sent::Ok {
                    self.sent = Sent::Owe;
                }
            }
            Kind::RecvFrom | Kind::RecvSelectedFrom => match (held.loan, held.payload.datagram(result)) {
                (Some(loan), Ok(received)) => {
                    let buffer = loan.into_inner();
                    if let Some(Kept::Arrivals(later)) = &mut self.kept {
                        later.restore(core::iter::once((buffer, received)));
                    } else {
                        self.kept = Some(Kept::Datagram { buffer, received });
                    }
                }
                _ if result < 0 && result != -ECANCELED && result != -ENOBUFS => {
                    self.kept = Some(Kept::Error(result));
                }
                _ => {}
            },
            Kind::RecvBatch => match held.payload {
                Payload::Batch {
                    batch: Batch::Receive(arrivals),
                    ..
                } if !arrivals.is_empty() => {
                    let mut arrivals = arrivals;
                    if let Some(Kept::Arrivals(later)) = &mut self.kept {
                        later.restore(arrivals.drain());
                    } else {
                        self.kept = Some(Kept::Arrivals(arrivals));
                    }
                }
                _ if result < 0 && result != -ECANCELED && result != -ENOBUFS && result != -EAGAIN => {
                    self.kept = Some(Kept::Error(result));
                }
                _ => {}
            },
            // The connection that the accept took stays for the next accept.
            Kind::Accept => {
                if let Payload::Socket(arrival) = held.payload
                    && arrival.connection.is_some()
                {
                    self.keep_connection(arrival);
                }
            }
            // A dropped datagram send fails no direction. A datagram can be lost.
            Kind::Other | Kind::Close | Kind::Connect | Kind::Bind | Kind::SendTo | Kind::SendBatch => {}
            Kind::File(_) => {}
            Kind::Spawn(_) | Kind::Exit(_) => {}
        }
    }

    /// Gives an operation of `kind`, with its resources `held`, the result that the direction holds
    /// for it, with no submission: the bytes, the datagrams, or the error that an abandoned receive
    /// left, or the failure of the write direction. `interest` gives whether the consumer of the
    /// operation has interest. Adds the bytes that it copies to `copied`. Gives `None` when the
    /// operation needs a submission. An accept takes its kept connection at its caller.
    pub(super) fn resume(
        &mut self,
        held: &mut Held,
        kind: Kind,
        interest: impl Fn() -> bool,
        copied: &mut u64,
        shelf: &mut Shelf,
    ) -> Option<i32> {
        if kind.reads_datagram() {
            return self.resume_datagrams(held, kind, copied, shelf);
        }
        match (kind, self.kept.take()) {
            // The kept result of an abandoned receive comes first, then the shelved buffers of the
            // multishot receive, in order, then its end.
            (Kind::Selected, None) if !self.shelved.is_empty() => {
                let (buffer, start) = shelf.take(&mut self.shelved)?;
                Some(select(held, buffer, start, copied))
            }
            (Kind::Recv, None) if !self.shelved.is_empty() => {
                let (buffer, start) = shelf.first(&self.shelved)?;
                let bytes = buffer.bytes().get(start..).unwrap_or_default();
                let count = held.loan.as_mut().map_or(0, |loan| loan.fill_from(bytes));
                let rest = bytes.len() - count;
                held.copied = count;
                self.shelved.start += u32::try_from(count).expect("a shelved buffer holds one result of the kernel");
                if rest == 0 {
                    drop(shelf.take(&mut self.shelved));
                }
                *copied = copied.saturating_add(count as u64);
                // The bytes came from one kernel result, so their count fits an `i32`.
                Some(i32::try_from(count).unwrap_or(i32::MAX))
            }
            (Kind::Recv | Kind::Selected, None) if self.ended.is_some() => self.ended.take(),
            (Kind::Recv, Some(Kept::Bytes { buffer, mut start })) => {
                let count = held.loan.as_mut().map_or(0, |loan| {
                    loan.fill_from(buffer.bytes().get(start..).unwrap_or_default())
                });
                held.copied = count;
                start += count;
                if start < buffer.initialized() {
                    self.kept = Some(Kept::Bytes { buffer, start });
                }
                *copied = copied.saturating_add(count as u64);
                // The kept bytes came from one kernel result, so their count fits an `i32`.
                Some(i32::try_from(count).unwrap_or(i32::MAX))
            }
            (Kind::Selected, Some(Kept::Bytes { buffer, start })) => Some(select(held, buffer, start, copied)),
            (Kind::Recv | Kind::Selected, Some(Kept::Error(error))) => Some(error),
            (Kind::Send | Kind::SendAll | Kind::Vectored | Kind::Shutdown, kept) => {
                self.kept = kept;
                match self.sent {
                    Sent::Ok => None,
                    // A dropped send that waited never ran, so it gives no report.
                    Sent::Owe if !interest() => Some(-ECANCELED),
                    #[cfg(target_os = "windows")]
                    Sent::Lost if !interest() => Some(-ECANCELED),
                    _ => {
                        held.failed = Some(WriteFailed {
                            sent: self.count(),
                            error: self.head.error,
                        });
                        self.sent = Sent::Reported;
                        self.clear_unreported();
                        Some(0)
                    }
                }
            }
            (_, kept) => {
                self.kept = kept;
                None
            }
        }
    }

    /// Take abandoned datagrams before later completions. Keep the terminal error behind both.
    fn resume_datagrams(&mut self, held: &mut Held, kind: Kind, copied: &mut u64, shelf: &mut Shelf) -> Option<i32> {
        #[cfg(not(linux_kernel))]
        let _unused = shelf;
        let limit = match held.payload.batch() {
            Some(Batch::Receive(batch)) => batch.capacity(),
            _ => 1,
        };
        if limit == 0 {
            return Some(0);
        }
        let mut count = 0;
        for _ in 0..limit {
            let (buffer, received) = match self.kept.take() {
                Some(Kept::Datagram { buffer, received }) => (buffer, received),
                Some(Kept::Arrivals(mut arrivals)) => {
                    let first = arrivals.take_first()?;
                    self.kept = udp::keep_arrivals(arrivals).map(Kept::Arrivals);
                    first
                }
                Some(Kept::Error(error)) => return Some(error),
                #[cfg(linux_kernel)]
                None if !self.shelved.is_empty() => {
                    let (buffer, _) = shelf.take(&mut self.shelved)?;
                    let Some(datagram) = udp::multishot::take(buffer) else {
                        if count == 0 {
                            return Some(-EINVAL);
                        }
                        self.kept = Some(Kept::Error(-EINVAL));
                        return Some(count);
                    };
                    datagram
                }
                other => {
                    self.kept = other;
                    return if count == 0 { self.ended.take() } else { Some(count) };
                }
            };
            if kind == Kind::RecvFrom {
                let (result, len) = deliver_copy(held, &buffer, received);
                *copied = copied.saturating_add(len as u64);
                return Some(result);
            }
            // Only a dropped caller receive can have an initialized prefix before the payload.
            let prefix = buffer.initialized() - received.len;
            let (buffer, moved) = from_start(buffer, prefix);
            *copied = copied.saturating_add(moved as u64);
            let Some(Batch::Receive(batch)) = held.payload.batch() else {
                return Some(deliver(held, buffer, received));
            };
            assert!(batch.add(buffer, received).is_none());
            count += 1;
        }
        Some(count)
    }

    /// Whether an operation of `kind` has its result here, with no submission.
    fn has_result(&self, kind: Kind) -> bool {
        match kind {
            Kind::Recv | Kind::Selected => {
                self.receives_here() || matches!(self.kept, Some(Kept::Bytes { .. } | Kept::Error(_)))
            }
            Kind::Accept => matches!(self.kept, Some(Kept::Connection(_))),
            Kind::Send | Kind::SendAll | Kind::Vectored | Kind::Shutdown => self.sent != Sent::Ok,
            Kind::RecvFrom | Kind::RecvSelectedFrom | Kind::RecvBatch => {
                self.receives_here()
                    || matches!(
                        self.kept,
                        Some(Kept::Datagram { .. } | Kept::Arrivals(_) | Kept::Error(_))
                    )
            }
            Kind::Other | Kind::Close | Kind::Connect | Kind::Bind | Kind::SendTo | Kind::SendBatch | Kind::Queued => {
                false
            }
            Kind::File(_) => false,
            Kind::Spawn(_) | Kind::Exit(_) => false,
        }
    }
}

/// The result of an operation as a count of bytes, or the error of the kernel.
pub(super) fn count(result: i32) -> io::Result<usize> {
    usize::try_from(result).map_err(|_| io::Error::from_raw_os_error(result.saturating_neg()))
}

/// The abandoned rule: the home applies it to the result of an operation of `tag` whose consumer
/// ended its interest. It closes the socket, file or child pipe ends that the operation made. The
/// directions of the resource of `tag` take the rest ([`Directions::abandon`]). An operation of a
/// movable resource has no resource of the driver: its consumer is its direction, so the resource
/// dropped. Gives the bytes that the dropped sends of that resource sent, for the shutdown report,
/// and 0 for each other operation: a resource of the driver gives them at its close.
pub(super) fn abandon(resources: &mut Resources, tag: Tag, result: i32, mut held: Held) -> usize {
    #[cfg(unix)]
    let closes = matches!(tag.kind, Kind::Connect | Kind::Bind | Kind::File(_));
    #[cfg(target_os = "windows")]
    let closes = matches!(tag.kind, Kind::Connect | Kind::Bind);
    if closes {
        // No caller holds the socket or the file, so the home closes it: the peer of a connection
        // reads the end of the stream.
        if let Some(socket) = held.accepted {
            drop(resources.release(socket));
        }
        return 0;
    }
    let Some(resource) = tag.resource else {
        if matches!(tag.kind, Kind::Spawn(_)) {
            super::process::abandon(resources, held);
            return 0;
        }
        return cfg_select! {
            movable_io => super::plain::dropped_sent(tag.kind, result, held),
            _ => 0,
        };
    };
    // A stream that the home gave to a future that dropped before it took it goes back to a
    // descriptor.
    if tag.kind == Kind::Accept
        && let Payload::Socket(arrival) = &mut held.payload
        && let Some(stream) = held.accepted.take()
    {
        arrival.ticket = resources.get(stream).and_then(|owned| owned.ticket.take());
        arrival.connection = resources.release(stream);
    }
    if let Some(owned) = resources.get(resource) {
        owned.directions.abandon(tag.kind, result, held);
    }
    0
}

/// The consumer of the operation `id` of `tag` took its result ([`Directions::taken`]).
pub(super) fn taken(resources: &mut Resources, tag: Tag, id: OpId) {
    if let Some(owned) = tag.resource.and_then(|resource| resources.get(resource)) {
        owned.directions.taken(tag.kind, id);
    }
}

/// An operation of `resource` ended: the resource needs the home when an operation or a close waits
/// there.
pub(super) fn after(resources: &mut Resources, pending: &mut List<Resource>, resource: Option<Resource>) {
    if let Some(resource) = resource
        && let Some(owned) = resources.get(resource)
        && owned.directions.needs_home()
    {
        pending.push(resource);
    }
}

/// The output of a receive: the count of received bytes, and the buffer.
pub(crate) type ReceivedBytes = (io::Result<usize>, Backing);

/// The output of a receive that ended with `result`, whose loan `held` has.
pub(crate) fn received(result: i32, held: &mut Held) -> Option<ReceivedBytes> {
    Some((count(result), held.loan.take()?.into_inner()))
}

/// The output of a vectored send: the count of sent bytes, or the failure of the write direction,
/// and the regions.
pub(crate) fn sent_regions(result: i32, held: &mut Held) -> Option<(io::Result<usize>, Regions)> {
    let sent = held.failed.map_or_else(|| count(result), |failed| Err(failed.into()));
    let Payload::Regions(regions) = core::mem::take(&mut held.payload) else {
        return None;
    };
    Some((sent, regions))
}

/// The output of a half-close: its result, or the failure of the write direction.
pub(crate) fn shut(result: i32, held: &mut Held) -> Option<io::Result<()>> {
    Some(match held.failed {
        Some(failed) => Err(failed.into()),
        None => count(result).map(|_| ()),
    })
}

/// The output of a receive into a buffer that the kernel selected: the buffer with the received
/// bytes, or an empty buffer at the end of the stream, where no buffer was selected.
pub(crate) fn received_selected(result: i32, held: &mut Held) -> Option<io::Result<Backing>> {
    // An empty `Vec` allocates nothing.
    Some(count(result).map(|_| {
        held.loan
            .take()
            .map_or_else(|| Backing::from(Vec::new()), WriteLoan::into_inner)
    }))
}

/// The output of a send: the count of sent bytes, or the failure of the write direction, and the
/// lease.
pub(crate) fn sent(result: i32, held: &mut Held) -> Option<(io::Result<usize>, Lease)> {
    let sent = held.failed.map_or_else(|| count(result), |failed| Err(failed.into()));
    Some((sent, held.payload.take_lease()?))
}

/// The output of a send of each byte ([`Kind::SendAll`]): the count of the bytes that went, or the
/// failure of the write direction, and the lease.
pub(crate) fn sent_all(result: i32, held: &mut Held) -> Option<(io::Result<usize>, Lease)> {
    let sent = held
        .failed
        .map_or_else(|| all_count(result, held.copied), |failed| Err(failed.into()));
    Some((sent, held.payload.take_lease()?))
}

/// The output of a send of each byte that ended with `result` after `went` bytes: the count of the
/// bytes, which is each byte when `result` is 0, or the count that a cancel left. A failure after
/// some bytes gives [`WriteFailed`] with their count and the error, and else the error of the kernel.
fn all_count(result: i32, went: usize) -> io::Result<usize> {
    if result >= 0 || went > 0 && result == -ECANCELED {
        Ok(went)
    } else if went > 0 {
        Err(WriteFailed {
            sent: SendCount::Sent(went),
            error: failure(result),
        }
        .into())
    } else {
        count(result)
    }
}

/// The completion of one send of the kernel of a send of each byte, with `event`: the bytes that
/// went join `held.copied`. Gives `true` when bytes remain, the send sent a byte, and no cancel
/// came: the send then goes again with the rest. Else `event` gets the result of the end: 0 when
/// the kernel sent, or its error.
pub(super) fn sent_part(held: &mut Held, event: &mut super::Event) -> bool {
    let Ok(went) = usize::try_from(event.result) else {
        return false;
    };
    held.copied = held.copied.saturating_add(went);
    event.result = 0;
    let len = match &held.payload {
        Payload::Lease(lease) => lease.initialized(),
        _ => 0,
    };
    went > 0 && held.copied < len && !held.cancelled
}

/// The output of a bind: the listener and its local address.
pub(crate) fn bound(result: i32, held: &mut Held) -> Option<io::Result<TcpListener>> {
    Some(count(result).and_then(|_| {
        let resource = held.accepted.ok_or(io::ErrorKind::OutOfMemory)?;
        let local = held
            .payload
            .peer()
            .and_then(|(peer, len)| peer.to_socket_addr(*len))
            .ok_or(io::ErrorKind::InvalidData)?;
        Ok(TcpListener { resource, local })
    }))
}

/// The output of a connect: the stream.
pub(crate) fn connected(result: i32, held: &mut Held) -> Option<io::Result<TcpStream>> {
    Some(count(result).and_then(|_| Ok(TcpStream::new(held.accepted.ok_or(io::ErrorKind::OutOfMemory)?))))
}

/// The output of an accept: the stream and the address of its peer.
pub(crate) fn accepted(result: i32, held: &mut Held) -> Option<io::Result<(TcpStream, SocketAddr)>> {
    Some(count(result).and_then(|_| {
        let resource = held.accepted.ok_or(io::ErrorKind::OutOfMemory)?;
        let peer = held
            .payload
            .peer()
            .and_then(|(peer, len)| peer.to_socket_addr(*len))
            .ok_or(io::ErrorKind::InvalidData)?;
        Ok((TcpStream::new(resource), peer))
    }))
}

impl Driver {
    /// Binds a nonblocking TCP socket to `address` with `options`, and listens on it. The
    /// listener reuses its address, as `std` does, and its backlog is the most that the kernel
    /// takes (`net.core.somaxconn`). The future gives the listener and its local address.
    ///
    /// Where the kernel has `IORING_OP_BIND` and `IORING_OP_LISTEN` (Linux 6.11), the ring runs
    /// the bind and the listen; on an earlier kernel, the driver makes the system calls, and the
    /// future is ready at once.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation or the socket. The future gives an error of
    /// the system.
    pub fn bind(
        &mut self,
        address: SocketAddr,
        options: TcpOptions,
    ) -> Result<Operation<'static, io::Result<TcpListener>>, Refused<()>> {
        let first = self.resources.first_send();
        let setup = |socket: Borrowed<'_>| set_up_listener(socket, options, first);
        let completion = self.bind_socket(SockAddrStorage::new(address), true, new_socket, setup)?;
        Ok(Operation::new(completion, bound))
    }

    /// Makes a socket of the family of the address `storage` of `len` bytes, sets it up with
    /// `setup`, binds it, and with `listen` listens on it: a TCP listener, or a UDP socket with no
    /// `listen`. The ring runs the bind, and the listen linked to it, where the kernel has
    /// those operations; elsewhere the driver makes the system calls, and the operation ends at
    /// once. Its resources then hold the socket and its local address.
    pub(super) fn bind_socket(
        &mut self,
        (storage, len): (SockAddrStorage, u32),
        listen: bool,
        make: fn(SaFamily, c_int) -> io::Result<Handle>,
        setup: impl FnOnce(Borrowed<'_>) -> io::Result<()>,
    ) -> Result<Completion, Refused<()>> {
        self.resources.vacancy()?;
        let call = if listen { Call::Bind } else { Call::BindUdp };
        let ring = self.report.route(call) == Route::Ring;
        // On the ring, the bind and the listen are two linked entries, so the queue needs room for
        // both. A bind with system calls pushes no entry.
        let entries = match (ring, listen) {
            (false, _) => 0,
            (true, false) => 1,
            (true, true) => 2,
        };
        let tag = self.tag(None, Kind::Bind);
        let id = self.open(tag, entries, (), |(), held| {
            held.payload = Payload::socket(storage, len)
        })?;
        let completion = self.completion(id, true);
        let kind = if listen { sys::SOCK_STREAM } else { sys::SOCK_DGRAM };
        match self.socket(id, make(storage.ss_family, kind), kind, setup) {
            Err(error) => self.complete_now(id, errno(&error)),
            Ok((_, fd)) if ring => {
                // SAFETY: the bind names the address in the resources of `id`, which the home keeps
                // until its terminal event, and the socket, which `id` holds. The queue has room for
                // each entry, so the bind links only to the listen.
                #[expect(unsafe_code, reason = "the kernel reads the address in the resources of the bind")]
                unsafe {
                    // A bind always has its address.
                    let bind = |held: &mut Held| {
                        held.payload
                            .peer()
                            .map_or_else(Sqe::nop, |(peer, len)| Sqe::bind(fd, (&raw const *peer).cast(), *len))
                    };
                    if listen {
                        self.push(id, |held| bind(held).linked_quiet());
                        self.push(id, |_| Sqe::listen(fd, BACKLOG.cast_unsigned()));
                    } else {
                        self.push(id, bind);
                    }
                }
            }
            Ok((socket, _)) => {
                let done = self
                    .resources
                    .borrow(socket)
                    .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))
                    .and_then(|fd| {
                        bind_now(fd, &storage, len, listen)?;
                        local_address(fd).ok_or_else(io::Error::last_os_error)
                    });
                match done {
                    Ok(local) => {
                        self.hold(id, |held| {
                            if let Some((peer, len)) = held.payload.peer() {
                                (*peer, *len) = local;
                            }
                        });
                        self.complete_now(id, 0);
                    }
                    Err(error) => {
                        drop(self.resources.release(socket));
                        self.hold(id, |held| held.accepted = None);
                        self.complete_now(id, errno(&error));
                    }
                }
            }
        }
        Ok(completion)
    }

    /// Connects a new nonblocking TCP socket with `options` to `address`. The future gives the
    /// stream. A drop of the future asks for a cancel, and the driver closes a connection that
    /// completes after the drop, so its peer reads the end of the stream.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation or the socket, or [`Reason::Budget`] when the
    /// runtime has no socket memory (`Builder::socket_memory`) for it. The future gives the error of the
    /// system, for example `ConnectionRefused` for a port with no listener.
    pub fn connect(
        &mut self,
        address: SocketAddr,
        options: TcpOptions,
    ) -> Result<Operation<'static, io::Result<TcpStream>>, Refused<()>> {
        let first = self.resources.first_send();
        let completion = self.connect_socket(SockAddrStorage::new(address), new_socket, |socket| {
            set_up(socket, options, first)
        })?;
        Ok(Operation::new(completion, connected))
    }

    /// Makes a stream socket of the family of the address `storage` of `len` bytes, sets it up with
    /// `setup`, and connects it to that address on the ring. Its resources then hold the socket.
    pub(super) fn connect_socket(
        &mut self,
        (storage, len): (SockAddrStorage, u32),
        make: fn(SaFamily, c_int) -> io::Result<Handle>,
        setup: impl FnOnce(Borrowed<'_>) -> io::Result<()>,
    ) -> Result<Completion, Refused<()>> {
        self.resources.vacancy()?;
        let ticket = self.resources.own_ticket().map_err(|reason| Refused::new(reason, ()))?;
        let tag = self.tag(None, Kind::Connect);
        let id = self.open(tag, 1, (), |(), held| held.payload = Payload::socket(storage, len))?;
        let completion = self.completion(id, true);
        match self.socket(id, make(storage.ss_family, sys::SOCK_STREAM), sys::SOCK_STREAM, setup) {
            Err(error) => self.complete_now(id, errno(&error)),
            Ok((stream, fd)) => {
                self.resources.slots[stream.index() as usize].ticket = ticket;
                // SAFETY: the connect names the address in the resources of `id`, which the home
                // keeps until its terminal event, and the socket, which `id` holds. The queue has
                // room.
                #[expect(unsafe_code, reason = "the kernel reads the address in the resources of the connect")]
                unsafe {
                    self.push(id, |held| {
                        // A connect always has its address.
                        held.payload.peer().map_or_else(Sqe::nop, |(peer, len)| {
                            Sqe::connect(fd, (&raw const *peer).cast(), *len)
                        })
                    });
                }
            }
        }
        Ok(completion)
    }

    /// Sends the bytes of `regions`, in order, in one operation, with no copy that joins them. The
    /// future gives the count of sent bytes, which can end inside a region, and the regions:
    /// [`Regions::advance`] then keeps the bytes that did not go. A drop of the future does not
    /// cancel the send, and the rules of [`Driver::send`] apply.
    ///
    /// # Errors
    ///
    /// A refusal, with the regions, when the driver has no room for the operation.
    pub fn send_vectored<'a, W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &'a mut W,
        regions: Regions,
    ) -> Result<Operation<'a, (io::Result<usize>, Regions)>, Refused<Regions>> {
        let fill = |regions, held: &mut Held| held.payload = Payload::Regions(regions);
        self.begin(writer.as_mut().resource, Kind::Vectored, regions, fill, sent_regions)
    }

    /// Ends the write side of the stream after the sends before it (`SHUT_WR`): the peer reads
    /// the end of the stream after their bytes, and the receives of this side go on. A drop of the
    /// future does not cancel it. On a failed write direction it gives [`WriteFailed`] and sends
    /// nothing, so the peer never reads a clean end after a cut message.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, and [`Reason::Unsupported`] for a
    /// resource that is not a TCP or IPC stream: a `PipeWriter`, which you close instead, or a
    /// `UdpSocket`. A refusal changes nothing.
    pub fn shutdown_write<'a, W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &'a mut W,
    ) -> Result<Operation<'a, io::Result<()>>, Refused<()>> {
        let resource = writer.as_mut().resource;
        // Only a stream socket has a half-close. The close of a pipe is the end of its stream, and
        // a datagram socket has no stream.
        if self
            .resources
            .get(resource)
            .is_some_and(|owned| !owned.medium.is_stream())
        {
            return Refused::err(Reason::Unsupported, ());
        }
        self.begin(resource, Kind::Shutdown, (), |(), _| (), shut)
    }

    /// Gives the write direction of `writer` a send queue of `limits`, charged to `budget` for the
    /// life of the stream. [`Driver::admit`] then takes owned regions in stream order, with no
    /// future for each one, and the home sends them in as many sends of the kernel as it takes,
    /// also when the caller makes no call. One send of the queue runs at a time, and it gathers
    /// the regions that wait, with no copy.
    ///
    /// # Errors
    ///
    /// A refusal that gives [`Reason::Unsupported`] for a resource that is not a stream,
    /// [`Reason::Busy`] for a stream that has a queue, [`Reason::Budget`] when `budget` refuses the
    /// memory of the queue, [`Reason::Allocation`] when the allocator refuses it, or
    /// [`Reason::Resource`] for a stream of another driver. A refusal changes nothing on the
    /// stream.
    ///
    /// On Linux, a refusal of the budget is budget pressure. The driver then resets the streams
    /// that closed with pending zero-copy releases, oldest first, until the payloads of their
    /// releases hold the bytes of the refused charge. Each release then comes with no wait for
    /// the peer, and a payload that holds a charge of `budget` gives it back. Call again after
    /// those releases.
    pub fn set_send_limits<W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &mut W,
        limits: SendLimits,
        budget: &Budget,
    ) -> Result<(), Refused<()>> {
        let size = u64::try_from(SendQueue::size(limits)).unwrap_or(u64::MAX);
        let Ok(charge) = budget.reserve(size) else {
            #[cfg(linux_kernel)]
            self.relieve(size);
            return Refused::err(Reason::Budget, ());
        };
        let Some(owned) = self.resources.get(writer.as_mut().resource) else {
            return Refused::err(Reason::Resource, ());
        };
        if !owned.medium.is_stream() {
            return Refused::err(Reason::Unsupported, ());
        }
        if owned.directions.head.limits.is_some() {
            return Refused::err(Reason::Busy, ());
        }
        owned.directions.queue = Some(
            SendQueue::new(
                limits,
                charge,
                #[cfg(unix)]
                budget,
            )
            .ok_or(Refused::new(Reason::Allocation, ()))?,
        );
        // The kernel copies a zero-copy send to a peer on a loopback address, and a Unix-domain
        // stream has no such send. They keep the copy send.
        #[cfg(linux_kernel)]
        let limits = SendLimits {
            zero_copy_bytes_min: limits.zero_copy_bytes_min.filter(|_| {
                self.report.probed().contains(super::Feature::ZeroCopySend)
                    && owned.fd.as_ref().is_some_and(|fd| {
                        socket_addr(peer_address(borrow(fd))).is_ok_and(|peer| !peer.ip().to_canonical().is_loopback())
                            && (self.queue.as_ring().is_some() || owned.zero_copy.enable(borrow(fd)))
                    })
            }),
            ..limits
        };
        owned.directions.head.limits = Some(limits);
        Ok(())
    }

    /// Admits `lease` to the send queue of `writer` ([`Driver::set_send_limits`]): the home sends
    /// its bytes after each byte that the queue admitted before it, with no further call. Gives
    /// the offset after its last byte, from the first byte that the queue admitted: the lease went
    /// in full when [`Accepted::bytes`] reaches it. The home keeps the lease until then, and then
    /// drops it after any required zero-copy release. A lease with no byte drops at once.
    ///
    /// While the queue holds bytes, each other send of the direction, and its half-close, refuse
    /// with [`Reason::Busy`], so the bytes of the stream keep the order of the calls.
    ///
    /// # Errors
    ///
    /// A refusal returns the lease. [`Reason::Full`] means the queue lacks room or the end offset
    /// would exceed `u64::MAX`. A failed write direction gives [`Reason::Failed`].
    /// Another send or a close in progress gives [`Reason::Busy`]. A stream without a queue
    /// gives [`Reason::Unsupported`]. A stream of another driver gives [`Reason::Resource`].
    #[inline]
    pub fn admit<W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &mut W,
        mut lease: Lease,
    ) -> Result<u64, Refused<Lease>> {
        self.admit_leases(writer.as_mut().resource, core::slice::from_mut(&mut lease))
            .map_err(|refused| refused.map(|_| lease))
    }

    /// Admits `leases` to the send queue of `writer` in their order, as [`Driver::admit`] admits one: a
    /// queue at rest sends them with one call of the system, for example the head and the body of a
    /// response. The queue takes the first leases that it has room for, and leaves an empty lease in the
    /// place of each one. Gives the offset after the last byte of all of them. The call allocates nothing.
    ///
    /// # Errors
    ///
    /// A refusal gives the reason, as [`Driver::admit`] does, and the index of the first lease that the
    /// queue did not take. That lease and the ones after it stay in `leases`. After [`Reason::Full`],
    /// wait for the room of that lease ([`Driver::poll_room`]), and then make the same call again: it
    /// passes over the empty leases.
    #[inline]
    pub fn admit_vectored<W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &mut W,
        leases: &mut [Lease],
    ) -> Result<u64, Refused<usize>> {
        self.admit_leases(writer.as_mut().resource, leases)
    }

    // Inline, so that the code of `admit`, for one lease, has no loop.
    #[inline(always)]
    fn admit_leases(&mut self, resource: Resource, leases: &mut [Lease]) -> Result<u64, Refused<usize>> {
        let Some(owned) = self.resources.get(resource) else {
            return Err(refuse_leases(Reason::Resource, leases));
        };
        let limits = match owned.directions.admits(&self.table) {
            Ok(limits) => limits,
            Err(reason) => return Err(refuse_leases(reason, leases)),
        };
        // A queue at rest sends in this call, with no entry and no completion. Only the bytes that the
        // socket does not take enter the queue. Controlled delivery holds the whole send.
        #[cfg(unix)]
        let (gone, error) = if owned.directions.head.progress.regions == 0
            && self.control.is_none()
            && owned.medium.is_stream()
            && let Some(fd) = owned.number()
        {
            let socket = (fd, owned.path(Kind::Queued, false));
            let progress = &mut owned.directions.head.progress;
            #[cfg(linux_kernel)]
            let before = progress.accepted;
            let sent = send_at_once(socket, progress, limits, leases);
            #[cfg(linux_kernel)]
            owned.moved(super::Half::Write, owned.directions.head.progress.accepted - before);
            sent
        } else {
            (0, None)
        };
        #[cfg(not(unix))]
        let (gone, error) = (0, None);
        let directions = &mut owned.directions;
        let (mut taken, mut end) = (gone, directions.head.progress.admitted);
        if gone < leases.len() {
            let (room, last) = directions.head.progress.fit(limits, &leases[gone..]);
            let queues = last > end;
            (taken, end) = (gone + room, last);
            directions.head.progress.admitted = end;
            if let Some(errno) = error {
                directions.head.error = NonZeroI32::new(errno);
                directions.sent = Sent::Reported;
            } else if queues && let Some(queue) = directions.queue.as_deref_mut() {
                // The capacity of the regions is the limit, which `fit` checked.
                directions.head.progress.regions += queue.waiting.take(&mut leases[gone..taken]);
                directions.sent = Sent::Queued;
                self.drain(resource);
            }
        }
        leases[..taken].fill_with(Lease::default);
        if taken == leases.len() {
            Ok(end)
        } else {
            Refused::err(Reason::Full, taken)
        }
    }

    /// Admits `range` to the send queue of `writer`, as [`Driver::admit`] admits a lease: the bytes
    /// of the file go after each byte that the queue admitted before, and before each later one.
    /// Gives the offset after the last byte of the range, and [`Accepted::bytes`] counts its bytes.
    /// A range with no byte drops at once.
    ///
    /// The bytes go in jobs of the blocking service of the driver ([`Call::SendFile`]), because a read
    /// of a cold file blocks. On Linux, the kernel sends them from the file (`sendfile`), and the
    /// process copies none of them. On macOS, the job reads them and sends them. A job starts when
    /// the socket has room, and sends at most 4 MiB, so a slow peer holds no thread. One driver runs
    /// at most 4 of these jobs at one time, and its other ranges wait. Give the service more job
    /// slots than that for its other work.
    ///
    /// The range uses one of [`SendLimits::regions`] and none of [`SendLimits::bytes`]:
    /// [`Driver::poll_room`] with 0 bytes waits for its room. The first range charges a list of the
    /// ranges to the budget of the queue, for the life of the stream. No later step of a range needs
    /// memory from a budget.
    ///
    /// # Errors
    ///
    /// A refusal returns the range, with the reasons of [`Driver::admit`]. A driver with no blocking
    /// service gives [`Reason::Blocking`]. The first range of a queue can also give
    /// [`Reason::Budget`] or [`Reason::Allocation`].
    ///
    /// After the admission, an error of the file or of the peer fails the write direction, and
    /// [`Driver::accepted`] gives it. A file that ends before the range gives `ENODATA`, because the
    /// peer waits for the missing bytes. A descriptor that is no regular file gives the error of the
    /// kernel, for example `EINVAL`. A service that ended gives `EIO`.
    #[cfg(unix)]
    pub fn admit_file<W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &mut W,
        range: FileRange,
    ) -> Result<u64, Refused<FileRange>> {
        let resource = writer.as_mut().resource;
        let Some(super::Owned { directions, .. }) = self.resources.get(resource) else {
            return Refused::err(Reason::Resource, range);
        };
        let room = directions
            .admits(&self.table)
            .and_then(|limits| Ok((limits, directions.head.progress.range_room(limits, &range)?)));
        let (limits, end) = match room {
            Ok(room) => room,
            Err(reason) => return Refused::err(reason, range),
        };
        if range.len() == 0 {
            return Ok(end);
        }
        if self.blocking.is_none() {
            return Refused::err(Reason::Blocking, range);
        }
        let queue = directions.queue.as_deref_mut().expect("a queue with limits is there");
        if !queue.ranges.made() {
            let size = Ranges::size(limits) as u64;
            let Ok(charge) = queue.budget.reserve(size) else {
                #[cfg(linux_kernel)]
                self.relieve(size);
                return Refused::err(Reason::Budget, range);
            };
            match Ranges::new(limits, charge) {
                Some(ranges) => queue.ranges = ranges,
                None => return Refused::err(Reason::Allocation, range),
            }
        }
        directions.head.progress.admit_range(range.len(), end);
        directions.sent = Sent::Queued;
        queue.ranges.push(end - range.len(), range);
        self.drain(resource);
        Ok(end)
    }

    /// The progress of the send queue of `writer`, with no system call: the bytes that the
    /// kernel took, and the error that failed the write direction.
    ///
    /// # Errors
    ///
    /// `NotFound` for a stream of another driver, and `Unsupported` for a stream with no send
    /// queue.
    pub fn accepted<W: AsRef<WriteHalf> + ?Sized>(&mut self, writer: &W) -> io::Result<Accepted> {
        let owned = self
            .resources
            .get(writer.as_ref().resource)
            .ok_or(io::ErrorKind::NotFound)?;
        let head = &owned.directions.head;
        if head.limits.is_none() {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let [zero_copy_bytes, copied_bytes] = cfg_select! {
            // The other streams read no line of the queue.
            linux_kernel => head
                .large()
                .and(owned.directions.queue.as_deref())
                .map_or([0; 2], |queue| queue.released),
            _ => [0; 2],
        };
        Ok(Accepted {
            bytes: head.progress.accepted,
            zero_copy_bytes,
            copied_bytes,
            error: head.error.map(|error| io::Error::from_raw_os_error(error.get())),
        })
    }

    /// Polls for room for a region of `len` bytes in the send queue of `writer`: ready when an
    /// admission of such a region would not refuse with [`Reason::Full`]. A drop of the wait
    /// changes nothing.
    ///
    /// # Errors
    ///
    /// `InvalidInput` if the region exceeds the byte limit or its end would exceed `u64::MAX`.
    /// A failed write direction gives its error. See also [`Driver::accepted`].
    pub fn poll_room<W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &mut W,
        len: usize,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        self.poll_queue(writer.as_mut(), Want::Room(len), cx)
    }

    /// Polls for the acceptance of each byte of the send queue of `writer` up to the offset
    /// `end`, which [`Driver::admit`] gave: ready when [`Accepted::bytes`] reaches it. The poll
    /// submits nothing, and a drop of the wait changes nothing.
    ///
    /// # Errors
    ///
    /// The error that failed the write direction before `end`, `InvalidInput` for an offset that
    /// the queue did not admit, and the errors of [`Driver::accepted`].
    pub fn poll_settled<W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &mut W,
        end: u64,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        self.poll_queue(writer.as_mut(), Want::Settled(end), cx)
    }

    /// A write error ends each wait that is still pending.
    pub(crate) fn poll_queue(
        &mut self,
        writer: &mut WriteHalf,
        want: Want,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        let Some(owned) = self.resources.get(writer.resource) else {
            return Poll::Ready(Err(io::ErrorKind::NotFound.into()));
        };
        let directions = &mut owned.directions;
        let (Some(limits), Some(queue)) = (directions.head.limits, directions.queue.as_deref_mut()) else {
            return Poll::Ready(Err(io::ErrorKind::Unsupported.into()));
        };
        let head = &mut directions.head;
        if let Some(output) = head.progress.ready(limits, want, head.error.map(NonZeroI32::get)) {
            return Poll::Ready(output);
        }
        match &queue.waker {
            Some(waker) if waker.will_wake(cx.waker()) => {}
            _ => queue.waker = Some(cx.waker().clone()),
        }
        head.waits = true;
        Poll::Pending
    }

    /// Starts the next send of the send queue of `resource`, when no send of the queue runs and
    /// bytes wait: one operation with no future, of the next step of a file range, or of the regions
    /// that wait before the next range, up to [`GATHER_MAX`]. With no room for it, the next turn tries
    /// again.
    fn drain(&mut self, resource: Resource) {
        #[cfg(local_io)]
        if self.drain_in_record(resource) {
            return;
        }
        let Some(owned) = self.resources.get(resource) else {
            return;
        };
        let directions = &mut owned.directions;
        if directions.sent != Sent::Queued || directions.closing.is_some() {
            return;
        }
        let Some(queue) = directions.queue.as_deref_mut() else {
            return;
        };
        if directions.head.runs || directions.head.progress.regions == 0 {
            return;
        }
        #[cfg(unix)]
        let before = match queue.ranges.ahead(directions.head.progress.accepted) {
            Some(0) => return self.drain_range(resource),
            Some(bytes) => queue.waiting.holding(bytes),
            None => queue.waiting.leases.len(),
        };
        #[cfg(not(unix))]
        let before = queue.waiting.leases.len();
        let gather = GATHER_MAX.min(before);
        let mut later = core::mem::replace(&mut queue.spare, Regions::with_capacity(0));
        // A large first region can use a registered slot. Gather a small prefix up to the next one.
        #[cfg(linux_kernel)]
        let gather = directions.head.large().map_or(gather, |min| {
            queue.waiting.leases[..gather]
                .iter()
                .position(|lease| lease.initialized() >= min.get())
                .map_or(gather, |prefix| prefix.max(1))
        });
        if queue.waiting.leases.len() > gather {
            later.leases.extend(queue.waiting.leases.drain(gather..));
        }
        let regions = core::mem::replace(&mut queue.waiting, later);
        directions.head.runs = true;
        let tag = Tag::new(Some(resource), Kind::Queued);
        #[cfg(linux_kernel)]
        let release = directions
            .head
            .large()
            .filter(|min| self.table.mostly_free() && regions.total() >= min.get())
            .and_then(|_| {
                let (form, payload) = match regions.leases() {
                    [one] => (
                        super::zero_copy::Form::scalar(one.bytes(), self.queue.as_ring()),
                        Payload::Empty,
                    ),
                    many => {
                        let size = core::alloc::Layout::array::<Lease>(many.len()).ok()?.size();
                        let charge = queue.budget.reserve(size as u64).ok()?;
                        let mut leases = Vec::new();
                        leases.try_reserve_exact(many.len()).ok()?;
                        (
                            super::zero_copy::Form::Message,
                            Payload::Gather {
                                leases,
                                _charge: charge,
                            },
                        )
                    }
                };
                let tag = Tag::new(Some(resource), Kind::Other);
                let loan = super::begin(&mut self.table, &self.shared, tag, Shape::Notice)?;
                self.shared.entries[loan.index()].start(loan).fill().payload = payload;
                let _live = self.table.end_interest(loan);
                Some((loan, form))
            });
        #[cfg(linux_kernel)]
        let tag = release.map_or(tag, |(loan, form)| tag.zero_copy(loan, form));
        let started = self.start_queued(resource, tag, regions, |regions, held| {
            held.payload = Payload::Regions(regions);
        });
        if let Err(mut regions) = started {
            #[cfg(linux_kernel)]
            if let Some((loan, _)) = release {
                self.table.withdraw(loan);
                self.shared.entries[loan.index()].reclaim(loan);
            }
            if let Some(owned) = self.resources.get(resource)
                && let Some(queue) = owned.directions.queue.as_deref_mut()
            {
                regions.leases.append(&mut queue.waiting.leases);
                queue.spare = core::mem::replace(&mut queue.waiting, regions);
            }
        }
    }

    /// Starts the next step of the first file range of the send queue of `resource`.
    #[cfg(unix)]
    fn drain_range(&mut self, resource: Resource) {
        let Some(owned) = self.resources.get(resource) else {
            return;
        };
        let accepted = owned.directions.head.progress.accepted;
        let Some(range) = owned
            .directions
            .queue
            .as_deref_mut()
            .and_then(|queue| queue.ranges.take_first())
        else {
            return;
        };
        owned.directions.head.runs = true;
        let tag = Tag::new(Some(resource), Kind::Queued);
        let started = self.start_queued(resource, tag, range, |range, held| {
            held.payload = Payload::Range(RangeSend::new(range));
        });
        if let Err(range) = started
            && let Some(owned) = self.resources.get(resource)
            && let Some(queue) = owned.directions.queue.as_deref_mut()
        {
            queue.ranges.put_back(accepted, range);
        }
    }

    /// Starts the send `tag` of the send queue of `resource`, which the caller marked as running,
    /// with the resources that `fill` makes from `value`. With no operation slot or no room in the
    /// submission queue, it gives `value` back, no send runs, and the next turn tries again.
    fn start_queued<P>(
        &mut self,
        resource: Resource,
        tag: Tag,
        value: P,
        fill: impl FnOnce(P, &mut Held),
    ) -> Result<(), P> {
        let id = match self.open(tag, 1, value, fill) {
            Ok(id) => id,
            Err(refused) => {
                if let Some(owned) = self.resources.get(resource) {
                    owned.directions.head.runs = false;
                    if owned.directions.needs_attend() {
                        self.pending.push(resource);
                    }
                }
                return Err(refused.into_inner());
            }
        };
        if let Some(direction) = self.direction(resource, Kind::Queued) {
            direction.current = Some(id);
        }
        if !self.start(id, resource, Kind::Queued) {
            self.wait_first(resource, Kind::Queued, id);
        }
        // No future owns the send: its end gives its count to the queue ([`Directions::queued`]).
        self.forgo(id);
        Ok(())
    }

    /// Starts the next send of the send queue of `resource` in the record of the stream, when one
    /// region waits and no send of the queue runs ([`record_send`]). Gives whether it
    /// started.
    #[cfg(local_io)]
    fn drain_in_record(&mut self, resource: Resource) -> bool {
        let Some(owned) = self.resources.get(resource) else {
            return false;
        };
        let directions = &mut owned.directions;
        if directions.sent != Sent::Queued
            || directions.head.runs
            || directions.operated && directions.closing.is_some()
        {
            return false;
        }
        let Some(queue) = directions.queue.as_deref_mut() else {
            return false;
        };
        if queue.waiting.leases.len() != 1 {
            return false;
        }
        // A file range that is next goes in an operation.
        #[cfg(unix)]
        if queue.ranges.ahead(directions.head.progress.accepted) == Some(0) {
            return false;
        }
        #[cfg(linux_kernel)]
        if directions
            .head
            .large()
            .is_some_and(|min| queue.waiting.leases[0].initialized() >= min.get())
        {
            return false;
        }
        let lease = queue.waiting.leases.pop().expect("one region waits");
        match record_send(&mut self.queue, owned, resource, lease, Kind::SendAll, Taker::Queue) {
            Ok(()) => {
                owned.directions.head.runs = true;
                self.resources.in_flight += 1;
                true
            }
            Err(lease) => {
                if let Some(queue) = owned.directions.queue.as_deref_mut() {
                    queue.waiting.leases.push(lease);
                }
                false
            }
        }
    }

    /// Sets each option of `options` that is not `None` on `socket`.
    ///
    /// # Errors
    ///
    /// An error of the system, for example for `only_v6` on an IPv4 socket, or `InvalidInput` for a
    /// buffer size above `i32::MAX`.
    pub fn set_options(&mut self, socket: &impl Socket, options: TcpOptions) -> io::Result<()> {
        let owned = self.resources.get(socket.id().0).ok_or(io::ErrorKind::NotFound)?;
        let fd = owned.fd.as_ref().ok_or(io::ErrorKind::NotFound)?;
        let applied = options.apply(borrow(fd));
        // The send buffer bounds the mark.
        #[cfg(target_vendor = "apple")]
        owned.mark.clear();
        applied
    }

    /// Reads each option of `socket`, with the value of the kernel.
    ///
    /// # Errors
    ///
    /// An error of the system.
    pub fn options(&self, socket: &impl Socket) -> io::Result<TcpOptions> {
        let fd = self.resources.borrow(socket.id().0).ok_or(io::ErrorKind::NotFound)?;
        TcpOptions::read(fd)
    }

    /// The address of the peer of `stream`, with the value of the kernel (`getpeername`).
    ///
    /// # Errors
    ///
    /// An error of the system, for example `NotConnected` after the peer reset the connection, or
    /// `NotFound` for a stream of another driver.
    pub fn peer_addr(&self, stream: &TcpStream) -> io::Result<SocketAddr> {
        let fd = self
            .resources
            .borrow(stream.read.resource)
            .ok_or(io::ErrorKind::NotFound)?;
        socket_addr(peer_address(fd))
    }

    /// The local address of `stream`, with the value of the kernel (`getsockname`): the concrete
    /// address, also for a stream whose listener has a wildcard address.
    ///
    /// # Errors
    ///
    /// An error of the system, or `NotFound` for a stream of another driver.
    pub fn local_addr(&self, stream: &TcpStream) -> io::Result<SocketAddr> {
        let fd = self
            .resources
            .borrow(stream.read.resource)
            .ok_or(io::ErrorKind::NotFound)?;
        socket_addr(local_address(fd))
    }

    /// Apply `setup` before the bind or connect. Give the operation its socket resource and descriptor.
    fn socket(
        &mut self,
        id: OpId,
        socket: io::Result<Handle>,
        kind: c_int,
        setup: impl FnOnce(Borrowed<'_>) -> io::Result<()>,
    ) -> io::Result<(Resource, i32)> {
        let socket = socket?;
        setup(borrow(&socket))?;
        let fd = number(borrow(&socket));
        let medium = if kind == sys::SOCK_DGRAM {
            Medium::Udp
        } else {
            Medium::Stream
        };
        let resource = self
            .adopt(socket, medium)
            .map_err(|_| io::Error::from_raw_os_error(ENOMEM))?;
        self.hold(id, |held| held.accepted = Some(resource));
        Ok((resource, fd))
    }

    /// Changes the resources of the running operation `id`, at the home.
    pub(super) fn hold(&self, id: OpId, change: impl FnOnce(&mut Held)) {
        if let Some(slot) = self.shared.entries.get(id.index()) {
            slot.update(id, |held| {
                if let Some(held) = held {
                    change(held);
                }
            });
        }
    }

    /// Accepts a connection on `listener`. The future gives the stream and the address of its
    /// peer. A drop of the future asks for a cancel, and a connection that the accept took stays
    /// with the listener for the next accept.
    ///
    /// The accept waits while the driver has no resource slot for the connection, and on a runtime also
    /// while its accepted connections are at their bound (`Startup::connections`). The clients then wait in
    /// the backlog of the system.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation. The future gives an error of the system,
    /// or `OutOfMemory` when epoll, kqueue or the port refuses the connection, which stays with the
    /// listener.
    pub fn accept<'a>(
        &mut self,
        listener: &'a mut TcpListener,
    ) -> Result<Operation<'a, io::Result<(TcpStream, SocketAddr)>>, Refused<()>> {
        self.begin_accept(listener.resource, accepted)
    }

    /// Starts an accept on the listener `resource`. Its resources hold the peer address that the
    /// kernel writes, and then the stream.
    pub(super) fn begin_accept<'a, T>(
        &mut self,
        resource: Resource,
        output: fn(i32, &mut Held) -> Option<T>,
    ) -> Result<Operation<'a, T>, Refused<()>> {
        let fill =
            |(), held: &mut Held| held.payload = Payload::socket(SockAddrStorage::default(), SockAddrStorage::LEN);
        self.begin(resource, Kind::Accept, (), fill, output)
    }

    /// Receives into the capacity of `buffer` after its initialized bytes. The future gives the
    /// count of received bytes, and the buffer with them initialized after its earlier bytes. The
    /// kernel writes into the buffer itself, with no copy, except for the bytes that a dropped
    /// receive left (see [`TcpStream`]). A drop of the future asks for a cancel.
    ///
    /// # Errors
    ///
    /// A refusal, with the buffer, when the driver has no room for the operation.
    pub fn recv<'a, R: AsMut<ReadHalf> + ?Sized>(
        &mut self,
        reader: &'a mut R,
        buffer: Backing,
    ) -> Result<Operation<'a, (io::Result<usize>, Backing)>, Refused<Backing>> {
        let fill = |buffer, held: &mut Held| put(&mut held.loan, Some(WriteLoan::new(buffer)));
        self.begin(reader.as_mut().resource, Kind::Recv, buffer, fill, received)
    }

    /// Receives into a buffer that the kernel selects from the buffers of [`Driver::provide`] when
    /// the data comes, so the wait holds no buffer. The future gives that buffer as an exclusive
    /// backing with the received bytes initialized, so the caller can change them in place, for
    /// example to decrypt them, and then freeze them with `Lease::from`, with no allocation.
    /// With [`Driver::provide_with_regions`], a stream can receive part of a slot. The rest
    /// stays in the ring. The slot returns after the kernel releases it and the last backing,
    /// lease or view drops on any thread. A drop of the future asks for a cancel.
    ///
    /// When each buffer is in use, the budget of [`Driver::provide`] pays for another one. When that
    /// budget has no room, the receive waits until a buffer or units come back, also from another
    /// thread: its data stays in the socket until then. A cancel and a close end the wait as they end
    /// each receive.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no provided buffers or no room for the operation.
    pub fn recv_selected<'a, R: AsMut<ReadHalf> + ?Sized>(
        &mut self,
        reader: &'a mut R,
    ) -> Result<Operation<'a, io::Result<Backing>>, Refused<()>> {
        let fill = |(), _: &mut Held| ();
        self.begin(reader.as_mut().resource, Kind::Selected, (), fill, received_selected)
    }

    /// Sends the bytes of `lease`. The future gives the count of sent bytes, and the lease. The
    /// kernel reads the lease itself, with no copy. A drop of the future does not cancel the send
    /// (see [`TcpStream`]).
    ///
    /// # Errors
    ///
    /// A refusal, with the lease, when the driver has no room for the operation.
    pub fn send<'a, W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &'a mut W,
        lease: Lease,
    ) -> Result<Operation<'a, (io::Result<usize>, Lease)>, Refused<Lease>> {
        let fill = |lease, held: &mut Held| put(&mut held.payload, Payload::Lease(lease));
        self.begin(writer.as_mut().resource, Kind::Send, lease, fill, sent)
    }

    /// Sends each byte of `lease`, in as many sends of the kernel as it takes: a send that sent only
    /// part of its bytes goes again with the rest. The future gives the count of the bytes, which
    /// is the length of the lease, and the lease. After a cancel it gives the count of the bytes
    /// that went, or `ECANCELED`. A failure after some bytes gives a [`WriteFailed`] with their
    /// count, and a failure before them the error of the kernel. A drop of the future does not
    /// cancel the send: it runs on until each byte went or the send failed, and a failure then
    /// fails the write direction, so the next send gives the count (see [`TcpStream`]).
    ///
    /// # Errors
    ///
    /// A refusal, with the lease, when the driver has no room for the operation.
    pub fn send_all<'a, W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &'a mut W,
        lease: Lease,
    ) -> Result<Operation<'a, (io::Result<usize>, Lease)>, Refused<Lease>> {
        self.send_rest(writer, lease, 0)
    }

    /// The send of [`Driver::send_all`] after its first `went` bytes went.
    pub(crate) fn send_rest<'a, W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &'a mut W,
        lease: Lease,
        went: usize,
    ) -> Result<Operation<'a, (io::Result<usize>, Lease)>, Refused<Lease>> {
        let fill = |lease, held: &mut Held| {
            put(&mut held.payload, Payload::Lease(lease));
            held.copied = went;
        };
        self.begin(writer.as_mut().resource, Kind::SendAll, lease, fill, sent_all)
    }

    /// Takes `fd`, a connected TCP socket, as a stream of this driver: for example a connection
    /// that another driver accepted and gave with [`Driver::release_stream`]. On Linux and macOS,
    /// the driver sets `O_NONBLOCK` of its open file description, as it does for each socket that it
    /// makes. On Windows, it associates the socket with its port, which refuses a socket that
    /// another port holds. On epoll, an adopted descriptor has no known zero-copy send counter.
    /// Its queue uses copy sends. A zero-copy request returns [`Reason::Unsupported`].
    ///
    /// # Errors
    ///
    /// A refusal, with `fd`, that gives [`Reason::NotTcp`] for a descriptor that is not a
    /// connected TCP socket, [`Reason::Resources`], [`Reason::Register`], or [`Reason::Budget`] when the
    /// runtime has no socket memory (`Builder::socket_memory`) for it.
    pub fn adopt_stream(&mut self, fd: Handle) -> Result<TcpStream, Refused<Handle>> {
        if !adoptable(&fd) {
            return Refused::err(Reason::NotTcp, fd);
        }
        let ticket = match self.resources.own_ticket() {
            Ok(ticket) => ticket,
            Err(reason) => return Refused::err(reason, fd),
        };
        let stream = self
            .attach_stream((fd, ticket))
            .map_err(|refused| refused.map(|(fd, _)| fd))?;
        if let Some(socket) = self.resources.get(stream.read.resource) {
            Ticket::fit(socket.ticket.as_ref(), socket.fd.as_ref());
        }
        Ok(stream)
    }

    /// Takes a connection as a stream of this driver, with its ticket. The refusals are those of
    /// [`Driver::adopt_stream`] for a TCP socket whose memory is paid.
    pub(crate) fn attach_stream(&mut self, (fd, ticket): Detached) -> Result<TcpStream, Refused<Detached>> {
        let adopted = cfg_select! {
            unix => self.adopt(fd, Medium::Stream),
            _ => self.resources.adopt_given(fd, Medium::Stream),
        };
        let resource = match adopted {
            Ok(resource) => resource,
            Err((reason, fd)) => return Refused::err(reason, (fd, ticket)),
        };
        if let Some(socket) = self.resources.get(resource) {
            // A raw descriptor carries no history of MSG_ZEROCOPY calls on its socket.
            #[cfg(linux_kernel)]
            {
                socket.zero_copy = super::zero_copy::Socket::Unavailable;
            }
            socket.ticket = ticket;
        }
        Ok(TcpStream::new(resource))
    }

    /// Gives the descriptor of `stream`, with no close, and frees its slot: for example to give a
    /// connection that this driver accepted to another driver, which takes it with
    /// [`Driver::adopt_stream`]. The stream must have no state: no operation runs or waits, and no
    /// bytes, error, report, or multishot receive stays from an earlier operation. A stream that
    /// ran no operation, such as an accepted one, has none. The system then tunes the buffers of the
    /// socket, other than those whose size the program set.
    ///
    /// # Errors
    ///
    /// A refusal, with the stream, that gives [`Reason::Busy`] while the stream has a state, or
    /// [`Reason::Resource`] for a stream of another driver. On Windows, the driver ends the
    /// association of the socket with its port first, so that another port can take it, and
    /// [`Reason::Register`] says that the system refused that.
    pub fn release_stream(&mut self, stream: TcpStream) -> Result<Handle, Refused<TcpStream>> {
        let (fd, _ticket) = self.detach_stream(stream)?;
        #[cfg(linux_kernel)]
        if let Some(ticket) = _ticket {
            ticket.leave(borrow(&fd));
        }
        Ok(fd)
    }

    /// Gives the descriptor of `stream` as [`Driver::release_stream`] does, with the ticket of its connection.
    pub(crate) fn detach_stream(&mut self, stream: TcpStream) -> Result<Detached, Refused<TcpStream>> {
        let resource = stream.read.resource;
        let table = &self.table;
        let mut ticket = None;
        let reason = match self.resources.get(resource) {
            // A release notice needs the slot of its stream.
            Some(owned) if !running(owned) && owned.directions.idle(|id| table.runs(id)) => {
                #[cfg(target_os = "windows")]
                if let Some(fd) = owned.fd.as_ref()
                    && super::iocp::dissociate(borrow(fd)).is_err()
                {
                    return Refused::err(Reason::Register, stream);
                }
                ticket = owned.ticket.take();
                None
            }
            Some(_) => Some(Reason::Busy),
            None => Some(Reason::Resource),
        };
        match reason.map_or_else(|| self.resources.release(resource).ok_or(Reason::Resource), Err) {
            Ok(fd) => Ok((fd, ticket)),
            Err(reason) => Refused::err(reason, stream),
        }
    }

    /// Closes `stream`. The close cancels each operation that runs on the stream, a dropped send
    /// too, waits until each one ends, releases the bytes that no receive took, and closes the
    /// socket. The future gives the progress that dropped sends owe.
    ///
    /// On Linux, the close does not wait for the release of a zero-copy send, which waits for the
    /// peer. It ends the write side and returns. The driver keeps the descriptor until the last
    /// release, and resets the connection one drain limit after the close (`Config::drain_limit`).
    ///
    /// # Errors
    ///
    /// A refusal, with the stream, when the driver has no room for the operation.
    pub fn close(&mut self, stream: TcpStream) -> Result<Operation<'static, Closed>, Refused<TcpStream>> {
        let resource = stream.read.resource;
        let completion = self.close_resource(resource, stream)?;
        Ok(Operation::new(completion, |_, held| held.closed))
    }

    /// Closes `listener`. The close cancels the accept that runs, waits until it ends, closes each
    /// connection that no accept took, and closes the socket.
    ///
    /// # Errors
    ///
    /// A refusal, with the listener, when the driver has no room for the operation.
    pub fn close_listener(
        &mut self,
        listener: TcpListener,
    ) -> Result<Operation<'static, Closed>, Refused<TcpListener>> {
        let resource = listener.resource;
        let completion = self.close_resource(resource, listener)?;
        Ok(Operation::new(completion, |_, held| held.closed))
    }

    /// Starts an operation of `kind` in its direction of `resource`, with the resources that
    /// `fill` makes from `value`, and with `output` for its result. The caller holds the direction
    /// exclusively, so no future of an earlier operation of the direction exists: their interest
    /// ends first. The operation waits while the earlier one runs, and starts at its end.
    #[inline(always)]
    pub(super) fn begin<'a, P, T>(
        &mut self,
        resource: Resource,
        kind: Kind,
        value: P,
        fill: impl FnOnce(P, &mut Held),
        output: fn(i32, &mut Held) -> Option<T>,
    ) -> Result<Operation<'a, T>, Refused<P>> {
        self.begin_entries(resource, kind, 1, value, fill, output)
    }

    /// [`Driver::begin`] for an operation that pushes `entries` submission entries at one time,
    /// such as a batch. It refuses with [`Reason::Queue`] when the queue has fewer entries, because
    /// the operation can then never start.
    #[inline(always)]
    pub(super) fn begin_entries<'a, P, T>(
        &mut self,
        resource: Resource,
        kind: Kind,
        entries: u32,
        value: P,
        fill: impl FnOnce(P, &mut Held),
        output: fn(i32, &mut Held) -> Option<T>,
    ) -> Result<Operation<'a, T>, Refused<P>> {
        self.begin_tagged(self.tag(Some(resource), kind), entries, value, fill, output)
    }

    /// [`Driver::begin_entries`] for the operation of `tag`, which names its resource and its kind.
    /// On Linux, the tag of a zero-copy send also names its release slot.
    ///
    /// The usual start is inline at each call, where the kind is a constant, so the tests of the
    /// kind cost nothing. It is the start of an operation of one entry: its direction runs no
    /// operation, keeps nothing, and has no failed send, and the table and the queue have room. The
    /// operation then submits now, with one look at its resource, and its record and its entry are
    /// written in one step. Otherwise it changes nothing, and the general start gives each refusal.
    /// Each of the two makes the operation, so its caller moves nothing.
    #[inline(always)]
    pub(super) fn begin_tagged<'a, P, T>(
        &mut self,
        tag: Tag,
        entries: u32,
        value: P,
        fill: impl FnOnce(P, &mut Held),
        output: fn(i32, &mut Held) -> Option<T>,
    ) -> Result<Operation<'a, T>, Refused<P>> {
        'usual: {
            let (Some(resource), kind) = (tag.resource, tag.kind) else {
                break 'usual;
            };
            // An accept waits for the ticket of its connection, and a multishot receive pushes no entry of its
            // own. macOS has no segmentation offload, so a send with a segment size ends at its start. The
            // receives that wait for a buffer come first.
            if entries != 1
                || kind.batch()
                || kind == Kind::Accept
                || self.multishot(kind)
                || (cfg!(target_vendor = "apple") && kind == Kind::SendTo)
                || (kind.needs_pool() && !self.starved.is_empty())
            {
                break 'usual;
            }
            let Self {
                resources,
                table,
                queue,
                shared,
                spare,
                selected,
                ..
            } = self;
            #[cfg(target_os = "windows")]
            let ring = resources.registrar.ring;
            let polls = resources.waits_for_pipes();
            let Some(owned) = resources.get(resource) else {
                break 'usual;
            };
            let (Some(fd), path, place) = (owned.number(), owned.path(kind, polls), owned.place(resource)) else {
                break 'usual;
            };
            // Both socket types implement AsMut<ReadHalf>. Never read stream bytes as a UDP header.
            if kind.reads_socket()
                && (kind.needs_pool() && selected.is_none() || kind.reads_datagram() != (owned.medium == Medium::Udp))
            {
                break 'usual;
            }
            // The entry waits on the readiness of the resource, or names the facts of its packet.
            #[cfg(unix)]
            let token = super::poller::Token {
                index: resource.index(),
                generation: resource.generation(),
            };
            #[cfg(target_os = "windows")]
            let token = super::iocp::Token {
                skips: owned.skips,
                rio: owned.rio,
                file: owned.file.is_some(),
                ring: ring && owned.medium == Medium::File,
                away: false,
            };
            let directions = &mut owned.directions;
            let clear = directions.kept.is_none()
                && directions.sent == Sent::Ok
                && !(kind.writes() && directions.record_holds())
                && !(kind.reads_socket() && directions.receives_here());
            // The state of the operations of the resource can hold this one from now on.
            directions.operated = true;
            let Some(direction) = directions.direction(kind).filter(|direction| {
                clear && direction.current.is_none() && direction.first.is_none() && queue.room() > 0
            }) else {
                break 'usual;
            };
            let tag = tag.grouped(owned.medium, &self.report);
            let Some(id) = super::begin(table, shared, tag, tag.shape()) else {
                break 'usual;
            };
            direction.current = Some(id);
            let slot_len = selected.as_ref().map_or(0, |selected| selected.len as usize);
            hook!(emit(crate::hook::Event::Submit {
                operation: super::OperationId {
                    driver: shared.driver,
                    op: id
                }
            }));
            let mut started = shared.entries[id.index()].start(id);
            let held = started.fill();
            fill(value, held);
            let sqe = entry(held, &tag, fd, path, slot_len).with_user_data(id.user_data());
            let sqe = place.map_or(sqe, |place| sqe.fixed_file(fd, place));
            // SAFETY: the entry names the loan, the lease, the regions, the message, or the peer
            // address in the resources of `id`, which the home keeps in their slot until its terminal
            // event, and the descriptor of `resource`, which stays open until its close, after each of
            // its operations ends. The queue has room.
            #[expect(unsafe_code, reason = "the kernel uses the memory of the resources of the operation")]
            let pushed = unsafe { queue.push(sqe, || Some(token)) }.is_ok();
            assert!(pushed, "the queue has room for the entry");
            let completion = Completion::new(share(spare, shared), id, !kind.writes());
            return Ok(Operation::new(completion, output));
        }
        self.begin_general(tag, entries, value, fill, output)
    }

    /// The start of an operation that is not usual ([`Driver::begin_tagged`]): it gives each refusal,
    /// takes a result that its direction holds, or waits for its direction.
    #[inline(never)]
    fn begin_general<'a, P, T>(
        &mut self,
        tag: Tag,
        entries: u32,
        value: P,
        fill: impl FnOnce(P, &mut Held),
        output: fn(i32, &mut Held) -> Option<T>,
    ) -> Result<Operation<'a, T>, Refused<P>> {
        let (Some(resource), kind) = (tag.resource, tag.kind) else {
            return Refused::err(Reason::Resource, value);
        };
        // Only the owner can refuse a missing pool or an oversized batch.
        let oversized = entries > self.queue.entries();
        if kind.reads_socket() || oversized {
            let Some(owned) = self.resources.get(resource) else {
                return Refused::err(Reason::Resource, value);
            };
            if kind.needs_pool() && self.selected.is_none() {
                return Refused::err(Reason::Buffers, value);
            }
            if oversized {
                return Refused::err(Reason::Queue, value);
            }
            // Both socket types implement AsMut<ReadHalf>. Never read stream bytes as a UDP header.
            if kind.reads_datagram() != (owned.medium == Medium::Udp) {
                return Refused::err(Reason::Unsupported, value);
            }
        }
        // While the send queue holds bytes, it owns the write direction, so the bytes of the
        // stream keep the order of the calls. The fast path above sees the same state.
        if kind.writes()
            && self
                .resources
                .get(resource)
                .is_some_and(|owned| owned.directions.sent == Sent::Queued)
        {
            return Refused::err(Reason::Busy, value);
        }
        let Some((current, first)) = self
            .direction(resource, kind)
            .map(|direction| (direction.current, direction.first))
        else {
            return Refused::err(Reason::Resource, value);
        };
        if let Some(current) = current {
            self.forgo(current);
        }
        let mut next = first;
        while let Some(id) = next {
            // The link comes first: a receive or an accept leaves the queue in `forgo`.
            next = self.next(id);
            self.forgo(id);
        }
        let (table, resources) = (&self.table, &mut self.resources);
        let Some(owned) = resources.get(resource) else {
            return Refused::err(Reason::Resource, value);
        };
        owned.directions.operated = true;
        // A send of the record whose future was forgotten ends its interest, as `forgo` does.
        #[cfg(local_io)]
        if kind.writes() {
            owned.directions.forgo_send();
        }
        let has_result = owned.directions.has_result(kind);
        // An operation of the write direction waits for the send of the record that runs.
        let record = kind.writes() && owned.directions.record_sends();
        let Some(direction) = owned.directions.direction(kind) else {
            return Refused::err(Reason::Resource, value);
        };
        direction.current = direction.current.filter(|&id| table.runs(id));
        let now = direction.current.is_none() && direction.first.is_none() && !record;
        let tag = tag.grouped(owned.medium, &self.report);
        // An operation that waits, or that has its result here, pushes no entry now.
        let pushed = if now && !has_result { entries } else { 0 };
        let id = self.open(tag, pushed, value, fill)?;
        if now {
            if let Some(direction) = self.direction(resource, kind) {
                direction.current = Some(id);
            }
            // `open` made room for its entries, or the operation has its result here. A start that
            // finds no room waits first, and the next turn starts it.
            if !self.start(id, resource, kind) {
                self.wait_first(resource, kind, id);
            }
        } else {
            self.enqueue(resource, kind, id);
        }
        Ok(Operation::new(self.completion(id, !kind.writes()), output))
    }

    /// The direction of `kind` of `resource`.
    fn direction(&mut self, resource: Resource, kind: Kind) -> Option<&mut Direction> {
        self.resources.get(resource)?.directions.direction(kind)
    }

    /// The operation that waits after `id` in its direction.
    fn next(&self, id: OpId) -> Option<OpId> {
        let mut next = None;
        if let Some(slot) = self.shared.entries.get(id.index()) {
            slot.update(id, |held| next = held.as_ref().and_then(|held| held.next));
        }
        next
    }

    /// Links `next` after the waiting operation `id`.
    fn link(&self, id: OpId, next: Option<OpId>) {
        if let Some(slot) = self.shared.entries.get(id.index()) {
            slot.update(id, |held| {
                if let Some(held) = held {
                    held.next = next;
                }
            });
        }
    }

    /// Puts `id` at the end of the operations that wait in its direction.
    fn enqueue(&mut self, resource: Resource, kind: Kind, id: OpId) {
        let Some(last) = self.direction(resource, kind).map(|direction| direction.last) else {
            return;
        };
        match last {
            Some(last) => self.link(last, Some(id)),
            None => {
                if let Some(direction) = self.direction(resource, kind) {
                    direction.first = Some(id);
                }
            }
        }
        if let Some(direction) = self.direction(resource, kind) {
            direction.last = Some(id);
        }
    }

    /// Takes the first operation that waits in the direction of `kind`.
    pub(super) fn dequeue(&mut self, resource: Resource, kind: Kind) -> Option<OpId> {
        let id = self.direction(resource, kind)?.first?;
        let next = self.next(id);
        let direction = self.direction(resource, kind)?;
        direction.first = next;
        if next.is_none() {
            direction.last = None;
        }
        Some(id)
    }

    /// Takes `id` out of the operations that wait in its direction, if it waits there. It never
    /// waits again. Gives whether it waited.
    pub(super) fn unqueue(&mut self, tag: Tag, id: OpId) -> bool {
        let Some(resource) = tag.resource else {
            return false;
        };
        let Some(first) = self.direction(resource, tag.kind).map(|direction| direction.first) else {
            return false;
        };
        let (mut before, mut at) = (None, first);
        while let Some(op) = at {
            let next = self.next(op);
            if op == id {
                match before {
                    Some(before) => self.link(before, next),
                    None => {
                        if let Some(direction) = self.direction(resource, tag.kind) {
                            direction.first = next;
                        }
                    }
                }
                if let Some(direction) = self.direction(resource, tag.kind)
                    && direction.last == Some(id)
                {
                    direction.last = before;
                }
                return true;
            }
            (before, at) = (Some(op), next);
        }
        false
    }

    /// The consumer of `id`, an operation of this driver when `shared` is its own, took the result
    /// on the thread of the home: the slot frees, and the direction forgets the operation. Gives
    /// `shared` back, and changes nothing, for an operation of another driver.
    #[cfg(local_io)]
    pub(super) fn end_taken(&mut self, shared: Arc<super::Shared>, id: OpId) -> Result<(), Arc<super::Shared>> {
        if !Arc::ptr_eq(&shared, &self.shared) {
            return Err(shared);
        }
        self.free_taken(id);
        self.spare = Some(shared);
        Ok(())
    }

    /// Frees the slot of the operation `id`, whose consumer took the result and the resources, and
    /// its direction forgets the operation.
    #[cfg(local_io)]
    pub(super) fn free_taken(&mut self, id: OpId) {
        let Some(&Tag { resource, kind, .. }) = self.table.resources(id) else {
            return;
        };
        // A file has no direction, and the end of its operation told its close ([`file::ended`]).
        if self.table.claim(id).is_some()
            && !matches!(kind, Kind::File(_))
            && let Some(resource) = resource
            && let Some(owned) = self.resources.get(resource)
        {
            owned.directions.taken(kind, id);
            if owned.directions.needs_home() {
                self.pending.push(resource);
            }
        }
    }

    /// End interest and apply the drop's cancellation at the home. Return false for another driver.
    #[cfg(local_io)]
    pub(super) fn forgo_now(&mut self, shared: &Arc<super::Shared>, id: OpId, cancel: Option<Cause>) -> bool {
        if !Arc::ptr_eq(shared, &self.shared) {
            return false;
        }
        self.consumers.clear(id);
        if let Some(ended) = self.table.end_interest(id) {
            self.claimed(id, ended);
        } else if let Some(cause) = cancel {
            self.cancel(id, cause);
        }
        true
    }

    /// The poll of the home operation `id`, whose driver has the state `shared`, on the thread of the
    /// home: gives its result and its resources, and the consumer then frees the slot with
    /// [`free_taken`](Self::free_taken). While the operation runs, the driver keeps the waiter of
    /// `polled`. Gives [`Gone`](crate::completion::Gone) for an operation of another driver.
    #[cfg(local_io)]
    #[inline(always)]
    pub(super) fn poll_home<'s>(
        &mut self,
        shared: &'s Arc<super::Shared>,
        id: OpId,
        polled: crate::task::Polled<'_, '_>,
    ) -> core::task::Poll<Result<crate::completion::Taken<'s, Held>, crate::completion::Gone>> {
        let slot = shared
            .entries
            .get(id.index())
            .filter(|_| Arc::ptr_eq(shared, &self.shared));
        let Some(slot) = slot else {
            return core::task::Poll::Ready(Err(crate::completion::Gone));
        };
        let taken = slot.take_home(id);
        if taken.is_pending() {
            self.consumers.wait(id, polled.task(), polled.waker());
        }
        taken
    }

    /// Whether a local receive of `reader` into a selected buffer is no operation
    /// ([`Driver::poll_record`]): the driver keeps one multishot receive for each stream, or its
    /// receives are direct, `reader` is a stream socket, and its read direction runs, keeps waiting,
    /// and keeps the result of no operation. Else the receive is an operation of
    /// [`Driver::recv_selected`].
    ///
    /// # Errors
    ///
    /// As for [`Driver::recv_selected`].
    #[cfg(local_io)]
    #[inline(always)]
    pub(crate) fn by_record(&mut self, reader: &ReadHalf) -> Result<bool, Refused<()>> {
        let record = self.report.receives() == Shot::Multi || self.is_direct();
        let (provided, table) = (self.selected.is_some(), &self.table);
        let reason = match self.resources.get(reader.resource) {
            None => Reason::Resource,
            Some(_) if !provided => Reason::Buffers,
            Some(owned) => return Ok(record && owned.medium.is_stream() && owned.directions.reads_free(table)),
        };
        Refused::err(reason, ())
    }

    /// The poll of a local receive of `resource` with no operation ([`Driver::by_record`]). It takes
    /// the first shelved buffer, the end of the stream or the error of the multishot receive, or
    /// `ECANCELED` when it is `cancelled`. On a poller, the receive is direct
    /// ([`Driver::poll_direct`]). Else the receive waits: the record of the stream keeps the waiter,
    /// the polling task that `task` gives or `waker`, which the next completion wakes, and the
    /// multishot receive arms when it does not run. Gives `None` for a resource that this driver does
    /// not own. It is inline in the poll of its one future, which then makes no call to take a buffer.
    #[cfg(local_io)]
    #[inline(always)]
    pub(crate) fn poll_record(
        &mut self,
        resource: Resource,
        cancelled: bool,
        task: impl FnOnce() -> Option<super::home::LocalTask>,
        waker: &core::task::Waker,
    ) -> Option<core::task::Poll<io::Result<Backing>>> {
        use core::task::Poll;
        let direct = self.is_direct();
        let (owned, shelf) = self.resources.with_shelf(resource)?;
        let directions = &mut owned.directions;
        let output = if let Some((buffer, start)) = shelf.take(&mut directions.shelved) {
            let (buffer, moved) = from_start(buffer, start);
            self.copied = self.copied.saturating_add(moved as u64);
            Some(Ok(buffer))
        } else if let Some(result) = directions.ended.take() {
            // An empty `Vec` allocates nothing.
            Some(count(result).map(|_| Backing::from(Vec::new())))
        } else if cancelled {
            Some(Err(io::Error::from_raw_os_error(ECANCELED)))
        } else {
            None
        };
        if let Some(output) = output {
            directions.reading = false;
            directions.reader = super::home::Waiter::None;
            return Some(Poll::Ready(output));
        }
        if direct {
            return self.poll_direct(resource, &mut None, &super::SELECTED, task, waker);
        }
        directions.reading = true;
        directions.reader.set(task(), waker);
        if directions.armed == Armed::No {
            let (fd, place) = (owned.number(), owned.place(resource));
            // With a full queue, the next poll arms it, after the turn submits.
            if !fd.is_some_and(|fd| self.arm(resource, fd, place, Kind::Selected)) {
                waker.wake_by_ref();
            }
        }
        Some(Poll::Pending)
    }

    /// The local receive of `resource` that waits for the buffers of its multishot receive ends its
    /// wait, because it dropped or a cancel ended it. Gives its waiter, which the caller wakes for
    /// a cancel. A direction that keeps its most buffers then ends its multishot receive.
    #[cfg(local_io)]
    pub(crate) fn end_reading(&mut self, resource: Resource) -> super::home::Waiter {
        let Some(owned) = self.resources.get(resource) else {
            return super::home::Waiter::None;
        };
        let directions = &mut owned.directions;
        directions.reading = false;
        let (waiter, full) = (
            directions.take_reader(),
            directions.shelved.len >= super::KEPT_BUFFERS && !directions.awaiting,
        );
        // A failed cancel asks again at the next buffer, which keeps the direction full.
        if full {
            drop(self.cancel_armed(resource));
        }
        self.unstarve(super::Starved::Multishot(resource));
        waiter
    }

    /// Starts the send of `lease` of a local stream, of `kind` ([`Kind::Send`] or
    /// [`Kind::SendAll`]), with no operation, when `writer` is a stream socket whose write direction runs, keeps
    /// waiting, and owes no operation and no report, and whose record holds no send that runs. A send of the
    /// record whose future was forgotten ends its interest first.
    ///
    /// On io_uring, the record of the stream holds the send ([`Driver::poll_send`]). A backend with no ring calls
    /// the socket here. It gives `lease` back when each byte went, and else the record holds the result.
    ///
    /// # Errors
    ///
    /// The lease, and the count of its bytes that went, when the send needs an operation of [`Driver::send`] or
    /// [`Driver::send_rest`].
    #[cfg(local_io)]
    pub(crate) fn send_record(
        &mut self,
        writer: &WriteHalf,
        lease: Lease,
        kind: Kind,
    ) -> Result<Option<Lease>, (Lease, usize)> {
        let resource = writer.resource;
        // After a part of the bytes, the operation of the rest must find room.
        #[cfg(unix)]
        let calls = self.is_direct() && (kind == Kind::Send || self.can_open().is_ok());
        let table = &self.table;
        let Some(owned) = self.resources.get(resource) else {
            return Err((lease, 0));
        };
        let directions = &mut owned.directions;
        // Only a forgotten future can have interest here: the borrow of the half ended.
        directions.forgo_send();
        if !directions.writes_free(table) {
            return Err((lease, 0));
        }
        #[cfg(unix)]
        if calls
            && owned.medium.is_stream()
            && !owned.directions.record_holds()
            && let Some(fd) = owned.number()
        {
            let len = i32::try_from(lease.initialized()).unwrap_or(i32::MAX);
            let send = Sqe::send(fd, lease.as_ptr(), len.cast_unsigned());
            let Some(called) = super::poller::send_now(&owned.path(kind, false).send(send)) else {
                return Err((lease, 0));
            };
            let went = called.unwrap_or(0).cast_unsigned() as usize;
            #[cfg(linux_kernel)]
            owned.moved(super::Half::Write, went);
            return match called {
                Ok(_) if went == lease.initialized() => Ok(Some(lease)),
                Ok(_) if kind == Kind::SendAll => Err((lease, went)),
                called => {
                    let result = Terminal::of(called.unwrap_or_else(|errno| -errno));
                    owned.directions.sending = Sending {
                        lease: Some(lease),
                        result,
                        taker: Taker::Future,
                        ..Sending::default()
                    };
                    Ok(None)
                }
            };
        }
        record_send(&mut self.queue, owned, resource, lease, kind, Taker::Future).map_err(|lease| (lease, 0))?;
        self.resources.in_flight += 1;
        Ok(None)
    }

    /// Sends the bytes of `slices` in order from the memory of the caller, as many as the stream of
    /// `writer` takes with no wait. Gives `None`, and sends nothing, when the bytes need an
    /// operation: the socket is full, the write direction is not free, or the delivery is
    /// controlled.
    #[cfg(all(unix, adapter_io))]
    pub(crate) fn send_now(&mut self, writer: &WriteHalf, slices: &[io::IoSlice<'_>]) -> Option<io::Result<usize>> {
        let owned = self.resources.get(writer.resource)?;
        let directions = &owned.directions;
        if self.control.is_some()
            || !owned.medium.is_stream()
            || directions.record_holds()
            || !directions.writes_free(&self.table)
        {
            return None;
        }
        let sent = send_slices(owned.number()?, owned.path(Kind::Vectored, false), slices)?;
        #[cfg(linux_kernel)]
        owned.moved(super::Half::Write, sent.unwrap_or(0));
        Some(sent.map_err(io::Error::from_raw_os_error))
    }

    /// The poll of the send of the record of `resource` ([`Driver::send_record`]): it takes the
    /// count of sent bytes and the lease after the terminal event, and else the record keeps the
    /// waiter, `task` or `waker`. Gives `None` when this driver owns no such send.
    #[cfg(local_io)]
    pub(crate) fn poll_send(
        &mut self,
        resource: Resource,
        task: Option<super::home::LocalTask>,
        waker: &core::task::Waker,
    ) -> Option<core::task::Poll<(io::Result<usize>, Lease)>> {
        self.resources.get(resource)?.directions.take_send(task, waker)
    }

    /// The future of the send of the record of `resource` dropped: its interest ends, and the send
    /// runs on. The abandoned rule applies at its terminal event.
    #[cfg(local_io)]
    pub(crate) fn end_send(&mut self, resource: Resource) {
        if let Some(owned) = self.resources.get(resource) {
            owned.directions.forgo_send();
        }
    }

    /// Asks the kernel to cancel the send of the record of `resource`, once. The future keeps its
    /// interest, and its result gives the exact progress.
    ///
    /// # Errors
    ///
    /// The error of the submission when the queue stays full: the send runs on.
    #[cfg(local_io)]
    pub(crate) fn cancel_record_send(&mut self, resource: Resource) -> io::Result<()> {
        if self
            .resources
            .get(resource)
            .is_none_or(|owned| !owned.directions.sending.runs() || owned.directions.sending.cancelled)
        {
            return Ok(());
        }
        let cancel = Sqe::cancel(resource.record(super::Half::Write), super::RECORD_CANCEL);
        // SAFETY: a cancel names no memory.
        #[expect(unsafe_code, reason = "a cancel names no memory")]
        unsafe { super::push_now(&mut self.queue, &cancel) }?;
        if let Some(owned) = self.resources.get(resource) {
            owned.directions.sending.cancelled = true;
        }
        Ok(())
    }

    /// The operation `id` has no future any more: the caller started the next operation in its
    /// direction. Its interest ends, as at a drop of its future.
    fn forgo(&mut self, id: OpId) {
        match self.table.end_interest(id) {
            Some(ended) => self.claimed(id, ended),
            // A receive and an accept that run or wait ask to cancel, as at a drop.
            None => {
                if let Some(&tag) = self.table.resources(id)
                    && !tag.kind.writes()
                {
                    self.cancel(id, Cause::Consumer);
                }
            }
        }
    }

    /// Starts the operation `id`: it takes the result that its direction holds, or the home
    /// submits it. Gives `false`, and changes nothing, when it needs a submission and the queue has
    /// no room.
    pub(super) fn start(&mut self, id: OpId, resource: Resource, kind: Kind) -> bool {
        let polls = self.resources.waits_for_pipes();
        let Some((owned, shelf)) = self.resources.with_shelf(resource) else {
            return true;
        };
        let Some(fd) = owned.number() else {
            return true;
        };
        let (path, place) = (owned.path(kind, polls), owned.place(resource));
        let pipe = owned.medium == Medium::Pipe;
        let Some(slot) = self.shared.entries.get(id.index()) else {
            return true;
        };
        if kind == Kind::Accept {
            self.start_accept(id, resource, (fd, path, place));
            return true;
        }
        let directions = &mut owned.directions;
        let receive = kind.reads_socket();
        // Only a receive with no entry in the kernel waits: the next attend starts it again.
        directions.awaiting &= !receive;
        // A batch with no capacity has its result here too.
        let here = receive && (kind == Kind::RecvBatch || !directions.shelved.is_empty() || directions.ended.is_some());
        // The kept state is last in the directions and is large, so the start reads only its
        // discriminant.
        let result = if directions.kept.is_none() && directions.sent == Sent::Ok && !here {
            // Nothing kept and no failed send: the operation needs its submission.
            None
        } else {
            let (table, copied) = (&self.table, &mut self.copied);
            let mut result = None;
            slot.update(id, |held| {
                if let Some(held) = held {
                    result = directions.resume(held, kind, || table.interest(id), copied, shelf);
                }
            });
            result
        };
        if let Some(result) = result {
            self.complete_now(id, result);
            return true;
        }
        // A receive waits for the multishot receive of its direction. A receive into the caller's
        // buffer ends it, so the next bytes go to that buffer with no copy once the shelved ones
        // are copied.
        if receive
            && let Some(owned) = self.resources.get(resource)
            && owned.directions.armed != Armed::No
        {
            owned.directions.awaiting = true;
            // After a failed cancel, the receive copies the next buffer.
            if !kind.needs_pool() {
                drop(self.cancel_armed(resource));
            }
            return true;
        }
        if !pipe && self.multishot(kind) && self.arm(resource, fd, place, kind) {
            if let Some(owned) = self.resources.get(resource) {
                owned.directions.awaiting = true;
            }
            return true;
        }
        self.submit_entry(id, kind, fd, path, place)
    }

    /// Starts the accept `id` of the listener `resource`: a connection that an earlier accept left comes
    /// first. While its connection can have no slot or no ticket, the accept waits with no entry in the
    /// kernel ([`Driver::follow`]), and the connections wait in the backlog of the system.
    fn start_accept(&mut self, id: OpId, resource: Resource, (fd, path, place): (i32, Path, Option<u32>)) {
        let resources = &mut self.resources;
        if resources.free <= resources.reserved {
            resources.short = true;
        } else if let Some(arrival) = resources
            .get(resource)
            .and_then(|owned| owned.directions.take_connection())
        {
            if let Some(slot) = self.shared.entries.get(id.index()) {
                slot.update(id, |held| {
                    if let Some(held) = held {
                        held.payload = Payload::Socket(arrival);
                        resources.accept(resource, held);
                    }
                });
            }
            self.complete_now(id, 0);
            return;
        } else if self.submit_accept(id, fd, path, place) {
            self.resources.reserved += 1;
            return;
        }
        self.following.push(id);
    }

    /// Submits the accept `id` when its connection has a ticket, which the accept then holds. Gives `false`,
    /// and changes nothing, while it has to wait.
    pub(super) fn submit_accept(&mut self, id: OpId, fd: i32, path: Path, place: Option<u32>) -> bool {
        if !self.room(1) {
            return false;
        }
        let Poll::Ready(ticket) = self.resources.poll_ticket(&self.waker) else {
            return false;
        };
        self.hold(id, |held| {
            if let Payload::Socket(arrival) = &mut held.payload {
                arrival.ticket = ticket;
            }
        });
        self.submit_entry(id, Kind::Accept, fd, path, place)
    }

    /// Submits the operation `id` of `kind` on the descriptor `fd` by `path`, at `place` in the
    /// file table of the ring: its entry, or an entry for each datagram of a batch. A send with a
    /// segment size ends with no call on macOS, which has no segmentation offload. Gives `false`,
    /// and changes nothing, when the queue has no room. Each start of an operation of a resource
    /// calls it, so it is always inline: its second caller, the plain path of a movable resource,
    /// keeps the code of that start as it was.
    #[inline(always)]
    pub(super) fn submit_entry(&mut self, id: OpId, kind: Kind, fd: i32, path: Path, place: Option<u32>) -> bool {
        #[cfg(target_vendor = "apple")]
        if kind == Kind::SendTo {
            let mut segmented = false;
            self.hold(id, |held| {
                segmented =
                    matches!(&held.payload, Payload::SendTo { datagram, .. } if datagram.segment_size.is_some());
            });
            if segmented {
                self.complete_now(id, udp::UNSEGMENTED);
                return true;
            }
        }
        // The receives that wait for a buffer come first.
        if kind.needs_pool() && !self.starved.is_empty() {
            self.resources.starve(&mut self.starved, super::Starved::Receive(id));
            return true;
        }
        if kind.batch() {
            return self.start_batch(id, fd, place);
        }
        if !self.room(1) {
            return false;
        }
        // The tag has the buffer group, and the release slot of a zero-copy send.
        let tag = self
            .table
            .resources(id)
            .map_or_else(|| Tag::new(None, kind), |tag| Tag { kind, ..*tag });
        let slot_len = self.selected.as_ref().map_or(0, |selected| selected.len as usize);
        // SAFETY: the entry names the loan, the lease, the regions, the message, or the peer
        // address in the resources of `id`, which the home keeps until its terminal event, and the
        // descriptor of its resource, which stays open until its close, after each of its
        // operations ends, or the descriptor that those resources hold. The queue has room.
        #[expect(unsafe_code, reason = "the kernel uses the memory of the resources of the operation")]
        unsafe {
            self.push(id, |held| {
                let sqe = entry(held, &tag, fd, path, slot_len);
                place.map_or(sqe, |place| sqe.fixed_file(fd, place))
            });
        }
        true
    }

    /// Only a selected receive can arm a multishot receive.
    fn multishot(&self, kind: Kind) -> bool {
        match kind {
            Kind::Selected => self.report.receives() == Shot::Multi,
            Kind::RecvSelectedFrom | Kind::RecvBatch => self.report.datagram_receives() == Shot::Multi,
            _ => false,
        }
    }

    /// The ring has a buffer for the receive of `resource`, which waited for one: arms its multishot receive again. A
    /// direct receive takes the buffer in its next poll. Gives `false`, and changes nothing, when the queue has no room.
    pub(super) fn rearm(&mut self, resource: Resource) -> bool {
        #[cfg(local_io)]
        let direct = self.is_direct();
        let Some(owned) = self.resources.get(resource) else {
            return true;
        };
        #[cfg(local_io)]
        if direct {
            owned.directions.take_reader().wake();
            return true;
        }
        let kind = match owned.medium {
            Medium::Udp => Kind::RecvSelectedFrom,
            _ => Kind::Selected,
        };
        let (fd, place) = (owned.number(), owned.place(resource));
        fd.is_none_or(|fd| self.arm(resource, fd, place, kind))
    }

    /// Arms the multishot receive of `resource`, or puts it behind the receives that wait for a buffer. No operation
    /// holds it: each completion names the resource slot, and the direction keeps each buffer, until the terminal
    /// completion. Gives `false`, and changes nothing, when the driver has no provided buffers or the queue has no
    /// room.
    fn arm(&mut self, resource: Resource, fd: i32, place: Option<u32>, kind: Kind) -> bool {
        if !self.starved.is_empty() {
            let wait = super::Starved::Multishot(resource);
            // An unrelated wake can poll the same receive before the ring has a buffer.
            if !self.starved.contains(&wait) {
                self.resources.starve(&mut self.starved, wait);
            }
            return true;
        }
        let Some(group) = self.selected.as_ref().map(|selected| selected.ring.group()) else {
            return false;
        };
        if !self.room(1) {
            return false;
        }
        let sqe = match kind {
            #[cfg(linux_kernel)]
            Kind::RecvSelectedFrom | Kind::RecvBatch => udp::multishot::submission(fd, group),
            _ => Sqe::recv_multishot(fd, group),
        }
        .with_user_data(resource.record(super::Half::Read));
        let sqe = place.map_or(sqe, |place| sqe.fixed_file(fd, place));
        // SAFETY: only UDP names memory, a static input header. The descriptor stays open
        // until the terminal completion of the receive. The queue has room.
        #[expect(unsafe_code, reason = "the kernel uses the descriptor of the resource")]
        let pushed = unsafe { self.queue.push(sqe, || None) }.is_ok();
        assert!(pushed, "the queue has room for the entry");
        if let Some(owned) = self.resources.get(resource) {
            owned.directions.armed = Armed::Runs;
        }
        self.resources.in_flight += 1;
        true
    }

    /// Asks the kernel to cancel the multishot receive of `resource`, once.
    ///
    /// # Errors
    ///
    /// The error of the submission when the queue stays full: the receive runs on.
    pub(super) fn cancel_armed(&mut self, resource: Resource) -> io::Result<()> {
        if self
            .resources
            .get(resource)
            .is_none_or(|owned| owned.directions.armed != Armed::Runs)
        {
            return Ok(());
        }
        let cancel = Sqe::cancel(resource.record(super::Half::Read), super::RECORD_CANCEL);
        // SAFETY: a cancel names no memory.
        #[expect(unsafe_code, reason = "a cancel names no memory")]
        unsafe { super::push_now(&mut self.queue, &cancel) }?;
        if let Some(owned) = self.resources.get(resource) {
            owned.directions.armed = Armed::Ending;
        }
        Ok(())
    }

    /// Asks again to cancel the multishot receive and the send of the record of each stream that
    /// closes, after a cancel found the queue full ([`Driver::start_close`]).
    pub(super) fn recancel(&mut self) {
        for index in 0..self.resources.slots.len() {
            let Some((resource, owned)) = self.resources.at(index) else {
                continue;
            };
            if owned.directions.closing.is_some() {
                #[cfg(local_io)]
                let sends = self.cancel_record_send(resource).is_ok();
                #[cfg(not(local_io))]
                let sends = true;
                if self.cancel_armed(resource).is_err() || !sends {
                    self.resources.recancel = true;
                    return;
                }
            }
        }
    }

    /// Ends the receive of `resource` that waits for the multishot receive of its stream, with no
    /// submission, as at a teardown.
    pub(super) fn end_awaiting(&mut self, resource: Resource) {
        let current = self
            .direction(resource, Kind::Recv)
            .and_then(|direction| direction.current);
        if let Some(id) = current
            && let Some(&tag) = self.table.resources(id)
            && self.unawait(tag, id)
        {
            self.complete_now(id, -ECANCELED);
        }
    }

    /// Ends `id` when it is the receive that waits for the multishot receive of its direction,
    /// with no submission: gives whether it waited.
    pub(super) fn unawait(&mut self, tag: Tag, id: OpId) -> bool {
        let Some(resource) = tag.resource else { return false };
        let Some(owned) = self.resources.get(resource) else {
            return false;
        };
        let directions = &mut owned.directions;
        let waits = directions.awaiting && directions.read.current == Some(id);
        if waits {
            directions.awaiting = false;
            self.unstarve(super::Starved::Multishot(resource));
        }
        waits
    }

    /// Submits the batch `id` on the socket `fd`: one entry for each datagram, each linked to the
    /// next, in one kernel entry. A batch receive waits only in its first entry. Gives `false`, and
    /// changes nothing, when the queue has no room for each entry.
    fn start_batch(&mut self, id: OpId, fd: i32, place: Option<u32>) -> bool {
        let mut entries = Ok(0);
        self.hold(id, |held| {
            if let Payload::Batch { batch, progress } = &mut held.payload {
                entries = match batch {
                    Batch::Send(datagrams) => datagrams.sendable(),
                    Batch::Receive(arrivals) => Ok(arrivals.capacity()),
                };
                // A batch receive that waited for a free buffer starts at its first entry again.
                *progress = udp::Progress {
                    remaining: entries.unwrap_or(0),
                    ..udp::Progress::default()
                };
            }
        });
        let entries = match entries {
            Ok(0) => {
                self.complete_now(id, 0);
                return true;
            }
            Ok(entries) => entries,
            Err(result) => {
                self.complete_now(id, result);
                return true;
            }
        };
        if !self.room(u32::try_from(entries).unwrap_or(u32::MAX)) {
            return false;
        }
        let group = self.selected.as_ref().map_or(0, |selected| selected.ring.group());
        let slot_len = self.selected.as_ref().map_or(0, |selected| selected.len as usize);
        for index in 0..entries {
            let last = index + 1 == entries;
            let entry = move |held: &mut Held| {
                let sqe = match held.payload.batch() {
                    Some(Batch::Send(datagrams)) => datagrams
                        .message(index)
                        .map_or_else(Sqe::nop, |message| Sqe::send_message(fd, message)),
                    Some(Batch::Receive(arrivals)) => {
                        // The first receive waits for a datagram; the next ones take only the
                        // datagrams that wait.
                        // On Windows, the port takes the receives after the first of a chain with
                        // no wait.
                        #[cfg(unix)]
                        let flags = if index == 0 { 0 } else { rssocket::sys::MSG_DONTWAIT };
                        #[cfg(target_os = "windows")]
                        let flags = 0;
                        arrivals.message(index, slot_len).map_or_else(Sqe::nop, |message| {
                            Sqe::recv_message_selected(fd, message, flags, group)
                        })
                    }
                    None => Sqe::nop(),
                };
                let sqe = place.map_or(sqe, |place| sqe.fixed_file(fd, place));
                if last { sqe } else { sqe.linked() }
            };
            // SAFETY: each entry names a message of the batch in the resources of `id`, in the heap
            // array of the batch, which the home keeps until the last completion, and the socket,
            // which stays open until its close. The queue has room for each entry, so the links
            // join only these entries.
            #[expect(unsafe_code, reason = "the kernel uses the messages of the batch")]
            unsafe {
                self.push(id, entry);
            }
        }
        true
    }

    /// Pushes again the rest of the send of each byte of the write direction of `resource` that
    /// sent only part of its bytes ([`Directions::send_again`]): the send of the record, or the
    /// operation that runs. An operation that a cancel reached meanwhile ends now, with the bytes
    /// that went. Gives `false`, and keeps the resource pending, when the queue has no room.
    fn resend(&mut self, resource: Resource) -> bool {
        let polls = self.resources.waits_for_pipes();
        let Some(owned) = self.resources.get(resource) else {
            return true;
        };
        if !core::mem::take(&mut owned.directions.again) {
            return true;
        }
        let (Some(fd), path, place) = (owned.number(), owned.path(Kind::SendAll, polls), owned.place(resource)) else {
            return true;
        };
        #[cfg(local_io)]
        let record = owned.directions.record_sends();
        #[cfg(not(local_io))]
        let record = false;
        // A cancel that came between two sends of the kernel ends the send now, with the bytes
        // that went.
        #[cfg(local_io)]
        if record && owned.directions.sending.cancelled {
            let (needs, waiter) = owned.directions.record_sent(-ECANCELED);
            if let Some(waiter) = waiter {
                waiter.wake();
                self.resources.in_flight -= 1;
            }
            if needs {
                self.pending.push(resource);
            }
            return true;
        }
        let current = owned.directions.write.current;
        if !record && let Some(id) = current {
            let mut cancelled = false;
            self.hold(id, |held| cancelled = held.cancelled);
            if cancelled {
                self.complete_now(id, 0);
                return true;
            }
        }
        if !self.room(1) {
            if let Some(owned) = self.resources.get(resource) {
                owned.directions.again = true;
                if !owned.directions.pending {
                    owned.directions.pending = true;
                    self.pending.push(resource);
                }
            }
            return false;
        }
        #[cfg(local_io)]
        if record {
            let Some(owned) = self.resources.get(resource) else {
                return true;
            };
            let sending = &owned.directions.sending;
            let rest = sending
                .lease
                .as_ref()
                .and_then(|lease| lease.bytes().get(sending.went..))
                .unwrap_or_default();
            let (bytes, len) = (rest.as_ptr(), u32::try_from(rest.len()).unwrap_or(u32::MAX));
            let sqe = Sqe::send(fd, bytes, len).with_user_data(resource.record(super::Half::Write));
            let sqe = place.map_or(sqe, |place| sqe.fixed_file(fd, place));
            // SAFETY: the entry names the rest of the bytes of the lease, which the record keeps
            // until the terminal event, and the descriptor of `resource`, which stays open until
            // its close, after that event. The queue has room.
            #[expect(unsafe_code, reason = "the kernel reads the bytes of the lease")]
            let pushed = unsafe { self.queue.push(sqe, || None) }.is_ok();
            assert!(pushed, "the queue has room for the entry");
            return true;
        }
        if let Some(id) = current {
            let group = self.selected.as_ref().map_or(0, |selected| selected.ring.group());
            let slot_len = self.selected.as_ref().map_or(0, |selected| selected.len as usize);
            // SAFETY: the entry names the rest of the lease in the resources of `id`, which the
            // home keeps until its terminal event, and the descriptor of `resource`, which stays
            // open until its close, after each of its operations ends. The queue has room.
            #[expect(unsafe_code, reason = "the kernel reads the bytes of the lease")]
            unsafe {
                self.push(id, |held| {
                    let sqe = submission(held, Kind::SendAll, fd, path, group, slot_len);
                    place.map_or(sqe, |place| sqe.fixed_file(fd, place))
                });
            }
        }
        true
    }

    /// Starts each operation that waits for an operation that ended, and ends each close whose
    /// resource has no running operation. A turn usually finds no resource,
    /// so the look at the list is inline.
    #[inline(always)]
    pub(super) fn attend(&mut self) {
        if !self.pending.is_empty() {
            self.attend_pending();
        }
        if self.group.waits() {
            self.settle_syncs();
        }
    }

    /// The work of [`attend`](Self::attend) for a list with a resource.
    #[inline(never)]
    fn attend_pending(&mut self) {
        // The turn attends each resource that the list holds at its start, from the last one. A
        // resource that a step puts in the list again takes a place after `at`, and waits for the
        // next turn: a send queue that found no operation slot cannot start before an operation
        // ends, so a loop until the list is empty would never end.
        let mut at = self.pending.len();
        while at > 0 {
            at -= 1;
            let resource = self.pending.swap_remove(at);
            let Some(owned) = self.resources.get(resource) else {
                continue;
            };
            owned.directions.pending = false;
            let queued = owned.directions.sent == Sent::Queued;
            self.attend_armed(resource);
            if !self.resend(resource) {
                return;
            }
            if queued {
                self.drain(resource);
            }
            for kind in [Kind::Recv, Kind::Send] {
                let table = &self.table;
                let Some(owned) = self.resources.get(resource) else {
                    continue;
                };
                let record = kind == Kind::Send && owned.directions.record_sends();
                let runs = owned
                    .directions
                    .direction(kind)
                    .and_then(|direction| direction.current)
                    .is_some_and(|current| table.runs(current));
                if runs || record {
                    continue;
                }
                while let Some(id) = self.dequeue(resource, kind) {
                    if !self.table.runs(id) {
                        continue;
                    }
                    if let Some(direction) = self.direction(resource, kind) {
                        direction.current = Some(id);
                    }
                    let kind = self.table.resources(id).map_or(kind, |tag| tag.kind);
                    if self.start(id, resource, kind) {
                        break;
                    }
                    self.wait_first(resource, kind, id);
                    return;
                }
            }
            self.close_if_idle(resource);
        }
    }

    /// The read direction of `resource` with a multishot receive: the receive that waits takes a
    /// shelved buffer or the end, or arms again, and a direction with no waiting receive that
    /// keeps [`KEPT_BUFFERS`](super::KEPT_BUFFERS) buffers ends its multishot receive.
    fn attend_armed(&mut self, resource: Resource) {
        let Some(owned) = self.resources.get(resource) else {
            return;
        };
        let directions = &owned.directions;
        let (awaiting, current, armed) = (directions.awaiting, directions.read.current, directions.armed);
        let (waits, full) = (directions.waits(), directions.shelved.len >= super::KEPT_BUFFERS);
        let waiting = current
            .filter(|&current| awaiting && self.table.runs(current))
            .and_then(|current| Some((current, self.table.resources(current)?.kind)));
        if let Some((current, kind)) = waiting
            && !self.start(current, resource, kind)
        {
            self.wait_first(resource, kind, current);
        }
        // A failed cancel asks again at the next buffer, which keeps the direction full.
        if armed == Armed::Runs && !waits && full {
            drop(self.cancel_armed(resource));
        }
    }

    /// Makes `id` wait first again in its direction of `resource`, because the queue had no room
    /// for it. The next turn starts it.
    fn wait_first(&mut self, resource: Resource, kind: Kind, id: OpId) {
        let first = self.direction(resource, kind).and_then(|direction| direction.first);
        self.link(id, first);
        if let Some(direction) = self.direction(resource, kind) {
            direction.current = None;
            direction.first = Some(id);
            if direction.last.is_none() {
                direction.last = Some(id);
            }
        }
        if let Some(owned) = self.resources.get(resource)
            && !owned.directions.pending
        {
            owned.directions.pending = true;
            self.pending.push(resource);
        }
    }

    /// Cancels each operation of `resource`, and closes it after each one ends.
    pub(super) fn close_resource<P>(&mut self, resource: Resource, value: P) -> Result<Completion, Refused<P>> {
        if self.resources.get(resource).is_none() {
            return Refused::err(Reason::Resource, value);
        }
        let tag = self.tag(Some(resource), Kind::Close);
        let id = self.open(tag, 0, value, |_, _| ())?;
        self.start_close(resource, Closing::Future(id));
        Ok(self.completion(id, false))
    }

    /// Starts the close of `resource` that a drop of a local type recorded, as
    /// [`Driver::close_resource`] does, with no operation and no report. A record of a resource
    /// that this driver no longer owns changes nothing.
    #[cfg(local_io)]
    pub(super) fn close_dropped_resource(&mut self, resource: Resource) {
        if self.resources.get(resource).is_some() {
            self.start_close(resource, Closing::Dropped);
        }
    }

    /// Marks `resource` closing, cancels each of its operations, and closes it after each one ends.
    fn start_close(&mut self, resource: Resource, closing: Closing) {
        #[cfg(target_os = "windows")]
        self.close_registered(resource);
        self.unstarve(super::Starved::Multishot(resource));
        if let Some(owned) = self.resources.get(resource) {
            owned.directions.closing = Some(closing);
            owned.directions.operated = true;
        }
        for kind in [Kind::Recv, Kind::Send] {
            // An operation that waits never ran, so it ends now; a send that waits too.
            while let Some(operation) = self.dequeue(resource, kind) {
                if self.table.end_interest(operation).is_none() {
                    self.complete_now(operation, -ECANCELED);
                }
            }
            let current = self.direction(resource, kind).and_then(|direction| direction.current);
            if let Some(operation) = current {
                match self.table.end_interest(operation) {
                    Some(ended) => self.claimed(operation, ended),
                    // The close cancels each operation that runs, a dropped send too.
                    None => self.cancel(operation, Cause::Close),
                }
            }
        }
        // The close takes the result of the send of the record, and cancels it when it runs, a
        // dropped send too.
        #[cfg(local_io)]
        if let Some(owned) = self.resources.get(resource) {
            owned.directions.forgo_send();
        }
        #[cfg(local_io)]
        let sends = self.cancel_record_send(resource).is_ok();
        #[cfg(not(local_io))]
        let sends = true;
        // A full queue asks again at the next turn.
        if self.cancel_armed(resource).is_err() || !sends {
            self.resources.recancel = true;
        }
        self.close_if_idle(resource);
        // A close can release a resource that the pending list holds, so the list is empty
        // before a new resource takes that slot.
        self.attend();
    }

    /// Ends the close of `resource` when no operation of it runs: releases what its directions
    /// keep, closes its descriptor, and gives the report to the future of the close.
    fn close_if_idle(&mut self, resource: Resource) {
        let table = &self.table;
        let Some(owned) = self.resources.get(resource) else {
            return;
        };
        let directions = &owned.directions;
        let Some(closing) = directions.closing else {
            return;
        };
        let runs = [directions.read.current, directions.write.current]
            .into_iter()
            .flatten()
            .any(|operation| table.runs(operation))
            || directions.armed != Armed::No
            || directions.record_sends()
            || directions.read.first.is_some()
            || directions.write.first.is_some();
        if runs {
            return;
        }
        let closed = directions.closed();
        if running(owned) {
            #[cfg(linux_kernel)]
            if owned.medium == Medium::Udp
                && let Closing::Future(id) = closing
            {
                owned.directions.closing = Some(Closing::Udp(id));
                if !self.schedule_drain(Orphan::Driver(resource)) {
                    self.end_udp_wait(resource);
                }
            } else if owned.medium.is_stream() && !matches!(closing, Closing::Detached(_)) {
                let closed = Closed {
                    pending_releases: owned.running,
                    ..closed
                };
                let fd = owned.number();
                if let Some((owned, shelf)) = self.resources.with_shelf(resource) {
                    // The close releases the data that no receive took.
                    owned.directions.unshelve(shelf);
                    owned.directions.kept = None;
                    owned.directions.closing = Some(Closing::Detached(Detachment::Waits));
                }
                if let Some(fd) = fd {
                    self.detach(Orphan::Driver(resource), fd);
                }
                self.report_close(closing, closed);
            }
            return;
        }
        // The release drops the kept bytes and connections, and the descriptor.
        drop(self.resources.release(resource));
        self.report_close(closing, closed);
    }

    /// End only the wait of the UDP caller. The last notice still closes the descriptor.
    #[cfg(linux_kernel)]
    pub(super) fn end_udp_wait(&mut self, resource: Resource) {
        if let Some(owned) = self.resources.get(resource)
            && let Some(Closing::Udp(id)) = owned.directions.closing
        {
            let closed = Closed {
                pending_releases: owned.running,
                ..owned.directions.closed()
            };
            owned.directions.closing = Some(Closing::Detached(Detachment::Waits));
            self.publish_close(id, closed);
        }
    }

    /// Gives the report of a close to the one that waits for it.
    fn report_close(&mut self, closing: Closing, closed: Closed) {
        match closing {
            Closing::Future(id) => self.publish_close(id, closed),
            #[cfg(linux_kernel)]
            Closing::Udp(id) => self.publish_close(id, closed),
            #[cfg(local_io)]
            Closing::Dropped => {
                if let SendCount::Sent(sent) = closed.sent {
                    self.shared.add_dropped_sent(sent);
                }
            }
            #[cfg(linux_kernel)]
            Closing::Detached { .. } => {}
        }
    }

    fn publish_close(&mut self, id: OpId, closed: Closed) {
        self.shared.entries[id.index()].update(id, |held| {
            if let Some(held) = held {
                held.closed = Some(closed);
            }
        });
        self.complete_now(id, 0);
    }
}

/// How the entries of an operation reach its descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Path {
    /// A socket: receives and sends.
    Socket,
    /// A stream socket of macOS, whose send runs in calls of at most this many bytes
    /// (`poller::pieces`).
    #[cfg(target_vendor = "apple")]
    Pieces(NonZeroU16),
    /// A pipe end: reads and writes.
    Pipe,
    /// A pipe end on a ring that reads a pipe that blocks only on a kernel worker thread: a poll
    /// for the direction of the operation, and then its read or write, which ends at once on the
    /// descriptor with `O_NONBLOCK` (`Driver::step_pipes`).
    #[cfg(linux_kernel)]
    PipeAfterPoll,
}

impl Path {
    /// The path of a resource of `medium`, on a driver whose ring waits for the readiness of a
    /// pipe first when `polls` holds.
    pub(super) fn of(medium: Medium, polls: bool) -> Self {
        match medium {
            Medium::Pipe if polls => cfg_select! {
                linux_kernel => Self::PipeAfterPoll,
                _ => Self::Pipe,
            },
            Medium::Pipe => Self::Pipe,
            _ => Self::Socket,
        }
    }

    /// The path of an operation of `kind` on `socket`, whose send low-water mark is `mark`: this
    /// one, or [`Path::Pieces`] for a stream send. A socket that refuses its mark ended, and one
    /// whole call gives its error.
    #[cfg(target_vendor = "apple")]
    #[inline]
    pub(super) fn marked(self, kind: Kind, socket: Borrowed<'_>, mark: &super::poller::Mark) -> Self {
        let sends = matches!(kind, Kind::Send | Kind::SendAll | Kind::Vectored | Kind::Queued);
        if sends && self == Self::Socket {
            return mark.get(socket).map_or(self, Self::Pieces);
        }
        self
    }

    /// `sqe` on this path: the entry of a stream send names the size of its calls. No other entry
    /// has [`Path::Pieces`].
    #[cfg_attr(
        not(target_vendor = "apple"),
        expect(clippy::unused_self, reason = "only macOS sends a stream in pieces")
    )]
    #[inline(always)]
    pub(super) fn send(self, sqe: Sqe) -> Sqe {
        #[cfg(target_vendor = "apple")]
        if let Self::Pieces(piece) = self {
            return sqe.in_pieces(piece);
        }
        sqe
    }
}

/// The first entry of the operation of `tag`: the zero-copy form of a send, or [`submission`].
#[inline(always)]
fn entry(held: &mut Held, tag: &Tag, fd: i32, path: Path, slot_len: usize) -> Sqe {
    #[cfg(linux_kernel)]
    if let Some(form) = tag.form {
        return form.entry(fd, &mut held.payload);
    }
    submission(held, tag.kind, fd, path, tag.group, slot_len)
}

/// The first entry of the operation `kind` with the resources `held` on `fd`: its call, or for
/// [`Path::PipeAfterPoll`], the poll for its direction. It is inline, so a start with a constant
/// kind keeps only the entry of that kind.
#[inline(always)]
pub(super) fn submission(held: &mut Held, kind: Kind, fd: i32, path: Path, group: u16, slot_len: usize) -> Sqe {
    #[cfg(unix)]
    if kind == Kind::Queued
        && let Some(send) = held.payload.range()
    {
        return send.poll(fd);
    }
    let pipe = match path {
        Path::Socket => false,
        #[cfg(target_vendor = "apple")]
        Path::Pieces(_) => false,
        Path::Pipe => true,
        #[cfg(linux_kernel)]
        Path::PipeAfterPoll if kind.writes() => return Sqe::poll_writable(fd),
        #[cfg(linux_kernel)]
        Path::PipeAfterPoll => return Sqe::poll_readable(fd),
    };
    path.send(match (kind, &mut held.payload, held.loan.as_mut()) {
        (Kind::Recv, _, Some(loan)) => {
            let (buffer, len) = (loan.as_mut_ptr(), u32::try_from(loan.capacity()).unwrap_or(u32::MAX));
            if pipe {
                Sqe::read(fd, buffer, len)
            } else {
                let recv = Sqe::recv(fd, buffer, len);
                #[cfg(movable_io)]
                if held.poll_first {
                    return Sqe {
                        ioprio: crate::uring::sys::IORING_RECVSEND_POLL_FIRST,
                        ..recv
                    };
                }
                recv
            }
        }
        (Kind::Selected, _, _) if pipe => Sqe::read_selected(fd, group),
        (Kind::Selected, _, _) => Sqe::recv_selected(fd, group),
        (Kind::Send | Kind::SendAll, Payload::Lease(lease), _) => {
            // A send of each byte sends the bytes that its earlier sends did not.
            let rest = if kind == Kind::SendAll { held.copied } else { 0 };
            let bytes = lease.bytes().get(rest..).unwrap_or_default();
            let (bytes, len) = (bytes.as_ptr(), u32::try_from(bytes.len()).unwrap_or(u32::MAX));
            if pipe {
                Sqe::write(fd, bytes, len)
            } else {
                Sqe::send(fd, bytes, len)
            }
        }
        (Kind::Vectored | Kind::Queued, Payload::Regions(regions), _) if pipe => {
            let (vectors, count) = regions.vectors();
            Sqe::writev(fd, vectors, count)
        }
        #[cfg(unix)]
        (Kind::Vectored | Kind::Queued, Payload::Regions(regions), _) => Sqe::send_message(fd, regions.message()),
        #[cfg(all(movable_io, unix))]
        (Kind::Queued, Payload::Queued { front, .. }, _) => Sqe::send_message(fd, front.regions.message()),
        // The port sends the `WSABUF` array of a vectored write with one `WSASend`.
        #[cfg(target_os = "windows")]
        (Kind::Vectored | Kind::Queued, Payload::Regions(regions), _) => {
            let (vectors, count) = regions.vectors();
            Sqe::writev(fd, vectors, count)
        }
        #[cfg(all(movable_io, target_os = "windows"))]
        (Kind::Queued, Payload::Queued { front, .. }, _) => {
            let (vectors, count) = front.regions.vectors();
            Sqe::writev(fd, vectors, count)
        }
        #[cfg(unix)]
        (Kind::Shutdown, _, _) => Sqe::shutdown(fd, sys::SHUT_WR),
        #[cfg(target_os = "windows")]
        (Kind::Shutdown, _, _) => Sqe::shutdown(fd, sys::SD_SEND),
        (Kind::RecvFrom, Payload::Receive(message), Some(loan)) => {
            let (region, len) = (loan.as_mut_ptr(), loan.capacity());
            Sqe::recv_message(fd, message.receive(region, len), 0)
        }
        (Kind::RecvSelectedFrom, Payload::Receive(message), _) => {
            Sqe::recv_message_selected(fd, message.receive(ptr::null_mut(), slot_len), 0, group)
        }
        (Kind::SendTo, Payload::SendTo { message, datagram }, _) => Sqe::send_message(fd, message.send(datagram)),
        (Kind::Accept, Payload::Socket(Arrival { peer, peer_len, .. }), _) => {
            Sqe::accept(fd, (&raw mut *peer).cast(), &raw mut *peer_len)
        }
        _ => Sqe::nop(),
    })
}

/// `buffer` with its bytes from `start` moved to its start, and the count of the bytes that moved:
/// none when `start` is 0. A receive into the caller's buffer copied the bytes before `start`.
/// The test of `start` is inline in the poll of a receive, and the move is not.
#[inline(always)]
fn from_start(buffer: Backing, start: usize) -> (Backing, usize) {
    if start == 0 {
        return (buffer, 0);
    }
    moved(buffer, start)
}

/// [`from_start`] with bytes before `start`.
#[cold]
#[inline(never)]
fn moved(mut buffer: Backing, start: usize) -> (Backing, usize) {
    let len = buffer.initialized() - start;
    buffer.bytes_mut().copy_within(start.., 0);
    buffer.truncate(len);
    (buffer, len)
}

/// Gives a selected receive, with its resources `held`, `buffer` with its bytes from `start`, and
/// adds the bytes that move to `copied`. Gives the count of the bytes of the buffer.
fn select(held: &mut Held, buffer: Backing, start: usize, copied: &mut u64) -> i32 {
    let (buffer, moved) = from_start(buffer, start);
    *copied = copied.saturating_add(moved as u64);
    held.copied = moved;
    let len = buffer.initialized();
    held.loan = Some(WriteLoan::new(buffer));
    // The bytes came from one kernel result, so their count fits an `i32`.
    i32::try_from(len).unwrap_or(i32::MAX)
}

/// Gives the kept datagram of `buffer` with `received` to the receive of `held`, copied into its
/// buffer: one copy, which [`Driver::copied`] counts. Gives the result of the receive and the
/// bytes that it copied.
fn deliver_copy(held: &mut Held, buffer: &Backing, received: Received) -> (i32, usize) {
    let mut copied = 0;
    if let Some(loan) = held.loan.as_mut() {
        let (facts, count) = udp::copy_kept(buffer, received, loan);
        held.payload = Payload::Received(facts);
        copied = count;
    }
    // The kept bytes came from one kernel result, so their count fits an `i32`.
    (i32::try_from(copied).unwrap_or(i32::MAX), copied)
}

/// Gives the kept datagram of `buffer` with `received` to the selecting receive of `held`, with no
/// copy. Gives the result of the receive.
fn deliver(held: &mut Held, buffer: Backing, received: Received) -> i32 {
    held.loan = Some(WriteLoan::new(buffer));
    held.payload = Payload::Received(received);
    i32::try_from(received.len).unwrap_or(i32::MAX)
}

/// Pushes the send of `lease`, of `kind` ([`Kind::Send`] or [`Kind::SendAll`]), on the stream of
/// `owned`, the slot of `resource`, as the send of its record, with no operation: `taker` takes its
/// terminal event. Gives `lease` back when the stream cannot send in its record: `queue` is no ring,
/// the resource is no stream socket, its record holds a send, or the queue has no room after a
/// submit. The caller counts the send in flight ([`Resources::in_flight`]).
#[cfg(local_io)]
fn record_send(
    queue: &mut super::queue::Queue,
    owned: &mut super::Owned,
    resource: Resource,
    lease: Lease,
    kind: Kind,
    taker: Taker,
) -> Result<(), Lease> {
    let (Some(fd), place) = (owned.number(), owned.place(resource)) else {
        return Err(lease);
    };
    if !queue.is_ring() || !owned.medium.is_stream() || owned.directions.sending.lease.is_some() {
        return Err(lease);
    }
    if queue.room() == 0 && (queue.submit(0).is_err() || queue.room() == 0) {
        return Err(lease);
    }
    let (bytes, len) = (lease.as_ptr(), u32::try_from(lease.initialized()).unwrap_or(u32::MAX));
    let sqe = Sqe::send(fd, bytes, len).with_user_data(resource.record(super::Half::Write));
    let sqe = place.map_or(sqe, |place| sqe.fixed_file(fd, place));
    // SAFETY: the entry names the bytes of the lease, which the record keeps until the terminal
    // event, also after the drop of the future or of the stream, and the descriptor of `resource`,
    // which stays open until its close, after that event. The queue has room.
    #[expect(unsafe_code, reason = "the kernel reads the bytes of the lease")]
    let pushed = unsafe { queue.push(sqe, || None) }.is_ok();
    assert!(pushed, "the queue has room for the entry");
    // The record holds no send, so the start writes each field in place.
    let sending = &mut owned.directions.sending;
    sending.lease = Some(lease);
    sending.went = 0;
    sending.result = Terminal::NONE;
    sending.taker = taker;
    sending.cancelled = false;
    sending.all = matches!(kind, Kind::SendAll);
    sending.waits = false;
    Ok(())
}

/// Whether file operations or zero-copy notices still need the descriptor.
const fn running(owned: &super::Owned) -> bool {
    owned.running > 0
}

/// Sets `options` on the new socket of a connect or a listener. `first` is the send buffer that its
/// connections get when the options name none and the tickets pay for their buffers.
pub(super) fn set_up(socket: Borrowed<'_>, options: TcpOptions, first: Option<u32>) -> io::Result<()> {
    // A segment that fills the send buffer waits for the delayed acknowledgment of the peer, about 40 ms. On
    // loopback, a segment has 64 KiB. Linux refuses a limit above 32 KiB, and such a buffer needs none.
    #[cfg(linux_kernel)]
    if let Some(size) = options.send_buffer.or(first) {
        drop(option::set(socket, sys::IPPROTO_TCP, TCP_MAXSEG, &size));
    }
    #[cfg(not(linux_kernel))]
    let _ = first;
    let no_delay = options.no_delay.or(Some(true));
    TcpOptions { no_delay, ..options }.apply(socket)?;
    #[cfg(linux_kernel)]
    if first.is_some() {
        super::plan::prepare(socket);
    }
    Ok(())
}

/// Sets `options` on the new socket of a listener before its bind. On Linux and macOS, the listener
/// reuses its address, so it binds again while connections of an earlier one wait in `TIME_WAIT`.
/// On Windows, `SO_REUSEADDR` lets another socket take a bound port, so the listener does not set
/// it, as the standard library does.
fn set_up_listener(socket: Borrowed<'_>, options: TcpOptions, first: Option<u32>) -> io::Result<()> {
    #[cfg(unix)]
    option::set(socket, sys::SOL_SOCKET, sys::SO_REUSEADDR, &1)?;
    set_up(socket, options, first)
}

/// A new nonblocking TCP socket that listens at the address `storage` of `len` bytes, with
/// `options`, as [`Driver::bind`] makes it, and its local address. No driver owns the socket.
#[cfg(movable_io)]
pub(super) fn listening(
    (storage, len): (SockAddrStorage, u32),
    options: TcpOptions,
    first: Option<u32>,
) -> io::Result<(Handle, (SockAddrStorage, u32))> {
    let socket = new_socket(storage.ss_family, sys::SOCK_STREAM)?;
    set_up_listener(borrow(&socket), options, first)?;
    bind_now(borrow(&socket), &storage, len, true)?;
    let local = local_address(borrow(&socket)).ok_or_else(io::Error::last_os_error)?;
    Ok((socket, local))
}

/// The negative errno of `error`, as a kernel result gives it.
pub(super) fn errno(error: &io::Error) -> i32 {
    error.raw_os_error().unwrap_or(EINVAL).saturating_neg()
}

// The socket calls of Windows, which the port module declares.
#[cfg(target_os = "windows")]
pub(super) use super::iocp::{bind_now, local_address, new_socket, peer_address};

/// A new nonblocking socket of `family` and `kind`, `SOCK_STREAM` or `SOCK_DGRAM`, which closes
/// at an exec.
#[cfg(unix)]
#[expect(unsafe_code, reason = "the C library gives a new descriptor")]
pub(crate) fn new_socket(family: SaFamily, kind: c_int) -> io::Result<Handle> {
    #[cfg(linux_kernel)]
    let kind = kind | sys::SOCK_NONBLOCK | sys::SOCK_CLOEXEC;
    // SAFETY: the call takes no pointer.
    let fd = unsafe { sys::socket(c_int::from(family), kind, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // macOS has no flags of `socket` for the two properties.
    #[cfg(target_vendor = "apple")]
    let fd = super::poller::prepare(fd).map_err(io::Error::from_raw_os_error)?;
    // SAFETY: the C library gave a new descriptor that nothing else owns.
    let socket = unsafe { Handle::from_raw_fd(fd) };
    #[cfg(replay_io)]
    let socket = crate::replay::open(socket, family, kind);
    Ok(socket)
}

/// Sets `SO_LINGER` of `socket` for `close`: off for an orderly close, and on with a time of 0
/// for a reset.
fn set_close(socket: Borrowed<'_>, close: Close) -> io::Result<()> {
    #[cfg(replay_io)]
    crate::replay::set_reset(socket, close == Close::Reset);
    let linger = Linger {
        l_onoff: (close == Close::Reset).into(),
        l_linger: 0,
    };
    option::set(socket, sys::SOL_SOCKET, sys::SO_LINGER, &linger)
}

/// The close of `socket` that `SO_LINGER` gives, or `None` for a linger with a time other than 0.
fn close(socket: Borrowed<'_>) -> io::Result<Option<Close>> {
    let linger: Linger = option::get(socket, sys::SOL_SOCKET, sys::SO_LINGER)?;
    Ok(match (linger.l_onoff != 0, linger.l_linger) {
        (false, _) => Some(Close::Orderly),
        (true, 0) => Some(Close::Reset),
        (true, _) => None,
    })
}

/// The IP socket address of a name that `local_address` or `peer_address` gave, or the error of
/// its call for `None`: no other call comes between them.
pub(super) fn socket_addr(name: Option<(SockAddrStorage, u32)>) -> io::Result<SocketAddr> {
    let (address, len) = name.ok_or_else(io::Error::last_os_error)?;
    address
        .to_socket_addr(len)
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidData))
}

/// Whether `fd` is a connected TCP socket that a driver or a movable stream can adopt. When it is,
/// on Linux and macOS its open file description now has `O_NONBLOCK`, as each socket that a driver
/// makes has. On Windows, an entry can name it ([`iocp::fits`](super::iocp::fits)).
pub(super) fn adoptable(fd: &Handle) -> bool {
    let stream =
        option::get(borrow(fd), sys::SOL_SOCKET, sys::SO_TYPE).is_ok_and(|kind: c_int| kind == sys::SOCK_STREAM);
    let tcp = local_address(fd).is_some_and(|(address, len)| address.to_socket_addr(len).is_some());
    let connected = stream && tcp && peer_address(fd).is_some();
    cfg_select! {
        unix => connected && super::pipe::set_nonblocking(borrow(fd), true),
        _ => connected && super::iocp::fits(borrow(fd)),
    }
}

/// The local address of `socket`, and its length.
#[cfg(unix)]
pub(super) fn local_address(socket: impl std::os::fd::AsFd) -> Option<(SockAddrStorage, u32)> {
    #[cfg(replay_io)]
    if let Some(address) = crate::replay::local_address(socket.as_fd()) {
        return Some(SockAddrStorage::new(address));
    }
    address(socket, sys::getsockname)
}

/// The address of the peer of `socket`, and its length, or `None` when the socket has no peer.
#[cfg(unix)]
pub(super) fn peer_address(socket: impl std::os::fd::AsFd) -> Option<(SockAddrStorage, u32)> {
    #[cfg(replay_io)]
    if let Some(address) = crate::replay::peer_address(socket.as_fd()) {
        return Some(SockAddrStorage::new(address));
    }
    address(socket, sys::getpeername)
}

/// The address of `socket` that `name` gives, `getsockname` or `getpeername`, and its length.
#[cfg(unix)]
#[expect(
    unsafe_code,
    reason = "the kernel writes the address into storage that lives during the call"
)]
fn address(
    socket: impl std::os::fd::AsFd,
    name: unsafe extern "C" fn(c_int, *mut c_void, *mut u32) -> c_int,
) -> Option<(SockAddrStorage, u32)> {
    let (mut address, mut len) = (SockAddrStorage::EMPTY, SockAddrStorage::LEN);
    // SAFETY: the kernel writes at most `len` bytes into `address`, which has room for `LEN` bytes
    // and lives during the call, and the length into `len`.
    let result = unsafe { name(socket.as_fd().as_raw_fd(), (&raw mut address).cast(), &raw mut len) };
    (result == 0).then_some((address, len))
}

/// Binds `socket` to the address of `len` bytes in `address`, and with `listen` listens on it,
/// with system calls.
#[cfg(unix)]
pub(super) fn bind_now(socket: Borrowed<'_>, address: &SockAddrStorage, len: u32, listen: bool) -> io::Result<()> {
    let bind = Sqe::bind(socket.as_raw_fd(), ptr::from_ref(address).cast(), len);
    let listen = listen.then(|| Sqe::listen(socket.as_raw_fd(), BACKLOG.cast_unsigned()));
    for call in [Some(bind), listen].into_iter().flatten() {
        super::poller::call(&call, None).map_err(io::Error::from_raw_os_error)?;
    }
    Ok(())
}
