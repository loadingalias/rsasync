//! Operations on a socket, a pipe end, or a file that no driver owns: the operations of a movable
//! resource (`rsasync::movable`).
//!
//! A movable resource owns its descriptor and the state of its directions, and both move with its
//! task. Each operation is one submission with the plain descriptor at the driver of the thread
//! that starts it: on its ring, in its poller, which waits for the descriptor in a one-shot
//! registration, or on its port: the port of the first operation of the handle, or else the event
//! of the call with a wait completion packet (`iocp::Wait`). That driver is the home of the
//! operation until its terminal event, and the consumer of the operation takes the result on any
//! thread. The resources of the operation
//! hold the descriptor, so it stays open until that event.
//!
//! # The direction keeps its operation
//!
//! A [`Direction`] runs one operation at a time, and it is the consumer of that operation: the
//! future of the operation only borrows the direction. So a dropped or forgotten future leaves the
//! operation with its direction, and the home never applies the abandoned rule to it. The next
//! operation of the direction, or the close, takes its result.
//!
//! # The next operation waits at its own home
//!
//! An operation that starts while an earlier one of its direction still runs takes that earlier
//! operation with it, in a [`Chain`]. Its own home gives it a slot at once, so it never refuses
//! later, and it runs also when its future drops. That home is then the consumer of the earlier
//! operation: it takes the result when the home of the earlier operation publishes it, applies the
//! abandoned rule to it in the chain, and then starts the operation. So a direction never has two
//! operations in the kernel, and the order of its bytes never depends on two homes. The two homes
//! share only the completion entry of the earlier operation and its request entry.
//!
//! The chain also carries the state of the direction between operations: the bytes, the error, or
//! the connection that an abandoned operation left, and the progress that dropped sends owe. The
//! rules are those of a resource that a driver owns, in the same code (`tcp::Directions`). A
//! direction with no earlier operation and no state has no chain, so its operation allocates
//! nothing.
//!
//! An operation that a cancel or the teardown of its home ends before its start gives back the
//! earlier operation in its chain, and its consumer takes that one over.

use alloc::boxed::Box;
#[cfg(linux_kernel)]
use alloc::vec::Vec;
use core::mem;
use core::net::SocketAddr;
#[cfg(linux_kernel)]
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use core::task::{Context, Poll, Waker, ready};
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd as _, OwnedFd, RawFd};
#[cfg(target_os = "windows")]
use std::os::windows::io::{AsRawHandle as _, OwnedHandle};

use rssocket::SockAddrStorage;
#[cfg(unix)]
use rssocket::sys;

#[cfg(linux_kernel)]
use super::Half;
#[cfg(target_os = "windows")]
use super::file::Handles;
#[cfg(target_os = "windows")]
use super::iocp::sys;
#[cfg(linux_kernel)]
use super::plan::Left;
use super::plan::Ticket;
#[cfg(unix)]
use super::range::{FileRange, Part, PartSend, Parts};
use super::tcp::{self, Accepted, Directions, Regions, SendLimits, SendProgress, TcpOptions, Want};
use super::udp::{Datagram, Datagrams};
#[cfg(linux_kernel)]
use super::zero_copy::{self, Detachment, Form, SendUsage};
use super::{
    Arrival, Completion, Consumer, Driver, ECANCELED, Handle, Held, Kind, Medium, Payload, Reason, Refused, Shared,
    Tag, Target, borrow, number,
};
#[cfg(unix)]
use crate::buffer::Buffer as _;
use crate::buffer::{Backing, Lease, WriteLoan};
use crate::capacity::Permit;
use crate::completion::Gone;
use crate::memory::{self, ArcMemory, try_box, try_uninit};
use crate::sync::{Arc, Mutex};
use crate::table::{Cause, OpId};
#[cfg(linux_kernel)]
use crate::table::{Event, Outcome, Shape};
use crate::uring::Sqe;
use crate::wait::Waiter;

#[cfg(all(test, loom))]
mod explore;
#[cfg(any(target_vendor = "apple", target_os = "windows"))]
mod gate;

/// The handle of a movable resource: its descriptor.
#[cfg(unix)]
type Fd = Handle;

/// The handle of a movable resource on Windows: a socket, or the handles of a pipe end, a pipe
/// instance, or a file. Only a file with writes has a write-through handle.
#[cfg(target_os = "windows")]
#[derive(Debug)]
enum Fd {
    Socket(Handle),
    File(Handles),
}

#[cfg(target_os = "windows")]
impl From<Handle> for Fd {
    fn from(socket: Handle) -> Self {
        Self::Socket(socket)
    }
}

#[cfg(target_os = "windows")]
impl From<OwnedHandle> for Fd {
    fn from(file: OwnedHandle) -> Self {
        Self::File(Handles { file, through: None })
    }
}

#[cfg(target_os = "windows")]
impl From<Handles> for Fd {
    fn from(handles: Handles) -> Self {
        Self::File(handles)
    }
}

/// A socket, a pipe end, or a file that no driver owns. Its resource and each of its operations
/// hold it, so it closes after the resource dropped and each operation ended. It is not the `Arc`
/// of the `sync` shims: no protocol that loom checks reads its count, and the size of [`Held`] then
/// does not depend on the build.
pub(crate) type PlainFd = memory::Arc<Descriptor>;

/// In [`Descriptor::operations`]: the close of the file waits for the last operation.
const CLOSING: u32 = 1 << 31;

/// The descriptor of a movable resource, with the charge of its memory to the budget of the owner
/// that made it, which ends when the last holder drops.
pub(crate) struct Descriptor {
    fd: Fd,
    /// A socket, a pipe end, or a file: it picks the calls of the operations (`tcp::Path`).
    medium: Medium,
    /// The operations of a file that run, on each home, from their start to their terminal event,
    /// also while one waits at the gate, and [`CLOSING`]. Operations of a file run at one time, so no
    /// direction orders them.
    operations: AtomicU32,
    /// The close of a file, which waits until no operation of the file runs.
    closer: Waiter,
    /// The gate that each operation of a file passes at its home on macOS and Windows, where a
    /// preallocation runs alone on its file.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    gate: gate::Gate,
    /// The lock of an IPC listener, which keeps the path of the listener while the socket lives.
    _lock: Option<Lock>,
    /// The last receive did not fill its buffer, so the socket is likely empty: the next receive
    /// waits for data before its first try (`IORING_RECVSEND_POLL_FIRST`).
    empty: AtomicBool,
    /// The kernel opens the TLS records that the stream receives, as a receive of a record found.
    #[cfg(ktls_io)]
    pub(super) opens: AtomicBool,
    /// The send low-water mark of a stream socket.
    #[cfg(target_vendor = "apple")]
    mark: super::poller::Mark,
    /// The place of a socket in the readiness queue of a movable pool, from its first receive on a
    /// worker of the pool.
    #[cfg(linux_kernel)]
    registration: std::sync::OnceLock<super::ready::Registration>,
    /// The socket came from the user, who can hold another descriptor of it.
    #[cfg(linux_kernel)]
    adopted: AtomicBool,
    /// The driver whose port the socket joined at its first operation, [`UNJOINED`] before it, and
    /// [`NO_PORT`] when that port refused it. The socket stays on that port for its life.
    #[cfg(target_os = "windows")]
    port: core::sync::atomic::AtomicU64,
    /// The socket skips the packet of a call that ends at once on its port.
    #[cfg(target_os = "windows")]
    skips: AtomicBool,
    /// The pipe instance of a listener has its client, and a stream took it: the listener makes
    /// its next accept on its next instance.
    #[cfg(target_os = "windows")]
    taken: AtomicBool,
    /// The bytes that each direction of a stream moves until the next look at its buffer.
    #[cfg(linux_kernel)]
    left: [Left; 2],
    /// The ticket of a connection, or the charge of the memory of another resource.
    #[cfg_attr(not(linux_kernel), expect(dead_code, reason = "its drop gives the memory back"))]
    ticket: Ticket,
}

/// [`Descriptor::port`] before the first operation of the socket.
#[cfg(target_os = "windows")]
const UNJOINED: u64 = 0;
/// [`Descriptor::port`] of a socket that no port took, for example one on the port of another
/// runtime. `DriverId::next` never gives it.
#[cfg(target_os = "windows")]
const NO_PORT: u64 = u64::MAX;

/// The lock of the path of an IPC listener: a descriptor. A named pipe has no such lock.
#[cfg(unix)]
type Lock = OwnedFd;
#[cfg(target_os = "windows")]
type Lock = !;

impl core::fmt::Debug for Descriptor {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let mut debug = f.debug_struct("Descriptor");
        debug
            .field("fd", &self.fd)
            .field("medium", &self.medium)
            .field("operations", &self.operations);
        debug.finish_non_exhaustive()
    }
}

impl Descriptor {
    /// The number of the descriptor in a submission entry.
    pub(crate) fn number(&self) -> i32 {
        cfg_select! {
            unix => number(borrow(&self.fd)),
            _ => match &self.fd {
                Fd::Socket(socket) => number(borrow(socket)),
                // A handle of a pipe is below 2^26, so the number holds it.
                Fd::File(handles) => super::file::windows::number(handles.file.as_raw_handle()).unwrap_or(-1),
            },
        }
    }

    /// How the entries of an operation of `kind` reach the descriptor, on a driver whose ring waits
    /// for the readiness of a pipe first when `polls` holds.
    #[cfg_attr(
        not(target_vendor = "apple"),
        expect(unused_variables, reason = "only macOS sends a stream in pieces")
    )]
    #[inline]
    fn path(&self, kind: Kind, polls: bool) -> tcp::Path {
        let path = tcp::Path::of(self.medium, polls);
        cfg_select! {
            target_vendor = "apple" => path.marked(kind, borrow(&self.fd), &self.mark),
            _ => path,
        }
    }

    /// The handles of a pipe end, a pipe instance, or a file, and `None` for a socket.
    #[cfg(target_os = "windows")]
    pub(crate) const fn handles(&self) -> Option<&Handles> {
        match &self.fd {
            Fd::File(handles) => Some(handles),
            Fd::Socket(_) => None,
        }
    }

    /// Whether a stream took this pipe instance of a listener.
    #[cfg(target_os = "windows")]
    pub(crate) fn taken(&self) -> bool {
        // Ordering: `Relaxed`: the task of the listener takes the stream and starts the next
        // accept, and the runtime orders the two.
        self.taken.load(Ordering::Relaxed)
    }

    /// The socket of the descriptor.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for the handle of a pipe, on Windows.
    fn socket(&self) -> io::Result<&Handle> {
        cfg_select! {
            unix => Ok(&self.fd),
            _ => match &self.fd {
                Fd::Socket(socket) => Ok(socket),
                Fd::File(_) => Err(io::ErrorKind::InvalidInput.into()),
            },
        }
    }

    /// The direction `half` of the stream moved `result` bytes, or it failed ([`Left`]).
    #[cfg(linux_kernel)]
    #[inline(always)]
    fn moved(&self, half: Half, result: impl TryInto<u32>) {
        self.left[half as usize].moved(Some(&self.ticket), borrow(&self.fd), half, result);
    }

    /// The number of the descriptor.
    #[cfg(unix)]
    #[inline]
    pub(crate) fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }

    /// A duplicate of the descriptor, for a job of the blocking service, which owns it.
    #[cfg(unix)]
    pub(crate) fn duplicate(&self) -> io::Result<OwnedFd> {
        self.fd.try_clone()
    }

    /// A duplicate of the handle of the file, for a job of the blocking service, which owns it.
    ///
    /// # Errors
    ///
    /// The error of `DuplicateHandle`, or `InvalidInput` for a socket.
    #[cfg(target_os = "windows")]
    pub(crate) fn duplicate(&self) -> io::Result<OwnedHandle> {
        self.handles().ok_or(io::ErrorKind::InvalidInput)?.file.try_clone()
    }

    /// Counts an operation of the file that starts. Its terminal event uncounts it
    /// ([`file_ended`]).
    pub(crate) fn start_operation(&self) {
        // Ordering: `Relaxed`: the task that starts the operation starts the close later, and the
        // runtime orders the two.
        self.operations.fetch_add(1, Ordering::Relaxed);
    }

    /// Uncounts an operation of the file that reached its terminal event. The last one wakes a close
    /// that waits.
    fn end_operation(&self) {
        // Ordering: `AcqRel` orders the end of each operation before the close that reads 0.
        if self.operations.fetch_sub(1, Ordering::AcqRel) == CLOSING + 1 {
            self.closer.wake();
        }
    }

    /// Whether no operation of the file runs. Else the waker of `cx` is the waker of the close.
    fn poll_idle(&self, cx: &Context<'_>) -> Poll<()> {
        self.closer.poll_wait(cx, || {
            // An exchange, so that the last operation sees the mark, or the close sees its end.
            let running = self.operations.fetch_or(CLOSING, Ordering::AcqRel) & !CLOSING;
            (running == 0).then_some(())
        })
    }

    /// Whether the receives of the socket wait in the readiness queue of a pool: it has a place
    /// there, or it gets one in the queue of the pool of `driver`.
    #[cfg(linux_kernel)]
    fn waits_ready(&self, driver: &Driver) -> bool {
        match self.registration.get() {
            Some(registration) => registration.lives(),
            None => driver
                .add_socket(self.as_raw_fd())
                .is_some_and(|registration| self.registration.set(registration).is_ok()),
        }
    }

    /// Takes the mark of readable data before a receive calls the socket. Else the waker of `cx`
    /// waits for the next event of the readiness queue. An event between the take and the call
    /// marks again, so no data waits with no mark. Gives [`Gone`] when the queue ended.
    #[cfg(linux_kernel)]
    #[inline]
    pub(crate) fn poll_readable(&self, cx: &Context<'_>) -> Poll<Result<(), Gone>> {
        self.registration
            .get()
            .map_or(Poll::Ready(Err(Gone)), |registration| registration.poll_readable(cx))
    }

    /// Wakes the receive that waits for readiness, for example for its cancel.
    #[cfg(linux_kernel)]
    pub(crate) fn wake_reader(&self) {
        if let Some(registration) = self.registration.get() {
            registration.wake();
        }
    }
}

#[cfg(unix)]
impl std::os::fd::AsFd for Descriptor {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

#[cfg(linux_kernel)]
impl Drop for Descriptor {
    /// The socket leaves the readiness queue, and then its descriptor closes.
    fn drop(&mut self) {
        if let Some(registration) = self.registration.take() {
            let shared = *self.adopted.get_mut();
            registration.remove(shared.then(|| self.fd.as_raw_fd()));
        }
    }
}

/// Reserves `size` bytes of memory from the budget of the owner of this thread: [`Reason::Budget`]
/// when the budget refuses, and [`Reason::NoDriver`] when the thread has no owner, so no driver
/// either.
fn charge(size: usize) -> Result<Permit, Reason> {
    match crate::task::reserve(u64::try_from(size).unwrap_or(u64::MAX)) {
        Some(Ok(permit)) => Ok(permit),
        Some(Err(_)) => Err(Reason::Budget),
        None => Err(Reason::NoDriver),
    }
}

/// The memory of a movable descriptor: its charge, and its allocation. It comes before the
/// descriptor, so a refusal changes nothing, and the descriptor then becomes a [`PlainFd`] with no
/// refusal.
#[derive(Debug)]
pub(crate) struct Room {
    ticket: Ticket,
    memory: ArcMemory<Descriptor>,
}

impl Room {
    /// The memory of one descriptor, or the reason of its refusal: [`Reason::Budget`],
    /// [`Reason::Allocation`], or [`Reason::NoDriver`] when the thread has no owner.
    pub(crate) fn new() -> Result<Self, Reason> {
        Self::of(None)
    }

    /// [`Room::new`] for a connection: its `ticket` pays for the memory, if it has one.
    fn of(ticket: Option<Ticket>) -> Result<Self, Reason> {
        let ticket = match ticket {
            Some(ticket) => ticket,
            None => charge(crate::sync::arc_size::<Descriptor>())?.into(),
        };
        let memory = try_uninit().map_err(|_| Reason::Allocation)?;
        Ok(Self { ticket, memory })
    }

    /// The descriptor `fd` of `medium`, with the lock of an IPC listener, in this memory.
    fn fill(self, fd: impl Into<Fd>, medium: Medium, lock: Option<Lock>) -> PlainFd {
        let descriptor = Descriptor {
            fd: fd.into(),
            medium,
            operations: AtomicU32::new(0),
            closer: Waiter::new(),
            #[cfg(any(target_vendor = "apple", target_os = "windows"))]
            gate: gate::Gate::new(),
            _lock: lock,
            empty: AtomicBool::new(false),
            #[cfg(ktls_io)]
            opens: AtomicBool::new(false),
            #[cfg(target_vendor = "apple")]
            mark: super::poller::Mark::default(),
            #[cfg(linux_kernel)]
            registration: std::sync::OnceLock::new(),
            #[cfg(linux_kernel)]
            adopted: AtomicBool::new(false),
            #[cfg(target_os = "windows")]
            port: core::sync::atomic::AtomicU64::new(UNJOINED),
            #[cfg(target_os = "windows")]
            skips: AtomicBool::new(false),
            #[cfg(target_os = "windows")]
            taken: AtomicBool::new(false),
            #[cfg(linux_kernel)]
            left: Default::default(),
            ticket: self.ticket,
        };
        memory::Arc::write(self.memory, descriptor)
    }

    /// The pipe end `fd` in this memory. On Linux and macOS, its home set its `O_NONBLOCK` as the
    /// backend needs it, and on Windows, it is open for overlapped I/O.
    pub(crate) fn pipe(self, fd: super::pipe::End) -> PlainFd {
        self.fill(fd, Medium::Pipe, None)
    }
}

/// The error of the output of an operation whose movable descriptor got no memory: `NotFound` when
/// the thread has no owner, and else `OutOfMemory`.
fn unroomed(reason: Reason) -> io::Error {
    match reason {
        Reason::NoDriver => io::ErrorKind::NotFound.into(),
        _ => io::ErrorKind::OutOfMemory.into(),
    }
}

/// Reads each TCP option of `socket`.
pub(crate) fn options(socket: &PlainFd) -> io::Result<TcpOptions> {
    TcpOptions::read(borrow(socket.socket()?))
}

/// Sets each TCP option of `options` that is not `None` on `socket`.
pub(crate) fn set_options(socket: &PlainFd, options: TcpOptions) -> io::Result<()> {
    let applied = options.apply(borrow(socket.socket()?));
    // The send buffer bounds the mark.
    #[cfg(target_vendor = "apple")]
    socket.mark.clear();
    applied
}

/// Turns the coalesced receive of the UDP socket `socket` on or off, as [`Driver::set_gro`] does.
pub(crate) fn set_gro(socket: &PlainFd, on: bool) -> io::Result<()> {
    super::udp::set_gro(borrow(socket.socket()?), on)
}

/// The address of the peer of the stream `socket`, with the value of the kernel.
pub(crate) fn peer_addr(socket: &PlainFd) -> io::Result<SocketAddr> {
    tcp::socket_addr(tcp::peer_address(socket.socket()?))
}

/// The local address of the stream `socket`, with the value of the kernel.
pub(crate) fn local_addr(socket: &PlainFd) -> io::Result<SocketAddr> {
    tcp::socket_addr(tcp::local_address(socket.socket()?))
}

/// The OS identity of the peer of the IPC stream `socket`, as [`Driver::ipc_peer`] gives it.
#[cfg(unix)]
pub(crate) fn ipc_peer(socket: &PlainFd) -> io::Result<super::Peer> {
    super::ipc::peer(borrow(&socket.fd))
}

/// A new chain, with the charge of its memory to the budget of the owner of this thread.
fn chain() -> Result<Box<Chain>, Reason> {
    let charge = charge(size_of::<Chain>())?;
    try_box(Chain {
        _charge: Some(charge),
        ..Chain::default()
    })
    .map_err(|_| Reason::Allocation)
}

/// What an operation on a plain descriptor keeps beside the resources of its kind.
#[derive(Debug)]
pub(crate) struct Plain {
    /// The descriptor of the operation. It stays open until the terminal event.
    fd: PlainFd,
    /// The state of the direction, and the earlier operations that the operation waits for.
    chain: Option<Box<Chain>>,
    /// Where an operation of a file is in the gate of the file.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    gate: gate::Phase,
}

impl Plain {
    /// What an operation on `fd` keeps, with the chain of its direction.
    const fn new(fd: PlainFd, chain: Option<Box<Chain>>) -> Self {
        Self {
            fd,
            chain,
            #[cfg(any(target_vendor = "apple", target_os = "windows"))]
            gate: gate::Phase::Out,
        }
    }

    /// The operation moved `result` bytes in the direction `half`, or it failed.
    #[cfg(linux_kernel)]
    #[inline(always)]
    pub(super) fn moved(&self, half: Half, result: i32) {
        self.fd.moved(half, result);
    }

    /// The token of the entry of this operation at `driver`, whose port `registrar` holds: the facts
    /// of the handle when it is on that port, so the call takes the path of a handle of the driver.
    /// The first operation of the handle puts it on the port of its driver, for the life of the
    /// handle. At each other driver, the call ends at the event of its slot (`iocp`), and no packet
    /// of it reaches another port: a socket has no token there, and a pipe or a file has one with
    /// that mark, because an entry with no token is a socket call. A file of a driver with a ring
    /// joins no port, because the ring refuses a file on a port: each ring takes its handle.
    #[cfg(target_os = "windows")]
    pub(super) fn token(
        &self,
        driver: super::DriverId,
        registrar: &super::iocp::Registrar,
    ) -> Option<super::iocp::Token> {
        if self.fd.medium == Medium::File && registrar.ring {
            return Some(super::iocp::Token {
                skips: false,
                file: true,
                ring: true,
                rio: None,
                away: false,
            });
        }
        let (port, driver) = (&self.fd.port, driver.0.get());
        let file = matches!(self.fd.fd, Fd::File(_));
        // Ordering: `Relaxed`: only the driver that joined reads the mode, after it stored it.
        let joined = match port.compare_exchange(UNJOINED, driver, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => {
                // A pipe or a file never skips its packets. A file that the port took in part
                // joins no port, and each call ends at its event, which queues no packet.
                let added = match &self.fd.fd {
                    Fd::Socket(socket) => registrar.add(socket),
                    Fd::File(handles) => registrar
                        .add_file(&handles.file)
                        .and_then(|()| {
                            handles
                                .through
                                .as_ref()
                                .map_or(Ok(()), |through| registrar.add_file(through))
                        })
                        .map(|()| false),
                };
                match added {
                    Ok(skips) => {
                        self.fd.skips.store(skips, Ordering::Relaxed);
                        true
                    }
                    Err(_) => {
                        port.store(NO_PORT, Ordering::Relaxed);
                        false
                    }
                }
            }
            Err(joined) => joined == driver,
        };
        (joined || file).then(|| super::iocp::Token {
            // A call on a handle of another port queues no packet when it ends at once.
            skips: !joined || self.fd.skips.load(Ordering::Relaxed),
            file,
            ring: false,
            rio: None,
            away: !joined,
        })
    }

    /// Whether the operation is on a pipe: on Windows, also an instance of a pipe listener.
    #[cfg(target_os = "windows")]
    pub(super) fn pipe(&self) -> bool {
        self.fd.medium == Medium::Pipe
    }

    /// Whether the operation is on a stream socket.
    #[cfg(target_os = "windows")]
    pub(super) fn stream(&self) -> bool {
        self.fd.medium == Medium::Stream
    }

    /// The socket of the operation.
    #[cfg(ktls_io)]
    pub(super) fn socket(&self) -> super::Borrowed<'_> {
        borrow(&self.fd.fd)
    }

    /// What an operation of the movable file `fd` keeps: the file counts the operation until its
    /// terminal event ([`file_ended`]).
    pub(super) fn file(fd: &PlainFd) -> Self {
        Self::new(PlainFd::clone(fd), None)
    }

    /// Passes the gate of the file of this operation at its home, as an operation that runs
    /// `alone` on its file or as a shared one, or else the waker of `cx`, the waker of the home,
    /// waits for a change of the gate. Its memory is charged to the budget of the owner of this
    /// thread. Gives the refusal of that memory.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    pub(super) fn enter(&mut self, alone: bool, cx: &Context<'_>) -> Poll<Result<(), Reason>> {
        self.fd
            .gate
            .poll_enter(&mut self.gate, alone, cx, || charge(gate::ROOM))
    }
}

/// The terminal event of an operation of a movable file, also an end before its start: the
/// operation leaves the gate of the file, drops its hold of the descriptor, and the file counts it
/// no more, so the close of the file can end. A future that was forgotten keeps its result, and
/// still stops no close. An operation of the driver holds nothing here, and a second call finds
/// nothing.
pub(super) fn file_ended(held: &mut Held) {
    if let Some(plain) = held.plain.take() {
        #[cfg(any(target_vendor = "apple", target_os = "windows"))]
        plain.fd.gate.exit(plain.gate);
        plain.fd.end_operation();
    }
}

/// The abandoned rule at the home of an operation of `kind` of a movable resource that dropped, with
/// its `result` and its resources `held`. No direction takes the state that the operation leaves,
/// so the home applies the rule to the state that its chain carried. Gives the bytes that the
/// dropped sends of the direction sent, which no close reports, as a drop of a stream of the driver
/// gives them ([`Driver::dropped_sent`]).
pub(super) fn dropped_sent(kind: Kind, result: i32, mut held: Held) -> usize {
    let mut flow = held
        .plain
        .as_mut()
        .and_then(|plain| plain.chain.take())
        .map(|mut chain| mem::take(&mut chain.flow))
        .unwrap_or_default();
    if matches!(kind, Kind::Send | Kind::SendAll | Kind::Vectored) {
        flow.abandon(kind, result, held);
    }
    match flow.count() {
        tcp::SendCount::Sent(sent) => sent,
        _ => 0,
    }
}

/// The operation of a direction whose result no consumer took.
#[derive(Debug)]
struct Tail {
    completion: Completion,
    kind: Kind,
    /// The future of this selected receive dropped with no cancel, so the next selected receive of
    /// the direction takes the operation over, with no submission.
    kept: bool,
}

impl Tail {
    /// A final drop ends interest and cancels even a send. A dropped future alone leaves the
    /// operation in the direction for its next consumer.
    const fn new(mut completion: Completion, kind: Kind) -> Self {
        if !kind.runs_alone() {
            completion.close_on_drop();
        }
        Self {
            completion,
            kind,
            kept: false,
        }
    }
}

/// The state of the directions of a movable resource before an operation, and the earlier
/// operations that the operation waits for.
#[derive(Debug, Default)]
struct Chain {
    /// The earlier operation of the direction. A close has one for each direction of a stream.
    before: [Option<Tail>; 2],
    /// What the operations before left.
    flow: Directions,
    /// The send queue of the stream of a close, whose drain the close waits for.
    queue: Option<QueueHandle>,
    /// The charge of the memory of the chain, which ends with the chain.
    _charge: Option<Permit>,
}

impl Chain {
    /// Takes the result of each earlier operation that ended, and applies the abandoned rule to
    /// it. An earlier operation that ended before its start gives the operation that it waited
    /// for, which takes its place. With `cancel`, that operation gets a cancel, because a close
    /// cancels each operation. Registers the waker of `cx` at each operation that still runs. Gives
    /// whether no earlier operation remains.
    fn settle(&mut self, cx: &Context<'_>, cancel: bool) -> bool {
        for place in &mut self.before {
            while let Some(tail) = place {
                // The abandoned rule keeps the resources, so they leave the slot whole.
                let taken = tail
                    .completion
                    .take_with(cx, |result, held, _| (result, mem::take(held)));
                let Poll::Ready(taken) = taken else {
                    break;
                };
                let kind = tail.kind;
                *place = None;
                // The driver of an earlier operation that gives nothing ended, with its result.
                let Ok((result, mut held)) = taken else {
                    continue;
                };
                if let Some(mut earlier) = held.plain.as_mut().and_then(|plain| plain.chain.take()) {
                    self.flow.inherit(&mut earlier.flow, kind);
                    *place = earlier.before[0].take();
                    if cancel && let Some(tail) = place {
                        tail.completion.cancel(Cause::Close);
                    }
                }
                self.flow.abandon(kind, result, held);
            }
        }
        // A close also waits for the drain of the send queue, which it cancelled.
        let drained = self.queue.as_ref().is_none_or(|queue| queue.0.drained(cx));
        self.before.iter().all(Option::is_none) && drained
    }

    /// Gives the operation of `kind`, with the resources `held`, the result that its direction
    /// holds for it, when it needs no submission. Adds the bytes that it copies to `copied`.
    fn result(&mut self, held: &mut Held, kind: Kind, copied: &mut u64) -> Option<i32> {
        if kind != Kind::Accept {
            // The direction is the consumer of each operation, so each one has interest.
            return self
                .flow
                .resume(held, kind, || true, copied, &mut tcp::Shelf::default());
        }
        held.payload = Payload::Socket(self.flow.take_connection()?);
        Some(0)
    }
}

/// The send queue of the write direction of a movable stream, which each worker reads.
/// A worker admits a region or a part under its lock. One drain at a time sends them: one
/// operation with no future ([`Kind::Queued`]) at the home where an admission started it. After each
/// send of the kernel, the end of the send takes what waits next, and the operation goes again, at
/// the same home, while something waits ([`drained`]). So the bytes go in order, also when the
/// task moves and when it makes no call.
#[derive(Debug)]
pub(crate) struct Queue(Mutex<QueueState>);

/// The drain of a [`Queue`] that runs: the shared state of its home, and its operation.
type Drain = (Arc<Shared>, OpId);

/// The state of a [`Queue`], under its lock.
#[derive(Debug)]
struct QueueState {
    limits: SendLimits,
    /// The regions that wait for the drain, after the regions of the drain.
    waiting: Regions,
    /// Room for the regions of the next drain, with the capacity of the limit, while no drain
    /// runs.
    spare: Regions,
    /// The parts that wait and go alone, whose offsets give their places between the regions.
    #[cfg(unix)]
    parts: Parts,
    progress: SendProgress,
    /// The error number of the send that failed the write direction.
    error: Option<i32>,
    /// The drain that runs, which a close cancels.
    drain: Option<Drain>,
    /// A close or a drop of the stream started: the drain ends at its next send, or at its cancel.
    closing: bool,
    /// Only the write half can wait. Close takes the stream and replaces that waiter.
    waker: Option<Waker>,
    /// The zero-copy sends, when the limits select them.
    #[cfg(linux_kernel)]
    loans: Option<Loans>,
    _charge: Permit,
}

/// The zero-copy sends of a [`Queue`] on io_uring. The kernel knows each one by its release slot
/// ([`Lent`]), for its result and for its notice. So the drain stays one operation, and its next
/// send needs no slot: without one, it copies. The notices of a queue wait at one home. A drain at
/// another home copies until they came.
#[cfg(linux_kernel)]
#[derive(Debug)]
pub(super) struct Loans {
    /// The socket, which stays open until the last notice.
    socket: PlainFd,
    /// The sends whose notices did not come.
    waiting: u32,
    /// The home of those sends, and the slot of the last one that took bytes. The peer acknowledges
    /// them last.
    last: Option<(Arc<Shared>, OpId)>,
    /// The bytes that the kernel released: with no copy, and with its copy flag.
    released: [u64; 2],
    /// The stream closed before its last notice.
    detachment: Option<Detachment>,
}

/// The release slot of a zero-copy send of a [`Queue`].
#[cfg(linux_kernel)]
#[derive(Debug)]
pub(crate) struct Lent {
    /// The regions that the kernel took.
    pub(super) leases: Vec<Lease>,
    /// The drain, which goes on at the result of the send.
    drain: OpId,
    /// The queue, which holds the socket.
    queue: Arc<Queue>,
    _charge: Permit,
}

#[cfg(linux_kernel)]
impl Lent {
    /// The release slot of the next send of `front`, which `drain` sends for `queue`. `None` when
    /// the budget or the allocator refuses the room for its regions.
    fn new(front: &Front, queue: &Arc<Queue>, drain: OpId) -> Option<Self> {
        let regions = front.regions.leases().len();
        let charge = charge(core::alloc::Layout::array::<Lease>(regions).ok()?.size()).ok()?;
        let mut leases = Vec::new();
        leases.try_reserve_exact(regions).ok()?;
        Some(Self {
            leases,
            drain,
            queue: Arc::clone(queue),
            _charge: charge,
        })
    }

    /// The queue of the send.
    pub(super) const fn queue(&self) -> &Arc<Queue> {
        &self.queue
    }

    /// Applies `look` to the socket of the queue and to the state of its closed stream.
    pub(super) fn detachment<T>(&self, look: impl FnOnce(i32, &mut Option<Detachment>) -> T) -> Option<T> {
        let mut state = self.queue.lock();
        let loans = state.loans.as_mut()?;
        Some(look(loans.socket.as_raw_fd(), &mut loans.detachment))
    }

    /// The notice of this send came, for `bytes` bytes, with the copy flag of the kernel.
    pub(super) fn notified(&self, bytes: usize, copied: bool) {
        if let Some(loans) = &mut self.queue.lock().loans {
            loans.released[usize::from(copied)] += bytes as u64;
            loans.waiting -= 1;
            if loans.waiting == 0 {
                loans.last = None;
            }
            if let Some(detachment) = &mut loans.detachment {
                detachment.released();
            }
        }
    }
}

impl QueueState {
    /// The stream is gone, and no drain runs. When a notice waits, its home ends the connection as
    /// it ends a stream of the driver ([`Driver::detach_lent`]).
    #[cfg(linux_kernel)]
    fn detach(&self) {
        if self.closing
            && self.drain.is_none()
            && let Some(Loans {
                last: Some((home, last)),
                ..
            }) = &self.loans
        {
            home.requests.post(*last, super::Request::Cancel(Cause::Close));
            home.wake();
        }
    }

    /// Whether the queue can admit bytes now, or the reason of the refusal.
    const fn admits(&self) -> Result<(), Reason> {
        if self.error.is_some() {
            Err(Reason::Failed)
        } else if self.closing {
            Err(Reason::Busy)
        } else {
            Ok(())
        }
    }

    /// The offset after the last byte of `part`, when the queue admits it now, or the reason of its
    /// refusal.
    #[cfg(unix)]
    fn part_room(&self, part: &Part) -> Result<u64, Reason> {
        self.admits()?;
        self.progress.part_room(self.limits, part)
    }
}

/// What the drain of a [`Queue`] sends now, from the front of that queue: regions, or one part.
#[derive(Debug)]
pub(crate) struct Front {
    pub(super) regions: Regions,
    /// The next step of a part. There is no region then.
    #[cfg(unix)]
    pub(super) part: Option<PartSend>,
    /// The fewest bytes of a zero-copy send ([`SendLimits::zero_copy_bytes_min`]).
    #[cfg(linux_kernel)]
    large: Option<NonZeroUsize>,
    /// The release slot of the zero-copy send that runs.
    #[cfg(linux_kernel)]
    pub(super) loan: Option<OpId>,
}

impl Front {
    /// The regions of a drain of a queue with `limits`.
    #[cfg_attr(
        not(linux_kernel),
        expect(unused_variables, reason = "only Linux has a zero-copy send")
    )]
    fn new(regions: Regions, limits: SendLimits) -> Self {
        Self {
            regions,
            #[cfg(unix)]
            part: None,
            #[cfg(linux_kernel)]
            large: limits.zero_copy_bytes_min,
            #[cfg(linux_kernel)]
            loan: None,
        }
    }

    /// Takes away the first `sent` bytes, which went, and gives each of their regions to `keep`.
    /// Gives the number of the regions and the parts that went in full, and the number of the bytes
    /// that a file held.
    fn advance(&mut self, sent: usize, keep: impl FnMut(Lease)) -> (usize, u64) {
        #[cfg(unix)]
        if let Some(send) = self.part.take() {
            let (in_file, rest) = send.sent(sent);
            self.part = rest.map(PartSend::new);
            return (usize::from(self.part.is_none()), in_file);
        }
        let before = self.regions.leases().len();
        self.regions.take_prefix(sent, keep);
        (before - self.regions.leases().len(), 0)
    }

    /// Takes what goes next in `state`. Gives whether something goes.
    fn refill(&mut self, state: &mut QueueState) -> bool {
        #[cfg(unix)]
        if self.part.is_some() {
            return true;
        }
        let waiting = state.waiting.leases().len();
        #[cfg(unix)]
        let waiting = match state.parts.ahead(state.progress.accepted) {
            Some(0) => {
                self.part = state.parts.take_first().map(PartSend::new);
                return true;
            }
            Some(bytes) => state.waiting.holding(bytes - self.regions.total() as u64),
            None => waiting,
        };
        self.regions.append(&mut state.waiting, waiting);
        !self.regions.is_empty()
    }
}

impl Queue {
    fn lock(&self) -> impl core::ops::DerefMut<Target = QueueState> + '_ {
        self.0.lock()
    }

    /// Whether a drain at `home` can start a zero-copy send: no notice waits at another home.
    #[cfg(linux_kernel)]
    fn lends(&self, home: &Arc<Shared>) -> bool {
        self.lock()
            .loans
            .as_ref()
            .is_some_and(|loans| loans.last.as_ref().is_none_or(|(last, _)| Arc::ptr_eq(last, home)))
    }

    fn poll<T>(&self, cx: &Context<'_>, ready: impl Fn(&QueueState) -> Option<T>) -> Poll<T> {
        let state = self.lock();
        if let Some(value) = ready(&state) {
            return Poll::Ready(value);
        }
        if state.waker.as_ref().is_some_and(|old| old.will_wake(cx.waker())) {
            return Poll::Pending;
        }
        // Clone and drop can call user code. Recheck for a completion during the clone.
        drop(state);
        let waker = cx.waker().clone();
        let mut state = self.lock();
        if let Some(value) = ready(&state) {
            return Poll::Ready(value);
        }
        let old = state.waker.replace(waker);
        drop(state);
        drop(old);
        Poll::Pending
    }

    fn drained(&self, cx: &Context<'_>) -> bool {
        self.poll(cx, |state| state.drain.is_none().then_some(())).is_ready()
    }

    /// Starts the close: the drain that runs ends at its cancel.
    fn close(&self) {
        let mut state = self.lock();
        state.closing = true;
        if let Some((home, id)) = &state.drain {
            home.requests.post(*id, super::Request::Cancel(Cause::Close));
            home.wake();
        }
    }
}

/// The handle of the [`Queue`] of a movable stream. Its drop, at the drop of the stream, cancels
/// the drain, as the drop of a stream cancels each of its operations.
#[derive(Debug)]
pub(crate) struct QueueHandle(Arc<Queue>);

impl QueueHandle {
    /// A send queue of `limits`, charged to the budget of the owner of this thread for the life of
    /// the stream.
    pub(crate) fn new(limits: SendLimits) -> Result<Self, Refused<()>> {
        let refuse = |reason| Refused::new(reason, ());
        let regions = usize::from(limits.regions.get());
        let size = crate::sync::arc_size::<Queue>() + limits.rooms();
        let charge = charge(size).map_err(refuse)?;
        let room = || Regions::try_with_capacity(regions).ok_or_else(|| refuse(Reason::Allocation));
        let state = QueueState {
            limits,
            waiting: room()?,
            spare: room()?,
            #[cfg(unix)]
            parts: Parts::default(),
            progress: SendProgress::default(),
            error: None,
            drain: None,
            closing: false,
            waker: None,
            #[cfg(linux_kernel)]
            loans: None,
            _charge: charge,
        };
        let queue = crate::sync::try_arc(Queue(Mutex::new(state))).map_err(|_| refuse(Reason::Allocation))?;
        Ok(Self(queue))
    }

    /// Lets the queue of `socket` select zero-copy sends, as its limits say. The kernel copies such
    /// a send to a peer on a loopback address, so that stream keeps copy sends.
    #[cfg(linux_kernel)]
    pub(crate) fn lend(&self, socket: &PlainFd) {
        let mut state = self.0.lock();
        let state = &mut *state;
        let large = &mut state.limits.zero_copy_bytes_min;
        *large = large.filter(|_| peer_addr(socket).is_ok_and(|peer| !peer.ip().to_canonical().is_loopback()));
        state.loans = large.map(|_| Loans {
            socket: PlainFd::clone(socket),
            waiting: 0,
            last: None,
            released: [0; 2],
            detachment: None,
        });
    }

    /// Admits `lease` to the send queue of the stream `socket`, as [`Driver::admit`] does.
    pub(crate) fn admit(
        &self,
        driver: &mut Driver,
        socket: &PlainFd,
        write: &mut Direction,
        mut lease: Lease,
    ) -> Result<u64, Refused<Lease>> {
        self.admit_vectored(driver, socket, write, core::slice::from_mut(&mut lease))
            .map_err(|refused| refused.map(|_| lease))
    }

    /// Admits `leases` to the send queue of the stream `socket`, whose write direction is `write`, as
    /// [`Driver::admit_vectored`] does. With no drain, the bytes that the socket does not take in this
    /// call start one with `driver` as its home.
    pub(crate) fn admit_vectored(
        &self,
        driver: &mut Driver,
        socket: &PlainFd,
        write: &mut Direction,
        leases: &mut [Lease],
    ) -> Result<u64, Refused<usize>> {
        let queue = &self.0;
        // The checks of the direction and of the driver can drop the leases of other operations, and the
        // destructor of a lease can read the queue. So neither a check nor a drop of a lease holds the lock.
        let free = write.settle();
        let opens = driver.can_open();
        let mut state = queue.lock();
        let drains = state.drain.is_some();
        if let Err(reason) = state.admits().and(free).and(if drains { Ok(()) } else { opens }) {
            return Err(tcp::refuse_leases(reason, leases));
        }
        let limits = state.limits;
        // Only the write half admits, so with no drain nothing else changes the progress.
        #[cfg(unix)]
        let (gone, error) = if !drains && driver.control.is_none() && socket.medium == Medium::Stream {
            let path = (socket.as_raw_fd(), socket.path(Kind::Queued, false));
            #[cfg(linux_kernel)]
            let before = state.progress.accepted;
            let sent = tcp::send_at_once(path, &mut state.progress, limits, leases);
            #[cfg(linux_kernel)]
            socket.moved(Half::Write, state.progress.accepted - before);
            sent
        } else {
            (0, None)
        };
        #[cfg(not(unix))]
        let (gone, error) = (0, None);
        let (room, end) = state.progress.fit(limits, &leases[gone..]);
        let taken = gone + room;
        let queues = end > state.progress.admitted;
        state.progress.admitted = end;
        if error.is_some() {
            state.error = error;
        } else if drains {
            // The drain takes the regions at the end of its send of the kernel.
            state.progress.regions += state.waiting.take(&mut leases[gone..taken]);
        } else if queues {
            let mut regions = mem::replace(&mut state.spare, Regions::with_capacity(0));
            state.progress.regions = regions.take(&mut leases[gone..taken]);
            drop(state);
            let front = (Front::new(regions, limits), Arc::clone(queue));
            let drain = driver.start_drain(socket, front);
            state = queue.lock();
            state.drain = Some(drain.expect("the driver has room for the drain"));
        }
        drop(state);
        leases[..taken].fill_with(Lease::default);
        if taken == leases.len() {
            Ok(end)
        } else {
            Refused::err(Reason::Full, taken)
        }
    }

    /// Admits `range` to the send queue of the stream `socket`, as [`admit`](Self::admit) admits a
    /// lease.
    #[cfg(unix)]
    pub(crate) fn admit_file(
        &self,
        driver: &mut Driver,
        socket: &PlainFd,
        write: &mut Direction,
        range: FileRange,
    ) -> Result<u64, Refused<FileRange>> {
        self.admit_part(driver, socket, write, Part::File(range))
            .map_err(|refused| refused.map(|part| part.into_range().expect("a refusal gives the part back")))
    }

    /// Admits `part` to the send queue of the stream `socket`, as [`admit`](Self::admit) admits a
    /// lease. Each driver of a runtime has the same blocking service, so the home of the drain has
    /// the service of `driver`.
    #[cfg(unix)]
    pub(super) fn admit_part(
        &self,
        driver: &mut Driver,
        socket: &PlainFd,
        write: &mut Direction,
        part: Part,
    ) -> Result<u64, Refused<Part>> {
        let (queue, len, in_file) = (&self.0, part.len(), part.in_file());
        let free = write.settle();
        let mut state = queue.lock();
        if let Err(reason) = free.and_then(|()| state.part_room(&part)) {
            return Refused::err(reason, part);
        }
        if in_file > 0 && driver.blocking.is_none() {
            return Refused::err(Reason::Blocking, part);
        }
        if len > 0 && !state.parts.made() {
            // A release of the charge can wake a task, so the memory comes outside the lock.
            let limits = state.limits;
            drop(state);
            let parts =
                charge(Parts::size(limits)).and_then(|charge| Parts::new(limits, charge).ok_or(Reason::Allocation));
            let parts = match parts {
                Ok(parts) => parts,
                Err(reason) => return Refused::err(reason, part),
            };
            state = queue.lock();
            state.parts = parts;
        }
        // Only the write half admits, but the drain can fail outside the lock.
        let end = match state.part_room(&part) {
            Ok(end) => end,
            Err(reason) => return Refused::err(reason, part),
        };
        if len == 0 {
            return Ok(end);
        }
        if state.drain.is_some() {
            state.parts.push(end - len, part);
        } else {
            let regions = mem::replace(&mut state.spare, Regions::with_capacity(0));
            let limits = state.limits;
            drop(state);
            let front = Front {
                part: Some(PartSend::new(part)),
                ..Front::new(regions, limits)
            };
            let started = driver.start_drain(socket, (front, Arc::clone(queue)));
            state = queue.lock();
            match started {
                Ok(drain) => state.drain = Some(drain),
                Err(refused) => {
                    let reason = refused.reason();
                    let (Front { regions, part, .. }, _) = refused.into_inner();
                    state.spare = regions;
                    let part = part.map(PartSend::into_part);
                    return Refused::err(reason, part.expect("a refused drain keeps the part it received"));
                }
            }
        }
        state.progress.admit_part(in_file, end);
        Ok(end)
    }

    /// The progress of the send queue.
    pub(crate) fn accepted(&self) -> Accepted {
        let state = self.0.lock();
        let [zero_copy_bytes, copied_bytes] = cfg_select! {
            linux_kernel => state.loans.as_ref().map_or([0; 2], |loans| loans.released),
            _ => [0; 2],
        };
        Accepted {
            bytes: state.progress.accepted,
            zero_copy_bytes,
            copied_bytes,
            error: state.error.map(io::Error::from_raw_os_error),
        }
    }

    /// Polls for room or acceptance on the worker of the caller.
    pub(crate) fn poll(&self, want: Want, cx: &Context<'_>) -> Poll<io::Result<()>> {
        self.0
            .poll(cx, |state| state.progress.ready(state.limits, want, state.error))
    }

    /// Whether the send queue holds bytes, so no other send of the stream starts. After a send
    /// error of the queue, another send starts, and the kernel gives it the error.
    pub(crate) fn queued(&self) -> bool {
        let state = self.0.lock();
        state.progress.regions > 0 && state.error.is_none()
    }
}

impl Drop for QueueHandle {
    fn drop(&mut self) {
        self.0.close();
        #[cfg(linux_kernel)]
        self.0.lock().detach();
    }
}

/// Applies one completion to the movable send queue. The drain keeps the unsent prefix
/// ahead of later admissions, and gives each region that went to `keep`. At close or failure it
/// releases all remaining leases.
pub(super) fn drained(held: &mut Held, result: i32, keep: impl FnMut(Lease)) -> bool {
    let Payload::Queued { front, queue } = &mut held.payload else {
        return false;
    };
    // Only this operation owns its front. The destructor of a lease or a file can read the queue.
    let sent = usize::try_from(result).unwrap_or(0);
    let (ended, in_file) = front.advance(sent, keep);
    let mut state = queue.lock();
    state.progress.regions -= ended;
    state.progress.accepted += sent as u64;
    state.progress.files -= in_file;
    if result < 0 {
        state.error = Some(result.saturating_neg());
    } else if held.cancelled {
        state.error = Some(ECANCELED);
    }
    let ends = state.closing || state.error.is_some();
    let again = !ends && front.refill(&mut state);
    let mut left = None;
    if !again {
        state.drain = None;
        let regions = mem::replace(&mut front.regions, Regions::with_capacity(0));
        if ends {
            left = Some((
                regions,
                mem::replace(&mut state.waiting, Regions::with_capacity(0)),
                #[cfg(unix)]
                (front.part.take(), mem::take(&mut state.parts)),
            ));
        } else {
            state.spare = regions;
        }
        #[cfg(linux_kernel)]
        state.detach();
    }
    let waker = state.waker.take();
    drop(state);
    drop(left);
    if let Some(waker) = waker {
        waker.wake();
    }
    again
}

/// An operation of a movable file or directory, or on a path, which no direction orders: its
/// future owns it. A drop of the future ends the interest, and asks for a cancel when the
/// operation asks for one at a drop, as for the driver: a read, or an open that changes nothing.
#[derive(Debug)]
pub(crate) struct Single(Completion);

impl Single {
    /// The identity of the operation.
    pub(crate) fn id(&self) -> super::OperationId {
        self.0.id()
    }

    /// Asks the home of the operation to cancel it.
    pub(crate) fn cancel(&self) {
        self.0.cancel(Cause::Consumer);
    }

    /// Polls the operation: makes its output with `output` from its result and its resources.
    pub(crate) fn poll<T>(
        &mut self,
        cx: &mut Context<'_>,
        output: fn(i32, &mut Held) -> Option<T>,
    ) -> Poll<Result<Option<T>, Gone>> {
        self.0
            .poll_with(Consumer::Any, cx, |result, held, _| output(result, held))
    }
}

impl From<Completion> for Single {
    fn from(completion: Completion) -> Self {
        Self(completion)
    }
}

/// The parts of a movable stream that its close takes: its socket, its two directions, and its send
/// queue. A refused close gives them back.
pub(crate) type CloseParts = (PlainFd, Direction, Direction, Option<QueueHandle>);

/// One direction of a movable resource: the read direction or the write direction of a stream, or
/// the accepts of a listener. It is also the place of an operation that has no resource yet, such
/// as a connect.
#[derive(Debug, Default)]
pub(crate) struct Direction {
    /// The last operation of the direction, until a consumer takes its result.
    tail: Option<Tail>,
    /// The state of the direction, when the operations before left one.
    chain: Option<Box<Chain>>,
}

impl Direction {
    /// Whether the direction holds no operation, and no state for a later one.
    #[cfg(ktls_io)]
    pub(crate) const fn is_free(&self) -> bool {
        self.tail.is_none() && self.chain.is_none()
    }

    /// Takes the end of each send whose future dropped, as the next send of the direction does, so that the
    /// send queue or the keys of kernel TLS can have the direction. [`Reason::Busy`] while a send runs, and
    /// [`Reason::Failed`] after one that failed the direction.
    pub(crate) fn settle(&mut self) -> Result<(), Reason> {
        if self.tail.is_some() {
            if self.chain.is_none() {
                self.chain = Some(chain()?);
            }
            if let Some(chain) = &mut self.chain {
                chain.before[0] = self.tail.take();
                chain.settle(&Context::from_waker(Waker::noop()), false);
                self.tail = chain.before[0].take();
            }
        }
        match &self.chain {
            _ if self.tail.is_some() => Err(Reason::Busy),
            Some(chain) if !chain.flow.sends() => Err(Reason::Failed),
            _ => Ok(()),
        }
    }

    /// Starts a receive into `buffer` on `socket`, with `driver` as its home.
    pub(crate) fn recv(&mut self, driver: &mut Driver, fd: &PlainFd, buffer: Backing) -> Result<(), Refused<Backing>> {
        // Ordering: `Relaxed`: a hint, which the receive before this one on the direction set.
        let poll_first = fd.empty.load(Ordering::Relaxed);
        self.begin(driver, fd, (Kind::Recv, 1), buffer, |buffer, held| {
            held.loan = Some(WriteLoan::new(buffer));
            held.poll_first = poll_first;
        })
    }

    /// Whether a receive of `fd` calls the socket with no wait and waits for its readiness, with no
    /// operation: an idle read direction of a socket in the readiness queue of a pool.
    #[cfg(linux_kernel)]
    #[inline]
    pub(crate) fn waits_ready(&self, driver: &Driver, fd: &PlainFd) -> bool {
        self.tail.is_none() && self.chain.is_none() && fd.waits_ready(driver)
    }

    /// Starts a send of `lease` on `socket`, with `driver` as its home: one send of the kernel
    /// ([`Kind::Send`]), or each byte of the lease ([`Kind::SendAll`]). A stream that takes each
    /// byte of an idle direction with no wait ends the send in this call: it gives the output of
    /// the send, and the driver records no operation. A part of the bytes ends a
    /// [`Kind::Send`] at once too, as an operation, so that a drop of its future owes that count as
    /// a short send does. The operation of a [`Kind::SendAll`] sends the rest. An error of the
    /// stream ends each kind in the same way: a second call can give another error. A refusal sent no
    /// byte.
    #[inline]
    pub(crate) fn send(
        &mut self,
        driver: &mut Driver,
        fd: &PlainFd,
        lease: Lease,
        kind: Kind,
    ) -> Result<Option<(io::Result<usize>, Lease)>, Refused<Lease>> {
        #[cfg(unix)]
        let tried = if self.calls_now(driver) && fd.medium == Medium::Stream {
            if let Err(reason) = driver.can_open() {
                return Refused::err(reason, lease);
            }
            let bytes = lease.bytes();
            // At most `i32::MAX` bytes, so that the count fits the result of an operation.
            let len = i32::try_from(bytes.len()).unwrap_or(i32::MAX).cast_unsigned();
            let send = fd
                .path(kind, false)
                .send(Sqe::send(fd.as_raw_fd(), bytes.as_ptr(), len));
            let called = super::poller::send_now(&send);
            #[cfg(linux_kernel)]
            fd.moved(Half::Write, called.unwrap_or(Ok(0)).unwrap_or(0));
            match called {
                Some(Ok(sent)) if sent > 0 && sent.cast_unsigned() as usize == bytes.len() => {
                    return Ok(Some((Ok(bytes.len()), lease)));
                }
                Some(Ok(sent)) => sent,
                Some(Err(errno)) => -errno,
                None => 0,
            }
        } else {
            0
        };
        #[cfg(not(unix))]
        let tried = 0;
        self.begin(driver, fd, (kind, 1), lease, |lease, held| {
            held.payload = Payload::Lease(lease);
            match usize::try_from(tried) {
                Ok(sent) if kind == Kind::SendAll => held.copied = sent,
                _ => held.tried = tried,
            }
        })
        .map(|()| None)
    }

    /// Whether an operation of this direction can call its socket at once: no earlier operation
    /// left a state, and the delivery of `driver` is not controlled.
    #[cfg(unix)]
    fn calls_now(&self, driver: &Driver) -> bool {
        self.tail.is_none() && self.chain.is_none() && driver.control.is_none()
    }

    /// Sends the bytes of `slices` on the stream `fd` from the memory of the caller, as
    /// [`Driver::send_now`] does.
    #[cfg(all(unix, adapter_io))]
    pub(crate) fn send_slices(
        &self,
        driver: &Driver,
        fd: &PlainFd,
        slices: &[io::IoSlice<'_>],
    ) -> Option<io::Result<usize>> {
        if !self.calls_now(driver) {
            return None;
        }
        let sent = tcp::send_slices(fd.as_raw_fd(), fd.path(Kind::Vectored, false), slices)?;
        #[cfg(linux_kernel)]
        fd.moved(Half::Write, sent.unwrap_or(0));
        Some(sent.map_err(io::Error::from_raw_os_error))
    }

    /// Starts a send of the bytes of `regions` in order, in one operation, on `socket`, with
    /// `driver` as its home.
    pub(crate) fn send_vectored(
        &mut self,
        driver: &mut Driver,
        fd: &PlainFd,
        regions: Regions,
    ) -> Result<(), Refused<Regions>> {
        self.begin(driver, fd, (Kind::Vectored, 1), regions, |regions, held| {
            held.payload = Payload::Regions(regions);
        })
    }

    /// Starts the end of the write side of the stream `socket`, after the sends before it, with
    /// `driver` as its home.
    pub(crate) fn shutdown_write(&mut self, driver: &mut Driver, fd: &PlainFd) -> Result<(), Refused<()>> {
        self.begin(driver, fd, (Kind::Shutdown, 1), (), |(), _| ())
    }

    /// Takes over the operation that the direction keeps: a selected receive whose future dropped
    /// with no cancel, or the operation of a poll form ([`Direction::keep`]), at its own home, with
    /// no submission and no driver. The caller is its consumer. Gives `false` when the direction
    /// keeps no such operation.
    pub(crate) fn resume_kept(&mut self, kind: Kind) -> bool {
        self.tail
            .as_mut()
            .is_some_and(|tail| tail.kind == kind && mem::take(&mut tail.kept))
    }

    /// Starts a receive on `socket` into a buffer that the kernel selects from the provided
    /// buffers of `driver`, its home. Refuses with [`Reason::Buffers`] when that driver has none.
    /// The caller first asks [`Direction::resume_kept`].
    pub(crate) fn recv_selected(&mut self, driver: &mut Driver, fd: &PlainFd) -> Result<(), Refused<()>> {
        self.begin(driver, fd, (Kind::Selected, 1), (), |(), _| ())
    }

    /// Starts an accept on the listening `socket`, with `driver` as its home.
    pub(crate) fn accept(&mut self, driver: &mut Driver, fd: &PlainFd) -> Result<(), Refused<()>> {
        self.begin(driver, fd, (Kind::Accept, 1), (), |(), held| {
            held.payload = Payload::socket(SockAddrStorage::default(), SockAddrStorage::LEN);
        })
    }

    /// Starts a receive of one datagram into `buffer` on the UDP socket `fd`, with `driver` as its
    /// home.
    pub(crate) fn recv_from(
        &mut self,
        driver: &mut Driver,
        fd: &PlainFd,
        buffer: Backing,
    ) -> Result<(), Refused<Backing>> {
        self.begin(driver, fd, (Kind::RecvFrom, 1), buffer, super::udp::fill_receive)
    }

    /// Starts a selected UDP receive on this worker. Its buffer returns to this worker's pool.
    pub(crate) fn recv_selected_from(&mut self, driver: &mut Driver, fd: &PlainFd) -> Result<(), Refused<()>> {
        self.begin(driver, fd, (Kind::RecvSelectedFrom, 1), (), super::udp::fill_selected)
    }

    /// Starts a send of `datagram` on the UDP socket `fd`, with `driver` as its home. A socket that
    /// takes the datagram with no wait, or refuses it, ends the send in this call, as for
    /// [`Direction::send`].
    pub(crate) fn send_to(
        &mut self,
        driver: &mut Driver,
        fd: &PlainFd,
        datagram: Datagram,
    ) -> Result<Option<(io::Result<usize>, Datagram)>, Refused<Datagram>> {
        #[cfg(unix)]
        if self.calls_now(driver)
            && let Some(sent) = super::udp::send_now(fd.as_raw_fd(), &datagram)
        {
            return Ok(Some((sent, datagram)));
        }
        self.begin(driver, fd, (Kind::SendTo, 1), datagram, super::udp::fill_send)
            .map(|()| None)
    }

    /// Starts a send of the datagrams of `datagrams` on the UDP socket `fd`, one linked entry for
    /// each, with `driver` as its home.
    pub(crate) fn send_batch(
        &mut self,
        driver: &mut Driver,
        fd: &PlainFd,
        datagrams: Datagrams,
    ) -> Result<(), Refused<Datagrams>> {
        let entries = super::udp::batch_entries(&datagrams);
        self.begin(driver, fd, (Kind::SendBatch, entries), datagrams, |datagrams, held| {
            held.payload = super::udp::batch(super::udp::Batch::Send(datagrams));
        })
    }

    /// Starts an operation of `kind` in this direction, of `entries` entries of the queue, with the
    /// resources that `fill` makes from `value`. The operation takes the state of the direction,
    /// and the earlier operation whose result no future took. A refusal changes nothing.
    fn begin<P>(
        &mut self,
        driver: &mut Driver,
        fd: &PlainFd,
        (kind, entries): (Kind, u32),
        value: P,
        fill: impl FnOnce(P, &mut Held),
    ) -> Result<(), Refused<P>> {
        if kind.needs_pool() && driver.selected.is_none() {
            return Refused::err(Reason::Buffers, value);
        }
        // The memory comes before the slot, so the home makes the resources with no refusal.
        let fresh = if self.tail.is_some() && self.chain.is_none() {
            match chain() {
                Ok(chain) => Some(chain),
                Err(reason) => return Refused::err(reason, value),
            }
        } else {
            None
        };
        let completion = driver.begin_plain(kind, entries, value, |value, held| {
            let chain = self.chain.take().or(fresh).map(|mut chain| {
                chain.before[0] = self.tail.take();
                // A receive or an accept with no future gets a cancel, as at a drop of its future.
                if let Some(earlier) = &chain.before[0]
                    && !earlier.kind.writes()
                {
                    earlier.completion.cancel(Cause::Consumer);
                }
                chain
            });
            held.plain = Some(Plain::new(PlainFd::clone(fd), chain));
            fill(value, held);
        })?;
        self.tail = Some(Tail::new(completion, kind));
        Ok(())
    }

    /// Starts the close of the resource of `socket`, with `driver` as its home: `read` and `write`
    /// are its directions, and a listener gives an empty second one. The close cancels each of
    /// their operations and ends after each one ended. Gives the place of the close. A refusal gives
    /// each part back, and changes nothing.
    pub(crate) fn close(
        driver: &mut Driver,
        (fd, read, write, queue): CloseParts,
    ) -> Result<Self, Refused<CloseParts>> {
        let tails = read.tail.is_some() || write.tail.is_some() || queue.is_some();
        let fresh = if tails && read.chain.is_none() && write.chain.is_none() {
            match chain() {
                Ok(chain) => Some(chain),
                Err(reason) => {
                    return Refused::err(reason, (fd, read, write, queue));
                }
            }
        } else {
            None
        };
        let parts = (fd, read, write, queue);
        let completion = driver.begin_plain(Kind::Close, 0, parts, |(fd, mut read, mut write, queue), held| {
            let mut chain = match (read.chain.take(), write.chain.take()) {
                (Some(mut chain), Some(mut other)) => {
                    chain.flow.inherit(&mut other.flow, Kind::Send);
                    Some(chain)
                }
                (chain, other) => chain.or(other).or(fresh),
            };
            if let Some(chain) = &mut chain {
                chain.before = [read.tail.take(), write.tail.take()];
                for tail in chain.before.iter().flatten() {
                    tail.completion.cancel(Cause::Close);
                }
                // The close cancels the drain of the send queue and waits for its end.
                if let Some(QueueHandle(queue)) = &queue {
                    queue.close();
                }
                chain.queue = queue;
            }
            held.plain = Some(Plain::new(fd, chain));
        })?;
        Ok(Self::of(completion, Kind::Close))
    }

    /// The place of the operation of `completion`, which has no resource.
    const fn of(completion: Completion, kind: Kind) -> Self {
        Self {
            tail: Some(Tail::new(completion, kind)),
            chain: None,
        }
    }

    /// Polls the operation of the direction for the future that borrows it: makes its output with
    /// `output` from its result and its resources, and keeps the state that it leaves. An operation
    /// that ended before its start gives back the earlier operation, which the direction keeps
    /// again. A direction with no operation gives [`Gone`].
    pub(crate) fn poll<T>(
        &mut self,
        cx: &mut Context<'_>,
        output: fn(i32, &mut Held) -> Option<T>,
    ) -> Poll<Result<Option<T>, Gone>> {
        let Some(tail) = &mut self.tail else {
            return Poll::Ready(Err(Gone));
        };
        let (kind, id) = (tail.kind, tail.completion.id().op);
        let taken = ready!(tail.completion.poll_with(Consumer::Any, cx, |result, held, _| {
            let chain = held.plain.as_mut().and_then(|plain| plain.chain.take());
            // A receive that did not fill its buffer likely emptied the socket.
            if kind == Kind::Recv
                && let (Some(loan), Some(plain)) = (&held.loan, &held.plain)
            {
                let short = usize::try_from(result).is_ok_and(|count| count > 0 && count < loan.capacity());
                // Ordering: `Relaxed`: a hint for the next receive of the direction.
                plain.fd.empty.store(short, Ordering::Relaxed);
            }
            (chain, output(result, held))
        }));
        self.tail = None;
        Poll::Ready(taken.map(|(chain, output)| {
            if let Some(mut chain) = chain {
                self.tail = chain.before[0].take();
                chain.flow.taken(kind, id);
                if !chain.flow.is_clear() {
                    self.chain = Some(chain);
                }
            }
            output
        }))
    }

    /// Asks the home of the operation of the direction to cancel it. The direction keeps the
    /// operation, and a consumer later takes its result.
    pub(crate) fn cancel(&self) {
        if let Some(tail) = &self.tail {
            tail.completion.cancel(Cause::Consumer);
        }
    }

    /// The future of the operation of the direction dropped, and it asked for a cancel when
    /// `cancelled` holds. A selected receive with no cancel runs on, and the next selected receive
    /// takes it over. Each other receive, an accept, or a connect gets a cancel, and a send or a
    /// spawn runs on.
    pub(crate) fn forgo(&mut self, cancelled: bool) {
        if let Some(tail) = &mut self.tail
            && !tail.kind.writes()
            && !tail.kind.runs_alone()
        {
            if tail.kind == Kind::Selected && !cancelled {
                tail.kept = true;
            } else {
                tail.completion.cancel(Cause::Consumer);
            }
        }
    }

    /// Keeps the operation of the direction, with no cancel, for the next poll of a poll form.
    pub(crate) fn keep(&mut self) {
        if let Some(tail) = &mut self.tail {
            tail.kept = true;
        }
    }

    /// The identity of the operation of the direction, until a consumer takes its result.
    pub(crate) fn id(&self) -> Option<super::OperationId> {
        self.tail.as_ref().map(|tail| tail.completion.id())
    }
}

/// The output of a plain accept, connect, or bind: the socket that the operation made, which no
/// driver owns, and the address that its resources hold. That is the peer of an accept, the target
/// of a connect, or the local address of a bind.
pub(crate) fn socket(result: i32, held: &mut Held) -> Option<io::Result<(PlainFd, SocketAddr)>> {
    made_socket(result, held, Medium::Stream)
}

/// The output of a plain UDP bind: the socket, which no driver owns, and its local address.
pub(crate) fn udp_socket(result: i32, held: &mut Held) -> Option<io::Result<(PlainFd, SocketAddr)>> {
    made_socket(result, held, Medium::Udp)
}

/// The output of an operation that made a socket of `medium`, and the address of its resources.
fn made_socket(result: i32, held: &mut Held, medium: Medium) -> Option<io::Result<(PlainFd, SocketAddr)>> {
    Some(tcp::count(result).and_then(|_| {
        let Payload::Socket(arrival) = &mut held.payload else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        let address = arrival.peer.to_socket_addr(arrival.peer_len);
        let address = address.ok_or(io::ErrorKind::InvalidData)?;
        Ok((arrived(arrival, medium)?, address))
    }))
}

/// The movable socket of `medium` that `arrival` has.
fn arrived(arrival: &mut Arrival, medium: Medium) -> io::Result<PlainFd> {
    let socket = arrival.connection.take().ok_or(io::ErrorKind::InvalidData)?;
    let room = Room::of(arrival.ticket.take()).map_err(unroomed)?;
    Ok(room.fill(socket, medium, None))
}

/// The output of a plain accept of an IPC listener: the connection, which no driver owns. The
/// address of a Unix-domain peer names no process, so the output gives none.
#[cfg(unix)]
pub(crate) fn connection(result: i32, held: &mut Held) -> Option<io::Result<PlainFd>> {
    Some(tcp::count(result).and_then(|_| match &mut held.payload {
        Payload::Socket(arrival) => arrived(arrival, Medium::Stream),
        _ => Err(io::ErrorKind::InvalidData.into()),
    }))
}

/// The output of a plain IPC bind or connect: the socket that the operation made, which no
/// driver owns, with the lock of a listener.
#[cfg(unix)]
pub(crate) fn made(result: i32, held: &mut Held) -> Option<io::Result<PlainFd>> {
    Some(tcp::count(result).and_then(|_| {
        let Payload::Made { socket, lock } = mem::take(&mut held.payload) else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        let room = Room::new().map_err(unroomed)?;
        Ok(room.fill(socket, Medium::Stream, lock))
    }))
}

/// The output of a plain IPC bind or connect on Windows: the pipe instance or client that the
/// operation made, which no driver owns, and what a listener keeps for its next instances.
#[cfg(target_os = "windows")]
pub(crate) fn made(result: i32, held: &mut Held) -> Option<io::Result<(PlainFd, Option<Box<super::ipc::Listening>>)>> {
    Some(tcp::count(result).and_then(|_| {
        let Payload::Made { socket, listening } = mem::take(&mut held.payload) else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        Ok((Room::new().map_err(unroomed)?.pipe(socket), listening))
    }))
}

/// The output of a plain accept of a pipe listener on Windows: the instance of the accept, which
/// has its client now. The stream takes it, and the listener then makes its next accept on its
/// next instance.
#[cfg(target_os = "windows")]
pub(crate) fn connection(result: i32, held: &mut Held) -> Option<io::Result<PlainFd>> {
    Some(tcp::count(result).and_then(|_| {
        let plain = held.plain.as_ref().ok_or(io::ErrorKind::InvalidData)?;
        plain.fd.taken.store(true, Ordering::Relaxed);
        Ok(PlainFd::clone(&plain.fd))
    }))
}

/// The OS identity of the peer of the IPC stream `socket` on Windows, as [`Driver::ipc_peer`]
/// gives it. An accepted stream keeps the user of its client in `user` after the first read of it.
#[cfg(target_os = "windows")]
pub(crate) fn ipc_peer(socket: &PlainFd, user: Option<&std::sync::OnceLock<super::Sid>>) -> io::Result<super::Peer> {
    match &socket.fd {
        Fd::File(pipe) => super::ipc::plain_peer(&pipe.file, user),
        Fd::Socket(_) => Err(io::ErrorKind::InvalidInput.into()),
    }
}

/// The output of the open of a movable file or directory: its descriptor, which no driver owns,
/// and the alignment of its direct I/O. Its memory comes from the budget of the owner of this
/// thread, and a refusal closes the descriptor with the error of [`unroomed`].
pub(crate) fn opened_file(result: i32, held: &mut Held) -> Option<io::Result<(PlainFd, Option<super::Alignment>)>> {
    Some(super::file::movable_opened(result, held).and_then(|(fd, alignment)| {
        let room = Room::new().map_err(unroomed)?;
        Ok((room.fill(fd, Medium::File, None), alignment))
    }))
}

/// What the home does next with an operation on a plain descriptor.
enum Step {
    /// An earlier operation of its direction still runs.
    Wait,
    /// The operation ends with this result and no submission.
    End(i32),
    /// The operation needs its submission on this descriptor, by this path.
    Submit(i32, tcp::Path),
}

/// The next step of the operation of `kind` with the resources `held`, after it took the result
/// of each earlier operation that ended. The ring of the home waits for the readiness of a pipe
/// first when `polls` holds.
fn step(held: &mut Held, kind: Kind, polls: bool, cx: &Context<'_>, copied: &mut u64) -> Step {
    let Some(plain) = &mut held.plain else {
        return Step::End(-ECANCELED);
    };
    // The first try of a send ended it in its call (`Direction::send`).
    if held.tried != 0 {
        return Step::End(held.tried);
    }
    // A movable file closes when each of its operations ended, at each home.
    if kind == Kind::Close && plain.fd.poll_idle(cx).is_pending() {
        return Step::Wait;
    }
    let mut chain = plain.chain.take();
    if let Some(waiting) = &mut chain
        && !waiting.settle(cx, kind == Kind::Close)
    {
        plain.chain = chain;
        return Step::Wait;
    }
    if kind == Kind::Close {
        let closed = match &chain {
            Some(chain) => chain.flow.closed(),
            None => Directions::default().closed(),
        };
        #[cfg(linux_kernel)]
        let closed = tcp::Closed {
            pending_releases: chain
                .as_ref()
                .and_then(|chain| chain.queue.as_ref()?.0.lock().loans.as_ref().map(|loans| loans.waiting))
                .unwrap_or(0),
            ..closed
        };
        held.closed = Some(closed);
        // The descriptor closes here: each operation of the resource ended and dropped its hold.
        // The data and the connections that no operation took drop with the chain.
        held.plain = None;
        return Step::End(0);
    }
    let result = chain.as_mut().and_then(|chain| chain.result(held, kind, copied));
    let Some(plain) = &mut held.plain else {
        return Step::End(-ECANCELED);
    };
    plain.chain = chain;
    result.map_or_else(
        || Step::Submit(plain.fd.number(), plain.fd.path(kind, polls)),
        Step::End,
    )
}

/// Receives into `loan` from the stream `fd` with no wait, on this thread. Gives the output of
/// the receive, or `None` when no data waits.
#[cfg(linux_kernel)]
#[inline]
pub(crate) fn recv_now(fd: &PlainFd, loan: &mut Option<WriteLoan<Backing>>) -> Option<tcp::ReceivedBytes> {
    let spare = loan.as_mut()?;
    // At most `i32::MAX` bytes, so that the count fits the result of an operation.
    let len = i32::try_from(spare.capacity()).unwrap_or(i32::MAX).cast_unsigned();
    let received = received_now(fd, &Sqe::recv(fd.as_raw_fd(), spare.as_mut_ptr(), len), spare)?;
    Some((received, loan.take()?.into_inner()))
}

/// Receives one datagram as [`recv_now`] receives bytes.
#[cfg(linux_kernel)]
pub(crate) fn recv_from_now(fd: &PlainFd, loan: &mut Option<WriteLoan<Backing>>) -> Option<super::udp::ReceivedFrom> {
    let spare = loan.as_mut()?;
    let mut message = super::udp::Message::default();
    let header = message.receive(spare.as_mut_ptr(), spare.capacity());
    let received = received_now(fd, &Sqe::recv_message(fd.as_raw_fd(), header, 0), spare)?;
    Some((
        received.and_then(|len| message.received(len)),
        loan.take()?.into_inner(),
    ))
}

/// Runs `receive`, which names the capacity of `loan`, on the socket `fd` with no wait. Gives the
/// count of its bytes, or its error, and `None` when no data waits (`EAGAIN`).
#[cfg(linux_kernel)]
#[expect(
    unsafe_code,
    reason = "the kernel wrote the bytes that the result counts into the loan"
)]
#[inline]
fn received_now(fd: &PlainFd, receive: &Sqe, loan: &mut WriteLoan<Backing>) -> Option<io::Result<usize>> {
    let received = match super::poller::call(receive, None) {
        Err(tcp::EAGAIN) => return None,
        result => tcp::count(result.unwrap_or_else(|errno| -errno)),
    };
    if let Ok(count) = received {
        // SAFETY: the call named the capacity of the loan, and the kernel wrote `count` bytes at
        // its start, at most that capacity.
        unsafe { loan.set_filled(count) };
    }
    fd.moved(Half::Read, *received.as_ref().unwrap_or(&0));
    if let Some(registration) = fd.registration.get() {
        // A short receive of a stream likely emptied it. A socket can hold the next datagram, and an
        // error can leave data in the socket, for which no later event comes: `EIO`, for a record of
        // kernel TLS that a plain receive does not take.
        let short = received.as_ref().is_ok_and(|&count| count < receive.len as usize);
        registration.received(fd.medium != Medium::Stream || !short);
    }
    Some(received)
}

/// The descriptor of the operation of `held` on a pipe end that no driver owns, for the next step
/// of its call on a ring that waits for the readiness of a pipe first (`Driver::step_pipes`).
#[cfg(linux_kernel)]
pub(super) fn pipe_fd(held: &Held) -> Option<RawFd> {
    held.plain
        .as_ref()
        .filter(|plain| plain.fd.medium == Medium::Pipe)
        .map(|plain| plain.fd.as_raw_fd())
}

impl Driver {
    /// Starts the drain of a movable send queue on `socket` at this home: one operation with no
    /// future, of `front`, which goes again after each send while something waits ([`drained`]).
    /// Gives its home and its operation, which a close cancels.
    #[cfg_attr(
        unix,
        expect(
            clippy::result_large_err,
            reason = "a refusal gives the queue its regions and its part back"
        )
    )]
    fn start_drain(
        &mut self,
        socket: &PlainFd,
        (front, queue): (Front, Arc<Queue>),
    ) -> Result<Drain, Refused<(Front, Arc<Queue>)>> {
        let completion = self.begin_plain(Kind::Queued, 1, (front, queue), |(front, queue), held| {
            held.plain = Some(Plain::new(PlainFd::clone(socket), None));
            held.payload = Payload::Queued { front, queue };
        })?;
        let drain = (Arc::clone(&self.shared), completion.id().op);
        // No future owns the drain: its end goes to the queue, through the abandoned rule.
        drop(completion);
        Ok(drain)
    }

    /// Records an operation of `kind` on a plain descriptor, with the resources that `fill` makes
    /// from `value`, and starts it, or makes it wait for the earlier operations of its chain. This
    /// driver is its home. Refuses with `value`, before `fill` runs, when the driver has no room.
    fn begin_plain<P>(
        &mut self,
        kind: Kind,
        entries: u32,
        value: P,
        fill: impl FnOnce(P, &mut Held),
    ) -> Result<Completion, Refused<P>> {
        let tag = Tag::new(None, kind);
        let id = self.open(tag, entries, value, fill)?;
        if !self.advance(id) {
            // At most one entry for each operation, so the capacity of the list holds it.
            self.following.push(id);
        }
        Ok(self.completion(id, false))
    }

    /// Moves the operation `id` forward: it takes the results of the earlier operations of its
    /// chain, and then it ends with the result that its direction holds, or the home submits it.
    /// Gives `false` while it waits: for an earlier operation, whose end wakes this driver, for the
    /// ticket of a connection, or for room in the queue, which the next turn gives.
    pub(super) fn advance(&mut self, id: OpId) -> bool {
        let Some(&Tag { kind, .. }) = self.table.resources(id) else {
            return true;
        };
        let Some(slot) = self.shared.entries.get(id.index()) else {
            return true;
        };
        let polls = self.resources.waits_for_pipes();
        let (cx, copied) = (Context::from_waker(&self.waker), &mut self.copied);
        let mut next = Step::Wait;
        slot.update(id, |held| {
            if let Some(held) = held {
                next = step(held, kind, polls, &cx, copied);
            }
        });
        match next {
            Step::Wait => false,
            Step::End(result) => {
                self.complete_now(id, result);
                true
            }
            #[cfg(linux_kernel)]
            Step::Submit(fd, _) if kind == Kind::Queued && self.room(1) && self.lend(id, fd) => true,
            Step::Submit(fd, path) if kind == Kind::Accept => self.submit_accept(id, fd, path, None),
            Step::Submit(fd, path) => self.submit_entry(id, kind, fd, path, None),
        }
    }

    /// Submits the next send of the drain `id` on `fd` as a zero-copy send, when its queue selects
    /// one and the driver has a ring, more than half of its operation slots, and the memory of the
    /// release. The caller made room for the entry. Else it gives `false` and changes nothing.
    #[cfg(linux_kernel)]
    #[expect(unsafe_code, reason = "the kernel uses the regions until the release notice")]
    fn lend(&mut self, id: OpId, fd: i32) -> bool {
        let Some(ring) = self.queue.as_ring() else {
            return false;
        };
        let able = self.report.probed().contains(super::Feature::ZeroCopySend) && self.table.mostly_free();
        let mut lent = None;
        self.hold(id, |held| {
            if let Payload::Queued { front, queue } = &held.payload
                && able
                && front.large.is_some_and(|min| front.regions.total() >= min.get())
                && queue.lends(&self.shared)
            {
                let form = match front.regions.leases() {
                    [one] => Form::scalar(one.bytes(), Some(ring)),
                    _ => Form::Message,
                };
                lent = Lent::new(front, queue, id).map(|lent| (lent, form));
            }
        });
        let Some((lent, form)) = lent else {
            return false;
        };
        let tag = Tag {
            form: Some(form),
            ..Tag::new(None, Kind::Queued)
        };
        let Some(loan) = super::begin(&mut self.table, &self.shared, tag, Shape::Notice) else {
            return false;
        };
        self.shared.entries[loan.index()].start(loan).fill().payload = Payload::Lent(lent);
        // No future owns the release.
        let _live = self.table.end_interest(loan);
        let mut entry = Sqe::nop();
        self.hold(id, |held| {
            if let Payload::Queued { front, .. } = &mut held.payload {
                front.loan = Some(loan);
                entry = form.regions(fd, &mut front.regions);
            }
        });
        // SAFETY: the drain keeps the regions and their message until the result of the send, and
        // then the release slot keeps those that went until the notice. The slot holds the queue,
        // and that holds the socket. The caller made room.
        unsafe { self.push_made(loan, entry) };
        true
    }

    /// Applies the result of the zero-copy send with the release slot `loan`: the regions that went
    /// stay in that slot until the notice, and the drain goes on.
    #[cfg(linux_kernel)]
    pub(super) fn lent(&mut self, loan: OpId, event: Event) {
        let (mut drain, mut again) = (loan, false);
        let refused = zero_copy::refused(event.result);
        let result = if refused { 0 } else { event.result };
        self.hold(loan, |slot| {
            let Payload::Lent(lent) = &mut slot.payload else {
                return;
            };
            slot.copied = usize::try_from(result).unwrap_or(0);
            drain = lent.drain;
            let mut state = lent.queue.lock();
            if refused {
                state.limits.zero_copy_bytes_min = None;
            }
            if let Some(loans) = state.loans.as_mut().filter(|_| event.more) {
                loans.waiting += 1;
                // The notice of a send that took no byte, such as a cancelled one, waits for no peer.
                if result > 0 {
                    loans.last = Some((Arc::clone(&self.shared), loan));
                }
            }
            let large = state.limits.zero_copy_bytes_min;
            drop(state);
            self.hold(drain, |held| {
                if let Payload::Queued { front, .. } = &mut held.payload {
                    (front.loan, front.large) = (None, large);
                }
                if let Some(plain) = &held.plain {
                    plain.moved(Half::Write, result);
                }
                again = drained(held, result, |lease| lent.leases.push(lease));
            });
        });
        if !event.more {
            zero_copy::released(&self.shared, &mut self.table, loan, SendUsage::NoNotice);
        }
        if again {
            // At most one entry for each operation, so the capacity of the list holds it.
            self.following.push(drain);
        } else if let Outcome::Abandoned(ended) = self.table.complete(drain.user_data(), Event { result, more: false })
        {
            hook!(emit(crate::hook::Event::Complete {
                operation: super::OperationId {
                    driver: self.shared.driver,
                    op: drain
                }
            }));
            self.claimed(drain, ended);
        }
    }

    /// Binds a new TCP socket that no driver owns to `address` with `options`, and listens on it,
    /// as [`Driver::bind`] does. [`socket`] gives its output.
    pub(crate) fn bind_plain(&mut self, address: SocketAddr, options: TcpOptions) -> Result<Direction, Refused<()>> {
        let first = self.resources.first_send();
        self.bind_now(address, |address| tcp::listening(address, options, first))
    }

    /// Binds a new UDP socket that no driver owns to `address` with `options`, as
    /// [`Driver::bind_udp`] does. [`udp_socket`] gives its output.
    pub(crate) fn bind_udp_plain(
        &mut self,
        address: SocketAddr,
        options: super::UdpOptions,
    ) -> Result<Direction, Refused<()>> {
        self.bind_now(address, |address| super::udp::bound_now(address, options))
    }

    /// The operation of a `bind` to `address`. Its system calls end at once, so the operation is
    /// ready then.
    fn bind_now(
        &mut self,
        address: SocketAddr,
        bind: impl FnOnce((SockAddrStorage, u32)) -> io::Result<(Handle, (SockAddrStorage, u32))>,
    ) -> Result<Direction, Refused<()>> {
        let (storage, len) = SockAddrStorage::new(address);
        let tag = Tag::new(None, Kind::Bind);
        let id = self.open(tag, 0, (), |(), held| held.payload = Payload::socket(storage, len))?;
        match bind((storage, len)) {
            Ok((socket, (peer, peer_len))) => {
                self.hold(id, |held| {
                    held.payload = Payload::Socket(Arrival {
                        peer,
                        peer_len,
                        connection: Some(socket),
                        ticket: None,
                    });
                });
                self.complete_now(id, 0);
            }
            Err(error) => self.complete_now(id, tcp::errno(&error)),
        }
        Ok(Direction::of(self.completion(id, false), Kind::Bind))
    }

    /// Connects a new TCP socket that no driver owns, with `options`, to `address`, as
    /// [`Driver::connect`] does. The resources of the connect hold the socket, so an abandoned
    /// connect closes it. [`socket`] gives its output.
    pub(crate) fn connect_plain(&mut self, address: SocketAddr, options: TcpOptions) -> Result<Direction, Refused<()>> {
        let ticket = self.resources.own_ticket().map_err(|reason| Refused::new(reason, ()))?;
        let (storage, len) = SockAddrStorage::new(address);
        let tag = Tag::new(None, Kind::Connect);
        let id = self.open(tag, 1, (), |(), held| held.payload = Payload::socket(storage, len))?;
        let made = tcp::new_socket(storage.ss_family, sys::SOCK_STREAM).and_then(|socket| {
            tcp::set_up(borrow(&socket), options, self.resources.first_send())?;
            Ok(socket)
        });
        match made {
            Err(error) => self.complete_now(id, tcp::errno(&error)),
            Ok(socket) => {
                let fd = number(borrow(&socket));
                self.hold(id, |held| {
                    if let Payload::Socket(arrival) = &mut held.payload {
                        (arrival.connection, arrival.ticket) = (Some(socket), ticket);
                    }
                });
                // SAFETY: the connect names the address in the resources of `id`, which the home
                // keeps until its terminal event, and the socket, which those resources hold. The
                // queue has room.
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
        Ok(Direction::of(self.completion(id, false), Kind::Connect))
    }
}

/// The operations of the movable pipe ends and children, and the streams that come from the user.
impl Driver {
    /// Takes `fd`, a connected TCP socket, as the descriptor of a movable stream, with the checks of
    /// [`Driver::adopt_stream`], which set `O_NONBLOCK` on Linux and macOS. The memory comes before the
    /// checks, so its refusal leaves `fd` as it was.
    ///
    /// # Errors
    ///
    /// A refusal, with `fd`, that gives [`Reason::NotTcp`], [`Reason::Budget`], or
    /// [`Reason::Allocation`].
    pub(crate) fn adopt_plain_stream(&self, fd: Handle) -> Result<PlainFd, Refused<Handle>> {
        let room = match self.resources.own_ticket().and_then(Room::of) {
            Ok(room) => room,
            Err(reason) => return Refused::err(reason, fd),
        };
        if !tcp::adoptable(&fd) {
            return Refused::err(Reason::NotTcp, fd);
        }
        Ticket::fit(Some(&room.ticket), Some(&fd));
        let stream = room.fill(fd, Medium::Stream, None);
        // Ordering: `Relaxed`: no other thread has the stream yet.
        #[cfg(linux_kernel)]
        stream.adopted.store(true, Ordering::Relaxed);
        Ok(stream)
    }

    /// Takes `fd`, the read end of a pipe or a FIFO when `read` holds and else its write end, as the
    /// descriptor of a movable pipe end, with the checks of [`Driver::adopt_reader`]. On Linux and
    /// macOS, its open file description gets `O_NONBLOCK` where a read or a write of a pipe runs
    /// after a poll of its readiness, and loses it where the ring waits on the pipe, as for a pipe
    /// end of the driver. Each driver of one backend and kernel has the same path, so the flag
    /// holds on each worker. The descriptor is charged to the budget of the owner of this thread.
    ///
    /// # Errors
    ///
    /// A refusal, with `fd`, that gives the reasons of [`Driver::adopt_reader`] other than the
    /// resource slots, [`Reason::Unsupported`] when the flag does not change, [`Reason::Budget`], or
    /// [`Reason::Allocation`].
    #[cfg_attr(
        target_os = "windows",
        expect(
            clippy::unused_self,
            reason = "only Linux and macOS set a flag that the backend selects"
        )
    )]
    pub(crate) fn adopt_plain_pipe(
        &self,
        fd: super::pipe::End,
        read: bool,
    ) -> Result<PlainFd, Refused<super::pipe::End>> {
        let fd = match super::pipe::checked(fd, read) {
            Ok(fd) => fd,
            Err((reason, fd)) => return Refused::err(reason, fd),
        };
        let room = match Room::new() {
            Ok(room) => room,
            Err(reason) => return Refused::err(reason, fd),
        };
        #[cfg(unix)]
        if !super::pipe::set_nonblocking(borrow(&fd), self.polls_pipes()) {
            return Refused::err(Reason::Unsupported, fd);
        }
        Ok(room.pipe(fd))
    }

    /// Starts the close of the movable file or directory `file`, with this driver as its home. The
    /// close ends when no operation of the file runs, at each home, and closes the descriptor
    /// when the last operation dropped it.
    pub(crate) fn close_plain_file(&mut self, file: Target) -> Result<Completion, Refused<Target>> {
        self.begin_plain(Kind::Close, 0, file, |file, held| file.hold(held))
    }

    /// Starts the spawn of `command` with `options` for a movable child, as [`Driver::spawn`] does.
    /// Gives the place of the spawn, whose output `spawned_movable` gives.
    #[expect(clippy::result_large_err, reason = "a refusal gives the caller its `Command` back")]
    pub(crate) fn spawn_movable(
        &mut self,
        command: std::process::Command,
        options: super::ChildOptions,
    ) -> Result<Direction, Refused<std::process::Command>> {
        let completion = self.start_spawn(command, options, super::Owner::Movable)?;
        let kind = self
            .table
            .resources(completion.id().op)
            .map_or(Kind::Other, |tag| tag.kind);
        Ok(Direction::of(completion, kind))
    }
}

/// The operations of the movable IPC resources, on Windows.
#[cfg(target_os = "windows")]
impl Driver {
    /// Records an operation of `kind` whose system calls `make` ends at once, and ends it with the
    /// pipe instance or client that `make` gives, which no driver owns, and what a listener keeps
    /// for its next instances, or with the negative error of `make`. [`made`] gives its output,
    /// and the handle closes when the operation has no consumer.
    pub(crate) fn made_plain(
        &mut self,
        kind: Kind,
        make: impl FnOnce() -> Result<(OwnedHandle, Option<Box<super::ipc::Listening>>), i32>,
    ) -> Result<Direction, Refused<()>> {
        let id = self.open(Tag::new(None, kind), 0, (), |(), _| ())?;
        match make() {
            Ok((socket, listening)) => {
                self.hold(id, |held| held.payload = Payload::Made { socket, listening });
                self.complete_now(id, 0);
            }
            Err(error) => self.complete_now(id, error),
        }
        Ok(Direction::of(self.completion(id, false), kind))
    }
}

/// The operations of the movable pipe ends, IPC streams, and files, on Linux and macOS.
#[cfg(unix)]
impl Driver {
    /// Whether a read or a write of a pipe end runs after a poll of its readiness, so that the
    /// pipe end needs `O_NONBLOCK`: on a poller, and on a ring whose pipes have no wait of their
    /// own.
    pub(super) fn polls_pipes(&self) -> bool {
        cfg_select! {
            linux_kernel => !matches!(self.queue, super::queue::Queue::Ring(_)) || self.resources.waits_for_pipes(),
            _ => true,
        }
    }

    /// Records an operation of `kind` whose system calls `make` ends at once, and ends it with the
    /// socket that `make` gives, which no driver owns, and the lock of a listener, or with the
    /// error number of `make`. [`made`] gives its output, and the socket closes when the operation
    /// has no consumer.
    pub(crate) fn made_plain(
        &mut self,
        kind: Kind,
        make: impl FnOnce() -> Result<(OwnedFd, Option<OwnedFd>), i32>,
    ) -> Result<Direction, Refused<()>> {
        let id = self.open(Tag::new(None, kind), 0, (), |(), _| ())?;
        match make() {
            Ok((socket, lock)) => {
                self.hold(id, |held| held.payload = Payload::Made { socket, lock });
                self.complete_now(id, 0);
            }
            Err(errno) => self.complete_now(id, errno.saturating_neg()),
        }
        Ok(Direction::of(self.completion(id, false), kind))
    }
}
