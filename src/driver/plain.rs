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
use core::mem::{self, MaybeUninit};
use core::net::SocketAddr;
use core::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use core::task::{Context, Poll, ready};
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd as _, OwnedFd, RawFd};
#[cfg(target_os = "windows")]
use std::os::windows::io::{AsRawHandle as _, OwnedHandle};

use rssocket::SockAddrStorage;
#[cfg(unix)]
use rssocket::sys;

#[cfg(target_os = "windows")]
use super::file::Handles;
#[cfg(target_os = "windows")]
use super::iocp::sys;
use super::tcp::{self, Accepted, Directions, Regions, SendLimits, TcpOptions};
use super::udp::{Datagram, Datagrams};
use super::{
    Completion, Driver, ECANCELED, Handle, Held, Kind, Medium, Payload, Reason, Refused, Shared, Tag, borrow, number,
};
use crate::buffer::{Backing, Buffer as _, Lease, WriteLoan};
use crate::capacity::Permit;
use crate::completion::Gone;
use crate::sync::Arc;
use crate::table::{Cause, OpId};
use crate::uring::Sqe;
use crate::wait::Waiter;

#[cfg(any(target_vendor = "apple", target_os = "windows"))]
mod gate;
#[cfg(linux_kernel)]
mod watch;
#[cfg(linux_kernel)]
pub(crate) use watch::Watched;
#[cfg(linux_kernel)]
pub(super) use watch::Watches;

/// The readiness registration of the reads of a movable stream: only Linux registers one (R429).
/// It has the form of the registration of Linux, so each target makes it with `default`.
#[cfg(not(linux_kernel))]
#[derive(Debug, Default)]
pub(crate) struct Watched(());

#[cfg(not(linux_kernel))]
impl Watched {
    /// Ends the registration: there is none.
    #[expect(clippy::unused_self, reason = "the registration of Linux has the same call")]
    fn end(&mut self, _driver: &mut Driver) {}
}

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
pub(crate) type PlainFd = alloc::sync::Arc<Descriptor>;

/// The descriptor of a movable resource, with the charge of its memory to the budget of the owner
/// that made it, which ends when the last holder drops.
pub(crate) struct Descriptor {
    fd: Fd,
    /// A socket, a pipe end, or a file: it picks the calls of the operations (`tcp::Path`).
    medium: Medium,
    /// The operations of a file that run, on each home, from their start to their terminal event,
    /// also while one waits at the gate. Operations of a file run at one time, so no direction
    /// orders them.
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
    /// Data of a stream can wait: an event of its readiness registration came after the last
    /// receive took the mark, or that receive filled its buffer. Its waiter is the receive that
    /// waits for the next event (R429).
    #[cfg(linux_kernel)]
    readable: crate::wait::Mark,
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
    _charge: Permit,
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

    /// The number of the descriptor.
    #[cfg(unix)]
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

    /// Uncounts an operation of the file that reached its terminal event, and wakes the close of
    /// the file after the last one.
    fn end_operation(&self) {
        // Ordering: `AcqRel` orders the end of each operation before the close that reads 0.
        if self.operations.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.closer.wake();
        }
    }

    /// Whether no operation of the file runs. Else the waker of `cx` is the waker of the close.
    fn poll_idle(&self, cx: &Context<'_>) -> Poll<()> {
        self.closer
            .poll_wait(cx, || (self.operations.load(Ordering::Acquire) == 0).then_some(()))
    }

    /// An event of the readiness registration of the stream: data came, the peer ended its write
    /// side, or the socket failed. The receive that waits polls again, and each later receive
    /// calls the socket after an end of its reads.
    #[cfg(linux_kernel)]
    fn mark_readable(&self, ended: bool) {
        self.readable.publish(ended);
    }

    /// Takes the mark of readable data before a receive calls the socket. Else the waker of `cx`
    /// waits for the next event of the readiness registration. An event between the take and
    /// the call marks again, so no data waits with no mark.
    #[cfg(linux_kernel)]
    pub(crate) fn poll_readable(&self, cx: &Context<'_>) -> Poll<()> {
        self.readable.poll_take(cx)
    }

    /// Wakes the receive that waits for readiness, for example for its cancel.
    #[cfg(linux_kernel)]
    pub(crate) fn wake_reader(&self) {
        self.readable.wake();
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

/// The memory of a movable descriptor: its charge to the budget of the owner of this thread, and
/// its allocation. It comes before the descriptor, so a refusal changes nothing, and the
/// descriptor then becomes a [`PlainFd`] with no refusal.
#[derive(Debug)]
pub(crate) struct Room {
    charge: Permit,
    memory: alloc::sync::Arc<MaybeUninit<Descriptor>>,
}

impl Room {
    /// The memory of one descriptor, or the reason of its refusal: [`Reason::Budget`],
    /// [`Reason::Allocation`], or [`Reason::NoDriver`] when the thread has no owner.
    pub(crate) fn new() -> Result<Self, Reason> {
        let charge = charge(crate::sync::arc_size::<Descriptor>())?;
        let memory = alloc::sync::Arc::try_new_uninit().map_err(|_| Reason::Allocation)?;
        Ok(Self { charge, memory })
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
            #[cfg(linux_kernel)]
            readable: crate::wait::Mark::new(true),
            #[cfg(target_os = "windows")]
            port: core::sync::atomic::AtomicU64::new(UNJOINED),
            #[cfg(target_os = "windows")]
            skips: AtomicBool::new(false),
            #[cfg(target_os = "windows")]
            taken: AtomicBool::new(false),
            _charge: self.charge,
        };
        crate::memory::init(self.memory, descriptor)
    }

    /// The pipe end `fd` in this memory. On Linux and macOS, its home set its `O_NONBLOCK` as the
    /// backend needs it, and on Windows, it is open for overlapped I/O.
    pub(crate) fn pipe(self, fd: super::pipe::End) -> PlainFd {
        self.fill(fd, Medium::Pipe, None)
    }
}

/// The error of the output of an operation whose movable descriptor got no memory: `NotFound` when
/// the thread has no owner, and else `OutOfMemory`.
pub(crate) fn unroomed(reason: Reason) -> io::Error {
    match reason {
        Reason::NoDriver => io::ErrorKind::NotFound.into(),
        _ => io::ErrorKind::OutOfMemory.into(),
    }
}

/// Makes the movable socket of `fd`, with the lock of an IPC listener, charged to the budget of
/// the owner of this thread. A refusal closes `fd` and `lock`, with the error of [`unroomed`].
#[cfg(unix)]
fn charged(fd: OwnedFd, lock: Option<OwnedFd>) -> io::Result<PlainFd> {
    let room = Room::new().map_err(unroomed)?;
    Ok(room.fill(fd, Medium::Stream, lock))
}

/// Takes `fd`, a connected TCP socket, as the descriptor of a movable stream, with the checks of
/// [`Driver::adopt_stream`], which set `O_NONBLOCK` on Linux and macOS. The descriptor is charged
/// to the budget of the owner of this thread, before the checks, so a refusal of its memory leaves
/// `fd` as it was.
///
/// # Errors
///
/// A refusal, with `fd`, that gives [`Reason::NotTcp`], [`Reason::Budget`], [`Reason::Allocation`],
/// or [`Reason::NoDriver`] when the thread has no owner.
pub(crate) fn adopt_stream(fd: Handle) -> Result<PlainFd, Refused<Handle>> {
    let room = match Room::new() {
        Ok(room) => room,
        Err(reason) => return Err(Refused { reason, value: fd }),
    };
    if !tcp::adoptable(&fd) {
        return Err(Refused {
            reason: Reason::NotTcp,
            value: fd,
        });
    }
    Ok(room.fill(fd, Medium::Stream, None))
}

/// Reads each TCP option of `socket`.
pub(crate) fn options(socket: &PlainFd) -> io::Result<TcpOptions> {
    TcpOptions::read(borrow(socket.socket()?))
}

/// Sets each TCP option of `options` that is not `None` on `socket`.
pub(crate) fn set_options(socket: &PlainFd, options: TcpOptions) -> io::Result<()> {
    options.apply(borrow(socket.socket()?))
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
    Box::try_new(Chain {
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
        if !runs_alone(kind) {
            completion.cancel_on_drop = Some(Cause::Close);
        }
        Self {
            completion,
            kind,
            kept: false,
        }
    }
}

/// Whether an operation of `kind` runs on with no consumer, and gets no cancel: a close ends by
/// itself, and a spawn runs on, as at the drop of the future of a local spawn. The end policy of
/// its child applies when the child drops at its home.
const fn runs_alone(kind: Kind) -> bool {
    match kind {
        Kind::Close => true,
        #[cfg(unix)]
        Kind::Spawn(_) => true,
        _ => false,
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
        let Payload::Socket {
            peer,
            peer_len,
            connection,
        } = &mut held.payload
        else {
            return None;
        };
        let (fd, address, len) = self.flow.take_connection()?;
        (*peer, *peer_len, *connection) = (address, len, Some(fd));
        Some(0)
    }
}

/// The send queue of the write direction of a movable stream (R421), which each worker reads.
/// A worker admits a region under its lock. One drain at a time sends the regions: one operation
/// with no future ([`Kind::Queued`]) at the home where an admission started it. After each send
/// of the kernel, the end of the send takes the regions that wait, and the operation goes again,
/// at the same home, while regions wait ([`drained`]). So the regions go in order, also when the
/// task moves and when it makes no call.
#[derive(Debug)]
pub(crate) struct Queue(std::sync::Mutex<QueueState>);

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
    /// The regions in the queue, also those of the drain.
    regions: usize,
    /// The bytes that the caller admitted, and that the kernel took, from the first admitted byte.
    admitted: u64,
    accepted: u64,
    /// The error number of the send that failed the write direction.
    error: Option<i32>,
    /// The drain that runs, which a close cancels.
    drain: Option<Drain>,
    /// A close or a drop of the stream started: the drain ends at its next send, or at its cancel.
    closing: bool,
    /// The waker of the last wait for room or for the acceptance of bytes.
    waker: Option<core::task::Waker>,
    /// The waker of the close that waits for the end of the drain.
    closer: Option<core::task::Waker>,
    _charge: Permit,
}

impl Queue {
    fn lock(&self) -> std::sync::MutexGuard<'_, QueueState> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether no drain runs. Else the waker of `cx` is the waker of the close.
    fn drained(&self, cx: &Context<'_>) -> bool {
        let mut state = self.lock();
        if state.drain.is_none() {
            return true;
        }
        state.closer = Some(cx.waker().clone());
        false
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

impl QueueState {
    /// Whether the queue has room for a region of `len` bytes.
    fn room(&self, len: usize) -> bool {
        let queued = self.admitted - self.accepted;
        self.regions < usize::from(self.limits.regions.get())
            && queued.saturating_add(len as u64) <= self.limits.bytes.get() as u64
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
        let refuse = |reason| Refused { reason, value: () };
        let regions = usize::from(limits.regions.get());
        let size = crate::sync::arc_size::<Queue>() + limits.rooms();
        let charge = charge(size).map_err(refuse)?;
        let room = || Regions::try_room(regions).ok_or_else(|| refuse(Reason::Allocation));
        let state = QueueState {
            limits,
            waiting: room()?,
            spare: room()?,
            regions: 0,
            admitted: 0,
            accepted: 0,
            error: None,
            drain: None,
            closing: false,
            waker: None,
            closer: None,
            _charge: charge,
        };
        let queue =
            crate::sync::try_arc(Queue(std::sync::Mutex::new(state))).map_err(|_| refuse(Reason::Allocation))?;
        Ok(Self(queue))
    }

    /// Admits `lease` to the send queue of the stream `socket`, whose write direction is `write`.
    /// With no drain, it starts one with `driver` as its home. Gives the offset after the last
    /// byte of the lease.
    pub(crate) fn admit(
        &self,
        driver: &mut Driver,
        socket: &PlainFd,
        write: &Direction,
        lease: Lease,
    ) -> Result<u64, Refused<Lease>> {
        let refuse = |reason, value| Err(Refused { reason, value });
        let queue = &self.0;
        let mut state = queue.lock();
        let len = lease.initialized();
        let reason = if state.error.is_some() {
            Some(Reason::Failed)
        } else if state.closing || write.tail.is_some() {
            Some(Reason::Busy)
        } else if !state.room(len) {
            Some(Reason::Full)
        } else {
            None
        };
        if let Some(reason) = reason {
            return refuse(reason, lease);
        }
        if len == 0 {
            return Ok(state.admitted);
        }
        if state.drain.is_some() {
            // The drain takes the region at the end of its send of the kernel.
            state.waiting.push(lease);
        } else {
            // The lock stays while the drain starts, so no other admission comes before this
            // region. No step of the start takes the lock of this queue.
            let mut regions = mem::replace(&mut state.spare, Regions::with_capacity(0));
            regions.append(&mut state.waiting);
            regions.push(lease);
            match driver.start_drain(socket, (regions, Arc::clone(queue))) {
                Ok(drain) => state.drain = Some(drain),
                Err(Refused {
                    reason,
                    value: (mut regions, _),
                }) => {
                    let lease = regions.pop_last();
                    regions.append(&mut state.waiting);
                    state.waiting = regions;
                    return match lease {
                        Some(lease) => refuse(reason, lease),
                        None => refuse(reason, Lease::from(alloc::vec::Vec::new())),
                    };
                }
            }
        }
        state.regions += 1;
        state.admitted += len as u64;
        Ok(state.admitted)
    }

    /// The progress of the send queue.
    pub(crate) fn accepted(&self) -> Accepted {
        let state = self.0.lock();
        Accepted {
            bytes: state.accepted,
            error: state.error.map(io::Error::from_raw_os_error),
        }
    }

    /// Polls a wait of the send queue: for room for a region of `len` bytes with `Some(len)`, and
    /// else for the acceptance of each byte up to `end`.
    pub(crate) fn poll(&self, room: Option<usize>, end: u64, cx: &Context<'_>) -> Poll<io::Result<()>> {
        let mut state = self.0.lock();
        let ready = match room {
            Some(len) if len > state.limits.bytes.get() => Some(Err(io::ErrorKind::InvalidInput.into())),
            Some(len) => state.room(len).then_some(Ok(())),
            None if state.accepted >= end => Some(Ok(())),
            None if end > state.admitted => Some(Err(io::ErrorKind::InvalidInput.into())),
            None => None,
        };
        if let Some(ready) = ready {
            return Poll::Ready(ready);
        }
        if let Some(error) = state.error {
            return Poll::Ready(Err(io::Error::from_raw_os_error(error)));
        }
        match &state.waker {
            Some(waker) if waker.will_wake(cx.waker()) => {}
            _ => state.waker = Some(cx.waker().clone()),
        }
        Poll::Pending
    }

    /// Whether the send queue holds bytes, so no other send of the stream starts. After a send
    /// error of the queue, another send starts, and the kernel gives it the error.
    pub(crate) fn queued(&self) -> bool {
        let state = self.0.lock();
        state.regions > 0 && state.error.is_none()
    }
}

impl Drop for QueueHandle {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// The end of a send of the drain of a movable send queue, with `result`: each region that went
/// drops, a region that went in part keeps its rest, and the regions that wait go after it. Gives
/// whether the drain goes again with its regions. It ends with no region, at an error, and at a
/// cancel or a close, and then gives its room back to the queue, and wakes the close.
pub(super) fn drained(held: &mut Held, result: i32) -> bool {
    let cancelled = held.cancelled;
    let Payload::Queued { regions, queue } = &mut held.payload else {
        return false;
    };
    let mut state = queue.lock();
    let sent = usize::try_from(result).unwrap_or(0);
    let before = regions.leases().len();
    regions.advance(sent);
    state.regions -= before - regions.leases().len();
    state.accepted += sent as u64;
    if result < 0 && result != -ECANCELED {
        state.error = Some(result.saturating_neg());
    }
    let ends = cancelled || result < 0 || state.closing || state.error.is_some();
    if !ends {
        regions.append(&mut state.waiting);
    }
    let again = !ends && !regions.is_empty();
    let closer = if again {
        None
    } else {
        // The regions that did not go drop, and the drain keeps no room.
        regions.clear();
        state.spare = mem::replace(regions, Regions::with_capacity(0));
        state.drain = None;
        state.closer.take()
    };
    let waker = state.waker.take();
    drop(state);
    for waker in [waker, closer].into_iter().flatten() {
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
        self.0.poll_with(cx, |result, held, _| output(result, held))
    }
}

impl From<Completion> for Single {
    fn from(completion: Completion) -> Self {
        Self(completion)
    }
}

/// The parts of a movable stream that its close takes: its socket, its two directions, and its send
/// queue. A refused close gives them back.
pub(crate) type CloseParts = (PlainFd, Direction, Direction, Option<QueueHandle>, Watched);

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
    /// Starts a receive into `buffer` on `socket`, with `driver` as its home.
    pub(crate) fn recv(&mut self, driver: &mut Driver, fd: &PlainFd, buffer: Backing) -> Result<(), Refused<Backing>> {
        // Ordering: `Relaxed`: a hint, which the receive before this one on the direction set.
        let poll_first = fd.empty.load(Ordering::Relaxed);
        self.begin(driver, fd, (Kind::Recv, 1), buffer, |buffer| Held {
            loan: Some(WriteLoan::new(buffer)),
            poll_first,
            ..Held::default()
        })
    }

    /// Starts a receive of the stream `fd` as [`Direction::recv`] does, or gives `buffer` back for
    /// a receive that calls the socket with no wait and waits for its readiness, with no operation:
    /// an idle read direction on a ring, under native delivery (R429). The first such receive
    /// registers the readiness of the socket at this home, in `watch`.
    pub(crate) fn recv_stream(
        &mut self,
        watch: &mut Watched,
        driver: &mut Driver,
        fd: &PlainFd,
        buffer: Backing,
    ) -> Result<Option<Backing>, Refused<Backing>> {
        #[cfg(linux_kernel)]
        if self.tail.is_none() && self.chain.is_none() && driver.queue.is_ring() && driver.control.is_none() {
            if !watch.is_some()
                && let Some(watched) = driver.watch(fd)
            {
                *watch = watched;
            }
            if watch.is_some() {
                return Ok(Some(buffer));
            }
        }
        #[cfg(not(linux_kernel))]
        let _unused = watch;
        self.recv(driver, fd, buffer).map(|()| None)
    }

    /// Starts a send of `lease` on `socket`, with `driver` as its home. A stream that takes each
    /// byte of an idle direction with no wait ends the send in this call: it gives the count and
    /// the lease, and the driver records no operation (R429). A part of the bytes ends the send at
    /// once too, as an operation, so that a drop of its future owes that count as a short send does.
    pub(crate) fn send(
        &mut self,
        driver: &mut Driver,
        fd: &PlainFd,
        lease: Lease,
    ) -> Result<Option<(usize, Lease)>, Refused<Lease>> {
        #[cfg(unix)]
        let copied = match (self.tail.is_none() && self.chain.is_none() && fd.medium == Medium::Stream)
            .then(|| driver.send_now(fd, lease.as_ref()))
            .flatten()
        {
            Some(sent) if sent == lease.as_ref().len() => return Ok(Some((sent, lease))),
            now => now.unwrap_or(0),
        };
        #[cfg(not(unix))]
        let copied = 0;
        self.begin(driver, fd, (Kind::Send, 1), lease, |lease| Held {
            payload: Payload::Lease(lease),
            copied,
            ..Held::default()
        })
        .map(|()| None)
    }

    /// Starts a send of the bytes of `regions` in order, in one operation, on `socket`, with
    /// `driver` as its home.
    pub(crate) fn send_vectored(
        &mut self,
        driver: &mut Driver,
        fd: &PlainFd,
        regions: Regions,
    ) -> Result<(), Refused<Regions>> {
        self.begin(driver, fd, (Kind::Vectored, 1), regions, |regions| Held {
            payload: Payload::Regions(regions),
            ..Held::default()
        })
    }

    /// Starts the end of the write side of the stream `socket`, after the sends before it, with
    /// `driver` as its home.
    pub(crate) fn shutdown_write(&mut self, driver: &mut Driver, fd: &PlainFd) -> Result<(), Refused<()>> {
        self.begin(driver, fd, (Kind::Shutdown, 1), (), |()| Held::default())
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
        if driver.selected.is_none() {
            return Err(Refused {
                reason: Reason::Buffers,
                value: (),
            });
        }
        self.begin(driver, fd, (Kind::Selected, 1), (), |()| Held::default())
    }

    /// Starts an accept on the listening `socket`, with `driver` as its home.
    pub(crate) fn accept(&mut self, driver: &mut Driver, fd: &PlainFd) -> Result<(), Refused<()>> {
        self.begin(driver, fd, (Kind::Accept, 1), (), |()| {
            socket_held(SockAddrStorage::default(), SockAddrStorage::LEN)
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
        self.begin(driver, fd, (Kind::RecvFrom, 1), buffer, super::udp::receive_held)
    }

    /// Starts a selected UDP receive on this worker. Its buffer returns to this worker's pool.
    pub(crate) fn recv_selected_from(&mut self, driver: &mut Driver, fd: &PlainFd) -> Result<(), Refused<()>> {
        if driver.selected.is_none() {
            return Err(Refused::new(Reason::Buffers, ()));
        }
        self.begin(driver, fd, (Kind::RecvSelectedFrom, 1), (), super::udp::selected_held)
    }

    /// Starts a send of `datagram` on the UDP socket `fd`, with `driver` as its home.
    pub(crate) fn send_to(
        &mut self,
        driver: &mut Driver,
        fd: &PlainFd,
        datagram: Datagram,
    ) -> Result<(), Refused<Datagram>> {
        self.begin(driver, fd, (Kind::SendTo, 1), datagram, super::udp::send_held)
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
        self.begin(driver, fd, (Kind::SendBatch, entries), datagrams, |datagrams| {
            super::udp::batch_held(datagrams, entries)
        })
    }

    /// Starts an operation of `kind` in this direction, of `entries` entries of the queue, with the
    /// resources that `held` makes from `value`. The operation takes the state of the direction,
    /// and the earlier operation whose result no future took. A refusal changes nothing.
    fn begin<P>(
        &mut self,
        driver: &mut Driver,
        fd: &PlainFd,
        (kind, entries): (Kind, u32),
        value: P,
        held: impl FnOnce(P) -> Held,
    ) -> Result<(), Refused<P>> {
        // The memory comes before the slot, so the home makes the resources with no refusal.
        let fresh = if self.tail.is_some() && self.chain.is_none() {
            match chain() {
                Ok(chain) => Some(chain),
                Err(reason) => return Err(Refused { reason, value }),
            }
        } else {
            None
        };
        let completion = driver.begin_plain(kind, entries, value, |value| {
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
            Held {
                plain: Some(Plain::new(PlainFd::clone(fd), chain)),
                ..held(value)
            }
        })?;
        self.tail = Some(Tail::new(completion, kind));
        Ok(())
    }

    /// Starts the close of the resource of `socket`, with `driver` as its home: `read` and `write`
    /// are its directions, and a listener gives an empty second one. The close cancels each of
    /// their operations, and the readiness registration `watch` of a stream, and ends after each
    /// one ended. Gives the place of the close. A refusal gives each part back, and changes nothing.
    #[cfg_attr(
        linux_kernel,
        expect(clippy::result_large_err, reason = "a refusal gives each part of the resource back")
    )]
    pub(crate) fn close(
        driver: &mut Driver,
        (fd, read, write, queue, mut watch): CloseParts,
    ) -> Result<Self, Refused<CloseParts>> {
        let tails = read.tail.is_some() || write.tail.is_some() || queue.is_some();
        let fresh = if tails && read.chain.is_none() && write.chain.is_none() {
            match chain() {
                Ok(chain) => Some(chain),
                Err(reason) => {
                    return Err(Refused {
                        reason,
                        value: (fd, read, write, queue, watch),
                    });
                }
            }
        } else {
            None
        };
        let parts = (fd, read, write, queue);
        let begun = driver.begin_plain(Kind::Close, 0, parts, |(fd, mut read, mut write, queue)| {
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
            Held {
                plain: Some(Plain::new(fd, chain)),
                ..Held::default()
            }
        });
        let completion = match begun {
            Ok(completion) => completion,
            Err(Refused {
                reason,
                value: (fd, read, write, queue),
            }) => {
                return Err(Refused {
                    reason,
                    value: (fd, read, write, queue, watch),
                });
            }
        };
        // The home of the registration of the reads ends it, and the close waits until that home
        // drops its hold of the descriptor (`step`).
        watch.end(driver);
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
        let taken = ready!(tail.completion.poll_with(cx, |result, held, _| {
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
            && !runs_alone(tail.kind)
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

/// The resources of an accept, a connect, or a bind, with the address `peer` of `len` bytes.
fn socket_held(peer: SockAddrStorage, len: u32) -> Held {
    Held {
        payload: Payload::Socket {
            peer,
            peer_len: len,
            connection: None,
        },
        ..Held::default()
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
        let Payload::Socket {
            peer,
            peer_len,
            connection,
        } = &mut held.payload
        else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        let socket = connection.take().ok_or(io::ErrorKind::InvalidData)?;
        let address = peer.to_socket_addr(*peer_len).ok_or(io::ErrorKind::InvalidData)?;
        let room = Room::new().map_err(unroomed)?;
        Ok((room.fill(socket, medium, None), address))
    }))
}

/// The output of a plain accept of an IPC listener: the connection, which no driver owns. The
/// address of a Unix-domain peer names no process, so the output gives none.
#[cfg(unix)]
pub(crate) fn connection(result: i32, held: &mut Held) -> Option<io::Result<PlainFd>> {
    Some(tcp::count(result).and_then(|_| {
        let Payload::Socket { connection, .. } = &mut held.payload else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        charged(connection.take().ok_or(io::ErrorKind::InvalidData)?, None)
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
        charged(socket, lock)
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
    /// The operation needs its submission on this descriptor, of this medium.
    Submit(i32, Medium),
}

/// The next step of the operation of `kind` with the resources `held`, after it took the result
/// of each earlier operation that ended.
fn step(held: &mut Held, kind: Kind, cx: &Context<'_>, copied: &mut u64) -> Step {
    let Some(plain) = &mut held.plain else {
        return Step::End(-ECANCELED);
    };
    // A send that the stream took in part in its call ends with that count (`Direction::send`).
    if kind == Kind::Send && held.copied > 0 {
        return Step::End(i32::try_from(held.copied).unwrap_or(i32::MAX));
    }
    // A movable file closes when each of its operations ended, at each home, and a stream when
    // the home of its readiness registration dropped its hold (R429).
    if kind == Kind::Close && plain.fd.poll_idle(cx).is_pending() {
        return Step::Wait;
    }
    let (fd, medium) = (plain.fd.number(), plain.fd.medium);
    let mut chain = plain.chain.take();
    if let Some(waiting) = &mut chain
        && !waiting.settle(cx, kind == Kind::Close)
    {
        plain.chain = chain;
        return Step::Wait;
    }
    if kind == Kind::Close {
        held.closed = Some(match &chain {
            Some(chain) => chain.flow.closed(),
            None => Directions::default().closed(),
        });
        // The descriptor closes here: each operation of the resource ended and dropped its hold.
        // The data and the connections that no operation took drop with the chain.
        held.plain = None;
        return Step::End(0);
    }
    let result = chain.as_mut().and_then(|chain| chain.result(held, kind, copied));
    if let Some(plain) = &mut held.plain {
        plain.chain = chain;
    }
    result.map_or(Step::Submit(fd, medium), Step::End)
}

/// Receives into `loan` from the stream `fd` with no wait, on this thread (R429). Gives the result
/// of the call, or its negated `errno`, and `None` when no data waits (`EAGAIN`). A full loan marks
/// the stream readable again, because more data can wait.
#[cfg(linux_kernel)]
#[expect(
    unsafe_code,
    reason = "the kernel wrote the bytes that the result counts into the loan"
)]
pub(crate) fn recv_now(fd: &PlainFd, loan: &mut WriteLoan<Backing>) -> Option<i32> {
    // At most `i32::MAX` bytes, so that the count fits the result of an operation.
    let len = u32::try_from(loan.capacity())
        .unwrap_or(u32::MAX)
        .min(i32::MAX.cast_unsigned());
    let result =
        super::poller::call(&Sqe::recv(fd.as_raw_fd(), loan.as_mut_ptr(), len), None).unwrap_or_else(|errno| -errno);
    if let Ok(count) = usize::try_from(result) {
        // SAFETY: the call named the capacity of the loan, and the kernel wrote `count` bytes at
        // its start, at most that capacity.
        unsafe { loan.set_filled(count) };
        if u32::try_from(count).is_ok_and(|count| count == len) {
            fd.readable.keep();
        }
    }
    (result != -tcp::EAGAIN).then_some(result)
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
    /// Sends `bytes` on the stream `fd` with no wait and no entry. Gives their count when the socket
    /// took at least one byte. Else the caller starts the send, which gives the same result.
    /// Controlled delivery holds each send, so it gives `None` there.
    #[cfg(unix)]
    fn send_now(&self, fd: &PlainFd, bytes: &[u8]) -> Option<usize> {
        if self.control.is_some() {
            return None;
        }
        // At most `i32::MAX` bytes, so that the count fits the result of an operation.
        let len = u32::try_from(bytes.len())
            .unwrap_or(u32::MAX)
            .min(i32::MAX.cast_unsigned());
        let sent = super::poller::call(&Sqe::send(fd.as_raw_fd(), bytes.as_ptr(), len), None).ok()?;
        usize::try_from(sent).ok().filter(|&sent| sent > 0)
    }

    /// Starts the drain of a movable send queue on `socket` at this home: one operation with no
    /// future, of `regions`, which goes again after each send while regions wait ([`drained`]).
    /// Gives its home and its operation, which a close cancels.
    fn start_drain(
        &mut self,
        socket: &PlainFd,
        (regions, queue): (Regions, Arc<Queue>),
    ) -> Result<Drain, Refused<(Regions, Arc<Queue>)>> {
        let completion = self.begin_plain(Kind::Queued, 1, (regions, queue), |(regions, queue)| Held {
            plain: Some(Plain::new(PlainFd::clone(socket), None)),
            ..Held::with_payload(Payload::Queued { regions, queue })
        })?;
        let drain = (Arc::clone(&completion.shared), completion.op());
        // No future owns the drain: its end goes to the queue, through the abandoned rule.
        drop(completion);
        Ok(drain)
    }

    /// Records an operation of `kind` on a plain descriptor, with the resources that `held` makes
    /// from `value`, and starts it, or makes it wait for the earlier operations of its chain. This
    /// driver is its home. Refuses with `value`, before `held` runs, when the driver has no room.
    fn begin_plain<P>(
        &mut self,
        kind: Kind,
        entries: u32,
        value: P,
        held: impl FnOnce(P) -> Held,
    ) -> Result<Completion, Refused<P>> {
        let tag = Tag::new(None, kind);
        let id = self
            .open(tag, entries, value, held)
            .map_err(|(reason, value)| Refused { reason, value })?;
        if !self.advance(id) {
            // At most one entry for each operation, so the capacity of the list holds it.
            self.following.push(id);
        }
        Ok(self.completion(id, false))
    }

    /// Moves the operation `id` forward: it takes the results of the earlier operations of its
    /// chain, and then it ends with the result that its direction holds, or the home submits it.
    /// Gives `false` while it waits: for an earlier operation, whose end wakes this driver, or for
    /// room in the queue, which the next turn gives.
    pub(super) fn advance(&mut self, id: OpId) -> bool {
        let Some(&Tag { kind, .. }) = self.table.resources(id) else {
            return true;
        };
        let Some(slot) = self.shared.entries.get(id.index() as usize) else {
            return true;
        };
        let (cx, copied) = (Context::from_waker(&self.waker), &mut self.copied);
        let mut next = Step::Wait;
        slot.update(id, |held| {
            if let Some(held) = held {
                next = step(held, kind, &cx, copied);
            }
        });
        match next {
            Step::Wait => false,
            Step::End(result) => {
                self.complete_now(id, result);
                true
            }
            Step::Submit(fd, medium) => {
                let path = tcp::Path::of(medium, self.resources.waits_for_pipes());
                self.submit_entry(id, kind, fd, path, None)
            }
        }
    }

    /// Moves each operation that waits forward. A turn calls it after its harvest, so an operation
    /// starts in the turn that ends the one before it at this home. The end of an earlier
    /// operation at another home wakes this driver, and its next turn comes here.
    pub(super) fn follow(&mut self) {
        let mut index = 0;
        while let Some(&id) = self.following.get(index) {
            if self.advance(id) {
                self.following.swap_remove(index);
            } else {
                index += 1;
            }
        }
    }

    /// Takes `id` out of the operations that wait, if it waits there: it never ran, so a cancel
    /// ends it at once. Gives whether it waited.
    pub(super) fn unfollow(&mut self, id: OpId) -> bool {
        let waited = self.following.iter().position(|&waiting| waiting == id);
        waited.map(|index| self.following.swap_remove(index)).is_some()
    }

    /// Ends each operation that waits, before a teardown or a drop: none of them ran, and each one
    /// gives the earlier operations of its chain to its consumer.
    pub(super) fn end_following(&mut self) {
        while let Some(id) = self.following.pop() {
            self.complete_now(id, -ECANCELED);
        }
    }

    /// Binds a new TCP socket that no driver owns to `address` with `options`, and listens on it,
    /// as [`Driver::bind`] does. The system calls end at once, so the operation is ready then.
    /// [`socket`] gives its output.
    pub(crate) fn bind_plain(&mut self, address: SocketAddr, options: TcpOptions) -> Result<Direction, Refused<()>> {
        let (storage, len) = SockAddrStorage::new(address);
        let tag = Tag::new(None, Kind::Bind);
        let id = self
            .open(tag, 0, (), |()| socket_held(storage, len))
            .map_err(|(reason, value)| Refused { reason, value })?;
        match tcp::listening((storage, len), options) {
            Ok((socket, (local, local_len))) => {
                self.hold(id, |held| {
                    held.payload = Payload::Socket {
                        peer: local,
                        peer_len: local_len,
                        connection: Some(socket),
                    };
                });
                self.complete_now(id, 0);
            }
            Err(error) => self.complete_now(id, tcp::errno(&error)),
        }
        Ok(Direction::of(self.completion(id, false), Kind::Bind))
    }

    /// Binds a new UDP socket that no driver owns to `address` with `options`, as
    /// [`Driver::bind_udp`] does. The system calls end at once, so the operation is ready then.
    /// [`udp_socket`] gives its output.
    pub(crate) fn bind_udp_plain(
        &mut self,
        address: SocketAddr,
        options: super::UdpOptions,
    ) -> Result<Direction, Refused<()>> {
        let (storage, len) = SockAddrStorage::new(address);
        let tag = Tag::new(None, Kind::Bind);
        let id = self
            .open(tag, 0, (), |()| socket_held(storage, len))
            .map_err(|(reason, value)| Refused { reason, value })?;
        match super::udp::bound_now((storage, len), options) {
            Ok((socket, (local, local_len))) => {
                self.hold(id, |held| {
                    held.payload = Payload::Socket {
                        peer: local,
                        peer_len: local_len,
                        connection: Some(socket),
                    };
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
        let (storage, len) = SockAddrStorage::new(address);
        let tag = Tag::new(None, Kind::Connect);
        let id = self
            .open(tag, 1, (), |()| socket_held(storage, len))
            .map_err(|(reason, value)| Refused { reason, value })?;
        let made = tcp::new_socket(storage.ss_family, sys::SOCK_STREAM).and_then(|socket| {
            options.apply(borrow(&socket))?;
            Ok(socket)
        });
        match made {
            Err(error) => self.complete_now(id, tcp::errno(&error)),
            Ok(socket) => {
                let fd = number(borrow(&socket));
                self.hold(id, |held| {
                    if let Payload::Socket { connection, .. } = &mut held.payload {
                        *connection = Some(socket);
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

/// The operations of the movable pipe ends and children.
impl Driver {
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
        let refuse = |reason, value| Err(Refused { reason, value });
        let fd = match super::pipe::checked(fd, read) {
            Ok(fd) => fd,
            Err((reason, fd)) => return refuse(reason, fd),
        };
        let room = match Room::new() {
            Ok(room) => room,
            Err(reason) => return refuse(reason, fd),
        };
        #[cfg(unix)]
        if !super::pipe::set_nonblocking(borrow(&fd), self.polls_pipes()) {
            return refuse(Reason::Unsupported, fd);
        }
        Ok(room.pipe(fd))
    }

    /// Starts the close of the movable file or directory `fd`, with this driver as its home. The
    /// close ends when no operation of the file runs, at each home, and closes the descriptor
    /// when the last operation dropped it.
    pub(crate) fn close_plain_file(&mut self, fd: PlainFd) -> Result<Completion, Refused<PlainFd>> {
        self.begin_plain(Kind::Close, 0, fd, |fd| Held {
            plain: Some(Plain::new(fd, None)),
            ..Held::default()
        })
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
            .resources(completion.op())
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
        let id = self
            .open(Tag::new(None, kind), 0, (), |()| Held::default())
            .map_err(|(reason, value)| Refused { reason, value })?;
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
        let id = self
            .open(Tag::new(None, kind), 0, (), |()| Held::default())
            .map_err(|(reason, value)| Refused { reason, value })?;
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
