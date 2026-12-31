//! The I/O types of a movable task: TCP resources, UDP sockets, IPC streams, pipe ends, files and
//! directories, and child processes that are `Send`, so that a task keeps them on each worker that
//! polls it, and `signal` streams. Windows has each type but the files and the directories.
//!
//! A call of this module submits its operation to the driver of the owner of the thread that makes
//! the call: a worker of a [`Runtime`](crate::runtime::Runtime), or the owner of
//! [`Runtime::block_on`](crate::runtime::Runtime::block_on). That driver is the home of the
//! operation until its terminal event. The resource has no home. It owns its socket, and it moves
//! with its task. When an idle worker steals the task:
//!
//! - An operation that runs stays at its home, which stays driven. Its future gives the result on
//!   the worker that polls the task then.
//! - The next operation goes to the driver of that worker, with no message to another thread.
//! - A cancel, a drop, or a close sends a request to the home of each operation that runs. Only
//!   that home cancels the operation in its ring.
//!
//! Each call has the meaning of the call of [`rsasync::local`](crate::local) with the same name:
//!
//! - The call gives `Err(Refused)` before the wait, with what the caller gave.
//!   [`Reason::NoDriver`] says that no driver runs on this thread for the call. An accepted
//!   operation never refuses later.
//! - The future gives the buffer back with each outcome. The driver keeps each buffer until the
//!   terminal event of its operation.
//! - A direction runs one operation at a time. A dropped receive leaves its bytes to the next
//!   receive, and a dropped send runs on. The next operation of the direction starts after the
//!   dropped one ended, also when the two have different homes. A dropped `recv_selected` with
//!   no cancel runs on, and the next `recv_selected` takes it over with no submission.
//! - `close` cancels each operation of the resource, and its future ends after their terminal
//!   events. A drop of the resource cancels them too, with no future, and the socket closes when
//!   they ended.
//!
//! The types run on io_uring and epoll on Linux, on kqueue on macOS, and on IOCP and IoRing on
//! Windows. On Linux and macOS, a receive of a stream or of one datagram on a movable worker is no
//! operation, and it has no home: it waits in the readiness queue that the workers share, and the
//! worker that polls its task calls the socket. A send that the socket takes with no wait ends in its
//! call. An operation that waits on epoll or kqueue waits at its home, in a one-shot registration of
//! the socket in the poller of that worker, and the home runs its call when the socket is ready. On
//! Windows, the socket joins the port of the worker of its first operation, and each operation there
//! completes on that port. An operation on another worker ends at an event of its home, which a wait
//! completion packet gives to the port of that worker.
//!
//! ```no_run
//! use rsasync::buffer::{Backing, Buffer as _, Lease};
//! use rsasync::driver::TcpOptions;
//! use rsasync::movable::{TcpListener, TcpStream};
//! use rsasync::runtime::Runtime;
//! use rsasync::task;
//!
//! type Error = Box<dyn std::error::Error + Send + Sync>;
//!
//! let runtime = Runtime::builder().movable_workers(2).build()?;
//! runtime.block_on(async {
//!     let mut listener = TcpListener::bind("127.0.0.1:0".parse()?, TcpOptions::default())?.await??;
//!     let address = listener.local_addr();
//!     // The listener and its stream go with the task to each worker that polls it.
//!     let server = task::spawn_movable(async move {
//!         let (mut stream, _peer) = listener.accept()?.await??;
//!         let (received, buffer) = stream.recv(Backing::from(Vec::with_capacity(64)))?.await?;
//!         received?;
//!         let (sent, _lease) = stream.send_all(Lease::from(buffer))?.await?;
//!         stream.close()?.await?;
//!         Ok::<_, Error>(sent?)
//!     })?;
//!
//!     let mut client = TcpStream::connect(address, TcpOptions::default())?.await??;
//!     let (sent, _lease) = client.send(Lease::from(b"ping".to_vec()))?.await?;
//!     assert_eq!(sent?, 4);
//!     let (received, buffer) = client.recv(Backing::from(Vec::with_capacity(64)))?.await?;
//!     assert_eq!(&buffer.bytes()[..received?], b"ping");
//!     client.close()?.await?;
//!     assert_eq!(server.await??, 4);
//!     Ok::<(), Error>(())
//! })??;
//! # Ok::<(), Error>(())
//! ```

use core::fmt;
use core::future::Future;
use core::net::SocketAddr;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll, ready};
use std::io;
// The descriptor of a socket, as the platform names it.
#[cfg(unix)]
use std::os::fd::OwnedFd;
#[cfg(target_os = "windows")]
use std::os::windows::io::OwnedHandle;
#[cfg(target_os = "windows")]
use std::os::windows::io::OwnedSocket as OwnedFd;
use std::path::Path;
use std::process::Command;

#[cfg(unix)]
use crate::buffer::WriteLoan;
use crate::buffer::{Backing, Lease};
#[cfg(unix)]
use crate::completion::Gone;
#[cfg(unix)]
use crate::driver::Signal;
use crate::driver::{
    self, Accepted, CloseParts, Closed, Direction, Ended, Held, PlainFd, QueueHandle, Reason, Receives, Refused,
    Regions, SendLimits, TcpOptions,
};
use crate::driver::{ChildOptions, MovableChild, Peer, PipeEnd, Room, SignalChildError, Stale, Wait};
use crate::driver::{Kind, Single, Want};
use crate::local::submit_any;

pub mod file;
pub mod udp;

pub use file::{Directory, File, rename, unlink};
pub use udp::UdpSocket;

/// A listening TCP socket that moves with its task.
///
/// An accept borrows the listener, so one accept runs at a time. A connection that a dropped
/// accept took stays with the listener, and the next accept gives it. A drop of the listener
/// cancels its accept, and closes the socket.
#[derive(Debug)]
pub struct TcpListener {
    socket: PlainFd,
    local: SocketAddr,
    accepts: Direction,
}

impl TcpListener {
    /// Binds a TCP socket to `address` with `options`, and listens on it, as
    /// [`local::TcpListener::bind`](crate::local::TcpListener::bind) does.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The future gives an error of the system, or `OutOfMemory` when the allocator does
    /// not give the memory of the listener.
    pub fn bind(address: SocketAddr, options: TcpOptions) -> Result<Operation<'static, io::Result<Self>>, Refused<()>> {
        let place = submit_any((), |driver, ()| driver.bind_plain(address, options))?;
        Ok(Operation::owned(place, |result, held| {
            driver::plain_socket(result, held).map(|made| {
                made.map(|(socket, local)| Self {
                    socket,
                    local,
                    accepts: Direction::default(),
                })
            })
        }))
    }

    /// The local address of the listener.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// Accepts a connection. The future gives the stream and the address of its peer. A drop of
    /// the future asks for a cancel. The accept waits while the accepted connections of the runtime are at
    /// [their bound](crate::runtime::Startup::connections).
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The future gives an error of the system, or `OutOfMemory` when the allocator does
    /// not give the memory of the stream. The connection closes then.
    pub fn accept(&mut self) -> Result<Operation<'_, io::Result<(TcpStream, SocketAddr)>>, Refused<()>> {
        let Self { socket, accepts, .. } = self;
        submit_any((), |driver, ()| accepts.accept(driver, socket))?;
        Ok(Operation::borrowed(accepts, |result, held| {
            driver::plain_socket(result, held).map(|made| made.map(|(socket, peer)| (TcpStream::new(socket), peer)))
        }))
    }

    /// Closes the listener: the close cancels the accept that runs, waits until it ends, and
    /// closes the socket and each connection that no accept took.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The listener then closes as at its drop, with no report.
    pub fn close(self) -> Result<Operation<'static, Closed>, Reason> {
        close((self.socket, self.accepts, Direction::default(), None))
    }
}

/// A connected TCP stream that moves with its task.
///
/// A receive and a send each borrow the stream, so one operation runs at a time. The rules of
/// [`driver::TcpStream`] apply: a dropped receive leaves its bytes to the next receive, and a
/// dropped send runs on. A drop of the stream cancels each of its operations, and closes the
/// socket when they ended.
#[derive(Debug)]
pub struct TcpStream {
    socket: PlainFd,
    read: Direction,
    write: Direction,
    /// The send queue of the write direction ([`TcpStream::set_send_limits`]).
    queue: Option<QueueHandle>,
}

impl TcpStream {
    fn new(socket: PlainFd) -> Self {
        Self {
            socket,
            read: Direction::default(),
            write: Direction::default(),
            queue: None,
        }
    }

    /// Connects a TCP socket with `options` to `address`, as
    /// [`local::TcpStream::connect`](crate::local::TcpStream::connect) does. A drop of the future
    /// asks for a cancel, and closes the socket.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, when no driver runs on this thread, or with
    /// `Reason::Budget` when the runtime has no
    /// [socket memory](crate::runtime::Builder::socket_memory) for it. The future gives an error of the
    /// system, or `OutOfMemory` when the allocator does not give the memory of the stream.
    pub fn connect(
        address: SocketAddr,
        options: TcpOptions,
    ) -> Result<Operation<'static, io::Result<Self>>, Refused<()>> {
        let place = submit_any((), |driver, ()| driver.connect_plain(address, options))?;
        Ok(Operation::owned(place, |result, held| {
            driver::plain_socket(result, held).map(|made| made.map(|(socket, _)| Self::new(socket)))
        }))
    }

    /// Takes `fd`, a connected TCP socket, as a stream that moves with its task, with the checks of
    /// [`local::TcpStream::adopt`](crate::local::TcpStream::adopt): for example the socket of a
    /// `std::net::TcpStream` whose clone the caller keeps. On Linux and macOS, the stream sets
    /// `O_NONBLOCK` of the open file description, which each handle of the socket shares. On
    /// Windows, the socket can be on the port of another runtime: no call of the stream completes
    /// there. The memory of the stream is charged to the budget of the runtime.
    ///
    /// # Errors
    ///
    /// A refusal, with `fd`, that gives `Reason::NotTcp` for a descriptor that is not a connected
    /// TCP socket, `Reason::Budget` or `Reason::Allocation` for its memory, or `Reason::NoDriver`
    /// when no driver runs on this thread.
    pub fn adopt(fd: OwnedFd) -> Result<Self, Refused<OwnedFd>> {
        submit_any(fd, |driver, fd| driver.adopt_plain_stream(fd)).map(Self::new)
    }

    /// Receives into the capacity of `buffer` after its initialized bytes, as
    /// [`local::TcpStream::recv`](crate::local::TcpStream::recv) does. A drop of the future asks
    /// for a cancel. On Linux and macOS, a receive on a movable worker whose direction holds no other
    /// operation waits for the readiness of the stream, and the worker that polls it calls the socket,
    /// with no operation: the kernel never holds its buffer, and a drop of its future loses no byte.
    /// The stream keeps its place in the readiness queue of that runtime. When that runtime ends, a
    /// receive that waits gives [`Ended`], and the next one is an operation at its driver.
    ///
    /// # Errors
    ///
    /// A refusal, with the buffer, when the driver has no room for the operation, or when no
    /// driver runs on this thread.
    #[inline]
    pub fn recv(&mut self, buffer: Backing) -> Result<Operation<'_, (io::Result<usize>, Backing)>, Refused<Backing>> {
        receive(&self.socket, &mut self.read, buffer, &STREAM)
    }

    /// Receives into a buffer that the kernel selects from the provided buffers of the driver of
    /// this thread when the bytes come, as
    /// [`local::TcpStream::recv_selected`](crate::local::TcpStream::recv_selected) does: a receive
    /// that waits holds no buffer. On Linux and macOS, it waits with no operation, as
    /// [`TcpStream::recv`] does, and the worker that polls it gives the buffer. A receive that is an
    /// operation runs on after a drop of the future with no [`Operation::cancel`]: the next
    /// `recv_selected` of the stream, on any worker, takes it over with no submission and gives its
    /// bytes. A plain receive or the close cancels it.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], and `Reason::Buffers` when the driver of this thread has no
    /// provided buffers.
    pub fn recv_selected(&mut self) -> Result<Operation<'_, io::Result<Backing>>, Refused<()>> {
        recv_selected(&self.socket, &mut self.read)
    }

    /// Polls a receive into a buffer that the kernel selects, as
    /// [`local::TcpStream::poll_recv_selected`](crate::local::TcpStream::poll_recv_selected) does,
    /// with no future: the stream keeps the receive and its waiter between two polls. So the tasks
    /// that share one stream, for example in an `Arc<Mutex<TcpStream>>`, each borrow it only for a
    /// call. One task waits for bytes, and the others send with [`TcpStream::admit`] while it
    /// waits.
    ///
    /// A poll on any worker takes the result of the receive, and the waker of the latest poll wakes
    /// when it has one. `Ready` ends the receive, and the next poll starts a new one.
    /// [`TcpStream::recv_selected`] takes over a receive that waits, and [`TcpStream::recv`] ends it,
    /// so no byte is lost.
    ///
    /// # Errors
    ///
    /// A refusal as for [`TcpStream::recv_selected`], at each poll that starts the receive.
    /// `Reason::Resource` says that the runtime of the receive ended before it gave its result.
    pub fn poll_recv_selected(&mut self, cx: &mut Context<'_>) -> Poll<Result<io::Result<Backing>, Refused<()>>> {
        poll_selected(&self.socket, &mut self.read, cx, &SELECTED)
    }

    /// Polls a receive into the capacity of `buffer`, as
    /// [`local::TcpStream::poll_recv`](crate::local::TcpStream::poll_recv) does, with no future: the
    /// stream keeps the receive and its waiter between two polls, as
    /// [`TcpStream::poll_recv_selected`] does.
    ///
    /// # Errors
    ///
    /// As for [`local::TcpStream::poll_recv`](crate::local::TcpStream::poll_recv).
    pub fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
        buffer: &mut Option<Backing>,
    ) -> Poll<Result<driver::ReceivedBytes, Refused<()>>> {
        poll_receive(&self.socket, &mut self.read, cx, buffer, &STREAM)
    }

    /// Sends the bytes of `lease`, as [`local::TcpStream::send`](crate::local::TcpStream::send)
    /// does. A drop of the future does not cancel the send.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the lease.
    #[inline]
    pub fn send(&mut self, lease: Lease) -> Result<Operation<'_, (io::Result<usize>, Lease)>, Refused<Lease>> {
        send(&self.socket, &mut self.write, self.queue.as_ref(), lease, Kind::Send)
    }

    /// Sends each byte of `lease`, as
    /// [`local::TcpStream::send_all`](crate::local::TcpStream::send_all) does, in as many sends of
    /// the kernel as it takes. The worker that starts the send sends the rest while the task moves.
    /// The future gives the length of the lease, and the lease. A drop of the future does not stop
    /// the send, and a failure then fails the write direction.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the lease.
    #[inline]
    pub fn send_all(&mut self, lease: Lease) -> Result<Operation<'_, (io::Result<usize>, Lease)>, Refused<Lease>> {
        send(&self.socket, &mut self.write, self.queue.as_ref(), lease, Kind::SendAll)
    }

    /// Sends the bytes of `regions` in order, in one operation, as
    /// [`local::TcpStream::send_vectored`](crate::local::TcpStream::send_vectored) does. A drop of
    /// the future does not cancel the send.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the regions.
    pub fn send_vectored(
        &mut self,
        regions: Regions,
    ) -> Result<Operation<'_, (io::Result<usize>, Regions)>, Refused<Regions>> {
        send_vectored(&self.socket, &mut self.write, self.queue.as_ref(), regions)
    }

    /// Ends the write side of the stream after the sends before it, as
    /// [`local::TcpStream::shutdown_write`](crate::local::TcpStream::shutdown_write) does: the peer
    /// reads the end of the stream, and the receives go on.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`].
    pub fn shutdown_write(&mut self) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        shutdown_write(&self.socket, &mut self.write, self.queue.as_ref())
    }

    /// Gives the write direction a send queue of `limits`, as
    /// [`local::TcpStream::set_send_limits`](crate::local::TcpStream::set_send_limits) does,
    /// charged to the budget of the runtime. The regions go in order while the task moves: one
    /// drain at a time sends them, at the worker where an admission started it. The releases of the
    /// zero-copy sends ([`SendLimits::zero_copy_bytes_min`]) wait at one worker. While one waits, a
    /// drain at another worker copies.
    ///
    /// # Errors
    ///
    /// A refusal with `Reason::Busy` for a stream that has a queue, `Reason::Budget` when the
    /// budget refuses the memory of the queue, or `Reason::NoDriver` when the thread has no owner.
    pub fn set_send_limits(&mut self, limits: SendLimits) -> Result<(), Refused<()>> {
        if self.queue.is_some() {
            return Refused::err(Reason::Busy, ());
        }
        let queue = QueueHandle::new(limits)?;
        #[cfg(linux_kernel)]
        queue.lend(&self.socket);
        self.queue = Some(queue);
        Ok(())
    }

    /// Admits `lease` to the send queue, as
    /// [`local::TcpStream::admit`](crate::local::TcpStream::admit) does. Gives the offset after
    /// its last byte.
    ///
    /// # Errors
    ///
    /// A refusal, with the lease, as for `local::TcpStream::admit`, and `Reason::NoDriver` when
    /// no driver runs on this thread to start the drain.
    pub fn admit(&mut self, lease: Lease) -> Result<u64, Refused<Lease>> {
        admit(&self.socket, &mut self.write, self.queue.as_ref(), lease)
    }

    /// Admits `leases` to the send queue in their order, as
    /// [`local::TcpStream::admit_vectored`](crate::local::TcpStream::admit_vectored) does. Gives the
    /// offset after the last byte of all of them.
    ///
    /// # Errors
    ///
    /// A refusal, with the index of the first lease that the queue did not take, as for
    /// `local::TcpStream::admit_vectored`, and `Reason::NoDriver` as for [`TcpStream::admit`].
    pub fn admit_vectored(&mut self, leases: &mut [Lease]) -> Result<u64, Refused<usize>> {
        admit_vectored(&self.socket, &mut self.write, self.queue.as_ref(), leases)
    }

    /// Admits `range` of a file to the send queue, as
    /// [`local::TcpStream::admit_file`](crate::local::TcpStream::admit_file) does. Gives the offset
    /// after its last byte. [`File::range`] makes a range.
    ///
    /// # Errors
    ///
    /// A refusal, with the range, as for `local::TcpStream::admit_file`.
    #[cfg(unix)]
    pub fn admit_file(&mut self, range: driver::FileRange) -> Result<u64, Refused<driver::FileRange>> {
        admit_file(&self.socket, &mut self.write, self.queue.as_ref(), range)
    }

    /// Sends from the memory of the caller with no wait, as
    /// [`Driver::send_now`](crate::driver::Driver::send_now) does.
    #[cfg(all(unix, adapter_io))]
    pub(crate) fn send_now(&self, slices: &[io::IoSlice<'_>]) -> Option<io::Result<usize>> {
        unqueued(self.queue.as_ref(), ()).ok()?;
        crate::task::with_driver((), |driver, ()| self.write.send_slices(driver, &self.socket, slices))
            .ok()
            .flatten()
    }

    /// The progress of the send queue, as
    /// [`local::TcpStream::accepted`](crate::local::TcpStream::accepted) gives it. It needs no
    /// driver.
    ///
    /// # Errors
    ///
    /// `Unsupported` for a stream with no send queue.
    pub fn accepted(&self) -> io::Result<Accepted> {
        accepted(self.queue.as_ref())
    }

    /// Waits for room for a region of `len` bytes in the send queue, as
    /// [`local::TcpStream::room`](crate::local::TcpStream::room) does.
    pub fn room(&mut self, len: usize) -> SendWait<'_> {
        SendWait {
            queue: self.queue.as_ref(),
            want: Want::Room(len),
        }
    }

    /// Waits until the kernel took each byte of the send queue up to `end`, as
    /// [`local::TcpStream::settled`](crate::local::TcpStream::settled) does.
    pub fn settled(&mut self, end: u64) -> SendWait<'_> {
        SendWait {
            queue: self.queue.as_ref(),
            want: Want::Settled(end),
        }
    }

    /// Gives a read half and a write half, so that a receive and a send run at one time, each in
    /// its own direction. The halves borrow the stream.
    pub fn split(&mut self) -> (ReadHalf<'_>, WriteHalf<'_>) {
        let Self {
            socket,
            read,
            write,
            queue,
        } = self;
        let queue = queue.as_ref();
        (ReadHalf { socket, read }, WriteHalf { socket, write, queue })
    }

    /// The address of the peer, with the value of the kernel, as
    /// [`local::TcpStream::peer_addr`](crate::local::TcpStream::peer_addr) gives it. It needs no
    /// driver.
    ///
    /// # Errors
    ///
    /// An error of the system, for example `NotConnected` after the peer reset the connection.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        driver::plain_peer_addr(&self.socket)
    }

    /// The local address, with the value of the kernel, as
    /// [`local::TcpStream::local_addr`](crate::local::TcpStream::local_addr) gives it. It needs no
    /// driver.
    ///
    /// # Errors
    ///
    /// An error of the system.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        driver::plain_local_addr(&self.socket)
    }

    /// Reads each option of the stream, with the value of the kernel, as
    /// [`local::TcpStream::options`](crate::local::TcpStream::options) does. It needs no driver.
    ///
    /// # Errors
    ///
    /// An error of the system.
    pub fn options(&self) -> io::Result<TcpOptions> {
        driver::plain_options(&self.socket)
    }

    /// Sets each option of `options` that is not `None`, as
    /// [`local::TcpStream::set_options`](crate::local::TcpStream::set_options) does. It needs no
    /// driver.
    ///
    /// # Errors
    ///
    /// An error of the system, or `InvalidInput` for a buffer size above `i32::MAX`.
    pub fn set_options(&self, options: TcpOptions) -> io::Result<()> {
        driver::set_plain_options(&self.socket, options)
    }

    /// Closes the stream: the close cancels each operation of the stream, a dropped send too, and
    /// its future ends after their terminal events. The future gives the progress that dropped
    /// sends owe.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The stream then closes as at its drop, with no report.
    pub fn close(self) -> Result<Operation<'static, Closed>, Reason> {
        close((self.socket, self.read, self.write, self.queue))
    }
}

/// A listening IPC socket at a path that moves with its task: a Unix-domain stream socket.
///
/// An accept borrows the listener, so one accept runs at a time. A connection that a dropped
/// accept took stays with the listener, and the next accept gives it. A drop of the listener
/// cancels its accept and closes the socket when the accept ended. The socket file stays at its
/// path, and the lock of the path ends with the socket. On Windows, the listener is a named pipe:
/// it holds the instances that wait for a client, and the stream of an accept takes one.
#[derive(Debug)]
pub struct IpcListener {
    /// The listening socket, or on Windows the first instance of the pipe.
    socket: PlainFd,
    accepts: Direction,
    /// What makes the next instances of the pipe, and the instances that wait after the first.
    #[cfg(target_os = "windows")]
    listening: alloc::boxed::Box<driver::Listening>,
}

impl IpcListener {
    /// The listener of the socket that its bind made.
    #[cfg(unix)]
    fn made(socket: PlainFd) -> io::Result<Self> {
        Ok(Self {
            socket,
            accepts: Direction::default(),
        })
    }

    /// The listener of the first pipe instance that its bind made, with its next instances.
    #[cfg(target_os = "windows")]
    fn made((socket, listening): (PlainFd, Option<alloc::boxed::Box<driver::Listening>>)) -> io::Result<Self> {
        Ok(Self {
            socket,
            accepts: Direction::default(),
            listening: listening.ok_or(io::ErrorKind::InvalidData)?,
        })
    }

    /// Binds an IPC listener at `path`, as
    /// [`local::IpcListener::bind`](crate::local::IpcListener::bind) does: the socket file has
    /// mode 0600, and `stale` tells what to do with a file that a closed listener left. On
    /// Windows, `path` is the name of a pipe.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The future gives the errors of
    /// [`Driver::bind_ipc`](crate::driver::Driver::bind_ipc), or `OutOfMemory` when the allocator
    /// does not give the memory of the listener.
    pub fn bind(path: &Path, stale: Stale) -> Result<Operation<'static, io::Result<Self>>, Refused<()>> {
        let place = submit_any((), |driver, ()| driver.bind_ipc_plain(path, stale))?;
        Ok(Operation::owned(place, |result, held| {
            driver::plain_made(result, held).map(|made| made.and_then(Self::made))
        }))
    }

    /// Accepts a connection, as [`local::IpcListener::accept`](crate::local::IpcListener::accept)
    /// does. [`IpcStream::peer`] gives the identity of its peer. A drop of the future asks for a
    /// cancel.
    ///
    /// # Errors
    ///
    /// As for [`TcpListener::accept`]. On Windows, also `Reason::Budget` or `Reason::Allocation`
    /// when the next instance of the pipe gets no memory or the system makes none.
    pub fn accept(&mut self) -> Result<Operation<'_, io::Result<IpcStream>>, Refused<()>> {
        // The stream of the last accept took the first instance, so the next one is the first now.
        #[cfg(target_os = "windows")]
        if self.socket.taken() {
            let room = Room::new().map_err(|reason| Refused::new(reason, ()))?;
            let next = self
                .listening
                .next()
                .map_err(|_| Refused::new(Reason::Allocation, ()))?;
            self.socket = room.pipe(next);
        }
        let Self { socket, accepts, .. } = self;
        submit_any((), |driver, ()| accepts.accept(driver, socket))?;
        Ok(Operation::borrowed(accepts, |result, held| {
            driver::plain_connection(result, held).map(|made| made.map(IpcStream::accepted))
        }))
    }

    /// Closes the listener, as [`TcpListener::close`] does. The socket file stays at its path.
    ///
    /// # Errors
    ///
    /// As for [`TcpListener::close`].
    pub fn close(self) -> Result<Operation<'static, Closed>, Reason> {
        close((self.socket, self.accepts, Direction::default(), None))
    }
}

/// A connected IPC stream that moves with its task: a Unix-domain stream socket, and on Windows a
/// named pipe, with the stream rules of a [`TcpStream`].
#[derive(Debug)]
pub struct IpcStream {
    socket: PlainFd,
    read: Direction,
    write: Direction,
    /// The user of the client of an accepted stream, after the first read of it, on Windows. A
    /// connected stream has none.
    #[cfg(target_os = "windows")]
    user: Option<std::sync::OnceLock<driver::Sid>>,
}

impl IpcStream {
    fn new(socket: PlainFd) -> Self {
        Self {
            socket,
            read: Direction::default(),
            write: Direction::default(),
            #[cfg(target_os = "windows")]
            user: None,
        }
    }

    /// The stream of the socket that its connect made.
    #[cfg(unix)]
    fn connected(socket: PlainFd) -> Self {
        Self::new(socket)
    }

    /// The stream of the pipe client that its connect made, which has no listener state.
    #[cfg(target_os = "windows")]
    fn connected((socket, _): (PlainFd, Option<alloc::boxed::Box<driver::Listening>>)) -> Self {
        Self::new(socket)
    }

    /// The stream of an accept.
    #[cfg(unix)]
    fn accepted(socket: PlainFd) -> Self {
        Self::new(socket)
    }

    /// The stream of an accept. It reads the user of its client now, as the driver does at an
    /// accept: a client that gives its user only with its data has none yet.
    #[cfg(target_os = "windows")]
    fn accepted(socket: PlainFd) -> Self {
        let user = std::sync::OnceLock::new();
        drop(driver::plain_ipc_peer(&socket, Some(&user)));
        Self {
            user: Some(user),
            ..Self::new(socket)
        }
    }

    /// Connects to the listener at `path`, as
    /// [`local::IpcStream::connect`](crate::local::IpcStream::connect) does: the connect never
    /// waits in the kernel, so the future is ready at once.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The future gives the errors of
    /// [`Driver::connect_ipc`](crate::driver::Driver::connect_ipc), or `OutOfMemory` when the
    /// allocator does not give the memory of the stream.
    pub fn connect(path: &Path) -> Result<Operation<'static, io::Result<Self>>, Refused<()>> {
        let place = submit_any((), |driver, ()| driver.connect_ipc_plain(path))?;
        Ok(Operation::owned(place, |result, held| {
            driver::plain_made(result, held).map(|made| made.map(Self::connected))
        }))
    }

    /// Receives into the capacity of `buffer` after its initialized bytes, as
    /// [`TcpStream::recv`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`].
    pub fn recv(&mut self, buffer: Backing) -> Result<Operation<'_, (io::Result<usize>, Backing)>, Refused<Backing>> {
        receive(&self.socket, &mut self.read, buffer, &STREAM)
    }

    /// Sends the bytes of `lease`, as [`TcpStream::send`] does. A drop of the future does not
    /// cancel the send.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the lease.
    pub fn send(&mut self, lease: Lease) -> Result<Operation<'_, (io::Result<usize>, Lease)>, Refused<Lease>> {
        send(&self.socket, &mut self.write, None, lease, Kind::Send)
    }

    /// Sends each byte of `lease`, as [`TcpStream::send_all`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the lease.
    pub fn send_all(&mut self, lease: Lease) -> Result<Operation<'_, (io::Result<usize>, Lease)>, Refused<Lease>> {
        send(&self.socket, &mut self.write, None, lease, Kind::SendAll)
    }

    /// Sends the bytes of `regions` in order, in one operation, as [`TcpStream::send_vectored`]
    /// does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the regions.
    pub fn send_vectored(
        &mut self,
        regions: Regions,
    ) -> Result<Operation<'_, (io::Result<usize>, Regions)>, Refused<Regions>> {
        send_vectored(&self.socket, &mut self.write, None, regions)
    }

    /// Ends the write side of the stream after the sends before it, as
    /// [`TcpStream::shutdown_write`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`]. On Windows, a refusal with `Reason::Unsupported`: a pipe has no
    /// half-close.
    pub fn shutdown_write(&mut self) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        cfg_select! {
            unix => shutdown_write(&self.socket, &mut self.write, None),
            _ => Refused::err(Reason::Unsupported, ()),
        }
    }

    /// Gives a read half and a write half, as [`TcpStream::split`] does.
    pub fn split(&mut self) -> (ReadHalf<'_>, WriteHalf<'_>) {
        let Self {
            socket, read, write, ..
        } = self;
        (
            ReadHalf { socket, read },
            WriteHalf {
                socket,
                write,
                queue: None,
            },
        )
    }

    /// The OS identity of the peer, as [`local::IpcStream::peer`](crate::local::IpcStream::peer)
    /// gives it. It needs no driver.
    ///
    /// # Errors
    ///
    /// An error of the system.
    pub fn peer(&self) -> io::Result<Peer> {
        cfg_select! {
            unix => driver::plain_ipc_peer(&self.socket),
            _ => driver::plain_ipc_peer(&self.socket, self.user.as_ref()),
        }
    }

    /// Closes the stream, as [`TcpStream::close`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::close`].
    pub fn close(self) -> Result<Operation<'static, Closed>, Reason> {
        close((self.socket, self.read, self.write, None))
    }
}

/// The read end of a pipe that moves with its task: a pipe end that you give, or the standard
/// output or error of a child.
///
/// A receive borrows the reader, so one receive runs at a time. The stream rules of a
/// [`TcpStream`] apply: a dropped receive leaves its bytes to the next receive. A drop of the
/// reader cancels its receive, and closes the descriptor when the receive ended.
#[derive(Debug)]
pub struct PipeReader {
    pipe: PlainFd,
    read: Direction,
}

impl PipeReader {
    /// Takes `fd`, the read end of a pipe or a FIFO, as
    /// [`local::PipeReader::adopt`](crate::local::PipeReader::adopt) does, with no resource slot of
    /// a driver: the reader owns the descriptor. On Linux and macOS, the descriptor gets
    /// `O_NONBLOCK` where the backend reads a pipe after a poll of its readiness, and loses it
    /// where the ring waits on the pipe. On Windows, `fd` is a handle that is open for overlapped
    /// I/O. So each worker of the runtime reads it with no thread that waits. The memory of the
    /// reader is charged to the budget of the runtime.
    ///
    /// # Errors
    ///
    /// A refusal, with `fd`, that gives `Reason::NotPipe` or `Reason::Direction`,
    /// `Reason::Unsupported` when the flag of the descriptor does not change or the handle has no
    /// overlapped I/O, `Reason::Budget` or `Reason::Allocation` for its memory, or
    /// `Reason::NoDriver` when no driver runs on this thread.
    pub fn adopt(fd: PipeEnd) -> Result<Self, Refused<PipeEnd>> {
        let pipe = submit_any(fd, |driver, fd| driver.adopt_plain_pipe(fd, true))?;
        Ok(Self {
            pipe,
            read: Direction::default(),
        })
    }

    /// Receives into the capacity of `buffer` after its initialized bytes, as
    /// [`local::PipeReader::recv`](crate::local::PipeReader::recv) does. A count of 0 is the end of
    /// the stream: each write end closed. A drop of the future asks for a cancel.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`].
    pub fn recv(&mut self, buffer: Backing) -> Result<Operation<'_, (io::Result<usize>, Backing)>, Refused<Backing>> {
        let Self { pipe, read } = self;
        submit_any(buffer, |driver, buffer| read.recv(driver, pipe, buffer))?;
        Ok(Operation::borrowed(read, driver::PIPE.output))
    }

    /// Closes the reader: the close cancels the receive that runs, waits until it ends, releases
    /// the bytes that no receive took, and closes the descriptor. A writer then gets `EPIPE`.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::close`].
    pub fn close(self) -> Result<Operation<'static, Closed>, Reason> {
        close((self.pipe, self.read, Direction::default(), None))
    }
}

/// The write end of a pipe that moves with its task: a pipe end that you give, or the standard
/// input of a child.
///
/// A send borrows the writer, so one send runs at a time. The stream rules of a [`TcpStream`]
/// apply: a dropped send runs on, and a failed or partial dropped send fails the writer. A drop of
/// the writer cancels its send and closes the descriptor when the send ended: the reader then reads
/// the end of the stream.
#[derive(Debug)]
pub struct PipeWriter {
    pipe: PlainFd,
    write: Direction,
}

impl PipeWriter {
    /// Takes `fd`, the write end of a pipe or a FIFO, as [`PipeReader::adopt`] takes a read end.
    ///
    /// # Errors
    ///
    /// As for [`PipeReader::adopt`].
    pub fn adopt(fd: PipeEnd) -> Result<Self, Refused<PipeEnd>> {
        let pipe = submit_any(fd, |driver, fd| driver.adopt_plain_pipe(fd, false))?;
        Ok(Self {
            pipe,
            write: Direction::default(),
        })
    }

    /// Sends the bytes of `lease`, as [`local::PipeWriter::send`](crate::local::PipeWriter::send)
    /// does. A send to a pipe whose read end closed gives `EPIPE`, because a Rust program ignores
    /// `SIGPIPE`. A drop of the future does not cancel the send.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the lease.
    pub fn send(&mut self, lease: Lease) -> Result<Operation<'_, (io::Result<usize>, Lease)>, Refused<Lease>> {
        send(&self.pipe, &mut self.write, None, lease, Kind::Send)
    }

    /// Sends each byte of `lease`, as [`TcpStream::send_all`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the lease.
    pub fn send_all(&mut self, lease: Lease) -> Result<Operation<'_, (io::Result<usize>, Lease)>, Refused<Lease>> {
        send(&self.pipe, &mut self.write, None, lease, Kind::SendAll)
    }

    /// Sends the bytes of `regions` in order, in one operation, as
    /// [`local::PipeWriter::send_vectored`](crate::local::PipeWriter::send_vectored) does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the regions.
    pub fn send_vectored(
        &mut self,
        regions: Regions,
    ) -> Result<Operation<'_, (io::Result<usize>, Regions)>, Refused<Regions>> {
        send_vectored(&self.pipe, &mut self.write, None, regions)
    }

    /// Closes the writer: the close cancels the send that runs, a dropped send too, waits until it
    /// ends, and closes the descriptor. The reader then reads the end of the stream. The future
    /// gives the progress that dropped sends owe.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::close`].
    pub fn close(self) -> Result<Operation<'static, Closed>, Reason> {
        close((self.pipe, Direction::default(), self.write, None))
    }
}

/// A child process that moves with its task.
///
/// Its home is the driver of the worker that spawns or adopts it. That driver keeps its child
/// slot, observes its exit, and reaps it once, for the life of the child, while the task moves. A
/// wait polls on any worker, and a turn of the home wakes it. A signal or a kill runs at once on
/// the worker of the call, under the lock that the home takes to reap the child. So the signal
/// never reaches a reused process ID or group, and the call gives its outcome at once, as the call
/// of [`local::Child`](crate::local::Child) does. The piped standard streams are movable pipe ends.
///
/// Its end policy applies at [`Child::close`] and at its drop, at its home: a child with `End::Kill`
/// dies, and a child with `End::Keep` runs on, and its home still reaps it.
#[derive(Debug)]
pub struct Child {
    /// The write end of the standard input, when the command piped it.
    pub stdin: driver::ChildPipe<PipeWriter>,
    /// The read end of the standard output, when the command piped it.
    pub stdout: driver::ChildPipe<PipeReader>,
    /// The read end of the standard error, when the command piped it.
    pub stderr: driver::ChildPipe<PipeReader>,
    pid: u32,
    exit: driver::MovableExit,
}

/// The memory of each piped standard stream of a child, in the order input, output, error.
type Rooms = [Option<Room>; 3];

impl Child {
    /// The memory of a pipe end for each stream that `piped` names.
    fn rooms(piped: [bool; 3]) -> Result<Rooms, Reason> {
        let [stdin, stdout, stderr] = piped.map(|piped| piped.then(Room::new).transpose());
        Ok([stdin?, stdout?, stderr?])
    }

    /// Adoption reserves memory first. After launch, a refusal affects only that pipe.
    fn with_rooms(parts: MovableChild, rooms: Rooms) -> Self {
        let [stdin, stdout, stderr] = parts.pipes;
        let [input, output, error] = rooms;
        let pipe = |end: Result<PipeEnd, _>, room: Option<Room>| {
            let end = end?;
            let room = room
                .map_or_else(Room::new, Ok)
                .map_err(|reason| Refused::new(reason, ()))?;
            Ok(room.pipe(end))
        };
        let reader = |pipe| PipeReader {
            pipe,
            read: Direction::default(),
        };
        Self {
            stdin: stdin.map(|end| {
                pipe(end, input).map(|pipe| PipeWriter {
                    pipe,
                    write: Direction::default(),
                })
            }),
            stdout: stdout.map(|end| pipe(end, output).map(reader)),
            stderr: stderr.map(|end| pipe(end, error).map(reader)),
            pid: parts.pid,
            exit: parts.exit,
        }
    }

    fn spawned(result: i32, held: &mut Held) -> Option<io::Result<Self>> {
        Some(driver::spawned_movable(result, held)?.map(|parts| Self::with_rooms(parts, [None, None, None])))
    }

    /// Spawns `command` with `options`, as [`local::Child::spawn`](crate::local::Child::spawn)
    /// does, with the driver of this worker as the home of the child. The spawn runs on the
    /// blocking service of the runtime. A drop of the future ends only the interest: the child
    /// starts, and its end policy applies as at a drop of the child.
    ///
    /// # Errors
    ///
    /// A refusal, with `command`, with the reasons of `Driver::spawn` other than
    /// `Reason::Resources`, `Reason::Blocking` when the runtime has no blocking service, or
    /// `Reason::NoDriver` when no driver runs on this thread. The future reports a launch error.
    /// After launch, each [`driver::ChildPipe`] reports its own failure, including `Reason::Budget`
    /// or `Reason::Allocation`. The caller still receives the child.
    #[expect(clippy::result_large_err, reason = "a refusal gives the caller its `Command` back")]
    pub fn spawn(
        command: Command,
        options: ChildOptions,
    ) -> Result<Operation<'static, io::Result<Self>>, Refused<Command>> {
        let place = submit_any(command, |driver, command| driver.spawn_movable(command, options))?;
        Ok(Operation::owned(place, Self::spawned))
    }

    /// Takes `child`, which you started, with `options`, as
    /// [`local::Child::adopt`](crate::local::Child::adopt) does, with the driver of this worker as
    /// the home of the child. The memory of its pipe ends comes first, so a refusal gives the
    /// child back unchanged.
    ///
    /// # Errors
    ///
    /// A refusal, with `child`, with the reasons of `Driver::adopt_child` other than
    /// `Reason::Resources`, `Reason::Budget` or `Reason::Allocation` for the memory of a pipe end,
    /// or `Reason::NoDriver` when no driver runs on this thread.
    pub fn adopt(child: std::process::Child, options: ChildOptions) -> Result<Self, Refused<std::process::Child>> {
        let rooms = match Self::rooms([child.stdin.is_some(), child.stdout.is_some(), child.stderr.is_some()]) {
            Ok(rooms) => rooms,
            Err(reason) => return Refused::err(reason, child),
        };
        let parts = submit_any(child, |driver, child| driver.adopt_movable(child, options))?;
        Ok(Self::with_rooms(parts, rooms))
    }

    /// Takes the child of the process descriptor `process`, which you started with a spawn path of
    /// your own, with `options`, as
    /// [`local::Child::adopt_pidfd`](crate::local::Child::adopt_pidfd) does, with the driver of
    /// this worker as the home of the child.
    ///
    /// # Errors
    ///
    /// A refusal, with `process`, with the reasons of `Driver::adopt_pidfd`, or `Reason::NoDriver`
    /// when no driver runs on this thread.
    #[cfg(linux_kernel)]
    pub fn adopt_pidfd(process: OwnedFd, options: ChildOptions) -> Result<Self, Refused<OwnedFd>> {
        let parts = submit_any(process, |driver, process| driver.adopt_pidfd_movable(process, options))?;
        Ok(Self::with_rooms(parts, [None, None, None]))
    }

    /// Takes the child of the process handle `process`, which you started with a spawn path of
    /// your own, with the end `end`, as
    /// [`local::Child::adopt_process`](crate::local::Child::adopt_process) does, with the driver of
    /// this worker as the home of the child. With `job`, the Job Object that holds the child is
    /// its tree.
    ///
    /// # Errors
    ///
    /// A refusal, with `process` and `job`, with the reasons of `Driver::adopt_process`, or
    /// `Reason::NoDriver` when no driver runs on this thread.
    #[cfg(target_os = "windows")]
    pub fn adopt_process(
        process: OwnedHandle,
        job: Option<OwnedHandle>,
        end: driver::End,
    ) -> Result<Self, Refused<(OwnedHandle, Option<OwnedHandle>)>> {
        let parts = submit_any((process, job), |driver, (process, job)| {
            driver.adopt_process_movable(process, job, end)
        })?;
        Ok(Self::with_rooms(parts, [None, None, None]))
    }

    /// The process ID of the child.
    #[must_use]
    pub const fn id(&self) -> u32 {
        self.pid
    }

    /// Gives a future of the exit status of the child, as
    /// [`local::Child::wait`](crate::local::Child::wait) does. It polls on any worker. A drop of the
    /// future ends nothing: the home still reaps the child, and the next wait gives the status.
    pub const fn wait(&mut self) -> Wait<'_> {
        self.exit.wait()
    }

    /// Sends `signal` to the child, at once on this worker, as
    /// [`local::Child::signal`](crate::local::Child::signal) does.
    ///
    /// # Errors
    ///
    /// `SignalChildError::Reaped` after the reap, also after a reap by another waiter of the
    /// process, and `SignalChildError::System` when the system refuses the signal.
    #[cfg(unix)]
    pub fn signal(&self, signal: Signal) -> Result<(), SignalChildError> {
        self.exit.send(signal, false)
    }

    /// Kills the child, at once on this worker, as
    /// [`local::Child::kill`](crate::local::Child::kill) does: with `SIGKILL`, and on Windows
    /// through its process handle. The wait then gives the status.
    ///
    /// # Errors
    ///
    /// `SignalChildError::Reaped` after the reap, also after a reap by another waiter of the
    /// process, and `SignalChildError::System` when the system refuses the kill.
    pub fn kill(&self) -> Result<(), SignalChildError> {
        self.exit.kill(false)
    }

    /// Sends `signal` to each process of the tree of the child, as
    /// [`local::Child::signal_tree`](crate::local::Child::signal_tree) does.
    ///
    /// # Errors
    ///
    /// As for [`Child::signal`], and `SignalChildError::NoTree` for a child with no tree.
    #[cfg(unix)]
    pub fn signal_tree(&self, signal: Signal) -> Result<(), SignalChildError> {
        self.exit.send(signal, true)
    }

    /// Kills each process of the tree of the child, as
    /// [`local::Child::kill_tree`](crate::local::Child::kill_tree) does: with `SIGKILL` to its
    /// process group, and on Windows through its Job Object.
    ///
    /// # Errors
    ///
    /// As for [`Child::kill`], and `SignalChildError::NoTree` for a child with no tree.
    pub fn kill_tree(&self) -> Result<(), SignalChildError> {
        self.exit.kill(true)
    }

    /// Closes the child by its end policy, at its home, as its drop does. Its pipe ends stay open
    /// until their own close or drop.
    pub fn close(self) {
        drop(self);
    }
}

/// Registers a stream of `signal` at the driver of the worker that makes this call, as
/// [`local::signal`](crate::local::signal) does. That driver is the home of the stream for its
/// life: the handler of the signal writes the wake descriptor of the home, and a turn of the home
/// wakes the stream. The stream moves with its task, and its poll on any worker reads whether the
/// signal arrived. So while the worker of the home runs a task that does not yield, the wake of a
/// task that waits on another worker comes at the next turn of the home.
///
/// # Errors
///
/// The [`SignalError`](driver::SignalError) of the driver, and `NoDriver` when no driver runs on
/// this thread.
pub fn signal(
    signal: driver::Signal,
    escalation: driver::Escalation,
) -> Result<driver::SignalStream, driver::SignalError> {
    crate::local::signal(signal, escalation)
}

/// The future of a wait of the send queue of a movable stream: [`TcpStream::room`] or
/// [`TcpStream::settled`]. It polls the queue on any worker, submits nothing, and a drop of it
/// changes nothing: the queue sends on.
#[derive(Debug)]
#[must_use = "a wait does nothing unless it is polled"]
pub struct SendWait<'a> {
    queue: Option<&'a QueueHandle>,
    want: Want,
}

impl Future for SendWait<'_> {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut core::task::Context<'_>) -> Poll<Self::Output> {
        match self.queue {
            Some(queue) => queue.poll(self.want, cx),
            None => Poll::Ready(Err(io::ErrorKind::Unsupported.into())),
        }
    }
}

/// The read half of a [`TcpStream`]: its receives borrow it.
#[derive(Debug)]
pub struct ReadHalf<'a> {
    socket: &'a PlainFd,
    read: &'a mut Direction,
}

impl ReadHalf<'_> {
    /// Receives into the capacity of `buffer` after its initialized bytes, as
    /// [`TcpStream::recv`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`].
    pub fn recv(&mut self, buffer: Backing) -> Result<Operation<'_, (io::Result<usize>, Backing)>, Refused<Backing>> {
        receive(self.socket, self.read, buffer, &STREAM)
    }

    /// Receives into a buffer that the kernel selects, as [`TcpStream::recv_selected`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv_selected`].
    pub fn recv_selected(&mut self) -> Result<Operation<'_, io::Result<Backing>>, Refused<()>> {
        recv_selected(self.socket, self.read)
    }
}

/// The write half of a [`TcpStream`]: its sends borrow it.
#[derive(Debug)]
pub struct WriteHalf<'a> {
    socket: &'a PlainFd,
    write: &'a mut Direction,
    queue: Option<&'a QueueHandle>,
}

impl WriteHalf<'_> {
    /// Sends the bytes of `lease`, as [`TcpStream::send`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::send`].
    pub fn send(&mut self, lease: Lease) -> Result<Operation<'_, (io::Result<usize>, Lease)>, Refused<Lease>> {
        send(self.socket, self.write, self.queue, lease, Kind::Send)
    }

    /// Sends each byte of `lease`, as [`TcpStream::send_all`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::send`].
    pub fn send_all(&mut self, lease: Lease) -> Result<Operation<'_, (io::Result<usize>, Lease)>, Refused<Lease>> {
        send(self.socket, self.write, self.queue, lease, Kind::SendAll)
    }

    /// Sends the bytes of `regions` in order, as [`TcpStream::send_vectored`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::send_vectored`].
    pub fn send_vectored(
        &mut self,
        regions: Regions,
    ) -> Result<Operation<'_, (io::Result<usize>, Regions)>, Refused<Regions>> {
        send_vectored(self.socket, self.write, self.queue, regions)
    }

    /// Admits `lease` to the send queue, as [`TcpStream::admit`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::admit`].
    pub fn admit(&mut self, lease: Lease) -> Result<u64, Refused<Lease>> {
        admit(self.socket, self.write, self.queue, lease)
    }

    /// Admits `leases` to the send queue in their order, as [`TcpStream::admit_vectored`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::admit_vectored`].
    pub fn admit_vectored(&mut self, leases: &mut [Lease]) -> Result<u64, Refused<usize>> {
        admit_vectored(self.socket, self.write, self.queue, leases)
    }

    /// Admits `range` of a file to the send queue, as [`TcpStream::admit_file`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::admit_file`].
    #[cfg(unix)]
    pub fn admit_file(&mut self, range: driver::FileRange) -> Result<u64, Refused<driver::FileRange>> {
        admit_file(self.socket, self.write, self.queue, range)
    }

    /// The progress of the send queue, as [`TcpStream::accepted`] gives it.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::accepted`].
    pub fn accepted(&self) -> io::Result<Accepted> {
        accepted(self.queue)
    }

    /// Waits for room in the send queue, as [`TcpStream::room`] does.
    pub fn room(&mut self, len: usize) -> SendWait<'_> {
        SendWait {
            queue: self.queue,
            want: Want::Room(len),
        }
    }

    /// Waits for the acceptance of the send queue up to `end`, as [`TcpStream::settled`] does.
    pub fn settled(&mut self, end: u64) -> SendWait<'_> {
        SendWait {
            queue: self.queue,
            want: Want::Settled(end),
        }
    }

    /// Ends the write side of the stream, as [`TcpStream::shutdown_write`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::shutdown_write`].
    pub fn shutdown_write(&mut self) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        shutdown_write(self.socket, self.write, self.queue)
    }
}

/// Starts a receive into a buffer of the worker on `socket` in its direction `read`: an operation, or a receive
/// that waits for readiness.
fn recv_selected<'a>(
    socket: &'a PlainFd,
    read: &'a mut Direction,
) -> Result<Operation<'a, io::Result<Backing>>, Refused<()>> {
    // A receive that the direction kept needs no driver.
    if read.resume_kept(Kind::Selected) {
        return Ok(Operation::borrowed(read, SELECTED.receives.output));
    }
    #[cfg(unix)]
    let mut waits = false;
    submit_any((), |driver, ()| {
        #[cfg(unix)]
        if driver.provides() && read.waits_ready(driver, socket) {
            waits = true;
            return Ok(());
        }
        (SELECTED.start)(read, driver, socket, ())
    })?;
    #[cfg(unix)]
    if waits {
        let ready = Ready {
            socket,
            loan: None,
            receives: &SELECTED.receives,
            start: Some(SELECTED.start),
        };
        return Ok(Operation::ready(read, ready, SELECTED.receives.output));
    }
    Ok(Operation::borrowed(read, SELECTED.receives.output))
}

/// Polls a receive into the buffer of the caller for a poll form, which leaves no future: one that waits for
/// readiness, which leaves `buffer` to the caller, or the operation that `read` keeps.
fn poll_receive<T>(
    socket: &PlainFd,
    read: &mut Direction,
    cx: &mut Context<'_>,
    buffer: &mut Option<Backing>,
    calls: &Calls<T>,
) -> Poll<Result<T, Refused<()>>> {
    #[cfg(unix)]
    if buffer.is_some() && read.polls_ready(socket) {
        let call = || {
            let mut loan = buffer.take().map(WriteLoan::new);
            let received = socket.receive_now(&mut loan, &calls.receives);
            *buffer = loan.map(WriteLoan::into_inner);
            received
        };
        let received = ready!(crate::coop::poll(cx, |cx| poll_ready(socket, cx, call)));
        return Poll::Ready(received.map_err(|_gone| Refused::new(Reason::Resource, ())));
    }
    poll_kept(read, calls.receives.kind, cx, calls.receives.output, |read| {
        let taken = buffer.take().ok_or(Refused::new(Reason::Buffers, ()))?;
        submit_any(taken, |driver, taken| (calls.start)(read, driver, socket, taken))
            .map_err(|refused| refused.map(|taken| *buffer = Some(taken)))
    })
}

/// [`poll_receive`] into a buffer of the worker. When the worker has no free one at the data, an operation waits for
/// it.
fn poll_selected<T>(
    socket: &PlainFd,
    read: &mut Direction,
    cx: &mut Context<'_>,
    calls: &Calls<T, ()>,
) -> Poll<Result<T, Refused<()>>> {
    #[cfg(unix)]
    if read.polls_ready(socket) {
        let call = || select(socket, &calls.receives);
        match ready!(crate::coop::poll(cx, |cx| poll_ready(socket, cx, call))) {
            Ok(Some(received)) => return Poll::Ready(Ok(received)),
            Ok(None) => {}
            Err(_gone) => return Poll::Ready(Refused::err(Reason::Resource, ())),
        }
    }
    poll_kept(read, calls.receives.kind, cx, calls.receives.output, |read| {
        submit_any((), |driver, ()| (calls.start)(read, driver, socket, ()))
    })
}

/// Polls the operation that `direction` keeps for a poll form, after `start` starts it when the
/// direction keeps none, and makes its output with `output`. A `Pending` poll leaves the operation
/// with the direction, with no cancel.
fn poll_kept<T>(
    direction: &mut Direction,
    kind: Kind,
    cx: &mut Context<'_>,
    output: fn(i32, &mut Held) -> Option<T>,
    start: impl FnOnce(&mut Direction) -> Result<(), Refused<()>>,
) -> Poll<Result<T, Refused<()>>> {
    if !direction.resume_kept(kind) {
        start(direction)?;
    }
    let mut operation = Operation::borrowed(direction, output);
    let polled = Pin::new(&mut operation).poll(cx);
    if polled.is_pending() {
        operation.keep();
    }
    polled.map_err(|Ended| Refused::new(Reason::Resource, ()))
}

/// The start of the operation of a receive into `B`: the buffer of the caller, or `()` for a buffer of the worker.
type Start<B> = fn(&mut Direction, &mut driver::Driver, &PlainFd, B) -> Result<(), Refused<B>>;

/// A receive into `B` that gives `T`: the start of its operation, and its kind.
struct Calls<T, B = Backing> {
    start: Start<B>,
    receives: Receives<T>,
}

/// The receive of a stream.
const STREAM: Calls<driver::ReceivedBytes> = Calls {
    start: Direction::recv,
    receives: driver::STREAM,
};

/// The receive of a stream into a buffer of the worker.
const SELECTED: Calls<io::Result<Backing>, ()> = Calls {
    start: Direction::recv_selected,
    receives: driver::SELECTED,
};

/// Starts a receive into `buffer` on `socket` in its direction `read`: an operation, or a receive
/// that waits for readiness.
#[inline]
fn receive<'a, T>(
    socket: &'a PlainFd,
    read: &'a mut Direction,
    buffer: Backing,
    calls: &'a Calls<T>,
) -> Result<Operation<'a, T>, Refused<Backing>> {
    #[cfg(unix)]
    let mut loan = None;
    submit_any(buffer, |driver, buffer| {
        #[cfg(unix)]
        if read.waits_ready(driver, socket) {
            loan = Some(WriteLoan::new(buffer));
            return Ok(());
        }
        (calls.start)(read, driver, socket, buffer)
    })?;
    #[cfg(unix)]
    if loan.is_some() {
        let ready = Ready {
            socket,
            loan,
            receives: &calls.receives,
            start: None,
        };
        return Ok(Operation::ready(read, ready, calls.receives.output));
    }
    Ok(Operation::borrowed(read, calls.receives.output))
}

/// Starts a send of `lease` on `socket` in its direction `write`, whose send queue is `queue`: one send
/// of the kernel ([`Kind::Send`]), or each byte of the lease ([`Kind::SendAll`]).
#[inline]
fn send<'a>(
    socket: &PlainFd,
    write: &'a mut Direction,
    queue: Option<&QueueHandle>,
    lease: Lease,
    kind: Kind,
) -> Result<Operation<'a, (io::Result<usize>, Lease)>, Refused<Lease>> {
    let lease = unqueued(queue, lease)?;
    let now = submit_any(lease, |driver, lease| write.send(driver, socket, lease, kind))?;
    let output = if kind == Kind::SendAll {
        driver::sent_all
    } else {
        driver::sent
    };
    Ok(Operation::started(write, now, output))
}

/// Starts a vectored send of `regions` on `socket` in its direction `write`, whose send queue is
/// `queue`.
fn send_vectored<'a>(
    socket: &PlainFd,
    write: &'a mut Direction,
    queue: Option<&QueueHandle>,
    regions: Regions,
) -> Result<Operation<'a, (io::Result<usize>, Regions)>, Refused<Regions>> {
    let regions = unqueued(queue, regions)?;
    submit_any(regions, |driver, regions| write.send_vectored(driver, socket, regions))?;
    Ok(Operation::borrowed(write, driver::sent_regions))
}

/// Starts a half-close of `socket` in its direction `write`, whose send queue is `queue`.
fn shutdown_write<'a>(
    socket: &PlainFd,
    write: &'a mut Direction,
    queue: Option<&QueueHandle>,
) -> Result<Operation<'a, io::Result<()>>, Refused<()>> {
    unqueued(queue, ())?;
    submit_any((), |driver, ()| write.shutdown_write(driver, socket))?;
    Ok(Operation::borrowed(write, driver::shut))
}

/// Closes the resource of `parts`: the future gives its report. After a refusal, the drop of the
/// parts closes it.
fn close(parts: CloseParts) -> Result<Operation<'static, Closed>, Reason> {
    match submit_any(parts, Direction::close) {
        Ok(place) => Ok(Operation::owned(place, |_, held| held.closed)),
        Err(refused) => Err(refused.reason()),
    }
}

/// Gives `value` back when the send queue `queue` holds no byte, and else refuses it with
/// `Reason::Busy`: the queue owns the write direction until it is empty.
fn unqueued<V>(queue: Option<&QueueHandle>, value: V) -> Result<V, Refused<V>> {
    match queue {
        Some(queue) if queue.queued() => Refused::err(Reason::Busy, value),
        _ => Ok(value),
    }
}

/// Admits `lease` to the send queue `queue` of `socket`, whose write direction is `write`.
fn admit(
    socket: &PlainFd,
    write: &mut Direction,
    queue: Option<&QueueHandle>,
    lease: Lease,
) -> Result<u64, Refused<Lease>> {
    let Some(queue) = queue else {
        return Refused::err(Reason::Unsupported, lease);
    };
    submit_any(lease, |driver, lease| queue.admit(driver, socket, write, lease))
}

/// Admits `leases` to the send queue `queue` of `socket`, whose write direction is `write`.
fn admit_vectored(
    socket: &PlainFd,
    write: &mut Direction,
    queue: Option<&QueueHandle>,
    leases: &mut [Lease],
) -> Result<u64, Refused<usize>> {
    let Some(queue) = queue else {
        return Err(driver::refuse_leases(Reason::Unsupported, leases));
    };
    crate::task::with_driver(leases, |driver, leases| {
        queue.admit_vectored(driver, socket, write, leases)
    })
    .unwrap_or_else(|leases| Err(driver::refuse_leases(Reason::NoDriver, leases)))
}

/// Admits `range` to the send queue `queue` of `socket`, whose write direction is `write`.
#[cfg(unix)]
fn admit_file(
    socket: &PlainFd,
    write: &mut Direction,
    queue: Option<&QueueHandle>,
    range: driver::FileRange,
) -> Result<u64, Refused<driver::FileRange>> {
    let Some(queue) = queue else {
        return Refused::err(Reason::Unsupported, range);
    };
    submit_any(range, |driver, range| queue.admit_file(driver, socket, write, range))
}

/// The progress of the send queue `queue`, or `Unsupported` with no queue.
fn accepted(queue: Option<&QueueHandle>) -> io::Result<Accepted> {
    queue
        .map(QueueHandle::accepted)
        .ok_or_else(|| io::ErrorKind::Unsupported.into())
}

/// The place of the operation of a future: the direction that the future borrows, its own place
/// when the operation has no resource yet, or for an operation of a file, which no direction
/// orders, the operation itself.
enum Place<'a, T> {
    /// The operation ended in its call. Only its output remains.
    Now(Option<T>),
    /// The direction with the operation, or with none for a receive that waits for readiness: it keeps the direction,
    /// so no other operation starts there.
    Borrowed {
        direction: &'a mut Direction,
        #[cfg(unix)]
        ready: Option<Ready<'a, T>>,
    },
    Owned(Direction),
    Single(Single),
}

/// A receive that waits for readiness, with no operation: it calls the socket on the thread that polls it.
#[cfg(unix)]
struct Ready<'a, T> {
    socket: &'a PlainFd,
    /// The buffer of the caller.
    loan: Option<WriteLoan<Backing>>,
    receives: &'a Receives<T>,
    /// For a receive into a buffer of the worker, with no `loan`: the start of the operation that waits for a buffer,
    /// when the worker that polls has no free one at the data.
    start: Option<Start<()>>,
}

#[cfg(unix)]
impl<T> Ready<'_, T> {
    /// Polls the receive, or ends it with `ECANCELED` after a cancel: the kernel never held its buffer. Gives `None`
    /// when an operation waits for a buffer of the worker from now on, in `direction`.
    fn poll(
        &mut self,
        direction: &mut Direction,
        cancelled: bool,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Option<T>, Gone>>> {
        let Self {
            socket,
            loan,
            receives,
            start,
        } = self;
        if cancelled {
            return Poll::Ready(Some(Ok(receives.failed(driver::ECANCELED, loan.take()))));
        }
        let received = ready!(crate::coop::poll(cx, |cx| {
            poll_ready(socket, cx, || match start {
                Some(_) => select(socket, receives),
                None => socket.receive_now(loan, receives).map(Some),
            })
        }));
        if let (Ok(None), Some(start)) = (&received, start) {
            let started = submit_any((), |driver, ()| start(direction, driver, socket, ()));
            // The driver has no room for the operation either.
            return Poll::Ready(started.err().map(|_| Ok(receives.failed(driver::ENOBUFS, None))));
        }
        Poll::Ready(Some(received))
    }
}

/// The future of one operation of a movable resource. It is `Send`, and it gives the result on the
/// thread that polls it, while the home of the operation stays driven. It wakes the waker of its
/// latest poll.
///
/// The future borrows the direction of its resource for `'a`, so no other operation starts in that
/// direction while it exists. The direction keeps the operation: a drop of the future ends no
/// interest, and the next operation of the direction, or the close, takes the result.
///
/// # Panics
///
/// A poll after the future gave `Ready` panics, as for the futures of the standard library.
pub struct Operation<'a, T> {
    place: Place<'a, T>,
    output: fn(i32, &mut Held) -> Option<T>,
    done: bool,
    /// [`Operation::cancel`] asked the home to cancel the operation.
    cancelled: AtomicBool,
}

impl<'a, T> Operation<'a, T> {
    const fn new(place: Place<'a, T>, output: fn(i32, &mut Held) -> Option<T>) -> Self {
        Self {
            place,
            output,
            done: false,
            cancelled: AtomicBool::new(false),
        }
    }

    const fn borrowed(direction: &'a mut Direction, output: fn(i32, &mut Held) -> Option<T>) -> Self {
        let place = Place::Borrowed {
            direction,
            #[cfg(unix)]
            ready: None,
        };
        Self::new(place, output)
    }

    /// The receive `ready`, which keeps `direction`.
    #[cfg(unix)]
    const fn ready(direction: &'a mut Direction, ready: Ready<'a, T>, output: fn(i32, &mut Held) -> Option<T>) -> Self {
        let ready = Some(ready);
        Self::new(Place::Borrowed { direction, ready }, output)
    }

    /// The operation of `direction`, or its output `now` when it ended in its call.
    #[inline]
    fn started(direction: &'a mut Direction, now: Option<T>, output: fn(i32, &mut Held) -> Option<T>) -> Self {
        if now.is_some() {
            Self::new(Place::Now(now), output)
        } else {
            Self::borrowed(direction, output)
        }
    }

    /// The operation of a file or of a path, which the future owns.
    const fn single(single: Single, output: fn(i32, &mut Held) -> Option<T>) -> Self {
        Self::new(Place::Single(single), output)
    }

    /// The identity of the operation that the future waits for, or `None` after the future gave
    /// its output, for a send that ended in its call, and for a receive that waits for readiness. A
    /// selected receive that takes over the receive of a dropped future has the identity of that
    /// receive.
    #[must_use]
    pub fn id(&self) -> Option<driver::OperationId> {
        if self.done {
            return None;
        }
        match &self.place {
            Place::Borrowed { direction, .. } => direction.id(),
            Place::Owned(direction) => direction.id(),
            Place::Single(single) => Some(single.id()),
            Place::Now(_) => None,
        }
    }

    /// Leaves the operation with its direction, with no cancel, for the next poll of a poll form
    /// ([`Direction::resume_kept`]).
    fn keep(mut self) {
        if let Place::Borrowed { direction, .. } = &mut self.place {
            direction.keep();
        }
        self.done = true;
    }

    /// Asks the home of the operation to cancel it. The future keeps its interest: it later gives
    /// the result, with the original buffer and its exact progress.
    pub fn cancel(&self) {
        if !self.done {
            self.cancelled.store(true, Ordering::Relaxed);
            match &self.place {
                #[cfg(unix)]
                Place::Borrowed { ready: Some(ready), .. } => ready.socket.wake_reader(),
                Place::Borrowed { direction, .. } => direction.cancel(),
                Place::Owned(direction) => direction.cancel(),
                Place::Single(single) => single.cancel(),
                Place::Now(_) => {}
            }
        }
    }
}

impl<T> Operation<'static, T> {
    const fn owned(place: Direction, output: fn(i32, &mut Held) -> Option<T>) -> Self {
        Self::new(Place::Owned(place), output)
    }
}

/// Polls a receive that waits for readiness: it takes the mark of readable data, and `call` calls the socket on this
/// thread, until it gives data, the end of the stream, or an error.
#[cfg(unix)]
#[inline]
fn poll_ready<T>(socket: &PlainFd, cx: &Context<'_>, mut call: impl FnMut() -> Option<T>) -> Poll<Result<T, Gone>> {
    loop {
        if let Err(gone) = ready!(socket.poll_readable(cx)) {
            return Poll::Ready(Err(gone));
        }
        if let Some(received) = call() {
            return Poll::Ready(Ok(received));
        }
    }
}

/// Receives into a buffer of the worker of this thread, which takes it back when no data waits. Gives
/// `Some(None)` when it has no free one, and the data keeps its mark.
#[cfg(unix)]
#[inline]
fn select<T>(socket: &PlainFd, receives: &Receives<T>) -> Option<Option<T>> {
    let buffer = crate::task::with_driver((), |driver, ()| driver.receive_buffer(false));
    let Ok(Some(buffer)) = buffer else {
        socket.keep_readable();
        return Some(None);
    };
    socket
        .receive_now(&mut Some(WriteLoan::new(buffer)), receives)
        .map(Some)
}

// The future never pins its output: a poll moves it out.
impl<T> Unpin for Operation<'_, T> {}

impl<T> Future for Operation<'_, T> {
    type Output = Result<T, Ended>;

    #[expect(
        clippy::panic,
        reason = "a poll after `Ready` breaks the contract of `Future`, and the caller has no recovery path"
    )]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            panic!("an `Operation` was polled after it gave `Ready`");
        }
        let this = &mut *self;
        let output = this.output;
        let taken = ready!(match &mut this.place {
            Place::Now(output) => crate::coop::poll(cx, |_| Poll::Ready(Ok(output.take()))),
            #[cfg(unix)]
            Place::Borrowed {
                direction,
                ready: ready @ Some(_),
            } => {
                let receive = ready
                    .as_mut()
                    .map(|ready| ready.poll(direction, *this.cancelled.get_mut(), cx));
                match ready!(receive.unwrap_or(Poll::Ready(None))) {
                    Some(received) => Poll::Ready(received),
                    None => {
                        *ready = None;
                        direction.poll(cx, output)
                    }
                }
            }
            Place::Borrowed { direction, .. } => direction.poll(cx, output),
            Place::Owned(direction) => direction.poll(cx, output),
            Place::Single(single) => single.poll(cx, output),
        });
        self.done = true;
        Poll::Ready(taken.ok().flatten().ok_or(Ended))
    }
}

impl<T> Drop for Operation<'_, T> {
    /// The direction keeps the operation. A selected receive with no cancel runs on for the next
    /// selected receive. Each other receive, an accept, or a connect gets a cancel. The operation
    /// of a file ends its interest as an operation of the driver does.
    fn drop(&mut self) {
        if !self.done {
            let cancelled = *self.cancelled.get_mut();
            match &mut self.place {
                Place::Borrowed { direction, .. } => direction.forgo(cancelled),
                Place::Owned(direction) => direction.forgo(cancelled),
                Place::Single(_) | Place::Now(_) => {}
            }
        }
    }
}

impl<T> fmt::Debug for Operation<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("Operation");
        match &self.place {
            Place::Borrowed { direction, .. } => debug.field("direction", direction),
            Place::Owned(direction) => debug.field("direction", direction),
            Place::Single(single) => debug.field("operation", single),
            Place::Now(_) => debug.field("ended", &true),
        };
        debug.finish_non_exhaustive()
    }
}

// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(not(loom))]
pub(crate) mod tests;
