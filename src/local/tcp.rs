//! TCP on a local owner: a listener, a stream, and the two halves of a stream.
//!
//! Each call has the meaning of the [`Driver`] call of the same name. A
//! direction of a stream runs one operation at a time: a receive borrows the read half, and a send
//! the write half. [`TcpStream::split`] gives both halves, so a receive and a send run at one time.
//! [`TcpStream::poll_recv_selected`] and [`TcpStream::poll_recv`] receive with no borrow between two
//! polls, for the tasks that share one stream.

use core::future::Future as _;
use core::mem;
use core::net::SocketAddr;
use core::pin::Pin;
use core::task::{Context, Poll, ready};
use std::io;
// The descriptor of a socket, as the platform names it.
#[cfg(unix)]
use std::os::fd::OwnedFd;
#[cfg(target_os = "windows")]
use std::os::windows::io::OwnedSocket as OwnedFd;

#[cfg(linux_kernel)]
use super::ZeroCopy;
use super::{
    Each, Home, Homed, Operation, ReadHalf, Receive, SendWait, Transmit, Want, WriteHalf, call, end_wait, poll_kept,
    submit,
};
use crate::buffer::{Backing, Lease};
#[cfg(unix)]
use crate::driver::FileRange;
use crate::driver::{
    self, Accepted, Cleanup, Closed, Completion, Driver, Reason, Refused, Regions, SendLimits, Shared, TcpOptions,
};
use crate::sync::Arc;
use crate::task::with_driver_task;

#[cfg(ktls_io)]
mod ktls;

/// A listening TCP socket whose home is the driver of the owner of this thread.
///
/// An accept borrows the listener, so one accept runs at a time. A drop of the listener closes it,
/// as [`TcpListener::close`] does, with no future.
#[derive(Debug)]
pub struct TcpListener {
    inner: Homed<driver::TcpListener>,
}

impl TcpListener {
    /// The listener that `operation` made.
    fn new(listener: driver::TcpListener, home: &Arc<Shared>) -> Self {
        let cleanup = Cleanup::new(home, listener.resource());
        Self {
            inner: Homed::new(listener, cleanup),
        }
    }

    /// Binds a TCP socket to `address` with `options`, and listens on it, as
    /// [`Driver::bind`](crate::driver::Driver::bind) does.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The future gives an error of the system.
    pub fn bind(address: SocketAddr, options: TcpOptions) -> Result<Operation<'static, io::Result<Self>>, Refused<()>> {
        let bind = submit((), |driver, ()| driver.bind(address, options))?;
        Ok(Operation::home(bind.with_output(|result, held, home| {
            driver::tcp_bound(result, held).map(|bound| bound.map(|listener| Self::new(listener, home)))
        })))
    }

    /// The local address of the listener.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.resource.local_addr()
    }

    /// Accepts a connection, as [`Driver::accept`](crate::driver::Driver::accept) does. The future
    /// gives the stream, whose home is the driver of the listener, and the address of its peer.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, when no driver runs on this
    /// thread, or with `Reason::Resource` when the listener has another home.
    pub fn accept(&mut self) -> Result<Operation<'_, io::Result<(TcpStream, SocketAddr)>>, Refused<()>> {
        let listener = &mut self.inner.resource;
        let accept = submit((), |driver, ()| driver.accept(listener))?;
        Ok(Operation::home(accept.with_output(|result, held, home| {
            driver::accepted(result, held)
                .map(|accepted| accepted.map(|(stream, peer)| (TcpStream::new(stream, home), peer)))
        })))
    }

    /// Steers the listener with the others of its group ([`driver::Spread`]). This thread runs
    /// `worker`, which is pinned to `cpu`.
    #[cfg(linux_kernel)]
    pub(crate) fn steer(&self, worker: u32, cpu: u32, spread: &crate::sync::Arc<driver::Spread>) {
        // The listener bound on this thread, so its driver is here.
        drop(call(|driver| {
            driver.steer(&self.inner.resource, worker, cpu, spread);
            Ok(())
        }));
    }

    /// The options of the socket, with the values of the kernel.
    ///
    /// # Errors
    ///
    /// An error of the system, or of the kind `NotFound` when no driver of this thread owns the
    /// listener.
    pub fn options(&self) -> io::Result<TcpOptions> {
        call(|driver| driver.options(&self.inner.resource))
    }

    /// Sets each option of `options` that is not `None`.
    ///
    /// # Errors
    ///
    /// An error of the system, or of the kind `NotFound` when no driver of this thread owns the
    /// listener.
    pub fn set_options(&self, options: TcpOptions) -> io::Result<()> {
        call(|driver| driver.set_options(&self.inner.resource, options))
    }

    /// Closes the listener, as [`Driver::close_listener`](crate::driver::Driver::close_listener)
    /// does.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The listener then closes as at its drop, with no report.
    pub fn close(self) -> Result<Operation<'static, Closed>, Reason> {
        self.inner.close(Driver::close_listener)
    }
}

/// A connection on its way to another worker, from [`TcpStream::detach`] to [`TcpStream::attach`]. It can go to
/// another thread. It keeps its place in the limit of the runtime
/// ([`Builder::connections`](crate::runtime::Builder::connections)). A drop closes the connection.
#[derive(Debug)]
#[must_use = "a drop closes the connection"]
pub struct DetachedStream(driver::Detached);

/// A connected TCP stream whose home is the driver of the owner of this thread.
///
/// The rules of [`driver::TcpStream`] apply: a dropped receive leaves its bytes to the next
/// receive, and a dropped send runs on. A drop of the stream closes it, as [`TcpStream::close`]
/// does, with no future.
#[derive(Debug)]
pub struct TcpStream {
    /// The receive of a poll form that waits. It ends before the stream closes.
    kept: Kept,
    inner: Homed<driver::TcpStream>,
}

/// The receive of a poll form that waits, which its stream keeps between two polls.
#[derive(Debug, Default)]
enum Kept {
    /// No receive waits.
    #[default]
    None,
    /// The record of the stream keeps the waiter of [`TcpStream::poll_recv_selected`]
    /// ([`Driver::poll_record`]).
    Record,
    /// The receive of [`TcpStream::poll_recv_selected`] is an operation of the driver.
    Selected(Operation<'static, io::Result<Backing>>),
    /// The receive of [`TcpStream::poll_recv`].
    Exact(Completion),
}

impl TcpStream {
    /// The stream of `inner`, with no receive that waits.
    const fn of(inner: Homed<driver::TcpStream>) -> Self {
        Self {
            kept: Kept::None,
            inner,
        }
    }

    /// The stream that `operation` made.
    fn new(stream: driver::TcpStream, home: &Arc<Shared>) -> Self {
        let cleanup = Cleanup::new(home, stream.resource());
        Self::of(Homed::new(stream, cleanup))
    }

    /// Ends the receive of a poll form that waits, as the drop of the future of that receive does:
    /// each other receive of the stream calls it first.
    fn end_polled(&mut self) {
        drop(self.take_exact());
    }

    /// The receive of [`TcpStream::poll_recv`] that waits. Another receive that waits ends.
    fn take_exact(&mut self) -> Option<Completion> {
        match mem::take(&mut self.kept) {
            Kept::Exact(receive) => return Some(receive),
            Kept::Record => end_wait(&self.inner.cleanup, false),
            // An operation ends at its drop.
            Kept::None | Kept::Selected(_) => {}
        }
        None
    }

    /// Connects a TCP socket with `options` to `address`, as
    /// [`Driver::connect`](crate::driver::Driver::connect) does.
    ///
    /// # Errors
    ///
    /// As for [`Driver::connect`](crate::driver::Driver::connect), and a refusal when no driver runs on
    /// this thread.
    pub fn connect(
        address: SocketAddr,
        options: TcpOptions,
    ) -> Result<Operation<'static, io::Result<Self>>, Refused<()>> {
        let connect = submit((), |driver, ()| driver.connect(address, options))?;
        Ok(Operation::home(connect.with_output(|result, held, home| {
            driver::connected(result, held).map(|stream| stream.map(|stream| Self::new(stream, home)))
        })))
    }

    /// Takes `fd`, a connected TCP socket, as a stream whose home is the driver of this thread, as
    /// [`Driver::adopt_stream`] does. For a connection of another worker, use [`TcpStream::attach`].
    ///
    /// # Errors
    ///
    /// A refusal, with `fd`, with the reason of [`Driver::adopt_stream`], or `Reason::NoDriver`
    /// when no driver runs on this thread.
    pub fn adopt(fd: OwnedFd) -> Result<Self, Refused<OwnedFd>> {
        submit(fd, |driver, fd| {
            let stream = driver.adopt_stream(fd)?;
            let cleanup = driver.cleanup(stream.resource());
            Ok(Self::of(Homed::new(stream, cleanup)))
        })
    }

    /// Makes a stream of `stream`, a connection that another worker gave with [`TcpStream::detach`]. Its
    /// home is the driver of this thread.
    ///
    /// # Errors
    ///
    /// A refusal, with `stream`: `Reason::Resources` or `Reason::Register`, as for
    /// [`Driver::adopt_stream`], or `Reason::NoDriver` when no driver runs on this thread.
    pub fn attach(stream: DetachedStream) -> Result<Self, Refused<DetachedStream>> {
        submit(stream.0, |driver, detached| {
            let stream = driver.attach_stream(detached)?;
            let cleanup = driver.cleanup(stream.resource());
            Ok(Self::of(Homed::new(stream, cleanup)))
        })
        .map_err(|refused| refused.map(DetachedStream))
    }

    /// Takes the stream from this worker, with no close, to give its connection to another worker, which
    /// calls [`TcpStream::attach`]. The connection keeps its place in the limit of the runtime
    /// ([`Builder::connections`](crate::runtime::Builder::connections)). An accepted stream that ran no
    /// operation has no state, so its detach succeeds.
    ///
    /// ```
    /// use rsasync::buffer::{Backing, Buffer as _, Lease};
    /// use rsasync::driver::TcpOptions;
    /// use rsasync::local::{TcpListener, TcpStream};
    /// use rsasync::runtime::{Runtime, WorkerId};
    ///
    /// type Error = Box<dyn std::error::Error + Send + Sync>;
    ///
    /// let runtime = Runtime::builder().local_workers(1).build()?;
    /// let mut handle = runtime.handle()?;
    /// runtime.block_on(async move {
    ///     let mut listener = TcpListener::bind("127.0.0.1:0".parse()?, TcpOptions::default())?.await??;
    ///     let connect = TcpStream::connect(listener.local_addr(), TcpOptions::default())?;
    ///     let (accepted, _peer) = listener.accept()?.await??;
    ///     let mut client = connect.await??;
    ///
    ///     // The acceptor gives the connection to worker 0, which echoes one message.
    ///     let connection = accepted.detach().map_err(|refused| refused.reason())?;
    ///     let echo = handle.spawn_on(WorkerId::new(0), move || async move {
    ///         let mut stream = TcpStream::attach(connection)?;
    ///         let (received, buffer) = stream.recv(Backing::from(Vec::with_capacity(64)))?.await?;
    ///         received?;
    ///         let (sent, _lease) = stream.send(Lease::from(buffer))?.await?;
    ///         Ok::<_, Error>(sent?)
    ///     })?;
    ///
    ///     client.send(Lease::from(b"ping".to_vec()))?.await?.0?;
    ///     let (received, buffer) = client.recv(Backing::from(Vec::with_capacity(64)))?.await?;
    ///     assert_eq!(&buffer.bytes()[..received?], b"ping");
    ///     assert_eq!(echo.await??, 4);
    ///     client.close()?.await?;
    ///     Ok::<(), Error>(())
    /// })??;
    /// # Ok::<(), Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// A refusal, with the stream, with the reason of [`Driver::release_stream`], or
    /// `Reason::NoDriver` when no driver runs on this thread.
    pub fn detach(self) -> Result<DetachedStream, Refused<Self>> {
        self.end(Driver::detach_stream).map(DetachedStream)
    }

    /// Gives the descriptor of the stream, with no close, as [`Driver::release_stream`] does, for code that
    /// does not use this runtime. The connection leaves the limit of the runtime. To give it to another
    /// worker, use [`TcpStream::detach`].
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::detach`].
    pub fn into_fd(self) -> Result<OwnedFd, Refused<Self>> {
        self.end(Driver::release_stream)
    }

    /// Takes the stream from its driver with `end`.
    fn end<T>(
        mut self,
        end: impl FnOnce(&mut Driver, driver::TcpStream) -> Result<T, Refused<driver::TcpStream>>,
    ) -> Result<T, Refused<Self>> {
        self.end_polled();
        self.inner.end(end).map_err(|refused| refused.map(Self::of))
    }

    /// The read half and the write half, so that a receive and a send run at one time.
    pub fn split(&mut self) -> (ReadHalf<'_>, WriteHalf<'_>) {
        self.end_polled();
        let (read, write) = self.inner.resource.split();
        (
            ReadHalf {
                read,
                home: &self.inner.cleanup,
                _home: Home::default(),
            },
            WriteHalf {
                write,
                home: &self.inner.cleanup,
                _home: Home::default(),
            },
        )
    }

    /// Receives into the capacity of `buffer` after its initialized bytes, as
    /// [`Driver::recv`](crate::driver::Driver::recv) does.
    ///
    /// # Errors
    ///
    /// A refusal, with the buffer, when the driver has no room for the operation, when no driver
    /// runs on this thread, or with `Reason::Resource` when the stream has another home.
    pub fn recv(&mut self, buffer: Backing) -> Result<Operation<'_, (io::Result<usize>, Backing)>, Refused<Backing>> {
        self.end_polled();
        let stream = &mut self.inner.resource;
        submit(buffer, |driver, buffer| driver.recv(stream, buffer)).map(Operation::home)
    }

    /// Receives into a buffer that the kernel selects from the provided buffers of the worker when
    /// the bytes come, as [`Driver::recv_selected`](crate::driver::Driver::recv_selected) does: a
    /// receive that waits holds no buffer. The future gives the buffer with the received bytes,
    /// and an empty buffer at the end of the stream. A worker has these buffers by
    /// [`Builder::receive_buffers`](crate::runtime::Builder::receive_buffers).
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], and `Reason::Buffers` when the worker has no provided buffers.
    pub fn recv_selected(&mut self) -> Result<Receive<'_>, Refused<()>> {
        self.end_polled();
        Receive::start(self.inner.resource.as_mut(), &self.inner.cleanup)
    }

    /// Polls a receive into a buffer that the kernel selects, as [`TcpStream::recv_selected`]
    /// receives, with no future: the stream keeps the receive and its waiter between two polls.
    /// So the tasks that share one stream each borrow it only for a call. One task waits for
    /// bytes, and the others send with [`TcpStream::admit`] while it waits:
    ///
    /// ```
    /// use std::cell::RefCell;
    /// use std::future::poll_fn;
    /// use std::rc::Rc;
    ///
    /// use rsasync::buffer::{Backing, Buffer as _, Lease};
    /// use rsasync::driver::{SendLimits, TcpOptions};
    /// use rsasync::local::{TcpListener, TcpStream};
    /// use rsasync::runtime::Runtime;
    /// use rsasync::task;
    ///
    /// let runtime = Runtime::builder().build()?;
    /// runtime.block_on(async {
    ///     let mut listener = TcpListener::bind("127.0.0.1:0".parse()?, TcpOptions::default())?.await??;
    ///     let connect = TcpStream::connect(listener.local_addr(), TcpOptions::default())?;
    ///     let (mut server, _peer) = listener.accept()?.await??;
    ///     let mut client = connect.await??;
    ///     server.set_send_limits(SendLimits::default())?;
    ///     let server = Rc::new(RefCell::new(server));
    ///
    ///     // This task waits for the request. It borrows the stream only in each poll.
    ///     let reader = Rc::clone(&server);
    ///     let request = task::spawn_local(async move {
    ///         poll_fn(|cx| reader.borrow_mut().poll_recv_selected(cx)).await
    ///     })?;
    ///
    ///     // While it waits, the root sends on the same stream.
    ///     server.borrow_mut().admit(Lease::from(b"hello".to_vec()))?;
    ///     let (received, buffer) = client.recv(Backing::from(Vec::with_capacity(64)))?.await?;
    ///     assert_eq!(&buffer.bytes()[..received?], b"hello");
    ///
    ///     client.send_all(Lease::from(b"ping".to_vec()))?.await?.0?;
    ///     assert_eq!(request.await???.bytes(), b"ping");
    ///     Ok::<(), Box<dyn std::error::Error>>(())
    /// })??;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// `Pending` says that the receive waits. The waker of the latest poll wakes when the receive
    /// has a buffer, the end of the stream, or an error: poll again to take it. No other event of
    /// the stream wakes it. `Ready` ends the receive, and the next poll starts a new one. Each other
    /// receive of the stream and [`TcpStream::split`] end a receive that waits, as the drop of the
    /// future of `recv_selected` does, so no byte is lost.
    ///
    /// # Errors
    ///
    /// A refusal as for [`TcpStream::recv_selected`], at each poll that starts or takes the
    /// receive. `Reason::Resource` also says that the driver ended before the receive gave its
    /// result.
    pub fn poll_recv_selected(&mut self, cx: &mut Context<'_>) -> Poll<Result<io::Result<Backing>, Refused<()>>> {
        let Self { kept, inner } = self;
        if matches!(kept, Kept::Exact(_)) {
            *kept = Kept::None;
        }
        let record = match *kept {
            Kept::Selected(_) => Poll::Pending,
            _ => {
                let (reader, resource) = (inner.resource.as_mut(), inner.cleanup.resource());
                // One call of the driver polls the record of the stream, or starts the operation.
                crate::coop::poll(cx, |cx| {
                    let polled = with_driver_task(cx.waker(), (), |driver, polled, ()| {
                        if matches!(kept, Kept::None) && !driver.by_record(reader)? {
                            let receive = driver.home_call(|driver| driver.recv_selected(reader))?;
                            *kept = Kept::Selected(Operation::detached(receive));
                            return Ok(Poll::Pending);
                        }
                        let poll = driver.poll_record(resource, false, || polled.task(), polled.waker());
                        *kept = match poll {
                            Some(Poll::Pending) => Kept::Record,
                            _ => Kept::None,
                        };
                        poll.ok_or(Refused::new(Reason::Resource, ()))
                    });
                    match polled.unwrap_or_else(|()| Refused::err(Reason::NoDriver, ())) {
                        Ok(poll) => poll.map(Ok),
                        Err(refused) => Poll::Ready(Err(refused)),
                    }
                })
            }
        };
        let Kept::Selected(receive) = kept else {
            return record;
        };
        let output = ready!(Pin::new(receive).poll(cx));
        *kept = Kept::None;
        Poll::Ready(output.map_err(|driver::Ended| Refused::new(Reason::Resource, ())))
    }

    /// Polls a receive into the capacity of `buffer`, as [`TcpStream::recv`] receives, with no future:
    /// the stream keeps the receive and its waiter between two polls, as
    /// [`TcpStream::poll_recv_selected`] does. So a protocol can receive exactly the bytes that it
    /// needs, for example the rest of one record, and no byte after them.
    ///
    /// A poll with no receive that waits takes `buffer` and starts one. `Ready` gives the count of
    /// the received bytes, and the buffer. Each other receive of the stream and [`TcpStream::split`]
    /// end a receive that waits. Its bytes go to the next receive, and its buffer is lost.
    ///
    /// # Errors
    ///
    /// A refusal as for [`TcpStream::recv`], at a poll that starts the receive, which leaves the
    /// buffer in `buffer`, and `Reason::Buffers` when `buffer` is `None` there. `Reason::Resource`
    /// also says that the driver ended before the receive gave its result.
    pub fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
        buffer: &mut Option<Backing>,
    ) -> Poll<Result<driver::ReceivedBytes, Refused<()>>> {
        let mut receive = self.take_exact();
        let stream = &mut self.inner.resource;
        let polled = poll_kept(&mut receive, cx, driver::received, |driver| {
            let taken = buffer.take().ok_or(Refused::new(Reason::Buffers, ()))?;
            let receive = driver.recv(stream, taken);
            receive.map_err(|refused| refused.map(|taken| *buffer = Some(taken)))
        });
        self.kept = receive.map_or(Kept::None, Kept::Exact);
        polled
    }

    /// Sends the bytes of `lease`, as [`Driver::send`](crate::driver::Driver::send) does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the lease.
    pub fn send(&mut self, lease: Lease) -> Result<Transmit<'_>, Refused<Lease>> {
        Transmit::start(self.inner.resource.as_mut(), &self.inner.cleanup, lease, Each::Send)
    }

    /// Sends each byte of `lease`, as [`Driver::send_all`](crate::driver::Driver::send_all) does,
    /// in as many sends of the kernel as it takes. The future gives the length of the lease, and
    /// the lease. A drop of the future does not stop the send: it runs on until each byte went or
    /// the send failed, and a failure fails the write direction, so the next send gives the count.
    /// So a protocol can start the send of a response and receive the next request while it runs:
    ///
    /// ```
    /// use rsasync::buffer::{Backing, Buffer as _, Lease};
    /// use rsasync::driver::TcpOptions;
    /// use rsasync::local::{TcpListener, TcpStream};
    /// use rsasync::runtime::Runtime;
    ///
    /// let runtime = Runtime::builder().build()?;
    /// runtime.block_on(async {
    ///     let mut listener = TcpListener::bind("127.0.0.1:0".parse()?, TcpOptions::default())?.await??;
    ///     let connect = TcpStream::connect(listener.local_addr(), TcpOptions::default())?;
    ///     let (mut server, _peer) = listener.accept()?.await??;
    ///     let mut client = connect.await??;
    ///     let (mut read, mut write) = server.split();
    ///
    ///     // The server sends the response to the first request, and receives the second request while
    ///     // the send runs. It then takes the result of the send, which ended.
    ///     client.send_all(Lease::from(b"one".to_vec()))?.await?.0?;
    ///     let request = read.recv_selected()?.await??;
    ///     let send = write.send_all(Lease::from(request))?;
    ///     client.send_all(Lease::from(b"two".to_vec()))?.await?.0?;
    ///     let next = read.recv_selected()?.await??;
    ///     let (sent, _lease) = send.await?;
    ///     assert_eq!((sent?, next.bytes()), (3, &b"two"[..]));
    ///
    ///     let (received, buffer) = client.recv(Backing::from(Vec::with_capacity(64)))?.await?;
    ///     assert_eq!(&buffer.bytes()[..received?], b"one");
    ///     Ok::<(), Box<dyn std::error::Error>>(())
    /// })??;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the lease.
    pub fn send_all(&mut self, lease: Lease) -> Result<Transmit<'_>, Refused<Lease>> {
        Transmit::start(self.inner.resource.as_mut(), &self.inner.cleanup, lease, Each::Byte)
    }

    /// Sends the bytes of `regions` in order, in one operation, as
    /// [`Driver::send_vectored`](crate::driver::Driver::send_vectored) does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the regions.
    pub fn send_vectored(
        &mut self,
        regions: Regions,
    ) -> Result<Operation<'_, (io::Result<usize>, Regions)>, Refused<Regions>> {
        let stream = &mut self.inner.resource;
        submit(regions, |driver, regions| driver.send_vectored(stream, regions)).map(Operation::home)
    }

    /// Requests a zero-copy send of the bytes of `lease`, as
    /// [`Driver::send_zero_copy`](crate::driver::Driver::send_zero_copy) does. The first future
    /// gives the count of the bytes that went. The second future gives the copy report and the
    /// lease when the kernel no longer uses the buffer.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`], with the lease. This call also needs two operation slots and
    /// kernel support.
    #[cfg(linux_kernel)]
    pub fn send_zero_copy(&mut self, lease: Lease) -> Result<ZeroCopy<'_>, Refused<Lease>> {
        super::send_zero_copy(self.inner.resource.as_mut(), lease)
    }

    /// Requests a zero-copy send of the bytes of `regions` in order, as
    /// [`Driver::send_vectored_zero_copy`](crate::driver::Driver::send_vectored_zero_copy) does.
    /// The release gives the regions.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::send_zero_copy`], with the regions.
    #[cfg(linux_kernel)]
    pub fn send_vectored_zero_copy(&mut self, regions: Regions) -> Result<ZeroCopy<'_, Regions>, Refused<Regions>> {
        super::send_vectored_zero_copy(self.inner.resource.as_mut(), regions)
    }

    /// Ends the write direction after the sent bytes, as
    /// [`Driver::shutdown_write`](crate::driver::Driver::shutdown_write) does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`].
    pub fn shutdown_write(&mut self) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        let stream = &mut self.inner.resource;
        submit((), |driver, ()| driver.shutdown_write(stream)).map(Operation::home)
    }

    /// Gives the write direction a send queue of `limits`, as
    /// [`Driver::set_send_limits`](crate::driver::Driver::set_send_limits) does, charged to the
    /// budget of the owner of this thread. [`TcpStream::admit`] then takes owned regions in
    /// stream order, with no future for each one, and the driver of this thread sends them, also
    /// when the task makes no call. A protocol binding can so take the next output while the
    /// earlier output waits for the kernel, and read the exact count of the bytes that went:
    ///
    /// ```
    /// use std::io::Read as _;
    ///
    /// use rsasync::buffer::Lease;
    /// use rsasync::driver::{SendLimits, TcpOptions};
    /// use rsasync::local::TcpStream;
    /// use rsasync::runtime::Runtime;
    ///
    /// let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    /// let runtime = Runtime::builder().build()?;
    /// runtime.block_on(async move {
    ///     let mut stream = TcpStream::connect(listener.local_addr()?, TcpOptions::default())?.await??;
    ///     stream.set_send_limits(SendLimits::default())?;
    ///
    ///     // The admission is at once. One call of the system sends the head and the body.
    ///     let mut response = [Lease::from(b"head:".to_vec()), Lease::from(b"body".to_vec())];
    ///     let end = stream.admit_vectored(&mut response)?;
    ///     stream.settled(end).await?;
    ///     assert_eq!(stream.accepted()?.bytes, end);
    ///
    ///     let (mut peer, _) = listener.accept()?;
    ///     let mut bytes = [0; 9];
    ///     peer.read_exact(&mut bytes)?;
    ///     assert_eq!(&bytes, b"head:body");
    ///     Ok::<(), Box<dyn std::error::Error>>(())
    /// })??;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// # Errors
    ///
    /// A refusal with the reason of `Driver::set_send_limits`: `Reason::Budget` when the budget of
    /// the owner refuses the memory of the queue, and `Reason::NoDriver` when no driver runs on
    /// this thread.
    pub fn set_send_limits(&mut self, limits: SendLimits) -> Result<(), Refused<()>> {
        super::set_send_limits(self.inner.resource.as_mut(), limits)
    }

    /// Admits `lease` to the send queue, as [`Driver::admit`](crate::driver::Driver::admit)
    /// does: the driver sends its bytes after each earlier admitted byte. Gives the offset after
    /// its last byte. While the queue holds bytes, the other sends and the half-close refuse
    /// with `Reason::Busy`.
    ///
    /// # Errors
    ///
    /// A refusal returns the lease and the reason from `Driver::admit`. For `Reason::Full`, try
    /// again only if [`TcpStream::room`] succeeds.
    pub fn admit(&mut self, lease: Lease) -> Result<u64, Refused<Lease>> {
        super::admit(self.inner.resource.as_mut(), lease)
    }

    /// Admits `leases` to the send queue in their order, as
    /// [`Driver::admit_vectored`](crate::driver::Driver::admit_vectored) does: a queue at rest sends
    /// them with one call of the system. It leaves an empty lease in the place of each one that the
    /// queue took, and gives the offset after the last byte of all of them.
    ///
    /// ```
    /// use std::error::Error;
    ///
    /// use rsasync::buffer::{Buffer as _, Lease};
    /// use rsasync::driver::Reason;
    /// use rsasync::local::TcpStream;
    ///
    /// /// Admits each region of a response, which can be longer than the room of the queue.
    /// async fn respond(stream: &mut TcpStream, regions: &mut [Lease]) -> Result<u64, Box<dyn Error>> {
    ///     loop {
    ///         match stream.admit_vectored(regions) {
    ///             Ok(end) => return Ok(end),
    ///             Err(refused) if refused.reason() == Reason::Full => {
    ///                 let next = refused.into_inner();
    ///                 stream.room(regions[next].initialized()).await?;
    ///             }
    ///             Err(refused) => return Err(refused.into()),
    ///         }
    ///     }
    /// }
    /// # use std::io::Read as _;
    /// # use rsasync::driver::{SendLimits, TcpOptions};
    /// # use rsasync::runtime::Runtime;
    /// # let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    /// # let address = listener.local_addr()?;
    /// # Runtime::builder().build()?.block_on(async move {
    /// #     let mut stream = TcpStream::connect(address, TcpOptions::default())?.await??;
    /// #     stream.set_send_limits(SendLimits::default())?;
    /// #     let mut regions: Vec<Lease> = (0..40).map(|byte| Lease::from(vec![byte])).collect();
    /// #     let end = respond(&mut stream, &mut regions).await?;
    /// #     stream.settled(end).await?;
    /// #     stream.close()?.await?;
    /// #     Ok::<(), Box<dyn Error>>(())
    /// # })??;
    /// # let mut received = Vec::new();
    /// # listener.accept()?.0.read_to_end(&mut received)?;
    /// # assert_eq!(received, (0..40).collect::<Vec<u8>>());
    /// # Ok::<(), Box<dyn Error>>(())
    /// ```
    ///
    /// # Errors
    ///
    /// A refusal gives the reason from `Driver::admit_vectored`, and the index of the first lease that
    /// the queue did not take. That lease and the ones after it stay in `leases`.
    pub fn admit_vectored(&mut self, leases: &mut [Lease]) -> Result<u64, Refused<usize>> {
        super::admit_vectored(self.inner.resource.as_mut(), leases)
    }

    /// Admits `range` of a file to the send queue, as
    /// [`Driver::admit_file`](crate::driver::Driver::admit_file) does: the bytes of the file go after
    /// each earlier admitted byte. On Linux, the process copies none of them. Gives the offset after
    /// the last byte of the range. [`File::range`](super::File::range) makes a range, and
    /// [`FileRange::new`] makes one from each other descriptor. The stream needs a send queue
    /// ([`TcpStream::set_send_limits`]).
    ///
    /// ```
    /// use std::error::Error;
    /// use std::path::Path;
    ///
    /// use rsasync::buffer::Lease;
    /// use rsasync::driver::OpenOptions;
    /// use rsasync::local::{File, TcpStream};
    ///
    /// /// Sends the head of a response, and then the file at `path` as its body.
    /// async fn respond(stream: &mut TcpStream, path: &Path) -> Result<(), Box<dyn Error>> {
    ///     let file = File::open(path, OpenOptions::new().read(true))?.await??;
    ///     let len = file.len()?.await??;
    ///
    ///     let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {len}\r\n\r\n");
    ///     stream.admit(Lease::from(head.into_bytes()))?;
    ///     let end = stream.admit_file(file.range(0..len)?)?;
    ///     // The queue sends with no wait too. This wait gives an error of the file or of the peer.
    ///     stream.settled(end).await?;
    ///     Ok(())
    /// }
    /// # use std::io::Read as _;
    /// # use rsasync::driver::{SendLimits, TcpOptions};
    /// # use rsasync::runtime::Runtime;
    /// # fn main() -> Result<(), Box<dyn Error>> {
    /// # let path = std::env::temp_dir().join(format!("rsasync-admit-file-{}", std::process::id()));
    /// # std::fs::write(&path, b"body")?;
    /// # let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    /// # let (address, file) = (listener.local_addr()?, path.clone());
    /// # Runtime::builder().build()?.block_on(async move {
    /// #     let mut stream = TcpStream::connect(address, TcpOptions::default())?.await??;
    /// #     stream.set_send_limits(SendLimits::default())?;
    /// #     respond(&mut stream, &file).await?;
    /// #     stream.close()?.await?;
    /// #     Ok::<(), Box<dyn Error>>(())
    /// # })??;
    /// # let mut received = String::new();
    /// # listener.accept()?.0.read_to_string(&mut received)?;
    /// # assert_eq!(received, "HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\nbody");
    /// # std::fs::remove_file(&path)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// A refusal returns the range and the reason from `Driver::admit_file`: for example
    /// `Reason::Blocking` when the runtime has no blocking service. For `Reason::Full`, try again
    /// only if [`TcpStream::room`] succeeds. [`TcpStream::accepted`] gives an error of the file.
    #[cfg(unix)]
    pub fn admit_file(&mut self, range: FileRange) -> Result<u64, Refused<FileRange>> {
        super::admit_file(self.inner.resource.as_mut(), range)
    }

    /// Sends from the memory of the caller with no wait, as [`Driver::send_now`] does.
    #[cfg(all(unix, adapter_io))]
    pub(crate) fn send_now(&self, slices: &[io::IoSlice<'_>]) -> Option<io::Result<usize>> {
        let stream = &self.inner.resource;
        crate::task::with_driver((), |driver, ()| driver.send_now(stream.as_ref(), slices))
            .ok()
            .flatten()
    }

    /// The progress of the send queue, with no system call, as
    /// [`Driver::accepted`](crate::driver::Driver::accepted) gives it: the bytes that the kernel
    /// took, and the error that failed the write direction.
    ///
    /// # Errors
    ///
    /// An error of the kind `NotFound` when no driver of this thread owns the stream, and
    /// `Unsupported` for a stream with no send queue.
    pub fn accepted(&self) -> io::Result<Accepted> {
        let stream = &self.inner.resource;
        call(|driver| driver.accepted(stream))
    }

    /// Waits for room for a region of `len` bytes in the send queue, as
    /// [`Driver::poll_room`](crate::driver::Driver::poll_room) does. A drop of the wait changes
    /// nothing.
    pub fn room(&mut self, len: usize) -> SendWait<'_> {
        SendWait::new(self.inner.resource.as_mut(), Want::Room(len))
    }

    /// Waits until the kernel took each byte of the send queue up to `end`, an offset that
    /// [`TcpStream::admit`] gave, as [`Driver::poll_settled`](crate::driver::Driver::poll_settled)
    /// does. The wait submits nothing, and a drop of it changes nothing: the queue sends on.
    pub fn settled(&mut self, end: u64) -> SendWait<'_> {
        SendWait::new(self.inner.resource.as_mut(), Want::Settled(end))
    }

    /// The address of the peer, with the value of the kernel, as
    /// [`Driver::peer_addr`](crate::driver::Driver::peer_addr) gives it.
    ///
    /// # Errors
    ///
    /// An error of the system, for example `NotConnected` after the peer reset the connection, or
    /// of the kind `NotFound` when no driver of this thread owns the stream.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        call(|driver| driver.peer_addr(&self.inner.resource))
    }

    /// The local address, with the value of the kernel, as
    /// [`Driver::local_addr`](crate::driver::Driver::local_addr) gives it: the concrete address,
    /// also for a stream whose listener has a wildcard address.
    ///
    /// # Errors
    ///
    /// An error of the system, or of the kind `NotFound` when no driver of this thread owns the
    /// stream.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        call(|driver| driver.local_addr(&self.inner.resource))
    }

    /// The options of the socket, with the values of the kernel.
    ///
    /// # Errors
    ///
    /// An error of the system, or of the kind `NotFound` when no driver of this thread owns the
    /// stream.
    pub fn options(&self) -> io::Result<TcpOptions> {
        call(|driver| driver.options(&self.inner.resource))
    }

    /// Sets each option of `options` that is not `None`.
    ///
    /// # Errors
    ///
    /// An error of the system, or of the kind `NotFound` when no driver of this thread owns the
    /// stream.
    pub fn set_options(&self, options: TcpOptions) -> io::Result<()> {
        call(|driver| driver.set_options(&self.inner.resource, options))
    }

    /// Closes the stream, as [`Driver::close`](crate::driver::Driver::close) does: it cancels each
    /// operation of the stream, a dropped send too, and the future ends after their terminal events.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The stream then closes as at its drop, with no report.
    pub fn close(mut self) -> Result<Operation<'static, Closed>, Reason> {
        self.end_polled();
        self.inner.close(Driver::close)
    }
}
