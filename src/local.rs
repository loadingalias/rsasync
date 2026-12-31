//! The I/O types of a local owner: TCP, UDP, file, IPC stream, pipe, and child process resources,
//! and signal streams, that a task uses with no driver argument. On Windows, a signal stream takes
//! a console control event.
//!
//! A worker of a [`Runtime`](crate::runtime::Runtime), and the owner of
//! [`Runtime::block_on`](crate::runtime::Runtime::block_on), each have a driver. A call of this
//! module submits its operation to the driver of the owner of its thread, and that driver is the
//! home of the resource that the call makes. The types are not `Send`, so a resource stays on the
//! thread of its home. The future of each call is not `Send` either, so a resource starts there,
//! and each operation ends there. To use a resource on each worker, make it there: on Linux and
//! macOS, the `tcp_group` and `udp_group` calls of [`Handle`](crate::runtime::Handle) bind one
//! socket of a reuse-port group on each worker. Windows has no such group, so there one acceptor
//! gives each connection to a worker ([`TcpStream::detach`] and [`TcpStream::attach`]).
//!
//! ```compile_fail,E0277
//! use rsasync::driver::TcpOptions;
//! use rsasync::local::TcpListener;
//!
//! fn to_other_thread<T: Send>(_: T) {}
//!
//! // The future of the bind cannot go to another thread.
//! to_other_thread(TcpListener::bind("127.0.0.1:0".parse().unwrap(), TcpOptions::default()));
//! ```
//!
//! Each call has the meaning of its [`driver`] call, and gives an [`Operation`] future with the
//! outputs of the driver, a [`Receive`] for a receive into a selected buffer, or a [`Transmit`]
//! for a send of a stream. The future is not `Send`, so it ends on the thread of its home:
//!
//! - The call gives `Err(Refused)` before the wait, with what the caller gave, such as the buffer
//!   of a receive. [`Reason::NoDriver`] says that no driver runs on this thread for the call, and
//!   [`Reason::Resource`] that the resource has another home, for example after its `block_on`.
//! - The future gives the buffer back with each outcome. A drop of the future asks the driver to
//!   cancel a receive, and the driver keeps each buffer until the terminal event of its operation.
//! - `close` cancels each operation of the resource, and its future ends after their terminal
//!   events. A drop of the resource starts the same close, with no future and with no free
//!   operation slot: the driver closes the socket when its operations end. When the drop cannot
//!   use the driver at once, for example in a destructor that a turn of the driver runs, the next
//!   turn of the home starts the close.
//!
//! ```no_run
//! use rsasync::buffer::{Backing, Buffer as _, Lease};
//! use rsasync::driver::TcpOptions;
//! use rsasync::local::{TcpListener, TcpStream};
//! use rsasync::runtime::Runtime;
//!
//! let runtime = Runtime::builder().build()?;
//! runtime.block_on(async {
//!     let mut listener = TcpListener::bind("127.0.0.1:0".parse()?, TcpOptions::default())?.await??;
//!     let connect = TcpStream::connect(listener.local_addr(), TcpOptions::default())?;
//!     let (mut server, _peer) = listener.accept()?.await??;
//!     let mut client = connect.await??;
//!
//!     let (sent, _lease) = client.send(Lease::from(b"ping".to_vec()))?.await?;
//!     assert_eq!(sent?, 4);
//!     let (received, buffer) = server.recv(Backing::from(Vec::with_capacity(64)))?.await?;
//!     assert_eq!(&buffer.bytes()[..received?], b"ping");
//!
//!     server.close()?.await?;
//!     client.close()?.await?;
//!     Ok::<(), Box<dyn std::error::Error>>(())
//! })??;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use core::cell::Cell;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::mem::DropGuard;
use core::pin::Pin;
use core::task::{Context, Poll, ready};
use std::io;

use crate::buffer::{Backing, Buffer as _, Lease, WriteLoan};
use crate::driver::{self, Cleanup, Completion, Consumer, Driver, Held, Reason, Receives, Refused, Regions, Want};
use crate::memory::put;
use crate::task::{Polled, with_driver, with_driver_task};

pub mod file;
pub mod ipc;
pub mod pipe;
pub mod process;
pub mod tcp;
pub mod udp;

pub use file::{Directory, File, rename, unlink};
pub use ipc::{IpcListener, IpcStream};
pub use pipe::{PipeReader, PipeWriter};
pub use process::Child;
pub use tcp::{DetachedStream, TcpListener, TcpStream};
pub use udp::UdpSocket;

/// The marker of a type that stays on the thread of its home: it is neither `Send` nor `Sync`.
type Home = PhantomData<*const ()>;

/// The future of an operation of a type of this module. It has the meaning of the
/// [`Operation`](driver::Operation) of the driver, and it stays on the thread of its home: it is
/// not `Send`, so its poll reaches the driver of its home, which takes the result in place and
/// wakes the task that polls it, with no atomic change.
///
/// On epoll and kqueue, a receive of one datagram, of a stream or of a pipe is no operation of the
/// driver. Its poll calls the socket or the pipe, and while no data waits, the future keeps the buffer.
///
/// A poll outside the owner of its home, or inside a turn of its driver, refuses the context: the
/// future gives [`Ended`](driver::Ended), and the drop of the future ends the interest.
///
/// ```compile_fail,E0277
/// use rsasync::buffer::Backing;
/// use rsasync::local::TcpStream;
///
/// fn to_other_thread<T: Send>(_: T) {}
///
/// fn receive(stream: &mut TcpStream) {
///     // The receive cannot go to another thread.
///     to_other_thread(stream.recv(Backing::from(Vec::new())));
/// }
/// ```
pub struct Operation<'a, T> {
    runs: Runs<'a, T>,
    _home: Home,
}

/// How an [`Operation`] runs.
enum Runs<'a, T> {
    /// An operation of the driver.
    Driver(driver::Operation<'a, T>),
    /// A direct receive into the loan, or into a buffer of the worker with none ([`Driver::poll_direct`]).
    Direct(Wait<'a>, Option<WriteLoan<Backing>>, &'a Receives<T>),
}

impl<'a, T> Operation<'a, T> {
    /// The home operation of a call of this module.
    const fn home(inner: driver::Operation<'a, T>) -> Self {
        Self::of(Runs::Driver(inner))
    }

    const fn of(runs: Runs<'a, T>) -> Self {
        Self {
            runs,
            _home: PhantomData,
        }
    }

    /// The identity of the operation, as [`driver::Operation::id`] gives it, or `None` for a receive that is no
    /// operation of the driver.
    #[must_use]
    pub fn id(&self) -> Option<driver::OperationId> {
        match &self.runs {
            Runs::Driver(operation) => Some(operation.id()),
            Runs::Direct(..) => None,
        }
    }

    /// Asks the driver to cancel the operation, as [`driver::Operation::cancel`] does.
    pub fn cancel(&self) {
        match &self.runs {
            Runs::Driver(operation) => operation.cancel(),
            Runs::Direct(wait, ..) => wait.cancel(),
        }
    }
}

impl<T> Operation<'static, T> {
    /// The home operation of a call of this module, with no borrow of its resource.
    fn detached(inner: driver::Operation<'_, T>) -> Self {
        Self::home(inner.detached())
    }
}

// The future never pins its output or its buffer: a poll moves them out.
impl<T> Unpin for Operation<'_, T> {}

impl<T> Future for Operation<'_, T> {
    type Output = Result<T, driver::Ended>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.runs {
            Runs::Driver(operation) => operation.poll_by(Consumer::Home, cx),
            Runs::Direct(wait, loan, receives) => {
                let received = ready!(wait.poll(cx, |driver, resource, cancelled, polled| {
                    if cancelled {
                        return Some(Poll::Ready(receives.failed(driver::ECANCELED, loan.take())));
                    }
                    let received = driver.poll_direct(resource, loan, receives, || polled.task(), polled.waker())?;
                    Some(received.map(Some))
                }));
                Poll::Ready(received.and_then(|received| received.ok_or(driver::Ended)))
            }
        }
    }
}

impl<T> fmt::Debug for Operation<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_tuple("Operation");
        match &self.runs {
            Runs::Driver(operation) => debug.field(operation),
            Runs::Direct(wait, ..) => debug.field(wait),
        }
        .finish()
    }
}

/// The wait of a receive with no operation: the record of the resource of `home` keeps its waiter.
#[derive(Debug)]
struct Wait<'a> {
    home: &'a Cleanup,
    cancelled: Cell<bool>,
    /// The record can hold the waiter.
    waits: Cell<bool>,
    done: bool,
}

impl<'a> Wait<'a> {
    const fn new(home: &'a Cleanup) -> Self {
        Self {
            home,
            cancelled: Cell::new(false),
            waits: Cell::new(false),
            done: false,
        }
    }

    /// Cancels the receive: its waiter polls it again.
    fn cancel(&self) {
        self.cancelled.set(true);
        if self.waits.replace(false) {
            end_wait(self.home, true);
        }
    }

    /// Polls the receive with `poll`, which gets its resource, and whether a cancel came.
    #[inline(always)]
    fn poll<T>(
        &mut self,
        cx: &mut Context<'_>,
        poll: impl FnOnce(&mut Driver, driver::Resource, bool, Polled<'_, '_>) -> Option<Poll<T>>,
    ) -> Poll<Result<T, driver::Ended>> {
        assert!(!self.done, "a receive was polled after it gave `Ready`");
        let (resource, cancelled) = (self.home.resource(), self.cancelled.get());
        crate::coop::poll(cx, |cx| {
            let polled = with_driver_task(cx.waker(), (), |driver, polled, ()| {
                poll(driver, resource, cancelled, polled)
            });
            match polled {
                Ok(Some(Poll::Pending)) => {
                    self.waits.set(true);
                    Poll::Pending
                }
                Ok(Some(Poll::Ready(output))) => {
                    self.waits.set(false);
                    self.done = true;
                    Poll::Ready(Ok(output))
                }
                Ok(None) | Err(()) => Poll::Ready(Err(driver::Ended)),
            }
        })
    }
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        if self.waits.get() {
            end_wait(self.home, false);
        }
    }
}

/// The start of the operation of a receive that gives `T` into `B`: the buffer of the caller, or `None` for a buffer of
/// the worker.
type Start<T, B> = for<'r> fn(&mut Driver, &'r mut driver::ReadHalf, B) -> Result<driver::Operation<'r, T>, Refused<B>>;

/// A receive into `B` that gives `T`: the start of its operation, and its kind.
struct Calls<T, B = Backing> {
    start: Start<T, B>,
    receives: Receives<T>,
}

/// The receive of a stream.
const STREAM: Calls<driver::ReceivedBytes> = Calls {
    start: Driver::recv,
    receives: driver::STREAM,
};

/// Starts a receive of `reader`, the read half of the resource of `home`, into `buffer`.
#[inline]
fn receive<'a, T, B: Into<Option<Backing>>>(
    reader: &'a mut driver::ReadHalf,
    home: &'a Cleanup,
    buffer: B,
    calls: &'a Calls<T, B>,
) -> Result<Operation<'a, T>, Refused<B>> {
    submit_any(buffer, |driver, buffer| {
        if driver.reads_direct(home.resource()) {
            let loan = buffer.into().map(WriteLoan::new);
            return Ok(Runs::Direct(Wait::new(home), loan, &calls.receives));
        }
        driver
            .home_call(|driver| (calls.start)(driver, reader, buffer))
            .map(Runs::Driver)
    })
    .map(Operation::of)
}

/// A resource of a driver that a type of this module owns, with the home of its close.
///
/// A drop closes the resource with no future. The drop runs on the thread of the home. When the
/// driver of this thread is the home and is free, the close starts at once. Else the drop records
/// it at the home, whose next turn starts it: the driver is in a turn, or the thread runs another
/// owner, or the home ended.
#[derive(Debug)]
struct Homed<R> {
    resource: R,
    cleanup: DropGuard<Cleanup, fn(Cleanup)>,
    _home: Home,
}

impl<R> Homed<R> {
    fn new(resource: R, cleanup: Cleanup) -> Self {
        Self {
            resource,
            cleanup: DropGuard::new(cleanup, |cleanup| {
                if let Err(cleanup) | Ok(Err(cleanup)) = with_driver(cleanup, Driver::close_dropped) {
                    cleanup.post(driver::Mark::Closed);
                }
            }),
            _home: Home::default(),
        }
    }

    /// Closes the resource with `close`, whose future gets the report. After a refusal, the drop of
    /// the resource closes it.
    fn close<T>(
        self,
        close: impl FnOnce(&mut Driver, R) -> Result<driver::Operation<'static, T>, Refused<R>>,
    ) -> Result<Operation<'static, T>, Reason> {
        match self.end(close) {
            Ok(close) => Ok(Operation::home(close)),
            Err(refused) => Err(refused.reason()),
        }
    }

    /// Ends the resource with `end`, which takes it from the driver: a close, or a release of its
    /// descriptor. A refusal gives the resource back with its home, so its drop still closes it.
    fn end<T>(self, end: impl FnOnce(&mut Driver, R) -> Result<T, Refused<R>>) -> Result<T, Refused<Self>> {
        let Self {
            resource,
            cleanup,
            _home,
        } = self;
        match submit(resource, end) {
            Ok(ended) => {
                drop(DropGuard::dismiss(cleanup));
                Ok(ended)
            }
            Err(refused) => Err(refused.map(|resource| Self {
                resource,
                cleanup,
                _home,
            })),
        }
    }
}

/// The future of a receive into a buffer that the kernel selects, of a [`TcpStream`] or a
/// [`ReadHalf`]. It has the meaning of the [`Operation`] of
/// [`Driver::recv_selected`](crate::driver::Driver::recv_selected), and it stays on the thread of
/// its home.
///
/// On epoll and kqueue, and when the driver keeps one multishot receive for each stream
/// ([`Shot::Multi`](crate::driver::Shot::Multi), the default on io_uring), the receive is no
/// operation of the driver. Its poll takes the bytes that came, and else the record of the stream
/// keeps its waiter. A drop of the future loses no byte: the next receive takes the bytes that came
/// after it. [`Receive::cancel`] ends the wait.
#[derive(Debug)]
pub struct Receive<'a> {
    form: Form<'a>,
    _home: Home,
}

/// How a [`Receive`] receives.
#[derive(Debug)]
enum Form<'a> {
    /// It is no operation ([`Driver::poll_record`]).
    Record(Wait<'a>),
    /// An operation of the driver, when the record of the stream cannot receive ([`Driver::by_record`]).
    Operation(Operation<'a, io::Result<Backing>>),
}

impl<'a> Receive<'a> {
    /// A receive of `reader`, the read half of the stream of `home`. A receive of the record starts
    /// no operation, so only an operation starts in the mode of a home call.
    #[inline(always)]
    fn start(reader: &'a mut driver::ReadHalf, home: &'a Cleanup) -> Result<Self, Refused<()>> {
        let form = submit_any((), |driver, ()| {
            if driver.by_record(reader)? {
                return Ok(Form::Record(Wait::new(home)));
            }
            driver
                .home_call(|driver| driver.recv_selected(reader))
                .map(|receive| Form::Operation(Operation::home(receive)))
        })?;
        Ok(Self {
            form,
            _home: PhantomData,
        })
    }

    /// Asks the driver to cancel the receive, as [`Operation::cancel`] does. The future then gives
    /// a buffer or the end of the stream that came before the cancel, or `ECANCELED`.
    pub fn cancel(&self) {
        match &self.form {
            Form::Operation(operation) => operation.cancel(),
            Form::Record(wait) => wait.cancel(),
        }
    }
}

impl Future for Receive<'_> {
    type Output = Result<io::Result<Backing>, driver::Ended>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.form {
            Form::Operation(operation) => Pin::new(operation).poll(cx),
            Form::Record(wait) => wait.poll(cx, |driver, resource, cancelled, polled| {
                driver.poll_record(resource, cancelled, || polled.task(), polled.waker())
            }),
        }
    }
}

/// The future of a send of the bytes of a lease, of a [`TcpStream`], an [`IpcStream`], or a
/// [`WriteHalf`]. It has the meaning of the [`Operation`] of
/// [`Driver::send`](crate::driver::Driver::send), and it stays on the thread of its home.
///
/// On io_uring, the send is no operation of the driver: the record of the stream keeps the lease
/// until the terminal event of the send, and the completion wakes the future. On epoll and kqueue, the
/// call sends at once, and only bytes that wait for room in the socket need an operation of the driver. A drop
/// of the future does not cancel the send, which runs on, and [`Transmit::cancel`] asks the kernel to cancel it.
/// A send on IOCP, a send of a direction that failed, and a send while the record holds a dropped send
/// that runs are operations of the driver.
#[derive(Debug)]
pub struct Transmit<'a> {
    form: Sending<'a>,
    _home: Home,
}

/// What a [`Transmit`] sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Each {
    /// One send of the kernel, which can send part of the lease.
    Send,
    /// Each byte of the lease, in as many sends of the kernel as it takes.
    Byte,
}

/// How a [`Transmit`] sends.
#[derive(Debug)]
enum Sending<'a> {
    /// Each byte of the lease went in the call. The poll takes the lease.
    Whole(Option<Lease>),
    /// The record of the stream of `home` holds the send, with no operation.
    Record { home: &'a Cleanup, done: bool },
    /// An operation of the driver.
    Operation(Operation<'a, (io::Result<usize>, Lease)>),
}

impl<'a> Transmit<'a> {
    /// A send of `lease` on `writer`, the write half of the stream of `home`: of each byte of the
    /// lease with `all`, and else one send of the kernel.
    fn start(
        writer: &'a mut driver::WriteHalf,
        home: &'a Cleanup,
        lease: Lease,
        all: Each,
    ) -> Result<Self, Refused<Lease>> {
        let kind = match all {
            Each::Send => driver::Kind::Send,
            Each::Byte => driver::Kind::SendAll,
        };
        let form = submit(lease, |driver, lease| match driver.send_record(writer, lease, kind) {
            Ok(None) => Ok(Sending::Record { home, done: false }),
            Ok(whole) => Ok(Sending::Whole(whole)),
            Err((lease, went)) => match all {
                Each::Send => driver.send(writer, lease),
                Each::Byte => driver.send_rest(writer, lease, went),
            }
            .map(|send| Sending::Operation(Operation::home(send))),
        })?;
        Ok(Self {
            form,
            _home: PhantomData,
        })
    }

    /// Asks the driver to cancel the send, as [`Operation::cancel`] does. The future then gives the
    /// exact count of the bytes that went before the cancel took effect, or `ECANCELED`.
    pub fn cancel(&self) {
        match &self.form {
            Sending::Operation(operation) => operation.cancel(),
            Sending::Record { home, done: false } => {
                let cancel = with_driver(home.resource(), |driver, resource| driver.cancel_record_send(resource));
                // In a turn of the driver, or with a full queue, the next turn asks.
                if !matches!(cancel, Ok(Ok(()))) {
                    home.post(driver::Mark::SendCancelled);
                }
            }
            Sending::Whole(_) | Sending::Record { done: true, .. } => {}
        }
    }
}

impl Future for Transmit<'_> {
    type Output = Result<(io::Result<usize>, Lease), driver::Ended>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.form {
            Sending::Whole(lease) => crate::coop::poll(cx, |_| {
                let lease = lease.take().expect("a `Transmit` was polled after it gave `Ready`");
                Poll::Ready(Ok((Ok(lease.bytes().len()), lease)))
            }),
            Sending::Operation(operation) => Pin::new(operation).poll(cx),
            Sending::Record { home, done } => {
                assert!(!*done, "a `Transmit` was polled after it gave `Ready`");
                let resource = home.resource();
                crate::coop::poll(cx, |cx| {
                    let polled = with_driver_task(cx.waker(), (), |driver, polled, ()| {
                        driver.poll_send(resource, polled.task(), polled.waker())
                    });
                    match polled {
                        Ok(Some(Poll::Pending)) => Poll::Pending,
                        Ok(Some(Poll::Ready(output))) => {
                            *done = true;
                            Poll::Ready(Ok(output))
                        }
                        Ok(None) | Err(()) => Poll::Ready(Err(driver::Ended)),
                    }
                })
            }
        }
    }
}

impl Drop for Transmit<'_> {
    fn drop(&mut self) {
        if let Sending::Record { home, done: false } = &self.form
            && with_driver(home.resource(), |driver, resource| driver.end_send(resource)).is_err()
        {
            home.post(driver::Mark::SendDropped);
        }
    }
}

/// Ends the wait of the receive of the stream of `home` in the record of the stream, and wakes its
/// waiter when `wake`. In a turn of the driver, the home records it, and the next turn ends it
/// and wakes the waiter.
fn end_wait(home: &Cleanup, wake: bool) {
    match with_driver(home.resource(), |driver, resource| driver.end_reading(resource)) {
        Ok(waiter) if wake => waiter.wake(),
        Ok(_) => {}
        Err(_) => home.post(driver::Mark::Reader),
    }
}

/// The read half of a stream of this module, a [`TcpStream`] or an [`IpcStream`]: its receives
/// borrow it.
#[derive(Debug)]
pub struct ReadHalf<'a> {
    read: &'a mut driver::ReadHalf,
    home: &'a Cleanup,
    _home: Home,
}

impl ReadHalf<'_> {
    /// Receives into the capacity of `buffer` after its initialized bytes, as
    /// [`TcpStream::recv`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv`].
    pub fn recv(&mut self, buffer: Backing) -> Result<Operation<'_, (io::Result<usize>, Backing)>, Refused<Backing>> {
        receive(self.read, self.home, buffer, &STREAM)
    }

    /// Receives into a buffer that the kernel selects from the provided buffers of the worker, as
    /// [`TcpStream::recv_selected`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv_selected`].
    pub fn recv_selected(&mut self) -> Result<Receive<'_>, Refused<()>> {
        Receive::start(self.read, self.home)
    }
}

/// The write half of a stream of this module, a [`TcpStream`] or an [`IpcStream`]: its sends
/// borrow it.
#[derive(Debug)]
pub struct WriteHalf<'a> {
    write: &'a mut driver::WriteHalf,
    home: &'a Cleanup,
    _home: Home,
}

impl WriteHalf<'_> {
    /// Sends the bytes of `lease`, as [`TcpStream::send`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::send`].
    pub fn send(&mut self, lease: Lease) -> Result<Transmit<'_>, Refused<Lease>> {
        Transmit::start(self.write, self.home, lease, Each::Send)
    }

    /// Sends each byte of `lease`, as [`TcpStream::send_all`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::send`].
    pub fn send_all(&mut self, lease: Lease) -> Result<Transmit<'_>, Refused<Lease>> {
        Transmit::start(self.write, self.home, lease, Each::Byte)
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
        let write = &mut *self.write;
        submit(regions, |driver, regions| driver.send_vectored(write, regions)).map(Operation::home)
    }

    /// Requests a zero-copy send of the bytes of `lease`, as [`TcpStream::send_zero_copy`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::send_zero_copy`].
    #[cfg(linux_kernel)]
    pub fn send_zero_copy(&mut self, lease: Lease) -> Result<ZeroCopy<'_>, Refused<Lease>> {
        send_zero_copy(self.write, lease)
    }

    /// Requests a zero-copy send of the bytes of `regions`, as
    /// [`TcpStream::send_vectored_zero_copy`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::send_zero_copy`], with the regions.
    #[cfg(linux_kernel)]
    pub fn send_vectored_zero_copy(&mut self, regions: Regions) -> Result<ZeroCopy<'_, Regions>, Refused<Regions>> {
        send_vectored_zero_copy(self.write, regions)
    }

    /// Ends the write direction after the sent bytes, as [`TcpStream::shutdown_write`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::shutdown_write`].
    pub fn shutdown_write(&mut self) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        let write = &mut *self.write;
        submit((), |driver, ()| driver.shutdown_write(write)).map(Operation::home)
    }

    /// Gives the write direction a send queue, as [`TcpStream::set_send_limits`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::set_send_limits`].
    pub fn set_send_limits(&mut self, limits: driver::SendLimits) -> Result<(), Refused<()>> {
        set_send_limits(self.write, limits)
    }

    /// Admits `lease` to the send queue, as [`TcpStream::admit`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::admit`].
    pub fn admit(&mut self, lease: Lease) -> Result<u64, Refused<Lease>> {
        admit(self.write, lease)
    }

    /// Admits `leases` to the send queue in their order, as [`TcpStream::admit_vectored`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::admit_vectored`].
    pub fn admit_vectored(&mut self, leases: &mut [Lease]) -> Result<u64, Refused<usize>> {
        admit_vectored(self.write, leases)
    }

    /// Admits `range` of a file to the send queue, as [`TcpStream::admit_file`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::admit_file`].
    #[cfg(unix)]
    pub fn admit_file(&mut self, range: driver::FileRange) -> Result<u64, Refused<driver::FileRange>> {
        admit_file(self.write, range)
    }

    /// The progress of the send queue, as [`TcpStream::accepted`] gives it.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::accepted`].
    pub fn accepted(&self) -> io::Result<driver::Accepted> {
        let write = &*self.write;
        call(|driver| driver.accepted(write))
    }

    /// Waits for room for a region of `len` bytes in the send queue, as [`TcpStream::room`] does.
    pub fn room(&mut self, len: usize) -> SendWait<'_> {
        SendWait::new(self.write, Want::Room(len))
    }

    /// Waits for the acceptance of each byte of the send queue up to `end`, as
    /// [`TcpStream::settled`] does.
    pub fn settled(&mut self, end: u64) -> SendWait<'_> {
        SendWait::new(self.write, Want::Settled(end))
    }
}

/// The futures of a zero-copy send on a stream: its progress, and its release with the payload.
#[cfg(linux_kernel)]
pub type ZeroCopy<'a, T = Lease> = (Operation<'a, io::Result<usize>>, driver::Release<T>);

#[cfg(linux_kernel)]
fn send_zero_copy(write: &mut driver::WriteHalf, lease: Lease) -> Result<ZeroCopy<'_>, Refused<Lease>> {
    submit(lease, |driver, lease| driver.send_zero_copy(write, lease))
        .map(|(send, release)| (Operation::home(send), release))
}

#[cfg(linux_kernel)]
fn send_vectored_zero_copy(
    write: &mut driver::WriteHalf,
    regions: Regions,
) -> Result<ZeroCopy<'_, Regions>, Refused<Regions>> {
    submit(regions, |driver, regions| {
        driver.send_vectored_zero_copy(write, regions)
    })
    .map(|(send, release)| (Operation::home(send), release))
}

/// Admits `lease` to the send queue of `write`. An admission starts no future, so it needs no
/// home call, and the driver call is inline.
fn admit(write: &mut driver::WriteHalf, lease: Lease) -> Result<u64, Refused<Lease>> {
    submit_any(lease, |driver, lease| driver.admit(write, lease))
}

/// Admits `leases` to the send queue of `write`, as [`admit`] admits one.
fn admit_vectored(write: &mut driver::WriteHalf, leases: &mut [Lease]) -> Result<u64, Refused<usize>> {
    with_driver(leases, |driver, leases| driver.admit_vectored(write, leases))
        .unwrap_or_else(|leases| Err(driver::refuse_leases(Reason::NoDriver, leases)))
}

/// Admits `range` to the send queue of `write`, as [`admit`] admits a lease.
#[cfg(unix)]
fn admit_file(write: &mut driver::WriteHalf, range: driver::FileRange) -> Result<u64, Refused<driver::FileRange>> {
    submit_any(range, |driver, range| driver.admit_file(write, range))
}

/// Gives `write` a send queue of `limits`, charged to the budget of the owner of this thread.
fn set_send_limits(write: &mut driver::WriteHalf, limits: driver::SendLimits) -> Result<(), Refused<()>> {
    crate::task::with_driver_budget(|driver, budget| driver.set_send_limits(write, limits, budget))
        .unwrap_or_else(|| Refused::err(Reason::NoDriver, ()))
}

/// The future of a wait of the send queue of a stream: [`TcpStream::room`] or
/// [`TcpStream::settled`]. It submits nothing, and a drop of it changes nothing: the queue sends on.
#[derive(Debug)]
#[must_use = "a wait does nothing unless it is polled"]
pub struct SendWait<'a> {
    write: &'a mut driver::WriteHalf,
    want: Want,
    _home: Home,
}

impl<'a> SendWait<'a> {
    fn new(write: &'a mut driver::WriteHalf, want: Want) -> Self {
        Self {
            write,
            want,
            _home: Home::default(),
        }
    }
}

impl Future for SendWait<'_> {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        with_driver((), |driver, ()| driver.poll_queue(this.write, this.want, cx))
            .unwrap_or_else(|()| Poll::Ready(Err(io::ErrorKind::NotFound.into())))
    }
}

/// The receive of a poll form that waits, which its resource keeps between two polls.
#[derive(Debug)]
struct Kept {
    kind: driver::Kind,
    /// With none, the record of the resource keeps the waiter, as for [`Wait`].
    operation: Option<Completion>,
}

/// Ends the receive that a poll form keeps on the resource of `home`, as the drop of its future does: each other
/// receive of the resource calls it first.
fn end_kept(kept: &mut Option<Kept>, home: &Cleanup) {
    if kept.take().is_some_and(|kept| kept.operation.is_none()) {
        end_wait(home, false);
    }
}

/// Polls a receive of `receives` for a poll form, as [`poll_kept`] does with its operation. The receive of another form
/// ends first.
fn poll_own<'a, T>(
    kept: &mut Option<Kept>,
    home: &Cleanup,
    cx: &mut Context<'_>,
    receives: &Receives<T>,
    start: impl FnOnce(&mut Driver, Polled<'_, '_>) -> Result<Started<'a, T>, Refused<()>>,
) -> Poll<Result<T, Refused<()>>> {
    if kept.as_ref().is_some_and(|kept| kept.kind != receives.kind) {
        end_kept(kept, home);
    }
    let mut operation = kept.take().and_then(|kept| kept.operation);
    let polled = poll_kept(&mut operation, cx, receives.output, start);
    *kept = polled.is_pending().then_some(Kept {
        kind: receives.kind,
        operation,
    });
    polled
}

/// Polls a receive of `reader`, the read half of the resource of `home`, into the buffer of `buffer` for a poll form. A
/// receive that waits with no operation leaves the buffer there.
fn poll_receive<T, B: Into<Option<Backing>> + From<Backing>>(
    kept: &mut Option<Kept>,
    (reader, home): (&mut driver::ReadHalf, &Cleanup),
    cx: &mut Context<'_>,
    buffer: &mut Option<B>,
    calls: &Calls<T, B>,
) -> Poll<Result<T, Refused<()>>> {
    poll_own(kept, home, cx, &calls.receives, |driver, polled| {
        let taken = buffer.take().ok_or(Refused::new(Reason::Buffers, ()))?;
        let resource = home.resource();
        if driver.reads_direct(resource) {
            let mut loan = taken.into().map(WriteLoan::new);
            let received = driver.poll_direct(resource, &mut loan, &calls.receives, || polled.task(), polled.waker());
            *buffer = loan.map(|loan| loan.into_inner().into());
            return received.map(Started::Record).ok_or(Refused::new(Reason::Resource, ()));
        }
        driver
            .home_call(|driver| (calls.start)(driver, reader, taken))
            .map(Started::Operation)
            .map_err(|refused| refused.map(|taken| *buffer = Some(taken)))
    })
}

/// What a poll form started.
enum Started<'a, T> {
    Operation(driver::Operation<'a, T>),
    /// The poll of a receive with no operation.
    Record(Poll<T>),
}

/// Polls the operation that `kept` holds, after `start` starts it when `kept` holds none. The
/// operation stays in `kept` until it has its result, from which `make` makes the output.
fn poll_kept<'a, T>(
    kept: &mut Option<Completion>,
    cx: &mut Context<'_>,
    make: impl FnOnce(i32, &mut Held) -> Option<T>,
    start: impl FnOnce(&mut Driver, Polled<'_, '_>) -> Result<Started<'a, T>, Refused<()>>,
) -> Poll<Result<T, Refused<()>>> {
    // The output has its place here, and each layer below gives only a state.
    let mut output = Poll::Pending;
    let polled = crate::coop::poll(cx, |cx| {
        with_driver_task(cx.waker(), (), |driver, polled, ()| {
            let operation = match kept {
                Some(operation) => operation,
                None => match start(driver, polled) {
                    Ok(Started::Operation(started)) => kept.insert(started.into_completion()),
                    Ok(Started::Record(received)) => {
                        return received.map(|received| put(&mut output, Poll::Ready(Ok(received))));
                    }
                    Err(refused) => {
                        put(&mut output, Poll::Ready(Err(refused)));
                        return Poll::Ready(());
                    }
                },
            };
            let polled = operation.poll_home(driver, polled, |result, held, _| {
                if let Some(made) = make(result, held) {
                    put(&mut output, Poll::Ready(Ok(made)));
                }
            });
            polled.map(|_| ())
        })
        // The driver ended or is in a turn, or the thread has none.
        .unwrap_or(Poll::Ready(()))
    });
    if polled.is_ready() {
        let reason = if kept.is_some() {
            Reason::Resource
        } else {
            Reason::NoDriver
        };
        *kept = None;
        if output.is_pending() {
            put(&mut output, Poll::Ready(Refused::err(reason, ())));
        }
    }
    output
}

/// A stream of `signal`, whose home is the driver of the owner of this thread, as
/// [`Driver::signal`] gives it. The stream can move to another thread: a turn of its home wakes it.
///
/// # Errors
///
/// The [`SignalError`](driver::SignalError) of the driver, and `NoDriver` when no driver runs on
/// this thread.
pub fn signal(
    signal: driver::Signal,
    escalation: driver::Escalation,
) -> Result<driver::SignalStream, driver::SignalError> {
    with_driver((), |driver, ()| driver.signal(signal, escalation)).unwrap_or(Err(driver::SignalError::NoDriver))
}

/// What the driver of this thread runs with now ([`Driver::report`]), or `None` when this thread has none.
pub fn report() -> Option<driver::Report> {
    with_driver((), |driver, ()| driver.report()).ok()
}

/// Calls `f` with the driver of the owner of this thread and `value`. With no driver, it refuses
/// with [`Reason::NoDriver`] and gives `value` back.
/// Each operation that `f` starts has its consumer at the home: a type of this module.
pub(crate) fn submit<V, T>(value: V, f: impl FnOnce(&mut Driver, V) -> Result<T, Refused<V>>) -> Result<T, Refused<V>> {
    submit_any(value, |driver, value| driver.home_call(|driver| f(driver, value)))
}

/// [`submit`] for an operation whose consumer can move to another thread: a type of
/// [`movable`](crate::movable), or a call that starts no operation.
#[inline(always)]
pub(crate) fn submit_any<V, T>(
    value: V,
    f: impl FnOnce(&mut Driver, V) -> Result<T, Refused<V>>,
) -> Result<T, Refused<V>> {
    with_driver(value, f).unwrap_or_else(|value| Refused::err(Reason::NoDriver, value))
}

/// Calls `f` with the driver of the owner of this thread. With no driver, it gives an error of the
/// kind `NotFound`, as the driver does for a socket of another home: both have one recovery, and
/// the error allocates nothing.
fn call<T>(f: impl FnOnce(&mut Driver) -> io::Result<T>) -> io::Result<T> {
    with_driver((), |driver, ()| f(driver)).unwrap_or_else(|()| Err(io::ErrorKind::NotFound.into()))
}

// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(not(loom))]
mod tests;
