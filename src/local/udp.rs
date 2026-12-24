//! UDP on a local owner: a socket, and its two halves.
//!
//! Each call has the meaning of the [`Driver`] call of the same name. A
//! direction of a socket runs one operation at a time: a receive borrows the read half, and a send
//! the write half. [`UdpSocket::split`] gives both halves, so a receive and a send run at one time.
//! [`UdpSocket::poll_recv_from`] and [`UdpSocket::poll_send_batch`] receive and send with no borrow
//! between two polls, for a task that owns the socket across its polls, such as a QUIC driver.

use core::mem;
use core::net::SocketAddr;
use core::task::{Context, Poll};
use std::io;

use super::{Home, Homed, Operation, rewrap, submit, with_driver_task};
use crate::buffer::Backing;
use crate::driver::{
    self, Arrivals, Cleanup, Closed, Completion, Datagram, Datagrams, Driver, Held, Reason, Refused, Shared, UdpOptions,
};
use crate::memory::put;
use crate::sync::Arc;
use crate::udp::Received;

/// A UDP socket whose home is the driver of the owner of this thread.
///
/// A drop of the socket closes it, as [`UdpSocket::close`] does, with no future.
#[derive(Debug)]
pub struct UdpSocket {
    /// The receive of [`UdpSocket::poll_recv_from`] that waits. A poll borrows the socket only for
    /// the call. Its operation ends before the socket closes.
    caller: Option<Completion>,
    /// The receive of [`UdpSocket::poll_recv_selected_from`] that waits. At most one of the two
    /// receives waits: only another poll of the same form can take over the operation.
    selected: Option<Completion>,
    /// The send of [`UdpSocket::poll_send_batch`] that waits. It ends before the socket closes.
    send: Option<Completion>,
    inner: Homed<driver::UdpSocket>,
}

impl UdpSocket {
    /// The socket that `operation` made.
    fn new(socket: driver::UdpSocket, home: &Arc<Shared>) -> Self {
        let cleanup = Cleanup::new(home, socket.resource());
        Self {
            caller: None,
            selected: None,
            send: None,
            inner: Homed::new(socket, cleanup),
        }
    }

    /// Ends the receive that a poll keeps, as a drop of its future does.
    fn end_receive(&mut self) {
        (self.caller, self.selected) = (None, None);
    }

    /// Binds a UDP socket to `address` with `options`, as
    /// [`Driver::bind_udp`](crate::driver::Driver::bind_udp) does.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The future gives an error of the system.
    pub fn bind(address: SocketAddr, options: UdpOptions) -> Result<Operation<'static, io::Result<Self>>, Refused<()>> {
        let bind = submit((), |driver, ()| driver.bind_udp(address, options))?;
        Ok(Operation::home(bind.with_output(|result, held, home| {
            driver::udp_bound(result, held).map(|bound| bound.map(|socket| Self::new(socket, home)))
        })))
    }

    /// The local address of the socket.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.resource.local_addr()
    }

    /// The read half and the write half, so that a receive and a send run at one time.
    pub fn split(&mut self) -> (ReadHalf<'_>, WriteHalf<'_>) {
        self.end_receive();
        self.send = None;
        let (read, write) = self.inner.resource.split();
        (
            ReadHalf {
                read,
                _home: Home::default(),
            },
            WriteHalf {
                write,
                _home: Home::default(),
            },
        )
    }

    /// Sends `datagram`, as [`Driver::send_to`](crate::driver::Driver::send_to) does.
    ///
    /// # Errors
    ///
    /// A refusal, with the datagram, when the driver has no room for the operation, when no driver
    /// runs on this thread, or with `Reason::Resource` when the socket has another home.
    pub fn send_to(
        &mut self,
        datagram: Datagram,
    ) -> Result<Operation<'_, (io::Result<usize>, Datagram)>, Refused<Datagram>> {
        self.send = None;
        let socket = &mut self.inner.resource;
        submit(datagram, |driver, datagram| driver.send_to(socket, datagram)).map(Operation::home)
    }

    /// Send a datagram and get a separate release, which gives the lease back. See
    /// [`Driver::send_to_zero_copy`].
    ///
    /// # Errors
    ///
    /// As for [`UdpSocket::send_to`]. This call also needs two operation slots and kernel support.
    #[cfg(linux_kernel)]
    pub fn send_to_zero_copy(&mut self, datagram: Datagram) -> Result<super::ZeroCopy<'_>, Refused<Datagram>> {
        self.send = None;
        zero_copy(&mut self.inner.resource, datagram)
    }

    /// Sends the datagrams of `datagrams` in one operation, as
    /// [`Driver::send_batch`](crate::driver::Driver::send_batch) does.
    ///
    /// # Errors
    ///
    /// As for [`UdpSocket::send_to`], with the datagrams.
    pub fn send_batch(
        &mut self,
        datagrams: Datagrams,
    ) -> Result<Operation<'_, (io::Result<usize>, Datagrams)>, Refused<Datagrams>> {
        self.send = None;
        let socket = &mut self.inner.resource;
        submit(datagrams, |driver, datagrams| driver.send_batch(socket, datagrams)).map(Operation::home)
    }

    /// Receives one datagram into the capacity of `buffer` after its initialized bytes, as
    /// [`Driver::recv_from`](crate::driver::Driver::recv_from) does.
    ///
    /// # Errors
    ///
    /// As for [`UdpSocket::send_to`], with the buffer.
    pub fn recv_from(
        &mut self,
        buffer: Backing,
    ) -> Result<Operation<'_, (io::Result<Received>, Backing)>, Refused<Backing>> {
        self.end_receive();
        let socket = &mut self.inner.resource;
        submit(buffer, |driver, buffer| driver.recv_from(socket, buffer)).map(Operation::home)
    }

    /// Receives a datagram in a buffer from this worker's pool, as [`Driver::recv_selected_from`] does.
    ///
    /// # Errors
    ///
    /// A refusal when the worker has no receive buffers or no room for the operation.
    pub fn recv_selected_from(&mut self) -> Result<Operation<'_, driver::SelectedFrom>, Refused<()>> {
        self.end_receive();
        selected(&mut self.inner.resource)
    }

    /// Receives up to the capacity of `arrivals` in selected buffers, as [`Driver::recv_batch`] does.
    ///
    /// # Errors
    ///
    /// A refusal returns `arrivals` unchanged. See [`Driver::recv_batch`].
    pub fn recv_batch(
        &mut self,
        arrivals: Arrivals,
    ) -> Result<Operation<'_, (io::Result<usize>, Arrivals)>, Refused<Arrivals>> {
        self.end_receive();
        batch(&mut self.inner.resource, arrivals)
    }

    /// Polls a receive of one datagram, as [`UdpSocket::recv_from`] does, with no future: the
    /// socket keeps the receive and its waiter between two polls. So a task that owns the socket
    /// across its polls, such as a QUIC driver, keeps a receive and a send in flight at one time.
    ///
    /// ```
    /// use core::future::poll_fn;
    ///
    /// use rsasync::buffer::{Backing, Buffer as _, Lease};
    /// use rsasync::driver::{Datagram, Datagrams, UdpOptions};
    /// use rsasync::local::UdpSocket;
    /// use rsasync::runtime::Runtime;
    ///
    /// let runtime = Runtime::builder().build()?;
    /// runtime.block_on(async {
    ///     let mut socket = UdpSocket::bind("127.0.0.1:0".parse()?, UdpOptions::default())?.await??;
    ///     let own = socket.local_addr();
    ///     let mut spare = Some(Backing::from(Vec::with_capacity(1500)));
    ///     let mut batch = Datagrams::with_capacity(8);
    ///     batch.push(Datagram::new(Lease::from(b"ping".to_vec()), own));
    ///
    ///     // Each poll borrows the socket only for its call.
    ///     let sent = poll_fn(|cx| socket.poll_send_batch(cx, &mut batch)).await?;
    ///     assert_eq!((sent?, batch.len()), (1, 1));
    ///     let (received, buffer) = poll_fn(|cx| socket.poll_recv_from(cx, &mut spare)).await?;
    ///     assert_eq!((received?.source, buffer.bytes()), (own, &b"ping"[..]));
    ///     Ok::<(), Box<dyn std::error::Error>>(())
    /// })??;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// A poll with no receive that waits starts one, and takes the buffer of `buffer`. `Pending`
    /// says that the receive waits: the waker of the latest poll wakes when it has a datagram or an
    /// error. `Ready` ends the receive with the datagram's facts and the buffer, and the next poll
    /// starts a new one. [`UdpSocket::recv_from`] and [`UdpSocket::split`] end a receive that
    /// waits, and its datagram goes to the next receive.
    ///
    /// # Errors
    ///
    /// A refusal as for [`UdpSocket::recv_from`], at a poll that starts the receive, which leaves
    /// the buffer in `buffer`. `Reason::Buffers` when `buffer` is empty at that poll.
    /// `Reason::Resource` also says that the driver ended before the receive gave its result.
    pub fn poll_recv_from(
        &mut self,
        cx: &mut Context<'_>,
        buffer: &mut Option<Backing>,
    ) -> Poll<Result<driver::ReceivedFrom, Refused<()>>> {
        self.selected = None;
        let Self { caller, inner, .. } = self;
        poll_kept(caller, cx, driver::received_datagram, |driver| {
            let taken = buffer.take().ok_or(Refused::new(Reason::Buffers, ()))?;
            let receive = driver.recv_from(&mut inner.resource, taken);
            receive.map_err(|refused| rewrap(refused, |taken| *buffer = Some(taken)))
        })
    }

    /// Polls [`Self::recv_selected_from`] without borrowing the socket between polls.
    /// Keep polling until ready. A different receive form takes any datagram that arrived first.
    ///
    /// # Errors
    ///
    /// As for [`Self::recv_selected_from`]. A stopped driver gives [`Reason::Resource`].
    pub fn poll_recv_selected_from(&mut self, cx: &mut Context<'_>) -> Poll<Result<driver::SelectedFrom, Refused<()>>> {
        self.caller = None;
        let Self { selected, inner, .. } = self;
        poll_kept(selected, cx, driver::selected_datagram, |driver| {
            driver.recv_selected_from(&mut inner.resource)
        })
    }

    /// Polls a send of the datagrams of `datagrams` in one operation, as
    /// [`UdpSocket::send_batch`] does, with no future: the socket keeps the send between two
    /// polls, as [`UdpSocket::poll_recv_from`] keeps its receive.
    ///
    /// A poll with no send that waits starts one with the batch of `datagrams`, and leaves an empty
    /// batch there. `Ready` gives the number of datagrams that went, from the first, and puts the
    /// batch back in `datagrams`, so the next batch allocates nothing. [`UdpSocket::send_to`],
    /// [`UdpSocket::send_batch`], and [`UdpSocket::split`] end a send that waits, which runs on.
    ///
    /// # Errors
    ///
    /// A refusal as for [`UdpSocket::send_batch`], at a poll that starts the send, which leaves
    /// the batch in `datagrams`. `Reason::Resource` also says that the driver ended before the send
    /// gave its result.
    pub fn poll_send_batch(
        &mut self,
        cx: &mut Context<'_>,
        datagrams: &mut Datagrams,
    ) -> Poll<Result<io::Result<usize>, Refused<()>>> {
        let Self { send, inner, .. } = self;
        let polled = poll_kept(send, cx, driver::sent_batch, |driver| {
            let sent = driver.send_batch(&mut inner.resource, mem::take(datagrams));
            sent.map_err(|refused| rewrap(refused, |batch| *datagrams = batch))
        });
        polled.map_ok(|(sent, batch)| {
            *datagrams = batch;
            sent
        })
    }

    /// Closes the socket, as [`Driver::close_udp`](crate::driver::Driver::close_udp) does.
    ///
    /// # Errors
    ///
    /// A refusal, with the socket, when the driver has no room for the operation or when no driver
    /// runs on this thread.
    #[expect(clippy::result_large_err, reason = "a refusal gives the caller its socket back")]
    pub fn close(self) -> Result<Operation<'static, Closed>, Refused<Self>> {
        let Self {
            caller,
            selected,
            send,
            inner,
        } = self;
        // The kept operations end before the close.
        drop((caller, selected, send));
        inner.close(Driver::close_udp).map_err(|refused| {
            rewrap(refused, |inner| Self {
                caller: None,
                selected: None,
                send: None,
                inner,
            })
        })
    }
}

/// Polls the operation that `kept` holds, after `start` starts it when `kept` holds none. The
/// operation stays in `kept` until it has its result, from which `make` makes the output.
fn poll_kept<'a, T>(
    kept: &mut Option<Completion>,
    cx: &mut Context<'_>,
    make: impl FnOnce(i32, &mut Held) -> Option<T>,
    start: impl FnOnce(&mut Driver) -> Result<driver::Operation<'a, T>, Refused<()>>,
) -> Poll<Result<T, Refused<()>>> {
    // The output has its place here, and each layer below gives only a state.
    let mut output = Poll::Pending;
    let polled = crate::coop::poll(cx, |cx| {
        with_driver_task(cx.waker(), (), |driver, polled, ()| {
            let operation = match kept {
                Some(operation) => operation,
                None => match driver.home_call(start) {
                    Ok(started) => kept.insert(started.into_completion()),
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
            put(&mut output, Poll::Ready(Err(Refused::new(reason, ()))));
        }
    }
    output
}

/// The read half of a [`UdpSocket`]: its receives borrow it.
#[derive(Debug)]
pub struct ReadHalf<'a> {
    read: &'a mut driver::ReadHalf,
    _home: Home,
}

impl ReadHalf<'_> {
    /// Receives one datagram, as [`UdpSocket::recv_from`] does.
    ///
    /// # Errors
    ///
    /// As for [`UdpSocket::recv_from`].
    pub fn recv_from(
        &mut self,
        buffer: Backing,
    ) -> Result<Operation<'_, (io::Result<Received>, Backing)>, Refused<Backing>> {
        let read = &mut *self.read;
        submit(buffer, |driver, buffer| driver.recv_from(read, buffer)).map(Operation::home)
    }

    /// Receives a datagram as [`UdpSocket::recv_selected_from`] does.
    ///
    /// # Errors
    ///
    /// As for [`UdpSocket::recv_selected_from`].
    pub fn recv_selected_from(&mut self) -> Result<Operation<'_, driver::SelectedFrom>, Refused<()>> {
        selected(self.read)
    }

    /// Receives a batch as [`UdpSocket::recv_batch`] does.
    ///
    /// # Errors
    ///
    /// As for [`UdpSocket::recv_batch`].
    pub fn recv_batch(
        &mut self,
        arrivals: Arrivals,
    ) -> Result<Operation<'_, (io::Result<usize>, Arrivals)>, Refused<Arrivals>> {
        batch(self.read, arrivals)
    }
}

#[cfg(linux_kernel)]
fn zero_copy(
    writer: &mut (impl AsMut<driver::WriteHalf> + ?Sized),
    datagram: Datagram,
) -> Result<super::ZeroCopy<'_>, Refused<Datagram>> {
    submit(datagram, |driver, datagram| driver.send_to_zero_copy(writer, datagram))
        .map(|(send, release)| (Operation::home(send), release))
}

fn selected(
    reader: &mut (impl AsMut<driver::ReadHalf> + ?Sized),
) -> Result<Operation<'_, driver::SelectedFrom>, Refused<()>> {
    submit((), |driver, ()| driver.recv_selected_from(reader)).map(Operation::home)
}

fn batch(
    reader: &mut (impl AsMut<driver::ReadHalf> + ?Sized),
    arrivals: Arrivals,
) -> Result<Operation<'_, (io::Result<usize>, Arrivals)>, Refused<Arrivals>> {
    submit(arrivals, |driver, arrivals| driver.recv_batch(reader, arrivals)).map(Operation::home)
}

/// The write half of a [`UdpSocket`]: its sends borrow it.
#[derive(Debug)]
pub struct WriteHalf<'a> {
    write: &'a mut driver::WriteHalf,
    _home: Home,
}

impl WriteHalf<'_> {
    /// Sends `datagram`, as [`UdpSocket::send_to`] does.
    ///
    /// # Errors
    ///
    /// As for [`UdpSocket::send_to`].
    pub fn send_to(
        &mut self,
        datagram: Datagram,
    ) -> Result<Operation<'_, (io::Result<usize>, Datagram)>, Refused<Datagram>> {
        let write = &mut *self.write;
        submit(datagram, |driver, datagram| driver.send_to(write, datagram)).map(Operation::home)
    }

    /// Send a datagram as [`UdpSocket::send_to_zero_copy`] does.
    ///
    /// # Errors
    ///
    /// As for [`UdpSocket::send_to_zero_copy`].
    #[cfg(linux_kernel)]
    pub fn send_to_zero_copy(&mut self, datagram: Datagram) -> Result<super::ZeroCopy<'_>, Refused<Datagram>> {
        zero_copy(self.write, datagram)
    }

    /// Sends the datagrams of `datagrams` in one operation, as [`UdpSocket::send_batch`] does.
    ///
    /// # Errors
    ///
    /// As for [`UdpSocket::send_batch`].
    pub fn send_batch(
        &mut self,
        datagrams: Datagrams,
    ) -> Result<Operation<'_, (io::Result<usize>, Datagrams)>, Refused<Datagrams>> {
        let write = &mut *self.write;
        submit(datagrams, |driver, datagrams| driver.send_batch(write, datagrams)).map(Operation::home)
    }
}
