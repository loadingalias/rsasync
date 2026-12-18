//! UDP sockets that move with their task: a socket, and its two halves.
//!
//! Each call has the meaning of the call of [`local::UdpSocket`](crate::local::UdpSocket) with the
//! same name, and runs at the driver of the worker that makes it, as each call of
//! [`movable`](super) does. A direction runs one operation at a time: a receive borrows the read
//! half, and a send the write half. A dropped receive leaves the datagram that it took, with its
//! metadata and its truncation result, to the next receive. A dropped send runs on, and its result
//! is lost, as a datagram can be lost: it fails no direction. [`UdpSocket::poll_recv_from`] and
//! [`UdpSocket::poll_send_batch`] receive and send with no borrow between two polls.

use core::mem;
use core::net::SocketAddr;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::io;

use super::{Operation, rewrap, submit_any};
use crate::buffer::Backing;
use crate::driver::{
    self, Closed, Datagram, Datagrams, Direction, Ended, Held, Kind, PlainFd, Reason, Refused, UdpOptions, Watched,
};
use crate::udp::Received;

/// A UDP socket that moves with its task.
///
/// A drop of the socket cancels each of its operations, and closes the socket when they ended.
#[derive(Debug)]
pub struct UdpSocket {
    socket: PlainFd,
    local: SocketAddr,
    read: Direction,
    write: Direction,
}

impl UdpSocket {
    /// Binds a UDP socket to `address` with `options`, as
    /// [`local::UdpSocket::bind`](crate::local::UdpSocket::bind) does. The system calls end at
    /// once, so the future is ready at once.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The future gives an error of the system, or `OutOfMemory` when the budget of the
    /// runtime refuses the memory of the socket.
    pub fn bind(address: SocketAddr, options: UdpOptions) -> Result<Operation<'static, io::Result<Self>>, Refused<()>> {
        let place = submit_any((), |driver, ()| driver.bind_udp_plain(address, options))?;
        Ok(Operation::owned(place, |result, held| {
            driver::plain_udp_socket(result, held).map(|made| {
                made.map(|(socket, local)| Self {
                    socket,
                    local,
                    read: Direction::default(),
                    write: Direction::default(),
                })
            })
        }))
    }

    /// The local address of the socket.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// The read half and the write half, so that a receive and a send run at one time.
    pub fn split(&mut self) -> (ReadHalf<'_>, WriteHalf<'_>) {
        let Self {
            socket, read, write, ..
        } = self;
        (ReadHalf { socket, read }, WriteHalf { socket, write })
    }

    /// Sends `datagram`, as [`local::UdpSocket::send_to`](crate::local::UdpSocket::send_to) does.
    /// A drop of the future does not cancel the send.
    ///
    /// # Errors
    ///
    /// A refusal, with the datagram, when the driver has no room for the operation, or when no
    /// driver runs on this thread.
    pub fn send_to(
        &mut self,
        datagram: Datagram,
    ) -> Result<Operation<'_, (io::Result<usize>, Datagram)>, Refused<Datagram>> {
        send_to(&self.socket, &mut self.write, datagram)
    }

    /// Sends the datagrams of `datagrams` in one operation, as
    /// [`local::UdpSocket::send_batch`](crate::local::UdpSocket::send_batch) does.
    ///
    /// # Errors
    ///
    /// As for [`UdpSocket::send_to`], with the datagrams.
    pub fn send_batch(
        &mut self,
        datagrams: Datagrams,
    ) -> Result<Operation<'_, (io::Result<usize>, Datagrams)>, Refused<Datagrams>> {
        send_batch(&self.socket, &mut self.write, datagrams)
    }

    /// Receives one datagram into the capacity of `buffer` after its initialized bytes, as
    /// [`local::UdpSocket::recv_from`](crate::local::UdpSocket::recv_from) does. A drop of the
    /// future asks for a cancel.
    ///
    /// # Errors
    ///
    /// As for [`UdpSocket::send_to`], with the buffer.
    pub fn recv_from(
        &mut self,
        buffer: Backing,
    ) -> Result<Operation<'_, (io::Result<Received>, Backing)>, Refused<Backing>> {
        recv_from(&self.socket, &mut self.read, buffer)
    }

    /// Polls a receive of one datagram, as
    /// [`local::UdpSocket::poll_recv_from`](crate::local::UdpSocket::poll_recv_from) does, with no
    /// future: the socket keeps the receive and its waiter between two polls.
    ///
    /// The home of the receive is the driver of the worker whose poll started it. A poll on any
    /// worker takes its result, and the waker of the latest poll wakes when the receive has one.
    /// [`UdpSocket::recv_from`] ends a receive that waits, and its datagram goes to the next
    /// receive.
    ///
    /// # Errors
    ///
    /// As for [`local::UdpSocket::poll_recv_from`](crate::local::UdpSocket::poll_recv_from).
    pub fn poll_recv_from(
        &mut self,
        cx: &mut Context<'_>,
        buffer: &mut Option<Backing>,
    ) -> Poll<Result<driver::ReceivedFrom, Refused<()>>> {
        let socket = &self.socket;
        poll_kept(&mut self.read, Kind::RecvFrom, cx, driver::received_datagram, |read| {
            let taken = buffer.take().ok_or(Refused::new(Reason::Buffers, ()))?;
            submit_any(taken, |driver, taken| read.recv_from(driver, socket, taken))
                .map_err(|refused| rewrap(refused, |taken| *buffer = Some(taken)))
        })
    }

    /// Polls a receive into a buffer of the starting worker, as
    /// [`local::UdpSocket::poll_recv_selected_from`](crate::local::UdpSocket::poll_recv_selected_from) does.
    /// The task can move between polls. The operation and its buffer stay at their home.
    ///
    /// # Errors
    ///
    /// A refusal when the worker has no receive buffers or no room for the operation.
    pub fn poll_recv_selected_from(&mut self, cx: &mut Context<'_>) -> Poll<Result<driver::SelectedFrom, Refused<()>>> {
        let socket = &self.socket;
        poll_kept(
            &mut self.read,
            Kind::RecvSelectedFrom,
            cx,
            driver::selected_datagram,
            |read| submit_any((), |driver, ()| read.recv_selected_from(driver, socket)),
        )
    }

    /// Polls a send of the datagrams of `datagrams` in one operation, as
    /// [`local::UdpSocket::poll_send_batch`](crate::local::UdpSocket::poll_send_batch) does, with
    /// no future: the socket keeps the send between two polls, as
    /// [`UdpSocket::poll_recv_from`] keeps its receive.
    ///
    /// # Errors
    ///
    /// As for [`local::UdpSocket::poll_send_batch`](crate::local::UdpSocket::poll_send_batch).
    pub fn poll_send_batch(
        &mut self,
        cx: &mut Context<'_>,
        datagrams: &mut Datagrams,
    ) -> Poll<Result<io::Result<usize>, Refused<()>>> {
        let socket = &self.socket;
        let polled = poll_kept(&mut self.write, Kind::SendBatch, cx, driver::sent_batch, |write| {
            submit_any(mem::take(datagrams), |driver, batch| {
                write.send_batch(driver, socket, batch)
            })
            .map_err(|refused| rewrap(refused, |batch| *datagrams = batch))
        });
        polled.map_ok(|(sent, batch)| {
            *datagrams = batch;
            sent
        })
    }

    /// Closes the socket: the close cancels each of its operations, a dropped send too, waits
    /// until each one ends, and releases the datagrams that no receive took.
    ///
    /// # Errors
    ///
    /// A refusal, with the socket, when the driver has no room for the operation or when no driver
    /// runs on this thread.
    #[expect(clippy::result_large_err, reason = "a refusal gives the caller its socket back")]
    pub fn close(self) -> Result<Operation<'static, Closed>, Refused<Self>> {
        let Self {
            socket,
            local,
            read,
            write,
        } = self;
        match submit_any((socket, read, write, None, Watched::default()), Direction::close) {
            Ok(place) => Ok(Operation::owned(place, |_, held| held.closed)),
            Err(refused) => Err(rewrap(refused, |(socket, read, write, _, _)| Self {
                socket,
                local,
                read,
                write,
            })),
        }
    }
}

/// The read half of a [`UdpSocket`]: its receives borrow it.
#[derive(Debug)]
pub struct ReadHalf<'a> {
    socket: &'a PlainFd,
    read: &'a mut Direction,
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
        recv_from(self.socket, self.read, buffer)
    }
}

/// The write half of a [`UdpSocket`]: its sends borrow it.
#[derive(Debug)]
pub struct WriteHalf<'a> {
    socket: &'a PlainFd,
    write: &'a mut Direction,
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
        send_to(self.socket, self.write, datagram)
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
        send_batch(self.socket, self.write, datagrams)
    }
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

/// Starts a receive of one datagram into `buffer` on `socket` in its direction `read`.
fn recv_from<'a>(
    socket: &PlainFd,
    read: &'a mut Direction,
    buffer: Backing,
) -> Result<Operation<'a, (io::Result<Received>, Backing)>, Refused<Backing>> {
    submit_any(buffer, |driver, buffer| read.recv_from(driver, socket, buffer))?;
    Ok(Operation::borrowed(read, driver::received_datagram))
}

/// Starts a send of `datagram` on `socket` in its direction `write`.
fn send_to<'a>(
    socket: &PlainFd,
    write: &'a mut Direction,
    datagram: Datagram,
) -> Result<Operation<'a, (io::Result<usize>, Datagram)>, Refused<Datagram>> {
    submit_any(datagram, |driver, datagram| write.send_to(driver, socket, datagram))?;
    Ok(Operation::borrowed(write, driver::sent_datagram))
}

/// Starts a send of the datagrams of `datagrams` on `socket` in its direction `write`.
fn send_batch<'a>(
    socket: &PlainFd,
    write: &'a mut Direction,
    datagrams: Datagrams,
) -> Result<Operation<'a, (io::Result<usize>, Datagrams)>, Refused<Datagrams>> {
    submit_any(datagrams, |driver, datagrams| {
        write.send_batch(driver, socket, datagrams)
    })?;
    Ok(Operation::borrowed(write, driver::sent_batch))
}
