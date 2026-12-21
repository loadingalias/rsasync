//! A registered socket uses its driver's pool for every data request. Its type excludes
//! operations that require an ordinary socket, such as a selected receive or a batch.

use core::marker::PhantomData;
use core::net::SocketAddr;
use core::num::NonZeroU32;
use std::io;
use std::os::windows::io::AsRawSocket as _;

use rssocket::SockAddrStorage;
use rssocket::udp::Received;

use super::{
    Closed, Datagram, Driver, Error, Operation, ReadHalf, Reason, Refused, Resource, TcpOptions, TcpStream, UdpOptions,
    UdpSocket, WriteHalf, iocp, tcp, udp,
};
use crate::buffer::{Backing, Buffer as _, BufferMut as _, Lease};
use crate::capacity::Budget;

/// A Windows socket for Registered I/O. Use buffers from [`Driver::socket_buffer`].
/// A send requires a nonempty lease and sole ownership of its slot. Drop other views first.
/// A receive requires spare capacity. Violating either rule gives [`Reason::Buffers`].
/// Winsock has no individual cancel. A dropped receive can still take bytes for the next
/// receive. Close the socket to end an outstanding request. Drive through the close result.
#[derive(Debug)]
pub struct Registered<S, D = S>(D, PhantomData<S>);

impl<S> Registered<S> {
    fn new(socket: S) -> Self {
        Self(socket, PhantomData)
    }
}

impl Driver {
    /// Enables Registered I/O on this driver. Each slot has its own registration. Its
    /// capacity is `bytes`, and the budget covers its allocation rounded up to 4 KiB.
    /// Ordinary sockets keep IOCP. Teardown retires the registrations after all entries.
    ///
    /// # Errors
    ///
    /// [`Error::Refused`] gives the Winsock probe or registration error, `QuotaExceeded`
    /// for a short budget or `AlreadyExists` for a second pool. The driver stays usable.
    pub fn register_socket_pool(&mut self, budget: &Budget, slots: NonZeroU32, bytes: NonZeroU32) -> Result<(), Error> {
        self.queue
            .port()
            .register_pool(budget, slots, bytes)
            .map_err(Error::Refused)?;
        self.report.registered = true;
        Ok(())
    }

    /// Takes one writable buffer from the registered pool. Returns `None` without a pool
    /// or while all slots are in use. Each slot returns after its last view drops.
    #[must_use]
    pub fn socket_buffer(&mut self) -> Option<Backing> {
        self.queue.port().acquire()
    }

    /// Connects a TCP socket for Registered I/O. The connect itself uses IOCP.
    ///
    /// # Errors
    ///
    /// [`Reason::Unsupported`] without a pool. Other errors are as for [`Self::connect`].
    pub fn connect_registered(
        &mut self,
        address: SocketAddr,
        options: TcpOptions,
    ) -> Result<Operation<'static, io::Result<Registered<TcpStream>>>, Refused<()>> {
        if !self.report.registered {
            return Err(Refused {
                reason: Reason::Unsupported,
                value: (),
            });
        }
        let completion = self.connect_socket(SockAddrStorage::new(address), iocp::registered_socket, |socket| {
            options.apply(socket)
        })?;
        Ok(Operation::new(completion, |result, held| {
            tcp::connected(result, held).map(|r| r.map(Registered::new))
        }))
    }

    /// Binds a UDP socket for Registered I/O with peer addresses. Use [`Self::bind_udp`]
    /// for control messages, coalescing or segmentation.
    ///
    /// # Errors
    ///
    /// [`Reason::Unsupported`] without a pool or for metadata or coalescing. Other errors
    /// are as for [`Self::bind_udp`].
    pub fn bind_registered_udp(
        &mut self,
        address: SocketAddr,
        options: UdpOptions,
    ) -> Result<Operation<'static, io::Result<Registered<UdpSocket>>>, Refused<()>> {
        if !self.report.registered || options.metadata || options.gro {
            return Err(Refused {
                reason: Reason::Unsupported,
                value: (),
            });
        }
        let completion = self.bind_socket(
            SockAddrStorage::new(address),
            false,
            iocp::registered_socket,
            |socket| options.apply(socket),
        )?;
        Ok(Operation::new(completion, |result, held| {
            udp::bound(result, held).map(|r| r.map(Registered::new))
        }))
    }

    /// A socket owns its request queue until closesocket. Keep the resource slot until the
    /// last result. Its numeric handle can already name another socket after this call.
    pub(super) fn close_registered(&mut self, resource: Resource) {
        if let Some(owned) = self.resources.get(resource)
            && let Some(queue) = owned.rio
            && let Some(socket) = owned.fd.take()
        {
            self.queue.port().close_rio(queue);
            drop(socket);
        }
    }

    fn prepare_read(&mut self, resource: Resource, buffer: Backing) -> Result<Backing, Refused<Backing>> {
        if buffer.initialized() == buffer.capacity() {
            return Err(Refused {
                reason: Reason::Buffers,
                value: buffer,
            });
        }
        self.prepare_registered(resource, buffer)
    }

    // Winsock reserves the entire registration, including every sibling of a view.
    fn prepare_send<T>(
        &mut self,
        resource: Resource,
        mut value: T,
        contents: impl FnOnce(&mut T) -> &mut Lease,
    ) -> Result<T, Refused<T>> {
        let lease = contents(&mut value);
        if lease.initialized() == 0 || !self.queue.port().exclusive(lease) {
            return Err(Refused {
                reason: Reason::Buffers,
                value,
            });
        }
        self.prepare_registered(resource, value)
    }

    fn prepare_registered<T>(&mut self, resource: Resource, value: T) -> Result<T, Refused<T>> {
        let Some(owned) = self.resources.get(resource) else {
            return Err(Refused {
                reason: Reason::Resource,
                value,
            });
        };
        if owned.rio.is_none() {
            let Some(queue) = owned
                .fd
                .as_ref()
                .and_then(|fd| self.queue.port().request(fd.as_raw_socket()).ok())
            else {
                return Err(Refused {
                    reason: Reason::Register,
                    value,
                });
            };
            owned.rio = Some(queue);
        }
        Ok(value)
    }
}

impl<S: AsMut<ReadHalf>> Registered<S> {
    /// Ends outstanding requests by closing the socket and waits for their terminal entries.
    ///
    /// # Errors
    ///
    /// A refusal gives the socket back if the driver lacks room or does not own it.
    pub fn close(mut self, driver: &mut Driver) -> Result<Operation<'static, Closed>, Refused<Self>> {
        let resource = self.0.as_mut().resource;
        let completion = driver.close_resource(resource, self)?;
        Ok(Operation::new(completion, |_, held| held.closed))
    }
}

impl Registered<TcpStream> {
    /// Borrow both directions to post a receive before the send that triggers a reply.
    pub fn split(
        &mut self,
    ) -> (
        Registered<TcpStream, &mut ReadHalf>,
        Registered<TcpStream, &mut WriteHalf>,
    ) {
        let (read, write) = self.0.split();
        (Registered(read, PhantomData), Registered(write, PhantomData))
    }
}

impl<D: AsMut<ReadHalf>> Registered<TcpStream, D> {
    /// Receives into the unfilled part of a registered buffer.
    ///
    /// # Errors
    ///
    /// As for [`Driver::recv`]. A request queue refusal gives [`Reason::Register`].
    pub fn recv(
        &mut self,
        driver: &mut Driver,
        buffer: Backing,
    ) -> Result<Operation<'_, (io::Result<usize>, Backing)>, Refused<Backing>> {
        let reader = self.0.as_mut();
        let buffer = driver.prepare_read(reader.resource, buffer)?;
        driver.recv(reader, buffer)
    }
}

impl<D: AsMut<WriteHalf>> Registered<TcpStream, D> {
    /// Sends a registered lease or a view of one. The result gives the byte count.
    ///
    /// # Errors
    ///
    /// As for [`Driver::send`]. A request queue refusal gives [`Reason::Register`].
    pub fn send(
        &mut self,
        driver: &mut Driver,
        lease: Lease,
    ) -> Result<Operation<'_, (io::Result<usize>, Lease)>, Refused<Lease>> {
        let writer = self.0.as_mut();
        let lease = driver.prepare_send(writer.resource, lease, |lease| lease)?;
        driver.send(writer, lease)
    }
}

impl Registered<UdpSocket> {
    /// Borrow both directions to post a receive before the send that triggers a reply.
    pub fn split(
        &mut self,
    ) -> (
        Registered<UdpSocket, &mut ReadHalf>,
        Registered<UdpSocket, &mut WriteHalf>,
    ) {
        let (read, write) = self.0.split();
        (Registered(read, PhantomData), Registered(write, PhantomData))
    }
    /// The local address of the bound socket.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.0.local_addr()
    }
}

impl<D: AsMut<ReadHalf>> Registered<UdpSocket, D> {
    /// Receives one datagram and its source into a registered buffer.
    ///
    /// # Errors
    ///
    /// As for [`Driver::recv_from`]. A request queue refusal gives [`Reason::Register`].
    pub fn recv_from(
        &mut self,
        driver: &mut Driver,
        buffer: Backing,
    ) -> Result<Operation<'_, (io::Result<Received>, Backing)>, Refused<Backing>> {
        let reader = self.0.as_mut();
        let buffer = driver.prepare_read(reader.resource, buffer)?;
        driver.recv_from(reader, buffer)
    }
}

impl<D: AsMut<WriteHalf>> Registered<UdpSocket, D> {
    /// Sends one registered datagram to its destination.
    ///
    /// # Errors
    ///
    /// As for [`Driver::send_to`]. A missing destination or metadata gives [`Reason::Unsupported`].
    /// A request queue refusal gives [`Reason::Register`].
    pub fn send_to(
        &mut self,
        driver: &mut Driver,
        datagram: Datagram,
    ) -> Result<Operation<'_, (io::Result<usize>, Datagram)>, Refused<Datagram>> {
        if datagram.destination.is_none()
            || datagram.ecn.is_some()
            || datagram.source.is_some()
            || datagram.segment_size.is_some()
        {
            return Err(Refused {
                reason: Reason::Unsupported,
                value: datagram,
            });
        }
        let writer = self.0.as_mut();
        let datagram = driver.prepare_send(writer.resource, datagram, |d| &mut d.contents)?;
        driver.send_to(writer, datagram)
    }
}
