//! Kernel TLS on a local stream. Each call has the meaning of the [`Driver`](crate::driver::Driver)
//! call of the same name.

use core::future::poll_fn;
use core::task::{Context, Poll, ready};
use std::io;

use super::TcpStream;
use crate::buffer::Lease;
use crate::driver::{self, Reason, ReceivedRecord, Refused};
use crate::ktls::{ContentType, Keys};
use crate::local::{ReadHalf, WriteHalf, call, submit_any};

impl TcpStream {
    /// Installs `keys` in the kernel for each record that the stream sends from now on, as
    /// [`Driver::install_send_keys`](crate::driver::Driver::install_send_keys) does. `sequence` is
    /// the sequence number of the first one. First wait until each earlier byte went.
    ///
    /// # Errors
    ///
    /// The errors of `Driver::install_send_keys`: `ResourceBusy` while bytes of the stream did not
    /// go.
    pub fn install_send_keys(&mut self, keys: &Keys, sequence: u64) -> io::Result<()> {
        let stream = &mut self.inner.resource;
        call(|driver| driver.install_send_keys(stream, keys, sequence))
    }

    /// Installs `keys` in the kernel for each record that the stream receives from now on, as
    /// [`Driver::install_receive_keys`](crate::driver::Driver::install_receive_keys) does.
    /// `sequence` is the sequence number of the first one. Before the install, receive each record in
    /// its exact size, with [`TcpStream::recv`] or [`TcpStream::poll_recv`].
    ///
    /// # Errors
    ///
    /// The errors of `Driver::install_receive_keys`, such as `ResourceBusy` while the driver holds
    /// bytes of the stream or receives ahead.
    pub fn install_receive_keys(&mut self, keys: &Keys, sequence: u64) -> io::Result<()> {
        let stream = &mut self.inner.resource;
        call(|driver| driver.install_receive_keys(stream, keys, sequence))
    }

    /// Admits the bytes of `lease` to the send queue as records of `content_type`, as
    /// [`Driver::admit_record`](crate::driver::Driver::admit_record) does: for example an alert or a
    /// KeyUpdate. Gives the offset after its last byte. [`TcpStream::admit`] and each other send carry
    /// application data.
    ///
    /// # Errors
    ///
    /// A refusal returns the lease and the reason from `Driver::admit_record`.
    pub fn admit_record(&mut self, content_type: ContentType, lease: Lease) -> Result<u64, Refused<Lease>> {
        let stream = &mut self.inner.resource;
        submit_any(lease, |driver, lease| driver.admit_record(stream, content_type, lease))
    }

    /// Receives the bytes of one record, or of several records of one type, with their content type,
    /// in a buffer that the kernel selects, as [`TcpStream::recv_selected`] receives. Gives `None` at
    /// the end of the stream. [`Driver::received_record`](crate::driver::Driver::received_record) gives
    /// the rules. A drop of the future loses no byte.
    ///
    /// ```
    /// use std::error::Error;
    ///
    /// use rsasync::buffer::Lease;
    /// use rsasync::ktls::{ContentType, Keys};
    /// use rsasync::local::TcpStream;
    ///
    /// /// Sends back the application data of a session after its handshake, until the alert of the peer.
    /// /// `send` and `receive` hold the traffic keys and the sequence number of the next record. The stream
    /// /// has a send queue.
    /// async fn echo(stream: &mut TcpStream, send: (Keys, u64), receive: (Keys, u64)) -> Result<(), Box<dyn Error>> {
    ///     stream.install_send_keys(&send.0, send.1)?;
    ///     stream.install_receive_keys(&receive.0, receive.1)?;
    ///     loop {
    ///         match stream.recv_record().await?? {
    ///             Some((content, ContentType::APPLICATION_DATA)) => {
    ///                 let end = stream.admit(Lease::from(content))?;
    ///                 stream.settled(end).await?;
    ///             }
    ///             Some((_, ContentType::ALERT)) => {
    ///                 // `close_notify`, the last record of this side.
    ///                 let end = stream.admit_record(ContentType::ALERT, Lease::from(vec![1, 0]))?;
    ///                 return Ok(stream.settled(end).await?);
    ///             }
    ///             Some(_) => return Err("this example takes no KeyUpdate".into()),
    ///             None => return Err("the stream ended with no alert, so it can be cut".into()),
    ///         }
    ///     }
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// A refusal as for [`TcpStream::poll_recv_selected`]. The inner result has the errors of
    /// `Driver::received_record`.
    pub async fn recv_record(&mut self) -> Result<ReceivedRecord, Refused<()>> {
        poll_fn(|cx| self.poll_recv_record(cx)).await
    }

    /// Polls a receive of a record, as [`TcpStream::recv_record`] receives, with no future: the
    /// stream keeps the receive between two polls, as [`TcpStream::poll_recv_selected`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv_record`].
    pub fn poll_recv_record(&mut self, cx: &mut Context<'_>) -> Poll<Result<ReceivedRecord, Refused<()>>> {
        let received = ready!(self.poll_recv_selected(cx))?;
        let stream = &mut self.inner.resource;
        Poll::Ready(Ok(call(|driver| driver.received_record(stream, received))))
    }
}

impl ReadHalf<'_> {
    /// Installs `keys` for the records that the stream receives, as
    /// [`TcpStream::install_receive_keys`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::install_receive_keys`].
    pub fn install_receive_keys(&mut self, keys: &Keys, sequence: u64) -> io::Result<()> {
        call(|driver| driver.install_receive_keys(self.read, keys, sequence))
    }

    /// Receives the bytes of a record with their content type, as [`TcpStream::recv_record`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv_record`].
    pub async fn recv_record(&mut self) -> Result<ReceivedRecord, Refused<()>> {
        let received = self.recv_selected()?.await;
        let received = received.map_err(|driver::Ended| Refused::new(Reason::Resource, ()))?;
        Ok(call(|driver| driver.received_record(self.read, received)))
    }
}

impl WriteHalf<'_> {
    /// Installs `keys` for the records that the stream sends, as [`TcpStream::install_send_keys`]
    /// does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::install_send_keys`].
    pub fn install_send_keys(&mut self, keys: &Keys, sequence: u64) -> io::Result<()> {
        call(|driver| driver.install_send_keys(self.write, keys, sequence))
    }

    /// Admits the bytes of `lease` as records of `content_type`, as [`TcpStream::admit_record`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::admit_record`].
    pub fn admit_record(&mut self, content_type: ContentType, lease: Lease) -> Result<u64, Refused<Lease>> {
        submit_any(lease, |driver, lease| {
            driver.admit_record(self.write, content_type, lease)
        })
    }
}
