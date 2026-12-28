//! Kernel TLS on a movable stream. Each call has the meaning of the call of
//! [`local::TcpStream`](crate::local::TcpStream) with the same name.

use core::task::{Context, Poll, ready};
use std::io;

use super::{ReadHalf, TcpStream, WriteHalf, submit_any};
use crate::buffer::Lease;
use crate::driver::{self, Ended, QueueHandle, Reason, ReceivedRecord, Refused};
use crate::ktls::{ContentType, Direction, Keys};

impl TcpStream {
    /// Installs `keys` in the kernel for each record that the stream sends from now on, as
    /// [`local::TcpStream::install_send_keys`](crate::local::TcpStream::install_send_keys) does. It
    /// needs no driver.
    ///
    /// # Errors
    ///
    /// The errors of `local::TcpStream::install_send_keys`. `ResourceBusy` also means that a dropped
    /// send left its result: the result of a later send clears it.
    pub fn install_send_keys(&mut self, keys: &Keys, sequence: u64) -> io::Result<()> {
        self.split().1.install_send_keys(keys, sequence)
    }

    /// Installs `keys` in the kernel for each record that the stream receives from now on, as
    /// [`local::TcpStream::install_receive_keys`](crate::local::TcpStream::install_receive_keys)
    /// does. It needs no driver.
    ///
    /// # Errors
    ///
    /// The errors of `local::TcpStream::install_receive_keys`.
    pub fn install_receive_keys(&mut self, keys: &Keys, sequence: u64) -> io::Result<()> {
        self.split().0.install_receive_keys(keys, sequence)
    }

    /// Admits the bytes of `lease` to the send queue as records of `content_type`, as
    /// [`local::TcpStream::admit_record`](crate::local::TcpStream::admit_record) does.
    ///
    /// # Errors
    ///
    /// A refusal, with the lease, as for `local::TcpStream::admit_record`.
    pub fn admit_record(&mut self, content_type: ContentType, lease: Lease) -> Result<u64, Refused<Lease>> {
        self.split().1.admit_record(content_type, lease)
    }

    /// Receives the bytes of one record, or of several records of one type, with their content type,
    /// as [`local::TcpStream::recv_record`](crate::local::TcpStream::recv_record) does.
    ///
    /// # Errors
    ///
    /// As for `local::TcpStream::recv_record`.
    pub async fn recv_record(&mut self) -> Result<ReceivedRecord, Refused<()>> {
        self.split().0.recv_record().await
    }

    /// Polls a receive of a record, as
    /// [`local::TcpStream::poll_recv_record`](crate::local::TcpStream::poll_recv_record) does.
    ///
    /// # Errors
    ///
    /// As for `local::TcpStream::recv_record`.
    pub fn poll_recv_record(&mut self, cx: &mut Context<'_>) -> Poll<Result<ReceivedRecord, Refused<()>>> {
        let received = ready!(self.poll_recv_selected(cx))?;
        Poll::Ready(Ok(driver::plain_record(&self.socket, received)))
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
        driver::install_plain(self.socket, Direction::Receive, self.read.is_free(), keys, sequence)
    }

    /// Receives the bytes of a record with their content type, as [`TcpStream::recv_record`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::recv_record`].
    pub async fn recv_record(&mut self) -> Result<ReceivedRecord, Refused<()>> {
        let received = self.recv_selected()?.await;
        let received = received.map_err(|Ended| Refused::new(Reason::Resource, ()))?;
        Ok(driver::plain_record(self.socket, received))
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
        let free = self.write.settle().is_ok() && !self.queue.is_some_and(QueueHandle::queued);
        driver::install_plain(self.socket, Direction::Send, free, keys, sequence)
    }

    /// Admits the bytes of `lease` as records of `content_type`, as [`TcpStream::admit_record`] does.
    ///
    /// # Errors
    ///
    /// As for [`TcpStream::admit_record`].
    pub fn admit_record(&mut self, content_type: ContentType, lease: Lease) -> Result<u64, Refused<Lease>> {
        let Some(queue) = self.queue else {
            return Refused::err(Reason::Unsupported, lease);
        };
        submit_any(lease, |driver, lease| {
            queue.admit_record(driver, self.socket, self.write, (content_type, lease))
        })
    }
}
