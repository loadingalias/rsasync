//! The wait for the readiness of a descriptor that no resource of the driver owns.

use std::io;
use std::os::fd::{AsFd, AsRawFd as _, OwnedFd, RawFd};

use super::{Driver, Kind, Operation, Payload, Refused, Tag, out_of_memory, tcp};
use crate::memory::Arc;
use crate::uring::Sqe;

/// The waits for a descriptor that you read and write yourself: a socket of another crate, an
/// `AF_XDP` socket, a `timerfd`, or a terminal. Use it for a descriptor that has no I/O type here.
///
/// Set the descriptor to nonblocking. Then make the call, and wait only after it gives
/// `WouldBlock`. A wait that ends says that the next call can have a result, or an error.
///
/// ```
/// use std::io::ErrorKind;
/// use std::net::UdpSocket;
///
/// use rsasync::driver::Readiness;
/// use rsasync::runtime::Runtime;
///
/// let socket = UdpSocket::bind("127.0.0.1:0")?;
/// socket.set_nonblocking(true)?;
/// let peer = UdpSocket::bind("127.0.0.1:0")?;
/// peer.send_to(b"hello", socket.local_addr()?)?;
///
/// let received = Runtime::builder().build()?.block_on(async {
///     let mut readiness = Readiness::new(&socket)?;
///     let mut bytes = [0; 16];
///     loop {
///         match socket.recv(&mut bytes) {
///             Err(error) if error.kind() == ErrorKind::WouldBlock => readiness.readable()?.await??,
///             received => return Ok::<_, Box<dyn std::error::Error>>(received?),
///         }
///     }
/// })??;
/// assert_eq!(received, 5);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// It owns a duplicate of the descriptor, and has one wait at a time. To wait for both directions
/// at one time, make one for each. Keep it for as long as you use the descriptor: a new one for each
/// wait costs two more system calls. The waits work in a local and in a movable task.
#[derive(Debug)]
pub struct Readiness(Arc<OwnedFd>);

impl Readiness {
    /// The waits for the open file of `fd`.
    ///
    /// # Errors
    ///
    /// The error of the duplication, for example at the limit of the open files.
    pub fn new(fd: impl AsFd) -> io::Result<Self> {
        let fd = fd.as_fd().try_clone_to_owned()?;
        Arc::try_new(fd).map(Self).map_err(out_of_memory)
    }

    /// [`Driver::readable`] with the driver of the owner of this thread.
    ///
    /// # Errors
    ///
    /// As for the driver, and `Reason::NoDriver` when no driver runs on this thread.
    #[cfg(local_io)]
    pub fn readable(&mut self) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        crate::local::submit_any((), |driver, ()| driver.readable(self))
    }

    /// [`Driver::writable`] with the driver of the owner of this thread.
    ///
    /// # Errors
    ///
    /// As for [`readable`](Self::readable).
    #[cfg(local_io)]
    pub fn writable(&mut self) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        crate::local::submit_any((), |driver, ()| driver.writable(self))
    }
}

impl Driver {
    /// Waits until the descriptor of `readiness` has data, the end of its data, or an error. The
    /// wait ends at once when it has one now. A drop of the future ends the wait.
    ///
    /// The future gives the error of the system for a descriptor that has no readiness, such as a
    /// regular file on epoll.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation.
    pub fn readable<'a>(&mut self, readiness: &'a mut Readiness) -> Result<Operation<'a, io::Result<()>>, Refused<()>> {
        self.ready(readiness, Sqe::poll_readable)
    }

    /// Waits until the descriptor of `readiness` has room for data, or an error, as
    /// [`readable`](Self::readable) waits for data.
    ///
    /// # Errors
    ///
    /// As for [`readable`](Self::readable).
    pub fn writable<'a>(&mut self, readiness: &'a mut Readiness) -> Result<Operation<'a, io::Result<()>>, Refused<()>> {
        self.ready(readiness, Sqe::poll_writable)
    }

    fn ready<'a>(
        &mut self,
        readiness: &'a mut Readiness,
        poll: fn(RawFd) -> Sqe,
    ) -> Result<Operation<'a, io::Result<()>>, Refused<()>> {
        // The cancel of a dropped wait goes before the new one: epoll and kqueue keep one
        // registration for each direction of a descriptor.
        self.take_requests();
        let fd = Arc::clone(&readiness.0);
        let raw = fd.as_raw_fd();
        let id = self.open(Tag::new(None, Kind::Other), 1, (), |(), held| {
            held.payload = Payload::Descriptor { _fd: fd, lease: None };
        })?;
        #[expect(unsafe_code, reason = "the entry names no memory")]
        // SAFETY: the operation keeps the descriptor open until its terminal event.
        unsafe {
            self.push(id, |_| poll(raw));
        }
        Ok(Operation::new(self.completion(id, true), |result, _| {
            Some(tcp::count(result).map(|_| ()))
        }))
    }
}

// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(not(loom))]
pub(super) mod tests;
