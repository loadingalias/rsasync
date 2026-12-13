//! Pipe ends on the driver: the read end and the write end of a pipe or a FIFO, under the stream
//! rules of TCP. On Windows, a pipe end is a handle of a pipe that is open for overlapped I/O, and
//! each read and write is an overlapped call on the port, as for a named pipe of an IPC stream.

#[cfg(unix)]
mod sys;

#[cfg(unix)]
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd};
// The descriptor of a pipe end, as the platform names it.
#[cfg(unix)]
pub(crate) use std::os::fd::OwnedFd as End;
#[cfg(target_os = "windows")]
use std::os::windows::io::AsRawHandle as _;
#[cfg(target_os = "windows")]
pub(crate) use std::os::windows::io::OwnedHandle as End;

use super::tcp::{Closed, ReadHalf, WriteHalf};
use super::{Driver, Operation, Reason, Refused, Resource};

/// The read end of a pipe, which the driver owns. [`Driver::recv`] and [`Driver::recv_selected`]
/// borrow it, as they borrow a [`TcpStream`](super::TcpStream), under the same rules: one
/// operation at a time, and the bytes of a dropped receive go to the next receive. A receive gives
/// 0 at the end of the stream: after the close of each write end.
///
/// A send, the close of the writer, and the receives until the end of the stream, with `run` as in
/// [`Operation`]:
///
#[cfg_attr(unix, doc = "```")]
#[cfg_attr(not(unix), doc = "```ignore")]
/// # fn run<F: std::future::Future>(driver: &mut rsasync::driver::Driver, future: F) -> std::io::Result<F::Output> {
/// #     use std::future::Future as _;
/// #     let mut future = std::pin::pin!(future);
/// #     let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
/// #     loop {
/// #         if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut cx) {
/// #             return Ok(output);
/// #         }
/// #         if !driver.turn()?.more() {
/// #             if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut cx) {
/// #                 return Ok(output);
/// #             }
/// #             driver.wait()?;
/// #         }
/// #     }
/// # }
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::os::fd::OwnedFd;
///
/// use rsasync::buffer::{Backing, Buffer as _, Lease};
/// use rsasync::driver::{Config, Driver};
///
/// let mut driver = Driver::new(Config::new())?;
/// let (read, write) = std::io::pipe()?;
/// let mut reader = driver.adopt_reader(OwnedFd::from(read))?;
/// let mut writer = driver.adopt_writer(OwnedFd::from(write))?;
///
/// let send = driver.send(&mut writer, Lease::from(b"hello".to_vec()))?;
/// let (sent, _lease) = run(&mut driver, send)??;
/// assert_eq!(sent?, 5);
/// let close = driver.close_writer(writer)?;
/// run(&mut driver, close)??;
///
/// let receive = driver.recv(&mut reader, Backing::from(Vec::with_capacity(64)))?;
/// let (received, buffer) = run(&mut driver, receive)??;
/// assert_eq!((received?, buffer.bytes()), (5, &b"hello"[..]));
/// let receive = driver.recv(&mut reader, Backing::from(Vec::with_capacity(64)))?;
/// let (end, _buffer) = run(&mut driver, receive)??;
/// assert_eq!(end?, 0, "the end of the stream");
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct PipeReader {
    pub(super) read: ReadHalf,
}

impl PipeReader {
    /// The resource of the read end, whose close a local type records at its drop.
    #[cfg(feature = "local")]
    pub(crate) const fn resource(&self) -> Resource {
        self.read.resource
    }
}

/// The write end of a pipe, which the driver owns. [`Driver::send`] and [`Driver::send_vectored`]
/// borrow it, as they borrow a [`TcpStream`](super::TcpStream), under the same rules: a dropped
/// send still runs, and a failed or partial dropped send fails the write direction. Its close is
/// the end of the stream for the reader.
///
/// A send to a pipe whose read end closed gives `EPIPE` ([`std::io::ErrorKind::BrokenPipe`])
/// where the process ignores `SIGPIPE`, as a Rust program does by default. Elsewhere the signal
/// ends the process. The driver changes no disposition. On Windows, the send gives
/// `ERROR_NO_DATA`, which is `BrokenPipe` too.
#[derive(Debug)]
pub struct PipeWriter {
    pub(super) write: WriteHalf,
}

impl PipeWriter {
    /// The resource of the write end, whose close a local type records at its drop.
    #[cfg(feature = "local")]
    pub(crate) const fn resource(&self) -> Resource {
        self.write.resource
    }
}

impl AsMut<ReadHalf> for PipeReader {
    fn as_mut(&mut self) -> &mut ReadHalf {
        &mut self.read
    }
}

impl AsMut<WriteHalf> for PipeWriter {
    fn as_mut(&mut self) -> &mut WriteHalf {
        &mut self.write
    }
}

impl Driver {
    /// Takes `end`, the read end of a pipe or a FIFO, for example the standard output of a child.
    /// On io_uring with [`Route::Ring`] for [`Call::PipeData`], the driver clears `O_NONBLOCK` of
    /// its open file description, because a nonblocking read ends at once with no data instead of
    /// waiting. With [`Route::Poll`], on epoll, and on kqueue, the driver sets it, because each read
    /// runs when a poll reports the descriptor readable. On Windows ([`Route::Port`]), the handle
    /// must be open for overlapped I/O, as the parent ends of the piped standard streams of
    /// [`std::process::Command`] are, so that each read waits on the port. Thus no waiting read
    /// holds a thread.
    ///
    /// [`Route::Ring`]: super::Route::Ring
    /// [`Route::Poll`]: super::Route::Poll
    /// [`Route::Port`]: super::Route::Port
    /// [`Call::PipeData`]: super::Call::PipeData
    ///
    /// # Errors
    ///
    /// A refusal, with `end`, that gives [`Reason::NotPipe`], [`Reason::Direction`] for a write
    /// end, [`Reason::Unsupported`] for a descriptor that cannot wait so, for example a handle with
    /// no overlapped I/O from [`std::io::pipe`] on Windows, [`Reason::Resources`], or
    /// [`Reason::Register`] on epoll, kqueue, and the port.
    pub fn adopt_reader(&mut self, end: End) -> Result<PipeReader, Refused<End>> {
        let resource = self.adopt_pipe(end, true)?;
        Ok(PipeReader {
            read: ReadHalf { resource },
        })
    }

    /// Takes `end`, the write end of a pipe or a FIFO, for example the standard input of a child,
    /// as [`Driver::adopt_reader`] takes a read end. A nonblocking write to a full pipe ends at
    /// once instead of waiting, so on io_uring with [`Route::Ring`] the driver clears
    /// `O_NONBLOCK`, and with [`Route::Poll`] each write runs when a poll reports the descriptor
    /// writable. Thus no waiting write holds a thread.
    ///
    /// [`Route::Ring`]: super::Route::Ring
    /// [`Route::Poll`]: super::Route::Poll
    ///
    /// # Errors
    ///
    /// As for [`Driver::adopt_reader`], with [`Reason::Direction`] for a read end.
    pub fn adopt_writer(&mut self, end: End) -> Result<PipeWriter, Refused<End>> {
        let resource = self.adopt_pipe(end, false)?;
        Ok(PipeWriter {
            write: WriteHalf { resource },
        })
    }

    /// Closes `reader`. The close cancels the receive that runs, waits until it ends, releases
    /// the bytes that no receive took, and closes the descriptor. A writer then gets `EPIPE`.
    ///
    /// # Errors
    ///
    /// A refusal, with the reader, when the driver has no room for the operation.
    pub fn close_reader(&mut self, reader: PipeReader) -> Result<Operation<'static, Closed>, Refused<PipeReader>> {
        let resource = reader.read.resource;
        let completion = self.close_resource(resource, reader)?;
        Ok(Operation::new(completion, |_, held| held.closed))
    }

    /// Closes `writer`. The close cancels the send that runs, a dropped send too, waits until it
    /// ends, and closes the descriptor: the reader then reads the end of the stream. The future
    /// gives the progress that dropped sends owe.
    ///
    /// # Errors
    ///
    /// A refusal, with the writer, when the driver has no room for the operation.
    pub fn close_writer(&mut self, writer: PipeWriter) -> Result<Operation<'static, Closed>, Refused<PipeWriter>> {
        let resource = writer.write.resource;
        let completion = self.close_resource(resource, writer)?;
        Ok(Operation::new(completion, |_, held| held.closed))
    }

    /// Takes the pipe end `end`, which must be readable when `read` holds, and writable when it
    /// does not.
    fn adopt_pipe(&mut self, end: End, read: bool) -> Result<Resource, Refused<End>> {
        let refuse = |reason, value| Err(Refused { reason, value });
        let end = match checked(end, read) {
            Ok(end) => end,
            Err((reason, end)) => return refuse(reason, end),
        };
        if !waits(&end) {
            return refuse(Reason::Unsupported, end);
        }
        self.resources
            .adopt_pipe(end)
            .or_else(|(reason, end)| refuse(reason, end))
    }
}

/// Gives `fd` back when it is a pipe or a FIFO that is readable when `read` holds, and writable
/// when it does not. Else it gives [`Reason::NotPipe`] or [`Reason::Direction`], with `fd`.
#[cfg(unix)]
#[expect(unsafe_code, reason = "fcntl names no memory with these commands")]
pub(super) fn checked(fd: End, read: bool) -> Result<End, (Reason, End)> {
    let raw = fd.as_raw_fd();
    if !sys::is_pipe(raw) {
        return Err((Reason::NotPipe, fd));
    }
    // SAFETY: the command names no memory.
    let flags = unsafe { sys::fcntl(raw, sys::F_GETFL) };
    let mode = flags & sys::O_ACCMODE;
    let wanted = if read { sys::O_RDONLY } else { sys::O_WRONLY };
    if flags < 0 || (mode != wanted && mode != sys::O_RDWR) {
        return Err((Reason::Direction, fd));
    }
    Ok(fd)
}

/// Gives `handle` back when it is a pipe that is readable when `read` holds, and writable when it
/// does not. Else it gives [`Reason::NotPipe`] or [`Reason::Direction`], with `handle`.
#[cfg(target_os = "windows")]
#[expect(unsafe_code, reason = "the call takes an open handle and names no memory")]
pub(super) fn checked(handle: End, read: bool) -> Result<End, (Reason, End)> {
    use super::iocp::{query, sys};
    let raw = handle.as_raw_handle();
    // SAFETY: the handle is open.
    if unsafe { sys::GetFileType(raw) } != sys::FILE_TYPE_PIPE {
        return Err((Reason::NotPipe, handle));
    }
    let wanted = if read {
        sys::FILE_READ_DATA
    } else {
        sys::FILE_WRITE_DATA
    };
    match query(raw, sys::FILE_ACCESS_INFORMATION) {
        Ok(access) if access & wanted != 0 => Ok(handle),
        _ => Err((Reason::Direction, handle)),
    }
}

/// Clears `O_NONBLOCK` of the open file description of `fd`, because a nonblocking read or write
/// ends at once instead of waiting. Gives whether a read or a write of the description waits now.
#[cfg(unix)]
pub(super) fn waits(fd: &End) -> bool {
    set_nonblocking(fd.as_fd(), false)
}

/// Whether a read or a write of `handle` waits on the port: the handle is open for overlapped I/O.
/// A handle with no overlapped I/O, such as an end of `CreatePipe`, would block the thread of the
/// driver in each call.
#[cfg(target_os = "windows")]
pub(super) fn waits(handle: &End) -> bool {
    use super::iocp::{query, sys};
    query(handle.as_raw_handle(), sys::FILE_MODE_INFORMATION).is_ok_and(|mode| mode & sys::FILE_SYNCHRONOUS_IO == 0)
}

/// Sets `O_NONBLOCK` of the open file description of `fd` when `nonblocking` holds, and clears it
/// when it does not. Gives whether the flag has that value now.
#[cfg(unix)]
#[expect(unsafe_code, reason = "fcntl names no memory with these commands")]
pub(super) fn set_nonblocking(fd: BorrowedFd<'_>, nonblocking: bool) -> bool {
    let raw = fd.as_raw_fd();
    // SAFETY: the command names no memory.
    let flags = unsafe { sys::fcntl(raw, sys::F_GETFL) };
    let wanted = if nonblocking {
        flags | sys::O_NONBLOCK
    } else {
        flags & !sys::O_NONBLOCK
    };
    // SAFETY: the command names no memory, and its argument is an `int`.
    flags >= 0 && (flags == wanted || unsafe { sys::fcntl(raw, sys::F_SETFL, wanted) } >= 0)
}

// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(all(not(loom), unix))]
pub(super) mod tests;
