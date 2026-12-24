//! Adapters that give a TCP stream or a file of this runtime the read and write traits of other
//! crates: the traits of `futures-io` with the feature `futures-io`, and the traits of `tokio::io`
//! with the feature `tokio-io`. A crate that needs only those traits runs over an adapter with no
//! change.
//!
//! An adapter gives I/O traits only. It gives no reactor, no timer, and no spawn, and it starts no
//! runtime of Tokio. So a crate that calls `tokio::spawn`, `tokio::time`, or `tokio::net` does not
//! run on it. A UDP socket has no adapter, because a stream of bytes hides the limits of its
//! datagrams.
//!
//! ```
//! // The same text as `docs/content/io-traits.md`. Edit both.
//! use rsasync::adapter::TcpAdapter;
//! use rsasync::driver::TcpOptions;
//! use rsasync::movable::{TcpListener, TcpStream};
//! use rsasync::runtime::Runtime;
//! use rsasync::task::{Outcome, spawn_movable};
//! use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, copy, split};
//!
//! let runtime = Runtime::builder().movable_workers(1).build()?;
//! runtime.block_on(async {
//!     let mut listener = TcpListener::bind("127.0.0.1:0".parse()?, TcpOptions::default())?.await??;
//!     let connect = TcpStream::connect(listener.local_addr(), TcpOptions::default())?;
//!     let (server, _peer) = listener.accept()?.await??;
//!     let echo = spawn_movable(async move {
//!         let (mut read, mut write) = split(TcpAdapter::new(server));
//!         copy(&mut read, &mut write).await?;
//!         write.shutdown().await
//!     })?;
//!
//!     let mut client = TcpAdapter::new(connect.await??);
//!     client.write_all(b"ping").await?;
//!     client.shutdown().await?;
//!     let mut echoed = Vec::new();
//!     client.read_to_end(&mut echoed).await?;
//!     assert_eq!(echoed, b"ping");
//!     assert!(matches!(echo.join().await, Outcome::Completed(Ok(()))));
//!     Ok::<(), Box<dyn std::error::Error>>(())
//! })??;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! # Copies
//!
//! The traits lend the memory of the caller for one call, and the kernel can use the memory of an
//! operation for a longer time. So no operation gets the memory of the caller. It gets a buffer
//! that the runtime or the adapter owns, and the adapter copies the bytes:
//!
//! | Call | Copies of each byte |
//! | --- | --- |
//! | TCP read | One. A read that takes only a part of a received buffer copies the rest one more time |
//! | TCP write | None on Linux and macOS while the socket takes bytes at once. Else one |
//! | File read and file write | One |
//!
//! [`TcpAdapter::copied`] and [`FileAdapter::copied`] count the copied bytes. A buffer of an
//! adapter holds at most 64 KiB for each operation, or the rest of one received buffer. The budget
//! of the runtime charges it until its operation ends, also when the adapter drops first.
//!
//! # Errors
//!
//! A trait gives each error as an [`io::Error`]. A refusal of the driver is its inner error, with
//! the type [`Refused<()>`](Refused). A budget that refuses a buffer gives the kind `OutOfMemory`.

use core::alloc::Layout;
use core::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use core::pin::Pin;
use core::task::{Context, Poll, ready};
use std::io::{self, IoSlice};

use sealed::{File, Stream};

use crate::buffer::{Backing, Buffer as _, Lease, Pool, WriteLoan};
use crate::driver::{Reason, Refused, SendLimits, WriteMode};

/// The most bytes that an adapter stages for one operation.
const STAGE: usize = 64 * 1024;

/// The send queue of the staged writes of a TCP adapter: one at a time.
const LIMITS: SendLimits = SendLimits {
    regions: NonZeroU16::MIN,
    bytes: NonZeroUsize::new(STAGE).expect("a stage holds bytes"),
};

/// The bytes that an adapter copied between the memory of its caller and the buffers of its
/// operations.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Copied {
    /// The bytes that the reads copied.
    pub read: u64,
    /// The bytes that the writes copied.
    pub written: u64,
}

/// A connected TCP stream with the read and write traits: a
/// [`local::TcpStream`](crate::local::TcpStream) or a
/// [`movable::TcpStream`](crate::movable::TcpStream).
///
/// A read receives into a selected buffer of the worker
/// ([`Builder::receive_buffers`](crate::runtime::Builder::receive_buffers)), so a read that waits
/// holds no buffer. A read of a part of that buffer moves the rest into memory of the adapter, so an
/// adapter keeps no buffer of the worker between two reads.
///
/// On Linux and macOS, a write gives its bytes to the socket at once while the socket has room. When
/// it is full, and always on Windows, a write stages at most 64 KiB, and the driver sends them, also
/// when the task makes no call. The next write waits until they went. An error of a staged write
/// comes from the next write or flush.
///
/// A flush waits until the kernel has each written byte. A close flushes, and then it ends the write
/// side of the stream, while the reads go on. Flush or close an adapter before you drop it: the drop
/// closes the stream, and the staged bytes that the kernel does not have are lost.
#[derive(Debug)]
pub struct TcpAdapter<S> {
    stream: S,
    /// The received bytes that no read took.
    rest: Option<Backing>,
    /// The offset after the last staged byte in the send queue of the stream.
    staged: u64,
    copied: Copied,
}

impl<S: Stream> TcpAdapter<S> {
    /// The adapter of `stream`. Its first staged write gives the stream a send queue of 64 KiB, or
    /// uses the queue that the stream has, which must have room for that many bytes.
    pub const fn new(stream: S) -> Self {
        Self {
            stream,
            rest: None,
            staged: 0,
            copied: Copied { read: 0, written: 0 },
        }
    }

    /// The stream, for example to read its addresses or to set its options.
    pub const fn get_ref(&self) -> &S {
        &self.stream
    }

    /// The bytes that the adapter copied.
    pub const fn copied(&self) -> Copied {
        self.copied
    }

    /// The stream, and the received bytes that no read took. The send queue of the stream keeps the
    /// staged bytes, and the driver sends them.
    pub fn into_inner(self) -> (S, Option<Backing>) {
        (self.stream, self.rest)
    }

    /// Gives at most `room` bytes to `put`, or none at the end of the stream.
    fn poll_read_with(&mut self, cx: &mut Context<'_>, room: usize, put: impl FnOnce(&[u8])) -> Poll<io::Result<()>> {
        if room == 0 {
            return Poll::Ready(Ok(()));
        }
        if let Some(rest) = self.rest.take() {
            self.rest = give(rest, room, put, &mut self.copied);
            return Poll::Ready(Ok(()));
        }
        let received = ready!(self.stream.poll_recv(cx))?;
        // An adapter that waits for another event must not hold a receive buffer of the worker: the
        // adapters of many streams could take each one, and no stream of the worker could receive.
        // With no memory for the rest, the adapter keeps the buffer, so no byte is lost.
        self.rest = give(received, room, put, &mut self.copied).map(|rest| {
            let len = rest.initialized();
            let Ok(staged) = stage(&[IoSlice::new(rest.bytes())], len) else {
                return rest;
            };
            self.copied.read += len as u64;
            staged
        });
        Poll::Ready(Ok(()))
    }

    /// Writes bytes of `slices`, in order, and gives their number.
    fn poll_write_slices(&mut self, cx: &mut Context<'_>, slices: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        let len = total(slices);
        if len == 0 {
            return Poll::Ready(Ok(0));
        }
        if let Some(sent) = ready!(crate::coop::poll(cx, |_| Poll::Ready(self.stream.send_now(slices)))) {
            return Poll::Ready(sent);
        }
        if self.staged == 0
            && let Err(refused) = self.stream.set_send_limits(LIMITS)
            && refused.reason() != Reason::Busy
        {
            return Poll::Ready(Err(io::Error::other(refused)));
        }
        let len = len.min(STAGE);
        ready!(self.stream.poll_room(len, cx))?;
        self.staged = self.stream.admit(stage(slices, len)?.into()).map_err(refusal)?;
        self.copied.written += len as u64;
        Poll::Ready(Ok(len))
    }

    /// Waits until the kernel has each staged byte.
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.staged == 0 {
            return Poll::Ready(Ok(()));
        }
        self.stream.poll_settled(self.staged, cx)
    }

    /// Flushes, and starts the end of the write side. It runs on when its future drops, and its end
    /// tells the caller nothing more.
    fn poll_end(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_drain(cx))?;
        Poll::Ready(self.stream.end_writes().map_err(refusal))
    }
}

/// A file with the read and write traits: a [`local::File`](crate::local::File) or a
/// [`movable::File`](crate::movable::File).
///
/// Reads and writes share one file offset, which goes forward with each byte that a read gives or a
/// write takes. A read takes at most 64 KiB from the file in one operation, and the next reads give
/// the bytes that it took ahead. A write drops the bytes that no read gave, and it writes after the
/// last byte that a read gave.
///
/// A write stages at most 64 KiB, starts its operation, and gives the count. The next write waits
/// until that operation ends. A flush waits for it too, and a close is a flush. An error of an
/// operation comes from the next call, and the file offset is then the first byte that did not go to
/// the file. The drop of an adapter does not stop a write that runs, but only a flush gives its
/// error. A flush does not make the bytes durable: call `sync` of the file.
///
/// The adapter keeps the waker of its latest call only, so one task uses it at a time. A file that
/// `Cache::Direct` opened refuses its operations, because the staged buffers do not have the
/// alignment of direct I/O.
#[derive(Debug)]
pub struct FileAdapter<F: File> {
    file: F,
    /// The file offset of the next byte that a read gives or a write takes.
    offset: u64,
    /// The bytes at `offset` that an operation read and no read gave.
    ahead: Option<Backing>,
    running: Option<Running<F>>,
    copied: Copied,
}

/// The operation of a file adapter that runs.
#[derive(Debug)]
enum Running<F: File> {
    Read(F::Read),
    /// A write, and the file offset of its first byte.
    Write(F::Write, u64),
}

impl<F: File> FileAdapter<F> {
    /// The adapter of `file`, whose first read or write is at `offset`.
    pub const fn new(file: F, offset: u64) -> Self {
        Self {
            file,
            offset,
            ahead: None,
            running: None,
            copied: Copied { read: 0, written: 0 },
        }
    }

    /// The file, for example to make its bytes durable after a flush.
    pub const fn get_ref(&self) -> &F {
        &self.file
    }

    /// The bytes that the adapter copied.
    pub const fn copied(&self) -> Copied {
        self.copied
    }

    /// The file, and the file offset of the next byte that a read gives or a write takes.
    pub fn into_inner(self) -> (F, u64) {
        (self.file, self.offset)
    }

    /// Gives at most `room` bytes to `put`, or none at the end of the file.
    fn poll_read_with(&mut self, cx: &mut Context<'_>, room: usize, put: impl FnOnce(&[u8])) -> Poll<io::Result<()>> {
        if room == 0 {
            return Poll::Ready(Ok(()));
        }
        let ahead = match self.ahead.take() {
            Some(ahead) => ahead,
            None => ready!(self.poll_fill(cx))?,
        };
        let before = self.copied.read;
        self.ahead = give(ahead, room, put, &mut self.copied);
        self.offset += self.copied.read - before;
        Poll::Ready(Ok(()))
    }

    /// Reads the bytes at the file offset into a buffer of the adapter.
    fn poll_fill(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Backing>> {
        loop {
            match &mut self.running {
                None => {
                    let read = self.file.read(space(STAGE)?, self.offset).map_err(refusal)?;
                    self.running = Some(Running::Read(read));
                }
                Some(Running::Read(read)) => {
                    let ended = ready!(Pin::new(read).poll(cx));
                    self.running = None;
                    let (count, buffer) = ended.map_err(io::Error::other)?;
                    return Poll::Ready(count.map(|_| buffer));
                }
                Some(Running::Write(..)) => ready!(self.poll_drain(cx))?,
            }
        }
    }

    /// Writes bytes of `slices`, in order, and gives their number.
    fn poll_write_slices(&mut self, cx: &mut Context<'_>, slices: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        let len = total(slices).min(STAGE);
        if len == 0 {
            return Poll::Ready(Ok(0));
        }
        ready!(self.poll_drain(cx))?;
        // The caller did not get these bytes, so the write goes to their place.
        (self.ahead, self.running) = (None, None);
        self.start(stage(slices, len)?.into(), self.offset)?;
        self.offset = self.offset.saturating_add(len as u64);
        self.copied.written += len as u64;
        Poll::Ready(Ok(len))
    }

    /// Starts the write of the bytes of `lease` at `offset`.
    fn start(&mut self, lease: Lease, offset: u64) -> io::Result<()> {
        let write = self.file.write(lease, offset).map_err(refusal)?;
        self.running = Some(Running::Write(write, offset));
        Ok(())
    }

    /// Waits until the file has each written byte.
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while let Some(Running::Write(write, offset)) = &mut self.running {
            let ended = ready!(Pin::new(write).poll(cx));
            let end = core::mem::replace(&mut self.offset, *offset);
            self.running = None;
            // From here, an error leaves the file offset at the first byte that did not go.
            let (count, mut lease) = ended.map_err(io::Error::other)?;
            let count = count?;
            if count == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.offset += count as u64;
            if lease.narrow(count..).is_some() && lease.initialized() > 0 {
                self.start(lease, self.offset)?;
            }
            self.offset = end;
        }
        Poll::Ready(Ok(()))
    }

    /// Flushes. The file closes when it drops.
    fn poll_end(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_drain(cx)
    }
}

/// The number of bytes of `slices`.
fn total(slices: &[IoSlice<'_>]) -> usize {
    slices.iter().fold(0, |sum, slice| sum.saturating_add(slice.len()))
}

/// Gives at most `room` bytes of `bytes` to `put`, and gives the rest back.
fn give(bytes: Backing, room: usize, put: impl FnOnce(&[u8]), copied: &mut Copied) -> Option<Backing> {
    let count = bytes.initialized().min(room);
    put(&bytes.bytes()[..count]);
    copied.read += count as u64;
    (count < bytes.initialized()).then(|| bytes.discard_prefix(count).expect("the count is in the bytes"))
}

/// An empty buffer of `len` bytes. The budget of the runtime charges it until its last holder drops.
fn space(len: usize) -> io::Result<Backing> {
    let slot = Layout::array::<u8>(len).map_err(io::Error::other)?;
    crate::task::with_driver_budget(|_driver, budget| Pool::new(budget, NonZeroU32::MIN, slot))
        .ok_or_else(|| refusal(Refused::new(Reason::NoDriver, ())))?
        .map_err(|refused| io::Error::new(io::ErrorKind::OutOfMemory, refused))?
        .acquire()
        .map_err(io::Error::other)
}

/// Copies the first `len` bytes of `slices` into a buffer of the adapter.
fn stage(slices: &[IoSlice<'_>], len: usize) -> io::Result<Backing> {
    let mut loan = WriteLoan::new(space(len)?);
    for slice in slices {
        loan.fill_from(slice);
    }
    Ok(loan.into_inner())
}

/// The I/O error of a refusal of the driver.
fn refusal<T>(refused: Refused<T>) -> io::Error {
    io::Error::other(Refused::new(refused.reason(), ()))
}

/// The calls of the native types that the adapters make.
mod sealed {
    use core::fmt::Debug;
    use core::task::{Context, Poll};
    use std::io::{self, IoSlice};

    use crate::buffer::{Backing, Lease};
    use crate::driver::{Ended, Refused, SendLimits};

    pub trait Stream: Unpin {
        fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Backing>>;
        /// Sends from the memory of the caller with no wait, or gives `None` when it cannot.
        fn send_now(&mut self, slices: &[IoSlice<'_>]) -> Option<io::Result<usize>>;
        fn set_send_limits(&mut self, limits: SendLimits) -> Result<(), Refused<()>>;
        fn poll_room(&mut self, len: usize, cx: &mut Context<'_>) -> Poll<io::Result<()>>;
        fn admit(&mut self, lease: Lease) -> Result<u64, Refused<Lease>>;
        fn poll_settled(&mut self, end: u64, cx: &mut Context<'_>) -> Poll<io::Result<()>>;
        fn end_writes(&mut self) -> Result<(), Refused<()>>;
    }

    pub trait File: Unpin {
        type Read: Future<Output = Result<(io::Result<usize>, Backing), Ended>> + Unpin + Debug;
        type Write: Future<Output = Result<(io::Result<usize>, Lease), Ended>> + Unpin + Debug;

        fn read(&self, buffer: Backing, offset: u64) -> Result<Self::Read, Refused<Backing>>;
        fn write(&self, lease: Lease, offset: u64) -> Result<Self::Write, Refused<Lease>>;
    }
}

/// Implements the calls for the types of a mode. `Self::` names the method of the type, not the
/// method of the trait.
macro_rules! native {
    ($mode:ident) => {
        impl Stream for crate::$mode::TcpStream {
            fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Backing>> {
                self.poll_recv_selected(cx)
                    .map(|received| received.map_err(refusal).flatten())
            }

            fn send_now(&mut self, slices: &[IoSlice<'_>]) -> Option<io::Result<usize>> {
                cfg_select! {
                    unix => Self::send_now(self, slices),
                    // The kernel keeps the memory of a send until its completion.
                    _ => {
                        let _unused = slices;
                        None
                    }
                }
            }

            fn set_send_limits(&mut self, limits: SendLimits) -> Result<(), Refused<()>> {
                Self::set_send_limits(self, limits)
            }

            fn poll_room(&mut self, len: usize, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Pin::new(&mut self.room(len)).poll(cx)
            }

            fn admit(&mut self, lease: Lease) -> Result<u64, Refused<Lease>> {
                Self::admit(self, lease)
            }

            fn poll_settled(&mut self, end: u64, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Pin::new(&mut self.settled(end)).poll(cx)
            }

            fn end_writes(&mut self) -> Result<(), Refused<()>> {
                self.shutdown_write().map(drop)
            }
        }

        impl File for crate::$mode::File {
            type Read = crate::$mode::Operation<'static, (io::Result<usize>, Backing)>;
            type Write = crate::$mode::Operation<'static, (io::Result<usize>, Lease)>;

            fn read(&self, buffer: Backing, offset: u64) -> Result<Self::Read, Refused<Backing>> {
                self.start_read(buffer, offset)
            }

            fn write(&self, lease: Lease, offset: u64) -> Result<Self::Write, Refused<Lease>> {
                self.start_write(lease, offset, WriteMode::Plain)
            }
        }
    };
}

native!(local);
#[cfg(movable_io)]
native!(movable);

/// Implements the traits of each crate for an adapter over a type with the calls of `$native`.
macro_rules! traits {
    ($adapter:ident, $native:ident) => {
        #[cfg(feature = "futures-io")]
        impl<T: $native> futures_io::AsyncRead for $adapter<T> {
            fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
                let mut count = 0;
                self.get_mut()
                    .poll_read_with(cx, buf.len(), |bytes| {
                        count = bytes.len();
                        buf[..count].copy_from_slice(bytes);
                    })
                    .map_ok(|()| count)
            }
        }

        #[cfg(feature = "futures-io")]
        impl<T: $native> futures_io::AsyncWrite for $adapter<T> {
            fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
                self.get_mut().poll_write_slices(cx, &[IoSlice::new(buf)])
            }

            fn poll_write_vectored(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                bufs: &[IoSlice<'_>],
            ) -> Poll<io::Result<usize>> {
                self.get_mut().poll_write_slices(cx, bufs)
            }

            fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                self.get_mut().poll_drain(cx)
            }

            fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                self.get_mut().poll_end(cx)
            }
        }

        #[cfg(feature = "tokio-io")]
        impl<T: $native> tokio::io::AsyncRead for $adapter<T> {
            fn poll_read(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                self.get_mut()
                    .poll_read_with(cx, buf.remaining(), |bytes| buf.put_slice(bytes))
            }
        }

        #[cfg(feature = "tokio-io")]
        impl<T: $native> tokio::io::AsyncWrite for $adapter<T> {
            fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
                self.get_mut().poll_write_slices(cx, &[IoSlice::new(buf)])
            }

            fn poll_write_vectored(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                bufs: &[IoSlice<'_>],
            ) -> Poll<io::Result<usize>> {
                self.get_mut().poll_write_slices(cx, bufs)
            }

            fn is_write_vectored(&self) -> bool {
                true
            }

            fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                self.get_mut().poll_drain(cx)
            }

            fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                self.get_mut().poll_end(cx)
            }
        }
    };
}

traits!(TcpAdapter, Stream);
traits!(FileAdapter, File);

// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(all(not(loom), feature = "futures-io", feature = "tokio-io"))]
mod tests;
