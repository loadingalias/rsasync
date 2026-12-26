//! The adapters under crates that need only the I/O traits: the utilities of `futures-util` and of
//! Tokio. Each case runs over the local and the movable types, on each backend of the host.

use alloc::vec::Vec;
use alloc::{format, vec};
use core::alloc::Layout;
use core::future::poll_fn;
use core::num::{NonZeroU32, NonZeroU64};
use core::pin::{Pin, pin};
use core::task::Poll;
use std::io::{ErrorKind, IoSlice};
use std::path::PathBuf;

use futures_util::future::join;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::{Copied, FileAdapter, Running, STAGE, TcpAdapter};
use crate::capacity::Budget;
use crate::driver::{Backend, Config, Delivery, OpenOptions, OperationId, TcpOptions};
use crate::runtime::{Builder, ReceiveBuffers, Runtime};
use crate::task::control;
use crate::task::yield_now;

const BACKENDS: &[Backend] = cfg_select! {
    linux_kernel => &[Backend::IoUring, Backend::Epoll],
    target_os = "macos" => &[Backend::Kqueue],
    _ => &[Backend::Iocp, Backend::IoRing],
};

/// A runtime over `backend`.
fn native(backend: Backend) -> Builder {
    Runtime::builder().driver(Config::new().backend(backend))
}

/// Runs `$case` with the module `$mode` of each mode, in a runtime of `$builder` for each backend.
macro_rules! each {
    ($builder:expr, |$mode:ident, $backend:ident| $case:block) => {
        let builder = $builder;
        for &$backend in BACKENDS {
            {
                use crate::local as $mode;
                builder($backend).build().unwrap().block_on(async $case).unwrap();
            }
            #[cfg(movable_io)]
            {
                use crate::movable as $mode;
                builder($backend).build().unwrap().block_on(async $case).unwrap();
            }
        }
    };
}

/// The adapters of the two ends of a loopback connection of `$mode`, with `$options`.
macro_rules! pair {
    ($mode:ident, $options:expr) => {{
        let options = $options;
        let listener = $mode::TcpListener::bind("127.0.0.1:0".parse().unwrap(), options).unwrap();
        let mut listener = listener.await.unwrap().unwrap();
        let connect = $mode::TcpStream::connect(listener.local_addr(), options).unwrap();
        let (server, _peer) = listener.accept().unwrap().await.unwrap().unwrap();
        let client = connect.await.unwrap().unwrap();
        (TcpAdapter::new(client), TcpAdapter::new(server))
    }};
}

/// The adapter of the file at `$path`, opened with `$options`, at the file offset `$offset`.
macro_rules! open {
    ($mode:ident, $path:expr, $options:expr, $offset:expr) => {{
        let opened = $mode::File::open($path, $options).unwrap();
        FileAdapter::new(opened.await.unwrap().unwrap(), $offset)
    }};
}

/// `len` bytes with a period that no buffer size has, so a lost, doubled, or moved run shows.
fn numbered(len: usize) -> Vec<u8> {
    (0..=250).cycle().take(len).collect()
}

/// The path of a file of a test, which goes when this value drops.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        Self(std::env::temp_dir().join(format!("rsasync-adapter-{name}-{}", std::process::id())))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.0));
    }
}

/// Polls `future` one time.
async fn poll_once<F: Future + ?Sized>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

/// The identity of an operation that runs. Only a movable operation can have none.
fn running(id: impl Into<Option<OperationId>>) -> OperationId {
    id.into().unwrap()
}

/// The bytes of each stream.
const LEN: usize = 4 << 20;

const CREATE: OpenOptions = OpenOptions::new().write(true).create(true).truncate(true);

/// The echo of `futures-util` copies each byte of a client that closes its write side and reads
/// on. The adapter counts one copy for each received byte.
#[test]
fn a_crate_of_the_futures_io_traits_runs_with_no_change() {
    use futures_util::io::{AsyncReadExt, AsyncWriteExt, copy};

    each!(native, |mode, _backend| {
        let (client, server) = pair!(mode, TcpOptions::default());
        let sent = numbered(LEN);
        let echo = async {
            let (mut read, mut write) = AsyncReadExt::split(server);
            assert_eq!(copy(&mut read, &mut write).await.unwrap(), LEN as u64);
            AsyncWriteExt::close(&mut write).await.unwrap();
            read.reunite(write).unwrap().copied()
        };
        let exchange = async {
            let (mut read, mut write) = AsyncReadExt::split(client);
            let send = async {
                AsyncWriteExt::write_all(&mut write, &sent).await.unwrap();
                AsyncWriteExt::close(&mut write).await.unwrap();
            };
            // `read_to_end` of this crate clears all its spare memory at each poll.
            let receive = async {
                let mut received = vec![0; LEN];
                AsyncReadExt::read_exact(&mut read, &mut received).await.unwrap();
                assert_eq!(AsyncReadExt::read(&mut read, &mut [0]).await.unwrap(), 0);
                received
            };
            join(send, receive).await.1
        };
        let (copied, received) = join(echo, exchange).await;
        assert!(received == sent, "the echo changed the bytes");
        assert_eq!(copied.read, LEN as u64);
    });
}

/// The echo of Tokio does the same, with no runtime of Tokio.
#[test]
fn a_crate_of_the_tokio_io_traits_runs_with_no_change() {
    each!(native, |mode, _backend| {
        let (client, server) = pair!(mode, TcpOptions::default());
        let sent = numbered(LEN);
        let echo = async {
            let (mut read, mut write) = tokio::io::split(server);
            assert_eq!(tokio::io::copy(&mut read, &mut write).await.unwrap(), LEN as u64);
            write.shutdown().await.unwrap();
            read.unsplit(write).copied()
        };
        let exchange = async {
            let (mut read, mut write) = tokio::io::split(client);
            let mut received = Vec::new();
            let send = async {
                write.write_all(&sent).await.unwrap();
                write.shutdown().await.unwrap();
            };
            join(send, read.read_to_end(&mut received)).await.1.unwrap();
            received
        };
        let (copied, received) = join(echo, exchange).await;
        assert!(received == sent, "the echo changed the bytes");
        assert_eq!(copied.read, LEN as u64);
    });
}

/// A read of one byte of a message leaves the one receive buffer of its worker to the other streams,
/// so the read of another stream ends, also while the budget has no room for another buffer. The next
/// read of the first stream gives the rest.
#[test]
fn a_partial_read_keeps_no_receive_buffer_of_its_worker() {
    let budget = Budget::new(NonZeroU64::new(1 << 30).unwrap());
    let one = |backend| {
        let slot = Layout::from_size_align(4096, 64).unwrap();
        native(backend)
            .budget(budget.clone())
            .receive_buffers(ReceiveBuffers::new(NonZeroU32::MIN, slot))
    };
    each!(one, |mode, _backend| {
        let (mut peer, mut partial) = pair!(mode, TcpOptions::default());
        let (mut other_peer, mut other) = pair!(mode, TcpOptions::default());
        peer.write_all(&numbered(100)).await.unwrap();
        assert_eq!(partial.read_u8().await.unwrap(), 0);

        other_peer.write_all(b"other").await.unwrap();
        let charge = budget.reserve(budget.available()).unwrap();
        let mut bytes = [0; 5];
        other.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"other");
        drop(charge);

        let mut rest = [0; 99];
        partial.read_exact(&mut rest).await.unwrap();
        assert_eq!(rest[..], numbered(100)[1..]);
        // The rest went to the memory of the adapter, and then to the caller.
        assert_eq!(partial.copied(), Copied { read: 199, written: 0 });
    });
}

/// An exhausted budget loses no received byte, and it refuses each buffer of an adapter with the
/// kind that the documentation gives. The adapter works again when the budget has room.
#[test]
fn an_adapter_works_again_after_its_budget_refused_a_buffer() {
    let budget = Budget::new(NonZeroU64::new(1 << 30).unwrap());
    each!(|backend| native(backend).budget(budget.clone()), |mode, _backend| {
        let (mut peer, mut stream) = pair!(mode, TcpOptions::default());
        peer.write_all(&numbered(100)).await.unwrap();
        let scratch = Scratch::new("budget");
        let mut file = open!(mode, &scratch.0, CREATE, 0);

        let charge = budget.reserve(budget.available()).unwrap();
        assert_eq!(stream.read_u8().await.unwrap(), 0);
        assert_eq!(file.write(b"bytes").await.unwrap_err().kind(), ErrorKind::OutOfMemory);
        drop(charge);

        let mut rest = [0; 99];
        stream.read_exact(&mut rest).await.unwrap();
        assert_eq!(rest[..], numbered(100)[1..]);
        file.write_all(b"bytes").await.unwrap();
        file.flush().await.unwrap();
        assert_eq!(std::fs::read(&scratch.0).unwrap(), b"bytes");
    });
}

/// A writer fills the socket and waits while its peer reads nothing. Then each byte arrives in
/// order, also those of the vectored writes that the socket took in part, and those that went
/// through the staged writes. A flushed byte is with the kernel, so the drop of the adapter loses
/// none.
#[test]
fn a_blocked_writer_keeps_the_order_and_a_flush_keeps_each_byte() {
    each!(native, |mode, _backend| {
        let small = TcpOptions {
            send_buffer: Some(64 * 1024),
            receive_buffer: Some(64 * 1024),
            ..TcpOptions::default()
        };
        let (writer, mut reader) = pair!(mode, small);
        let sent = numbered(LEN);
        let mut write = pin!(async {
            let mut writer = writer;
            for chunk in sent.chunks(300_000) {
                let (first, second) = chunk.split_at(chunk.len() / 3);
                let mut slices = &mut [IoSlice::new(first), IoSlice::new(second)][..];
                while !slices.is_empty() {
                    let count = writer.write_vectored(slices).await.unwrap();
                    IoSlice::advance_slices(&mut slices, count);
                }
            }
            writer.flush().await.unwrap();
            writer.copied()
        });
        assert!(
            poll_once(write.as_mut()).await.is_pending(),
            "the socket took {LEN} bytes"
        );
        let mut received = Vec::new();
        // The drop of the writer ends the reads.
        let (copied, read) = join(write, reader.read_to_end(&mut received)).await;
        read.unwrap();
        assert!(received == sent, "the stream changed the bytes");
        assert!(copied.written > 0, "no write staged its bytes");
    });
}

/// macOS can refuse network memory after a part of a large call went, and it gives no count of that
/// part. So a write runs in calls of 16 KiB, each of which goes whole or not at all, and a write that
/// fills the socket ends after a whole call.
#[cfg(target_os = "macos")]
#[test]
fn a_write_that_fills_the_socket_ends_after_a_whole_call_of_16_kib() {
    each!(native, |mode, _backend| {
        let (mut writer, _reader) = pair!(mode, TcpOptions::default());
        let written = writer.write(&numbered(LEN)).await.unwrap();
        assert_eq!(written % (16 << 10), 0);
    });
}

/// Reads and writes share one file offset. A write goes after the last byte that a read gave, not
/// after the bytes that the adapter read ahead. The copy of a crate then goes on from there.
#[test]
fn a_file_adapter_reads_and_writes_at_one_offset() {
    each!(native, |mode, _backend| {
        let (from, to) = (Scratch::new("from"), Scratch::new("to"));
        let mut expected = numbered(3 * STAGE + 7);
        std::fs::write(&from.0, &expected).unwrap();
        let mut source = open!(mode, &from.0, OpenOptions::new().read(true).write(true), 10);
        let mut bytes = [0; 4];
        source.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, expected[10..14]);
        source.write_all(b"ABCD").await.unwrap();
        expected[14..18].copy_from_slice(b"ABCD");
        source.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, expected[18..22]);

        let mut target = open!(mode, &to.0, CREATE, 0);
        let count = tokio::io::copy(&mut source, &mut target).await.unwrap();
        assert_eq!(count, expected.len() as u64 - 22);
        assert_eq!(
            target.copied(),
            Copied {
                read: 0,
                written: count
            }
        );
        assert_eq!(source.into_inner().1, expected.len() as u64);
        assert!(
            std::fs::read(&from.0).unwrap() == expected,
            "the write changed other bytes"
        );
        assert!(
            std::fs::read(&to.0).unwrap() == expected[22..],
            "the copy changed the bytes"
        );
    });
}

/// A write that the file refuses gives its error at the flush, and the file offset stays at the
/// first byte that did not go.
#[test]
fn a_flush_gives_the_error_of_a_file_write() {
    each!(native, |mode, _backend| {
        let scratch = Scratch::new("refused");
        std::fs::write(&scratch.0, b"kept").unwrap();
        let mut adapter = open!(mode, &scratch.0, OpenOptions::new().read(true), 2);
        adapter.write_all(b"lost").await.unwrap();
        adapter.flush().await.unwrap_err();
        assert_eq!(adapter.into_inner().1, 2);
        assert_eq!(std::fs::read(&scratch.0).unwrap(), b"kept");
    });
}

/// The budget charges the buffer of a read until its completion comes, also when the adapter drops
/// first. So no memory goes back while the kernel can write to it.
#[test]
fn a_dropped_adapter_keeps_the_buffer_of_its_read_until_the_completion() {
    let budget = Budget::new(NonZeroU64::new(1 << 30).unwrap());
    let controlled = |backend| {
        let config = Config::new().backend(backend).delivery(Delivery::Controlled);
        Runtime::builder().driver(config).budget(budget.clone())
    };
    each!(controlled, |mode, _backend| {
        let scratch = Scratch::new("held");
        std::fs::write(&scratch.0, b"bytes").unwrap();
        let mut adapter = open!(mode, &scratch.0, OpenOptions::new().read(true), 0);
        let free = budget.available();
        let mut byte = [0];
        assert!(poll_once(pin!(adapter.read(&mut byte))).await.is_pending());
        let Some(Running::Read(read)) = &adapter.running else {
            panic!("no read runs");
        };
        let id = running(read.id());
        control(|c| c.hold(id)).unwrap();
        while control(|c| Ok(c.posted(id)?.next().is_none())).unwrap() {
            yield_now().await;
        }
        drop(adapter);
        for _ in 0..8 {
            yield_now().await;
            assert!(budget.available() + STAGE as u64 <= free, "the read has no buffer");
        }
        control(|c| c.deliver(id)).unwrap();
        while budget.available() < free {
            yield_now().await;
        }
    });
}
