use alloc::boxed::Box;
use alloc::rc::Rc;
use alloc::vec;
use alloc::vec::Vec;
use core::alloc::Layout;
use core::assert_matches;
use core::cell::{Cell, RefCell};
#[cfg(unix)]
use core::future::pending;
use core::future::{Future as _, poll_fn};
use core::net::SocketAddr;
use core::num::{NonZeroU32, NonZeroU64};
use core::pin::Pin;
use core::task::Poll;
use core::time::Duration;
use std::io::{Read as _, Write as _};
#[cfg(unix)]
use std::sync::mpsc;
use std::thread;
#[cfg(unix)]
use std::thread::ThreadId;
use std::thread_local;
use std::time::Instant;

use std::fs;
#[cfg(unix)]
use std::os::fd::OwnedFd;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt as _;
use std::path::PathBuf;
#[cfg(unix)]
use std::process::{Command, Stdio};

#[cfg(unix)]
use super::{Child, PipeReader, PipeWriter, signal};
use super::{Directory, File, IpcListener, IpcStream, TcpListener, TcpStream, UdpSocket, file, rename, report, unlink};
use crate::buffer::{Backing, Buffer as _, Lease, Pool, WriteLoan};
use crate::capacity::Budget;
use crate::channel::oneshot;
use crate::driver::tests::{FILL, until_window_closes};
use crate::driver::{
    Backend, Close, Config, Datagram, OpenOptions, Reason, SendCount, SendLimits, Shot, Stale, SyncMode, TcpOptions,
    UdpOptions, WriteFailed, WriteMode,
};
#[cfg(unix)]
use crate::driver::{ChildOptions, End, Escalation, Signal};
#[cfg(unix)]
use crate::runtime::GroupError;
use crate::runtime::{ReceiveBuffers, Runtime, WorkerId};
use crate::task;
use crate::task::tests::wake_after;
use crate::task::yield_now;

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn buffer() -> Backing {
    Backing::from(Vec::with_capacity(64))
}

/// A listener, the stream that it accepted, and the stream that connected to it.
async fn pair() -> (TcpListener, TcpStream, TcpStream) {
    let mut listener = TcpListener::bind(loopback(), TcpOptions::default())
        .unwrap()
        .await
        .unwrap()
        .unwrap();
    let connect = TcpStream::connect(listener.local_addr(), TcpOptions::default()).unwrap();
    let (server, _peer) = listener.accept().unwrap().await.unwrap().unwrap();
    let client = connect.await.unwrap().unwrap();
    (listener, server, client)
}

/// A local stream gives the addresses that an independent peer sees from its end: a stream that a
/// wildcard listener accepted, the same stream after a worker adopts it, and a connected stream.
fn a_local_stream_gives_the_addresses_that_its_peer_sees(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let wildcard = "0.0.0.0:0".parse().unwrap();
            let mut listener = TcpListener::bind(wildcard, TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let peer = std::net::TcpStream::connect(("127.0.0.1", listener.local_addr().port())).unwrap();
            let (accepted, _) = listener.accept().unwrap().await.unwrap().unwrap();
            let expected = (peer.peer_addr().unwrap(), peer.local_addr().unwrap());
            assert_eq!(
                (accepted.local_addr().unwrap(), accepted.peer_addr().unwrap()),
                expected
            );
            let adopted = TcpStream::adopt(accepted.into_fd().unwrap()).unwrap();
            assert_eq!((adopted.local_addr().unwrap(), adopted.peer_addr().unwrap()), expected);

            let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let connect = TcpStream::connect(server.local_addr().unwrap(), TcpOptions::default()).unwrap();
            let connected = connect.await.unwrap().unwrap();
            let (other, _) = server.accept().unwrap();
            assert_eq!(
                (connected.local_addr().unwrap(), connected.peer_addr().unwrap()),
                (other.peer_addr().unwrap(), other.local_addr().unwrap())
            );
            drop((listener, adopted, connected));
        })
        .unwrap();
}

/// A connection that an acceptor gives to another worker keeps its place in the limit of the runtime: the
/// next client waits in the backlog until that connection closed.
fn a_connection_that_goes_to_another_worker_keeps_its_place_in_the_limit(backend: Backend) {
    let runtime = Runtime::builder()
        .local_workers(1)
        .connections(NonZeroU32::MIN)
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    runtime
        .block_on(async {
            let mut listener = TcpListener::bind(loopback(), TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let mut first = std::net::TcpStream::connect(listener.local_addr()).unwrap();
            let (accepted, _) = listener.accept().unwrap().await.unwrap().unwrap();
            let connection = accepted.detach().unwrap();
            let served = handle
                .spawn_on(WorkerId::new(0), move || async move {
                    let mut stream = TcpStream::attach(connection).unwrap();
                    let request = stream.recv_selected().unwrap().await.unwrap().unwrap();
                    stream.send_all(Lease::from(request)).unwrap().await.unwrap().0.unwrap();
                })
                .unwrap();
            let _second = std::net::TcpStream::connect(listener.local_addr()).unwrap();
            let mut accept = listener.accept().unwrap();
            wake_after(Duration::from_millis(50)).await;
            let early = poll_fn(|cx| Poll::Ready(Pin::new(&mut accept).poll(cx))).await;
            assert!(
                early.is_pending(),
                "the next client came while the first one has the only place"
            );
            first.write_all(b"ping").unwrap();
            assert!(matches!(served.await, Ok(())));
            accept.await.unwrap().unwrap();
            let mut reply = Vec::new();
            first.read_to_end(&mut reply).unwrap();
            assert_eq!(reply, b"ping");
        })
        .unwrap();
}

/// The drop of a local stream with `Close::Reset` resets the connection, as its close does: the
/// peer reads a reset, not the end of the stream.
fn the_drop_of_a_local_stream_with_the_reset_mode_resets_the_connection(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    let mut peer = runtime
        .block_on(async {
            let mut listener = TcpListener::bind(loopback(), TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let peer = std::net::TcpStream::connect(listener.local_addr()).unwrap();
            // Before the reset: macOS refuses a socket option of a socket that the peer reset.
            peer.set_read_timeout(Some(core::time::Duration::from_secs(10)))
                .unwrap();
            let (stream, _) = listener.accept().unwrap().await.unwrap().unwrap();
            let options = TcpOptions {
                close: Some(Close::Reset),
                ..TcpOptions::default()
            };
            stream.set_options(options).unwrap();
            drop((stream, listener));
            peer
        })
        .unwrap();
    // The close of the drop runs at the next turn of the driver, at the latest at its teardown.
    drop(runtime);
    let next = peer.read(&mut [0; 1]);
    assert_eq!(next.unwrap_err().kind(), std::io::ErrorKind::ConnectionReset);
}

/// Through the local API on io_uring: the peer reads nothing, the stream admits distinct
/// regions while its queue has room, and the kernel takes only a prefix. Then the task makes no
/// call on the stream while the peer reads again: the peer reads each admitted byte once and in
/// order, and the accepted prefix is the admitted length.
fn a_local_send_queue_sends_the_rest_of_a_short_send_with_no_call(backend: Backend) {
    const SIZE: usize = 4 << 20;
    let numbered = |start: usize, len: usize| -> Vec<u8> {
        (start..start + len)
            .map(|position| u8::try_from(position % 251).unwrap())
            .collect()
    };
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let listener = std::net::TcpListener::bind(loopback()).unwrap();
            let small = TcpOptions {
                send_buffer: Some(64 << 10),
                ..TcpOptions::default()
            };
            let connect = TcpStream::connect(listener.local_addr().unwrap(), small).unwrap();
            let mut stream = connect.await.unwrap().unwrap();
            let (mut peer, _) = listener.accept().unwrap();
            peer.set_read_timeout(Some(core::time::Duration::from_secs(10)))
                .unwrap();
            let limits = SendLimits {
                bytes: core::num::NonZeroUsize::new(32 << 20).unwrap(),
                ..SendLimits::default()
            };
            stream.set_send_limits(limits).unwrap();
            let mut end = 0;
            for region in 0..4 {
                end = stream.admit(Lease::from(numbered(region * SIZE, SIZE))).unwrap();
            }
            for _ in 0..40 {
                yield_now().await;
                thread::sleep(core::time::Duration::from_millis(5));
            }
            let paused = stream.accepted().unwrap().bytes;
            // The loopback buffers of Windows take each of the 16 MiB, so only the other backends
            // show a short send here, as in the case of the driver suite.
            #[cfg(unix)]
            assert!(paused > 0 && paused < end, "the kernel took {paused} of {end} bytes");
            #[cfg(target_os = "windows")]
            assert!(paused > 0, "the kernel took no byte");

            let total = 4 * SIZE;
            let done = std::sync::Arc::new(core::sync::atomic::AtomicBool::new(false));
            let reader = {
                let done = std::sync::Arc::clone(&done);
                thread::spawn(move || {
                    let mut bytes = vec![0; total];
                    let read = peer.read_exact(&mut bytes);
                    done.store(true, core::sync::atomic::Ordering::Release);
                    read.map(|()| bytes)
                })
            };
            let start = std::time::Instant::now();
            // The peer can read the last byte before a turn takes the completion of its send.
            while !done.load(core::sync::atomic::Ordering::Acquire) || stream.accepted().unwrap().bytes < end {
                assert!(
                    start.elapsed() < core::time::Duration::from_secs(20),
                    "the peer read no end"
                );
                yield_now().await;
            }
            assert!(
                reader.join().unwrap().unwrap() == numbered(0, total),
                "the peer read other bytes"
            );
            assert_eq!(stream.accepted().unwrap().bytes, end);
        })
        .unwrap();
}

/// A send of the send queue keeps its lease until the kernel took its last byte, also as the
/// send of the record on io_uring. The lease is the one slot of a pool, and the peer reads nothing,
/// so the kernel takes only a prefix: while the send runs, the pool has no free slot. After the
/// peer reads each byte, the slot is free again, and the peer read the bytes of the lease in order.
/// On Windows, a send goes whole, so the socket gets no send buffer: the send then waits in the
/// kernel, which reads the lease in place.
fn a_queued_send_keeps_its_slot_until_the_kernel_took_its_last_byte(backend: Backend) {
    const SIZE: usize = 16 << 20;
    let numbered = (0..SIZE)
        .map(|position| u8::try_from(position % 251).unwrap())
        .collect::<Vec<_>>();
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let budget = Budget::new(NonZeroU64::new(2 * SIZE as u64).unwrap());
            let slot = core::alloc::Layout::from_size_align(SIZE, 64).unwrap();
            let mut pool = Pool::new(&budget, NonZeroU32::MIN, slot).unwrap();
            let mut loan = WriteLoan::new(pool.acquire().unwrap());
            loan.fill_from(&numbered);
            let lease = Lease::from(loan.into_inner());

            let listener = std::net::TcpListener::bind(loopback()).unwrap();
            let small = TcpOptions {
                send_buffer: Some(cfg_select! {
                    unix => 64 << 10,
                    _ => 0,
                }),
                ..TcpOptions::default()
            };
            let connect = TcpStream::connect(listener.local_addr().unwrap(), small).unwrap();
            let mut stream = connect.await.unwrap().unwrap();
            let (mut peer, _) = listener.accept().unwrap();
            peer.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            let limits = SendLimits {
                bytes: core::num::NonZeroUsize::new(2 * SIZE).unwrap(),
                ..SendLimits::default()
            };
            stream.set_send_limits(limits).unwrap();
            let end = stream.admit(lease).unwrap();
            for _ in 0..40 {
                yield_now().await;
                thread::sleep(Duration::from_millis(5));
            }
            let paused = stream.accepted().unwrap().bytes;
            #[cfg(unix)]
            assert!(paused > 0 && paused < end, "the kernel took {paused} of {end} bytes");
            #[cfg(target_os = "windows")]
            assert!(paused < end, "the kernel took each of {end} bytes");
            assert!(
                pool.acquire().is_err(),
                "the slot came back while the kernel can read it"
            );

            let reader = thread::spawn(move || {
                let mut bytes = vec![0; SIZE];
                peer.read_exact(&mut bytes).map(|()| bytes)
            });
            let start = Instant::now();
            let back = loop {
                if let Ok(back) = pool.acquire() {
                    break back;
                }
                assert!(start.elapsed() < Duration::from_secs(20), "the slot never came back");
                yield_now().await;
            };
            assert_eq!(stream.accepted().unwrap().bytes, end);
            assert!(reader.join().unwrap().unwrap() == numbered, "the peer read other bytes");
            drop(back);
        })
        .unwrap();
}

/// The local TCP types run each operation on the driver of their owner, with no driver argument:
/// a send and a receive on a stream, both at one time on its halves, a half-close, and each close.
fn bytes_cross_local_tcp_streams_and_their_halves(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let (listener, mut server, mut client) = pair().await;
            let (sent, _lease) = client.send(Lease::from(b"ping".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 4);
            let (received, ping) = server.recv(buffer()).unwrap().await.unwrap();
            assert_eq!((received.unwrap(), ping.bytes()), (4, &b"ping"[..]));

            let (mut read, mut write) = client.split();
            let receive = read.recv(buffer()).unwrap();
            let send = write.send(Lease::from(b"data".to_vec())).unwrap();
            let (sent, _lease) = server.send(Lease::from(b"pong".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 4);
            let (received, pong) = receive.await.unwrap();
            assert_eq!((received.unwrap(), pong.bytes()), (4, &b"pong"[..]));
            assert_eq!(send.await.unwrap().0.unwrap(), 4);
            let (received, data) = server.recv(buffer()).unwrap().await.unwrap();
            assert_eq!((received.unwrap(), data.bytes()), (4, &b"data"[..]));

            client.shutdown_write().unwrap().await.unwrap().unwrap();
            let (end, _buffer) = server.recv(buffer()).unwrap().await.unwrap();
            assert_eq!(end.unwrap(), 0, "the half-close ends the stream of the peer");
            server.close().unwrap().await.unwrap();
            client.close().unwrap().await.unwrap();
            listener.close().unwrap().await.unwrap();
        })
        .unwrap();
}

/// A worker whose tasks are always ready still takes the events of its sockets: a receive ends while another task
/// yields again and again.
fn a_receive_ends_while_another_task_is_always_ready(backend: Backend) {
    const LIMIT: Duration = Duration::from_secs(10);
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let (_listener, mut server, mut client) = pair().await;
            let start = Instant::now();
            let busy = task::spawn_local(async move {
                while start.elapsed() < LIMIT {
                    yield_now().await;
                }
            });
            let receive = server.recv(buffer()).unwrap();
            drop(client.send(Lease::from(b"ping".to_vec())).unwrap().await.unwrap());
            assert_eq!(receive.await.unwrap().1.bytes(), b"ping");
            assert!(
                start.elapsed() < LIMIT,
                "the receive waited for the end of the other task"
            );
            busy.unwrap().cancel();
        })
        .unwrap();
}

/// A local stream receives into the provided buffers of the driver of its owner, with one
/// submission for each receive and with the multishot receive of its stream, and the bytes come
/// in order. A runtime with no provided buffers refuses the receive with `Reason::Buffers`.
fn a_local_stream_receives_into_the_provided_buffers_of_its_owner(backend: Backend) {
    for shot in [Shot::Single, Shot::Multi] {
        let runtime = Runtime::builder()
            .driver(Config::new().backend(backend).receives(shot))
            .build()
            .unwrap();
        runtime
            .block_on(async {
                let (_listener, mut server, mut client) = pair().await;
                let (mut read, _write) = server.split();
                for bytes in [&b"first"[..], b"second"] {
                    let (sent, _lease) = client.send(Lease::from(bytes.to_vec())).unwrap().await.unwrap();
                    assert_eq!(sent.unwrap(), bytes.len());
                    let received = read.recv_selected().unwrap().await.unwrap().unwrap();
                    assert_eq!(received.bytes(), bytes);
                }
            })
            .unwrap();
    }
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .receive_buffers(None)
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let (_listener, mut server, _client) = pair().await;
            assert_eq!(server.recv_selected().unwrap_err().reason(), Reason::Buffers);
        })
        .unwrap();
}

/// A stream with more bytes than its task takes at one time holds the one buffer of its worker at each turn, and takes
/// it again as soon as it drops. A receive of another stream that waits for the buffer gets it first: with no order, it
/// would wait until the busy stream is empty.
fn a_receive_that_waits_for_a_buffer_comes_before_a_busy_stream(backend: Backend) {
    for shot in [Shot::Single, Shot::Multi] {
        let budget = Budget::new(NonZeroU64::new(1 << 30).unwrap());
        let runtime = Runtime::builder()
            .driver(Config::new().backend(backend).receives(shot))
            .receive_buffers(ReceiveBuffers::new(NonZeroU32::MIN, Layout::new::<[u8; 64]>()))
            .budget(budget.clone())
            .build()
            .unwrap();
        runtime
            .block_on(async {
                let (_listener, mut busy, mut source) = pair().await;
                let (_other, mut stream, mut client) = pair().await;
                for (from, bytes) in [(&mut source, vec![7; 64 * 64]), (&mut client, b"waits".to_vec())] {
                    let (sent, _lease) = from.send_all(Lease::from(bytes)).unwrap().await.unwrap();
                    sent.unwrap();
                }
                // After its first byte, the other bytes of the stream are in the socket too.
                let (first, _byte) = stream
                    .recv(Backing::from(Vec::with_capacity(1)))
                    .unwrap()
                    .await
                    .unwrap();
                assert_eq!(first.unwrap(), 1);
                let mut held = busy.recv_selected().unwrap().await.unwrap().unwrap();
                let received = Rc::new(Cell::new(0));
                let waiter = {
                    let received = Rc::clone(&received);
                    task::spawn_local(async move {
                        let buffer = stream.recv_selected().unwrap().await.unwrap().unwrap();
                        received.set(buffer.bytes().len());
                    })
                    .unwrap()
                };
                // The budget pays for no other buffer.
                let _rest = budget.reserve(budget.available()).unwrap();
                for _ in 0..8 {
                    yield_now().await;
                    drop(held);
                    held = busy.recv_selected().unwrap().await.unwrap().unwrap();
                }
                assert_eq!(received.get(), 4, "the busy stream took each free buffer with {shot:?}");
                waiter.await.unwrap();
            })
            .unwrap();
    }
}

/// A receive that the root submits and polls, and that a task then awaits, wakes that task at its
/// completion: the wake goes to the latest waker, not to the task that submitted. A wake of the
/// root only would leave the task pending, and the join would never end. A selected receive with
/// the multishot receive of its stream keeps its waiter in the record of the stream, with the
/// same rule.
fn a_receive_that_another_task_awaits_wakes_that_task(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let (_listener, server, mut client) = pair().await;
            // The task needs a `'static` future, so the stream outlives `block_on`, whose end
            // closes it.
            let server = Box::leak(Box::new(server));
            let mut receive = server.recv(buffer()).unwrap();
            let polled = poll_fn(|cx| Poll::Ready(Pin::new(&mut receive).poll(cx).is_pending())).await;
            assert!(polled, "no byte came before the send");
            let waiter = task::spawn_local(receive).unwrap();
            yield_now().await;
            let (sent, _lease) = client.send(Lease::from(b"x".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 1);
            let Ok(Ok((received, bytes))) = waiter.await else {
                panic!("the task that awaits the receive completes");
            };
            assert_eq!((received.unwrap(), bytes.bytes()), (1, &b"x"[..]));

            let (_listener, server, mut client) = pair().await;
            let server = Box::leak(Box::new(server));
            let mut receive = server.recv_selected().unwrap();
            let polled = poll_fn(|cx| Poll::Ready(Pin::new(&mut receive).poll(cx).is_pending())).await;
            assert!(polled, "no byte came before the send");
            let waiter = task::spawn_local(receive).unwrap();
            yield_now().await;
            let (sent, _lease) = client.send(Lease::from(b"y".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 1);
            let Ok(Ok(Ok(bytes))) = waiter.await else {
                panic!("the task that awaits the selected receive completes");
            };
            assert_eq!(bytes.bytes(), b"y");
        })
        .unwrap();
}

/// Counts its wakes.
#[derive(Default)]
struct Wakes(core::sync::atomic::AtomicUsize);

impl alloc::task::Wake for Wakes {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.fetch_add(1, core::sync::atomic::Ordering::SeqCst);
    }
}

/// A selected receive of a local stream that drops while it waits loses no byte, also when a
/// completion woke it before the drop, and a cancel ends the wait of a receive that has no bytes
/// with `ECANCELED`. The next receives get the later bytes in order.
fn a_dropped_or_cancelled_selected_receive_of_a_local_stream_loses_no_byte(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let (_listener, mut server, mut client) = pair().await;
            let (mut read, _write) = server.split();
            let mut receive = read.recv_selected().unwrap();
            let polled = poll_fn(|cx| Poll::Ready(Pin::new(&mut receive).poll(cx).is_pending())).await;
            assert!(polled, "no byte came before the send");
            drop(receive);
            let mut receive = read.recv_selected().unwrap();
            let polled = poll_fn(|cx| Poll::Ready(Pin::new(&mut receive).poll(cx).is_pending())).await;
            assert!(polled, "no byte came before the send");
            receive.cancel();
            let cancelled = receive.await.unwrap().unwrap_err();
            assert_eq!(cancelled.raw_os_error(), Some(crate::driver::ECANCELED));
            // A completion wakes the receive, and it drops before its next poll, as the receive
            // of a race that a timer wins.
            let wakes = std::sync::Arc::new(Wakes::default());
            let waker = core::task::Waker::from(std::sync::Arc::clone(&wakes));
            let mut receive = read.recv_selected().unwrap();
            let polled = Pin::new(&mut receive).poll(&mut core::task::Context::from_waker(&waker));
            assert!(polled.is_pending(), "no byte came before the send");
            let (sent, _lease) = client.send(Lease::from(b"kept".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 4);
            while wakes.0.load(core::sync::atomic::Ordering::SeqCst) == 0 {
                yield_now().await;
            }
            drop(receive);
            for bytes in [&b"first"[..], b"second"] {
                let (sent, _lease) = client.send(Lease::from(bytes.to_vec())).unwrap().await.unwrap();
                assert_eq!(sent.unwrap(), bytes.len());
            }
            // The next receives get the bytes that woke the dropped receive, and then the rest in order.
            let mut received = Vec::new();
            while received.len() < b"keptfirstsecond".len() {
                let buffer = read.recv_selected().unwrap().await.unwrap().unwrap();
                received.extend_from_slice(buffer.bytes());
            }
            assert_eq!(received, b"keptfirstsecond");
        })
        .unwrap();
}

/// A task waits in the poll form of a selected receive of a stream that it shares, and it
/// borrows the stream only in each poll. While it waits, the root admits a region to the send queue
/// of the same stream, and the peer reads it. The bytes of the peer then wake the task, which takes
/// them in its second poll: the stream kept the receive and its waiter, and the admission did not
/// wake it. Then a receive future of the stream takes the place of a polled receive that waits,
/// and each later byte comes one time, in order, to the future and then to the poll form.
fn a_task_sends_on_a_stream_while_another_task_waits_in_its_polled_receive(backend: Backend) {
    for shot in [Shot::Single, Shot::Multi] {
        let runtime = Runtime::builder()
            .driver(Config::new().backend(backend).receives(shot))
            .build()
            .unwrap();
        runtime
            .block_on(async {
                let listener = std::net::TcpListener::bind(loopback()).unwrap();
                let connect = TcpStream::connect(listener.local_addr().unwrap(), TcpOptions::default()).unwrap();
                let mut stream = connect.await.unwrap().unwrap();
                let (mut peer, _) = listener.accept().unwrap();
                peer.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                stream.set_send_limits(SendLimits::default()).unwrap();
                let stream = Rc::new(RefCell::new(stream));
                let polls = Rc::new(Cell::new(0));
                let waiter = {
                    let (stream, polls) = (Rc::clone(&stream), Rc::clone(&polls));
                    let receive = poll_fn(move |cx| {
                        polls.update(|polls| polls + 1);
                        stream.borrow_mut().poll_recv_selected(cx)
                    });
                    task::spawn_local(receive).unwrap()
                };
                while polls.get() == 0 {
                    yield_now().await;
                }

                // The task waits, and it holds no borrow of the stream.
                let end = stream.borrow_mut().admit(Lease::from(b"response".to_vec())).unwrap();
                poll_fn(|cx| Pin::new(&mut stream.borrow_mut().settled(end)).poll(cx))
                    .await
                    .unwrap();
                let mut response = [0; 8];
                peer.read_exact(&mut response).unwrap();
                assert_eq!(&response, b"response");

                peer.write_all(b"request").unwrap();
                let mut waiter = waiter;
                let start = Instant::now();
                let outcome = loop {
                    if let Poll::Ready(outcome) = poll_fn(|cx| Poll::Ready(Pin::new(&mut waiter).poll(cx))).await {
                        break outcome;
                    }
                    assert!(
                        start.elapsed() < Duration::from_secs(10),
                        "the bytes of the peer did not wake the receive"
                    );
                    yield_now().await;
                };
                let received = outcome.unwrap();
                assert_eq!(received.unwrap().unwrap().bytes(), b"request");
                assert_eq!(polls.get(), 2, "one poll waits, and one takes the bytes");

                let mut stream = Rc::into_inner(stream).unwrap().into_inner();
                let polled = poll_fn(|cx| Poll::Ready(stream.poll_recv_selected(cx))).await;
                assert!(polled.is_pending(), "no byte came before the send");
                peer.write_all(b"second").unwrap();
                let (received, bytes) = stream.recv(buffer()).unwrap().await.unwrap();
                assert_eq!(&bytes.bytes()[..received.unwrap()], b"second");
                peer.write_all(b"third").unwrap();
                let third = poll_fn(|cx| stream.poll_recv_selected(cx)).await;
                assert_eq!(third.unwrap().unwrap().bytes(), b"third");
            })
            .unwrap();
    }
}

/// A task that owns a UDP socket across its polls, as a QUIC driver does, keeps a receive and a
/// batch send in flight on it and borrows it only in each poll. The socket keeps the receive while
/// the send runs, each datagram of the batch reaches a receive, and the batch comes back for the
/// next send. A poll form that ends its receive at `Pending`, and keeps the buffer, has none for its next poll and
/// refuses.
fn a_local_udp_socket_keeps_its_polled_receive_and_send_between_polls(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let mut socket = UdpSocket::bind(loopback(), UdpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let own = socket.local_addr();
            let mut spare = Some(buffer());
            let polled = poll_fn(|cx| Poll::Ready(socket.poll_recv_from(cx, &mut spare))).await;
            assert!(polled.is_pending(), "no datagram came before the send");
            let mut batch = crate::driver::Datagrams::with_capacity(2);
            for bytes in [b"one", b"two"] {
                batch.push(Datagram::new(Lease::from(bytes.to_vec()), own));
            }
            let sent = poll_fn(|cx| socket.poll_send_batch(cx, &mut batch)).await.unwrap();
            assert_eq!((sent.unwrap(), batch.len()), (2, 2));
            for expected in [&b"one"[..], b"two"] {
                let (received, bytes) = poll_fn(|cx| socket.poll_recv_from(cx, &mut spare)).await.unwrap();
                assert_eq!((received.unwrap().source, bytes.bytes()), (own, expected));
                spare = Some(buffer());
            }
            socket.close().unwrap().await.unwrap();
        })
        .unwrap();
}

/// Close waits for both notices before the caller polls either release. Each release outlives
/// the socket and gives the lease of its own send.
#[cfg(linux_kernel)]
fn local_zero_copy_udp_reports_survive_close_of_the_socket_and_its_halves(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let mut socket = UdpSocket::bind(loopback(), UdpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let peer = socket.local_addr();
            let (send, first) = socket
                .send_to_zero_copy(Datagram::new(Lease::from(b"one".to_vec()), peer))
                .unwrap();
            assert_eq!(send.await.unwrap().unwrap(), 1);
            let (mut read, mut write) = socket.split();
            let (send, second) = write
                .send_to_zero_copy(Datagram::new(Lease::from(b"two".to_vec()), peer))
                .unwrap();
            assert_eq!(send.await.unwrap().unwrap(), 1);
            for expected in [b"one", b"two"] {
                let (received, data) = read.recv_from(buffer()).unwrap().await.unwrap();
                assert_eq!(received.unwrap().source, peer);
                assert_eq!(data.bytes(), expected);
            }
            socket.close().unwrap().await.unwrap();
            for (release, sent) in [(second, b"two"), (first, b"one")] {
                let (usage, lease) = release.await.unwrap();
                assert_eq!((usage, lease.bytes()), (crate::driver::SendUsage::Copied, &sent[..]));
            }
        })
        .unwrap();
}

/// A local stream and its write half send in order with a zero-copy request. Each release outlives
/// the stream and gives the payload of its own send.
#[cfg(linux_kernel)]
fn local_zero_copy_stream_sends_keep_their_order_and_each_release_gives_its_payload(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let (_listener, mut server, mut client) = pair().await;
            let (send, first) = client.send_zero_copy(Lease::from(b"one".to_vec())).unwrap();
            assert_eq!(send.await.unwrap().unwrap(), 3);
            let (_read, mut write) = client.split();
            let mut regions = crate::driver::Regions::with_capacity(2);
            regions.push(Lease::from(b"tw".to_vec()));
            regions.push(Lease::from(b"o".to_vec()));
            let (send, second) = write.send_vectored_zero_copy(regions).unwrap();
            assert_eq!(send.await.unwrap().unwrap(), 3);
            let mut received = Vec::new();
            while received.len() < 6 {
                let (count, data) = server.recv(buffer()).unwrap().await.unwrap();
                assert!(count.unwrap() > 0, "the stream ended after {} bytes", received.len());
                received.extend_from_slice(data.bytes());
            }
            assert_eq!(received, b"onetwo");
            client.close().unwrap().await.unwrap();
            let (usage, regions) = second.await.unwrap();
            assert_eq!((usage, regions.total()), (crate::driver::SendUsage::Copied, 3));
            let (usage, lease) = first.await.unwrap();
            assert_eq!((usage, lease.bytes()), (crate::driver::SendUsage::Copied, &b"one"[..]));
        })
        .unwrap();
}

/// The local UDP socket sends and receives whole datagrams with their source, also both at one
/// time on its halves, and closes.
fn datagrams_cross_local_udp_sockets_and_their_halves(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let mut first = UdpSocket::bind(loopback(), UdpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let mut second = UdpSocket::bind(loopback(), UdpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let one = Datagram::new(Lease::from(b"one".to_vec()), second.local_addr());
            assert_eq!(first.send_to(one).unwrap().await.unwrap().0.unwrap(), 1);
            let (received, bytes) = second.recv_from(buffer()).unwrap().await.unwrap();
            let received = received.unwrap();
            assert_eq!(
                (received.len, received.source, bytes.bytes()),
                (3, first.local_addr(), &b"one"[..])
            );

            let second_address = second.local_addr();
            let (mut read, mut write) = second.split();
            let receive = read.recv_from(buffer()).unwrap();
            let two = Datagram::new(Lease::from(b"two".to_vec()), first.local_addr());
            assert_eq!(write.send_to(two).unwrap().await.unwrap().0.unwrap(), 1);
            let three = Datagram::new(Lease::from(b"three".to_vec()), second_address);
            assert_eq!(first.send_to(three).unwrap().await.unwrap().0.unwrap(), 1);
            let (received, bytes) = receive.await.unwrap();
            assert_eq!((received.unwrap().len, bytes.bytes()), (5, &b"three"[..]));
            let (received, bytes) = first.recv_selected_from().unwrap().await.unwrap().unwrap();
            assert_eq!((received.source, bytes.bytes()), (second_address, &b"two"[..]));
            let batch = read.recv_batch(crate::driver::Arrivals::with_capacity(1)).unwrap();
            let last = Datagram::new(Lease::from(b"last".to_vec()), second_address);
            first.send_to(last).unwrap().await.unwrap().0.unwrap();
            let (count, arrivals) = batch.await.unwrap();
            assert_eq!(count.unwrap(), 1);
            let (payload, facts) = &arrivals.datagrams()[0];
            assert_eq!((payload.bytes(), facts.source), (&b"last"[..], first.local_addr()));

            first.close().unwrap().await.unwrap();
            second.close().unwrap().await.unwrap();
        })
        .unwrap();
}

/// Reads from `peer` on a new thread until the end of the stream or `until` bytes, and gives the
/// count of the bytes and the last 16.
fn drain(mut peer: std::net::TcpStream, until: usize) -> thread::JoinHandle<(usize, Vec<u8>)> {
    thread::spawn(move || {
        let (mut chunk, mut total, mut last) = (vec![0; 1 << 16], 0, Vec::new());
        while total < until {
            let read = peer.read(&mut chunk).unwrap();
            if read == 0 {
                break;
            }
            total += read;
            last.extend_from_slice(&chunk[..read]);
            last.drain(..last.len().saturating_sub(16));
        }
        (total, last)
    })
}

/// A cancel of a local send that waits in the kernel gives its exact count, and the stream sends
/// on. A send that drops while it waits runs on, and the next send follows it: the peer reads the
/// bytes of each send, in order. Off Windows the cancel ends the send at once with `ECANCELED` and
/// no byte of it. On IOCP it calls nothing in the kernel, which would abort the connection, so the
/// send ends at its packet when the peer reads, with each byte.
fn a_cancelled_or_dropped_local_send_keeps_the_order_of_the_stream(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let mut listener = TcpListener::bind(loopback(), TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let peer = std::net::TcpStream::connect(listener.local_addr()).unwrap();
            let (mut stream, _peer) = listener.accept().unwrap().await.unwrap().unwrap();
            // On Windows a send goes whole or fails, so only a send buffer of no bytes keeps it in
            // the kernel while the peer does not read.
            if cfg!(target_os = "windows") {
                let options = TcpOptions {
                    send_buffer: Some(0),
                    ..TcpOptions::default()
                };
                stream.set_options(options).unwrap();
            }
            let (_read, mut write) = stream.split();
            let mut sent = 0;
            let send = loop {
                assert!(sent < 16 * FILL, "a send waits in the kernel");
                let mut send = write.send(Lease::from(vec![7; FILL])).unwrap();
                until_window_closes(&peer).await;
                match poll_fn(|cx| Poll::Ready(Pin::new(&mut send).poll(cx))).await {
                    Poll::Ready(output) => sent += output.unwrap().0.unwrap(),
                    Poll::Pending => break send,
                }
            };
            send.cancel();
            // The bytes that the peer read already.
            let read = if cfg!(target_os = "windows") {
                let reader = drain(peer.try_clone().unwrap(), sent + FILL);
                let (cancelled, _lease) = send.await.unwrap();
                assert_eq!(cancelled.unwrap(), FILL);
                sent += FILL;
                assert_eq!(reader.join().unwrap().0, sent);
                sent
            } else {
                let (cancelled, _lease) = send.await.unwrap();
                assert_eq!(cancelled.unwrap_err().raw_os_error(), Some(crate::driver::ECANCELED));
                0
            };

            // Off Windows the window stays closed. The socket can still take short sends into its last room, and
            // then one waits. On Windows the peer read the cancelled send, so only a send of a whole fill waits,
            // and it goes whole.
            let len = if cfg!(target_os = "windows") { FILL } else { 8 };
            let dropped = loop {
                assert!(sent < 16 * FILL, "a short send waits for room");
                let mut send = write.send(Lease::from(vec![8; len])).unwrap();
                sent += len;
                match poll_fn(|cx| Poll::Ready(Pin::new(&mut send).poll(cx))).await {
                    Poll::Ready(output) => assert_eq!(output.unwrap().0.unwrap(), len),
                    Poll::Pending => break send,
                }
            };
            drop(dropped);
            let next = write.send(Lease::from(b"next".to_vec())).unwrap();
            let rest = sent + 4 - read;
            let reader = drain(peer, rest);
            assert_eq!(next.await.unwrap().0.unwrap(), 4);
            let (total, last) = reader.join().unwrap();
            assert_eq!(
                (total, &last[last.len() - 12..]),
                (rest, &b"\x08\x08\x08\x08\x08\x08\x08\x08next"[..])
            );
        })
        .unwrap();
}

/// A send of each byte of a local stream sends a lease that is larger than the buffers of the
/// socket in as many sends of the kernel as it takes. A send of each byte whose future drops at once
/// runs on, and the next send follows it: the peer reads each byte in order.
fn a_local_send_of_each_byte_sends_each_byte_also_after_its_drop(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let mut listener = TcpListener::bind(loopback(), TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let peer = std::net::TcpStream::connect(listener.local_addr()).unwrap();
            let (mut stream, _peer) = listener.accept().unwrap().await.unwrap().unwrap();
            let (_read, mut write) = stream.split();
            let reader = drain(peer, 2 * FILL + 4);
            let (sent, _lease) = write.send_all(Lease::from(vec![7; FILL])).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), FILL);
            drop(write.send_all(Lease::from(vec![8; FILL])).unwrap());
            let next = write.send(Lease::from(b"next".to_vec())).unwrap();
            assert_eq!(next.await.unwrap().0.unwrap(), 4);
            let (total, last) = reader.join().unwrap();
            assert_eq!((total, &last[last.len() - 5..]), (2 * FILL + 4, &b"\x08next"[..]));
        })
        .unwrap();
}

/// A local send that drops after it sent only part of its bytes fails the write direction: the next
/// send gives the count of the bytes that went, and the peer reads exactly those bytes after the
/// bytes of the sends before it. The count has no byte of a dropped send before a send whose result
/// the task took. On Windows, a send goes in part only when its connection fails, so the socket
/// gets no send buffer and the peer resets the connection while the send waits, as in the case of
/// the driver suite. No peer then reads the bytes.
fn a_dropped_partial_local_send_fails_the_write_direction_with_its_count(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let mut listener = TcpListener::bind(loopback(), TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let peer = std::net::TcpStream::connect(listener.local_addr()).unwrap();
            let (mut stream, _peer) = listener.accept().unwrap().await.unwrap().unwrap();
            drop(stream.send(Lease::from(vec![5; 16])).unwrap());
            let (taken, _lease) = stream.send(Lease::from(vec![6; 16])).unwrap().await.unwrap();
            assert_eq!(taken.unwrap(), 16);
            #[cfg(target_os = "windows")]
            stream
                .set_options(TcpOptions {
                    send_buffer: Some(0),
                    ..TcpOptions::default()
                })
                .unwrap();
            drop(stream.send(Lease::from(vec![7; FILL])).unwrap());
            #[cfg(target_os = "windows")]
            {
                // The send waits in the kernel until the window of the peer fills, and a close of
                // the peer with unread bytes then resets the connection.
                for _ in 0..10 {
                    yield_now().await;
                }
                thread::sleep(Duration::from_millis(100));
                drop(peer);
            }
            let (next, _lease) = stream.send(Lease::from(b"next".to_vec())).unwrap().await.unwrap();
            let failed = next.unwrap_err();
            let Some(SendCount::Sent(sent)) = WriteFailed::of(&failed).map(WriteFailed::sent) else {
                panic!("the next send gives the count of the dropped send: {failed}");
            };
            assert!(0 < sent && sent < FILL, "the dropped send sent all or nothing: {sent}");
            #[cfg(unix)]
            {
                let reader = drain(peer, usize::MAX);
                stream.close().unwrap().await.unwrap();
                assert_eq!(reader.join().unwrap().0, 32 + sent);
            }
        })
        .unwrap();
}

/// A stream that leaves its `block_on` refuses each call and gives the buffer back: with no owner
/// on the thread with `Reason::NoDriver`, and in the next `block_on`, whose driver has its own
/// stream in the same slot, with `Reason::Resource`. An option read with no owner gives an error
/// of the kind `NotFound`, which allocates nothing. Dropping the old stream must leave the new one open.
fn a_stream_after_its_block_on_refuses_and_gives_its_buffer_back(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    let (_listener, mut stream, _client) = runtime.block_on(pair()).unwrap();

    let given = buffer();
    let address = given.as_ptr();
    let refused = stream.recv(given).unwrap_err();
    assert_eq!(refused.reason(), Reason::NoDriver);
    assert_eq!(refused.into_inner().as_ptr(), address);
    assert_eq!(stream.options().unwrap_err().kind(), std::io::ErrorKind::NotFound);

    runtime
        .block_on(async {
            let (_listener, mut server, mut client) = pair().await;
            let given = buffer();
            let address = given.as_ptr();
            let refused = stream.recv(given).unwrap_err();
            assert_eq!(refused.reason(), Reason::Resource);
            assert_eq!(refused.into_inner().as_ptr(), address);
            drop(stream);
            let (sent, _lease) = client.send_all(Lease::from(b"x".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 1);
            let (count, bytes) = server.recv(buffer()).unwrap().await.unwrap();
            assert_eq!((count.unwrap(), bytes.bytes()), (1, &b"x"[..]));
        })
        .unwrap();
}

/// A receive that a `block_on` started ends with `Ended` at a poll outside that owner, and does not
/// wait: no turn of its driver comes there, so a wait would never end. A selected receive with the
/// multishot receive of its stream and a send of a stream, which use its record, do the same. With no
/// ring, the socket took the bytes of the send at the call, so the poll gives their count.
fn a_receive_polled_outside_its_owner_ends_and_does_not_wait(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    let (_listener, _client, mut receive, mut selected, mut send) = runtime
        .block_on(async {
            let (listener, server, client) = pair().await;
            // The receives need streams that outlive `block_on`.
            let server = Box::leak(Box::new(server));
            let (read, write) = Box::leak(Box::new(pair().await.1)).split();
            let (read, write) = (Box::leak(Box::new(read)), Box::leak(Box::new(write)));
            (
                listener,
                client,
                server.recv(buffer()).unwrap(),
                read.recv_selected().unwrap(),
                write.send(Lease::from(b"x".to_vec())).unwrap(),
            )
        })
        .unwrap();
    let mut cx = core::task::Context::from_waker(core::task::Waker::noop());
    assert_matches!(Pin::new(&mut receive).poll(&mut cx), Poll::Ready(Err(_)));
    assert_matches!(Pin::new(&mut selected).poll(&mut cx), Poll::Ready(Err(_)));
    let sent = Pin::new(&mut send).poll(&mut cx);
    if matches!(backend, Backend::Epoll | Backend::Kqueue) {
        assert_matches!(sent, Poll::Ready(Ok((Ok(1), _))));
    } else {
        assert_matches!(sent, Poll::Ready(Err(_)));
    }
}

/// A stream that drops while its owner runs closes, so its peer reads the end of the stream before
/// `block_on` ends.
fn a_dropped_stream_closes_while_its_owner_runs(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    let budget = Budget::new(NonZeroU64::new(1 << 16).unwrap());
    runtime
        .block_on(async {
            let mut listener = TcpListener::bind(loopback(), TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let mut peer = std::net::TcpStream::connect(listener.local_addr()).unwrap();
            let (stream, _peer) = listener.accept().unwrap().await.unwrap().unwrap();
            drop(stream);
            let (sender, mut receiver) = oneshot::channel(&budget).unwrap();
            let reader = thread::spawn(move || {
                peer.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                let read = peer.read(&mut [0; 8]).map_err(|error| error.kind());
                sender.send(read).unwrap();
            });
            assert_eq!(
                receiver.recv().await.unwrap(),
                Ok(0),
                "the peer reads the end of the stream"
            );
            reader.join().unwrap();
        })
        .unwrap();
}

/// The close of a listener refuses while each operation slot of its driver is in use. The listener then
/// closes as at its drop, so a plain listener binds its address at once.
fn a_listener_whose_close_finds_no_free_slot_closes_as_at_its_drop(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend).operations(1))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let listener = TcpListener::bind(loopback(), TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let address = listener.local_addr();
            let mut other = TcpListener::bind(loopback(), TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            // An accept that no connection ends holds the one operation slot.
            let _accept = other.accept().unwrap();
            assert_eq!(listener.close().unwrap_err(), Reason::Operations);
            assert!(
                std::net::TcpListener::bind(address).is_ok(),
                "the refused close closed the listener"
            );
        })
        .unwrap();
}

thread_local! {
    /// A listener that a test keeps on its thread.
    static KEPT: RefCell<Option<TcpListener>> = const { RefCell::new(None) };
}

/// The bytes of a lease whose drop drops the listener in [`KEPT`].
struct DropsKept;

impl AsRef<[u8]> for DropsKept {
    fn as_ref(&self) -> &[u8] {
        b"drop"
    }
}

impl Drop for DropsKept {
    fn drop(&mut self) {
        drop(KEPT.take());
    }
}

/// A listener that drops in a destructor that a turn of its driver runs closes in a later turn, so
/// a plain listener then binds its address. The driver drops the lease of a send whose future
/// dropped at the end of the send, and the drop of the lease drops the listener.
fn a_listener_that_drops_in_a_turn_of_its_driver_closes_in_a_later_turn(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let listener = TcpListener::bind(loopback(), TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let address = listener.local_addr();
            KEPT.set(Some(listener));
            let mut socket = UdpSocket::bind(loopback(), UdpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let datagram = Datagram::new(Lease::from_owner(DropsKept, 4).unwrap(), socket.local_addr());
            drop(socket.send_to(datagram).unwrap());
            let deadline = Instant::now() + Duration::from_secs(10);
            while KEPT.with_borrow(Option::is_some) || std::net::TcpListener::bind(address).is_err() {
                assert!(Instant::now() < deadline, "the listener stays open");
                yield_now().await;
            }
        })
        .unwrap();
}

thread_local! {
    /// A socket that a thread keeps after its `block_on`, until the thread ends.
    static CACHED: RefCell<Option<UdpSocket>> = const { RefCell::new(None) };
}

/// A socket that a thread-local value keeps after its `block_on` drops at the exit of the thread,
/// after the destructor of the owner of the thread, and the process does not abort.
fn a_socket_that_a_thread_local_value_keeps_drops_at_the_exit_of_the_thread(backend: Backend) {
    thread::spawn(move || {
        // The first use registers the destructor of the cache before the destructor of the owner,
        // so the destructor of the owner runs first at the exit of the thread.
        CACHED.with(|_| ());
        let runtime = Runtime::builder()
            .driver(Config::new().backend(backend))
            .build()
            .unwrap();
        let socket = runtime
            .block_on(async {
                UdpSocket::bind(loopback(), UdpOptions::default())
                    .unwrap()
                    .await
                    .unwrap()
                    .unwrap()
            })
            .unwrap();
        CACHED.set(Some(socket));
    })
    .join()
    .unwrap();
}

/// Takes the report of each member of a group of four, in the order of the probes that `probe`
/// sends: one probe, then its report. Each member closes its socket before its report, so the next
/// probe reaches another member. Gives the threads of the four members.
#[cfg(unix)]
fn four_threads(reports: &mpsc::Receiver<ThreadId>, mut probe: impl FnMut()) -> Vec<ThreadId> {
    (0..4)
        .map(|_| {
            probe();
            reports.recv_timeout(Duration::from_secs(10)).unwrap()
        })
        .collect()
}

/// Asserts that `threads` are distinct, and that none of them is this thread.
#[cfg(unix)]
fn assert_distinct(threads: &[ThreadId]) {
    for (index, thread) in threads.iter().enumerate() {
        assert_ne!(
            *thread,
            thread::current().id(),
            "a member runs on the thread of the test"
        );
        assert!(
            !threads[index + 1..].contains(thread),
            "two members run on one thread: {threads:?}"
        );
    }
}

/// A group of four workers binds one listener on each worker at one port, and each listener
/// accepts a connection on its own worker thread. Each member accepts one connection, closes its
/// listener, and then reports its thread, so the kernel gives the next connection to another
/// member.
#[cfg(unix)]
fn a_tcp_group_of_four_workers_accepts_connections_on_each_worker(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .local_workers(4)
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    let (report, reports) = mpsc::channel();
    let serve = move |_worker, mut listener: TcpListener| {
        let report = report.clone();
        async move {
            let (_stream, _peer) = listener.accept().unwrap().await.unwrap().unwrap();
            listener.close().unwrap().await.unwrap();
            report.send(thread::current().id()).unwrap();
        }
    };
    let group = runtime
        .block_on(handle.tcp_group(loopback(), TcpOptions::default(), serve))
        .unwrap()
        .unwrap();
    let threads = four_threads(&reports, || {
        std::net::TcpStream::connect(group.local_addr()).unwrap();
    });
    assert_distinct(&threads);
}

/// A group of four workers binds one UDP socket on each worker at one port, and each socket
/// receives a datagram on its own worker thread. Each member receives one datagram, closes its
/// socket, and then reports its thread, so the kernel gives the next datagram to another member.
#[cfg(unix)]
fn a_udp_group_of_four_workers_receives_datagrams_on_each_worker(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .local_workers(4)
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    let (report, reports) = mpsc::channel();
    let serve = move |_worker, mut socket: UdpSocket| {
        let report = report.clone();
        async move {
            let (received, _buffer) = socket.recv_from(buffer()).unwrap().await.unwrap();
            received.unwrap();
            socket.close().unwrap().await.unwrap();
            report.send(thread::current().id()).unwrap();
        }
    };
    let group = runtime
        .block_on(handle.udp_group(loopback(), UdpOptions::default(), serve))
        .unwrap()
        .unwrap();
    let client = std::net::UdpSocket::bind(loopback()).unwrap();
    let threads = four_threads(&reports, || {
        client.send_to(b"which", group.local_addr()).unwrap();
    });
    assert_distinct(&threads);
}

/// A group start that the budget or the allocator refuses gives a typed refusal: the budget pays
/// for the list of the members before each channel, and each allocation of the start on this
/// thread can fail with no abort.
#[cfg(unix)]
fn a_group_start_that_the_budget_or_the_allocator_refuses_gives_a_typed_refusal(backend: Backend) {
    use crate::table::tests::allocations::each_refusal;

    let budget = Budget::new(NonZeroU64::new(1 << 24).unwrap());
    // Leave room for the group after the two drivers have reserved their tables.
    let runtime = Runtime::builder()
        .driver(Config::new().resources(16).backend(backend))
        .local_workers(2)
        .budget(budget.clone())
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    let serve = |_worker, _listener| pending::<()>();

    // The owner of `block_on` charges its tables first, so the root takes each free unit after it.
    let started = runtime
        .block_on(async {
            let _all = budget.reserve(budget.available()).unwrap();
            handle.tcp_group(loopback(), TcpOptions::default(), serve).await
        })
        .unwrap();
    assert_matches!(started, Err(GroupError::Budget(_)));

    let refusals =
        each_refusal(
            || match runtime.block_on(handle.tcp_group(loopback(), TcpOptions::default(), serve)) {
                Ok(started) => started.map_err(Some),
                // A refusal of the owner of `block_on`, which its own test covers.
                Err(_owner) => Err(None),
            },
        );
    assert!(
        refusals
            .iter()
            .any(|(refused, _held)| matches!(refused, Some(GroupError::Allocation))),
        "the allocator can refuse the lists of the group"
    );
    for (refused, _held) in refusals {
        assert_matches!(
            refused,
            None | Some(
                GroupError::Allocation
                    | GroupError::Channel(crate::channel::Error::Allocation)
                    | GroupError::Spawn(_, task::Reason::Allocation)
            )
        );
    }
}

/// A group that worker 1 refuses, because two tasks hold its two slots, fails with that worker and
/// reason, and only after the listener that worker 0 bound closed. A task on worker 0 blocks its
/// thread from the bind of the member until a release `HOLD` later, so the close of that listener
/// comes after the release. Each driver has one resource slot, so a bind on worker 0 after the
/// error gets that slot at once.
#[cfg(unix)]
fn a_group_that_worker_1_refuses_fails_only_after_the_listener_of_worker_0_closed(backend: Backend) {
    const HOLD: Duration = Duration::from_millis(300);
    let address = std::net::TcpListener::bind(loopback()).unwrap().local_addr().unwrap();
    let runtime = Runtime::builder()
        .local_workers(2)
        .task_slots(2)
        .driver(Config::new().backend(backend).resources(1))
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    let _busy = [0, 1].map(|_| handle.spawn_on(WorkerId::new(1), pending::<()>).unwrap());
    let (release, held) = mpsc::channel::<()>();
    let blocker = handle
        .spawn_on(WorkerId::new(0), move || async move {
            // The member binds in its first poll, which comes after a yield of this task.
            while std::net::TcpStream::connect(address).is_err() {
                yield_now().await;
            }
            held.recv().unwrap();
        })
        .unwrap();
    let start = Instant::now();
    let releaser = thread::spawn(move || {
        thread::sleep(HOLD);
        release.send(()).unwrap();
    });
    let failed = runtime
        .block_on(handle.tcp_group(address, TcpOptions::default(), |_worker, _listener| pending::<()>()))
        .unwrap();
    assert!(
        start.elapsed() >= HOLD,
        "the group failed before worker 0 closed its listener"
    );
    releaser.join().unwrap();
    assert_matches!(failed, Err(GroupError::Spawn(worker, task::Reason::NoSlot)) if worker == WorkerId::new(1));
    assert_matches!(blocker.join_blocking(), Ok(()));
    let rebind = handle
        .spawn_on(WorkerId::new(0), || async {
            TcpListener::bind(loopback(), TcpOptions::default())
                .err()
                .map(|refused| refused.reason())
        })
        .unwrap();
    assert_matches!(
        rebind.join_blocking(),
        Ok(None),
        "the listener of worker 0 holds its slot after the error"
    );
}

/// A directory of a test, which its drop removes.
struct Scratch(PathBuf);

impl Scratch {
    /// A directory beside the test binary, so on the file system of the build and not on a
    /// `tmpfs`.
    fn new(name: &str) -> Self {
        let mut path = std::env::current_exe().unwrap();
        path.pop();
        Self::within(path, name)
    }

    /// A directory in the temporary directory, for a socket file. A socket path has at most 107
    /// bytes, and a socket beside the test binary had a path of 111 bytes on CI.
    #[cfg(unix)]
    fn short(name: &str) -> Self {
        Self::within(std::env::temp_dir(), name)
    }

    fn within(mut path: PathBuf, name: &str) -> Self {
        path.push(alloc::format!("rsasync-local-{name}-{}", std::process::id()));
        drop(fs::remove_dir_all(&path));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        drop(fs::remove_dir_all(&self.0));
    }
}

/// A file and a directory run each operation on the driver of their owner, with no driver
/// argument: a write, a read, the length, a sync, a rename, a directory sync, an unlink, and each
/// close.
fn a_file_and_a_directory_run_their_operations_with_no_driver_argument(backend: Backend) {
    let scratch = Scratch::new("file");
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let path = scratch.join("data");
            let options = OpenOptions::new().read(true).write(true).create(true);
            let file = File::open(&path, options).unwrap().await.unwrap().unwrap();
            let (written, _lease) = file
                .write_at(Lease::from(b"hello".to_vec()), 0, WriteMode::Plain)
                .unwrap()
                .await
                .unwrap();
            assert_eq!(written.unwrap(), 5);
            let (read, data) = file.read_at(buffer(), 0).unwrap().await.unwrap();
            assert_eq!((read.unwrap(), data.bytes()), (5, &b"hello"[..]));
            assert_eq!(file.len().unwrap().await.unwrap().unwrap(), 5);
            file.sync(SyncMode::Data).unwrap().await.unwrap().unwrap();
            file.close().unwrap().await.unwrap();

            let moved = scratch.join("moved");
            rename(&path, &moved).unwrap().await.unwrap().unwrap();
            let directory = Directory::open(&scratch.0).unwrap().await.unwrap().unwrap();
            directory.sync().unwrap().await.unwrap().unwrap();
            directory.close().unwrap().await.unwrap();
            unlink(&moved).unwrap().await.unwrap().unwrap();
            assert!(!moved.exists(), "the unlink left the name");
        })
        .unwrap();
}

/// A write whose future dropped runs to its end, and the close of its file returns only after it:
/// the file then holds each byte of the write.
fn the_close_of_a_file_returns_after_its_dropped_write_ends(backend: Backend) {
    const LEN: usize = 4 << 20;
    let scratch = Scratch::new("dropped");
    let path = scratch.join("data");
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let options = OpenOptions::new().write(true).create(true);
            let file = File::open(&path, options).unwrap().await.unwrap().unwrap();
            drop(file.write_at(Lease::from(vec![7; LEN]), 0, WriteMode::Plain).unwrap());
            file.close().unwrap().await.unwrap();
        })
        .unwrap();
    assert!(
        fs::read(&path).unwrap() == vec![7; LEN],
        "the close came before the end of the write"
    );
}

/// A file pool works on each backend, and only a ring pins it. Its units come back when its last slot drops
/// on another thread while the only task waits for them.
fn a_file_pool_gives_its_units_back_after_its_last_slot_drops_on_another_thread(backend: Backend) {
    let scratch = Scratch::new("pool");
    let path = scratch.join("data");
    fs::write(&path, b"hello").unwrap();
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let mut pool = file::pool(&budget, NonZeroU32::MIN, Layout::new::<[u8; 4096]>()).unwrap();
            assert_eq!(report().unwrap().pinned_bytes() > 0, backend == Backend::IoUring);
            let file = File::open(&path, OpenOptions::new().read(true))
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let (read, data) = file.read_at(pool.acquire().unwrap(), 0).unwrap().await.unwrap();
            assert_eq!((read.unwrap(), data.bytes()), (5, &b"hello"[..]));
            drop(pool);
            let last = thread::spawn(move || {
                thread::sleep(Duration::from_millis(20));
                drop(data);
            });
            drop(budget.acquire(budget.bound()).await.unwrap());
            last.join().unwrap();
        })
        .unwrap();
}

/// An IPC listener and its streams run each operation with no driver argument, and the peer has
/// the user of the socket file, or on Windows the process of the client of the pipe. The close of a
/// stream cancels a receive that waits in the kernel and returns after its terminal event: the
/// receive is forgotten, so only the close can end it.
#[expect(clippy::mem_forget, reason = "the test forgets a future, as a caller can")]
fn an_ipc_stream_carries_bytes_and_its_close_cancels_a_waiting_receive(backend: Backend) {
    #[cfg(unix)]
    let scratch = Scratch::short("ipc");
    let path = cfg_select! {
        unix => scratch.join("socket"),
        _ => PathBuf::from(alloc::format!(r"\\.\pipe\rsasync-local-ipc-{}", std::process::id())),
    };
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let mut listener = IpcListener::bind(&path, Stale::Refuse).unwrap().await.unwrap().unwrap();
            let connect = IpcStream::connect(&path).unwrap();
            let mut server = listener.accept().unwrap().await.unwrap().unwrap();
            let mut client = connect.await.unwrap().unwrap();
            let (sent, _lease) = client.send(Lease::from(b"ping".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 4);
            let (received, ping) = server.recv(buffer()).unwrap().await.unwrap();
            assert_eq!((received.unwrap(), ping.bytes()), (4, &b"ping"[..]));
            let peer = server.peer().unwrap();
            cfg_select! {
                unix => assert_eq!(peer.user(), fs::metadata(&path).unwrap().uid()),
                _ => assert_eq!(peer.process(), Some(std::process::id())),
            }

            core::mem::forget(server.recv(buffer()).unwrap());
            server.close().unwrap().await.unwrap();
            client.close().unwrap().await.unwrap();
            listener.close().unwrap().await.unwrap();
        })
        .unwrap();
}

/// Pipe ends that a task adopts run their operations with no driver argument, and the close of the
/// write end is the end of the stream for the read end. A send of each byte of more than the pipe
/// holds goes on while the task only receives.
#[cfg(unix)]
fn a_pipe_carries_bytes_and_the_close_of_its_writer_ends_its_reader(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let (read, write) = std::io::pipe().unwrap();
            let mut reader = PipeReader::adopt(OwnedFd::from(read)).unwrap();
            let mut writer = PipeWriter::adopt(OwnedFd::from(write)).unwrap();
            const LEN: usize = 1 << 20;
            let send = writer.send_all(Lease::from(vec![7; LEN])).unwrap();
            let mut received = 0;
            while received < LEN {
                let chunk = Backing::from(Vec::with_capacity(1 << 16));
                received += reader.recv(chunk).unwrap().await.unwrap().0.unwrap();
            }
            assert_eq!(send.await.unwrap().0.unwrap(), LEN);
            let (sent, _lease) = writer.send(Lease::from(b"pipe".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 4);
            writer.close().unwrap().await.unwrap();
            let (received, bytes) = reader.recv(buffer()).unwrap().await.unwrap();
            assert_eq!((received.unwrap(), bytes.bytes()), (4, &b"pipe"[..]));
            assert_eq!(reader.recv(buffer()).unwrap().await.unwrap().0.unwrap(), 0);
            reader.close().unwrap().await.unwrap();
        })
        .unwrap();
}

/// On a worker, a child spawns on the blocking service of the runtime with no driver argument, its
/// piped output arrives, its exit wakes the task that waits for its status, and the status survives a
/// second wait. A child with the kill policy dies at its close, and the driver reaps it, so its process
/// entry goes.
#[cfg(unix)]
fn a_child_on_a_worker_gives_its_output_and_a_child_with_the_kill_policy_dies_at_its_close(backend: Backend) {
    use crate::driver::tests::{ChildState, child_state};

    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .local_workers(1)
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    let task = handle
        .spawn_on(WorkerId::new(0), || async {
            let mut command = Command::new("sh");
            command.args(["-c", "printf out; cat; exit 17"]);
            command.stdin(Stdio::piped()).stdout(Stdio::piped());
            let mut child = Child::spawn(command, ChildOptions::new())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let (stdin, mut stdout) = (child.stdin.take(), child.stdout.take().unwrap().unwrap());
            let mut output = Vec::new();
            while output.len() < 3 {
                let (received, bytes) = stdout.recv(buffer()).unwrap().await.unwrap();
                assert_ne!(received.unwrap(), 0, "the output ended after {output:?}");
                output.extend_from_slice(bytes.bytes());
            }
            assert_eq!(output, b"out");
            // The child ends only after its input ends, so the wait starts before the exit.
            let mut wait = child.wait();
            assert!(poll_fn(|cx| Poll::Ready(Pin::new(&mut wait).poll(cx).is_pending())).await);
            drop(stdin);
            assert_eq!(wait.await.unwrap().unwrap().code(), Some(17));
            assert_eq!(child.wait().await.unwrap().unwrap().code(), Some(17));
            assert_matches!(child.kill(), Err(crate::driver::SignalChildError::Reaped));

            let mut command = Command::new("sleep");
            command.arg("600");
            let child = Child::spawn(command, ChildOptions::new().end(End::Kill))
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let pid = child.id();
            assert_eq!(child_state(pid), ChildState::Running);
            child.close().unwrap();
            let start = Instant::now();
            while child_state(pid) != ChildState::Reaped {
                assert!(
                    start.elapsed() < Duration::from_secs(10),
                    "the driver did not kill and reap the child"
                );
                yield_now().await;
            }
        })
        .unwrap();
    assert_matches!(task.join_blocking(), Ok(()));
}

// `raise` of the C library.
#[cfg(unix)]
#[expect(unsafe_code, reason = "the C library gives this function")]
unsafe extern "C" {
    fn raise(signal: core::ffi::c_int) -> core::ffi::c_int;
}

/// A signal stream of a task registers on the driver of its owner, and a raised signal reaches
/// it. `SIGWINCH` ends no process by default.
#[cfg(unix)]
#[expect(unsafe_code, reason = "raise names no memory")]
fn a_signal_stream_of_a_task_reports_a_raised_signal(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let mut stream = signal(Signal::WINDOW_CHANGE, Escalation::Never).unwrap();
            // SAFETY: `raise` names no memory.
            assert_eq!(unsafe { raise(28) }, 0);
            stream.recv().await.unwrap();
        })
        .unwrap();
}

/// A runtime with no blocking service refuses a spawn with `Reason::Blocking` and gives the command
/// back. The service of a runtime runs a job of the caller.
#[cfg(unix)]
fn a_runtime_with_no_blocking_service_refuses_a_spawn_and_its_service_runs_a_job(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .blocking(None)
        .build()
        .unwrap();
    assert!(runtime.handle().unwrap().blocking().is_none());
    runtime
        .block_on(async {
            let refused = Child::spawn(Command::new("true"), ChildOptions::new()).unwrap_err();
            assert_eq!(refused.reason(), Reason::Blocking);
            assert_eq!(refused.into_inner().get_program(), "true");
        })
        .unwrap();

    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    let handle = runtime.handle().unwrap();
    let mut waiter = handle.blocking().unwrap().submit(|| 6 * 7).unwrap();
    assert_eq!(waiter.wait_blocking().unwrap(), 42);
}

/// Each case runs on each backend of a local worker: `io_uring::<case>` and `epoll::<case>` on
/// Linux, `kqueue::<case>` on macOS, and `iocp::<case>` and `io_ring::<case>` on Windows. The cases
/// after `unix:` run only on Linux and macOS: Windows has no reuse-port group, and those cases of
/// pipes, children, and signals use the shell and Unix signals. The Windows cases of pipes,
/// children, and console events are in `driver::process::windows_tests`.
macro_rules! backends {
    ($($case:ident),* $(,)? ; unix: $($unix:ident),* $(,)? ; linux: $($linux:ident),* $(,)?) => {
        #[cfg(linux_kernel)]
        mod io_uring {
            $(
                #[test]
                fn $case() {
                    super::$case(super::Backend::IoUring);
                }
            )*
            $(
                #[test]
                fn $unix() {
                    super::$unix(super::Backend::IoUring);
                }
            )*
            $(
                #[test]
                fn $linux() {
                    super::$linux(super::Backend::IoUring);
                }
            )*
        }
        #[cfg(linux_kernel)]
        mod epoll {
            $(
                #[test]
                fn $case() {
                    super::$case(super::Backend::Epoll);
                }
            )*
            $(
                #[test]
                fn $unix() {
                    super::$unix(super::Backend::Epoll);
                }
            )*
            $(
                #[test]
                fn $linux() {
                    super::$linux(super::Backend::Epoll);
                }
            )*
        }
        #[cfg(target_os = "macos")]
        mod kqueue {
            $(
                #[test]
                fn $case() {
                    super::$case(super::Backend::Kqueue);
                }
            )*
            $(
                #[test]
                fn $unix() {
                    super::$unix(super::Backend::Kqueue);
                }
            )*
        }
        #[cfg(target_os = "windows")]
        mod iocp {
            $(
                #[test]
                fn $case() {
                    super::$case(super::Backend::Iocp);
                }
            )*
        }
        #[cfg(target_os = "windows")]
        mod io_ring {
            $(
                #[test]
                fn $case() {
                    super::$case(super::Backend::IoRing);
                }
            )*
        }
    };
}

backends! {
    a_local_stream_gives_the_addresses_that_its_peer_sees,
    a_connection_that_goes_to_another_worker_keeps_its_place_in_the_limit,
    the_drop_of_a_local_stream_with_the_reset_mode_resets_the_connection,
    a_local_send_queue_sends_the_rest_of_a_short_send_with_no_call,
    a_queued_send_keeps_its_slot_until_the_kernel_took_its_last_byte,
    bytes_cross_local_tcp_streams_and_their_halves,
    a_receive_ends_while_another_task_is_always_ready,
    a_local_stream_receives_into_the_provided_buffers_of_its_owner,
    a_receive_that_waits_for_a_buffer_comes_before_a_busy_stream,
    a_receive_that_another_task_awaits_wakes_that_task,
    a_dropped_or_cancelled_selected_receive_of_a_local_stream_loses_no_byte,
    a_task_sends_on_a_stream_while_another_task_waits_in_its_polled_receive,
    datagrams_cross_local_udp_sockets_and_their_halves,
    a_local_udp_socket_keeps_its_polled_receive_and_send_between_polls,
    a_local_send_of_each_byte_sends_each_byte_also_after_its_drop,
    a_dropped_partial_local_send_fails_the_write_direction_with_its_count,
    a_stream_after_its_block_on_refuses_and_gives_its_buffer_back,
    a_receive_polled_outside_its_owner_ends_and_does_not_wait,
    a_dropped_stream_closes_while_its_owner_runs,
    a_listener_whose_close_finds_no_free_slot_closes_as_at_its_drop,
    a_listener_that_drops_in_a_turn_of_its_driver_closes_in_a_later_turn,
    a_socket_that_a_thread_local_value_keeps_drops_at_the_exit_of_the_thread,
    a_file_and_a_directory_run_their_operations_with_no_driver_argument,
    a_file_pool_gives_its_units_back_after_its_last_slot_drops_on_another_thread,
    the_close_of_a_file_returns_after_its_dropped_write_ends,
    an_ipc_stream_carries_bytes_and_its_close_cancels_a_waiting_receive,
    a_cancelled_or_dropped_local_send_keeps_the_order_of_the_stream,
    ;
    unix:
    a_tcp_group_of_four_workers_accepts_connections_on_each_worker,
    a_udp_group_of_four_workers_receives_datagrams_on_each_worker,
    a_group_start_that_the_budget_or_the_allocator_refuses_gives_a_typed_refusal,
    a_group_that_worker_1_refuses_fails_only_after_the_listener_of_worker_0_closed,
    a_pipe_carries_bytes_and_the_close_of_its_writer_ends_its_reader,
    a_child_on_a_worker_gives_its_output_and_a_child_with_the_kill_policy_dies_at_its_close,
    a_signal_stream_of_a_task_reports_a_raised_signal,
    a_runtime_with_no_blocking_service_refuses_a_spawn_and_its_service_runs_a_job,
    ;
    linux:
    local_zero_copy_udp_reports_survive_close_of_the_socket_and_its_halves,
    local_zero_copy_stream_sends_keep_their_order_and_each_release_gives_its_payload,
}
