//! The movable TCP types on a runtime with two movable workers: an operation stays at the worker
//! that started it while its task goes to the other worker.

use alloc::vec::Vec;
use core::assert_matches;
use core::future::{Future, poll_fn};
use core::mem;
use core::net::SocketAddr;
use core::num::{NonZeroU32, NonZeroU64};
use core::pin::Pin;
use core::task::Poll;
use core::time::Duration;
use std::collections::HashSet;
#[cfg(unix)]
use std::io;
use std::io::{Read as _, Write as _};
use std::net;
#[cfg(unix)]
use std::os::fd::{AsRawFd as _, OwnedFd};
#[cfg(target_os = "windows")]
use std::os::windows::io::{AsRawSocket as _, OwnedHandle, OwnedSocket as OwnedFd};
use std::process::{Command, Stdio};
use std::sync::{Mutex, mpsc};
use std::thread::{self, ThreadId};
use std::time::Instant;

use super::{
    Child, Directory, File, IpcListener, IpcStream, PipeReader, PipeWriter, TcpListener, TcpStream, UdpSocket,
};
use crate::buffer::{Backing, Buffer as _, Lease, Pool, WriteLoan};
use crate::driver::tests::{assert_waiting, held, numbered, wait_until};
use crate::driver::{
    Backend, Close, Config, Datagram, Datagrams, ECANCELED, Reason, SendCount, SendLimits, TcpOptions, UdpOptions,
};
use crate::driver::{Cache, Delivery, Length, OpenOptions, SyncMode, WriteMode};
use crate::driver::{ChildOptions, End, Escalation, Regions, Signal, SignalChildError, Stale, Tree};
use crate::runtime::{Runtime, WorkerId};
use crate::sync::Arc;
use crate::task::tests::{next_wake, wake_after};
use crate::task::yield_now;
use crate::task::{self, JoinError, JoinHandle};

/// The prefix of the name of a pipe.
#[cfg(target_os = "windows")]
const PIPE_PREFIX: &str = r"\\.\pipe\";

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn buffer(capacity: usize) -> Backing {
    Backing::from(Vec::with_capacity(capacity))
}

/// A runtime with two movable workers, each on `backend`.
fn runtime(backend: Backend) -> Runtime {
    let driver = Config::new().backend(backend);
    Runtime::builder().movable_workers(2).driver(driver).build().unwrap()
}

/// A listener, which sends its address to `address`, and the stream of its first connection.
async fn accepted(address: mpsc::Sender<SocketAddr>) -> (TcpListener, TcpStream) {
    let mut listener = TcpListener::bind(loopback(), TcpOptions::default())
        .unwrap()
        .await
        .unwrap()
        .unwrap();
    address.send(listener.local_addr()).unwrap();
    let (stream, _peer) = listener.accept().unwrap().await.unwrap().unwrap();
    (listener, stream)
}

/// A client of the standard library that connects to `address`. A read with no data ends after
/// 20 s, so a failed test does not wait for its time limit.
fn connect(address: SocketAddr) -> net::TcpStream {
    let client = net::TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    client
}

/// A client that connects to the address that `addressed` gives.
fn client(addressed: &mpsc::Receiver<SocketAddr>) -> net::TcpStream {
    connect(addressed.recv().unwrap())
}

/// The worker that polled the task before [`leave`] stays blocked until this value drops.
pub(crate) struct Blocked(#[expect(dead_code, reason = "the drop of the sender ends the block")] mpsc::Sender<()>);

/// Blocks the thread of the local task that calls it until the drop of the sender of `blocked`,
/// in a use of the driver of its worker: no other worker harvests that driver meanwhile, so
/// each operation there waits for its home.
fn hold_home(blocked: &mpsc::Receiver<()>) {
    // The drop of the sender ends the wait, with an error.
    let waited = task::with_driver(blocked, |_driver, blocked| blocked.recv().is_err());
    assert_matches!(waited, Ok(true), "the blocker holds the driver of its worker");
}

/// Move to the other worker. The driver can turn before the local task holds it, so a previous
/// operation can already have ended when the task moves.
///
/// The task spawns a local task, which stays on the worker of this poll. That worker polls it
/// after its movable tasks: it starts a thread and then blocks the worker, in a use of its driver
/// ([`hold_home`]). The thread wakes the movable task. The wake comes from no worker, so it queues
/// the task at its last worker, which is blocked, and it wakes one parked worker. The blocked
/// worker does not wait in its home, so it is not parked, and the other worker takes the
/// task.
pub(crate) async fn leave() -> Blocked {
    let from = thread::current().id();
    let (release, blocked) = mpsc::channel::<()>();
    let mut blocked = Some(blocked);
    poll_fn(|cx| {
        if thread::current().id() != from {
            return Poll::Ready(());
        }
        if let Some(blocked) = blocked.take() {
            let waker = cx.waker().clone();
            let blocker = task::spawn_local(async move {
                thread::spawn(move || waker.wake());
                hold_home(&blocked);
            });
            drop(blocker.unwrap());
        }
        Poll::Pending
    })
    .await;
    Blocked(release)
}

/// [`leave`] when the thread is `home`, so that the task runs on the other worker.
async fn away_from(home: ThreadId) -> Option<Blocked> {
    if thread::current().id() == home {
        Some(leave().await)
    } else {
        None
    }
}

/// Polls `future` one time.
async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(Pin::new(&mut *future).poll(cx))).await
}

/// Gives the output of `future`, and the thread of the poll that gave it, which is never `home`:
/// each wake from `home` queues the task there, and the task then leaves it again.
async fn elsewhere<F: Future + Unpin>(home: ThreadId, mut future: F) -> (F::Output, ThreadId) {
    loop {
        let blocked = away_from(home).await;
        if let Poll::Ready(output) = poll_once(&mut future).await {
            return (output, thread::current().id());
        }
        drop(blocked);
        next_wake().await;
    }
}

/// The home of an operation is the worker that started it. The task goes to the other
/// worker while its receive runs. The home has no task then, and it still completes the receive.
/// The task takes the result on the other worker.
fn a_task_that_another_worker_takes_during_its_receive_gets_the_bytes_on_that_worker(backend: Backend) {
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let (waits, waiting) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            let home = thread::current().id();
            let mut receive = stream.recv(buffer(64)).unwrap();
            let blocked = leave().await;
            assert_ne!(thread::current().id(), home, "the other worker took the task");
            assert!(poll_once(&mut receive).await.is_pending());
            // The home turns its driver again, with no task.
            drop(blocked);
            waits.send(()).unwrap();
            let (output, taker) = elsewhere(home, receive).await;
            let (received, bytes) = output.unwrap();
            (received.unwrap(), bytes.bytes().to_vec(), taker != home)
        })
        .unwrap();
    let mut client = client(&addressed);
    waiting.recv().unwrap();
    client.write_all(b"ping").unwrap();
    let (received, bytes, elsewhere) = task.join_blocking().unwrap();
    assert_eq!((received, bytes.as_slice()), (4, b"ping".as_slice()));
    assert!(elsewhere, "the other worker took the result");
}

/// The number of the socket `fd`, which a refusal gives back.
fn raw(fd: &OwnedFd) -> u64 {
    cfg_select! {
        unix => u64::from(fd.as_raw_fd().cast_unsigned()),
        _ => fd.as_raw_socket(),
    }
}

/// A movable task adopts a connected socket of the standard library while the test keeps a
/// second handle of it, as the conformance suite of rsnetwork does. The receive starts at one
/// worker and ends on the other one. On Linux and macOS, the adoption sets `O_NONBLOCK`, which the
/// second handle shares: its peek after the receive finds no bytes and does not wait, and a send to
/// a peer that does not read gives a short count and does not block the worker. A Windows send goes
/// whole. A thread with no owner and a UDP socket each give their refusal with the descriptor.
fn a_movable_task_adopts_a_connected_socket_that_the_caller_also_holds(backend: Backend) {
    const SENT_MAX: usize = 1 << 25;
    let listener = net::TcpListener::bind(loopback()).unwrap();
    let mut client = connect(listener.local_addr().unwrap());
    let (accepted, _peer) = listener.accept().unwrap();
    let second = accepted.try_clone().unwrap();
    let fd = OwnedFd::from(accepted);
    let number = raw(&fd);
    let refused = TcpStream::adopt(fd).expect_err("the thread has no owner");
    let (reason, fd) = (refused.reason(), refused.into_inner());
    assert_eq!((reason, raw(&fd)), (Reason::NoDriver, number));

    let runtime = runtime(backend);
    let (steps, step) = mpsc::channel::<&'static str>();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let udp = OwnedFd::from(net::UdpSocket::bind(loopback()).unwrap());
            let udp_number = raw(&udp);
            let refused = TcpStream::adopt(udp).expect_err("a UDP socket is no TCP stream");
            assert_eq!(
                (refused.reason(), raw(&refused.into_inner())),
                (Reason::NotTcp, udp_number)
            );

            let mut stream = TcpStream::adopt(fd).unwrap();
            let home = thread::current().id();
            let mut receive = stream.recv(buffer(64)).unwrap();
            let blocked = leave().await;
            assert!(poll_once(&mut receive).await.is_pending());
            drop(blocked);
            steps.send("receiving").unwrap();
            let (output, _) = elsewhere(home, receive).await;
            let (received, bytes) = output.unwrap();
            assert_eq!((received.unwrap(), bytes.bytes()), (4, &b"ping"[..]));
            steps.send("received").unwrap();

            let (sent, _lease) = stream
                .send(Lease::from(alloc::vec![7; SENT_MAX]))
                .unwrap()
                .await
                .unwrap();
            stream.close().unwrap().await.unwrap();
            sent.unwrap()
        })
        .unwrap();
    assert_eq!(step.recv().unwrap(), "receiving");
    client.write_all(b"ping").unwrap();
    assert_eq!(step.recv().unwrap(), "received");
    #[cfg(unix)]
    assert_eq!(
        second.peek(&mut [0; 4]).unwrap_err().kind(),
        io::ErrorKind::WouldBlock,
        "the receive took the bytes"
    );
    let sent = task.join_blocking().unwrap();
    #[cfg(unix)]
    assert!((1..SENT_MAX).contains(&sent), "{sent} of {SENT_MAX} bytes");
    #[cfg(target_os = "windows")]
    assert_eq!(sent, SENT_MAX);
    drop(second);
}

/// A movable stream gives the addresses that an independent peer sees from its end: a stream
/// that a wildcard listener accepted, and a connected stream.
fn a_movable_stream_gives_the_addresses_that_its_peer_sees(backend: Backend) {
    let runtime = runtime(backend);
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let wildcard = "0.0.0.0:0".parse().unwrap();
            let mut listener = TcpListener::bind(wildcard, TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            // The kernel completes the handshake before the accept.
            let peer = net::TcpStream::connect(("127.0.0.1", listener.local_addr().port())).unwrap();
            let (accepted, _) = listener.accept().unwrap().await.unwrap().unwrap();
            let accepted = (
                (accepted.local_addr().unwrap(), accepted.peer_addr().unwrap()),
                (peer.peer_addr().unwrap(), peer.local_addr().unwrap()),
            );

            let server = net::TcpListener::bind("127.0.0.1:0").unwrap();
            let connect = TcpStream::connect(server.local_addr().unwrap(), TcpOptions::default()).unwrap();
            let connected = connect.await.unwrap().unwrap();
            let (other, _) = server.accept().unwrap();
            let connected = (
                (connected.local_addr().unwrap(), connected.peer_addr().unwrap()),
                (other.peer_addr().unwrap(), other.local_addr().unwrap()),
            );
            (accepted, connected)
        })
        .unwrap();
    let (accepted, connected) = task.join_blocking().unwrap();
    assert_eq!(accepted.0, accepted.1);
    assert_eq!(connected.0, connected.1);
}

/// The drop of a movable stream with `Close::Reset` resets the connection: the peer reads a reset,
/// not the end of the stream.
fn the_drop_of_a_movable_stream_with_the_reset_mode_resets_the_connection(backend: Backend) {
    let runtime = runtime(backend);
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let mut listener = TcpListener::bind(loopback(), TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let peer = connect(listener.local_addr());
            let (stream, _) = listener.accept().unwrap().await.unwrap().unwrap();
            let options = TcpOptions {
                close: Some(Close::Reset),
                ..TcpOptions::default()
            };
            stream.set_options(options).unwrap();
            drop(stream);
            peer
        })
        .unwrap();
    let mut peer = task.join_blocking().unwrap();
    let next = peer.read(&mut [0; 1]);
    assert_eq!(next.unwrap_err().kind(), std::io::ErrorKind::ConnectionReset);
}

/// A completed receive can hold the last socket reference. No other work wakes its home.
fn a_remote_drop_resets_the_peer_without_another_turn_from_the_caller(backend: Backend) {
    use core::task::{Context, Waker};

    struct Waiter(mpsc::Sender<()>, Duration);

    impl crate::memory::Wake for Waiter {
        fn wake(&self) {
            self.0.send(()).unwrap();
        }
    }

    impl Drop for Waiter {
        fn drop(&mut self) {
            // Give a premature close wake time to finish cancellation and park the worker.
            if !self.1.is_zero() {
                thread::sleep(self.1);
            }
        }
    }

    let slot = core::alloc::Layout::from_size_align(64, 64).unwrap();
    let runtime = Runtime::builder()
        .movable_workers(1)
        .receive_buffers(crate::runtime::ReceiveBuffers::new(core::num::NonZeroU32::MIN, slot))
        .driver(Config::new().backend(backend).operations(1))
        .build()
        .unwrap();
    let listener = net::TcpListener::bind(loopback()).unwrap();
    // Reuse the only operation slot and receive buffer after each reset.
    for (delay, send) in [(80, false), (0, false), (0, true)] {
        let mut peer = connect(listener.local_addr().unwrap());
        peer.set_read_timeout(Some(Duration::from_millis(400))).unwrap();
        let socket = OwnedFd::from(listener.accept().unwrap().0);
        let (ready, received) = mpsc::channel();
        let task = runtime
            .handle()
            .unwrap()
            .spawn_movable(async move {
                let mut stream = TcpStream::adopt(socket).unwrap();
                stream
                    .set_options(TcpOptions {
                        close: Some(Close::Reset),
                        ..TcpOptions::default()
                    })
                    .unwrap();
                let waker = Waker::from(Arc::new(Waiter(ready, Duration::from_millis(delay))));
                assert!(stream.poll_recv_selected(&mut Context::from_waker(&waker)).is_pending());
                stream
            })
            .unwrap();
        let stream = task.join_blocking().unwrap();
        if send {
            peer.write_all(b"x").unwrap();
            received.recv_timeout(Duration::from_secs(2)).unwrap();
        }
        drop(stream);
        let error = peer.read(&mut [0]).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
    }
    let report = runtime.shutdown();
    assert!(!report.expired());
    assert_eq!(report.workers()[0].debt(), 0);
}

#[test]
fn a_refused_drain_returns_the_lease_and_keeps_the_send_queue_storage() {
    use crate::table::tests::allocations::count;

    let runtime = Runtime::builder().driver(Config::new().operations(1)).build().unwrap();
    let listener = net::TcpListener::bind(loopback()).unwrap();
    let mut peer = connect(listener.local_addr().unwrap());
    let socket = OwnedFd::from(listener.accept().unwrap().0);
    runtime
        .block_on(async {
            let mut stream = TcpStream::adopt(socket).unwrap();
            stream
                .set_send_limits(SendLimits {
                    regions: core::num::NonZeroU16::MIN,
                    ..SendLimits::default()
                })
                .unwrap();
            let busy = TcpListener::bind(loopback(), TcpOptions::default()).unwrap();
            let mut lease = Lease::from(alloc::vec![7]);
            // The first access initializes the native mutex on macOS.
            assert_eq!(stream.accepted().unwrap().bytes, 0);
            let before = count();
            for _ in 0..2 {
                let refused = stream.admit(lease).unwrap_err();
                assert_eq!(refused.reason(), Reason::Operations);
                lease = refused.into_inner();
            }
            assert_eq!(count(), before);
            drop(busy.await.unwrap().unwrap());
            let end = stream.admit(lease).unwrap();
            assert_eq!(end, 1);
            stream.settled(end).await.unwrap();
        })
        .unwrap();
    let mut byte = [0];
    peer.read_exact(&mut byte).unwrap();
    assert_eq!(byte, [7]);
}

/// A socket takes only a part of a large lease at once. The rest needs an operation, and with no slot for
/// it the driver refuses the send. The caller then sends the whole lease again, so no byte of it can have
/// gone before: else the peer reads these bytes two times.
#[cfg(unix)]
#[test]
fn a_send_that_the_driver_refuses_sent_no_byte() {
    const LEN: usize = 8 << 20;
    let runtime = Runtime::builder().driver(Config::new().operations(1)).build().unwrap();
    let listener = net::TcpListener::bind(loopback()).unwrap();
    let mut peer = connect(listener.local_addr().unwrap());
    let socket = OwnedFd::from(listener.accept().unwrap().0);
    let received = runtime
        .block_on(async {
            let mut stream = TcpStream::adopt(socket).unwrap();
            let busy = TcpListener::bind(loopback(), TcpOptions::default()).unwrap();
            let refused = stream.send_all(Lease::from(numbered(0, LEN))).unwrap_err();
            assert_eq!(refused.reason(), Reason::Operations);
            drop(busy.await.unwrap().unwrap());
            let reader = thread::spawn(move || {
                let mut bytes = alloc::vec![0; LEN];
                peer.read_exact(&mut bytes).map(|()| bytes)
            });
            let (sent, _lease) = stream.send_all(refused.into_inner()).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), LEN);
            reader.join().unwrap().unwrap()
        })
        .unwrap();
    assert!(received == numbered(0, LEN), "the peer read other bytes");
}

/// Through the movable API on io_uring: the peer reads nothing, and the stream admits
/// distinct regions while its queue has room, the first on one worker and the rest after another
/// worker took the task. The kernel takes only a prefix. Then the task makes no call on the stream
/// while the peer reads again: the peer reads each admitted byte once and in order, the accepted
/// prefix is the admitted length, and an ordinary send waits for no queue byte.
#[cfg(unix)]
fn a_movable_send_queue_sends_its_regions_in_order_while_the_task_moves(backend: Backend) {
    const SIZE: usize = 4 << 20;
    let numbered = |start: usize, len: usize| -> Vec<u8> {
        (start..start + len)
            .map(|position| u8::try_from(position % 251).unwrap())
            .collect()
    };
    let total = 4 * SIZE;
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let (read, reading) = mpsc::channel::<()>();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            let small = TcpOptions {
                send_buffer: Some(64 << 10),
                ..TcpOptions::default()
            };
            stream.set_options(small).unwrap();
            let limits = SendLimits {
                bytes: core::num::NonZeroUsize::new(32 << 20).unwrap(),
                ..SendLimits::default()
            };
            stream.set_send_limits(limits).unwrap();
            let home = thread::current().id();
            stream.admit(Lease::from(numbered(0, SIZE))).unwrap();
            let blocked = leave().await;
            assert_ne!(thread::current().id(), home, "the other worker took the task");
            let mut end = 0;
            for region in 1..4 {
                end = stream.admit(Lease::from(numbered(region * SIZE, SIZE))).unwrap();
            }
            let refused = stream.send(Lease::from(b"cut".to_vec())).unwrap_err();
            assert_eq!(refused.reason(), Reason::Busy);
            drop(blocked);
            // The drain sends at its home with no call of the task. A loaded host can delay the
            // first turn of the home, so the task waits for the first progress, with a bound.
            let start = std::time::Instant::now();
            let paused = loop {
                let accepted = stream.accepted().unwrap().bytes;
                if accepted > 0 {
                    break accepted;
                }
                assert!(start.elapsed() < Duration::from_secs(20), "the drain sent nothing");
                wake_after(Duration::from_millis(10)).await;
            };
            // The peer does not read, so the socket buffers hold only a part of the bytes.
            assert!(paused < end, "the kernel took {paused} of {end} bytes");

            // The peer reads again; the task waits with no call on the stream.
            read.send(()).unwrap();
            let start = std::time::Instant::now();
            while stream.accepted().unwrap().bytes < end {
                assert!(start.elapsed() < Duration::from_secs(20), "the queue did not drain");
                wake_after(Duration::from_millis(10)).await;
            }
            (end, stream.accepted().unwrap().bytes)
        })
        .unwrap();
    let mut client = client(&addressed);
    reading.recv().unwrap();
    let mut bytes = alloc::vec![0; total];
    client.read_exact(&mut bytes).unwrap();
    let (end, accepted) = task.join_blocking().unwrap();
    assert!(bytes == numbered(0, total), "the peer read other bytes");
    assert_eq!((end, accepted), (total as u64, total as u64));
}

/// The close of a movable stream whose send queue holds regions that the peer never reads cancels
/// the drain at its home, ends with no wait for the peer, and gives back each region once.
fn a_movable_close_with_queued_regions_ends_and_gives_back_each_region_once(backend: Backend) {
    const AHEAD: usize = 16 << 20;
    let log = crate::driver::tests::Log::default();
    let regions = log.clone();
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            let small = TcpOptions {
                send_buffer: Some(64 << 10),
                ..TcpOptions::default()
            };
            stream.set_options(small).unwrap();
            let limits = SendLimits {
                bytes: core::num::NonZeroUsize::new(32 << 20).unwrap(),
                ..SendLimits::default()
            };
            stream.set_send_limits(limits).unwrap();
            // A region that the peer never reads in full keeps the recorded regions behind it.
            stream.admit(Lease::from(alloc::vec![7; AHEAD])).unwrap();
            for _ in 0..3 {
                let mut loan = crate::buffer::WriteLoan::new(crate::driver::tests::recorded(&regions, 4096));
                assert_eq!(loan.fill_from(&[1; 4096]), 4096);
                stream.admit(Lease::from(loan.into_inner())).unwrap();
            }
            thread::sleep(Duration::from_millis(50));
            stream.close().unwrap().await.unwrap();
        })
        .unwrap();
    let _client = client(&addressed);
    assert!(matches!(task.join_blocking(), Ok(())));
    assert_eq!(crate::driver::tests::taken(&log), ["released"; 3]);
}

/// The home of a zero-copy send sleeps when another worker drops the stream. The drop wakes it, and
/// it resets the connection one grace period later, while the peer reads no byte. On epoll, the
/// queue copies, so nothing waits for the peer.
#[cfg(linux_kernel)]
fn a_drop_on_another_worker_resets_a_stream_with_a_pending_release_at_the_grace_period(backend: Backend) {
    use crate::driver::tests::{Log, host, large_send_buffer, recorded, taken};
    use crate::runtime::WorkerShutdown;

    const GRACE: Duration = Duration::from_millis(300);
    const FILL: usize = 64 << 10;
    const LARGE: usize = 8192;
    let lends = backend == Backend::IoUring;
    let runtime = Runtime::builder()
        .movable_workers(2)
        .driver(Config::new().backend(backend))
        .grace_period(GRACE)
        .build()
        .unwrap();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let small = TcpOptions {
                receive_buffer: Some(1),
                ..TcpOptions::default()
            };
            let bind = TcpListener::bind(SocketAddr::new(host(), 0), small).unwrap();
            let mut listener = bind.await.unwrap().unwrap();
            let connect = TcpStream::connect(listener.local_addr(), large_send_buffer()).unwrap();
            let (_peer, _) = listener.accept().unwrap().await.unwrap().unwrap();
            let mut stream = connect.await.unwrap().unwrap();
            // The kernel moves these bytes slowly to a peer that reads none.
            let fill = stream.send(Lease::from(alloc::vec![0; FILL])).unwrap();
            assert_eq!(fill.await.unwrap().0.unwrap(), FILL, "the send buffer is too small");
            stream
                .set_send_limits(SendLimits {
                    zero_copy_bytes_min: core::num::NonZeroUsize::new(LARGE),
                    ..SendLimits::default()
                })
                .unwrap();
            let log = Log::default();
            let mut region = WriteLoan::new(recorded(&log, LARGE));
            assert_eq!(region.fill_from(&[1; LARGE]), LARGE);
            let end = stream.admit(Lease::from(region.into_inner())).unwrap();
            stream.settled(end).await.unwrap();
            drop(leave().await);
            let start = Instant::now();
            drop(stream);
            while taken(&log).is_empty() {
                assert!(start.elapsed() < Duration::from_secs(20), "the region did not drop");
                wake_after(Duration::from_millis(10)).await;
            }
            start.elapsed()
        })
        .unwrap();
    let elapsed = task.join_blocking().unwrap();
    assert_eq!(
        elapsed >= GRACE,
        lends,
        "the region dropped {elapsed:?} after the stream"
    );
    let report = runtime.shutdown();
    for count in [WorkerShutdown::detached, WorkerShutdown::resets] {
        assert_eq!(report.workers().iter().map(count).sum::<u32>(), u32::from(lends));
    }
}

/// A worker counts itself parked only while its home waits. So one wake from a thread that
/// is no worker, for a task in the list of a worker that runs a local task, goes to the worker
/// that waits, and that one takes the task. The task leaves its worker eight times, with one wake
/// each time. A pool that counts a worker parked while it runs a local task gives a part of these
/// wakes to the blocked worker, and the task then stays in its list.
fn a_wake_from_no_worker_goes_to_the_worker_that_waits_and_not_to_one_that_runs_a_local_task(backend: Backend) {
    let runtime = runtime(backend);
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async {
            for _ in 0..8 {
                let home = thread::current().id();
                let blocked = leave().await;
                assert_ne!(thread::current().id(), home, "the other worker took the task");
                drop(blocked);
            }
        })
        .unwrap();
    assert_matches!(task.join_blocking(), Ok(()));
}

/// A cancel on another worker reaches the home of the operation, which ends it. The peer
/// sends nothing, so only the cancel ends the receive.
fn a_cancel_on_another_worker_ends_the_receive_at_its_home(backend: Backend) {
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            let home = thread::current().id();
            let mut receive = stream.recv(buffer(64)).unwrap();
            let blocked = leave().await;
            assert!(poll_once(&mut receive).await.is_pending());
            let canceller = thread::current().id();
            receive.cancel();
            drop(blocked);
            let (received, bytes) = receive.await.unwrap();
            (
                received.unwrap_err().raw_os_error(),
                bytes.initialized(),
                canceller != home,
            )
        })
        .unwrap();
    let _client = client(&addressed);
    assert_matches!(task.join_blocking(), Ok((Some(ECANCELED), 0, true)));
}

/// A close on another worker cancels the receive at its home, ends after it, and closes the
/// socket, so the peer reads the end of the stream. The receive has no future: the stream keeps
/// it.
#[expect(clippy::mem_forget, reason = "the test forgets a future, as a caller can")]
fn a_close_on_another_worker_ends_the_receive_at_its_home_and_closes_the_socket(backend: Backend) {
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            mem::forget(stream.recv(buffer(64)).unwrap());
            let blocked = leave().await;
            let close = stream.close().unwrap();
            drop(blocked);
            close.await.unwrap().sent()
        })
        .unwrap();
    let mut client = client(&addressed);
    assert_matches!(task.join_blocking(), Ok(SendCount::Settled));
    assert_eq!(
        client.read(&mut [0; 1]).unwrap(),
        0,
        "the peer reads the end of the stream"
    );
}

/// A dropped selected receive with no cancel runs on at its home. The next selected receive
/// starts on the other worker and takes it over: it has the identity of the first receive, so the
/// two calls submit one receive. It gives the bytes that the peer sends after the drop. A cancel
/// at the drop would end the receive before the bytes come. On Linux and macOS, both receives wait for
/// readiness, with no operation and so with no identity.
fn a_selected_receive_on_another_worker_takes_over_the_receive_of_a_dropped_future(backend: Backend) {
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let (waits, waiting) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            let home = thread::current().id();
            let mut first = stream.recv_selected().unwrap();
            assert!(poll_once(&mut first).await.is_pending());
            let id = first.id();
            drop(first);
            let blocked = away_from(home).await;
            let second = stream.recv_selected().unwrap();
            let took_over = second.id() == id && id.is_none() == cfg!(unix);
            drop(blocked);
            waits.send(()).unwrap();
            let (output, taker) = elsewhere(home, second).await;
            (output.unwrap().unwrap().bytes().to_vec(), took_over, taker != home)
        })
        .unwrap();
    let mut client = client(&addressed);
    waiting.recv().unwrap();
    // The home turns its driver first, so a cancel that the drop sent ends the receive before the
    // bytes come.
    thread::sleep(Duration::from_millis(100));
    client.write_all(b"ping").unwrap();
    let (bytes, took_over, elsewhere) = task.join_blocking().unwrap();
    assert_eq!(bytes, b"ping");
    assert!(took_over, "the second receive has the identity of the first");
    assert!(elsewhere, "the other worker took the result");
}

/// A task waits in the poll form of a selected receive of a stream that it shares, and it
/// locks the stream only in each poll. While it waits, another task admits a region to the send
/// queue of the same stream, and the peer reads it. The bytes of the peer then wake the task that
/// waits, which takes them in its second poll: the stream kept the receive and its waiter. A poll
/// form that asks for a cancel at each `Pending` wakes and starts again each time, with more polls.
fn a_movable_task_sends_on_a_stream_while_another_task_waits_in_its_polled_receive(backend: Backend) {
    use core::sync::atomic::{AtomicUsize, Ordering};
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let (admits, admitted) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            stream.set_send_limits(SendLimits::default()).unwrap();
            let stream = Arc::new(Mutex::new(stream));
            let polls = Arc::new(AtomicUsize::new(0));
            let waiter = {
                let (stream, polls) = (Arc::clone(&stream), Arc::clone(&polls));
                let receive = poll_fn(move |cx| {
                    polls.fetch_add(1, Ordering::Relaxed);
                    stream.lock().unwrap().poll_recv_selected(cx)
                });
                task::spawn_movable(receive).unwrap()
            };
            let start = Instant::now();
            while polls.load(Ordering::Relaxed) == 0 {
                assert!(start.elapsed() < Duration::from_secs(20), "the receive did not start");
                wake_after(Duration::from_millis(10)).await;
            }
            // The other task waits, and it holds no lock of the stream.
            let end = stream.lock().unwrap().admit(Lease::from(b"response".to_vec())).unwrap();
            admits.send(()).unwrap();
            let received = waiter.await.unwrap();
            let received = received.unwrap().unwrap().bytes().to_vec();
            (received, polls.load(Ordering::Relaxed), end)
        })
        .unwrap();
    let mut client = client(&addressed);
    admitted.recv().unwrap();
    let mut response = [0; 8];
    client.read_exact(&mut response).unwrap();
    assert_eq!(&response, b"response");
    client.write_all(b"request").unwrap();
    let (received, polls, end) = task.join_blocking().unwrap();
    assert_eq!((received.as_slice(), end), (b"request".as_slice(), 8));
    assert_eq!(polls, 2, "one poll waits, and one takes the bytes");
}

/// The bytes that a dropped receive took stay with the stream. The next receives start on the
/// other worker, whose driver takes the bytes from the home of the dropped receive: they come in
/// order, and none is lost.
fn the_bytes_of_a_dropped_receive_go_to_the_next_receives_on_another_worker_in_order(backend: Backend) {
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let (waits, waiting) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            let home = thread::current().id();
            let mut first = stream.recv(buffer(64)).unwrap();
            assert!(poll_once(&mut first).await.is_pending());
            waits.send(()).unwrap();
            // The end of the receive is the only wake of the task. The task does not take the
            // result.
            next_wake().await;
            drop(first);
            let blocked = away_from(home).await;
            let (received, start) = stream.recv(buffer(2)).unwrap().await.unwrap();
            assert_eq!(received.unwrap(), 2);
            let (received, rest) = stream.recv(buffer(64)).unwrap().await.unwrap();
            assert_eq!(received.unwrap(), 1);
            drop(blocked);
            [start.bytes(), rest.bytes()].concat()
        })
        .unwrap();
    let mut client = client(&addressed);
    waiting.recv().unwrap();
    client.write_all(b"abc").unwrap();
    assert_matches!(task.join_blocking(), Ok(bytes) if bytes == b"abc");
}

/// Stop the local worker in the poll that drops the first send. No other worker drives its
/// operations. With native delivery the send still waits for submission. With controlled delivery
/// the backend sent the bytes, and the next turn will publish the completion. Await `resume`
/// to let the worker take that turn.
fn dropped_send(
    backend: Backend,
    delivery: Delivery,
) -> (Runtime, net::TcpStream, TcpStream, impl Future<Output = ()>) {
    const LIMIT: Duration = Duration::from_secs(10);
    let config = Config::new().backend(backend).delivery(delivery);
    let runtime = Runtime::builder()
        .local_workers(1)
        .movable_workers(1)
        .driver(config)
        .build()
        .unwrap();
    let (address, addressed) = mpsc::channel();
    let (give, take) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let first = runtime
        .handle()
        .unwrap()
        .spawn_on(WorkerId::new(0), move || async move {
            let (_listener, mut stream) = accepted(address).await;
            let send = stream.send_vectored(regions(b"first")).unwrap();
            let id = send.id().unwrap();
            drop(send);
            if delivery == Delivery::Controlled {
                assert_eq!(task::with_driver(id, held).unwrap().unwrap(), 5);
            }
            give.send(stream).unwrap();
            wait.recv_timeout(LIMIT).unwrap();
            task::with_driver((), |driver, ()| driver.turn()).unwrap().unwrap();
        })
        .unwrap();
    let peer = client(&addressed);
    let stream = take.recv_timeout(LIMIT).unwrap();
    let resume = async move {
        release.send(()).unwrap();
        assert_matches!(first.await, Ok(()));
    };
    (runtime, peer, stream, resume)
}

/// The home of a send of each byte sends the rest of a lease that is larger than the buffers of the
/// socket, while the task waits on the other worker: the peer reads only after the task moved. A
/// send of each byte whose future drops at once runs on too, and the next send follows it. The peer
/// reads each byte in order.
fn the_home_of_a_movable_send_of_each_byte_sends_the_rest_also_after_its_drop(backend: Backend) {
    const LEN: usize = 16 << 20;
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let (moved, step) = mpsc::channel();
    let server = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            let home = thread::current().id();
            let send = stream.send_all(Lease::from(numbered(0, LEN))).unwrap();
            drop(leave().await);
            moved.send(()).unwrap();
            let (output, _) = elsewhere(home, send).await;
            assert_eq!(output.unwrap().0.unwrap(), LEN);
            drop(stream.send_all(Lease::from(numbered(LEN, LEN))).unwrap());
            let (sent, _lease) = stream.send(Lease::from(b"next".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 4);
        })
        .unwrap();
    let mut peer = client(&addressed);
    step.recv().unwrap();
    let mut received = alloc::vec![0; 2 * LEN + 4];
    peer.read_exact(&mut received).unwrap();
    assert!(received[..2 * LEN] == numbered(0, 2 * LEN), "the peer read other bytes");
    assert_eq!(&received[2 * LEN..], b"next");
    assert_matches!(server.join_blocking(), Ok(()));
}

/// The second worker waits for the completion of the dropped send before it sends its bytes.
fn a_send_on_another_worker_starts_after_the_dropped_send_of_its_direction(backend: Backend) {
    let (runtime, mut client, mut stream, resume) = dropped_send(backend, Delivery::Native);
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let second = stream.send(Lease::from(b"second".to_vec())).unwrap();
            task::with_driver(second.id().unwrap(), assert_waiting).unwrap();
            resume.await;
            let (sent, _lease) = second.await.unwrap();
            sent.unwrap()
        })
        .unwrap();
    let mut bytes = [0; 11];
    client.read_exact(&mut bytes).unwrap();
    assert_eq!(&bytes, b"firstsecond");
    assert_matches!(task.join_blocking(), Ok(6));
}

/// A local task holds the home of a receive in one poll of 100 ms, and the other worker is parked.
/// The parked worker harvests the driver of the busy one, so the receive ends within 20 ms after
/// its bytes come.
fn a_receive_ends_soon_after_its_bytes_while_its_home_holds_its_thread(backend: Backend) {
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let (holding, held) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            let receive = stream.recv(buffer(64)).unwrap();
            let holder = task::spawn_local(async move {
                holding.send(()).unwrap();
                thread::sleep(Duration::from_millis(100));
            });
            drop(holder.unwrap());
            let (received, _bytes) = receive.await.unwrap();
            (received.unwrap(), Instant::now())
        })
        .unwrap();
    let mut client = client(&addressed);
    held.recv().unwrap();
    let sent = Instant::now();
    client.write_all(b"abc").unwrap();
    let (received, at) = task.join_blocking().unwrap();
    assert_eq!(received, 3);
    let waited = at - sent;
    assert!(
        waited < Duration::from_millis(20),
        "on {backend:?}, the receive waited {waited:?} for the poll of its home"
    );
}

/// A local task holds the worker of 10,000 timers in one poll of 500 ms, and the other worker is parked. The
/// parked worker fires all of them, so the task of the timers goes on within 100 ms after their deadline.
#[test]
fn timers_fire_soon_after_their_deadline_while_their_home_holds_its_thread() {
    const TIMERS: NonZeroU32 = NonZeroU32::new(10_000).unwrap();
    const AFTER: Duration = Duration::from_millis(20);
    let runtime = Runtime::builder().movable_workers(2);
    let runtime = runtime.timers(TIMERS, Duration::from_millis(1)).build().unwrap();
    let task = runtime.handle().unwrap().spawn_movable(async {
        let timers: Vec<_> = (0..TIMERS.get()).map(|_| task::sleep(AFTER).unwrap()).collect();
        let deadline = Instant::now() + AFTER;
        drop(task::spawn_local(async { thread::sleep(Duration::from_millis(500)) }).unwrap());
        for timer in timers {
            timer.await.unwrap();
        }
        deadline.elapsed()
    });
    let late = task.unwrap().join_blocking().unwrap();
    assert!(
        late < Duration::from_millis(100),
        "the timers waited {late:?} for the poll of their home"
    );
}

/// The other worker turns the driver of a worker that holds its thread, and takes slots of its pool. The
/// busy worker drops slots of that pool meanwhile. Each receive gives its own bytes. A pool that is
/// local to the busy worker fails here, because only its own thread can use it.
fn selected_receives_end_with_their_bytes_while_their_home_drops_buffers(backend: Backend) {
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let (holding, held) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            let mut receive = stream.recv_selected().unwrap();
            let (drops, dropped) = mpsc::channel();
            let holder = task::spawn_local(async move {
                holding.send(()).unwrap();
                dropped.iter().for_each(drop::<Backing>);
            });
            let mut received = Vec::new();
            loop {
                let bytes = receive.await.unwrap().unwrap();
                received.extend_from_slice(bytes.bytes());
                drops.send(bytes).unwrap();
                if received.len() == 8 {
                    break;
                }
                receive = stream.recv_selected().unwrap();
            }
            drop(drops);
            holder.unwrap().await.unwrap();
            received
        })
        .unwrap();
    let mut client = client(&addressed);
    held.recv().unwrap();
    for byte in b"abcdefgh" {
        client.write_all(&[*byte]).unwrap();
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(task.join_blocking().unwrap(), b"abcdefgh");
}

/// A task runs 200 polls of 500 us in one turn of its worker, and it uses the driver in each poll. The
/// other worker is parked, and it gets the bytes of another stream long before the end of that turn. The
/// first receive of that stream ran at the busy worker. On Linux, the event that started the busy
/// task woke the one worker that read the readiness queue.
fn a_receive_ends_soon_after_its_bytes_while_a_long_turn_uses_the_driver_of_its_worker(backend: Backend) {
    /// The exchanges before the long turn. Both workers wait before each one, and its short polls
    /// bring the mean time of a poll far below the limit of the wake rule. So the reader runs the
    /// long turn, and no wake makes the other worker the next reader.
    const SHORT: usize = 50;
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let (holding, held) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (mut listener, mut control) = accepted(address).await;
            let (mut measured, _peer) = listener.accept().unwrap().await.unwrap().unwrap();
            for _ in 0..SHORT {
                for _ in 0..64 {
                    yield_now().await;
                }
                let (received, _byte) = control.recv(buffer(1)).unwrap().await.unwrap();
                assert_eq!(received.unwrap(), 1);
                let (sent, _lease) = control.send(Lease::from(b"x".to_vec())).unwrap().await.unwrap();
                assert_eq!(sent.unwrap(), 1);
            }
            let receiver = task::spawn_movable(async move {
                let (received, _bytes) = measured.recv(buffer(64)).unwrap().await.unwrap();
                (received.unwrap(), Instant::now())
            });
            for index in 0..200 {
                // The receiver has its first poll before the second poll of this task.
                yield_now().await;
                if index == 1 {
                    holding.send(()).unwrap();
                }
                let end = Instant::now() + Duration::from_micros(500);
                while Instant::now() < end {
                    core::hint::spin_loop();
                }
                task::with_driver((), |_driver, ()| ()).unwrap();
            }
            receiver.unwrap().await
        })
        .unwrap();
    let address = addressed.recv().unwrap();
    let (mut control, mut measured) = (connect(address), connect(address));
    for _ in 0..SHORT {
        thread::sleep(Duration::from_millis(1));
        control.write_all(b"x").unwrap();
        control.read_exact(&mut [0; 1]).unwrap();
    }
    held.recv().unwrap();
    let sent = Instant::now();
    measured.write_all(b"abc").unwrap();
    let Ok(Ok((received, at))) = task.join_blocking() else {
        panic!("a task did not complete");
    };
    assert_eq!(received, 3);
    let waited = at - sent;
    assert!(
        waited < Duration::from_millis(50),
        "on {backend:?}, the receive waited {waited:?} for the turn of a busy worker"
    );
}

/// A stream goes from one runtime to another one while its receive waits in the readiness queue of
/// the first. The end of the first runtime ends that receive with `Ended`, and the next receive gets
/// the bytes in the second runtime.
#[cfg(unix)]
fn a_stream_goes_on_in_another_runtime_after_the_end_of_its_readiness_queue(backend: Backend) {
    let (first, second) = (runtime(backend), runtime(backend));
    let (address, addressed) = mpsc::channel();
    let (streams, stream) = mpsc::channel();
    let start = first.handle().unwrap().spawn_movable(async move {
        let (_listener, mut stream) = accepted(address).await;
        assert!(poll_once(&mut stream.recv(buffer(64)).unwrap()).await.is_pending());
        streams.send(stream).unwrap();
    });
    let mut client = client(&addressed);
    let mut stream = stream.recv().unwrap();
    assert_matches!(start.unwrap().join_blocking(), Ok(()));
    let (waits, waiting) = mpsc::channel();
    let task = second.handle().unwrap().spawn_movable(async move {
        let mut receive = stream.recv(buffer(64)).unwrap();
        assert!(poll_once(&mut receive).await.is_pending());
        waits.send(()).unwrap();
        let ended = receive.await.is_err();
        waits.send(()).unwrap();
        let (received, _bytes) = stream.recv(buffer(64)).unwrap().await.unwrap();
        (ended, received.unwrap())
    });
    waiting.recv().unwrap();
    drop(first.shutdown());
    waiting.recv().unwrap();
    client.write_all(b"abc").unwrap();
    assert_matches!(task.unwrap().join_blocking(), Ok((true, 3)));
}

/// The peer sends its last bytes and ends its write side while the one worker holds its thread. The
/// receive gives the bytes, and the next receive gives the end of the stream. On Linux, one
/// readiness event covers both, and no later event comes for the end.
fn the_receive_after_the_last_bytes_gives_the_end_that_came_with_them(backend: Backend) {
    let driver = Config::new().backend(backend);
    let runtime = Runtime::builder().movable_workers(1).driver(driver).build().unwrap();
    let listener = net::TcpListener::bind(loopback()).unwrap();
    let mut peer = connect(listener.local_addr().unwrap());
    let socket = OwnedFd::from(listener.accept().unwrap().0);
    let (holds, holding) = mpsc::channel::<()>();
    let (release, blocked) = mpsc::channel::<()>();
    let (results, result) = mpsc::channel();
    let task = runtime.handle().unwrap().spawn_movable(async move {
        let mut stream = TcpStream::adopt(socket).unwrap();
        let mut receive = stream.recv(buffer(64)).unwrap();
        assert!(poll_once(&mut receive).await.is_pending());
        let holder = task::spawn_local(async move {
            holds.send(()).unwrap();
            hold_home(&blocked);
        });
        drop(holder.unwrap());
        let (received, bytes) = receive.await.unwrap();
        let last = (received.unwrap(), bytes.bytes().to_vec());
        let (end, _bytes) = stream.recv(buffer(64)).unwrap().await.unwrap();
        results.send((last, end.unwrap())).unwrap();
    });
    drop(task.unwrap());
    holding.recv().unwrap();
    peer.write_all(b"last").unwrap();
    peer.shutdown(net::Shutdown::Write).unwrap();
    drop(release);
    let Ok((last, end)) = result.recv_timeout(Duration::from_secs(10)) else {
        panic!("a receive waits with the end of its stream");
    };
    assert_eq!(last, (4, b"last".to_vec()));
    assert_eq!(end, 0);
}

/// Whether a second task on the one worker runs before `operations` end.
async fn yields(operations: impl Future<Output = ()>) -> bool {
    let (runs, ran) = mpsc::channel();
    drop(task::spawn_movable(async move { runs.send(()).unwrap() }).unwrap());
    operations.await;
    ran.try_recv().is_ok()
}

/// A task that loops on sends and receives that end at once yields at its poll budget, so the one
/// worker runs the second task before the end of each loop.
fn a_movable_task_that_loops_on_operations_that_end_at_once_yields_its_worker(backend: Backend) {
    const ROUNDS: usize = 512;
    let driver = Config::new().backend(backend);
    let runtime = Runtime::builder().movable_workers(1).driver(driver).build().unwrap();
    let listener = net::TcpListener::bind(loopback()).unwrap();
    let mut peer = connect(listener.local_addr().unwrap());
    let socket = OwnedFd::from(listener.accept().unwrap().0);
    // One more byte: the first receive waits for the readiness queue.
    peer.write_all(&[1; ROUNDS + 1]).unwrap();
    let task = runtime.handle().unwrap().spawn_movable(async move {
        let mut stream = TcpStream::adopt(socket).unwrap();
        let sends = yields(async {
            for _ in 0..ROUNDS {
                let (sent, _lease) = stream.send(Lease::from(alloc::vec![1])).unwrap().await.unwrap();
                assert_eq!(sent.unwrap(), 1);
            }
        })
        .await;
        drop(stream.recv(buffer(1)).unwrap().await.unwrap());
        let receives = yields(async {
            for _ in 0..ROUNDS {
                let (received, _bytes) = stream.recv(buffer(1)).unwrap().await.unwrap();
                assert_eq!(received.unwrap(), 1);
            }
        })
        .await;
        let mut socket = UdpSocket::bind(loopback(), UdpOptions::default())
            .unwrap()
            .await
            .unwrap()
            .unwrap();
        let own = socket.local_addr();
        let datagrams = yields(async {
            for _ in 0..ROUNDS {
                let datagram = Datagram::new(Lease::from(alloc::vec![1]), own);
                let (sent, _datagram) = socket.send_to(datagram).unwrap().await.unwrap();
                assert_eq!(sent.unwrap(), 1);
            }
        })
        .await;
        (sends, receives, datagrams)
    });
    assert_matches!(task.unwrap().join_blocking(), Ok((true, true, true)));
}

/// A stream in the readiness queue, with no operation, closes while the budget of the runtime is
/// held, because its close needs no memory. The peer then reads the end of the stream.
#[cfg(unix)]
fn an_idle_stream_in_the_readiness_queue_closes_with_the_budget_held(backend: Backend) {
    let budget = crate::capacity::Budget::new(NonZeroU64::new(crate::runtime::DEFAULT_BUDGET).unwrap());
    let runtime = Runtime::builder()
        .movable_workers(1)
        .driver(Config::new().backend(backend))
        .budget(budget.clone())
        .build()
        .unwrap();
    let listener = net::TcpListener::bind(loopback()).unwrap();
    let mut peer = connect(listener.local_addr().unwrap());
    let socket = OwnedFd::from(listener.accept().unwrap().0);
    let (registered, registration) = mpsc::channel::<()>();
    let (go, wait) = mpsc::channel::<()>();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let mut stream = TcpStream::adopt(socket).unwrap();
            // The first receive adds the stream to the queue, and its drop leaves nothing.
            let mut receive = stream.recv(buffer(8)).unwrap();
            assert!(poll_once(&mut receive).await.is_pending());
            drop(receive);
            registered.send(()).unwrap();
            wait.recv().unwrap();
            stream.close()?.await.map_err(|_ended| Reason::Resource)
        })
        .unwrap();
    registration.recv().unwrap();
    let drained = budget.reserve(budget.available()).unwrap();
    go.send(()).unwrap();
    let closed = task.join_blocking();
    drop(drained);
    assert_matches!(closed, Ok(Ok(_)));
    assert_eq!(peer.read(&mut [0; 1]).unwrap(), 0);
}

/// The readiness queue has room for one stream. A second stream receives through an operation, and
/// each stream gets its bytes.
#[cfg(unix)]
fn a_stream_with_no_room_in_the_readiness_queue_receives_through_an_operation(backend: Backend) {
    let driver = Config::new().backend(backend).resources(1);
    let runtime = Runtime::builder().movable_workers(1).driver(driver).build().unwrap();
    let listener = net::TcpListener::bind(loopback()).unwrap();
    let mut peers = [(); 2].map(|()| connect(listener.local_addr().unwrap()));
    let sockets = [(); 2].map(|()| OwnedFd::from(listener.accept().unwrap().0));
    let (waits, waiting) = mpsc::channel::<()>();
    let (results, result) = mpsc::channel();
    let task = runtime.handle().unwrap().spawn_movable(async move {
        let [mut first, mut second] = sockets.map(|socket| TcpStream::adopt(socket).unwrap());
        let mut registered = first.recv(buffer(8)).unwrap();
        assert!(poll_once(&mut registered).await.is_pending());
        let mut operation = second.recv(buffer(8)).unwrap();
        assert!(poll_once(&mut operation).await.is_pending());
        let ids = (registered.id().is_some(), operation.id().is_some());
        waits.send(()).unwrap();
        let (one, _) = registered.await.unwrap();
        let (two, _) = operation.await.unwrap();
        results.send((ids, one.unwrap(), two.unwrap())).unwrap();
    });
    drop(task.unwrap());
    waiting.recv().unwrap();
    for peer in &mut peers {
        peer.write_all(b"data").unwrap();
    }
    let Ok((ids, one, two)) = result.recv_timeout(Duration::from_secs(10)) else {
        panic!("a receive waits with its bytes");
    };
    assert_eq!(
        ids,
        (false, true),
        "the first receive waits for readiness, the second is an operation"
    );
    assert_eq!((one, two), (4, 4));
}

/// A receive that starts while an earlier one runs waits at its own worker. A cancel ends it at
/// once, also while the home of the earlier receive is blocked, and so does the drop of its
/// future. Each one gives the earlier receive back, so the next receive still waits for it and
/// then gets each byte.
#[expect(clippy::mem_forget, reason = "the test forgets a future, as a caller can")]
fn a_receive_that_ends_before_its_start_leaves_the_earlier_receive_to_the_next_one(backend: Backend) {
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let (waits, waiting) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            mem::forget(stream.recv(buffer(64)).unwrap());
            let blocked = leave().await;
            let cancelled = stream.recv(buffer(64)).unwrap();
            cancelled.cancel();
            let (received, bytes) = cancelled.await.unwrap();
            assert_eq!(received.unwrap_err().raw_os_error(), Some(ECANCELED));
            assert_eq!(bytes.initialized(), 0);
            drop(stream.recv(buffer(64)).unwrap());
            let receive = stream.recv(buffer(64)).unwrap();
            drop(blocked);
            waits.send(()).unwrap();
            let (received, bytes) = receive.await.unwrap();
            (received.unwrap(), bytes.bytes().to_vec())
        })
        .unwrap();
    let mut client = client(&addressed);
    waiting.recv().unwrap();
    client.write_all(b"abc").unwrap();
    assert_matches!(task.join_blocking(), Ok((3, bytes)) if bytes == b"abc");
}

/// A send that the stream takes in part in its call ends at once with that count. Its future drops,
/// so the close owes that count, as for each short send: the caller cannot know its framing. The
/// peer reads exactly those bytes.
#[cfg(unix)]
fn a_close_owes_the_bytes_of_a_dropped_send_that_the_stream_took_in_part_in_its_call(backend: Backend) {
    const LEN: usize = 16 << 20;
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            drop(stream.send(Lease::from(alloc::vec![7; LEN])).unwrap());
            stream.close().unwrap().await.unwrap().sent()
        })
        .unwrap();
    let mut client = client(&addressed);
    let Ok(SendCount::Sent(sent)) = task.join_blocking() else {
        panic!("the close owed no count for the part of a dropped send");
    };
    let mut bytes = Vec::new();
    client.read_to_end(&mut bytes).unwrap();
    assert!(sent < LEN, "the stream took each byte of {LEN} with no reader");
    assert_eq!(bytes.len(), sent);
}

/// The regions of one send of `bytes`.
fn regions(bytes: &[u8]) -> crate::driver::Regions {
    let mut regions = crate::driver::Regions::with_capacity(1);
    regions.push(Lease::from(bytes.to_vec()));
    regions
}

/// The close cancels the waiting send before the first worker publishes its completion.
fn a_close_on_another_worker_reports_the_bytes_of_the_dropped_sends_of_both_workers(backend: Backend) {
    let (runtime, mut client, mut stream, resume) = dropped_send(backend, Delivery::Controlled);
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let second = stream.send(Lease::from(b"second".to_vec())).unwrap();
            task::with_driver(second.id().unwrap(), assert_waiting).unwrap();
            drop(second);
            let mut close = stream.close().unwrap();
            task::with_driver((), |driver, ()| driver.turn()).unwrap().unwrap();
            assert!(poll_once(&mut close).await.is_pending());
            resume.await;
            close.await.unwrap().sent()
        })
        .unwrap();
    let mut bytes = Vec::new();
    client.read_to_end(&mut bytes).unwrap();
    assert_matches!(
        (task.join_blocking(), bytes.as_slice()),
        (Ok(SendCount::Sent(5)), b"first")
    );
}

/// The first completion lets the second send start. Close after the backend sends all six bytes
/// and before the driver publishes that result. The count includes both sends.
fn a_close_on_another_worker_counts_both_dropped_sends_after_both_ran(backend: Backend) {
    let (runtime, mut client, mut stream, resume) = dropped_send(backend, Delivery::Controlled);
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            resume.await;
            let second = stream.send(Lease::from(b"second".to_vec())).unwrap();
            let id = second.id().unwrap();
            drop(second);
            assert_eq!(task::with_driver(id, held).unwrap().unwrap(), 6);
            stream.close().unwrap().await.unwrap().sent()
        })
        .unwrap();
    let mut bytes = Vec::new();
    client.read_to_end(&mut bytes).unwrap();
    assert_matches!(
        (task.join_blocking(), bytes.as_slice()),
        (Ok(SendCount::Sent(11)), b"firstsecond")
    );
}

/// The completions of one turn of a driver make several tasks ready at one worker. That worker
/// wakes the other one, which takes a part of them. Each receive has its home at one worker,
/// because the other one is blocked while they start.
fn the_other_worker_takes_a_part_of_the_tasks_that_one_turn_of_a_driver_made_ready(backend: Backend) {
    const TASKS: usize = 8;
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let (waits, waiting) = mpsc::channel();
    let pollers = Arc::new(Mutex::new(Vec::new()));
    let parent = {
        let pollers = Arc::clone(&pollers);
        runtime.handle().unwrap().spawn_movable(async move {
            let (mut listener, first) = accepted(address).await;
            let mut streams = Vec::from([first]);
            while streams.len() < TASKS {
                streams.push(listener.accept().unwrap().await.unwrap().unwrap().0);
            }
            // No other worker takes a task before its receive started here.
            let blocked = leave().await;
            let mut tasks = Vec::new();
            for mut stream in streams {
                let (waits, pollers) = (waits.clone(), Arc::clone(&pollers));
                let task = task::spawn_movable(async move {
                    let mut receive = stream.recv(buffer(1)).unwrap();
                    assert!(poll_once(&mut receive).await.is_pending());
                    waits.send(()).unwrap();
                    let (received, _byte) = receive.await.unwrap();
                    assert_eq!(received.unwrap(), 1);
                    pollers.lock().unwrap().push(thread::current().id());
                    // Work with no wake, which only a steal moves to the other worker.
                    let end = Instant::now() + Duration::from_millis(20);
                    while Instant::now() < end {
                        core::hint::spin_loop();
                    }
                });
                tasks.push(task.unwrap());
            }
            (blocked, tasks)
        })
    };
    let address = addressed.recv().unwrap();
    let mut clients: Vec<_> = (0..TASKS).map(|_| connect(address)).collect();
    for _ in 0..TASKS {
        waiting.recv().unwrap();
    }
    let (blocked, tasks) = parent.unwrap().join_blocking().unwrap();
    drop(blocked);
    for client in &mut clients {
        client.write_all(b"x").unwrap();
    }
    for task in tasks {
        let task: JoinHandle<()> = task;
        assert_matches!(task.join_blocking(), Ok(()));
    }
    let workers: HashSet<ThreadId> = pollers.lock().unwrap().iter().copied().collect();
    assert_eq!(
        workers.len(),
        2,
        "one worker ran each task, and the other one stayed parked"
    );
}

/// A shutdown cancels a movable task, whose stream drops with a receive that runs. The home of the
/// receive ends it before the worker exits, and the socket closes then, so the peer reads the end
/// of the stream.
fn a_shutdown_ends_the_receive_of_a_dropped_movable_stream_and_closes_its_socket(backend: Backend) {
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let (waits, waiting) = mpsc::channel();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            let mut receive = stream.recv(buffer(64)).unwrap();
            assert!(poll_once(&mut receive).await.is_pending());
            waits.send(()).unwrap();
            drop(receive.await);
        })
        .unwrap();
    let mut client = client(&addressed);
    waiting.recv().unwrap();
    let report = runtime.shutdown();
    assert_eq!(report.movable_cancelled(), 1);
    assert_matches!(task.join_blocking(), Err(JoinError::Cancelled));
    assert_eq!(
        client.read(&mut [0; 1]).unwrap(),
        0,
        "the peer reads the end of the stream"
    );
}

/// The halves of a movable stream run a receive and a send at one time. A vectored send gives its
/// regions in order, a receive into a selected buffer takes a buffer of the driver of its worker,
/// and a half-close ends the stream of the peer while the receives go on.
fn the_halves_of_a_movable_stream_receive_and_send_and_a_half_close_ends_the_peer_stream(backend: Backend) {
    let runtime = runtime(backend);
    let (address, addressed) = mpsc::channel();
    let server = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let (_listener, mut stream) = accepted(address).await;
            let (mut read, mut write) = stream.split();
            let receive = read.recv(buffer(64)).unwrap();
            let mut regions = crate::driver::Regions::with_capacity(2);
            regions.push(Lease::from(b"pi".to_vec()));
            regions.push(Lease::from(b"ng".to_vec()));
            let (sent, _regions) = write.send_vectored(regions).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 4);
            let (received, bytes) = receive.await.unwrap();
            assert_eq!((received.unwrap(), bytes.bytes()), (4, &b"pong"[..]));
            stream.shutdown_write().unwrap().await.unwrap().unwrap();
            let selected = stream.recv_selected().unwrap().await.unwrap().unwrap();
            selected.bytes().to_vec()
        })
        .unwrap();
    let mut client = client(&addressed);
    let mut ping = [0; 4];
    client.read_exact(&mut ping).unwrap();
    assert_eq!(&ping, b"ping");
    client.write_all(b"pong").unwrap();
    assert_eq!(client.read(&mut [0; 8]).unwrap(), 0, "the half-close ends the stream");
    client.write_all(b"after").unwrap();
    assert_matches!(server.join_blocking(), Ok(bytes) if bytes == b"after");
}

/// Each call of the movable IPC types runs while its task moves, with the outcome of the
/// local types. The accept and the receive start at one worker and end on the other one, while the
/// peer of the standard library connects and sends only after the task moved.
fn a_movable_ipc_stream_runs_each_call_while_its_task_moves(backend: Backend) {
    let runtime = runtime(backend);
    // A short path: the path of a Unix-domain socket has at most 103 bytes on macOS.
    #[cfg(unix)]
    let path = std::env::temp_dir().join(alloc::format!("rsasync-ipc-{}-{backend:?}", std::process::id()));
    // The name of a pipe.
    #[cfg(target_os = "windows")]
    let path = std::path::PathBuf::from(alloc::format!(
        "{}rsasync-ipc-{}-{backend:?}",
        PIPE_PREFIX,
        std::process::id()
    ));
    let (steps, step) = mpsc::channel::<&'static str>();
    let server_path = path.clone();
    let server = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let path = server_path;
            let mut listener = IpcListener::bind(&path, Stale::Replace)
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let home = thread::current().id();
            let mut accept = listener.accept().unwrap();
            let blocked = leave().await;
            assert!(poll_once(&mut accept).await.is_pending());
            drop(blocked);
            steps.send("accepting").unwrap();
            let (accepted, _) = elsewhere(home, accept).await;
            let mut stream = accepted.unwrap().unwrap();

            let home = thread::current().id();
            let mut receive = stream.recv(buffer(64)).unwrap();
            let blocked = leave().await;
            assert!(poll_once(&mut receive).await.is_pending());
            drop(blocked);
            steps.send("receiving").unwrap();
            let (output, _) = elsewhere(home, receive).await;
            let (received, bytes) = output.unwrap();
            assert_eq!((received.unwrap(), bytes.bytes()), (4, &b"ping"[..]));
            // A client of `std::fs` on Windows gives its user only with its first data.
            assert_eq!(stream.peer().unwrap().process(), Some(std::process::id()));

            let (_read, mut write) = stream.split();
            let mut regions = crate::driver::Regions::with_capacity(2);
            regions.push(Lease::from(b"po".to_vec()));
            regions.push(Lease::from(b"ng".to_vec()));
            assert_eq!(write.send_vectored(regions).unwrap().await.unwrap().0.unwrap(), 4);
            #[cfg(unix)]
            stream.shutdown_write().unwrap().await.unwrap().unwrap();
            // A pipe has no half-close.
            #[cfg(target_os = "windows")]
            assert_eq!(stream.shutdown_write().unwrap_err().reason(), Reason::Unsupported);

            // A movable client of the movable listener, which another worker can poll.
            let mut client = IpcStream::connect(&path).unwrap().await.unwrap().unwrap();
            let mut served = listener.accept().unwrap().await.unwrap().unwrap();
            let (sent, _lease) = client.send(Lease::from(b"x".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 1);
            let (received, bytes) = served.recv(buffer(8)).unwrap().await.unwrap();
            assert_eq!((received.unwrap(), bytes.bytes()), (1, &b"x"[..]));
            for stream in [client, served, stream] {
                stream.close().unwrap().await.unwrap();
            }
            listener.close().unwrap().await.unwrap();
        })
        .unwrap();
    assert_eq!(step.recv().unwrap(), "accepting");
    #[cfg(unix)]
    let mut peer = {
        let peer = std::os::unix::net::UnixStream::connect(&path).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        peer
    };
    #[cfg(target_os = "windows")]
    let mut peer = std::fs::OpenOptions::new().read(true).write(true).open(&path).unwrap();
    assert_eq!(step.recv().unwrap(), "receiving");
    peer.write_all(b"ping").unwrap();
    let mut pong = [0; 4];
    peer.read_exact(&mut pong).unwrap();
    assert_eq!(&pong, b"pong");
    #[cfg(unix)]
    assert_eq!(peer.read(&mut [0; 8]).unwrap(), 0, "the half-close ends the stream");
    assert_matches!(server.join_blocking(), Ok(()));
    // The socket file stays at its path after the close, as for a local listener.
    #[cfg(unix)]
    {
        std::fs::remove_file(&path).unwrap();
        let mut lock = path.into_os_string();
        lock.push(".lock");
        std::fs::remove_file(lock).unwrap();
    }
}

/// A synchronous pipe can block a worker. Both refusals return usable handles.
#[cfg(target_os = "windows")]
#[test]
fn movable_pipes_refuse_synchronous_handles_before_the_first_operation() {
    runtime(Backend::Iocp)
        .block_on(async {
            let (read, write) = std::io::pipe().unwrap();
            let read = PipeReader::adopt(read.into()).unwrap_err();
            let write = PipeWriter::adopt(write.into()).unwrap_err();
            assert_eq!(read.reason(), Reason::Unsupported);
            assert_eq!(write.reason(), Reason::Unsupported);
            std::fs::File::from(write.into_inner()).write_all(b"x").unwrap();
            let mut byte = [0];
            std::fs::File::from(read.into_inner()).read_exact(&mut byte).unwrap();
            assert_eq!(byte, *b"x");
        })
        .unwrap();
}

/// Each call of the movable pipe ends runs while its task moves, with the outcome of the
/// local types. The receive and the send start at one worker and end on the other one: the test
/// thread writes the bytes of the receive, and reads the bytes of the send, only after the task
/// moved. The send has more bytes than a pipe holds: by the backend, it waits for the reader or ends
/// with the bytes that fit. A send of each byte gives the length of its lease.
fn movable_pipe_ends_run_each_call_while_their_task_moves(backend: Backend) {
    let runtime = runtime(backend);
    #[cfg(unix)]
    let ((read, mut peer_write), (mut peer_read, write)) = {
        let (read, peer_write) = std::io::pipe().unwrap();
        let (peer_read, write) = std::io::pipe().unwrap();
        ((OwnedFd::from(read), peer_write), (peer_read, OwnedFd::from(write)))
    };
    // A pipe end of Windows must be open for overlapped I/O, which `std::io::pipe` does not give.
    #[cfg(target_os = "windows")]
    let ((read, mut peer_write), (mut peer_read, write)) = {
        let (write, peer_read) = crate::driver::tests::overlapped_pipe(false);
        (crate::driver::tests::overlapped_pipe(true), (peer_read, write))
    };
    let (steps, step) = mpsc::channel::<&'static str>();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let mut reader = PipeReader::adopt(read).unwrap();
            let mut writer = PipeWriter::adopt(write).unwrap();
            let home = thread::current().id();
            let mut receive = reader.recv(buffer(64)).unwrap();
            let blocked = leave().await;
            assert!(poll_once(&mut receive).await.is_pending());
            drop(blocked);
            steps.send("receiving").unwrap();
            let (output, _) = elsewhere(home, receive).await;
            let (received, bytes) = output.unwrap();
            assert_eq!((received.unwrap(), bytes.bytes()), (4, &b"ping"[..]));

            // The first send is at one worker: on Windows, the pipe joins its port. The next send
            // starts at the other worker and waits there, because the peer reads nothing yet and
            // the pipe holds less than its bytes. So it ends at that worker, not at the port that
            // holds the pipe.
            let first = thread::current().id();
            let (sent, _lease) = writer.send(Lease::from(b"first".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 5);
            let first_blocked = away_from(first).await;
            let home = thread::current().id();
            let send = writer.send(Lease::from(alloc::vec![7; 2 << 20])).unwrap();
            drop(first_blocked);
            drop(leave().await);
            steps.send("sending").unwrap();
            let (output, _) = elsewhere(home, send).await;
            let sent = output.unwrap().0.unwrap();
            let mut regions = Regions::with_capacity(2);
            regions.push(Lease::from(b"po".to_vec()));
            regions.push(Lease::from(b"ng".to_vec()));
            assert_eq!(writer.send_vectored(regions).unwrap().await.unwrap().0.unwrap(), 4);
            let all = writer.send_all(Lease::from(alloc::vec![8; 1 << 20])).unwrap();
            assert_eq!(all.await.unwrap().0.unwrap(), 1 << 20);
            writer.close().unwrap().await.unwrap();
            reader.close().unwrap().await.unwrap();
            sent
        })
        .unwrap();
    assert_eq!(step.recv().unwrap(), "receiving");
    peer_write.write_all(b"ping").unwrap();
    assert_eq!(step.recv().unwrap(), "sending");
    // The read ends at the close of the writer.
    let mut bytes = Vec::new();
    peer_read.read_to_end(&mut bytes).unwrap();
    let sent = task.join_blocking().unwrap();
    assert!(sent > 0);
    let (first, rest) = bytes.split_at(5);
    let (sent_bytes, rest) = rest.split_at(sent);
    assert_eq!(first, b"first");
    assert!(sent_bytes.iter().all(|&byte| byte == 7));
    let (pong, all) = rest.split_at(4);
    assert_eq!(pong, b"pong");
    assert!(all.len() == 1 << 20 && all.iter().all(|&byte| byte == 8));
}

/// On IOCP, when the port of a worker cannot wait for the event of a send on a socket of
/// the port of the other worker, it keeps the send and looks at its event at each turn. The send
/// waits while the peer reads nothing, the worker runs its timers meanwhile, and the send then ends
/// with each byte, with no abort of the connection: the next send works.
#[cfg(target_os = "windows")]
#[test]
fn a_send_whose_event_the_port_cannot_wait_for_ends_with_its_count_and_no_abort() {
    const LEN: usize = 1 << 20;
    let config = Config::new()
        .backend(Backend::Iocp)
        .delivery(crate::driver::Delivery::Controlled);
    let runtime = Runtime::builder().movable_workers(2).driver(config).build().unwrap();
    let listener = net::TcpListener::bind(loopback()).unwrap();
    let address = listener.local_addr().unwrap();
    let (steps, step) = mpsc::channel::<&'static str>();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let options = TcpOptions {
                send_buffer: Some(0),
                ..TcpOptions::default()
            };
            let mut stream = TcpStream::connect(address, options).unwrap().await.unwrap().unwrap();
            // The first send joins the socket to the port of this worker.
            let first = thread::current().id();
            let (sent, _lease) = stream.send(Lease::from(b"first".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 5);
            let blocked = away_from(first).await;
            task::with_driver((), |driver, ()| driver.control().unwrap().fail_next_association()).unwrap();
            let mut send = stream.send(Lease::from(alloc::vec![7; LEN])).unwrap();
            assert!(poll_once(&mut send).await.is_pending(), "the send did not wait");
            wake_after(Duration::from_millis(20)).await;
            assert!(
                poll_once(&mut send).await.is_pending(),
                "the send ended before the peer read"
            );
            steps.send("waiting").unwrap();
            let (sent, _lease) = send.await.unwrap();
            let next = stream.send(Lease::from(b"next".to_vec())).unwrap().await.unwrap().0;
            drop(blocked);
            (sent.unwrap(), next.unwrap())
        })
        .unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    assert_eq!(step.recv().unwrap(), "waiting");
    let mut bytes = alloc::vec![0; 5 + LEN + 4];
    peer.read_exact(&mut bytes).unwrap();
    let sent = task.join_blocking().unwrap();
    assert_eq!(sent, (LEN, 4));
    let (first, rest) = bytes.split_at(5);
    let (body, next) = rest.split_at(LEN);
    assert_eq!((first, next), (&b"first"[..], &b"next"[..]));
    assert!(body.iter().all(|&byte| byte == 7));
}

/// On a movable task: as
/// `a_local_udp_socket_keeps_its_polled_receive_and_send_between_polls`, and the receive that
/// waits ends after the task moved to the other worker.
fn a_movable_udp_socket_keeps_its_polled_receive_and_send_between_polls(backend: Backend) {
    let runtime = runtime(backend);
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let mut socket = UdpSocket::bind(loopback(), UdpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let own = socket.local_addr();
            let home = thread::current().id();
            let mut spare = Some(buffer(64));
            let polled = poll_fn(|cx| Poll::Ready(socket.poll_recv_from(cx, &mut spare))).await;
            assert!(polled.is_pending());
            assert_eq!(spare.is_some(), cfg!(unix), "only an operation waits with the buffer");
            drop(leave().await);
            assert_ne!(thread::current().id(), home, "the task moved");
            let mut batch = Datagrams::with_capacity(2);
            for bytes in [b"one", b"two"] {
                batch.push(Datagram::new(Lease::from(bytes.to_vec()), own));
            }
            let sent = poll_fn(|cx| socket.poll_send_batch(cx, &mut batch)).await.unwrap();
            assert_eq!((sent.unwrap(), batch.len()), (2, 2));
            for expected in [&b"one"[..], b"two"] {
                let (received, bytes) = poll_fn(|cx| socket.poll_recv_from(cx, &mut spare)).await.unwrap();
                assert_eq!((received.unwrap().source, bytes.bytes()), (own, expected));
                spare = Some(buffer(64));
            }
            socket.close().unwrap().await.unwrap();
        })
        .unwrap();
    assert!(matches!(task.join_blocking(), Ok(())));
}

/// Each call of a movable UDP socket runs while its task moves, with the outcome of the local
/// type. The receive starts at one worker and ends on the other one, with the source of the
/// datagram, while the peer of the standard library sends only after the task moved. A send, a
/// batch, and the halves then run on the other worker, and a datagram longer than its buffer gives
/// its truncation.
fn a_movable_udp_socket_runs_each_call_while_its_task_moves(backend: Backend) {
    let runtime = runtime(backend);
    let peer = net::UdpSocket::bind(loopback()).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let peer_address = peer.local_addr().unwrap();
    let (bound, address) = mpsc::channel::<SocketAddr>();
    let (steps, step) = mpsc::channel::<&'static str>();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let options = UdpOptions {
                metadata: true,
                ..UdpOptions::default()
            };
            let mut socket = UdpSocket::bind(loopback(), options).unwrap().await.unwrap().unwrap();
            let own = socket.local_addr();
            bound.send(own).unwrap();
            let home = thread::current().id();
            let mut receive = socket.recv_from(buffer(64)).unwrap();
            let blocked = leave().await;
            assert!(poll_once(&mut receive).await.is_pending());
            drop(blocked);
            steps.send("receiving").unwrap();
            let (output, _) = elsewhere(home, receive).await;
            let (received, bytes) = output.unwrap();
            let received = received.unwrap();
            assert_eq!(
                (received.len, received.source, received.truncated, bytes.bytes()),
                (4, peer_address, false, &b"ping"[..])
            );

            let pong = Datagram::new(Lease::from(b"pong".to_vec()), peer_address);
            assert_eq!(socket.send_to(pong).unwrap().await.unwrap().0.unwrap(), 1);
            let mut batch = Datagrams::with_capacity(2);
            batch.push(Datagram::new(Lease::from(b"one".to_vec()), peer_address));
            batch.push(Datagram::new(Lease::from(b"two".to_vec()), peer_address));
            assert_eq!(socket.send_batch(batch).unwrap().await.unwrap().0.unwrap(), 2);

            let (mut read, mut write) = socket.split();
            let echo = Datagram::new(Lease::from(b"self".to_vec()), own);
            assert_eq!(write.send_to(echo).unwrap().await.unwrap().0.unwrap(), 1);
            let (received, bytes) = read.recv_from(buffer(64)).unwrap().await.unwrap();
            assert_eq!((received.unwrap().source, bytes.bytes()), (own, &b"self"[..]));

            steps.send("truncating").unwrap();
            let (received, bytes) = socket.recv_from(buffer(8)).unwrap().await.unwrap();
            let received = received.unwrap();
            assert_eq!(
                (received.len, received.truncated, bytes.bytes()),
                (8, true, &b"longer t"[..])
            );
            socket.close().unwrap().await.unwrap();
        })
        .unwrap();
    let address = address.recv().unwrap();
    assert_eq!(step.recv().unwrap(), "receiving");
    peer.send_to(b"ping", address).unwrap();
    let mut datagram = [0; 16];
    for expected in [&b"pong"[..], b"one", b"two"] {
        let (len, source) = peer.recv_from(&mut datagram).unwrap();
        assert_eq!((&datagram[..len], source), (expected, address));
    }
    assert_eq!(step.recv().unwrap(), "truncating");
    peer.send_to(b"longer than eight", address).unwrap();
    assert_matches!(task.join_blocking(), Ok(()));
}

/// A datagram that a dropped receive took goes to the next receive on the other worker, with its
/// source and with the truncation rule of the buffer of that receive. The end of the first receive
/// is the only wake of the task, which does not take its result.
fn a_datagram_of_a_dropped_receive_goes_to_the_next_receive_on_another_worker(backend: Backend) {
    let runtime = runtime(backend);
    let peer = net::UdpSocket::bind(loopback()).unwrap();
    let peer_address = peer.local_addr().unwrap();
    let (bound, address) = mpsc::channel::<SocketAddr>();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let mut socket = UdpSocket::bind(loopback(), UdpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let home = thread::current().id();
            let own = socket.local_addr();
            let mut first = socket.recv_from(buffer(64)).unwrap();
            assert!(poll_once(&mut first).await.is_pending());
            bound.send(own).unwrap();
            next_wake().await;
            drop(first);
            let blocked = away_from(home).await;
            let (received, bytes) = socket.recv_from(buffer(4)).unwrap().await.unwrap();
            drop(blocked);
            let received = received.unwrap();
            (
                received.len,
                received.source,
                received.truncated,
                bytes.bytes().to_vec(),
            )
        })
        .unwrap();
    peer.send_to(b"datagram", address.recv().unwrap()).unwrap();
    assert_matches!(
        task.join_blocking(),
        Ok((4, source, true, bytes)) if source == peer_address && bytes == b"data"
    );
}

/// A directory beside the test binary, on the file system of the build, which the test removes.
fn scratch(name: &str, backend: Backend) -> std::path::PathBuf {
    let mut path = std::env::current_exe().unwrap();
    path.pop();
    path.push(alloc::format!(
        "rsasync-movable-{name}-{}-{backend:?}",
        std::process::id()
    ));
    drop(std::fs::remove_dir_all(&path));
    std::fs::create_dir_all(&path).unwrap();
    path
}

/// Gives the output of `future`, which must end within 10 s, also while another worker is blocked.
async fn within<F: Future + Unpin>(mut future: F) -> F::Output {
    let start = Instant::now();
    loop {
        if let Poll::Ready(output) = poll_once(&mut future).await {
            return output;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "the operation did not end at the driver of this worker"
        );
        wake_after(Duration::from_millis(10)).await;
    }
}

/// Each call of a movable file and directory runs while its task moves, with the
/// outcome of the local types. A write starts at the worker of the open and ends on the other
/// worker. The home test: while the worker of the open stays blocked, a write and a read of the
/// file on the other worker end, because each operation runs at the driver of the worker that
/// starts it. A file whose operations need the driver of its open fails it. A write with no cache
/// inside the length of a file goes to the device, so its call waits in the system: on IOCP, the
/// file is on the port of the worker of its first operation, and that write on the other worker
/// ends at the event of its call.
fn a_movable_file_runs_each_call_while_its_task_moves(backend: Backend) {
    // A multiple of the alignment of direct I/O of each system.
    const DIRECT: usize = 1 << 20;
    let runtime = runtime(backend);
    let directory = scratch("file", backend);
    let path = directory.join("data");
    // The bytes of the file are on the device, so a write inside its length waits for no flush.
    let direct_path = directory.join("direct");
    let direct = std::fs::File::create(&direct_path).unwrap();
    direct.set_len(4 * DIRECT as u64).unwrap();
    direct.sync_all().unwrap();
    drop(direct);
    let budget = crate::capacity::Budget::new(core::num::NonZeroU64::new(2 * DIRECT as u64).unwrap());
    let layout = core::alloc::Layout::from_size_align(DIRECT, 1 << 16).unwrap();
    let mut pool = Pool::new(&budget, core::num::NonZeroU32::new(1).unwrap(), layout).unwrap();
    let mut loan = WriteLoan::new(pool.acquire().unwrap());
    loan.fill_from(&alloc::vec![9; DIRECT]);
    let lease = Lease::from(loan.into_inner());
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let options = OpenOptions::new().read(true).write(true).create(true);
            let file = File::open(&path, options).unwrap().await.unwrap().unwrap();
            let options = OpenOptions::new().write(true).cache(Cache::Direct);
            let direct = File::open(&direct_path, options).unwrap().await.unwrap().unwrap();
            let alignment = direct.alignment().unwrap();
            assert!((1_u32 << 16).is_multiple_of(alignment.memory().max(alignment.offset())));
            // The first call of the file with no cache runs at this worker.
            let (written, lease) = direct.write_at(lease, 0, WriteMode::Plain).unwrap().await.unwrap();
            assert_eq!(written.unwrap(), DIRECT);
            let home = thread::current().id();
            let write = file
                .write_at(Lease::from(b"hello world".to_vec()), 0, WriteMode::Plain)
                .unwrap();
            let blocked = leave().await;
            let (written, _) = within(direct.write_at(lease, DIRECT as u64, WriteMode::Plain).unwrap())
                .await
                .unwrap();
            assert_eq!(written.unwrap(), DIRECT);
            direct.close().unwrap().await.unwrap();
            let moved = Lease::from(b"moved".to_vec());
            let (written, _) = within(file.write_at(moved, 100, WriteMode::Plain).unwrap())
                .await
                .unwrap();
            assert_eq!(written.unwrap(), 5);
            let (read, bytes) = within(file.read_at(buffer(5), 100).unwrap()).await.unwrap();
            assert_eq!((read.unwrap(), bytes.bytes()), (5, &b"moved"[..]));
            drop(blocked);
            let (output, _) = elsewhere(home, write).await;
            assert_eq!(output.unwrap().0.unwrap(), 11);

            let (read, bytes) = file.read_exact_at(buffer(5), 0).unwrap().await.unwrap();
            assert_eq!((read.is_ok(), bytes.bytes()), (true, &b"hello"[..]));
            let mut buffers = crate::driver::Buffers::with_capacity(2);
            buffers.push(buffer(5));
            buffers.push(buffer(6));
            let (read, buffers) = file.read_vectored_at(buffers, 0).unwrap().await.unwrap();
            assert_eq!(read.unwrap(), 11);
            let buffers = buffers.into_buffers();
            assert_eq!(
                (buffers[0].bytes(), buffers[1].bytes()),
                (&b"hello"[..], &b" world"[..])
            );
            let mut regions = Regions::with_capacity(2);
            regions.push(Lease::from(b"ab".to_vec()));
            regions.push(Lease::from(b"cd".to_vec()));
            let (written, _) = file
                .write_vectored_at(regions, 200, WriteMode::Plain)
                .unwrap()
                .await
                .unwrap();
            assert_eq!(written.unwrap(), 4);
            assert_eq!(file.len().unwrap().await.unwrap().unwrap(), 204);
            file.set_len(300).unwrap().await.unwrap().unwrap();
            file.allocate(0, 4096, Length::Keep).unwrap().await.unwrap().unwrap();
            file.allocate(300, 4096, Length::Extend)
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            assert_eq!(file.len().unwrap().await.unwrap().unwrap(), 4396);
            file.punch_hole(0, 4096).unwrap().await.unwrap().unwrap();
            file.sync(SyncMode::Data).unwrap().await.unwrap().unwrap();
            file.close().unwrap().await.unwrap();

            let renamed = path.with_file_name("renamed");
            super::rename(&path, &renamed).unwrap().await.unwrap().unwrap();
            let parent = Directory::open(renamed.parent().unwrap())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            parent.sync().unwrap().await.unwrap().unwrap();
            parent.close().unwrap().await.unwrap();
            super::unlink(&renamed).unwrap().await.unwrap().unwrap();
            assert!(!renamed.exists(), "the unlink left the name");
        })
        .unwrap();
    assert_matches!(task.join_blocking(), Ok(()));
    std::fs::remove_dir_all(&directory).unwrap();
}

/// The close of a movable file on the other worker waits for a write whose future dropped at the
/// worker of the open, and that worker is blocked, so the close waits until it runs again. A write
/// whose future the task forgot does not stop the close: its terminal event ends its count. After
/// the close, the file holds each byte of both writes.
#[expect(clippy::mem_forget, reason = "the test forgets a future, as a caller can")]
fn the_close_of_a_movable_file_waits_for_the_operations_of_each_home(backend: Backend) {
    const LEN: usize = 1 << 20;
    let runtime = runtime(backend);
    let directory = scratch("close", backend);
    let path = directory.join("data");
    let task_path = path.clone();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let options = OpenOptions::new().write(true).create(true);
            let file = File::open(&task_path, options).unwrap().await.unwrap().unwrap();
            drop(
                file.write_at(Lease::from(alloc::vec![7; LEN]), 0, WriteMode::Plain)
                    .unwrap(),
            );
            let blocked = leave().await;
            let forgotten = Lease::from(alloc::vec![8; LEN]);
            mem::forget(file.write_at(forgotten, LEN as u64, WriteMode::Plain).unwrap());
            let mut close = file.close().unwrap();
            assert!(
                poll_once(&mut close).await.is_pending(),
                "the close ended before the write of the blocked worker"
            );
            drop(blocked);
            within(close).await.unwrap();
        })
        .unwrap();
    assert_matches!(task.join_blocking(), Ok(()));
    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(bytes.len(), 2 * LEN);
    assert!(
        bytes[..LEN].iter().all(|&byte| byte == 7) && bytes[LEN..].iter().all(|&byte| byte == 8),
        "the close came before the end of a write"
    );
    std::fs::remove_dir_all(&directory).unwrap();
}

/// On macOS and Windows, a preallocation runs alone on its movable file. It waits for a write
/// that runs at another home, and a write that starts after it waits until it ends. The worker of
/// the first write stays blocked, so that write runs until the block ends, while the preallocation
/// and the second write wait on the other worker, which turns its driver.
#[cfg(any(target_os = "macos", target_os = "windows"))]
fn a_preallocation_waits_for_a_write_of_another_home_and_holds_back_the_next_write(backend: Backend) {
    const LEN: u64 = 1 << 20;
    let runtime = runtime(backend);
    let directory = scratch("alone", backend);
    let path = directory.join("data");
    let task_path = path.clone();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let options = OpenOptions::new().write(true).create(true);
            let file = File::open(&task_path, options).unwrap().await.unwrap().unwrap();
            let first = file
                .write_at(Lease::from(b"first".to_vec()), 0, WriteMode::Plain)
                .unwrap();
            let blocked = leave().await;
            let mut allocate = file.allocate(0, LEN, Length::Extend).unwrap();
            let mut second = file
                .write_at(Lease::from(b"second".to_vec()), 8, WriteMode::Plain)
                .unwrap();
            wake_after(Duration::from_millis(100)).await;
            assert!(
                poll_once(&mut allocate).await.is_pending(),
                "the preallocation ran beside a write of another home"
            );
            assert!(
                poll_once(&mut second).await.is_pending(),
                "a write ran beside a waiting preallocation"
            );
            drop(blocked);
            let (written, _) = within(first).await.unwrap();
            assert_eq!(written.unwrap(), 5);
            within(allocate).await.unwrap().unwrap();
            let (written, _) = within(second).await.unwrap();
            assert_eq!(written.unwrap(), 6);
            file.close().unwrap().await.unwrap();
        })
        .unwrap();
    assert_matches!(task.join_blocking(), Ok(()));
    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(bytes.len() as u64, LEN);
    assert_eq!((&bytes[..5], &bytes[8..14]), (&b"first"[..], &b"second"[..]));
    std::fs::remove_dir_all(&directory).unwrap();
}

#[cfg(unix)]
// `kill` of the C library, and `syscall` on Linux, for `pidfd_open`.
#[expect(unsafe_code, reason = "the C library gives these functions")]
unsafe extern "C" {
    fn kill(pid: core::ffi::c_int, signal: core::ffi::c_int) -> core::ffi::c_int;
    #[cfg(linux_kernel)]
    fn syscall(number: core::ffi::c_long, ...) -> core::ffi::c_long;
}

/// Whether the process `pid` exists, also as a zombie: `kill` with no signal.
#[cfg(unix)]
#[expect(unsafe_code, reason = "kill names no memory")]
fn exists(pid: u32) -> bool {
    // SAFETY: `kill` names no memory.
    unsafe { kill(pid.cast_signed(), 0) == 0 }
}

/// Whether the process `pid` runs.
#[cfg(target_os = "windows")]
fn exists(pid: u32) -> bool {
    !crate::driver::tests::ends(pid, 0, false)
}

/// The command of a child of the test `case` that runs `role`: `line` writes the first line of its
/// input to its error stream and ends with 3, `exit` ends with 3 after its input ends, `sleep`
/// waits, and `tree` starts a grandchild that waits. It is a shell on Linux and macOS, and on
/// Windows the test binary again, which runs the role at the start of the test
/// (`driver::tests::run_role`).
#[cfg_attr(
    unix,
    expect(unused_variables, reason = "only a child of Windows runs the test again")
)]
fn child(backend: Backend, case: &str, role: &str) -> Command {
    cfg_select! {
        unix => {
            let script = match role {
                "line" => "read line; echo \"$line\" >&2; exit 3",
                "exit" => "cat > /dev/null; exit 3",
                "sleep" => "exec sleep 30",
                _ => "sleep 30 & wait",
            };
            let mut command = Command::new("/bin/sh");
            command.args(["-c", script]);
            command
        }
        _ => {
            let module = if backend == Backend::Iocp { "iocp" } else { "io_ring" };
            crate::driver::tests::role(&alloc::format!("movable::tests::{module}::{case}"), role)
        }
    }
}

/// Whether `status` is the status of a killed child: `SIGKILL`, and on Windows the exit code 1.
fn killed(status: std::process::ExitStatus) -> bool {
    cfg_select! {
        unix => std::os::unix::process::ExitStatusExt::signal(&status) == Some(9),
        _ => status.code() == Some(1),
    }
}

/// A pipe budget refusal after launch must leave the caller its kept child and its exit status.
fn a_movable_pipe_budget_refusal_preserves_the_running_child(backend: Backend) {
    #[cfg(target_os = "windows")]
    crate::driver::tests::run_role();
    let budget = crate::capacity::Budget::new(NonZeroU64::new(crate::runtime::DEFAULT_BUDGET).unwrap());
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .budget(budget.clone())
        .build()
        .unwrap();
    runtime
        .block_on(async {
            let mut command = child(
                backend,
                "a_movable_pipe_budget_refusal_preserves_the_running_child",
                "exit",
            );
            command.stdin(Stdio::piped());
            let mut spawn = Child::spawn(command, ChildOptions::new()).unwrap();
            let mut child = poll_fn(|cx| {
                let _held = budget.reserve(budget.available()).unwrap();
                Pin::new(&mut spawn).poll(cx)
            })
            .await
            .unwrap()
            .expect("the child already started");
            assert_eq!(child.stdin.take().unwrap().unwrap_err().reason(), Reason::Budget);
            assert!(child.stdout.is_none() && child.stderr.is_none());
            assert_eq!(child.wait().await.unwrap().unwrap().code(), Some(3));
        })
        .unwrap();
    assert!(!runtime.shutdown().expired());
    assert_eq!(budget.available(), budget.bound());
}

/// Each call of a movable child runs while its task moves, with the outcome of the local
/// type. The home of each child is the worker that spawns it. The wait starts there and gives the
/// status on the other worker, while the pipe ends of the child move with the task. Each kill
/// runs on the other worker while the home is blocked, so it needs no turn of the home.
fn a_movable_child_runs_each_call_while_its_task_moves(backend: Backend) {
    const CASE: &str = "a_movable_child_runs_each_call_while_its_task_moves";
    #[cfg(target_os = "windows")]
    crate::driver::tests::run_role();
    let runtime = runtime(backend);
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let home = thread::current().id();
            let mut command = child(backend, CASE, "line");
            command.stdin(Stdio::piped()).stderr(Stdio::piped());
            let spawn = Child::spawn(command, ChildOptions::new()).unwrap();
            let mut line = spawn.await.unwrap().unwrap();
            let mut stdin = line.stdin.take().unwrap().unwrap();
            let mut stderr = line.stderr.take().unwrap().unwrap();
            let mut wait = line.wait();
            let blocked = away_from(home).await;
            assert!(poll_once(&mut wait).await.is_pending());
            let (sent, _lease) = stdin.send(Lease::from(b"moved\n".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 6);
            let (received, bytes) = stderr.recv(buffer(64)).unwrap().await.unwrap();
            assert_eq!((received.unwrap(), bytes.bytes()), (6, &b"moved\n"[..]));
            drop(blocked);
            let (status, _) = elsewhere(home, wait).await;
            assert_eq!(status.unwrap().unwrap().code(), Some(3));
            stdin.close().unwrap().await.unwrap();
            stderr.close().unwrap().await.unwrap();

            let home = thread::current().id();
            let mut alone = Child::spawn(child(backend, CASE, "sleep"), ChildOptions::new())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let spawn = Child::spawn(child(backend, CASE, "tree"), ChildOptions::new().tree(Tree::New)).unwrap();
            let mut tree = spawn.await.unwrap().unwrap();
            let blocked = away_from(home).await;
            assert_matches!(alone.kill_tree(), Err(SignalChildError::NoTree));
            #[cfg(unix)]
            assert_matches!(alone.signal_tree(Signal::TERMINATE), Err(SignalChildError::NoTree));
            alone.kill().unwrap();
            tree.kill_tree().unwrap();
            drop(blocked);
            for child in [&mut alone, &mut tree] {
                assert!(killed(child.wait().await.unwrap().unwrap()));
            }
            assert_matches!(alone.kill(), Err(SignalChildError::Reaped));
            #[cfg(unix)]
            assert_matches!(alone.signal(Signal::TERMINATE), Err(SignalChildError::Reaped));
        })
        .unwrap();
    assert_matches!(task.join_blocking(), Ok(()));
}

/// A movable task adopts a child that it started, on Linux the process descriptor of one,
/// and on Windows the process handle of one, and each one gives its status on the other worker. A
/// close of a child with `End::Kill` kills it at its home, which then reaps it, also while the task
/// runs on the other worker.
fn a_movable_task_adopts_children_and_closes_one_by_its_end_policy(backend: Backend) {
    const CASE: &str = "a_movable_task_adopts_children_and_closes_one_by_its_end_policy";
    #[cfg(target_os = "windows")]
    crate::driver::tests::run_role();
    let runtime = runtime(backend);
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let home = thread::current().id();
            let mut command = child(backend, CASE, "exit");
            command.stdin(Stdio::piped());
            let started = command.spawn().unwrap();
            let mut adopted = Child::adopt(started, ChildOptions::new()).unwrap();
            let stdin = adopted.stdin.take().unwrap().unwrap();
            let blocked = away_from(home).await;
            // The close of the input ends the read of the child.
            stdin.close().unwrap().await.unwrap();
            drop(blocked);
            let (status, _) = elsewhere(home, adopted.wait()).await;
            assert_eq!(status.unwrap().unwrap().code(), Some(3));

            #[cfg(linux_kernel)]
            {
                #[expect(
                    clippy::zombie_processes,
                    reason = "the driver reaps the child through its process descriptor"
                )]
                let started = Command::new("sleep").arg("30").spawn().unwrap();
                // SAFETY: `pidfd_open` names no memory.
                #[expect(unsafe_code, reason = "pidfd_open names no memory")]
                let fd = unsafe { syscall(434, started.id(), 0_u32) };
                // SAFETY: the kernel gave a new descriptor that nothing else owns.
                #[expect(unsafe_code, reason = "the descriptor is new")]
                let process = unsafe { std::os::fd::FromRawFd::from_raw_fd(i32::try_from(fd).unwrap()) };
                let home = thread::current().id();
                let mut adopted = Child::adopt_pidfd(process, ChildOptions::new()).unwrap();
                let blocked = away_from(home).await;
                adopted.kill().unwrap();
                drop(blocked);
                let (status, _) = elsewhere(home, adopted.wait()).await;
                assert!(killed(status.unwrap().unwrap()));
            }
            #[cfg(target_os = "windows")]
            {
                let started = child(backend, CASE, "sleep").spawn().unwrap();
                let home = thread::current().id();
                let mut adopted = Child::adopt_process(OwnedHandle::from(started), None, End::Keep).unwrap();
                let blocked = away_from(home).await;
                adopted.kill().unwrap();
                drop(blocked);
                let (status, _) = elsewhere(home, adopted.wait()).await;
                assert!(killed(status.unwrap().unwrap()));
            }

            let options = ChildOptions::new().end(End::Kill);
            let closed = Child::spawn(child(backend, CASE, "sleep"), options)
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let pid = closed.id();
            let blocked = away_from(thread::current().id()).await;
            closed.close();
            drop(blocked);
            pid
        })
        .unwrap();
    let pid = task.join_blocking().unwrap();
    // The home kills and reaps the child, so its process ID ends.
    assert!(wait_until(|| !exists(pid)), "the closed child still exists");
}

#[cfg(unix)]
// `raise` of the C library.
#[expect(unsafe_code, reason = "the C library gives this function")]
unsafe extern "C" {
    fn raise(signal: core::ffi::c_int) -> core::ffi::c_int;
}

/// Registers a stream of `signal` at the worker of this poll, starts its receive there, and moves
/// to the other worker. It then calls `receiving`, and gives whether the stream reported the signal
/// on the other worker.
async fn signal_reports_elsewhere(signal: Signal, receiving: impl FnOnce()) -> bool {
    let mut stream = super::signal(signal, Escalation::Never).unwrap();
    let home = thread::current().id();
    let mut receive = stream.recv();
    let blocked = leave().await;
    assert!(poll_once(&mut receive).await.is_pending());
    drop(blocked);
    receiving();
    elsewhere(home, receive).await.0.is_ok()
}

/// A signal stream of a movable task reports on the other worker, while the worker that
/// registered it is its home. The wait starts at that worker, the task moves, and the test thread
/// raises the signal only then: its handler writes the wake descriptor of the home, and the turn of
/// the home wakes the task. `SIGWINCH` ends no process by default.
#[cfg(unix)]
#[expect(unsafe_code, reason = "raise names no memory")]
fn a_movable_signal_stream_reports_on_the_other_worker(backend: Backend) {
    let runtime = runtime(backend);
    let (steps, step) = mpsc::channel::<&'static str>();
    let receiving = move || steps.send("receiving").unwrap();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(signal_reports_elsewhere(Signal::WINDOW_CHANGE, receiving))
        .unwrap();
    assert_eq!(step.recv().unwrap(), "receiving");
    // SAFETY: `raise` names no memory.
    assert_eq!(unsafe { raise(Signal::WINDOW_CHANGE.as_raw()) }, 0);
    assert_matches!(task.join_blocking(), Ok(true));
}

/// A signal stream of a movable task reports a console control event on the other worker,
/// while the worker that registered it is its home. A console control event reaches each process of
/// a process group, so the stream is in a child that leads a group of its own: the test binary
/// again, which runs the movable task and ends with 0 when its stream reported the Ctrl-Break.
#[cfg(target_os = "windows")]
fn a_movable_signal_stream_reports_on_the_other_worker(backend: Backend) {
    use std::io::BufRead as _;
    use std::os::windows::process::CommandExt as _;
    const CASE: &str = "a_movable_signal_stream_reports_on_the_other_worker";
    if std::env::var(crate::driver::tests::ROLE).as_deref() == Ok("stream") {
        let runtime = runtime(backend);
        let receiving = || std::println!("receiving");
        let task = runtime
            .handle()
            .unwrap()
            .spawn_movable(signal_reports_elsewhere(Signal::BREAK, receiving))
            .unwrap();
        let reported = matches!(task.join_blocking(), Ok(true));
        std::process::exit(i32::from(!reported));
    }
    crate::driver::tests::console();
    let mut command = child(backend, CASE, "stream");
    command
        .stdout(Stdio::piped())
        .creation_flags(crate::driver::tests::CREATE_NEW_PROCESS_GROUP);
    let mut started = command.spawn().unwrap();
    let mut lines = std::io::BufReader::new(started.stdout.take().unwrap()).lines();
    assert!(
        lines.any(|line| line.is_ok_and(|line| line == "receiving")),
        "the stream of the child waits on the other worker"
    );
    crate::driver::tests::send_break(started.id());
    assert!(
        crate::driver::tests::ends(started.id(), 10_000, false),
        "the child ends after the event"
    );
    assert!(
        started.wait().unwrap().success(),
        "the stream reported on the other worker"
    );
}

/// A receive and a send of one stream wait at one home at one time, and each one ends when its
/// direction is ready: the receive at the byte of the peer, while the send still waits, and the
/// send when the peer reads. On epoll, both wait in the one registration of the socket in the
/// poller of their home, so a registration that kept only the later wait would leave the receive
/// waiting. The runtime has one worker, so both operations have one home. The peer reads nothing,
/// so the sends fill the socket buffers until one send makes no progress for 200 ms, as in the
/// `fill` of the driver tests.
#[cfg(unix)]
fn a_receive_and_a_send_of_one_stream_wait_at_one_home_and_each_one_ends(backend: Backend) {
    const REGION: usize = 4 << 20;
    // More bytes than the buffers of a loopback connection hold.
    const REGIONS_MAX: usize = 64;
    let runtime = Runtime::builder()
        .movable_workers(1)
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    let (address, addressed) = mpsc::channel();
    let (waits, waiting) = mpsc::channel();
    let (receives, received) = mpsc::channel();
    let server = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move {
            let clock = crate::clock::NativeClock::new(crate::time::Suspend::Pauses).unwrap();
            let (_listener, mut stream) = accepted(address).await;
            let (mut read, mut write) = stream.split();
            let mut receive = read.recv(buffer(1)).unwrap();
            assert!(poll_once(&mut receive).await.is_pending());
            let mut sent = 0;
            let send = 'fill: {
                for _ in 0..REGIONS_MAX {
                    let mut send = write.send(Lease::from(alloc::vec![7; REGION])).unwrap();
                    let later = clock.now().checked_add(Duration::from_millis(200)).unwrap();
                    let mut timer = task::timer(crate::time::Deadline::at(later)).unwrap();
                    let ended = poll_fn(|cx| match Pin::new(&mut send).poll(cx) {
                        Poll::Ready(output) => Poll::Ready(Some(output)),
                        Poll::Pending => Pin::new(&mut timer).poll(cx).map(|_| None),
                    })
                    .await;
                    match ended {
                        Some(output) => sent += output.unwrap().0.unwrap(),
                        None => break 'fill send,
                    }
                }
                panic!("the socket took {REGIONS_MAX} sends of 4 MiB while its peer did not read");
            };
            waits.send(()).unwrap();
            let (count, byte) = receive.await.unwrap();
            assert_eq!((count.unwrap(), byte.bytes()), (1, &b"x"[..]));
            receives.send(()).unwrap();
            let (count, _lease) = send.await.unwrap();
            sent + count.unwrap()
        })
        .unwrap();
    let mut client = client(&addressed);
    waiting.recv().unwrap();
    client.write_all(b"x").unwrap();
    received
        .recv_timeout(Duration::from_secs(10))
        .expect("the receive ends while the send waits");
    let mut read = 0;
    let mut chunk = alloc::vec![0; 1 << 16];
    loop {
        match client.read(&mut chunk).unwrap() {
            0 => break,
            count => read += count,
        }
    }
    let sent = server.join_blocking().unwrap();
    assert_eq!(read, sent, "the peer reads each byte that went");
}

/// The socket of a movable stream charges the one budget of the runtime, on each worker: with the
/// budget held, a connect gives `OutOfMemory` and closes its socket, and after the release the
/// next connect works. A worker with a budget of its own would admit the connect.
fn the_socket_of_a_movable_stream_charges_the_one_budget_of_the_runtime(backend: Backend) {
    let budget = crate::capacity::Budget::new(NonZeroU64::new(crate::runtime::DEFAULT_BUDGET).unwrap());
    let runtime = Runtime::builder()
        .movable_workers(2)
        .driver(Config::new().backend(backend))
        .budget(budget.clone())
        .build()
        .unwrap();
    let listener = net::TcpListener::bind(loopback()).unwrap();
    let address = listener.local_addr().unwrap();
    let handle = runtime.handle().unwrap();
    for held in [true, false] {
        let (go, wait) = mpsc::channel::<()>();
        let task = handle
            .spawn_movable(async move {
                wait.recv().unwrap();
                TcpStream::connect(address, TcpOptions::default())
                    .unwrap()
                    .await
                    .unwrap()
                    .map(drop)
                    .map_err(|error| error.kind())
            })
            .unwrap();
        // The spawn charged the task, so only the charge of the socket is left to take.
        let drained = held.then(|| budget.reserve(budget.available()).unwrap());
        go.send(()).unwrap();
        let (_peer, _) = listener.accept().unwrap();
        let connected = task.join_blocking();
        drop(drained);
        let expected = if held {
            Err(std::io::ErrorKind::OutOfMemory)
        } else {
            Ok(())
        };
        assert_matches!(connected, Ok(result) if result == expected);
    }

    // A send after a vectored send whose future dropped needs the memory of a chain, which the budget
    // charges too: with the budget held, it refuses with `Reason::Budget` and gives its lease back.
    // The dropped send is vectored, because it is an operation that the direction keeps.
    let (go, wait) = mpsc::channel::<()>();
    let (charged, wait_charge) = mpsc::channel::<()>();
    let task = handle
        .spawn_movable(async move {
            let mut stream = TcpStream::connect(address, TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            drop(stream.send_vectored(regions(b"first")).unwrap());
            charged.send(()).unwrap();
            wait.recv().unwrap();
            let refused = stream.send(Lease::from(b"next".to_vec())).unwrap_err().reason();
            // A close takes a chain too, so the drop ends the stream.
            drop(stream);
            refused
        })
        .unwrap();
    let (_peer, _) = listener.accept().unwrap();
    wait_charge.recv().unwrap();
    let drained = budget.reserve(budget.available()).unwrap();
    go.send(()).unwrap();
    let refused = task.join_blocking();
    drop(drained);
    assert_matches!(refused, Ok(Reason::Budget));
}

/// A service with its most connections loses no client and gets no error: the accept waits, and it ends when
/// a connection closes, also one of another worker and of the other mode.
fn an_accept_waits_until_a_connection_of_another_worker_closes(backend: Backend) {
    let runtime = Runtime::builder()
        .local_workers(1)
        .movable_workers(1)
        .driver(Config::new().backend(backend))
        .connections(core::num::NonZeroU32::MIN)
        .build()
        .unwrap();
    assert_eq!(runtime.report().connections(), 1);
    let mut handle = runtime.handle().unwrap();
    // At each step of its channel, the server accepts a connection or closes the one that it has.
    macro_rules! server {
        ($listener:ty, $steps:ident, $facts:ident) => {
            async move {
                let mut listener = <$listener>::bind(loopback(), TcpOptions::default())
                    .unwrap()
                    .await
                    .unwrap()
                    .unwrap();
                $facts.send(listener.local_addr()).unwrap();
                while $steps.recv().await.is_ok() {
                    let (stream, peer) = listener.accept().unwrap().await.unwrap().unwrap();
                    $facts.send(peer).unwrap();
                    _ = $steps.recv().await;
                    drop(stream);
                }
            }
        };
    }
    let budget = crate::capacity::Budget::new(NonZeroU64::new(1 << 16).unwrap());
    let channel = || crate::channel::mpmc::channel::<()>(&budget, 2).unwrap();
    let (movable, steps) = channel();
    let (facts, movable_facts) = mpsc::channel();
    drop(handle.spawn_movable(server!(TcpListener, steps, facts)).unwrap());
    let (local, steps) = channel();
    let (facts, local_facts) = mpsc::channel();
    let server = move || server!(crate::local::TcpListener, steps, facts);
    drop(handle.spawn_on(WorkerId::new(0), server).unwrap());

    let address = [&movable_facts, &local_facts].map(|facts| facts.recv().unwrap());
    let peer = |facts: &mpsc::Receiver<SocketAddr>| facts.recv_timeout(Duration::from_secs(20)).unwrap();
    let first = connect(address[0]);
    movable.try_send(()).unwrap();
    assert_eq!(peer(&movable_facts), first.local_addr().unwrap());
    let sides = [
        (&local, &local_facts, address[1]),
        (&movable, &movable_facts, address[0]),
    ];
    let mut open = &movable;
    for (steps, facts, address) in sides {
        let client = connect(address);
        steps.try_send(()).unwrap();
        assert!(
            facts.recv_timeout(Duration::from_millis(50)).is_err(),
            "the accept did not wait"
        );
        open.try_send(()).unwrap();
        assert_eq!(peer(facts), client.local_addr().unwrap());
        open = steps;
    }
}

/// A client that resets its connection before the accept ends no service: the accept gives that connection, or
/// the next client, and no error.
fn a_client_that_resets_before_the_accept_does_not_fail_it(backend: Backend) {
    let runtime = Runtime::builder()
        .local_workers(1)
        .movable_workers(1)
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    macro_rules! server {
        ($listener:ty, $stream:ty) => {
            async {
                let bound = <$listener>::bind(loopback(), TcpOptions::default()).unwrap();
                let mut listener = bound.await.unwrap().unwrap();
                let reset = TcpOptions {
                    close: Some(Close::Reset),
                    ..TcpOptions::default()
                };
                let gone = <$stream>::connect(listener.local_addr(), reset).unwrap();
                assert!(gone.await.unwrap().unwrap().close().unwrap().await.is_ok());
                let client = connect(listener.local_addr());
                loop {
                    let (_stream, peer) = listener.accept().unwrap().await.unwrap()?;
                    if peer == client.local_addr()? {
                        return Ok::<(), std::io::Error>(());
                    }
                }
            }
        };
    }
    let mut handle = runtime.handle().unwrap();
    let movable = handle.spawn_movable(server!(TcpListener, TcpStream)).unwrap();
    assert_matches!(movable.join_blocking(), Ok(Ok(())));
    let server = || server!(crate::local::TcpListener, crate::local::TcpStream);
    let local = handle.spawn_on(WorkerId::new(0), server).unwrap();
    assert_matches!(local.join_blocking(), Ok(Ok(())));
}

/// A connect never waits for socket memory, because a proxy that waits can end none of its connections: it
/// refuses with `Reason::Budget`. A connect that failed gives its memory back.
#[cfg(linux_kernel)]
fn a_connect_with_no_socket_memory_refuses_and_a_failed_one_gives_its_memory_back(backend: Backend) {
    let runtime = Runtime::builder()
        .local_workers(1)
        .movable_workers(1)
        .driver(Config::new().backend(backend))
        .socket_memory(NonZeroU64::MIN)
        .build()
        .unwrap();
    let listener = net::TcpListener::bind(loopback()).unwrap();
    let address = listener.local_addr().unwrap();
    let closed = net::TcpListener::bind(loopback()).unwrap().local_addr().unwrap();
    macro_rules! client {
        ($stream:ty) => {
            async move {
                let connect = |address| <$stream>::connect(address, TcpOptions::default());
                // The smallest bound has the memory of one accept and of one other connection.
                for _ in 0..3 {
                    let error = connect(closed).unwrap().await.unwrap().unwrap_err();
                    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
                }
                let streams = [
                    connect(address).unwrap().await.unwrap().unwrap(),
                    connect(address).unwrap().await.unwrap().unwrap(),
                ];
                let refused = connect(address).unwrap_err().reason();
                for stream in streams {
                    assert!(stream.close().unwrap().await.is_ok());
                }
                refused
            }
        };
    }
    let mut handle = runtime.handle().unwrap();
    let refused = handle.spawn_movable(client!(TcpStream)).unwrap().join_blocking();
    assert_matches!(refused, Ok(Reason::Budget));
    let local = handle.spawn_on(WorkerId::new(0), move || client!(crate::local::TcpStream));
    assert_matches!(local.unwrap().join_blocking(), Ok(Reason::Budget));
}

/// With a bound of the socket memory, the small buffers of a connection wait for no timer of TCP. When a receive
/// buffer does not hold the window that its listener offered, Linux drops data, and the peer sends it again after
/// 200 ms. When a segment fills the send buffer, the next one waits 40 ms for the delayed acknowledgment.
#[cfg(linux_kernel)]
fn a_large_request_and_its_reply_wait_for_no_timer_of_tcp(backend: Backend) {
    use std::os::fd::AsFd as _;

    const PART: usize = 16 << 10;
    const WHOLE: usize = 8 * PART;
    let runtime = Runtime::builder()
        .movable_workers(1)
        .driver(Config::new().backend(backend))
        .socket_memory(NonZeroU64::new(1 << 30).unwrap())
        .build()
        .unwrap();
    let handle = runtime.handle().unwrap();
    let bind = async { TcpListener::bind(loopback(), TcpOptions::default()).unwrap().await };
    let bound = handle.spawn_movable(bind).unwrap().join_blocking();
    let mut listener = bound.unwrap().unwrap().unwrap();
    let mut client = connect(listener.local_addr());
    client.set_nodelay(true).unwrap();
    // One half of the request comes before the accept, and one half after it.
    let mut send = || (0..4).for_each(|_| client.write_all(&[0; PART]).unwrap());
    send();
    let accept = async move { listener.accept().unwrap().await };
    let accepted = handle.spawn_movable(accept).unwrap().join_blocking();
    let (mut stream, _peer) = accepted.unwrap().unwrap().unwrap();
    send();
    let service = async move {
        let mut left = WHOLE;
        while left > 0 {
            let (count, _) = stream.recv(buffer(PART)).unwrap().await.unwrap();
            left -= count.unwrap();
        }
        let reply = Lease::from(numbered(0, WHOLE));
        stream.send_all(reply).unwrap().await.unwrap().0.unwrap()
    };
    let service = handle.spawn_movable(service).unwrap();
    client.read_exact(&mut numbered(0, WHOLE)).unwrap();
    assert_matches!(service.join_blocking(), Ok(WHOLE));
    // `TCP_INFO` is 11. In `struct tcp_info`, `tcpi_rcv_mss` is at byte 20, `tcpi_total_retrans` at byte 100, and
    // `tcpi_dsack_dups` at byte 216. When an acknowledgment is late, as on a busy host, Linux also sends a segment
    // again that the peer has. Only the peer knows, and it reports each of them.
    let info = || -> [i32; 55] { rssocket::option::get(client.as_fd(), rssocket::sys::IPPROTO_TCP, 11).unwrap() };
    assert!(wait_until(|| info()[25] <= info()[54]), "Linux dropped a segment");
    let segment = info()[5];
    assert!(
        segment <= 16 << 10,
        "a segment of {segment} bytes filled the send buffer"
    );
}

/// With a bound of the socket memory, the buffers of a connection start small. A buffer that limits its
/// stream grows: a buffer that stays small holds a transfer over a long network at 16 KiB for each round trip.
/// The sizes that the program sets on the listener stay.
#[cfg(linux_kernel)]
fn a_buffer_that_limits_its_stream_grows_and_the_size_of_the_program_stays(backend: Backend) {
    const CHUNK: usize = 64 << 10;
    let runtime = Runtime::builder()
        .local_workers(1)
        .movable_workers(1)
        .driver(Config::new().backend(backend))
        .socket_memory(NonZeroU64::new(1 << 30).unwrap())
        .build()
        .unwrap();
    macro_rules! server {
        ($listener:ty, $stream:ty, $program:ident, $address:ident) => {
            async move {
                let options = TcpOptions {
                    send_buffer: $program,
                    receive_buffer: $program,
                    ..TcpOptions::default()
                };
                let mut listener = <$listener>::bind(loopback(), options)
                    .unwrap()
                    .await
                    .unwrap()
                    .unwrap();
                $address.send(listener.local_addr()).unwrap();
                let (mut stream, _) = listener.accept().unwrap().await.unwrap().unwrap();
                let sizes = |stream: &$stream| {
                    let options = stream.options().unwrap();
                    [options.receive_buffer, options.send_buffer]
                };
                // Linux gives the double of each size.
                let first = [40 << 10, 16 << 10].map(|first| Some(2 * $program.unwrap_or(first)));
                assert_eq!(sizes(&stream), first);
                let start = Instant::now();
                for chunk in 1.. {
                    let (count, _) = stream.recv(buffer(CHUNK)).unwrap().await.unwrap();
                    assert!(count.unwrap() > 0);
                    if sizes(&stream)[0] > first[0] || $program.is_some() && chunk == 64 {
                        break;
                    }
                    assert!(
                        start.elapsed() < Duration::from_secs(20),
                        "the receive buffer did not grow"
                    );
                }
                let sent = Lease::from(numbered(0, CHUNK));
                for chunk in 1.. {
                    let (count, _) = stream.send(sent.clone()).unwrap().await.unwrap();
                    assert!(count.unwrap() > 0);
                    if sizes(&stream)[1] > first[1] || $program.is_some() && chunk == 64 {
                        break;
                    }
                    assert!(
                        start.elapsed() < Duration::from_secs(20),
                        "the send buffer did not grow"
                    );
                }
                $program.is_none() || sizes(&stream) == first
            }
        };
    }
    let mut handle = runtime.handle().unwrap();
    for program in [None, Some(20 << 10)] {
        for local in [false, true] {
            let (address, addressed) = mpsc::channel();
            let server = if local {
                handle
                    .spawn_on(WorkerId::new(0), move || {
                        server!(crate::local::TcpListener, crate::local::TcpStream, program, address)
                    })
                    .unwrap()
            } else {
                handle
                    .spawn_movable(server!(TcpListener, TcpStream, program, address))
                    .unwrap()
            };
            let mut reader = client(&addressed);
            let mut writer = reader.try_clone().unwrap();
            thread::spawn(move || while writer.write_all(&[0; CHUNK]).is_ok() {});
            thread::spawn(move || io::copy(&mut reader, &mut io::sink()));
            assert_matches!(server.join_blocking(), Ok(true), "the size of the program changed");
        }
    }
}

/// Receives the first byte of the peer, tells `ready`, gives the workers time to take the event of the next bytes, and
/// receives `beforeafter`.
#[cfg(unix)]
async fn receive_before_and_after(mut stream: super::ReadHalf<'_>, ready: mpsc::Sender<Vec<u8>>) {
    let (first, _byte) = stream.recv(buffer(64)).unwrap().await.unwrap();
    assert_eq!(first.unwrap(), 1);
    ready.send(Vec::new()).unwrap();
    task::sleep(Duration::from_millis(100)).unwrap().await.unwrap();
    let mut received = Vec::new();
    while received.len() < b"beforeafter".len() {
        let (count, bytes) = stream.recv(buffer(64)).unwrap().await.unwrap();
        assert_ne!(count.unwrap(), 0);
        received.extend_from_slice(bytes.bytes());
    }
    ready.send(received).unwrap();
}

/// A receive of a movable TCP stream stops at urgent data, and no event tells of the bytes after it. The next receive
/// gives them.
#[cfg(unix)]
fn the_bytes_after_urgent_data_come_to_a_movable_stream(backend: Backend) {
    let runtime = runtime(backend);
    let listener = net::TcpListener::bind(loopback()).unwrap();
    let mut peer = connect(listener.local_addr().unwrap());
    let socket = OwnedFd::from(listener.accept().unwrap().0);
    let (ready, step) = mpsc::channel();
    let task = runtime.handle().unwrap().spawn_movable(async move {
        let mut stream = TcpStream::adopt(socket).unwrap();
        receive_before_and_after(stream.split().0, ready).await;
    });
    peer.write_all(b"x").unwrap();
    step.recv().unwrap();
    crate::driver::tests::send_around_urgent(&mut peer);
    assert_eq!(step.recv_timeout(Duration::from_secs(10)).unwrap(), b"beforeafter");
    task.unwrap().join_blocking().unwrap();
}

/// On Linux, a receive of a Unix-domain stream stops after each message with descriptors, and no event tells of the
/// bytes after it. The next receive gives them.
#[cfg(linux_kernel)]
fn the_bytes_after_a_passed_descriptor_come_to_a_movable_stream(backend: Backend) {
    let runtime = runtime(backend);
    let path = std::env::temp_dir().join(alloc::format!("rsasync-passed-{}-{backend:?}", std::process::id()));
    let _remove = mem::DropGuard::new(path.clone(), |path| drop(std::fs::remove_file(path)));
    let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
    let (ready, step) = mpsc::channel();
    let task = runtime.handle().unwrap().spawn_movable(async move {
        let mut stream = IpcStream::connect(&path).unwrap().await.unwrap().unwrap();
        receive_before_and_after(stream.split().0, ready).await;
    });
    let mut peer = listener.accept().unwrap().0;
    peer.write_all(b"x").unwrap();
    step.recv().unwrap();
    crate::driver::tests::send_around_descriptor(&mut peer);
    assert_eq!(step.recv_timeout(Duration::from_secs(10)).unwrap(), b"beforeafter");
    task.unwrap().join_blocking().unwrap();
}

/// Each case runs on each backend of a movable worker: `io_uring::<case>` and `epoll::<case>` on
/// Linux, `kqueue::<case>` on macOS, and `iocp::<case>` and `io_ring::<case>` on Windows. The cases
/// after `unix:` run on Linux and macOS only, the cases after `alone:` on macOS and Windows only,
/// where a preallocation runs alone on its file, and the cases after `linux:` on Linux only.
macro_rules! backends {
    ($($case:ident),* $(,)? ; unix: $($unix:ident),* $(,)?
        $(; alone: $($alone:ident),* $(,)? ; linux: $($linux:ident),* $(,)?)?) => {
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
            $($(
                #[test]
                fn $linux() {
                    super::$linux(super::Backend::IoUring);
                }
            )*)?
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
            $($(
                #[test]
                fn $linux() {
                    super::$linux(super::Backend::Epoll);
                }
            )*)?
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
            $($(
                #[test]
                fn $alone() {
                    super::$alone(super::Backend::Kqueue);
                }
            )*)?
        }
        #[cfg(target_os = "windows")]
        mod iocp {
            $(
                #[test]
                fn $case() {
                    super::$case(super::Backend::Iocp);
                }
            )*
            $($(
                #[test]
                fn $alone() {
                    super::$alone(super::Backend::Iocp);
                }
            )*)?
        }
        #[cfg(target_os = "windows")]
        mod io_ring {
            $(
                #[test]
                fn $case() {
                    super::$case(super::Backend::IoRing);
                }
            )*
            $($(
                #[test]
                fn $alone() {
                    super::$alone(super::Backend::IoRing);
                }
            )*)?
        }
    };
}

backends! {
    a_task_that_another_worker_takes_during_its_receive_gets_the_bytes_on_that_worker,
    a_movable_task_adopts_a_connected_socket_that_the_caller_also_holds,
    a_movable_stream_gives_the_addresses_that_its_peer_sees,
    the_drop_of_a_movable_stream_with_the_reset_mode_resets_the_connection,
    a_remote_drop_resets_the_peer_without_another_turn_from_the_caller,
    a_movable_close_with_queued_regions_ends_and_gives_back_each_region_once,
    a_wake_from_no_worker_goes_to_the_worker_that_waits_and_not_to_one_that_runs_a_local_task,
    a_cancel_on_another_worker_ends_the_receive_at_its_home,
    a_close_on_another_worker_ends_the_receive_at_its_home_and_closes_the_socket,
    a_selected_receive_on_another_worker_takes_over_the_receive_of_a_dropped_future,
    a_movable_task_sends_on_a_stream_while_another_task_waits_in_its_polled_receive,
    a_movable_udp_socket_keeps_its_polled_receive_and_send_between_polls,
    the_bytes_of_a_dropped_receive_go_to_the_next_receives_on_another_worker_in_order,
    the_home_of_a_movable_send_of_each_byte_sends_the_rest_also_after_its_drop,
    a_send_on_another_worker_starts_after_the_dropped_send_of_its_direction,
    a_receive_ends_soon_after_its_bytes_while_its_home_holds_its_thread,
    selected_receives_end_with_their_bytes_while_their_home_drops_buffers,
    a_receive_ends_soon_after_its_bytes_while_a_long_turn_uses_the_driver_of_its_worker,
    the_receive_after_the_last_bytes_gives_the_end_that_came_with_them,
    a_movable_task_that_loops_on_operations_that_end_at_once_yields_its_worker,
    a_receive_that_ends_before_its_start_leaves_the_earlier_receive_to_the_next_one,
    a_close_on_another_worker_reports_the_bytes_of_the_dropped_sends_of_both_workers,
    a_close_on_another_worker_counts_both_dropped_sends_after_both_ran,
    the_other_worker_takes_a_part_of_the_tasks_that_one_turn_of_a_driver_made_ready,
    a_shutdown_ends_the_receive_of_a_dropped_movable_stream_and_closes_its_socket,
    the_halves_of_a_movable_stream_receive_and_send_and_a_half_close_ends_the_peer_stream,
    the_socket_of_a_movable_stream_charges_the_one_budget_of_the_runtime,
    an_accept_waits_until_a_connection_of_another_worker_closes,
    a_client_that_resets_before_the_accept_does_not_fail_it,
    a_movable_udp_socket_runs_each_call_while_its_task_moves,
    a_datagram_of_a_dropped_receive_goes_to_the_next_receive_on_another_worker,
    a_movable_signal_stream_reports_on_the_other_worker,
    movable_pipe_ends_run_each_call_while_their_task_moves,
    a_movable_pipe_budget_refusal_preserves_the_running_child,
    a_movable_child_runs_each_call_while_its_task_moves,
    a_movable_task_adopts_children_and_closes_one_by_its_end_policy,
    a_movable_ipc_stream_runs_each_call_while_its_task_moves,
    a_movable_file_runs_each_call_while_its_task_moves,
    the_close_of_a_movable_file_waits_for_the_operations_of_each_home,
    ;
    unix:
    // A Windows send goes whole or fails, so the kernel never takes only a prefix of a region.
    a_movable_send_queue_sends_its_regions_in_order_while_the_task_moves,
    a_close_owes_the_bytes_of_a_dropped_send_that_the_stream_took_in_part_in_its_call,
    // The one registration of a socket in a poller, for both directions.
    a_receive_and_a_send_of_one_stream_wait_at_one_home_and_each_one_ends,
    the_bytes_after_urgent_data_come_to_a_movable_stream,
    // The readiness queue that the movable workers share.
    an_idle_stream_in_the_readiness_queue_closes_with_the_budget_held,
    a_stream_with_no_room_in_the_readiness_queue_receives_through_an_operation,
    a_stream_goes_on_in_another_runtime_after_the_end_of_its_readiness_queue,
    ;
    alone:
    a_preallocation_waits_for_a_write_of_another_home_and_holds_back_the_next_write,
    ;
    linux:
    a_drop_on_another_worker_resets_a_stream_with_a_pending_release_at_the_grace_period,
    the_bytes_after_a_passed_descriptor_come_to_a_movable_stream,
    a_connect_with_no_socket_memory_refuses_and_a_failed_one_gives_its_memory_back,
    a_large_request_and_its_reply_wait_for_no_timer_of_tcp,
    a_buffer_that_limits_its_stream_grows_and_the_size_of_the_program_stays,
}

mod surfaces;
