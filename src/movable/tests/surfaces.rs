//! R413: the close cases of the driver suites (`driver::suite`) through the stream types of a task,
//! written once and run on two surfaces, on each backend: the local types in the root of
//! `block_on`, and the movable types in a movable task. Both surfaces have the same calls, so one
//! body serves both, as Tokio runs one test body on each scheduler. On the movable surface, the task
//! goes to the other worker before it closes (`away`), so the close ends each operation at its home
//! on the worker that it left: the path where a movable resource differs from a resource of a
//! driver. Its law code is that of the driver (`tcp::Directions`). The cases after `unix:` hold on
//! Linux and macOS only: on Windows a send goes whole or fails, and a close of a send that runs
//! aborts the connection with no count.

#[cfg(unix)]
use alloc::vec::Vec;
use core::future::Future;
#[cfg(unix)]
use core::future::{pending, poll_fn};
use core::net::SocketAddr;
use core::num::{NonZeroU16, NonZeroUsize};
#[cfg(unix)]
use core::pin::Pin;
#[cfg(unix)]
use core::task::Poll;
use core::time::Duration;
use std::io::{Read as _, Write as _};
use std::net;
use std::thread;

#[cfg(unix)]
use crate::buffer::Backing;
use crate::buffer::Lease;
#[cfg(unix)]
use crate::driver::Close;
#[cfg(unix)]
use crate::driver::SendCount;
#[cfg(unix)]
use crate::driver::tests::{FILL, unnamed_file, until_window_closes};
use crate::driver::tests::{Log, numbered, recorded, taken};
use crate::driver::{Backend, Config, Delivery, OperationId, SendLimits, TcpOptions};
#[cfg(unix)]
use crate::driver::{FileRange, Reason};
use crate::runtime::Runtime;
#[cfg(unix)]
use crate::runtime::Shutdown;
use crate::task::control;
use crate::task::tests::wake_after;

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

#[cfg(unix)]
fn buffer(capacity: usize) -> Backing {
    Backing::from(Vec::with_capacity(capacity))
}

/// The sends that can end before one waits in the kernel: each one fills the room that the last
/// one left.
#[cfg(unix)]
const FILLS: usize = 16;

/// More bytes than the buffers of a connection hold while its peer reads nothing.
const AHEAD: usize = 16 << 20;

/// The limits of a send queue of `regions` regions that hold [`AHEAD`] and the bytes behind it.
fn limits(regions: u16) -> SendLimits {
    SendLimits {
        regions: NonZeroU16::new(regions).unwrap(),
        bytes: NonZeroUsize::new(2 * AHEAD).unwrap(),
    }
}

/// Only the operation's driver can inspect and deliver its completion. A timer
/// wake can move the caller, so keep the controls in a local task on this worker.
async fn deliver(id: OperationId, failure: Option<i32>) -> u32 {
    let home = crate::task::spawn_local(async move {
        const LIMIT: Duration = Duration::from_secs(5);
        let start = std::time::Instant::now();
        let clock = crate::clock::NativeClock::new(crate::time::Suspend::Pauses).unwrap();
        loop {
            if let Some(result) = control(|c| Ok(c.posted(id)?.next())).unwrap() {
                let result = result.unwrap();
                control(|c| {
                    if let Some(code) = failure {
                        c.fail(id, &std::io::Error::from_raw_os_error(code))?;
                    }
                    c.deliver(id)
                })
                .unwrap();
                return result;
            }
            assert!(start.elapsed() < LIMIT, "the driver did not receive the completion");
            let later = clock.now().checked_add(Duration::from_millis(1)).unwrap();
            crate::task::timer(crate::time::Deadline::at(later))
                .unwrap()
                .await
                .unwrap();
        }
    })
    .unwrap();
    match home.join().await {
        crate::task::Outcome::Completed(result) => result,
        other => panic!("the completion control ended with {other:?}"),
    }
}

/// The bytes that dropped sends had sent, in the report of each worker.
#[cfg(unix)]
fn sent(report: &Shutdown) -> u64 {
    report.workers().iter().map(|worker| worker.sent()).sum()
}

/// Gives the cases of `$case`, with their bodies `$body`, a module for each surface, and in each one
/// a test for each backend of the target.
macro_rules! surfaces {
    ([$($case:ident),* $(,)?] unix: [$($unix:ident),* $(,)?] $($body:item)*) => {
        /// The local types, in the root of `block_on` on the thread of the test, or on a local
        /// worker.
        mod local {
            use super::*;
            use crate::local::{TcpListener, TcpStream};
            #[cfg(unix)]
            use crate::runtime::WorkerId;

            /// A local task stays on its worker.
            struct Stay;

            async fn away() -> Stay {
                Stay
            }

            /// The identity of `operation`, for the control of its driver.
            fn operation_id<T>(operation: &crate::local::Operation<'_, T>) -> OperationId {
                operation.id()
            }

            /// Runs the future of `make` in the root of `block_on` of a runtime of `config`.
            fn run<F: Future>(config: Config, make: impl FnOnce() -> F) -> F::Output {
                let runtime = Runtime::builder().driver(config).build().unwrap();
                runtime.block_on(make()).unwrap()
            }

            /// A runtime of `config` whose one local worker runs the future of `make`.
            #[cfg(unix)]
            fn start<F>(config: Config, make: impl FnOnce() -> F + Send + 'static) -> Runtime
            where
                F: Future<Output = ()> + 'static,
            {
                let runtime = Runtime::builder().local_workers(1).driver(config).build().unwrap();
                drop(runtime.handle().unwrap().spawn_on(WorkerId::new(0), make).unwrap());
                runtime
            }

            $($body)*

            backends! { $($case),* ; unix: $($unix),* }
        }

        /// The movable types, in a movable task of a runtime with two movable workers.
        mod movable {
            use super::*;
            use crate::movable::{TcpListener, TcpStream};
            use crate::task::Outcome;

            /// The task goes to the other worker, and the worker that it left stays blocked until
            /// the result drops: the operations that the task started there wait at their home.
            async fn away() -> super::super::Blocked {
                super::super::leave().await
            }

            /// The identity of `operation`, which runs, for the control of its driver.
            fn operation_id<T>(operation: &crate::movable::Operation<'_, T>) -> OperationId {
                operation.id().unwrap()
            }

            /// A runtime of `config` with two movable workers.
            fn runtime(config: Config) -> Runtime {
                Runtime::builder().movable_workers(2).driver(config).build().unwrap()
            }

            /// Runs the future of `make` in a movable task of a runtime of `config`, and gives its
            /// output. A case that does not end in 20 s fails with a message: a close that waits
            /// for an operation that nothing ends would wait until the time limit of the test.
            fn run<F>(config: Config, make: impl FnOnce() -> F) -> F::Output
            where
                F: Future + Send + 'static,
                F::Output: Send + 'static,
            {
                let runtime = runtime(config);
                let task = runtime.handle().unwrap().spawn_movable(make()).unwrap();
                let (joined, join) = std::sync::mpsc::channel();
                thread::spawn(move || joined.send(task.join_blocking()));
                match join.recv_timeout(Duration::from_secs(20)) {
                    Ok(Outcome::Completed(output)) => output,
                    Ok(_) => panic!("the case did not complete"),
                    Err(_) => panic!("the case did not end in 20 s"),
                }
            }

            /// A runtime of `config` with two movable workers, one of which runs the future of
            /// `make`.
            #[cfg(unix)]
            fn start<F>(config: Config, make: impl FnOnce() -> F + Send + 'static) -> Runtime
            where
                F: Future<Output = ()> + Send + 'static,
            {
                let runtime = runtime(config);
                drop(runtime.handle().unwrap().spawn_movable(make()).unwrap());
                runtime
            }

            $($body)*

            backends! { $($case),* ; unix: $($unix),* }
        }
    };
}

surfaces! {
    [
        a_close_releases_the_bytes_and_the_connection_that_no_operation_took,
        an_injected_accept_error_closes_the_connection_that_the_kernel_accepted,
        a_send_queue_sends_more_regions_than_one_kernel_send_takes_each_once_and_in_order,
    ]
    unix: [
        a_close_cancels_a_forgotten_receive_and_a_dropped_send_that_waits_in_the_kernel_and_reports_the_send,
        a_close_ends_a_send_that_waits_behind_a_dropped_send_unsent_and_releases_its_lease_once,
        a_shutdown_reports_the_bytes_that_a_dropped_send_of_a_dropped_stream_sent,
        the_first_send_after_a_reset_gives_the_error_of_the_connection,
        a_file_range_between_two_regions_reaches_the_peer_once_and_in_order,
        a_file_that_ends_before_its_range_fails_the_queue_after_its_bytes,
        a_close_with_queued_file_ranges_ends_and_lets_go_of_the_file,
    ]

    /// A listener, the stream of its first connection, and the peer of that stream, a client of the
    /// standard library whose reads end after 10 s.
    async fn connected() -> (TcpListener, TcpStream, net::TcpStream) {
        let mut listener = TcpListener::bind(loopback(), TcpOptions::default())
            .unwrap()
            .await
            .unwrap()
            .unwrap();
        let peer = net::TcpStream::connect(listener.local_addr()).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let (stream, _address) = listener.accept().unwrap().await.unwrap().unwrap();
        (listener, stream, peer)
    }

    /// Leaves `stream` with a dropped send that waits in the kernel: `peer` never reads, so each
    /// send before it took only what fit, until the send buffer was full and the receive window of
    /// the peer closed.
    #[cfg(unix)]
    async fn stalled(stream: &mut TcpStream, peer: &net::TcpStream) {
        for _ in 0..FILLS {
            let mut send = stream.send(Lease::from(alloc::vec![7; FILL])).unwrap();
            until_window_closes(peer).await;
            if poll_fn(|cx| Poll::Ready(Pin::new(&mut send).poll(cx))).await.is_pending() {
                return;
            }
        }
        panic!("no send waits in the kernel")
    }

    /// A close of a stream whose peer neither reads nor sends cancels a forgotten receive, which
    /// only the close can cancel, and a dropped send that waits in the kernel, each at its home. It
    /// ends after their terminal events, and its report gives the count of the send: 0, because the
    /// receive window of the peer was closed (`driver::suite`:
    /// `close_cancels_each_dropped_operation_by_its_own_request_and_reports_the_send`).
    #[cfg(unix)]
    #[expect(clippy::mem_forget, reason = "the test forgets a future, as a caller can")]
    fn a_close_cancels_a_forgotten_receive_and_a_dropped_send_that_waits_in_the_kernel_and_reports_the_send(
        backend: Backend,
    ) {
        let sent = run(Config::new().backend(backend), || async {
            let (_listener, mut stream, peer) = connected().await;
            stalled(&mut stream, &peer).await;
            core::mem::forget(stream.recv(buffer(64)).unwrap());
            let close = {
                let _away = away().await;
                stream.close().unwrap()
            };
            close.await.unwrap().sent()
        });
        assert_eq!(sent, SendCount::Sent(0));
    }

    /// The kernel accepted the client before the injected failure. The client sees the close
    /// while the listener and the driver still run.
    fn an_injected_accept_error_closes_the_connection_that_the_kernel_accepted(backend: Backend) {
        let config = Config::new().backend(backend).delivery(Delivery::Controlled);
        run(config, || async {
            let (mut listener, _stream, _peer) = connected().await;
            let address = listener.local_addr();
            let accept = listener.accept().unwrap();
            let id = operation_id(&accept);
            control(|c| c.hold(id)).unwrap();
            let mut client = net::TcpStream::connect(address).unwrap();
            client.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
            deliver(id, Some(5)).await;
            let error = accept.await.unwrap().unwrap_err();
            assert_eq!(error.raw_os_error(), Some(5));
            assert_eq!(client.read(&mut [0]).unwrap(), 0);
        });
    }

    /// A close releases the bytes that a dropped receive took, through the release hook of their
    /// buffer, one time, and a close of a listener closes the connection that a dropped accept
    /// took: its client reads the end of the stream (`driver::suite`:
    /// `close_releases_the_bytes_and_the_connection_that_no_operation_took`).
    fn a_close_releases_the_bytes_and_the_connection_that_no_operation_took(backend: Backend) {
        let log = Log::default();
        let released = log.clone();
        let config = Config::new().backend(backend).delivery(Delivery::Controlled);
        let (received, kept, client) = run(config, move || async move {
            let (mut listener, mut stream, mut peer) = connected().await;
            peer.write_all(b"unread").unwrap();
            let receive = stream.recv(recorded(&log, 64)).unwrap();
            let id = operation_id(&receive);
            control(|c| c.hold(id)).unwrap();
            let received = deliver(id, None).await;
            drop(receive);
            wake_after(Duration::from_millis(1)).await;
            let kept = taken(&log).is_empty();

            let address = listener.local_addr();
            let accept = listener.accept().unwrap();
            let id = operation_id(&accept);
            control(|c| c.hold(id)).unwrap();
            let client = net::TcpStream::connect(address).unwrap();
            client.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            deliver(id, None).await;
            drop(accept);
            wake_after(Duration::from_millis(1)).await;

            let (close, close_listener) = {
                let _away = away().await;
                (stream.close().unwrap(), listener.close().unwrap())
            };
            close.await.unwrap();
            close_listener.await.unwrap();
            (received, kept, client)
        });
        assert_eq!(received, 6, "the receive took the bytes of the peer");
        assert!(kept, "the stream did not keep the bytes");
        assert_eq!(taken(&released), ["released"]);
        let mut client = client;
        assert_eq!(client.read(&mut [0]).unwrap(), 0, "the connection that no accept took is open");
    }

    /// A close of a stream with a dropped send that waits in the kernel, and a dropped send that
    /// waits behind it, ends the second one unsent: its lease returns one time, through its release
    /// hook, before the close returns, and the peer reads none of its bytes (`driver::suite`:
    /// `close_ends_a_waiting_send_unsent_and_releases_its_lease_once`). On the movable surface, the
    /// second send starts on the other worker and waits there for the first.
    #[cfg(unix)]
    fn a_close_ends_a_send_that_waits_behind_a_dropped_send_unsent_and_releases_its_lease_once(backend: Backend) {
        let log = Log::default();
        let released = log.clone();
        let (sent, at_close, peer) = run(Config::new().backend(backend), move || async move {
            let (_listener, mut stream, peer) = connected().await;
            stalled(&mut stream, &peer).await;
            let close = {
                let _away = away().await;
                let mut lease = crate::buffer::WriteLoan::new(recorded(&log, 4096));
                assert_eq!(lease.fill_from(&[9; 4096]), 4096);
                drop(stream.send(Lease::from(lease.into_inner())).unwrap());
                stream.close().unwrap()
            };
            let sent = close.await.unwrap().sent();
            (sent, taken(&log), peer)
        });
        assert_eq!(sent, SendCount::Sent(0));
        assert_eq!(at_close, ["released"], "the lease of the waiting send did not return once at the close");
        assert!(taken(&released).is_empty());
        let mut received = Vec::new();
        let mut peer = peer;
        peer.read_to_end(&mut received).unwrap();
        assert!(!received.contains(&9), "the waiting send sent bytes");
    }

    /// A shutdown cancels a task whose stream has a send that a peer never read, and whose future
    /// the task never polled. The stream drops with the send, and the report gives the bytes that
    /// the send had sent: the peer reads exactly that many before the end of the stream. On the
    /// movable surface, the home of the send counts them.
    #[cfg(unix)]
    fn a_shutdown_reports_the_bytes_that_a_dropped_send_of_a_dropped_stream_sent(backend: Backend) {
        let listener = net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let runtime = start(Config::new().backend(backend), move || async move {
            let mut stream = TcpStream::connect(address, TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let _send = stream.send(Lease::from(alloc::vec![7; FILL])).unwrap();
            pending::<()>().await;
        });
        let mut peer = listener.accept().unwrap().0;
        // The send is in the kernel once bytes reach the peer.
        while peer.peek(&mut [0; 1]).unwrap() == 0 {}
        let report = runtime.shutdown();
        let sent = sent(&report);
        assert!(sent > 0, "the report gives no count");
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        assert_eq!(u64::try_from(received.len()).unwrap(), sent);
    }

    /// The first send after the peer reset the connection gives the error that the first write of
    /// the standard library gives there. The kernel gives that error one time, so the start of the
    /// send must not take it away, and it must give no error of its own.
    #[cfg(unix)]
    fn the_first_send_after_a_reset_gives_the_error_of_the_connection(backend: Backend) {
        run(Config::new().backend(backend), || async {
            let (mut listener, first, mut plain) = connected().await;
            let mut stream = TcpStream::connect(listener.local_addr(), TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let (second, _address) = listener.accept().unwrap().await.unwrap().unwrap();
            for accepted in [first, second] {
                let reset = TcpOptions {
                    close: Some(Close::Reset),
                    ..TcpOptions::default()
                };
                accepted.set_options(reset).unwrap();
            }
            // A socket has no peer after the reset came. A read would take the error away.
            while plain.peer_addr().is_ok() || stream.peer_addr().is_ok() {
                wake_after(Duration::from_millis(1)).await;
            }
            let written = plain.write(b"late").unwrap_err();
            let (sent, _lease) = stream.send(Lease::from(b"late".to_vec())).unwrap().await.unwrap();
            assert_eq!(sent.unwrap_err().raw_os_error(), written.raw_os_error());
        });
    }

    /// Linux and macOS take at most 1,024 regions in one send (`IOV_MAX`), and refuse a send of more.
    /// The queue gets 1,500 regions while its first region waits for the peer, so they wait for one
    /// send. Then the peer reads.
    fn a_send_queue_sends_more_regions_than_one_kernel_send_takes_each_once_and_in_order(backend: Backend) {
        const REGIONS: u16 = 1500;
        let total = AHEAD + usize::from(REGIONS);
        let received = run(Config::new().backend(backend), move || async move {
            let (_listener, mut stream, mut peer) = connected().await;
            stream.set_send_limits(limits(REGIONS + 1)).unwrap();
            let mut end = stream.admit(Lease::from(numbered(0, AHEAD))).unwrap();
            for region in 0..usize::from(REGIONS) {
                end = stream.admit(Lease::from(numbered(AHEAD + region, 1))).unwrap();
            }
            let reader = thread::spawn(move || {
                let mut bytes = alloc::vec![0; total];
                peer.read_exact(&mut bytes).map(|()| bytes)
            });
            stream.settled(end).await.unwrap();
            reader.join().unwrap().unwrap()
        });
        assert!(received == numbered(0, total), "the peer read other bytes");
    }

    /// A range of 64 MiB from the middle of a file goes after the region before it and before the
    /// region after it, each byte once, and the accepted prefix counts it. The limits have room for
    /// the two regions only: a range uses one place of a region, and its bytes stay in the file.
    #[cfg(unix)]
    fn a_file_range_between_two_regions_reaches_the_peer_once_and_in_order(backend: Backend) {
        const REGION: usize = 4096;
        const RANGE: usize = 64 << 20;
        let bytes = numbered(0, REGION + RANGE + REGION);
        let sent = bytes.clone();
        let received = run(Config::new().backend(backend), move || async move {
            let (_listener, mut stream, mut peer) = connected().await;
            let limits = SendLimits {
                regions: NonZeroU16::new(3).unwrap(),
                bytes: NonZeroUsize::new(2 * REGION).unwrap(),
            };
            stream.set_send_limits(limits).unwrap();
            let range = FileRange::new(unnamed_file(&sent), REGION as u64..(REGION + RANGE) as u64);
            stream.admit(Lease::from(sent[..REGION].to_vec())).unwrap();
            let middle = stream.admit_file(range.clone()).unwrap();
            let end = stream.admit(Lease::from(sent[REGION + RANGE..].to_vec())).unwrap();
            assert_eq!((middle, end), ((REGION + RANGE) as u64, sent.len() as u64));
            assert_eq!(stream.admit_file(range).unwrap_err().reason(), Reason::Full);
            let reader = thread::spawn(move || {
                let mut received = alloc::vec![0; sent.len()];
                peer.read_exact(&mut received).map(|()| received)
            });
            stream.settled(end).await.unwrap();
            assert_eq!(stream.accepted().unwrap().bytes, end);
            reader.join().unwrap().unwrap()
        });
        assert!(received == bytes, "the peer read other bytes");
    }

    /// The peer waits for the bytes of a range that its file does not have, so the bytes after the
    /// range must not take their place: the write direction fails with `ENODATA` after the last byte
    /// of the file.
    #[cfg(unix)]
    fn a_file_that_ends_before_its_range_fails_the_queue_after_its_bytes(backend: Backend) {
        let received = run(Config::new().backend(backend), || async {
            let (_listener, mut stream, mut peer) = connected().await;
            stream.set_send_limits(limits(3)).unwrap();
            stream.admit(Lease::from(b"head".to_vec())).unwrap();
            stream.admit_file(FileRange::new(unnamed_file(b"body"), 0..100)).unwrap();
            let end = stream.admit(Lease::from(b"tail".to_vec())).unwrap();
            let error = stream.settled(end).await.unwrap_err();
            let no_data = if cfg!(target_vendor = "apple") { 96 } else { 61 };
            assert_eq!(error.raw_os_error(), Some(no_data));
            assert_eq!(stream.accepted().unwrap().bytes, 8);
            let late = stream.admit(Lease::from(b"late".to_vec())).unwrap_err();
            assert_eq!(late.reason(), Reason::Failed);
            stream.close().unwrap().await.unwrap();
            let mut received = Vec::new();
            peer.read_to_end(&mut received).unwrap();
            received
        });
        assert_eq!(received, b"headbody");
    }

    /// A close of a stream whose send queue holds file ranges that the peer never reads ends with no
    /// wait for the peer, and lets go of the file.
    #[cfg(unix)]
    fn a_close_with_queued_file_ranges_ends_and_lets_go_of_the_file(backend: Backend) {
        let file = unnamed_file(&numbered(0, AHEAD));
        let range = FileRange::new(file.clone(), 0..AHEAD as u64);
        run(Config::new().backend(backend), move || async move {
            let (_listener, mut stream, _peer) = connected().await;
            stream.set_send_limits(limits(3)).unwrap();
            stream.admit_file(range.clone()).unwrap();
            stream.admit(Lease::from(numbered(0, 4096))).unwrap();
            let end = stream.admit_file(range).unwrap();
            wake_after(Duration::from_millis(100)).await;
            let accepted = stream.accepted().unwrap();
            assert!(accepted.error.is_none() && accepted.bytes < end, "{accepted:?}");
            let close = {
                let _away = away().await;
                stream.close().unwrap()
            };
            close.await.unwrap();
        });
        assert_eq!(std::sync::Arc::strong_count(&file), 1);
    }

    /// macOS can refuse network memory after a part of a large call went, and it gives no count of
    /// that part. So a send runs in calls of 16 KiB, each of which goes whole or not at all, and a
    /// send that fills the buffers ends after a whole call. The peer reads late: the first send ends
    /// in its start, and a later one waits for room.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_send_that_fills_the_buffers_ends_after_a_whole_call_of_16_kib() {
        let counts = run(Config::new(), || async {
            let (_listener, mut stream, mut peer) = connected().await;
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(100));
                std::io::copy(&mut peer, &mut std::io::sink())
            });
            let mut lease = Lease::from(alloc::vec![7; FILL]);
            let mut counts = Vec::new();
            for _ in 0..FILLS {
                let (sent, back) = stream.send(lease).unwrap().await.unwrap();
                counts.push(sent.unwrap());
                lease = back;
            }
            counts
        });
        assert!(counts.iter().all(|sent| sent % (16 << 10) == 0), "{counts:?}");
    }
}
