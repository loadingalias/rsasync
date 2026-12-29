//! The close cases of the driver suites (`driver::suite`) through the stream types of a task,
//! written once and run on two surfaces, on each backend: the local types in the root of
//! `block_on`, and the movable types in a movable task. Both surfaces have the same calls, so one
//! body serves both, as Tokio runs one test body on each scheduler. On the movable surface, the task
//! goes to the other worker before it closes (`away`), so the close ends each operation at its home
//! on the worker that it left: the path where a movable resource differs from a resource of a
//! driver. Its law code is that of the driver (`tcp::Directions`). The cases after `unix:` hold on
//! Linux and macOS only: on Windows a send goes whole or fails, and a close of a send that runs
//! aborts the connection with no count. The cases after `linux:` read counts that only Linux gives. The
//! cases after `ktls:` need the `tls` module of Linux. Their peer is a plain socket, whose records the
//! test opens and seals itself ([`records`]).

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::alloc::Layout;
#[cfg(unix)]
use core::future::pending;
use core::future::{Future, poll_fn};
use core::net::SocketAddr;
use core::num::{NonZeroU16, NonZeroU32, NonZeroU64, NonZeroUsize};
use core::pin::Pin;
use core::task::Poll;
use core::time::Duration;
use std::io::{ErrorKind, Read as _, Write as _};
use std::net;
#[cfg(linux_kernel)]
use std::os::fd::AsFd as _;
use std::thread;

use crate::buffer::{Backing, Buffer as _, Lease};
use crate::capacity::Budget;
#[cfg(unix)]
use crate::driver::Close;
#[cfg(unix)]
use crate::driver::FileRange;
#[cfg(unix)]
use crate::driver::SendCount;
#[cfg(unix)]
use crate::driver::tests::{FILL, unnamed_file, until_window_closes};
use crate::driver::tests::{Log, numbered, recorded, taken};
use crate::driver::{Backend, Config, Datagram, Delivery, OperationId, Reason, SendLimits, TcpOptions, UdpOptions};
#[cfg(unix)]
use crate::runtime::Shutdown;
use crate::runtime::{ReceiveBuffers, Runtime};
use crate::table::tests::allocations::count;
use crate::task::control;
use crate::task::tests::wake_after;
use crate::udp::Received;

#[cfg(ktls_io)]
#[path = "../../../rssocket/src/ktls/tests/records.rs"]
mod records;

#[cfg(ktls_io)]
use self::records::{FIRST, RECORDS, Traffic, keys, record};
#[cfg(ktls_io)]
use crate::ktls::{self, ContentType, Keys, Suite};

/// The keys of the records that the stream sends, and of the records that it receives.
#[cfg(ktls_io)]
const SENT: Keys = keys(Suite::Aes128Gcm, 0x11);
#[cfg(ktls_io)]
const RECEIVED: Keys = keys(Suite::Aes128Gcm, 0x12);

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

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
        zero_copy_bytes_min: None,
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
    match home.await {
        Ok(result) => result,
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
    ([$($case:ident),* $(,)?] unix: [$($unix:ident),* $(,)?] linux: [$($linux:ident),* $(,)?]
        ktls: [$($ktls:ident),* $(,)?] $($body:item)*) => {
        /// The local types, in the root of `block_on` on the thread of the test, or on a local
        /// worker.
        mod local {
            use super::*;
            use crate::local::{TcpListener, TcpStream, UdpSocket};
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
                run_on(Runtime::builder().driver(config).build().unwrap(), make)
            }

            /// Runs the future of `make` in the root of `block_on` of `runtime`.
            fn run_on<F: Future>(runtime: Runtime, make: impl FnOnce() -> F) -> F::Output {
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

            backends! { $($case),* ; unix: $($unix),* ; alone: ; linux: $($linux),* }

            #[cfg(ktls_io)]
            mod kernel_tls {
                use super::*;

                backends! { ; unix: $($ktls),* }
            }
        }

        /// The movable types, in a movable task of a runtime with two movable workers.
        mod movable {
            use super::*;
            use crate::movable::{TcpListener, TcpStream, UdpSocket};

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

            /// Runs the future of `make` in a movable task of a runtime of `config`.
            fn run<F>(config: Config, make: impl FnOnce() -> F) -> F::Output
            where
                F: Future + Send + 'static,
                F::Output: Send + 'static,
            {
                run_on(runtime(config), make)
            }

            /// Runs the future of `make` in a movable task of `runtime`, and gives its output. A case
            /// that does not end in 20 s fails with a message: a close that waits for an operation
            /// that nothing ends would wait until the time limit of the test.
            fn run_on<F>(runtime: Runtime, make: impl FnOnce() -> F) -> F::Output
            where
                F: Future + Send + 'static,
                F::Output: Send + 'static,
            {
                let task = runtime.handle().unwrap().spawn_movable(make()).unwrap();
                let (joined, join) = std::sync::mpsc::channel();
                thread::spawn(move || joined.send(task.join_blocking()));
                match join.recv_timeout(Duration::from_secs(20)) {
                    Ok(Ok(output)) => output,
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

            backends! { $($case),* ; unix: $($unix),* ; alone: ; linux: $($linux),* }

            #[cfg(ktls_io)]
            mod kernel_tls {
                use super::*;

                backends! { ; unix: $($ktls),* }
            }
        }
    };
}

surfaces! {
    [
        a_close_releases_the_bytes_and_the_connection_that_no_operation_took,
        an_injected_accept_error_closes_the_connection_that_the_kernel_accepted,
        a_send_queue_sends_more_regions_than_one_kernel_send_takes_each_once_and_in_order,
        a_send_queue_takes_the_regions_of_one_call_in_order_and_leaves_those_with_no_room,
        a_send_queue_admits_behind_a_dropped_send_after_its_end,
        a_polled_receive_takes_the_bytes_of_its_buffer_and_loses_none_to_another_receive,
        a_receive_of_an_exact_size_after_a_selected_receive_takes_no_later_byte,
        a_selected_receive_with_no_free_buffer_waits_for_a_buffer_or_for_the_budget,
        a_bound_udp_socket_turns_its_coalesced_receive_on_and_off,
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
    linux: [
        the_regions_of_one_call_reach_the_peer_in_one_segment,
    ]
    ktls: [
        records_keep_their_type_and_their_order_and_a_key_update_gives_its_probed_result,
        the_kernel_opens_the_first_record_after_those_that_the_caller_took,
        a_plain_receive_fails_at_an_alert_each_time_and_leaves_it_to_a_receive_of_a_record,
        an_empty_record_before_an_alert_does_not_end_the_stream,
        a_stream_with_no_keys_sends_no_record_and_gives_no_bytes_as_one,
        the_send_keys_wait_for_the_bytes_of_the_queue,
        a_file_range_goes_in_records_before_the_alert_after_it,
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

    /// One call admits more regions than the queue has room for, with empty ones between them. The peer
    /// reads nothing, so the socket takes a region and only a part of the next one at once. The queue
    /// takes as many as it has room for, and leaves the others as they are. The same call then goes on
    /// with them, and it allocates nothing.
    fn a_send_queue_takes_the_regions_of_one_call_in_order_and_leaves_those_with_no_room(backend: Backend) {
        const FIRST: usize = 3;
        const LENS: [usize; 8] = [7, 0, AHEAD, 5, 0, 11, 13, 17];
        let total = FIRST + LENS.iter().sum::<usize>();
        let received = run(Config::new().backend(backend), move || async move {
            let (_listener, mut stream, mut peer) = connected().await;
            stream.set_send_limits(limits(4)).unwrap();
            let mut start = FIRST;
            let mut regions = LENS.map(|len| {
                start += len;
                Lease::from(numbered(start - len, len))
            });
            // The first send of a driver makes its room.
            stream.admit(Lease::from(numbered(0, FIRST))).unwrap();
            let before = count();
            let refused = stream.admit_vectored(&mut regions).unwrap_err();
            assert_eq!(count(), before);
            assert_eq!(refused.reason(), Reason::Full);
            let left = refused.into_inner();
            // The queue has room for four regions, and on Windows the first send still holds one place.
            assert!(left >= 5, "the queue took only the first {left} regions");
            let lens = regions.each_ref().map(Lease::initialized);
            assert_eq!((&lens[..left], &lens[left..]), (&[0; 8][..left], &LENS[left..]));

            let reader = thread::spawn(move || {
                let mut bytes = alloc::vec![0; total];
                peer.read_exact(&mut bytes).map(|()| bytes)
            });
            let end = loop {
                match stream.admit_vectored(&mut regions) {
                    Ok(end) => break end,
                    Err(refused) => {
                        assert_eq!(refused.reason(), Reason::Full);
                        let next = regions[refused.into_inner()].initialized();
                        stream.room(next).await.unwrap();
                    }
                }
            };
            assert_eq!(end, total as u64);
            stream.settled(end).await.unwrap();
            reader.join().unwrap().unwrap()
        });
        assert!(received == numbered(0, total), "the peer read other bytes");
    }

    /// A queue at rest sends the regions of one call with one call of the system. So a head and a short
    /// body reach the peer in one segment, and not in one for each region. This also holds for more
    /// regions than a send in the call of the caller takes.
    #[cfg(linux_kernel)]
    fn the_regions_of_one_call_reach_the_peer_in_one_segment(backend: Backend) {
        let segments = run(Config::new().backend(backend), move || async move {
            let (_listener, mut stream, mut peer) = connected().await;
            stream.set_send_limits(limits(64)).unwrap();
            let mut segments = Vec::new();
            for regions in [2, 12, 40] {
                let mut response = alloc::vec![Lease::from(alloc::vec![7; 100]); regions];
                let end = stream.admit_vectored(&mut response).unwrap();
                stream.settled(end).await.unwrap();
                peer.read_exact(&mut alloc::vec![0; 100 * regions]).unwrap();
                // `TCP_INFO` is 11. In `struct tcp_info`, `tcpi_data_segs_in` is at byte 152.
                let info: [u32; 39] = rssocket::option::get(peer.as_fd(), rssocket::sys::IPPROTO_TCP, 11).unwrap();
                segments.push(info[38]);
            }
            segments
        });
        assert_eq!(segments, [1, 2, 3]);
    }

    /// A send whose future dropped runs on, and the queue refuses a region until that send ended. Then the
    /// region goes behind its bytes. After a cancel that left a part of the bytes, the queue takes none. On
    /// Windows, a cancel does not stop a send that runs.
    fn a_send_queue_admits_behind_a_dropped_send_after_its_end(backend: Backend) {
        run(Config::new().backend(backend), || async {
            for cancels in [false, true] {
                let (_listener, mut stream, mut peer) = connected().await;
                stream.set_send_limits(SendLimits::default()).unwrap();
                let mut send = stream.send_all(Lease::from(alloc::vec![7; AHEAD])).unwrap();
                assert!(poll_fn(|cx| Poll::Ready(Pin::new(&mut send).poll(cx))).await.is_pending());
                if cancels {
                    send.cancel();
                }
                drop(send);
                let mut region = Lease::from(numbered(0, 10));
                // A cancelled send can end before this call: another worker can turn the driver of its home.
                if !cancels {
                    let refused = stream.admit(region).unwrap_err();
                    assert_eq!(refused.reason(), Reason::Busy);
                    region = refused.into_inner();
                }
                let reader = thread::spawn(move || {
                    let mut bytes = Vec::new();
                    peer.read_to_end(&mut bytes).map(|_| bytes)
                });
                let admitted = loop {
                    match stream.admit(region) {
                        Err(refused) if refused.reason() == Reason::Busy => region = refused.into_inner(),
                        admitted => break admitted.map_err(|refused| refused.reason()),
                    }
                    wake_after(Duration::from_millis(1)).await;
                };
                if cancels && cfg!(unix) {
                    assert_eq!(admitted, Err(Reason::Failed));
                    continue;
                }
                stream.settled(admitted.unwrap()).await.unwrap();
                stream.shutdown_write().unwrap().await.unwrap().unwrap();
                let bytes = reader.join().unwrap().unwrap();
                assert!(bytes.len() == AHEAD + 10 && bytes.ends_with(&numbered(0, 10)), "other bytes came");
            }
        });
    }

    /// A socket with no coalesced receive gets each datagram in its own receive, also after it had one:
    /// a transport turns it off when a network driver combines datagrams with no segment size. macOS has
    /// none to turn on.
    fn a_bound_udp_socket_turns_its_coalesced_receive_on_and_off(backend: Backend) {
        const SEGMENT: usize = 1000;
        run(Config::new().backend(backend), move || async move {
            let bind = || UdpSocket::bind(loopback(), UdpOptions::default()).unwrap();
            let mut sender = bind().await.unwrap().unwrap();
            let mut receiver = bind().await.unwrap().unwrap();
            for on in [false, true, false] {
                let set = receiver.set_gro(on);
                if cfg!(target_vendor = "apple") {
                    assert_eq!(set.err().map(|error| error.kind()), on.then_some(ErrorKind::Unsupported));
                    continue;
                }
                set.unwrap();
                let datagram = Datagram {
                    segment_size: Some(SEGMENT.try_into().unwrap()),
                    ..Datagram::new(Lease::from(numbered(0, 4 * SEGMENT)), receiver.local_addr())
                };
                sender.send_to(datagram).unwrap().await.unwrap().0.unwrap();
                let mut bytes = Vec::new();
                while bytes.len() < 4 * SEGMENT {
                    let (received, part) = receiver.recv_from(buffer(8 * SEGMENT)).unwrap().await.unwrap();
                    let Received { len, metadata, .. } = received.unwrap();
                    assert!(on || len == SEGMENT, "{len} bytes in one receive with no coalescing");
                    assert_eq!(metadata.segment_size, (len > SEGMENT).then_some(SEGMENT));
                    bytes.extend_from_slice(part.bytes());
                }
                assert!(bytes == numbered(0, 4 * SEGMENT), "other bytes came");
            }
        });
    }

    /// A range of 64 MiB from the middle of a file goes after the region before it, which waits for the
    /// peer, and before the region after it, each byte once, and the accepted prefix counts it. The
    /// limits have room for the two regions only: a range uses one place of a region, and its bytes
    /// stay in the file.
    #[cfg(unix)]
    fn a_file_range_between_two_regions_reaches_the_peer_once_and_in_order(backend: Backend) {
        const REGION: usize = 4096;
        const RANGE: usize = 64 << 20;
        const MIDDLE: usize = AHEAD + RANGE;
        let bytes = numbered(0, MIDDLE + REGION);
        let sent = bytes.clone();
        let received = run(Config::new().backend(backend), move || async move {
            let (_listener, mut stream, mut peer) = connected().await;
            let limits = SendLimits {
                regions: NonZeroU16::new(3).unwrap(),
                bytes: NonZeroUsize::new(AHEAD + REGION).unwrap(),
                zero_copy_bytes_min: None,
            };
            stream.set_send_limits(limits).unwrap();
            let range = FileRange::new(unnamed_file(&sent), AHEAD as u64..MIDDLE as u64);
            stream.admit(Lease::from(sent[..AHEAD].to_vec())).unwrap();
            let middle = stream.admit_file(range.clone()).unwrap();
            let end = stream.admit(Lease::from(sent[MIDDLE..].to_vec())).unwrap();
            assert_eq!((middle, end), (MIDDLE as u64, sent.len() as u64));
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

    /// A caller that needs a part of the bytes, such as the rest of a record, gets no byte after them.
    /// A poll that waits takes its buffer, and the bytes that come go to the next receive.
    fn a_polled_receive_takes_the_bytes_of_its_buffer_and_loses_none_to_another_receive(backend: Backend) {
        run(Config::new().backend(backend), || async {
            let (_listener, mut stream, mut peer) = connected().await;
            let mut spare = Some(buffer(4));
            let waits = poll_fn(|cx| Poll::Ready(stream.poll_recv(cx, &mut spare))).await;
            assert!(waits.is_pending() && spare.is_none());
            peer.write_all(b"headbody").unwrap();
            let (received, head) = poll_fn(|cx| stream.poll_recv(cx, &mut spare)).await.unwrap();
            assert_eq!((received.unwrap(), head.bytes()), (4, &b"head"[..]));
            let refused = poll_fn(|cx| stream.poll_recv(cx, &mut None)).await.unwrap_err();
            assert_eq!(refused.reason(), Reason::Buffers);
            let (received, body) = stream.recv(buffer(64)).unwrap().await.unwrap();
            assert_eq!((received.unwrap(), body.bytes()), (4, &b"body"[..]));

            let waits = poll_fn(|cx| Poll::Ready(stream.poll_recv(cx, &mut Some(buffer(64))))).await;
            assert!(waits.is_pending());
            peer.write_all(b"tail").unwrap();
            let (received, tail) = stream.recv(buffer(64)).unwrap().await.unwrap();
            assert_eq!((received.unwrap(), tail.bytes()), (4, &b"tail"[..]));
        });
    }

    /// After a selected receive, the driver can receive ahead. A receive of an exact size first ends
    /// that, and then its entry in the kernel writes into its buffer. It must go there one time, and
    /// its drop must cancel it. Else it takes the next bytes of the stream, into a buffer that the
    /// caller has back.
    fn a_receive_of_an_exact_size_after_a_selected_receive_takes_no_later_byte(backend: Backend) {
        run(Config::new().backend(backend), || async {
            let (_listener, mut stream, mut peer) = connected().await;
            for drops in [false, true] {
                peer.write_all(b"ahead").unwrap();
                let ahead = stream.recv_selected().unwrap().await.unwrap().unwrap();
                assert_eq!(ahead.bytes(), b"ahead");
                let mut receive = stream.recv(buffer(4)).unwrap();
                let waits = poll_fn(|cx| Poll::Ready(Pin::new(&mut receive).poll(cx))).await;
                assert!(waits.is_pending());
                wake_after(Duration::from_millis(50)).await;
                if drops {
                    drop(receive);
                } else {
                    peer.write_all(b"headbody").unwrap();
                    assert_eq!(receive.await.unwrap().1.bytes(), b"head");
                    assert_eq!(exactly(&mut stream, 4).await, b"body");
                }
                peer.write_all(b"tailmore").unwrap();
                assert_eq!(exactly(&mut stream, 4).await, b"tail");
                assert_eq!(exactly(&mut stream, 4).await, b"more");
            }
        });
    }

    /// The consumer holds each of the 4 receive buffers of the worker, and the budget has no room. So the
    /// receive of a fifth stream with data waits, with no `ENOBUFS`, until a buffer drops on another
    /// thread. The receive of a sixth stream waits until the budget has room, and each buffer stays held.
    fn a_selected_receive_with_no_free_buffer_waits_for_a_buffer_or_for_the_budget(backend: Backend) {
        let budget = Budget::new(NonZeroU64::new(1 << 30).unwrap());
        let slot = Layout::from_size_align(64, 64).unwrap();
        let runtime = Runtime::builder()
            .movable_workers(1)
            .receive_buffers(ReceiveBuffers::new(NonZeroU32::new(4).unwrap(), slot))
            .budget(budget.clone())
            .driver(Config::new().backend(backend))
            .build()
            .unwrap();
        run_on(runtime, || async move {
            let (mut streams, mut held) = (Vec::new(), Vec::new());
            for _ in 0..6 {
                let (listener, stream, mut peer) = connected().await;
                peer.write_all(b"data").unwrap();
                streams.push((listener, stream, peer));
            }
            let (holders, waiting) = streams.split_at_mut(4);
            for (_, stream, _) in holders {
                held.push(stream.recv_selected().unwrap().await.unwrap().unwrap());
            }
            let rest = budget.reserve(budget.available()).unwrap();
            let returned: [Box<dyn Send>; 2] = [Box::new(held.pop().unwrap()), Box::new(rest)];
            for ((_, stream, _), returned) in waiting.iter_mut().zip(returned) {
                let mut receive = stream.recv_selected().unwrap();
                for _ in 0..20 {
                    let waits = poll_fn(|cx| Poll::Ready(Pin::new(&mut receive).poll(cx))).await;
                    assert!(waits.is_pending(), "the receive ended with no buffer");
                    wake_after(Duration::from_millis(5)).await;
                }
                let returns = thread::spawn(move || {
                    thread::sleep(Duration::from_millis(50));
                    drop(returned);
                });
                let buffer = receive.await.unwrap().unwrap();
                assert_eq!(buffer.bytes(), b"data");
                held.push(buffer);
                returns.join().unwrap();
            }
        });
    }

    /// The next record that `stream` receives, or `None` at the end of the stream.
    #[cfg(ktls_io)]
    async fn next(stream: &mut TcpStream) -> Option<(ContentType, Vec<u8>)> {
        let received = stream.recv_record().await.unwrap().unwrap();
        received.map(|(buffer, content_type)| (content_type, buffer.bytes().to_vec()))
    }

    /// The next `len` bytes that `stream` receives, with receives that take no byte after them.
    async fn exactly(stream: &mut TcpStream, len: usize) -> Vec<u8> {
        let mut bytes = Vec::new();
        while bytes.len() < len {
            let (received, part) = stream.recv(buffer(len - bytes.len())).unwrap().await.unwrap();
            assert!(received.unwrap() > 0, "the stream ended");
            bytes.extend_from_slice(part.bytes());
        }
        bytes
    }

    /// An alert that arrives as application data, or that passes the bytes before it, breaks the
    /// connection, and so does a KeyUpdate. The next keys go in only on a kernel whose probe reports the
    /// key update.
    #[cfg(ktls_io)]
    fn records_keep_their_type_and_their_order_and_a_key_update_gives_its_probed_result(backend: Backend) {
        run(Config::new().backend(backend), || async {
            let (_listener, mut stream, mut peer) = connected().await;
            stream.set_send_limits(limits(6)).unwrap();
            stream.install_send_keys(&SENT, FIRST).unwrap();
            stream.install_receive_keys(&RECEIVED, FIRST).unwrap();
            let (mut opened, mut sealed) = (Traffic::new(&SENT, FIRST), Traffic::new(&RECEIVED, FIRST));
            let updates = ktls::probe().unwrap().key_update;
            let data = |bytes: &[u8]| (ContentType::APPLICATION_DATA, bytes.to_vec());

            let mut end = 0;
            for (content_type, content) in RECORDS {
                stream.admit(Lease::from(b"before".to_vec())).unwrap();
                end = stream.admit_record(content_type, Lease::from(content.to_vec())).unwrap();
            }
            stream.settled(end).await.unwrap();
            for (content_type, content) in RECORDS {
                assert_eq!(opened.open(&record(&mut peer)), data(b"before"));
                assert_eq!(opened.open(&record(&mut peer)), (content_type, content.to_vec()));
            }
            let keys = keys(Suite::Aes128Gcm, 0x13);
            let installed = stream.install_send_keys(&keys, 0);
            if updates.send {
                installed.unwrap();
                let end = stream.admit(Lease::from(b"next".to_vec())).unwrap();
                stream.settled(end).await.unwrap();
                assert_eq!(Traffic::new(&keys, 0).open(&record(&mut peer)), data(b"next"));
            } else {
                assert_eq!(ktls::Error::of(&installed.unwrap_err()), Some(ktls::Error::NoKeyUpdate));
            }

            let flight = RECORDS.map(|(content_type, content)| sealed.seal(content_type, content));
            peer.write_all(&flight.concat()).unwrap();
            for (content_type, content) in RECORDS {
                assert_eq!(next(&mut stream).await, Some((content_type, content.to_vec())));
            }
            if updates.receive {
                peer.write_all(&Traffic::new(&keys, 0).seal(ContentType::APPLICATION_DATA, b"next")).unwrap();
                let expired = stream.recv_record().await.unwrap().unwrap_err();
                assert_eq!(ktls::Error::of(&expired), Some(ktls::Error::KeyExpired));
                stream.install_receive_keys(&keys, 0).unwrap();
                assert_eq!(next(&mut stream).await, Some(data(b"next")));
            } else {
                let refused = stream.install_receive_keys(&keys, 0).unwrap_err();
                assert_eq!(ktls::Error::of(&refused), Some(ktls::Error::NoKeyUpdate));
            }
        });
    }

    /// The caller opens the records of the handshake itself, and the peer sends more records before the
    /// kernel has the keys. On io_uring, a local stream then holds them at its driver and receives
    /// ahead, and refuses the keys until a receive of an exact size waited. Each record arrives once and
    /// in order, from the caller or from the kernel.
    #[cfg(ktls_io)]
    fn the_kernel_opens_the_first_record_after_those_that_the_caller_took(backend: Backend) {
        const HEADER: usize = 5;
        run(Config::new().backend(backend), || async {
            let (_listener, mut stream, mut peer) = connected().await;
            let (mut sealed, mut opened) = (Traffic::new(&RECEIVED, FIRST), Traffic::new(&RECEIVED, FIRST));
            let mut flight = |numbers: core::ops::Range<u8>| -> Vec<u8> {
                numbers.flat_map(|number| sealed.seal(ContentType::APPLICATION_DATA, &[number; 100])).collect()
            };
            // The first receive takes a part of the first record, and the peer goes on.
            let ahead = flight(0..4);
            peer.write_all(&ahead[..60]).unwrap();
            let mut current = Vec::new();
            while current.len() < 60 {
                current.extend_from_slice(stream.recv_selected().unwrap().await.unwrap().unwrap().bytes());
            }
            peer.write_all(&ahead[60..]).unwrap();
            wake_after(Duration::from_millis(50)).await;

            let (mut received, mut sent) = (Vec::new(), 4);
            loop {
                if current.is_empty() {
                    current = exactly(&mut stream, HEADER).await;
                }
                let len = HEADER + usize::from(u16::from_be_bytes([current[3], current[4]]));
                current.extend(exactly(&mut stream, len - current.len()).await);
                received.push(opened.open(&core::mem::take(&mut current)).1);
                match stream.install_receive_keys(&RECEIVED, FIRST + received.len() as u64) {
                    Ok(()) => break,
                    Err(error) => assert_eq!(error.kind(), ErrorKind::ResourceBusy, "{error}"),
                }
                if received.len() == usize::from(sent) {
                    assert!(sent < 8, "the stream refuses its keys after each record");
                    peer.write_all(&flight(sent..sent + 1)).unwrap();
                    sent += 1;
                }
            }
            peer.write_all(&flight(sent..sent + 2)).unwrap();
            let mut bytes = received.concat();
            while bytes.len() < 100 * usize::from(sent + 2) {
                let (content_type, more) = next(&mut stream).await.unwrap();
                assert_eq!(content_type, ContentType::APPLICATION_DATA);
                bytes.extend(more);
            }
            assert!(bytes == (0..sent + 2).flat_map(|number| [number; 100]).collect::<Vec<_>>());
        });
    }

    /// A caller that repeats a plain receive after the error of an alert must not wait: no more bytes
    /// come for the readiness of the stream.
    #[cfg(ktls_io)]
    fn a_plain_receive_fails_at_an_alert_each_time_and_leaves_it_to_a_receive_of_a_record(backend: Backend) {
        const EIO: i32 = 5;
        run(Config::new().backend(backend), || async {
            let (_listener, mut stream, mut peer) = connected().await;
            stream.install_receive_keys(&RECEIVED, FIRST).unwrap();
            let alert = Traffic::new(&RECEIVED, FIRST).seal(ContentType::ALERT, &[1, 0]);
            peer.write_all(&alert).unwrap();
            for _ in 0..3 {
                let (received, _buffer) = stream.recv(buffer(64)).unwrap().await.unwrap();
                assert_eq!(received.unwrap_err().raw_os_error(), Some(EIO));
            }
            assert_eq!(next(&mut stream).await, Some((ContentType::ALERT, alloc::vec![1, 0])));
        });
    }

    /// The kernel gives a count of 0 for an empty record that an alert follows, as at the end of the
    /// stream. A caller that ends there reads a clean close of the peer as a cut.
    #[cfg(ktls_io)]
    fn an_empty_record_before_an_alert_does_not_end_the_stream(backend: Backend) {
        run(Config::new().backend(backend), || async {
            let (_listener, mut stream, mut peer) = connected().await;
            stream.install_receive_keys(&RECEIVED, FIRST).unwrap();
            let mut sealed = Traffic::new(&RECEIVED, FIRST);
            let empty = sealed.seal(ContentType::APPLICATION_DATA, b"");
            peer.write_all(&[empty, sealed.seal(ContentType::ALERT, &[1, 0])].concat()).unwrap();
            drop(peer);
            let mut record = next(&mut stream).await;
            if record == Some((ContentType::APPLICATION_DATA, Vec::new())) {
                record = next(&mut stream).await;
            }
            assert_eq!(record, Some((ContentType::ALERT, alloc::vec![1, 0])));
            assert_eq!(next(&mut stream).await, None);
        });
    }

    /// Nothing seals the bytes that go, and nothing opened the bytes that come. An alert in clear breaks
    /// the protocol, and plain bytes that pass as the content of a record are a forgery.
    #[cfg(ktls_io)]
    fn a_stream_with_no_keys_sends_no_record_and_gives_no_bytes_as_one(backend: Backend) {
        run(Config::new().backend(backend), || async {
            let (_listener, mut stream, mut peer) = connected().await;
            stream.set_send_limits(limits(2)).unwrap();
            let refused = stream.admit_record(ContentType::ALERT, Lease::from(alloc::vec![1, 0])).unwrap_err();
            assert_eq!(refused.reason(), Reason::Unsupported);
            assert_eq!(refused.into_inner().bytes(), [1, 0]);
            peer.write_all(b"plain").unwrap();
            let error = stream.recv_record().await.unwrap().unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidData);
            stream.close().unwrap().await.unwrap();
            assert_eq!(peer.read(&mut [0; 8]).unwrap(), 0, "bytes went in clear");
        });
    }

    /// The bytes that the queue admitted before the keys are plain. Keys that go in while such a byte
    /// waits would seal it, and the peer would read a broken stream.
    #[cfg(ktls_io)]
    fn the_send_keys_wait_for_the_bytes_of_the_queue(backend: Backend) {
        run(Config::new().backend(backend), || async {
            let (_listener, mut stream, mut peer) = connected().await;
            stream.set_send_limits(limits(2)).unwrap();
            let end = stream.admit(Lease::from(numbered(0, AHEAD))).unwrap();
            let refused = stream.install_send_keys(&SENT, FIRST).unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::ResourceBusy);
            let reader = thread::spawn(move || {
                let mut bytes = alloc::vec![0; AHEAD];
                peer.read_exact(&mut bytes).map(|()| (bytes, peer))
            });
            stream.settled(end).await.unwrap();
            let (bytes, mut peer) = reader.join().unwrap().unwrap();
            assert!(bytes == numbered(0, AHEAD), "the peer read other bytes");
            stream.install_send_keys(&SENT, FIRST).unwrap();
            let end = stream.admit(Lease::from(b"sealed".to_vec())).unwrap();
            stream.settled(end).await.unwrap();
            let opened = Traffic::new(&SENT, FIRST).open(&record(&mut peer));
            assert_eq!(opened, (ContentType::APPLICATION_DATA, b"sealed".to_vec()));
        });
    }

    /// The kernel seals the bytes of a file in more than one call, because the peer reads late. The alert
    /// after them waits for the last byte, and keeps its type.
    #[cfg(ktls_io)]
    fn a_file_range_goes_in_records_before_the_alert_after_it(backend: Backend) {
        run(Config::new().backend(backend), || async {
            let (_listener, mut stream, mut peer) = connected().await;
            stream.set_send_limits(limits(3)).unwrap();
            stream.install_send_keys(&SENT, FIRST).unwrap();
            let bytes = numbered(0, 4 + AHEAD);
            let range = FileRange::new(unnamed_file(&bytes), 4..bytes.len() as u64);
            stream.admit(Lease::from(bytes[..4].to_vec())).unwrap();
            stream.admit_file(range).unwrap();
            let end = stream.admit_record(ContentType::ALERT, Lease::from(alloc::vec![1, 0])).unwrap();
            let reader = thread::spawn(move || {
                let (mut opened, mut content) = (Traffic::new(&SENT, FIRST), Vec::new());
                loop {
                    match opened.open(&record(&mut peer)) {
                        (ContentType::APPLICATION_DATA, more) => content.extend(more),
                        last => return (content, last),
                    }
                }
            });
            stream.settled(end).await.unwrap();
            let (content, last) = reader.join().unwrap();
            assert!(content == bytes, "the peer read other bytes");
            assert_eq!(last, (ContentType::ALERT, alloc::vec![1, 0]));
        });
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
