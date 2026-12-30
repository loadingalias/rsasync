//! The zero-copy sends of the send queue of a movable stream: the close and reset laws of a stream of
//! a driver, on the movable surface. On epoll, that queue copies, so nothing waits for the peer.

use core::future::{Future, poll_fn};
use core::num::{NonZeroU64, NonZeroUsize};
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::thread;
use std::time::Instant;
use std::vec::Vec;

use super::{
    LARGE_REGION, Log, WAIT_MAX, deadline_after, deadline_clock, drive, host, numbered, pass_drain_limit, recorded,
    stream_to_a_receiver, taken, turn_a_while, turn_until,
};
use crate::buffer::{Backing, Buffer as _, Lease, WriteLoan};
use crate::capacity::Budget;
use crate::driver::suite::{self, Backend};
use crate::driver::{
    Closed, Config, Direction, Driver, PlainFd, QueueHandle, Reason, SendLimits, TcpOptions, TcpStream,
};
use crate::time::Suspend;

/// The bytes of a region that the queue copies.
const SMALL: usize = 4096;
/// The copied bytes before a large region. The kernel moves them slowly to a peer that reads no byte.
const HEAD: usize = 64 << 10;

/// Runs `case` in an owner whose budget pays for the queues.
fn owned(case: impl FnOnce()) {
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let mut owner = crate::task::LocalOwner::new(&budget, 1).unwrap();
    owner.block_on(async { case() });
}

/// A movable stream to this host that sends a numbered stream through its queue.
struct Stream {
    socket: PlainFd,
    write: Direction,
    queue: QueueHandle,
    admitted: usize,
}

impl Stream {
    /// With its peer on `driver`, which has the smallest receive buffer and reads no byte. The
    /// kernel holds `head` copied bytes, so the release of a later region waits for the peer.
    fn new(driver: &mut Driver, head: usize) -> (Self, TcpStream) {
        let (mut stream, peer) = Self::to_a_receiver(driver, Some(1));
        stream.copy(driver, head);
        (stream, peer)
    }

    /// With its peer on `driver`, which has the given receive buffer.
    fn to_a_receiver(driver: &mut Driver, receive_buffer: Option<u32>) -> (Self, TcpStream) {
        let (stream, peer) = stream_to_a_receiver(driver, host(), receive_buffer);
        let socket = driver.release_stream(stream).unwrap();
        let socket = driver.adopt_plain_stream(socket).unwrap();
        let queue = QueueHandle::new(SendLimits {
            bytes: NonZeroUsize::new(8 << 20).unwrap(),
            zero_copy_bytes_min: NonZeroUsize::new(LARGE_REGION),
            ..SendLimits::default()
        })
        .unwrap();
        queue.lend(&socket);
        let stream = Self {
            socket,
            write: Direction::default(),
            queue,
            admitted: 0,
        };
        (stream, peer)
    }

    /// Admits a region of `len` bytes with the release hook of `log`. Gives the offset after it.
    fn admit(&mut self, driver: &mut Driver, log: &Log, len: usize) -> u64 {
        let mut region = WriteLoan::new(recorded(log, len));
        assert_eq!(region.fill_from(&numbered(self.admitted, len)), len);
        self.admitted += len;
        self.queue
            .admit(driver, &self.socket, &mut self.write, Lease::from(region.into_inner()))
            .unwrap()
    }

    /// Admits a region as [`admit`](Self::admit) does, and turns `driver` until the kernel took it.
    fn send(&mut self, driver: &mut Driver, log: &Log, len: usize) {
        let end = self.admit(driver, log, len);
        turn_until(driver, "the send of a region", |_| self.queue.accepted().bytes == end);
    }

    /// Sends `len` bytes in small regions. One at a time, no send reaches the zero-copy threshold.
    fn copy(&mut self, driver: &mut Driver, len: usize) {
        for _ in 0..len / SMALL {
            self.send(driver, &Log::default(), SMALL);
        }
    }

    fn close(self, driver: &mut Driver) -> impl Future<Output = Closed> + Unpin + use<> {
        let parts = (self.socket, Direction::default(), self.write, Some(self.queue));
        let mut close = Direction::close(driver, parts).unwrap();
        poll_fn(move |cx| {
            close
                .poll(cx, |_, held| held.closed)
                .map(|closed| closed.unwrap().unwrap())
        })
    }
}

/// Whether the region with the release hook of `log` dropped. It leaves the record there.
fn released(log: &Log) -> bool {
    !log.lock().unwrap().is_empty()
}

/// Gives `peer` a large receive buffer. With the smallest one, the last bytes can wait many seconds for
/// a window probe.
fn grow(driver: &mut Driver, peer: &TcpStream) {
    let options = TcpOptions {
        receive_buffer: Some(1 << 20),
        ..TcpOptions::default()
    };
    driver.set_options(peer, options).unwrap();
}

/// Receives at most `len` bytes at `peer`, and fewer only at the end of the stream.
fn read(driver: &mut Driver, peer: &mut TcpStream, len: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    while bytes.len() < len {
        let room = (len - bytes.len()).min(65536);
        let receive = driver.recv(peer, Backing::from(Vec::with_capacity(room))).unwrap();
        let (count, buffer) = drive(driver, receive).unwrap();
        if count.unwrap() == 0 {
            break;
        }
        bytes.extend_from_slice(buffer.bytes());
    }
    bytes
}

/// A large region drops at its release notice, not at its send result, and the next region does not
/// wait for that notice. The progress then counts its bytes. The peer reads each byte in order.
pub(in crate::driver) fn a_movable_queue_drops_a_large_region_at_its_release_and_not_at_its_send_result(
    backend: Backend,
) {
    owned(|| {
        let lends = backend != Backend::Epoll;
        let mut driver = suite::driver(Config::new(), backend);
        let log = Log::default();
        let (mut stream, mut peer) = Stream::new(&mut driver, HEAD);
        stream.send(&mut driver, &log, LARGE_REGION);
        stream.copy(&mut driver, SMALL);
        turn_a_while(&mut driver);
        let counted = |stream: &Stream| {
            let progress = stream.queue.accepted();
            progress.zero_copy_bytes + progress.copied_bytes
        };
        assert_eq!((released(&log), counted(&stream)), (!lends, 0));

        grow(&mut driver, &peer);
        let bytes = read(&mut driver, &mut peer, stream.admitted);
        assert!(bytes == numbered(0, stream.admitted), "the peer read other bytes");
        if lends {
            turn_until(&mut driver, "the release of the region", |_| counted(&stream) > 0);
            assert_eq!(counted(&stream), LARGE_REGION as u64);
            assert_eq!(taken(&log), ["released"]);
        }
        let close = stream.close(&mut driver);
        assert_eq!(drive(&mut driver, close).pending_releases(), 0);
        let teardown = driver.teardown().unwrap();
        assert_eq!((teardown.detached(), teardown.resets()), (0, 0));
    });
}

/// Another worker closes the stream while its home has a send in the kernel and a release that
/// waits. The close ends that send, waits for no peer, and counts the release. The peer then reads
/// each byte that the kernel took and the end of the stream, and each region drops once.
pub(in crate::driver) fn a_movable_close_at_another_home_leaves_the_peer_each_byte_that_the_kernel_took(
    backend: Backend,
) {
    owned(|| {
        let lends = backend != Backend::Epoll;
        let [mut home, mut other] = [0; 2].map(|_| suite::driver(Config::new(), backend));
        let logs: [Log; 2] = Default::default();
        let (mut stream, mut peer) = Stream::new(&mut home, HEAD);
        stream.send(&mut home, &logs[0], LARGE_REGION);
        // More than the buffers of both sockets hold, and less than the limit of locked memory.
        let end = stream.admit(&mut home, &logs[1], 6 << 20);
        turn_a_while(&mut home);
        let took = stream.queue.accepted().bytes;
        assert!(took < end, "the kernel took each byte");

        let mut close = stream.close(&mut other);
        let start = Instant::now();
        let closed = loop {
            home.turn().unwrap();
            other.turn().unwrap();
            if let Poll::Ready(closed) = Pin::new(&mut close).poll(&mut Context::from_waker(Waker::noop())) {
                break closed;
            }
            assert!(start.elapsed() < WAIT_MAX, "the close waits for the peer");
            thread::sleep(Duration::from_millis(1));
        };
        assert_eq!(closed.pending_releases() > 0, lends);
        assert_eq!(home.turn().unwrap().deadline().is_some(), lends);
        assert_eq!(logs.each_ref().map(released), [!lends; 2]);

        grow(&mut home, &peer);
        let bytes = read(&mut home, &mut peer, usize::MAX);
        assert!(
            bytes == numbered(0, took.try_into().unwrap()),
            "the peer read other bytes"
        );
        turn_until(&mut home, "each release", |home| !home.table.has_releases());
        assert_eq!(logs.each_ref().map(taken), [["released"], ["released"]]);
        let teardown = home.teardown().unwrap();
        assert_eq!((teardown.detached(), teardown.resets()), (u32::from(lends), 0));
    });
}

/// The kernel refuses the pages of a zero-copy send above `RLIMIT_MEMLOCK`, unless the process has
/// `CAP_IPC_LOCK`. The queue then copies that region, so it drops with no release notice, and the
/// stream goes on. A stream of a driver has the same rule.
pub(in crate::driver) fn a_send_queue_copies_a_region_whose_zero_copy_send_the_kernel_refuses(backend: Backend) {
    /// Linux, include/uapi/asm-generic/resource.h.
    const RLIMIT_MEMLOCK: core::ffi::c_int = 8;
    owned(|| {
        let mut driver = suite::driver(Config::new(), backend);
        let logs: [Log; 2] = Default::default();
        let (mut stream, mut peer) = stream_to_a_receiver(&mut driver, host(), None);
        let limits = SendLimits {
            zero_copy_bytes_min: NonZeroUsize::new(LARGE_REGION),
            ..SendLimits::default()
        };
        let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
        driver.set_send_limits(&mut stream, limits, &budget).unwrap();
        let (mut movable, mut other) = Stream::to_a_receiver(&mut driver, None);
        crate::runtime::tests::with_limit(RLIMIT_MEMLOCK, 0, || {
            let mut region = WriteLoan::new(recorded(&logs[0], LARGE_REGION));
            assert_eq!(region.fill_from(&numbered(0, LARGE_REGION)), LARGE_REGION);
            let end = driver.admit(&mut stream, Lease::from(region.into_inner())).unwrap();
            turn_until(&mut driver, "the send of a stream of the driver", |driver| {
                driver.accepted(&stream).unwrap().bytes == end
            });
            movable.send(&mut driver, &logs[1], LARGE_REGION);
        });
        assert_eq!(logs.each_ref().map(taken), [["released"], ["released"]]);
        for progress in [driver.accepted(&stream).unwrap(), movable.queue.accepted()] {
            assert_eq!((progress.zero_copy_bytes, progress.copied_bytes), (0, 0));
        }
        for peer in [&mut peer, &mut other] {
            let bytes = read(&mut driver, peer, LARGE_REGION);
            assert!(bytes == numbered(0, LARGE_REGION), "the peer read other bytes");
        }
        driver.teardown().unwrap();
    });
}

/// A release renews the drain limit of the stream that closed first, so the younger stream has the
/// earlier limit. Budget pressure still resets the stream that closed first.
#[test]
fn pressure_resets_the_movable_stream_that_closed_first_after_its_limit_renews() {
    const LIMIT: Duration = Duration::from_millis(500);
    owned(|| {
        let mut driver = suite::driver(Config::new().drain_limit(LIMIT, Suspend::Pauses), Backend::Kernel);
        let older: [Log; 2] = Default::default();
        // The kernel links the notices of one packet buffer of 64 KiB. The last region begins after it.
        let (mut stream, mut peer) = Stream::new(&mut driver, SMALL);
        stream.send(&mut driver, &older[0], LARGE_REGION);
        stream.copy(&mut driver, HEAD - LARGE_REGION);
        stream.send(&mut driver, &older[1], LARGE_REGION);
        let close = stream.close(&mut driver);
        assert_eq!(drive(&mut driver, close).pending_releases(), 2);
        let first = driver.turn().unwrap().deadline().expect("the stream has a drain limit");
        read(&mut driver, &mut peer, HEAD);
        turn_until(&mut driver, "the first release", |_| released(&older[0]));

        let younger = Log::default();
        let (mut other, _peer) = Stream::new(&mut driver, HEAD);
        other.send(&mut driver, &younger, LARGE_REGION);
        // Separate the limits, so that the younger one cannot end in the check of the pressure.
        let clock = deadline_clock();
        let halfway = deadline_after(clock, LIMIT / 2);
        while !halfway.is_reached(clock.now()).unwrap() {
            driver.wait_until(halfway, clock).unwrap();
        }
        let close = other.close(&mut driver);
        drive(&mut driver, close);
        assert!(
            !first.is_reached(clock.now()).unwrap(),
            "the first limit came too early"
        );
        pass_drain_limit(&mut driver, first).expect("the younger stream has its limit");
        assert_eq!(driver.detached.resets, 0);

        let refused = driver.set_send_limits(&mut peer, SendLimits::default(), &Budget::new(NonZeroU64::MIN));
        assert_eq!(refused.unwrap_err().reason(), Reason::Budget);
        turn_until(&mut driver, "the last release of the older stream", |_| {
            released(&older[1])
        });
        assert_eq!(driver.detached.resets, 1);
        assert!(!released(&younger), "the pressure reset the younger stream");
        assert_eq!(driver.teardown().unwrap().resets(), 2);
        assert_eq!(taken(&younger), ["released"]);
    });
}

/// Teardown waits for no peer. It resets a closed stream and an open one, each with a release that
/// waits, and it returns after both releases.
#[test]
fn teardown_resets_each_movable_stream_that_waits_for_a_release() {
    owned(|| {
        let mut driver = suite::driver(Config::new(), Backend::Kernel);
        let logs: [Log; 2] = Default::default();
        let [(closed, _peer), (_open, _other)] = logs.each_ref().map(|log| {
            let (mut stream, peer) = Stream::new(&mut driver, HEAD);
            stream.send(&mut driver, log, LARGE_REGION);
            (stream, peer)
        });
        let close = closed.close(&mut driver);
        assert_eq!(drive(&mut driver, close).pending_releases(), 1);
        assert!(!logs.iter().any(released));
        let teardown = driver.teardown().unwrap();
        assert_eq!((teardown.detached(), teardown.resets()), (2, 2));
        assert_eq!(logs.each_ref().map(taken), [["released"], ["released"]]);
    });
}
