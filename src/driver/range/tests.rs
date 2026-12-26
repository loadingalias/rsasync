use alloc::vec::Vec;
use core::future::Future as _;
use core::num::NonZeroU64;
use core::pin::Pin;
use core::task::{Context, Waker};
use std::io::{ErrorKind, Read as _};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::ExitStatusExt as _;
use std::process::Command;
use std::sync::{Arc, mpsc};
use std::thread;

use super::super::signal::tests::use_default;
use super::super::suite::{self, Backend};
use super::super::tests::{QUEUE, connected, drive, driver, numbered, queued, turn_a_while, turn_until, unnamed_file};
use super::super::{Cache, Config, Driver, OpenOptions, Reason, WriteHalf};
use super::FileRange;
use crate::blocking::{self, Service};
use crate::buffer::Lease;
use crate::capacity::Budget;
#[cfg(ktls_io)]
use crate::ktls::{ContentType, Keys};

/// The bytes of one range: more than the buffers of a connection of [`queued`] take at one time.
const RANGE: usize = 4 << 20;

/// A blocking service with one thread and `jobs` job slots, charged to `budget`.
fn service(budget: &Budget, jobs: u32) -> Service {
    let config = blocking::Config::new().threads(1).jobs(jobs).stack(256 << 10);
    Service::new(budget, config).unwrap()
}

/// A blocking service with `jobs` job slots. A job holds its one thread, and one of the slots, until
/// the drop of the sender.
fn busy(jobs: u32) -> (Service, mpsc::Sender<()>) {
    let service = service(&Budget::new(NonZeroU64::new(1 << 20).unwrap()), jobs);
    let (release, held) = mpsc::channel::<()>();
    drop(service.submitter().submit(move || held.recv().is_ok()).unwrap());
    (service, release)
}

/// A driver that sends its file ranges on `service`.
fn driver_on(service: &Service) -> Driver {
    let mut driver = driver(Config::new());
    driver.use_blocking(service.submitter());
    driver
}

/// The bytes of the send queue of `stream` that the kernel took, with no error.
fn went(driver: &mut Driver, stream: &impl AsRef<WriteHalf>) -> u64 {
    let progress = driver.accepted(stream).unwrap();
    assert!(
        progress.error.is_none(),
        "{:?} after {} bytes",
        progress.error,
        progress.bytes
    );
    progress.bytes
}

/// A teardown of a driver whose send queue holds file ranges that the peer never reads ends with no
/// wait for the peer, and lets go of the file.
pub(in crate::driver) fn a_teardown_with_queued_file_ranges_ends_and_lets_go_of_the_file(backend: Backend) {
    let service = service(&Budget::new(NonZeroU64::new(1 << 20).unwrap()), 8);
    let mut driver = suite::driver(Config::new(), backend);
    driver.use_blocking(service.submitter());
    let (mut stream, _peer) = queued(&mut driver, QUEUE);
    let file = unnamed_file(&numbered(0, 4 * RANGE));
    let range = FileRange::new(Arc::clone(&file), 0..4 * RANGE as u64);
    driver.admit_file(&mut stream, range.clone()).unwrap();
    driver.admit(&mut stream, Lease::from(numbered(0, 4096))).unwrap();
    driver.admit_file(&mut stream, range).unwrap();
    turn_a_while(&mut driver);
    let bytes = went(&mut driver, &stream);
    assert!(bytes > 0 && bytes < 4 * RANGE as u64, "the kernel took {bytes} bytes");
    driver.teardown().unwrap();
    assert_eq!(Arc::strong_count(&file), 1);
}

/// The ranges of many streams take four job slots of the service at most, so the other jobs of a
/// runtime, such as its file calls and its spawns, still get one. Each range then goes in full.
#[test]
fn the_ranges_of_many_streams_leave_the_service_to_its_other_jobs() {
    let (service, release) = busy(6);
    let mut driver = driver_on(&service);
    let bytes = numbered(0, RANGE);
    let file = unnamed_file(&bytes);
    let (mut streams, peers): (Vec<_>, Vec<_>) = (0..8).map(|_| queued(&mut driver, QUEUE)).unzip();
    for stream in &mut streams {
        let range = FileRange::new(Arc::clone(&file), 0..RANGE as u64);
        assert_eq!(driver.admit_file(stream, range).unwrap(), RANGE as u64);
    }
    turn_a_while(&mut driver);
    // The job that holds the thread and four ranges have a slot each, so one is free.
    let mut other = service.submitter().submit(|| 7).unwrap();
    let full = service.submitter().submit(|| 8).unwrap_err();
    assert_eq!(full.reason(), blocking::Reason::Full);
    drop(release);
    assert_eq!(other.wait_blocking().unwrap(), 7);

    let readers: Vec<_> = peers
        .into_iter()
        .map(|mut peer| {
            thread::spawn(move || {
                let mut received = alloc::vec![0; RANGE];
                peer.read_exact(&mut received).unwrap();
                received
            })
        })
        .collect();
    turn_until(&mut driver, "each range", |driver| {
        streams.iter().all(|stream| went(driver, stream) == RANGE as u64)
    });
    for reader in readers {
        assert!(reader.join().unwrap() == bytes, "a peer read other bytes");
    }
}

/// The queue pays for each step of its ranges at the first one, so an admitted range goes in full
/// while the budget of the queue and of the service has no free unit.
#[test]
fn an_admitted_range_goes_in_full_while_the_budget_is_full() {
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let service = service(&budget, 8);
    let mut driver = driver_on(&service);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    driver.set_send_limits(&mut stream, QUEUE, &budget).unwrap();
    let bytes = numbered(0, 4 * RANGE);
    let range = FileRange::new(unnamed_file(&bytes), 0..bytes.len() as u64);
    let end = driver.admit_file(&mut stream, range).unwrap();
    let _rest = budget.reserve(budget.available()).unwrap();

    let reader = thread::spawn(move || {
        let mut received = alloc::vec![0; 4 * RANGE];
        peer.read_exact(&mut received).unwrap();
        received
    });
    turn_until(&mut driver, "each byte of the range", |driver| {
        went(driver, &stream) == end
    });
    assert_eq!(budget.available(), 0);
    assert!(reader.join().unwrap() == bytes, "the peer read other bytes");
}

/// A peer that closed its socket ends the range with an error of the queue. `sendfile` has no flag
/// against `SIGPIPE`, whose default action would end a process that does not ignore the signal, such
/// as a C host. A child that a later job of the same thread starts still gets the signal.
#[test]
fn a_range_to_a_closed_peer_fails_the_queue_and_raises_no_sigpipe() {
    const SIGPIPE: i32 = 13;
    use_default(SIGPIPE);
    let service = service(&Budget::new(NonZeroU64::new(1 << 20).unwrap()), 8);
    let mut driver = driver_on(&service);
    let (mut stream, peer) = queued(&mut driver, QUEUE);
    drop(peer);
    let range = FileRange::new(unnamed_file(&numbered(0, RANGE)), 0..RANGE as u64);
    driver.admit_file(&mut stream, range).unwrap();
    turn_until(&mut driver, "the error of the peer", |driver| {
        driver.accepted(&stream).unwrap().error.is_some()
    });
    let kind = driver.accepted(&stream).unwrap().error.map(|error| error.kind());
    assert!(
        matches!(kind, Some(ErrorKind::BrokenPipe | ErrorKind::ConnectionReset)),
        "the range failed with {kind:?}"
    );

    let child = || Command::new("sh").args(["-c", "kill -PIPE $$"]).status();
    let status = service.submitter().submit(child).unwrap().wait_blocking().unwrap();
    assert_eq!(status.unwrap().signal(), Some(SIGPIPE));
}

/// The calls of a record have a flag against that signal. A session can send its last alert after the
/// peer closed.
#[cfg(ktls_io)]
#[test]
fn a_record_to_a_closed_peer_fails_the_queue_and_raises_no_sigpipe() {
    const SIGPIPE: i32 = 13;
    use_default(SIGPIPE);
    let mut driver = driver(Config::new());
    let (mut stream, peer) = queued(&mut driver, QUEUE);
    let keys = Keys::Aes128Gcm {
        key: [0x11; 16],
        iv: [0x22; 12],
    };
    driver.install_send_keys(&mut stream, &keys, 0).unwrap();
    drop(peer);
    turn_until(&mut driver, "the error of the peer", |driver| {
        let alert = Lease::from(alloc::vec![1, 0]);
        let admitted = driver.admit_record(&mut stream, ContentType::ALERT, alert);
        admitted.is_err_and(|refused| refused.reason() == Reason::Failed)
    });
    let kind = driver.accepted(&stream).unwrap().error.map(|error| error.kind());
    assert!(
        matches!(kind, Some(ErrorKind::BrokenPipe | ErrorKind::ConnectionReset)),
        "the record failed with {kind:?}"
    );
}

/// The job of a range that waits for a thread outlives a drop of its driver, and names its socket by
/// number. It sends to no socket that the process made after the drop.
#[test]
fn a_job_that_outlives_its_driver_sends_to_no_later_socket() {
    let (service, release) = busy(8);
    let mut driver = driver_on(&service);
    let (mut stream, _peer) = queued(&mut driver, QUEUE);
    let range = FileRange::new(unnamed_file(&numbered(0, RANGE)), 0..RANGE as u64);
    driver.admit_file(&mut stream, range).unwrap();
    turn_a_while(&mut driver);
    drop(driver);
    // A new descriptor gets the lowest free number, so these take each number that the drop freed.
    let later: Vec<_> = (0..32).map(|_| UnixStream::pair().unwrap()).collect();
    drop(release);
    // The one thread runs the jobs in order.
    service.submitter().submit(|| ()).unwrap().wait_blocking().unwrap();
    for mut end in later.iter().flat_map(|(one, two)| [one, two]) {
        end.set_nonblocking(true).unwrap();
        let read = end.read(&mut [0]);
        assert_eq!(read.unwrap_err().kind(), ErrorKind::WouldBlock);
    }
}

/// A close waits for the job of a range, which uses the number of the socket, and not for the slot
/// of a job that did not start.
#[test]
fn a_close_waits_for_the_job_of_a_range_and_not_for_a_job_slot() {
    let (service, release) = busy(2);
    let mut driver = driver_on(&service);
    let file = unnamed_file(&numbered(0, RANGE));
    let mut admitted = || {
        let (mut stream, peer) = queued(&mut driver, QUEUE);
        let range = FileRange::new(Arc::clone(&file), 0..RANGE as u64);
        driver.admit_file(&mut stream, range).unwrap();
        turn_a_while(&mut driver);
        (stream, peer)
    };
    let (first, _peer) = admitted();
    let (second, _other) = admitted();
    let close = driver.close(second).unwrap();
    drive(&mut driver, close).unwrap();
    let mut close = driver.close(first).unwrap();
    turn_a_while(&mut driver);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(Pin::new(&mut close).poll(&mut cx).is_pending());
    drop(release);
    drive(&mut driver, close).unwrap();
    assert_eq!(Arc::strong_count(&file), 1);
}

/// As [`a_close_waits_for_the_job_of_a_range_and_not_for_a_job_slot`], for a movable stream.
#[cfg(movable_io)]
#[test]
fn a_close_of_a_movable_stream_waits_for_the_job_of_a_range_and_not_for_a_job_slot() {
    use super::super::{Direction, QueueHandle, adopt_plain_stream};
    use core::task::Poll;

    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    crate::task::LocalOwner::new(&budget, 1).unwrap().block_on(async {
        let (service, release) = busy(2);
        let mut driver = driver_on(&service);
        let file = unnamed_file(&numbered(0, RANGE));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut admitted = || {
            let peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let fd = adopt_plain_stream(listener.accept().unwrap().0.into()).unwrap();
            let queue = QueueHandle::new(QUEUE).unwrap();
            let write = Direction::default();
            let range = FileRange::new(Arc::clone(&file), 0..RANGE as u64);
            queue.admit_file(&mut driver, &fd, &write, range).unwrap();
            turn_a_while(&mut driver);
            ((fd, Direction::default(), write, Some(queue)), peer)
        };
        let (first, _peer) = admitted();
        let (second, _other) = admitted();
        let mut cx = Context::from_waker(Waker::noop());
        let mut close = Direction::close(&mut driver, second).unwrap();
        turn_a_while(&mut driver);
        core::assert_matches!(close.poll(&mut cx, |result, _| Some(result)), Poll::Ready(Ok(Some(_))));
        let mut close = Direction::close(&mut driver, first).unwrap();
        turn_a_while(&mut driver);
        assert!(close.poll(&mut cx, |result, _| Some(result)).is_pending());
        drop(release);
        turn_until(&mut driver, "the close", |_| {
            close.poll(&mut cx, |result, _| Some(result)).is_ready()
        });
        assert_eq!(Arc::strong_count(&file), 1);
    });
}

/// The send queue of an IPC stream takes a range too, in the order of its regions.
#[test]
fn a_file_range_goes_over_an_ipc_stream_in_the_order_of_the_queue() {
    let service = service(&Budget::new(NonZeroU64::new(1 << 20).unwrap()), 8);
    let mut driver = driver_on(&service);
    let path = std::env::temp_dir().join(alloc::format!("rsasync-ipc-range-{}", std::process::id()));
    let listener = UnixListener::bind(&path).unwrap();
    let connect = driver.connect_ipc(&path).unwrap();
    let mut stream = drive(&mut driver, connect).unwrap().unwrap();
    let mut peer = listener.accept().unwrap().0;
    std::fs::remove_file(&path).unwrap();

    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    driver.set_send_limits(&mut stream, QUEUE, &budget).unwrap();
    let bytes = numbered(0, RANGE + 200);
    let range = FileRange::new(unnamed_file(&bytes), 100..RANGE as u64 + 100);
    driver.admit(&mut stream, Lease::from(bytes[..100].to_vec())).unwrap();
    driver.admit_file(&mut stream, range).unwrap();
    let tail = Lease::from(bytes[RANGE + 100..].to_vec());
    let end = driver.admit(&mut stream, tail).unwrap();
    let reader = thread::spawn(move || {
        let mut received = alloc::vec![0; RANGE + 200];
        peer.read_exact(&mut received).unwrap();
        received
    });
    turn_until(&mut driver, "each admitted byte", |driver| went(driver, &stream) == end);
    assert!(reader.join().unwrap() == bytes, "the peer read other bytes");
}

/// A stream with no send queue, a driver with no blocking service, and a file with direct I/O, whose
/// transfers cannot start at each byte, each refuse a range before one byte goes.
#[test]
fn a_range_that_cannot_go_is_refused_with_its_reason() {
    let mut driver = driver(Config::new());
    let (mut stream, _peer) = connected(&mut driver, "127.0.0.1:0");
    let range = FileRange::new(unnamed_file(b"x"), 0..1);
    let refused = driver.admit_file(&mut stream, range).unwrap_err();
    assert_eq!(refused.reason(), Reason::Unsupported);
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    driver.set_send_limits(&mut stream, QUEUE, &budget).unwrap();
    let refused = driver.admit_file(&mut stream, refused.into_inner()).unwrap_err();
    assert_eq!(refused.reason(), Reason::Blocking);

    let service = service(&budget, 8);
    driver.use_blocking(service.submitter());
    let binary = std::env::current_exe().unwrap();
    let open = driver
        .open_file(&binary, OpenOptions::new().cache(Cache::Direct))
        .unwrap();
    let file = drive(&mut driver, open).unwrap().unwrap();
    let error = driver.file_range(&file, 0..1).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
}
