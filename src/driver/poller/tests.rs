use alloc::vec::Vec;
use core::assert_matches;
#[cfg(target_os = "linux")]
use core::time::Duration;
use std::io;
use std::io::{Read as _, Write as _};
#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd as _, OwnedFd};
#[cfg(target_os = "linux")]
use std::os::unix::net::UnixStream;

use super::super::tests::{drive, driver};
use super::super::{Backend, Call, Config, Delivery, Driver, Error, OpenOptions, Reason, Route, TcpOptions};
use crate::buffer::{Backing, Buffer as _, Lease};

/// `EPERM` (`include/uapi/asm-generic/errno-base.h`).
#[cfg(target_os = "linux")]
const EPERM: i32 = 1;

/// A refused registration gives the descriptor back, open, with [`Reason::Register`], and the
/// driver takes the same descriptor later. The control fails the registration, because no
/// unprivileged path makes `epoll_ctl` fail on a pipe or a socket: each adoption refuses a regular
/// file, which epoll does not take, before the registration, and the limit
/// `fs.epoll.max_user_watches` is a setting of root for each user of the host.
#[test]
#[cfg(target_os = "linux")]
fn a_failed_registration_returns_the_descriptor_open_with_its_reason() {
    let mut driver = driver(Config::new().backend(Backend::Epoll).delivery(Delivery::Controlled));
    let (read, mut write) = io::pipe().unwrap();
    let read = OwnedFd::from(read);
    let raw = read.as_raw_fd();
    driver.control().unwrap().fail_next_registration().unwrap();

    let refused = driver.adopt_reader(read).unwrap_err();
    assert_eq!(refused.reason(), Reason::Register);
    let read = refused.into_inner();
    assert_eq!(read.as_raw_fd(), raw);
    write.write_all(b"kept").unwrap();
    let mut kept = [0; 4];
    io::PipeReader::from(read.try_clone().unwrap())
        .read_exact(&mut kept)
        .unwrap();
    assert_eq!(&kept, b"kept");

    let mut reader = driver.adopt_reader(read).unwrap();
    let receive = driver.recv(&mut reader, Backing::from(Vec::with_capacity(8))).unwrap();
    write.write_all(b"next").unwrap();
    let (count, buffer) = drive(&mut driver, receive).unwrap();
    assert_eq!((count.unwrap(), buffer.bytes()), (4, &b"next"[..]));
}

/// A strict epoll driver reports epoll, each file call on the blocking service, and the wait of a
/// child as a poll of its process descriptor. With no service, a file operation refuses before it
/// starts, because no file call blocks the driver.
#[test]
#[cfg(target_os = "linux")]
fn an_epoll_driver_reports_its_backend_and_refuses_a_file_operation_with_no_service() {
    let mut driver = driver(Config::new().backend(Backend::Epoll));
    let report = driver.report();
    assert_eq!(
        (report.requested(), report.backend(), report.fallback()),
        (Some(Backend::Epoll), Backend::Epoll, None)
    );
    assert_eq!(report.route(Call::File), Route::BlockingService);
    assert_eq!(report.route(Call::SetFileLen), Route::BlockingService);
    assert_eq!(report.route(Call::WaitChild), Route::Poll);
    let path = std::env::current_exe().unwrap();
    let refused = driver.open_file(&path, OpenOptions::new()).unwrap_err();
    assert_eq!(refused.reason(), Reason::Blocking);
}

/// A strict requirement of a backend that Linux does not have refuses before a driver exists, with
/// the kind `Unsupported`.
#[test]
#[cfg(target_os = "linux")]
fn a_strict_backend_that_linux_does_not_have_refuses_before_a_driver_exists() {
    for other in [Backend::Kqueue, Backend::Iocp, Backend::IoRing] {
        let refused = Driver::new(Config::new().backend(other));
        assert_matches!(refused, Err(Error::Refused(error)) if error.kind() == io::ErrorKind::Unsupported, "{other:?}");
    }
}

/// With `kernel.io_uring_disabled` set to 2 (Linux 6.6), the permissive selection runs epoll and
/// reports the `EPERM` of the ring, and a stream works on it. A strict requirement of io_uring
/// refuses before a driver exists.
#[test]
#[cfg(target_os = "linux")]
#[ignore = "needs kernel.io_uring_disabled=2, which only root can set"]
fn a_disabled_io_uring_runs_epoll_in_the_permissive_selection_and_refuses_the_strict_one() {
    let setting = std::fs::read_to_string("/proc/sys/kernel/io_uring_disabled").unwrap();
    assert_eq!(setting.trim(), "2", "run this test with kernel.io_uring_disabled=2");

    let strict = Driver::new(Config::new().backend(Backend::IoUring));
    assert_matches!(strict, Err(Error::Refused(error)) if error.raw_os_error() == Some(EPERM));

    let mut driver = driver(Config::new());
    let report = driver.report();
    assert_eq!(
        (report.requested(), report.backend(), report.fallback()),
        (None, Backend::Epoll, Some(EPERM))
    );
    let bind = driver
        .bind("127.0.0.1:0".parse().unwrap(), TcpOptions::default())
        .unwrap();
    let mut listener = drive(&mut driver, bind).unwrap().unwrap();
    let mut peer = std::net::TcpStream::connect(listener.local_addr()).unwrap();
    let accept = driver.accept(&mut listener).unwrap();
    let (mut stream, _) = drive(&mut driver, accept).unwrap().unwrap();
    let send = driver.send(&mut stream, Lease::from(b"ping".to_vec())).unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 4);
    let mut ping = [0; 4];
    peer.read_exact(&mut ping).unwrap();
    assert_eq!(&ping, b"ping");
}

/// A refused registration of an accepted connection loses no connection: the accept gives
/// `OutOfMemory`, the listener keeps the connection, and the next accept gives it. The control fails
/// the registration, because no unprivileged path makes the registration of a socket in a kqueue
/// fail.
#[test]
#[cfg(target_os = "macos")]
fn a_refused_registration_of_an_accepted_connection_keeps_it_for_the_next_accept() {
    let mut driver = driver(Config::new().delivery(Delivery::Controlled));
    let bind = driver
        .bind("127.0.0.1:0".parse().unwrap(), TcpOptions::default())
        .unwrap();
    let mut listener = drive(&mut driver, bind).unwrap().unwrap();
    let mut peer = std::net::TcpStream::connect(listener.local_addr()).unwrap();
    peer.write_all(b"kept").unwrap();
    driver.control().unwrap().fail_next_registration().unwrap();
    let accept = driver.accept(&mut listener).unwrap();
    let refused = drive(&mut driver, accept).unwrap().unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::OutOfMemory);

    let accept = driver.accept(&mut listener).unwrap();
    let (mut stream, from) = drive(&mut driver, accept).unwrap().unwrap();
    assert_eq!(from, peer.local_addr().unwrap());
    let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(8))).unwrap();
    let (count, buffer) = drive(&mut driver, receive).unwrap();
    assert_eq!((count.unwrap(), buffer.bytes()), (4, &b"kept"[..]));
    let send = driver.send(&mut stream, Lease::from(b"back".to_vec())).unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 4);
    let mut back = [0; 4];
    peer.read_exact(&mut back).unwrap();
    assert_eq!(&back, b"back");
}

/// A driver on macOS runs kqueue, and the report says so, with each file call on the blocking
/// service and the wait of a child as a poll of its exit event. With no service, a file operation refuses before it starts, because no file call
/// blocks the driver. A strict requirement of a backend that macOS does not have refuses before a
/// driver exists.
#[test]
#[cfg(target_os = "macos")]
fn a_kqueue_driver_reports_its_backend_and_a_strict_other_backend_refuses() {
    for requested in [None, Some(Backend::Kqueue)] {
        let config = requested.map_or_else(Config::new, |backend| Config::new().backend(backend));
        let mut driver = driver(config);
        let report = driver.report();
        assert_eq!(
            (report.requested(), report.backend(), report.fallback()),
            (requested, Backend::Kqueue, None)
        );
        assert_eq!(report.route(Call::File), Route::BlockingService);
        assert_eq!(report.route(Call::SetFileLen), Route::BlockingService);
        assert_eq!(report.route(Call::WaitChild), Route::Poll);
        let path = std::env::current_exe().unwrap();
        let refused = driver.open_file(&path, OpenOptions::new()).unwrap_err();
        assert_eq!(refused.reason(), Reason::Blocking);
    }
    for other in [Backend::IoUring, Backend::Epoll, Backend::Iocp, Backend::IoRing] {
        let refused = Driver::new(Config::new().backend(other));
        assert_matches!(refused, Err(Error::Refused(_)), "{other:?} did not refuse");
    }
}

/// A file system with no hole punching, such as exFAT or FAT32, gives `ENOTTY` (25, `sys/errno.h`)
/// for `F_PUNCHHOLE`, and the caller gets `Unsupported`. Another error keeps its kind.
#[test]
#[cfg(target_os = "macos")]
fn a_command_that_the_file_system_lacks_gives_unsupported() {
    const ENOTTY: i32 = 25;
    const EPERM: i32 = 1;
    let kind = |errno| io::Error::from_raw_os_error(super::unsupported(errno)).kind();
    assert_eq!(kind(ENOTTY), io::ErrorKind::Unsupported);
    assert_eq!(kind(EPERM), io::ErrorKind::PermissionDenied);
}

/// The selector of a case, with room for the one-shot waits of `entries` entries. The first end of
/// the pair is its wake, which no case writes.
#[cfg(target_os = "linux")]
fn one_shots(entries: u32) -> (super::epoll::Selector, super::epoll::OneShots, [UnixStream; 2]) {
    let (wake, writer) = UnixStream::pair().unwrap();
    let selector = super::epoll::Selector::new(std::os::fd::AsFd::as_fd(&wake)).unwrap();
    (selector, super::epoll::OneShots::new(entries).unwrap(), [wake, writer])
}

/// The data of each wait that ends in one wait of the selector, of at most 100 ms, in order.
#[cfg(target_os = "linux")]
fn ended(selector: &super::epoll::Selector, one_shots: &mut super::epoll::OneShots) -> Vec<u64> {
    let mut events = alloc::vec![super::epoll::Event::default(); 8];
    let count = selector.wait(&mut events, Some(Duration::from_millis(100))).unwrap();
    let mut ended: Vec<u64> = events[..count]
        .iter()
        .flat_map(|&event| one_shots.decode(selector, event))
        .flatten()
        .map(|(data, _)| data)
        .collect();
    ended.sort_unstable();
    ended
}

/// A send that waits on a socket beside a receive goes on waiting after the cancel of the receive,
/// and it ends when the socket has room: here at once. A cancel that ended the one registration of
/// the socket would leave the send waiting.
#[test]
#[cfg(target_os = "linux")]
fn a_wait_of_one_direction_ends_after_the_cancel_of_the_wait_of_the_other() {
    let (selector, mut one_shots, _wake) = one_shots(4);
    let (socket, _peer) = UnixStream::pair().unwrap();
    let fd = socket.as_raw_fd();
    one_shots.arm(&selector, fd, super::POLLIN, 1).unwrap();
    one_shots.arm(&selector, fd, super::POLLOUT, 2).unwrap();
    one_shots.disarm(&selector, fd, super::POLLIN);
    assert_eq!(ended(&selector, &mut one_shots), [2]);
}

/// The waits of descriptors at one place of the table each end after the first of them left it.
/// The table has room for 4 entries, so 8 places, and descriptors whose numbers differ by 8 share
/// a place. A removal that only empties its place would end the probe of each later descriptor
/// there, and their events would end no wait.
#[test]
#[cfg(target_os = "linux")]
fn each_wait_of_descriptors_at_one_place_ends_after_the_first_of_them_left() {
    let (selector, mut one_shots, _wake) = one_shots(4);
    // Each pair takes the next two numbers, so each fourth pair has the residue of the first.
    let pairs: Vec<_> = (0..12).map(|_| UnixStream::pair().unwrap()).collect();
    let residue = pairs[0].0.as_raw_fd() % 8;
    let sharing: Vec<_> = pairs
        .iter()
        .filter(|(socket, _)| socket.as_raw_fd() % 8 == residue)
        .take(3)
        .collect();
    assert_eq!(sharing.len(), 3, "three descriptors share a place");
    for (data, (socket, _)) in (10..).zip(&sharing) {
        one_shots
            .arm(&selector, socket.as_raw_fd(), super::POLLIN, data)
            .unwrap();
    }
    one_shots.disarm(&selector, sharing[0].0.as_raw_fd(), super::POLLIN);
    for (_, peer) in &sharing[1..] {
        (&*peer).write_all(b"x").unwrap();
    }
    assert_eq!(ended(&selector, &mut one_shots), [11, 12]);
}
