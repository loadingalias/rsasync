use std::io::{ErrorKind, Read as _, Write as _};
use std::os::unix::net::UnixStream;

use super::super::Config;
use super::super::suite::{self, Backend};
use super::super::tests::{drive, waits};
use super::Readiness;

/// The waits for the two directions of one socket run at one time, and each one ends only at its
/// own event. With one registration for both, the first event ends or loses the other wait.
pub(in crate::driver) fn the_waits_for_the_two_directions_of_a_socket_end_each_at_its_own_event(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let (mut socket, mut peer) = UnixStream::pair().unwrap();
    socket.set_nonblocking(true).unwrap();
    peer.set_nonblocking(true).unwrap();
    while socket.write(&[0; 4096]).is_ok() {}
    let (mut data, mut room) = (Readiness::new(&socket).unwrap(), Readiness::new(&socket).unwrap());
    let mut readable = driver.readable(&mut data).unwrap();
    let mut writable = driver.writable(&mut room).unwrap();
    assert!(waits(&mut driver, &mut readable) && waits(&mut driver, &mut writable));

    while peer.read(&mut [0; 4096]).is_ok() {}
    drive(&mut driver, writable).unwrap().unwrap();
    assert_eq!(socket.read(&mut [0]).unwrap_err().kind(), ErrorKind::WouldBlock);
    assert!(waits(&mut driver, &mut readable));
    peer.write_all(b"x").unwrap();
    drive(&mut driver, readable).unwrap().unwrap();
}

/// The wait after a dropped wait ends at the data. If the driver starts it before it cancels the
/// dropped one, epoll refuses the second registration, and on kqueue the cancel ends it.
pub(in crate::driver) fn a_wait_after_a_dropped_wait_ends_at_the_data(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let (socket, mut peer) = UnixStream::pair().unwrap();
    let mut readiness = Readiness::new(&socket).unwrap();
    let mut dropped = driver.readable(&mut readiness).unwrap();
    assert!(waits(&mut driver, &mut dropped));
    drop(dropped);

    let mut next = driver.readable(&mut readiness).unwrap();
    assert!(waits(&mut driver, &mut next));
    peer.write_all(b"x").unwrap();
    drive(&mut driver, next).unwrap().unwrap();
}
