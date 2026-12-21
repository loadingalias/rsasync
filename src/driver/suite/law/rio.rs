//! The registered data paths use the same terminal-event checks as the overlapped calls.

use core::mem;
use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream, UdpSocket};

use crate::buffer::{Buffer as _, Lease, WriteLoan};
use crate::capacity::Budget;
use crate::driver::tests::{drive, hold, posted};
use crate::driver::{
    Backend, Call, Config, Datagram, Delivery, Driver, Registered, Route, SendCount, TcpOptions, UdpOptions,
};

fn driver(slots: u32) -> (Driver, Budget) {
    sized_driver(slots, 4096)
}

fn sized_driver(slots: u32, bytes: u32) -> (Driver, Budget) {
    let mut driver = Driver::new(Config::new().backend(Backend::Iocp).delivery(Delivery::Controlled)).unwrap();
    let budget = Budget::new(NonZeroU64::new(1 << 24).unwrap());
    driver
        .register_socket_pool(
            &budget,
            NonZeroU32::new(slots).unwrap(),
            NonZeroU32::new(bytes).unwrap(),
        )
        .unwrap();
    assert_eq!(driver.report().route(Call::RegisteredSocket), Route::Registered);
    assert_eq!(driver.report().route(Call::Socket), Route::Port);
    (driver, budget)
}

fn tcp(driver: &mut Driver) -> (Registered<crate::driver::TcpStream>, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let options = TcpOptions {
        send_buffer: Some(0),
        ..TcpOptions::default()
    };
    let connect = driver
        .connect_registered(listener.local_addr().unwrap(), options)
        .unwrap();
    let stream = drive(driver, connect).unwrap().unwrap();
    let (peer, _) = listener.accept().unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    (stream, peer)
}

#[test]
fn a_refused_registration_returns_the_charge_and_keeps_overlapped_sockets() {
    let mut driver = Driver::new(Config::new().backend(Backend::Iocp)).unwrap();
    let budget = Budget::new(NonZeroU64::new(4096).unwrap());
    let refusal = driver.register_socket_pool(&budget, NonZeroU32::MIN, NonZeroU32::new(4096).unwrap());
    assert!(matches!(refusal, Err(crate::driver::Error::Refused(e)) if e.kind() == std::io::ErrorKind::QuotaExceeded));
    assert_eq!(budget.available(), budget.bound());
    assert_eq!(driver.report().route(Call::RegisteredSocket), Route::Port);
    let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let bind = driver
        .bind_udp("127.0.0.1:0".parse().unwrap(), UdpOptions::default())
        .unwrap();
    let mut socket = drive(&mut driver, bind).unwrap().unwrap();
    let packet = Datagram::new(Lease::from(&b"ok"[..]), peer.local_addr().unwrap());
    let send = driver.send_to(&mut socket, packet).unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 1);
    let mut bytes = [0; 2];
    assert_eq!(peer.recv_from(&mut bytes).unwrap(), (2, socket.local_addr()));
    assert_eq!(&bytes, b"ok");
    driver.teardown().unwrap();
}

#[test]
fn a_registered_send_reserves_the_entire_slot_even_for_a_view() {
    let (mut driver, budget) = driver(2);
    let (mut stream, mut peer) = tcp(&mut driver);
    let mut loan = WriteLoan::new(driver.socket_buffer().unwrap());
    loan.fill_from(b"sendmore");
    let (prefix, tail) = loan.into_inner().freeze_prefix(4).unwrap();
    let refused = stream.send(&mut driver, prefix).unwrap_err();
    assert_eq!(refused.reason(), crate::driver::Reason::Buffers);
    drop(tail);
    let send = stream.send(&mut driver, refused.into_inner()).unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 4);
    let mut bytes = [0; 4];
    peer.read_exact(&mut bytes).unwrap();
    assert_eq!(&bytes, b"send");

    let bind = driver
        .bind_registered_udp("127.0.0.1:0".parse().unwrap(), UdpOptions::default())
        .unwrap();
    let mut socket = drive(&mut driver, bind).unwrap().unwrap();
    let mut loan = WriteLoan::new(driver.socket_buffer().unwrap());
    loan.fill_from(&[1; 4096]);
    let lease = Lease::from(loan.into_inner());
    let destination = socket.local_addr();
    let refused = socket
        .send_to(&mut driver, Datagram::new(lease.clone(), destination))
        .unwrap_err();
    assert_eq!(refused.reason(), crate::driver::Reason::Buffers);
    drop(refused);
    let empty = lease.view(4096..).unwrap();
    drop(lease);
    let refused = socket
        .send_to(&mut driver, Datagram::new(empty, destination))
        .unwrap_err();
    assert_eq!(refused.reason(), crate::driver::Reason::Buffers);
    drop(refused);
    driver.teardown().unwrap();
    assert_eq!(budget.available(), budget.bound());
}

#[test]
fn a_reset_cannot_erase_the_prefix_of_a_registered_send() {
    const LEN: u32 = 8 << 20;
    let (mut driver, budget) = sized_driver(1, LEN);
    let (mut stream, mut peer) = tcp(&mut driver);
    let mut loan = WriteLoan::new(driver.socket_buffer().unwrap());
    loan.fill_from(&alloc::vec![7; LEN as usize]);
    let send = stream.send(&mut driver, loan.into_inner().into()).unwrap();
    let id = hold(&mut driver, &send);
    driver.turn().unwrap();
    let mut prefix = [0; 4];
    peer.read_exact(&mut prefix).unwrap();
    assert_eq!(prefix, [7; 4]);
    drop(send);
    drop(peer);
    let close = stream.close(&mut driver).unwrap();
    let entry = posted(&mut driver, id);
    assert!(driver.socket_buffer().is_none());
    let sent = drive(&mut driver, close).unwrap().sent();
    assert_eq!(sent, entry.map_or(SendCount::Unknown, |n| SendCount::Sent(n as usize)));
    assert!(matches!(sent, SendCount::Unknown | SendCount::Sent(4..)), "{sent:?}");
    driver.teardown().unwrap();
    assert_eq!(budget.available(), budget.bound());
}

#[test]
fn close_before_the_first_turn_retires_an_unsubmitted_registered_receive() {
    let (mut driver, budget) = driver(1);
    let (mut stream, _peer) = tcp(&mut driver);
    let buffer = driver.socket_buffer().unwrap();
    drop(stream.recv(&mut driver, buffer).unwrap());
    let close = stream.close(&mut driver).unwrap();
    drive(&mut driver, close).unwrap();
    assert!(driver.socket_buffer().is_some());
    driver.teardown().unwrap();
    assert_eq!(budget.available(), budget.bound());
}

#[test]
fn a_dropped_registered_receive_cannot_overwrite_the_next_owner() {
    let (mut driver, budget) = driver(2);
    let (mut stream, mut peer) = tcp(&mut driver);
    let buffer = driver.socket_buffer().unwrap();
    let spare = driver.socket_buffer().unwrap();
    let read = stream.recv(&mut driver, buffer).unwrap();
    let id = hold(&mut driver, &read);
    driver.turn().unwrap();
    drop(read);
    driver.turn().unwrap();

    // If drop returned the first slot, the pending receive writes over this sentinel.
    let mut marker = WriteLoan::new(driver.socket_buffer().unwrap_or(spare));
    marker.fill_from(b"keep");
    let marker = marker.into_inner();
    peer.write_all(b"late").unwrap();
    assert_eq!(posted(&mut driver, id).unwrap(), 4);
    assert_eq!(marker.bytes(), b"keep", "a late receive overwrote a reused slot");
    let view = Lease::from(marker).view(1..).unwrap();
    let send = stream.send(&mut driver, view).unwrap();
    let (sent, lease) = drive(&mut driver, send).unwrap();
    assert_eq!(sent.unwrap(), 3);
    let mut bytes = [0; 3];
    peer.read_exact(&mut bytes).unwrap();
    assert_eq!(&bytes, b"eep");
    drop(lease);
    let buffer = driver.socket_buffer().unwrap();
    let next = stream.recv(&mut driver, buffer).unwrap();
    let (count, buffer) = drive(&mut driver, next).unwrap();
    assert_eq!(count.unwrap(), 4);
    assert_eq!(buffer.bytes(), b"late");
    drop(buffer);
    driver.teardown().unwrap();
    assert_eq!(budget.available(), budget.bound());
}

#[test]
#[expect(clippy::mem_forget, reason = "a caller can forget the receive and close its socket")]
fn a_forgotten_registered_receive_keeps_its_slot_until_the_close_error_entry() {
    let (mut driver, budget) = driver(1);
    let (mut stream, _peer) = tcp(&mut driver);
    let buffer = driver.socket_buffer().unwrap();
    let address = buffer.as_ptr();
    let read = stream.recv(&mut driver, buffer).unwrap();
    let id = hold(&mut driver, &read);
    driver.turn().unwrap();
    mem::forget(read);
    assert!(driver.socket_buffer().is_none());
    let close = stream.close(&mut driver).unwrap();
    posted(&mut driver, id).unwrap_err();
    assert!(driver.socket_buffer().is_none());
    drive(&mut driver, close).unwrap();
    assert_eq!(driver.socket_buffer().unwrap().as_ptr(), address);
    driver.teardown().unwrap();
    assert_eq!(budget.available(), budget.bound());
}

#[test]
fn registered_datagrams_keep_the_peer_and_wait_for_the_last_entry_at_close() {
    let (mut driver, budget) = driver(1);
    let bind = driver
        .bind_registered_udp("[::1]:0".parse().unwrap(), UdpOptions::default())
        .unwrap();
    let mut socket = drive(&mut driver, bind).unwrap().unwrap();
    let peer = UdpSocket::bind("[::1]:0").unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let buffer = driver.socket_buffer().unwrap();
    let local = socket.local_addr();
    let read = socket.recv_from(&mut driver, buffer).unwrap();
    driver.turn().unwrap();
    peer.send_to(b"echo", local).unwrap();
    let (received, buffer) = drive(&mut driver, read).unwrap();
    let received = received.unwrap();
    assert_eq!(received.source, peer.local_addr().unwrap());
    assert_eq!(buffer.bytes(), b"echo");
    let send = socket
        .send_to(&mut driver, Datagram::new(buffer.into(), received.source))
        .unwrap();
    let (sent, datagram) = drive(&mut driver, send).unwrap();
    assert_eq!(sent.unwrap(), 1);
    drop(datagram);
    let mut bytes = [0; 8];
    assert_eq!(peer.recv_from(&mut bytes).unwrap(), (4, socket.local_addr()));
    assert_eq!(&bytes[..4], b"echo");

    let buffer = driver.socket_buffer().unwrap();
    let read = socket.recv_from(&mut driver, buffer).unwrap();
    driver.turn().unwrap();
    peer.send_to(&[7; 4097], local).unwrap();
    let (received, buffer) = drive(&mut driver, read).unwrap();
    let received = received.unwrap();
    assert!(received.truncated);
    assert_eq!(received.len, 4096);
    assert_eq!(received.source, peer.local_addr().unwrap());
    assert!(buffer.bytes().iter().all(|&byte| byte == 7));
    drop(buffer);

    let buffer = driver.socket_buffer().unwrap();
    let read = socket.recv_from(&mut driver, buffer).unwrap();
    let id = hold(&mut driver, &read);
    driver.turn().unwrap();
    drop(read);
    let close = socket.close(&mut driver).unwrap();
    posted(&mut driver, id).unwrap_err();
    assert!(driver.socket_buffer().is_none());
    drive(&mut driver, close).unwrap();
    assert!(driver.socket_buffer().is_some());
    driver.teardown().unwrap();
    assert_eq!(budget.available(), budget.bound());
}

#[test]
fn teardown_closes_a_registered_socket_before_waiting_for_its_receive() {
    let (mut driver, budget) = driver(1);
    let (mut stream, _peer) = tcp(&mut driver);
    let buffer = driver.socket_buffer().unwrap();
    let read = stream.recv(&mut driver, buffer).unwrap();
    driver.turn().unwrap();
    drop(read);
    driver.teardown().unwrap();
    assert_eq!(budget.available(), budget.bound());
}
