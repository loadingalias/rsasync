//! The calls of a port on a socket that no port holds, as the socket of a movable resource is: a
//! call that runs ends at the event of its slot, which the wait of the slot gives to the port, and a
//! call that ends at once ends at its return.

use core::time::Duration;
use std::net::UdpSocket;
use std::os::windows::io::AsSocket as _;
use std::thread;

use super::Port;
use crate::driver::ECANCELED;
use crate::uring::{Cqe, Sqe};

/// The completion of `user_data`, after the waits of `port` that it needs.
fn completion(port: &mut Port, user_data: u64) -> Cqe {
    loop {
        port.submit(1).unwrap();
        if let Some(cqe) = port.completions().find(|cqe| cqe.user_data == user_data) {
            return cqe;
        }
    }
}

/// A receive on a socket of no port ends with its bytes: at the packet of its event when it waits
/// for a datagram, and at its return when the datagram waits for it. A cancel ends a receive that
/// waits. The port takes no packet of the socket itself, so the socket stays free for another port.
#[test]
fn a_call_on_a_socket_of_no_port_ends_at_its_event_and_a_cancel_ends_it() {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
    let fd = crate::driver::number(socket.as_socket());
    let mut port = Port::new(8, 8, 0).unwrap();
    let mut buffer = [0_u8; 16];

    port.push(&Sqe::recv(fd, buffer.as_mut_ptr(), 16).with_user_data(1), None)
        .unwrap();
    port.submit(0).unwrap();
    peer.send_to(b"ping", address).unwrap();
    assert_eq!(completion(&mut port, 1).res, 4);
    assert_eq!(&buffer[..4], b"ping");

    peer.send_to(b"pong", address).unwrap();
    thread::sleep(Duration::from_millis(50));
    port.push(&Sqe::recv(fd, buffer.as_mut_ptr(), 16).with_user_data(2), None)
        .unwrap();
    assert_eq!(completion(&mut port, 2).res, 4);
    assert_eq!(&buffer[..4], b"pong");

    port.push(&Sqe::recv(fd, buffer.as_mut_ptr(), 16).with_user_data(3), None)
        .unwrap();
    port.submit(0).unwrap();
    port.push(&Sqe::cancel(3, 4), None).unwrap();
    assert_eq!(completion(&mut port, 3).res, -ECANCELED);

    // Another port can take the socket: no port holds it.
    let other = Port::new(8, 8, 0).unwrap();
    let socket = std::os::windows::io::OwnedSocket::from(socket);
    other.registrar(crate::driver::Delivery::Native).add(&socket).unwrap();
}
