//! Terminal events on an associated socket and on a socket that no port holds.

use core::assert_matches;
use core::time::Duration;
use std::net::UdpSocket;
use std::os::windows::io::{AsSocket as _, OwnedSocket};

use super::{Port, Returned, Terminal, sys, terminal};
use crate::driver::{Delivery, ECANCELED, udp::Message};
use crate::uring::{Cqe, Sqe};

const WAIT_MS: u32 = 5_000;
const STATUS_BUFFER_OVERFLOW: u32 = 0x8000_0005;

/// A worker that took a packet for the home can keep running a task when the home needs its next wake.
#[cfg(feature = "movable")]
#[test]
fn the_port_wakes_its_owner_while_the_last_harvester_runs() {
    use core::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    let mut port = Port::new(1, 1, 0).unwrap();
    let shared = super::Arc::clone(&port.shared);
    let (ready, started) = std::sync::mpsc::channel();
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let finished = &done;
        scope.spawn(move || {
            let mut packet = [sys::OverlappedEntry::default()];
            super::post_wake(shared.handle().addr());
            assert_eq!(shared.remove(&mut packet, WAIT_MS).unwrap(), 1);
            assert_eq!(packet[0].key, super::WAKE);
            let end = Instant::now() + Duration::from_millis(WAIT_MS.into());
            ready.send(()).unwrap();
            while !finished.load(Ordering::Acquire) && Instant::now() < end {
                core::hint::spin_loop();
            }
            assert!(
                finished.load(Ordering::Acquire),
                "the owner needed the harvester to stop"
            );
        });
        started.recv().unwrap();
        port.wake().post();
        let woke = port.poll(WAIT_MS / 2);
        done.store(true, Ordering::Release);
        assert!(woke.unwrap(), "the active harvester blocked the wake packet");
    });
}

/// Fixed inputs check the decision even on hosts that always return pending for truncation.
#[test]
fn an_immediate_warning_obeys_the_socket_packet_mode() {
    let warning = Returned::Failed(sys::WSAEMSGSIZE);
    assert_eq!(terminal(warning, STATUS_BUFFER_OVERFLOW, false), Terminal::Packet);
    assert_eq!(terminal(warning, STATUS_BUFFER_OVERFLOW, true), Terminal::Return);
    for skips in [false, true] {
        // A pending call still needs its packet even if the final status is already visible.
        assert_eq!(
            terminal(Returned::Pending, STATUS_BUFFER_OVERFLOW, skips),
            Terminal::Packet
        );
        // An immediate failure that left the initial status untouched queued no I/O.
        assert_eq!(terminal(warning, sys::STATUS_PENDING, skips), Terminal::Return);
    }
}

/// Wait for the datagram without consuming it.
fn queued(socket: &UdpSocket, bytes: &[u8]) {
    socket
        .set_read_timeout(Some(Duration::from_millis(WAIT_MS.into())))
        .unwrap();
    let mut peek = [0; 16];
    let (len, _) = socket.peek_from(&mut peek).unwrap();
    assert_eq!(&peek[..len], bytes);
}

/// Compare the driver's terminal event with the packet that Windows delivers for a short buffer.
#[test]
#[expect(unsafe_code, reason = "the message and buffer stay in place until the receive ends")]
fn a_datagram_warning_ends_at_the_event_windows_delivers() {
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    for delivery in [Delivery::Controlled, Delivery::Native] {
        let mut port = Port::new(1, 1, 0).unwrap();
        port.events.truncate(1);
        let receiver = UdpSocket::bind("127.0.0.1:0").unwrap();
        sender.send_to(b"abcdefgh", receiver.local_addr().unwrap()).unwrap();
        queued(&receiver, b"abcdefgh");
        receiver.set_nonblocking(true).unwrap();
        let socket = OwnedSocket::from(receiver);
        let registrar = port.registrar(delivery);
        let skips = registrar.add(&socket).unwrap();
        assert_eq!(skips, delivery == Delivery::Native);
        assert_eq!(registrar.given(socket.as_socket()).unwrap(), skips);

        let mut bytes = [0; 4];
        let mut message = Message::default();
        let header = message.receive(bytes.as_mut_ptr(), bytes.len());
        let mut overlapped = super::idle();
        let address = &raw mut overlapped;
        let fd = crate::driver::number(socket.as_socket());
        // SAFETY: a pending receive must give its packet before this stack frame can go away.
        let returned = unsafe { super::receive_message(fd, header, address) };
        let initial = if let Returned::Failed(_) = returned {
            // SAFETY: as in Port::call, an immediate failure has finished writing its status.
            unsafe { super::status(address) }
        } else {
            sys::STATUS_PENDING
        };
        let pending = returned == Returned::Pending;
        let result = port.poll(if pending || !skips { WAIT_MS } else { 0 });
        let packet = port.events[0].overlapped == address;
        if pending && !packet {
            std::process::abort();
        }
        result.unwrap();
        // SAFETY: the receive ended at its return or the port took its packet.
        let status = unsafe { super::status(address) };
        let event = if packet { Terminal::Packet } else { Terminal::Return };
        std::println!("WSARecvMsg skips={skips} returned={returned:?} status={status:#x} terminal={event:?}");
        assert_matches!(returned, Returned::Pending | Returned::Failed(sys::WSAEMSGSIZE));
        assert_eq!(status, STATUS_BUFFER_OVERFLOW);
        if !pending {
            assert_eq!(initial, STATUS_BUFFER_OVERFLOW);
        }
        assert_eq!(packet, pending || !skips);
        assert_eq!(terminal(returned, initial, skips), event);
        if packet {
            assert_eq!(port.events[0].bytes, 4);
        }
        assert_eq!(&bytes, b"abcd");
        // One entry fits. A second packet of the receive would precede this wake.
        port.wake().post();
        assert!(port.poll(0).unwrap());
    }
}

/// The completion of `user_data`, after the waits of `port` that it needs.
fn completion(port: &mut Port, user_data: u64) -> Cqe {
    loop {
        port.submit(1).unwrap();
        if let Some(cqe) = port
            .queues
            .completions
            .iter()
            .copied()
            .find(|cqe| cqe.user_data == user_data)
        {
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

    port.queues
        .push(&Sqe::recv(fd, buffer.as_mut_ptr(), 16).with_user_data(1), None)
        .unwrap();
    port.submit(0).unwrap();
    peer.send_to(b"ping", address).unwrap();
    assert_eq!(completion(&mut port, 1).res, 4);
    assert_eq!(&buffer[..4], b"ping");

    peer.send_to(b"pong", address).unwrap();
    queued(&socket, b"pong");
    port.queues
        .push(&Sqe::recv(fd, buffer.as_mut_ptr(), 16).with_user_data(2), None)
        .unwrap();
    assert_eq!(completion(&mut port, 2).res, 4);
    assert_eq!(&buffer[..4], b"pong");

    port.queues
        .push(&Sqe::recv(fd, buffer.as_mut_ptr(), 16).with_user_data(3), None)
        .unwrap();
    port.submit(0).unwrap();
    port.queues.push(&Sqe::cancel(3, 4), None).unwrap();
    assert_eq!(completion(&mut port, 3).res, -ECANCELED);

    // Another port can take the socket: no port holds it.
    let other = Port::new(8, 8, 0).unwrap();
    let socket = OwnedSocket::from(socket);
    other.registrar(Delivery::Native).add(&socket).unwrap();
}
