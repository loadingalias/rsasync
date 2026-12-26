//! The contract of an `AF_XDP` socket and of the program that feeds it, on the two interfaces of a
//! virtual pair. Run each test as root in its own network namespace.
#![cfg(target_os = "linux")]

use core::iter;
use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;
use std::net::UdpSocket;
use std::os::fd::{AsFd as _, OwnedFd};
use std::process::Command;
use std::thread;

use rsasync::bpf::{Program, SocketMap, Sockets, Xdp};
use rsasync::buffer::{Backing, Buffer as _, Lease, WriteLoan};
use rsasync::capacity::Budget;
use rsasync::driver::{Backend, Config, Driver, Readiness};
use rsasync::xdp::{Mode, Options, Reason, Socket};

type Fault = Box<dyn core::error::Error + Send + Sync>;

const PORT: u16 = 4433;

/// One interface of a pair, with a socket for the datagrams of `PORT`. The kernel has four of its
/// eight frames for packets.
struct End {
    socket: Socket,
    driver: Driver,
    readiness: Readiness,
    _steering: (SocketMap, OwnedFd),
}

/// The two ends of a new pair, each with another backend of the driver.
fn pair() -> Result<[End; 2], Fault> {
    ip("link add left index 100 numrxqueues 1 numtxqueues 1 type veth \
         peer name right index 101 numrxqueues 1 numtxqueues 1")?;
    ip("link set left up")?;
    ip("link set right up")?;
    Ok([End::new(100, Backend::IoUring)?, End::new(101, Backend::Epoll)?])
}

fn ip(arguments: &str) -> Result<(), Fault> {
    let status = Command::new("ip").args(arguments.split(' ')).status()?;
    if status.success() {
        Ok(())
    } else {
        Err(arguments.into())
    }
}

/// Attaches the program that gives the datagrams for `port` to the sockets of `table`.
fn steer(table: &SocketMap, interface: NonZeroU32, port: u16) -> Result<OwnedFd, Fault> {
    let program = Program {
        instructions: &table.redirect_udp(port),
        license: c"",
    };
    Ok(program.xdp(interface, Xdp::Generic, &mut [0; 1 << 14])?)
}

/// A whole packet for `PORT`, from its Ethernet header, on IPv4 or IPv6.
fn packet(ipv6: bool, payload: &[u8]) -> Vec<u8> {
    let len = |headers| u16::try_from(headers + payload.len()).unwrap_or(0).to_be_bytes();
    let (port, udp, ip) = (PORT.to_be_bytes(), len(8), len(28));
    let mut packet = vec![2, 0, 0, 0, 0, 2, 2, 0, 0, 0, 0, 1];
    if ipv6 {
        packet.extend([0x86, 0xdd, 0x60, 0, 0, 0, udp[0], udp[1], 17, 64]);
        packet.extend([0xfd; 32]);
    } else {
        packet.extend([8, 0, 0x45, 0, ip[0], ip[1], 0, 0, 0, 0, 64, 17, 0, 0]);
        packet.extend([10, 0, 0, 1, 10, 0, 0, 2]);
    }
    packet.extend([port[0], port[1], port[0], port[1], udp[0], udp[1], 0, 0]);
    packet.extend(payload);
    packet
}

impl End {
    fn new(interface: u32, backend: Backend) -> Result<Self, Fault> {
        let interface = NonZeroU32::try_from(interface)?;
        let budget = Budget::new(NonZeroU64::try_from(1 << 20)?);
        let options = Options {
            receives: NonZeroU32::try_from(4)?,
            sends: NonZeroU32::try_from(4)?,
            frames: NonZeroU32::try_from(8)?,
            ..Options::default()
        };
        let socket = Socket::bind(&budget, interface, 0, options)?;
        let table = SocketMap::new(Sockets::Xsk, NonZeroU32::MIN)?;
        table.set(0, socket.as_fd())?;
        let link = steer(&table, interface, PORT)?;
        Ok(Self {
            driver: Driver::new(Config::new().backend(backend))?,
            readiness: Readiness::new(&socket)?,
            socket,
            _steering: (table, link),
        })
    }

    /// The next packet.
    fn recv(&mut self) -> Result<Backing, Fault> {
        loop {
            if let Some(packet) = self.socket.recv() {
                return Ok(packet);
            }
            let readable = self.driver.readable(&mut self.readiness)?;
            self.driver.block_on(readable)???;
        }
    }

    /// `packet` in a free frame.
    fn fill(&mut self, packet: &[u8]) -> Result<Lease, Fault> {
        let mut frame = WriteLoan::new(self.socket.frame().ok_or("each frame is in use")?);
        assert_eq!(frame.fill_from(packet), packet.len());
        Ok(Lease::from(frame.into_inner()))
    }

    fn send(&mut self, packets: &[Vec<u8>]) -> Result<(), Fault> {
        for packet in packets {
            let packet = self.fill(packet)?;
            self.socket.send(packet)?;
        }
        self.flush()
    }

    /// Flushes until each send ended.
    fn flush(&mut self) -> Result<(), Fault> {
        while self.socket.flush()? > 0 {
            thread::yield_now();
        }
        Ok(())
    }

    /// The frames that neither the kernel nor the process uses.
    fn free(&mut self) -> Vec<Backing> {
        iter::from_fn(|| self.socket.frame()).collect()
    }
}

#[test]
#[ignore = "needs root in its own network namespace"]
fn each_packet_crosses_whole_and_returns_in_its_frame() -> Result<(), Fault> {
    let [mut left, mut right] = pair()?;
    assert_eq!([left.socket.mode(), right.socket.mode()], [Mode::Copy; 2]);
    for round in 0..250_u8 {
        // From one byte to the largest datagram of the interface.
        let packets = [1, 2, 900 + usize::from(round), 1472].map(|len| packet(false, &vec![round; len]));
        left.send(&packets)?;
        for sent in &packets {
            let received = right.recv()?;
            assert_eq!(received.bytes(), sent);
            right.socket.send(Lease::from(received))?;
        }
        right.flush()?;
        for sent in &packets {
            assert_eq!(left.recv()?.bytes(), sent);
        }
    }
    assert_eq!([left.free().len(), right.free().len()], [4, 4]);
    assert_eq!([left.socket.dropped()?, right.socket.dropped()?], [0, 0]);

    let last = packet(false, b"last");
    left.send(core::slice::from_ref(&last))?;
    drop(left);
    assert_eq!(right.recv()?.bytes(), last);
    Ok(())
}

#[test]
#[ignore = "needs root in its own network namespace"]
fn a_packet_keeps_its_bytes_until_its_send_ends() -> Result<(), Fault> {
    let [mut left, mut right] = pair()?;
    let [sentinel, later] = [b"sentinel", b"later on"].map(|payload| packet(false, payload));
    let frame = left.fill(&sentinel)?;
    left.socket.send(frame)?;
    // Before the kernel looks at the packet, the process writes a later one into each frame that it
    // can get.
    for frame in left.free() {
        assert_eq!(WriteLoan::new(frame).fill_from(&later), later.len());
    }
    left.flush()?;
    assert_eq!(right.recv()?.bytes(), sentinel);
    Ok(())
}

#[test]
#[ignore = "needs root in its own network namespace"]
fn a_socket_with_each_frame_in_use_drops_a_packet_and_then_receives_again() -> Result<(), Fault> {
    let [mut left, mut right] = pair()?;
    let mut held = right.free();
    let packets = [b"1", b"2", b"3", b"4"].map(|payload| packet(false, payload));
    left.send(&packets)?;
    for sent in &packets[..3] {
        let received = right.recv()?;
        assert_eq!(received.bytes(), sent);
        held.push(received);
    }
    while right.socket.dropped()? == 0 {
        assert!(right.socket.recv().is_none());
    }
    // The kernel has one frame, and the receive of its packet gives the kernel the others.
    drop(held);
    for packets in [&packets[..1], &packets] {
        left.send(packets)?;
        for sent in packets {
            assert_eq!(right.recv()?.bytes(), sent);
        }
    }
    assert_eq!(right.socket.dropped()?, 1);
    Ok(())
}

#[test]
#[ignore = "needs root in its own network namespace"]
fn a_refused_send_gives_the_packet_back() -> Result<(), Fault> {
    let [mut left, mut right] = pair()?;
    let empty = left.socket.frame().ok_or("each frame is in use")?;
    for packet in [Lease::from(empty), Lease::from(vec![0; 64])] {
        let len = packet.initialized();
        let refused = left.socket.send(packet).unwrap_err();
        assert_eq!(
            (refused.reason(), refused.into_inner().initialized()),
            (Reason::Packet, len)
        );
    }
    // Four sends of one frame.
    let sent = packet(false, b"again");
    let frame = left.fill(&sent)?;
    for _ in 0..4 {
        left.socket.send(frame.clone())?;
    }
    let refused = left.socket.send(frame).unwrap_err();
    assert_eq!(refused.reason(), Reason::Full);
    left.flush()?;
    for _ in 0..4 {
        assert_eq!(right.recv()?.bytes(), sent);
    }
    left.socket.send(refused.into_inner())?;
    left.flush()?;
    assert_eq!(right.recv()?.bytes(), sent);
    assert_eq!(left.free().len(), 4);
    Ok(())
}

#[test]
#[ignore = "needs root in its own network namespace"]
fn the_program_gives_a_socket_only_the_whole_datagrams_of_its_port() -> Result<(), Fault> {
    let [mut left, mut right] = pair()?;
    let [ipv4, ipv6] = [false, true].map(|ipv6| packet(ipv6, b"datagram"));
    let mut others = vec![ipv4[..41].to_vec(), ipv6[..61].to_vec()];
    for (packet, offset, byte) in [
        (&ipv4, 12, 0x81), // a VLAN tag
        (&ipv4, 14, 0x46), // an option
        (&ipv4, 20, 0x20), // the first fragment
        (&ipv4, 21, 0x01), // a later fragment
        (&ipv4, 23, 6),    // TCP
        (&ipv4, 37, 0),    // another port
        (&ipv6, 20, 6),    // TCP
        (&ipv6, 57, 0),    // another port
    ] {
        let mut other = packet.clone();
        other[offset] = byte;
        others.push(other);
    }
    // The bit that forbids fragments.
    let mut whole = ipv4.clone();
    whole[20] = 0x40;
    for packet in others.iter().chain([&ipv4, &ipv6, &whole]) {
        left.send(core::slice::from_ref(packet))?;
    }
    for sent in [&ipv4, &ipv6, &whole] {
        assert_eq!(right.recv()?.bytes(), sent);
    }
    Ok(())
}

#[test]
#[ignore = "needs root in its own network namespace"]
fn a_datagram_for_a_queue_with_no_socket_goes_to_the_network_stack() -> Result<(), Fault> {
    ip("link set lo up")?;
    let socket = UdpSocket::bind("127.0.0.1:0")?;
    socket.set_read_timeout(Some(Duration::from_secs(5)))?;
    let table = SocketMap::new(Sockets::Xsk, NonZeroU32::MIN)?;
    let _link = steer(&table, NonZeroU32::MIN, socket.local_addr()?.port())?;
    socket.send_to(b"x", socket.local_addr()?)?;
    assert_eq!(socket.recv(&mut [0; 2])?, 1);
    Ok(())
}
