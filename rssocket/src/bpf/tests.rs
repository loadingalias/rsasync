//! The programs use the Linux 6.1 instruction set and helper IDs in include/uapi/linux/bpf.h.
//! The privileged cases run in a new network namespace with its loopback interface up.

use core::assert_matches;
use core::net::Ipv4Addr;
use core::num::NonZeroU32;
use core::time::Duration;
use std::io;
use std::net::UdpSocket;
use std::os::fd::{AsFd as _, AsRawFd as _, FromRawFd as _, OwnedFd};

use super::{Error, Instruction, Map, Program, SocketMap, Sockets, Xdp};
use crate::sys;
use crate::unix::io::set;

const fn insn(code: u8, registers: u8, offset: i16, immediate: i32) -> Instruction {
    Instruction {
        code,
        registers,
        offset,
        immediate,
    }
}

const PASS: Program<'static> = Program {
    instructions: &[insn(0xb7, 0, 0, 2), insn(0x95, 0, 0, 0)], // return XDP_PASS
    license: c"GPL",
};

#[test]
fn a_load_without_network_privilege_returns_the_permission_refusal() {
    assert_matches!(
        super::abi::load(&PASS, super::abi::XDP, &mut [0; 4096]),
        Err(Error::Privilege)
    );
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN in a private network namespace"]
fn the_verifier_reports_an_unknown_instruction_in_the_supplied_log() {
    let invalid = Program {
        // Linux checks the final exit before it checks for unknown instructions.
        instructions: &[insn(0xff, 0, 0, 0), insn(0x95, 0, 0, 0)],
        ..PASS
    };
    let mut log = [0; 4096];
    assert_matches!(
        invalid.xdp(NonZeroU32::MIN, Xdp::Generic, &mut log),
        Err(Error::Verifier(_))
    );
    let report = core::ffi::CStr::from_bytes_until_nul(&log).unwrap();
    assert!(
        report.to_str().unwrap().lines().any(|line| line == "unknown opcode ff"),
        "{report:?}"
    );
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN in a private network namespace"]
fn only_the_owner_of_the_xdp_link_can_hold_the_interface() {
    let mut log = [0; 4096];
    let interface = NonZeroU32::MIN; // loopback in this namespace
    let link = PASS.xdp(interface, Xdp::Generic, &mut log).unwrap();
    assert_matches!(PASS.xdp(interface, Xdp::Generic, &mut log),
        Err(Error::System(error)) if error.kind() == io::ErrorKind::ResourceBusy);
    drop(link);
    drop(PASS.xdp(interface, Xdp::Generic, &mut log).unwrap());
}

#[expect(unsafe_code, reason = "the test needs an unbound socket")]
fn socket(family: i32, kind: i32) -> OwnedFd {
    // SAFETY: socket takes only integer arguments and returns a fresh descriptor on success.
    let raw = unsafe { sys::socket(family, kind | sys::SOCK_CLOEXEC, 0) };
    assert!(raw >= 0, "{}", io::Error::last_os_error());
    // SAFETY: The fresh descriptor goes to its only owner.
    unsafe { OwnedFd::from_raw_fd(raw) }
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_RAW in a private network namespace"]
fn a_queue_accepts_only_an_xdp_socket_and_stays_within_its_map() {
    // Linux 6.1, include/linux/socket.h and include/linux/net.h.
    const AF_XDP: i32 = 44;
    const SOCK_RAW: i32 = 3;
    let queues = SocketMap::new(Sockets::Xsk, NonZeroU32::MIN).unwrap();
    let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    assert_matches!(queues.set(0, udp.as_fd()), Err(Error::System(e)) if e.kind() == io::ErrorKind::Unsupported);
    let xsk = socket(AF_XDP, SOCK_RAW);
    queues.set(0, xsk.as_fd()).unwrap();
    assert_matches!(queues.set(1, xsk.as_fd()), Err(Error::Full));
    queues.delete(0).unwrap();
}

/// The first socket comes from std. Set SO_REUSEPORT on the second one before it binds.
#[expect(
    unsafe_code,
    reason = "std binds at creation, so bind the second member after setting SO_REUSEPORT"
)]
fn group() -> [UdpSocket; 2] {
    let first = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let second = UdpSocket::from(socket(i32::from(crate::AF_INET), sys::SOCK_DGRAM));
    for socket in [&first, &second] {
        set(socket.as_fd(), sys::SOL_SOCKET, sys::SO_REUSEPORT, 1).unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    }
    let (addr, len) = crate::SockAddrInet::new(first.local_addr().unwrap());
    // SAFETY: addr holds the IPv4 address of the first socket and len is its length.
    let result = unsafe { sys::bind(second.as_raw_fd(), (&raw const addr).cast(), len) };
    assert_eq!(result, 0, "{}", io::Error::last_os_error());
    [first, second]
}

#[test]
#[ignore = "needs CAP_BPF and CAP_NET_ADMIN in a private network namespace"]
fn a_route_change_at_capacity_moves_the_next_datagram_and_drop_detaches() {
    let group = group();
    let sockets = SocketMap::new(Sockets::ReusePort, NonZeroU32::new(2).unwrap()).unwrap();
    sockets.set(0, group[0].as_fd()).unwrap();
    sockets.set(1, group[1].as_fd()).unwrap();
    let routes = Map::<4, 4>::hash(NonZeroU32::MIN).unwrap();
    routes.set(&[0; 4], &[0; 4]).unwrap();
    assert_matches!(routes.set(&[1; 4], &[0; 4]), Err(Error::Full));

    // Look up the worker for key 0, then use its socket. Drop on a miss or a failed selection.
    let [routes_fd, high] = routes.load(1);
    let [sockets_fd, upper] = sockets.load(2);
    let program = Program {
        license: c"GPL",
        instructions: &[
            insn(0xbf, 0x16, 0, 0), // save the context in r6
            routes_fd,
            high,
            insn(0x62, 0x0a, -4, 0), // key at fp - 4
            insn(0xbf, 0xa2, 0, 0),
            insn(0x07, 2, 0, -4),
            insn(0x85, 0, 0, 1), // bpf_map_lookup_elem
            insn(0x15, 0, 12, 0),
            insn(0x61, 0x01, 0, 0), // copy the worker index to the stack
            insn(0x63, 0x1a, -4, 0),
            insn(0xbf, 0x61, 0, 0), // restore the context
            sockets_fd,
            upper,
            insn(0xbf, 0xa3, 0, 0),
            insn(0x07, 3, 0, -4),
            insn(0xb7, 4, 0, 0),
            insn(0x85, 0, 0, 82), // bpf_sk_select_reuseport
            insn(0x55, 0, 2, 0),
            insn(0xb7, 0, 0, 1), // SK_PASS
            insn(0x95, 0, 0, 0),
            insn(0xb7, 0, 0, 0), // SK_DROP
            insn(0x95, 0, 0, 0),
        ],
    };
    let mut log = [0; 16384];
    let socket = group[0].as_fd();
    let attached = program.reuse_port(socket, &mut log).unwrap_or_else(|e| {
        panic!(
            "{e}: {}",
            core::str::from_utf8(log.split(|&b| b == 0).next().unwrap()).unwrap()
        )
    });
    let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    client.connect(group[0].local_addr().unwrap()).unwrap();
    for (byte, worker) in [(1, 0u8), (2, 1), (3, 0)] {
        routes.set(&[0; 4], &u32::from(worker).to_ne_bytes()).unwrap();
        assert_eq!(client.send(&[byte]).unwrap(), 1);
        let mut received = [0; 2];
        assert_eq!(group[usize::from(worker)].recv(&mut received).unwrap(), 1);
        assert_eq!(received[0], byte);
    }
    routes.delete(&[0; 4]).unwrap();
    sockets.delete(1).unwrap();
    drop(attached);
    // Linux returns ENOENT if no program remains in the live group.
    assert_matches!(super::abi::reuse_port(socket, None), Err(Error::System(e)) if e.kind() == io::ErrorKind::NotFound);
}
