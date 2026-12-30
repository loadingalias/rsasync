//! Linux packet steering with an eBPF program that the caller supplies.
//!
//! Create the maps, put their references in the instructions and attach the [`Program`].
//! Keep the maps open through attachment. The kernel then retains them for the program.
//! Use only trusted bytecode. Loading a network program normally needs `CAP_BPF` and `CAP_NET_ADMIN`.
//! No call needs a runtime, a compiler or libbpf.

use core::ffi::CStr;
use core::fmt;
use core::num::NonZeroU32;
use std::io;
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, OwnedFd};

#[expect(
    unsafe_code,
    reason = "the Linux BPF and socket calls use the bounded regions of their callers"
)]
mod abi;
#[cfg(test)]
mod tests;

/// Why the kernel could not set up or change the route.
#[derive(Debug)]
pub enum Error {
    /// The process lacks permission. Check the capabilities and the host policy.
    Privilege,
    /// The verifier refused the program. Read the log supplied to the call.
    Verifier(io::Error),
    /// The map has no free entry or the socket index is outside the map.
    Full,
    /// A key, value, program or verifier log has an invalid size.
    Size,
    /// Another system error, with the original error number.
    System(io::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Privilege => f.write_str("the process lacks permission for this BPF operation"),
            Self::Verifier(error) => write!(
                f,
                "the BPF verifier refused the program ({error}). Read the verifier log"
            ),
            Self::Full => f.write_str("the entry exceeds the capacity of the BPF map"),
            Self::Size => f.write_str("invalid size for a BPF map, program or verifier log"),
            Self::System(error) => error.fmt(f),
        }
    }
}

impl core::error::Error for Error {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::System(error) | Self::Verifier(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        match error.kind() {
            io::ErrorKind::PermissionDenied => Self::Privilege,
            _ => Self::System(error),
        }
    }
}

/// One `struct bpf_insn` from Linux 6.1, `include/uapi/linux/bpf.h`.
#[derive(Debug, Clone, Copy, Default)]
#[repr(C)]
pub struct Instruction {
    /// Operation code.
    pub code: u8,
    /// The two registers, in the order of the kernel. [`new`](Self::new) gives it.
    pub registers: u8,
    /// Signed offset.
    pub offset: i16,
    /// Immediate operand.
    pub immediate: i32,
}

impl Instruction {
    /// The instruction with these fields. `registers` has the source in the high four bits and the
    /// destination in the low four bits.
    #[must_use]
    pub const fn new(code: u8, registers: u8, offset: i16, immediate: i32) -> Self {
        Self {
            code,
            // The kernel declares two bit fields, whose order follows the byte order.
            registers: if cfg!(target_endian = "big") {
                registers.rotate_left(4)
            } else {
                registers
            },
            offset,
            immediate,
        }
    }
}

/// A bounded kernel hash map. `K` and `V` count bytes. The program defines their encoding.
#[derive(Debug)]
pub struct Map<const K: usize, const V: usize>(OwnedFd);

impl<const K: usize, const V: usize> Map<K, V> {
    /// Create a map with room for `entries` keys. A full map still accepts a replacement.
    pub fn hash(entries: NonZeroU32) -> Result<Self, Error> {
        abi::create(abi::HASH, K, V, entries).map(Self)
    }

    /// Insert or replace one entry. A new key in a full map gives [`Error::Full`].
    pub fn set(&self, key: &[u8; K], value: &[u8; V]) -> Result<(), Error> {
        abi::change(self, key, Some(value))
    }

    /// Remove one entry. An absent key gives `NotFound`.
    pub fn delete(&self, key: &[u8; K]) -> Result<(), Error> {
        abi::change(self, key, None)
    }

    /// The two instructions to load this map into register `dst` of a program.
    pub fn load(&self, dst: u8) -> [Instruction; 2] {
        // BPF_LD | BPF_DW | BPF_IMM, with BPF_PSEUDO_MAP_FD as the source.
        [
            Instruction::new(0x18, 0x10 | dst, 0, self.0.as_raw_fd()),
            Instruction::default(),
        ]
    }
}

/// The socket type of a [`SocketMap`].
#[derive(Debug, Clone, Copy)]
pub enum Sockets {
    /// Workers of a reuse-port group.
    ReusePort,
    /// AF_XDP sockets for receive queues.
    Xsk,
}

/// An indexed table of sockets. Each update borrows the socket only for the call.
/// Keep the socket open while it must receive packets.
#[derive(Debug)]
pub struct SocketMap(Map<4, 4>);

impl SocketMap {
    /// Reserve `entries` socket positions in the kernel.
    pub fn new(kind: Sockets, entries: NonZeroU32) -> Result<Self, Error> {
        let kind = match kind {
            Sockets::ReusePort => abi::REUSEPORT_SOCKARRAY,
            Sockets::Xsk => abi::XSKMAP,
        };
        abi::create(kind, 4, 4, entries).map(|fd| Self(Map(fd)))
    }

    /// Set or replace the socket at `index`.
    pub fn set(&self, index: u32, socket: BorrowedFd<'_>) -> Result<(), Error> {
        self.0.set(&index.to_ne_bytes(), &socket.as_raw_fd().to_ne_bytes())
    }

    /// Remove the socket at `index` from the map.
    pub fn delete(&self, index: u32) -> Result<(), Error> {
        self.0.delete(&index.to_ne_bytes())
    }

    /// The two instructions to load this map into register `dst` of a program.
    pub fn load(&self, dst: u8) -> [Instruction; 2] {
        self.0.load(dst)
    }

    /// The instructions of an XDP program that gives each UDP datagram for `port` to a socket of
    /// this table, a table of [`Sockets::Xsk`]. The socket is the one at the index of the receive
    /// queue, and it gets the whole packet. All other packets go to the network stack: another
    /// port or protocol, a queue with no socket, a VLAN tag, an IPv4 fragment, and an IP header
    /// with an option or an extension. The program needs no GPL license.
    #[must_use]
    pub fn redirect_udp(&self, port: u16) -> [Instruction; 32] {
        const ETHERTYPE_IPV4: u16 = 0x0800;
        const ETHERTYPE_IPV6: u16 = 0x86dd;
        const UDP: i32 = 17;
        // The packet has its numbers in network order.
        let network = |number: u16| i32::from(number.to_be());
        let [table, high] = self.load(1);
        let insn = Instruction::new;
        [
            insn(0xbf, 0x16, 0, 0), // r6 = the context
            insn(0x61, 0x12, 0, 0), // r2 = the start of the packet
            insn(0x61, 0x13, 4, 0), // r3 = its end
            // IPv4 with a header of 20 bytes, and no fragment.
            insn(0xbf, 0x24, 0, 0),
            insn(0x07, 0x04, 0, 14 + 20 + 8),
            insn(0x2d, 0x34, 24, 0), // too short: pass
            insn(0x69, 0x25, 12, 0),
            insn(0x15, 0x05, 9, network(ETHERTYPE_IPV6)),
            insn(0x55, 0x05, 21, network(ETHERTYPE_IPV4)),
            insn(0x71, 0x25, 14, 0), // the version and the length of the header
            insn(0x55, 0x05, 19, 0x45),
            insn(0x69, 0x25, 14 + 6, 0), // the flags and the offset of the fragment
            insn(0x57, 0x05, 0, network(0x3fff)),
            insn(0x55, 0x05, 16, 0),
            insn(0x71, 0x25, 14 + 9, 0),  // r5 = the protocol
            insn(0x69, 0x27, 14 + 22, 0), // r7 = the destination port
            insn(0x05, 0x00, 5, 0),
            // IPv6 with no extension header.
            insn(0xbf, 0x24, 0, 0),
            insn(0x07, 0x04, 0, 14 + 40 + 8),
            insn(0x2d, 0x34, 10, 0), // too short: pass
            insn(0x71, 0x25, 14 + 6, 0),
            insn(0x69, 0x27, 14 + 42, 0),
            // The socket of the queue, or the action XDP_PASS where the table has none.
            insn(0x55, 0x05, 7, UDP),
            insn(0x55, 0x07, 6, network(port)),
            insn(0x61, 0x62, 16, 0), // r2 = the receive queue
            table,
            high,
            insn(0xb7, 0x03, 0, 2),
            insn(0x85, 0x00, 0, 51), // bpf_redirect_map
            insn(0x95, 0x00, 0, 0),
            insn(0xb7, 0x00, 0, 2), // XDP_PASS
            insn(0x95, 0x00, 0, 0),
        ]
    }
}

/// The point where an XDP program runs.
#[derive(Debug, Clone, Copy)]
pub enum Xdp {
    /// In the network driver. A driver without this support refuses the link.
    Driver,
    /// On a socket buffer in the network stack.
    Generic,
}

/// A network program. Each attachment loads it once. The verifier log takes 128 through
/// `u32::MAX >> 2` bytes. On rejection, read the bytes up to the first zero.
#[derive(Debug)]
pub struct Program<'a> {
    /// The instructions, with map references in place.
    pub instructions: &'a [Instruction],
    /// The license of the supplied program.
    pub license: &'a CStr,
}

impl Program<'_> {
    /// Attach to the entire `SO_REUSEPORT` group of `socket`. Keep one owner for the group.
    /// Linux replaces an existing program. Do not replace it while the guard lives.
    pub fn reuse_port<'a>(&self, socket: BorrowedFd<'a>, log: &mut [u8]) -> Result<ReusePort<'a>, Error> {
        let program = abi::load(self, abi::SK_REUSEPORT, log)?;
        abi::reuse_port(socket, Some(program.as_fd()))?;
        Ok(ReusePort(socket))
    }

    /// Attach to the interface at `index`. The program selects the queues. Drop the link to detach.
    pub fn xdp(&self, index: NonZeroU32, mode: Xdp, log: &mut [u8]) -> Result<OwnedFd, Error> {
        let program = abi::load(self, abi::XDP, log)?;
        abi::link(program.as_fd(), index, mode)
    }
}

/// The program of one socket group. Dropping the guard detaches it while the socket stays open.
#[derive(Debug)]
#[must_use = "dropping the guard detaches the program"]
pub struct ReusePort<'a>(BorrowedFd<'a>);

impl Drop for ReusePort<'_> {
    fn drop(&mut self) {
        drop(abi::reuse_port(self.0, None));
    }
}
