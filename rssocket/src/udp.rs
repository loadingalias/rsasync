//! Datagram I/O on any UDP socket that the caller owns.
//!
//! The calls send and receive with no wait, on a socket of any runtime or of no runtime, for
//! example a Tokio socket through `UdpSocket::try_io`. Each call is one system call, except a batch
//! on macOS and Windows:
//!
//! - `send` sends one datagram, or on Linux and Windows a batch of segments that the stack or the
//!   device sends as one datagram for each segment (GSO, USO). macOS has no segmentation offload,
//!   so there a segment size gives `Refused::NoSegmentation`.
//! - `send_batch` sends several datagrams: in one call on Linux (`sendmmsg`), and with one call
//!   for each datagram on macOS and Windows. `recv_batch` receives several in the same way
//!   (`recvmmsg` on Linux).
//! - `recv` receives one datagram, or several coalesced ones with their segment size: on Linux
//!   after `set_gro` (GRO), and on Windows after `set_uro` (URO).
//! - A receive writes into memory with no initialized byte, such as the spare capacity of a
//!   `Vec`, and gives the bytes that the kernel wrote. The caller writes no zeros first.
//! - A `Probe` validates the segmentation offload of a path whose two ends the caller controls, and
//!   names the fault of a path that must fall back to plain sends and receives.
//! - A send can set the ECN codepoint and the source address, and a receive reports them, after
//!   `configure`. A receive reports truncation. `set_dont_fragment` turns on the
//!   don't-fragment option that path MTU discovery needs.
//!
//! With Tokio, each call runs in `UdpSocket::try_io`, which clears the readiness of the socket
//! when the call gives `WouldBlock`:
//!
//! ```
//! # #[cfg(any(target_os = "linux", target_os = "macos"))]
//! # fn main() -> std::io::Result<()> {
//! use std::io;
//! use std::mem::MaybeUninit;
//! use std::os::fd::AsFd;
//!
//! use rssocket::udp::{Ecn, Transmit, configure, recv, send_batch};
//! use tokio::io::Interest;
//! use tokio::net::UdpSocket;
//!
//! let runtime = tokio::runtime::Builder::new_current_thread().enable_io().build()?;
//! runtime.block_on(async {
//!     let sender = UdpSocket::bind("127.0.0.1:0").await?;
//!     let receiver = UdpSocket::bind("127.0.0.1:0").await?;
//!     // The receiver reports the ECN codepoint and the local address of each datagram.
//!     configure(receiver.as_fd())?;
//!
//!     // One batch of three datagrams of 1000 bytes. A batch can send only its first datagrams:
//!     // send the rest again.
//!     let contents = [7; 1000];
//!     let transmits = [Transmit {
//!         destination: Some(receiver.local_addr()?),
//!         contents: &contents,
//!         segment_size: None,
//!         ecn: Some(Ecn::Ect0),
//!         source: None,
//!     }; 3];
//!     let mut sent = 0;
//!     while sent < transmits.len() {
//!         sender.writable().await?;
//!         match sender.try_io(Interest::WRITABLE, || send_batch(sender.as_fd(), &transmits[sent..])) {
//!             Ok(count) => sent += count,
//!             Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
//!             Err(error) => return Err(error),
//!         }
//!     }
//!
//!     let mut buffer = [MaybeUninit::uninit(); 1500];
//!     for _ in 0..3 {
//!         let (bytes, received) = loop {
//!             receiver.readable().await?;
//!             match receiver.try_io(Interest::READABLE, || recv(receiver.as_fd(), &mut buffer)) {
//!                 Ok(datagram) => break datagram,
//!                 Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
//!                 Err(error) => return Err(error),
//!             }
//!         };
//!         assert_eq!((&*bytes, received.metadata.ecn), (&contents[..], Some(Ecn::Ect0)));
//!     }
//!     Ok(())
//! })
//! # }
//! # #[cfg(not(any(target_os = "linux", target_os = "macos")))]
//! # fn main() {}
//! ```

#[cfg(feature = "std")]
use core::fmt;
#[cfg(feature = "std")]
use core::mem::MaybeUninit;
#[cfg(feature = "std")]
use core::net::SocketAddrV4;
use core::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};
use core::num::NonZeroU32;
#[cfg(feature = "std")]
use std::io;

#[cfg(feature = "std")]
mod probe;
/// The shared suite of the datagram calls, through sockets that Tokio owns.
#[cfg(test)]
#[cfg(feature = "std")]
mod tests;

#[cfg(feature = "std")]
pub use probe::{Probe, Reason, Verdict};

#[cfg(all(feature = "std", target_os = "linux"))]
pub use crate::unix::io::set_gro;
#[cfg(all(feature = "std", unix))]
pub use crate::unix::io::{configure, recv, recv_batch, send, send_batch, set_dont_fragment};
#[cfg(all(feature = "std", windows))]
pub use crate::windows::io::{configure, recv, recv_batch, send, send_batch, set_dont_fragment, set_uro};

/// The local address of a datagram: an IP address, and for a scoped IPv6 address the index of the
/// interface of its zone ([RFC 4007, section 6](https://www.rfc-editor.org/rfc/rfc4007.html#section-6)).
/// A link-local address names its link only with that index, so a reply from it needs the index.
///
/// A server on a wildcard socket replies from the address and the link that a datagram came to:
///
/// ```
/// # #[cfg(any(target_os = "linux", target_os = "macos"))]
/// # fn main() -> std::io::Result<()> {
/// use std::mem::MaybeUninit;
/// use std::net::UdpSocket;
/// use std::os::fd::AsFd;
///
/// use rssocket::udp::{Transmit, configure, recv, send};
///
/// let server = UdpSocket::bind("[::]:0")?;
/// let port = server.local_addr()?.port();
/// configure(server.as_fd())?;
/// let client = UdpSocket::bind("[::1]:0")?;
/// client.send_to(b"ping", ("::1", port))?;
///
/// // `recv` does not wait, so wait for the datagram first.
/// server.peek_from(&mut [0])?;
/// let mut buffer = [MaybeUninit::uninit(); 64];
/// let (bytes, received) = recv(server.as_fd(), &mut buffer)?;
/// let local = received.metadata.destination.expect("`configure` reports the local address");
/// let reply = Transmit {
///     destination: Some(received.source),
///     contents: bytes,
///     segment_size: None,
///     ecn: None,
///     source: Some(local),
/// };
/// send(server.as_fd(), &reply)?;
///
/// let mut answer = [0; 64];
/// let (len, from) = client.recv_from(&mut answer)?;
/// assert_eq!((&answer[..len], from), (&b"ping"[..], local.with_port(port)));
/// # Ok(())
/// # }
/// # #[cfg(not(any(target_os = "linux", target_os = "macos")))]
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScopedIp {
    /// An IPv4 address, which has no zone.
    V4(Ipv4Addr),
    /// An IPv6 address and the interface index of its zone, or `None` for an address with no
    /// zone, such as a global address.
    V6(Ipv6Addr, Option<NonZeroU32>),
}

impl ScopedIp {
    /// The socket address of this address at `port`. The zone of an IPv6 address becomes its
    /// scope identifier.
    #[must_use]
    pub fn with_port(self, port: u16) -> SocketAddr {
        match self {
            Self::V4(ip) => SocketAddr::new(IpAddr::V4(ip), port),
            Self::V6(ip, zone) => SocketAddr::V6(SocketAddrV6::new(ip, port, 0, zone.map_or(0, NonZeroU32::get))),
        }
    }

    /// The local address of a datagram that arrived at `ip` on the interface `index`. The index is
    /// the zone only of a unicast link-local address (`fe80::/10`), as in the socket addresses of
    /// the kernel. Index 0 is no interface. An IPv4-mapped address gives its IPv4 address.
    pub(crate) fn arrived(ip: Ipv6Addr, index: u32) -> Self {
        if let Some(ip) = ip.to_ipv4_mapped() {
            return Self::V4(ip);
        }
        Self::V6(ip, NonZeroU32::new(index).filter(|_| ip.is_unicast_link_local()))
    }

    /// An IPv4-mapped IPv6 address as its IPv4 address, and each other address as it is.
    pub(crate) fn unmapped(self) -> Self {
        match self {
            Self::V6(ip, _) => ip.to_ipv4_mapped().map_or(self, Self::V4),
            Self::V4(_) => self,
        }
    }
}

impl From<IpAddr> for ScopedIp {
    /// The address with no zone.
    fn from(ip: IpAddr) -> Self {
        match ip {
            IpAddr::V4(ip) => Self::V4(ip),
            IpAddr::V6(ip) => Self::V6(ip, None),
        }
    }
}

impl From<SocketAddr> for ScopedIp {
    /// The address of `address`, with its scope identifier as the zone, and with no port.
    fn from(address: SocketAddr) -> Self {
        match address {
            SocketAddr::V4(address) => Self::V4(*address.ip()),
            SocketAddr::V6(address) => Self::V6(*address.ip(), NonZeroU32::new(address.scope_id())),
        }
    }
}

/// An ECN codepoint other than Not-ECT (RFC 3168), in the low 2 bits of the traffic class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ecn {
    /// ECT(1).
    Ect1 = 0b01,
    /// ECT(0).
    Ect0 = 0b10,
    /// CE: congestion experienced.
    Ce = 0b11,
}

impl Ecn {
    /// The codepoint in the low 2 bits of a traffic class, or `None` for Not-ECT.
    #[must_use]
    pub const fn from_bits(bits: u8) -> Option<Self> {
        match bits & 0b11 {
            0b01 => Some(Self::Ect1),
            0b10 => Some(Self::Ect0),
            0b11 => Some(Self::Ce),
            _ => None,
        }
    }
}

/// One send: one datagram, or one batch of segments of `segment_size` bytes that the kernel or the
/// device sends as one datagram for each segment (GSO, or USO on Windows). The last segment can be shorter. macOS has no
/// segmentation offload, so a send there refuses each segment size.
#[derive(Debug, Clone, Copy)]
pub struct Transmit<'a> {
    /// The peer, or `None` for the peer of a connected socket. A dual-stack IPv6 socket sends to an
    /// IPv4 peer at its IPv4-mapped address. On a connected socket, the socket fixes the peer of
    /// each datagram, so `None` names that peer, and the send gives the kernel no address. macOS
    /// refuses an address on a connected socket (`EISCONN`).
    pub destination: Option<SocketAddr>,
    /// The bytes of the datagram or of the segments.
    pub contents: &'a [u8],
    /// The size of each segment, or `None` for one datagram.
    pub segment_size: Option<u16>,
    /// The ECN codepoint, or `None` for Not-ECT.
    pub ecn: Option<Ecn>,
    /// The local source address, or `None` to let the route choose it. The zone of a link-local
    /// address selects the interface of the send.
    pub source: Option<ScopedIp>,
}

impl Transmit<'_> {
    /// The number of datagrams that the send makes.
    #[must_use]
    pub const fn datagrams(&self) -> usize {
        match self.segment_size {
            Some(size) if size > 0 => self.contents.len().div_ceil(size as usize),
            _ => 1,
        }
    }
}

/// The control messages of a received datagram.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Metadata {
    /// The size of each segment of a coalesced receive (GRO, or URO on Windows), or `None` for one
    /// datagram. The last segment can be shorter. It is always `None` on macOS, which has no GRO.
    pub segment_size: Option<usize>,
    /// The ECN codepoint, or `None` for Not-ECT or for a socket that does not report it.
    pub ecn: Option<Ecn>,
    /// The local address that the datagram came to, or `None` for a socket that does not report
    /// it. On a dual-stack socket, an IPv4 datagram gives its IPv4 address. A link-local address
    /// has the index of the interface that took the datagram as its zone, and a global address has
    /// no zone.
    pub destination: Option<ScopedIp>,
}

/// The result of one receive into a buffer: the bytes that the kernel wrote and the datagram, or
/// the error with the buffer, so a batch keeps each buffer that took no datagram.
#[cfg(feature = "std")]
pub(crate) type Receive<'a> = Result<(&'a mut [u8], Received), (io::Error, &'a mut [MaybeUninit<u8>])>;

/// The most datagrams of one [`send_batch`] or [`recv_batch`].
#[cfg(feature = "std")]
pub const BATCH: usize = 32;

/// A send that the kernel refused. It is the payload of the `io::Error` of [`send`] and
/// [`send_batch`]: get it with [`Refused::of`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg(feature = "std")]
pub enum Refused {
    /// The datagram is larger than the path MTU, and the don't-fragment option is on
    /// (`EMSGSIZE`, `WSAEMSGSIZE` on Windows). Send smaller datagrams. macOS also gives it for a datagram that is larger
    /// than the send buffer of the socket.
    TooLarge,
    /// The path cannot segment the batch. On Linux, the device cannot (`EIO` on a send with a
    /// segment size). On Windows, the stack refuses the segment size (`WSAEINVAL` or
    /// `WSAEOPNOTSUPP`). macOS has no segmentation offload. No datagram of it was sent. Send its
    /// segments as separate datagrams, for example with [`send_batch`], and send no segment size
    /// on this path again.
    NoSegmentation,
}

#[cfg(feature = "std")]
impl Refused {
    /// The refusal that `error` carries, or `None` for each other error.
    #[must_use]
    pub fn of(error: &io::Error) -> Option<Self> {
        error.get_ref()?.downcast_ref().copied()
    }
}

#[cfg(feature = "std")]
impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::TooLarge => "the datagram is larger than the path MTU, and it cannot be fragmented",
            Self::NoSegmentation => "the path cannot segment the batch; send its segments as separate datagrams",
        })
    }
}

#[cfg(feature = "std")]
impl core::error::Error for Refused {}

/// A received datagram.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg(feature = "std")]
pub struct Received {
    /// The number of bytes that the receive wrote, at the start of the buffer.
    pub len: usize,
    /// The peer. A dual-stack IPv6 socket gives an IPv4 peer as its IPv4-mapped address.
    pub source: SocketAddr,
    /// The datagram did not fit in the buffer, and the kernel dropped its rest. With the
    /// `macos-private-batch` feature, [`recv_batch`] of macOS cannot tell a datagram that fits its
    /// buffer exactly from a longer one, and it reports both as truncated.
    pub truncated: bool,
    /// The segment size, the ECN codepoint, and the local address.
    pub metadata: Metadata,
}

#[cfg(feature = "std")]
impl Default for Received {
    fn default() -> Self {
        Self {
            len: 0,
            source: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
            truncated: false,
            metadata: Metadata::default(),
        }
    }
}
