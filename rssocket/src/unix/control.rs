//! The one encoding of the control messages of a datagram: the segment size, the ECN codepoint,
//! and the local address on send; the segment size, the ECN codepoint, and the local address on
//! receive. With the `ktls` feature on Linux, also the content type of a kernel TLS record.

use core::ffi::c_int;
use core::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use core::num::NonZeroU32;

use crate::udp::{Ecn, Metadata, ScopedIp, Transmit};

use super::sys::{CMSG_HEADER, IP_PKTINFO, IP_TOS, IPPROTO_IP, IPPROTO_IPV6, IPV6_PKTINFO, IPV6_TCLASS};
#[cfg(all(linux_kernel, feature = "ktls"))]
use super::sys::{SOL_TLS, TLS_GET_RECORD_TYPE, TLS_SET_RECORD_TYPE};
#[cfg(linux_kernel)]
use super::sys::{SOL_UDP, UDP_GRO, UDP_SEGMENT};

/// The type of the control message with the traffic class of a received IPv4 datagram: Linux gives `IP_TOS`, and
/// macOS gives `IP_RECVTOS`. Each gives one byte.
#[cfg(linux_kernel)]
const RECEIVED_TOS: c_int = IP_TOS;
/// The type of the control message with the traffic class of a received IPv4 datagram: Linux gives `IP_TOS`, and
/// macOS gives `IP_RECVTOS`. Each gives one byte.
#[cfg(target_vendor = "apple")]
const RECEIVED_TOS: c_int = super::sys::IP_RECVTOS;

/// The size of `cmsg_len`, the first field of a control message: a `size_t` on Linux, a `socklen_t` on macOS. The
/// level and the type follow it, and `CMSG_ALIGN` rounds each message up to a multiple of this size.
const LEN_SIZE: usize = CMSG_HEADER - 8;

/// Storage for the control messages of one datagram, with the alignment of a `cmsghdr`. It has
/// room for each control message of this crate.
#[repr(C, align(8))]
#[derive(Debug, Clone, Copy)]
pub struct Control {
    bytes: [u8; Control::LEN],
}

impl Control {
    /// The size of the storage.
    pub const LEN: usize = 128;

    /// Storage with no control message.
    #[must_use]
    pub const fn new() -> Self {
        Self { bytes: [0; Self::LEN] }
    }

    /// The address of the storage, for `msg_control`.
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.bytes.as_mut_ptr()
    }

    /// Writes the control messages of `transmit`: the segment size, the ECN codepoint, and the
    /// source address. Gives their length, for `msg_controllen`. An IPv4 destination, also an
    /// IPv4-mapped one, takes the IPv4 ECN message, and an IPv6 destination the IPv6 one. With no
    /// destination, the family of the connected peer is not known, so the ECN codepoint goes in
    /// both messages: Linux and macOS each skip the message of the other family. The source
    /// address takes the message of its own family, and the zone of an IPv6 source is its
    /// interface. macOS has no segment size message, so there the encoding has no segment size:
    /// refuse a segmented transmit before it.
    pub fn encode(&mut self, transmit: &Transmit<'_>) -> usize {
        // Whether the destination is IPv4, or `None` when the socket fixes it.
        let ipv4 = transmit.destination.map(|destination| match destination {
            SocketAddr::V4(_) => true,
            SocketAddr::V6(address) => address.ip().to_ipv4_mapped().is_some(),
        });
        let mut len = 0;
        #[cfg(linux_kernel)]
        if let Some(size) = transmit.segment_size {
            len = self.push(len, SOL_UDP, UDP_SEGMENT, &size.to_ne_bytes());
        }
        if let Some(ecn) = transmit.ecn {
            let value = c_int::from(ecn as u8).to_ne_bytes();
            if ipv4 != Some(false) {
                len = self.push(len, IPPROTO_IP, IP_TOS, &value);
            }
            if ipv4 != Some(true) {
                len = self.push(len, IPPROTO_IPV6, IPV6_TCLASS, &value);
            }
        }
        match transmit.source.map(ScopedIp::unmapped) {
            Some(ScopedIp::V4(source)) => {
                // `struct in_pktinfo` with no interface: `ipi_spec_dst` is the source.
                let mut info = [0; 12];
                info[4..8].copy_from_slice(&source.octets());
                len = self.push(len, IPPROTO_IP, IP_PKTINFO, &info);
            }
            Some(ScopedIp::V6(source, zone)) => {
                // `struct in6_pktinfo`: the address, then `ipi6_ifindex`, 0 for no interface.
                let mut info = [0; 20];
                info[..16].copy_from_slice(&source.octets());
                info[16..].copy_from_slice(&zone.map_or(0, NonZeroU32::get).to_ne_bytes());
                len = self.push(len, IPPROTO_IPV6, IPV6_PKTINFO, &info);
            }
            None => {}
        }
        len
    }

    /// Reads the control messages of a received datagram: the first `len` bytes, from
    /// `msg_controllen`. A message that is not complete, or that this crate does not know, is
    /// skipped.
    #[must_use]
    pub fn decode(&self, len: usize) -> Metadata {
        let mut metadata = Metadata::default();
        for (level, kind, data) in self.messages(len) {
            match (level, kind) {
                #[cfg(linux_kernel)]
                (SOL_UDP, UDP_GRO) if data.len() >= 4 => {
                    metadata.segment_size = usize::try_from(c_int::from_ne_bytes(array(data))).ok();
                }
                // The kernel delivers the IPv4 traffic class as one byte, and `IPV6_TCLASS` as an `int`.
                (IPPROTO_IP, RECEIVED_TOS) if !data.is_empty() => metadata.ecn = Ecn::from_bits(data[0]),
                (IPPROTO_IPV6, IPV6_TCLASS) if data.len() >= 4 => {
                    let class = c_int::from_ne_bytes(array(data));
                    metadata.ecn = u8::try_from(class & 0b11).ok().and_then(Ecn::from_bits);
                }
                (IPPROTO_IP, IP_PKTINFO) if data.len() >= 12 => {
                    metadata.destination = Some(ScopedIp::V4(Ipv4Addr::from(array::<4>(&data[8..12]))));
                }
                // `struct in6_pktinfo`: the address, then the index of the interface that took the
                // datagram. A dual-stack socket of macOS gives an IPv4 datagram here, at its
                // IPv4-mapped address.
                (IPPROTO_IPV6, IPV6_PKTINFO) if data.len() >= 20 => {
                    let index = u32::from_ne_bytes(array(&data[16..20]));
                    metadata.destination = Some(ScopedIp::arrived(Ipv6Addr::from(array::<16>(data)), index));
                }
                _ => {}
            }
        }
        metadata
    }

    /// Extract the first and last send IDs and the copy flag from a Linux error queue notice.
    /// Both ends belong to the range. The range can wrap through zero.
    #[cfg(linux_kernel)]
    #[must_use]
    pub fn zero_copy_notice(&self, len: usize) -> Option<(u32, u32, bool)> {
        // Linux 6.1, include/uapi/linux/{in,in6,errqueue}.h. The first 16 bytes of
        // sock_extended_err precede any offender address.
        const IP_RECVERR: c_int = 11;
        const IPV6_RECVERR: c_int = 25;
        const SO_EE_ORIGIN_ZEROCOPY: u8 = 5;
        const SO_EE_CODE_ZEROCOPY_COPIED: u8 = 1;
        self.messages(len).find_map(|(level, kind, data)| {
            if !matches!((level, kind), (IPPROTO_IP, IP_RECVERR) | (IPPROTO_IPV6, IPV6_RECVERR))
                || data.len() < 16
                || u32::from_ne_bytes(array(data)) != 0
                || data[4] != SO_EE_ORIGIN_ZEROCOPY
            {
                return None;
            }
            Some((
                u32::from_ne_bytes(array(&data[8..12])),
                u32::from_ne_bytes(array(&data[12..16])),
                data[6] & SO_EE_CODE_ZEROCOPY_COPIED != 0,
            ))
        })
    }

    /// Writes the control message of a kernel TLS send: the content type of its records. Gives its
    /// length, for `msg_controllen`.
    #[cfg(all(linux_kernel, feature = "ktls"))]
    pub fn encode_record_type(&mut self, content_type: u8) -> usize {
        self.push(0, SOL_TLS, TLS_SET_RECORD_TYPE, &[content_type])
    }

    /// Reads the content type of a received kernel TLS record from the first `len` bytes, or
    /// `None` when they have no such message.
    #[cfg(all(linux_kernel, feature = "ktls"))]
    #[must_use]
    pub fn decode_record_type(&self, len: usize) -> Option<u8> {
        self.messages(len)
            .find(|&(level, kind, data)| level == SOL_TLS && kind == TLS_GET_RECORD_TYPE && !data.is_empty())
            .map(|(_, _, data)| data[0])
    }

    /// The level, the type, and the data of each complete message in the first `len` bytes, in
    /// order. The walk ends at a message that is not complete.
    fn messages(&self, len: usize) -> impl Iterator<Item = (c_int, c_int, &[u8])> {
        let end = len.min(Self::LEN);
        let mut start = 0;
        core::iter::from_fn(move || {
            if start + CMSG_HEADER > end {
                return None;
            }
            let message_len = length(&self.bytes[start..start + LEN_SIZE]);
            let stop = start
                .checked_add(message_len)
                .filter(|&stop| message_len >= CMSG_HEADER && stop <= end)?;
            let level = c_int::from_ne_bytes(array(&self.bytes[start + LEN_SIZE..start + LEN_SIZE + 4]));
            let kind = c_int::from_ne_bytes(array(&self.bytes[start + LEN_SIZE + 4..start + CMSG_HEADER]));
            let data = &self.bytes[start + CMSG_HEADER..stop];
            start += aligned(message_len);
            Some((level, kind, data))
        })
    }

    /// Writes one control message at `start`, and gives the start of the next one.
    fn push(&mut self, start: usize, level: c_int, kind: c_int, data: &[u8]) -> usize {
        let message_len = CMSG_HEADER + data.len();
        put_length(&mut self.bytes[start..start + LEN_SIZE], message_len);
        self.bytes[start + LEN_SIZE..start + LEN_SIZE + 4].copy_from_slice(&level.to_ne_bytes());
        self.bytes[start + LEN_SIZE + 4..start + CMSG_HEADER].copy_from_slice(&kind.to_ne_bytes());
        self.bytes[start + CMSG_HEADER..start + message_len].copy_from_slice(data);
        start + aligned(message_len)
    }
}

impl Default for Control {
    fn default() -> Self {
        Self::new()
    }
}

/// `CMSG_ALIGN`: the length rounded up to a multiple of [`LEN_SIZE`].
const fn aligned(len: usize) -> usize {
    len.next_multiple_of(LEN_SIZE)
}

/// Reads `cmsg_len`.
#[cfg(linux_kernel)]
fn length(field: &[u8]) -> usize {
    usize::from_ne_bytes(array(field))
}

/// Reads `cmsg_len`.
#[cfg(target_vendor = "apple")]
fn length(field: &[u8]) -> usize {
    usize::try_from(u32::from_ne_bytes(array(field))).unwrap_or(usize::MAX)
}

/// Writes `cmsg_len`.
#[cfg(linux_kernel)]
fn put_length(field: &mut [u8], len: usize) {
    field.copy_from_slice(&len.to_ne_bytes());
}

/// Writes `cmsg_len`. Each message of this crate is shorter than [`Control::LEN`].
#[cfg(target_vendor = "apple")]
fn put_length(field: &mut [u8], len: usize) {
    field.copy_from_slice(&u32::try_from(len).unwrap_or(u32::MAX).to_ne_bytes());
}

/// The first `N` bytes of `bytes`, which has at least `N`.
fn array<const N: usize>(bytes: &[u8]) -> [u8; N] {
    let mut array = [0; N];
    array.copy_from_slice(&bytes[..N]);
    array
}

const _: () = {
    // The largest encoding: a segment size, an ECN codepoint in each family, and IPv6 packet
    // information.
    assert!(aligned(CMSG_HEADER + 2) + 2 * aligned(CMSG_HEADER + 4) + aligned(CMSG_HEADER + 20) <= Control::LEN);
};
