//! One exchange with an NTP server (RFC 5905): a client request whose transmit time is a random
//! nonce, and the checks of its reply.

use core::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use core::time::Duration;
use std::io;
use std::net::UdpSocket;

use rscrypto::ChaCha20Rng;

use super::model::Sample;
use super::{ReplyError, SampleError};
use crate::clock::{PhysicalClock, RawClock};

/// The longest wait of one exchange for its reply.
pub(super) const TIMEOUT: Duration = Duration::from_millis(100);

/// The first part of that wait, in which the exchange spins on its reply. A sleeping thread puts
/// its wake in the bracket: 178 µs at the median on i7i.xlarge, whose deepest idle state has an
/// exit latency of 190 µs. A reply after it has a bracket that the model narrows anyway.
const SPIN: Duration = Duration::from_millis(1);

/// The most exchanges of one sample.
pub(super) const EXCHANGES_MAX: usize = 8;

/// The largest root distance of a reply, half its root delay plus its root dispersion, in
/// nanoseconds: `MAXDIST` of RFC 5905, 1 s.
const ROOT_DISTANCE_MAX: u64 = 1_000_000_000;

/// The seconds from the NTP epoch, 1900-01-01, to the Unix epoch.
const UNIX_EPOCH: i128 = 2_208_988_800;

/// The seconds of one NTP era: 2^32. Era 1 starts on 2036-02-07.
const ERA: i128 = 1 << 32;

/// The bytes of an NTP header with no extension field.
const LENGTH: usize = 48;

/// The first byte of a request: leap indicator 0, version 4, and mode 3, a client.
const REQUEST: u8 = 0b00_100_011;

/// One server, on a UDP socket that only the replies of that server reach.
#[derive(Debug)]
pub(super) struct Server {
    socket: UdpSocket,
    generator: ChaCha20Rng,
    civil: PhysicalClock,
}

impl Server {
    /// A socket connected to `address`, so the kernel drops each datagram of another address or
    /// port.
    pub(super) fn new(address: SocketAddr, generator: ChaCha20Rng) -> io::Result<Self> {
        let local: SocketAddr = match address {
            SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
            SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
        };
        let socket = UdpSocket::bind(local)?;
        socket.connect(address)?;
        let civil = PhysicalClock::new().map_err(|_| io::Error::from(io::ErrorKind::Unsupported))?;
        Ok(Self {
            socket,
            generator,
            civil,
        })
    }

    /// The narrowest sample of `exchanges` exchanges, with the error of the server against UTC in
    /// nanoseconds, or the failure of the last exchange. A kiss-o'-death reply ends the sample.
    pub(super) fn sample(&mut self, raw: RawClock, exchanges: usize) -> Result<(Sample, u64), SampleError> {
        let mut narrowest: Option<(Sample, u64)> = None;
        let mut failure = SampleError::Timeout;
        for _ in 0..exchanges {
            match self.exchange(raw) {
                Ok(found) => {
                    if narrowest.is_none_or(|(sample, _)| found.0.half < sample.half) {
                        narrowest = Some(found);
                    }
                }
                Err(kiss @ SampleError::Kiss(_)) => return Err(kiss),
                Err(error) => failure = error,
            }
        }
        narrowest.ok_or(failure)
    }

    /// One request and its reply. The wait spins for [`SPIN`], then sleeps. A reply to another
    /// request, for example a late reply to an earlier one, does not end the wait: the exchange
    /// waits for its own reply until [`TIMEOUT`], and then gives the reason of the last such reply.
    fn exchange(&mut self, raw: RawClock) -> Result<(Sample, u64), SampleError> {
        // A nonce of 0 would match a reply with no origin time.
        let nonce = self.generator.next_u64().max(1);
        let mut request = [0_u8; LENGTH];
        request[0] = REQUEST;
        request[40..].copy_from_slice(&nonce.to_be_bytes());
        let near = self.civil.read().estimate().as_secs();
        self.socket.set_nonblocking(true).map_err(refused)?;
        let sent = raw.now().as_nanos();
        self.socket.send(&request).map_err(refused)?;
        let after = |wait: Duration| sent.saturating_add(u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX));
        let (spin_end, deadline) = (after(SPIN), after(TIMEOUT));
        let mut spinning = true;
        let mut failure = SampleError::Timeout;
        // A longer reply has extension fields, which the check does not read.
        let mut reply = [0_u8; LENGTH];
        loop {
            let now = raw.now().as_nanos();
            if now >= deadline {
                return Err(failure);
            }
            if spinning && now >= spin_end {
                spinning = false;
                self.socket.set_nonblocking(false).map_err(refused)?;
            }
            if !spinning {
                self.socket
                    .set_read_timeout(Some(Duration::from_nanos(deadline - now)))
                    .map_err(refused)?;
            }
            let length = match self.socket.recv(&mut reply) {
                Ok(length) => length,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if spinning && error.kind() == io::ErrorKind::WouldBlock => {
                    core::hint::spin_loop();
                    continue;
                }
                Err(error) if matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {
                    return Err(failure);
                }
                Err(error) => return Err(refused(error)),
            };
            let received = raw.now().as_nanos();
            match check(&reply[..length], nonce, sent, received, near) {
                Err(error @ SampleError::Reply(ReplyError::Origin | ReplyError::Short)) => failure = error,
                result => return result,
            }
        }
    }
}

fn refused(error: io::Error) -> SampleError {
    SampleError::Refused(error.kind())
}

/// The sample of the reply `reply` to the request with the transmit time `nonce`, which the raw
/// clock sent at `sent`, and received the reply at `received`, with the error of the server against
/// UTC in nanoseconds. `near` is the civil time of the system in seconds since the Unix epoch, for
/// the era of each time of the server.
pub(super) fn check(
    reply: &[u8],
    nonce: u64,
    sent: u64,
    received: u64,
    near: u64,
) -> Result<(Sample, u64), SampleError> {
    let reply: &[u8; LENGTH] = reply.first_chunk().ok_or(SampleError::Reply(ReplyError::Short))?;
    let word = |at: usize| u64::from_be_bytes(*reply[at..].first_chunk().unwrap_or(&[0; 8]));
    let short = |at: usize| u64::from(u32::from_be_bytes(*reply[at..].first_chunk().unwrap_or(&[0; 4])));
    let reject = |error| Err(SampleError::Reply(error));
    // Only the server saw the nonce, so a reply with it is a reply of the server to this request.
    if word(24) != nonce {
        return reject(ReplyError::Origin);
    }
    let (leap, version, mode, stratum) = (reply[0] >> 6, (reply[0] >> 3) & 0b111, reply[0] & 0b111, reply[1]);
    if mode != 4 {
        return reject(ReplyError::Mode);
    }
    if version != 4 {
        return reject(ReplyError::Version);
    }
    if stratum == 0 {
        return Err(SampleError::Kiss(*reply[12..].first_chunk().unwrap_or(&[0; 4])));
    }
    if leap == 3 {
        return reject(ReplyError::Unsynchronized);
    }
    if stratum > 15 {
        return reject(ReplyError::Stratum);
    }
    // Each is in the NTP short format: seconds with 16 bits of fraction.
    let [delay, dispersion] = [short(4), short(8)].map(|value| (value * 1_000_000_000).div_ceil(1 << 16));
    let error = delay.div_ceil(2) + dispersion;
    if error > ROOT_DISTANCE_MAX {
        return reject(ReplyError::RootDistance);
    }
    let server = [word(32), word(40)].map(|time| (time != 0).then(|| posix(time, near)).flatten());
    let [Some(server_received), Some(server_sent)] = server else {
        return reject(ReplyError::Time);
    };
    // The precision, after the poll in byte 2, is the log2 of seconds, a signed byte: 2^precision
    // seconds, rounded up.
    let precision = reply[3].cast_signed();
    let precision = match u32::try_from(precision) {
        Ok(up) => 1_000_000_000_u64.saturating_mul(1 << up.min(63)),
        Err(_) => 1_000_000_000_u64.div_ceil(1 << precision.unsigned_abs().min(63)),
    };
    let sample = Sample::exchange(sent, server_received, server_sent, received, precision)
        .ok_or(SampleError::Reply(ReplyError::Time))?;
    Ok((sample, error))
}

/// The nanoseconds since the Unix epoch of the NTP timestamp `timestamp`, in the era nearest to
/// `near`, a time in seconds since the Unix epoch. `None` before the Unix epoch.
pub(super) fn posix(timestamp: u64, near: u64) -> Option<u64> {
    let seconds = i128::from(timestamp >> 32);
    let near = i128::from(near) + UNIX_EPOCH;
    // The seconds in the era of `near`, then in the era next to it when that one is nearer.
    let mut ntp = near - near.rem_euclid(ERA) + seconds;
    if ntp - near > ERA / 2 {
        ntp -= ERA;
    } else if near - ntp > ERA / 2 {
        ntp += ERA;
    }
    let posix = u64::try_from(ntp - UNIX_EPOCH).ok()?;
    // Below 2^62, so no overflow.
    let fraction = ((timestamp & 0xffff_ffff) * 1_000_000_000) >> 32;
    posix.checked_mul(1_000_000_000)?.checked_add(fraction)
}
