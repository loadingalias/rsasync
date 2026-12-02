//! Tests of the NTP exchange and of its publisher.

use alloc::vec::Vec;
use core::time::Duration;

use super::super::model::Sample;
use super::super::ntp::{self, Server};
use super::super::{
    ChaCha20Rng, Check, Confirmation, Mark, OpenError, Publisher, PublisherSettings, ReplyError, SampleError, sys,
};
use super::ModelFile;
use crate::clock::RawClock;
use crate::time::ReadingSource;

/// The NTP time of the POSIX time 1_800_000_000.25 s: era 0, with a fraction of a quarter.
const SERVER_TIME: u64 = ((1_800_000_000 + 2_208_988_800) << 32) | 0x4000_0000;

/// A valid reply to `request`: the server received it and sent the reply at [`SERVER_TIME`], with a
/// root delay of 31.25 ms and a root dispersion of 3.90625 ms.
fn reply(request: &[u8; 48]) -> [u8; 48] {
    let mut reply = [0; 48];
    // Leap indicator 0, version 4, mode 4, stratum 2, the poll of the request (2^0 s), and a
    // precision of 2^-20 s: the order of RFC 5905, figure 8.
    reply[..4].copy_from_slice(&[0b00_100_100, 2, 0, (-20_i8).cast_unsigned()]);
    reply[4..8].copy_from_slice(&0x0800_u32.to_be_bytes());
    reply[8..12].copy_from_slice(&0x0100_u32.to_be_bytes());
    reply[24..32].copy_from_slice(&request[40..48]);
    reply[32..40].copy_from_slice(&SERVER_TIME.to_be_bytes());
    reply[40..48].copy_from_slice(&SERVER_TIME.to_be_bytes());
    reply
}

/// One sample from a local server that answers the request with `answer`, from its own address,
/// or from another one with `elsewhere`.
fn sample_of(answer: fn(&mut [u8; 48]), elsewhere: bool) -> Result<(Sample, u64), SampleError> {
    let server = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    server.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut client = Server::new(server.local_addr().unwrap(), ChaCha20Rng::from_seed([7; 32])).unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut request = [0; 48];
            let (_, from) = server.recv_from(&mut request).unwrap();
            let mut reply = reply(&request);
            answer(&mut reply);
            let other = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            (if elsewhere { &other } else { &server })
                .send_to(&reply, from)
                .unwrap();
        });
        client.sample(RawClock::new().unwrap(), 1)
    })
}

#[test]
fn an_ntp_reply_gives_a_sample_only_after_each_check_and_each_failure_gives_its_reason() {
    let (sample, error) = sample_of(|_| {}, false).unwrap();
    // The time of the server, and half the root delay plus the dispersion.
    assert_eq!(sample.reference, 1_800_000_000_250_000_000);
    assert_eq!(error, 15_625_000 + 3_906_250);
    // A change of the valid reply, and the reason of the exchange.
    type Case = (fn(&mut [u8; 48]), SampleError);
    let cases: [Case; 9] = [
        (|reply| reply[31] ^= 1, SampleError::Reply(ReplyError::Origin)),
        (|reply| reply[0] = 0b00_100_011, SampleError::Reply(ReplyError::Mode)),
        (|reply| reply[0] = 0b00_011_100, SampleError::Reply(ReplyError::Version)),
        (
            |reply| reply[0] = 0b11_100_100,
            SampleError::Reply(ReplyError::Unsynchronized),
        ),
        (|reply| reply[1] = 16, SampleError::Reply(ReplyError::Stratum)),
        (
            |reply| reply[1..16].copy_from_slice(b"\0\0\0\0\0\0\0\0\0\0\0RATE"),
            SampleError::Kiss(*b"RATE"),
        ),
        (|reply| reply[40..48].fill(0), SampleError::Reply(ReplyError::Time)),
        (
            |reply| reply[8..12].copy_from_slice(&0x0001_0000_u32.to_be_bytes()),
            SampleError::Reply(ReplyError::RootDistance),
        ),
        // The server says that it held the request 1 s, longer than the round trip on loopback.
        (
            |reply| reply[40..48].copy_from_slice(&(SERVER_TIME + (1 << 32)).to_be_bytes()),
            SampleError::Reply(ReplyError::Time),
        ),
    ];
    for (number, (answer, reason)) in cases.into_iter().enumerate() {
        assert_eq!(sample_of(answer, false).unwrap_err(), reason, "case {number}");
    }
    // The kernel drops a reply from another address, so the exchange waits until its timeout.
    assert_eq!(sample_of(|_| {}, true).unwrap_err(), SampleError::Timeout);
}

#[test]
fn the_bracket_of_an_ntp_sample_is_half_the_round_trip_plus_the_precision_of_the_server() {
    let mut reply = reply(&[0; 48]);
    reply[24..32].copy_from_slice(&1_u64.to_be_bytes());
    // A round trip of 1 µs, and a server that did not hold the request.
    let (sample, _) = ntp::check(&reply, 1, 1_000, 2_000, 1_800_000_000).unwrap();
    // 500 ns, plus 2^-20 s rounded up to 954 ns, plus a few ns of rounding. The poll (2^0 s)
    // would add 1 s.
    assert!(
        (500 + 954..500 + 954 + 8).contains(&sample.half),
        "half {} ns",
        sample.half
    );
}

#[test]
fn an_ntp_time_takes_the_era_nearest_to_the_system_clock() {
    // 2040-01-01, POSIX 2_208_988_800 s, is in NTP era 1: 4_417_977_600 s less 2^32.
    let era_one = (4_417_977_600_u64 - (1 << 32)) << 32 | 0x8000_0000;
    let mut reply = reply(&[0; 48]);
    reply[24..32].copy_from_slice(&1_u64.to_be_bytes());
    reply[32..40].copy_from_slice(&era_one.to_be_bytes());
    reply[40..48].copy_from_slice(&era_one.to_be_bytes());
    // A system clock in 2040 puts the time in era 1. A system clock in 1971, more than 68 years
    // before, puts it in era 0: in 1903, before the Unix epoch.
    let (sample, _) = ntp::check(&reply, 1, 1_000, 2_000, 2_208_988_800).unwrap();
    assert_eq!(sample.reference, 2_208_988_800_500_000_000);
    assert_eq!(
        ntp::check(&reply, 1, 1_000, 2_000, 31_536_000).unwrap_err(),
        SampleError::Reply(ReplyError::Time)
    );
}

#[test]
fn an_ntp_publisher_publishes_readings_with_the_error_that_its_server_gives() {
    let server = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    server.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let address = server.local_addr().unwrap();
    let (model_file, _mapping) = ModelFile::new("ntp", sys::boot().unwrap());
    let settings = PublisherSettings::ntp(1_000).reads(1, 20);
    let generator = || ChaCha20Rng::from_seed([9; 32]);
    // The server gives its error, and its time is UTC.
    assert_eq!(
        Publisher::ntp(
            address,
            &model_file.0,
            settings.reference_error(Duration::from_micros(1)),
            generator()
        )
        .unwrap_err(),
        OpenError::Settings
    );
    let mut publisher = Publisher::ntp(address, &model_file.0, settings, generator()).unwrap();
    let checks: Vec<_> = std::thread::scope(|scope| {
        // A server whose clock is the raw clock of this host, from a POSIX time of 1.8 * 10^9 s:
        // a reference with no step, which the civil clock of a test host does not promise. Its
        // fifth reply is a kiss.
        scope.spawn(|| {
            let raw = RawClock::new().unwrap();
            for number in 0..5 {
                let mut request = [0; 48];
                let (_, from) = server.recv_from(&mut request).unwrap();
                let now = 1_800_000_000_000_000_000 + raw.now().as_nanos();
                let time =
                    ((now / 1_000_000_000 + 2_208_988_800) << 32) | (((now % 1_000_000_000) << 32) / 1_000_000_000);
                let mut reply = reply(&request);
                reply[32..40].copy_from_slice(&time.to_be_bytes());
                reply[40..48].copy_from_slice(&time.to_be_bytes());
                if number == 4 {
                    reply[1..16].copy_from_slice(b"\0\0\0\0\0\0\0\0\0\0\0RATE");
                }
                server.send_to(&reply, from).unwrap();
            }
        });
        (0..5)
            .map(|_| {
                std::thread::sleep(publisher.next_sample());
                publisher.sample()
            })
            .collect()
    });
    assert_eq!(
        checks,
        [
            Ok(Check::Started),
            Ok(Check::Started),
            Ok(Check::Passed),
            Ok(Check::Passed),
            Err(SampleError::Kiss(*b"RATE")),
        ]
    );
    // The kiss doubled the interval of 50 ms, and the model file gives it to a pending reader.
    let clock = model_file.open().unwrap();
    assert_eq!(
        clock.confirm(Mark(u64::MAX)),
        Confirmation::Pending(Duration::from_millis(100))
    );
    let (reading, _) = clock.read();
    assert_eq!(reading.source(), ReadingSource::NtpServer);
    assert_eq!(
        reading.bound(),
        Some(reading.relative_bound().unwrap() + Duration::from_nanos(15_625_000 + 3_906_250))
    );
}
