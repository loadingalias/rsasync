//! Short TCP connections with two pending release notices each. A dropped release leaves the
//! payload charge with the driver. Read the budget before the peers read and before teardown.

use core::future::poll_fn;
use core::num::NonZeroU64;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::io::Write as _;
use std::time::Instant;

use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::capacity::{Budget, Permit};
use rsasync::clock::NativeClock;
use rsasync::driver::{Backend, Config, Driver, Feature, TcpOptions};
use rsasync::time::{Deadline, Suspend};

type Result<T> = core::result::Result<T, Box<dyn core::error::Error>>;

const FILL: usize = 128 << 10;
const BYTES: usize = 4096;
const DRAIN: Duration = Duration::from_secs(2);
const TIMEOUT: Duration = Duration::from_secs(6);

struct Page {
    bytes: [u8; BYTES],
    _charge: Permit,
}

impl AsRef<[u8]> for Page {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

fn drive<F: Future>(driver: &mut Driver, future: F) -> Result<F::Output> {
    let clock = NativeClock::new(Suspend::Pauses)?;
    let stop = Deadline::at(clock.now().checked_add(TIMEOUT)?);
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        let turn = driver.turn()?;
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return Ok(output);
        }
        if stop.is_reached(clock.now())? {
            return Err("the driver did not finish before the time limit".into());
        }
        if !turn.more() {
            driver.wait_until(turn.deadline().unwrap_or(stop), clock)?;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Peer {
    Reads,
    Stalls,
}

fn batch(count: u32, peer: Peer) -> Result<()> {
    let config = Config::new()
        .backend(Backend::IoUring)
        .require(Feature::ZeroCopySend)
        .drain_limit(DRAIN, Suspend::Pauses);
    let mut driver = Driver::new(config)?;
    let bind = driver.bind(
        ([127, 0, 0, 1], 0).into(),
        TcpOptions {
            receive_buffer: Some(1),
            ..TcpOptions::default()
        },
    )?;
    let mut listener = drive(&mut driver, bind)???;
    let charge = Lease::owner_layout::<Page>().size() as u64;
    let budget = Budget::new(NonZeroU64::try_from(2 * u64::from(count) * charge)?);
    let mut peers = Vec::with_capacity(count as usize);
    let mut total = Duration::ZERO;
    let mut longest = Duration::ZERO;
    for _ in 0..count {
        let connect = driver.connect(
            listener.local_addr(),
            TcpOptions {
                send_buffer: Some(256 << 10),
                ..TcpOptions::default()
            },
        )?;
        let accept = driver.accept(&mut listener)?;
        peers.push(drive(&mut driver, accept)???.0);
        let mut stream = drive(&mut driver, connect)???;
        let fill = driver.send(&mut stream, Lease::from(vec![0; FILL]))?;
        assert_eq!(drive(&mut driver, fill)??.0?, FILL);
        for marker in [1, 2] {
            let page = Page {
                bytes: [marker; BYTES],
                _charge: budget.reserve(charge)?,
            };
            let lease = Lease::from_owner(page, BYTES)?;
            let (send, release) = driver.send_zero_copy(&mut stream, lease)?;
            drop(release);
            assert_eq!(drive(&mut driver, send)???, BYTES);
        }
        let start = Instant::now();
        let close = driver.close(stream)?;
        drive(&mut driver, close)??;
        let elapsed = start.elapsed();
        total += elapsed;
        longest = longest.max(elapsed);
    }
    let start = Instant::now();
    let retained = budget.bound() - budget.available();
    assert_eq!(retained, budget.bound(), "a lease returned before the peer read");
    assert!(driver.turn()?.deadline().is_some(), "no drain deadline");
    if peer == Peer::Reads {
        let mut expected = vec![0; FILL];
        expected.extend([1; BYTES]);
        expected.extend([2; BYTES]);
        for stream in &mut peers {
            let mut rest = expected.as_slice();
            loop {
                let receive = driver.recv(stream, Backing::from(Vec::with_capacity(65536)))?;
                let (read, data) = drive(&mut driver, receive)??;
                if read? == 0 {
                    assert!(rest.is_empty(), "the peer saw an early end");
                    break;
                }
                rest = rest
                    .strip_prefix(data.bytes())
                    .ok_or("the peer received different bytes")?;
            }
        }
    }
    drive(
        &mut driver,
        poll_fn(|_| {
            if budget.available() == budget.bound() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }),
    )?;
    let drain = start.elapsed();
    let report = driver.teardown()?;
    assert_eq!(report.detached(), count);
    assert_eq!(report.resets(), if peer == Peer::Reads { 0 } else { count });
    writeln!(
        std::io::stdout(),
        "peer={peer:?} detached={} resets={} payload_bytes={} retained_bytes={retained} close_total_ns={} close_max_ns={} drain_ns={}",
        report.detached(),
        report.resets(),
        count as usize * 2 * BYTES,
        total.as_nanos(),
        longest.as_nanos(),
        drain.as_nanos()
    )?;
    Ok(())
}

pub(super) fn run() -> Result<()> {
    for peer in [Peer::Reads, Peer::Stalls] {
        for count in [1, 32] {
            batch(count, peer)?;
        }
    }
    Ok(())
}
