//! One socket per task. A separate process sends each flow on a fixed schedule.
//! Both ends derive the payload and its due time from the same sequence number.

use core::alloc::Layout;
use core::future::poll_fn;
use core::net::{Ipv4Addr, SocketAddr};
use core::num::{NonZeroU32, NonZeroU64};
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::fs::File;
use std::io::{self, Read as _, Write as _};
use std::net::UdpSocket;
use std::os::fd::AsFd as _;
use std::sync::mpsc;

use rsasync::buffer::{Backing, Buffer as _, BufferMut as _, Pool};
use rsasync::capacity::Budget;
use rsasync::clock::NativeClock;
use rsasync::driver::{Arrivals, Backend, Config, Shot, UdpOptions};
use rsasync::runtime::{self, Placement, ReceiveBuffers, Runtime, Selection, WorkerId};
use rsasync::time::{Deadline, Instant, Suspend};
use rsasync::udp::{self, Ecn, Received, Transmit};
use rsasync::{local, movable, task};

use crate::histogram::Histogram;
use crate::value;

type Result<T> = core::result::Result<T, Box<dyn core::error::Error + Send + Sync>>;

const SEGMENT: usize = 1200;
const BURST: usize = 32;
const LINKED: usize = 16;
const SECOND: u64 = 1_000_000_000;
const READY: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Burst {
    One,
    Separate,
    Gro,
}

#[derive(Clone, Copy)]
struct Offer {
    burst: Burst,
    rate: u64,
    warmup: u64,
    window: u64,
    seed: u64,
    clock: NativeClock,
}

impl Offer {
    fn parse(args: &[String]) -> Result<Self> {
        let burst = match value::<String>(args, "burst")?.as_str() {
            "1" => Burst::One,
            "32" => Burst::Separate,
            "gro" => Burst::Gro,
            _ => return Err("use --burst 1, 32 or gro".into()),
        };
        let rate = value(args, "rate")?;
        let warmup = value(args, "warmup")?;
        let window = value(args, "window")?;
        // The largest offer has 70 million bursts. Its last index times SECOND fits in u64.
        if !(1..=2_000_000).contains(&rate) || warmup > 5 || !(1..=30).contains(&window) {
            return Err("use 1 to 2000000 bursts/s, 0 to 5 warmup seconds and 1 to 30 measured seconds".into());
        }
        Ok(Self {
            burst,
            rate,
            warmup,
            window,
            seed: value(args, "seed")?,
            clock: NativeClock::new(Suspend::Pauses)?,
        })
    }

    fn segments(self) -> u64 {
        if self.burst == Burst::One { 1 } else { BURST as u64 }
    }

    fn bursts(self) -> u64 {
        self.rate * (self.warmup + self.window)
    }

    fn due(self, start: u64, burst: u64) -> u64 {
        start + burst * SECOND / self.rate
    }

    fn now(self) -> u64 {
        self.clock.now().as_nanos()
    }
}

fn address(port: u16) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, port))
}

/// One flow per trace. The verified burst order gives the same index on both sides.
struct Trace {
    file: File,
    ns: Vec<[u8; 8]>,
}

impl Trace {
    fn open(path: &str, offer: Offer, stamps: usize) -> Result<Self> {
        const MAX_BURSTS: u64 = 2_000_000;
        let count = offer.rate * offer.window;
        if count > MAX_BURSTS || offer.burst == Burst::Separate {
            return Err("trace at most 2000000 measured bursts with --burst 1 or gro".into());
        }
        let len = usize::try_from(count)? * stamps;
        let mut ns = Vec::new();
        ns.try_reserve_exact(len)?;
        // Touch each page before the run. A page fault during a burst can change the tail.
        ns.resize(len, [0xff; 8]);
        core::hint::black_box(&ns);
        ns.clear();
        Ok(Self {
            file: File::create_new(path)?,
            ns,
        })
    }

    fn finish(mut self) -> Result<()> {
        self.file.write_all(self.ns.as_flattened())?;
        Ok(())
    }
}

/// The recorder pairs this socket with one receiver. Both use the host monotonic clock.
fn send(offer: Offer, mut trace: Option<Trace>) -> Result<()> {
    let socket = UdpSocket::bind(address(0))?;
    let mut output = io::stdout().lock();
    writeln!(output, "{}", socket.local_addr()?.port())?;
    let mut command = [0; 10];
    io::stdin().read_exact(&mut command)?;
    let (port, time) = command.split_at(2);
    let destination = address(u16::from_le_bytes(port.try_into()?));
    let start = u64::from_le_bytes(time.try_into()?);
    let now = offer.now();
    if start < now || Duration::from_nanos(start - now) > READY || start.checked_add(36 * SECOND).is_none() {
        return Err("invalid UDP start time".into());
    }
    let mut payload = vec![0_u8; SEGMENT * usize::try_from(offer.segments())?];
    let mut early = Histogram::default();
    let mut late = Histogram::default();
    let warm = offer.rate * offer.warmup;
    for burst in 0..offer.bursts() {
        let first = burst * offer.segments();
        for (index, packet) in payload.as_chunks_mut::<SEGMENT>().0.iter_mut().enumerate() {
            let word = (offer.seed ^ (first + index as u64)).to_le_bytes();
            packet.as_chunks_mut::<8>().0.fill(word);
        }
        let due = offer.due(start, burst);
        let left = due.saturating_sub(offer.now());
        if left > 200_000 {
            std::thread::sleep(Duration::from_nanos(left - 100_000));
        }
        while offer.now() < due {
            core::hint::spin_loop();
        }
        let tx = Transmit {
            contents: &payload,
            destination: Some(destination),
            segment_size: (offer.burst == Burst::Gro).then_some(1200),
            ecn: Some(Ecn::Ect0),
            source: None,
        };
        let before = trace.as_ref().map(|_| offer.now());
        let sent = if offer.burst == Burst::Separate {
            let batch: [_; BURST] = core::array::from_fn(|i| Transmit {
                contents: &payload[i * SEGMENT..(i + 1) * SEGMENT],
                ..tx
            });
            udp::send_batch(socket.as_fd(), &batch)?
        } else {
            udp::send(socket.as_fd(), &tx)?
        };
        let returned = offer.now();
        if sent as u64 != offer.segments() {
            return Err(format!("burst {burst} sent only {sent} datagrams").into());
        }
        if burst >= warm {
            let lag = returned - due;
            if let (Some(trace), Some(before)) = (&mut trace, before) {
                trace.ns.extend([before.to_le_bytes(), returned.to_le_bytes()]);
            }
            if 2 * (burst - warm) < offer.rate * offer.window {
                early.record(lag);
            } else {
                late.record(lag);
            }
        }
    }
    if let Some(trace) = trace {
        trace.finish()?;
    }
    writeln!(
        output,
        r#"{{"sent":{},"lag_p99_ns_by_half":[{},{}],"lag_max_ns":{}}}"#,
        offer.bursts() * offer.segments(),
        early.percentile(99, 100),
        late.percentile(99, 100),
        early.max().max(late.max())
    )?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Batch,
    Multi,
    MultiBatch,
    Single,
    Caller,
    MovableSelected,
    MovableCaller,
}

impl Mode {
    fn movable(self) -> bool {
        matches!(self, Self::MovableSelected | Self::MovableCaller)
    }

    fn caller(self) -> bool {
        matches!(self, Self::Caller | Self::MovableCaller)
    }

    fn batch(self) -> bool {
        matches!(self, Self::Batch | Self::MultiBatch)
    }

    fn multishot(self) -> bool {
        matches!(self, Self::Multi | Self::MultiBatch)
    }
}

#[derive(Clone, Copy)]
struct Plan {
    offer: Offer,
    mode: Mode,
    slot: Layout,
    slots: NonZeroU32,
    stall: Option<(Duration, NonZeroU64)>,
}

impl Plan {
    fn parse(offer: Offer, args: &[String]) -> Result<Self> {
        let mode = match value::<String>(args, "mode")?.as_str() {
            "batch" => Mode::Batch,
            "multi" => Mode::Multi,
            "multi-batch" => Mode::MultiBatch,
            "single" => Mode::Single,
            "caller" => Mode::Caller,
            "movable-selected" => Mode::MovableSelected,
            "movable-caller" => Mode::MovableCaller,
            _ => return Err("unknown UDP receive mode".into()),
        };
        let bytes: usize = value(args, "slot-bytes")?;
        let slots: NonZeroU32 = value(args, "slots")?;
        let payload = if offer.burst == Burst::Gro { 65536 } else { 4096 };
        let prefix = if mode.multishot() { 192 } else { 0 };
        if !(payload + prefix..=131072).contains(&bytes) || !(16..=2048).contains(&slots.get()) {
            return Err("invalid UDP slot size or count".into());
        }
        let stall = if args.iter().any(|v| v == "--stall") {
            let text = value::<String>(args, "stall")?;
            let (micros, every) = text.split_once(':').ok_or("use --stall MICROS:EVERY")?;
            let micros = micros.parse()?;
            if !mode.movable() || !(1..=100_000).contains(&micros) {
                return Err("a stall needs movable tasks and 1 to 100000 microseconds".into());
            }
            Some((Duration::from_micros(micros), every.parse()?))
        } else {
            None
        };
        Ok(Self {
            offer,
            mode,
            slots,
            slot: Layout::from_size_align(bytes, 64)?,
            stall,
        })
    }
}

#[derive(Default)]
struct Counts {
    verified: u64,
    segments: [u64; BURST],
    latency: Histogram,
    ended: u64,
    stalls: u64,
    trace: Option<Trace>,
}

struct Flow {
    plan: Plan,
    peer: SocketAddr,
    start: u64,
    counts: Counts,
    ready: mpsc::SyncSender<u16>,
    budget: Budget,
}

impl Flow {
    fn options(&self) -> UdpOptions {
        UdpOptions {
            metadata: true,
            gro: self.plan.offer.burst == Burst::Gro,
            receive_buffer: Some(4 << 20),
            ..UdpOptions::default()
        }
    }

    fn expected(&self) -> u64 {
        self.plan.offer.bursts() * self.plan.offer.segments()
    }

    fn accept(&mut self, facts: Received, bytes: &[u8]) -> Result<()> {
        let offer = self.plan.offer;
        let n = bytes.len() / SEGMENT;
        if facts.truncated
            || facts.len != bytes.len()
            || facts.source != self.peer
            || facts.metadata.destination != Some(self.peer.into())
            || facts.metadata.ecn != Some(Ecn::Ect0)
            || !(1..=BURST).contains(&n)
            || bytes.len() != n * SEGMENT
            || facts.metadata.segment_size != (n > 1).then_some(SEGMENT)
            || (n > 1 && offer.burst != Burst::Gro)
        {
            return Err(format!(
                "invalid receive at segment {}: {facts:?}, {} bytes",
                self.counts.verified,
                bytes.len()
            )
            .into());
        }
        let first = self.counts.verified;
        if first + n as u64 > self.expected() {
            return Err("extra UDP segments".into());
        }
        for (offset, packet) in bytes.as_chunks::<SEGMENT>().0.iter().enumerate() {
            let index = first + offset as u64;
            let word = (offer.seed ^ index).to_le_bytes();
            if let Some(&seen) = packet.as_chunks::<8>().0.iter().find(|&&seen| seen != word) {
                let came = offer.seed ^ u64::from_le_bytes(seen);
                return Err(format!("UDP segment {came} came in place of {index}").into());
            }
        }
        let end = offer.now();
        if let Some(trace) = &mut self.counts.trace {
            if n as u64 != offer.segments() {
                return Err("UDP trace needs one complete burst per receive".into());
            }
            if first >= offer.warmup * offer.rate * offer.segments() {
                trace.ns.push(end.to_le_bytes());
            }
        }
        // A coalesced receive can straddle two offers and the end of warmup.
        let mut index = first;
        let limit = first + n as u64;
        while index < limit {
            let burst = index / offer.segments();
            let last = limit.min((burst + 1) * offer.segments());
            let due = offer.due(self.start, burst);
            let latency = end.checked_sub(due).ok_or("UDP receive before the scheduled send")?;
            if burst >= offer.warmup * offer.rate {
                for _ in index..last {
                    self.counts.latency.record(latency);
                }
            }
            index = last;
        }
        self.counts.verified = limit;
        self.counts.segments[n - 1] += 1;
        if let Some((hold, every)) = self.plan.stall
            && self.counts.verified / every != first / every
        {
            self.counts.stalls += 1;
            let until = offer.clock.now().checked_add(hold)?;
            while offer.now() < until.as_nanos() {
                core::hint::spin_loop();
            }
        }
        Ok(())
    }

    async fn batch(&mut self, socket: &mut local::UdpSocket) -> Result<()> {
        let mut batch = Arrivals::with_capacity(LINKED);
        while self.counts.verified < self.expected() {
            let (count, mut returned) = socket.recv_batch(batch).map_err(|err| err.to_string())?.await?;
            let count = count?;
            if count == 0 || count != returned.len() {
                return Err("incorrect UDP batch length".into());
            }
            for (buffer, facts) in returned.drain() {
                self.accept(facts, buffer.bytes())?;
            }
            batch = returned;
        }
        Ok(())
    }

    async fn poll_socket(
        &mut self,
        mut receive: impl FnMut(&mut core::task::Context<'_>, &mut Option<Backing>) -> Poll<Result<(Received, Backing)>>,
    ) -> Result<()> {
        let mut pool = if self.plan.mode.caller() {
            Some(Pool::new(&self.budget, NonZeroU32::MIN, self.plan.slot)?)
        } else {
            None
        };
        let mut spare = pool.as_mut().map(Pool::acquire).transpose()?;
        while self.counts.verified < self.expected() {
            let (received, mut buffer) = poll_fn(|cx| receive(cx, &mut spare)).await?;
            self.accept(received, buffer.bytes())?;
            if pool.is_some() {
                buffer.truncate(0);
                spare = Some(buffer);
            }
        }
        Ok(())
    }

    async fn local(&mut self) -> Result<()> {
        let mut socket = local::UdpSocket::bind(address(0), self.options())?.await??;
        self.ready.send(socket.local_addr().port())?;
        if self.plan.mode.batch() {
            self.batch(&mut socket).await?;
        } else if self.plan.mode.caller() {
            self.poll_socket(|cx, spare| {
                let (result, buffer) = core::task::ready!(socket.poll_recv_from(cx, spare))?;
                Poll::Ready(Ok((result?, buffer)))
            })
            .await?;
        } else {
            self.poll_socket(|cx, _| Poll::Ready(Ok(core::task::ready!(socket.poll_recv_selected_from(cx))??)))
                .await?;
        }
        socket.close().map_err(|err| err.to_string())?.await?;
        Ok(())
    }

    async fn movable(&mut self) -> Result<()> {
        let mut socket = movable::UdpSocket::bind(address(0), self.options())?.await??;
        self.ready.send(socket.local_addr().port())?;
        if self.plan.mode.caller() {
            self.poll_socket(|cx, spare| {
                let (result, buffer) = core::task::ready!(socket.poll_recv_from(cx, spare))?;
                Poll::Ready(Ok((result?, buffer)))
            })
            .await?;
        } else {
            self.poll_socket(|cx, _| Poll::Ready(Ok(core::task::ready!(socket.poll_recv_selected_from(cx))??)))
                .await?;
        }
        socket.close().map_err(|err| err.to_string())?.await?;
        Ok(())
    }
}

/// A missing last packet must end the observation, even if no more packets arrive.
async fn bounded(mut flow: Flow, run: impl AsyncFnOnce(&mut Flow) -> Result<()>) -> Result<Counts> {
    let offer = flow.plan.offer;
    let end = Instant::new(offer.clock.domain(), flow.start)
        .checked_add(Duration::from_secs(offer.warmup + offer.window + 3))?;
    let mut timer = pin!(task::timer(Deadline::at(end))?);
    let result = {
        let mut work = pin!(run(&mut flow));
        poll_fn(|cx| {
            if timer.as_mut().poll(cx).is_ready() {
                Poll::Ready(None)
            } else {
                work.as_mut().poll(cx).map(Some)
            }
        })
        .await
    };
    result.ok_or_else(|| {
        format!(
            "UDP deadline after {} of {} segments",
            flow.counts.verified,
            flow.expected()
        )
    })??;
    flow.counts.ended = offer.now();
    Ok(flow.counts)
}

fn receive(plan: Plan, peers: &str, mut trace: Option<Trace>) -> Result<()> {
    let ports = peers
        .split(',')
        .take(9)
        .map(str::parse::<u16>)
        .collect::<core::result::Result<Vec<_>, _>>()?;
    if !matches!(ports.len(), 1 | 8) || ports.contains(&0) {
        return Err("use one or eight nonzero UDP peer ports".into());
    }
    if trace.is_some() && ports.len() != 1 {
        return Err("trace one UDP flow at a time".into());
    }
    let workers = u32::try_from(ports.len())?;
    let shot = if plan.mode.multishot() {
        Shot::Multi
    } else {
        Shot::Single
    };
    let (backend, selection) = if cfg!(target_os = "linux") {
        (Backend::IoUring, Selection::Strict)
    } else {
        (Backend::Kqueue, Selection::Permissive)
    };
    let budget = Budget::try_new(NonZeroU64::new(runtime::DEFAULT_BUDGET).ok_or("budget")?)?;
    let mut builder = Runtime::builder()
        .budget(budget.clone())
        .driver(Config::new().backend(backend).datagram_receives(shot))
        .placement(Placement::Dedicated, selection)
        .receive_buffers(Some(ReceiveBuffers::new(plan.slots, plan.slot)));
    builder = if plan.mode.movable() {
        builder.movable_workers(workers)
    } else {
        builder.local_workers(workers)
    };
    let runtime = builder.build().map_err(|err| format!("UDP runtime: {err:?}"))?;
    for worker in runtime.report().workers() {
        if worker.driver().backend() != backend || worker.driver().datagram_receives() != shot {
            return Err(format!("wrong UDP backend or receive mode: {:?}", worker.driver()).into());
        }
    }
    let mut handle = runtime.handle().map_err(|err| format!("UDP handle: {err:?}"))?;
    let mut output = io::stdout().lock();
    let mut input = io::stdin().lock();
    let charged = || budget.bound() - budget.available();
    writeln!(
        output,
        r#"{{"backend":"{backend:?}","shot":"{shot:?}","charged_bytes":{}}}"#,
        charged()
    )?;
    let mut command = [0];
    input.read_exact(&mut command)?;
    let mut tasks = Vec::with_capacity(ports.len());
    let mut bound = Vec::with_capacity(ports.len());
    let start = plan.offer.clock.now().checked_add(Duration::from_secs(1))?.as_nanos();
    for (index, port) in ports.into_iter().enumerate() {
        let (ready, listener) = mpsc::sync_channel(1);
        let flow = Flow {
            plan,
            peer: address(port),
            start,
            counts: Counts {
                trace: trace.take(),
                ..Counts::default()
            },
            ready,
            budget: budget.clone(),
        };
        let task = if plan.mode.movable() {
            handle
                .spawn_movable(bounded(flow, Flow::movable))
                .map_err(|err| format!("movable: {:?}", err.reason()))?
        } else {
            handle
                .spawn_on(WorkerId::new(u32::try_from(index)?), move || bounded(flow, Flow::local))
                .map_err(|err| format!("local: {:?}", err.reason()))?
        };
        tasks.push(task);
        bound.push(listener);
    }
    let mut addresses = Vec::with_capacity(bound.len());
    for listener in bound {
        addresses.push(listener.recv_timeout(READY)?);
    }
    writeln!(output, r#"{{"ports":{addresses:?},"start_ns":{start}}}"#)?;
    input.read_exact(&mut command)?;
    writeln!(output, "{}", charged())?;
    let mut total = Counts::default();
    for task in tasks {
        let task::Outcome::Completed(result) = task.join_blocking() else {
            return Err("UDP task failed".into());
        };
        let sample = result?;
        if let Some(trace) = sample.trace {
            trace.finish()?;
        }
        total.verified += sample.verified;
        total.latency.merge(&sample.latency);
        total.stalls += sample.stalls;
        total.ended = total.ended.max(sample.ended);
        for (count, n) in total.segments.iter_mut().zip(sample.segments) {
            *count += n;
        }
    }
    let drain = total.ended.saturating_sub(plan.offer.due(start, plan.offer.bursts()));
    writeln!(
        output,
        r#"{{"verified":{},"measured":{},"completions":{:?},"stalls":{},"drain_ns":{drain},"charged_bytes":{},"p99":{},"p999":{}}}"#,
        total.verified,
        total.latency.total(),
        total.segments,
        total.stalls,
        charged(),
        total.latency.percentile(99, 100),
        total.latency.percentile(999, 1000)
    )?;
    input.read_exact(&mut command)?;
    drop(handle);
    let shutdown = runtime.shutdown();
    if shutdown.expired()
        || shutdown.workers().iter().any(|worker| {
            worker.debt() != 0 || worker.cancelled() != 0 || *worker.outcome() != runtime::Outcome::Joined
        })
    {
        return Err(format!("UDP workers did not drain: {shutdown:?}").into());
    }
    Ok(())
}

pub(crate) fn run(args: &[String]) -> Result<()> {
    let (role, args) = args.split_first().ok_or("use udp send or udp receive")?;
    let offer = Offer::parse(args)?;
    let trace = |stamps| {
        args.iter()
            .any(|v| v == "--trace")
            .then(|| Trace::open(&value::<String>(args, "trace")?, offer, stamps))
            .transpose()
    };
    match role.as_str() {
        "send" => send(offer, trace(2)?),
        "receive" => receive(Plan::parse(offer, args)?, &value::<String>(args, "peers")?, trace(1)?),
        _ => Err("use udp send or udp receive".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn udp_probe_rejects_a_corrupt_or_replayed_segment_and_a_lost_gro_boundary() {
        let peer = address(5555);
        let mut flow = Flow {
            plan: Plan {
                offer: Offer {
                    clock: NativeClock::new(Suspend::Pauses).unwrap(),
                    seed: 0,
                    burst: Burst::Gro,
                    rate: 1,
                    window: 1,
                    warmup: 0,
                },
                mode: Mode::Single,
                slots: NonZeroU32::MIN,
                slot: Layout::new::<[u8; 65536]>(),
                stall: None,
            },
            peer,
            start: 0,
            counts: Counts::default(),
            ready: mpsc::sync_channel(1).0,
            budget: Budget::new(NonZeroU64::MIN),
        };
        let mut bytes = [0; 2400];
        for word in bytes[1200..].as_chunks_mut::<8>().0 {
            word[0] = 1;
        }
        let received = Received {
            len: bytes.len(),
            source: peer,
            truncated: false,
            metadata: udp::Metadata {
                destination: Some(udp::ScopedIp::V4(Ipv4Addr::LOCALHOST)),
                segment_size: Some(1200),
                ecn: Some(Ecn::Ect0),
            },
        };
        let mut lost = received;
        lost.metadata.segment_size = None;
        assert!(flow.accept(lost, &bytes).is_err());
        bytes[2399] = 7;
        assert!(flow.accept(received, &bytes).is_err());
        bytes[2399] = 0;
        flow.accept(received, &bytes).unwrap();
        assert!(flow.accept(received, &bytes).is_err());
        assert_eq!(flow.counts.latency.total(), 2);
    }
}
