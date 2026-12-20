//! `probe send` sends one payload size to a sink on another host, as fast as one local worker can:
//! with a copy send, with a zero-copy send, or with a zero-copy send from the registered pool. It
//! prints one JSON line for its window. `probe sink` counts the bytes of each TCP connection and
//! holds a UDP socket that it never reads. `probe/run-send.sh` runs both on a pair of hosts.
//!
//! The sender keeps a fixed set of pages. A page goes again only after each release of its earlier
//! sends, so the pending releases bound the sends in flight, as a pool does for an application.

use core::net::{Ipv4Addr, SocketAddr};
use core::time::Duration;
use std::io::Read as _;
use std::time::Instant;

use rsasync::buffer::Lease;
use rsasync::driver::{Config, Datagram, TcpOptions, UdpOptions};
use rsasync::local::{TcpStream, UdpSocket};
use rsasync::runtime::Runtime;

use crate::value;

type Result<T> = core::result::Result<T, Box<dyn core::error::Error>>;

/// The bytes of one page, and the largest payload.
const PAGE: usize = 65_536;
/// The pages of the sender, which bound its sends in flight.
const PAGES: usize = 64;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Copy,
    #[cfg(target_os = "linux")]
    Plain,
    #[cfg(target_os = "linux")]
    Registered,
}

impl Mode {
    const fn name(self) -> &'static str {
        match self {
            Self::Copy => "copy",
            #[cfg(target_os = "linux")]
            Self::Plain => "plain",
            #[cfg(target_os = "linux")]
            Self::Registered => "registered",
        }
    }
}

struct Plan {
    target: SocketAddr,
    stream: bool,
    mode: Mode,
    bytes: usize,
    segment: Option<u16>,
    warmup: Duration,
    window: Duration,
}

impl Plan {
    fn parse(arguments: &[String]) -> Result<Self> {
        let stream = match value::<String>(arguments, "protocol")?.as_str() {
            "tcp" => true,
            "udp" => false,
            _ => return Err("use --protocol tcp or udp".into()),
        };
        let mode = match value::<String>(arguments, "mode")?.as_str() {
            "copy" => Mode::Copy,
            #[cfg(target_os = "linux")]
            "plain" => Mode::Plain,
            #[cfg(target_os = "linux")]
            "registered" => Mode::Registered,
            _ => return Err("use --mode copy, or on Linux plain or registered".into()),
        };
        let bytes: usize = value(arguments, "bytes")?;
        if bytes == 0 || bytes > PAGE {
            return Err(format!("--bytes is from 1 to {PAGE}").into());
        }
        let segment = value::<u16>(arguments, "segment").ok().filter(|&segment| segment > 0);
        Ok(Self {
            target: value(arguments, "target")?,
            stream,
            mode,
            bytes,
            segment,
            warmup: Duration::from_secs(value(arguments, "warmup")?),
            window: Duration::from_secs(value(arguments, "window")?),
        })
    }
}

/// The busy clock ticks and all clock ticks of the CPUs of the host, from `/proc/stat`. Other
/// systems give zeros: the comparison runs on Linux.
fn ticks() -> (u64, u64) {
    #[cfg(target_os = "linux")]
    if let Ok(stat) = std::fs::read_to_string("/proc/stat")
        && let Some(line) = stat.lines().next()
    {
        // user, nice, system, idle, iowait, irq, softirq, steal.
        let fields: Vec<u64> = line
            .split_whitespace()
            .skip(1)
            .take(8)
            .filter_map(|field| field.parse().ok())
            .collect();
        let all = fields.iter().fold(0_u64, |sum, &field| sum.saturating_add(field));
        let idle = fields
            .iter()
            .skip(3)
            .take(2)
            .fold(0_u64, |sum, &field| sum.saturating_add(field));
        return (all.saturating_sub(idle), all);
    }
    (0, 0)
}

/// The counts of one run. The window starts after the warm-up.
#[derive(Default)]
struct Record {
    /// The whole payloads and their bytes in the window.
    sends: u64,
    sent: u64,
    /// Each byte of the run, which the sink of a stream counts too.
    total: u64,
    /// The releases of the run that reported a copy, and those with no notice.
    copied: u64,
    unreported: u64,
    elapsed_ns: u128,
    busy_ticks: u64,
    all_ticks: u64,
}

struct Meter {
    warm: Instant,
    window: Duration,
    start: Option<(Instant, (u64, u64))>,
    record: Record,
}

impl Meter {
    fn new(plan: &Plan) -> Option<Self> {
        Some(Self {
            warm: Instant::now().checked_add(plan.warmup)?,
            window: plan.window,
            start: None,
            record: Record::default(),
        })
    }

    /// Counts one whole payload of `bytes`. Gives `true` at the end of the window.
    fn count(&mut self, bytes: usize) -> bool {
        let bytes = bytes as u64;
        self.record.total = self.record.total.saturating_add(bytes);
        let now = Instant::now();
        let Some((start, (busy, all))) = self.start else {
            if now >= self.warm {
                self.start = Some((now, ticks()));
            }
            return false;
        };
        self.record.sends = self.record.sends.saturating_add(1);
        self.record.sent = self.record.sent.saturating_add(bytes);
        let elapsed = now.saturating_duration_since(start);
        if elapsed < self.window {
            return false;
        }
        let (busy_end, all_end) = ticks();
        self.record.elapsed_ns = elapsed.as_nanos();
        self.record.busy_ticks = busy_end.saturating_sub(busy);
        self.record.all_ticks = all_end.saturating_sub(all);
        true
    }
}

/// The pages whose sends wait for a release. Only a zero-copy send holds its page.
struct Flight {
    held: Vec<u32>,
    #[cfg(target_os = "linux")]
    pending: std::collections::VecDeque<(usize, rsasync::driver::Release)>,
}

impl Flight {
    fn new() -> Self {
        Self {
            held: vec![0; PAGES],
            #[cfg(target_os = "linux")]
            pending: std::collections::VecDeque::with_capacity(PAGES),
        }
    }

    /// Waits until no release of page `index` is pending.
    async fn free(&mut self, index: usize, record: &mut Record) -> Result<()> {
        while self.held.get(index).is_some_and(|&held| held > 0) {
            self.settle(record).await?;
        }
        Ok(())
    }

    /// Takes the oldest release, in send order.
    #[cfg_attr(
        not(target_os = "linux"),
        expect(clippy::unused_async, reason = "only a zero-copy send has a release")
    )]
    async fn settle(&mut self, record: &mut Record) -> Result<()> {
        #[cfg(target_os = "linux")]
        if let Some((index, release)) = self.pending.pop_front() {
            match release.await?.0 {
                rsasync::driver::SendUsage::ZeroCopy => {}
                rsasync::driver::SendUsage::Copied => record.copied = record.copied.saturating_add(1),
                rsasync::driver::SendUsage::NoNotice => record.unreported = record.unreported.saturating_add(1),
            }
            if let Some(held) = self.held.get_mut(index) {
                *held = held.saturating_sub(1);
            }
            return Ok(());
        }
        let _ = record;
        Err("a page waits for a release that no send owes".into())
    }

    #[cfg(target_os = "linux")]
    fn hold(&mut self, index: usize, release: rsasync::driver::Release) {
        if let Some(held) = self.held.get_mut(index) {
            *held = held.saturating_add(1);
        }
        self.pending.push_back((index, release));
    }
}

/// The pages of the sender: slots of one pool of the driver on Linux, registered for
/// [`Mode::Registered`].
#[cfg(target_os = "linux")]
fn pages(mode: Mode, budget: &rsasync::capacity::Budget) -> Result<Vec<Lease>> {
    use core::num::NonZeroU32;

    let layout = core::alloc::Layout::from_size_align(PAGE, 4096)?;
    let slots = NonZeroU32::new(u32::try_from(PAGES)?).ok_or("no page")?;
    let pool = rsasync::driver::FilePool::new(budget, slots, layout)?;
    let mut pool = if mode == Mode::Registered {
        rsasync::local::file::register_pool(pool)?
    } else {
        pool.into_plain()
    };
    let contents = vec![0x5a; PAGE];
    (0..PAGES)
        .map(|_| {
            let mut loan = rsasync::buffer::WriteLoan::new(pool.acquire()?);
            if loan.fill_from(&contents) != PAGE {
                return Err("a pool slot is smaller than a page".into());
            }
            Ok(Lease::from(loan.into_inner()))
        })
        .collect()
}

/// Sends whole payloads on a stream until the end of the window. A send that goes in part sends
/// its rest next, so the stream holds whole payloads.
async fn stream(plan: &Plan, pages: &[Lease], meter: &mut Meter) -> Result<()> {
    let mut stream = TcpStream::connect(plan.target, TcpOptions::default())?.await??;
    let mut flight = Flight::new();
    'run: for index in (0..pages.len()).cycle() {
        flight.free(index, &mut meter.record).await?;
        let page = pages.get(index).ok_or("no page")?;
        let mut at = 0;
        while at < plan.bytes {
            let rest = page.view(at..plan.bytes).ok_or("the payload exceeds the page")?;
            let sent = match plan.mode {
                Mode::Copy => stream.send(rest)?.await?.0?,
                #[cfg(target_os = "linux")]
                Mode::Plain | Mode::Registered => {
                    let (sent, release) = stream.send_zero_copy(rest)?;
                    flight.hold(index, release);
                    sent.await??
                }
            };
            if sent == 0 {
                return Err("the stream took no byte".into());
            }
            at = at.saturating_add(sent);
        }
        if meter.count(plan.bytes) {
            break 'run;
        }
    }
    while flight.held.iter().any(|&held| held > 0) {
        flight.settle(&mut meter.record).await?;
    }
    stream.shutdown_write()?.await??;
    stream.close()?.await?;
    Ok(())
}

/// Sends datagrams until the end of the window: one for each payload, or its segments.
async fn datagrams(plan: &Plan, pages: &[Lease], meter: &mut Meter) -> Result<()> {
    let local = SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0));
    let mut socket = UdpSocket::bind(local, UdpOptions::default())?.await??;
    let mut flight = Flight::new();
    for index in (0..pages.len()).cycle() {
        flight.free(index, &mut meter.record).await?;
        let page = pages.get(index).ok_or("no page")?;
        let contents = page.view(..plan.bytes).ok_or("the payload exceeds the page")?;
        let mut datagram = Datagram::new(contents, plan.target);
        datagram.segment_size = plan.segment;
        match plan.mode {
            Mode::Copy => {
                socket.send_to(datagram)?.await?.0?;
            }
            #[cfg(target_os = "linux")]
            Mode::Plain | Mode::Registered => {
                let (sent, release) = socket.send_to_zero_copy(datagram)?;
                flight.hold(index, release);
                sent.await??;
            }
        }
        if meter.count(plan.bytes) {
            break;
        }
    }
    while flight.held.iter().any(|&held| held > 0) {
        flight.settle(&mut meter.record).await?;
    }
    socket.close()?.await?;
    Ok(())
}

/// Runs `probe send`.
#[expect(clippy::print_stdout, reason = "the probe reports its record on its standard output")]
pub(crate) fn run(arguments: &[String]) -> Result<()> {
    let plan = Plan::parse(arguments)?;
    let config = Config::new();
    #[cfg(target_os = "linux")]
    let config = if plan.mode == Mode::Copy {
        config.backend(rsasync::driver::Backend::IoUring)
    } else {
        config
            .backend(rsasync::driver::Backend::IoUring)
            .require(rsasync::driver::Feature::ZeroCopySend)
    };
    let runtime = Runtime::builder().driver(config).build()?;
    let (plan, record) = runtime.block_on(async move {
        #[cfg(target_os = "linux")]
        let budget = rsasync::capacity::Budget::new(core::num::NonZeroU64::new(8 << 20).ok_or("no budget")?);
        #[cfg(target_os = "linux")]
        let pages = pages(plan.mode, &budget)?;
        #[cfg(not(target_os = "linux"))]
        let pages: Vec<Lease> = (0..PAGES).map(|_| Lease::from(vec![0x5a; PAGE])).collect();
        let mut meter = Meter::new(&plan).ok_or("the warm-up is too long")?;
        if plan.stream {
            stream(&plan, &pages, &mut meter).await?;
        } else {
            datagrams(&plan, &pages, &mut meter).await?;
        }
        drop(pages);
        #[cfg(target_os = "linux")]
        if plan.mode == Mode::Registered {
            rsasync::local::file::unregister_pool()?;
        }
        Ok::<_, Box<dyn core::error::Error>>((plan, meter.record))
    })??;
    println!(
        "{{\"protocol\":\"{}\",\"mode\":\"{}\",\"bytes\":{},\"segment\":{},\"sends\":{},\"sent\":{},\"total\":{},\
         \"elapsed_ns\":{},\"busy_ticks\":{},\"all_ticks\":{},\"copied\":{},\"unreported\":{}}}",
        if plan.stream { "tcp" } else { "udp" },
        plan.mode.name(),
        plan.bytes,
        plan.segment.unwrap_or(0),
        record.sends,
        record.sent,
        record.total,
        record.elapsed_ns,
        record.busy_ticks,
        record.all_ticks,
        record.copied,
        record.unreported,
    );
    Ok(())
}

/// Runs `probe sink`: counts the bytes of each TCP connection to `--port`, and prints one JSON line
/// at its end. It binds the UDP port too and reads no datagram, so the host answers none.
#[expect(
    clippy::print_stdout,
    reason = "the probe reports each connection on its standard output"
)]
pub(crate) fn sink(arguments: &[String]) -> Result<()> {
    let port: u16 = value(arguments, "port")?;
    let _datagrams = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, port))?;
    let listener = std::net::TcpListener::bind((Ipv4Addr::UNSPECIFIED, port))?;
    for connection in listener.incoming() {
        let mut connection = connection?;
        std::thread::spawn(move || {
            let mut buffer = vec![0_u8; 1 << 20];
            let mut received = 0_u64;
            while let Ok(count) = connection.read(&mut buffer)
                && count > 0
            {
                received = received.saturating_add(count as u64);
            }
            println!("{{\"received\":{received}}}");
        });
    }
    Ok(())
}
