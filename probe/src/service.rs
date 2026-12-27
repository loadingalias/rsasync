//! The service and the loads of the overload probe (`probe/overload.py`), on Linux.
//!
//! `probe service --mode local|movable --workers N --port P [--limit N] [--buffers BYTES]` is an echo with
//! the default budget, as in the service guide. `--limit` sets the connections, the tasks and the timers of
//! each owner in place of their defaults, and `--buffers` the two socket buffers of each connection. A
//! connection that sends nothing for 10 seconds closes. A request that starts with `S` gets its reply from a
//! task with 64 KiB of state, which lives for 100 ms. A request that starts with `C` gets its reply when a
//! child process ended. Each line of the standard input gives one line of JSON: the charged bytes, and each
//! refusal and error with its count. The end of the input stops the service, which then reports its shutdown.
//!
//! `probe overload --target ADDRESS --load NAME --connections N --seconds N` keeps N peers at a
//! service. A peer whose connection closes connects again after 1 second. The next loopback address
//! takes the peers after each 20,000 of them, because one address has 28,000 ports.

use core::fmt::Display;
use core::net::{Ipv4Addr, SocketAddr};
use core::num::{NonZeroU32, NonZeroU64};
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::io::{BufRead as _, Write as _};
use std::process::Command;
use std::sync::{Mutex, PoisonError};

use rsasync::buffer::{Buffer as _, Lease};
use rsasync::capacity::Budget;
use rsasync::channel::oneshot;
use rsasync::driver::{ChildOptions, Config, TcpOptions};
use rsasync::runtime::{DEFAULT_BUDGET, DEFAULT_TIMER_RESOLUTION, Runtime, WorkerId, memory_limit};
use rsasync::task::{First, select, sleep, spawn_local, spawn_movable, spawn_movable_spread};
use rsasync::{local, movable};

use crate::value;

type Error = Box<dyn core::error::Error + Send + Sync>;

/// The longest silence of a peer.
const IDLE: Duration = Duration::from_secs(10);
/// The wait after an accept that failed.
const ACCEPT_WAIT: Duration = Duration::from_millis(10);

/// Each refusal and each error of the service, with its count.
static ENDED: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());

fn count(error: &dyn Display) {
    let mut ended = ENDED.lock().unwrap_or_else(PoisonError::into_inner);
    *ended.entry(error.to_string()).or_default() += 1;
}

/// The work of one request: it holds 64 KiB of state for 100 ms.
async fn work(request: Lease) -> Result<Lease, Error> {
    let mut state = [1_u8; 64 << 10];
    sleep(Duration::from_millis(100))?.await?;
    core::hint::black_box(&mut state);
    Ok(request)
}

/// The accept loop and the connection of one mode. The two modes have the same calls on their own types.
macro_rules! service {
    ($io:ident, $serve:ident, $echo:ident, $spawn_connection:path, $spawn_work:path) => {
        async fn $serve(mut listener: $io::TcpListener) -> Result<(), Error> {
            loop {
                match listener.accept()?.await? {
                    Ok((stream, _peer)) => {
                        let served = $spawn_connection(async move {
                            if let Err(error) = $echo(stream).await {
                                count(&error);
                            }
                        });
                        // The drop of the future closes the connection. The service goes on.
                        if let Err(refused) = served {
                            count(&refused);
                        }
                    }
                    Err(error) => {
                        count(&error);
                        sleep(ACCEPT_WAIT)?.await?;
                    }
                }
            }
        }

        async fn $echo(mut stream: $io::TcpStream) -> Result<(), Error> {
            loop {
                let receive = stream.recv_selected()?;
                let First::Left(received) = select(receive, sleep(IDLE)?).await else {
                    return Err("the peer sent nothing for 10 seconds".into());
                };
                let request = Lease::from(received??);
                let reply = match request.bytes().first() {
                    None => return Ok(()),
                    Some(b'S') => {
                        let work = $spawn_work(work(request)).map_err(|refused| refused.reason())?;
                        work.await??
                    }
                    Some(b'C') => {
                        let child = $io::Child::spawn(Command::new("true"), ChildOptions::new())
                            .map_err(|refused| format!("child: {:?}", refused.reason()))?;
                        child.await??.wait().await??;
                        request
                    }
                    Some(_) => request,
                };
                stream.send_all(reply)?.await?.0?;
            }
        }
    };
}

service!(local, serve_local, echo_local, spawn_local, spawn_local);
service!(
    movable,
    serve_movable,
    echo_movable,
    spawn_movable_spread,
    spawn_movable
);

/// Runs the service until the end of its standard input.
pub(crate) fn run(arguments: &[String]) -> Result<(), Error> {
    let is_local = match value::<String>(arguments, "mode")?.as_str() {
        "local" => true,
        "movable" => false,
        other => return Err(format!("--mode: {other:?} is not local or movable").into()),
    };
    let workers = value(arguments, "workers")?;
    let address = SocketAddr::from((Ipv4Addr::UNSPECIFIED, value(arguments, "port")?));
    // The default budget of the runtime. The probe makes it, because it reads the charge.
    let bytes = DEFAULT_BUDGET.min(memory_limit().unwrap_or(u64::MAX) / 2);
    let budget = Budget::new(NonZeroU64::new(bytes).ok_or("no memory")?);
    let mut builder = Runtime::builder().budget(budget.clone());
    builder = if is_local {
        builder.local_workers(workers)
    } else {
        builder.movable_workers(workers)
    };
    let given = |name: &str| arguments.iter().any(|argument| argument == name);
    if given("--limit") {
        let limit: NonZeroU32 = value(arguments, "limit")?;
        builder = builder
            .task_slots(limit.get())
            .timers(limit, DEFAULT_TIMER_RESOLUTION)
            .driver(Config::new().resources(limit.get()).operations(limit.get()));
    }
    let mut options = TcpOptions::default();
    if given("--buffers") {
        options.send_buffer = Some(value(arguments, "buffers")?);
        options.receive_buffer = options.send_buffer;
    }
    let runtime = builder.build()?;
    let mut handle = runtime.handle()?;
    let (stop, mut stopped) = oneshot::channel::<()>(&budget)?;
    let charged = budget.clone();
    std::thread::spawn(move || {
        let mut output = std::io::stdout();
        for _line in std::io::stdin().lock().lines() {
            let used = charged.bound() - charged.available();
            let ended = ENDED.lock().unwrap_or_else(PoisonError::into_inner);
            drop(writeln!(output, "{{\"charged\":{used},\"ended\":{:?}}}", *ended));
        }
        drop(stop);
    });
    runtime
        .block_on(async {
            if is_local {
                let group = handle.tcp_group(address, options, |_, listener| serve_local(listener));
                let _group = group.await?;
                writeln!(std::io::stdout(), "listening")?;
                let _stop = stopped.recv().await;
                return Ok(());
            }
            let listener = movable::TcpListener::bind(address, options)?.await??;
            writeln!(std::io::stdout(), "listening")?;
            match select(stopped.recv(), serve_movable(listener)).await {
                First::Left(_) => Ok(()),
                First::Right(ended) => ended,
            }
        })
        .map_err(|error| error.to_string())??;
    let shutdown = runtime.shutdown();
    let debt: u32 = shutdown.workers().iter().map(|worker| worker.debt()).sum();
    writeln!(
        std::io::stdout(),
        "{{\"debt\":{debt},\"expired\":{},\"charged\":{}}}",
        shutdown.expired(),
        budget.bound() - budget.available()
    )?;
    Ok(())
}

static OPENED: AtomicU64 = AtomicU64::new(0);
static REPLIES: AtomicU64 = AtomicU64::new(0);
static CLOSED: AtomicU64 = AtomicU64::new(0);
static FAILED: AtomicU64 = AtomicU64::new(0);

/// What each peer does.
#[derive(Clone, Copy)]
struct Load {
    /// The first byte of a request, which selects the work of the service, and the length.
    request: (u8, usize),
    /// A peer that reads no reply sends until its send waits.
    reads: bool,
    /// The time between a reply and the next request.
    pause: Duration,
}

/// Puts one load on a service, and prints what the peers saw as one line of JSON.
pub(crate) fn overload(arguments: &[String]) -> Result<(), Error> {
    let target: SocketAddr = value(arguments, "target")?;
    let connections: u32 = value(arguments, "connections")?;
    let (request, reads, pause) = match value::<String>(arguments, "load")?.as_str() {
        "connections" => ((b'E', 64), true, 5),
        "silent" => ((b'E', 64), true, 3600),
        "unread" => ((b'E', 64 << 10), false, 0),
        "trickle" => ((b'E', 1), true, 1),
        "state" => ((b'S', 64), true, 0),
        "child" => ((b'C', 64), true, 0),
        other => return Err(format!("--load: {other:?}").into()),
    };
    let load = Load {
        request,
        reads,
        pause: Duration::from_secs(pause),
    };
    let slots = NonZeroU32::new(connections + 16).ok_or("no peers")?;
    let runtime = Runtime::builder()
        .local_workers(1)
        .budget(Budget::new(NonZeroU64::new(4 << 30).ok_or("no memory")?))
        .task_slots(slots.get())
        .timers(slots, DEFAULT_TIMER_RESOLUTION)
        .driver(Config::new().resources(slots.get()).operations(slots.get()))
        .build()?;
    let peers = move || async move {
        for index in 0..connections {
            let address = Ipv4Addr::from(u32::from(Ipv4Addr::LOCALHOST) + index / 20_000);
            let target = SocketAddr::from((address, target.port()));
            if let Err(refused) = spawn_local(peer(target, load, index)) {
                count(&refused);
            }
        }
    };
    runtime
        .handle()?
        .spawn_on(WorkerId::new(0), peers)
        .map_err(|refused| format!("{:?}", refused.reason()))?;
    std::thread::sleep(Duration::from_secs(value(arguments, "seconds")?));
    let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    writeln!(
        std::io::stdout(),
        "{{\"opened\":{},\"replies\":{},\"closed\":{},\"failed\":{}}}",
        read(&OPENED),
        read(&REPLIES),
        read(&CLOSED),
        read(&FAILED)
    )?;
    // The end of the process ends each connection at one time, with its operations in the service.
    std::process::exit(0)
}

/// One peer. It connects again when its connection ends.
async fn peer(target: SocketAddr, load: Load, index: u32) -> Result<(), Error> {
    // 50,000 connections start each second, so the queue of the listener does not overflow at once.
    sleep(Duration::from_micros(20) * index)?.await?;
    loop {
        let ended = async {
            let mut stream = local::TcpStream::connect(target, TcpOptions::default())?.await??;
            OPENED.fetch_add(1, Ordering::Relaxed);
            let request = Lease::from(vec![load.request.0; load.request.1]);
            loop {
                stream.send_all(request.clone())?.await?.0?;
                if !load.reads {
                    continue;
                }
                let mut reply = 0;
                while reply < load.request.1 {
                    let received = stream.recv_selected()?.await??.bytes().len();
                    if received == 0 {
                        CLOSED.fetch_add(1, Ordering::Relaxed);
                        return Ok::<(), Error>(());
                    }
                    reply += received;
                }
                REPLIES.fetch_add(1, Ordering::Relaxed);
                sleep(load.pause)?.await?;
            }
        };
        if ended.await.is_err() {
            FAILED.fetch_add(1, Ordering::Relaxed);
        }
        sleep(Duration::from_secs(1))?.await?;
    }
}
