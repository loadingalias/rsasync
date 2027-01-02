//! The echo server: local workers with `Placement::Dedicated`, one reuse-port listener on each
//! worker, and one task for each connection, which sends back each received byte. Each receive
//! takes a buffer from the pool of its worker, and the send of its bytes gives the buffer back.
//! With provided buffers, each response goes through the send queue of its stream, with no future
//! for each send.
//!
//! Windows has no reuse-port group: there one listener on worker 0 gives each connection to the
//! next worker in turn (`into_fd` and `adopt`), and the task of the connection has a pool of one
//! buffer, as a movable echo task has.
//!
//! `--files registered` uses the file table of the ring. `--receives single|multi` receives into the
//! provided buffers of the worker (`poll_recv_selected`), with one submission for each receive or with
//! one multishot receive for each stream. The default, `--receives pool`, is the receive into a
//! buffer of the task.
//!
//! `--record` listens on loopback, and gives the charged bytes of the runtime for each byte of its
//! standard input (`probe/record.py`).
//!
//! With `--movable N`, the runtime also has N movable workers. Mixed workers use separate CPUs by default.
//! With `--shared`, both modes share the CPU set of the process by cache domain.
//! With `--record-mixed`, the network server reports its charge on request while the bursts run.
//! `--bursts` gives the movable workers the same work every 200 ms: tasks that use the CPU, tasks that send blocks
//! of 128 KiB over loopback TCP to other movable tasks, or half of each. The echo path stays on the local workers, so
//! a client measures what the bursts cost it. Each reader checks every byte and the stream length through EOF.
//!
//! `--echo movable` serves the echo from the movable workers instead: one movable listener, and one
//! movable task for each connection, with a buffer pool of its own, or with the provided buffers of its worker and a
//! send queue with `--receives single`. With no local worker, they have the default
//! placement, because a rival pins no thread. `--echo plain` serves it from
//! local tasks on the local workers with the stream type of a movable task, which joins no driver:
//! the path of a movable operation with no pool (R538). `--stall MICROS:EVERY` holds
//! the worker for `MICROS` microseconds per `EVERY` complete requests. Use `--bytes N` for a
//! request size other than 1,024 bytes. A TCP read can contain part of a request or several requests.

mod handler;

use core::cell::RefCell;
use core::future::poll_fn;
use core::net::{Ipv4Addr, SocketAddr};
use core::num::{NonZeroU16, NonZeroU32, NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::io::Write as _;
use std::rc::Rc;
use std::sync::mpsc;

use rsasync::buffer::{Backing, Buffer as _, Lease, LocalPool, Pool};
use rsasync::capacity::Budget;
use rsasync::clock::NativeClock;
use rsasync::driver::{Backend, Config, Files, Reason, SendLimits, Shot, TcpOptions};
use rsasync::local::{TcpListener, TcpStream};
use rsasync::movable;
#[cfg(target_os = "windows")]
use rsasync::runtime::WorkerId;
use rsasync::runtime::{Handle, Host, Oversubscription, Placement, ReceiveBuffers, Runtime, Selection};
use rsasync::task;
use rsasync::time::Suspend;

use self::handler::Stall;
use crate::client::send_all;
use crate::value;

/// The bytes of each receive buffer.
const BUFFER: usize = 16 << 10;
/// The connections of each worker: 10,000 connections on 2 workers, with room.
const CONNECTIONS: u32 = 8192;
/// The time from one burst of the movable work to the next.
const PERIOD: Duration = Duration::from_millis(200);
/// The tasks of one burst of each kind.
const BURST_TASKS: u32 = 32;
/// The steps of each CPU task, with a yield after each one, and the blocks that each stream sends. One burst takes
/// seven workers about 100 ms.
const STEPS: u32 = 4000;
const BLOCKS: u32 = 200;
const BLOCK_BYTES: usize = 128 << 10;
static BURST_BYTES: [u8; BLOCK_BYTES] = [0x5a; BLOCK_BYTES];

/// Why a burst ended.
type Failure = Box<dyn core::error::Error + Send + Sync>;

/// The provided buffers of each worker for `recv_selected`: 4096 slots of 4 KiB.
const PROVIDED: u32 = 4096;
const PROVIDED_BYTES: usize = 4096;

/// How the echo task receives.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Receive {
    /// `recv` into a buffer that the task takes from its pool.
    Pool,
    /// `recv_selected` into a provided buffer, with the form of the submissions.
    Selected(Shot),
}

/// The work that the movable workers get in bursts.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Bursts {
    None,
    /// Tasks that use the CPU and yield.
    Cpu,
    /// Tasks that send blocks over loopback TCP to other movable tasks.
    Io,
    /// Half of each.
    Both,
}

/// The workers that serve the echo connections.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Echo {
    Local,
    Movable,
    /// Local tasks with movable streams.
    Plain,
}

/// The settings of a server.
pub(crate) struct Plan {
    workers: u32,
    port: u16,
    /// The completions that each turn of a driver takes (`Config::completions_per_turn`).
    completions: u32,
    /// The movable workers, which run only the bursts.
    movable: u32,
    sharing: Oversubscription,
    bursts: Bursts,
    files: Files,
    receive: Receive,
    echo: Echo,
    stall: Option<Stall>,
    /// The backend of each driver, or the default of the host.
    backend: Option<Backend>,
    /// The recorder reads the shared charge of the runtime and its buffer pool.
    #[cfg(unix)]
    meter: Option<Budget>,
}

impl Plan {
    /// The plan of `--workers`, `--port`, and `--completions`, of `--files plain|registered` and
    /// `--receives pool|single|multi` (plain and pool when absent), and of `--movable N --bursts
    /// none|cpu|io|both` for a server with movable workers (none when absent), and of
    /// `--echo local|movable|plain` and `--stall MICROS:EVERY` (local and none when absent), and of
    /// `--backend io_uring|epoll` (the default of the host when absent).
    pub(crate) fn parse(arguments: &[String]) -> Result<Self, String> {
        let given = |name: &str| arguments.iter().any(|argument| argument == name);
        let files = if given("--files") {
            match value::<String>(arguments, "files")?.as_str() {
                "plain" => Files::Plain,
                "registered" => Files::Registered,
                other => return Err(format!("--files: {other:?} is not plain or registered")),
            }
        } else {
            Files::Plain
        };
        let receive = if given("--receives") {
            match value::<String>(arguments, "receives")?.as_str() {
                "pool" => Receive::Pool,
                "single" => Receive::Selected(Shot::Single),
                "multi" => Receive::Selected(Shot::Multi),
                other => return Err(format!("--receives: {other:?} is not pool, single or multi")),
            }
        } else {
            Receive::Pool
        };
        let movable = if given("--movable") {
            value(arguments, "movable")?
        } else {
            0
        };
        let bursts = if given("--bursts") {
            match value::<String>(arguments, "bursts")?.as_str() {
                "none" => Bursts::None,
                "cpu" => Bursts::Cpu,
                "io" => Bursts::Io,
                "both" => Bursts::Both,
                other => return Err(format!("--bursts: {other:?} is not none, cpu, io, or both")),
            }
        } else {
            Bursts::None
        };
        if bursts != Bursts::None && movable == 0 {
            return Err("--bursts: the bursts need --movable with at least one worker".to_owned());
        }
        let echo = if given("--echo") {
            match value::<String>(arguments, "echo")?.as_str() {
                "local" => Echo::Local,
                "movable" => Echo::Movable,
                "plain" => Echo::Plain,
                other => return Err(format!("--echo: {other:?} is not local, movable, or plain")),
            }
        } else {
            Echo::Local
        };
        if echo == Echo::Movable && (movable == 0 || bursts != Bursts::None) {
            return Err("--echo movable: it needs --movable with at least one worker, and no --bursts".to_owned());
        }
        let stall = if given("--stall") {
            let stall = value::<String>(arguments, "stall")?;
            let (micros, every) = stall.split_once(':').ok_or("--stall: the form is MICROS:EVERY")?;
            let micros = micros.parse().map_err(|error| format!("--stall: {error}"))?;
            let every = every.parse().map_err(|error| format!("--stall: {error}"))?;
            let bytes = if given("--bytes") {
                value(arguments, "bytes")?
            } else {
                1024
            };
            Some(Stall::new(micros, every, bytes)?)
        } else {
            None
        };
        if stall.is_some() && (echo != Echo::Movable || receive != Receive::Pool) {
            return Err("--stall: the stalls need --echo movable and --receives pool".to_owned());
        }
        let backend = crate::linux_backend(arguments)?;
        let workers = value(arguments, "workers")?;
        let mixed = workers != 0 && movable != 0 && echo == Echo::Local;
        let sharing = if given("--shared") {
            if !mixed {
                return Err("--shared needs local echo workers and movable workers".into());
            }
            Oversubscription::Allow
        } else {
            Oversubscription::Refuse
        };
        #[cfg(unix)]
        let meter = if given("--record") || given("--record-mixed") {
            if given("--record") && (workers != 1 || movable != 0 || echo != Echo::Local) {
                return Err("--record needs one local echo worker and no movable work".into());
            }
            if given("--record-mixed") && !mixed {
                return Err("--record-mixed needs local echo workers and movable workers".into());
            }
            Some(Budget::new(
                NonZeroU64::new(rsasync::runtime::DEFAULT_BUDGET).ok_or("budget")?,
            ))
        } else {
            None
        };
        Ok(Self {
            workers,
            port: value(arguments, "port")?,
            completions: value(arguments, "completions")?,
            movable,
            sharing,
            bursts,
            files,
            receive,
            echo,
            stall,
            backend,
            #[cfg(unix)]
            meter,
        })
    }
}

/// Runs the server until the process ends. It prints the backend and the placement of each worker.
pub(crate) fn run(plan: &Plan) -> Result<(), String> {
    let slots = CONNECTIONS + 16;
    let shot = match plan.receive {
        Receive::Pool => Shot::Single,
        Receive::Selected(shot) => shot,
    };
    let provided = core::alloc::Layout::from_size_align(PROVIDED_BYTES, 64).map_err(|error| error.to_string())?;
    let mut driver = Config::new()
        .resources(slots)
        .submissions(1024)
        .completions_per_turn(plan.completions)
        .files(plan.files)
        .receives(shot);
    if let Some(backend) = plan.backend {
        driver = driver.backend(backend);
    }
    let placement = match (plan.workers, plan.movable) {
        (0, _) => Placement::Domain,
        (_, 0) => Placement::Dedicated,
        _ if plan.sharing == Oversubscription::Allow => Placement::Domain,
        (local, movable) => {
            let count = local.checked_add(movable).ok_or("too many workers")?;
            if count > rsasync::runtime::MAX_CPUS {
                return Err("too many workers for exact placement".into());
            }
            Placement::Exact((0..count).collect())
        }
    };
    let mut builder = Runtime::builder()
        .local_workers(plan.workers)
        .movable_workers(plan.movable)
        .oversubscription(plan.sharing)
        .placement(placement, Selection::Permissive)
        .task_slots(slots)
        .driver(driver);
    #[cfg(unix)]
    if let Some(budget) = &plan.meter {
        builder = builder.budget(budget.clone());
    }
    if plan.receive != Receive::Pool {
        let slots = NonZeroU32::new(PROVIDED).ok_or("slots")?;
        builder = builder.receive_buffers(ReceiveBuffers::new(slots, provided));
    }
    let runtime = builder.build().map_err(|failure| format!("start: {failure:?}"))?;
    let mut output = std::io::stdout().lock();
    let host = Host::read().map_err(|error| format!("host: {error}"))?;
    let interrupts = host.network_interrupts();
    writeln!(output, "network interrupts on {interrupts:?}").map_err(|error| format!("output: {error}"))?;
    for (index, worker) in runtime.report().workers().iter().enumerate() {
        writeln!(
            output,
            "worker {index}: {:?}, {:?} on {:?}, files {:?}, receives {:?}",
            worker.mode(),
            worker.placement().applied(),
            worker.driver().backend(),
            worker.driver().files(),
            worker.driver().receives()
        )
        .map_err(|error| format!("output: {error}"))?;
    }
    let handle = runtime.handle().map_err(|error| format!("handle: {error:?}"))?;
    let address = SocketAddr::from((Ipv4Addr::UNSPECIFIED, plan.port));
    let options = TcpOptions {
        no_delay: Some(true),
        ..TcpOptions::default()
    };
    if plan.echo == Echo::Movable {
        let (addressed, listening) = mpsc::channel();
        let acceptor = handle
            .spawn_movable(serve_movable((address, options), plan.receive, plan.stall, addressed))
            .map_err(|refused| format!("spawn: {:?}", refused.reason()))?;
        let local = listening.recv().map_err(|_| "the listener did not start")??;
        writeln!(output, "listening on {local}").map_err(|error| format!("output: {error}"))?;
        drop(output);
        return acceptor
            .join_blocking()
            .map_err(|error| format!("the listener: {error}"))?;
    }
    serve_local(&runtime, handle, (address, options), plan, output)
}

/// Serves the echo from the local workers until the process ends, with one reuse-port listener on
/// each worker.
#[cfg(unix)]
fn serve_local(
    runtime: &Runtime,
    mut handle: Handle,
    (address, options): (SocketAddr, TcpOptions),
    plan: &Plan,
    mut output: std::io::StdoutLock<'static>,
) -> Result<(), String> {
    let kind = Serve::of(plan);
    let budget = plan.meter.clone();
    let address = if budget.is_some() && plan.movable == 0 {
        SocketAddr::from((Ipv4Addr::LOCALHOST, plan.port))
    } else {
        address
    };
    let group = runtime
        .block_on(async move {
            handle
                .tcp_group(address, options, move |_, listener| {
                    serve(listener, kind, budget.clone())
                })
                .await
        })
        .map_err(|error| format!("block_on: {error:?}"))?
        .map_err(|error| format!("group: {error:?}"))?;
    writeln!(output, "listening on {}", group.local_addr()).map_err(|error| format!("output: {error}"))?;
    drop(output);
    let bursts = if plan.bursts == Bursts::None {
        None
    } else {
        let handle = runtime.handle().map_err(|error| format!("handle: {error:?}"))?;
        Some(
            handle
                .spawn_movable(burst(plan.bursts))
                .map_err(|refused| refused.to_string())?,
        )
    };
    if let Some(budget) = &plan.meter {
        // One byte requests one sample. EOF ends the server after the last measurement.
        use std::io::Read as _;
        let mut input = std::io::stdin().lock();
        let mut command = [0];
        while input.read(&mut command).map_err(|error| error.to_string())? != 0 {
            writeln!(std::io::stdout(), "{}", budget.bound() - budget.available())
                .map_err(|error| error.to_string())?;
        }
        return Ok(());
    }
    if let Some(task) = bursts {
        return background(task);
    }
    for member in group.into_tasks() {
        if let Ok(Err(error)) = member.join_blocking() {
            return Err(error);
        }
    }
    Ok(())
}

/// Serves the echo from the local workers until the process ends, with one listener on worker 0,
/// which gives each connection to a worker ([`hand_off`]).
#[cfg(target_os = "windows")]
fn serve_local(
    runtime: &Runtime,
    mut handle: Handle,
    (address, options): (SocketAddr, TcpOptions),
    plan: &Plan,
    mut output: std::io::StdoutLock<'static>,
) -> Result<(), String> {
    let (addressed, listening) = mpsc::channel();
    let given = runtime.handle().map_err(|error| format!("handle: {error:?}"))?;
    let shape = (plan.workers, Serve::of(plan));
    let acceptor = handle
        .spawn_on(WorkerId::new(0), move || {
            hand_off(address, options, shape, given, addressed)
        })
        .map_err(|refused| format!("spawn: {:?}", refused.reason()))?;
    let local = listening.recv().map_err(|_| "the listener did not start")??;
    writeln!(output, "listening on {local}").map_err(|error| format!("output: {error}"))?;
    drop(output);
    if plan.bursts != Bursts::None {
        return background(
            handle
                .spawn_movable(burst(plan.bursts))
                .map_err(|refused| refused.to_string())?,
        );
    }
    acceptor
        .join_blocking()
        .map_err(|error| format!("the listener: {error}"))?
}

/// Accepts each connection of a listener at `address` on this worker, whose address it gives
/// first, and gives it to the next of `workers` in turn, whose echo task adopts it as `kind` gives.
/// A connection that gets no task closes.
#[cfg(target_os = "windows")]
async fn hand_off(
    address: SocketAddr,
    options: TcpOptions,
    (workers, kind): (u32, Serve),
    mut handle: Handle,
    addressed: mpsc::Sender<Result<SocketAddr, String>>,
) -> Result<(), String> {
    let bound = async {
        TcpListener::bind(address, options)
            .map_err(|refused| format!("bind: {:?}", refused.reason()))?
            .await
            .map_err(|_| "the bind ended".to_owned())?
            .map_err(|error| format!("bind: {error}"))
    };
    let mut listener = match bound.await {
        Ok(listener) => listener,
        Err(error) => {
            drop(addressed.send(Err(error.clone())));
            return Err(error);
        }
    };
    addressed
        .send(Ok(listener.local_addr()))
        .map_err(|_| "the server stopped")?;
    let budget = Budget::new(NonZeroU64::new(256 << 20).ok_or("budget")?);
    let mut next = 0_u32;
    loop {
        let accept = listener.accept().map_err(|error| format!("accept: {error:?}"))?;
        let (stream, _peer) = accept
            .await
            .map_err(|error| format!("accept: {error:?}"))?
            .map_err(|error| format!("accept: {error}"))?;
        let Ok(fd) = stream.into_fd() else {
            continue;
        };
        let budget = budget.clone();
        // A refused spawn gives the factory back, and its drop closes the connection.
        drop(handle.spawn_on(WorkerId::new(next % workers), move || adopted(fd, budget, kind)));
        next = next.wrapping_add(1);
    }
}

/// The echo task of the connection `fd` on its worker, served as `kind` gives, with a pool of one
/// buffer from `budget`. A connection that the worker does not adopt, or that gets no pool, closes.
#[cfg(target_os = "windows")]
async fn adopted(fd: std::os::windows::io::OwnedSocket, budget: Budget, kind: Serve) {
    let Ok(layout) = core::alloc::Layout::from_size_align(BUFFER, 64) else {
        return;
    };
    if kind == Serve::Plain {
        if let (Ok(stream), Ok(pool)) = (
            movable::TcpStream::adopt(fd),
            Pool::new(&budget, NonZeroU32::MIN, layout),
        ) {
            echo_movable(stream, pool, None, 0).await;
        }
        return;
    }
    let Ok(stream) = TcpStream::adopt(fd) else {
        return;
    };
    if kind == Serve::Selected {
        echo_selected(stream).await;
    } else if let Ok(pool) = LocalPool::new(&budget, NonZeroU32::MIN, layout) {
        echo(stream, Rc::new(RefCell::new(pool))).await;
    }
}

/// Accepts each connection of `listener`, and spawns its echo task on this worker, served as `kind`
/// gives. A plain echo task takes the connection as a movable stream with a pool of one buffer.
#[cfg(unix)]
async fn serve(mut listener: TcpListener, kind: Serve, budget: Option<Budget>) -> Result<(), String> {
    let budget = match budget {
        Some(shared) => shared,
        None => Budget::new(NonZeroU64::new(256 << 20).ok_or("budget")?),
    };
    let layout = core::alloc::Layout::from_size_align(BUFFER, 64).map_err(|error| error.to_string())?;
    let slots = NonZeroU32::new(CONNECTIONS).ok_or("slots")?;
    let pool = (kind == Serve::Pool)
        .then(|| LocalPool::new(&budget, slots, layout).map(|pool| Rc::new(RefCell::new(pool))))
        .transpose()
        .map_err(|error| format!("pool: {error:?}"))?;
    loop {
        let accept = listener.accept().map_err(|error| format!("accept: {error:?}"))?;
        let (stream, _peer) = accept
            .await
            .map_err(|error| format!("accept: {error:?}"))?
            .map_err(|error| format!("accept: {error}"))?;
        // A refused spawn gives the future back, and its drop closes the stream.
        match kind {
            Serve::Selected => drop(task::spawn_local(echo_selected(stream))),
            Serve::Pool => drop(task::spawn_local(echo(
                stream,
                pool.clone().ok_or("missing echo pool")?,
            ))),
            Serve::Plain => {
                let (Ok(fd), Ok(single)) = (stream.into_fd(), Pool::new(&budget, NonZeroU32::MIN, layout)) else {
                    continue;
                };
                if let Ok(stream) = movable::TcpStream::adopt(fd) {
                    drop(task::spawn_local(echo_movable(stream, single, None, 0)));
                }
            }
        }
    }
}

/// How a local task serves its connection.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Serve {
    /// A local stream that receives into a buffer of the task.
    Pool,
    /// A local stream that receives into the provided buffers of its worker.
    Selected,
    /// A movable stream, which receives into a buffer of the task.
    Plain,
}

impl Serve {
    fn of(plan: &Plan) -> Self {
        match (plan.echo, plan.receive) {
            (Echo::Plain, _) => Self::Plain,
            (_, Receive::Pool) => Self::Pool,
            (_, Receive::Selected(_)) => Self::Selected,
        }
    }
}

/// The limits of the send queue of each stream: a peer that reads slowly holds the echo back when
/// 8 responses or 64 KiB wait.
const SEND_LIMITS: SendLimits = SendLimits {
    regions: NonZeroU16::new(8).expect("8 is not 0"),
    bytes: NonZeroUsize::new(64 << 10).expect("64 KiB is not 0"),
    zero_copy_bytes_min: None,
};

/// Defines `$name`, which sends back each byte that a stream of its mode receives into a provided buffer, until the
/// end of the stream. Each response goes through the send queue of the stream, which sends it while the task waits for
/// the next request. At EOF, it lets the last reply reach the kernel before close cancels the queue.
macro_rules! echo_selected {
    ($name:ident, $stream:ty) => {
        async fn $name(mut stream: $stream) {
            if stream.set_send_limits(SEND_LIMITS).is_ok() {
                let mut end = 0;
                'echo: while let Ok(Ok(buffer)) = poll_fn(|cx| stream.poll_recv_selected(cx)).await {
                    if buffer.bytes().is_empty() {
                        let _sent = stream.settled(end).await;
                        break;
                    }
                    let mut lease = Lease::from(buffer);
                    end = loop {
                        let refused = match stream.admit(lease) {
                            Ok(end) => break end,
                            Err(refused) if refused.reason() == Reason::Full => refused,
                            Err(_) => break 'echo,
                        };
                        lease = refused.into_inner();
                        if stream.room(lease.initialized()).await.is_err() {
                            break 'echo;
                        }
                    };
                }
            }
            if let Ok(close) = stream.close() {
                let _closed = close.await;
            }
        }
    };
}

echo_selected!(echo_selected, TcpStream);
echo_selected!(echo_movable_selected, movable::TcpStream);

/// Sends back each byte that `stream` receives, until the end of its stream.
async fn echo(mut stream: TcpStream, pool: Rc<RefCell<LocalPool>>) {
    let (mut read, mut write) = stream.split();
    loop {
        // A pool with no free buffer gives way to one allocation.
        let buffer = pool
            .borrow_mut()
            .acquire()
            .unwrap_or_else(|_| Backing::from(Vec::with_capacity(BUFFER)));
        let Ok(receive) = read.recv(buffer) else { break };
        let Ok((Ok(count), buffer)) = receive.await else { break };
        if count == 0 {
            break;
        }
        if send_all(&mut write, Lease::from(buffer)).await.is_err() {
            break;
        }
    }
    if let Ok(close) = stream.close() {
        let _closed = close.await;
    }
}

/// Report a failure of the burst task to the caller.
fn background(task: task::JoinHandle<Result<(), Failure>>) -> Result<(), String> {
    task.join_blocking()
        .map_err(|error| error.to_string())?
        .map_err(|error| format!("a burst: {error}"))
}

/// Use the same monotonic clock as the sampler. A completed send can leave bytes in the kernel.
async fn burst(bursts: Bursts) -> Result<(), Failure> {
    let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let mut listener = movable::TcpListener::bind(loopback, TcpOptions::default())?.await??;
    let address = listener.local_addr();
    let part = if bursts == Bursts::Both { 2 } else { 1 };
    let blocks = BLOCKS / part;
    let clock = NativeClock::new(Suspend::Pauses)?;
    let mut due = clock.now();
    for id in 0..u64::MAX {
        let start = clock.now().as_nanos();
        let mut cpu = Vec::new();
        let mut senders = Vec::new();
        let mut readers = Vec::new();
        for _ in 0..BURST_TASKS {
            if bursts != Bursts::Io {
                cpu.push(task::spawn_movable_spread(spin(STEPS / part)).map_err(|refused| refused.to_string())?);
            }
            if bursts != Bursts::Cpu {
                senders.push(
                    task::spawn_movable_spread(flood(address, blocks, clock)).map_err(|refused| refused.to_string())?,
                );
            }
        }
        for _ in 0..senders.len() {
            let (stream, _) = listener.accept()?.await??;
            readers
                .push(task::spawn_movable_spread(drain(stream, blocks, clock)).map_err(|refused| refused.to_string())?);
        }
        for task in cpu {
            task.await?;
        }
        let mut sent = 0;
        for sender in senders {
            sent = sent.max(sender.await??);
        }
        let (mut read, mut bytes) = (0, 0_usize);
        for reader in readers {
            let (last, count) = reader.await??;
            read = read.max(last);
            bytes += count;
        }
        let end = clock.now().as_nanos();
        writeln!(
            std::io::stdout(),
            "burst {id} {} {start} {sent} {read} {end} {bytes}",
            due.as_nanos()
        )?;
        due = due.checked_add(PERIOD)?;
        task::sleep(Duration::from_nanos(
            due.as_nanos().saturating_sub(clock.now().as_nanos()),
        ))?
        .await?;
    }
    Err("burst ID exhausted".into())
}

/// Uses the CPU for `steps` steps of 10,000 numbers, and yields to the pool after each one.
async fn spin(steps: u32) {
    let mut total = 0_u64;
    for _ in 0..steps {
        for number in 0..10_000_u64 {
            total = total.wrapping_add(core::hint::black_box(number).wrapping_mul(number));
        }
        task::yield_now().await;
    }
    core::hint::black_box(total);
}

/// Check each stream through EOF. Record the last data read separately from the close.
async fn drain(mut stream: movable::TcpStream, blocks: u32, clock: NativeClock) -> Result<(u64, usize), Failure> {
    let expected = blocks as usize * BLOCK_BYTES;
    let (mut last, mut bytes) = (0, 0);
    let mut buffer = Backing::from(Vec::with_capacity(BLOCK_BYTES));
    while bytes <= expected {
        let (count, mut received) = stream.recv(buffer)?.await?;
        let count = count?;
        if count == 0 {
            if bytes == expected {
                return Ok((last, bytes));
            }
            break;
        }
        if received.bytes() != &BURST_BYTES[..count] {
            return Err("burst data differs".into());
        }
        bytes += count;
        if bytes == expected {
            last = clock.now().as_nanos();
        }
        rsasync::buffer::BufferMut::truncate(&mut received, 0);
        buffer = received;
    }
    Err(format!("burst stream received {bytes} bytes, expected {expected}").into())
}

#[test]
fn a_burst_with_the_right_length_and_a_corrupt_last_byte_fails() {
    let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let runtime = Runtime::builder().movable_workers(1).build().unwrap();
    let handle = runtime.handle().unwrap();
    let reader = handle
        .spawn_movable(async move {
            let stream = movable::TcpStream::connect(address, TcpOptions::default())?.await??;
            drain(stream, 1, NativeClock::new(Suspend::Pauses)?).await
        })
        .unwrap();
    let (mut stream, _) = listener.accept().unwrap();
    stream.write_all(&vec![0x5a; 131_071]).unwrap();
    stream.write_all(&[0]).unwrap();
    drop(stream);
    assert_eq!(
        reader.join_blocking().unwrap().unwrap_err().to_string(),
        "burst data differs"
    );
}

/// Connects to the sink at `address` and sends it `blocks` blocks.
async fn flood(address: SocketAddr, blocks: u32, clock: NativeClock) -> Result<u64, Failure> {
    let mut stream = movable::TcpStream::connect(address, TcpOptions::default())?.await??;
    let mut lease = Lease::from(vec![0x5a_u8; BLOCK_BYTES]);
    for _ in 0..blocks {
        let (sent, returned) = stream.send_all(lease)?.await?;
        sent?;
        lease = returned;
    }
    Ok(clock.now().as_nanos())
}

/// Accepts each connection on a movable listener at `address`, whose address it gives first, and
/// spawns a movable echo task for it, which receives as `receive` says: into the provided buffers of its worker, or
/// with a pool of one buffer. A connection that gets no pool or no task closes.
async fn serve_movable(
    (address, options): (SocketAddr, TcpOptions),
    receive: Receive,
    stall: Option<Stall>,
    addressed: mpsc::Sender<Result<SocketAddr, String>>,
) -> Result<(), String> {
    let bound = async {
        movable::TcpListener::bind(address, options)
            .map_err(|refused| format!("bind: {:?}", refused.reason()))?
            .await
            .map_err(|_| "the bind ended".to_owned())?
            .map_err(|error| format!("bind: {error}"))
    };
    let mut listener = match bound.await {
        Ok(listener) => listener,
        Err(error) => {
            drop(addressed.send(Err(error.clone())));
            return Err(error);
        }
    };
    addressed
        .send(Ok(listener.local_addr()))
        .map_err(|_| "the server stopped")?;
    let budget = Budget::new(NonZeroU64::new(256 << 20).ok_or("budget")?);
    let layout = core::alloc::Layout::from_size_align(BUFFER, 64).map_err(|error| error.to_string())?;
    let mut accepted = 0_u32;
    loop {
        let accept = listener.accept().map_err(|error| format!("accept: {error:?}"))?;
        let (stream, _peer) = accept
            .await
            .map_err(|error| format!("accept: {error:?}"))?
            .map_err(|error| format!("accept: {error}"))?;
        // The offset spreads the stalls of the connections over their responses.
        let offset = accepted;
        let budget = budget.clone();
        // A parked worker makes the first poll. So the operations of the connection start at its
        // driver, and its buffer comes from its thread, as in the Tokio echo of `run-pair.sh`.
        if receive == Receive::Pool {
            drop(task::spawn_movable_spread(async move {
                if let Ok(pool) = Pool::new(&budget, NonZeroU32::MIN, layout) {
                    echo_movable(stream, pool, stall, offset).await;
                }
            }));
        } else {
            drop(task::spawn_movable_spread(echo_movable_selected(stream)));
        }
        accepted = accepted.wrapping_add(1);
    }
}

/// Sends back each byte that `stream` receives, until the end of its stream, with each buffer from
/// `pool`. The optional handler counts complete requests from `offset`.
async fn echo_movable(mut stream: movable::TcpStream, mut pool: Pool, stall: Option<Stall>, offset: u32) {
    let mut handler = stall.map(|stall| stall.start(offset));
    'echo: loop {
        // The send of the last response gave its buffer back. A slow give-back gets one allocation.
        let buffer = pool
            .acquire()
            .unwrap_or_else(|_| Backing::from(Vec::with_capacity(BUFFER)));
        let Ok(receive) = stream.recv(buffer) else { break };
        let Ok((Ok(count), buffer)) = receive.await else { break };
        if count == 0 {
            break;
        }
        if let Some(stall) = &mut handler {
            stall.handle(count);
        }
        // Only a short send needs another one, for the rest.
        let mut lease = Lease::from(buffer);
        loop {
            let Ok(send) = stream.send(lease) else { break 'echo };
            let Ok((Ok(count), mut returned)) = send.await else {
                break 'echo;
            };
            if count == returned.initialized() {
                break;
            }
            if count == 0 || returned.narrow(count..).is_none() {
                break 'echo;
            }
            lease = returned;
        }
    }
    if let Ok(close) = stream.close() {
        let _closed = close.await;
    }
}
