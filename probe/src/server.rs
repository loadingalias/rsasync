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
//! provided buffers of the worker (`recv_selected`), with one submission for each receive or with
//! one multishot receive for each stream. The default, `--receives pool`, is the receive into a
//! buffer of the task.
//!
//! `--record --stream-slots N` compares single, multi and regions with N slots of 64 KiB.
//! Each task finishes the echo before its next receive. `--retain 64|4096` holds the last 16
//! bytes of every 32nd reply per stream. `--audit` counts slot use outside timing runs.
//!
//! With `--movable N`, the runtime also has N movable workers, and `--bursts` gives them work in
//! bursts of 100 ms, with 100 ms between two bursts: tasks that use the CPU, tasks that send
//! 128 KiB blocks over loopback TCP to other movable tasks, or both. The echo path stays on the
//! local workers, so a client measures what the bursts cost it.
//!
//! `--echo movable` serves the echo from the movable workers instead: one movable listener, and one
//! movable task for each connection, with a buffer pool of its own. `--echo plain` serves it from
//! local tasks on the local workers with the stream type of a movable task, which joins no driver:
//! the path of a movable operation with no pool (R538). `--stall MICROS:EVERY` holds
//! the worker of an echo task for `MICROS` microseconds before every `EVERY`-th response of the
//! task, with no yield, so the other tasks that wait for that worker show what the hold costs them.

use core::cell::RefCell;
use core::future::poll_fn;
use core::net::{Ipv4Addr, SocketAddr};
use core::num::{NonZeroU16, NonZeroU32, NonZeroU64, NonZeroUsize};
use core::task::Poll;
use core::time::Duration;
use std::io::Write as _;
use std::rc::Rc;
use std::sync::mpsc;
use std::time::Instant;

use rsasync::buffer::{Backing, Buffer as _, Lease, LocalPool, Pool};
use rsasync::capacity::Budget;
use rsasync::driver::{Backend, Config, Files, Reason, SendLimits, Shot, TcpOptions};
use rsasync::local::{ReadHalf, TcpListener, TcpStream, WriteHalf};
use rsasync::movable;
#[cfg(target_os = "windows")]
use rsasync::runtime::WorkerId;
use rsasync::runtime::{Handle, Placement, ReceiveBuffers, Runtime, Selection};
use rsasync::task::{self, Outcome};

use crate::client::send_all;
use crate::value;

#[cfg(unix)]
mod streams;

/// The bytes of each receive buffer.
const BUFFER: usize = 16 << 10;
/// The connections of each worker: 10,000 connections on 4 workers, with room.
const CONNECTIONS: u32 = 4096;
/// The time of a burst of the movable work, and of the pause after it.
const BURST: Duration = Duration::from_millis(100);
/// The streams of one I/O burst, and the bytes of each of their sends.
const FLOODS: u32 = 32;
const FLOOD_BYTES: usize = 128 << 10;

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
    Regions,
}

/// The work that the movable workers get in bursts.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Bursts {
    None,
    /// One task for each movable worker, which uses the CPU and yields.
    Cpu,
    /// `FLOODS` tasks, which each send blocks of `FLOOD_BYTES` over loopback TCP to a movable task.
    Io,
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

/// A hold of the worker of a movable echo task, with no yield, before every `every`-th response.
#[derive(Clone, Copy)]
struct Stall {
    time: Duration,
    every: NonZeroU32,
}

/// The settings of a server.
pub(crate) struct Plan {
    workers: u32,
    port: u16,
    /// The completions that each turn of a driver takes (`Config::completions_per_turn`).
    completions: u32,
    /// The movable workers, which run only the bursts.
    movable: u32,
    bursts: Bursts,
    files: Files,
    receive: Receive,
    accepts: Shot,
    echo: Echo,
    stall: Option<Stall>,
    /// The backend of each driver, or the default of the host.
    backend: Option<Backend>,
    /// The recorder reads the shared charge of the runtime and its buffer pool.
    #[cfg(unix)]
    meter: Option<Budget>,
    #[cfg(unix)]
    streams: Option<streams::Plan>,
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
                "regions" => Receive::Regions,
                other => return Err(format!("--receives: {other:?} is not pool, single, multi or regions")),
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
        let accepts = if given("--accepts") {
            match value::<String>(arguments, "accepts")?.as_str() {
                "single" => Shot::Single,
                "multi" if echo == Echo::Local && movable == 0 => Shot::Multi,
                _ => return Err("use --accepts single or --accepts multi on a local server".into()),
            }
        } else {
            Shot::Single
        };
        let stall = if given("--stall") {
            let stall = value::<String>(arguments, "stall")?;
            let (micros, every) = stall.split_once(':').ok_or("--stall: the form is MICROS:EVERY")?;
            let micros = micros.parse().map_err(|error| format!("--stall: {error}"))?;
            let every = every.parse().map_err(|error| format!("--stall: {error}"))?;
            Some(Stall {
                time: Duration::from_micros(micros),
                every,
            })
        } else {
            None
        };
        if stall.is_some() && echo != Echo::Movable {
            return Err("--stall: the stalls need --echo movable".to_owned());
        }
        let backend = if given("--backend") {
            match value::<String>(arguments, "backend")?.as_str() {
                "io_uring" => Some(Backend::IoUring),
                "epoll" => Some(Backend::Epoll),
                other => return Err(format!("--backend: {other:?} is not io_uring or epoll")),
            }
        } else {
            None
        };
        let workers = value(arguments, "workers")?;
        if given("--stream-slots") && (!cfg!(unix) || !given("--record") || receive == Receive::Pool) {
            return Err("--stream-slots needs --record and selected receives on Unix".into());
        }
        if !given("--stream-slots") && (given("--retain") || given("--audit") || receive == Receive::Regions) {
            return Err("use --stream-slots for --retain, --audit or --receives regions".into());
        }
        #[cfg(unix)]
        let meter = if given("--record") {
            if workers != 1 || movable != 0 || echo != Echo::Local || bursts != Bursts::None {
                return Err("--record needs one local echo worker and no movable work".into());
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
            bursts,
            files,
            receive,
            accepts,
            echo,
            stall,
            backend,
            #[cfg(unix)]
            meter,
            #[cfg(unix)]
            streams: given("--stream-slots")
                .then(|| streams::Plan::parse(arguments, receive))
                .transpose()?,
        })
    }
}

/// Runs the server until the process ends. It prints the backend and the placement of each worker.
pub(crate) fn run(plan: &Plan) -> Result<(), String> {
    let slots = CONNECTIONS + 16;
    let shot = match plan.receive {
        Receive::Pool | Receive::Regions => Shot::Single,
        Receive::Selected(shot) => shot,
    };
    let provided = core::alloc::Layout::from_size_align(PROVIDED_BYTES, 64).map_err(|error| error.to_string())?;
    let mut driver = Config::new()
        .resources(slots)
        .operations(2 * slots)
        .submissions(1024)
        .completions_per_turn(plan.completions)
        .files(plan.files)
        .accepts(plan.accepts)
        .receives(shot);
    if let Some(backend) = plan.backend {
        driver = driver.backend(backend);
    }
    let mut builder = Runtime::builder()
        .local_workers(plan.workers)
        .movable_workers(plan.movable)
        .placement(Placement::Dedicated, Selection::Permissive)
        .task_slots(slots)
        .driver(driver);
    #[cfg(unix)]
    if let Some(budget) = &plan.meter {
        builder = builder.budget(budget.clone());
    }
    if plan.receive != Receive::Pool {
        let slots = NonZeroU32::new(PROVIDED).ok_or("slots")?;
        let pools = ReceiveBuffers::new(slots, provided);
        #[cfg(unix)]
        let pools = plan.streams.as_ref().map_or(pools, |streams| streams.pools);
        builder = builder.receive_buffers(Some(pools));
    }
    #[cfg(feature = "waits")]
    crate::waits::start()?;
    let runtime = builder.build().map_err(|failure| format!("start: {failure:?}"))?;
    let mut output = std::io::stdout().lock();
    let interrupts = runtime.report().host().network_interrupts();
    writeln!(output, "network interrupts on {interrupts:?}").map_err(|error| format!("output: {error}"))?;
    for (index, worker) in runtime.report().workers().iter().enumerate() {
        writeln!(
            output,
            "worker {index}: {:?}, {:?} on {:?}, files {:?}, receives {:?}, accepts {:?}, regions {}",
            worker.mode(),
            worker.placement().applied(),
            worker.driver().backend(),
            worker.driver().files(),
            worker.driver().receives(),
            worker.driver().accepts(),
            worker.driver().incremental_streams()
        )
        .map_err(|error| format!("output: {error}"))?;
        #[cfg(unix)]
        if plan.streams.is_some()
            && (worker.driver().incremental_streams() != (plan.receive == Receive::Regions)
                || worker.driver().receives() != shot)
        {
            return Err(format!("worker {index} cannot run the requested stream mode"));
        }
        if worker.driver().accepts() != plan.accepts {
            return Err(format!("worker {index} cannot run the requested accept mode"));
        }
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
            .spawn_movable(serve_movable(address, options, plan.stall, addressed))
            .map_err(|refused| format!("spawn: {:?}", refused.reason()))?;
        let local = listening.recv().map_err(|_| "the listener did not start")??;
        writeln!(output, "listening on {local}").map_err(|error| format!("output: {error}"))?;
        drop(output);
        return match acceptor.join_blocking() {
            Outcome::Completed(result) => result,
            other => Err(format!("the listener ended: {other:?}")),
        };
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
    let streams = plan.streams.clone();
    let address = if budget.is_some() {
        SocketAddr::from((Ipv4Addr::LOCALHOST, plan.port))
    } else {
        address
    };
    let group = runtime
        .block_on(async move {
            handle
                .tcp_group(address, options, move |_, listener| {
                    serve(listener, kind, budget.clone(), streams.clone())
                })
                .await
        })
        .map_err(|error| format!("block_on: {error:?}"))?
        .map_err(|error| format!("group: {error:?}"))?;
    writeln!(output, "listening on {}", group.local_addr()).map_err(|error| format!("output: {error}"))?;
    if let Some(budget) = &plan.meter {
        // One byte requests one sample. EOF ends the server after the last measurement.
        use std::io::Read as _;
        let mut input = std::io::stdin().lock();
        let mut command = [0];
        while input.read(&mut command).map_err(|error| error.to_string())? != 0 {
            if command[0] == b'!' {
                let streams = plan.streams.as_ref().ok_or("no stream recorder")?;
                writeln!(output, "{}", streams.report()?).map_err(|error| error.to_string())?;
            } else {
                writeln!(output, "{}", budget.bound() - budget.available()).map_err(|error| error.to_string())?;
            }
        }
        return Ok(());
    }
    drop(output);
    if plan.bursts != Bursts::None {
        return burst(&runtime.handle().map_err(|error| format!("handle: {error:?}"))?, plan);
    }
    for member in group.into_tasks() {
        if let Outcome::Completed(Err(error)) = member.join_blocking() {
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
        return burst(&handle, plan);
    }
    match acceptor.join_blocking() {
        Outcome::Completed(result) => result,
        other => Err(format!("the listener ended: {other:?}")),
    }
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
async fn serve(
    mut listener: TcpListener,
    kind: Serve,
    budget: Option<Budget>,
    streams: Option<streams::Plan>,
) -> Result<(), String> {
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
            Serve::Selected => {
                if let Some(streams) = &streams {
                    task::spawn_local(streams.clone().echo(stream))
                        .map_err(|error| format!("spawn: {:?}", error.reason()))?;
                } else {
                    drop(task::spawn_local(echo_selected(stream)));
                }
            }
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
            (_, Receive::Selected(_) | Receive::Regions) => Self::Selected,
        }
    }
}

/// The limits of the send queue of each stream: a peer that reads slowly holds the echo back when
/// 8 responses or 64 KiB wait.
const SEND_LIMITS: SendLimits = SendLimits {
    regions: NonZeroU16::new(8).expect("8 is not 0"),
    bytes: NonZeroUsize::new(64 << 10).expect("64 KiB is not 0"),
};

/// Sends back each byte that `stream` receives into a provided buffer, until the end of its stream.
/// Each response goes through the send queue of the stream, which sends it while the task waits for
/// the next request. The task waits for the queue only when it has no room.
async fn echo_selected(mut stream: TcpStream) {
    if stream.set_send_limits(SEND_LIMITS).is_ok() {
        let (mut read, mut write) = stream.split();
        while let Some(buffer) = receive_selected(&mut read).await {
            if admit(&mut write, Lease::from(buffer)).await.is_err() {
                break;
            }
        }
    }
    if let Ok(close) = stream.close() {
        let _closed = close.await;
    }
}

/// Admits `lease` to the send queue of `write`, after room for it when the queue is full. Gives
/// `Err` when the write direction failed.
async fn admit(write: &mut WriteHalf<'_>, mut lease: Lease) -> Result<(), ()> {
    loop {
        match write.admit(lease) {
            Ok(_) => return Ok(()),
            Err(refused) if refused.reason() == Reason::Full => {
                lease = refused.into_inner();
                write.room(lease.initialized()).await.map_err(drop)?;
            }
            Err(_) => return Err(()),
        }
    }
}

/// The next request of `read`, in a provided buffer, or `None` at the end of the stream or at an
/// error.
async fn receive_selected(read: &mut ReadHalf<'_>) -> Option<Backing> {
    let buffer = read.recv_selected().ok()?.await.ok()?.ok()?;
    (!buffer.bytes().is_empty()).then_some(buffer)
}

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

/// Gives the movable workers the bursts of `plan` until the process ends: this thread starts the
/// tasks of each burst, which end by themselves, and sleeps to the next burst. A refused spawn
/// leaves that task out of its burst.
fn burst(handle: &Handle, plan: &Plan) -> Result<(), String> {
    let sink = if plan.bursts == Bursts::Cpu {
        None
    } else {
        let (addressed, address) = mpsc::channel();
        drop(
            handle
                .spawn_movable(sink(addressed))
                .map_err(|refused| format!("spawn: {:?}", refused.reason()))?,
        );
        Some(address.recv().map_err(|_| "the sink did not start")??)
    };
    loop {
        let until = Instant::now() + BURST;
        if plan.bursts != Bursts::Io {
            for _ in 0..plan.movable {
                drop(handle.spawn_movable(spin(until)));
            }
        }
        if let Some(address) = sink {
            for _ in 0..FLOODS {
                drop(handle.spawn_movable(flood(address, until)));
            }
        }
        std::thread::sleep(2 * BURST);
    }
}

/// Uses the CPU until `until`, and yields to the pool after each 10,000 numbers.
async fn spin(until: Instant) -> u64 {
    let mut total = 0_u64;
    while Instant::now() < until {
        for number in 0..10_000_u64 {
            total = total.wrapping_add(core::hint::black_box(number).wrapping_mul(number));
        }
        yield_once().await;
    }
    total
}

/// Returns `Pending` one time, after a wake, so the worker polls other tasks first.
async fn yield_once() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

/// Accepts each stream of a flood on a loopback listener, whose address it gives first, and
/// starts a movable task that receives the bytes of the stream.
async fn sink(addressed: mpsc::Sender<Result<SocketAddr, String>>) {
    let bound = async {
        movable::TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), TcpOptions::default())
            .map_err(|refused| format!("bind: {:?}", refused.reason()))?
            .await
            .map_err(|_| "the bind ended".to_owned())?
            .map_err(|error| format!("bind: {error}"))
    };
    let mut listener = match bound.await {
        Ok(listener) => listener,
        Err(error) => {
            drop(addressed.send(Err(error)));
            return;
        }
    };
    if addressed.send(Ok(listener.local_addr())).is_err() {
        return;
    }
    loop {
        let Ok(accept) = listener.accept() else { return };
        let Ok(Ok((stream, _peer))) = accept.await else { return };
        // A refused spawn gives the future back, and its drop closes the stream.
        drop(task::spawn_movable(drain(stream)));
    }
}

/// Receives each byte of `stream` until its end, and closes it.
async fn drain(mut stream: movable::TcpStream) {
    let mut buffer = Backing::from(Vec::with_capacity(FLOOD_BYTES));
    loop {
        let Ok(receive) = stream.recv(buffer) else { break };
        let Ok((Ok(count), mut received)) = receive.await else {
            break;
        };
        if count == 0 {
            break;
        }
        rsasync::buffer::BufferMut::truncate(&mut received, 0);
        buffer = received;
    }
    if let Ok(close) = stream.close() {
        let _closed = close.await;
    }
}

/// Connects to the sink at `address`, sends blocks of `FLOOD_BYTES` until `until`, and closes.
async fn flood(address: SocketAddr, until: Instant) {
    let Ok(connect) = movable::TcpStream::connect(address, TcpOptions::default()) else {
        return;
    };
    let Ok(Ok(mut stream)) = connect.await else { return };
    let mut lease = Lease::from(vec![0x5a_u8; FLOOD_BYTES]);
    while Instant::now() < until {
        let Ok(send) = stream.send(lease) else { break };
        match send.await {
            Ok((Ok(_), sent)) => lease = sent,
            _ => break,
        }
    }
    if let Ok(close) = stream.close() {
        let _closed = close.await;
    }
}

/// Accepts each connection on a movable listener at `address`, whose address it gives first, and
/// spawns a movable echo task for it with a pool of one buffer. A connection that gets no pool or no
/// task closes.
async fn serve_movable(
    address: SocketAddr,
    options: TcpOptions,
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
        let Ok(pool) = Pool::new(&budget, NonZeroU32::MIN, layout) else {
            continue;
        };
        // The offset spreads the stalls of the connections over their responses. A parked worker
        // makes the first poll, so the operations of the connection start at its driver.
        drop(task::spawn_movable_spread(echo_movable(stream, pool, stall, accepted)));
        accepted = accepted.wrapping_add(1);
    }
}

/// Sends back each byte that `stream` receives, until the end of its stream, with each buffer from
/// `pool`. Before every `every`-th response of `stall`, from `offset`, it holds its worker.
async fn echo_movable(mut stream: movable::TcpStream, mut pool: Pool, stall: Option<Stall>, offset: u32) {
    let mut responses = offset;
    loop {
        // The send of the last response gave its buffer back. A slow give-back gets one allocation.
        let buffer = pool
            .acquire()
            .unwrap_or_else(|_| Backing::from(Vec::with_capacity(BUFFER)));
        let Ok(receive) = stream.recv(buffer) else { break };
        let Ok((Ok(count), buffer)) = receive.await else { break };
        if count == 0 {
            break;
        }
        if let Some(stall) = stall {
            responses = responses.wrapping_add(1);
            if responses % stall.every == 0 {
                let end = Instant::now() + stall.time;
                while Instant::now() < end {
                    core::hint::spin_loop();
                }
            }
        }
        // The drop of the lease at the end of this response gives its buffer back to the pool.
        let lease = Lease::from(buffer);
        let mut sent = 0;
        while sent < lease.initialized() {
            let Some(rest) = lease.view(sent..) else { break };
            let Ok(send) = stream.send(rest) else { break };
            let Ok((Ok(count), _)) = send.await else { break };
            if count == 0 {
                break;
            }
            sent += count;
        }
        if sent < lease.initialized() {
            break;
        }
    }
    if let Ok(close) = stream.close() {
        let _closed = close.await;
    }
}
