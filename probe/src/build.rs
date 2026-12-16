//! A build command on the calling thread. The OS observer takes each sample outside the runtime.

mod children;

use core::error::Error;
use core::future::poll_fn;
use core::task::Poll;
use core::time::Duration;
use std::io::{self, Write};
use std::thread;
use std::time::Instant;

use rsasync::blocking;
use rsasync::driver::{Backend, Config};
use rsasync::runtime::{Builder, Runtime};

type Result<T> = core::result::Result<T, Box<dyn Error>>;

pub(crate) fn run(args: &[String]) -> Result<()> {
    let Some((mode, rest)) = args.split_first() else {
        return Err("use probe build costs, children, floor or service".into());
    };
    if mode == "child" && rest.is_empty() {
        return children::child();
    }
    let backend = match rest.first().map(String::as_str) {
        #[cfg(target_os = "linux")]
        Some("epoll") => Backend::Epoll,
        #[cfg(target_os = "linux")]
        Some("uring") => Backend::IoUring,
        #[cfg(target_os = "windows")]
        Some("iocp") => Backend::Iocp,
        #[cfg(target_os = "macos")]
        Some("kqueue") => Backend::Kqueue,
        _ => return Err("specify a native backend (epoll, uring, kqueue or iocp)".into()),
    };
    let config = Config::new().backend(backend);
    match (mode.as_str(), &rest[1..]) {
        ("costs", []) => costs(config),
        ("children", [count]) => children::measure(config, count.parse()?, 1),
        ("children", [count, drains]) => children::measure(config, count.parse()?, drains.parse()?),
        ("floor", [count]) => children::reference(config, count.parse()?),
        #[cfg(target_os = "linux")]
        ("service", [count]) => children::service(config, count.parse()?, "2"),
        #[cfg(target_os = "linux")]
        ("service", [count, plan]) => children::service(config, count.parse()?, plan),
        _ => Err(
            "use probe build costs BACKEND, children BACKEND COUNT [DRAINS], floor BACKEND COUNT or service BACKEND COUNT [1|2|serial|overlap|reuse|alternate]"
                .into(),
        ),
    }
}

fn builder(config: Config) -> Builder {
    Runtime::builder()
        .driver(config)
        .receive_buffers(None)
        .blocking(Some(blocking::Config::new().threads(2)))
        .compute(Some(blocking::Config::new().threads(1)))
}

/// Include the thread and its join in the cost of a root. No runtime starts in a child.
fn root<T: Send>(work: impl FnOnce() -> Result<T> + Send) -> Result<T> {
    thread::scope(|scope| {
        let thread = thread::Builder::new()
            .stack_size(8 << 20)
            .spawn_scoped(scope, move || work().map_err(|error| error.to_string()))?;
        Ok(thread.join().map_err(|_| "the root thread panicked")??)
    })
}

async fn yield_once() {
    let mut first = true;
    poll_fn(|cx| {
        if !first {
            return Poll::Ready(());
        }
        first = false;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// The five costs of the build adapter. Keep each sample count and the order of the two jobs.
fn costs(config: Config) -> Result<()> {
    let mut starts = [0; 201];
    for start in &mut starts {
        let began = Instant::now();
        let runtime = builder(config).build()?;
        root(move || {
            let _handle = runtime.handle()?;
            Ok(runtime.block_on(async {})?)
        })?;
        *start = nanos(began.elapsed());
    }
    starts.sort_unstable();
    let runtime = builder(config).build()?;
    let [yield_ns, round_trip_ns, wake_p99_ns, idle_polls] = root(move || {
        let handle = runtime.handle()?;
        let compute = handle.compute().ok_or("the compute service is missing")?;
        runtime
            .block_on(async {
                let mut yields = [0; 15];
                for sample in &mut yields {
                    let began = Instant::now();
                    for _ in 0..2000 {
                        yield_once().await;
                    }
                    *sample = nanos(began.elapsed()) / 2000;
                }
                let mut trips = [0; 2001];
                let mut wakes = [0; 2001];
                for (trip, wake) in trips.iter_mut().zip(&mut wakes) {
                    let began = Instant::now();
                    compute.submit(|| ())?.wait().await?;
                    *trip = nanos(began.elapsed());
                    let ended = compute.submit(Instant::now)?.wait().await?;
                    *wake = nanos(ended.elapsed());
                }
                let mut idle = compute.submit(|| thread::sleep(Duration::from_millis(200)))?;
                let mut wait = core::pin::pin!(idle.wait());
                let mut polls = 0;
                poll_fn(|cx| {
                    polls += 1;
                    wait.as_mut().poll(cx)
                })
                .await?;
                yields.sort_unstable();
                trips.sort_unstable();
                wakes.sort_unstable();
                Ok([yields[7], trips[1000], wakes[1980], polls])
            })
            .map_err(|error| error.to_string())?
    })?;
    let start_ns = starts[100];
    writeln!(
        io::stdout(),
        r#"{{"start_ns":{start_ns},"yield_ns":{yield_ns},"round_trip_ns":{round_trip_ns},"wake_p99_ns":{wake_p99_ns},"idle_polls":{idle_polls}}}"#
    )?;
    let mut missed = Vec::new();
    for (name, value, limit) in [
        ("start_ns", start_ns, 500_000),
        ("yield_ns", yield_ns, 20_000),
        ("round_trip_ns", round_trip_ns, 20_000),
        ("wake_p99_ns", wake_p99_ns, 50_000),
        ("idle_polls", idle_polls, 2),
    ] {
        if value > limit {
            missed.push(format!("{name} {value} > {limit}"));
        }
    }
    if !missed.is_empty() {
        return Err(missed.join(", ").into());
    }
    Ok(())
}

fn nanos(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_nanos()).expect("a measurement lasts less than 584 years")
}
