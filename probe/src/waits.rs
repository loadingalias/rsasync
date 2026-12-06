//! The ready waits of the tasks of the server, from the instrumentation hook of rsasync (the feature
//! `waits`): the time from the first wake of a task to its next poll, the wait of a ready task in a
//! queue or a list. A diagnosis of the tail of a cell of the guard (R537): with the latency of the
//! client, it tells whether a request waited as a ready task or for its completion. Each second,
//! the server prints one line with the percentiles since its start, so the last line of its log
//! covers the whole window.

use core::hash::{Hash as _, Hasher as _};
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::collections::hash_map::DefaultHasher;
use std::io::Write as _;
use std::sync::OnceLock;
use std::time::Instant;

use rsasync::hook::{self, Event, Hook, TaskId};

/// The places of the table of tasks: a power of two above the tasks of the server.
const PLACES: usize = 1 << 16;
/// The width of a bucket, and the buckets: up to 40 ms, and the last one above it.
const BUCKET_NANOS: u64 = 10_000;
const BUCKETS: usize = 4_001;

struct Waits {
    /// For each place: the instant of the first wake since the last poll, in nanoseconds, or 0.
    woken: Box<[AtomicU64]>,
    ready: Box<[AtomicU64]>,
}

fn now() -> u64 {
    static BASE: OnceLock<Instant> = OnceLock::new();
    let base = *BASE.get_or_init(Instant::now);
    u64::try_from(base.elapsed().as_nanos()).unwrap_or(u64::MAX).max(1)
}

fn place(task: TaskId) -> usize {
    let mut hasher = DefaultHasher::new();
    task.hash(&mut hasher);
    usize::try_from(hasher.finish()).unwrap_or(0) % PLACES
}

fn record(buckets: &[AtomicU64], nanos: u64) {
    let bucket = usize::try_from(nanos / BUCKET_NANOS)
        .unwrap_or(usize::MAX)
        .min(BUCKETS - 1);
    buckets[bucket].fetch_add(1, Ordering::Relaxed);
}

/// The percentiles 50, 99, and 99.9 of `buckets`, in microseconds, and the count.
fn percentiles(buckets: &[AtomicU64]) -> (u64, u64, u64, u64) {
    let counts: Vec<u64> = buckets.iter().map(|count| count.load(Ordering::Relaxed)).collect();
    let total: u64 = counts.iter().sum();
    let at = |per_mille: u64| {
        let wanted = total.saturating_mul(per_mille).div_ceil(1000).max(1);
        let mut seen = 0;
        for (bucket, count) in counts.iter().enumerate() {
            seen += count;
            if seen >= wanted {
                return (bucket as u64 + 1) * BUCKET_NANOS / 1000;
            }
        }
        0
    };
    (at(500), at(990), at(999), total)
}

impl Hook for Waits {
    fn event(&self, event: Event) {
        match event {
            Event::Wake { task, .. } => {
                let _first = self.woken[place(task)].compare_exchange(0, now(), Ordering::Relaxed, Ordering::Relaxed);
            }
            Event::Poll { task, .. } => {
                let woken = self.woken[place(task)].swap(0, Ordering::Relaxed);
                if woken != 0 {
                    record(&self.ready, now().saturating_sub(woken));
                }
            }
            _ => {}
        }
    }
}

/// Installs the consumer, and prints its line each second on standard output.
pub(crate) fn start() -> Result<(), String> {
    let table = || (0..PLACES).map(|_| AtomicU64::new(0)).collect::<Box<[_]>>();
    let buckets = || (0..BUCKETS).map(|_| AtomicU64::new(0)).collect::<Box<[_]>>();
    let waits: &'static Waits = Box::leak(Box::new(Waits {
        woken: table(),
        ready: buckets(),
    }));
    hook::install(waits).map_err(|error| error.to_string())?;
    std::thread::spawn(move || {
        loop {
            std::thread::sleep(Duration::from_secs(1));
            let (p50, p99, p999, polls) = percentiles(&waits.ready);
            let mut output = std::io::stdout().lock();
            let _printed = writeln!(
                output,
                "ready waits since start, us: p50 {p50} p99 {p99} p999 {p999}; polls {polls}"
            )
            .and_then(|()| output.flush());
        }
    });
    Ok(())
}
