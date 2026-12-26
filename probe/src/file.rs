//! `probe file`: random reads at a queue depth, or durable writes of one block at queue depth 1,
//! on a direct-I/O file, from a loop that owns its driver, as `driver-only.md` shows. It prints one
//! JSON line, with the turns, waits, and voluntary context switches of all of the operations, and
//! the CPU time of the process and the elapsed time of the run.

use core::alloc::Layout;
use core::future::Future;
use core::num::{NonZeroU32, NonZeroU64};
use core::pin::{Pin, pin};
use core::sync::atomic::{AtomicU64, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::io::{self, Write as _};
use std::path::PathBuf;
use std::sync::Arc;
use std::task::Wake;
use std::time::Instant;

use rsasync::buffer::{Buffer as _, BufferMut as _, Lease, Pool, WriteLoan};
use rsasync::capacity::Budget;
use rsasync::driver::{
    Backend, Cache, Config, Driver, File, FilePool, FileWait, Files, OpenOptions, Polling, WriteMode,
};

use crate::histogram::Histogram;
use crate::value;

/// The operation of each request.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Read,
    /// A write with `WriteMode::DataSync`.
    Write,
}

/// How the loop drives the driver until an operation ends.
#[derive(Clone, Copy)]
enum Drive {
    /// Submit pending work in the wait and take completions in the next turn.
    Turn,
    /// Poll and turn, and never wait.
    Spin,
}

/// The arguments of one run.
#[derive(Clone)]
pub(crate) struct Plan {
    path: PathBuf,
    kind: Kind,
    block: usize,
    /// The bytes of the file that the offsets cover.
    size: u64,
    count: u64,
    seed: u64,
    drive: Drive,
    /// The operations in flight at one time. Writes run at depth 1.
    depth: NonZeroU32,
    files: Files,
    file_wait: FileWait,
    /// Compare two identical mappings. With no selection, keep the original heap pool.
    pool: Option<Files>,
    check_offsets: bool,
    budget: NonZeroU64,
}

fn registration(arguments: &[String], name: &str) -> Result<Option<Files>, String> {
    if !arguments
        .iter()
        .any(|argument| argument.strip_prefix("--") == Some(name))
    {
        return Ok(None);
    }
    match value::<String>(arguments, name)?.as_str() {
        "plain" => Ok(Some(Files::Plain)),
        "registered" => Ok(Some(Files::Registered)),
        other => Err(format!("--{name}: {other:?} is not plain or registered")),
    }
}

fn file_wait(arguments: &[String]) -> Result<FileWait, String> {
    let has = |name: &str| arguments.iter().any(|argument| argument == name);
    Ok(if has("--host-idle") {
        FileWait::Host
    } else if has("--polled") {
        FileWait::Polled
    } else if has("--polled-on") {
        FileWait::PolledOn {
            cpu: value(arguments, "polled-on")?,
            idle: Duration::from_millis(1),
        }
    } else {
        FileWait::Bounded
    })
}

impl Plan {
    /// Parses `--path P --op read|write --block BYTES --size BYTES --count N --seed N
    /// --drive turn|spin`, and `--depth N` for reads (1 when absent).
    pub(crate) fn parse(arguments: &[String]) -> Result<Self, String> {
        let kind = match value::<String>(arguments, "op")?.as_str() {
            "read" => Kind::Read,
            "write" => Kind::Write,
            other => return Err(format!("--op: {other:?} is not read or write")),
        };
        let drive = match value::<String>(arguments, "drive")?.as_str() {
            "turn" => Drive::Turn,
            "spin" => Drive::Spin,
            other => return Err(format!("--drive: {other:?} is not turn or spin")),
        };
        let depth = if arguments.iter().any(|argument| argument == "--depth") {
            value(arguments, "depth")?
        } else {
            NonZeroU32::MIN
        };
        if kind == Kind::Write && depth != NonZeroU32::MIN {
            return Err("--depth: a write runs at depth 1".to_owned());
        }
        let block = value::<core::num::NonZeroUsize>(arguments, "block")?.get();
        let budget = (u64::from(depth.get()) + 4)
            .checked_mul(block as u64)
            .and_then(|amount| amount.checked_add(1 << 20))
            .and_then(NonZeroU64::new)
            .ok_or("the pool budget exceeds u64")?;
        let pool = registration(arguments, "pool")?;
        let files = registration(arguments, "files")?;
        let fixed = arguments.iter().any(|arg| arg == "--fixed");
        if fixed && (pool.is_some() || files.is_some()) {
            return Err("--fixed already registers the buffer and file".to_owned());
        }
        if pool.is_some() && (kind != Kind::Read || block != 4096) {
            return Err("--pool needs 4096-byte reads of the offset fixture".to_owned());
        }
        Ok(Self {
            path: value(arguments, "path")?,
            kind,
            block,
            budget,
            files: if fixed {
                Files::Registered
            } else {
                files.unwrap_or_default()
            },
            pool: if fixed { Some(Files::Registered) } else { pool },
            file_wait: file_wait(arguments)?,
            check_offsets: pool.is_some(),
            size: value(arguments, "size")?,
            count: value::<NonZeroU64>(arguments, "count")?.get(),
            seed: value(arguments, "seed")?,
            drive,
            depth,
        })
    }
}

/// The work of the loop for the operations of a run.
#[derive(Default)]
struct Counts {
    turns: u64,
    waits: u64,
}

impl Drive {
    fn turn(self, driver: &mut Driver) -> Result<bool, String> {
        match self {
            Self::Turn => driver.turn_before_wait(),
            Self::Spin => driver.turn(),
        }
        .map(|turn| turn.more())
        .map_err(|error| format!("turn: {error}"))
    }
}

/// Polls `future` and drives `driver` in the form of `drive`, until the future gives its output.
fn run_to_end<F: Future>(
    driver: &mut Driver,
    future: F,
    drive: Drive,
    counts: &mut Counts,
) -> Result<F::Output, String> {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    // With only one operation, a pending file call on this ring has already queued its entry.
    let mut more = false;
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return Ok(output);
        }
        if !more && matches!(drive, Drive::Turn) {
            counts.waits += 1;
            driver.wait().map_err(|error| format!("wait: {error}"))?;
        }
        counts.turns += 1;
        more = driver.turn().map_err(|error| format!("turn: {error}"))?.more();
    }
}

/// The CPU time in nanoseconds and voluntary context switches of this process.
#[expect(unsafe_code, reason = "getrusage writes only the supplied Linux rusage")]
fn usage() -> Result<(u64, u64), String> {
    // Linux 6.1 include/uapi/linux/resource.h, x86_64 and arm64. Each timeval has seconds
    // and microseconds. musl 1.2 sys/resource.h reserves 16 more words after ru_nivcsw.
    #[repr(C)]
    #[derive(Default)]
    struct Usage {
        user: [i64; 2],
        system: [i64; 2],
        counters: [i64; 12],
        voluntary: u64,
        involuntary: u64,
        #[cfg(any(target_env = "musl", target_env = "ohos"))]
        reserved: [i64; 16],
    }
    const _: () = {
        assert!(core::mem::offset_of!(Usage, user) == 0);
        assert!(core::mem::offset_of!(Usage, system) == 16);
        assert!(core::mem::offset_of!(Usage, voluntary) == 128);
        assert!(
            size_of::<Usage>()
                == if cfg!(any(target_env = "musl", target_env = "ohos")) {
                    272
                } else {
                    144
                }
        );
    };
    unsafe extern "C" {
        fn getrusage(who: core::ffi::c_int, usage: *mut Usage) -> core::ffi::c_int;
    }
    let mut usage = Usage::default();
    // SAFETY: RUSAGE_SELF writes one rusage into the live, exclusive buffer.
    if unsafe { getrusage(0, &raw mut usage) } != 0 {
        return Err(format!("getrusage: {}", io::Error::last_os_error()));
    }
    let micros = |[s, us]: [i64; 2]| i128::from(s) * 1_000_000 + i128::from(us);
    let cpu = (micros(usage.user) + micros(usage.system)) * 1000;
    Ok((u64::try_from(cpu).map_err(|_| "invalid CPU time")?, usage.voluntary))
}

/// The proportional set size of this process in KiB.
fn pss() -> Result<u64, String> {
    std::fs::read_to_string("/proc/self/smaps_rollup")
        .map_err(|error| format!("smaps_rollup: {error}"))?
        .lines()
        .find_map(|line| line.strip_prefix("Pss:"))
        .and_then(|text| text.split_ascii_whitespace().next()?.parse().ok())
        .ok_or_else(|| "missing Pss in smaps_rollup".to_owned())
}

/// The probe opens one file. A table can exist even if its only update failed.
fn registered_file() -> io::Result<bool> {
    for fd in std::fs::read_dir("/proc/self/fdinfo")? {
        let info = std::fs::read_to_string(fd?.path())?;
        if let Some((_, files)) = info.split_once("UserFiles:") {
            return Ok(files
                .lines()
                .skip(1)
                .take_while(|line| !line.starts_with("UserBufs:"))
                .any(|line| !line.ends_with("<none>")));
        }
    }
    Ok(false)
}

/// The offsets of a run: a xorshift64 generator, at a block of the file.
struct Offsets {
    state: u64,
    blocks: u64,
    block: u64,
}

impl Offsets {
    fn next(&mut self) -> u64 {
        self.state ^= self.state << 13;
        self.state ^= self.state >> 7;
        self.state ^= self.state << 17;
        self.state % self.blocks * self.block
    }
}

/// Gives an error unless the operation at `offset` moved one whole block of `plan`.
fn whole(count: io::Result<usize>, offset: u64, plan: &Plan) -> Result<(), String> {
    let count = count.map_err(|error| format!("at {offset}: {error}"))?;
    if count == plan.block {
        Ok(())
    } else {
        Err(format!("at {offset}: {count} of {} bytes", plan.block))
    }
}

/// Runs `plan`, and prints its JSON line.
pub(crate) fn run(plan: &Plan) -> Result<(), String> {
    let config = Config::new()
        .backend(Backend::IoUring)
        .files(plan.files)
        .file_wait(plan.file_wait);
    let mut driver = Driver::new(config).map_err(|error| format!("driver: {error}"))?;
    if driver.report().files() != plan.files {
        return Err("the ring refused the file table".to_owned());
    }
    let options = OpenOptions::new().write(plan.kind == Kind::Write).cache(Cache::Direct);
    let open = driver
        .open_file(&plan.path, options)
        .map_err(|refused| format!("open: {refused}"))?;
    let file = run_to_end(&mut driver, open, Drive::Turn, &mut Counts::default())?
        .map_err(|ended| format!("open: {ended}"))?
        .map_err(|error| format!("open: {error}"))?;
    let polls = matches!(plan.file_wait, FileWait::Polled | FileWait::PolledOn { .. });
    let polling = driver.file_polling(&file);
    if polls && polling != Polling::On {
        return Err(format!("no poll ends the operations: {polling:?}"));
    }
    if plan.files == Files::Registered && !registered_file().map_err(|error| format!("fdinfo: {error}"))? {
        return Err("the ring refused the file descriptor".to_owned());
    }
    let mut output = Vec::new();
    let mut latency = Histogram::default();
    if plan.pool.is_some() {
        // Warm the driver and release the first mapping before the baseline sample.
        let warm = Plan {
            count: 512,
            seed: u64::MAX,
            ..plan.clone()
        };
        sample(&mut driver, &file, &warm, &mut latency, &mut output)?;
        // Keep the recorder resident across the baseline, loaded and drained samples.
        latency.clear();
        output.clear();
    }
    sample(&mut driver, &file, plan, &mut latency, &mut output)?;
    let close = driver.close_file(file).map_err(|refused| format!("close: {refused}"))?;
    run_to_end(&mut driver, close, Drive::Turn, &mut Counts::default())?.map_err(|ended| format!("close: {ended}"))?;
    io::stdout()
        .lock()
        .write_all(&output)
        .map_err(|error| format!("output: {error}"))
}

fn sample(
    driver: &mut Driver,
    file: &File,
    plan: &Plan,
    latency: &mut Histogram,
    output: &mut Vec<u8>,
) -> Result<(), String> {
    let alignment = file.alignment().ok_or("the file has no direct-I/O alignment")?;
    let align = (alignment.memory().max(alignment.offset()) as usize).max(4096);
    let slot = Layout::from_size_align(plan.block, align).map_err(|error| format!("slot: {error}"))?;
    let blocks = plan.size / plan.block as u64;
    if blocks == 0 || !plan.block.is_multiple_of(align) {
        return Err(format!(
            "--block {} needs a multiple of {align} below --size",
            plan.block
        ));
    }
    let warm = plan.pool.map(|_| pss()).transpose()?;
    let budget = Budget::new(plan.budget);
    let setup = Instant::now();
    let (mut mapped, mut registration) = (0, 0);
    let mut pool = if let Some(mode) = plan.pool {
        let pool = FilePool::new(&budget, plan.depth, slot).map_err(|error| format!("pool: {error}"))?;
        mapped = pool.mapped_bytes();
        match mode {
            Files::Plain => pool.into_plain(),
            Files::Registered => {
                let start = Instant::now();
                let pool = driver
                    .register_file_pool(pool)
                    .map_err(|error| format!("pin: {error}"))?;
                registration = nanos(start);
                pool
            }
        }
    } else {
        Pool::new(&budget, plan.depth, slot).map_err(|error| format!("pool: {error}"))?
    };
    let setup = nanos(setup);
    let charged = budget.bound() - budget.available();
    // xorshift64: a seed of 0 would stay 0.
    let mut offsets = Offsets {
        state: plan.seed.max(1),
        blocks,
        block: plan.block as u64,
    };

    let mut counts = Counts::default();
    let work = match plan.kind {
        Kind::Read => read,
        Kind::Write => write,
    };
    let (cpu_before, switches_before) = usage()?;
    let started = Instant::now();
    work(driver, file, &mut pool, plan, &mut offsets, latency, &mut counts)?;
    let elapsed = nanos(started);
    let (cpu, switches) = usage()?;
    let cpu = cpu.checked_sub(cpu_before).ok_or("CPU time went back")?;
    let switches = switches.checked_sub(switches_before).ok_or("switch count went back")?;
    let loaded = plan.pool.map(|_| pss()).transpose()?;
    let drain = Instant::now();
    let pinned = if plan.pool == Some(Files::Registered) {
        driver
            .unregister_file_pool()
            .map_err(|error| format!("unpin: {error}"))?;
        mapped
    } else {
        0
    };
    drop(pool);
    let teardown = nanos(drain);
    if budget.available() != budget.bound() {
        return Err("the file pool kept a charge after drain".to_owned());
    }
    let memory = match (warm, loaded) {
        (Some(before), Some(peak)) => format!(r#","pss_kib":[{before},{peak},{}]"#, pss()?),
        _ => String::new(),
    };
    let files = plan.files;
    writeln!(
        output,
        "{{\"op\":\"{}\",\"block\":{},\"drive\":\"{}\",\"depth\":{},\"count\":{},\"latency_ns\":{{\"p50\":{},\
         \"p99\":{},\"p999\":{},\"max\":{}}},\"turns\":{},\"waits\":{},\"switches\":{switches},\"cpu_ns\":{cpu},\
         \"elapsed_ns\":{elapsed},\"files\":\"{files:?}\",\"mapped_bytes\":{mapped},\"pinned_bytes\":{pinned},\
         \"charged_bytes\":{charged},\"setup_ns\":{setup},\"registration_ns\":{registration},\"teardown_ns\":{teardown}{memory}}}",
        match plan.kind {
            Kind::Read => "read",
            Kind::Write => "write",
        },
        plan.block,
        match plan.drive {
            Drive::Turn => "turn",
            Drive::Spin => "spin",
        },
        plan.depth,
        latency.total(),
        latency.percentile(1, 2),
        latency.percentile(99, 100),
        latency.percentile(999, 1000),
        latency.max(),
        counts.turns,
        counts.waits,
    )
    .map_err(|error| format!("output: {error}"))
}

/// The places whose read the driver woke: one bit for each place.
struct Woken(Box<[AtomicU64]>);

impl Woken {
    fn set(&self, place: usize) {
        // Ordering: `Relaxed`: the driver wakes on the thread of the loop.
        self.0[place / 64].fetch_or(1 << (place % 64), Ordering::Relaxed);
    }
}

/// The waker of the read in one place of the loop.
struct Place {
    woken: Arc<Woken>,
    index: usize,
}

impl Wake for Place {
    fn wake(self: Arc<Self>) {
        self.woken.set(self.index);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.set(self.index);
    }
}

/// Keeps `plan.depth` reads in flight on `file` until `plan.count` reads ended. Each place has its
/// own waker, so the loop polls a read only at its start and after its completion, as an executor
/// polls a task: the cost of a pass does not grow with the depth. A read that ends starts the next
/// one before the next turn submits.
fn read(
    driver: &mut Driver,
    file: &File,
    pool: &mut Pool,
    plan: &Plan,
    offsets: &mut Offsets,
    latency: &mut Histogram,
    counts: &mut Counts,
) -> Result<(), String> {
    let depth = plan.depth.get() as usize;
    if depth == 1 && !plan.check_offsets {
        let mut buffer = pool.acquire().map_err(|error| format!("acquire: {error}"))?;
        for _ in 0..plan.count {
            let offset = offsets.next();
            let start = Instant::now();
            let read = driver
                .read_at(file, buffer, offset)
                .map_err(|refused| format!("read: {refused}"))?;
            let (count, returned) =
                run_to_end(driver, read, plan.drive, counts)?.map_err(|ended| format!("read: {ended}"))?;
            whole(count, offset, plan)?;
            latency.record(nanos(start));
            buffer = returned;
            buffer.truncate(0);
        }
        return Ok(());
    }
    let woken = Arc::new(Woken((0..depth.div_ceil(64)).map(|_| AtomicU64::new(0)).collect()));
    let wakers: Vec<Waker> = (0..depth)
        .map(|index| {
            Waker::from(Arc::new(Place {
                woken: Arc::clone(&woken),
                index,
            }))
        })
        .collect();
    let mut reads: Vec<_> = (0..depth).map(|_| None).collect();
    let mut free: Vec<usize> = (0..depth).collect();
    let (mut started, mut ended) = (0, 0);
    // The last turn had no more work, and no read ended after it: the loop waits.
    let mut idle = false;
    while ended < plan.count {
        while started < plan.count
            && let Some(place) = free.pop()
        {
            let offset = offsets.next();
            let buffer = pool.acquire().map_err(|error| format!("acquire: {error}"))?;
            let start = Instant::now();
            let read = driver
                .read_at(file, buffer, offset)
                .map_err(|refused| format!("read: {refused}"))?;
            reads[place] = Some((start, offset, read));
            // The first poll gives the read the waker of its place.
            woken.set(place);
            started += 1;
        }
        let mut progress = false;
        for (word, bits) in woken.0.iter().enumerate() {
            // Ordering: `Relaxed`, as in `Woken::set`.
            let mut bits = bits.swap(0, Ordering::Relaxed);
            while bits != 0 {
                let place = word * 64 + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let Some((start, offset, read)) = &mut reads[place] else {
                    continue;
                };
                let Poll::Ready(output) = Pin::new(read).poll(&mut Context::from_waker(&wakers[place])) else {
                    continue;
                };
                let (count, buffer) = output.map_err(|ended| format!("read: {ended}"))?;
                whole(count, *offset, plan)?;
                if plan.check_offsets
                    && buffer
                        .bytes()
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .any(|word| *word != offset.to_le_bytes())
                {
                    return Err(format!("unexpected file contents at {offset}"));
                }
                latency.record(nanos(*start));
                reads[place] = None;
                free.push(place);
                ended += 1;
                progress = true;
            }
        }
        if progress {
            idle = false;
            continue;
        }
        if idle && matches!(plan.drive, Drive::Turn) {
            counts.waits += 1;
            driver.wait().map_err(|error| format!("wait: {error}"))?;
        }
        counts.turns += 1;
        idle = !plan.drive.turn(driver)?;
    }
    Ok(())
}

/// Runs `plan.count` durable writes on `file`, one at a time.
fn write(
    driver: &mut Driver,
    file: &File,
    pool: &mut Pool,
    plan: &Plan,
    offsets: &mut Offsets,
    latency: &mut Histogram,
    counts: &mut Counts,
) -> Result<(), String> {
    // Reuse the aligned page. Only the lease of the current write can share it.
    struct Page(Arc<rsasync::buffer::Backing>);

    impl AsRef<[u8]> for Page {
        fn as_ref(&self) -> &[u8] {
            self.0.bytes()
        }
    }

    let mut loan = WriteLoan::new(pool.acquire().map_err(|error| format!("acquire: {error}"))?);
    let mut bytes = vec![0; plan.block];
    let mut key = [0; 32];
    key[..8].copy_from_slice(&plan.seed.to_le_bytes());
    rsasync::runtime::ChaCha20Rng::from_seed(key).fill_bytes(&mut bytes);
    loan.fill_from(&bytes);
    let mut page = Arc::new(loan.into_inner());
    let epoch = Instant::now();
    for _ in 0..plan.count {
        let offset = offsets.next();
        let start = Instant::now();
        // As in fio's small_content_scramble, stamp the first line of each sector
        // with the time and one of its eight lines with the file offset.
        let stamp = start.duration_since(epoch);
        let nanos_in_second = u64::from(stamp.subsec_nanos()).to_le_bytes();
        let line = usize::from(nanos_in_second[0] % 8) * 64;
        let bytes = Arc::get_mut(&mut page).ok_or("write still owns the page")?.bytes_mut();
        for (i, sector) in bytes.as_chunks_mut::<512>().0.iter_mut().enumerate() {
            sector[line..line + 8].copy_from_slice(&(offset + i as u64 * 512).to_le_bytes());
            sector[48..56].copy_from_slice(&stamp.as_secs().to_le_bytes());
            sector[56..64].copy_from_slice(&nanos_in_second);
        }
        let lease =
            Lease::from_owner(Page(page.clone()), page.allocation_size()).map_err(|_| "write lease allocation")?;
        let write = driver
            .write_at(file, lease, offset, WriteMode::DataSync)
            .map_err(|refused| format!("write: {refused}"))?;
        let (count, returned) =
            run_to_end(driver, write, plan.drive, counts)?.map_err(|ended| format!("write: {ended}"))?;
        drop(returned);
        latency.record(nanos(start));
        whole(count, offset, plan)?;
    }
    Ok(())
}

/// The nanoseconds since `start`.
fn nanos(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}
