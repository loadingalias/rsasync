//! Keep every child alive until both pipes and its own exit wait have a reader.
//! Release one at a time. A poll of another child's wait then has one identifiable cause.

use core::cell::Cell;
use core::future::poll_fn;
use core::num::NonZeroU64;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::process::{self, Command, Stdio};
use std::rc::Rc;
use std::time::Instant;

use rsasync::blocking;
use rsasync::buffer::{Backing, Buffer as _};
use rsasync::capacity::Budget;
use rsasync::clock::NativeClock;
use rsasync::driver::{Call, ChildOptions, Config, Driver, End};
use rsasync::local::{Child, PipeReader, PipeWriter};
use rsasync::runtime::DEFAULT_BUDGET;
use rsasync::task::{JoinHandle, Outcome, spawn_local, timer};
use rsasync::time::{Deadline, Suspend};

use super::{Result, builder, nanos, root, yield_once};

const LIMIT: u32 = 1024;
const TIMEOUT: Duration = Duration::from_secs(120);

/// The diagnostic stages include all supervisor threads. The command clock counts its own thread only.
#[derive(Default)]
struct Cpu {
    clock: Option<fn() -> io::Result<u64>>,
    command_clock: Option<fn() -> io::Result<u64>>,
    current_cpu: Option<fn() -> io::Result<u32>>,
    command_cpus: Vec<[u32; 2]>,
    last: u64,
    totals: BTreeMap<&'static str, u64>,
    launches: Vec<std::thread::ThreadId>,
}

impl Cpu {
    fn begin(&mut self) -> Result<()> {
        #[cfg(target_os = "linux")]
        if let Some(mode) = std::env::var_os("PROBE_BUILD_CPU") {
            self.clock = Some(crate::time::process_cpu_ns);
            if mode == "cpu" {
                self.command_clock = Some(crate::time::thread_cpu_ns);
            }
        }
        if let Some(read) = self.clock {
            self.last = read()?;
        }
        Ok(())
    }

    fn end(&mut self, stage: &'static str) -> Result<()> {
        if let Some(read) = self.clock {
            let now = read()?;
            *self.totals.entry(stage).or_default() += now.checked_sub(self.last).ok_or("CPU clock went backwards")?;
            self.last = now;
        }
        Ok(())
    }
}

/// Only the requested macOS observation reads a counter after each wait and both drains.
struct Reaps {
    read: Option<fn() -> io::Result<u64>>,
    samples: Vec<[u64; 2]>,
}

impl Reaps {
    fn new(count: u32) -> Self {
        #[cfg(target_os = "macos")]
        let read = std::env::var_os("PROBE_BUILD_EXITS").map(|_| child_elapsed_ticks as fn() -> _);
        #[cfg(not(target_os = "macos"))]
        let read = None;
        Self {
            read,
            samples: Vec::with_capacity(if read.is_some() { count as usize } else { 0 }),
        }
    }

    fn record(&mut self, pid: u32) -> io::Result<()> {
        if let Some(read) = self.read {
            self.samples.push([u64::from(pid), read()?]);
        }
        Ok(())
    }
}

#[cfg(target_os = "macos")]
#[expect(unsafe_code, reason = "libproc writes one rusage_info_v1 into the supplied 18 words")]
fn child_elapsed_ticks() -> io::Result<u64> {
    // macOS 27.2 SDK, sys/resource.h and libproc.h. Only the last field of rusage_info_v1 is needed.
    #[derive(Default)]
    #[repr(C)]
    struct Usage {
        preceding: [u64; 17],
        child_elapsed_abstime: u64,
    }
    const _: () = {
        assert!(size_of::<Usage>() == 144);
        assert!(align_of::<Usage>() == 8);
        assert!(core::mem::offset_of!(Usage, child_elapsed_abstime) == 136);
    };
    unsafe extern "C" {
        fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut *mut core::ffi::c_void) -> i32;
    }
    let pid = i32::try_from(process::id()).map_err(|_| io::ErrorKind::InvalidInput)?;
    let mut usage = Usage::default();
    // SAFETY: The writable buffer has the layout of RUSAGE_INFO_V1 for the duration of the call.
    if unsafe { proc_pid_rusage(pid, 1, (&raw mut usage).cast()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(usage.child_elapsed_abstime)
}

fn plan(config: Config, count: u32) -> Result<Config> {
    if !(1..=LIMIT).contains(&count) {
        return Err("the child count must be in 1..=1024".into());
    }
    // Three pipes, one exit and two reads per child. Keep room for spawn, release and close.
    Ok(config.children(LIMIT).resources(3 * LIMIT).operations(3 * LIMIT + 8))
}

fn command() -> Result<Command> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(["build", "child"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    Ok(command)
}

/// Windows reports process exit in UTC. Use the same epoch for the marker and the root.
fn child_stamp(clock: NativeClock) -> Result<u64> {
    if cfg!(windows) {
        let utc = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
        Ok(u64::try_from(utc.as_nanos())?)
    } else {
        Ok(clock.now().as_nanos())
    }
}

/// An end of input releases the process, also if the supervisor dies.
pub(super) fn child() -> Result<()> {
    let clock = NativeClock::new(Suspend::Pauses)?;
    let mut out = io::stdout().lock();
    out.write_all(b"o")?;
    out.flush()?;
    io::stderr().write_all(b"e")?;
    if io::stdin().read(&mut [0])? != 0 {
        return Err("the supervisor sent unexpected input".into());
    }
    io::stderr().write_all(b"!")?;
    out.write_all(&child_stamp(clock)?.to_le_bytes())?;
    out.flush()?;
    Ok(())
}

/// The observer samples the process tree before it writes the next byte.
fn sample(phase: &str, budget: Option<&Budget>, pids: &[u32]) -> Result<()> {
    let charged = budget.map_or(0, |b| b.bound() - b.available());
    writeln!(
        io::stdout(),
        r#"{{"phase":"{phase}","charged_bytes":{charged},"pids":{pids:?}}}"#
    )?;
    io::stdout().flush()?;
    let mut answer = [0];
    io::stdin().read_exact(&mut answer)?;
    if answer != *b"+" {
        return Err("the observer refused the sample".into());
    }
    Ok(())
}

#[derive(Default)]
struct Polls {
    armed: Cell<u32>,
    releasing: Cell<Option<u32>>,
    unrelated: Cell<u32>,
}

struct Waiting {
    pid: u32,
    input: PipeWriter,
    wait: JoinHandle<Result<()>>,
    stdout: JoinHandle<Result<Backing>>,
    stderr: JoinHandle<Result<Backing>>,
}

async fn ready(mut pipe: PipeReader, marker: u8, polls: Rc<Polls>) -> Result<JoinHandle<Result<Backing>>> {
    let (n, first) = pipe.recv(Backing::from(Vec::with_capacity(1)))?.await?;
    if n? != 1 || first.bytes() != [marker] {
        return Err("missing child pipe marker".into());
    }
    Ok(spawn_local(async move {
        // Eight timestamp bytes and one spare byte distinguish EOF from a full buffer.
        let mut bytes = Backing::from(Vec::with_capacity(9));
        polls.armed.update(|n| n + 1);
        for _ in 0..9 {
            let (n, filled) = pipe.recv(bytes)?.await?;
            bytes = filled;
            if n? == 0 {
                pipe.close()?.await?;
                return Ok(bytes);
            }
            if bytes.bytes().len() > 8 {
                break;
            }
        }
        Err("too many bytes on a child pipe".into())
    })?)
}

async fn start(polls: &Rc<Polls>, cpu: &mut Cpu) -> Result<(Waiting, u64)> {
    let command = command()?;
    cpu.end("prepare")?;
    let started = Instant::now();
    let spawn = Child::spawn(command, ChildOptions::new().end(End::Kill))?;
    cpu.end("submit")?;
    let mut child = spawn.await??;
    let elapsed = nanos(started.elapsed());
    cpu.end("spawn")?;
    let pid = child.id();
    let input = child.stdin.take().ok_or("missing stdin")??;
    let stdout = ready(child.stdout.take().ok_or("missing stdout")??, b'o', polls.clone()).await?;
    let stderr = ready(child.stderr.take().ok_or("missing stderr")??, b'e', polls.clone()).await?;
    let polls = polls.clone();
    let wait = spawn_local(async move {
        let mut wait = pin!(child.wait());
        let mut first = true;
        let status = poll_fn(|cx| {
            if first {
                first = false;
                polls.armed.update(|n| n + 1);
            } else if polls.releasing.get() != Some(pid) {
                polls.unrelated.update(|n| n + 1);
            }
            wait.as_mut().poll(cx)
        })
        .await??;
        if !status.success() || polls.releasing.get() != Some(pid) {
            return Err(format!("child {pid} ended out of turn or failed with {status}").into());
        }
        Ok(())
    })?;
    Ok((
        Waiting {
            pid,
            input,
            wait,
            stdout,
            stderr,
        },
        elapsed,
    ))
}

async fn joined<T>(handle: JoinHandle<Result<T>>) -> Result<T> {
    match handle.join().await {
        Outcome::Completed(value) => value,
        _ => Err("a child task did not complete".into()),
    }
}

async fn release(child: Waiting, polls: &Polls, clock: NativeClock, cpu: &mut Cpu) -> Result<(u64, u64)> {
    polls.releasing.set(Some(child.pid));
    child.input.close()?.await?;
    cpu.end("input")?;
    joined(child.wait).await?;
    let resumed = child_stamp(clock)?;
    cpu.end("wait")?;
    let out = joined(child.stdout).await?;
    let err = joined(child.stderr).await?;
    if err.bytes() != b"!" {
        return Err("incorrect child stderr".into());
    }
    let marker = u64::from_le_bytes(out.bytes().try_into()?);
    let upper = resumed
        .checked_sub(marker)
        .ok_or("the child timestamp follows the root resume")?;
    Ok((resumed, upper))
}

async fn supervise(count: u32, drains: u32, clock: NativeClock, budget: &Budget) -> Result<()> {
    // Start the lazy driver once. Keep the same root and services across all drains.
    let warm = Rc::new(Polls::default());
    let mut cpu = Cpu::default();
    let (child, _) = start(&warm, &mut cpu).await?;
    release(child, &warm, clock, &mut cpu).await?;
    for _ in 0..drains {
        supervised_batch(count, clock, budget).await?;
    }
    Ok(())
}

async fn supervised_batch(count: u32, clock: NativeClock, budget: &Budget) -> Result<()> {
    let polls = Rc::new(Polls::default());
    let mut children = Vec::with_capacity(count as usize);
    let mut pids = Vec::with_capacity(count as usize);
    let mut spawn = Vec::with_capacity(count as usize);
    let mut resume = Vec::with_capacity(count as usize);
    let mut exit = Vec::with_capacity(count as usize);
    let mut others = Vec::with_capacity(count as usize);
    let mut reaps = Reaps::new(count);
    let mut cpu = Cpu::default();
    sample("warm", Some(budget), &[])?;
    cpu.begin()?;
    for _ in 0..count {
        let (child, elapsed) = start(&polls, &mut cpu).await?;
        pids.push(child.pid);
        children.push(child);
        spawn.push(elapsed);
        cpu.end("markers")?;
    }
    yield_once().await;
    if polls.armed.get() != 3 * count || polls.unrelated.get() != 0 {
        return Err("the initial wait and pipe polls did not settle".into());
    }
    cpu.end("settle")?;
    sample("loaded", Some(budget), &pids)?;
    cpu.end("observer")?;
    for child in children {
        let pid = child.pid;
        let before = polls.unrelated.get();
        let (resumed, upper) = release(child, &polls, clock, &mut cpu).await?;
        resume.push(resumed);
        exit.push(upper);
        yield_once().await;
        others.push(polls.unrelated.get() - before);
        cpu.end("finish")?;
        reaps.record(pid)?;
    }
    sample("drained", Some(budget), &[])?;
    writeln!(
        io::stdout(),
        r#"{{"spawn_ns":{spawn:?},"resume_ns":{resume:?},"exit_upper_ns":{exit:?},"other_polls":{others:?},"cpu_ns":{:?},"reaps":{:?}}}"#,
        cpu.totals,
        reaps.samples
    )?;
    if polls.unrelated.get() != 0 {
        return Err("one exit polled an unrelated child wait".into());
    }
    Ok(())
}

/// A direct spawn of the same command. Dropping the input ends the child on every error path.
struct Direct(process::Child);

impl Drop for Direct {
    fn drop(&mut self) {
        drop(self.0.stdin.take());
        let _status = self.0.wait();
    }
}

fn direct(cpu: &mut Cpu, service: Option<&blocking::Submitter>) -> Result<(Direct, u64, Option<u64>)> {
    let mut command = command()?;
    cpu.end("prepare")?;
    let clock = cpu.command_clock;
    let current_cpu = cpu.current_cpu;
    let mut spawn = move || -> io::Result<_> {
        let Some(read) = clock else {
            return Ok((Direct(command.spawn()?), None, None));
        };
        let start_cpu = current_cpu.map(|get| get()).transpose()?;
        let before = read()?;
        let child = Direct(command.spawn()?);
        let used = read()?.checked_sub(before).ok_or(io::ErrorKind::InvalidData)?;
        let end_cpu = current_cpu.map(|get| get()).transpose()?;
        Ok((child, Some(used), start_cpu.zip(end_cpu)))
    };
    let started = Instant::now();
    let (mut child, command_cpu, placement) = if let Some(service) = service {
        let mut reply = service.submit(move || (spawn(), std::thread::current().id()))?;
        cpu.end("submit")?;
        let (result, worker) = reply.wait_blocking()?;
        cpu.launches.push(worker);
        result?
    } else {
        spawn()?
    };
    let elapsed = nanos(started.elapsed());
    cpu.end("spawn")?;
    if let Some((first, last)) = placement {
        cpu.command_cpus.push([first, last]);
    }
    markers(&mut child)?;
    Ok((child, elapsed, command_cpu))
}

fn markers(child: &mut Direct) -> Result<()> {
    let mut markers = [0; 2];
    child
        .0
        .stdout
        .as_mut()
        .ok_or("missing stdout")?
        .read_exact(&mut markers[..1])?;
    child
        .0
        .stderr
        .as_mut()
        .ok_or("missing stderr")?
        .read_exact(&mut markers[1..])?;
    if markers != *b"oe" {
        return Err("missing direct child pipe markers".into());
    }
    Ok(())
}

fn finish(mut child: Direct, cpu: &mut Cpu) -> Result<()> {
    drop(child.0.stdin.take().ok_or("missing stdin")?);
    cpu.end("input")?;
    let mut out = Vec::new();
    let mut err = Vec::new();
    child
        .0
        .stdout
        .take()
        .ok_or("missing stdout")?
        .take(9)
        .read_to_end(&mut out)?;
    child
        .0
        .stderr
        .take()
        .ok_or("missing stderr")?
        .take(2)
        .read_to_end(&mut err)?;
    if out.len() != 8 || err != b"!" || !child.0.wait()?.success() {
        return Err("incorrect direct child result".into());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
enum Order {
    Serial,
    Overlap,
}

/// Both children stay alive. Only the order of the first job's return and the second submission changes.
#[cfg(target_os = "linux")]
fn transition(cpu: &mut Cpu, service: &blocking::Submitter, order: Order) -> Result<()> {
    use std::sync::mpsc::sync_channel;

    const LIMIT: Duration = Duration::from_secs(5);
    let mut command = command()?;
    let (send, ready) = sync_channel(0);
    let (release, gate) = sync_channel(0);
    let mut job = service.submit(move || {
        let child = command.spawn().map(Direct);
        send.send((child, std::thread::current().id()))
            .map_err(|_| io::ErrorKind::BrokenPipe)?;
        gate.recv_timeout(LIMIT).map_err(io::Error::other)
    })?;
    let (first, worker) = ready.recv_timeout(LIMIT)?;
    cpu.launches.push(worker);
    let mut first = first?;
    markers(&mut first)?;
    let mut complete = || -> Result<()> {
        release.send(())?;
        job.wait_blocking()??;
        Ok(())
    };
    if let Order::Serial = order {
        complete()?;
    }
    let (second, _, _) = direct(cpu, Some(service))?;
    if let Order::Overlap = order {
        complete()?;
    }
    finish(first, cpu)?;
    finish(second, cpu)
}

/// Two identical queues let the root choose the next worker without changing the service.
#[cfg(target_os = "linux")]
fn assignment(config: Config, count: u32, order: [[usize; 2]; 4]) -> Result<()> {
    let budget = Budget::new(NonZeroU64::new(DEFAULT_BUDGET).ok_or("empty budget")?);
    let settings = blocking::Config::new().threads(1).started(1).jobs(32);
    let first = blocking::Service::new(&budget, settings)?;
    let second = match blocking::Service::new(&budget, settings) {
        Ok(service) => service,
        Err(error) => {
            first.teardown();
            return Err(error.into());
        }
    };
    let workers = [first.submitter(), second.submitter()];
    let result = root(move || {
        let mut driver = Driver::new(config)?;
        for pair in order {
            let mut cpu = Cpu {
                launches: Vec::with_capacity(count as usize + 2),
                command_cpus: Vec::with_capacity(count as usize),
                current_cpu: Some(crate::time::current_cpu),
                ..Cpu::default()
            };
            // The two warmups give worker numbers the same meaning in every batch.
            for worker in &workers {
                finish(direct(&mut cpu, Some(worker))?.0, &mut cpu)?;
            }
            batch(&mut driver, count, pair.map(|index| Some(&workers[index])), cpu)?;
        }
        Ok(())
    });
    let reports = [first.teardown(), second.teardown()];
    result?;
    if reports.iter().any(|r| r.started() != 1 || r.dropped() != 0) || budget.available() != budget.bound() {
        return Err("incomplete assignment service drain".into());
    }
    Ok(())
}

/// The root owns every pipe and wait. A second batch uses the same driver, service and root.
#[cfg(target_os = "linux")]
pub(super) fn service(config: Config, count: u32, mode: &str) -> Result<()> {
    let config = plan(config, count)?;
    let (workers, order) = match mode {
        "1" => (1, None),
        "2" => (2, None),
        "serial" => (2, Some(Order::Serial)),
        "overlap" => (2, Some(Order::Overlap)),
        "reuse" => return assignment(config, count, [[0, 0], [0, 1], [1, 0], [1, 1]]),
        "alternate" => return assignment(config, count, [[0, 1], [0, 0], [1, 1], [1, 0]]),
        _ => return Err("use 1, 2, serial, overlap, reuse or alternate for the blocking service".into()),
    };
    let started = if order.is_some() { 0 } else { workers };
    let expected = if matches!(order, Some(Order::Serial)) {
        1
    } else {
        workers
    };
    let budget = Budget::new(NonZeroU64::new(DEFAULT_BUDGET).ok_or("empty budget")?);
    let service = blocking::Service::new(
        &budget,
        blocking::Config::new().threads(workers).started(started).jobs(64),
    )?;
    let submitter = service.submitter();
    let result = root(move || {
        let mut driver = Driver::new(config)?;
        let prepare = || Cpu {
            launches: Vec::with_capacity(count as usize + 2),
            ..Cpu::default()
        };
        let mut cpu = prepare();
        for _ in 0..2 {
            finish(direct(&mut cpu, Some(&submitter))?.0, &mut cpu)?;
        }
        batch(&mut driver, count, [Some(&submitter); 2], cpu)?;
        if let Some(order) = order {
            let mut cpu = prepare();
            transition(&mut cpu, &submitter, order)?;
            batch(&mut driver, count, [Some(&submitter); 2], cpu)?;
        }
        Ok(())
    });
    let report = service.teardown();
    result?;
    if report.started() != expected || report.dropped() != 0 || budget.available() != budget.bound() {
        return Err("incomplete blocking service drain".into());
    }
    Ok(())
}

/// Only the calling thread gives the spawn floor. Both paths measure one driver event cycle.
pub(super) fn reference(config: Config, count: u32) -> Result<()> {
    let config = plan(config, count)?;
    root(move || {
        let mut driver = Driver::new(config)?;
        let mut cpu = Cpu::default();
        finish(direct(&mut cpu, None)?.0, &mut cpu)?;
        batch(&mut driver, count, [None; 2], cpu)
    })
}

fn batch(driver: &mut Driver, count: u32, services: [Option<&blocking::Submitter>; 2], mut cpu: Cpu) -> Result<()> {
    let report = driver.report();
    let wake = driver.wake_handle();
    let mut children = Vec::with_capacity(count as usize);
    let mut pids = Vec::with_capacity(count as usize);
    let mut spawn = Vec::with_capacity(count as usize);
    let mut event = Vec::with_capacity(count as usize);
    let mut command_cpu = Vec::with_capacity(count as usize);
    let mut reaps = Reaps::new(count);
    sample("warm", None, &[])?;
    cpu.begin()?;
    for index in 0..count {
        let (child, elapsed, used) = direct(&mut cpu, services[index as usize % 2])?;
        if let Some(used) = used {
            command_cpu.push(used);
        }
        pids.push(child.0.id());
        children.push(child);
        spawn.push(elapsed);
        cpu.end("markers")?;
    }
    sample("loaded", None, &pids)?;
    cpu.end("observer")?;
    for child in children {
        // Child::id can make a system call on Windows. Only the macOS trace needs it again.
        let pid = reaps.read.map(|_| child.0.id());
        finish(child, &mut cpu)?;
        cpu.end("finish")?;
        let started = Instant::now();
        wake.wake();
        driver.wait()?;
        driver.turn()?;
        event.push(nanos(started.elapsed()));
        cpu.end("event")?;
        if let Some(pid) = pid {
            reaps.record(pid)?;
        }
    }
    sample("drained", None, &[])?;
    let mut launches = Vec::with_capacity(cpu.launches.len());
    for tid in &cpu.launches {
        let worker = cpu
            .launches
            .iter()
            .take(2)
            .position(|id| id == tid)
            .ok_or("a cold worker ran a command")?;
        launches.push(worker);
    }
    writeln!(
        io::stdout(),
        r#"{{"spawn_ns":{spawn:?},"event_ns":{event:?},"command_cpu_ns":{command_cpu:?},"launch_workers":{launches:?},"command_cpus":{:?},"cpu_ns":{:?},"reaps":{:?},"backend":"{:?}","wait_route":"{:?}"}}"#,
        cpu.command_cpus,
        cpu.totals,
        reaps.samples,
        report.backend(),
        report.route(Call::WaitChild)
    )?;
    Ok(())
}

pub(super) fn measure(config: Config, count: u32, drains: u32) -> Result<()> {
    const MAX_DRAINS: u32 = 8;
    if !(1..=MAX_DRAINS).contains(&drains) {
        return Err("the drain count must be in 1..=8".into());
    }
    let config = plan(config, count)?;
    let budget = Budget::new(NonZeroU64::new(DEFAULT_BUDGET).ok_or("empty budget")?);
    let runtime = builder(config)
        .budget(budget.clone())
        .task_slots(3 * LIMIT)
        .blocking(Some(blocking::Config::new().threads(2).started(2)))
        .compute(Some(blocking::Config::new().threads(1).started(1)))
        .build()?;
    let clock = NativeClock::new(Suspend::Pauses)?;
    root(move || {
        runtime
            .block_on(async {
                let mut work = pin!(supervise(count, drains, clock, &budget));
                let mut limit = pin!(timer(Deadline::at(clock.now().checked_add(TIMEOUT)?))?);
                poll_fn(|cx| {
                    if let Poll::Ready(done) = work.as_mut().poll(cx) {
                        return Poll::Ready(done);
                    }
                    limit
                        .as_mut()
                        .poll(cx)
                        .map(|_| Err("child supervision timed out".into()))
                })
                .await
            })
            .map_err(|error| error.to_string())?
    })
}
