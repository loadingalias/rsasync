//! The time probe of measured physical time: a publisher, readers that load the model file, and
//! a checker that reads the PTP clock with its own code and compares each reading with it.
//!
//! ```sh
//! probe time publish --device /dev/ptp0 --model /run/rsasync/ptp0 --floor-ppb 1000 --seconds 1800
//! probe time publish --ntp 169.254.169.123:123 --model /run/rsasync/ntp --floor-ppb 1000 --seconds 1800
//! probe time read --model /run/rsasync/ptp0 --writer 0 --rate 1000 --seconds 1800
//! probe time check --model /run/rsasync/ptp0 --writer 0 --device /dev/ptp0 --rate 2 --seconds 1800
//! probe time rates --device /dev/ptp0 --seconds 240 --ppm 500 --at 60 --for 60
//! probe time suspend --seconds 60
//! ```
//!
//! Each mode prints JSON lines. The publisher prints its state each minute. The checker prints one
//! line for each reading, with its bound or 0 for none, and a summary. It checks the bound relative
//! to a PTP clock, and the bound against UTC of an NTP server, against the time of the device. The summary also
//! checks the elapsed time between each confirmed mark and the marks 1, 4, and 20 readings before
//! it. `rates`, as root, changes the frequency of the kernel by `--ppm` from second `--at` for
//! `--for` seconds, and gives the rate of `CLOCK_MONOTONIC` and of the raw clock against the PTP
//! clock before, during, and after the change. It restores the frequency, also after a failure.
//! `suspend` measures a thread sleep of 5 s and a blocking wait across a host suspend.
//! Suspend the host before the deadline in `--seconds` and resume it after the deadline.

use core::ffi::{c_int, c_long, c_uint, c_ulong};
use core::net::SocketAddr;
use core::num::NonZeroU64;
use core::time::Duration;
use std::collections::VecDeque;
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::thread;
use std::time::Instant;

use rsasync::blocking::{Config, Service, WaitError};
use rsasync::capacity::Budget;
use rsasync::clock::{
    ChaCha20Rng, Check, Confirmation, Elapsed, Mark, MeasuredClock, NativeClock, OpenError, PhysicalClock, Publisher,
    PublisherSettings, RawClock, SampleError,
};
use rsasync::time::{Deadline, Reading, ReadingSource, Suspend};

use super::value;

/// Writes one line of output.
fn line(text: core::fmt::Arguments<'_>) -> Result<(), String> {
    writeln!(std::io::stdout().lock(), "{text}").map_err(|error| error.to_string())
}

pub(super) fn run(arguments: &[String]) -> Result<(), String> {
    match arguments.split_first() {
        Some((mode, rest)) if mode == "publish" => publish(rest),
        Some((mode, rest)) if mode == "read" => read(rest),
        Some((mode, rest)) if mode == "check" => check(rest),
        Some((mode, rest)) if mode == "rates" => rates(rest),
        Some((mode, rest)) if mode == "suspend" => suspend(rest),
        _ => Err("usage: probe time publish|read|check|rates|suspend, as the module documentation shows".to_owned()),
    }
}

/// The job cannot wake the waiter until we release it. Only the boot clock counts the suspend.
fn suspend(arguments: &[String]) -> Result<(), String> {
    let limit = Duration::from_secs(value(arguments, "seconds")?);
    let raw = RawClock::new().map_err(|error| error.to_string())?;
    let boot = NativeClock::new(Suspend::Advances).map_err(|error| error.to_string())?;
    let budget = Budget::new(NonZeroU64::new(1 << 22).ok_or("budget")?);
    let service = Service::new(&budget, Config::new().threads(1).jobs(1)).map_err(|error| error.to_string())?;
    let (release, stall) = std::sync::mpsc::sync_channel::<()>(0);
    let mut job = service
        .submitter()
        .submit(move || stall.recv().is_ok())
        .map_err(|error| error.to_string())?;
    for case in ["sleep", "suspend"] {
        let (start, boot_start) = (raw.mark(), boot.now());
        if case == "sleep" {
            thread::sleep(Duration::from_secs(5));
        } else {
            let deadline = Deadline::at(boot_start.checked_add(limit).map_err(|error| error.to_string())?);
            let result = job.wait_blocking_until(deadline, boot);
            if result != Err(WaitError::Expired) {
                return Err(format!("expected expiry, got {result:?}"));
            }
        }
        let (end, boot_end) = (raw.mark(), boot.now());
        let elapsed = start.elapsed(end);
        let booted = boot_end.duration_since(boot_start).map_err(|error| error.to_string())?;
        line(format_args!(
            "{{\"case\":\"{case}\",\"raw_ns\":{},\"suspended_max_ns\":{},\"boottime_ns\":{}}}",
            elapsed.raw.as_nanos(),
            elapsed.suspended_max.as_nanos(),
            booted.as_nanos()
        ))?;
        if case == "suspend" && (booted < limit || elapsed.raw >= limit || elapsed.suspended_max < limit) {
            return Err("the wait did not span the deadline during a host suspend".to_owned());
        }
    }
    release.send(()).map_err(|error| error.to_string())?;
    if job.wait_blocking() != Ok(true) {
        return Err("the expired wait lost its job".to_owned());
    }
    line(format_args!("{{\"expired\":true,\"recovered\":true}}"))
}

fn publish(arguments: &[String]) -> Result<(), String> {
    let model: PathBuf = value(arguments, "model")?;
    let floor = value(arguments, "floor-ppb")?;
    let server = value::<SocketAddr>(arguments, "ntp").ok();
    let limit = Duration::from_secs(value(arguments, "seconds")?);
    let start = Instant::now();
    // A second publisher waits for the lock: it takes it when the first one ends.
    let mut publisher = loop {
        let opened = match server {
            Some(server) => {
                let generator = ChaCha20Rng::try_generate_with(|seed| File::open("/dev/urandom")?.read_exact(seed))
                    .map_err(|error| error.to_string())?;
                Publisher::ntp(server, &model, PublisherSettings::ntp(floor), generator)
            }
            None => Publisher::ptp(
                &value::<PathBuf>(arguments, "device")?,
                &model,
                PublisherSettings::new(floor),
            ),
        };
        match opened {
            Ok(publisher) => break publisher,
            Err(OpenError::Published) if start.elapsed() < limit => thread::sleep(Duration::from_millis(100)),
            Err(error) => return Err(error.to_string()),
        }
    };
    line(format_args!(
        "{{\"published_after_ms\":{}}}",
        start.elapsed().as_millis()
    ))?;
    let mut counts = [0_u64; 8];
    let mut minute = 0;
    while start.elapsed() < limit {
        thread::sleep(publisher.next_sample());
        let index = match publisher.sample() {
            Ok(Check::Passed) => 0,
            Ok(Check::Missed) => 1,
            Ok(Check::Started) => 2,
            Err(SampleError::Early(_)) => 3,
            Err(SampleError::Refused(_)) => 4,
            Err(SampleError::Timeout) => 6,
            Err(error @ (SampleError::Kiss(_) | SampleError::Reply(_))) => {
                line(format_args!("{{\"rejected\":\"{error}\"}}"))?;
                7
            }
            Err(_) => 5,
        };
        counts[index] += 1;
        // The state and the counts each minute, so a stop of this process loses at most a minute.
        if start.elapsed().as_secs() / 60 > minute || start.elapsed() >= limit {
            minute = start.elapsed().as_secs() / 60;
            let [passed, missed, started, early, refused, invalid, timeout, rejected] = counts;
            let state = publisher.state();
            line(format_args!(
                "{{\"second\":{},\"rate_bound_ppb\":{},\"rate_change_ppb\":{},\"rate_change_uncertainty_ppb\":{},\"rate_uncertainty_ppb\":{},\"passed\":{passed},\"missed\":{missed},\"started\":{started},\"early\":{early},\"refused\":{refused},\"invalid\":{invalid},\"timeout\":{timeout},\"rejected\":{rejected}}}",
                start.elapsed().as_secs(),
                state.rate_bound_ppb,
                state.rate_change_ppb,
                state.rate_change_uncertainty_ppb,
                state.rate_uncertainty_ppb
            ))?;
        }
    }
    Ok(())
}

fn open(arguments: &[String]) -> Result<MeasuredClock, String> {
    let model: PathBuf = value(arguments, "model")?;
    MeasuredClock::open(&[model.as_path()], value(arguments, "writer")?).map_err(|error| error.to_string())
}

fn read(arguments: &[String]) -> Result<(), String> {
    let clock = open(arguments)?;
    let pause = Duration::from_secs(1) / value::<u32>(arguments, "rate")?;
    let limit = Duration::from_secs(value(arguments, "seconds")?);
    let start = Instant::now();
    let (mut reads, mut measured) = (0_u64, 0_u64);
    while start.elapsed() < limit {
        reads += 1;
        measured += u64::from(clock.read().0.source() == ReadingSource::PtpClock);
        thread::sleep(pause);
    }
    line(format_args!("{{\"reads\":{reads},\"measured\":{measured}}}"))?;
    Ok(())
}

/// The bounds of one kind, for their percentiles, and the readings that missed the truth.
#[derive(Default)]
struct Bounds {
    nanos: Vec<u64>,
    misses: u64,
}

impl Bounds {
    /// Adds `bound`, and checks `estimate` with it against the truth.
    fn add(&mut self, estimate: Duration, bound: Duration, truth: Truth) -> Result<(), String> {
        let bound = u64::try_from(bound.as_nanos()).unwrap_or(u64::MAX);
        let estimate = u64::try_from(estimate.as_nanos()).unwrap_or(u64::MAX);
        // 1 ns for the rate of the device over the few microseconds between the two reads.
        if estimate.abs_diff(truth.time) > bound + truth.half + 1 {
            self.misses += 1;
            line(format_args!(
                "{{\"miss\":{{\"estimate\":{estimate},\"bound\":{bound},\"truth\":{},\"half\":{}}}}}",
                truth.time, truth.half
            ))?;
        }
        self.nanos.push(bound);
        Ok(())
    }

    fn summary(&mut self) -> String {
        self.nanos.sort_unstable();
        let at = |part: usize| {
            self.nanos
                .get(self.nanos.len().saturating_sub(1) * part / 1000)
                .copied()
                .unwrap_or(0)
        };
        format!(
            "{{\"count\":{},\"misses\":{},\"p50_ns\":{},\"p99_ns\":{},\"max_ns\":{}}}",
            self.nanos.len(),
            self.misses,
            at(500),
            at(990),
            at(1000)
        )
    }
}

fn check(arguments: &[String]) -> Result<(), String> {
    let clock = open(arguments)?;
    let device = File::open(value::<PathBuf>(arguments, "device")?).map_err(|error| error.to_string())?;
    let pause = Duration::from_secs(1) / value::<u32>(arguments, "rate")?;
    let limit = Duration::from_secs(value(arguments, "seconds")?);
    let physical = PhysicalClock::new().map_err(|error| error.to_string())?;
    let (mut immediate, mut confirmed, mut kernel) = (Bounds::default(), Bounds::default(), Vec::new());
    let mut outcomes = [0_u64; 4];
    let (mut fallback, mut refused) = (0_u64, 0_u64);
    let mut pending: VecDeque<(Mark, Truth)> = VecDeque::new();
    // The marks that the checker confirmed, newest last, and the elapsed times of each lag of `LAGS`.
    let mut earlier_marks: VecDeque<(Mark, Truth)> = VecDeque::new();
    let mut elapsed: [Bounds; 3] = Default::default();
    let mut elapsed_outcomes = [[0_u64; 4]; 3];
    let start = Instant::now();
    while start.elapsed() < limit {
        let before = clock_ns(CLOCK_MONOTONIC_RAW).map_err(|error| error.to_string())?;
        let (reading, mark) = clock.read();
        let after = clock_ns(CLOCK_MONOTONIC_RAW).map_err(|error| error.to_string())?;
        // A read above the limit of the device fails, for example with `EBUSY`: skip that tick.
        let Some(truth) = truth(&device, before, after) else {
            refused += 1;
            thread::sleep(pause);
            continue;
        };
        let bound = checked_bound(reading);
        if let Some(bound) = bound {
            immediate.add(reading.estimate(), bound, truth)?;
            pending.push_back((mark, truth));
        } else {
            fallback += 1;
        }
        if let Some(bound) = physical.read().bound() {
            kernel.push(u64::try_from(bound.as_nanos()).unwrap_or(u64::MAX));
        }
        // Confirm each mark when its next sample can have come.
        while pending.len() > 4 || pending.front().is_some_and(|_| start.elapsed() >= limit) {
            let Some((mark, truth)) = pending.pop_front() else {
                break;
            };
            match clock.confirm(mark) {
                Confirmation::Confirmed(reading) => {
                    outcomes[0] += 1;
                    if let Some(bound) = checked_bound(reading) {
                        confirmed.add(reading.estimate(), bound, truth)?;
                    }
                }
                Confirmation::Pending(_) => outcomes[1] += 1,
                Confirmation::Unknown => outcomes[2] += 1,
                _ => outcomes[3] += 1,
            }
            // The sample after this mark came, so the elapsed time to each earlier mark is known
            // or unknown, not pending.
            for ((lag, bounds), counts) in LAGS.into_iter().zip(&mut elapsed).zip(&mut elapsed_outcomes) {
                let Some(&(earlier, before)) = earlier_marks
                    .len()
                    .checked_sub(lag)
                    .and_then(|at| earlier_marks.get(at))
                else {
                    continue;
                };
                match clock.elapsed(earlier, mark) {
                    Elapsed::Bounded { elapsed, bound } => {
                        counts[0] += 1;
                        let truth = Truth {
                            time: truth.time.saturating_sub(before.time),
                            half: truth.half + before.half,
                        };
                        bounds.add(elapsed, bound, truth)?;
                    }
                    Elapsed::Pending(_) => counts[1] += 1,
                    Elapsed::Unknown => counts[2] += 1,
                    Elapsed::Expired => counts[3] += 1,
                }
            }
            earlier_marks.push_back((mark, truth));
            if earlier_marks.len() > LAGS[2] {
                earlier_marks.pop_front();
            }
        }
        line(format_args!(
            "{{\"ms\":{},\"source\":\"{:?}\",\"bound_ns\":{}}}",
            start.elapsed().as_millis(),
            reading.source(),
            bound.map_or(0, |bound| bound.as_nanos())
        ))?;
        thread::sleep(pause);
    }
    kernel.sort_unstable();
    let [confirms, pendings, unknowns, expired] = outcomes;
    line(format_args!(
        "{{\"immediate\":{},\"confirmed\":{},\"confirm\":{{\"confirmed\":{confirms},\"pending\":{pendings},\"unknown\":{unknowns},\"expired\":{expired}}},\"fallback\":{fallback},\"refused\":{refused},\"kernel_p50_ns\":{},\"kernel_max_ns\":{}}}",
        immediate.summary(),
        confirmed.summary(),
        kernel.get(kernel.len() / 2).copied().unwrap_or(0),
        kernel.last().copied().unwrap_or(0)
    ))?;
    for ((lag, bounds), [bounded, pendings, unknowns, expired]) in
        LAGS.into_iter().zip(&mut elapsed).zip(elapsed_outcomes)
    {
        line(format_args!(
            "{{\"elapsed_lag\":{lag},\"bounds\":{},\"bounded\":{bounded},\"pending\":{pendings},\"unknown\":{unknowns},\"expired\":{expired}}}",
            bounds.summary()
        ))?;
    }
    Ok(())
}

/// The bound that the checker checks against the time of the device: the bound relative to a PTP
/// clock, which is the device, or the bound against UTC of an NTP server, for which the device is
/// the instrument of UTC.
fn checked_bound(reading: Reading) -> Option<Duration> {
    match reading.source() {
        ReadingSource::PtpClock => reading.relative_bound(),
        ReadingSource::NtpServer => reading.bound(),
        _ => None,
    }
}

/// The lags, in confirmed readings, of the elapsed times that the checker checks: 0.5 s, 2 s, and
/// 10 s at 2 readings each second.
const LAGS: [usize; 3] = [1, 4, 20];

/// One change of the frequency of the kernel: `ADJ_FREQUENCY` of `include/uapi/linux/timex.h`.
const ADJ_FREQUENCY: c_uint = 0x0002;

/// The unit of the frequency of the kernel: 2^-16 ppm.
const FREQUENCY_PER_PPM: c_long = 65_536;

/// `struct timex` of glibc and musl on these 64-bit targets, with the fields after `freq` as words.
#[repr(C)]
struct Timex {
    modes: c_uint,
    offset: c_long,
    freq: c_long,
    rest: [c_long; 23],
}

const _: () = {
    assert!(size_of::<Timex>() == 208);
    assert!(core::mem::offset_of!(Timex, freq) == 16);
};

#[expect(unsafe_code, reason = "the C library gives this function")]
unsafe extern "C" {
    fn adjtimex(buf: *mut Timex) -> c_int;
}

/// The frequency of the kernel, after a change to `set` when it is `Some`, which needs root.
#[expect(unsafe_code, reason = "the call reads and writes only the `timex` that it gets")]
fn frequency(set: Option<c_long>) -> Result<c_long, String> {
    let mut timex = Timex {
        modes: if set.is_some() { ADJ_FREQUENCY } else { 0 },
        offset: 0,
        freq: set.unwrap_or(0),
        rest: [0; 23],
    };
    // SAFETY: `timex` is a valid `struct timex` for the call to read and write.
    if unsafe { adjtimex(&raw mut timex) } == -1 {
        return Err(format!("adjtimex: {}", std::io::Error::last_os_error()));
    }
    Ok(timex.freq)
}

fn rates(arguments: &[String]) -> Result<(), String> {
    let device = File::open(value::<PathBuf>(arguments, "device")?).map_err(|error| error.to_string())?;
    let seconds: u64 = value(arguments, "seconds")?;
    let ppm: c_long = value(arguments, "ppm")?;
    let at: u64 = value(arguments, "at")?;
    let until = at + value::<u64>(arguments, "for")?;
    let original = frequency(None)?;
    let changed = original + ppm * FREQUENCY_PER_PPM;
    line(format_args!("{{\"frequency\":{original},\"changed\":{changed}}}"))?;
    // The frequency comes back also when a read below fails. A failed restore leaves the clock of
    // the host fast, so it stops the probe at once.
    let restore = core::mem::DropGuard::new(original, |original| {
        if frequency(Some(original)).is_err() {
            std::process::abort();
        }
    });
    // For each second: the bracket of the PTP clock in `CLOCK_MONOTONIC`, and in the raw clock.
    let mut points: Vec<(u64, [Bracket; 2])> = Vec::new();
    let start = Instant::now();
    for second in 0..seconds {
        thread::sleep(Duration::from_secs(second).saturating_sub(start.elapsed()));
        if second == at {
            frequency(Some(changed))?;
        } else if second == until {
            frequency(Some(original))?;
        }
        if let (Some(monotonic), Some(raw)) = (bracket(&device, CLOCK_MONOTONIC), bracket(&device, CLOCK_MONOTONIC_RAW))
        {
            points.push((second, [monotonic, raw]));
        }
    }
    drop(restore);
    line(format_args!("{{\"restored\":{}}}", frequency(None)?))?;
    // The rate of each clock against the PTP clock in each window, in parts per 10^9, from its first
    // and last point. Each window leaves out 2 s at each change.
    let windows = [
        ("before", 0, at.saturating_sub(2)),
        ("during", at + 2, until.saturating_sub(2)),
        ("after", until + 2, seconds),
    ];
    for (name, from, to) in windows {
        let inside: Vec<_> = points
            .iter()
            .filter(|(second, _)| (from..to).contains(second))
            .collect();
        let (Some((_, first)), Some((_, last))) = (inside.first(), inside.last()) else {
            continue;
        };
        let rate = |clock: usize| {
            let reference = i128::from(last[clock].reference) - i128::from(first[clock].reference);
            let local = i128::from(last[clock].local) - i128::from(first[clock].local);
            (local - reference) * 1_000_000_000 / reference.max(1)
        };
        line(format_args!(
            "{{\"window\":\"{name}\",\"points\":{},\"monotonic_ppb\":{},\"raw_ppb\":{},\"half_ns\":{}}}",
            inside.len(),
            rate(0),
            rate(1),
            first[1].half.max(last[1].half).max(first[0].half).max(last[0].half)
        ))?;
    }
    Ok(())
}

/// The time of the PTP clock at the instant of a reading, and the bound of its error.
#[derive(Clone, Copy)]
struct Truth {
    time: u64,
    half: u64,
}

/// `struct ptp_clock_time` of `include/uapi/linux/ptp_clock.h`.
#[derive(Clone, Copy, Default)]
#[repr(C)]
struct ClockTime {
    sec: i64,
    nsec: u32,
    reserved: u32,
}

/// `struct ptp_sys_offset_extended` of Linux 6.12, with 5 samples of the 25 that it holds.
#[repr(C)]
struct Extended {
    samples: c_uint,
    clock: c_int,
    reserved: [c_uint; 2],
    times: [[ClockTime; 3]; 25],
}

/// `struct timespec` on 64-bit Linux (glibc 2.39, `bits/types/struct_timespec.h`).
#[repr(C)]
struct Timespec {
    sec: c_long,
    nsec: c_long,
}

const _: () = {
    assert!(size_of::<Timespec>() == 16);
    assert!(core::mem::offset_of!(Timespec, nsec) == 8);
};

// Linux 6.1 and 7.0, include/uapi/linux/time.h.
const CLOCK_MONOTONIC: c_int = 1;
const CLOCK_PROCESS_CPUTIME_ID: c_int = 2;
const CLOCK_THREAD_CPUTIME_ID: c_int = 3;
const CLOCK_MONOTONIC_RAW: c_int = 4;

#[expect(unsafe_code, reason = "the C library gives these functions")]
unsafe extern "C" {
    fn ioctl(fd: c_int, request: c_ulong, ...) -> c_int;
    fn clock_gettime(clock: c_int, time: *mut Timespec) -> c_int;
    // Zig 0.17.1 headers, glibc bits/sched.h and musl sched.h. No arguments or caller obligations.
    safe fn sched_getcpu() -> c_int;
}

pub(super) fn current_cpu() -> std::io::Result<u32> {
    u32::try_from(sched_getcpu()).map_err(|_| std::io::Error::last_os_error())
}

#[expect(unsafe_code, reason = "the call writes only the `timespec` that it gets")]
fn clock_ns(clock: c_int) -> std::io::Result<u64> {
    let mut time = Timespec { sec: 0, nsec: 0 };
    // SAFETY: `time` is a valid `timespec` for the call to write.
    if unsafe { clock_gettime(clock, &raw mut time) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    u64::try_from(time.sec)
        .ok()
        .and_then(|s| s.checked_mul(1_000_000_000))
        .and_then(|ns| ns.checked_add(u64::try_from(time.nsec).ok()?))
        .ok_or_else(|| std::io::ErrorKind::InvalidData.into())
}

/// The CPU time of the supervisor, including service threads and excluding its children.
pub(super) fn process_cpu_ns() -> std::io::Result<u64> {
    clock_ns(CLOCK_PROCESS_CPUTIME_ID)
}

/// The CPU time of the thread that runs the command.
pub(super) fn thread_cpu_ns() -> std::io::Result<u64> {
    clock_ns(CLOCK_THREAD_CPUTIME_ID)
}

fn nanos(time: ClockTime) -> u64 {
    u64::try_from(time.sec).unwrap_or(0) * 1_000_000_000 + u64::from(time.nsec)
}

/// The time of the PTP clock at an instant of a local clock: the middle of the narrowest bracket.
#[derive(Clone, Copy)]
struct Bracket {
    local: u64,
    reference: u64,
    half: u64,
}

/// The narrowest of 5 brackets of the device in `clock`, or `None` when the device refuses the
/// read.
#[expect(unsafe_code, reason = "a PTP hardware clock is read only through `ioctl`")]
fn bracket(device: &File, clock: c_int) -> Option<Bracket> {
    let mut request = Extended {
        samples: 5,
        clock,
        reserved: [0; 2],
        times: [[ClockTime::default(); 3]; 25],
    };
    let code = (3 << 30) | ((size_of::<Extended>() as c_ulong) << 16) | ((b'=' as c_ulong) << 8) | 9;
    // SAFETY: `request` is a valid `struct ptp_sys_offset_extended` for the kernel to write.
    if unsafe { ioctl(device.as_raw_fd(), code, &raw mut request) } != 0 {
        return None;
    }
    let [start, time, end] = request.times[..5]
        .iter()
        .min_by_key(|[start, _, end]| nanos(*end).saturating_sub(nanos(*start)))
        .copied()?;
    let (start, end) = (nanos(start), nanos(end));
    Some(Bracket {
        local: start + end.saturating_sub(start) / 2,
        reference: nanos(time),
        half: end.saturating_sub(start).div_ceil(2),
    })
}

/// The time of the device at the raw instant between `before` and `after`, from the narrowest of
/// 5 brackets that the device gives after them, or `None` when the device refuses the read.
fn truth(device: &File, before: u64, after: u64) -> Option<Truth> {
    let bracket = bracket(device, CLOCK_MONOTONIC_RAW)?;
    // The device read its time in the bracket, after the reading between `before` and `after`:
    // the time at the middle of the reading, and the distance to the middles.
    let reading = before + after.saturating_sub(before) / 2;
    Some(Truth {
        time: bracket.reference.saturating_sub(bracket.local.saturating_sub(reading)),
        half: bracket.half + after.saturating_sub(before).div_ceil(2),
    })
}
