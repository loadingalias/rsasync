//! The time probe of measured physical time: a publisher, readers that load the model file, and
//! a checker that reads the PTP clock with its own code and compares each reading with it.
//!
//! ```sh
//! probe time publish --device /dev/ptp0 --model /run/rsasync/ptp0 --floor-ppb 1000 --seconds 1800
//! probe time read --model /run/rsasync/ptp0 --writer 0 --rate 1000 --seconds 1800
//! probe time check --model /run/rsasync/ptp0 --writer 0 --device /dev/ptp0 --rate 2 --seconds 1800
//! ```
//!
//! Each mode prints JSON lines. The publisher prints its state each minute. The checker prints one
//! line for each reading, with its relative bound or 0 for none, and a summary.

use core::ffi::{c_int, c_long, c_uint, c_ulong};
use core::time::Duration;
use std::collections::VecDeque;
use std::fs::File;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::thread;
use std::time::Instant;

use rsasync::clock::{
    Check, Confirmation, Mark, MeasuredClock, OpenError, PhysicalClock, Publisher, PublisherSettings,
};
use rsasync::time::{Reading, ReadingSource};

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
        _ => Err("usage: probe time publish|read|check, as the module documentation shows".to_owned()),
    }
}

fn publish(arguments: &[String]) -> Result<(), String> {
    let device: PathBuf = value(arguments, "device")?;
    let model: PathBuf = value(arguments, "model")?;
    let settings = PublisherSettings::new(value(arguments, "floor-ppb")?);
    let limit = Duration::from_secs(value(arguments, "seconds")?);
    let start = Instant::now();
    // A second publisher waits for the lock: it takes it when the first one ends.
    let mut publisher = loop {
        match Publisher::ptp(&device, &model, settings) {
            Ok(publisher) => break publisher,
            Err(OpenError::Published) if start.elapsed() < limit => thread::sleep(Duration::from_millis(100)),
            Err(error) => return Err(error.to_string()),
        }
    };
    line(format_args!(
        "{{\"published_after_ms\":{}}}",
        start.elapsed().as_millis()
    ))?;
    let mut counts = [0_u64; 6];
    let mut minute = 0;
    while start.elapsed() < limit {
        thread::sleep(publisher.next_sample());
        let index = match publisher.sample() {
            Ok(Check::Passed) => 0,
            Ok(Check::Missed) => 1,
            Ok(Check::Started) => 2,
            Err(rsasync::clock::SampleError::Early(_)) => 3,
            Err(rsasync::clock::SampleError::Refused(_)) => 4,
            Err(_) => 5,
        };
        counts[index] += 1;
        // The state and the counts each minute, so a stop of this process loses at most a minute.
        if start.elapsed().as_secs() / 60 > minute || start.elapsed() >= limit {
            minute = start.elapsed().as_secs() / 60;
            let [passed, missed, started, early, refused, invalid] = counts;
            let state = publisher.state();
            line(format_args!(
                "{{\"second\":{},\"rate_bound_ppb\":{},\"rate_change_ppb\":{},\"rate_change_uncertainty_ppb\":{},\"rate_uncertainty_ppb\":{},\"passed\":{passed},\"missed\":{missed},\"started\":{started},\"early\":{early},\"refused\":{refused},\"invalid\":{invalid}}}",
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
    /// Adds the relative bound of `reading`, and checks it against the truth.
    fn add(&mut self, reading: Reading, truth: Truth) -> Result<(), String> {
        let Some(bound) = reading.relative_bound() else {
            return Ok(());
        };
        let bound = u64::try_from(bound.as_nanos()).unwrap_or(u64::MAX);
        let estimate = u64::try_from(reading.estimate().as_nanos()).unwrap_or(u64::MAX);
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
    let start = Instant::now();
    while start.elapsed() < limit {
        let before = raw();
        let (reading, mark) = clock.read();
        let after = raw();
        // A read above the limit of the device fails, for example with `EBUSY`: skip that tick.
        let Some(truth) = truth(&device, before, after) else {
            refused += 1;
            thread::sleep(pause);
            continue;
        };
        if reading.source() == ReadingSource::PtpClock {
            immediate.add(reading, truth)?;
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
                    confirmed.add(reading, truth)?;
                }
                Confirmation::Pending(_) => outcomes[1] += 1,
                Confirmation::Unknown => outcomes[2] += 1,
                _ => outcomes[3] += 1,
            }
        }
        line(format_args!(
            "{{\"ms\":{},\"source\":\"{:?}\",\"relative_ns\":{}}}",
            start.elapsed().as_millis(),
            reading.source(),
            reading.relative_bound().map_or(0, |bound| bound.as_nanos())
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

/// `struct timespec`.
#[repr(C)]
struct Timespec {
    sec: c_long,
    nsec: c_long,
}

const CLOCK_MONOTONIC_RAW: c_int = 4;

#[expect(unsafe_code, reason = "the C library gives these functions")]
unsafe extern "C" {
    fn ioctl(fd: c_int, request: c_ulong, ...) -> c_int;
    fn clock_gettime(clock: c_int, time: *mut Timespec) -> c_int;
}

/// The raw clock, in nanoseconds.
#[expect(unsafe_code, reason = "the call writes only the `timespec` that it gets")]
fn raw() -> u64 {
    let mut time = Timespec { sec: 0, nsec: 0 };
    // SAFETY: `time` is a valid `timespec` for the call to write.
    unsafe { clock_gettime(CLOCK_MONOTONIC_RAW, &raw mut time) };
    u64::try_from(time.sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(time.nsec).unwrap_or(0)
}

fn nanos(time: ClockTime) -> u64 {
    u64::try_from(time.sec).unwrap_or(0) * 1_000_000_000 + u64::from(time.nsec)
}

/// The time of the device at the raw instant between `before` and `after`, from the narrowest of
/// 5 brackets that the device gives after them, or `None` when the device refuses the read.
#[expect(unsafe_code, reason = "a PTP hardware clock is read only through `ioctl`")]
fn truth(device: &File, before: u64, after: u64) -> Option<Truth> {
    let mut request = Extended {
        samples: 5,
        clock: CLOCK_MONOTONIC_RAW,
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
    let (start, time, end) = (nanos(start), nanos(time), nanos(end));
    // The device read its time between `start` and `end`, after the reading between `before`
    // and `after`: the time at the middle of the reading, and the distance to the middles.
    let reading = before + after.saturating_sub(before) / 2;
    let device = start + end.saturating_sub(start) / 2;
    Some(Truth {
        time: time.saturating_sub(device.saturating_sub(reading)),
        half: end.saturating_sub(start).div_ceil(2) + after.saturating_sub(before).div_ceil(2),
    })
}
