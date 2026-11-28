//! A PTP hardware clock, read with `PTP_SYS_OFFSET_EXTENDED` between two reads of
//! `CLOCK_MONOTONIC_RAW`.
//!
//! The declarations agree with `include/uapi/linux/ptp_clock.h` of Linux 6.12, where the first
//! reserved word became `clockid`, and with `include/uapi/asm-generic/ioctl.h` of Linux 6.1, which
//! x86_64 and aarch64 both use. A kernel before 6.12 refuses a `clockid` other than 0 with
//! `EINVAL`. The C library, glibc or musl, gives `ioctl`.

#![expect(unsafe_code, reason = "a PTP hardware clock is read only through `ioctl`")]

use core::ffi::{c_int, c_uint, c_ulong};
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::path::Path;

use super::model::Sample;

/// The most measurements of one call.
pub(super) const MAX_SAMPLES: usize = 25;
/// The clock of the brackets: `CLOCK_MONOTONIC_RAW` of `include/uapi/linux/time.h`.
const CLOCK_MONOTONIC_RAW: c_int = 4;

/// `struct ptp_clock_time`.
#[derive(Clone, Copy, Default)]
#[repr(C)]
struct ClockTime {
    sec: i64,
    nsec: u32,
    reserved: u32,
}

/// `struct ptp_sys_offset_extended`: the kernel writes `n_samples` triples of the bracket start,
/// the time of the device, and the bracket end.
#[repr(C)]
struct SysOffsetExtended {
    n_samples: c_uint,
    clockid: c_int,
    rsv: [c_uint; 2],
    ts: [[ClockTime; 3]; MAX_SAMPLES],
}

const _: () = {
    assert!(size_of::<ClockTime>() == 16);
    assert!(size_of::<SysOffsetExtended>() == 1216);
    assert!(core::mem::offset_of!(SysOffsetExtended, ts) == 16);
};

/// `_IOWR(PTP_CLK_MAGIC, 9, struct ptp_sys_offset_extended)`: the direction read and write (3) in
/// bits 30 and 31, the size in bits 16 to 29, `'='` in bits 8 to 15, and the number in bits 0 to 7.
const PTP_SYS_OFFSET_EXTENDED: c_ulong =
    (3 << 30) | ((size_of::<SysOffsetExtended>() as c_ulong) << 16) | ((b'=' as c_ulong) << 8) | 9;

unsafe extern "C" {
    /// `int ioctl(int fd, unsigned long request, ...)`.
    fn ioctl(fd: c_int, request: c_ulong, ...) -> c_int;
}

/// Why a device gives no sample.
#[derive(Debug)]
pub(super) enum Failure {
    /// The call failed, with this error of the system.
    Call(io::Error),
    /// The device gave a time before the Unix epoch, or a bracket that runs back.
    Invalid,
}

/// An open PTP hardware clock.
#[derive(Debug)]
pub(super) struct Device(File);

impl Device {
    pub(super) fn open(path: &Path) -> io::Result<Self> {
        File::open(path).map(Self)
    }

    /// Reads the device `reads` times, from 1 to [`MAX_SAMPLES`], and gives the sample with the
    /// narrowest bracket. `ahead` is the time that the device is ahead of UTC.
    pub(super) fn sample(&self, reads: usize, ahead: u64) -> Result<Sample, Failure> {
        let mut request = SysOffsetExtended {
            n_samples: c_uint::try_from(reads.clamp(1, MAX_SAMPLES)).unwrap_or(1),
            clockid: CLOCK_MONOTONIC_RAW,
            rsv: [0; 2],
            ts: [[ClockTime::default(); 3]; MAX_SAMPLES],
        };
        // SAFETY: `request` is a valid `struct ptp_sys_offset_extended`, the structure of the
        // request, and the kernel writes only inside it.
        if unsafe { ioctl(self.0.as_raw_fd(), PTP_SYS_OFFSET_EXTENDED, &raw mut request) } == -1 {
            return Err(Failure::Call(io::Error::last_os_error()));
        }
        let mut narrowest: Option<Sample> = None;
        for [before, device, after] in request.ts.iter().take(reads.clamp(1, MAX_SAMPLES)) {
            let reference = nanos(*device).and_then(|time| time.checked_sub(ahead));
            let sample = nanos(*before)
                .zip(reference)
                .zip(nanos(*after))
                .and_then(|((before, reference), after)| Sample::bracket(before, reference, after))
                .ok_or(Failure::Invalid)?;
            if narrowest.is_none_or(|best| sample.half < best.half) {
                narrowest = Some(sample);
            }
        }
        narrowest.ok_or(Failure::Invalid)
    }
}

/// The nanoseconds of `time`, or `None` for a time before the origin or a fraction of a second
/// above one second.
fn nanos(time: ClockTime) -> Option<u64> {
    let secs = u64::try_from(time.sec).ok()?;
    (time.nsec < 1_000_000_000).then_some(())?;
    secs.checked_mul(1_000_000_000)?.checked_add(u64::from(time.nsec))
}
