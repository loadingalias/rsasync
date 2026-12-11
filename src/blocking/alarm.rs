//! A kernel timer at an absolute instant of a native clock, which a wake from another thread also
//! ends: one descriptor, and no thread. `timerfd` on Linux, and a `kqueue` with an absolute timer
//! and a user event on macOS.

use std::io;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};
use std::sync::Arc;
use std::task::Wake;

use crate::time::Suspend;

/// The timer of one timed wait.
pub(super) struct Alarm {
    fd: OwnedFd,
    /// The deadline, in nanoseconds of the clock of `suspend`.
    #[cfg(target_os = "macos")]
    at: u64,
    #[cfg(target_os = "macos")]
    suspend: Suspend,
}

#[cfg(target_os = "linux")]
mod sys {
    use core::ffi::{c_int, c_void};

    /// `include/uapi/linux/time.h` and `timerfd.h` of Linux 6.1: the same on x86_64 and aarch64.
    pub(super) const CLOCK_MONOTONIC: c_int = 1;
    pub(super) const CLOCK_BOOTTIME: c_int = 7;
    pub(super) const TFD_CLOEXEC: c_int = 0o200_0000;
    pub(super) const TFD_TIMER_ABSTIME: c_int = 1;

    /// `struct timespec` and `struct itimerspec` on these 64-bit targets, as the process code of
    /// the driver declares them.
    #[repr(C)]
    pub(super) struct Timespec {
        pub(super) tv_sec: i64,
        pub(super) tv_nsec: i64,
    }

    #[repr(C)]
    pub(super) struct ITimerSpec {
        pub(super) it_interval: Timespec,
        pub(super) it_value: Timespec,
    }

    #[expect(unsafe_code, reason = "the C library of each Linux target gives these functions")]
    unsafe extern "C" {
        pub(super) fn timerfd_create(clockid: c_int, flags: c_int) -> c_int;
        pub(super) fn timerfd_settime(fd: c_int, flags: c_int, new: *const ITimerSpec, old: *mut ITimerSpec) -> c_int;
        pub(super) fn read(fd: c_int, buf: *mut c_void, count: usize) -> isize;
    }
}

#[cfg(target_os = "macos")]
mod sys {
    use core::ffi::{c_int, c_long, c_void};

    /// `sys/event.h` of the macOS 27.2 SDK.
    pub(super) const EVFILT_TIMER: i16 = -7;
    pub(super) const EVFILT_USER: i16 = -10;
    pub(super) const EV_ADD: u16 = 0x1;
    pub(super) const EV_CLEAR: u16 = 0x20;
    pub(super) const NOTE_TRIGGER: u32 = 0x0100_0000;
    pub(super) const NOTE_ABSOLUTE: u32 = 0x8;
    pub(super) const NOTE_MACH_CONTINUOUS_TIME: u32 = 0x80;
    pub(super) const NOTE_MACHTIME: u32 = 0x100;

    /// `struct kevent`.
    #[repr(C)]
    pub(super) struct Kevent {
        pub(super) ident: usize,
        pub(super) filter: i16,
        pub(super) flags: u16,
        pub(super) fflags: u32,
        pub(super) data: isize,
        pub(super) udata: *mut c_void,
    }

    /// `struct timespec`, the type of the timeout of `kevent`, as the poller of the driver declares it.
    #[repr(C)]
    pub(super) struct Timespec {
        tv_sec: c_long,
        tv_nsec: c_long,
    }

    /// `struct mach_timebase_info`: nanoseconds are ticks times `numer` over `denom`.
    #[repr(C)]
    #[derive(Default)]
    pub(super) struct Timebase {
        pub(super) numer: u32,
        pub(super) denom: u32,
    }

    #[expect(unsafe_code, reason = "the C library of macOS gives these functions")]
    unsafe extern "C" {
        pub(super) fn kqueue() -> c_int;
        pub(super) fn kevent(
            kq: c_int,
            changes: *const Kevent,
            nchanges: c_int,
            events: *mut Kevent,
            nevents: c_int,
            timeout: *const Timespec,
        ) -> c_int;
        pub(super) fn mach_timebase_info(info: *mut Timebase) -> c_int;
    }

    /// The event `filter` of `ident` with `flags` and `fflags`.
    pub(super) const fn event(ident: usize, filter: i16, flags: u16, fflags: u32, data: isize) -> Kevent {
        Kevent {
            ident,
            filter,
            flags,
            fflags,
            data,
            udata: core::ptr::null_mut(),
        }
    }
}

/// The descriptor that a call of the C library gave, or its error.
#[expect(unsafe_code, reason = "a descriptor that the call gave is for this owner alone")]
fn owned(fd: core::ffi::c_int) -> io::Result<OwnedFd> {
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the call gave a new descriptor, which only this owner names.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(target_os = "linux")]
#[expect(
    unsafe_code,
    reason = "each call takes the descriptor of the timer and memory of this frame"
)]
impl Alarm {
    /// A timer at `at` nanoseconds of the native clock of `suspend`.
    pub(super) fn new(suspend: Suspend, at: u64) -> io::Result<Self> {
        let clock = match suspend {
            Suspend::Advances => sys::CLOCK_BOOTTIME,
            Suspend::Pauses => sys::CLOCK_MONOTONIC,
        };
        // SAFETY: the call takes no pointer.
        let fd = unsafe { sys::timerfd_create(clock, sys::TFD_CLOEXEC) };
        let alarm = Self { fd: owned(fd)? };
        // An instant of 0 would disarm the timer: it passed, as 1 has.
        if alarm.set(sys::TFD_TIMER_ABSTIME, at.max(1)) < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(alarm)
    }

    /// Sets the timer to `at` nanoseconds, from the origin of its clock or from now. Gives the
    /// result of the call.
    fn set(&self, flags: core::ffi::c_int, at: u64) -> core::ffi::c_int {
        let part = |value: u64| i64::try_from(value).unwrap_or(i64::MAX);
        let new = sys::ITimerSpec {
            it_interval: sys::Timespec { tv_sec: 0, tv_nsec: 0 },
            it_value: sys::Timespec {
                tv_sec: part(at / 1_000_000_000),
                tv_nsec: part(at % 1_000_000_000),
            },
        };
        // SAFETY: `new` is a valid `itimerspec`, and the call writes no old value.
        unsafe { sys::timerfd_settime(self.fd.as_raw_fd(), flags, &raw const new, core::ptr::null_mut()) }
    }

    /// Blocks until the timer is due or a wake made it due. A signal ends it early.
    pub(super) fn wait(&self) {
        let mut count = 0_u64;
        // SAFETY: the call writes at most 8 bytes, the size of `count`.
        let _ = unsafe { sys::read(self.fd.as_raw_fd(), (&raw mut count).cast(), size_of::<u64>()) };
    }

    /// Makes the timer due now, for a wake of the waiter. The timer and the value are valid, so
    /// the call does not fail.
    fn ring(&self) {
        self.set(0, 1);
    }
}

#[cfg(target_os = "macos")]
#[expect(
    unsafe_code,
    reason = "each call takes the descriptor of the queue and memory of this frame"
)]
impl Alarm {
    /// A timer at `at` nanoseconds of the native clock of `suspend`.
    pub(super) fn new(suspend: Suspend, at: u64) -> io::Result<Self> {
        // SAFETY: the call takes no pointer.
        let fd = owned(unsafe { sys::kqueue() })?;
        let user = sys::event(0, sys::EVFILT_USER, sys::EV_ADD | sys::EV_CLEAR, 0, 0);
        // SAFETY: one change, which the call reads, and no event list.
        if unsafe {
            sys::kevent(
                fd.as_raw_fd(),
                &raw const user,
                1,
                core::ptr::null_mut(),
                0,
                core::ptr::null(),
            )
        } < 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { fd, at, suspend })
    }

    /// Blocks until the deadline or a wake. A signal ends it early. An absolute timer is one-shot,
    /// so each wait adds it again with the same deadline.
    pub(super) fn wait(&self) {
        let mut base = sys::Timebase::default();
        // SAFETY: the call writes only `base`.
        unsafe { sys::mach_timebase_info(&raw mut base) };
        // Ticks, rounded up, so the timer never ends before the deadline that the clock reads.
        let ticks = u128::from(self.at)
            .saturating_mul(u128::from(base.denom))
            .div_ceil(u128::from(base.numer.max(1)));
        let continuous = match self.suspend {
            Suspend::Advances => sys::NOTE_MACH_CONTINUOUS_TIME,
            Suspend::Pauses => 0,
        };
        let timer = sys::event(
            1,
            sys::EVFILT_TIMER,
            sys::EV_ADD,
            sys::NOTE_ABSOLUTE | sys::NOTE_MACHTIME | continuous,
            isize::try_from(ticks).unwrap_or(isize::MAX),
        );
        let mut event = sys::event(0, 0, 0, 0, 0);
        // SAFETY: one change, which the call reads, and one event, which it writes.
        let _ = unsafe {
            sys::kevent(
                self.fd.as_raw_fd(),
                &raw const timer,
                1,
                &raw mut event,
                1,
                core::ptr::null(),
            )
        };
    }

    /// Triggers the user event, for a wake of the waiter.
    fn ring(&self) {
        let trigger = sys::event(0, sys::EVFILT_USER, 0, sys::NOTE_TRIGGER, 0);
        // SAFETY: one change, which the call reads, and no event list.
        let _ = unsafe {
            sys::kevent(
                self.fd.as_raw_fd(),
                &raw const trigger,
                1,
                core::ptr::null_mut(),
                0,
                core::ptr::null(),
            )
        };
    }
}

impl Wake for Alarm {
    fn wake(self: Arc<Self>) {
        self.ring();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.ring();
    }
}

/// The end of a timed wait with no result ([`Waiter::wait_blocking_until`](super::Waiter::wait_blocking_until)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitError {
    /// The job gives no result.
    Failed(super::Failed),
    /// The deadline came first. The job runs on, and a later wait takes its result.
    Expired,
    /// The deadline is an instant of another domain than the clock, so the call did not wait.
    Foreign,
    /// The system gave no timer, for example at its limit of descriptors, so the call did not wait.
    Timer(io::ErrorKind),
}

impl core::fmt::Display for WaitError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Failed(failed) => failed.fmt(f),
            Self::Expired => f.write_str("the deadline came before the result"),
            Self::Foreign => f.write_str("the deadline is not an instant of the clock"),
            Self::Timer(kind) => write!(f, "the system gave no timer: {kind}"),
        }
    }
}

impl core::error::Error for WaitError {}
