//! On macOS, kqueue watches both directions of a socket and the open direction of a pipe.
//! Each filter uses `EV_CLEAR` for edge-triggered delivery. A descriptor outside the resource
//! table uses `EV_ONESHOT` for the direction of its operation. The read
//! end of the wake pipe has a level-triggered registration of `EVFILT_READ`: another thread, or a
//! signal handler, writes the pipe. Only the write must be async-signal-safe.
//! A job of the blocking service wakes the driver through a separate `EVFILT_USER` event.
//!
//! A poll of the exit of a process ([`EXITED`]) is a one-shot registration of `EVFILT_PROC` with
//! `NOTE_EXIT`, whose identifier is the process ID. A process that ended, also one that is a zombie
//! now, refuses the registration with `ESRCH`: measured on macOS 27.2.1 (`xnu-13432.41.4`).
//!
//! A poll of a time ([`ELAPSED`]) is a one-shot timer (`EVFILT_TIMER` with `NOTE_USECONDS`), whose
//! identifier is the descriptor of its entry.
//!
//! The selector reports each event with the `poll` bit of its filter: `POLLIN` for `EVFILT_READ`,
//! `POLLOUT` for `EVFILT_WRITE`, [`EXITED`] for `EVFILT_PROC`, and [`ELAPSED`] for `EVFILT_TIMER`. The declarations agree with `sys/event.h` and
//! `sys/_types/_timespec.h` of the macOS 27.2 SDK (`MacOSX27.2.sdk`) on aarch64.

use core::ffi::{c_int, c_long, c_uint};
use core::mem::{offset_of, size_of};
use core::ptr;
use core::time::Duration;
use std::io;
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, FromRawFd as _, OwnedFd, RawFd};

use super::sys::{F_SETFD, FD_CLOEXEC, fcntl};
use super::{DEADLINE, ELAPSED, EXITED, POLLIN, POLLOUT, WAKE};
use crate::driver::{Half, out_of_memory};
use crate::memory::Arc;
use crate::time::Suspend;

/// The kqueue of a poller. A clone refers to the same kqueue.
#[derive(Debug, Clone)]
pub(super) struct Selector(Arc<OwnedFd>);

impl Selector {
    /// A new kqueue that closes at an exec, with the read end `wake` of the wake pipe registered,
    /// so that a wake from another thread or from a signal handler ends a wait.
    ///
    /// # Errors
    ///
    /// The error of `kqueue`, of `fcntl`, or of the registration of `wake`.
    #[expect(unsafe_code, reason = "the C library returns a new descriptor")]
    pub(super) fn new(wake: BorrowedFd<'_>) -> io::Result<Self> {
        // SAFETY: the call takes no pointer.
        let fd = unsafe { kqueue() };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the C library returned a new descriptor that nothing else owns.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        // SAFETY: the command takes one `int` argument.
        if unsafe { fcntl(fd.as_raw_fd(), F_SETFD, FD_CLOEXEC) } < 0 {
            return Err(io::Error::last_os_error());
        }
        let selector = Self(Arc::try_new(fd).map_err(out_of_memory)?);
        let pipe = registration(wake.as_raw_fd(), EVFILT_READ, EV_ADD, WAKE);
        let notify = registration(0, EVFILT_USER, EV_ADD | EV_CLEAR, super::NOTIFY);
        selector.apply(&[pipe, notify])?;
        Ok(selector)
    }

    /// Wake a waiter without a byte in the pipe. The kernel clears the event on delivery.
    pub(super) fn notify(&self) -> io::Result<()> {
        self.apply(&[Event {
            fflags: NOTE_TRIGGER,
            ..registration(0, EVFILT_USER, 0, super::NOTIFY)
        }])
    }

    /// The kqueue: it is readable when an event waits.
    pub(super) fn fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }

    /// A pipe end can use only one filter. A socket needs both.
    ///
    /// # Errors
    ///
    /// The error of a registration. Nothing changed then.
    pub(super) fn add(&self, fd: RawFd, data: u64, pipe: Option<Half>) -> io::Result<()> {
        let flags = EV_ADD | EV_CLEAR;
        if let Some(half) = pipe {
            let filter = match half {
                Half::Read => EVFILT_READ,
                Half::Write => EVFILT_WRITE,
            };
            return self.apply(&[registration(fd, filter, flags, data)]);
        }
        let changes = [EVFILT_READ, EVFILT_WRITE].map(|filter| registration(fd, filter, flags, data));
        let added = self.apply(&changes);
        if added.is_err() {
            self.delete(fd);
        }
        added
    }

    /// Ends the registrations of `fd`. The kqueue ends them at the close of `fd` too, but another
    /// descriptor can keep the file open while the poller gives `fd` to its caller. A descriptor
    /// with no registration, such as a file, gives `ENOENT`, and nothing changes.
    pub(super) fn delete(&self, fd: RawFd) {
        let changes = [EVFILT_READ, EVFILT_WRITE].map(|filter| registration(fd, filter, EV_DELETE, 0));
        drop(self.apply(&changes));
    }

    /// Waits one time for the `poll` bits `events` of `fd`, with `data`: for the exit of the
    /// process `fd` with [`EXITED`], else for `POLLIN` when it has it, else for `POLLOUT`. A
    /// one-shot registration ends at its event.
    pub(super) fn arm(&self, fd: RawFd, events: u32, data: u64) -> io::Result<()> {
        self.apply(&[registration(fd, filter(events), EV_ADD | EV_ONESHOT, data)])
    }

    /// Waits one time for `micros` microseconds, in a timer whose identifier is `ident`, with
    /// `data`.
    pub(super) fn delay(&self, ident: RawFd, micros: u64, data: u64) -> io::Result<()> {
        // A child can signal before its status is ready. Keep its next check on time.
        // A stream retry can still share its wake with other timers.
        let flags = if ident == super::RETRY_TIMER {
            NOTE_USECONDS
        } else {
            NOTE_USECONDS | NOTE_CRITICAL
        };
        let timer = Event {
            fflags: flags,
            data: i64::try_from(micros).unwrap_or(i64::MAX),
            ..registration(ident, EVFILT_TIMER, EV_ADD | EV_ONESHOT, data)
        };
        self.apply(&[timer])
    }

    /// Ends the one-shot registration of `fd` for `events`.
    pub(super) fn disarm(&self, fd: RawFd, events: u32) {
        drop(self.apply(&[registration(fd, filter(events), EV_DELETE, 0)]));
    }

    /// Waits at most for `timeout`, or with no limit, for events, and writes them into `events`.
    /// Gives their number.
    ///
    /// # Errors
    ///
    /// An error of `kevent64`, such as `Interrupted`.
    pub(super) fn wait(&self, events: &mut [Event], timeout: Option<Duration>) -> io::Result<usize> {
        // A zero timespec can put the thread to sleep when the queue is empty.
        if timeout == Some(Duration::ZERO) {
            return self.wait_with(events, &[], KEVENT_FLAG_IMMEDIATE, None);
        }
        let timeout = timeout.map(|timeout| Timespec {
            // A wait of more than 136 years has no end in practice.
            tv_sec: c_long::try_from(timeout.as_secs())
                .unwrap_or(c_long::MAX)
                .min(c_long::from(u32::MAX)),
            tv_nsec: c_long::from(timeout.subsec_nanos()),
        });
        self.wait_with(events, &[], 0, timeout.as_ref())
    }

    /// With no space for events, kevent64 returns the first error directly. It cannot wait
    /// or take a pending event. If the second socket filter fails, add removes the first.
    fn apply(&self, changes: &[Event]) -> io::Result<()> {
        self.wait_with(&mut [], changes, 0, None).map(drop)
    }

    /// Apply the changes and take at most one array of events.
    #[expect(unsafe_code, reason = "the kernel reads the changes and writes the event array")]
    fn wait_with(
        &self,
        events: &mut [Event],
        changes: &[Event],
        flags: c_uint,
        timeout: Option<&Timespec>,
    ) -> io::Result<usize> {
        let len = c_int::try_from(changes.len()).map_err(|_| io::ErrorKind::InvalidInput)?;
        let capacity = c_int::try_from(events.len()).unwrap_or(c_int::MAX);
        // SAFETY: both slices cover the counts given. The timeout is null or valid for the call.
        let count = unsafe {
            kevent64(
                self.0.as_raw_fd(),
                changes.as_ptr(),
                len,
                events.as_mut_ptr(),
                capacity,
                flags,
                timeout.map_or(ptr::null(), ptr::from_ref),
            )
        };
        usize::try_from(count).map_err(|_| io::Error::last_os_error())
    }
}

/// The clock and absolute deadline of the one-shot timer in the kqueue.
#[derive(Debug)]
pub(super) struct Timer(Option<(Suspend, u64)>);

impl Timer {
    /// The timer of a poller.
    pub(super) const fn new() -> Self {
        Self(None)
    }

    /// Waits for events as [`Selector::wait`] does, until `until`. The kernel counts the time on
    /// the clock of the deadline: `mach_continuous_time` for [`Suspend::Advances`], which also
    /// counts a sleep, and `mach_absolute_time` for [`Suspend::Pauses`]. A wake or an I/O event
    /// leaves the timer armed. The poller forgets the timer when it receives its event.
    pub(super) fn wait(
        &mut self,
        selector: &Selector,
        events: &mut [Event],
        until: crate::clock::Until,
    ) -> io::Result<usize> {
        let clock = until.instant.domain().suspend();
        let at = until.instant.as_nanos();
        // On error the kernel might have consumed the change. Arm it again on the next wait.
        let change = (self.0.take() != Some((clock, at))).then(|| {
            let continuous = match clock {
                Suspend::Advances => NOTE_MACH_CONTINUOUS_TIME,
                Suspend::Pauses => 0,
            };
            Event {
                fflags: NOTE_ABSOLUTE | NOTE_MACHTIME | NOTE_CRITICAL | continuous,
                data: i64::try_from(crate::clock::mach_ticks(at)).unwrap_or(i64::MAX),
                ..registration(DEADLINE_TIMER, EVFILT_TIMER, EV_ADD | EV_ONESHOT, DEADLINE)
            }
        });
        let count = selector.wait_with(events, change.as_slice(), 0, None)?;
        self.0 = Some((clock, at));
        Ok(count)
    }
}

/// The one-shot registrations of the entries of descriptors that are no resource. Each filter of
/// kqueue has its own, so a receive and a send that wait on one descriptor at one time each have
/// one, and this type only gives each call to the selector.
#[derive(Debug)]
pub(super) struct OneShots;

impl OneShots {
    /// The one-shot registrations of a poller, which need no memory of their own.
    #[expect(clippy::unnecessary_wraps, reason = "the epoll form refuses when the allocator does")]
    pub(super) const fn new(_entries: usize) -> io::Result<Self> {
        Ok(Self)
    }

    /// Waits one time for `events` of `fd`, with `data` ([`Selector::arm`]).
    pub(super) fn arm(&mut self, selector: &Selector, fd: RawFd, events: u32, data: u64) -> io::Result<()> {
        selector.arm(fd, events, data)
    }

    /// Ends the one-shot registration of `fd` for `events` ([`Selector::disarm`]).
    pub(super) fn disarm(&mut self, selector: &Selector, fd: RawFd, events: u32) {
        selector.disarm(fd, events);
    }

    /// The data and the events of `event`, the one wait that it ends.
    pub(super) fn decode(&mut self, _selector: &Selector, event: Event) -> [Option<(u64, u32)>; 2] {
        [Some(decode(event)), None]
    }
}

/// The data of the registration of `event`, and its events as `poll` bits.
fn decode(event: Event) -> (u64, u32) {
    let events = match event.filter {
        EVFILT_READ => POLLIN,
        EVFILT_WRITE => POLLOUT,
        EVFILT_PROC => EXITED,
        EVFILT_TIMER => ELAPSED,
        _ => 0,
    };
    (event.udata, events)
}

/// The filter of the `poll` bits `events`.
const fn filter(events: u32) -> i16 {
    if events & EXITED != 0 {
        EVFILT_PROC
    } else if events & ELAPSED != 0 {
        EVFILT_TIMER
    } else if events & POLLIN != 0 {
        EVFILT_READ
    } else {
        EVFILT_WRITE
    }
}

/// A change of the registration of `filter` of `fd`, which is a process ID for `EVFILT_PROC` and
/// the identifier of a timer for `EVFILT_TIMER`.
fn registration(fd: RawFd, filter: i16, flags: u16, data: u64) -> Event {
    Event {
        ident: u64::try_from(fd).unwrap_or(u64::MAX),
        filter,
        flags,
        fflags: if filter == EVFILT_PROC { NOTE_EXIT } else { 0 },
        udata: data,
        ..Event::default()
    }
}

#[expect(unsafe_code, reason = "libSystem of macOS gives these functions")]
unsafe extern "C" {
    /// `int kqueue(void)`.
    fn kqueue() -> c_int;
    /// All calls on this queue use the same 64-bit event format.
    fn kevent64(
        kq: c_int,
        changelist: *const Event,
        nchanges: c_int,
        eventlist: *mut Event,
        nevents: c_int,
        flags: c_uint,
        timeout: *const Timespec,
    ) -> c_int;
}

/// A change or an event in the layout of `struct kevent64_s`.
#[repr(C)]
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct Event {
    /// The identifier of the event: a descriptor, or the identifier of a user event.
    ident: u64,
    filter: i16,
    flags: u16,
    fflags: u32,
    /// The data of the filter, or the error of a change in a receipt.
    data: i64,
    /// The data of the registration, which the kernel does not read.
    udata: u64,
    ext: [u64; 2],
}

/// `struct timespec`, with a `long` for each field on aarch64.
#[repr(C)]
struct Timespec {
    tv_sec: c_long,
    tv_nsec: c_long,
}

const _: () = {
    assert!(size_of::<Event>() == 48);
    assert!(offset_of!(Event, filter) == 8);
    assert!(offset_of!(Event, flags) == 10);
    assert!(offset_of!(Event, fflags) == 12);
    assert!(offset_of!(Event, data) == 16);
    assert!(offset_of!(Event, udata) == 24);
    assert!(offset_of!(Event, ext) == 32);
    assert!(size_of::<Timespec>() == 16);
};

const KEVENT_FLAG_IMMEDIATE: c_uint = 1;
const EVFILT_READ: i16 = -1;
const EVFILT_WRITE: i16 = -2;
const EVFILT_PROC: i16 = -5;
const EVFILT_TIMER: i16 = -7;
const EVFILT_USER: i16 = -10;
const NOTE_TRIGGER: u32 = 0x0100_0000;
const EV_ADD: u16 = 0x0001;
const EV_DELETE: u16 = 0x0002;
const EV_ONESHOT: u16 = 0x0010;
const EV_CLEAR: u16 = 0x0020;
/// The `fflags` of `EVFILT_PROC` for the exit of the process, and of `EVFILT_TIMER` for a time in
/// microseconds.
const NOTE_EXIT: u32 = 0x8000_0000;
const NOTE_USECONDS: u32 = 0x2;
const NOTE_ABSOLUTE: u32 = 0x8;
/// The timer takes no leeway of the coalescing of timers, which ends it about 1 ms late.
const NOTE_CRITICAL: u32 = 0x20;
const NOTE_MACH_CONTINUOUS_TIME: u32 = 0x80;
const NOTE_MACHTIME: u32 = 0x100;

/// The identifier of the timer of a timed wait: no process ID of macOS, as for the timer of the
/// retry.
const DEADLINE_TIMER: RawFd = RawFd::MAX - 1;
