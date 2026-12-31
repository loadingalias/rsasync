//! The selector of the poller on Linux: one epoll descriptor. Each resource has one
//! edge-triggered registration for reads and writes, a descriptor that is no resource has a
//! one-shot registration for the entries that wait on it ([`OneShots`]), and the wake descriptor
//! has a level-triggered one. The readiness queue of a movable pool (`driver::ready`) is an epoll
//! descriptor too ([`Shared`]).
//!
//! The declarations agree with `sys/epoll.h` of glibc and musl and with
//! `include/uapi/linux/eventpoll.h` of Linux 6.1 and 7.0. The structure `epoll_event` is packed on
//! x86_64 (`EPOLL_PACKED`) and has its natural layout on each other processor. The event bits of epoll are the
//! `poll` bits that the poller reads.

use core::ffi::c_int;
#[cfg(movable_io)]
use core::ffi::c_long;
use core::mem::{offset_of, size_of};
#[cfg(movable_io)]
use core::ptr;
use core::time::Duration;
use std::collections::HashMap;
use std::io;
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, FromRawFd as _, OwnedFd, RawFd};

use super::{DEADLINE, ONE_SHOT, POLLERR, POLLHUP, POLLIN, POLLOUT, POLLPRI, POLLRDHUP, WAKE};
use crate::blocking::alarm::Alarm;
#[cfg(movable_io)]
use crate::clock::Until;
use crate::driver::out_of_memory;
#[cfg(movable_io)]
use crate::driver::sys::syscall;
use crate::memory::Rc;
use crate::time::Suspend;
#[cfg(movable_io)]
use crate::uring::sys::KernelTimespec;
use crate::uring::{Sqe, sys::IORING_OP_POLL_ADD};

/// `EBUSY` (`include/uapi/asm-generic/errno-base.h`).
const EBUSY: i32 = 16;

/// The events of a resource: each edge of its reads and its writes, its urgent data, and the end of the
/// read side of its peer.
const RESOURCE_EVENTS: u32 = POLLIN | POLLPRI | POLLOUT | POLLRDHUP | EPOLLET;

/// The epoll descriptor of a poller. A clone refers to the same descriptor.
#[derive(Debug, Clone)]
pub(super) struct Selector(Rc<OwnedFd>);

impl Selector {
    /// A new epoll descriptor, with `wake` registered, so that a wake from another thread ends a
    /// wait.
    ///
    /// # Errors
    ///
    /// The error of `epoll_create1` or of the registration of `wake`.
    pub(super) fn new(wake: BorrowedFd<'_>) -> io::Result<Self> {
        let selector = Self(Rc::try_new(create()?).map_err(out_of_memory)?);
        selector.control(EPOLL_CTL_ADD, wake.as_raw_fd(), POLLIN, WAKE)?;
        Ok(selector)
    }

    /// The epoll descriptor: it is readable when an event waits.
    pub(super) fn fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }

    /// Registers the resource `fd` with `data`, edge-triggered for reads and writes.
    pub(super) fn add(&self, fd: RawFd, data: u64) -> io::Result<()> {
        self.control(EPOLL_CTL_ADD, fd, RESOURCE_EVENTS, data)
    }

    /// Ask for a new edge when a bounded read left the error queue nonempty.
    pub(super) fn refresh(&self, fd: RawFd, data: u64) -> io::Result<()> {
        self.control(EPOLL_CTL_MOD, fd, RESOURCE_EVENTS, data)
    }

    /// Ends the registration of `fd`. The poller then reports no event of it, also when another
    /// descriptor still refers to its file. A descriptor with no registration, such as a file,
    /// gives `ENOENT`, and nothing changes.
    pub(super) fn delete(&self, fd: RawFd) {
        drop(self.control(EPOLL_CTL_DEL, fd, 0, 0));
    }

    /// Waits one time for the `poll` bits `events` of `fd`, with `data`.
    fn arm(&self, first: c_int, fd: RawFd, events: u32, data: u64) -> io::Result<()> {
        let events = events | EPOLLONESHOT;
        // A one-shot registration stays in epoll after delivery. A later wait must enable it again.
        self.control(first, fd, events, data)
            .or_else(|error| match (first, error.kind()) {
                (EPOLL_CTL_MOD, io::ErrorKind::NotFound) => self.control(EPOLL_CTL_ADD, fd, events, data),
                (EPOLL_CTL_ADD, io::ErrorKind::AlreadyExists) => self.control(EPOLL_CTL_MOD, fd, events, data),
                _ => Err(error),
            })
    }

    /// Waits at most for `timeout`, or with no limit, for events, and writes them into `events`.
    /// Gives their number.
    ///
    /// # Errors
    ///
    /// An error of `epoll_wait`, such as `Interrupted`.
    #[expect(unsafe_code, reason = "the kernel writes the event array")]
    pub(super) fn wait(&self, events: &mut [Event], timeout: Option<Duration>) -> io::Result<usize> {
        // Rounded up, so the wait does not end before its time.
        let timeout = timeout.map_or(-1, |timeout| {
            c_int::try_from(timeout.as_nanos().div_ceil(1_000_000)).unwrap_or(c_int::MAX)
        });
        let capacity = c_int::try_from(events.len()).unwrap_or(c_int::MAX);
        // SAFETY: the array has `capacity` events, and the kernel writes at most that many.
        let count = unsafe { epoll_wait(self.0.as_raw_fd(), events.as_mut_ptr(), capacity, timeout) };
        usize::try_from(count).map_err(|_| io::Error::last_os_error())
    }

    /// One `epoll_ctl`.
    fn control(&self, op: c_int, fd: RawFd, events: u32, data: u64) -> io::Result<()> {
        control(self.fd(), op, fd, events, data)
    }
}

/// A new epoll descriptor.
///
/// # Errors
///
/// The error of `epoll_create1`.
#[expect(unsafe_code, reason = "the C library returns a new descriptor")]
fn create() -> io::Result<OwnedFd> {
    // SAFETY: the call takes no pointer.
    let fd = unsafe { epoll_create1(EPOLL_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the C library returned a new descriptor that nothing else owns.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// One `epoll_ctl` of `epoll`.
///
/// # Errors
///
/// The error of the call.
#[expect(unsafe_code, reason = "the call reads one event that lives during the call")]
fn control(epoll: BorrowedFd<'_>, op: c_int, fd: RawFd, events: u32, data: u64) -> io::Result<()> {
    let mut event = Event { events, data };
    // SAFETY: `event` is valid for reads during the call.
    if unsafe { epoll_ctl(epoll.as_raw_fd(), op, fd, &raw mut event) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// `__NR_epoll_pwait2` (Linux 5.11), one number on each processor.
#[cfg(movable_io)]
const SYS_EPOLL_PWAIT2: c_long = 441;

/// The events of the reads of a socket: each edge of its data, its urgent data, and the end of the write
/// side of its peer.
#[cfg(movable_io)]
const READS: u32 = POLLIN | POLLPRI | POLLRDHUP | EPOLLET;

/// The selector that the workers of a movable pool share (`driver::ready`).
#[cfg(movable_io)]
pub(in crate::driver) struct Shared(OwnedFd);

#[cfg(movable_io)]
impl Shared {
    /// # Errors
    ///
    /// The error of `epoll_create1`.
    pub(in crate::driver) fn new() -> io::Result<Self> {
        create().map(Self)
    }

    /// Adds the socket `fd`: each edge of its reads gives an event with `data`.
    pub(in crate::driver) fn add(&self, fd: RawFd, data: u64) -> io::Result<()> {
        control(self.0.as_fd(), EPOLL_CTL_ADD, fd, READS, data)
    }

    /// Removes the socket `fd`, which another descriptor can keep open after its close.
    pub(in crate::driver) fn remove(&self, fd: RawFd) {
        // A failure leaves nothing to remove.
        drop(control(self.0.as_fd(), EPOLL_CTL_DEL, fd, 0, 0));
    }

    /// Adds the ring or the selector `fd` of a worker, disarmed: it gives no event.
    pub(in crate::driver) fn join(&self, fd: RawFd, data: u64) -> io::Result<()> {
        control(self.0.as_fd(), EPOLL_CTL_ADD, fd, EPOLLONESHOT, data)
    }

    /// The ring or the selector `fd` of a worker gives no event until its next arm.
    pub(in crate::driver) fn disarm(&self, fd: RawFd, data: u64) -> io::Result<()> {
        control(self.0.as_fd(), EPOLL_CTL_MOD, fd, EPOLLONESHOT, data)
    }

    /// Takes the events that wait, or waits for them until `until`, at most for `most`. Gives their number. First, it
    /// arms the ring or the selector of a worker, with its data: it gives one event, which disarms it, while it
    /// holds an event or a completion.
    ///
    /// # Errors
    ///
    /// The error of a call, such as `Interrupted`.
    #[expect(unsafe_code, reason = "the kernel writes the event array")]
    pub(in crate::driver) fn wait(
        &self,
        arm: Option<(RawFd, u64)>,
        until: Option<Until>,
        most: Option<Duration>,
        events: &mut [Event],
    ) -> io::Result<u32> {
        if let Some((fd, data)) = arm {
            control(self.0.as_fd(), EPOLL_CTL_MOD, fd, POLLIN | EPOLLONESHOT, data)?;
        }
        let left = until.map(|until| span(until.remaining()));
        let timeout = left.into_iter().chain(most).min().map(KernelTimespec::from);
        let timeout = timeout.as_ref().map_or(ptr::null(), ptr::from_ref);
        let capacity = c_int::try_from(events.len()).unwrap_or(c_int::MAX);
        let (list, no_mask) = (events.as_mut_ptr(), ptr::null::<u64>());
        // SAFETY: the array has `capacity` events, and the kernel writes at most that many. The timeout
        // is null or lives during the call, and the call names no signal mask.
        let count = unsafe {
            syscall(
                SYS_EPOLL_PWAIT2,
                self.0.as_raw_fd(),
                list,
                capacity,
                timeout,
                no_mask,
                0_usize,
            )
        };
        u32::try_from(count).map_err(|_| io::Error::last_os_error())
    }
}

/// The time of one wait of at most `left`. The kernel can end a wait of more than 50 ms up to 0.5%
/// after its time (`select_estimate_accuracy`), so the first wait of a long time ends before it, and
/// the worker waits again.
#[cfg(movable_io)]
fn span(left: Duration) -> Duration {
    if left > Duration::from_millis(50) {
        left.saturating_sub(left / 200)
    } else {
        left
    }
}

/// The timer, its clock and its absolute deadline in nanoseconds. The timer uses `CLOCK_BOOTTIME`
/// for [`Suspend::Advances`] and `CLOCK_MONOTONIC` for [`Suspend::Pauses`].
#[derive(Debug)]
pub(super) struct Timer(Option<(Alarm, Suspend, u64)>);

impl Timer {
    /// The timer of a poller, which creates its `timerfd` at its first wait.
    pub(super) const fn new() -> Self {
        Self(None)
    }

    /// Waits for events as [`Selector::wait`] does, until `until`. The kernel counts the time on
    /// the clock of the deadline, and ends the wait at the deadline or later.
    ///
    /// # Errors
    ///
    /// The error of the creation, the registration, or the setting of the timer, or of the wait.
    pub(super) fn wait(
        &mut self,
        selector: &Selector,
        events: &mut [Event],
        until: crate::clock::Until,
    ) -> io::Result<usize> {
        let (suspend, at) = (until.instant.domain().suspend(), until.instant.as_nanos());
        match &mut self.0 {
            // The poller checks that the deadline is still ahead before each wait. A wake or
            // an I/O event leaves the absolute timer armed for that same instant.
            Some((alarm, clock, armed)) if *clock == suspend => {
                if *armed != at {
                    alarm.at(at)?;
                    *armed = at;
                }
            }
            _ => {
                let alarm = Alarm::new(suspend, at)?;
                selector.control(EPOLL_CTL_ADD, alarm.fd().as_raw_fd(), POLLIN | EPOLLET, DEADLINE)?;
                self.0 = Some((alarm, suspend, at));
            }
        }
        selector.wait(events, None)
    }
}

/// The one-shot registrations of the entries of descriptors that are no resource. epoll has one
/// registration for each descriptor, so a receive and a send that wait on one descriptor at one
/// time share it: it waits for the events of both, and an event goes to each entry whose
/// direction it makes ready. So each entry waits as with a one-shot registration of its own, as
/// with a filter of kqueue.
#[derive(Debug, Default)]
pub(super) struct OneShots(HashMap<RawFd, Waiting>);

/// The entries that wait on one descriptor: the data and the events of the entry of each
/// direction, read and write.
type Waiting = [Option<(u64, u32)>; 2];

/// The events that the registration of the descriptor of `waiting` waits for.
fn interest(waiting: &Waiting) -> u32 {
    waiting.iter().flatten().fold(0, |events, &(_, entry)| events | entry)
}

/// The direction of a wait for `events`: the read direction for `POLLIN`, else the write
/// direction.
const fn direction(events: u32) -> usize {
    if events & POLLIN != 0 { 0 } else { 1 }
}

impl OneShots {
    /// Waits once for `events` on the descriptor of `sqe`. The other direction can wait with it.
    ///
    /// # Errors
    ///
    /// `EBUSY` when another entry of the same direction waits on `fd`, `OutOfMemory`, or the error of
    /// `epoll_ctl`. Nothing changes then.
    pub(super) fn arm(&mut self, selector: &Selector, sqe: &Sqe, events: u32, data: u64) -> io::Result<()> {
        let fd = sqe.fd;
        self.0.try_reserve(1).map_err(|_| io::ErrorKind::OutOfMemory)?;
        let known = self.0.get(&fd).copied();
        let mut waiting = known.unwrap_or_default();
        let entry = &mut waiting[direction(events)];
        if entry.is_some_and(|(other, _)| other != data) {
            return Err(io::Error::from_raw_os_error(EBUSY));
        }
        *entry = Some((data, events));
        // A child poll brings a new process descriptor. A stream usually waits again on the same descriptor.
        let first = if sqe.opcode == IORING_OP_POLL_ADD && known.is_none() {
            EPOLL_CTL_ADD
        } else {
            EPOLL_CTL_MOD
        };
        selector.arm(first, fd, interest(&waiting), ONE_SHOT | u64::from(fd.cast_unsigned()))?;
        self.0.insert(fd, waiting);
        Ok(())
    }

    /// Ends the wait of the entry of `events` on `fd`. The entry of the other direction waits on:
    /// the registration keeps the events of both, and an event of only the ended ones arms it
    /// again ([`OneShots::decode`]).
    pub(super) fn disarm(&mut self, selector: &Selector, fd: RawFd, events: u32) {
        let Some(waiting) = self.0.get_mut(&fd) else {
            return;
        };
        waiting[direction(events)] = None;
        if *waiting == [None; 2] {
            selector.delete(fd);
            self.0.remove(&fd);
        }
    }

    /// The waits that `event` ends: the data and the events of each entry that it makes ready. An
    /// event of another registration is its own data and events. The entries of the descriptor
    /// that the event does not make ready wait again. When that registration fails, they end
    /// too, and each one runs its call again: it ends, or its next wait gives the error.
    pub(super) fn decode(&mut self, selector: &Selector, event: Event) -> [Option<(u64, u32)>; 2] {
        let (data, events) = (event.data, event.events);
        if data == WAKE || data == DEADLINE || data & ONE_SHOT == 0 {
            return [Some((data, events)), None];
        }
        let fd = u32::try_from(data & u64::from(u32::MAX))
            .unwrap_or(u32::MAX)
            .cast_signed();
        let Some(waiting) = self.0.get_mut(&fd) else {
            return [None, None];
        };
        let mut ended = [None, None];
        for (end, entry) in ended.iter_mut().zip(waiting.iter_mut()) {
            if let Some((own, interest)) = *entry
                && events & (interest | POLLHUP | POLLERR) != 0
            {
                *end = Some((own, events));
                *entry = None;
            }
        }
        let rest = interest(waiting);
        if rest != 0 && selector.arm(EPOLL_CTL_MOD, fd, rest, data).is_err() {
            for (end, entry) in ended.iter_mut().zip(waiting.iter_mut()) {
                *end = entry.take().or(*end);
            }
        }
        if *waiting == [None; 2] {
            self.0.remove(&fd);
        }
        ended
    }
}

#[expect(unsafe_code, reason = "the C library of each Linux target gives these functions")]
unsafe extern "C" {
    /// `int epoll_create1(int flags)`.
    fn epoll_create1(flags: c_int) -> c_int;
    /// `int epoll_ctl(int epfd, int op, int fd, struct epoll_event *event)`.
    fn epoll_ctl(epfd: c_int, op: c_int, fd: c_int, event: *mut Event) -> c_int;
    /// `int epoll_wait(int epfd, struct epoll_event *events, int maxevents, int timeout)`.
    fn epoll_wait(epfd: c_int, events: *mut Event, maxevents: c_int, timeout: c_int) -> c_int;
}

/// `struct epoll_event`: the events of a descriptor, and the data of its registration.
#[cfg_attr(target_arch = "x86_64", repr(C, packed))]
#[cfg_attr(not(target_arch = "x86_64"), repr(C))]
#[derive(Debug, Clone, Copy, Default)]
pub(in crate::driver) struct Event {
    events: u32,
    data: u64,
}

#[cfg(movable_io)]
impl Event {
    /// The data of its registration, and its `poll` bits.
    pub(in crate::driver) const fn parts(self) -> (u64, u32) {
        (self.data, self.events)
    }
}

const _: () = {
    const PACKED: bool = cfg!(target_arch = "x86_64");
    assert!(size_of::<Event>() == if PACKED { 12 } else { 16 });
    assert!(offset_of!(Event, data) == if PACKED { 4 } else { 8 });
};

/// `EPOLL_CLOEXEC` is `O_CLOEXEC`.
const EPOLL_CLOEXEC: c_int = 0o2_000_000;
const EPOLL_CTL_ADD: c_int = 1;
const EPOLL_CTL_DEL: c_int = 2;
const EPOLL_CTL_MOD: c_int = 3;
const EPOLLONESHOT: u32 = 1 << 30;
const EPOLLET: u32 = 1 << 31;
