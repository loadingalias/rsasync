//! The selector of the poller on Linux: one epoll descriptor. Each resource has one
//! edge-triggered registration for reads and writes, a descriptor that is no resource has a
//! one-shot registration for the entries that wait on it ([`OneShots`]), and the wake descriptor
//! has a level-triggered one. The readiness queue of a movable pool (`driver::ready`) is an epoll
//! descriptor too, and it uses the calls of this module.
//!
//! The declarations agree with `sys/epoll.h` of glibc and musl and with
//! `include/uapi/linux/eventpoll.h` of Linux 6.1 and 7.0. The structure `epoll_event` is packed on
//! x86_64 (`EPOLL_PACKED`) and has its natural layout on aarch64. The event bits of epoll are the
//! `poll` bits that the poller reads.

use alloc::boxed::Box;
use alloc::rc::Rc;
use core::ffi::c_int;
use core::mem::{offset_of, size_of};
use core::time::Duration;
use std::io;
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, FromRawFd as _, OwnedFd, RawFd};

use super::{DEADLINE, ONE_SHOT, POLLERR, POLLHUP, POLLIN, POLLOUT, POLLRDHUP, WAKE};
use crate::blocking::alarm::Alarm;
use crate::driver::{filled, out_of_memory};
use crate::time::Suspend;
use crate::uring::{Sqe, sys::IORING_OP_POLL_ADD};

/// `EBUSY` and `ENOSPC` (`include/uapi/asm-generic/errno-base.h`).
const EBUSY: i32 = 16;
const ENOSPC: i32 = 28;

/// The events of a resource: each edge of its reads and its writes, and the end of the read side
/// of its peer.
const RESOURCE_EVENTS: u32 = POLLIN | POLLOUT | POLLRDHUP | EPOLLET;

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
pub(in crate::driver) fn create() -> io::Result<OwnedFd> {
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
pub(in crate::driver) fn control(
    epoll: BorrowedFd<'_>,
    op: c_int,
    fd: RawFd,
    events: u32,
    data: u64,
) -> io::Result<()> {
    let mut event = Event { events, data };
    // SAFETY: `event` is valid for reads during the call.
    if unsafe { epoll_ctl(epoll.as_raw_fd(), op, fd, &raw mut event) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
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
#[derive(Debug)]
pub(super) struct OneShots {
    /// The entries that wait on each descriptor, at the place of its number, with linear probing.
    /// It has room for twice the entries in flight, so a probe always ends at an empty place.
    places: Box<[Option<Waiting>]>,
}

/// The entries that wait on one descriptor: the data and the events of the entry of each
/// direction, read and write.
#[derive(Debug, Clone, Copy)]
struct Waiting {
    fd: RawFd,
    entries: [Option<(u64, u32)>; 2],
}

impl Waiting {
    /// The events that the registration of the descriptor waits for.
    fn events(&self) -> u32 {
        self.entries
            .iter()
            .flatten()
            .fold(0, |events, &(_, entry)| events | entry)
    }
}

/// The direction of a wait for `events`: the read direction for `POLLIN`, else the write
/// direction.
const fn direction(events: u32) -> usize {
    if events & POLLIN != 0 { 0 } else { 1 }
}

impl OneShots {
    /// Room for the one-shot waits of `entries` entries in flight.
    ///
    /// # Errors
    ///
    /// `OutOfMemory` when the allocator does not give the memory.
    pub(super) fn new(entries: u32) -> io::Result<Self> {
        let places = (entries as usize).saturating_mul(2).next_power_of_two();
        Ok(Self {
            places: filled(places, || None).map_err(out_of_memory)?.into_boxed_slice(),
        })
    }

    /// The place of `fd`, or the empty place where it goes. `None` only when each place holds
    /// another descriptor.
    fn place(&self, fd: RawFd) -> Option<usize> {
        let mask = self.places.len() - 1;
        let mut place = fd.cast_unsigned() as usize & mask;
        for _ in 0..self.places.len() {
            match &self.places[place] {
                Some(waiting) if waiting.fd != fd => place = (place + 1) & mask,
                _ => return Some(place),
            }
        }
        None
    }

    /// Empties `place`, and moves back each later entry of its probe, so that each probe still
    /// finds its descriptor.
    fn remove(&mut self, mut place: usize) {
        let mask = self.places.len() - 1;
        self.places[place] = None;
        let mut next = (place + 1) & mask;
        while let Some(waiting) = self.places[next] {
            let home = waiting.fd.cast_unsigned() as usize & mask;
            if next.wrapping_sub(home) & mask >= next.wrapping_sub(place) & mask {
                self.places[place] = self.places[next].take();
                place = next;
            }
            next = (next + 1) & mask;
        }
    }

    /// Waits once for `events` on the descriptor of `sqe`. The other direction can wait with it.
    ///
    /// # Errors
    ///
    /// `EBUSY` when another entry of the same direction waits on `fd`, else the error of
    /// `epoll_ctl`. Nothing changes then.
    pub(super) fn arm(&mut self, selector: &Selector, sqe: &Sqe, events: u32, data: u64) -> io::Result<()> {
        let fd = sqe.fd;
        let place = self.place(fd).ok_or_else(|| io::Error::from_raw_os_error(ENOSPC))?;
        let mut waiting = self.places[place].unwrap_or(Waiting {
            fd,
            entries: [None, None],
        });
        let entry = &mut waiting.entries[direction(events)];
        if entry.is_some_and(|(other, _)| other != data) {
            return Err(io::Error::from_raw_os_error(EBUSY));
        }
        *entry = Some((data, events));
        // A child poll brings a new process descriptor. A stream usually waits again on the same descriptor.
        let first = if sqe.opcode == IORING_OP_POLL_ADD && self.places[place].is_none() {
            EPOLL_CTL_ADD
        } else {
            EPOLL_CTL_MOD
        };
        selector.arm(first, fd, waiting.events(), ONE_SHOT | u64::from(fd.cast_unsigned()))?;
        self.places[place] = Some(waiting);
        Ok(())
    }

    /// Ends the wait of the entry of `events` on `fd`. The entry of the other direction waits on:
    /// the registration keeps the events of both, and an event of only the ended ones arms it
    /// again ([`OneShots::decode`]).
    pub(super) fn disarm(&mut self, selector: &Selector, fd: RawFd, events: u32) {
        let Some(place) = self.place(fd) else {
            return;
        };
        let Some(waiting) = &mut self.places[place] else {
            return;
        };
        waiting.entries[direction(events)] = None;
        if waiting.entries.iter().all(Option::is_none) {
            selector.delete(fd);
            self.remove(place);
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
        let Some(place) = self.place(fd) else {
            return [None, None];
        };
        let Some(waiting) = &mut self.places[place] else {
            return [None, None];
        };
        let mut ended = [None, None];
        for (end, entry) in ended.iter_mut().zip(&mut waiting.entries) {
            if let Some((own, interest)) = *entry
                && events & (interest | POLLHUP | POLLERR) != 0
            {
                *end = Some((own, events));
                *entry = None;
            }
        }
        let rest = waiting.events();
        if rest != 0 && selector.arm(EPOLL_CTL_MOD, fd, rest, data).is_err() {
            for (end, entry) in ended.iter_mut().zip(&mut waiting.entries) {
                *end = entry.take().or(*end);
            }
        }
        if waiting.entries.iter().all(Option::is_none) {
            self.remove(place);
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
    pub(in crate::driver) events: u32,
    pub(in crate::driver) data: u64,
}

#[cfg(target_arch = "x86_64")]
const _: () = {
    assert!(size_of::<Event>() == 12);
    assert!(offset_of!(Event, data) == 4);
};
#[cfg(target_arch = "aarch64")]
const _: () = {
    assert!(size_of::<Event>() == 16);
    assert!(offset_of!(Event, data) == 8);
};

/// `EPOLL_CLOEXEC` is `O_CLOEXEC`.
const EPOLL_CLOEXEC: c_int = 0o2_000_000;
pub(in crate::driver) const EPOLL_CTL_ADD: c_int = 1;
pub(in crate::driver) const EPOLL_CTL_DEL: c_int = 2;
pub(in crate::driver) const EPOLL_CTL_MOD: c_int = 3;
pub(in crate::driver) const EPOLLONESHOT: u32 = 1 << 30;
pub(in crate::driver) const EPOLLET: u32 = 1 << 31;
