//! The readiness backends, epoll on Linux and kqueue on macOS: a poller that takes the submission
//! entries of the driver, as a ring does, and runs each one as one nonblocking call when its
//! descriptor is ready. It posts the completion that a ring posts for the same entry, so the
//! operation table, the stream rules, close, and teardown run in the same way on each backend.
//! Only the selector, the kernel interface that reports the ready descriptors, is different for
//! each system: the `epoll` module on Linux and the `kqueue` module on macOS.
//!
//! The driver registers each socket and pipe end at adoption. Edge-triggered events carry
//! the index and generation of the slot ([`Registrar`]). An entry
//! runs at once when its direction is ready. When its call gives `EAGAIN`, the direction is not
//! ready, and the entry waits in the list of that direction until the next edge. An entry of a
//! descriptor that is not a resource, such as a process descriptor or the socket of a movable
//! resource, waits in a one-shot registration. A receive and a send of one such socket can wait
//! at one time, each in its own wait ([`OneShots`]). A poll of the exit of a process and a poll of
//! a time on macOS have one-shot registrations too ([`EXITED`] and [`ELAPSED`]).
//! A linked chain of datagram sends or receives, the batch of the driver, is one `sendmmsg` or
//! `recvmmsg` on Linux, and one `sendmsg` or `recvmsg` for each datagram on macOS, through
//! `rssocket`.
//!
//! A nonblocking call releases its buffer on return, except for a positive Linux zero-copy send.
//! Its notice on the socket error queue releases the buffer. Files have no readiness, so their
//! entries run as jobs of the blocking service ([`run_file`]), and each job posts its completion
//! here when it returns.

#[cfg(linux_kernel)]
mod epoll;
#[cfg(target_vendor = "apple")]
mod kqueue;
#[cfg(linux_kernel)]
mod notices;
#[cfg(target_vendor = "apple")]
mod pieces;
pub(crate) mod sys;

use alloc::vec::Vec;
use core::ffi::{c_int, c_short};
use core::num::NonZeroU64;
use std::io;
use std::os::fd::{AsRawFd as _, BorrowedFd, RawFd};
#[cfg(replay_io)]
use std::os::fd::{FromRawFd as _, OwnedFd};

#[cfg(linux_kernel)]
use epoll::{Event, OneShots, Selector, Timer};
#[cfg(all(movable_io, linux_kernel))]
pub(super) use epoll::{Event as SharedEvent, Shared};
#[cfg(target_vendor = "apple")]
use kqueue::{Event, OneShots, Selector, Timer};
#[cfg(all(movable_io, target_vendor = "apple"))]
pub(super) use kqueue::{Event as SharedEvent, Shared};
#[cfg(target_vendor = "apple")]
pub(super) use pieces::{Mark, send_file};

use rssocket::option;
#[cfg(linux_kernel)]
use rssocket::sys::{IoVec, MmsgHdr};
use rssocket::sys::{MSG_DONTWAIT, MsgHdr, SOL_SOCKET};
#[cfg(target_vendor = "apple")]
use sys::{PollFd, poll};

use super::queue::Queues;
#[cfg(linux_kernel)]
use super::sys::{PollFd, poll};
use crate::driver::{Config, filled, out_of_memory};
use crate::memory::{reach, room};
use crate::uring::sys as ring;
use crate::uring::{Cqe, Sqe};

/// The data of the registration of the wake descriptor.
const WAKE: u64 = u64::MAX;

/// A wake that kqueue clears on delivery.
#[cfg(target_vendor = "apple")]
const NOTIFY: u64 = u64::MAX - 3;

/// The bit of the data of a one-shot wait, with the index of its slot in the low bits. On Linux,
/// the registration has the number of its descriptor in the low bits, and [`OneShots`] gives
/// each event to the waits of that descriptor.
const ONE_SHOT: u64 = 1 << 63;

/// The data of the timer of a timed wait. It has the bit of a one-shot registration, so the poller
/// reads it first.
const DEADLINE: u64 = u64::MAX - 2;

/// The data of the timer of the retry of the stream sends that macOS refused for its memory. It
/// has the bit of a one-shot registration, so the poller reads it first.
#[cfg(target_vendor = "apple")]
const RETRY: u64 = u64::MAX - 1;

/// The identifier of that timer: no process ID of macOS (at most 99999), so no timer of the exit
/// of a process has it.
#[cfg(target_vendor = "apple")]
const RETRY_TIMER: RawFd = RawFd::MAX;

/// The first and the longest wait before a refused stream send runs again, in microseconds. The
/// wait doubles at each refusal while no stream send makes progress. No event of the socket tells
/// when the kernel has memory again.
#[cfg(target_vendor = "apple")]
const RETRY_US_FIRST: u64 = 1_000;
#[cfg(target_vendor = "apple")]
const RETRY_US_MAX: u64 = 10_000;

/// The `poll` bits of the events that a selector reports (`include/uapi/asm-generic/poll.h` of
/// Linux, and `sys/poll.h` of the macOS SDK, which has no `POLLRDHUP`). They are the event bits of
/// epoll, and the kqueue selector reports its filters with them.
pub(crate) const POLLIN: u32 = 0x1;
pub(crate) const POLLPRI: u32 = 0x2;
pub(crate) const POLLOUT: u32 = 0x4;
pub(crate) const POLLERR: u32 = 0x8;
pub(crate) const POLLHUP: u32 = 0x10;
/// The descriptor is not open, which only a `poll` reports.
#[cfg(replay_io)]
pub(crate) const POLLNVAL: u32 = 0x20;
pub(crate) const POLLRDHUP: u32 = 0x2000;

/// The bit of a poll of the exit of the process whose ID is the descriptor of the entry, which is
/// no `poll` bit of either system. The kqueue selector waits for the exit event of the process
/// (`EVFILT_PROC` with `NOTE_EXIT`), and reports it with this bit.
#[cfg(target_vendor = "apple")]
pub(crate) const EXITED: u32 = 1 << 16;

/// The bit of a poll that waits for the time in microseconds in the offset of its entry, which is
/// no `poll` bit of either system. The kqueue selector arms a one-shot timer (`EVFILT_TIMER`) whose
/// identifier is the descriptor of the entry, and reports its end with this bit.
#[cfg(target_vendor = "apple")]
pub(crate) const ELAPSED: u32 = 1 << 17;

/// The events that make the read direction ready.
const READABLE: u32 = POLLIN | POLLPRI | POLLRDHUP | POLLHUP | POLLERR;

/// The events after which a receive can leave data or an end in a TCP socket with no later event: a receive stops at
/// urgent data, and it gives the end of the peer or an error only after the data.
pub(crate) const LEAVES: u32 = POLLPRI | POLLRDHUP | POLLHUP | POLLERR;

/// The events that make the write direction ready.
const WRITABLE: u32 = POLLOUT | POLLHUP | POLLERR;

/// The events that one wait takes at most.
const EVENTS: usize = 128;

/// The read direction and the write direction of a resource.
const READ: usize = 0;
const WRITE: usize = 1;

/// The bit of a TCP stream in the data of a registration, above each index of a slot.
const TCP: u64 = 1 << 31;

/// The identity of a resource slot of the driver: its index and its generation, which is the data
/// of its registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Token {
    pub(crate) index: u32,
    pub(crate) generation: u32,
}

impl Token {
    /// The data of the registration. The high bit is clear, so it never is a one-shot or the wake.
    const fn data(self) -> u64 {
        (((self.generation & 0x7FFF_FFFF) as u64) << 32) | self.index as u64
    }

    fn of(data: u64) -> Self {
        Self {
            index: u32::try_from(data & (TCP - 1)).unwrap_or(u32::MAX),
            generation: u32::try_from(data >> 32).unwrap_or(u32::MAX),
        }
    }
}

/// The registrations of the resources of a driver in its poller.
#[derive(Debug)]
pub(crate) struct Registrar {
    selector: Selector,
}

impl Registrar {
    /// Wake the driver when a job ends or a buffer returns.
    #[cfg(target_vendor = "apple")]
    pub(super) fn notify(&self) -> io::Result<()> {
        self.selector.notify()
    }

    /// Register a socket or one end of a pipe for edge-triggered events.
    ///
    /// # Errors
    ///
    /// The error of the registration. Nothing changed then.
    pub(super) fn add(
        &self,
        fd: BorrowedFd<'_>,
        token: Token,
        medium: super::Medium,
        _pipe: Option<super::Half>,
    ) -> io::Result<()> {
        let tcp = if medium == super::Medium::Stream { TCP } else { 0 };
        let data = token.data() | tcp;
        #[cfg(replay_io)]
        if crate::replay::watch(self.selector.fd(), fd.as_raw_fd(), data, READABLE | WRITABLE, false) {
            return Ok(());
        }
        self.selector.add(
            fd.as_raw_fd(),
            data,
            #[cfg(target_vendor = "apple")]
            _pipe,
        )
    }

    /// Ends the registration of `fd`, before its close. The poller then reports no event of it,
    /// also when another descriptor still refers to its file.
    pub(crate) fn delete(&self, fd: BorrowedFd<'_>) {
        #[cfg(replay_io)]
        crate::replay::unwatch(self.selector.fd(), fd.as_raw_fd(), None);
        self.selector.delete(fd.as_raw_fd());
    }
}

/// An entry that the poller took and that has not completed.
#[derive(Debug, Clone, Copy)]
struct Slot {
    sqe: Sqe,
    /// The resource of the entry.
    token: Option<Token>,
    /// The next entry of its linked chain.
    link: Option<u32>,
    /// The next entry that waits in the same direction.
    next: Option<u32>,
    /// The socket's send ID while the slot waits for a zero-copy notice.
    #[cfg(linux_kernel)]
    counter: u32,
    /// The kernel took the connect of the entry, and its result comes with the next write edge.
    connecting: bool,
    /// The stream send waits for the retry after macOS refused its memory.
    #[cfg(target_vendor = "apple")]
    refused: bool,
}

/// The readiness of the directions of one resource slot.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct Readiness {
    generation: u32,
    /// The direction gave no `EAGAIN` since its last edge, and no receive emptied it.
    ready: [bool; 2],
    /// A receive that does not fill its buffer empties the socket: the last event was of a TCP stream, with no
    /// [`LEAVES`].
    empties: bool,
    /// The user data of the completion that the next event of the read direction posts for a direct receive that waits.
    record: Option<NonZeroU64>,
    /// The first and the last entry that wait in each direction.
    head: [Option<u32>; 2],
    tail: [Option<u32>; 2],
    #[cfg(linux_kernel)]
    notices: notices::Notices,
}

/// What a receive took.
#[derive(Debug, Clone, Copy)]
pub(super) struct Took {
    #[cfg(all(local_io, linux_kernel))]
    pub(super) len: usize,
    /// It took bytes, and it did not fill its buffer. An end and an error leave the descriptor readable.
    pub(super) short: bool,
}

impl Took {
    /// `len` bytes of a receive into `capacity` bytes, or 0 for an end or an error.
    pub(super) const fn of(len: usize, capacity: usize) -> Self {
        Self {
            #[cfg(all(local_io, linux_kernel))]
            len,
            short: 0 < len && len < capacity,
        }
    }
}

impl Readiness {
    /// Whether a direct receive can have data: it then calls the descriptor.
    #[cfg(local_io)]
    pub(super) const fn readable(&self) -> bool {
        self.ready[READ] && self.head[READ].is_none()
    }

    /// A direct receive waits for the next event, which posts a completion with the user data `record`.
    #[cfg(local_io)]
    pub(super) const fn wait(&mut self, record: u64) {
        self.record = NonZeroU64::new(record);
    }

    /// A receive called the socket and gave `took`, or it found no data. After a receive that emptied the socket, the
    /// next one waits for an edge, and makes no call that fails. The packets of a replay stay apart.
    pub(super) fn called(&mut self, took: Option<Took>) {
        self.ready[READ] &= took.is_some_and(|took| !took.short || !self.empties || crate::sync::replaying());
    }
}

/// The retry of the stream sends that macOS refused for its memory.
#[cfg(target_vendor = "apple")]
#[derive(Debug)]
struct Retry {
    /// The timer of the retry runs.
    armed: bool,
    /// The wait of the next retry, in microseconds.
    delay_us: u64,
}

/// What one call of an entry did.
enum Step {
    /// The entry ended with this result and these completion flags.
    Done(i32, u32),
    /// The direction is not ready. The entry of the index waits for the next edge: the same
    /// entry, or the rest of its chain.
    Wait(u32),
    /// Each entry of the chain posted its completion.
    Posted,
}

/// A poller of one driver.
pub(crate) struct Poller {
    selector: Selector,
    /// The one-shot registrations of the entries of descriptors that are no resource.
    one_shots: OneShots,
    /// The timer of a timed wait, on the clock of its deadline.
    timer: Timer,
    pub(super) queues: Queues,
    slots: Vec<Option<Slot>>,
    readiness: Vec<Readiness>,
    /// The headers of one batch, for `sendmmsg` and `recvmmsg`.
    batch: Vec<MmsgHdr>,
    /// The entries of that batch.
    chain: Vec<u32>,
    events: Vec<Event>,
    /// A wait saw the wake since the last [`Poller::take_woken`].
    woken: bool,
    /// The retry of the stream sends that macOS refused for its memory.
    #[cfg(target_vendor = "apple")]
    retry: Retry,
}

impl Poller {
    /// A poller with the limits of `config`, and room for `completions` entries in flight. It rounds
    /// the submission entries up to a power of two, as a ring does. The wake descriptor `wake` stays
    /// registered, level-triggered, so a wake from another thread ends a wait: on Linux the
    /// `eventfd` of the driver, and on macOS the read end of its wake pipe. The driver clears it at
    /// each turn.
    ///
    /// # Errors
    ///
    /// The error of the creation of the selector or of the registration of the wake, or the error of
    /// [`Queues::new`].
    pub(crate) fn new(config: &Config, completions: u32, wake: BorrowedFd<'_>) -> io::Result<Self> {
        let queues = Queues::new(config.submissions, completions, config.operation_slots(), 2 * EVENTS)?;
        let (entries, slots) = (queues.entries as usize, queues.free.len());
        Ok(Self {
            selector: Selector::new(wake)?,
            one_shots: Default::default(),
            timer: Timer::new(),
            queues,
            slots: room(slots).map_err(out_of_memory)?,
            readiness: room(config.resources as usize).map_err(out_of_memory)?,
            batch: room(entries).map_err(out_of_memory)?,
            chain: room(entries).map_err(out_of_memory)?,
            events: filled(EVENTS, Event::default).map_err(out_of_memory)?,
            woken: false,
            #[cfg(target_vendor = "apple")]
            retry: Retry {
                armed: false,
                delay_us: RETRY_US_FIRST,
            },
        })
    }

    /// The registrations of the resources in this poller.
    pub(crate) fn registrar(&self) -> Registrar {
        Registrar {
            selector: self.selector.clone(),
        }
    }

    /// The descriptor of the selector, epoll or kqueue: it is readable when an event waits.
    pub(crate) fn fd(&self) -> BorrowedFd<'_> {
        self.selector.fd()
    }

    /// Takes the entries of the submission queue and runs each one that is ready, takes the
    /// events, and posts the completions. With `wait` above 0, it waits until a completion is
    /// ready or a wake came. Gives the number of entries that it took.
    ///
    /// # Errors
    ///
    /// An error of the wait of the selector, such as `Interrupted`.
    pub(crate) fn submit(&mut self, wait: u32) -> io::Result<u32> {
        self.enter(wait, None)
    }

    /// Submits for an owner with ready work: it takes the events only when a look is due.
    #[cfg(local_io)]
    pub(crate) fn submit_busy(&mut self) -> io::Result<u32> {
        if self.queues.due() {
            return self.submit(0);
        }
        let taken = self.take();
        self.queues.poll_jobs();
        Ok(taken)
    }

    /// Submits as [`submit`](Self::submit) does, and waits at most until `until`, on a kernel
    /// timer at that instant of the clock of the deadline. The end of the time is no error.
    pub(crate) fn submit_until(&mut self, wait: u32, until: crate::clock::Until) -> io::Result<u32> {
        self.enter(wait, Some(until))
    }

    /// The submit of [`submit`](Self::submit), with no limit or until `until`. A deadline that
    /// passed ends the submit.
    fn enter(&mut self, wait: u32, until: Option<crate::clock::Until>) -> io::Result<u32> {
        let taken = self.take();
        self.queues.poll_jobs();
        // A submit that waits polls once with the time of its wait, which ends at once on an event
        // that is ready, and needs no poll before it.
        let mut woke = (wait == 0 || self.queues.ready_len() >= wait && self.queues.due())
            && self.poll(Some(core::time::Duration::ZERO), None)?;
        while !woke && self.queues.ready_len() < wait {
            if until.is_some_and(|until| until.remaining().is_zero()) {
                break;
            }
            woke = self.poll(None, until)?;
            self.queues.poll_jobs();
        }
        Ok(taken)
    }

    /// Whether a wait saw the wake since the last call. Only then does the wake descriptor need
    /// its clear: a wake after the wait keeps the descriptor readable, so the next wait sees it.
    pub(crate) fn take_woken(&mut self) -> bool {
        core::mem::take(&mut self.woken)
    }

    /// Takes each chain of the submission queue that has room in flight, and starts it.
    fn take(&mut self) -> u32 {
        let pushed = self.queues.unsubmitted();
        while let Some(head) = self.queues.take(|index, sqe, token, link| {
            *reach(&mut self.slots, index, || None).expect("each entry in flight has a slot") = Some(Slot {
                sqe,
                token,
                link,
                next: None,
                #[cfg(linux_kernel)]
                counter: 0,
                connecting: false,
                #[cfg(target_vendor = "apple")]
                refused: false,
            });
        }) {
            self.start(head);
        }
        pushed - self.queues.unsubmitted()
    }

    /// Starts the entry of `index`: it runs now, or it waits for its direction.
    fn start(&mut self, index: u32) {
        let Some(slot) = self.slots[index as usize] else {
            return;
        };
        match slot.sqe.opcode {
            ring::IORING_OP_ASYNC_CANCEL => {
                let result = self.cancel(slot.sqe.addr);
                self.post(index, result, 0);
            }
            // A poll of a resource waits in its direction, as each other entry does: a one-shot
            // registration of the descriptor would replace the registration of the resource.
            ring::IORING_OP_POLL_ADD if slot.token.is_none() => self.arm(index, slot.sqe.rw_flags),
            _ => match (direction(&slot.sqe), slot.token) {
                (Some(direction), Some(token)) => {
                    let readiness = self.readiness_of(token);
                    let Some(readiness) = readiness else {
                        self.post(index, -sys::EINVAL, 0);
                        return;
                    };
                    let (ready, head) = {
                        let readiness = &self.readiness[readiness];
                        (readiness.ready[direction], readiness.head[direction])
                    };
                    if ready && head.is_none() {
                        match self.step(index) {
                            Step::Done(result, flags) => self.post(index, result, flags),
                            Step::Posted => {}
                            Step::Wait(waiting) => {
                                self.readiness[readiness].ready[direction] = false;
                                self.enqueue(readiness, direction, waiting);
                            }
                        }
                    } else {
                        self.enqueue(readiness, direction, index);
                    }
                }
                // A receive that waits for data first takes no failed call (`IORING_RECVSEND_POLL_FIRST`).
                (Some(READ), None)
                    if slot.sqe.opcode == ring::IORING_OP_RECV
                        && slot.sqe.ioprio & ring::IORING_RECVSEND_POLL_FIRST != 0 =>
                {
                    self.arm(index, POLLIN);
                }
                // An entry of a descriptor that is no resource waits in a one-shot registration.
                (Some(direction), None) => match self.step(index) {
                    Step::Done(result, flags) => self.post(index, result, flags),
                    Step::Posted => {}
                    Step::Wait(waiting) => {
                        let events = if direction == READ { POLLIN } else { POLLOUT };
                        self.arm(waiting, events);
                    }
                },
                (None, _) => match self.step(index) {
                    Step::Done(result, flags) => self.post(index, result, flags),
                    Step::Posted => {}
                    Step::Wait(waiting) => self.post(waiting, -sys::EINVAL, 0),
                },
            },
        }
    }

    /// The index of the readiness of `token`. A new generation of its slot starts with each
    /// direction ready.
    fn readiness_of(&mut self, token: Token) -> Option<usize> {
        // No generation of a slot is `u32::MAX`, so the first use of each slot starts it ready.
        let readiness = reach(&mut self.readiness, token.index, || Readiness {
            generation: u32::MAX,
            ..Readiness::default()
        })?;
        let generation = token.generation & 0x7FFF_FFFF;
        if readiness.generation != generation {
            *readiness = Readiness {
                generation,
                ready: [true, true],
                ..Readiness::default()
            };
        }
        Some(token.index as usize)
    }

    /// The readiness of the resource of `token`, for a direct receive.
    #[cfg(local_io)]
    pub(super) fn readiness(&mut self, token: Token) -> &mut Readiness {
        let index = self.readiness_of(token).expect("each resource has a readiness");
        &mut self.readiness[index]
    }

    /// Adds the entry of `index` after the others that wait in `direction` of the resource.
    fn enqueue(&mut self, readiness: usize, direction: usize, index: u32) {
        let state = &mut self.readiness[readiness];
        match state.tail[direction] {
            Some(tail) => {
                if let Some(slot) = self.slots[tail as usize].as_mut() {
                    slot.next = Some(index);
                }
            }
            None => state.head[direction] = Some(index),
        }
        state.tail[direction] = Some(index);
    }

    /// Waits for `events` of the descriptor of the entry of `index`, which is no resource, in a
    /// one-shot registration. A send that macOS refused waits only for the retry, because its socket
    /// has room.
    fn arm(&mut self, index: u32, events: u32) {
        let Some(slot) = self.slots[index as usize] else {
            return;
        };
        #[cfg(target_vendor = "apple")]
        if slot.refused {
            return;
        }
        let data = ONE_SHOT | u64::from(index);
        #[cfg(replay_io)]
        if crate::replay::watch(self.selector.fd(), slot.sqe.fd, data, events, true) {
            return;
        }
        #[cfg(target_vendor = "apple")]
        let armed = if events & ELAPSED != 0 {
            self.selector.delay(slot.sqe.fd, slot.sqe.off, data)
        } else {
            self.one_shots.arm(&self.selector, slot.sqe.fd, events, data)
        };
        #[cfg(linux_kernel)]
        let armed = self.one_shots.arm(&self.selector, &slot.sqe, events, data);
        match armed {
            Ok(()) => {}
            // A process that ended before the registration is no process for kqueue then, so its
            // exit came already: the poll ends as at the event, and the home takes the status.
            #[cfg(target_vendor = "apple")]
            Err(error) if events & EXITED != 0 && error.raw_os_error() == Some(sys::ESRCH) => {
                self.post(index, i32::try_from(EXITED).unwrap_or(i32::MAX), 0);
            }
            Err(error) => self.post(index, -error.raw_os_error().unwrap_or(sys::EINVAL), 0),
        }
    }

    /// Posts the completion of the entry of `index`, ends the entries of its chain after a failure,
    /// and frees their slots.
    fn post(&mut self, index: u32, result: i32, flags: u32) {
        let Some(slot) = self.slots.get_mut(index as usize).and_then(Option::take) else {
            return;
        };
        self.queues.free.push(index);
        if result < 0 || slot.sqe.flags & ring::IOSQE_CQE_SKIP_SUCCESS == 0 {
            self.queues.completions.push_back(Cqe {
                user_data: slot.sqe.user_data,
                res: result,
                flags,
            });
        }
        if let Some(link) = slot.link {
            if result < 0 {
                self.post(link, -ECANCELED, 0);
            } else {
                self.start(link);
            }
        }
    }

    /// Cancels the entry of `user_data` that waits, and each entry of its chain. Gives the result
    /// of the cancel: 0, or `-ENOENT` when no such entry waits. An entry that the poller runs
    /// ends at the return of its call, so no entry is ever running at a cancel.
    fn cancel(&mut self, user_data: u64) -> i32 {
        let Some(index) = (0..).zip(&self.slots).find_map(|(index, slot)| {
            slot.filter(|slot| slot.sqe.user_data == user_data && self.waits(index))
                .map(|_| index)
        }) else {
            return -sys::ENOENT;
        };
        self.unwait(index);
        self.post(index, -ECANCELED, 0);
        0
    }

    /// Whether the entry of `index` waits for an edge.
    fn waits(&self, index: u32) -> bool {
        let Some(slot) = self.slots[index as usize] else {
            return false;
        };
        match (slot.token, direction(&slot.sqe)) {
            (Some(token), Some(direction)) => {
                let mut next = self
                    .readiness
                    .get(token.index as usize)
                    .and_then(|readiness| readiness.head[direction]);
                while let Some(waiting) = next {
                    if waiting == index {
                        return true;
                    }
                    next = self.slots[waiting as usize].and_then(|slot| slot.next);
                }
                false
            }
            // An entry with a one-shot registration waits until its event.
            _ => true,
        }
    }

    /// Takes the waiting entry of `index` out of its list or its one-shot registration.
    fn unwait(&mut self, index: u32) {
        let Some(slot) = self.slots[index as usize] else {
            return;
        };
        match (slot.token, direction(&slot.sqe)) {
            (Some(token), Some(direction)) => {
                let Some(state) = self.readiness.get_mut(token.index as usize) else {
                    return;
                };
                let mut previous = None;
                let mut next = state.head[direction];
                while let Some(waiting) = next {
                    let after = self.slots[waiting as usize].and_then(|slot| slot.next);
                    if waiting == index {
                        match previous {
                            Some(previous) => {
                                if let Some(slot) = self.slots[previous as usize].as_mut() {
                                    slot.next = after;
                                }
                            }
                            None => state.head[direction] = after,
                        }
                        if state.tail[direction] == Some(index) {
                            state.tail[direction] = previous;
                        }
                        return;
                    }
                    previous = Some(waiting);
                    next = after;
                }
            }
            _ => {
                #[cfg(replay_io)]
                crate::replay::unwatch(self.selector.fd(), slot.sqe.fd, Some(ONE_SHOT | u64::from(index)));
                self.one_shots.disarm(&self.selector, slot.sqe.fd, interest(&slot));
            }
        }
    }

    /// Waits for events at most for `timeout`, or until `until` when it is given, or with no limit,
    /// and runs the entries that they make ready. Gives whether a wake came.
    fn poll(&mut self, timeout: Option<core::time::Duration>, until: Option<crate::clock::Until>) -> io::Result<bool> {
        // An event of a direct receive posts a completion with no entry in flight, so the events wait for its room.
        if self.queues.completions.len() >= EVENTS {
            self.queues.full = true;
            return Ok(false);
        }
        let mut woke = false;
        self.queues.ran = None;
        // A replay waits here. The selector then has only the events of the system.
        #[cfg(replay_io)]
        let (timeout, until) = match crate::replay::poll(
            self.selector.fd(),
            until.map_or(timeout, |until| Some(until.remaining())),
        ) {
            Some(events) => {
                for (data, events) in events {
                    woke |= self.happened(data, events);
                }
                (Some(core::time::Duration::ZERO), None)
            }
            None => (timeout, until),
        };
        let count = match until {
            Some(until) => self.timer.wait(&self.selector, &mut self.events, until)?,
            None => self.selector.wait(&mut self.events, timeout)?,
        };
        self.queues.full = count == self.events.len();
        for event in 0..count {
            for (data, events) in self
                .one_shots
                .decode(&self.selector, self.events[event])
                .into_iter()
                .flatten()
            {
                #[cfg(linux_kernel)]
                if events & POLLERR != 0 && data & ONE_SHOT == 0 {
                    self.receive_notices(Token::of(data))?;
                }
                woke |= self.happened(data, events);
            }
        }
        Ok(woke)
    }

    /// Runs the entries that `events` of the registration of `data` make ready. Gives whether it
    /// is the wake.
    fn happened(&mut self, data: u64, events: u32) -> bool {
        #[cfg(target_vendor = "apple")]
        if data == RETRY {
            self.retried();
            return false;
        }
        #[cfg(target_vendor = "apple")]
        if data == NOTIFY {
            return true;
        }
        if data == WAKE {
            self.woken = true;
            return true;
        }
        if data == DEADLINE {
            #[cfg(target_vendor = "apple")]
            {
                self.timer = Timer::new();
            }
            return false;
        }
        if data & ONE_SHOT != 0 {
            self.fired(u32::try_from(data & !ONE_SHOT).unwrap_or(u32::MAX), events);
            return false;
        }
        // Only submission starts a new generation. An old edge cannot erase its pending notices.
        let token = Token::of(data);
        let readiness = token.index as usize;
        if self
            .readiness
            .get(readiness)
            .is_some_and(|state| state.generation == token.generation)
        {
            if events & READABLE != 0 {
                self.readiness[readiness].empties = data & TCP != 0 && events & LEAVES == 0;
            }
            for (direction, mask) in [(READ, READABLE), (WRITE, WRITABLE)] {
                if events & mask != 0 {
                    self.readiness[readiness].ready[direction] = true;
                    self.run(readiness, direction);
                }
            }
            if events & READABLE != 0
                && let Some(record) = self.readiness[readiness].record.take()
            {
                self.queues.completions.push_back(Cqe {
                    user_data: record.get(),
                    res: 0,
                    flags: ring::IORING_CQE_F_MORE,
                });
            }
        }
        false
    }

    /// The one-shot registration of the entry of `index` gave `events`.
    fn fired(&mut self, index: u32, events: u32) {
        let Some(slot) = self.slots.get(index as usize).copied().flatten() else {
            return;
        };
        if slot.sqe.opcode == ring::IORING_OP_POLL_ADD {
            self.post(index, i32::try_from(events & slot.sqe.rw_flags).unwrap_or(0), 0);
            return;
        }
        match self.step(index) {
            Step::Done(result, flags) => self.post(index, result, flags),
            Step::Posted => {}
            Step::Wait(waiting) => self.arm(waiting, interest(&slot)),
        }
    }

    /// Runs the entries that wait in `direction` of the resource, in order, while it stays ready.
    fn run(&mut self, readiness: usize, direction: usize) {
        while self.readiness[readiness].ready[direction] {
            let Some(index) = self.readiness[readiness].head[direction] else {
                return;
            };
            let next = self.slots[index as usize].and_then(|slot| slot.next);
            match self.step(index) {
                step @ (Step::Done(..) | Step::Posted) => {
                    let state = &mut self.readiness[readiness];
                    state.head[direction] = next;
                    if next.is_none() {
                        state.tail[direction] = None;
                    }
                    if let Step::Done(result, flags) = step {
                        self.post(index, result, flags);
                    }
                }
                Step::Wait(waiting) => {
                    // The rest of a chain takes the place of its first entry.
                    if waiting != index {
                        let state = &mut self.readiness[readiness];
                        state.head[direction] = Some(waiting);
                        if state.tail[direction] == Some(index) {
                            state.tail[direction] = Some(waiting);
                        }
                        if let Some(slot) = self.slots[waiting as usize].as_mut() {
                            slot.next = next;
                        }
                    }
                    self.readiness[readiness].ready[direction] = false;
                }
            }
        }
    }

    /// Runs the call of the entry of `index`, or of its chain, one time.
    fn step(&mut self, index: u32) -> Step {
        let Some(slot) = self.slots[index as usize] else {
            return Step::Done(-sys::EINVAL, 0);
        };
        if slot.link.is_some() {
            return match slot.sqe.opcode {
                ring::IORING_OP_SENDMSG => self.send_batch(index),
                ring::IORING_OP_RECVMSG => self.recv_batch(index),
                // The driver links no other entries on this backend.
                _ => Step::Done(-sys::EINVAL, 0),
            };
        }
        if slot.sqe.opcode == ring::IORING_OP_CONNECT {
            return self.connect(index, slot);
        }
        #[cfg(linux_kernel)]
        if matches!(slot.sqe.opcode, ring::IORING_OP_SEND_ZC | ring::IORING_OP_SENDMSG_ZC) {
            return self.send_zero_copy(index, slot);
        }
        let selected = slot.sqe.flags & ring::IOSQE_BUFFER_SELECT != 0;
        let buffer = if selected {
            match self.queues.group.as_ref().and_then(|group| group.peek(0)) {
                Some(buffer) => Some(buffer),
                None => return Step::Done(-sys::ENOBUFS, 0),
            }
        } else {
            None
        };
        let result = call(&slot.sqe, buffer);
        // A stream send that macOS refused sent no byte, so it runs again later. Each other end of
        // one starts the retry from its first wait.
        #[cfg(target_vendor = "apple")]
        if slot.sqe.piece().is_some() {
            match result {
                Err(sys::ENOBUFS | sys::ENOMEM) => return self.refuse(index),
                Err(sys::EAGAIN) => {}
                _ => self.retry.delay_us = RETRY_US_FIRST,
            }
        }
        if let (ring::IORING_OP_RECV, Some(token), Ok(count)) = (slot.sqe.opcode, slot.token, result) {
            let took = Took::of(count.cast_unsigned() as usize, length(&slot.sqe, buffer));
            self.readiness[token.index as usize].called(Some(took));
        }
        match result {
            Err(sys::EAGAIN) => Step::Wait(index),
            Err(errno) => Step::Done(-errno, 0),
            Ok(result) => match buffer {
                Some((_, _, bid)) => {
                    if let Some(group) = self.queues.group.as_mut() {
                        group.advance();
                    }
                    Step::Done(
                        result,
                        ring::IORING_CQE_F_BUFFER | (u32::from(bid) << ring::IORING_CQE_BUFFER_SHIFT),
                    )
                }
                None => Step::Done(result, 0),
            },
        }
    }

    /// The stream send of `index` sent no byte, because macOS refused its memory: it waits for the
    /// retry, and a send of a resource also for its next edge. The send ends with an error, which
    /// sent no byte, when the timer of the retry does not start.
    #[cfg(target_vendor = "apple")]
    fn refuse(&mut self, index: u32) -> Step {
        if !self.retry.armed {
            if let Err(error) = self.selector.delay(RETRY_TIMER, self.retry.delay_us, RETRY) {
                return Step::Done(-error.raw_os_error().unwrap_or(sys::ENOBUFS), 0);
            }
            self.retry.armed = true;
            self.retry.delay_us = (self.retry.delay_us * 2).min(RETRY_US_MAX);
        }
        if let Some(slot) = self.slots[index as usize].as_mut() {
            slot.refused = true;
        }
        Step::Wait(index)
    }

    /// The timer of the retry ended: each refused stream send runs again, as at an edge.
    #[cfg(target_vendor = "apple")]
    fn retried(&mut self) {
        self.retry.armed = false;
        for index in 0..self.slots.len() {
            let Some(slot) = self.slots[index].as_mut().filter(|slot| slot.refused) else {
                continue;
            };
            slot.refused = false;
            let token = slot.token;
            if let Some(readiness) = token.and_then(|token| self.readiness_of(token)) {
                self.readiness[readiness].ready[WRITE] = true;
                self.run(readiness, WRITE);
            } else {
                self.fired(u32::try_from(index).unwrap_or(u32::MAX), POLLOUT);
            }
        }
    }

    /// A nonblocking connect: the first call starts it, and the write edge after `EINPROGRESS`
    /// gives its result in `SO_ERROR`.
    fn connect(&mut self, index: u32, slot: Slot) -> Step {
        // A socket in the memory of a replay gives the result to the second call.
        if slot.connecting && !crate::sync::replaying() {
            let error: io::Result<c_int> = option::get(socket(&slot.sqe), SOL_SOCKET, sys::SO_ERROR);
            return Step::Done(error.map_or_else(|error| super::tcp::errno(&error), |error| -error), 0);
        }
        match call(&slot.sqe, None) {
            Ok(result) => Step::Done(result, 0),
            Err(sys::EINPROGRESS) => {
                if let Some(slot) = self.slots[index as usize].as_mut() {
                    slot.connecting = true;
                }
                Step::Wait(index)
            }
            Err(errno) => Step::Done(-errno, 0),
        }
    }

    /// The datagrams of the chain from `index`, in `sendmmsg` calls. Each datagram that went posts
    /// its completion. After a part of the chain went, the next call sends the rest, because the
    /// call reports an error only for its first datagram. The rest waits for the next write edge,
    /// or the error ends it.
    #[expect(unsafe_code, reason = "the kernel reads the messages that the entries name")]
    fn send_batch(&mut self, mut index: u32) -> Step {
        loop {
            let (chain, fd, flags) = self.chain(index);
            // SAFETY: each entry names a message header of its batch, which the driver keeps until
            // its completion.
            let count = match unsafe { send_messages(fd, &mut self.batch, flags) } {
                Ok(count) => count,
                Err(errno) => {
                    self.chain = chain;
                    if errno == sys::EAGAIN {
                        return Step::Wait(index);
                    }
                    // The entry that failed is the first of the rest, and the rest ends with it.
                    self.post(index, -errno, 0);
                    return Step::Posted;
                }
            };
            let rest = self.post_batch(&chain, count, false);
            self.chain = chain;
            match rest {
                Some(rest) => index = rest,
                None => return Step::Posted,
            }
        }
    }

    /// The datagrams of the chain from `index`, in one receive into selected buffers. Each
    /// datagram that came posts its completion, with its buffer. The first entry waits for a
    /// datagram. The entry after the last datagram ends with `EAGAIN`, or with `ENOBUFS` when no
    /// buffer remains, and the rest of the chain ends with it.
    #[expect(unsafe_code, reason = "the kernel writes the messages that the entries name")]
    fn recv_batch(&mut self, index: u32) -> Step {
        let (chain, fd, flags) = self.chain(index);
        let mut buffers = 0;
        if let Some(group) = self.queues.group.as_ref() {
            for header in &mut self.batch {
                let Some((address, len, _)) = group.peek(buffers) else {
                    break;
                };
                // SAFETY: the header names the region of its message, which the driver keeps
                // until the completion. The poller writes it as the kernel writes the region of
                // a selected buffer.
                unsafe {
                    let region = &mut *header.msg_hdr.msg_iov;
                    region.iov_base = pointer(address);
                    region.iov_len = region.iov_len.min(len as usize);
                }
                buffers += 1;
            }
        }
        if buffers == 0 {
            self.chain = chain;
            return Step::Done(-sys::ENOBUFS, 0);
        }
        // SAFETY: as above, and the first `buffers` headers each name a free selected buffer.
        let received = unsafe { recv_messages(fd, &mut self.batch[..usize::from(buffers)], flags) };
        let count = match received {
            Ok(count) => count,
            Err(errno) => {
                self.chain = chain;
                return if errno == sys::EAGAIN {
                    Step::Wait(index)
                } else {
                    Step::Done(-errno, 0)
                };
            }
        };
        let rest = self.post_batch(&chain, count, true);
        self.chain = chain;
        match rest {
            // The receive after the last datagram ends the chain: no datagram waits, or no buffer.
            Some(rest) => {
                let short = if count < usize::from(buffers) {
                    sys::EAGAIN
                } else {
                    sys::ENOBUFS
                };
                self.post(rest, -short, 0);
                Step::Posted
            }
            None => Step::Posted,
        }
    }

    /// The entries of the chain from `index`, its socket, and its call flags, with the header of
    /// each entry in the batch array.
    #[expect(unsafe_code, reason = "the poller copies the headers that the entries name")]
    fn chain(&mut self, index: u32) -> (Vec<u32>, RawFd, c_int) {
        self.batch.clear();
        let mut chain = core::mem::take(&mut self.chain);
        chain.clear();
        let mut next = Some(index);
        let (mut fd, mut flags) = (-1, 0);
        while let Some(entry) = next {
            let Some(slot) = self.slots[entry as usize] else {
                break;
            };
            if chain.is_empty() {
                (fd, flags) = (slot.sqe.fd, slot.sqe.rw_flags.cast_signed());
            }
            // SAFETY: the entry names a message header that the driver keeps until the completion.
            let header = unsafe { pointer::<MsgHdr>(slot.sqe.addr).cast_const().read() };
            self.batch.push(MmsgHdr {
                msg_hdr: header,
                msg_len: 0,
            });
            chain.push(entry);
            next = slot.link;
        }
        // The later receives of a batch take only the datagrams that wait.
        (chain, fd, flags & !MSG_DONTWAIT)
    }

    /// Posts the completions of the first `count` datagrams of `chain`. For a receive, it writes
    /// back the fields of each header that the kernel wrote, and takes the selected buffer of each.
    /// Gives the first entry of the rest of the chain.
    #[expect(unsafe_code, reason = "the poller writes back the headers that the kernel wrote")]
    fn post_batch(&mut self, chain: &[u32], count: usize, receive: bool) -> Option<u32> {
        for (position, &entry) in chain.iter().enumerate().take(count) {
            let Some(slot) = self.slots[entry as usize].as_mut() else {
                continue;
            };
            // Each entry posts its own completion: without its link, only this entry ends.
            slot.link = None;
            let (written, address) = (self.batch[position], slot.sqe.addr);
            let mut flags = 0;
            if receive {
                // SAFETY: the entry names a message header that the driver keeps until the
                // completion, and the kernel wrote these fields of its copy.
                unsafe {
                    let header = &mut *pointer::<MsgHdr>(address);
                    header.msg_namelen = written.msg_hdr.msg_namelen;
                    header.msg_controllen = written.msg_hdr.msg_controllen;
                    header.msg_flags = written.msg_hdr.msg_flags;
                }
                if let Some(group) = self.queues.group.as_mut()
                    && let Some((_, _, bid)) = group.peek(0)
                {
                    group.advance();
                    flags = ring::IORING_CQE_F_BUFFER | (u32::from(bid) << ring::IORING_CQE_BUFFER_SHIFT);
                }
            }
            self.post(entry, i32::try_from(written.msg_len).unwrap_or(i32::MAX), flags);
        }
        chain.get(count).copied()
    }
}

// Not derived: the slots and the events are arrays of the size of the limits of the driver.
impl core::fmt::Debug for Poller {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Poller")
            .field("queues", &self.queues)
            .finish_non_exhaustive()
    }
}

/// `ECANCELED` (`include/uapi/asm-generic/errno.h`).
const ECANCELED: i32 = super::ECANCELED;

/// The direction of the call of `sqe`, or `None` for a call that never waits.
const fn direction(sqe: &Sqe) -> Option<usize> {
    match sqe.opcode {
        ring::IORING_OP_POLL_ADD if sqe.rw_flags == POLLOUT => Some(WRITE),
        ring::IORING_OP_READ
        | ring::IORING_OP_READV
        | ring::IORING_OP_RECV
        | ring::IORING_OP_RECVMSG
        | ring::IORING_OP_ACCEPT
        | ring::IORING_OP_POLL_ADD => Some(READ),
        ring::IORING_OP_WRITE
        | ring::IORING_OP_WRITEV
        | ring::IORING_OP_SEND
        | ring::IORING_OP_SENDMSG
        | ring::IORING_OP_CONNECT => Some(WRITE),
        #[cfg(linux_kernel)]
        ring::IORING_OP_SEND_ZC | ring::IORING_OP_SENDMSG_ZC => Some(WRITE),
        _ => None,
    }
}

/// The `poll` bits that the one-shot registration of the entry of `slot` waits for: the bits of a
/// poll, or the readiness of the direction of its call.
const fn interest(slot: &Slot) -> u32 {
    match direction(&slot.sqe) {
        _ if slot.sqe.opcode == ring::IORING_OP_POLL_ADD => slot.sqe.rw_flags,
        Some(READ) => POLLIN,
        _ => POLLOUT,
    }
}

/// The pointer of the address `value` of an entry, with the provenance that the driver exposed
/// when it made the entry.
pub(crate) fn pointer<T>(value: u64) -> *mut T {
    core::ptr::with_exposed_provenance_mut(usize::try_from(value).unwrap_or(0))
}

/// The result of a system call that returns a count, a descriptor, or 0, or -1.
#[cfg(linux_kernel)]
fn long(result: core::ffi::c_long) -> Result<i32, i32> {
    if result < 0 {
        return Err(errno());
    }
    Ok(i32::try_from(result).unwrap_or(i32::MAX))
}

/// The C `errno` of the last failed call.
fn errno() -> i32 {
    io::Error::last_os_error().raw_os_error().unwrap_or(sys::EINVAL)
}

/// The result of a call that returns a count or -1.
pub(super) fn counted(result: isize) -> Result<i32, i32> {
    if result < 0 {
        return Err(errno());
    }
    Ok(i32::try_from(result).unwrap_or(i32::MAX))
}

/// The result of a call that returns 0 or -1, or a descriptor.
fn status(result: c_int) -> Result<i32, i32> {
    if result < 0 { Err(errno()) } else { Ok(result) }
}

/// The socket of the entry `sqe`.
#[expect(
    unsafe_code,
    reason = "the driver keeps the descriptor of an entry open until its completion"
)]
fn socket(sqe: &Sqe) -> BorrowedFd<'_> {
    // SAFETY: the driver keeps the descriptor of an entry open until its completion.
    unsafe { BorrowedFd::borrow_raw(sqe.fd) }
}

/// Sends the datagrams of `batch` in order, with no wait. Gives the number that went, or the error
/// of the first one: one `sendmmsg`.
///
/// # Safety
///
/// Each header of `batch` names memory that the driver keeps until the completions of the batch.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the kernel reads the messages that the headers name")]
unsafe fn send_messages(fd: RawFd, batch: &mut [MmsgHdr], flags: c_int) -> Result<usize, i32> {
    #[cfg(replay_io)]
    if crate::sync::replaying() {
        return each(batch, flags, |header| Sqe::send_message(fd, header));
    }
    let len = u32::try_from(batch.len()).unwrap_or(u32::MAX);
    // SAFETY: the caller's contract, and the array has `len` headers.
    let count = unsafe { rssocket::sys::sendmmsg(fd, batch.as_mut_ptr(), len, flags | MSG_DONTWAIT) };
    usize::try_from(count).map_err(|_| errno())
}

/// Receives datagrams into the headers of `batch`, with no wait. Gives the number that came, or
/// the error of the first receive: one `recvmmsg`.
///
/// # Safety
///
/// Each header of `batch` names memory that the driver keeps until the completions of the batch.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the kernel writes the messages that the headers name")]
unsafe fn recv_messages(fd: RawFd, batch: &mut [MmsgHdr], flags: c_int) -> Result<usize, i32> {
    #[cfg(replay_io)]
    if crate::sync::replaying() {
        return each(batch, flags, |header| Sqe::recv_message(fd, header, 0));
    }
    let len = u32::try_from(batch.len()).unwrap_or(u32::MAX);
    // SAFETY: the caller's contract, and the array has `len` headers.
    let count =
        unsafe { rssocket::sys::recvmmsg(fd, batch.as_mut_ptr(), len, flags | MSG_DONTWAIT, core::ptr::null_mut()) };
    usize::try_from(count).map_err(|_| errno())
}

/// One datagram of a batch, and the length that its call gave, as `struct mmsghdr` of Linux.
/// macOS has no `sendmmsg` or `recvmmsg`, so the poller makes one call for each datagram.
#[cfg(target_vendor = "apple")]
#[derive(Debug, Clone, Copy)]
struct MmsgHdr {
    msg_hdr: MsgHdr,
    msg_len: u32,
}

/// Sends the datagrams of `batch` in order, with no wait: one `sendmsg` for each ([`each`]).
///
/// # Safety
///
/// Each header of `batch` names memory that the driver keeps until the completions of the batch.
#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "the headers name the memory of the calls")]
unsafe fn send_messages(fd: RawFd, batch: &mut [MmsgHdr], flags: c_int) -> Result<usize, i32> {
    each(batch, flags, |header| Sqe::send_message(fd, header))
}

/// Receives datagrams into the headers of `batch`, with no wait: one `recvmsg` for each ([`each`]).
///
/// # Safety
///
/// Each header of `batch` names memory that the driver keeps until the completions of the batch.
#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "the headers name the memory of the calls")]
unsafe fn recv_messages(fd: RawFd, batch: &mut [MmsgHdr], flags: c_int) -> Result<usize, i32> {
    each(batch, flags, |header| Sqe::recv_message(fd, header, 0))
}

/// Makes the call of `entry` with `flags` for each message of `batch`, as `sendmmsg` and `recvmmsg` of
/// Linux do. Gives the number that went or came, or the error of the first one. An error after the
/// first stops the batch, and the next call starts with that message.
#[cfg(any(target_vendor = "apple", replay_io))]
fn each(batch: &mut [MmsgHdr], flags: c_int, entry: impl Fn(*mut MsgHdr) -> Sqe) -> Result<usize, i32> {
    for (done, message) in batch.iter_mut().enumerate() {
        match call(
            &entry(&raw mut message.msg_hdr).with_rw_flags(flags.cast_unsigned()),
            None,
        ) {
            Ok(len) => message.msg_len = len.cast_unsigned(),
            Err(errno) if done == 0 => return Err(errno),
            Err(_) => return Ok(done),
        }
    }
    Ok(batch.len())
}

/// Asks the system with no wait, in one call, for the `poll` bits of each descriptor of `fds`: `POLLIN`
/// for one that a read can use, and `POLLNVAL` for one that is not open.
#[cfg(replay_io)]
#[expect(
    unsafe_code,
    reason = "the call reads and writes one array that lives during the call"
)]
pub(crate) fn look(fds: impl Iterator<Item = RawFd>) -> Vec<u32> {
    let one = |fd| PollFd {
        fd,
        events: 1,
        revents: 0,
    };
    let mut fds: Vec<PollFd> = fds.map(one).collect();
    // SAFETY: the array has its length in entries.
    unsafe { poll(fds.as_mut_ptr(), fds.len().try_into().unwrap_or(0), 0) };
    fds.iter().map(|one| u32::from(one.revents.cast_unsigned())).collect()
}

/// A duplicate of `fd` with a number of at least `floor`, which closes at an exec.
#[cfg(replay_io)]
#[expect(unsafe_code, reason = "the C library returns a new descriptor")]
pub(crate) fn duplicate(fd: BorrowedFd<'_>, floor: RawFd) -> io::Result<OwnedFd> {
    #[cfg(linux_kernel)]
    use super::sys::{F_DUPFD_CLOEXEC, fcntl};
    #[cfg(target_vendor = "apple")]
    use sys::{F_DUPFD_CLOEXEC, fcntl};

    // SAFETY: the command takes one `int` argument.
    let fd = unsafe { fcntl(fd.as_raw_fd(), F_DUPFD_CLOEXEC, floor) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the C library returned a new descriptor that nothing else owns.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Runs the stream send `sqe` in the call of its caller, with no wait. Gives the count, or the error
/// of the socket, or `None` when no byte went and an operation must wait: the socket takes no byte
/// now, or macOS has no memory for it.
#[inline]
pub(super) fn send_now(sqe: &Sqe) -> Option<Result<i32, i32>> {
    match call(sqe, None) {
        Err(sys::EAGAIN) => None,
        #[cfg(target_vendor = "apple")]
        Err(sys::ENOBUFS | sys::ENOMEM) => None,
        sent => Some(sent),
    }
}

/// The bytes that the read or the receive `sqe` takes at most: those of the selected buffer, at most the length of the
/// entry when it names one.
fn length(sqe: &Sqe, buffer: Option<(u64, u32, u16)>) -> usize {
    buffer.map_or(sqe.len, |(_, len, _)| if sqe.len == 0 { len } else { len.min(sqe.len) }) as usize
}

/// Runs the nonblocking call of a readiness entry on the thread of the driver, into the selected
/// buffer `buffer` when it has one. Gives the result of the call, or its `errno`.
#[expect(
    unsafe_code,
    reason = "the entry names memory that the driver keeps until the completion"
)]
// A send or receive in its caller has a constant opcode and no selected buffer.
#[inline(always)]
pub(super) fn call(sqe: &Sqe, buffer: Option<(u64, u32, u16)>) -> Result<i32, i32> {
    let fd = sqe.fd;
    // The memory of the entry, and the region of a read or a receive: the selected buffer, at
    // most the length of the entry when it names one. The length of a message entry is its count
    // of messages, so a message receive takes the length of its own region.
    let memory = pointer::<core::ffi::c_void>(sqe.addr);
    let (region, len) = (
        buffer.map_or(memory, |(address, ..)| pointer(address)),
        length(sqe, buffer),
    );
    if let (ring::IORING_OP_RECVMSG, Some((address, capacity, _))) = (sqe.opcode, buffer) {
        // SAFETY: the entry names a message header with one region. The poller writes that region as
        // the kernel writes the region of a selected buffer: at most the length of the region and of
        // the buffer.
        let vector = unsafe { &mut *(*memory.cast::<MsgHdr>()).msg_iov };
        vector.iov_base = pointer(address);
        vector.iov_len = vector.iov_len.min(capacity as usize);
    }
    #[cfg(replay_io)]
    // SAFETY: the driver keeps the memory that the entry names until its completion.
    if let Some(result) = unsafe { crate::replay::call(sqe, region.cast(), len) } {
        return result;
    }
    // One region that fits a piece is one call already.
    #[cfg(target_vendor = "apple")]
    if let Some(piece) = sqe.piece()
        && (sqe.opcode != ring::IORING_OP_SEND || sqe.len > u32::from(piece.get()))
    {
        // SAFETY: the driver keeps the memory that the entry names until its completion, and
        // nothing writes it meanwhile.
        return unsafe { pieces::send(sqe, piece) };
    }
    let count = c_int::try_from(sqe.len).unwrap_or(c_int::MAX);
    let size = u32::try_from(sqe.off).unwrap_or(0);
    let flags = sqe.rw_flags.cast_signed() | MSG_DONTWAIT;
    // SAFETY: the driver keeps the memory that the entry names, and its descriptor, until the
    // completion of the entry, and nothing else uses the memory that the call writes until then.
    unsafe {
        match sqe.opcode {
            ring::IORING_OP_NOP => Ok(0),
            // A poll of a resource. An edge can be older than the state of the socket.
            ring::IORING_OP_POLL_ADD => {
                let mut one = PollFd {
                    fd,
                    events: c_short::try_from(sqe.rw_flags).unwrap_or(0),
                    revents: 0,
                };
                match status(poll(&raw mut one, 1, 0)) {
                    // A signal can end the call after it found no event.
                    Ok(0) | Err(sys::EINTR) => Err(sys::EAGAIN),
                    polled => polled.map(|_| i32::from(one.revents)),
                }
            }
            // A read or a write at the position of a pipe, which only `u64::MAX` names.
            ring::IORING_OP_READ if sqe.off == u64::MAX => counted(sys::read(fd, region, len)),
            ring::IORING_OP_WRITE if sqe.off == u64::MAX => counted(sys::write(fd, memory, len)),
            ring::IORING_OP_READV if sqe.off == u64::MAX => counted(sys::readv(fd, memory.cast(), count)),
            ring::IORING_OP_WRITEV if sqe.off == u64::MAX => counted(sys::writev(fd, memory.cast(), count)),
            ring::IORING_OP_RECV => counted(sys::recv(fd, region, len, flags)),
            ring::IORING_OP_SEND => counted(sys::send(fd, memory, len, flags)),
            ring::IORING_OP_SENDMSG => counted(rssocket::sys::sendmsg(fd, memory.cast(), flags)),
            ring::IORING_OP_RECVMSG => counted(rssocket::sys::recvmsg(fd, memory.cast(), flags)),
            #[cfg(linux_kernel)]
            ring::IORING_OP_ACCEPT => status(sys::accept4(fd, memory, pointer(sqe.off), sqe.rw_flags.cast_signed())),
            #[cfg(target_vendor = "apple")]
            ring::IORING_OP_ACCEPT => status(sys::accept(fd, memory, pointer(sqe.off))).and_then(prepare),
            #[cfg(linux_kernel)]
            ring::IORING_OP_CONNECT => status(super::sys::connect(fd, memory, size)),
            #[cfg(target_vendor = "apple")]
            ring::IORING_OP_CONNECT => status(sys::connect(fd, memory, size)),
            ring::IORING_OP_SHUTDOWN => status(sys::shutdown(fd, sqe.len.cast_signed())),
            ring::IORING_OP_BIND => status(rssocket::sys::bind(fd, memory, size)),
            ring::IORING_OP_LISTEN => status(rssocket::sys::listen(fd, sqe.len.cast_signed())),
            _ => Err(sys::EINVAL),
        }
    }
}

/// Sets `FD_CLOEXEC` and `O_NONBLOCK` on the new socket `fd`, and gives it, or closes it and gives
/// the error: macOS has no flags of `socket` and `accept` for them. Another thread that forks
/// between the calls can give the socket to its child, as for the sockets of the standard library
/// on macOS.
#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "the commands take one `int` argument")]
pub(crate) fn prepare(fd: RawFd) -> Result<RawFd, i32> {
    // SAFETY: each command takes one `int` argument.
    let prepared = unsafe {
        sys::fcntl(fd, sys::F_SETFD, sys::FD_CLOEXEC) >= 0 && sys::fcntl(fd, sys::F_SETFL, sys::O_NONBLOCK) >= 0
    };
    if prepared {
        return Ok(fd);
    }
    let errno = errno();
    // SAFETY: the descriptor is new, and nothing else owns it.
    drop(unsafe { <std::os::fd::OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(fd) });
    Err(errno)
}

/// Runs a file entry as one blocking positional call: the job of the blocking service for the
/// entry on this backend. Gives the result that a ring posts for the entry.
#[cfg(linux_kernel)]
#[expect(
    unsafe_code,
    reason = "the entry names memory that the driver keeps until the completion"
)]
pub(crate) fn run_file(sqe: &Sqe) -> i32 {
    use super::sys::{SYS_STATX, syscall};

    let fd = sqe.fd;
    let memory = pointer::<core::ffi::c_void>(sqe.addr);
    let flags = sqe.rw_flags.cast_signed();
    let offset = sqe.off.cast_signed();
    let (count, len) = (sqe.len as usize, sqe.len.cast_signed());
    let mut single = IoVec {
        iov_base: memory,
        iov_len: count,
    };
    // The high half of the position of `preadv2` and `pwritev2`, which a 64-bit target ignores.
    let high = 0_usize;
    // SAFETY: the driver keeps the memory that the entry names until the completion of the entry,
    // which comes after the return of this job, and the job owns its descriptor.
    let result = unsafe {
        match sqe.opcode {
            ring::IORING_OP_READ => long(syscall(
                sys::SYS_PREADV2,
                fd,
                &raw mut single,
                1_usize,
                offset,
                high,
                flags,
            )),
            ring::IORING_OP_WRITE => long(syscall(
                sys::SYS_PWRITEV2,
                fd,
                &raw mut single,
                1_usize,
                offset,
                high,
                flags,
            )),
            ring::IORING_OP_READV => long(syscall(sys::SYS_PREADV2, fd, memory, count, offset, high, flags)),
            ring::IORING_OP_WRITEV => long(syscall(sys::SYS_PWRITEV2, fd, memory, count, offset, high, flags)),
            ring::IORING_OP_FSYNC if sqe.rw_flags & ring::IORING_FSYNC_DATASYNC != 0 => status(sys::fdatasync(fd)),
            ring::IORING_OP_FSYNC => status(sys::fsync(fd)),
            ring::IORING_OP_FALLOCATE => status(sys::fallocate(fd, len, offset, sqe.addr.cast_signed())),
            ring::IORING_OP_FTRUNCATE => status(sys::ftruncate(fd, offset)),
            ring::IORING_OP_OPENAT => status(sys::openat(fd, memory.cast(), flags, sqe.len)),
            ring::IORING_OP_STATX => long(syscall(SYS_STATX, fd, memory, flags, sqe.len, pointer::<u8>(sqe.off))),
            ring::IORING_OP_RENAMEAT => long(syscall(
                sys::SYS_RENAMEAT2,
                fd,
                memory,
                len,
                pointer::<u8>(sqe.off),
                flags,
            )),
            ring::IORING_OP_UNLINKAT => status(sys::unlinkat(fd, memory.cast(), flags)),
            _ => Err(sys::EINVAL),
        }
    };
    result.unwrap_or_else(|errno| -errno)
}

/// Runs a file entry as one blocking positional call, or two for a write that ends durable: the
/// job of the blocking service for the entry on macOS. Gives the result that a ring posts for the
/// entry on Linux. The entry holds the values of Linux: [`ring::RWF_DSYNC`] makes a write durable,
/// and the modes of `fallocate` select the preallocation or the hole punch.
///
/// macOS refuses a count above `INT_MAX` bytes (`EINVAL`), so the job moves at most that many in
/// one call, as Linux moves at most about 2 GiB, and the rest stays for the next call. Durable
/// contents need `F_FULLFSYNC`: a plain `fsync` of macOS leaves the bytes in the cache of the
/// device. Ordered writes and ordered file syncs use `F_BARRIERFSYNC`. A file system that lacks
/// the requested command gives `ENOTSUP`. The sync of a directory
/// runs only on a file system of [`NAMESPACES`].
#[cfg(target_vendor = "apple")]
#[expect(
    unsafe_code,
    reason = "the entry names memory that the driver keeps until the completion"
)]
pub(crate) fn run_file(sqe: &Sqe) -> i32 {
    let fd = sqe.fd;
    let memory = pointer::<core::ffi::c_void>(sqe.addr);
    let offset = sqe.off.cast_signed();
    let len = sqe.len.min(c_int::MAX.cast_unsigned()) as usize;
    let count = c_int::try_from(sqe.len).unwrap_or(c_int::MAX);
    let durable = sqe.rw_flags & ring::RWF_DSYNC != 0;
    let command = if sqe.rw_flags & ring::ORDERED == 0 {
        sys::F_FULLFSYNC
    } else {
        sys::F_BARRIERFSYNC
    };
    // SAFETY: the driver keeps the memory that the entry names until the completion of the entry,
    // which comes after the return of this job, and the job owns its descriptor.
    let result = unsafe {
        match sqe.opcode {
            ring::IORING_OP_READ => counted(sys::pread(fd, memory, len, offset)),
            ring::IORING_OP_WRITE => {
                counted(sys::pwrite(fd, memory, len, offset)).and_then(|written| synced(fd, written, durable, command))
            }
            ring::IORING_OP_READV => counted(sys::preadv(fd, memory.cast(), count, offset)),
            ring::IORING_OP_WRITEV => counted(sys::pwritev(fd, memory.cast(), count, offset))
                .and_then(|written| synced(fd, written, durable, command)),
            ring::IORING_OP_FSYNC => namespace(fd).and_then(|()| synced(fd, 0, true, command)),
            ring::IORING_OP_FALLOCATE if sqe.len & ring::FALLOC_FL_PUNCH_HOLE != 0 => punch(fd, sqe.off, sqe.addr),
            ring::IORING_OP_FALLOCATE => allocate(fd, sqe.off, sqe.addr, sqe.len & ring::FALLOC_FL_KEEP_SIZE == 0),
            ring::IORING_OP_FTRUNCATE => status(sys::ftruncate(fd, offset)),
            ring::IORING_OP_OPENAT => status(sys::openat(fd, memory.cast(), sqe.rw_flags.cast_signed(), sqe.len)),
            ring::IORING_OP_STATX => status(sys::fstat(fd, pointer(sqe.off))),
            ring::IORING_OP_RENAMEAT => status(sys::renameat(
                fd,
                memory.cast(),
                sqe.len.cast_signed(),
                pointer::<core::ffi::c_char>(sqe.off),
            )),
            ring::IORING_OP_UNLINKAT => status(sys::unlinkat(fd, memory.cast(), sqe.rw_flags.cast_signed())),
            _ => Err(sys::EINVAL),
        }
    };
    result.unwrap_or_else(|errno| -errno)
}

/// Gives `written` after the `fcntl` `command` of `fd` when `durable` holds: with `F_FULLFSYNC`, the
/// bytes of the write and of each write before it go to the media of the device, and with
/// `F_BARRIERFSYNC` they reach it before each later write.
#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "the command takes no argument")]
fn synced(fd: RawFd, written: i32, durable: bool, command: c_int) -> Result<i32, i32> {
    if !durable {
        return Ok(written);
    }
    // SAFETY: the command takes no argument.
    supported(unsafe { sys::fcntl(fd, command) }).map(|_| written)
}

/// The file systems of macOS whose sync of a directory makes its creates, renames, and unlinks
/// durable: APFS and HFS+, which journal them. No source states it for another file system, such as
/// exFAT, where `F_FULLFSYNC` of a directory also succeeds.
#[cfg(target_vendor = "apple")]
const NAMESPACES: [&[u8]; 2] = [b"apfs", b"hfs"];

/// Gives `ENOTSUP` when `fd` is a directory on a file system that is not in [`NAMESPACES`], so the
/// job makes no sync there. A file, and a directory of such a file system, give `Ok`.
#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "the calls write only the structures of this function")]
fn namespace(fd: RawFd) -> Result<(), i32> {
    let mut stat = sys::Stat::default();
    // SAFETY: the call writes only `stat`, which is a `struct stat`.
    status(unsafe { sys::fstat(fd, &raw mut stat) })?;
    if stat.st_mode & sys::S_IFMT != sys::S_IFDIR {
        return Ok(());
    }
    let mut statfs = sys::Statfs::new();
    // SAFETY: the call writes only `statfs`, which is a `struct statfs`.
    status(unsafe { sys::fstatfs(fd, &raw mut statfs) })?;
    let name = statfs.f_fstypename.split(|&byte| byte == 0).next().unwrap_or_default();
    NAMESPACES.contains(&name).ok_or(sys::ENOTSUP)
}

/// The result of a command of `fcntl` that a file system can lack: it then gives `ENOTTY`, and
/// the job gives `ENOTSUP`.
#[cfg(target_vendor = "apple")]
fn supported(result: c_int) -> Result<i32, i32> {
    status(result).map_err(unsupported)
}

/// The error of a command of `fcntl` that a file system does not have: `ENOTSUP` for `ENOTTY`, so
/// that `std::io` reads it as `Unsupported`.
#[cfg(target_vendor = "apple")]
const fn unsupported(errno: i32) -> i32 {
    if errno == sys::ENOTTY { sys::ENOTSUP } else { errno }
}

/// The end of the `len` bytes from `offset`, which the calls take as an `off_t`. A range of 0
/// bytes gives `EINVAL`, and a range past the largest offset gives `EFBIG`, as `fallocate` of
/// Linux gives them.
#[cfg(target_vendor = "apple")]
fn end(offset: u64, len: u64) -> Result<u64, i32> {
    if len == 0 {
        return Err(sys::EINVAL);
    }
    offset
        .checked_add(len)
        .filter(|&end| i64::try_from(end).is_ok())
        .ok_or(sys::EFBIG)
}

/// Frees the blocks of the `len` bytes from `offset` of the file `fd`, which then read as zeros,
/// and keeps the length, as `fallocate` of Linux with `FALLOC_FL_PUNCH_HOLE` does. `F_PUNCHHOLE`
/// takes only whole blocks of the file system (`f_bsize` of `fstatfs`), so the job punches the
/// whole blocks of the range, and then writes zeros into the bytes of the range in its first and
/// last block, up to the length of the file. The punch comes first, also with no whole block, so a
/// file system without it gives `ENOTSUP` before the job writes a byte.
#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "the calls write only the structures of this function")]
fn punch(fd: RawFd, offset: u64, len: u64) -> Result<i32, i32> {
    let end = end(offset, len)?;
    let mut stat = sys::Stat::default();
    // SAFETY: the call writes only `stat`, which is a `struct stat`.
    status(unsafe { sys::fstat(fd, &raw mut stat) })?;
    let mut statfs = sys::Statfs::new();
    // SAFETY: the call writes only `statfs`, which is a `struct statfs`.
    status(unsafe { sys::fstatfs(fd, &raw mut statfs) })?;
    // The start and the end of the whole blocks of the range. A block of 0 bytes gives `EINVAL`.
    let block = u64::from(statfs.f_bsize);
    let first = offset.checked_next_multiple_of(block).ok_or(sys::EINVAL)?;
    let last = end - end % block;
    let range = sys::Punchhole {
        fp_offset: first.cast_signed(),
        fp_length: last.saturating_sub(first).cast_signed(),
        ..sys::Punchhole::default()
    };
    // SAFETY: the command reads only `range`.
    supported(unsafe { sys::fcntl(fd, sys::F_PUNCHHOLE, &raw const range) })?;
    let size = u64::try_from(stat.st_size).unwrap_or(0);
    let head = first.min(end);
    zero(fd, offset, head.min(size))?;
    zero(fd, last.max(head), end.min(size))?;
    Ok(0)
}

/// The zeros that a hole punch writes into the bytes of its first and last block, in pieces of
/// at most this size.
#[cfg(target_vendor = "apple")]
static ZEROS: [u8; 16384] = [0; 16384];

/// Writes zeros into the bytes from `from` to `to` of the file `fd`. Each call writes at least one
/// byte, so the loop ends after at most `to - from` calls, fewer than the bytes of one block.
#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "the call reads only the static zeros")]
fn zero(fd: RawFd, mut from: u64, to: u64) -> Result<(), i32> {
    while from < to {
        let len = usize::try_from(to - from).map_or(ZEROS.len(), |len| len.min(ZEROS.len()));
        // SAFETY: the call reads `len` bytes of `ZEROS`, which has them.
        let written = counted(unsafe { sys::pwrite(fd, ZEROS.as_ptr().cast(), len, from.cast_signed()) })?;
        match u64::try_from(written) {
            Ok(written) if written > 0 => from += written,
            _ => return Err(sys::EIO),
        }
    }
    Ok(())
}

/// Reserves the blocks up to the end of the `len` bytes from `offset` of the file `fd`, and with
/// `extend` makes that end the length when the length is less. `F_PREALLOCATE` allocates after the
/// physical end of the file, so the job asks for the bytes from the allocated bytes
/// (`st_blocks`) to the end of the range, and all of them or none (`F_ALLOCATEALL`). Then
/// `ftruncate` changes the length. The driver runs such an allocation alone on its file
/// (`Driver::allocate`), so no write of the driver can end between the two calls.
#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "the calls write only the structures of this function")]
fn allocate(fd: RawFd, offset: u64, len: u64, extend: bool) -> Result<i32, i32> {
    let end = end(offset, len)?.cast_signed();
    let mut stat = sys::Stat::default();
    // SAFETY: the call writes only `stat`, which is a `struct stat`.
    status(unsafe { sys::fstat(fd, &raw mut stat) })?;
    let allocated = stat.st_blocks.saturating_mul(sys::S_BLKSIZE);
    if let Some(more) = end.checked_sub(allocated).filter(|&more| more > 0) {
        let mut store = sys::Fstore {
            fst_flags: sys::F_ALLOCATEALL,
            fst_posmode: sys::F_PEOFPOSMODE,
            fst_length: more,
            ..sys::Fstore::default()
        };
        // SAFETY: the command reads `store` and writes its allocated bytes.
        supported(unsafe { sys::fcntl(fd, sys::F_PREALLOCATE, &raw mut store) })?;
    }
    if extend && end > stat.st_size {
        // SAFETY: the call takes no pointer.
        status(unsafe { sys::ftruncate(fd, end) })?;
    }
    Ok(0)
}

// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(not(loom))]
mod tests;
