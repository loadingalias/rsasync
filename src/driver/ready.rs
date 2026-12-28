//! The readiness queue that the workers of a movable pool share on Linux: one epoll instance
//! with the sockets of the pool, and with the ring, or the poller, of each worker.
//!
//! # Sockets
//!
//! The first receive of a socket on a worker of the pool adds it, edge-triggered. The data
//! of its events names a slot of a fixed table and the generation of that slot. The slot holds the
//! [`Mark`] that the events change and that the receive waits for. The last holder of the descriptor
//! gives the slot its next generation and then closes the socket, which removes it from the queue. A
//! worker can hold an event that it took before: the mark compares the generation, so that event
//! changes nothing and wakes no later socket.
//!
//! # The seat
//!
//! Only the worker that holds the seat of the pool reads the queue (`task::pool`). It frees the seat
//! before it publishes its events, because a publication wakes tasks.
//!
//! # The ring of the worker that waits
//!
//! The worker that waits in the queue waits for its own ring too, whose descriptor is in the queue
//! with a one-shot, level-triggered registration. A worker arms it before its wait, and it stays
//! armed until its event comes. A worker that waits in its own ring disarms it first, so its wake
//! does not wake the worker that waits in the queue. Only the worker of the ring and the holder of
//! the seat change `armed`, and the holder clears it before it frees the seat. So the flag of a
//! worker that takes the seat is exact.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::ffi::{c_int, c_long};
use core::mem::DropGuard;
use core::ptr;
use core::task::{Context, Poll, ready};
use core::time::Duration;
use std::io;
use std::os::fd::{AsFd as _, AsRawFd as _, OwnedFd, RawFd};

use super::poller::epoll::{self, EPOLL_CTL_ADD, EPOLL_CTL_DEL, EPOLL_CTL_MOD, EPOLLET, EPOLLONESHOT, Event};
use super::poller::{POLLERR, POLLHUP, POLLIN, POLLRDHUP};
use super::queue::Queue;
use super::sys::syscall;
use super::{Config, Driver, FILE_WAIT, out_of_memory, retryable};
use crate::capacity::Permit;
use crate::clock::Until;
use crate::completion::Gone;
use crate::memory::{Groups, items, room};
use crate::sync::atomic::{AtomicBool, Ordering};
use crate::sync::{Arc, Mutex};
use crate::uring::sys::KernelTimespec;
use crate::wait::Mark;

/// `__NR_epoll_pwait2` (Linux 5.11), the same number on x86_64 and aarch64.
const SYS_EPOLL_PWAIT2: c_long = 441;

/// The events of the reads of a socket: each edge of its data, and the end of the write side of its
/// peer.
const READS: u32 = POLLIN | POLLRDHUP | EPOLLET;
/// The bits of an event after which no later event can come for the reads of a socket: the end of the
/// write side of its peer, a hangup, or an error.
const ENDS: u32 = POLLRDHUP | POLLHUP | POLLERR;
/// The events of a ring or a poller: one event while it holds a completion, or none.
const ARMED: u32 = POLLIN | EPOLLONESHOT;
const DISARMED: u32 = EPOLLONESHOT;

/// In the data of an event: it comes from the ring of the worker whose lane the lower bits give. The
/// data of a socket has its slot in these bits, and the generation of the slot in the high half.
const LANE: u32 = 1 << 31;

/// The events that a look took from the queue.
pub(crate) struct Events {
    list: [Event; Self::MOST as usize],
    count: u32,
}

impl Events {
    /// The events that one look takes at most.
    pub(crate) const MOST: u32 = 64;

    pub(crate) fn new() -> Self {
        Self {
            list: [Event::default(); Self::MOST as usize],
            count: 0,
        }
    }

    pub(crate) const fn count(&self) -> u32 {
        self.count
    }

    /// The low half and the high half of the data of each event, with its `poll` bits.
    fn iter(&self) -> impl Iterator<Item = (u32, u64, u32)> + '_ {
        self.list[..self.count as usize].iter().map(|&Event { events, data }| {
            #[expect(clippy::cast_possible_truncation, reason = "the low half of the data")]
            (data as u32, data >> 32, events)
        })
    }
}

/// A mark on a cache line of its own: the workers that poll two sockets change two marks.
#[repr(align(64))]
struct Slot(Mark);

/// The readiness queue of a movable pool.
pub(crate) struct ReadyQueue {
    epoll: OwnedFd,
    slots: Groups<Slot>,
    /// The slots that sockets left, and the first of those that no socket used yet, up to `limit`.
    free: Mutex<(Vec<u32>, u32)>,
    limit: u32,
    /// Whether the registration of the ring of each worker gives an event.
    armed: Box<[AtomicBool]>,
    /// A socket joined the queue, so the workers read it from now on.
    used: AtomicBool,
    /// No worker reads the queue any more.
    ended: AtomicBool,
    _charge: Permit,
}

impl ReadyQueue {
    /// The sockets of the queue of `lanes` workers, each with a driver of `config`: one for each
    /// resource of each driver.
    pub(crate) fn sockets(config: &Config, lanes: u32) -> u32 {
        config.resources.saturating_mul(lanes).min(LANE)
    }

    /// The bytes of a queue for `sockets` sockets.
    pub(crate) fn size(sockets: u32) -> u64 {
        ((size_of::<Slot>() + size_of::<u32>()) as u64).saturating_mul(u64::from(sockets))
    }

    /// A queue for `sockets` sockets at one time and `lanes` workers, with the charge of
    /// [`ReadyQueue::size`].
    ///
    /// # Errors
    ///
    /// The error of `epoll_create1`, or `OutOfMemory`.
    pub(crate) fn new(sockets: u32, lanes: u32, charge: Permit) -> io::Result<Self> {
        assert!(sockets <= LANE, "a slot fits in the bits below `LANE`");
        Ok(Self {
            epoll: epoll::create()?,
            slots: Groups::new(sockets).map_err(out_of_memory)?,
            free: Mutex::new((room(sockets as usize).map_err(out_of_memory)?, 0)),
            limit: sockets,
            armed: items(lanes, |_| AtomicBool::new(false)).map_err(out_of_memory)?,
            used: AtomicBool::new(false),
            ended: AtomicBool::new(false),
            _charge: charge,
        })
    }

    /// Whether a socket joined the queue, so a worker of the pool must read it.
    pub(crate) fn used(&self) -> bool {
        // Ordering: `Relaxed`: the worker that added the first socket reads its own store before it
        // parks, so one worker waits in the queue.
        self.used.load(Ordering::Relaxed)
    }

    /// Adds the socket `fd`. Gives `None` when no slot is free, or when the kernel refuses it.
    // `this`: the `Arc` of the exploration build cannot be a `self`.
    fn add(this: &Arc<Self>, fd: RawFd) -> Option<Registration> {
        let slot = {
            let (left, unused) = &mut *this.free.lock();
            left.pop().or_else(|| {
                let slot = *unused;
                (slot < this.limit).then(|| {
                    *unused += 1;
                    slot
                })
            })?
        };
        let added = this.slots.reach(slot, |_| Slot(Mark::new())).is_some_and(|Slot(mark)| {
            let data = mark.generation() << 32 | u64::from(slot);
            epoll::control(this.epoll.as_fd(), EPOLL_CTL_ADD, fd, READS, data).is_ok()
        });
        if !added {
            this.free.lock().0.push(slot);
            return None;
        }
        if !this.used() {
            this.used.store(true, Ordering::Relaxed);
        }
        Some(Registration {
            queue: Arc::clone(this),
            slot,
        })
    }

    /// Changes the events of the ring `fd` of worker `lane`.
    fn set_ring(&self, fd: RawFd, lane: u32, events: u32) -> io::Result<()> {
        epoll::control(self.epoll.as_fd(), EPOLL_CTL_MOD, fd, events, u64::from(LANE | lane))
    }

    /// Takes at most `limit` of the events that wait, or waits for them, at most for `timeout`. The
    /// caller holds the seat. Gives whether the ring of `lane` had an event.
    fn take(&self, lane: u32, timeout: Option<Duration>, events: &mut Events, limit: u32) -> io::Result<bool> {
        events.count = 0;
        events.count = wait(&self.epoll, &mut events.list[..limit as usize], timeout)?;
        let mut own = false;
        for (low, _, _) in events.iter() {
            if low & LANE != 0
                && let Some(armed) = self.armed.get((low & !LANE) as usize)
            {
                // Ordering: `Relaxed`: the seat orders it before the next holder.
                armed.store(false, Ordering::Relaxed);
                own |= low & !LANE == lane;
            }
        }
        Ok(own)
    }

    /// Publishes `events` to their sockets, whose tasks wake. The caller freed the seat.
    fn publish(&self, events: &mut Events) {
        let publish = |(slot, generation, events)| {
            // The lane of a ring is above each slot.
            if let Some(Slot(mark)) = self.slots.get(slot) {
                mark.publish(generation, events & ENDS != 0);
            }
        };
        // A waker of the caller can panic. The kernel gives an edge one time, so the guard then
        // publishes the events after it, whose tasks can run on the other workers.
        let mut rest = DropGuard::new(events.iter(), |rest| rest.for_each(publish));
        rest.by_ref().for_each(publish);
        drop(rest);
        events.count = 0;
    }

    /// No worker reads the queue after this call: a receive that waits ends with [`Gone`], and a
    /// later one is an operation.
    pub(crate) fn end(&self) {
        // Ordering: `Relaxed`: the state word of each waiter orders it before a recheck.
        self.ended.store(true, Ordering::Relaxed);
        for Slot(mark) in self.slots.iter() {
            mark.wake();
        }
    }
}

/// The place of one socket in the readiness queue of a pool, which its descriptor owns.
pub(super) struct Registration {
    queue: Arc<ReadyQueue>,
    slot: u32,
}

impl Registration {
    fn mark(&self) -> &Mark {
        &self.queue.slots[self.slot].0
    }

    /// Whether the workers of the pool still read the queue.
    pub(super) fn lives(&self) -> bool {
        // Ordering: `Relaxed`: a receive that misses the end registers, and its recheck sees it.
        !self.queue.ended.load(Ordering::Relaxed)
    }

    /// Takes the mark of readable data before a receive calls the socket. Else the waker of `cx`
    /// waits for the next event.
    #[inline]
    pub(super) fn poll_readable(&self, cx: &Context<'_>) -> Poll<Result<(), Gone>> {
        let taken = ready!(self.mark().poll_take(cx, || !self.lives()));
        Poll::Ready(taken.ok_or(Gone))
    }

    /// A receive took bytes or an end from the socket. More can wait when it filled its buffer, and
    /// after an end, for which no later event comes: the next receive then calls at once.
    #[inline]
    pub(super) fn received(&self, full: bool) {
        if full || self.mark().ended() {
            self.mark().keep();
        }
    }

    /// Wakes the receive that waits, for example for its cancel.
    pub(super) fn wake(&self) {
        self.mark().wake();
    }

    /// Frees the slot of a socket whose descriptor closes next. That close removes the socket from
    /// the queue, unless it has another descriptor: an adopted one, `shared`, leaves the
    /// queue here. Each removal takes the one lock of the queue, and the search of this call holds it
    /// longer than a close does.
    pub(super) fn remove(self, shared: Option<RawFd>) {
        if let Some(fd) = shared {
            // A failure leaves nothing to remove.
            drop(epoll::control(self.queue.epoll.as_fd(), EPOLL_CTL_DEL, fd, 0, 0));
        }
        self.mark().renew();
        self.queue.free.lock().0.push(self.slot);
    }
}

opaque!(impl ReadyQueue);

/// Waits for events of `epoll`, at most for `timeout`, or with no limit. Gives their number.
///
/// # Errors
///
/// The error of the call, such as `Interrupted`.
#[expect(unsafe_code, reason = "the kernel writes the event array")]
fn wait(epoll: &OwnedFd, events: &mut [Event], timeout: Option<Duration>) -> io::Result<u32> {
    let capacity = c_int::try_from(events.len()).unwrap_or(c_int::MAX);
    let timeout = timeout.map(KernelTimespec::from);
    let timeout = timeout.as_ref().map_or(ptr::null(), ptr::from_ref);
    let (list, no_mask) = (events.as_mut_ptr(), ptr::null::<u64>());
    // SAFETY: the array has `capacity` events, and the kernel writes at most that many. The timeout
    // is null or lives during the call, and the call names no signal mask.
    let count = unsafe {
        syscall(
            SYS_EPOLL_PWAIT2,
            epoll.as_raw_fd(),
            list,
            capacity,
            timeout,
            no_mask,
            0_usize,
        )
    };
    u32::try_from(count).map_err(|_| io::Error::last_os_error())
}

/// The time of one wait of at most `left`. The kernel can end a wait of more than 50 ms up to 0.5%
/// after its time (`select_estimate_accuracy`), so the first wait of a long time ends before it, and
/// the worker waits again.
fn span(left: Duration) -> Duration {
    if left > Duration::from_millis(50) {
        left.saturating_sub(left / 200)
    } else {
        left
    }
}

impl Driver {
    /// Adds the ring, or the poller, of this driver to `queue`, as worker `lane` of its pool. The
    /// receives of movable sockets on this driver then wait in the queue.
    pub(crate) fn join(&mut self, queue: Arc<ReadyQueue>, lane: u32) -> io::Result<()> {
        epoll::control(
            queue.epoll.as_fd(),
            EPOLL_CTL_ADD,
            self.queue.number(),
            DISARMED,
            u64::from(LANE | lane),
        )?;
        self.ready = Some((queue, lane));
        Ok(())
    }

    /// Whether the workers of the pool of this driver read a readiness queue.
    #[inline]
    pub(crate) fn reads_queue(&self) -> bool {
        self.ready.as_ref().is_some_and(|(queue, _)| queue.used())
    }

    /// Takes at most `limit` of the events that wait in the readiness queue, with no wait. The caller
    /// holds the seat.
    pub(crate) fn look(&self, events: &mut Events, limit: u32) -> io::Result<()> {
        if let Some((queue, lane)) = &self.ready {
            queue.take(*lane, Some(Duration::ZERO), events, limit)?;
        }
        Ok(())
    }

    /// Publishes `events` to the sockets of the readiness queue, each one time. The caller freed the
    /// seat.
    pub(crate) fn publish(&self, events: &mut Events) {
        if let Some((queue, _)) = &self.ready {
            queue.publish(events);
        }
    }

    /// Waits as [`wait_in`](Self::wait_in) does, and also for the sockets of the readiness queue. The
    /// caller holds the seat. Each call takes at most `limit` events of the queue, also when this
    /// driver has work and does not wait.
    ///
    /// # Errors
    ///
    /// As for [`wait_in`](Self::wait_in).
    pub(crate) fn lead(&mut self, until: Option<Until>, events: &mut Events, limit: u32) -> io::Result<()> {
        let led = self.lead_in(until, events, limit);
        self.shared.sleep.end();
        led
    }

    /// The wait of [`lead`](Self::lead).
    fn lead_in(&mut self, until: Option<Until>, events: &mut Events, limit: u32) -> io::Result<()> {
        let ring = matches!(self.queue, Queue::Ring(_));
        let mut waits = self.starts_wait()?;
        if waits && (self.queue.unsubmitted() > 0 || ring && self.queue.needs_enter()) {
            waits = match self.queue.submit(0) {
                Ok(_) => self.queue.unsubmitted() == 0,
                Err(error) if retryable(&error) => false,
                Err(error) => return Err(error),
            };
        }
        let files = waits && self.file_limit.watches(self.resources.file_operations);
        let bounded = files && self.file_limit.applies();
        let Some((queue, lane)) = &self.ready else {
            return Ok(());
        };
        loop {
            waits &= !self.queue.ready();
            let left = until.map(|until| span(until.remaining()));
            let timeout = match left {
                _ if !waits => Some(Duration::ZERO),
                Some(left) if bounded => Some(left.min(FILE_WAIT)),
                None if bounded => Some(FILE_WAIT),
                left => left,
            };
            // Ordering: `Relaxed`: this worker holds the seat.
            let armed = &queue.armed[*lane as usize];
            if waits && !armed.load(Ordering::Relaxed) {
                queue.set_ring(self.queue.number(), *lane, ARMED)?;
                armed.store(true, Ordering::Relaxed);
            }
            let start = if files { self.file_limit.start() } else { None };
            let taken = queue.take(*lane, timeout, events, limit);
            if let Some(start) = start {
                self.file_limit.record(start.elapsed());
            }
            match taken {
                // The events of a poller are in the poller.
                Ok(true) if !ring => return self.queue.submit(0).map(drop),
                Ok(_) => {}
                // Deferred work of the kernel for the ring, or a signal.
                Err(error) if retryable(&error) => return Ok(()),
                Err(error) => return Err(error),
            }
            // Only a wait for a file operation that ended before its time goes on.
            if !waits || events.count > 0 || !bounded || left.is_some_and(|left| left <= FILE_WAIT) {
                return Ok(());
            }
        }
    }

    /// The ring of this worker gives no event to the readiness queue during its next wait.
    pub(super) fn disarm(&self) -> io::Result<()> {
        if let Some((queue, lane)) = &self.ready {
            // Ordering: `Relaxed`: only this worker sets it, and the holder of the seat clears it only
            // after the one event of this ring, which disarmed it too.
            let armed = &queue.armed[*lane as usize];
            if armed.load(Ordering::Relaxed) {
                queue.set_ring(self.queue.number(), *lane, DISARMED)?;
                armed.store(false, Ordering::Relaxed);
            }
        }
        Ok(())
    }

    /// The place of the socket `fd` in the readiness queue of the pool of this worker, if it has one
    /// with room.
    pub(super) fn add_socket(&self, fd: RawFd) -> Option<Registration> {
        self.ready
            .as_ref()
            .filter(|_| self.control.is_none())
            .and_then(|(queue, _)| ReadyQueue::add(queue, fd))
    }
}

// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(not(loom))]
mod tests {
    use core::num::NonZeroU64;
    use core::task::{Context, Poll};
    use core::time::Duration;
    use std::os::fd::AsRawFd as _;
    use std::os::unix::net::UnixStream;

    use super::{Events, ReadyQueue, Registration};
    use crate::capacity::Budget;
    use crate::sync::Arc;
    use crate::wait::tests::counter;

    /// Whether a receive of the stream calls its socket now.
    fn calls(stream: &Registration, cx: &Context<'_>) -> bool {
        matches!(stream.poll_readable(cx), Poll::Ready(Ok(())))
    }

    /// A worker takes the event of a stream, and that stream closes before the worker publishes the
    /// event. The next stream has its slot. The event changes nothing for that stream: its receive
    /// gets no wake, and it does not see the end of the closed stream.
    #[test]
    fn an_event_of_a_closed_stream_changes_nothing_for_the_next_stream_of_its_slot() {
        let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
        let charge = budget.reserve(ReadyQueue::size(1)).unwrap();
        let queue = Arc::new(ReadyQueue::new(1, 1, charge).unwrap());
        let (count, waker) = counter();
        let cx = Context::from_waker(&waker);

        let (socket, peer) = UnixStream::pair().unwrap();
        let closed = ReadyQueue::add(&queue, socket.as_raw_fd()).unwrap();
        drop(peer);
        let mut events = Events::new();
        assert!(!queue.take(0, Some(Duration::ZERO), &mut events, 1).unwrap());
        assert_eq!(events.count(), 1, "the end of the peer gives an event");
        closed.remove(None);
        drop(socket);

        let (socket, _peer) = UnixStream::pair().unwrap();
        let next = ReadyQueue::add(&queue, socket.as_raw_fd()).unwrap();
        assert!(calls(&next, &cx), "the first receive of a stream calls its socket");
        assert!(!calls(&next, &cx), "the second one waits for an event");
        queue.publish(&mut events);
        assert_eq!(count.get(), 0, "the event of the closed stream woke the next one");
        next.received(false);
        assert!(!calls(&next, &cx), "the next stream has the end of the closed one");
    }
}
