//! The readiness queue that the workers of a movable pool share on Linux and macOS: one selector, epoll or
//! kqueue, with the sockets of the pool, and with the ring, or the poller, of each worker.
//!
//! # Sockets
//!
//! The first receive of a socket on a worker of the pool adds it, edge-triggered. The data
//! of its events names a slot of a fixed table and the generation of that slot. The slot holds the
//! [`Mark`] that the events change and that the receive waits for. The last holder removes the socket
//! from epoll, advances the generation and closes the descriptor. On kqueue the close removes the socket.
//! A worker can still hold an earlier event. The mark checks the generation, so that event cannot wake
//! the next socket of the slot.
//!
//! # The seat
//!
//! Only the worker that holds the seat of the pool reads the queue (`task::pool`). It frees the seat
//! before it publishes its events, because a publication wakes tasks.
//!
//! # The ring of the worker that waits
//!
//! The worker that waits in the queue waits for its own ring too, whose descriptor is in the queue
//! with a one-shot, level-triggered registration. A worker arms it at its wait, and it stays
//! armed until its event comes. A worker that waits in its own ring disarms it first, so its wake
//! does not wake the worker that waits in the queue. Only the worker of the ring and the holder of
//! the seat change `armed`, and the holder clears it before it frees the seat. So the flag of a
//! worker that takes the seat is exact.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::mem::DropGuard;
use core::task::{Context, Poll, ready};
use core::time::Duration;
use std::io;
use std::os::fd::RawFd;

#[cfg(linux_kernel)]
use super::FILE_WAIT;
use super::poller::{LEAVES, Shared, SharedEvent as Event};
use super::{Config, Driver, out_of_memory, retryable};
use crate::capacity::Permit;
use crate::clock::Until;
use crate::completion::Gone;
use crate::memory::{Groups, items, room};
use crate::sync::atomic::{AtomicBool, Ordering};
use crate::sync::{Arc, Mutex};
use crate::wait::Mark;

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
        self.list[..self.count as usize].iter().map(|event| {
            let (data, events) = event.parts();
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
    selector: Shared,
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
    /// The error of the new selector, or `OutOfMemory`.
    pub(crate) fn new(sockets: u32, lanes: u32, charge: Permit) -> io::Result<Self> {
        assert!(sockets <= LANE, "a slot fits in the bits below `LANE`");
        Ok(Self {
            selector: Shared::new()?,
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
            this.selector.add(fd, data).is_ok()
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

    /// Takes at most `limit` of the events that wait, or waits for them until `until`, at most for `most`, and for
    /// the ring `ring` of `lane`. The caller holds the seat. Gives whether that ring had an event.
    fn take(
        &self,
        lane: u32,
        ring: Option<RawFd>,
        until: Option<Until>,
        most: Option<Duration>,
        events: &mut Events,
        limit: u32,
    ) -> io::Result<bool> {
        events.count = 0;
        // Ordering: `Relaxed`: the caller holds the seat.
        let arm = ring.filter(|_| !self.armed[lane as usize].swap(true, Ordering::Relaxed));
        let arm = arm.map(|ring| (ring, u64::from(LANE | lane)));
        events.count = (self.selector).wait(arm, until, most, &mut events.list[..limit as usize])?;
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
                mark.publish(generation, events & LEAVES != 0);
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
    /// after an end or urgent data ([`LEAVES`]): the next receive then calls at once.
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

    /// Frees the slot before the descriptor closes. An epoll scan can hold the last file reference
    /// until its next event. Remove the socket while we still hold a reference, so the peer never
    /// needs another event for its end of stream.
    pub(super) fn remove(self, #[cfg(linux_kernel)] fd: RawFd) {
        #[cfg(linux_kernel)]
        self.queue.selector.remove(fd);
        self.mark().renew();
        self.queue.free.lock().0.push(self.slot);
    }
}

opaque!(impl ReadyQueue);

impl Driver {
    /// Adds the ring, or the poller, of this driver to `queue`, as worker `lane` of its pool. The
    /// receives of movable sockets on this driver then wait in the queue.
    pub(crate) fn join(&mut self, queue: Arc<ReadyQueue>, lane: u32) -> io::Result<()> {
        queue.selector.join(self.queue.number(), u64::from(LANE | lane))?;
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
            queue.take(*lane, None, None, Some(Duration::ZERO), events, limit)?;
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
        let ring = self.queue.is_ring();
        let mut waits = self.starts_wait()?;
        if waits && (self.queue.unsubmitted() > 0 || ring && self.queue.needs_enter()) {
            waits = match self.queue.submit(0) {
                Ok(_) => self.queue.unsubmitted() == 0,
                Err(error) if retryable(&error) => false,
                Err(error) => return Err(error),
            };
        }
        #[cfg(linux_kernel)]
        let files = waits && self.file_limit.watches(self.resources.file_operations);
        let bound = cfg_select! {
            linux_kernel => (files && self.file_limit.applies()).then_some(FILE_WAIT),
            _ => None,
        };
        let Some((queue, lane)) = &self.ready else {
            return Ok(());
        };
        loop {
            waits &= !self.queue.ready();
            let most = if waits { bound } else { Some(Duration::ZERO) };
            #[cfg(linux_kernel)]
            let start = if files { self.file_limit.start() } else { None };
            let taken = queue.take(*lane, waits.then(|| self.queue.number()), until, most, events, limit);
            #[cfg(linux_kernel)]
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
            if !waits || events.count > 0 || bound.is_none() || until.is_some_and(|until| until.remaining().is_zero()) {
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
                (queue.selector).disarm(self.queue.number(), u64::from(LANE | lane))?;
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

    /// A second descriptor holds the file as an epoll scan can. The queue must lose its watch
    /// before the last reference to the file goes away.
    #[cfg(linux_kernel)]
    #[test]
    fn a_socket_leaves_epoll_even_when_a_scan_keeps_its_file_alive() {
        let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
        let charge = budget.reserve(ReadyQueue::size(1)).unwrap();
        let queue = Arc::new(ReadyQueue::new(1, 1, charge).unwrap());
        let (socket, peer) = UnixStream::pair().unwrap();
        let watch = ReadyQueue::add(&queue, socket.as_raw_fd()).unwrap();
        let held = socket.try_clone().unwrap();
        watch.remove(socket.as_raw_fd());
        drop(socket);
        drop(peer);
        let mut events = Events::new();
        queue.take(0, None, None, Some(Duration::ZERO), &mut events, 1).unwrap();
        assert_eq!(events.count(), 0, "epoll still watches the file after close");
        drop(held);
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
        assert!(!queue.take(0, None, None, Some(Duration::ZERO), &mut events, 1).unwrap());
        assert_eq!(events.count(), 1, "the end of the peer gives an event");
        closed.remove(
            #[cfg(linux_kernel)]
            socket.as_raw_fd(),
        );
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
