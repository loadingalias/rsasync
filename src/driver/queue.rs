//! The submission and completion queues of a driver: an io_uring ring, or the [`Queues`] of a backend
//! with no ring of the kernel. That backend is the epoll poller on Linux, the kqueue poller on macOS,
//! and the completion port on Windows. It takes the entries of a ring and posts the completions that
//! a ring posts for them.

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::io;
#[cfg(unix)]
use std::os::fd::BorrowedFd;
use std::time::Instant;

#[cfg(target_os = "windows")]
use super::iocp::{Port as Soft, Token};
#[cfg(unix)]
use super::poller::{Poller as Soft, Token};
use super::{ECANCELED, out_of_memory};
use crate::blocking::Waiter;
use crate::memory::room;
#[cfg(linux_kernel)]
use crate::uring::Ring;
use crate::uring::{BufferRing, Cqe, Group, Sqe, sys};

/// How long an owner with ready work runs with no look for events. A look of a poller or a port is a call of the kernel,
/// and a ring needs none.
const LOOK: Duration = Duration::from_micros(10);

/// The queues of the backend of a driver.
#[derive(Debug)]
pub(crate) enum Queue {
    #[cfg(linux_kernel)]
    Ring(Ring),
    /// The poller on Unix, and the port on Windows.
    Soft(Soft),
}

/// The queues of a poller or a port.
pub(super) struct Queues {
    /// The pushed entries, with their resources, which the next submit takes.
    pub(super) pushed: VecDeque<(Sqe, Option<Token>)>,
    pub(super) entries: u32,
    /// The free slots of the entries in flight: at the start, each one.
    pub(super) free: Vec<u32>,
    pub(super) completions: VecDeque<Cqe>,
    /// The buffers of the selecting receives.
    pub(super) group: Option<Group>,
    /// The jobs of the blocking service that run file entries, and the waker of the driver.
    jobs: Vec<(u64, Waiter<i32>)>,
    waker: Option<Waker>,
    /// The last wait filled its array of events, so events can remain.
    pub(super) full: bool,
    /// When the owner first ran with no look for events after the last look.
    pub(super) ran: Option<Instant>,
}

impl Queues {
    /// Queues of `entries` entries, rounded up to a power of two as a ring does, with slots for
    /// `completions` entries in flight, room for `jobs` file jobs, and room for the completions of `events` events
    /// that have no entry.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for too many entries, or `OutOfMemory`.
    pub(super) fn new(entries: u32, completions: u32, jobs: u32, events: usize) -> io::Result<Self> {
        let entries = entries.checked_next_power_of_two().ok_or(io::ErrorKind::InvalidInput)?;
        let completions = completions.max(entries);
        let mut free = room(completions as usize).map_err(out_of_memory)?;
        free.extend((0..completions).rev());
        Ok(Self {
            pushed: VecDeque::from(room(entries as usize).map_err(out_of_memory)?),
            entries,
            free,
            completions: VecDeque::from(room((completions + jobs) as usize + events).map_err(out_of_memory)?),
            group: None,
            jobs: room(jobs as usize).map_err(out_of_memory)?,
            waker: None,
            full: false,
            ran: None,
        })
    }

    /// Copies `entry` of the resource `token` to the submission queue, unless it is full. The next
    /// submit takes it.
    pub(super) fn push(&mut self, entry: &Sqe, token: Option<Token>) -> Result<(), ()> {
        if self.unsubmitted() >= self.entries {
            return Err(());
        }
        self.pushed.push_back((*entry, token));
        Ok(())
    }

    pub(super) fn unsubmitted(&self) -> u32 {
        u32::try_from(self.pushed.len()).unwrap_or(u32::MAX)
    }

    /// Whether an owner with ready work must look for events now.
    pub(super) fn due(&mut self) -> bool {
        // A replay has its own time, and it stands still while work is ready.
        #[cfg(replay_io)]
        if crate::replay::now().is_some() {
            return true;
        }
        let now = Instant::now();
        now.duration_since(*self.ran.get_or_insert(now)) >= LOOK
    }

    /// The number of ready completions.
    pub(super) fn ready_len(&self) -> u32 {
        u32::try_from(self.completions.len()).unwrap_or(u32::MAX)
    }

    /// Takes the next chain, and gives its first slot. `add` gets each entry with its slot, its
    /// resource, and the slot of the entry after it. A chain stays when its last entry is not pushed
    /// yet or when it has no room in flight.
    ///
    /// An entry posts at most one completion, and a zero-copy send keeps its slot for its second
    /// one, the notice. That one and the file jobs together use at most one more place for each
    /// operation, so the completion queue keeps its bound.
    pub(super) fn take(&mut self, mut add: impl FnMut(u32, Sqe, Option<Token>, Option<u32>)) -> Option<u32> {
        let links = self
            .pushed
            .iter()
            .position(|(sqe, _)| sqe.flags & sys::IOSQE_IO_LINK == 0)?;
        let head = *self.free.last()?;
        if self.free.len() <= links + self.completions.len() {
            return None;
        }
        for left in (0..=links).rev() {
            let (index, (sqe, token)) = (self.free.pop()?, self.pushed.pop_front()?);
            add(index, sqe, token, self.free.last().copied().filter(|_| left > 0));
        }
        Some(head)
    }

    /// Takes the waiter of a job that runs the file entry of `user_data` on the blocking service.
    /// `waker` wakes the driver when the job returns, and the backend then posts its completion.
    pub(super) fn add_job(&mut self, user_data: u64, waiter: Waiter<i32>, waker: &Waker) {
        if self.waker.is_none() {
            self.waker = Some(waker.clone());
        }
        // The list has room for each operation, and each one has at most one job.
        self.jobs.push((user_data, waiter));
    }

    /// Polls the job of each file entry, and posts the completion of each one that returned.
    pub(super) fn poll_jobs(&mut self) {
        let Some(waker) = self.waker.as_ref() else {
            return;
        };
        let cx = Context::from_waker(waker);
        let mut index = 0;
        while let Some((user_data, waiter)) = self.jobs.get_mut(index) {
            match waiter.poll(&cx) {
                Poll::Ready(result) => {
                    let user_data = *user_data;
                    self.jobs.swap_remove(index);
                    self.completions.push_back(Cqe {
                        user_data,
                        res: result.unwrap_or(-ECANCELED),
                        flags: 0,
                    });
                }
                Poll::Pending => index += 1,
            }
        }
    }
}

// Not derived: the queues are arrays of the size of the limits of the driver.
impl core::fmt::Debug for Queues {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Queues")
            .field("entries", &self.entries)
            .field("unsubmitted", &self.pushed.len())
            .field("free", &self.free.len())
            .field("completions", &self.completions.len())
            .field("jobs", &self.jobs.len())
            .finish_non_exhaustive()
    }
}

/// The ready completions of a backend, in order.
pub(crate) enum Completions<'a> {
    #[cfg(linux_kernel)]
    Ring(crate::uring::Completions<'a>),
    /// Each completion leaves the queue as the iterator gives it, so one that it does not give stays
    /// for the next take.
    Soft(&'a mut VecDeque<Cqe>),
}

#[cfg(linux_kernel)]
impl Completions<'_> {
    /// Gives `f` the user data of each of the next `count` ready completions of a ring at most,
    /// with no take. The other backends give none: no completion of theirs names a record.
    pub(crate) fn ahead(&self, count: u32, f: impl FnMut(u64)) {
        if let Self::Ring(completions) = self {
            completions.ahead(count, f);
        }
    }
}

impl Iterator for Completions<'_> {
    type Item = Cqe;

    fn next(&mut self) -> Option<Cqe> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(completions) => completions.next(),
            Self::Soft(completions) => completions.pop_front(),
        }
    }
}

impl Queue {
    /// Copies `entry` to the submission queue. `token` gives its resource, which only a poller and a
    /// port need.
    ///
    /// # Safety
    ///
    /// The contract of [`Ring::push`].
    #[expect(unsafe_code, reason = "the backend uses the memory that the entry names")]
    #[inline(always)]
    pub(crate) unsafe fn push(&mut self, entry: Sqe, token: impl FnOnce() -> Option<Token>) -> Result<(), ()> {
        match self {
            // SAFETY: the caller's contract.
            #[cfg(linux_kernel)]
            Self::Ring(ring) => unsafe { ring.push(entry) }.map_err(drop),
            // The call takes a copy, so the entry for a ring stays in registers.
            Self::Soft(soft) => soft.queues.push(&{ entry }, token()),
        }
    }

    /// Takes the pushed entries, and returns when `wait` completions are ready, or for the poller
    /// also when a wake came. Gives the number of entries that the backend took.
    pub(crate) fn submit(&mut self, wait: u32) -> io::Result<u32> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.submit(wait),
            Self::Soft(soft) => soft.submit(wait),
        }
    }

    /// Submits as [`Queue::submit`] does, and waits at most until `until`. The end of the time is
    /// no error. Each backend reads the time that is left at each entry of its wait, so a wait that
    /// ends early and starts again does not start the time again.
    #[inline]
    pub(crate) fn submit_until(&mut self, wait: u32, until: crate::clock::Until) -> io::Result<u32> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.submit_until(wait, until),
            Self::Soft(soft) => soft.submit_until(wait, until),
        }
    }

    /// Whether a submit has work with no entry to submit. The poller and the port always look for
    /// events.
    pub(crate) fn needs_enter(&self) -> bool {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.needs_enter(),
            Self::Soft(_) => true,
        }
    }

    /// Whether work remains for the next turn with no entry to submit: deferred work of the
    /// kernel, or events that the last wait of the poller or the port did not take. The turn took
    /// `_completed` completions and cleared the wake descriptor.
    pub(crate) fn more(&mut self, _completed: u32) -> bool {
        match self {
            // The kernel adds deferred work before it sets the flag. When the owner runs the work
            // between the two, the flag stays with no work, and no entry clears it. So after a turn
            // with no completion, the kernel must answer: a wait with no time runs all the work, or
            // gives a completion. Work that comes later signals the wake descriptor.
            #[cfg(linux_kernel)]
            Self::Ring(ring) => {
                ring.needs_enter()
                    && (_completed > 0
                        || ring.submit_timeout(1, core::time::Duration::ZERO).is_err()
                        || ring.ready_len() > 0)
            }
            Self::Soft(soft) => soft.queues.full,
        }
    }

    pub(crate) fn entries(&self) -> u32 {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.entries(),
            Self::Soft(soft) => soft.queues.entries,
        }
    }

    pub(crate) fn room(&self) -> u32 {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.room(),
            Self::Soft(soft) => soft.queues.entries.saturating_sub(soft.queues.unsubmitted()),
        }
    }

    pub(crate) fn unsubmitted(&self) -> u32 {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.unsubmitted(),
            Self::Soft(soft) => soft.queues.unsubmitted(),
        }
    }

    pub(crate) fn ready(&self) -> bool {
        self.ready_len() > 0
    }

    /// The number of ready completions.
    #[inline]
    pub(crate) fn ready_len(&self) -> u32 {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.ready_len(),
            Self::Soft(soft) => soft.queues.ready_len(),
        }
    }

    /// The buffers of the selecting receives of a poller. The kernel holds those of a ring.
    #[cfg(all(local_io, unix))]
    pub(super) const fn group(&mut self) -> Option<&mut Group> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(_) => None,
            Self::Soft(soft) => soft.queues.group.as_mut(),
        }
    }

    /// The readiness of the resource of `token` in a poller.
    #[cfg(all(local_io, unix))]
    #[inline]
    pub(super) fn readiness(&mut self, token: Token) -> Option<&mut super::poller::Readiness> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(_) => None,
            Self::Soft(soft) => Some(soft.readiness(token)),
        }
    }

    pub(crate) fn completions(&mut self) -> Completions<'_> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => Completions::Ring(ring.completions()),
            Self::Soft(soft) => Completions::Soft(&mut soft.queues.completions),
        }
    }

    /// The descriptor that a host reactor waits for: the wake descriptor of a ring, which the
    /// kernel signals, or the epoll descriptor.
    #[cfg(linux_kernel)]
    pub(crate) fn readable<'a>(&'a self, wake: BorrowedFd<'a>) -> BorrowedFd<'a> {
        match self {
            Self::Ring(_) => wake,
            Self::Soft(poller) => poller.fd(),
        }
    }

    /// The descriptor that a host reactor waits for: the kqueue.
    #[cfg(target_vendor = "apple")]
    pub(crate) fn readable(&self) -> BorrowedFd<'_> {
        let Self::Soft(poller) = self;
        poller.fd()
    }

    /// The number of the descriptor of the backend, which is readable while it holds an event or a
    /// completion of the kernel: the ring, or the selector.
    #[cfg(all(movable_io, unix))]
    pub(crate) fn number(&self) -> std::os::fd::RawFd {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.fd(),
            Self::Soft(poller) => std::os::fd::AsRawFd::as_raw_fd(&poller.fd()),
        }
    }

    /// Whether the backend is an io_uring ring.
    #[cfg(local_io)]
    pub(crate) const fn is_ring(&self) -> bool {
        cfg_select! {
            linux_kernel => matches!(self, Self::Ring(_)),
            _ => false,
        }
    }

    /// Registers a buffer ring of `entries` entries as the buffer group `group`.
    pub(crate) fn provide(&mut self, entries: u16, group: u16) -> io::Result<BufferRing> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => BufferRing::register(ring, entries, group),
            Self::Soft(soft) => {
                let buffers = BufferRing::unregistered(entries, group)?;
                soft.queues.group = Some(Group::new(buffers.base(), entries));
                Ok(buffers)
            }
        }
    }

    /// Ends the buffer ring of [`Queue::provide`] and frees its memory. A failure leaves the ring
    /// registered, and its memory leaks.
    pub(crate) fn release(&mut self, buffers: BufferRing) -> io::Result<()> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => buffers.unregister(ring),
            Self::Soft(soft) => {
                soft.queues.group = None;
                buffers.free();
                Ok(())
            }
        }
    }

    /// The ring, for a call that changes none of its queues, such as a registration.
    #[cfg(linux_kernel)]
    pub(crate) const fn as_ring(&self) -> Option<&Ring> {
        match self {
            Self::Ring(ring) => Some(ring),
            Self::Soft(_) => None,
        }
    }

    /// Whether the wake descriptor needs its clear: a poller only after it saw the wake.
    #[cfg(unix)]
    pub(crate) fn take_woken(&mut self) -> bool {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(_) => true,
            Self::Soft(poller) => poller.take_woken(),
        }
    }

    /// The ring, for the parts of the driver and the tests that only io_uring has.
    #[cfg(linux_kernel)]
    pub(crate) fn ring(&mut self) -> Option<&mut Ring> {
        match self {
            Self::Ring(ring) => Some(ring),
            Self::Soft(_) => None,
        }
    }

    /// The port.
    #[cfg(target_os = "windows")]
    pub(crate) fn port(&mut self) -> &mut Soft {
        let Self::Soft(port) = self;
        port
    }

    /// The queues of a poller or a port.
    pub(super) fn soft(&mut self) -> Option<&mut Queues> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(_) => None,
            Self::Soft(soft) => Some(&mut soft.queues),
        }
    }
}
