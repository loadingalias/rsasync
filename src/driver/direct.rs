//! The kinds of receives, and the direct receive. A direct receive calls its descriptor on the thread that polls it,
//! with no operation. The receives of the local types on a poller are direct, and those of a movable socket in a
//! readiness queue (`driver::ready`).

use core::task::{Poll, Waker};
use std::io;
#[cfg(unix)]
use std::os::fd::RawFd;

#[cfg(unix)]
use super::Half;
#[cfg(unix)]
use super::Starved;
use super::home::LocalTask;
#[cfg(unix)]
use super::home::Waiter;
#[cfg(unix)]
use super::poller::{Token, Took, call};
use super::tcp::{self, ReceivedBytes};
use super::udp::{self, ReceivedFrom, SelectedFrom};
use super::{Driver, Held, Kind, Resource};
use crate::buffer::{Backing, WriteLoan};
#[cfg(unix)]
use crate::uring::Sqe;

/// A kind of receives that give `T`.
pub(crate) struct Receives<T> {
    pub(crate) kind: Kind,
    /// The output of an operation.
    pub(crate) output: fn(i32, &mut Held) -> Option<T>,
    #[cfg(unix)]
    pub(super) now: Now<T>,
}

/// The call of a direct receive, with no wait, into the loan, which it takes with the output. `None` when no data waits.
#[cfg(unix)]
type Now<T> = fn(RawFd, &mut Option<WriteLoan<Backing>>) -> Option<(T, Took)>;

impl<T> Receives<T> {
    /// The output of a direct receive that ended with `errno`, and that leaves its buffer `loan` as it was.
    pub(crate) fn failed(&self, errno: i32, loan: Option<WriteLoan<Backing>>) -> Option<T> {
        (self.output)(-errno, &mut Held::receive(loan))
    }
}

/// The receive of a stream socket into the buffer of the caller.
pub(crate) const STREAM: Receives<ReceivedBytes> = Receives {
    kind: Kind::Recv,
    output: tcp::received,
    #[cfg(unix)]
    now: |fd, loan| run(loan, |region, len| Sqe::recv(fd, region, len)),
};

/// The receive of a stream socket into a buffer of the worker.
pub(crate) const SELECTED: Receives<io::Result<Backing>> = Receives {
    kind: Kind::Selected,
    output: tcp::received_selected,
    #[cfg(unix)]
    now: |fd, loan| (STREAM.now)(fd, loan).map(|((received, buffer), took)| (received.map(|_| buffer), took)),
};

/// The receive of a pipe.
pub(crate) const PIPE: Receives<ReceivedBytes> = Receives {
    kind: Kind::Recv,
    output: tcp::received,
    #[cfg(unix)]
    now: |fd, loan| run(loan, |region, len| Sqe::read(fd, region, len)),
};

/// The receive of one datagram into the buffer of the caller.
pub(crate) const DATAGRAM: Receives<ReceivedFrom> = Receives {
    kind: Kind::RecvFrom,
    output: udp::received_datagram,
    #[cfg(unix)]
    now: |fd, loan| {
        let mut message = udp::Message::default();
        let ((received, buffer), took) = run(loan, |region, len| {
            Sqe::recv_message(fd, message.receive(region, len as usize), 0)
        })?;
        Some(((received.and_then(|len| message.received(len)), buffer), took))
    },
};

/// The receive of one datagram into a buffer of the worker.
pub(crate) const SELECTED_DATAGRAM: Receives<SelectedFrom> = Receives {
    kind: Kind::RecvSelectedFrom,
    output: udp::selected_datagram,
    #[cfg(unix)]
    now: |fd, loan| {
        let ((received, buffer), took) = (DATAGRAM.now)(fd, loan)?;
        Some((received.map(|facts| (facts, buffer)), took))
    },
};

/// Runs the receive that `entry` makes for the capacity of `loan`, with no wait.
#[cfg(unix)]
#[inline]
#[expect(
    unsafe_code,
    reason = "the kernel wrote the bytes that the result counts into the loan"
)]
fn run(
    loan: &mut Option<WriteLoan<Backing>>,
    entry: impl FnOnce(*mut u8, u32) -> Sqe,
) -> Option<(ReceivedBytes, Took)> {
    let spare = loan.as_mut()?;
    // At most `i32::MAX` bytes, so that the count fits the result of an operation.
    let capacity = i32::try_from(spare.capacity()).unwrap_or(i32::MAX).cast_unsigned();
    let received = match call(&entry(spare.as_mut_ptr(), capacity), None) {
        Err(tcp::EAGAIN) => return None,
        called => tcp::count(called.unwrap_or_else(|errno| -errno)),
    };
    let len = *received.as_ref().unwrap_or(&0);
    // SAFETY: the call named the capacity of the loan, and the kernel wrote `len` bytes at its start, at most that
    // capacity.
    unsafe { spare.set_filled(len) };
    Some(((received, loan.take()?.into_inner()), Took::of(len, capacity as usize)))
}

impl Driver {
    /// Whether the receives of the local types are direct: this driver has a poller, and nothing controls its completions.
    #[inline]
    pub(super) const fn is_direct(&self) -> bool {
        cfg!(unix) && !self.queue.is_ring() && self.control.is_none()
    }

    /// Whether the next receive of `resource` is direct: its read direction has no operation, and the result of none.
    #[inline]
    pub(crate) fn reads_direct(&mut self, resource: Resource) -> bool {
        self.is_direct() && (self.resources.get(resource)).is_some_and(|owned| owned.directions.reads_free(&self.table))
    }

    /// The port of Windows has no direct receive.
    #[cfg(not(unix))]
    pub(crate) fn poll_direct<T>(
        &mut self,
        _: Resource,
        _: &mut Option<WriteLoan<Backing>>,
        _: &Receives<T>,
        _: impl FnOnce() -> Option<LocalTask>,
        _: &Waker,
    ) -> Option<Poll<T>> {
        None
    }

    /// The poll of a direct receive of `resource` into `loan`, or into a buffer of this worker with none. While the
    /// descriptor can have data, it calls it. Else the record of the resource keeps the waiter, `task` or `waker`, which
    /// the next event wakes, or the next free buffer. Gives `None` for a resource that this driver does not own.
    #[cfg(unix)]
    pub(crate) fn poll_direct<T>(
        &mut self,
        resource: Resource,
        loan: &mut Option<WriteLoan<Backing>>,
        receives: &Receives<T>,
        task: impl FnOnce() -> Option<LocalTask>,
        waker: &Waker,
    ) -> Option<Poll<T>> {
        let owned = self.resources.get(resource)?;
        let (fd, waited, selects) = (owned.number()?, owned.directions.reading, loan.is_none());
        let token = Token {
            index: resource.index(),
            generation: resource.generation(),
        };
        // The receive keeps its place among those that wait for a buffer.
        let mut starves = waited && self.starved.contains(&Starved::Multishot(resource));
        if !starves && self.queue.readiness(token)?.readable() {
            if selects {
                *loan = self.receive_buffer(waited).map(WriteLoan::new);
            }
            if loan.is_some() {
                let called = (receives.now)(fd, loan);
                (self.queue.readiness(token)?).called(called.as_ref().map(|(_, took)| *took));
                if let Some((received, _took)) = called {
                    let owned = self.resources.get(resource)?;
                    #[cfg(linux_kernel)]
                    owned.moved(Half::Read, _took.len);
                    owned.directions.reading = false;
                    owned.directions.reader = Waiter::None;
                    return Some(Poll::Ready(received));
                }
                if selects {
                    *loan = None;
                }
            } else {
                starves = true;
                self.selected.as_mut()?.grow();
                self.resources.starve(&mut self.starved, Starved::Multishot(resource));
            }
        }
        if !starves {
            self.queue.readiness(token)?.wait(resource.record(Half::Read));
        }
        let directions = &mut self.resources.get(resource)?.directions;
        directions.reading = starves;
        directions.reader.set(task(), waker);
        Some(Poll::Pending)
    }

    /// A buffer of this worker for a direct receive: a slot of the pool, or the one of the ring of a poller, or else one
    /// that the budget pays for. The receives that wait for a buffer come first, so a receive that has not `waited` gets
    /// none while one of them waits.
    #[cfg(unix)]
    #[inline]
    pub(crate) fn receive_buffer(&mut self, waited: bool) -> Option<Backing> {
        if !waited && !self.starved.is_empty() {
            return None;
        }
        let selected = self.selected.as_mut()?;
        if let Ok(slot) = selected.pool.acquire() {
            return Some(slot);
        }
        if let Some(group) = self.queue.group()
            && let Some((_, _, bid)) = group.peek(0)
        {
            group.advance();
            return selected.take(&mut self.resources.shelf, bid);
        }
        (selected.pool).acquire_extra(|budget, amount| budget.reserve(amount).ok())
    }
}
