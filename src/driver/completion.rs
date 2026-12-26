//! The future of one driver operation.

use core::mem;
use core::task::{Context, Poll, ready};

use crate::completion::Gone;
use crate::sync::Arc;
use crate::table::{Cause, OpId, Request};

use super::{Consumer, DriverId, Held, OperationId, Shared};

/// What a consumer that drops before it takes the result asks of the home.
#[derive(Debug, Clone, Copy)]
enum OnDrop {
    /// Nothing more: the operation runs on, such as a send.
    Finish,
    /// A wake: the job of a spawn runs on, and the home closes the pipe ends that nobody took.
    Wake,
    /// A cancel for this cause.
    Cancel(Cause),
}

/// The future of one operation: it gives the result and the resources after the terminal event.
/// It can move to another thread while the home stays driven, and it wakes the waker of its latest
/// poll.
#[derive(Debug)]
pub(crate) struct Completion {
    op: OpId,
    state: State,
}

/// What a [`Completion`] keeps of the home of its operation.
#[derive(Debug)]
enum State {
    /// Before this consumer takes the result: the state of the home, and what a drop of this consumer
    /// asks for with its end of interest.
    Waits(Arc<Shared>, OnDrop),
    /// After it: the identity of the driver.
    Took(DriverId),
}

impl Completion {
    #[inline(always)]
    pub(super) fn new(shared: Arc<Shared>, op: OpId, cancel_on_drop: bool) -> Self {
        let on_drop = if cancel_on_drop {
            OnDrop::Cancel(Cause::Consumer)
        } else {
            OnDrop::Finish
        };
        Self {
            op,
            state: State::Waits(shared, on_drop),
        }
    }

    /// The same future, whose drop also wakes the home.
    pub(super) const fn wake_on_drop(mut self) -> Self {
        if let State::Waits(_, on_drop) = &mut self.state {
            *on_drop = OnDrop::Wake;
        }
        self
    }

    /// The identity of the operation and its driver.
    pub(super) fn id(&self) -> OperationId {
        let driver = match &self.state {
            State::Waits(shared, _) => shared.driver,
            State::Took(driver) => *driver,
        };
        OperationId { driver, op: self.op }
    }

    /// The drop of this consumer closes its direction, so it cancels also a send.
    #[cfg(movable_io)]
    pub(super) const fn close_on_drop(&mut self) {
        if let State::Waits(_, on_drop) = &mut self.state {
            *on_drop = OnDrop::Cancel(Cause::Close);
        }
    }

    /// This consumer took the result: gives the state of the home.
    #[inline(always)]
    fn took(&mut self) -> Option<Arc<Shared>> {
        let took = State::Took(self.id().driver);
        match mem::replace(&mut self.state, took) {
            State::Waits(shared, _) => Some(shared),
            State::Took(_) => None,
        }
    }

    /// Asks the home to cancel the operation, for `cause`. The consumer keeps its interest, and
    /// later takes the result.
    pub(super) fn cancel(&self, cause: Cause) {
        if let State::Waits(shared, _) = &self.state {
            shared.requests.post(self.op, Request::Cancel(cause));
            shared.wake();
        }
    }

    /// Makes the output from the result and the resources in their slot when they are ready, before
    /// the home can use the slot again, and otherwise registers the waker of `cx`. It has no poll
    /// budget: the driver of a later operation of the direction takes the result of an operation
    /// with it, outside the poll of a task.
    pub(super) fn take_with<T>(
        &mut self,
        cx: &Context<'_>,
        take: impl FnOnce(i32, &mut Held, &Arc<Shared>) -> T,
    ) -> Poll<Result<T, Gone>> {
        let State::Waits(shared, _) = &self.state else {
            return Poll::Ready(Err(Gone));
        };
        let Some(entry) = shared.entries.get(self.op.index() as usize) else {
            return Poll::Ready(Err(Gone));
        };
        let output = ready!(entry.poll_take(cx, self.op, |result, held| take(result, held, shared)));
        if let Some(shared) = self.took() {
            end_taken(shared, self.op);
        }
        Poll::Ready(output)
    }

    /// The poll of the future of the operation by `consumer`, which the tag of the operation names:
    /// [`take_with`](Self::take_with), with the poll budget of the task. A home operation polls
    /// through its driver. With no driver of the home on this thread, outside a turn, it gives
    /// [`Gone`]: the context is refused, and the drop of the future ends the interest.
    #[inline(always)]
    pub(super) fn poll_with<T>(
        &mut self,
        consumer: Consumer,
        cx: &mut Context<'_>,
        take: impl FnOnce(i32, &mut Held, &Arc<Shared>) -> T,
    ) -> Poll<Result<T, Gone>> {
        assert!(
            matches!(self.state, State::Waits(..)),
            "an `Operation` was polled after it gave `Ready`"
        );
        crate::coop::poll(cx, |cx| match consumer {
            Consumer::Any => self.take_with(cx, take),
            #[cfg(local_io)]
            Consumer::Home => crate::task::with_driver_task(cx.waker(), take, |driver, polled, take| {
                self.poll_home(driver, polled, take)
            })
            .unwrap_or(Poll::Ready(Err(Gone))),
        })
    }

    /// The poll of a home operation with the driver of this thread: `take` makes the output from
    /// the result and the resources in their slot, or the driver keeps the waiter of `polled`.
    #[cfg(local_io)]
    #[inline(always)]
    pub(crate) fn poll_home<T>(
        &mut self,
        driver: &mut super::Driver,
        polled: crate::task::Polled<'_, '_>,
        take: impl FnOnce(i32, &mut Held, &Arc<Shared>) -> T,
    ) -> Poll<Result<T, Gone>> {
        let State::Waits(shared, _) = &self.state else {
            return Poll::Ready(Err(Gone));
        };
        let mut taken = ready!(driver.poll_home(shared, self.op, polled))?;
        let result = taken.result;
        let held = taken.place.held().as_mut();
        let output = held.map(|held| take(result, held, shared)).ok_or(Gone);
        // The resources that the consumer left drop before the slot frees.
        drop(taken);
        driver.free_taken(self.op);
        driver.spare = self.took();
        Poll::Ready(output)
    }
}

impl Drop for Completion {
    #[inline]
    fn drop(&mut self) {
        if let State::Waits(shared, on_drop) = &self.state {
            forgo(shared, self.op, *on_drop);
        }
    }
}

/// The consumer of the operation `id` ends its interest before it took the result, and asks for
/// `on_drop`.
fn forgo(shared: &Arc<Shared>, id: OpId, on_drop: OnDrop) {
    let cancel = match on_drop {
        OnDrop::Cancel(cause) => Some(cause),
        OnDrop::Finish | OnDrop::Wake => None,
    };
    // The waiter of a home operation is at its driver, which the end of interest clears.
    if let Some(entry) = shared.entries.get(id.index() as usize) {
        entry.cancel_wait();
    }
    // On the thread of the home, outside a turn, the driver ends the interest now, and the cancel
    // needs no wake.
    #[cfg(local_io)]
    if crate::task::with_driver(id, |driver, id| driver.forgo_now(shared, id, cancel)) == Ok(true) {
        return;
    }
    // The home can finish cancellation and park as soon as it sees the wake.
    shared.requests.end_interest(id, cancel);
    if !matches!(on_drop, OnDrop::Finish) {
        shared.wake();
    }
}

/// Frees the slot of the operation `id`, whose result the consumer took. On the thread of the
/// home, outside a turn, the driver frees it now, so the next operation of its direction does not
/// look at it. Else the home frees it at its next turn, and needs no wake for that.
fn end_taken(shared: Arc<Shared>, id: OpId) {
    #[cfg(local_io)]
    let shared = match crate::task::with_driver(shared, |driver, shared| driver.end_taken(shared, id)) {
        Ok(Ok(())) => return,
        Ok(Err(shared)) | Err(shared) => shared,
    };
    shared.requests.post(id, Request::EndInterest);
}
