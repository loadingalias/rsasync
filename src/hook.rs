//! The instrumentation hook: a consumer, such as a tracing or a telemetry library, takes the events
//! of the runtime at its own boundaries, and makes its own spans and metrics from them.
//!
//! The feature `hook` selects it. Without the feature, the crate has no hook code and no field for
//! it. With it, an event costs one load of the installed hook, and with a hook one call of
//! [`Hook::event`] on the thread of the event. The runtime does not allocate, lock, or wait for an
//! event, and no event carries the bytes of an operation.
//!
//! [`install`] gives the process its one hook, as `log::set_logger` does: each runtime, each owner,
//! and each driver of the process then reports to it.
//!
//! ```
//! use std::sync::atomic::{AtomicU64, Ordering};
//!
//! use rsasync::hook::{self, Event, Hook};
//!
//! /// Counts the polls of each process, with no allocation and no lock.
//! struct Polls(AtomicU64);
//!
//! impl Hook for Polls {
//!     fn event(&self, event: Event) {
//!         if let Event::Poll { .. } = event {
//!             self.0.fetch_add(1, Ordering::Relaxed);
//!         }
//!     }
//! }
//!
//! static POLLS: Polls = Polls(AtomicU64::new(0));
//! hook::install(&POLLS)?;
//! # Ok::<(), hook::Installed>(())
//! ```

use core::cell::Cell;
use core::fmt;
use core::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

use crate::driver::OperationId;
use crate::runtime::WorkerId;
use crate::time::Instant;

/// The consumer of the events of the runtime.
pub trait Hook: Sync {
    /// Takes `event` on the thread where it comes, inside the runtime, on the path that it
    /// observes. So it must not block, and it should not allocate. A panic of it ends here: the
    /// runtime continues.
    fn event(&self, event: Event);
}

/// An event of the runtime. Each one comes on the thread where it happens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// A spawn.
    Spawn {
        /// The new task.
        task: TaskId,
        /// The task whose poll spawned it, or `None` for code that no task runs.
        parent: Option<TaskId>,
    },
    /// A poll starts.
    Poll {
        /// The polled task.
        task: TaskId,
        /// This thread, if it is a worker of a runtime.
        worker: Option<WorkerId>,
    },
    /// The poll of a task ended.
    Polled {
        /// The polled task.
        task: TaskId,
    },
    /// A wake. A waker that outlived its task can give it after the end of the task.
    Wake {
        /// The woken task.
        task: TaskId,
        /// This thread, if it is a worker of a runtime.
        worker: Option<WorkerId>,
    },
    /// A movable task moved from the worker that polled it last, or that its spawn selected, to
    /// this worker, which polls it next.
    Transfer {
        /// The moved task.
        task: TaskId,
        /// This worker.
        worker: WorkerId,
    },
    /// A task ended.
    End {
        /// The task.
        task: TaskId,
        /// How it ended.
        end: Ended,
    },
    /// An operation started at its home, the driver of this thread.
    Submit {
        /// The operation.
        operation: OperationId,
    },
    /// The terminal event of an operation at its home: the kernel uses its resources and buffers
    /// no more.
    Complete {
        /// The operation.
        operation: OperationId,
    },
    /// A timer entered its storage.
    Arm {
        /// The timer.
        timer: TimerId,
        /// Its deadline.
        deadline: Instant,
    },
    /// A turn of the storage of a timer reached its deadline.
    Fire {
        /// The timer.
        timer: TimerId,
    },
    /// A timer that did not fire dropped.
    Cancel {
        /// The timer.
        timer: TimerId,
    },
    /// A runtime started: each of its workers is ready.
    Started,
    /// A runtime stops: its shutdown or its drop started.
    Stopping,
    /// A runtime stopped: each of its threads ended.
    Stopped,
}

/// How a task ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// The future gave its output.
    Completed,
    /// A cancel dropped the future.
    Cancelled,
    /// A poll or the drop of the future panicked.
    Panicked,
}

/// The identity of a task: no two tasks of the process have one identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId {
    /// The owner of a local task, or the pool of a movable task ([`home`]).
    pub(crate) home: u64,
    pub(crate) slot: u32,
    pub(crate) generation: u64,
}

/// The identity of a timer while it is in its storage. A timer that entered after the end of
/// another one can have its identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimerId {
    /// The storage of the timer ([`home`]).
    pub(crate) home: u64,
    pub(crate) index: u32,
}

/// [`install`] found a hook of the process. Nothing changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Installed;

impl fmt::Display for Installed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the process has a hook")
    }
}

impl core::error::Error for Installed {}

/// The hook of the process.
static HOOK: OnceLock<&'static dyn Hook> = OnceLock::new();

/// Gives the process its hook. Install it before the first runtime or driver starts: an event
/// before the install goes to no hook.
///
/// # Errors
///
/// [`Installed`] when the process has a hook.
pub fn install(hook: &'static dyn Hook) -> Result<(), Installed> {
    HOOK.set(hook).map_err(|_| Installed)
}

std::thread_local! {
    /// The task that this thread polls, the parent of a spawn in its poll.
    static TASK: Cell<Option<TaskId>> = const { Cell::new(None) };
    /// The worker that this thread is.
    static WORKER: Cell<Option<WorkerId>> = const { Cell::new(None) };
}

/// Gives `event` to the hook of the process, if it has one. The runtime can be between two steps of its state, so a
/// panic of the hook ends here.
#[inline]
pub(crate) fn emit(event: Event) {
    if let Some(hook) = HOOK.get() {
        crate::task::contain(|| hook.event(event));
    }
}

/// A new number for an owner, a pool, or a timer storage: the home of the identities in it.
pub(crate) fn home() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    // Ordering: `Relaxed`: only the count matters. At one home each nanosecond, the count needs
    // 584 years to wrap.
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// This thread is `worker` of a runtime.
pub(crate) fn set_worker(worker: WorkerId) {
    WORKER.with(|cell| cell.set(Some(worker)));
}

/// The worker that this thread is, if it is one.
pub(crate) fn worker() -> Option<WorkerId> {
    WORKER.with(Cell::get)
}

/// A spawn of `task` on this thread.
pub(crate) fn spawn(task: TaskId) {
    emit(Event::Spawn {
        task,
        parent: TASK.with(Cell::get),
    });
}

/// The poll of `task` starts. Gives the task of the poll that it runs in, for [`polled`].
pub(crate) fn poll(task: TaskId) -> Option<TaskId> {
    emit(Event::Poll { task, worker: worker() });
    TASK.with(|cell| cell.replace(Some(task)))
}

/// The poll of `task` ended, in the poll of `outer`.
pub(crate) fn polled(task: TaskId, outer: Option<TaskId>) {
    TASK.with(|cell| cell.set(outer));
    emit(Event::Polled { task });
}

/// A wake of `task` on this thread.
pub(crate) fn wake(task: TaskId) {
    emit(Event::Wake { task, worker: worker() });
}

/// The poll of a movable `task` on this worker starts, and the task `moved` from another worker.
#[cfg(movable_io)]
pub(crate) fn transfer(task: TaskId, moved: bool) {
    if moved && let Some(worker) = worker() {
        emit(Event::Transfer { task, worker });
    }
}

/// `task` ended.
pub(crate) fn end(task: TaskId, end: Ended) {
    emit(Event::End { task, end });
}

// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(movable_io)]
#[cfg(test)]
mod tests;
