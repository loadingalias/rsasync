//! The poll budget of a task: the number of leaves that become ready in one poll of the task.
//!
//! A leaf is a future that waits for the runtime or for a shared value, and for no other future: an
//! I/O completion, a channel send or receive, a permit acquisition, or a timer. Each leaf of this
//! crate and of rsasync polls through [`poll`]. An owner of rsasync gives each poll of a task, and of
//! its root future, a budget with `with_budget`, of the feature `poll-budget`. Each leaf that becomes
//! ready spends one unit, or more with [`spend`]. When no unit is left, the next leaf wakes its task and
//! gives `Pending` once, with no poll of its state, so the owner polls its other ready tasks first. Thus a
//! task that loops on leaves that are always ready yields its thread.
//!
//! A leaf that gives `Pending` spends nothing. Outside a poll of an owner, and in a build with no
//! feature `poll-budget`, a leaf has no budget. Code that uses no leaf is never stopped: the owner
//! cannot preempt a poll.
//!
//! The budget changes no shared state, so a build with `--cfg loom` has none: the threads of loom
//! share the thread-local values of `std`.

use core::task::{Context, Poll};

#[cfg(all(feature = "poll-budget", not(loom)))]
std::thread_local! {
    /// The units that the poll of the task on this thread has left, or `None` outside a poll of
    /// an owner.
    static LEFT: core::cell::Cell<Option<u32>> = const { core::cell::Cell::new(None) };
}

/// Polls a leaf with `poll`, if its task has a unit of its budget left. A leaf that becomes ready
/// spends one unit. With no unit left, it wakes the task and gives `Pending`.
#[inline]
pub fn poll<T>(cx: &mut Context<'_>, poll: impl FnOnce(&mut Context<'_>) -> Poll<T>) -> Poll<T> {
    #[cfg(all(feature = "poll-budget", not(loom)))]
    if LEFT.get() == Some(0) {
        cx.waker().wake_by_ref();
        return Poll::Pending;
    }
    let polled = poll(cx);
    #[cfg(all(feature = "poll-budget", not(loom)))]
    if polled.is_ready() {
        spend(1);
    }
    polled
}

/// Spends `units` units of the budget of this poll, for a leaf that costs more than one. Outside a poll with a budget, it
/// changes nothing.
#[inline]
pub fn spend(units: u32) {
    cfg_select! {
        all(feature = "poll-budget", not(loom)) => {
            LEFT.with(|left| left.update(|left| left.map(|left| left.saturating_sub(units))));
        }
        _ => {
            let _ = units;
        }
    }
}

/// The units that this poll has left, or `None` when it has no budget.
#[inline]
pub fn left() -> Option<u32> {
    cfg_select! {
        all(feature = "poll-budget", not(loom)) => LEFT.get(),
        _ => None,
    }
}

/// Calls `f`, which polls a task, with a budget of `units` for the leaves that it polls. Then it
/// restores the budget before it. Gives the output of `f`, or the payload of its panic.
#[cfg(feature = "poll-budget")]
#[inline(always)]
#[cfg_attr(
    loom,
    expect(unused_variables, reason = "a build with loom has no budget (module docs)")
)]
pub fn with_budget<R>(units: u32, f: impl FnOnce() -> R) -> std::thread::Result<R> {
    #[cfg(not(loom))]
    let before = LEFT.replace(Some(units));
    let output = std::panic::catch_unwind(core::panic::AssertUnwindSafe(f));
    #[cfg(not(loom))]
    LEFT.set(before);
    output
}
