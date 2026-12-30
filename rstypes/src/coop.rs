//! The terms of a poll: what the owner of a task gives to one poll of it, and what the leaves of that poll tell the owner.
//!
//! A leaf is a future that waits for the runtime or for another task, and for no other future. An I/O completion, a
//! signal, and a timer wait for the runtime, and they poll through [`poll`]. A channel send or receive, an event, and a
//! permit acquisition wait for another task, and they poll through [`meet`], or through [`take`] when other receivers want
//! the same values. An owner of rsasync gives the terms of each poll of a task, and of its root future, with `with`, of
//! the feature `poll-budget`. Outside such a poll, and in a build with no such feature, a leaf has no terms.
//!
//! # The budget
//!
//! Each leaf that becomes ready spends one unit, or more with [`spend`]. When no unit is left, the next leaf wakes its
//! task and gives `Pending` once, with no poll of its state, so the owner polls its other ready tasks first. Thus a
//! task that loops on leaves that are always ready yields its thread. A leaf that gives `Pending` spends nothing. Code
//! that uses no leaf is never stopped: the owner cannot preempt a poll.
//!
//! # The work
//!
//! The work of a task is its time between two leaves that wait for another task, or the longest one of some such parts of a
//! poll. The time in such a leaf is no work: it grows when the other task runs on another CPU. A leaf of the runtime calls
//! the system, which is work, so a poll with one tells nothing.
//!
//! From the work of the task, and of the task that woke it last, the owner tells the leaves its pace ([`Pace`]):
//!
//! - With little work, one poll takes many values, so a sender wakes few receivers.
//! - With some microseconds of work, a wait, its wake, and the poll after it take longer than the change that the task
//!   waits for. So its leaf can look again ([`look`]). It then takes no lock, and nobody wakes it. The owner counts the
//!   looks that found nothing, so a long wait costs few of them.
//! - With more work, one value is enough for a poll while few are left, so the other receivers take the next ones
//!   ([`take`]).
//!
//! The terms change no shared state, so a build with `--cfg loom` has none: the threads of loom share the thread-local
//! values of `std`.

#[cfg(all(feature = "poll-budget", not(loom)))]
use core::cell::Cell;
use core::task::{Context, Poll};
#[cfg(feature = "poll-budget")]
use {core::time::Duration, std::time::Instant};

/// The looks in a row that find nothing, after which a task waits.
#[cfg(feature = "poll-budget")]
pub const LOOKS: u8 = 32;

/// What an owner gives to one poll of a task. After the poll, it holds what the poll left.
#[cfg(feature = "poll-budget")]
#[derive(Debug, Clone, Copy)]
pub struct Terms {
    /// The units of the budget.
    pub units: u32,
    /// What the owner knows of the work.
    pub pace: Pace,
    /// The measure of the work.
    pub work: Work,
}

#[cfg(feature = "poll-budget")]
impl Terms {
    /// A budget of `units`, with no look and no measure.
    #[must_use]
    pub const fn new(units: u32) -> Self {
        Self {
            units,
            pace: Pace::Unknown,
            work: Work::Unknown,
        }
    }
}

/// What an owner knows of the work of a task, and of the task that woke it last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pace {
    /// Nothing that helps a leaf.
    Unknown,
    /// Both have little work, so one poll takes many values.
    Brief,
    /// One of them works for longer than a look takes. The leaves can look again `left` times. `found`: a leaf became
    /// ready after such a look.
    Looks { left: u8, found: bool },
    /// One value brings enough work for a poll. `full`: a leaf of this poll was ready.
    Long { full: bool },
}

/// The measure of the work of a task in one poll.
#[cfg(feature = "poll-budget")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Work {
    /// The owner wants no measure, or a leaf of the runtime was in the poll.
    Unknown,
    /// The longest part up to now, and how many can follow. The next one starts at the end of the next leaf.
    Took(Duration, u8),
    /// The same during a part, which started then.
    Since(Instant, Duration, u8),
}

/// The terms of the poll on a thread. With one thread-local value for each of them, a yield took 1.12 times the time,
/// because the CPU looks for each one. One cell for all of them is slower too: the CPU waits when it loads a cell after a
/// store to a part of it.
#[cfg(all(feature = "poll-budget", not(loom)))]
struct Now {
    /// The units, or `None` outside a poll of an owner.
    units: Cell<Option<u32>>,
    /// The leaves have more to do than to spend their units, as the next two values tell. Most polls need one look at it.
    told: Cell<bool>,
    pace: Cell<Pace>,
    work: Cell<Work>,
}

#[cfg(all(feature = "poll-budget", not(loom)))]
std::thread_local! {
    static NOW: Now = const {
        Now {
            units: Cell::new(None),
            told: Cell::new(false),
            pace: Cell::new(Pace::Unknown),
            work: Cell::new(Work::Unknown),
        }
    };
}

/// Polls a leaf that waits for the runtime with `leaf`, if its task has a unit of its budget left. A leaf that becomes
/// ready spends one unit. With no unit left, it wakes the task and gives `Pending`.
#[inline]
pub fn poll<T>(cx: &mut Context<'_>, leaf: impl FnOnce(&mut Context<'_>) -> Poll<T>) -> Poll<T> {
    #[cfg(all(feature = "poll-budget", not(loom)))]
    NOW.with(|now| now.work.set(Work::Unknown));
    poll_within_budget(cx, leaf)
}

/// Polls a leaf that waits for another task, as [`poll`] does.
#[inline]
pub fn meet<T>(cx: &mut Context<'_>, leaf: impl FnOnce(&mut Context<'_>) -> Poll<T>) -> Poll<T> {
    #[cfg(all(feature = "poll-budget", not(loom)))]
    if NOW.with(|now| now.told.get()) {
        NOW.with(start_leaf);
    }
    let polled = poll_within_budget(cx, leaf);
    #[cfg(all(feature = "poll-budget", not(loom)))]
    if polled.is_ready() && NOW.with(|now| now.told.get()) {
        NOW.with(end_leaf);
    }
    polled
}

/// Ends the measure of the work at the start of a leaf.
#[cfg(all(feature = "poll-budget", not(loom)))]
#[cold]
fn start_leaf(now: &Now) {
    if let Work::Since(start, longest, more) = now.work.get() {
        now.work.set(Work::Took(longest.max(start.elapsed()), more));
    }
}

/// Starts the next part of the work at the end of a leaf that became ready, and keeps in the pace that it did.
#[cfg(all(feature = "poll-budget", not(loom)))]
#[cold]
fn end_leaf(now: &Now) {
    if let Work::Took(longest, more @ 1..) = now.work.get() {
        now.work.set(Work::Since(Instant::now(), longest, more - 1));
    }
    match now.pace.get() {
        Pace::Looks { left: ..LOOKS, .. } => now.pace.set(Pace::Looks {
            left: LOOKS,
            found: true,
        }),
        Pace::Long { .. } => now.pace.set(Pace::Long { full: true }),
        _ => {}
    }
}

/// Polls a receive that takes a value which other receivers want too, as [`meet`] does. When one value brings enough work
/// for a poll, a leaf of this poll was ready, and `few` values are left, it wakes the task and gives `Pending`: another
/// receiver can take the next value.
#[inline]
#[cfg_attr(
    any(not(feature = "poll-budget"), loom),
    expect(unused_variables, reason = "a build with no terms never asks `few`")
)]
pub fn take<T>(
    cx: &mut Context<'_>,
    few: impl FnOnce() -> bool,
    receive: impl FnOnce(&mut Context<'_>) -> Poll<T>,
) -> Poll<T> {
    #[cfg(all(feature = "poll-budget", not(loom)))]
    if NOW.with(|now| now.told.get()) && pace() == (Pace::Long { full: true }) && few() {
        NOW.with(start_leaf);
        cx.waker().wake_by_ref();
        return Poll::Pending;
    }
    meet(cx, receive)
}

#[inline]
fn poll_within_budget<T>(cx: &mut Context<'_>, leaf: impl FnOnce(&mut Context<'_>) -> Poll<T>) -> Poll<T> {
    if left() == Some(0) {
        cx.waker().wake_by_ref();
        return Poll::Pending;
    }
    let polled = leaf(cx);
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
            NOW.with(|now| now.units.update(|left| left.map(|left| left.saturating_sub(units))));
        }
        _ => {
            let _ = units;
        }
    }
}

/// The units that this poll has left, or `None` when it has no budget.
#[inline]
#[must_use]
pub fn left() -> Option<u32> {
    cfg_select! {
        all(feature = "poll-budget", not(loom)) => NOW.with(|now| now.units.get()),
        _ => None,
    }
}

/// Whether a leaf of [`meet`] that would wait can look again. The looks count as `count` of those that the task has left.
#[inline]
#[must_use]
pub fn look(count: u8) -> bool {
    cfg_select! {
        all(feature = "poll-budget", not(loom)) => NOW.with(|now| {
            let Pace::Looks {
                left: left @ 1..,
                found,
            } = now.pace.get()
            else {
                return false;
            };
            now.pace.set(Pace::Looks {
                left: left.saturating_sub(count),
                found,
            });
            true
        }),
        _ => {
            let _ = count;
            false
        }
    }
}

/// What the owner of this poll knows of the work of its task.
#[inline]
#[must_use]
pub fn pace() -> Pace {
    cfg_select! {
        all(feature = "poll-budget", not(loom)) => NOW.with(|now| now.pace.get()),
        _ => Pace::Unknown,
    }
}

/// Calls `f`, which polls a task, with `terms` for the leaves that it polls. Then `terms` has what they left, and the
/// terms before the call are back. Gives the output of `f`, or the payload of its panic.
#[cfg(feature = "poll-budget")]
#[inline(always)]
#[cfg_attr(
    loom,
    expect(unused_variables, reason = "a build with loom has no terms (module docs)")
)]
pub fn with<R>(terms: &mut Terms, f: impl FnOnce() -> R) -> std::thread::Result<R> {
    let call = || std::panic::catch_unwind(core::panic::AssertUnwindSafe(f));
    cfg_select! {
        loom => call(),
        _ => NOW.with(|now| {
            let before = (now.units.get(), now.told.get(), now.pace.get());
            let measures = terms.work != Work::Unknown;
            now.units.set(Some(terms.units));
            now.told.set(
                matches!(terms.work, Work::Took(_, 1..))
                    || matches!(terms.pace, Pace::Looks { .. } | Pace::Long { .. }),
            );
            now.pace.set(terms.pace);
            if measures {
                now.work.set(terms.work);
            }
            let output = call();
            terms.units = now.units.get().unwrap_or(0);
            terms.pace = now.pace.get();
            if measures {
                terms.work = now.work.replace(Work::Unknown);
            }
            now.units.set(before.0);
            now.told.set(before.1);
            now.pace.set(before.2);
            output
        }),
    }
}
