//! The gate of a movable file on macOS and Windows (R541). A preallocation there is more than one
//! call (`file::Op::Alone`), so it runs alone on its file: it starts when each other operation of
//! the file ended, at each home, and each later operation waits until it ends. Each operation
//! passes the gate at its home before its submission or its job, and leaves it at its terminal
//! event. An operation that waits stays at its home, and the gate wakes that home when the
//! operation can pass. So no call refuses, and no thread waits.
//!
//! One word holds the count of the operations that passed shared, and [`ALONE`] for the operation
//! that runs alone or claimed the gate to run alone. Each change of the word is a read-modify-write,
//! so the changes have one total order, and each one reads the latest value. A shared operation
//! adds itself and reads the mark in one change, and an operation that runs alone sets the mark and
//! reads the count in one change, so of two that race, the second sees the first. A claimed mark
//! holds back each later shared operation, so the count only falls until the operation that runs
//! alone passes.
//!
//! An operation that waits registers the waker of its home, one for each home, and then looks
//! again. A change that can let a waiter pass takes the wakers after it: the exit of the operation
//! that runs alone, and the exit of the last shared operation under a claimed mark. The
//! registration and the take hold the lock of the list, so one of them comes first. A take after
//! the registration wakes the waiter. A registration after the take comes after the change, so
//! the look again sees the change. So no wake is lost.

use alloc::vec::Vec;
use core::mem;
use core::task::{Context, Poll, Waker};

use super::super::Reason;
use crate::capacity::Permit;
use crate::sync::Mutex;
use crate::sync::atomic::{AtomicU64, Ordering};

#[cfg(all(test, loom))]
mod explore;

/// The mark of the operation that runs alone or claimed the gate. Each operation of the file holds
/// an operation slot of a driver of the runtime until it leaves, so the count stays far below it.
const ALONE: u64 = 1 << 63;

/// The memory of one waiter of a gate, which its home charges to the budget of the runtime.
pub(super) const ROOM: usize = size_of::<(Waker, Permit)>();

/// The gate of a movable file.
pub(crate) struct Gate {
    /// The count of the operations that passed shared, and [`ALONE`].
    word: AtomicU64,
    /// The waker of each home with an operation that waits, at most one for each home, with the
    /// charge of its memory.
    waiters: Mutex<Vec<(Waker, Permit)>>,
}

/// Where an operation of a movable file is in the gate of the file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Phase {
    /// The operation did not pass, and it holds no mark.
    #[default]
    Out,
    /// The operation passed shared, and the count holds it.
    Shared,
    /// The operation runs alone and set the mark, which holds back each later operation. An
    /// operation that passed shared before the mark still runs.
    Claimed,
    /// The operation runs alone, and no other operation of the file runs.
    Alone,
}

impl Gate {
    pub(crate) fn new() -> Self {
        Self {
            word: AtomicU64::new(0),
            waiters: Mutex::new(Vec::new()),
        }
    }

    /// Passes the gate with the operation of `phase`, which runs alone when `alone` holds. Else the
    /// waker of `cx` waits for a change that can let it pass. `room` charges the memory of that
    /// waker. Gives the refusal of `room`, or [`Reason::Allocation`] when the allocator refuses the
    /// memory. The operation then ends, and its exit clears a mark that it claimed.
    pub(crate) fn poll_enter(
        &self,
        phase: &mut Phase,
        alone: bool,
        cx: &Context<'_>,
        room: impl FnOnce() -> Result<Permit, Reason>,
    ) -> Poll<Result<(), Reason>> {
        if self.pass(phase, alone) {
            return Poll::Ready(Ok(()));
        }
        let waiter = match room() {
            Ok(charge) => (cx.waker().clone(), charge),
            Err(reason) => return Poll::Ready(Err(reason)),
        };
        // A waker of a home that waits already, and a refused one, drop after the lock.
        let (unused, refused) = {
            let mut waiters = self.waiters.lock();
            if waiters.iter().any(|(waker, _)| waker.will_wake(&waiter.0)) {
                (Some(waiter), false)
            } else if waiters.try_reserve_exact(1).is_err() {
                (Some(waiter), true)
            } else {
                waiters.push(waiter);
                (None, false)
            }
        };
        drop(unused);
        if refused {
            return Poll::Ready(Err(Reason::Allocation));
        }
        if self.pass(phase, alone) {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }

    /// Passes the gate when it lets the operation of `phase` pass, or when the operation passed.
    fn pass(&self, phase: &mut Phase, alone: bool) -> bool {
        if matches!(phase, Phase::Shared | Phase::Alone) {
            return true;
        }
        // Ordering: `AcqRel` for each change, so that an operation that passes reads each change of
        // the operations that left before it. The look of a shared operation only decides whether
        // it tries: its change reads the latest mark.
        if alone {
            let before = self.word.fetch_or(ALONE, Ordering::AcqRel);
            if *phase == Phase::Out {
                if before & ALONE != 0 {
                    // Another operation runs alone.
                    return false;
                }
                *phase = Phase::Claimed;
            }
            if before & !ALONE == 0 {
                *phase = Phase::Alone;
            }
            return *phase == Phase::Alone;
        }
        if self.word.load(Ordering::Acquire) & ALONE != 0 {
            return false;
        }
        if self.word.fetch_add(1, Ordering::AcqRel) & ALONE == 0 {
            *phase = Phase::Shared;
            return true;
        }
        // An operation that runs alone claimed the gate after the look, and it can wait for this
        // count.
        if self.word.fetch_sub(1, Ordering::AcqRel) == ALONE | 1 {
            self.wake();
        }
        false
    }

    /// The operation of `phase` leaves the gate, at its terminal event or at an end before its
    /// start, and wakes each home that waits when the exit can let an operation pass.
    pub(crate) fn exit(&self, phase: Phase) {
        // Ordering: `AcqRel`, as in `pass`.
        let wake = match phase {
            Phase::Out => false,
            Phase::Shared => self.word.fetch_sub(1, Ordering::AcqRel) == ALONE | 1,
            Phase::Claimed | Phase::Alone => {
                self.word.fetch_and(!ALONE, Ordering::AcqRel);
                true
            }
        };
        if wake {
            self.wake();
        }
    }

    /// Wakes each home that waits, after the lock, and ends the charges of their memory.
    fn wake(&self) {
        let waiters = mem::take(&mut *self.waiters.lock());
        for (waker, _charge) in waiters {
            waker.wake();
        }
    }
}
