//! The named risks: an operation that runs alone on a movable file runs beside another operation of
//! the file, and a change of the gate that lets an operation pass wakes no home that waits for it
//! (R541). An operation touches the data of its file while it is in the gate: it writes when it
//! runs alone, and it reads when it runs shared, so loom reports two operations that overlap as a
//! data race. After the join, an operation that waits polls again only when a wake reached it.

use alloc::sync::Arc as StdArc;
use core::num::NonZeroU64;
use core::task::{Context, Poll, Waker};

use super::{Gate, Phase, ROOM};
use crate::capacity::Budget;
use crate::driver::Reason;
use crate::sync::{Arc, UnsafeCell};
use crate::wait::tests::{Count, counter};

/// Checks `f` in each thread order within a preemption bound of 3.
fn model(f: impl Fn() + Sync + Send + 'static) {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(f);
}

/// A movable file: its gate, the data that its operations touch, and the budget of its waiters.
struct File {
    gate: Gate,
    data: UnsafeCell<u32>,
    budget: Budget,
}

/// An operation of the file at its home, which runs alone or shared.
struct Operation {
    alone: bool,
    phase: Phase,
    count: StdArc<Count>,
    waker: Waker,
    /// The wakes that reached the waker before the last poll.
    seen: usize,
    ended: bool,
}

impl Operation {
    fn new(alone: bool) -> Self {
        let (count, waker) = counter();
        Self {
            alone,
            phase: Phase::Out,
            count,
            waker,
            seen: 0,
            ended: false,
        }
    }

    /// Polls the operation: it passes the gate, touches the data of the file, and leaves the gate.
    /// Or else it waits.
    fn poll(&mut self, file: &File) {
        self.seen = self.count.get();
        let room = || file.budget.reserve(ROOM as u64).map_err(|_| Reason::Budget);
        let cx = Context::from_waker(&self.waker);
        match file.gate.poll_enter(&mut self.phase, self.alone, &cx, room) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(reason)) => panic!("the gate refused the wait: {reason:?}"),
            Poll::Pending => return,
        }
        touch(file, self.alone);
        file.gate.exit(self.phase);
        self.phase = Phase::Out;
        self.ended = true;
    }
}

/// Writes the data of the file for an operation that runs alone, and reads it for a shared one.
#[expect(unsafe_code, reason = "loom checks that no operation overlaps one that runs alone")]
fn touch(file: &File, alone: bool) {
    if alone {
        // SAFETY: the gate keeps each other operation of the file out while this one runs alone.
        file.data.with_mut(|data| unsafe { *data += 1 });
    } else {
        // SAFETY: the gate keeps an operation that runs alone out while this one runs shared.
        let _data = file.data.with(|data| unsafe { *data });
    }
}

/// Runs an operation that runs alone when `first` holds, else a shared one, on another thread,
/// and the operation of `second` on this thread, with one poll each. After the join, each round
/// polls each operation that waits and that a wake reached, and one of them ends in each round.
fn race(first: bool, second: bool) {
    model(move || {
        let file = Arc::new(File {
            gate: Gate::new(),
            data: UnsafeCell::new(0),
            budget: Budget::new(NonZeroU64::new(1 << 12).unwrap()),
        });
        let other = {
            let file = Arc::clone(&file);
            loom::thread::spawn(move || {
                let mut operation = Operation::new(first);
                operation.poll(&file);
                operation
            })
        };
        let mut operation = Operation::new(second);
        operation.poll(&file);
        let mut operations = [other.join().unwrap(), operation];
        for _ in 0..operations.len() {
            for operation in &mut operations {
                if !operation.ended && operation.count.get() > operation.seen {
                    operation.poll(&file);
                }
            }
        }
        assert!(
            operations.iter().all(|operation| operation.ended),
            "an operation waits, and no wake reached it"
        );
    });
}

#[test]
fn an_operation_that_runs_alone_never_runs_beside_a_shared_one_and_the_one_that_waits_wakes() {
    race(false, true);
}

#[test]
fn two_operations_that_run_alone_never_run_at_one_time_and_the_one_that_waits_wakes() {
    race(true, true);
}
