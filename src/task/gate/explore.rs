//! The named risk: a harvest uses the value while its owner uses it, also while the owner
//! withdraws the value before its end (R537).

use loom::cell::UnsafeCell;

use super::Gate;
use crate::sync::Arc;

/// Adds one to the value in `cell`.
#[expect(unsafe_code, reason = "loom checks that no other thread uses the cell meanwhile")]
fn bump(cell: &UnsafeCell<u32>) {
    // SAFETY: the gate gives this thread the one use of the cell, which loom checks.
    cell.with_mut(|value| unsafe { *value += 1 });
}

/// The owner uses the value, withdraws it, and then uses it once more, as its teardown does. A
/// harvest on another thread runs meanwhile. Loom fails on a use of the cell by two threads with no
/// order between them.
#[test]
fn a_harvest_never_uses_the_value_while_its_owner_uses_it_or_after_its_withdrawal() {
    let mut model = loom::model::Builder::new();
    // The full search takes 50 seconds of CPU time. With 3 preemptions, the test still finds each
    // missing barrier and each weaker order of the gate.
    model.preemption_bound = Some(3);
    model.check(|| {
        let gate = Arc::new(Gate::new());
        let cell = Arc::new(UnsafeCell::new(0_u32));
        gate.publish(Arc::as_ptr(&cell).cast_mut());
        let harvester = {
            let (gate, cell) = (Arc::clone(&gate), Arc::clone(&cell));
            loom::thread::spawn(move || {
                let _harvested = gate.harvest(|cell| bump(cell));
                drop(cell);
            })
        };
        gate.enter();
        bump(&cell);
        gate.leave();
        gate.publish(core::ptr::null_mut());
        gate.enter();
        gate.leave();
        bump(&cell);
        harvester.join().unwrap();
    });
}
