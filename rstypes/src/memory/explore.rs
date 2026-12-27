//! The named risk: the last pointer drops a value before it sees each use by the other threads, or two threads
//! drop it.

use loom::sync::Arc as Drops;

use super::Arc;
use crate::sync::UnsafeCell;
use crate::sync::atomic::{AtomicU64, Ordering};

/// A value that one thread changes, and whose drop reads the change.
struct Changed {
    value: UnsafeCell<u32>,
    drops: Drops<AtomicU64>,
}

#[expect(unsafe_code, reason = "loom reports two accesses to the cell that race")]
// SAFETY: one thread changes the cell, and only the drop of the last pointer reads it.
unsafe impl Sync for Changed {}

impl Drop for Changed {
    #[expect(unsafe_code, reason = "the drop has the value alone")]
    fn drop(&mut self) {
        // SAFETY: no other pointer is left.
        self.value.with_mut(|value| assert_eq!(unsafe { *value }, 1));
        self.drops.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn the_last_pointer_drops_the_value_after_each_use() {
    loom::model(|| {
        let drops = Drops::new(AtomicU64::new(0));
        let first = Arc::new(Changed {
            value: UnsafeCell::new(0),
            drops: Drops::clone(&drops),
        });
        let second = Arc::clone(&first);
        let third = Arc::clone(&second);
        #[expect(unsafe_code, reason = "loom reports two accesses to the cell that race")]
        let writer = loom::thread::spawn(move || {
            // SAFETY: no other thread uses the cell before the last drop.
            first.value.with_mut(|value| unsafe { *value = 1 });
        });
        let other = loom::thread::spawn(move || drop(second));
        drop(third);
        writer.join().unwrap();
        other.join().unwrap();
        assert_eq!(drops.load(Ordering::Relaxed), 1);
    });
}
