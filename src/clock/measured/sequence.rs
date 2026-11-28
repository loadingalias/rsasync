//! A sequence lock over words that other processes share: one writer, and readers that never
//! wait for it.
//!
//! The writer makes the sequence word odd, writes, and then makes it even again. A reader copies
//! the words between two loads of the sequence word, and keeps the copy only when the two loads
//! are equal and even. A reader may map the words read-only, so it uses only `Relaxed` loads, with
//! `Acquire` fences in the place of `Acquire` loads: the std rule for read-only memory permits only
//! those ("Atomic accesses to read-only memory" in `core::sync::atomic`).

#[cfg(all(test, loom))]
mod explore;

use crate::sync::atomic::{AtomicU64, Ordering, fence};
use crate::sync::hint;

/// The copies that a reader tries before it gives up. A writer holds the lock for about a
/// microsecond, so only a writer that stopped in its write keeps a reader out this long.
const READ_TRIES: usize = 16;

/// Writes with `write` under the lock of `sequence`. Only one writer may write at a time: the
/// file lock of the model file makes this process the one writer.
pub(super) fn write(sequence: &AtomicU64, write: impl FnOnce()) {
    // A writer that stopped in its write left an odd value. The next odd value is new to each
    // reader in both cases.
    let begin = sequence.load(Ordering::Relaxed).wrapping_add(1) | 1;
    sequence.store(begin, Ordering::Relaxed);
    // The stores of `write` come after the odd value for each reader that sees one of them.
    fence(Ordering::Release);
    write();
    // A reader that sees the even value sees each store of `write`.
    sequence.store(begin.wrapping_add(1), Ordering::Release);
}

/// A copy that `copy` makes under the lock of `sequence`, or `None` when each of the
/// [`READ_TRIES`] tries meets a write.
pub(super) fn read<T>(sequence: &AtomicU64, copy: impl Fn() -> T) -> Option<T> {
    for _ in 0..READ_TRIES {
        let before = sequence.load(Ordering::Relaxed);
        // With the load before it, an `Acquire` load: the copy sees each store of the write that
        // made `before` even.
        fence(Ordering::Acquire);
        if before % 2 == 0 {
            let value = copy();
            // A load of `copy` that saw a store of a later write makes the next load see the odd
            // value of that write, or a later value.
            fence(Ordering::Acquire);
            if sequence.load(Ordering::Relaxed) == before {
                return Some(value);
            }
        }
        hint::spin_loop();
    }
    None
}
