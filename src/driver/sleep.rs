//! Whether the thread of a driver waits in its queue, so that only a wake that finds a wait makes a system call.
//!
//! A wake first records its work, such as a task in a list, and then it changes the state. The owner of a driver
//! changes the state before each wait and after it, and then it looks at that work. Each change is a
//! read-modify-write, so the second of two changes reads the first one and sees what came before it. Thus no wake is
//! lost.

#[cfg(all(test, loom))]
mod explore;

use crate::sync::atomic::{AtomicU8, Ordering};

/// A loop of the caller or a host turns the driver, so each wake writes the wake descriptor.
const OPEN: u8 = 0;
/// The owner of the driver runs, and it looks at its work before it waits.
const RUNS: u8 = 1;
/// The owner waits in the queue of the driver, so the first wake writes the wake descriptor.
const WAITS: u8 = 2;
/// A bit of each state: a wake came since the last change of the owner, so its next wait returns at once.
const WOKEN: u8 = 4;

/// The state of the thread of a driver.
pub(super) struct Sleep(AtomicU8);

impl Sleep {
    pub(super) fn new() -> Self {
        Self(AtomicU8::new(OPEN))
    }

    /// The driver has an owner, which runs. It then looks at its work before each wait.
    pub(super) fn run(&self) {
        self.change(RUNS);
    }

    /// The driver has no owner from now on. A wake that came since the last change ends the next wait, with `write`.
    pub(super) fn open(&self, write: impl FnOnce()) {
        if self.change(OPEN) & WOKEN != 0 {
            write();
        }
    }

    /// Starts a wait. Gives `false` when a wake of the owner came since the last change: the owner then looks at its
    /// work again. The thread calls [`Sleep::end`] after the wait, and also in place of it.
    pub(super) fn start(&self) -> bool {
        !self.is_owned() || self.change(WAITS) & WOKEN == 0
    }

    /// Ends a wait: an owner runs again.
    pub(super) fn end(&self) {
        if self.is_owned() {
            self.run();
        }
    }

    fn is_owned(&self) -> bool {
        // Ordering: `Relaxed`: a wake of another thread changes only the bit of `WOKEN`.
        self.0.load(Ordering::Relaxed) & !WOKEN != OPEN
    }

    fn change(&self, state: u8) -> u8 {
        // Ordering: `Acquire` reads the release of each wake before this change, so the owner sees its work.
        self.0.swap(state, Ordering::Acquire)
    }

    /// Ends the wait of the thread, or its next one, with `write`, which writes the wake descriptor.
    pub(super) fn wake(&self, write: impl FnOnce()) {
        // Ordering: `Release` publishes the work of the wake to the owner.
        let state = self.0.fetch_or(WOKEN, Ordering::Release);
        if state & !WOKEN == OPEN || state == WAITS {
            write();
        }
    }
}
