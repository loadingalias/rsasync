//! The loop of a program that waits for one future at a time, and its waker.

use alloc::sync::Arc;
use alloc::task::Wake;
use core::pin::pin;
use core::sync::atomic::Ordering;
use core::task::{Context, Poll, Waker};
use std::io;

use super::{Driver, Shared};

/// [`Driver::block_on`] does not wait, and its future did not wake since the last poll.
const RUNS: u8 = 0;
/// The future of [`Driver::block_on`] woke since its last poll, so the driver does not wait.
const WOKEN: u8 = 1;
/// [`Driver::block_on`] waits in the kernel, so a wake writes the wake descriptor.
const WAITS: u8 = 2;

/// The waker of the future of [`Driver::block_on`]. A wake outside the wait, such as that of a
/// completion that a turn takes, makes no system call.
impl Wake for Shared {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        // Ordering: `Release`: the next poll sees what happened before this wake.
        if self.blocked.swap(WOKEN, Ordering::Release) == WAITS {
            // Not the method of the trait: this one writes the wake descriptor.
            Self::wake(self);
        }
    }
}

impl Driver {
    /// Drives this driver until `future` gives its output: the loop of a program that waits for one
    /// future at a time, such as a tool. The future can wait for operations of this driver, and also
    /// for another thread, for example with a channel. The driver enters the kernel one time for each
    /// wait, and on Linux it applies the drain limit of its closed streams.
    ///
    /// ```
    /// use rsasync::driver::{Config, Driver, TcpOptions};
    ///
    /// let mut driver = Driver::new(Config::new())?;
    /// let bind = driver.bind("127.0.0.1:0".parse()?, TcpOptions::default())?;
    /// // The errors of the driver, of its end, and of the operation.
    /// let listener = driver.block_on(bind)???;
    /// assert_ne!(listener.local_addr().port(), 0);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// # Errors
    ///
    /// As for [`turn`](Self::turn) and [`wait`](Self::wait). `future` then drops.
    pub fn block_on<F: Future>(&mut self, future: F) -> io::Result<F::Output> {
        let waker = Waker::from(Arc::clone(&self.shared));
        let mut cx = Context::from_waker(&waker);
        let mut future = pin!(future);
        loop {
            // Ordering: `Acquire`: the poll sees what happened before each wake that this swap takes.
            self.shared.blocked.swap(RUNS, Ordering::Acquire);
            if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return Ok(output);
            }
            self.turn_around(|driver| {
                let state = &driver.shared.blocked;
                if state
                    .compare_exchange(RUNS, WAITS, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    return Ok(());
                }
                let until = cfg_select! {
                    linux_kernel => driver.drain_until(),
                    _ => None,
                };
                let waited = driver.wait_in(until);
                // The turn takes the completions next, and their wakes need no system call.
                driver.shared.blocked.swap(RUNS, Ordering::Acquire);
                waited
            })?;
        }
    }
}
