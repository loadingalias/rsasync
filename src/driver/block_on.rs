//! The loop of a program that waits for one future at a time, and its waker.

use core::mem::DropGuard;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::io;

use super::{Driver, Shared};
use crate::memory::{Arc, Wake};

/// The waker of the future of [`Driver::block_on`]. A wake outside the wait, such as that of a
/// completion that a turn takes, makes no system call.
impl Wake for Shared {
    fn wake(&self) {
        // Not the method of the trait.
        Self::wake(self);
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
        let mut driver = DropGuard::new(self, |driver| {
            driver.shared.sleep.open(|| driver.shared.signal());
        });
        loop {
            // The poll sees what happened before each wake that this change takes.
            driver.shared.sleep.run();
            if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return Ok(output);
            }
            driver.turn_around(|driver| {
                let until = cfg_select! {
                    linux_kernel => driver.drain_until(),
                    _ => None,
                };
                driver.wait_in(until).map(|_| ())
            })?;
        }
    }
}
