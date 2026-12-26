//! A cell whose value one caller makes, while each other caller waits for it.
//!
//! [`OnceCell::get_or_init`] runs its initializer when the cell is empty and no other caller runs one.
//! The other callers wait, and get the same value. When the initializer gives an error or panics, or its
//! call drops, the next caller runs its own initializer.
//!
//! ```
//! use core::num::ParseIntError;
//! use core::pin::pin;
//! use core::task::{Context, Poll, Waker};
//!
//! use rsasync::once::OnceCell;
//!
//! static LIMIT: OnceCell<u32> = OnceCell::new();
//!
//! async fn limit(setting: &str) -> Result<&'static u32, ParseIntError> {
//!     LIMIT.get_or_try_init(async || setting.parse()).await
//! }
//!
//! let mut cx = Context::from_waker(Waker::noop());
//! let mut read = |setting| pin!(limit(setting)).poll(&mut cx);
//! // An error leaves the cell empty, so the next call tries again.
//! assert!(matches!(read("many"), Poll::Ready(Err(_))));
//! assert_eq!(read("64"), Poll::Ready(Ok(&64)));
//! // The cell has its value, so the initializer does not run.
//! assert_eq!(read("0"), Poll::Ready(Ok(&64)));
//! ```

use core::mem::DropGuard;
use std::sync::OnceLock;

use crate::event::Event;

/// A cell whose value one caller makes, while each other caller waits for it. Share it with a reference,
/// an `Arc`, or a `static`.
#[derive(Debug)]
pub struct OnceCell<T> {
    value: OnceLock<T>,
    /// Its permit is the turn to make the value.
    turn: Event,
}

impl<T> OnceCell<T> {
    crate::sync::const_fn! {
        /// Makes an empty cell, for example for a `static`. It allocates nothing.
        #[must_use]
        pub fn new() -> Self {
            Self { value: OnceLock::new(), turn: Event::with(true) }
        }
    }

    /// The value, if the cell has one. It does not wait.
    #[must_use]
    pub fn get(&self) -> Option<&T> {
        self.value.get()
    }

    /// Gives the value. When the cell is empty, `init` makes the value, or the call waits for the caller
    /// that makes it. An `init` that waits for its own cell waits for ever.
    pub async fn get_or_init(&self, init: impl AsyncFnOnce() -> T) -> &T {
        let Ok(value) = self.get_or_try_init(async || Ok::<_, !>(init().await)).await;
        value
    }

    /// As [`OnceCell::get_or_init`], for an `init` that can fail.
    ///
    /// # Errors
    ///
    /// The error of `init`. The cell then stays empty, and the next caller runs its own `init`.
    pub async fn get_or_try_init<E>(&self, init: impl AsyncFnOnce() -> Result<T, E>) -> Result<&T, E> {
        if let Some(value) = self.get() {
            return Ok(value);
        }
        self.turn.wait().await;
        // The turn goes to the next caller, also after an error, a panic, or a drop of this call.
        let _turn = DropGuard::new(&self.turn, Event::notify_one);
        if let Some(value) = self.get() {
            return Ok(value);
        }
        let value = init().await?;
        let value = self.value.get_or_init(|| value);
        // Each waiter gets the value now, and not after the turn of each waiter before it.
        self.turn.notify_all();
        Ok(value)
    }
}

impl<T> Default for OnceCell<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, loom))]
mod explore;
