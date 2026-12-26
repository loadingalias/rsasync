//! The refusal of a call that takes a value.

use core::error::Error;
use core::fmt;
use core::sync::SyncView;

/// A refused call: the reason, and the value that the caller gave, which it gets back.
///
/// Each module names it with its own reason: `task::SpawnRefused` for a future, `driver::Refused` for
/// the buffer or the resource of an operation, and `blocking::Refused` for a job.
///
/// It is `Sync` for each value, so `?` turns the refusal of a `Send` value into a
/// `Box<dyn Error + Send + Sync>`:
///
/// ```
/// # extern crate rstypes as rsasync;
/// use std::cell::Cell;
/// use std::error::Error;
/// use std::io::ErrorKind;
///
/// use rsasync::Refused;
///
/// // The `Cell` is `Send` and not `Sync`.
/// fn start(seen: Cell<u32>) -> Result<(), Box<dyn Error + Send + Sync>> {
///     Refused::err(std::io::Error::from(ErrorKind::ResourceBusy), seen)?
/// }
///
/// assert_eq!(start(Cell::new(0)).unwrap_err().to_string(), "refused: resource busy");
/// ```
pub struct Refused<T, R> {
    reason: R,
    value: SyncView<T>,
}

impl<T, R> Refused<T, R> {
    /// A refusal with `reason` that gives `value` back.
    pub const fn new(reason: R, value: T) -> Self {
        Self {
            reason,
            value: SyncView::new(value),
        }
    }

    /// The refusal as the result of its call. A spawn gives its future to this call, and to no
    /// literal of its own: in a debug build, the literal after another call holds two copies of the
    /// future in the frame of the spawn, and this call one.
    pub fn err<O>(reason: R, value: T) -> Result<O, Self> {
        Err(Self::new(reason, value))
    }

    /// Why the call was refused.
    #[must_use]
    pub fn reason(&self) -> R
    where
        R: Copy,
    {
        self.reason
    }

    /// Gives back the value of the caller.
    #[must_use]
    pub fn into_inner(self) -> T {
        self.value.into_inner()
    }

    /// The refusal with `wrap` applied to its value.
    pub fn map<U>(self, wrap: impl FnOnce(T) -> U) -> Refused<U, R> {
        Refused::new(self.reason, wrap(self.value.into_inner()))
    }
}

// Not derived: the value need not be `Debug`, and the message does not show it. So a refused send
// shows none of its bytes.
impl<T, R: fmt::Debug> fmt::Debug for Refused<T, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Refused")
            .field("reason", &self.reason)
            .finish_non_exhaustive()
    }
}

impl<T, R: fmt::Display> fmt::Display for Refused<T, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "refused: {}", self.reason)
    }
}

impl<T, R: Error> Error for Refused<T, R> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.reason.source()
    }
}
