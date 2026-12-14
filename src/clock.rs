//! Clock sources: the native monotonic clock of each clock domain, and an injected clock.
//!
//! A clock gives the instants of one [`ClockDomain`]. Each domain states whether system suspend
//! advances it, so a caller selects the clock by what a deadline must measure:
//!
//! - [`Suspend::Advances`](crate::time::Suspend::Advances): the time also passes while the system is suspended. Use it for a
//!   deadline that the world sets, for example a lease or a protocol timeout.
//! - [`Suspend::Pauses`](crate::time::Suspend::Pauses): the time stops while the system is suspended. Use it for the time that
//!   the program runs, for example a retry interval.
//!
//! [`NativeClock`] reads the clock of the operating system, with the `std` feature. Its two
//! domains have the identifier [`NATIVE`]. [`RawClock`] reads the oscillator of the system, which
//! no time daemon slews, on the domain [`RAW`]. [`InjectedClock`] moves only when its owner
//! advances it, so a test controls the time. It works without `std`.
//!
//! The runtime and its driver read the time only through a clock of this module: each deadline,
//! wait, and backoff, too. So the time of a run enters it at one transition.
//!
//! ```
//! use core::time::Duration;
//!
//! use rsasync::clock::InjectedClock;
//! use rsasync::time::{ClockDomain, Instant, Suspend};
//!
//! let clock = InjectedClock::new(Instant::new(ClockDomain::new(1, Suspend::Pauses), 0));
//! let start = clock.now();
//! assert_eq!(clock.now(), start);
//! let later = clock.advance(Duration::from_millis(5))?;
//! assert_eq!(later.duration_since(start)?, Duration::from_millis(5));
//! # Ok::<(), rsasync::time::TimeError>(())
//! ```

#[cfg(feature = "std")]
mod measured;
#[cfg(feature = "std")]
mod native;
#[cfg(feature = "std")]
mod physical;
#[cfg(test)]
mod tests;

use core::fmt;
use core::time::Duration;

use crate::sync::Arc;
use crate::sync::atomic::{AtomicU64, Ordering};
use crate::time::{ClockDomain, Instant, TimeError};

#[cfg(all(feature = "ntp", any(target_os = "linux", target_os = "macos")))]
pub use measured::ChaCha20Rng;
#[cfg(feature = "std")]
pub use measured::{
    Check, Confirmation, Elapsed, Mark, MeasuredClock, OpenError, Publisher, PublisherSettings, PublisherState,
    ReplyError, SampleError,
};
#[cfg(feature = "std")]
pub use native::{NativeClock, RawClock, RawElapsed, RawMark};
#[cfg(feature = "std")]
pub use physical::PhysicalClock;

/// The identifier of the two native clock domains. They differ by their
/// [`Suspend`](crate::time::Suspend) value. An
/// injected clock uses another identifier.
pub const NATIVE: u32 = u32::MAX;

/// The identifier of the raw clock domain: the oscillator of the system. The domain has
/// [`Suspend::Pauses`](crate::time::Suspend::Pauses). `RawClock` reads it, with the `std` feature.
pub const RAW: u32 = u32::MAX - 1;

/// The domain of the raw clock, and of each [`Mark`].
#[cfg(feature = "std")]
const RAW_DOMAIN: ClockDomain = ClockDomain::new(RAW, crate::time::Suspend::Pauses);

/// The target has no native clock for the requested domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unsupported;

impl fmt::Display for Unsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the target has no native clock for this clock domain")
    }
}

impl core::error::Error for Unsupported {}

/// A clock that moves only when its owner advances it. Each clone shares the same time.
///
/// The time is one atomic count of nanoseconds. Each access is `Relaxed`: the clock publishes no
/// other data, and the reads of one location see its changes in one order, so the clock never
/// goes back for a reader.
#[derive(Clone)]
pub struct InjectedClock(Arc<Shared>);

struct Shared {
    domain: ClockDomain,
    nanos: AtomicU64,
}

impl InjectedClock {
    /// A clock at `start`, on the domain of `start`.
    #[must_use]
    pub fn new(start: Instant) -> Self {
        Self(Arc::new(Shared {
            domain: start.domain(),
            nanos: AtomicU64::new(start.as_nanos()),
        }))
    }

    /// The domain of the clock.
    #[must_use]
    pub fn domain(&self) -> ClockDomain {
        self.0.domain
    }

    /// The current instant of the clock.
    #[must_use]
    pub fn now(&self) -> Instant {
        Instant::new(self.0.domain, self.0.nanos.load(Ordering::Relaxed))
    }

    /// Moves the clock forward by `by`, and gives the new instant.
    ///
    /// # Errors
    ///
    /// [`TimeError::Overflow`] when the new instant is after the last instant of the domain. The
    /// clock does not move.
    pub fn advance(&self, by: Duration) -> Result<Instant, TimeError> {
        let by = u64::try_from(by.as_nanos()).map_err(|_| TimeError::Overflow)?;
        let mut nanos = self.0.nanos.load(Ordering::Relaxed);
        loop {
            let later = nanos.checked_add(by).ok_or(TimeError::Overflow)?;
            match self
                .0
                .nanos
                .compare_exchange_weak(nanos, later, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return Ok(Instant::new(self.0.domain, later)),
                Err(now) => nanos = now,
            }
        }
    }
}

impl fmt::Debug for InjectedClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InjectedClock").field("now", &self.now()).finish()
    }
}

/// A deadline and the clock that reads it: the end of a timed wait of an owner or a driver.
#[cfg(any(
    feature = "local",
    all(
        feature = "driver",
        any(target_os = "linux", target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    )
))]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Until {
    pub(crate) instant: Instant,
    clock: NativeClock,
}

#[cfg(any(
    feature = "local",
    all(
        feature = "driver",
        any(target_os = "linux", target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    )
))]
impl Until {
    /// The deadline `instant`, which `clock` reads.
    #[cfg(feature = "local")]
    pub(crate) fn new(instant: Instant, clock: NativeClock) -> Self {
        Self::checked(instant, clock).expect("a deadline is on the domain of its clock")
    }

    /// The deadline `instant`, which `clock` reads, or `None` for an instant of another domain.
    pub(crate) fn checked(instant: Instant, clock: NativeClock) -> Option<Self> {
        (instant.domain() == clock.domain()).then_some(Self { instant, clock })
    }

    /// The time from now until the deadline, or zero when it passed.
    pub(crate) fn remaining(self) -> Duration {
        self.instant.duration_since(self.clock.now()).unwrap_or(Duration::ZERO)
    }
}

/// The Mach ticks of `nanos` nanoseconds of a native clock of macOS, rounded up, so a kernel timer
/// at those ticks never ends before the instant that the clock reads.
#[cfg(all(feature = "std", target_os = "macos"))]
#[expect(unsafe_code, reason = "the call writes only the timebase")]
pub(crate) fn mach_ticks(nanos: u64) -> u64 {
    /// `struct mach_timebase_info`: nanoseconds are ticks times `numer` over `denom`.
    #[repr(C)]
    struct Timebase {
        numer: u32,
        denom: u32,
    }
    unsafe extern "C" {
        fn mach_timebase_info(info: *mut Timebase) -> core::ffi::c_int;
    }
    let mut base = Timebase { numer: 1, denom: 1 };
    // SAFETY: the call writes only `base`.
    unsafe { mach_timebase_info(&raw mut base) };
    let ticks = u128::from(nanos)
        .saturating_mul(u128::from(base.denom))
        .div_ceil(u128::from(base.numer.max(1)));
    u64::try_from(ticks).unwrap_or(u64::MAX)
}
