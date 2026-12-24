//! Measured physical time: a [`Publisher`] samples a reference and publishes its model in a model
//! file, and a [`MeasuredClock`] reads the model files with no system call.

#[cfg(all(
    linux_kernel,
    any(target_arch = "x86_64", target_arch = "aarch64"),
    not(all(test, loom))
))]
mod file;
#[cfg(all(
    linux_kernel,
    any(target_arch = "x86_64", target_arch = "aarch64"),
    not(all(test, loom))
))]
mod map;
#[cfg(all(
    linux_kernel,
    any(target_arch = "x86_64", target_arch = "aarch64"),
    not(all(test, loom))
))]
mod model;
#[cfg(all(
    feature = "ntp",
    linux_kernel,
    any(target_arch = "x86_64", target_arch = "aarch64"),
    not(all(test, loom))
))]
mod ntp;
#[cfg(all(
    linux_kernel,
    any(target_arch = "x86_64", target_arch = "aarch64"),
    not(all(test, loom))
))]
mod ptp;
#[cfg(any(
    all(test, loom),
    all(linux_kernel, any(target_arch = "x86_64", target_arch = "aarch64"))
))]
mod sequence;
// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(all(linux_kernel, any(target_arch = "x86_64", target_arch = "aarch64"), not(loom)))]
mod tests;

use core::fmt;
#[cfg(all(feature = "ntp", any(linux_kernel, target_os = "macos")))]
use core::net::SocketAddr;
use core::time::Duration;
use std::io;
use std::path::Path;

/// The generator of the nonces of an NTP publisher: rscrypto's, with the `ntp` feature, on Linux and
/// macOS.
#[cfg(all(feature = "ntp", any(linux_kernel, target_os = "macos")))]
pub use rscrypto::ChaCha20Rng;

use crate::time::{Instant, Reading};

/// The settings of a [`Publisher`]. The caller supplies the rate bound, the error of the
/// reference, and its time scale, because only a qualification of the host and of the reference
/// knows them. The source never invents them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublisherSettings {
    rate_floor_ppb: u32,
    reference_error: Option<Duration>,
    reference_ahead_of_utc: Duration,
    reads_per_call: u8,
    reads_per_second: u32,
    age_limit: Duration,
}

impl PublisherSettings {
    /// The settings of a PTP clock, with the floor of the rate bound ρ, in parts per 10^9: the
    /// largest change of the rate of the raw clock against the reference that a qualification of
    /// the host type permits. The model raises ρ above the floor when its checks measure a larger
    /// change.
    ///
    /// The other settings start at their defaults: an unknown reference error, a reference on
    /// UTC, 5 reads in each call, 40 reads each second, and an age limit of 1 s.
    #[must_use]
    pub const fn new(rate_floor_ppb: u32) -> Self {
        Self {
            rate_floor_ppb,
            reference_error: None,
            reference_ahead_of_utc: Duration::ZERO,
            reads_per_call: 5,
            reads_per_second: 40,
            age_limit: Duration::from_secs(1),
        }
    }

    /// The settings of an NTP server, with the floor of the rate bound ρ, as for [`new`](Self::new).
    /// It needs the `ntp` feature.
    ///
    /// The other settings start at the defaults of a server on the host or in its data center: 1
    /// exchange in each sample, 1 exchange each second, and an age limit of 4 s. Each reply gives
    /// the error of the server against UTC, and the time of NTP is UTC, so a publisher of an NTP
    /// server refuses the settings `reference_error` and `reference_ahead_of_utc`.
    #[cfg(feature = "ntp")]
    #[must_use]
    pub const fn ntp(rate_floor_ppb: u32) -> Self {
        Self {
            reads_per_call: 1,
            reads_per_second: 1,
            age_limit: Duration::from_secs(4),
            ..Self::new(rate_floor_ppb)
        }
    }

    /// The error of the reference against UTC. Without it, a reading has only its bound relative
    /// to the reference.
    #[must_use]
    pub const fn reference_error(self, error: Duration) -> Self {
        Self {
            reference_error: Some(error),
            ..self
        }
    }

    /// The time that the reference is ahead of UTC, for example 37 s for a clock on TAI.
    #[must_use]
    pub const fn reference_ahead_of_utc(self, ahead: Duration) -> Self {
        Self {
            reference_ahead_of_utc: ahead,
            ..self
        }
    }

    /// The read budget: the reads of the device in each sample, from 1 to 25, and the reads in
    /// each second, which includes the samples of each call. Set it below the limit of the
    /// device, with the reads of the time daemon of the host included.
    ///
    /// For an NTP server, a read is one exchange, and a sample keeps the narrowest of its 1 to 8
    /// exchanges. Set it below the limit of the server.
    #[must_use]
    pub const fn reads(self, per_call: u8, per_second: u32) -> Self {
        Self {
            reads_per_call: per_call,
            reads_per_second: per_second,
            ..self
        }
    }

    /// The age of the newest sample beyond which a reading is unknown. It limits the time for
    /// which the rate bound goes unchecked, for example after the publisher stops.
    #[must_use]
    pub const fn age_limit(self, limit: Duration) -> Self {
        Self {
            age_limit: limit,
            ..self
        }
    }
}

/// The result of one sample for the model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Check {
    /// The sample met the prediction of the sample before it, so readings have a bound.
    Passed,
    /// The sample missed the prediction: the raw clock or the reference left the model, for
    /// example after a suspend or a step of the reference. Readings are unknown until a check
    /// passes again. Report it as an alert.
    Missed,
    /// The model has no prediction yet: the first samples after a start, a miss, or a gap
    /// beyond the age limit.
    Started,
}

/// The rate terms of the model of a [`Publisher`], for a qualification of the rate bound and for an
/// alert. Each value is in parts per 10^9.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PublisherState {
    /// The rate bound ρ in use: the floor, or a margin above the largest measured change.
    pub rate_bound_ppb: u64,
    /// The largest change of the rate in the window of the kept samples: the rate of its newer half
    /// against its older half, less the uncertainty of both. It is a lower bound of the true change,
    /// so 0 means no change larger than `rate_change_uncertainty_ppb`. ρ rises above the floor when
    /// this value passes a quarter of ρ.
    pub rate_change_ppb: u64,
    /// The uncertainty of the newest measured change: the smallest change that the window can show.
    pub rate_change_uncertainty_ppb: u64,
    /// The uncertainty of the newest measured rate: the half brackets of its two samples, over the
    /// time between them.
    pub rate_uncertainty_ppb: u64,
}

/// A raw instant of a reading, from which [`MeasuredClock::confirm`] gives a confirmed reading, and
/// [`MeasuredClock::elapsed`] the elapsed time between two marks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Mark(u64);

impl Mark {
    /// The instant of the reading on the raw clock domain, [`RAW`](super::RAW), which
    /// [`RawClock`](super::RawClock) reads. Compare it with the instants of a clock that the
    /// caller qualifies, or with the instants of other marks of this boot.
    #[must_use]
    pub fn instant(self) -> Instant {
        Instant::new(super::RAW_DOMAIN, self.0)
    }
}

/// The result of [`MeasuredClock::confirm`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Confirmation {
    /// The sample after the mark passed its check: the reading has the bound of the intersection
    /// of the predictions from the samples before and after the mark.
    Confirmed(Reading),
    /// No sample after the mark yet. Ask again after this time, the interval of the samples.
    Pending(Duration),
    /// The sample after the mark missed its check, or no model reached the mark: the time at the
    /// mark is unknown.
    Unknown,
    /// The models no longer keep the samples of the mark. Confirm a mark within the kept window,
    /// 128 samples.
    Expired,
}

/// The result of [`MeasuredClock::elapsed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Elapsed {
    /// The time of the reference passed between the marks is `elapsed`, within `bound`.
    Bounded {
        /// The estimate of the elapsed time.
        elapsed: Duration,
        /// The bound of the error of `elapsed`.
        bound: Duration,
    },
    /// No sample after the later mark yet. Ask again after this time, the interval of the samples.
    Pending(Duration),
    /// A sample between the marks missed its check, for example after a suspend, the two
    /// estimates of [`MeasuredClock::elapsed`] do not overlap, or no model reaches both marks: the
    /// elapsed time is unknown.
    Unknown,
    /// The models no longer keep the samples of the earlier mark: 128 samples.
    Expired,
}

/// Why a publisher or a measured clock does not open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum OpenError {
    /// The target, or the kernel and the driver of the device, has no measured physical time.
    /// Use [`PhysicalClock`](super::PhysicalClock).
    Unsupported,
    /// Another process publishes this model file. Read it with a [`MeasuredClock`], or try again:
    /// the file becomes free when that process ends.
    Published,
    /// A setting is out of its range, or the number of model files is not from 1 to 4.
    Settings,
    /// The device does not open, or its first read fails, with this error of the system.
    Device(io::ErrorKind),
    /// The UDP socket of an NTP server does not open or connect, with this error of the system.
    Socket(io::ErrorKind),
    /// The model file does not open, grow, or map, with this error of the system.
    File(io::ErrorKind),
    /// The model file is shorter than its layout: no publisher wrote it yet.
    Layout,
    /// The model file is not a file of the trusted writer: another user owns it, or its group or
    /// other users can write it. A writer of that file could forge each bound.
    Untrusted,
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported => f.write_str("measured physical time is not supported here"),
            Self::Published => f.write_str("another process publishes the model file"),
            Self::Settings => f.write_str("a setting is out of its range"),
            Self::Device(kind) => write!(f, "the device does not open or read: {kind}"),
            Self::Socket(kind) => write!(f, "the socket of the server does not open or connect: {kind}"),
            Self::File(kind) => write!(f, "the model file does not open, grow, or map: {kind}"),
            Self::Layout => f.write_str("the model file is shorter than its layout"),
            Self::Untrusted => f.write_str("the model file is not a file of the trusted writer"),
        }
    }
}

impl core::error::Error for OpenError {}

/// Why a publisher took no sample. The model ages, and readings become unknown at the age limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SampleError {
    /// The read budget permits the next sample after this time. The publisher read nothing.
    Early(Duration),
    /// The device refused the read, with this error of the system, for example `EBUSY` above its
    /// read limit. For an NTP server, the socket refused the send or the receive. Sample again at
    /// the next time.
    Refused(io::ErrorKind),
    /// The device gave a time before the Unix epoch, or a bracket that runs back.
    Invalid,
    /// The NTP server sent no reply to the request within 100 ms. Sample again at the next time.
    Timeout,
    /// The NTP server sent a kiss-o'-death reply with this kiss code, for example `RATE`. The
    /// publisher doubled the interval of its samples, up to 1024 s, for its life. After `DENY` or
    /// `RSTR`, the server refuses this client: stop the publisher.
    Kiss([u8; 4]),
    /// The reply of the NTP server failed a check.
    Reply(ReplyError),
}

impl fmt::Display for SampleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Early(wait) => write!(f, "the read budget permits the next sample in {wait:?}"),
            Self::Refused(kind) => write!(f, "the device refused the read: {kind}"),
            Self::Invalid => f.write_str("the device gave an invalid time"),
            Self::Timeout => f.write_str("the server sent no reply in time"),
            Self::Kiss(code) => write!(f, "the server sent the kiss code \"{}\"", code.escape_ascii()),
            Self::Reply(error) => write!(f, "the reply of the server failed a check: {error}"),
        }
    }
}

impl core::error::Error for SampleError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Reply(error) => Some(error),
            Self::Early(_) | Self::Refused(_) | Self::Invalid | Self::Timeout | Self::Kiss(_) => None,
        }
    }
}

/// The check of an NTP reply that failed, so the reply gave no sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReplyError {
    /// The reply has fewer than the 48 bytes of a header.
    Short,
    /// The origin time of the reply is not the nonce of the request: a reply to another request,
    /// or a forged reply.
    Origin,
    /// The mode is not 4, the mode of a server.
    Mode,
    /// The version is not 4.
    Version,
    /// The leap indicator is 3: the clock of the server is not synchronized.
    Unsynchronized,
    /// The stratum is above 15: the server is not synchronized.
    Stratum,
    /// Half the root delay plus the root dispersion is above 1 s.
    RootDistance,
    /// The receive or the transmit time is zero or before the Unix epoch, or the server held the
    /// request longer than the round trip.
    Time,
}

impl fmt::Display for ReplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Short => "the reply is shorter than a header",
            Self::Origin => "the origin time is not the nonce of the request",
            Self::Mode => "the mode is not that of a server",
            Self::Version => "the version is not 4",
            Self::Unsynchronized => "the leap indicator says that the server is not synchronized",
            Self::Stratum => "the stratum is above 15",
            Self::RootDistance => "the root distance is above 1 s",
            Self::Time => "a time of the server is zero, before 1970, or longer than the round trip",
        })
    }
}

impl core::error::Error for ReplyError {}

/// The one writer of a model file: it samples a reference, checks each prediction of its model,
/// and publishes the model.
///
/// The publisher starts no thread. The caller calls [`Publisher::sample`] each
/// [`Publisher::next_sample`], from a thread or a task. One process for each host holds the
/// publisher of a model file, through a lock of the file. The lock ends with the process, so
/// another process can then take it.
///
/// | Target | Reference |
/// | --- | --- |
/// | Linux, x86_64 and aarch64, kernel 6.12 or later | A PTP hardware clock that `PTP_SYS_OFFSET_EXTENDED` reads in `CLOCK_MONOTONIC_RAW` |
/// | Linux, x86_64 and aarch64 | An NTP server that the caller trusts (`Publisher::ntp`) |
/// | macOS | None: [`OpenError::Unsupported`] |
/// | Each other target | None: [`OpenError::Unsupported`], and no `Publisher::ntp` |
#[derive(Debug)]
pub struct Publisher(sys::Publisher);

impl Publisher {
    /// Takes the publisher of the model file at `model` for the PTP hardware clock at `device`,
    /// for example `/dev/ptp0`. It creates the file, with the mode `0o644`, when it does not exist.
    ///
    /// # Errors
    ///
    /// [`OpenError::Published`] when another process publishes the file, and the other variants
    /// of [`OpenError`] when the publisher cannot work.
    pub fn ptp(device: &Path, model: &Path, settings: PublisherSettings) -> Result<Self, OpenError> {
        sys::Publisher::ptp(device, model, settings).map(Self)
    }

    /// Takes the publisher of the model file at `model` for the NTP server at `server`, as
    /// [`ptp`](Self::ptp) does for a device. Give the settings of [`PublisherSettings::ntp`]. It
    /// needs the `ntp` feature, which builds rscrypto for the generator.
    ///
    /// Each exchange is one request and its reply on a UDP socket of the publisher, which only the
    /// replies of `server` reach. The transmit time of each request is a random nonce from
    /// `generator`, and a reply counts only when its origin time is that nonce. So a host that does
    /// not see the request cannot forge the reply. The caller trusts the server: it sets each bound
    /// against UTC, and it has no authentication. An exchange waits at most 100 ms for its reply,
    /// so call [`sample`](Self::sample) from a thread or the blocking service, not from a local
    /// worker.
    ///
    /// # Errors
    ///
    /// [`OpenError::Settings`] when the settings have a reference error or a time ahead of UTC,
    /// [`OpenError::Socket`] when the socket does not open or connect, and the other variants as
    /// for [`ptp`](Self::ptp). On macOS, [`OpenError::Unsupported`].
    #[cfg(all(feature = "ntp", any(linux_kernel, target_os = "macos")))]
    pub fn ntp(
        server: SocketAddr,
        model: &Path,
        settings: PublisherSettings,
        generator: ChaCha20Rng,
    ) -> Result<Self, OpenError> {
        sys::Publisher::ntp(server, model, settings, generator).map(Self)
    }

    /// Takes one sample, checks the prediction of the model, and publishes the model.
    ///
    /// # Errors
    ///
    /// [`SampleError`] when the publisher took no sample. The model then ages: its readings keep a
    /// sound bound, which grows with the age of the newest sample, until the age limit. Report a
    /// refused read as an alert.
    pub fn sample(&mut self) -> Result<Check, SampleError> {
        self.0.sample()
    }

    /// The time until the read budget permits the next sample.
    #[must_use]
    pub fn next_sample(&self) -> Duration {
        self.0.next_sample()
    }

    /// The rate terms of the model now.
    #[must_use]
    pub fn state(&self) -> PublisherState {
        self.0.state()
    }
}

/// A physical-time source that reads the model files of publishers, with no system call, and
/// falls back to [`PhysicalClock`](super::PhysicalClock).
///
/// [`MeasuredClock::read`] takes the model files in their order and gives the first reading with
/// a bound relative to its reference. Without one, it gives the reading of the kernel. Each
/// reading names its source. A reading also gives a [`Mark`], from which
/// [`MeasuredClock::confirm`] later gives a confirmed reading.
#[derive(Debug)]
pub struct MeasuredClock(sys::Clock);

impl MeasuredClock {
    /// Opens the model files at `models`, from 1 to 4, in their order. `writer` is the user ID of
    /// the trusted writer: each file must have that owner, and only that owner may write it.
    ///
    /// # Errors
    ///
    /// [`OpenError`] when a file does not open, is not a file of `writer`, or has no layout yet.
    pub fn open(models: &[&Path], writer: u32) -> Result<Self, OpenError> {
        sys::Clock::open(models, writer).map(Self)
    }

    /// Reads the physical time now, and gives its mark.
    #[must_use]
    pub fn read(&self) -> (Reading, Mark) {
        self.0.read()
    }

    /// The confirmed reading at `mark`.
    #[must_use]
    pub fn confirm(&self, mark: Mark) -> Confirmation {
        self.0.confirm(mark)
    }

    /// The time of the reference that passed between two marks of this host, in either order.
    ///
    /// The time of each interval between two samples is its raw time at the rate that the samples
    /// measure, within the rate bound ρ and the uncertainty of that rate. Over a long span, the
    /// difference of the two confirmed readings bounds it more closely. The result is the
    /// intersection of the two estimates. When they do not overlap, an assumption of the model
    /// failed, for example a change of the rate beyond ρ, and the time is unknown, not wrong. It
    /// exists only when a sample after the later mark passed its check, and each
    /// sample between the marks passed its check, in one model. So a suspend or another stop of
    /// the raw clock between the marks makes it unknown, not wrong.
    #[must_use]
    pub fn elapsed(&self, first: Mark, second: Mark) -> Elapsed {
        self.0.elapsed(first.min(second), first.max(second))
    }
}

cfg_select! {
    all(
        linux_kernel,
        any(target_arch = "x86_64", target_arch = "aarch64"),
        not(all(test, loom))
    ) => {
        mod sys;
    }
    _ => {
        /// No measured physical time on this target.
        mod sys {
            use core::time::Duration;
            use std::path::Path;

            #[cfg(all(feature = "ntp", any(linux_kernel, target_os = "macos")))]
            use core::net::SocketAddr;

            #[cfg(all(feature = "ntp", any(linux_kernel, target_os = "macos")))]
            use super::ChaCha20Rng;
            use super::{
                Check, Confirmation, Elapsed, Mark, OpenError, PublisherSettings, PublisherState, SampleError,
            };
            use crate::time::Reading;

            /// No value of this type exists.
            #[derive(Debug)]
            pub(super) struct Publisher(!);

            impl Publisher {
                pub(super) fn ptp(
                    _device: &Path,
                    _model: &Path,
                    _settings: PublisherSettings,
                ) -> Result<Self, OpenError> {
                    Err(OpenError::Unsupported)
                }

                #[cfg(all(feature = "ntp", any(linux_kernel, target_os = "macos")))]
                pub(super) fn ntp(
                    _server: SocketAddr,
                    _model: &Path,
                    _settings: PublisherSettings,
                    _generator: ChaCha20Rng,
                ) -> Result<Self, OpenError> {
                    Err(OpenError::Unsupported)
                }

                pub(super) fn sample(&mut self) -> Result<Check, SampleError> {
                    self.0
                }

                pub(super) fn next_sample(&self) -> Duration {
                    self.0
                }

                pub(super) fn state(&self) -> PublisherState {
                    self.0
                }
            }

            /// No value of this type exists.
            #[derive(Debug)]
            pub(super) struct Clock(!);

            impl Clock {
                pub(super) fn open(_models: &[&Path], _writer: u32) -> Result<Self, OpenError> {
                    Err(OpenError::Unsupported)
                }

                pub(super) fn read(&self) -> (Reading, Mark) {
                    self.0
                }

                pub(super) fn confirm(&self, _mark: Mark) -> Confirmation {
                    self.0
                }

                pub(super) fn elapsed(&self, _start: Mark, _end: Mark) -> Elapsed {
                    self.0
                }
            }
        }
    }
}
