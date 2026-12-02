//! The publisher and the measured clock on Linux.

#[cfg(feature = "ntp")]
use core::net::SocketAddr;
use core::time::Duration;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Read};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;

#[cfg(feature = "ntp")]
use super::ChaCha20Rng;
use super::file::{self, Header, Pair, Source, Span, WORDS};
use super::map::{Access, Mapping};
use super::model::{self, Model};
#[cfg(feature = "ntp")]
use super::ntp::{self, Server};
use super::ptp::{self, Device, Failure};
use super::{Check, Confirmation, Elapsed, Mark, OpenError, PublisherSettings, PublisherState, SampleError};
use crate::clock::PhysicalClock;
use crate::clock::RawClock;
use crate::time::{Reading, ReadingSource};

/// The bytes of a model file.
const LENGTH: u64 = (WORDS * size_of::<u64>()) as u64;

/// The parts per 10^12 of one part per 10^9.
const PPT_PER_PPB: u64 = 1000;

/// The most model files of one measured clock.
const MODELS_MAX: usize = 4;

/// The longest age limit: the model keeps an unchecked rate bound at most this long.
const AGE_LIMIT_MAX: Duration = Duration::from_secs(3600);

/// The boot ID of the kernel: a UUID that changes at each boot, when the raw clock restarts. In a
/// container, it is the ID of the host.
pub(super) fn boot() -> io::Result<[u64; 2]> {
    let mut text = [0; 64];
    let length = File::open("/proc/sys/kernel/random/boot_id")?.read(&mut text)?;
    let mut digits = text.iter().take(length).copied().filter(u8::is_ascii_hexdigit);
    let mut hex = [0; 32];
    for (place, digit) in hex.iter_mut().zip(digits.by_ref()) {
        *place = digit;
    }
    let invalid = || io::Error::from(io::ErrorKind::InvalidData);
    if digits.next().is_some() || hex.contains(&0) {
        return Err(invalid());
    }
    let mut boot = [0; 2];
    for (value, half) in boot.iter_mut().zip(hex.as_chunks::<16>().0) {
        *value = core::str::from_utf8(half)
            .ok()
            .and_then(|half| u64::from_str_radix(half, 16).ok())
            .ok_or_else(invalid)?;
    }
    Ok(boot)
}

/// The interval of the samples of `settings`, in nanoseconds, or [`OpenError::Settings`] when a
/// setting is out of its range: the reads of a sample above `reads_max`, for example.
fn check(settings: PublisherSettings, reads_max: usize) -> Result<u64, OpenError> {
    let age_limit = nanos(settings.age_limit);
    let interval = u64::from(settings.reads_per_call)
        .checked_mul(1_000_000_000)
        .and_then(|reads| reads.checked_div(u64::from(settings.reads_per_second)))
        .filter(|&interval| interval > 0 && interval < age_limit)
        .ok_or(OpenError::Settings)?;
    let reads = usize::from(settings.reads_per_call);
    if !(1..=reads_max).contains(&reads) || settings.rate_floor_ppb == 0 || settings.age_limit > AGE_LIMIT_MAX {
        return Err(OpenError::Settings);
    }
    Ok(interval)
}

/// The nanoseconds of `time`, at most `u64::MAX`.
fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

/// The reference of a publisher.
#[derive(Debug)]
#[cfg_attr(
    feature = "ntp",
    expect(
        clippy::large_enum_variant,
        reason = "a host has one publisher for each model file, so the size of the larger variant costs nothing"
    )
)]
enum Reference {
    /// A PTP hardware clock, the time that it is ahead of UTC, and its error against UTC that the
    /// caller gave.
    Ptp {
        device: Device,
        ahead: u64,
        error: Option<u64>,
    },
    /// An NTP server, which gives its error against UTC with each reply.
    #[cfg(feature = "ntp")]
    Ntp(Server),
}

#[derive(Debug)]
pub(super) struct Publisher {
    raw: RawClock,
    reference: Reference,
    model: Model,
    mapping: Mapping,
    /// The reads of the device, or the exchanges with the server, of each sample.
    reads: usize,
    interval: u64,
    /// The raw instant of the last call of the device or the server.
    last: u64,
    /// The lock of the model file lives as long as the publisher.
    _file: File,
}

/// The longest interval of the samples of an NTP server after kiss-o'-death replies: 1024 s, the
/// default largest poll interval of an NTP client.
#[cfg(feature = "ntp")]
const KISS_INTERVAL_MAX: u64 = 1024 * 1_000_000_000;

impl Publisher {
    pub(super) fn ptp(device: &Path, model: &Path, settings: PublisherSettings) -> Result<Self, OpenError> {
        let interval = check(settings, ptp::MAX_SAMPLES)?;
        let ahead = nanos(settings.reference_ahead_of_utc);
        let device = Device::open(device).map_err(|error| OpenError::Device(error.kind()))?;
        // The first read shows that the kernel and the driver bracket in the raw clock.
        device.sample(1, ahead).map_err(|failure| match failure {
            // `EINVAL` for a kernel before 6.12, `EOPNOTSUPP` for a driver with no bracket, and
            // `ENOTTY` for a device that is no PTP clock.
            Failure::Call(error) if matches!(error.raw_os_error(), Some(22 | 95 | 25)) => OpenError::Unsupported,
            Failure::Call(error) => OpenError::Device(error.kind()),
            Failure::Invalid => OpenError::Device(io::ErrorKind::InvalidData),
        })?;
        let error = settings.reference_error.map(nanos);
        Self::take(
            model,
            settings,
            interval,
            Source::PtpClock,
            Reference::Ptp { device, ahead, error },
        )
    }

    #[cfg(feature = "ntp")]
    pub(super) fn ntp(
        server: SocketAddr,
        model: &Path,
        settings: PublisherSettings,
        generator: ChaCha20Rng,
    ) -> Result<Self, OpenError> {
        let interval = check(settings, ntp::EXCHANGES_MAX)?;
        // The server gives its error with each reply, and its time is UTC.
        if settings.reference_error.is_some() || !settings.reference_ahead_of_utc.is_zero() {
            return Err(OpenError::Settings);
        }
        let server = Server::new(server, generator).map_err(|error| OpenError::Socket(error.kind()))?;
        Self::take(model, settings, interval, Source::NtpServer, Reference::Ntp(server))
    }

    /// Takes the lock of the model file at `model`, and starts its model for `reference`, with the
    /// samples `interval` nanoseconds apart.
    fn take(
        model: &Path,
        settings: PublisherSettings,
        interval: u64,
        source: Source,
        reference: Reference,
    ) -> Result<Self, OpenError> {
        let raw = RawClock::new().map_err(|_| OpenError::Unsupported)?;
        // Without the boot ID, a reader could take the samples of an earlier boot.
        let boot = boot().map_err(|_| OpenError::Unsupported)?;
        let age_limit = nanos(settings.age_limit);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o644)
            .open(model)
            .map_err(|error| OpenError::File(error.kind()))?;
        file.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => OpenError::Published,
            TryLockError::Error(error) => OpenError::File(error.kind()),
        })?;
        // The file never becomes shorter: a reader of a shorter file would fault past its end.
        let length = file.metadata().map_err(|error| OpenError::File(error.kind()))?.len();
        if length < LENGTH {
            file.set_len(LENGTH).map_err(|error| OpenError::File(error.kind()))?;
        }
        let mapping = Mapping::new(&file, Access::Write).map_err(|error| OpenError::File(error.kind()))?;
        file::reset(
            mapping.words(),
            Header {
                source,
                age_limit,
                interval,
                boot,
            },
        );
        Ok(Self {
            raw,
            reference,
            model: Model::new(u64::from(settings.rate_floor_ppb) * PPT_PER_PPB, age_limit),
            mapping,
            reads: usize::from(settings.reads_per_call),
            interval,
            last: raw.now().as_nanos(),
            _file: file,
        })
    }

    pub(super) fn sample(&mut self) -> Result<Check, SampleError> {
        let now = self.raw.now().as_nanos();
        let wait = self.next_at().saturating_sub(now);
        if wait > 0 {
            return Err(SampleError::Early(Duration::from_nanos(wait)));
        }
        // A refused call also counts against the budget of the device or the server.
        self.last = now;
        let (sample, error) = match &mut self.reference {
            Reference::Ptp { device, ahead, error } => {
                let sample = device.sample(self.reads, *ahead).map_err(|failure| match failure {
                    Failure::Call(error) => SampleError::Refused(error.kind()),
                    Failure::Invalid => SampleError::Invalid,
                })?;
                (sample, *error)
            }
            #[cfg(feature = "ntp")]
            Reference::Ntp(server) => match server.sample(self.raw, self.reads) {
                Ok((sample, error)) => (sample, Some(error)),
                Err(kiss @ SampleError::Kiss(_)) => {
                    self.interval = self
                        .interval
                        .saturating_mul(2)
                        .min(KISS_INTERVAL_MAX)
                        .max(self.interval);
                    file::set_interval(self.mapping.words(), self.interval);
                    return Err(kiss);
                }
                Err(error) => return Err(error),
            },
        };
        let (mut entry, check) = self.model.add(sample);
        entry.reference_error = error;
        file::publish(self.mapping.words(), &entry);
        Ok(check)
    }

    pub(super) fn next_sample(&self) -> Duration {
        Duration::from_nanos(self.next_at().saturating_sub(self.raw.now().as_nanos()))
    }

    pub(super) fn state(&self) -> PublisherState {
        let [rate_bound, rate_change, rate_change_uncertainty, rate_uncertainty] =
            self.model.state().map(|ppt| ppt.div_ceil(PPT_PER_PPB));
        PublisherState {
            rate_bound_ppb: rate_bound,
            rate_change_ppb: rate_change,
            rate_change_uncertainty_ppb: rate_change_uncertainty,
            rate_uncertainty_ppb: rate_uncertainty,
        }
    }

    fn next_at(&self) -> u64 {
        self.last.saturating_add(self.interval)
    }
}

#[derive(Debug)]
pub(super) struct Clock {
    raw: RawClock,
    boot: [u64; 2],
    fallback: PhysicalClock,
    models: [Option<Mapping>; MODELS_MAX],
}

impl Clock {
    pub(super) fn open(paths: &[&Path], writer: u32) -> Result<Self, OpenError> {
        if !(1..=MODELS_MAX).contains(&paths.len()) {
            return Err(OpenError::Settings);
        }
        let raw = RawClock::new().map_err(|_| OpenError::Unsupported)?;
        let boot = boot().map_err(|_| OpenError::Unsupported)?;
        let fallback = PhysicalClock::new().map_err(|_| OpenError::Unsupported)?;
        let mut models = [const { None }; MODELS_MAX];
        for (slot, path) in models.iter_mut().zip(paths) {
            let file = File::open(path).map_err(|error| OpenError::File(error.kind()))?;
            let metadata = file.metadata().map_err(|error| OpenError::File(error.kind()))?;
            if !metadata.is_file() || metadata.uid() != writer || metadata.mode() & 0o022 != 0 {
                return Err(OpenError::Untrusted);
            }
            if metadata.len() < LENGTH {
                return Err(OpenError::Layout);
            }
            *slot = Some(Mapping::new(&file, Access::Read).map_err(|error| OpenError::File(error.kind()))?);
        }
        Ok(Self {
            raw,
            boot,
            fallback,
            models,
        })
    }

    fn models(&self) -> impl Iterator<Item = &file::Words> {
        self.models.iter().flatten().map(Mapping::words)
    }

    pub(super) fn read(&self) -> (Reading, Mark) {
        let raw = self.raw.now().as_nanos();
        for words in self.models() {
            let newest = file::newest(words).filter(|(header, _)| header.boot == self.boot);
            let Some((header, Some(entry))) = newest else {
                continue;
            };
            if let Some((estimate, relative)) = model::read(&entry, raw, header.age_limit) {
                return (reading(header, estimate, relative, entry.reference_error), Mark(raw));
            }
        }
        (self.fallback.read(), Mark(raw))
    }

    pub(super) fn confirm(&self, mark: Mark) -> Confirmation {
        let now = self.raw.now().as_nanos();
        let mut result = Confirmation::Expired;
        for words in self.models() {
            let pair = file::pair(words, mark.0).filter(|(header, _)| header.boot == self.boot);
            let outcome = match pair {
                Some((header, Pair::Found(before, after))) => {
                    match model::confirm(&before, &after, mark.0, header.age_limit) {
                        Some((estimate, relative)) => {
                            // The larger error of the reference at the two samples.
                            let error = before.reference_error.zip(after.reference_error).map(|(a, b)| a.max(b));
                            return Confirmation::Confirmed(reading(header, estimate, relative, error));
                        }
                        None => Confirmation::Unknown,
                    }
                }
                // A sample can still come only from a publisher that is not older than its limit.
                Some((header, Pair::Pending(newest))) if now.saturating_sub(newest) <= header.age_limit => {
                    Confirmation::Pending(Duration::from_nanos(header.interval))
                }
                Some((_, Pair::Expired)) => Confirmation::Expired,
                Some((_, Pair::Pending(_))) | None => Confirmation::Unknown,
            };
            // A pending model can still confirm, so it outranks an unknown and an expired one.
            result = match (result, outcome) {
                (Confirmation::Pending(wait), _) | (_, Confirmation::Pending(wait)) => Confirmation::Pending(wait),
                (Confirmation::Unknown, _) | (_, Confirmation::Unknown) => Confirmation::Unknown,
                _ => Confirmation::Expired,
            };
        }
        result
    }

    pub(super) fn elapsed(&self, start: Mark, end: Mark) -> Elapsed {
        let now = self.raw.now().as_nanos();
        let mut result = Elapsed::Expired;
        for words in self.models() {
            let outcome = match file::span(words, start.0, end.0).filter(|(header, _)| header.boot == self.boot) {
                Some((_, Span::Found(Some((elapsed, bound))))) => {
                    return Elapsed::Bounded {
                        elapsed: Duration::from_nanos(elapsed),
                        bound: Duration::from_nanos(bound),
                    };
                }
                // A sample can still come only from a publisher that is not older than its limit.
                Some((header, Span::Pending(newest))) if now.saturating_sub(newest) <= header.age_limit => {
                    Elapsed::Pending(Duration::from_nanos(header.interval))
                }
                Some((_, Span::Expired)) => Elapsed::Expired,
                Some((_, Span::Found(None) | Span::Pending(_))) | None => Elapsed::Unknown,
            };
            // A pending model can still give the time, so it outranks an unknown and an expired one.
            result = match (result, outcome) {
                (Elapsed::Pending(wait), _) | (_, Elapsed::Pending(wait)) => Elapsed::Pending(wait),
                (Elapsed::Unknown, _) | (_, Elapsed::Unknown) => Elapsed::Unknown,
                _ => Elapsed::Expired,
            };
        }
        result
    }
}

/// The reading of a model with `header`, and with the error of its reference against UTC.
fn reading(header: Header, estimate: u64, relative: u64, reference_error: Option<u64>) -> Reading {
    let source = match header.source {
        Source::PtpClock => ReadingSource::PtpClock,
        Source::NtpServer => ReadingSource::NtpServer,
    };
    Reading::measured(
        Duration::from_nanos(estimate),
        Duration::from_nanos(relative),
        reference_error.map(Duration::from_nanos),
        source,
    )
}
