//! Tests of measured physical time through the production model and model file. A known
//! reference path gives each sample and each expected time.

use alloc::format;
use alloc::vec::Vec;
use core::time::Duration;
use std::fs::{self, OpenOptions};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;

use super::file::{self, Header, Source, WORDS};
use super::map::{Access, Mapping};
use super::model::{self, Entry, Model, Sample};
use super::ntp::{self, Server};
use super::{
    ChaCha20Rng, Check, Confirmation, Elapsed, Mark, MeasuredClock, OpenError, Publisher, PublisherSettings,
    ReplyError, SampleError, sys,
};
use crate::clock::RawClock;
use crate::time::ReadingSource;

/// The interval of the samples: 5 reads at 40 reads each second.
const INTERVAL: u64 = 125_000_000;
const AGE_LIMIT: u64 = 1_000_000_000;
/// A rate floor of 1 ppm.
const RATE_FLOOR_PPT: u64 = 1_000_000;

/// A small generator, so each run sees the same path.
struct Generator(u64);

impl Generator {
    /// A value from 0 to `below`, exclusive.
    fn below(&mut self, below: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % below
    }
}

/// A reference that runs 6.7 ppm faster than the raw clock, as on a Graviton4 host, with a slow
/// change of the rate of up to 0.1 ppm, and an offset that a step of the raw clock changes.
struct Reference {
    origin: u64,
    step: u64,
    step_at: u64,
}

impl Reference {
    fn new(origin: u64) -> Self {
        Self {
            origin,
            step: 0,
            step_at: u64::MAX,
        }
    }

    /// The true reference time at the raw instant `raw`.
    fn at(&self, raw: u64) -> u64 {
        let raw_i = i128::from(raw);
        // 6.7 ppm, and a change that rises to 0.1 ppm over 100 s.
        let rate_ppt = 6_700_000 + i128::from(raw.min(100_000_000_000) / 1_000_000);
        let gained = raw_i * rate_ppt / 1_000_000_000_000;
        let step = if raw >= self.step_at { self.step } else { 0 };
        u64::try_from(i128::from(self.origin) + raw_i + gained).unwrap() + step
    }

    /// A sample at the raw instant `start`: a bracket of 1.1 to 1.6 us, with the time of the
    /// reference at a random point inside it.
    fn sample(&self, start: u64, generator: &mut Generator) -> Sample {
        let width = 1_100 + generator.below(500);
        let latch = start + generator.below(width + 1);
        Sample::bracket(start, self.at(latch), start + width).unwrap()
    }
}

/// Whether `estimate` with `bound` contains `truth`.
fn contains((estimate, bound): (u64, u64), truth: u64) -> bool {
    estimate.abs_diff(truth) <= bound
}

#[test]
fn each_bound_of_a_model_contains_the_time_of_its_reference() {
    let path = Reference::new(1_800_000_000_000_000_000);
    let mut generator = Generator(0x9e37_79b9_7f4a_7c15);
    let mut model = Model::new(RATE_FLOOR_PPT, AGE_LIMIT);
    let mut before: Option<Entry> = None;
    let mut bounded = 0;
    for number in 1..=2_000 {
        let (after, check) = model.add(path.sample(number * INTERVAL, &mut generator));
        if number > 2 {
            assert_eq!(check, Check::Passed, "sample {number}");
        }
        if let Some(before) = before.filter(|before| before.checked) {
            // At the sample, and at random instants up to the next sample.
            let offsets = [0, generator.below(INTERVAL), generator.below(INTERVAL)];
            for raw in offsets.map(|offset| before.sample.raw + offset) {
                let truth = path.at(raw);
                let immediate = model::read(&before, raw, AGE_LIMIT).unwrap();
                assert!(contains(immediate, truth), "{immediate:?} at {raw}, truth {truth}");
                let confirmed = model::confirm(&before, &after, raw, AGE_LIMIT).unwrap();
                assert!(contains(confirmed, truth), "{confirmed:?} at {raw}, truth {truth}");
                assert!(confirmed.1 <= immediate.1, "{confirmed:?} wider than {immediate:?}");
                bounded += 1;
            }
        }
        before = Some(after);
    }
    assert!(bounded > 5_900);
    // The measured terms: about 0.8 us of half bracket and less than 0.2 us of rate bound.
    let last = model::read(&before.unwrap(), before.unwrap().sample.raw + INTERVAL, AGE_LIMIT).unwrap();
    assert!(last.1 < 1_200, "{last:?}");
}

#[test]
fn a_slow_reply_widens_no_reading_beyond_the_prediction_of_the_sample_before_it() {
    let path = Reference::new(1_800_000_000_000_000_000);
    let mut generator = Generator(0x2545_f491_4f6c_dd1d);
    let mut model = Model::new(RATE_FLOOR_PPT, AGE_LIMIT);
    for number in 1..=200 {
        model.add(path.sample(number * INTERVAL, &mut generator));
    }
    // A reply that took 1 ms: a bracket of 1 ms, with the time of the reference at a random point.
    let start = 201 * INTERVAL;
    let latch = start + generator.below(1_000_001);
    let (slow, check) = model.add(Sample::bracket(start, path.at(latch), start + 1_000_000).unwrap());
    assert_eq!(check, Check::Passed);
    // At the slow sample, the bound of the prediction of the sample before it: about 0.8 us of
    // half bracket, and less than 0.2 us of rate bound over one interval. The slow bracket alone
    // would give 500 us. Later, the rate of the slow sample, which its own bracket measures, adds
    // its uncertainty.
    let immediate = model::read(&slow, slow.sample.raw, AGE_LIMIT).unwrap();
    assert!(contains(immediate, path.at(slow.sample.raw)), "{immediate:?}");
    assert!(immediate.1 < 1_200, "{immediate:?}");
}

/// The length of a segment of constant rate of a random path.
const SEGMENT: u64 = 1_000_000_000;

/// A random reference path: a rate of -30 to +30 ppm against the raw clock, which changes by up to
/// 0.02 ppm at each 1 s segment, so by at most 0.34 ppm in the 17 s of a window and its age limit.
/// At most one stop of the raw clock, of 0.2 to 5 ms, makes the reference that much further at
/// each later raw instant.
struct RandomPath {
    origin: u64,
    /// The offset from the raw clock at the start of each segment, and the rate of the segment.
    segments: Vec<(i128, i128)>,
    /// The raw instant and the length of the stop.
    stop: Option<(u64, u64)>,
}

impl RandomPath {
    fn new(generator: &mut Generator, length: u64) -> Self {
        let mut rate = i128::from(generator.below(60_000_001)) - 30_000_000;
        let mut offset = 0;
        let segments = (0..=length / SEGMENT)
            .map(|_| {
                let segment = (offset, rate);
                offset += i128::from(SEGMENT) * rate / 1_000_000_000_000;
                rate += i128::from(generator.below(40_001)) - 20_000;
                segment
            })
            .collect();
        let stop = (generator.below(2) == 0).then(|| {
            (
                length / 4 + generator.below(length / 2),
                200_000 + generator.below(4_800_000),
            )
        });
        Self {
            origin: 1_800_000_000_000_000_000,
            segments,
            stop,
        }
    }

    fn at(&self, raw: u64) -> u64 {
        let (offset, rate) = self.segments[usize::try_from(raw / SEGMENT).unwrap()];
        let within = i128::from(raw % SEGMENT);
        let stop = self.stop.filter(|&(at, _)| raw >= at).map_or(0, |(_, length)| length);
        u64::try_from(i128::from(self.origin + raw + stop) + offset + within * rate / 1_000_000_000_000).unwrap()
    }

    /// Whether the stop is after `start` and at or before `end`.
    fn stops_in(&self, start: u64, end: u64) -> bool {
        self.stop.is_some_and(|(at, _)| start < at && at <= end)
    }
}

#[test]
fn each_bound_contains_the_time_of_random_paths_and_a_found_stop_confirms_nothing() {
    let (mut immediates, mut confirms, mut stops) = (0, 0, 0);
    for seed in 1..=64_u64 {
        let mut generator = Generator(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let length = 60 * SEGMENT;
        let path = RandomPath::new(&mut generator, length);
        let mut model = Model::new(RATE_FLOOR_PPT, AGE_LIMIT);
        let mut before: Option<Entry> = None;
        let mut raw = INTERVAL;
        while raw < length {
            // A bracket of 0.5 to 5 us, with the time of the reference at a random point inside it.
            // One in 20 is a slow reply of 20 to 100 us, which the model narrows. A stop, at least
            // 200 us, stays above the allowance of each check.
            let width = if generator.below(20) == 0 {
                20_000 + generator.below(80_001)
            } else {
                500 + generator.below(4_501)
            };
            let latch = raw + generator.below(width + 1);
            let (after, check) = model.add(Sample::bracket(raw, path.at(latch), raw + width).unwrap());
            if let Some(before) = before {
                if path.stops_in(before.sample.raw, after.sample.raw) {
                    // The stop is far above the allowance of the check.
                    assert_eq!(check, Check::Missed, "seed {seed}");
                    stops += 1;
                }
                for _ in 0..3 {
                    let at = before.sample.raw + generator.below(after.sample.raw - before.sample.raw + 1);
                    let truth = path.at(at);
                    let immediate = model::read(&before, at, AGE_LIMIT);
                    // An immediate reading after a stop and before the next check can be wrong.
                    if let Some(immediate) = immediate.filter(|_| !path.stops_in(before.sample.raw, at)) {
                        assert!(
                            contains(immediate, truth),
                            "seed {seed}: {immediate:?} at {at}, truth {truth}"
                        );
                        immediates += 1;
                    }
                    if let Some(confirmed) = model::confirm(&before, &after, at, AGE_LIMIT) {
                        assert!(
                            contains(confirmed, truth),
                            "seed {seed}: {confirmed:?} at {at}, truth {truth}"
                        );
                        // The sample before can have no bound of its own: the second sample of a
                        // model has a rate, but no check.
                        if let Some(immediate) = immediate {
                            assert!(confirmed.1 <= immediate.1, "seed {seed}: {confirmed:?}, {immediate:?}");
                        }
                        confirms += 1;
                    }
                }
            }
            before = Some(after);
            // An interval of 100 to 150 ms. One read in 20 is refused, so the next sample comes one
            // interval later.
            let skipped = if generator.below(20) == 0 { 2 } else { 1 };
            raw += skipped * (INTERVAL * 4 / 5 + generator.below(INTERVAL * 2 / 5));
        }
    }
    assert!(
        immediates > 50_000 && confirms > 50_000 && stops > 20,
        "{immediates} {confirms} {stops}"
    );
}

#[test]
fn each_bounded_elapsed_time_contains_the_time_of_random_paths_and_a_stop_makes_it_unknown() {
    let (mut short, mut long, mut stops) = (0_u32, 0_u32, 0);
    let (mut short_tight, mut long_tight) = (0_u32, 0_u32);
    for seed in 1..=64_u64 {
        let mut generator = Generator(seed.wrapping_mul(0x2545_f491_4f6c_dd1d) | 1);
        let length = 60 * SEGMENT;
        let path = RandomPath::new(&mut generator, length);
        let mut model = Model::new(RATE_FLOOR_PPT, AGE_LIMIT);
        let mut entries = Vec::new();
        let mut raw = INTERVAL;
        while raw < length {
            let width = 500 + generator.below(4_501);
            let latch = raw + generator.below(width + 1);
            entries.push(model.add(Sample::bracket(raw, path.at(latch), raw + width).unwrap()).0);
            let skipped = if generator.below(20) == 0 { 2 } else { 1 };
            raw += skipped * (INTERVAL * 4 / 5 + generator.below(INTERVAL * 2 / 5));
        }
        // The entry with a number, from 1, and the number of the newest entry at or before an instant.
        let entry = |number: u64| entries.get(usize::try_from(number).ok()?.checked_sub(1)?).copied();
        let at_or_before = |raw: u64| entries.partition_point(|entry| entry.sample.raw <= raw) as u64;
        let last_raw = entries[entries.len() - 1].sample.raw;
        for _ in 0..200 {
            // A span inside one interval or two, or one of 10 to 15 s.
            let span = if generator.below(2) == 0 {
                generator.below(2 * INTERVAL)
            } else {
                10 * SEGMENT + generator.below(5 * SEGMENT)
            };
            let start = entries[0].sample.raw + generator.below(last_raw - entries[0].sample.raw - span);
            let end = start + span;
            let result = model::elapsed(at_or_before(start), at_or_before(end) + 1, entry, start, end, AGE_LIMIT);
            if path.stops_in(start, end) {
                assert_eq!(result, None, "seed {seed}: {start} to {end}");
                stops += 1;
            }
            if let Some(found) = result {
                let truth = path.at(end) - path.at(start);
                assert!(
                    contains(found, truth),
                    "seed {seed}: {found:?} from {start} to {end}, truth {truth}"
                );
                // A short span has the rate bound over it, about 1.3 ppm with these brackets once a
                // model has a few seconds of samples. A long span has the bound of the confirmed
                // readings, below the rate floor alone over it.
                let (count, tight, limit) = if span < 2 * INTERVAL {
                    (&mut short, &mut short_tight, span / 500_000 + 3)
                } else {
                    (&mut long, &mut long_tight, span / 1_000_000)
                };
                *count += 1;
                *tight += u32::from(found.1 <= limit);
            }
        }
    }
    assert!(short > 5_000 && long > 5_000 && stops > 100, "{short} {long} {stops}");
    assert!(
        short_tight * 10 > short * 9 && long_tight * 10 > long * 9,
        "{short_tight} of {short}, {long_tight} of {long}"
    );
}

#[test]
fn a_rate_change_beyond_a_quarter_of_the_floor_raises_the_rate_bound() {
    let mut generator = Generator(0x0123_4567_89ab_cdef);
    let mut model = Model::new(RATE_FLOOR_PPT, AGE_LIMIT);
    // A rate that rises by 0.1 ppm each second, from +3 ppm.
    let truth = |raw: u64| {
        let raw = i128::from(raw);
        // 3 ppm, and half of 1e-16 for each nanosecond squared: 0.1 ppm more each second.
        let gained = raw * 3_000_000 / 1_000_000_000_000 + raw * raw / 20_000_000_000_000_000;
        u64::try_from(1_800_000_000_000_000_000 + raw + gained).unwrap()
    };
    for number in 1..=32 {
        let raw = number * INTERVAL;
        let width = 1_100 + generator.below(500);
        model.add(Sample::bracket(raw, truth(raw + width / 2), raw + width).unwrap());
    }
    // A quiet start: no change that the short window can show.
    assert_eq!(model.state()[0], RATE_FLOOR_PPT);
    for number in 33..=200 {
        let raw = number * INTERVAL;
        let width = 1_100 + generator.below(500);
        model.add(Sample::bracket(raw, truth(raw + width / 2), raw + width).unwrap());
    }
    // The halves of the window differ by about 0.8 ppm, and their uncertainty is about 0.4 ppm.
    let [rate_bound, change, _, _] = model.state();
    assert!(change > RATE_FLOOR_PPT / 4, "{change}");
    assert!(rate_bound > RATE_FLOOR_PPT, "{rate_bound}");
}

#[test]
fn a_step_of_the_raw_clock_makes_readings_unknown_until_a_check_passes() {
    let mut path = Reference::new(1_800_000_000_000_000_000);
    let mut generator = Generator(0x2545_f491_4f6c_dd1d);
    let mut model = Model::new(RATE_FLOOR_PPT, AGE_LIMIT);
    let mut entries = Vec::new();
    for number in 1..=40 {
        entries.push(model.add(path.sample(number * INTERVAL, &mut generator)).0);
    }
    // A suspend of 5 ms: the raw clock stopped, so the reference is 5 ms further at each later
    // raw instant.
    path.step = 5_000_000;
    path.step_at = 40 * INTERVAL + 1;
    let mut checks = Vec::new();
    for number in 41..=44 {
        let (entry, check) = model.add(path.sample(number * INTERVAL, &mut generator));
        entries.push(entry);
        checks.push(check);
    }
    assert_eq!(checks, [Check::Missed, Check::Started, Check::Passed, Check::Passed]);
    // No reading from the samples of the miss and of the new start has a bound.
    for entry in &entries[40..42] {
        assert_eq!(model::read(entry, entry.sample.raw, AGE_LIMIT), None);
    }
    // No mark from the last sample before the step to the first passed check has a confirmed
    // reading: the first pair missed its check, and the second has no prediction.
    for pair in entries[39..42].windows(2) {
        let raw = pair[0].sample.raw + INTERVAL / 2;
        assert_eq!(model::confirm(&pair[0], &pair[1], raw, AGE_LIMIT), None);
    }
    let raw = entries[42].sample.raw + INTERVAL / 2;
    let confirmed = model::confirm(&entries[42], &entries[43], raw, AGE_LIMIT).unwrap();
    assert!(contains(confirmed, path.at(raw)));
}

#[test]
fn a_model_older_than_its_age_limit_has_no_bound() {
    let path = Reference::new(1_800_000_000_000_000_000);
    let mut generator = Generator(0x1234_5678_9abc_def1);
    let mut model = Model::new(RATE_FLOOR_PPT, AGE_LIMIT);
    let mut newest = Entry::default();
    for number in 1..=10 {
        newest = model.add(path.sample(number * INTERVAL, &mut generator)).0;
    }
    let raw = newest.sample.raw;
    assert!(model::read(&newest, raw + AGE_LIMIT, AGE_LIMIT).is_some());
    assert_eq!(model::read(&newest, raw + AGE_LIMIT + 1, AGE_LIMIT), None);
    // A sample after a gap beyond the age limit starts a new model.
    let (_, check) = model.add(path.sample(raw + AGE_LIMIT + 1 + INTERVAL / 2, &mut generator));
    assert_eq!(check, Check::Started);
}

/// A model file in the directory of temporary files, which the drop removes.
struct ModelFile(PathBuf);

impl ModelFile {
    fn new(name: &str, boot: [u64; 2]) -> (Self, Mapping) {
        let path = std::env::temp_dir().join(format!("rsasync-{name}-{}", std::process::id()));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o644)
            .open(&path)
            .unwrap();
        file.set_len((WORDS * 8) as u64).unwrap();
        let mapping = Mapping::new(&file, Access::Write).unwrap();
        file::reset(
            mapping.words(),
            Header {
                source: Source::PtpClock,
                age_limit: AGE_LIMIT,
                interval: INTERVAL,
                boot,
            },
        );
        (Self(path), mapping)
    }

    fn open(&self) -> Result<MeasuredClock, OpenError> {
        let writer = fs::metadata(&self.0).unwrap().uid();
        MeasuredClock::open(&[self.0.as_path()], writer)
    }
}

impl Drop for ModelFile {
    fn drop(&mut self) {
        fs::remove_file(&self.0).unwrap();
    }
}

#[test]
fn a_measured_clock_reads_the_model_that_a_publisher_wrote_in_its_file() {
    let (model_file, mapping) = ModelFile::new("model", sys::boot().unwrap());
    let clock = model_file.open().unwrap();
    // With no sample, a reading falls back to the kernel.
    assert_eq!(clock.read().0.source(), ReadingSource::SystemClock);

    // Samples up to now on the raw clock of this host, from a known path.
    let raw = RawClock::new().unwrap();
    let path = Reference::new(1_800_000_000_000_000_000);
    let mut generator = Generator(0x0bad_cafe_f00d_d00d);
    let mut model = Model::new(RATE_FLOOR_PPT, AGE_LIMIT);
    let start = raw.now().as_nanos();
    // The error of the reference against UTC changes with each sample, as an NTP server gives it.
    for number in 0..4 {
        let mut entry = model
            .add(path.sample(start - (4 - number) * INTERVAL, &mut generator))
            .0;
        entry.reference_error = Some(40_000);
        file::publish(mapping.words(), &entry);
    }
    let (reading, mark) = clock.read();
    let truth = Duration::from_nanos(path.at(mark.0));
    assert_eq!(reading.source(), ReadingSource::PtpClock);
    assert!(reading.relative_bound().unwrap() < Duration::from_millis(1));
    // The bound against UTC adds the error of the reference.
    assert_eq!(
        reading.bound(),
        Some(reading.relative_bound().unwrap() + Duration::from_micros(40))
    );
    assert!(reading.estimate().abs_diff(truth) <= reading.relative_bound().unwrap());

    // A mark after the newest sample waits for the next one, which confirms it.
    assert_eq!(
        clock.confirm(mark),
        Confirmation::Pending(Duration::from_nanos(INTERVAL))
    );
    let mut entry = model.add(path.sample(mark.0 + INTERVAL / 2, &mut generator)).0;
    entry.reference_error = Some(50_000);
    file::publish(mapping.words(), &entry);
    let Confirmation::Confirmed(confirmed) = clock.confirm(mark) else {
        panic!("{:?}", clock.confirm(mark));
    };
    assert!(confirmed.estimate().abs_diff(truth) <= confirmed.relative_bound().unwrap());
    // A confirmed reading takes the larger error of its two samples.
    assert_eq!(
        confirmed.bound(),
        Some(confirmed.relative_bound().unwrap() + Duration::from_micros(50))
    );
    assert!(confirmed.relative_bound() <= reading.relative_bound());
    // A mark before the kept samples has expired.
    assert_eq!(clock.confirm(Mark(start - 10 * INTERVAL)), Confirmation::Expired);

    // The elapsed time from a mark between two samples to `mark`, in either order.
    let earlier = Mark(start - 2 * INTERVAL - INTERVAL / 3);
    let Elapsed::Bounded { elapsed, bound } = clock.elapsed(mark, earlier) else {
        panic!("{:?}", clock.elapsed(mark, earlier));
    };
    let truth = Duration::from_nanos(path.at(mark.0) - path.at(earlier.0));
    assert!(
        elapsed.abs_diff(truth) <= bound,
        "{elapsed:?} within {bound:?}, truth {truth:?}"
    );
    // A mark after the newest sample waits for the next one, and a mark before the kept samples
    // has expired.
    let after = Mark(entry.sample.raw + 1);
    assert_eq!(
        clock.elapsed(earlier, after),
        Elapsed::Pending(Duration::from_nanos(INTERVAL))
    );
    assert_eq!(clock.elapsed(Mark(start - 10 * INTERVAL), mark), Elapsed::Expired);
}

#[test]
fn a_model_file_that_another_user_can_write_is_refused() {
    let (model_file, _mapping) = ModelFile::new("untrusted", sys::boot().unwrap());
    let writer = fs::metadata(&model_file.0).unwrap().uid();
    assert_eq!(
        MeasuredClock::open(&[model_file.0.as_path()], writer + 1).unwrap_err(),
        OpenError::Untrusted
    );
    for mode in [0o664, 0o646] {
        fs::set_permissions(&model_file.0, fs::Permissions::from_mode(mode)).unwrap();
        assert_eq!(model_file.open().unwrap_err(), OpenError::Untrusted, "{mode:o}");
    }
}

#[test]
fn a_model_file_of_an_earlier_boot_gives_no_bound() {
    let [low, high] = sys::boot().unwrap();
    let (model_file, mapping) = ModelFile::new("boot", [low, high ^ 1]);
    let raw = RawClock::new().unwrap();
    let path = Reference::new(1_800_000_000_000_000_000);
    let mut generator = Generator(0x5eed_5eed_5eed_5eed);
    let mut model = Model::new(RATE_FLOOR_PPT, AGE_LIMIT);
    let start = raw.now().as_nanos();
    for number in 0..4 {
        let entry = model
            .add(path.sample(start - (4 - number) * INTERVAL, &mut generator))
            .0;
        file::publish(mapping.words(), &entry);
    }
    let clock = model_file.open().unwrap();
    let (reading, mark) = clock.read();
    // The raw instants of the samples are of another boot, so the kernel gives the reading.
    assert_eq!(reading.source(), ReadingSource::SystemClock);
    assert_eq!(clock.confirm(mark), Confirmation::Unknown);
}

/// The NTP time of the POSIX time 1_800_000_000.25 s: era 0, with a fraction of a quarter.
const SERVER_TIME: u64 = ((1_800_000_000 + 2_208_988_800) << 32) | 0x4000_0000;

/// A valid reply to `request`: the server received it and sent the reply at [`SERVER_TIME`], with a
/// root delay of 31.25 ms and a root dispersion of 3.90625 ms.
fn reply(request: &[u8; 48]) -> [u8; 48] {
    let mut reply = [0; 48];
    // Leap indicator 0, version 4, mode 4, stratum 2, the poll of the request (2^0 s), and a
    // precision of 2^-20 s: the order of RFC 5905, figure 8.
    reply[..4].copy_from_slice(&[0b00_100_100, 2, 0, (-20_i8).cast_unsigned()]);
    reply[4..8].copy_from_slice(&0x0800_u32.to_be_bytes());
    reply[8..12].copy_from_slice(&0x0100_u32.to_be_bytes());
    reply[24..32].copy_from_slice(&request[40..48]);
    reply[32..40].copy_from_slice(&SERVER_TIME.to_be_bytes());
    reply[40..48].copy_from_slice(&SERVER_TIME.to_be_bytes());
    reply
}

/// One sample from a local server that answers the request with `answer`, from its own address,
/// or from another one with `elsewhere`.
fn sample_of(answer: fn(&mut [u8; 48]), elsewhere: bool) -> Result<(Sample, u64), SampleError> {
    let server = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    server.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut client = Server::new(server.local_addr().unwrap(), ChaCha20Rng::from_seed([7; 32])).unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut request = [0; 48];
            let (_, from) = server.recv_from(&mut request).unwrap();
            let mut reply = reply(&request);
            answer(&mut reply);
            let other = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            (if elsewhere { &other } else { &server })
                .send_to(&reply, from)
                .unwrap();
        });
        client.sample(RawClock::new().unwrap(), 1)
    })
}

#[test]
fn an_ntp_reply_gives_a_sample_only_after_each_check_and_each_failure_gives_its_reason() {
    let (sample, error) = sample_of(|_| {}, false).unwrap();
    // The time of the server, and half the root delay plus the dispersion.
    assert_eq!(sample.reference, 1_800_000_000_250_000_000);
    assert_eq!(error, 15_625_000 + 3_906_250);
    // A change of the valid reply, and the reason of the exchange.
    type Case = (fn(&mut [u8; 48]), SampleError);
    let cases: [Case; 9] = [
        (|reply| reply[31] ^= 1, SampleError::Reply(ReplyError::Origin)),
        (|reply| reply[0] = 0b00_100_011, SampleError::Reply(ReplyError::Mode)),
        (|reply| reply[0] = 0b00_011_100, SampleError::Reply(ReplyError::Version)),
        (
            |reply| reply[0] = 0b11_100_100,
            SampleError::Reply(ReplyError::Unsynchronized),
        ),
        (|reply| reply[1] = 16, SampleError::Reply(ReplyError::Stratum)),
        (
            |reply| reply[1..16].copy_from_slice(b"\0\0\0\0\0\0\0\0\0\0\0RATE"),
            SampleError::Kiss(*b"RATE"),
        ),
        (|reply| reply[40..48].fill(0), SampleError::Reply(ReplyError::Time)),
        (
            |reply| reply[8..12].copy_from_slice(&0x0001_0000_u32.to_be_bytes()),
            SampleError::Reply(ReplyError::RootDistance),
        ),
        // The server says that it held the request 1 s, longer than the round trip on loopback.
        (
            |reply| reply[40..48].copy_from_slice(&(SERVER_TIME + (1 << 32)).to_be_bytes()),
            SampleError::Reply(ReplyError::Time),
        ),
    ];
    for (number, (answer, reason)) in cases.into_iter().enumerate() {
        assert_eq!(sample_of(answer, false).unwrap_err(), reason, "case {number}");
    }
    // The kernel drops a reply from another address, so the exchange waits until its timeout.
    assert_eq!(sample_of(|_| {}, true).unwrap_err(), SampleError::Timeout);
}

#[test]
fn the_bracket_of_an_ntp_sample_is_half_the_round_trip_plus_the_precision_of_the_server() {
    let mut reply = reply(&[0; 48]);
    reply[24..32].copy_from_slice(&1_u64.to_be_bytes());
    // A round trip of 1 µs, and a server that did not hold the request.
    let (sample, _) = ntp::check(&reply, 1, 1_000, 2_000, 1_800_000_000).unwrap();
    // 500 ns, plus 2^-20 s rounded up to 954 ns, plus a few ns of rounding. The poll (2^0 s)
    // would add 1 s.
    assert!(
        (500 + 954..500 + 954 + 8).contains(&sample.half),
        "half {} ns",
        sample.half
    );
}

#[test]
fn an_ntp_time_takes_the_era_nearest_to_the_system_clock() {
    // 2040-01-01, POSIX 2_208_988_800 s, is in NTP era 1: 4_417_977_600 s less 2^32.
    let era_one = (4_417_977_600_u64 - (1 << 32)) << 32 | 0x8000_0000;
    let mut reply = reply(&[0; 48]);
    reply[24..32].copy_from_slice(&1_u64.to_be_bytes());
    reply[32..40].copy_from_slice(&era_one.to_be_bytes());
    reply[40..48].copy_from_slice(&era_one.to_be_bytes());
    // A system clock in 2040 puts the time in era 1. A system clock in 1971, more than 68 years
    // before, puts it in era 0: in 1903, before the Unix epoch.
    let (sample, _) = ntp::check(&reply, 1, 1_000, 2_000, 2_208_988_800).unwrap();
    assert_eq!(sample.reference, 2_208_988_800_500_000_000);
    assert_eq!(
        ntp::check(&reply, 1, 1_000, 2_000, 31_536_000).unwrap_err(),
        SampleError::Reply(ReplyError::Time)
    );
}

#[test]
fn an_ntp_publisher_publishes_readings_with_the_error_that_its_server_gives() {
    let server = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    server.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let address = server.local_addr().unwrap();
    let (model_file, _mapping) = ModelFile::new("ntp", sys::boot().unwrap());
    let settings = PublisherSettings::ntp(1_000).reads(1, 20);
    let generator = || ChaCha20Rng::from_seed([9; 32]);
    // The server gives its error, and its time is UTC.
    assert_eq!(
        Publisher::ntp(
            address,
            &model_file.0,
            settings.reference_error(Duration::from_micros(1)),
            generator()
        )
        .unwrap_err(),
        OpenError::Settings
    );
    let mut publisher = Publisher::ntp(address, &model_file.0, settings, generator()).unwrap();
    let checks: Vec<_> = std::thread::scope(|scope| {
        // A server whose clock is the raw clock of this host, from a POSIX time of 1.8 * 10^9 s:
        // a reference with no step, which the civil clock of a test host does not promise. Its
        // fifth reply is a kiss.
        scope.spawn(|| {
            let raw = RawClock::new().unwrap();
            for number in 0..5 {
                let mut request = [0; 48];
                let (_, from) = server.recv_from(&mut request).unwrap();
                let now = 1_800_000_000_000_000_000 + raw.now().as_nanos();
                let time =
                    ((now / 1_000_000_000 + 2_208_988_800) << 32) | (((now % 1_000_000_000) << 32) / 1_000_000_000);
                let mut reply = reply(&request);
                reply[32..40].copy_from_slice(&time.to_be_bytes());
                reply[40..48].copy_from_slice(&time.to_be_bytes());
                if number == 4 {
                    reply[1..16].copy_from_slice(b"\0\0\0\0\0\0\0\0\0\0\0RATE");
                }
                server.send_to(&reply, from).unwrap();
            }
        });
        (0..5)
            .map(|_| {
                std::thread::sleep(publisher.next_sample());
                publisher.sample()
            })
            .collect()
    });
    assert_eq!(
        checks,
        [
            Ok(Check::Started),
            Ok(Check::Started),
            Ok(Check::Passed),
            Ok(Check::Passed),
            Err(SampleError::Kiss(*b"RATE")),
        ]
    );
    // The kiss doubled the interval of 50 ms, and the model file gives it to a pending reader.
    let clock = model_file.open().unwrap();
    assert_eq!(
        clock.confirm(Mark(u64::MAX)),
        Confirmation::Pending(Duration::from_millis(100))
    );
    let (reading, _) = clock.read();
    assert_eq!(reading.source(), ReadingSource::NtpServer);
    assert_eq!(
        reading.bound(),
        Some(reading.relative_bound().unwrap() + Duration::from_nanos(15_625_000 + 3_906_250))
    );
}
