//! The model of measured physical time: samples of a reference against the raw clock, the rate
//! that they measure, the check of each prediction, and the readings of the model.
//!
//! Times are integer nanoseconds, and rates are parts per 10^12 (ppt). A product of a time and a
//! rate is an `i128` or a `u128`, so no step can overflow.

use super::Check;

/// One part per 10^12, the unit of a rate.
const PPT: u128 = 1_000_000_000_000;

/// The kept samples: the window of the measured rate and of the rate bound, and the marks that a
/// confirmed reading can still use.
pub(super) const KEPT: usize = 128;

/// The rate bound in use is at least this multiple of the largest rate change that the window
/// measures, so a change near the bound raises it.
const RATE_MARGIN: u64 = 4;

/// A measured rate beyond 1000 ppm against the reference is a fault. The frequency limit of the
/// Linux kernel itself is 500 ppm.
const RATE_LIMIT_PPT: u64 = 1_000_000_000;

/// One measurement: the reference time at the midpoint of a bracket on the raw clock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Sample {
    /// The midpoint of the bracket on the raw clock.
    pub(super) raw: u64,
    /// The bound of the error of `reference` at `raw`: half the bracket.
    pub(super) half: u64,
    /// The time of the reference, in nanoseconds since the Unix epoch.
    pub(super) reference: u64,
}

impl Sample {
    /// The sample of a reference that gave `reference` between the raw instants `before` and
    /// `after`, or `None` when the bracket runs back.
    pub(super) fn bracket(before: u64, reference: u64, after: u64) -> Option<Self> {
        let width = after.checked_sub(before)?;
        let half = width.div_ceil(2);
        Some(Self {
            raw: before + width / 2,
            // The reference took its time at most `half` from the midpoint on the raw clock. The
            // reference moves at most `RATE_LIMIT_PPT` faster in that time.
            half: half + half.div_ceil(1000),
            reference,
        })
    }

    /// The sample of an NTP exchange: a request that left at the raw instant `sent`, and its reply
    /// that came at `received`. The server received the request at `server_received` and sent the
    /// reply at `server_sent`, each within `precision` of its time. `None` when the server held the
    /// request longer than the round trip, or a time runs back.
    #[cfg(feature = "ntp")]
    pub(super) fn exchange(
        sent: u64,
        server_received: u64,
        server_sent: u64,
        received: u64,
        precision: u64,
    ) -> Option<Self> {
        let round_trip = received.checked_sub(sent)?;
        let held = server_sent.checked_sub(server_received)?;
        // The middle of the two times of the server is at most this far from the middle of the
        // round trip on the raw clock.
        let half = round_trip.checked_sub(held)?.div_ceil(2);
        Some(Self {
            raw: sent + round_trip / 2,
            // The reference moves at most `RATE_LIMIT_PPT` faster over the round trip, and 2 ns
            // for the rounding of the two middles.
            half: half + round_trip.div_ceil(1000) + precision + 2,
            reference: server_received + held / 2,
        })
    }
}

/// A sample as the model file publishes it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Entry {
    /// The number of the sample, from 1. 0 is no sample.
    pub(super) number: u64,
    pub(super) sample: Sample,
    /// The rate of the reference against the raw clock, less 1, from this sample to the next.
    pub(super) rate_ppt: i64,
    /// The bound of the error of `rate_ppt` until the next sample: the rate bound in use, plus the
    /// uncertainty of the measured rate.
    pub(super) rate_bound_ppt: u64,
    /// The sample passed the check of the prediction from the sample before it. A reading from
    /// the sample has a bound only then.
    pub(super) checked: bool,
    /// The error of the reference against UTC at the sample, in nanoseconds, when it is known.
    /// The publisher sets it: the model does not use it.
    pub(super) reference_error: Option<u64>,
}

/// A kept sample, with the facts that only the publisher uses.
#[derive(Clone, Copy, Debug, Default)]
struct Kept {
    entry: Entry,
    /// The sample as measured. The check and the rate use it, so that no published sample, which
    /// can be the intersection with a prediction, feeds the next one.
    bracket: Sample,
    /// The uncertainty of the measured rate of the entry.
    uncertainty_ppt: u64,
    /// The change of the rate from the older half of the window to the newer half, at the entry:
    /// at least this much, after the uncertainty of both halves.
    change_ppt: u64,
    /// The uncertainty of that change.
    change_uncertainty_ppt: u64,
}

/// The model of one publisher.
#[derive(Debug)]
pub(super) struct Model {
    rate_floor_ppt: u64,
    age_limit: u64,
    kept: [Kept; KEPT],
    /// The number of the newest sample, 0 before the first one.
    newest: u64,
    /// The number of the first sample of the current model.
    first: u64,
}

impl Model {
    pub(super) fn new(rate_floor_ppt: u64, age_limit: u64) -> Self {
        Self {
            rate_floor_ppt,
            age_limit,
            kept: [Kept::default(); KEPT],
            newest: 0,
            first: 1,
        }
    }

    fn kept(&self, number: u64) -> &Kept {
        &self.kept[slot(number)]
    }

    /// Adds `sample`, checks the prediction of the sample before it, and gives the entry to
    /// publish.
    pub(super) fn add(&mut self, sample: Sample) -> (Entry, Check) {
        let number = self.newest + 1;
        let mut check = Check::Started;
        let mut published = sample;
        let previous = Entry {
            sample: self.kept(self.newest).bracket,
            ..self.kept(self.newest).entry
        };
        let delta = sample.raw.checked_sub(previous.sample.raw).filter(|&delta| delta > 0);
        match delta {
            Some(delta) if self.newest > 0 && delta <= self.age_limit => {
                if self.newest > self.first {
                    let predicted = predict(&previous, sample.raw);
                    // The prediction with its bound, and 2 ns for the rounding of the prediction and
                    // of the midpoint of the sample.
                    let allowance =
                        i128::from(previous.sample.half) + scale(delta, previous.rate_bound_ppt).cast_signed() + 2;
                    let reference = i128::from(sample.reference);
                    let half = i128::from(sample.half);
                    let low = (predicted - allowance).max(reference - half);
                    let high = (predicted + allowance).min(reference + half);
                    if low <= high {
                        check = Check::Passed;
                        // Both hold the reference at the sample, so their intersection does: one
                        // slow NTP reply then widens no reading.
                        let estimate = low + (high - low) / 2;
                        if let Ok(reference) = u64::try_from(estimate) {
                            published = Sample {
                                raw: sample.raw,
                                half: clamp((high - estimate).cast_unsigned()),
                                reference,
                            };
                        }
                    } else {
                        check = Check::Missed;
                        self.first = number;
                    }
                }
            }
            _ => self.first = number,
        }
        // The rate from the oldest kept sample of the current model.
        let oldest = self.first.max(number.saturating_sub(KEPT as u64 - 1));
        let start = self.kept(oldest).bracket;
        let (mut rate_ppt, uncertainty_ppt) = if oldest < number { rate(&start, &sample) } else { (0, 0) };
        // A rate beyond the limit by more than its uncertainty is a fault. Short of that, the true
        // rate is within the limit, so the rate moves to the limit, which keeps it within its
        // uncertainty of the true rate: an NTP server with wide brackets measures a first rate with
        // an uncertainty of thousands of ppm.
        let limit = i128::from(RATE_LIMIT_PPT);
        if rate_ppt.unsigned_abs() > limit.cast_unsigned() + u128::from(uncertainty_ppt) {
            check = Check::Missed;
            self.first = number;
            rate_ppt = 0;
        }
        rate_ppt = rate_ppt.clamp(-limit, limit);
        // The change of the rate: the older half of the window against the newer half. One
        // interval cannot show it, because the brackets are larger than a change over 125 ms.
        let (change_ppt, change_uncertainty_ppt) = match number.checked_sub(oldest) {
            Some(count) if check != Check::Missed && count >= 4 => {
                let middle = self.kept(oldest + count / 2).bracket;
                let (older, older_uncertainty) = rate(&start, &middle);
                let (newer, newer_uncertainty) = rate(&middle, &sample);
                let uncertainty = older_uncertainty.saturating_add(newer_uncertainty);
                (clamp(newer.abs_diff(older)).saturating_sub(uncertainty), uncertainty)
            }
            _ => (0, 0),
        };
        let entry = Entry {
            number,
            sample: published,
            // Within `RATE_LIMIT_PPT`, so within an `i64`.
            rate_ppt: i64::try_from(rate_ppt).unwrap_or(0),
            rate_bound_ppt: self.rate_bound(change_ppt).saturating_add(uncertainty_ppt),
            checked: check == Check::Passed,
            reference_error: None,
        };
        self.kept[slot(number)] = Kept {
            entry,
            bracket: sample,
            uncertainty_ppt,
            change_ppt,
            change_uncertainty_ppt,
        };
        self.newest = number;
        (entry, check)
    }

    /// The rate bound in use: the floor, or the margin above the largest change of the window.
    fn rate_bound(&self, change_ppt: u64) -> u64 {
        self.rate_floor_ppt
            .max(self.largest_change(change_ppt).saturating_mul(RATE_MARGIN))
    }

    /// The largest rate change of the window, at least `change_ppt`.
    fn largest_change(&self, change_ppt: u64) -> u64 {
        self.kept.iter().map(|kept| kept.change_ppt).fold(change_ppt, u64::max)
    }

    /// The rate bound in use, the largest rate change of the window, the uncertainty of the newest
    /// change, and the uncertainty of the newest rate, each in ppt.
    pub(super) fn state(&self) -> [u64; 4] {
        let newest = self.kept(self.newest);
        [
            self.rate_bound(0),
            self.largest_change(0),
            newest.change_uncertainty_ppt,
            newest.uncertainty_ppt,
        ]
    }
}

/// The rate from `start` to `end`, less 1, and its uncertainty: the two half brackets over the
/// time between them. `(0, 0)` when `end` is not after `start`.
fn rate(start: &Sample, end: &Sample) -> (i128, u64) {
    let raw = match end.raw.checked_sub(start.raw) {
        Some(raw) if raw > 0 => i128::from(raw),
        _ => return (0, 0),
    };
    let difference = i128::from(end.reference) - i128::from(start.reference) - raw;
    let halves = u128::from(start.half) + u128::from(end.half);
    (
        difference * PPT.cast_signed() / raw,
        clamp((halves * PPT).div_ceil(raw.cast_unsigned())),
    )
}

/// The slot of the sample `number` in a ring of [`KEPT`].
pub(super) fn slot(number: u64) -> usize {
    // The remainder is below `KEPT`, a `usize`.
    usize::try_from(number % KEPT as u64).unwrap_or(0)
}

/// The prediction of the reference at `raw` from `entry`.
fn predict(entry: &Entry, raw: u64) -> i128 {
    let age = i128::from(raw) - i128::from(entry.sample.raw);
    i128::from(entry.sample.reference) + age + age * i128::from(entry.rate_ppt) / PPT.cast_signed()
}

/// `time` times `rate_ppt`, in nanoseconds, rounded up.
fn scale(time: u64, rate_ppt: u64) -> u128 {
    (u128::from(time) * u128::from(rate_ppt)).div_ceil(PPT)
}

/// `value` as a `u64`, at most `u64::MAX`.
fn clamp(value: u128) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

/// The estimate and the bound relative to the reference of a reading at `raw` from `entry`, or
/// `None` when the entry did not pass its check, or is further than `age_limit` from `raw`.
pub(super) fn read(entry: &Entry, raw: u64, age_limit: u64) -> Option<(u64, u64)> {
    let age = raw.abs_diff(entry.sample.raw);
    if !entry.checked || age > age_limit {
        return None;
    }
    let estimate = u64::try_from(predict(entry, raw)).ok()?;
    // The bracket, the rate bound over the age, and 1 ns for the rounding of the prediction.
    let bound = u128::from(entry.sample.half) + scale(age, entry.rate_bound_ppt) + 1;
    Some((estimate, clamp(bound)))
}

/// The confirmed reading at `raw` from the entries `before` and `after` that bracket it: the
/// intersection of the prediction forward from `before` and the prediction back from `after`.
/// `None` when `after` did not pass the check of the prediction from `before`.
pub(super) fn confirm(before: &Entry, after: &Entry, raw: u64, age_limit: u64) -> Option<(u64, u64)> {
    let gap = after.sample.raw.checked_sub(before.sample.raw)?;
    if !after.checked
        || after.number != before.number + 1
        || gap > age_limit
        || !(before.sample.raw..=after.sample.raw).contains(&raw)
    {
        return None;
    }
    let forward = predict(before, raw);
    let forward_bound =
        i128::from(before.sample.half) + scale(raw - before.sample.raw, before.rate_bound_ppt).cast_signed() + 1;
    // The prediction back from `after`, at the rate of `before`, which held over the gap.
    let back_age = i128::from(after.sample.raw - raw);
    let back =
        i128::from(after.sample.reference) - back_age - back_age * i128::from(before.rate_ppt) / PPT.cast_signed();
    let back_bound =
        i128::from(after.sample.half) + scale(after.sample.raw - raw, before.rate_bound_ppt).cast_signed() + 1;
    let low = (forward - forward_bound).max(back - back_bound);
    let high = (forward + forward_bound).min(back + back_bound);
    if low > high {
        return None;
    }
    let estimate = low + (high - low) / 2;
    Some((u64::try_from(estimate).ok()?, clamp((high - estimate).cast_unsigned())))
}

/// The elapsed reference time from the raw instant `start` to `end`, and its bound, from the
/// entries with the numbers `first` to `last` that `entry` gives. `first` is at or before `start`,
/// and `last` is after `end`. `None` when an entry after `first` did not pass its check: a stop of
/// the raw clock, a step of the reference, or a new model lies between the instants.
///
/// Two estimates hold, and the result is their intersection. One is the raw time of each interval
/// at the rate of its entry, with the rate bound of that entry, as for an immediate reading. It is
/// narrow over a short span. The other is the difference of the confirmed readings at `start` and
/// at `end`, whose bound does not grow with the span.
pub(super) fn elapsed(
    first: u64,
    last: u64,
    entry: impl Fn(u64) -> Option<Entry>,
    start: u64,
    end: u64,
    age_limit: u64,
) -> Option<(u64, u64)> {
    let (mut sum, mut bound) = (0_i128, 0_u128);
    let mut before = entry(first)?;
    for number in first + 1..=last {
        let after = entry(number)?;
        if !after.checked {
            return None;
        }
        let raw = end.min(after.sample.raw).saturating_sub(start.max(before.sample.raw));
        let raw_i = i128::from(raw);
        sum += raw_i + raw_i * i128::from(before.rate_ppt) / PPT.cast_signed();
        // 1 ns for the rounding of each interval.
        bound += scale(raw, before.rate_bound_ppt) + 1;
        before = after;
    }
    let (at_start, start_bound) = confirm(&entry(first)?, &entry(first + 1)?, start, age_limit)?;
    let (at_end, end_bound) = confirm(&entry(last - 1)?, &entry(last)?, end, age_limit)?;
    let difference = i128::from(at_end) - i128::from(at_start);
    let difference_bound = i128::from(start_bound) + i128::from(end_bound);
    let bound = bound.cast_signed();
    // The reference does not run back in one model.
    let low = (sum - bound).max(difference - difference_bound).max(0);
    let high = (sum + bound).min(difference + difference_bound);
    if low > high {
        return None;
    }
    let estimate = low + (high - low) / 2;
    Some((
        clamp(estimate.cast_unsigned()),
        clamp((high - estimate).cast_unsigned()),
    ))
}
