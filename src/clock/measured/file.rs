//! The layout of a model file: a header and the ring of kept entries, each a 64-bit word, under
//! one sequence lock. Each word is little-endian, as on each supported target.

use crate::sync::atomic::{AtomicU64, Ordering};

use super::model::{self, Entry, KEPT, Sample, slot};
use super::sequence;

/// The first word of a model file: "rsasyncT".
const MAGIC: u64 = u64::from_le_bytes(*b"rsasyncT");
/// The version of this layout. A reader reads only its own version. Version 2 moved the error of
/// the reference from the header to each entry, because an NTP server gives it with each reply.
const VERSION: u64 = 2;

const MAGIC_WORD: usize = 0;
const VERSION_WORD: usize = 1;
const SEQUENCE_WORD: usize = 2;
const SOURCE_WORD: usize = 3;
const AGE_LIMIT_WORD: usize = 4;
const INTERVAL_WORD: usize = 5;
/// The number of the newest entry, or 0 for none.
const NEWEST_WORD: usize = 6;
/// The boot of the raw clock of the entries, in two words.
const BOOT_WORDS: [usize; 2] = [7, 8];
const HEADER_WORDS: usize = 9;
/// The words of an entry: its number, raw instant, half bracket, reference time, rate, rate
/// bound, check, and the error of the reference against UTC in nanoseconds, or `UNKNOWN`.
const ENTRY_WORDS: usize = 8;
/// The words of a model file.
pub(super) const WORDS: usize = HEADER_WORDS + ENTRY_WORDS * KEPT;
/// An unknown error of the reference.
const UNKNOWN: u64 = u64::MAX;

/// The words of a model file.
pub(super) type Words = [AtomicU64; WORDS];

/// The reference of a model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Source {
    PtpClock = 1,
    NtpServer = 2,
}

/// The facts of a model that do not change while one publisher writes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Header {
    pub(super) source: Source,
    pub(super) age_limit: u64,
    /// The time between two samples.
    pub(super) interval: u64,
    /// The boot ID of the kernel. The raw instants of the entries compare only in this boot.
    pub(super) boot: [u64; 2],
}

/// What a reader finds for a raw instant.
#[derive(Clone, Copy, Debug)]
pub(super) enum Pair {
    /// The two entries that bracket the instant.
    Found(Entry, Entry),
    /// The instant is after the newest entry, at this raw instant.
    Pending(u64),
    /// The kept entries do not reach back to the instant.
    Expired,
}

/// What a reader finds for the elapsed time between two raw instants.
#[derive(Clone, Copy, Debug)]
pub(super) enum Span {
    /// The entries reach over both instants: the elapsed reference time and its bound, or `None`
    /// when an entry between them did not pass its check.
    Found(Option<(u64, u64)>),
    /// The later instant is after the newest entry, at this raw instant.
    Pending(u64),
    /// The kept entries do not reach back to the earlier instant.
    Expired,
}

/// Clears the entries and writes `header`, so a new publisher starts with no sample.
pub(super) fn reset(words: &Words, header: Header) {
    sequence::write(&words[SEQUENCE_WORD], || {
        let store = |word: usize, value: u64| words[word].store(value, Ordering::Relaxed);
        store(MAGIC_WORD, MAGIC);
        store(VERSION_WORD, VERSION);
        store(SOURCE_WORD, header.source as u64);
        store(AGE_LIMIT_WORD, header.age_limit);
        store(INTERVAL_WORD, header.interval);
        store(NEWEST_WORD, 0);
        for (word, value) in BOOT_WORDS.into_iter().zip(header.boot) {
            store(word, value);
        }
        for number in 0..KEPT {
            store(HEADER_WORDS + number * ENTRY_WORDS, 0);
        }
    });
}

/// Writes the interval of the samples after a change, so a pending reader asks again after it.
#[cfg(feature = "ntp")]
pub(super) fn set_interval(words: &Words, interval: u64) {
    sequence::write(&words[SEQUENCE_WORD], || {
        words[INTERVAL_WORD].store(interval, Ordering::Relaxed);
    });
}

/// Writes `entry` and makes it the newest.
pub(super) fn publish(words: &Words, entry: &Entry) {
    let base = HEADER_WORDS + slot(entry.number) * ENTRY_WORDS;
    let values = [
        entry.number,
        entry.sample.raw,
        entry.sample.half,
        entry.sample.reference,
        entry.rate_ppt.cast_unsigned(),
        entry.rate_bound_ppt,
        u64::from(entry.checked),
        entry.reference_error.unwrap_or(UNKNOWN),
    ];
    sequence::write(&words[SEQUENCE_WORD], || {
        for (word, value) in words[base..base + ENTRY_WORDS].iter().zip(values) {
            word.store(value, Ordering::Relaxed);
        }
        words[NEWEST_WORD].store(entry.number, Ordering::Relaxed);
    });
}

/// The header and the newest entry, or `None` when the file has another layout, or when each
/// copy met a write.
pub(super) fn newest(words: &Words) -> Option<(Header, Option<Entry>)> {
    sequence::read(&words[SEQUENCE_WORD], || {
        let header = header(words)?;
        let newest = load(words, NEWEST_WORD);
        Some((header, entry(words, newest)))
    })
    .flatten()
}

/// The header and the entries that bracket the raw instant `raw`, or `None` as for [`newest`].
pub(super) fn pair(words: &Words, raw: u64) -> Option<(Header, Pair)> {
    sequence::read(&words[SEQUENCE_WORD], || {
        let header = header(words)?;
        let pair = match at_or_before(words, raw) {
            // A new publisher with no sample yet.
            None if load(words, NEWEST_WORD) == 0 => Pair::Pending(0),
            None => Pair::Expired,
            Some(before) => entry(words, before.number + 1)
                .map_or(Pair::Pending(before.sample.raw), |after| Pair::Found(before, after)),
        };
        Some((header, pair))
    })
    .flatten()
}

/// The header and what the entries give for the elapsed time from the raw instant `start` to
/// `end`, `start <= end`, or `None` as for [`newest`].
pub(super) fn span(words: &Words, start: u64, end: u64) -> Option<(Header, Span)> {
    sequence::read(&words[SEQUENCE_WORD], || {
        let header = header(words)?;
        let span = match (at_or_before(words, start), at_or_before(words, end)) {
            (_, None) if load(words, NEWEST_WORD) == 0 => Span::Pending(0),
            (Some(first), Some(last)) => match entry(words, last.number + 1) {
                Some(after) => Span::Found(model::elapsed(
                    first.number,
                    after.number,
                    |number| entry(words, number),
                    start,
                    end,
                    header.age_limit,
                )),
                None => Span::Pending(last.sample.raw),
            },
            _ => Span::Expired,
        };
        Some((header, span))
    })
    .flatten()
}

/// The newest kept entry at or before the raw instant `raw`, or `None` when the kept entries do
/// not reach back to it. It looks at most at each kept entry.
fn at_or_before(words: &Words, raw: u64) -> Option<Entry> {
    let newest = load(words, NEWEST_WORD);
    (newest.saturating_sub(KEPT as u64 - 1).max(1)..=newest)
        .rev()
        .map_while(|number| entry(words, number))
        .find(|entry| entry.sample.raw <= raw)
}

fn load(words: &Words, word: usize) -> u64 {
    words[word].load(Ordering::Relaxed)
}

fn header(words: &Words) -> Option<Header> {
    if load(words, MAGIC_WORD) != MAGIC || load(words, VERSION_WORD) != VERSION {
        return None;
    }
    let source = match load(words, SOURCE_WORD) {
        1 => Source::PtpClock,
        2 => Source::NtpServer,
        _ => return None,
    };
    Some(Header {
        source,
        age_limit: load(words, AGE_LIMIT_WORD),
        interval: load(words, INTERVAL_WORD),
        boot: BOOT_WORDS.map(|word| load(words, word)),
    })
}

/// The entry with `number`, or `None` when its slot holds another sample.
fn entry(words: &Words, number: u64) -> Option<Entry> {
    let base = HEADER_WORDS + slot(number) * ENTRY_WORDS;
    let [found, raw, half, reference, rate, rate_bound, checked, error] =
        core::array::from_fn(|word| load(words, base + word));
    (number != 0 && found == number).then_some(Entry {
        number,
        sample: Sample { raw, half, reference },
        rate_ppt: rate.cast_signed(),
        rate_bound_ppt: rate_bound,
        checked: checked == 1,
        reference_error: (error != UNKNOWN).then_some(error),
    })
}
