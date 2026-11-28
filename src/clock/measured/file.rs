//! The layout of a model file: a header and the ring of kept entries, each a 64-bit word, under
//! one sequence lock. Each word is little-endian, as on each supported target.

use crate::sync::atomic::{AtomicU64, Ordering};

use super::model::{Entry, KEPT, Sample, slot};
use super::sequence;

/// The first word of a model file: "rsasyncT".
const MAGIC: u64 = u64::from_le_bytes(*b"rsasyncT");
/// The version of this layout. A reader reads only its own version.
const VERSION: u64 = 1;

const MAGIC_WORD: usize = 0;
const VERSION_WORD: usize = 1;
const SEQUENCE_WORD: usize = 2;
const SOURCE_WORD: usize = 3;
/// The error of the reference against UTC, in nanoseconds, or `UNKNOWN`.
const ERROR_WORD: usize = 4;
const AGE_LIMIT_WORD: usize = 5;
const INTERVAL_WORD: usize = 6;
/// The number of the newest entry, or 0 for none.
const NEWEST_WORD: usize = 7;
/// The boot of the raw clock of the entries, in two words.
const BOOT_WORDS: [usize; 2] = [8, 9];
const HEADER_WORDS: usize = 10;
/// The words of an entry: its number, raw instant, half bracket, reference time, rate, rate
/// bound, and check.
const ENTRY_WORDS: usize = 7;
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
}

/// The facts of a model that do not change while one publisher writes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Header {
    pub(super) source: Source,
    /// The error of the reference against UTC, in nanoseconds, when the caller knows it.
    pub(super) reference_error: Option<u64>,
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

/// Clears the entries and writes `header`, so a new publisher starts with no sample.
pub(super) fn reset(words: &Words, header: Header) {
    sequence::write(&words[SEQUENCE_WORD], || {
        let store = |word: usize, value: u64| words[word].store(value, Ordering::Relaxed);
        store(MAGIC_WORD, MAGIC);
        store(VERSION_WORD, VERSION);
        store(SOURCE_WORD, header.source as u64);
        store(ERROR_WORD, header.reference_error.unwrap_or(UNKNOWN));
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
        let newest = load(words, NEWEST_WORD);
        if newest == 0 {
            // A new publisher with no sample yet.
            return Some((header, Pair::Pending(0)));
        }
        let mut after: Option<Entry> = None;
        // From the newest entry back, at most each kept entry.
        for number in (newest.saturating_sub(KEPT as u64 - 1).max(1)..=newest).rev() {
            let Some(before) = entry(words, number) else {
                break;
            };
            if before.sample.raw <= raw {
                return Some((
                    header,
                    after.map_or(Pair::Pending(before.sample.raw), |after| Pair::Found(before, after)),
                ));
            }
            after = Some(before);
        }
        Some((header, Pair::Expired))
    })
    .flatten()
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
        _ => return None,
    };
    let error = load(words, ERROR_WORD);
    Some(Header {
        source,
        reference_error: (error != UNKNOWN).then_some(error),
        age_limit: load(words, AGE_LIMIT_WORD),
        interval: load(words, INTERVAL_WORD),
        boot: BOOT_WORDS.map(|word| load(words, word)),
    })
}

/// The entry with `number`, or `None` when its slot holds another sample.
fn entry(words: &Words, number: u64) -> Option<Entry> {
    let base = HEADER_WORDS + slot(number) * ENTRY_WORDS;
    let [found, raw, half, reference, rate, rate_bound, checked] =
        core::array::from_fn(|word| load(words, base + word));
    (number != 0 && found == number).then_some(Entry {
        number,
        sample: Sample { raw, half, reference },
        rate_ppt: rate.cast_signed(),
        rate_bound_ppt: rate_bound,
        checked: checked == 1,
    })
}
