//! Tests of the suspend offset of a raw mark, with the reads of a simulated system.

use alloc::vec::Vec;
use core::time::Duration;

use super::{RawMark, Read};

/// The nanoseconds that each read of a clock takes in the simulated system.
const READ_NS: u64 = 20;
/// The time between the two marks.
const BETWEEN_NS: u64 = 1_000_000_000;
/// The time of a suspend.
const SUSPEND_NS: u64 = 5_000_000_000;

/// A system that was never suspended before the test, so its suspend offset starts at 0. The raw
/// clock runs at the rate of `CLOCK_MONOTONIC` from another origin. Time passes by [`READ_NS`]
/// before each read, and a suspend before the read with the index `suspend_at` adds [`SUSPEND_NS`]
/// to the offset and to no other clock.
struct System {
    monotonic: u64,
    offset: u64,
    reads: usize,
    suspend_at: usize,
    /// The offset at each read of the raw clock.
    raw_offsets: Vec<u64>,
}

impl System {
    fn read(&mut self, clock: Read) -> u64 {
        if self.reads == self.suspend_at {
            self.offset += SUSPEND_NS;
        }
        self.reads += 1;
        self.monotonic += READ_NS;
        match clock {
            Read::Advances => self.monotonic + self.offset,
            Read::Pauses => self.monotonic,
            Read::Raw => {
                self.raw_offsets.push(self.offset);
                self.monotonic + 7_000_000
            }
        }
    }
}

/// Two marks [`BETWEEN_NS`] apart, with a suspend before each of their eight reads, and with none
/// (index 8). The suspended time holds each suspend between the two raw reads. A suspend during the
/// reads of a mark counts in full, and with no suspend between the first and the last read, the
/// suspended time is the time of three reads: two of the later mark and one of the earlier mark.
#[test]
fn the_suspended_time_of_two_raw_marks_holds_each_suspend_between_their_raw_reads() {
    for suspend_at in 0..=8 {
        let mut system = System {
            monotonic: 1_000_000,
            offset: 0,
            reads: 0,
            suspend_at,
            raw_offsets: Vec::new(),
        };
        let earlier = RawMark::read(|clock| system.read(clock));
        system.monotonic += BETWEEN_NS;
        let later = RawMark::read(|clock| system.read(clock));

        let elapsed = earlier.elapsed(later);
        assert_eq!(later.elapsed(earlier), elapsed, "either order");
        // The raw clock stops in a suspend: the time between the marks and four reads.
        assert_eq!(elapsed.raw, Duration::from_nanos(BETWEEN_NS + 4 * READ_NS));
        let between = system.raw_offsets[1] - system.raw_offsets[0];
        assert!(
            elapsed.suspended_max >= Duration::from_nanos(between),
            "a suspend before read {suspend_at}"
        );
        let counted = if (1..=7).contains(&suspend_at) { SUSPEND_NS } else { 0 };
        assert_eq!(
            elapsed.suspended_max,
            Duration::from_nanos(counted + 3 * READ_NS),
            "a suspend before read {suspend_at}"
        );
    }
}
