//! The TCP probe and its Tokio rival share this handler. Each connection has its own byte count.

use core::num::NonZeroU32;
use core::time::Duration;
use std::time::Instant;

/// Hold the worker once per interval of complete requests, across any number of reads.
#[derive(Clone, Copy)]
pub(crate) struct Stall {
    time: Duration,
    request: u64,
    interval: u64,
    progress: u64,
}

impl Stall {
    pub(crate) fn new(micros: u64, every: NonZeroU32, bytes: u32) -> Result<Self, &'static str> {
        if !(16..=4096).contains(&bytes) {
            return Err("use --bytes 16 to 4096 for a TCP request");
        }
        let request = u64::from(bytes);
        Ok(Self {
            time: Duration::from_micros(micros),
            request,
            interval: request * u64::from(every.get()),
            progress: 0,
        })
    }

    /// Spread periodic holds across connections.
    pub(crate) fn start(mut self, offset: u32) -> Self {
        self.progress = u64::from(offset) * self.request % self.interval;
        self
    }

    fn due(&mut self, count: usize) -> u64 {
        // The interval is at most 4096 times u32::MAX. Each read adds at most 16 KiB.
        let total = self.progress + count as u64;
        self.progress = total % self.interval;
        total / self.interval
    }

    pub(crate) fn handle(&mut self, count: usize) {
        for _ in 0..self.due(count) {
            let start = Instant::now();
            while start.elapsed() < self.time {
                core::hint::spin_loop();
            }
        }
    }
}

#[test]
fn a_split_request_and_coalesced_requests_pay_for_each_complete_interval() {
    let mut each = Stall::new(50, NonZeroU32::MIN, 1024).unwrap();
    assert_eq!([200, 823, 2049].map(|n| each.due(n)), [0, 0, 3]);
    let mut third = Stall::new(50, NonZeroU32::new(3).unwrap(), 16).unwrap().start(1);
    assert_eq!([31, 1, 111, 1].map(|n| third.due(n)), [0, 1, 2, 0]);
}
