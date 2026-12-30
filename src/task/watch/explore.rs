//! The named risk: a worker stops the alarm at its park while another thread wakes the monitor through that alarm. The
//! stop undoes the wake, and the monitor waits with no deadline while a worker runs, or after the close of its pool.

use std::io;

use loom::sync::{Arc, Condvar, Mutex};

use super::super::pool::INTERVAL;
use super::{Ordering, Watch};

/// The clock of the alarm stands still, at a time that pays for one alarm.
pub(super) const fn nanos() -> u64 {
    INTERVAL
}

/// A timer with no clock: it can be due at each time after it is set.
pub(super) struct Alarm {
    set: Mutex<bool>,
    changed: Condvar,
}

impl Alarm {
    pub(super) fn stopped() -> io::Result<Self> {
        Ok(Self {
            set: Mutex::new(false),
            changed: Condvar::new(),
        })
    }

    pub(super) fn after(&self, nanos: u64) {
        *self.set.lock().unwrap() = nanos > 0;
        self.changed.notify_one();
    }

    pub(super) fn ring(&self) {
        self.after(1);
    }

    pub(super) fn wait(&self) {
        let mut set = self.set.lock().unwrap();
        while !*set {
            set = self.changed.wait(set).unwrap();
        }
        *set = false;
    }
}

/// A worker comes back from its park in a quiet pool and parks again, while another thread wakes the monitor, as a close
/// does, or while a second worker comes back and stays. After a short mean gap, the worker sets no alarm and wakes the
/// monitor itself. The wait of the monitor ends in each order. A monitor that waits for ever stops the model.
#[test]
fn the_wait_of_the_monitor_ends_while_a_worker_stops_the_alarm() {
    let wakes = [|watch: &Watch| watch.wake(), |watch: &Watch| watch.start(1)];
    for (wakes, gap) in wakes.into_iter().flat_map(|wakes| [(wakes, INTERVAL), (wakes, 0)]) {
        let mut model = loom::model::Builder::new();
        model.preemption_bound = Some(3);
        model.check(move || {
            let watch = Arc::new(Watch::new(true));
            watch.gap.store(gap, Ordering::Relaxed);
            assert!(watch.leave(|| true), "the pool is quiet");
            let monitor = {
                let watch = Arc::clone(&watch);
                loom::thread::spawn(move || watch.wait(None))
            };
            let worker = {
                let watch = Arc::clone(&watch);
                loom::thread::spawn(move || {
                    watch.start(0);
                    watch.end(0);
                })
            };
            wakes(&watch);
            worker.join().unwrap();
            monitor.join().unwrap();
        });
    }
}
