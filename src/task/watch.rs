//! The watch over the workers of a movable pool, and the alarm that wakes its monitor.
//!
//! Each look of the monitor (`Pool::look`) wakes its thread, which takes 2 to 15 µs of CPU. With 300 requests each second,
//! a server took up to a third more CPU time for these looks. A quiet pool needs none:
//!
//! - The monitor leaves the watch when each worker is parked and work seldom starts. It then waits with no deadline.
//! - The first worker that runs a task takes the watch. It sets the alarm, a timer of the kernel that wakes the monitor,
//!   and its next park stops the alarm. The two calls and their effects take about 1 µs.
//! - The monitor takes the watch when the alarm ends, when a second worker runs at the same time, or when work starts
//!   often (`OFTEN`), because the looks cost less then.
//!
//! So while a worker holds the watch, no other one runs a task. Where the system gives no alarm, the first worker that
//! runs wakes the monitor.
//!
//! A park leaves no alarm set. With a timer that ends soon, Linux selected a sleep of an x86-64 core that also lowers its
//! clock, and a request then took 3 µs more CPU time.
//!
//! A worker that held the watch can stop the alarm after another thread gave the watch to the monitor. So it looks at the
//! holder again after its stop, and then it makes the alarm due.

use core::time::Duration;

use super::late::Late;
use super::pool::INTERVAL;
use crate::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use crate::sync::{Arc, park, replaying, thread, unpark};

cfg_select! {
    all(test, loom) => {
        mod explore;
        use explore::{Alarm, nanos};
    }
    linux_kernel => {
        use crate::blocking::alarm::Alarm;
        use crate::clock::nanos;
    }
    _ => {
        /// This system gives no alarm.
        struct Alarm(!);

        impl Alarm {
            fn stopped() -> std::io::Result<Self> {
                Err(std::io::ErrorKind::Unsupported.into())
            }

            fn after(&self, _: u64) {
                self.0
            }

            fn ring(&self) {
                self.0
            }

            fn wait(&self) {
                self.0
            }
        }

        const fn nanos() -> u64 {
            0
        }
    }
}

/// The monitor holds the watch: it looks at the workers.
const MONITOR: u32 = u32::MAX;
/// Nobody holds the watch: each worker is parked.
const NOBODY: u32 = 0;
/// The mean nanoseconds from one start of the work to the next below which the monitor takes the watch, because its looks
/// then cost less than the alarms.
const OFTEN: u64 = INTERVAL * 3 / 8;
/// The same from which on the monitor leaves the watch. The distance keeps the mean of random starts from many changes.
pub(super) const SELDOM: u64 = INTERVAL * 5 / 8;

pub(super) struct Watch {
    /// `MONITOR`, `NOBODY`, or the lane of a worker plus one.
    holder: AtomicU32,
    /// The time of the last start, and the mean nanoseconds from one to the next. Only the holder changes them.
    last: AtomicU64,
    gap: AtomicU64,
    /// The timer that ends a wait of the monitor.
    alarm: Option<Alarm>,
    /// The thread of the monitor, which waits in its park when there is no alarm.
    monitor: Late<thread::Thread>,
}

impl Watch {
    /// A watch that the monitor holds. A pool with no monitor needs no alarm.
    pub(super) fn new(monitored: bool) -> Self {
        Self {
            holder: AtomicU32::new(MONITOR),
            last: AtomicU64::new(0),
            gap: AtomicU64::new(INTERVAL),
            alarm: (monitored && !replaying()).then(Alarm::stopped).and_then(Result::ok),
            monitor: Late::new(None),
        }
    }

    /// Gives the watch the thread of the monitor, before the first worker starts.
    pub(super) fn attach(&self, monitor: Arc<thread::Thread>) {
        self.monitor.set(monitor);
    }

    /// Worker `lane` starts its first task after a park.
    #[inline(always)]
    pub(super) fn start(&self, lane: u32) {
        // Ordering: `Relaxed`: the change of the park word before this look orders it (`Pool::look`).
        let holder = self.holder.load(Ordering::Relaxed);
        // The check is inline: a call for each turn took 5% of the time of a channel with no work.
        if holder != MONITOR && holder != lane + 1 {
            self.take(lane, holder);
        }
    }

    /// In a quiet pool, worker `lane` sets the alarm. The second worker that runs gives the watch to the monitor, which the
    /// alarm of the first one wakes.
    #[inline(never)]
    fn take(&self, lane: u32, holder: u32) {
        // The alarm, if this worker takes the watch. Ordering: `Acquire`: its change comes after the one of the last holder.
        let alarm = self.alarm.as_ref().filter(|_| {
            holder == NOBODY
                && (self.holder)
                    .compare_exchange(NOBODY, lane + 1, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
        });
        if let Some(alarm) = alarm {
            let now = nanos();
            let gap = now.saturating_sub(self.last.swap(now, Ordering::Relaxed));
            if self.mean(gap) >= OFTEN {
                alarm.after(INTERVAL);
                return;
            }
        }
        // Ordering: `Release`, as in `wake`. A worker that held the watch until now set the alarm or sets it, or it sees this
        // change after its stop.
        if self.holder.swap(MONITOR, Ordering::Release) == NOBODY || alarm.is_some() {
            self.ring();
        }
    }

    /// Adds `gap` nanoseconds to the mean from one start of the work to the next, and gives the mean. Only the holder calls
    /// it.
    pub(super) fn mean(&self, gap: u64) -> u64 {
        let mean = self.gap.load(Ordering::Relaxed);
        let mean = mean - mean / 8 + gap.min(INTERVAL) / 8;
        self.gap.store(mean, Ordering::Relaxed);
        mean
    }

    /// Worker `lane` is parked.
    pub(super) fn end(&self, lane: u32) {
        if self.is_held(lane)
            && let Some(alarm) = &self.alarm
        {
            alarm.after(0);
            // Ordering: `Release`, for the next holder.
            if (self.holder)
                .compare_exchange(lane + 1, NOBODY, Ordering::Release, Ordering::Relaxed)
                .is_err()
            {
                alarm.ring();
            }
        }
    }

    /// Whether worker `lane` holds the watch, so no other worker runs.
    pub(super) fn is_held(&self, lane: u32) -> bool {
        // Ordering: `Relaxed`: the worker reads its own change, or it is a hint.
        self.holder.load(Ordering::Relaxed) == lane + 1
    }

    /// Whether nobody holds the watch, so no worker ran when the last one left it.
    #[cfg(any(linux_kernel, test))]
    pub(super) fn is_free(&self) -> bool {
        // Ordering: `Relaxed`: a hint.
        self.holder.load(Ordering::Relaxed) == NOBODY
    }

    /// The monitor leaves the watch if `quiet` still tells that each worker is parked. Gives whether it left.
    pub(super) fn leave(&self, quiet: impl FnOnce() -> bool) -> bool {
        // Ordering: `Relaxed`: `quiet` publishes the change to each worker that comes back later.
        self.holder.store(NOBODY, Ordering::Relaxed);
        let left = quiet();
        if !left {
            self.holder.store(MONITOR, Ordering::Relaxed);
        }
        left
    }

    /// Gives the watch to the monitor, and wakes it.
    pub(super) fn wake(&self) {
        // Ordering: `Release`: the change of the alarm by the last holder comes before, or that holder sees this one.
        self.holder.swap(MONITOR, Ordering::Release);
        self.ring();
    }

    /// The monitor waits for `nanos` nanoseconds, or with no deadline, until a wake. Then it holds the watch.
    pub(super) fn wait(&self, nanos: Option<u64>) {
        match nanos.map(Duration::from_nanos) {
            _ if let Some(alarm) = &self.alarm => {
                if let Some(nanos) = nanos {
                    alarm.after(nanos);
                }
                alarm.wait();
            }
            // A timed park of Windows ends at the resolution of the system timer, about
            // 15.6 ms, and a sleep ends at a high-resolution timer. An unpark in the sleep
            // leaves its token, so the next park returns at once, and a close waits at most
            // one interval.
            #[cfg(all(target_os = "windows", not(all(test, loom))))]
            Some(timeout) => thread::sleep(timeout),
            timeout => park(timeout),
        }
        self.holder.store(MONITOR, Ordering::Relaxed);
    }

    /// Ends the wait of the monitor.
    fn ring(&self) {
        match &self.alarm {
            Some(alarm) => alarm.ring(),
            None => {
                let _ = self.monitor.with(|monitor| unpark(monitor));
            }
        }
    }
}
