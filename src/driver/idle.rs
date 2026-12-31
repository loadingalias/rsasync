//! The wait of an owner that has no ready work. The owner measures which wait costs the least CPU
//! time for its work, and uses it.
//!
//! A sleep and its wake cost CPU time, on this thread and on the thread that wakes it. When the
//! next completion comes sooner than that, a look or a gather can cost less. The costs of a wake
//! and of a timer differ between hosts, and the gaps between completions differ between loads. So
//! no fixed limit is correct for each host.

#[cfg(test)]
#[cfg(not(loom))]
mod tests;

use core::hint;
use core::time::Duration;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Read as _};
use std::os::unix::ffi::OsStrExt as _;
use std::sync::OnceLock;
use std::time::Instant;

use super::queue::Queue;
use super::{FILE_WAIT, FileWait};
use crate::clock::{ThreadClock, Until};
use crate::uring::Ring;

/// The longest look before a sleep.
const LOOK: Duration = Duration::from_micros(2);
/// The time of a short gather: the most that it delays a completion or a wake.
const GATHER: Duration = Duration::from_micros(5);
/// The most running file operations that make a gather longer ([`Idle::gather_until`]). One wake for
/// 8 completions already costs little for each.
const GATHER_FILES: u32 = 64;
/// The completions in a row that end file operations before a gather is longer. So the reads of a
/// scan delay at most one request or wake of the same owner in this many completions.
const FILES_ALONE: u64 = 1024;
/// The completions of an epoch. The owner reads its CPU time one time for each epoch.
const EPOCH: u64 = 256;
/// The first number of epochs between two trials. It grows by this factor after each trial that
/// changes nothing.
const PAUSE_MIN: u32 = 4;
/// The most epochs between two trials, while the owner sleeps, and while it uses another wait. The
/// second one is longer: where the owner keeps up only with the other wait, each trial of the
/// sleep makes a backlog. The first one keeps the completions that a trial delays below 0.1%.
const PAUSE_MAX: [u32; 2] = [1024, 4096];

/// How an owner waits for its next completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wait {
    /// Sleeps until the next completion.
    Sleep,
    /// Looks at the queue for [`LOOK`], and then sleeps.
    Look,
    /// Sleeps for a time, also when completions come ([`Idle::gather_until`]). When none came, it
    /// sleeps on until the next one.
    Gather,
}

/// The selection of the wait of each epoch: the wait whose work costs the least CPU time in the
/// trials. The sleep is the default.
#[derive(Debug)]
struct Choice {
    /// The wait in use, the wait of the next trial, and the wait of the trial after it.
    waits: [Wait; 3],
    /// Whether this epoch is a trial.
    trial: bool,
    /// The mean cost of the wait in use, over about four epochs.
    mean: u128,
    /// The cost of each wait in its last trial.
    costs: [u128; 3],
    /// The mean bytes of a completion in the last epoch of the sleep.
    bytes: u128,
    /// The epochs until the next trial.
    left: u32,
    pause: u32,
}

impl Choice {
    const fn new(waits: [Wait; 3]) -> Self {
        Self {
            waits,
            trial: false,
            mean: 0,
            costs: [0; 3],
            bytes: 0,
            left: PAUSE_MIN,
            pause: PAUSE_MIN,
        }
    }

    /// The wait of this epoch.
    const fn wait(&self) -> Wait {
        self.waits[self.trial as usize]
    }

    /// Ends an epoch that used `cpu` nanoseconds for `completions`, which carried `bytes` and which
    /// `gathers` gathers took.
    fn end(&mut self, cpu: u64, completions: u64, bytes: u64, gathers: u64) {
        let [cpu, completions, bytes, gathers] = [cpu, completions, bytes, gathers].map(u128::from);
        let bytes = bytes / completions + 1;
        // In 1/1024 of a nanosecond for each completion.
        let cost = cpu * 1024 / completions;
        let wait = self.wait();
        let cost = match wait {
            Wait::Sleep => {
                self.bytes = bytes;
                cost
            }
            // A look can split the data that one completion of the sleep carries, and a gather can
            // join the data of several. The cost is for the same data.
            Wait::Look => cost * self.bytes.max(bytes) / bytes,
            // A gather delays completions, so it must save CPU time: a ninth when it takes three of
            // them, because they queue for the owner in any case, and else a quarter. Two epochs of
            // one load differ by up to a tenth. So a gather of three that has its place keeps it
            // while it costs no more than the sleep.
            Wait::Gather => {
                let cost = cost * self.bytes.min(bytes) / bytes;
                if completions < 3 * gathers {
                    cost * 4 / 3
                } else if self.trial {
                    cost * 9 / 8
                } else {
                    cost
                }
            }
        };
        let used = self.waits[0];
        if self.trial {
            self.trial = false;
            self.costs[wait as usize] = cost;
            if cost < self.mean {
                self.waits.swap(0, 1);
                self.mean = cost;
                self.pause = PAUSE_MIN;
            } else {
                self.pause = (self.pause * PAUSE_MIN).min(PAUSE_MAX[usize::from(used != Wait::Sleep)]);
            }
            self.waits.swap(1, 2);
            self.left = self.pause;
            return;
        }
        self.mean = (self.mean * 3 + cost) / 4;
        // A wait that costs a quarter more or less than in its trial has another load, and the cost
        // of the sleep in the earlier trial says nothing about it. A wait that costs more than the
        // sleep did has lost its place.
        let [sleep, last] = [Wait::Sleep, used].map(|wait| self.costs[wait as usize]);
        let changed = used != Wait::Sleep && !(last * 3 / 4..sleep.min(last * 5 / 4)).contains(&self.mean);
        if changed && self.waits[1] != Wait::Sleep {
            self.waits.swap(1, 2);
        }
        self.trial = changed || self.left == 0;
        self.left = self.left.saturating_sub(1);
        if self.trial {
            self.costs[used as usize] = self.mean;
        }
    }
}

/// The wait of one owner, and the work of the epoch that runs.
#[derive(Debug)]
pub(super) struct Idle {
    choice: Choice,
    clock: ThreadClock,
    /// The CPU time of the thread at the start of the epoch, or `None` before the first wait: another
    /// thread can have made the driver.
    start: Option<u64>,
    completions: u64,
    bytes: u64,
    gathers: u64,
    /// The completions that ended a file operation since the last one that did not.
    files: u64,
    /// The time of a gather in the last wait. Its timer keeps the CPU from a deep idle state, as
    /// [`FILE_WAIT`] does.
    pub(super) gathered: Duration,
}

impl Idle {
    /// The wait of the owner of `ring`, or `None` on a system with no clock of the CPU time of a
    /// thread. A kernel that cannot gather leaves only the look to try.
    pub(super) fn new(ring: &Ring) -> Option<Self> {
        let gather = if ring.gathers() { Wait::Gather } else { Wait::Look };
        Some(Self {
            choice: Choice::new([Wait::Sleep, Wait::Look, gather]),
            clock: ThreadClock::new()?,
            start: None,
            completions: EPOCH,
            bytes: 0,
            gathers: 0,
            files: 0,
            gathered: Duration::ZERO,
        })
    }

    /// Counts the `completions` of one harvest, which ended `files` file operations and carried
    /// `bytes`.
    #[inline(always)]
    pub(super) fn count(&mut self, completions: u32, files: u32, bytes: u64) {
        self.completions = self.completions.saturating_add(completions.into());
        self.bytes = self.bytes.saturating_add(bytes);
        self.files = if files < completions {
            0
        } else {
            self.files.saturating_add(files.into())
        };
    }

    /// The completions and the time that end a gather, while `running` file operations run.
    ///
    /// The first eighth of the running file operations ends after about an eighth of their latency.
    /// So a gather waits for that many, and at most 2 µs for each running one.
    fn gather_until(&self, running: u32) -> (u32, Duration) {
        let running = running.min(GATHER_FILES);
        if running < 16 || self.files < FILES_ALONE {
            return (u32::MAX, GATHER);
        }
        (running / 8, Duration::from_micros(2 * u64::from(running)))
    }

    /// Submits the pushed entries of `ring`, and waits until a completion is ready, or until
    /// `until`, while `running` file operations run. Gives the number of entries that the last entry
    /// of the kernel took.
    pub(super) fn wait(&mut self, ring: &mut Ring, running: u32, until: Option<Until>) -> io::Result<u32> {
        if self.completions >= EPOCH {
            let now = self.clock.now();
            if let Some(start) = self.start {
                let cpu = now.saturating_sub(start);
                self.choice.end(cpu, self.completions, self.bytes, self.gathers);
            }
            (self.start, self.completions, self.bytes, self.gathers) = (Some(now), 0, 0, 0);
        }
        let (count, gather) = self.gather_until(running);
        let mut wait = self.choice.wait();
        // Neither a look nor a gather goes past the deadline.
        if wait != Wait::Sleep && until.is_some_and(|until| until.remaining() <= gather) {
            wait = Wait::Sleep;
        }
        let time = match wait {
            Wait::Sleep => return sleep(ring, until),
            Wait::Look => LOOK,
            // The kernel must take the pushed entries first: a gather does not end when they complete.
            Wait::Gather => Duration::ZERO,
        };
        if look(ring, time)? {
            return Ok(0);
        }
        if wait == Wait::Look {
            return sleep(ring, until);
        }
        self.gathers = self.gathers.saturating_add(1);
        self.gathered = gather;
        ring.gather(count, gather, until)
    }
}

/// Submits the pushed entries of `ring`, and sleeps until a completion is ready, or until `until`.
fn sleep(ring: &mut Ring, until: Option<Until>) -> io::Result<u32> {
    match until {
        None => ring.submit(1),
        Some(until) => ring.submit_until(1, until),
    }
}

/// Submits the pushed entries of `ring`, and looks for a ready completion for `time`. Gives whether
/// it found one.
fn look(ring: &mut Ring, time: Duration) -> io::Result<bool> {
    let start = Instant::now();
    loop {
        // The kernel takes the entries, and does its deferred work, only when the owner enters it.
        if ring.unsubmitted() > 0 || ring.needs_enter() {
            ring.submit(0)?;
        }
        if ring.ready_len() > 0 {
            return Ok(true);
        }
        if start.elapsed() >= time {
            return Ok(false);
        }
        hint::spin_loop();
    }
}

/// A wait of at most this time did not sleep.
const SLEEP_MIN: Duration = Duration::from_micros(5);
/// Sleeps of at most this time have a standard deviation of at most 20 µs.
const SLEEP_EVEN: Duration = Duration::from_micros(40);
/// The waits that the driver does not measure after one that did not sleep. A read of cached data ends in
/// the call that submits it, and the two reads of the clock were 7% of its time.
const UNMEASURED: u8 = 15;

/// Whether a wait for a file operation needs [`FILE_WAIT`]. The timer of that limit costs CPU time, so
/// it runs only where the next sleep can reach a deep idle state.
///
/// The `menu` governor of Linux predicts a sleep from the 8 sleeps before it. It takes their mean if
/// their standard deviation, without outliers, is at most 20 µs. Otherwise, it takes the time to
/// the next timer.
#[derive(Debug)]
pub(super) struct FileLimit {
    /// The driver has a ring, and the caller did not select [`FileWait::Host`].
    possible: bool,
    /// The last 8 sleeps that it measured, one bit for each: 1 for a sleep above [`SLEEP_EVEN`].
    long: u8,
    /// The next waits that it does not measure.
    unmeasured: u8,
}

impl FileLimit {
    pub(super) fn new(queue: &Queue, wait: FileWait) -> Self {
        Self {
            possible: matches!(queue, Queue::Ring(_)) && wait != FileWait::Host,
            long: u8::MAX,
            unmeasured: 0,
        }
    }

    /// Whether a wait can need the limit while `operations` file operations run.
    pub(super) fn watches(&self, operations: u32) -> bool {
        self.possible && operations > 0 && sleeps_deep()
    }

    pub(super) fn applies(&self) -> bool {
        self.long.count_ones() > 1
    }

    /// The start of a wait that the driver measures, or `None`.
    pub(super) fn start(&mut self) -> Option<Instant> {
        if self.unmeasured > 0 {
            self.unmeasured -= 1;
            return None;
        }
        Some(Instant::now())
    }

    /// Records a wait of `time`.
    pub(super) fn record(&mut self, time: Duration) {
        if time > SLEEP_MIN {
            self.long = self.long << 1 | u8::from(time > SLEEP_EVEN);
        } else {
            self.unmeasured = UNMEASURED;
        }
    }
}

/// Whether the first CPU has an idle state with a target residency above [`FILE_WAIT`]: the kernel
/// enters no such state while the timer of the limit runs.
fn sleeps_deep() -> bool {
    static DEEP: OnceLock<bool> = OnceLock::new();
    *DEEP.get_or_init(|| {
        let mut path = *b"/sys/devices/system/cpu/cpu0/cpuidle/state0/residency";
        // The kernel has at most 10 states (`CPUIDLE_STATE_MAX`).
        (b'0'..=b'9').any(|state| {
            path[path.len() - 11] = state;
            let mut text = [0; 20];
            match File::open(OsStr::from_bytes(&path)).and_then(|mut file| file.read(&mut text)) {
                Ok(len) => str::from_utf8(&text[..len]).is_ok_and(|text| {
                    text.trim_ascii()
                        .parse()
                        .is_ok_and(|us| Duration::from_micros(us) > FILE_WAIT)
                }),
                // The process cannot read a state that the host has, so it can be a deep one.
                Err(error) => error.kind() != io::ErrorKind::NotFound,
            }
        })
    })
}
