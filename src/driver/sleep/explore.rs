//! The named risk: a wake that races the start or the end of a wait, or a change of the owner, is lost. A lost wake
//! shows as a deadlock of the model.

use loom::sync::Notify;

use super::Sleep;
use crate::sync::Arc;
use crate::sync::atomic::{AtomicBool, Ordering};

/// The state of a driver, its wake descriptor, and the work that a wake records.
struct Home {
    sleep: Sleep,
    descriptor: Notify,
    work: AtomicBool,
}

impl Home {
    /// Runs `owner` on the thread of the driver in each thread order, while another thread records its work and wakes.
    fn model(owner: fn(&Self)) {
        let mut model = loom::model::Builder::new();
        model.preemption_bound = Some(3);
        model.check(move || {
            let home = Arc::new(Self {
                sleep: Sleep::new(),
                descriptor: Notify::new(),
                work: AtomicBool::new(false),
            });
            let wake = {
                let home = Arc::clone(&home);
                loom::thread::spawn(move || {
                    home.work.store(true, Ordering::Relaxed);
                    home.sleep.wake(|| home.descriptor.notify());
                })
            };
            owner(&home);
            wake.join().unwrap();
        });
    }

    fn wait(&self) {
        if self.sleep.start() {
            self.descriptor.wait();
        }
        self.sleep.end();
    }
}

#[test]
fn a_wake_ends_the_wait_of_an_owner_that_it_races() {
    Home::model(|home| {
        home.sleep.run();
        while !home.work.load(Ordering::Relaxed) {
            home.wait();
        }
    });
}

#[test]
fn a_wake_that_races_the_end_of_an_owner_ends_the_next_wait() {
    Home::model(|home| {
        home.sleep.run();
        home.sleep.open(|| home.descriptor.notify());
        // A loop of the caller can wait before it looks at its work.
        home.wait();
    });
}
