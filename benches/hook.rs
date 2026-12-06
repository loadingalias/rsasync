//! The cost of the instrumentation hook for each task on a local owner: a spawn, a poll that wakes
//! the task, a second poll, an end, and the wake of the join. With the feature `hook`, a consumer
//! that counts the events is installed. Run it on a quiet host, once without the feature and once
//! with it, and compare the medians:
//! `cargo bench --locked --bench hook` and `cargo bench --locked --bench hook --features hook`.

#![expect(clippy::print_stdout, reason = "a measurement prints its result")]

use core::future::poll_fn;
use core::num::NonZeroU64;
use core::task::Poll;
use std::time::Instant;

use rsasync::capacity::Budget;
use rsasync::task::{LocalOwner, spawn_local};

/// The tasks of one sample.
const TASKS: u32 = 1_000_000;
/// The samples. The result is their median.
const SAMPLES: usize = 9;

fn main() {
    #[cfg(feature = "hook")]
    {
        use core::sync::atomic::{AtomicU64, Ordering};

        use rsasync::hook::{self, Event, Hook};

        struct Events(AtomicU64);
        impl Hook for Events {
            fn event(&self, _event: Event) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        static EVENTS: Events = Events(AtomicU64::new(0));
        hook::install(&EVENTS).expect("the bench installs the one hook");
    }
    let budget = Budget::new(NonZeroU64::new(1 << 20).expect("the budget is not zero"));
    let mut owner = LocalOwner::new(&budget, 4).expect("the budget has room for the owner");
    let mut samples: Vec<f64> = (0..SAMPLES)
        .map(|_| {
            let start = Instant::now();
            owner.block_on(async {
                for _ in 0..TASKS {
                    let task = spawn_local(async {
                        let mut woke = false;
                        poll_fn(|cx| {
                            if woke {
                                return Poll::Ready(());
                            }
                            woke = true;
                            cx.waker().wake_by_ref();
                            Poll::Pending
                        })
                        .await;
                    })
                    .expect("the owner has a slot");
                    drop(task.join().await);
                }
            });
            start.elapsed().as_nanos() as f64 / f64::from(TASKS)
        })
        .collect();
    samples.sort_by(f64::total_cmp);
    println!(
        "{:.1} ns for each task, median of {SAMPLES} samples",
        samples[SAMPLES / 2]
    );
}
