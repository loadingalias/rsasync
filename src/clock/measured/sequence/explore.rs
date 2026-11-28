//! The named risk: a reader keeps a copy that mixes the words of two writes.

use crate::sync::Arc;
use crate::sync::atomic::{AtomicU64, Ordering};

/// The sequence word and two data words that each write sets to one value.
struct Shared {
    sequence: AtomicU64,
    words: [AtomicU64; 2],
}

/// Checks `f` in each thread order within a preemption bound of 3.
fn model(f: impl Fn() + Sync + Send + 'static) {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(f);
}

#[test]
fn a_reader_never_keeps_a_copy_of_two_writes() {
    model(|| {
        let shared = Arc::new(Shared {
            sequence: AtomicU64::new(0),
            words: [AtomicU64::new(0), AtomicU64::new(0)],
        });
        let writer = Arc::clone(&shared);
        let thread = loom::thread::spawn(move || {
            for value in 1..=2 {
                super::write(&writer.sequence, || {
                    for word in &writer.words {
                        word.store(value, Ordering::Relaxed);
                    }
                });
            }
        });
        let copy = super::read(&shared.sequence, || {
            shared.words.each_ref().map(|word| word.load(Ordering::Relaxed))
        });
        if let Some([first, second]) = copy {
            assert_eq!(first, second, "a copy of two writes");
        }
        thread.join().unwrap();
    });
}
