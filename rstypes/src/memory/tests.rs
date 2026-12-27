use core::sync::atomic::{AtomicU32, Ordering};
use core::task::Waker;

use super::{Arc, Wake};
use crate::allocations::held;

/// The wakes of a target. Its alignment puts the value 64 bytes after the count.
#[repr(align(64))]
struct Target {
    wakes: AtomicU32,
}

impl Wake for Target {
    fn wake(&self) {
        self.wakes.fetch_add(1, Ordering::Relaxed);
    }
}

/// Each function of a waker finds its target, and the last waker frees it. A table that finds the target at a
/// wrong address, keeps a count or drops one too many fails this test, or Miri.
#[test]
fn a_waker_wakes_its_target_and_the_last_one_frees_it() {
    let before = held();
    let target = Arc::new(Target {
        wakes: AtomicU32::new(0),
    });
    let waker = Waker::from(Arc::clone(&target));
    let other = waker.clone();
    assert!(waker.will_wake(&other));
    waker.wake_by_ref();
    waker.wake();
    assert_eq!(
        (target.wakes.load(Ordering::Relaxed), Arc::strong_count(&target)),
        (2, 2)
    );
    drop(target);
    assert_ne!(held(), before);
    drop(other);
    assert_eq!(held(), before);
}
