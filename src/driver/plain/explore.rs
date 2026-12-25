//! A movable send can finish while another worker registers its wait. The owner of a
//! sent lease can read progress when it drops, so a locked release would deadlock.

use core::num::{NonZeroU16, NonZeroU64, NonZeroUsize};
use core::task::{Context, Poll};

use super::{Arc, Front, Held, Lease, Payload, QueueHandle, Regions, SendLimits, Want, drained};
use crate::capacity::Budget;
use crate::task::LocalOwner;
use crate::wait::tests::counter;

struct Owner(Arc<QueueHandle>);

impl AsRef<[u8]> for Owner {
    fn as_ref(&self) -> &[u8] {
        b"x"
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        let _progress = self.0.accepted();
    }
}

#[test]
fn a_movable_send_releases_outside_the_lock_and_wakes_a_racing_wait() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(|| {
        let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
        let limits = SendLimits {
            regions: NonZeroU16::MIN,
            bytes: NonZeroUsize::MIN,
        };
        let queue = LocalOwner::new(&budget, 1)
            .unwrap()
            .block_on(async { Arc::new(QueueHandle::new(limits).unwrap()) });
        // One byte is in flight. Only the home can complete it.
        let mut state = queue.0.lock();
        state.progress.admitted = 1;
        state.progress.regions = 1;
        let mut regions = core::mem::replace(&mut state.spare, Regions::with_capacity(0));
        drop(state);
        regions.push(Lease::from_owner(Owner(Arc::clone(&queue)), 1).unwrap());
        let front = Front {
            regions,
            #[cfg(unix)]
            part: None,
        };
        let home = Arc::clone(&queue.0);
        let done = loom::thread::spawn(move || {
            let mut held = Held {
                payload: Payload::Queued { front, queue: home },
                ..Held::default()
            };
            assert!(!drained(&mut held, 1));
        });
        let (count, waker) = counter();
        let cx = Context::from_waker(&waker);
        let mut result = queue.poll(Want::Settled(1), &cx);
        done.join().unwrap();
        if result.is_pending() {
            assert_eq!(count.get(), 1);
            result = queue.poll(Want::Settled(1), &cx);
        }
        core::assert_matches!(result, Poll::Ready(Ok(())));
        assert!(Arc::try_unwrap(queue).is_ok());
    });
}
