//! The named risk: a publication that races a registration, a cancel, or a replacement of the
//! waker is lost. A lost wake shows as a waiter that saw no condition at its recheck and whose
//! latest waker no wake reached.

use core::task::{Context, Poll};

use super::Waiter;
use super::tests::counter;
use crate::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// Checks `f` in each thread order within a preemption bound of 3.
fn model(f: impl Fn() + Sync + Send + 'static) {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(f);
}

/// A waiter and its condition. The condition uses `Relaxed`: the state word of the waiter
/// orders it.
struct Shared {
    waiter: Waiter,
    ready: AtomicBool,
}

fn shared() -> Arc<Shared> {
    Arc::new(Shared {
        waiter: Waiter::new(),
        ready: AtomicBool::new(false),
    })
}

/// Publishes on another thread: changes the condition, then wakes.
fn publish(shared: &Arc<Shared>) -> loom::thread::JoinHandle<()> {
    let shared = Arc::clone(shared);
    loom::thread::spawn(move || {
        shared.ready.store(true, Ordering::Relaxed);
        shared.waiter.wake();
    })
}

#[test]
fn a_publication_that_races_a_registration_is_not_lost() {
    model(|| {
        let shared = shared();
        let (count, waker) = counter();
        let publisher = publish(&shared);
        let polled = shared.waiter.poll_wait(&Context::from_waker(&waker), || {
            shared.ready.load(Ordering::Relaxed).then_some(())
        });
        publisher.join().unwrap();
        assert!(polled.is_ready() || count.get() == 1);
    });
}

#[test]
fn two_publications_that_race_a_registration_are_both_seen() {
    model(|| {
        let shared = shared();
        let second = Arc::new(AtomicBool::new(false));
        let (count, waker) = counter();
        let context = Context::from_waker(&waker);
        let ready = || (shared.ready.load(Ordering::Relaxed) && second.load(Ordering::Relaxed)).then_some(());
        let first_publisher = publish(&shared);
        let second_publisher = {
            let (shared, second) = (Arc::clone(&shared), Arc::clone(&second));
            loom::thread::spawn(move || {
                second.store(true, Ordering::Relaxed);
                shared.waiter.wake();
            })
        };
        // The executor polls the task again after each wake that it sees.
        let mut seen = 0;
        let mut polled = shared.waiter.poll_wait(&context, ready);
        while polled.is_pending() && count.get() > seen {
            seen = count.get();
            polled = shared.waiter.poll_wait(&context, ready);
        }
        first_publisher.join().unwrap();
        second_publisher.join().unwrap();
        assert!(polled.is_ready() || count.get() > seen);
    });
}

#[test]
fn a_publication_that_races_a_replacement_reaches_the_latest_waker() {
    model(|| {
        let shared = shared();
        let (_, first) = counter();
        let (latest, second) = counter();
        let ready = || shared.ready.load(Ordering::Relaxed).then_some(());
        let publisher = publish(&shared);
        let polled = match shared.waiter.poll_wait(&Context::from_waker(&first), ready) {
            Poll::Ready(()) => Poll::Ready(()),
            Poll::Pending => shared.waiter.poll_wait(&Context::from_waker(&second), ready),
        };
        publisher.join().unwrap();
        assert!(polled.is_ready() || latest.get() == 1);
    });
}

#[test]
fn a_publication_that_races_a_cancel_reaches_another_waiter() {
    model(|| {
        // The publication wakes one of two waiters. Waiter 0 gives up concurrently.
        let waiters = Arc::new([Waiter::new(), Waiter::new()]);
        let (_, waker_0) = counter();
        let (one, waker_1) = counter();
        waiters[0].register(&waker_0);
        waiters[1].register(&waker_1);
        let publisher = {
            let waiters = Arc::clone(&waiters);
            loom::thread::spawn(move || {
                if !waiters[0].wake() {
                    waiters[1].wake();
                }
            })
        };
        // A waiter that a wake reached, and that gives up, passes the wake on.
        if !waiters[0].cancel() {
            waiters[1].wake();
        }
        publisher.join().unwrap();
        assert!(one.get() >= 1);
    });
}

/// The named risk of the readiness mark of a stream (R429): data that comes while the consumer
/// takes the mark, calls, and finds no data is lost, and the consumer waits with data in the
/// socket and with no wake. The stream starts marked, as a new stream does. The data flag stands
/// for the socket: only the consumer clears it, after it read it set, because loom 0.7 has no rule
/// for the atomicity of a read-modify-write (the working log of R407). For the same reason the
/// verdict reads no loom atomic after the join: the waker counts in a `std` atomic.
#[test]
fn data_that_races_a_take_and_a_failed_call_is_not_lost() {
    /// The wakes that reached the consumer.
    struct Woken(std::sync::atomic::AtomicUsize);

    impl alloc::task::Wake for Woken {
        fn wake(self: std::sync::Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    model(|| {
        let shared = Arc::new((super::Mark::new(), AtomicBool::new(false)));
        let woken = std::sync::Arc::new(Woken(std::sync::atomic::AtomicUsize::new(0)));
        let waker = core::task::Waker::from(std::sync::Arc::clone(&woken));
        let publisher = {
            let shared = Arc::clone(&shared);
            loom::thread::spawn(move || {
                shared.1.store(true, Ordering::Release);
                shared.0.publish(0, false);
            })
        };
        let cx = Context::from_waker(&waker);
        // The consumer takes the mark and calls until the call finds data or it waits registered.
        let received = loop {
            if shared.0.poll_take(&cx, || false).is_pending() {
                break false;
            }
            if shared.1.load(Ordering::Acquire) {
                shared.1.store(false, Ordering::Relaxed);
                break true;
            }
        };
        publisher.join().unwrap();
        let wakes = woken.0.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            received || wakes > 0,
            "the consumer waits with data, and no wake reached it"
        );
    });
}

/// The named risk of a slot of the readiness queue (R432): a worker publishes an event of a closed
/// stream while the slot goes to the next stream, and that stream takes the event for its own.
#[test]
fn a_publication_for_the_last_owner_of_a_mark_changes_nothing_for_the_next_owner() {
    model(|| {
        let mark = Arc::new(super::Mark::new());
        let last = mark.generation();
        let publisher = {
            let mark = Arc::clone(&mark);
            loom::thread::spawn(move || mark.publish(last, true))
        };
        mark.renew();
        let (_, waker) = counter();
        let cx = Context::from_waker(&waker);
        assert!(
            mark.poll_take(&cx, || false).is_ready(),
            "the first attempt needs no event"
        );
        publisher.join().unwrap();
        assert!(mark.poll_take(&cx, || false).is_pending());
    });
}
