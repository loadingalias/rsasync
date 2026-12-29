//! The named risks: a wait takes two steps, a look and a registration, and a wake takes two steps, the
//! end of the wait and the call of the waker. A change of another thread between these steps loses a
//! wake, or it uses the node of a future that dropped. Also, an operation with no lock can race one that
//! takes the lock, and then the count of the values is wrong. `ring/explore.rs` has the risks of a slot.

use alloc::boxed::Box;
use core::pin::pin;
use core::task::Poll;

use super::{QUIET, channel};
use crate::channel::tests::{budget, counted, poll};
use crate::channel::{Closed, SendError, TryRecvError};
use crate::wait::tests::counter;

/// Checks `f` in each thread order within a preemption bound of 3.
fn model(f: impl Fn() + Sync + Send + 'static) {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(f);
}

#[test]
fn a_send_that_races_a_waiting_receive_wakes_it() {
    model(|| {
        let (sender, receiver) = channel(&budget(), 1).unwrap();
        let (count, waker) = counter();
        let producer = loom::thread::spawn(move || sender.try_send(1).unwrap());
        let mut receive = pin!(receiver.recv());
        let mut polled = poll(&mut receive, &waker);
        producer.join().unwrap();
        if polled.is_pending() {
            assert_eq!(count.get(), 1);
            polled = poll(&mut receive, &waker);
        }
        assert_eq!(polled, Poll::Ready(Ok(1)));
    });
}

#[test]
fn a_receive_that_races_a_waiting_send_completes_it() {
    model(|| {
        let (sender, receiver) = channel(&budget(), 1).unwrap();
        sender.try_send(1).unwrap();
        let (count, waker) = counter();
        let consumer = loom::thread::spawn(move || {
            assert_eq!(receiver.try_recv(), Ok(1));
            receiver
        });
        let polled = {
            let mut send = pin!(sender.send(2));
            let first = poll(&mut send, &waker);
            let receiver = consumer.join().unwrap();
            if first.is_pending() {
                assert_eq!(count.get(), 1);
                assert_eq!(poll(&mut send, &waker), Poll::Ready(Ok(())));
            }
            receiver
        };
        assert_eq!(polled.try_recv(), Ok(2));
    });
}

#[test]
fn a_drop_of_a_waiting_send_that_races_a_receive_leaves_its_value_with_one_owner() {
    model(|| {
        let (sender, receiver) = channel(&budget(), 1).unwrap();
        sender.try_send(1).unwrap();
        let (_, waker) = counter();
        let mut send = Box::pin(sender.send(2));
        assert!(poll(&mut send, &waker).is_pending());
        let consumer = loom::thread::spawn(move || {
            assert_eq!(receiver.try_recv(), Ok(1));
            receiver
        });
        let kept = send.as_mut().cancel();
        drop(send);
        let receiver = consumer.join().unwrap();
        assert_eq!(receiver.try_recv().ok(), if kept.is_none() { Some(2) } else { None });
    });
}

/// The owner of a wait learns its end with no lock, and then it uses and drops the node at once.
#[test]
fn a_waiting_send_whose_end_races_its_poll_gives_its_node_back() {
    model(|| {
        let (sender, receiver) = channel(&budget(), 1).unwrap();
        sender.try_send(1).unwrap();
        let (_, waker) = counter();
        let mut send = Box::pin(sender.send(2));
        assert!(poll(&mut send, &waker).is_pending());
        let consumer = loom::thread::spawn(move || {
            assert_eq!(receiver.try_recv(), Ok(1));
            receiver
        });
        let polled = poll(&mut send, &waker);
        drop(send);
        let receiver = consumer.join().unwrap();
        if polled.is_ready() {
            assert_eq!(receiver.try_recv(), Ok(2));
        }
    });
}

/// Each thread sends a value before its receive, so each receive finds one.
#[test]
fn sends_and_receives_with_no_lock_that_race_move_each_value_once() {
    model(|| {
        let (sender, receiver) = channel(&budget(), 2).unwrap();
        let (other_sender, other_receiver) = (sender.clone(), receiver.clone());
        // A clone takes the lock, and after these operations the next ones take none.
        for _ in 0..QUIET / 2 {
            sender.try_send(0).unwrap();
            receiver.try_recv().unwrap();
        }
        let thread = loom::thread::spawn(move || {
            other_sender.try_send(1).unwrap();
            other_receiver.try_recv().unwrap()
        });
        sender.try_send(2).unwrap();
        let mut taken = [receiver.try_recv().unwrap(), thread.join().unwrap()];
        taken.sort_unstable();
        assert_eq!(taken, [1, 2]);
    });
}

/// The last of the operations that lead to the form with no lock races a wait, which takes the lock again.
#[test]
fn a_change_to_the_form_with_no_lock_that_races_a_wait_loses_no_wake() {
    model(|| {
        let (sender, receiver) = channel(&budget(), 1).unwrap();
        let (count, waker) = counter();
        let mut first = pin!(receiver.recv());
        assert!(poll(&mut first, &waker).is_pending());
        sender.try_send(0).unwrap();
        assert_eq!(poll(&mut first, &waker), Poll::Ready(Ok(0)));
        for _ in 1..QUIET / 2 {
            sender.try_send(0).unwrap();
            receiver.try_recv().unwrap();
        }
        let producer = loom::thread::spawn(move || {
            sender.try_send(1).unwrap();
            sender
        });
        let mut second = pin!(receiver.recv());
        let mut polled = poll(&mut second, &waker);
        let _sender = producer.join().unwrap();
        if polled.is_pending() {
            assert_eq!(count.get(), 2);
            polled = poll(&mut second, &waker);
        }
        assert_eq!(polled, Poll::Ready(Ok(1)));
    });
}

#[test]
fn a_send_that_races_the_drop_of_the_last_receiver_drops_its_value_once() {
    model(|| {
        let (drops, make) = counted();
        let (sender, receiver) = channel(&budget(), 1).unwrap();
        let value = make(1);
        let producer = loom::thread::spawn(move || drop(sender.try_send(value)));
        drop(receiver);
        producer.join().unwrap();
        assert_eq!(drops.load(core::sync::atomic::Ordering::Relaxed), 1);
    });
}

#[test]
fn a_dropped_receive_that_races_a_send_passes_its_wake_on() {
    model(|| {
        let (sender, receiver) = channel(&budget(), 1).unwrap();
        let (_, waker_first) = counter();
        let (count, waker_second) = counter();
        let mut second = pin!(receiver.recv());
        let mut first = Box::pin(receiver.recv());
        assert!(poll(&mut first, &waker_first).is_pending());
        assert!(poll(&mut second, &waker_second).is_pending());
        let producer = loom::thread::spawn(move || {
            sender.try_send(1).unwrap();
            sender
        });
        drop(first);
        let _sender = producer.join().unwrap();
        assert_eq!(count.get(), 1);
        assert_eq!(poll(&mut second, &waker_second), Poll::Ready(Ok(1)));
    });
}

#[test]
fn a_running_receiver_that_races_a_woken_one_leaves_no_value_without_a_wake() {
    model(|| {
        let (sender, receiver) = channel(&budget(), 1).unwrap();
        let (count, waker) = counter();
        let mut receive = pin!(receiver.recv());
        assert!(poll(&mut receive, &waker).is_pending());
        sender.try_send(1).unwrap();
        // Another receiver takes the value, or the woken one does, and then a second value comes.
        let other = receiver.clone();
        let thread = loom::thread::spawn(move || {
            let taken = other.try_recv();
            sender.try_send(2).unwrap();
            (taken, sender)
        });
        let polled = poll(&mut receive, &waker);
        let (taken, _sender) = thread.join().unwrap();
        match polled {
            Poll::Ready(Ok(1)) => assert_eq!(taken, Err(TryRecvError::Empty)),
            Poll::Ready(value) => assert_eq!((value, taken), (Ok(2), Ok(1))),
            Poll::Pending => {
                assert_eq!((taken, count.get()), (Ok(1), 2));
                assert_eq!(poll(&mut receive, &waker), Poll::Ready(Ok(2)));
            }
        }
    });
}

#[test]
fn a_close_that_races_a_waiting_send_ends_it_with_its_value() {
    model(|| {
        let (sender, receiver) = channel(&budget(), 1).unwrap();
        sender.try_send(1).unwrap();
        let (count, waker) = counter();
        let closer = loom::thread::spawn(move || {
            receiver.close();
            receiver
        });
        let mut send = pin!(sender.send(2));
        let mut polled = poll(&mut send, &waker);
        let _receiver = closer.join().unwrap();
        if polled.is_pending() {
            assert_eq!(count.get(), 1);
            polled = poll(&mut send, &waker);
        }
        assert_eq!(polled, Poll::Ready(Err(SendError(2))));
    });
}

#[test]
fn the_drop_of_the_last_sender_wakes_two_waiting_receivers() {
    model(|| {
        let (sender, first) = channel::<u32>(&budget(), 1).unwrap();
        let second = first.clone();
        // The waiting thread does not join: see the loom join note in `src/wait/explore.rs`.
        let other = loom::thread::spawn(move || second.recv_blocking());
        let (count, waker) = counter();
        let mut receive = pin!(first.recv());
        let mut polled = poll(&mut receive, &waker);
        drop(sender);
        if polled.is_pending() {
            assert_eq!(count.get(), 1);
            polled = poll(&mut receive, &waker);
        }
        assert_eq!(polled, Poll::Ready(Err(Closed)));
        assert_eq!(other.join().unwrap(), Err(Closed));
    });
}
