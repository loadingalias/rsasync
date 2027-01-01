use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::task::Wake;
use alloc::vec::Vec;
use core::assert_matches;
use core::pin::pin;
use core::sync::atomic::Ordering;
use core::task::{Poll, Waker};

use super::{EXTRA, Receiver, channel, with_join};
use crate::channel::tests::{BOUND, Counted, budget, counted, poll};
use crate::channel::{Closed, Error, ReserveError, SendError, TryRecvError, TrySendError};
use crate::wait::list::Join;
use crate::wait::tests::counter;

#[test]
fn construction_refuses_with_a_typed_reason_and_keeps_no_charge() {
    let budget = budget();
    assert_eq!(channel::<u64>(&budget, 0).unwrap_err(), Error::Zero);
    // These slots need more than half of the address space of a target with 32 bits.
    #[cfg(target_pointer_width = "32")]
    for slots in [1 << 28, u32::MAX] {
        assert_eq!(channel::<u64>(&budget, slots).unwrap_err(), Error::TooLarge);
    }
    // 2^17 slots of 8 bytes need all 2^20 units of the budget, and the shared state needs more.
    assert_matches!(channel::<u64>(&budget, 1 << 17).unwrap_err(), Error::Budget(_));
    assert_eq!(budget.available(), BOUND);
}

#[test]
fn the_charge_ends_when_each_endpoint_drops() {
    let budget = budget();
    let (sender, receiver) = channel::<u64>(&budget, 1000).unwrap();
    let clone = receiver.clone();
    drop((sender, receiver));
    assert!(budget.available() <= BOUND - 8000);
    drop(clone);
    assert_eq!(budget.available(), BOUND);
}

#[test]
fn a_full_or_closed_send_returns_the_value() {
    let (sender, receiver) = channel(&budget(), 1).unwrap();
    sender.try_send(1).unwrap();
    assert_eq!(sender.try_send(2), Err(TrySendError::Full(2)));
    receiver.close();
    assert_eq!(sender.try_send(3), Err(TrySendError::Closed(3)));
    assert_eq!(sender.try_reserve(1).unwrap_err(), ReserveError::Closed);
    assert_eq!(
        poll(&mut pin!(sender.send(4)), Waker::noop()),
        Poll::Ready(Err(SendError(4)))
    );
    assert_eq!(receiver.try_recv(), Ok(1));
    assert_eq!(receiver.try_recv(), Err(TryRecvError::Closed));
}

/// A value has one owner in each outcome of a send that waits: the caller that cancels it, the future
/// that drops before the channel took it, or the channel.
#[test]
fn a_stopped_send_drops_or_returns_its_value_only_when_the_channel_did_not_take_it() {
    let (drops, make) = counted();
    let (sender, receiver) = channel(&budget(), 1).unwrap();
    sender.try_send(make(1)).unwrap();
    {
        let mut dropped = pin!(sender.send(make(2)));
        let mut cancelled = pin!(sender.send(make(3)));
        assert!(poll(&mut dropped, Waker::noop()).is_pending());
        assert!(poll(&mut cancelled, Waker::noop()).is_pending());
        assert_eq!(cancelled.cancel().unwrap().0, 3);
    }
    assert_eq!(drops.load(Ordering::Relaxed), 2);
    {
        let mut taken = pin!(sender.send(make(4)));
        assert!(poll(&mut taken, Waker::noop()).is_pending());
        assert_eq!(receiver.try_recv().unwrap().0, 1);
        assert!(taken.cancel().is_none());
    }
    assert_eq!(receiver.try_recv().unwrap().0, 4);
    assert_eq!(drops.load(Ordering::Relaxed), 4);
    assert_eq!(receiver.try_recv().unwrap_err(), TryRecvError::Empty);
}

#[test]
fn a_free_slot_goes_to_the_first_waiting_send_and_no_later_send_passes_it() {
    let (sender, receiver) = channel(&budget(), 1).unwrap();
    sender.try_send(1).unwrap();
    let (first, second) = (counter(), counter());
    let mut send_first = pin!(sender.send(2));
    let mut send_second = pin!(sender.send(3));
    assert!(poll(&mut send_first, &first.1).is_pending());
    assert!(poll(&mut send_second, &second.1).is_pending());

    assert_eq!(receiver.try_recv(), Ok(1));
    assert_eq!((first.0.get(), second.0.get()), (1, 0));
    assert_eq!(sender.try_send(4), Err(TrySendError::Full(4)));
    // The first send is complete before its next poll: its value is in the channel.
    assert_eq!(receiver.try_recv(), Ok(2));
    assert_eq!(receiver.try_recv(), Ok(3));
    assert_eq!(poll(&mut send_first, &first.1), Poll::Ready(Ok(())));
    assert_eq!(poll(&mut send_second, &second.1), Poll::Ready(Ok(())));
    assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));
}

#[test]
fn a_value_wakes_the_first_waiting_receiver_and_its_drop_passes_the_wake_on() {
    let (sender, receiver) = channel(&budget(), 2).unwrap();
    let (first, second) = (counter(), counter());
    let mut receive_second = pin!(receiver.recv());
    {
        let mut receive_first = pin!(receiver.recv());
        assert!(poll(&mut receive_first, &first.1).is_pending());
        assert!(poll(&mut receive_second, &second.1).is_pending());
        sender.try_send(1).unwrap();
        assert_eq!((first.0.get(), second.0.get()), (1, 0));
    }
    assert_eq!(second.0.get(), 1);
    assert_eq!(poll(&mut receive_second, &second.1), Poll::Ready(Ok(1)));
}

#[test]
fn a_running_receiver_can_take_the_value_of_a_woken_one_which_then_gets_the_next_value() {
    let (sender, receiver) = channel(&budget(), 1).unwrap();
    let (wakes, waker) = counter();
    let mut receive = pin!(receiver.recv());
    assert!(poll(&mut receive, &waker).is_pending());
    sender.try_send(1).unwrap();
    assert_eq!(receiver.try_recv(), Ok(1));
    assert!(poll(&mut receive, &waker).is_pending());
    sender.try_send(2).unwrap();
    assert_eq!(wakes.get(), 2);
    assert_eq!(poll(&mut receive, &waker), Poll::Ready(Ok(2)));
}

/// Among tasks with little work, one wake is for some values. When the woken receiver takes only one of them, or drops,
/// the next receiver gets a wake for the others.
#[cfg(all(feature = "local", not(loom)))]
#[test]
fn a_receiver_that_leaves_values_of_its_wake_passes_the_wake_on() {
    use crate::coop::{Pace, Terms, with};

    let brief = || Terms {
        pace: Pace::Brief,
        ..Terms::new(8)
    };
    let (sender, receiver) = channel(&budget(), 4).unwrap();
    let wakes = [(); 3].map(|()| counter());
    let mut receives = [(); 3].map(|()| Some(Box::pin(receiver.recv())));
    let woken = || wakes.each_ref().map(|(wakes, _)| wakes.get());
    for (receive, (_, waker)) in receives.iter_mut().flatten().zip(&wakes) {
        assert!(poll(receive, waker).is_pending());
    }
    with(&mut brief(), || {
        (1..=3).for_each(|value| sender.try_send(value).unwrap())
    })
    .unwrap();
    assert_eq!(woken(), [1, 0, 0]);
    let first = receives[0].as_mut().unwrap();
    assert_eq!(
        with(&mut brief(), || poll(first, Waker::noop())).unwrap(),
        Poll::Ready(Ok(1))
    );
    assert_eq!(woken(), [1, 1, 0]);
    with(&mut brief(), || receives[1] = None).unwrap();
    assert_eq!(woken(), [1, 1, 1]);
}

/// The blocking service reuses its warm threads with this order.
#[test]
fn a_channel_that_joins_first_wakes_the_receiver_that_waited_last() {
    let (sender, receiver) = with_join(&budget(), 2, Join::First).unwrap();
    let (old, new) = (counter(), counter());
    let mut receive_old = pin!(receiver.recv());
    let mut receive_new = pin!(receiver.recv());
    assert!(poll(&mut receive_old, &old.1).is_pending());
    assert!(poll(&mut receive_new, &new.1).is_pending());
    sender.try_send(1).unwrap();
    assert_eq!((old.0.get(), new.0.get()), (0, 1));
    sender.try_send(2).unwrap();
    assert_eq!((old.0.get(), new.0.get()), (1, 1));
}

/// With no receiver that waits, a channel takes values up to its capacity and no more: for each number of free slots,
/// and in each lap.
#[test]
fn a_channel_is_full_at_its_capacity() {
    for capacity in [1, 3, 20] {
        let (sender, receiver) = channel(&budget(), capacity).unwrap();
        let (mut sent, mut taken) = (0, 0);
        for round in 0..200 {
            while sender.try_send(sent).is_ok() {
                sent += 1;
                assert!(sent - taken <= capacity);
            }
            assert_eq!(sent - taken, capacity);
            for _ in 0..=round % capacity {
                assert_eq!(receiver.try_recv(), Ok(taken));
                taken += 1;
            }
        }
    }
}

/// Each value above the capacity is for a receiver that waits, and their number has a bound, also with
/// more receivers. The channel has no memory for one more.
#[test]
fn a_value_for_a_waiting_receiver_needs_no_free_slot_up_to_the_bound() {
    let (sender, receiver) = channel(&budget(), 1).unwrap();
    let mut receives: Vec<_> = (0..EXTRA + 2).map(|_| Box::pin(receiver.recv())).collect();
    for receive in &mut receives {
        assert!(poll(receive, Waker::noop()).is_pending());
    }
    for value in 0..=EXTRA {
        sender.try_send(value).unwrap();
    }
    assert_eq!(sender.try_send(9), Err(TrySendError::Full(9)));
    for (value, receive) in (0..=EXTRA).zip(receives.iter_mut()) {
        assert_eq!(poll(receive, Waker::noop()), Poll::Ready(Ok(value)));
    }
    // One receiver still waits, so one value more than the capacity fits.
    sender.try_send(7).unwrap();
    sender.try_send(8).unwrap();
    assert_eq!(sender.try_send(9), Err(TrySendError::Full(9)));
}

/// A receiver that usually gets another job soon must see the end without waking itself for more jobs.
#[cfg(all(feature = "local", not(loom)))]
#[test]
fn a_receiver_that_looks_again_sees_the_end_of_a_drain_at_once() {
    use crate::coop::{LOOKS, Pace, Terms, with};

    let (sender, receiver) = channel(&budget(), 1).unwrap();
    let mut reserved = sender.try_reserve(1).unwrap();
    receiver.close();
    let (wakes, waker) = counter();
    let mut terms = Terms {
        pace: Pace::Looks {
            left: LOOKS,
            found: false,
        },
        ..Terms::new(8)
    };
    with(&mut terms, || {
        let mut receive = pin!(receiver.recv());
        assert!(poll(&mut receive, &waker).is_pending());
        reserved.send(7).unwrap();
        assert_eq!(poll(&mut receive, &waker), Poll::Ready(Ok(7)));
        let before = wakes.get();
        assert_eq!(poll(&mut pin!(receiver.recv()), &waker), Poll::Ready(Err(Closed)));
        assert_eq!(wakes.get(), before);
    })
    .unwrap();
}

/// 20 waits of each kind: more than one group of wakes for each hold of the lock.
#[test]
fn a_close_wakes_each_waiting_endpoint_once() {
    let (sender, receiver) = channel::<u32>(&budget(), 1).unwrap();
    let mut waits: Vec<_> = (0..20).map(|_| (Box::pin(receiver.recv()), counter())).collect();
    for (receive, (_, waker)) in &mut waits {
        assert!(poll(receive, waker).is_pending());
    }
    drop(sender);
    for (receive, (wakes, waker)) in &mut waits {
        assert_eq!((wakes.get(), poll(receive, waker)), (1, Poll::Ready(Err(Closed))));
    }

    let (sender, receiver) = channel(&budget(), 1).unwrap();
    sender.try_send(100).unwrap();
    let mut waits: Vec<_> = (0..20).map(|value| (Box::pin(sender.send(value)), counter())).collect();
    for (send, (_, waker)) in &mut waits {
        assert!(poll(send, waker).is_pending());
    }
    receiver.close();
    for (value, (send, (wakes, waker))) in (0..).zip(&mut waits) {
        assert_eq!(
            (wakes.get(), poll(send, waker)),
            (1, Poll::Ready(Err(SendError(value))))
        );
    }
    assert_eq!(receiver.try_recv(), Ok(100));
    assert_eq!(receiver.try_recv(), Err(TryRecvError::Closed));
}

/// A receive that waits during a drain ends when another receiver takes the last value.
#[test]
fn the_take_of_the_last_value_of_a_closed_channel_ends_the_other_receives() {
    let (sender, receiver) = channel(&budget(), 1).unwrap();
    let (wakes, waker) = counter();
    let mut first = pin!(receiver.recv());
    let mut second = pin!(receiver.recv());
    assert!(poll(&mut first, Waker::noop()).is_pending());
    assert!(poll(&mut second, &waker).is_pending());
    sender.try_send(1).unwrap();
    drop(sender);
    assert_eq!(wakes.get(), 0);
    assert_eq!(poll(&mut first, Waker::noop()), Poll::Ready(Ok(1)));
    assert_eq!((wakes.get(), poll(&mut second, &waker)), (1, Poll::Ready(Err(Closed))));
}

#[test]
fn a_reservation_holds_its_slots_until_it_sends_or_drops() {
    let (sender, receiver) = channel(&budget(), 2).unwrap();
    assert_eq!(sender.try_reserve(3).unwrap_err(), ReserveError::TooLarge);
    let mut reservation = sender.try_reserve(2).unwrap();
    assert_eq!(sender.try_send(9), Err(TrySendError::Full(9)));
    assert_eq!(sender.try_reserve(1).unwrap_err(), ReserveError::Full);
    reservation.send(1).unwrap();
    assert_eq!(receiver.try_recv(), Ok(1));

    // The drop gives the slot that is left to a waiting send.
    let (wakes, waker) = counter();
    let mut send = pin!(sender.send(2));
    let mut later = pin!(sender.send(3));
    assert!(poll(&mut send, &waker).is_ready());
    assert!(poll(&mut later, &waker).is_pending());
    drop(reservation);
    assert_eq!((wakes.get(), poll(&mut later, &waker)), (1, Poll::Ready(Ok(()))));

    let mut full = sender.try_reserve(0).unwrap();
    assert_eq!(full.send(4), Err(TrySendError::Full(4)));
}

#[test]
fn a_drain_does_not_end_while_a_reservation_can_send() {
    let (sender, receiver) = channel(&budget(), 4).unwrap();
    let mut reservation = sender.try_reserve(2).unwrap();
    receiver.close();
    let (wakes, waker) = counter();
    let mut receive = pin!(receiver.recv());
    assert!(poll(&mut receive, &waker).is_pending());
    reservation.send(1).unwrap();
    assert_eq!((wakes.get(), poll(&mut receive, &waker)), (1, Poll::Ready(Ok(1))));
    assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));
    assert!(poll(&mut receive, &waker).is_pending());
    drop(reservation);
    assert_eq!((wakes.get(), poll(&mut receive, &waker)), (2, Poll::Ready(Err(Closed))));
}

#[test]
fn only_the_drop_of_the_last_receiver_aborts_and_it_drops_each_value_once() {
    let (drops, make) = counted();
    let (sender, first) = channel(&budget(), 4).unwrap();
    let second = first.clone();
    let mut reservation = sender.try_reserve(1).unwrap();
    sender.try_send(make(1)).unwrap();
    sender.try_send(make(2)).unwrap();
    drop(first);
    assert_eq!(second.try_recv().unwrap().0, 1);
    drop(second);
    assert_eq!(drops.load(Ordering::Relaxed), 2);
    assert_matches!(sender.try_send(make(3)), Err(TrySendError::Closed(Counted(3, _))));
    assert_matches!(reservation.send(make(4)), Err(TrySendError::Closed(Counted(4, _))));
}

/// A waker that takes a value of its channel when it wakes, and when it drops.
struct Enters(Receiver<u32>);

impl Wake for Enters {
    fn wake(self: Arc<Self>) {
        let _taken = self.0.try_recv();
    }
}

impl Drop for Enters {
    fn drop(&mut self) {
        let _taken = self.0.try_recv();
    }
}

/// A waker that runs or drops under the lock stops this test.
#[test]
fn a_waker_can_use_the_channel_when_it_wakes_and_when_it_drops() {
    let (sender, receiver) = channel(&budget(), 1).unwrap();
    let enters = || Waker::from(Arc::new(Enters(receiver.clone())));
    let mut receive = Box::pin(receiver.recv());
    // The second poll drops the waker of the first one, and the send wakes the second one.
    assert!(poll(&mut receive, &enters()).is_pending());
    assert!(poll(&mut receive, &enters()).is_pending());
    sender.try_send(1).unwrap();
    assert!(poll(&mut receive, &enters()).is_pending());
    drop(receive);

    sender.try_send(2).unwrap();
    let mut send = pin!(sender.send(3));
    assert!(poll(&mut send, &enters()).is_pending());
    // The drop of the first waker takes a value, so the channel has room for the send.
    let _polled = poll(&mut send, &enters());
    assert_eq!(poll(&mut send, Waker::noop()), Poll::Ready(Ok(())));
}

/// Threads that block on each side of a small channel move each value one time, and each thread ends.
/// A lost wake stops the test.
#[cfg(feature = "std")]
#[test]
fn threads_that_wait_on_both_sides_move_each_value_once_and_in_the_order_of_its_sender() {
    use crate::channel::tests::{in_producer_order, tag};

    const VALUES: u32 = 2_000;
    for capacity in [1, 3] {
        let (sender, receiver) = channel(&budget(), capacity).unwrap();
        let receivers: Vec<_> = (0..3)
            .map(|_| {
                let receiver = receiver.clone();
                std::thread::spawn(move || core::iter::from_fn(|| receiver.recv_blocking().ok()).collect::<Vec<_>>())
            })
            .collect();
        let senders: Vec<_> = (0..3)
            .map(|producer| {
                let sender = sender.clone();
                std::thread::spawn(move || {
                    for number in 0..VALUES {
                        sender.send_blocking(tag(producer, number)).unwrap();
                    }
                })
            })
            .collect();
        drop((sender, receiver));
        for sender in senders {
            sender.join().unwrap();
        }
        let taken: Vec<_> = receivers.into_iter().map(|thread| thread.join().unwrap()).collect();
        assert!(taken.iter().all(|values| in_producer_order(values)));
        let mut all = taken.concat();
        all.sort_unstable();
        let sent: Vec<_> = (0..3)
            .flat_map(|producer| (0..VALUES).map(move |number| tag(producer, number)))
            .collect();
        assert_eq!(all, sent);
    }
}
