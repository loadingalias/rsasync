use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::{Future, pending};
use core::pin::{Pin, pin};
use core::task::{Context, Poll, Waker};

use super::OnceCell;
use crate::event::Event;
use crate::wait::tests::counter;

fn poll<F: Future + ?Sized>(call: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
    call.poll(&mut Context::from_waker(waker))
}

/// The calls are `Send`, so tasks of each mode can share a cell.
#[test]
fn each_caller_that_waits_wakes_with_the_value_and_runs_no_initializer() {
    let (cell, start) = (OnceCell::new(), Event::new());
    let (_, waker) = counter();
    let mut first = pin!(cell.get_or_init(async || {
        start.wait().await;
        7
    }));
    assert!(poll(first.as_mut(), &waker).is_pending());
    let mut others: Vec<_> = (0..3)
        .map(|_| {
            let call: Pin<Box<dyn Future<Output = &u32> + Send>> = Box::pin(cell.get_or_init(async || 8));
            (call, counter())
        })
        .collect();
    for (call, (_, waker)) in &mut others {
        assert!(poll(call.as_mut(), waker).is_pending());
    }

    start.notify_one();
    assert_eq!(poll(first, &waker), Poll::Ready(&7));
    // One wake for each, before another one runs.
    assert!(others.iter().all(|(_, (count, _))| count.get() == 1));
    for (mut call, (_, waker)) in others {
        assert_eq!(poll(call.as_mut(), &waker), Poll::Ready(&7));
    }
    assert_eq!(cell.get(), Some(&7));
}

#[test]
fn the_next_caller_makes_the_value_after_an_error_or_a_drop() {
    let cell = OnceCell::new();
    let (count, waker) = counter();
    assert_eq!(
        poll(pin!(cell.get_or_try_init(async || Err("refused"))), &waker),
        Poll::Ready(Err("refused"))
    );
    let mut next = pin!(cell.get_or_init(async || 7));
    {
        let mut dropped = pin!(cell.get_or_init(pending));
        assert!(poll(dropped.as_mut(), &waker).is_pending());
        assert!(poll(next.as_mut(), &waker).is_pending());
        assert_eq!(count.get(), 0);
    }
    assert_eq!(count.get(), 1);
    assert_eq!(poll(next, &waker), Poll::Ready(&7));
}
