//! The named risk: a call finds no value, the value comes, and then the call waits for a turn that nobody
//! gives. Loom does not see the accesses to the value, so the maker has the turn before the race. Its end
//! then takes the lock of the event in each order of the two threads.

use alloc::boxed::Box;
use core::future::Future;
use core::pin::pin;
use core::task::Context;

use super::OnceCell;
use crate::event::Event;
use crate::sync::Arc;
use crate::wait::tests::counter;

#[test]
fn a_call_that_races_the_end_of_an_initializer_gets_its_value() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(3);
    model.check(|| {
        let (cell, start) = (Arc::new(OnceCell::new()), Arc::new(Event::new()));
        let (count, waker) = counter();
        let mut maker = {
            let (cell, start) = (Arc::clone(&cell), Arc::clone(&start));
            Box::pin(async move { *cell.get_or_init(async || start.wait().await).await })
        };
        let (_, other) = counter();
        assert!(maker.as_mut().poll(&mut Context::from_waker(&other)).is_pending());
        let maker = loom::thread::spawn(move || {
            start.notify_one();
            assert!(maker.as_mut().poll(&mut Context::from_waker(&other)).is_ready());
        });

        let mut cx = Context::from_waker(&waker);
        let mut call = pin!(cell.get_or_init(async || ()));
        let first = call.as_mut().poll(&mut cx);
        maker.join().unwrap();
        assert!(first.is_ready() || count.get() == 1 && call.poll(&mut cx).is_ready());
    });
}
