//! The events of a mixed-mode run, with their identities, as a consumer sees them.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::assert_matches;
use core::future::pending;
use core::time::Duration;
use std::sync::Mutex;

use super::*;
use crate::clock::NativeClock;
use crate::driver::TcpOptions;
use crate::runtime::Runtime;
use crate::task::{JoinError, spawn_movable, timer};
use crate::time::{Deadline, Suspend};

/// A consumer that keeps each event, and panics after each end of a poll and of a task. That panic prints nothing.
struct Recorder(Mutex<Vec<Event>>);

impl Hook for Recorder {
    fn event(&self, event: Event) {
        self.0.lock().unwrap().push(event);
        if matches!(event, Event::Polled { .. } | Event::End { .. }) {
            std::panic::resume_unwind(Box::new("the consumer failed"));
        }
    }
}

static RECORDER: Recorder = Recorder(Mutex::new(Vec::new()));

/// The task of this poll.
fn me() -> TaskId {
    TASK.with(Cell::get).expect("a task polls")
}

/// A timer of `millis` on the owner of this thread.
async fn sleep(millis: u64) {
    let clock = NativeClock::new(Suspend::Pauses).unwrap();
    let later = clock.now().checked_add(Duration::from_millis(millis)).unwrap();
    timer(Deadline::at(later)).unwrap().await.unwrap();
}

/// A movable child changes worker, waits for a timer and connects a TCP
/// stream. A local task, a cancelled task, and a task that panics run beside them. The consumer
/// sees each event with the identities of these tasks, of the operation, and of the workers. Its own
/// panics change nothing in the runtime.
#[test]
fn a_consumer_sees_the_events_of_each_task_operation_timer_and_runtime_with_their_identities() {
    install(&RECORDER).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let runtime = Runtime::builder().local_workers(1).movable_workers(2).build().unwrap();
    let mut handle = runtime.handle().unwrap();
    let parent = handle
        .spawn_movable(async move {
            let child = spawn_movable(async move {
                drop(crate::movable::tests::leave().await);
                let moved = worker().unwrap();
                sleep(1).await;
                let stream = crate::movable::TcpStream::connect(address, TcpOptions::default())
                    .unwrap()
                    .await
                    .unwrap()
                    .unwrap();
                drop(stream);
                (me(), moved)
            })
            .unwrap();
            let child = child.await.unwrap();
            (me(), child)
        })
        .unwrap();
    let local = handle
        .spawn_on(WorkerId::new(0), || async {
            // A timer that drops before its deadline.
            let clock = NativeClock::new(Suspend::Pauses).unwrap();
            let later = clock.now().checked_add(Duration::from_secs(60)).unwrap();
            drop(timer(Deadline::at(later)).unwrap());
            me()
        })
        .unwrap();
    let cancelled = handle.spawn_movable(pending::<()>()).unwrap();
    cancelled.cancel();
    let panicked = handle.spawn_movable(async { panic!("a task that panics") }).unwrap();
    let Ok((parent, (child, moved))) = parent.join_blocking() else {
        panic!("the parent did not complete");
    };
    let local = local.join_blocking().unwrap();
    assert_matches!(cancelled.join_blocking(), Err(JoinError::Cancelled));
    assert_matches!(panicked.join_blocking(), Err(JoinError::Panicked(_)));
    drop(listener.accept().unwrap());
    drop(handle);
    drop(runtime.shutdown());

    let events = RECORDER.0.lock().unwrap().clone();
    let has = |wanted: &dyn Fn(&Event) -> bool| events.iter().any(wanted);
    assert!(has(&|event| *event
        == Event::Spawn {
            task: parent,
            parent: None
        }));
    assert!(has(&|event| *event
        == Event::Spawn {
            task: child,
            parent: Some(parent)
        }));
    assert!(has(&|event| *event
        == Event::Transfer {
            task: child,
            worker: moved
        }));
    assert!(has(
        &|event| matches!(event, Event::Poll { task, worker: Some(_) } if *task == parent)
    ));
    assert!(has(&|event| *event
        == Event::Poll {
            task: local,
            worker: Some(WorkerId::new(0))
        }));
    assert!(has(&|event| *event == Event::Polled { task: child }));
    assert!(has(
        &|event| matches!(event, Event::Wake { task, .. } if *task == child)
    ));
    for task in [parent, child, local] {
        assert!(has(&|event| *event
            == Event::End {
                task,
                end: Ended::Completed
            }));
    }
    assert!(has(&|event| matches!(
        event,
        Event::End {
            end: Ended::Cancelled,
            ..
        }
    )));
    assert!(has(&|event| matches!(
        event,
        Event::End {
            end: Ended::Panicked,
            ..
        }
    )));
    // The connect of the child: one operation that starts and reaches its terminal event.
    let submitted: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            Event::Submit { operation } => Some(*operation),
            _ => None,
        })
        .collect();
    assert!(
        submitted
            .iter()
            .any(|operation| has(&|event| *event == Event::Complete { operation: *operation })),
        "no operation reached its terminal event"
    );
    // The timer of the child fires, and the timer of the local task drops before its deadline.
    let fired = |timer: TimerId| has(&|event| *event == Event::Fire { timer });
    let cancelled = |timer: TimerId| has(&|event| *event == Event::Cancel { timer });
    let armed: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            Event::Arm { timer, .. } => Some(*timer),
            _ => None,
        })
        .collect();
    assert!(armed.iter().any(|&timer| fired(timer)), "no timer fired");
    assert!(armed.iter().any(|&timer| cancelled(timer)), "no timer was cancelled");
    let lifecycle: Vec<_> = events
        .iter()
        .filter(|event| matches!(event, Event::Started | Event::Stopping | Event::Stopped))
        .collect();
    assert_eq!(lifecycle, [&Event::Started, &Event::Stopping, &Event::Stopped]);
}
