//! The blocking service as an application or another library uses it: each submission comes from
//! outside the crate. The waits use no scheduler, as in driver-only use.
#![cfg(feature = "std")]

use core::assert_matches;
use core::future::Future;
use core::num::NonZeroU64;
use core::pin::pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::task::Wake;
use std::thread;
use std::time::Instant;

use rsasync::blocking::{Config, Error, Failed, Job, Reason, Service};
use rsasync::capacity::Budget;

const STACK: usize = 256 << 10;

/// The longest wait of a test for an event that no waiter shows: a job that returns, the stop of
/// the admission, or the end of a thread.
const WAIT: Duration = Duration::from_secs(10);

fn budget() -> Budget {
    Budget::new(NonZeroU64::new(64 << 20).unwrap())
}

/// A gate that jobs wait at until the test opens it.
#[derive(Clone, Default)]
struct Gate(Arc<(Mutex<bool>, Condvar)>);

impl Gate {
    fn wait(&self) {
        let (open, changed) = &*self.0;
        drop(changed.wait_while(open.lock().unwrap(), |open| !*open).unwrap());
    }

    fn open(&self) {
        let (open, changed) = &*self.0;
        *open.lock().unwrap() = true;
        changed.notify_all();
    }
}

/// Polls `future` on this thread until it is ready, as a caller-owned loop with no scheduler does.
fn block_on<F: Future>(future: F) -> F::Output {
    struct Unpark(thread::Thread);

    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        thread::park();
    }
}

/// A job type of another library, whose input a refusal gives back.
struct Lookup(String);

impl Job for Lookup {
    type Output = usize;

    fn run(self) -> usize {
        self.0.len()
    }
}

#[test]
fn each_refusal_returns_the_job_with_its_reason() {
    let budget = budget();
    let service = Service::new(&budget, Config::new().threads(1).jobs(1).stack(STACK)).unwrap();
    let submitter = service.submitter();

    let rest = budget.reserve(budget.available()).unwrap();
    let refused = submitter.submit(Lookup("budget.example".into())).unwrap_err();
    assert_matches!(refused.reason(), Reason::Budget(_));
    assert_eq!(refused.into_inner().0, "budget.example");
    drop(rest);

    let gate = Gate::default();
    let mut held = submitter
        .submit({
            let gate = gate.clone();
            move || gate.wait()
        })
        .unwrap();
    let refused = submitter.submit(Lookup("full.example".into())).unwrap_err();
    assert_eq!(refused.reason(), Reason::Full);
    assert_eq!(refused.into_inner().0, "full.example");
    gate.open();
    assert_eq!(held.wait_blocking(), Ok(()));

    service.teardown();
    let refused = submitter.submit(Lookup("ended.example".into())).unwrap_err();
    assert_eq!(refused.reason(), Reason::Ended);
    assert_eq!(refused.into_inner().0, "ended.example");
}

/// Sends on its channel when it drops.
struct Probe(mpsc::Sender<()>);

impl Drop for Probe {
    fn drop(&mut self) {
        self.0.send(()).unwrap();
    }
}

#[test]
fn an_abandoned_job_holds_its_slot_until_it_returns_and_then_its_result_drops() {
    let budget = budget();
    // More threads than job slots: only the bound keeps a free thread from a third job.
    let service = Service::new(&budget, Config::new().threads(4).jobs(2).stack(STACK)).unwrap();
    let submitter = service.submitter();
    let gate = Gate::default();
    let (dropped, results) = mpsc::channel();
    let job = || {
        let (gate, dropped) = (gate.clone(), dropped.clone());
        move || {
            gate.wait();
            Probe(dropped)
        }
    };

    // Each waiter drops at once. The jobs still hold their slots, so only two are admitted.
    let admitted = (0..8).filter(|_| submitter.submit(job()).is_ok()).count();
    assert_eq!(admitted, 2);
    gate.open();
    // The abandoned jobs run until they return, and their results then drop.
    results.recv().unwrap();
    results.recv().unwrap();

    // The slots ended when the jobs returned, before their results dropped, so the service admits
    // a job again at once.
    let mut waiter = submitter.submit(|| 7).unwrap();
    assert_eq!(waiter.wait_blocking(), Ok(7));
    service.teardown();
}

#[test]
fn teardown_waits_for_the_running_job_drops_the_queue_and_joins_each_thread() {
    let budget = budget();
    let service = Service::new(&budget, Config::new().threads(1).jobs(3).stack(STACK)).unwrap();
    let submitter = service.submitter();
    let gate = Gate::default();
    let returned = Arc::new(AtomicBool::new(false));
    let (started, start) = mpsc::channel();
    let mut first = submitter
        .submit({
            let (gate, returned) = (gate.clone(), Arc::clone(&returned));
            move || {
                started.send(()).unwrap();
                gate.wait();
                returned.store(true, Ordering::SeqCst);
                1
            }
        })
        .unwrap();
    let mut queued = [submitter.submit(|| 2).unwrap(), submitter.submit(|| 3).unwrap()];
    start.recv().unwrap();

    // The gate opens only after the teardown stopped the admission, at most after `WAIT`. It
    // opens before a failure too, so a failure never leaves the teardown waiting for the job.
    let opener = thread::spawn(move || {
        let deadline = Instant::now() + WAIT;
        let stopped = loop {
            match submitter.submit(|| 0) {
                Err(refused) if refused.reason() == Reason::Ended => break Ok(()),
                Err(refused) if refused.reason() != Reason::Full => break Err(format!("{:?}", refused.reason())),
                Ok(_) => break Err("an admitted job, while each job slot is occupied".to_owned()),
                Err(_) if Instant::now() >= deadline => break Err(format!("no stop in {WAIT:?}")),
                Err(_) => thread::yield_now(),
            }
        };
        gate.open();
        stopped.unwrap();
    });
    let report = service.teardown();
    assert!(returned.load(Ordering::SeqCst));
    assert_eq!((report.running(), report.dropped()), (1, 2));
    opener.join().unwrap();

    assert_eq!(first.wait_blocking(), Ok(1));
    for waiter in &mut queued {
        assert_eq!(waiter.wait_blocking(), Err(Failed::Ended));
    }
    drop((first, queued));
    // Each charge ended, also the stack of the joined thread.
    assert_eq!(budget.available(), budget.bound());
}

#[test]
fn a_drop_with_no_teardown_keeps_the_charge_of_a_running_thread_until_it_ends() {
    let budget = budget();
    let service = Service::new(&budget, Config::new().threads(1).jobs(1).stack(STACK)).unwrap();
    let gate = Gate::default();
    let (started, start) = mpsc::channel();
    let mut waiter = service
        .submitter()
        .submit({
            let gate = gate.clone();
            move || {
                started.send(()).unwrap();
                gate.wait();
                5
            }
        })
        .unwrap();
    start.recv().unwrap();

    drop(service);
    // The thread still runs its job, so its stack stays charged.
    assert!(budget.bound() - budget.available() >= STACK as u64);
    gate.open();
    assert_eq!(waiter.wait_blocking(), Ok(5));
    drop(waiter);
    // The thread ends after its job, and the charge of its stack then ends, at most after `WAIT`.
    let deadline = Instant::now() + WAIT;
    while budget.available() != budget.bound() {
        assert!(Instant::now() < deadline, "the stack charge did not end in {WAIT:?}");
        thread::yield_now();
    }
}

#[test]
fn a_panicking_job_gives_panicked_and_its_thread_runs_the_next_job() {
    let budget = budget();
    let service = Service::new(&budget, Config::new().threads(1).jobs(1).stack(STACK)).unwrap();
    let submitter = service.submitter();

    let mut failed = submitter.submit(|| -> u32 { panic!("the job fails") }).unwrap();
    assert_eq!(block_on(failed.wait()), Err(Failed::Panicked));
    drop(failed);
    // The waiter has the result, so the one job slot is free, and the one thread runs the next
    // job.
    let mut next = submitter.submit(|| 7).unwrap();
    assert_eq!(block_on(next.wait()), Ok(7));
    service.teardown();
}

/// Panics when it drops.
struct Bomb;

impl Drop for Bomb {
    fn drop(&mut self) {
        panic!("the drop of the result fails");
    }
}

#[test]
fn a_panic_in_the_drop_of_an_abandoned_result_does_not_end_the_thread() {
    let budget = budget();
    let service = Service::new(&budget, Config::new().threads(1).jobs(1).stack(STACK)).unwrap();
    let submitter = service.submitter();
    let gate = Gate::default();

    // The waiter drops before the job returns, so the result drops on the one thread.
    drop(
        submitter
            .submit({
                let gate = gate.clone();
                move || {
                    gate.wait();
                    Bomb
                }
            })
            .unwrap(),
    );
    gate.open();
    // The one thread still runs the next job. No waiter shows when the job returns and its slot
    // ends, so the test submits until the service admits the job, at most for `WAIT`.
    let deadline = Instant::now() + WAIT;
    let mut next = loop {
        match submitter.submit(|| 7) {
            Ok(waiter) => break waiter,
            Err(refused) => assert_eq!(refused.reason(), Reason::Full),
        }
        assert!(
            Instant::now() < deadline,
            "the job with no waiter did not return in {WAIT:?}"
        );
        thread::yield_now();
    };
    assert_eq!(next.wait_blocking(), Ok(7));
    service.teardown();
}

/// A thread starts only when a job finds no idle thread, within the bound. A service with the
/// default configuration starts none at `new`, and `Config::started` starts its threads at once.
/// Two jobs one after the other take one thread. Three jobs that block at one time start the two
/// threads of the bound, and the third job waits for one of them.
#[test]
fn a_thread_starts_only_when_a_job_finds_no_idle_thread_within_the_bound() {
    let budget = budget();
    let config = Config::new().threads(2).jobs(3).stack(STACK);
    assert_eq!(Service::new(&budget, config).unwrap().teardown().started(), 0);
    assert_eq!(
        Service::new(&budget, config.started(2)).unwrap().teardown().started(),
        2
    );
    assert_matches!(Service::new(&budget, config.started(3)), Err(Error::Config));

    // A waiter has its result after the thread counts itself idle, so the next job takes it.
    let service = Service::new(&budget, config).unwrap();
    let submitter = service.submitter();
    for value in [1, 2] {
        assert_eq!(submitter.submit(move || value).unwrap().wait_blocking(), Ok(value));
    }
    assert_eq!(service.teardown().started(), 1);

    let service = Service::new(&budget, config).unwrap();
    let submitter = service.submitter();
    let gate = Gate::default();
    let mut waiters: Vec<_> = (0..3)
        .map(|value| {
            let gate = gate.clone();
            submitter
                .submit(move || {
                    gate.wait();
                    value
                })
                .unwrap()
        })
        .collect();
    gate.open();
    for (value, waiter) in (0..).zip(&mut waiters) {
        assert_eq!(waiter.wait_blocking(), Ok(value));
    }
    assert_eq!(service.teardown().started(), 2);
}

/// With no thread that lives, a submission for which the system starts no thread refuses with the
/// error of the system, gives the job back, and keeps no charge. `Service::new` refuses the same
/// start of `Config::started`. No process has the address space for a stack of 2^50 bytes.
#[test]
fn a_submission_refuses_when_no_thread_lives_and_none_starts() {
    let budget = Budget::new(NonZeroU64::new(1 << 52).unwrap());
    let config = Config::new().threads(1).jobs(1).stack(1 << 50);
    let service = Service::new(&budget, config).unwrap();
    let before = budget.available();
    let refused = service.submitter().submit(Lookup("thread.example".into())).unwrap_err();
    assert_matches!(refused.reason(), Reason::Thread(_));
    assert_eq!(
        (refused.into_inner().0.as_str(), budget.available()),
        ("thread.example", before)
    );
    assert_eq!(service.teardown().started(), 0);
    assert_matches!(Service::new(&budget, config.started(1)), Err(Error::Thread(_)));
}

/// A service charges the stack of each thread at `new`, also of a thread that has not started,
/// so a start on demand never needs more of the budget: the charge is the one of a service whose
/// threads all started at once. The teardown ends each charge.
#[test]
fn a_service_charges_each_stack_at_new_also_of_a_thread_that_has_not_started() {
    let charged = |config| {
        let budget = budget();
        let service = Service::new(&budget, config).unwrap();
        let held = budget.bound() - budget.available();
        service.teardown();
        assert_eq!(budget.available(), budget.bound());
        held
    };
    let config = Config::new().threads(3).jobs(2).stack(STACK);
    let on_demand = charged(config);
    assert!(on_demand >= 3 * STACK as u64, "the charge {on_demand} holds each stack");
    assert_eq!(on_demand, charged(config.started(3)));
}
