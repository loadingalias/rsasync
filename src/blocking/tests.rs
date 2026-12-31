use alloc::string::String;
use core::assert_matches;
use core::num::NonZeroU64;

use super::{Config, Reason, Service};
use crate::capacity::Budget;
use crate::table::tests::allocations::each_refusal;

/// A trace identifies file work by its worker name. A bad name must fail before the first submission.
#[test]
fn a_service_keeps_its_worker_name_even_when_the_first_job_starts_the_thread() {
    let budget = Budget::new(NonZeroU64::new(1 << 22).unwrap());
    for started in [0, 1] {
        let config = Config::new().threads(1).started(started);
        let before = budget.available();
        assert_matches!(Service::named(&budget, config, "file\0worker"), Err(super::Error::Name));
        assert_eq!(budget.available(), before);
        let service = Service::named(&budget, config, "file-worker").unwrap();
        let mut result = service.submitter().submit(std::thread::current).unwrap();
        assert_eq!(result.wait_blocking().unwrap().name(), Some("file-worker"));
        drop(result);
        service.teardown();
        assert_eq!(budget.available(), before);
    }
}

/// Each refusal of the allocator gives `Allocation` with the job, and keeps no charge and no
/// memory. A submission that boxes the job after the job moves aborts the process, and fails.
#[test]
fn a_submission_that_the_allocator_refuses_gives_the_job_back() {
    let budget = Budget::new(NonZeroU64::new(1 << 22).unwrap());
    // The thread starts at `new`: `std` aborts at a refused allocation of a thread start.
    let config = Config::new().threads(1).started(1).jobs(1).stack(256 << 10);
    let service = Service::new(&budget, config).unwrap();
    let submitter = service.submitter();
    let before = budget.available();
    let refusals = each_refusal(|| {
        submitter
            .submit(|| String::from("done"))
            .map_err(|refused| (refused, budget.available()))
    });
    assert!(!refusals.is_empty());
    for ((refused, available), held) in refusals {
        assert_eq!((refused.reason(), available, held), (Reason::Allocation, before, 0));
        assert_eq!(refused.into_inner()(), "done");
    }
    service.teardown();
}

/// A timed wait gives a result that came first, expires at its deadline while its job stalls,
/// expires at once at a deadline that passed, and leaves the job, whose result a later wait takes.
/// A result that races the deadline is never lost, and a deadline of another domain refuses with
/// no wait. Each case runs on both native clocks.
#[cfg(any(linux_kernel, target_os = "macos"))]
#[test]
fn a_timed_wait_gives_the_result_or_expires_at_its_deadline_and_keeps_the_job() {
    use core::time::Duration;
    use std::sync::mpsc;

    use super::WaitError;
    use crate::clock::NativeClock;
    use crate::time::{Deadline, Suspend};

    let budget = Budget::new(NonZeroU64::new(1 << 22).unwrap());
    let service = Service::new(&budget, Config::new().threads(2).jobs(4).stack(256 << 10)).unwrap();
    let submitter = service.submitter();
    for suspend in [Suspend::Advances, Suspend::Pauses] {
        let clock = NativeClock::new(suspend).unwrap();
        let after = |ms| Deadline::at(clock.now().checked_add(Duration::from_millis(ms)).unwrap());

        let mut done = submitter.submit(|| 7).unwrap();
        assert_eq!(done.wait_blocking_until(after(10_000), clock), Ok(7));

        let (release, stall) = mpsc::channel::<()>();
        let mut stalled = submitter.submit(move || stall.recv().is_ok()).unwrap();
        let start = clock.now();
        assert_eq!(stalled.wait_blocking_until(after(20), clock), Err(WaitError::Expired));
        assert!(clock.now().duration_since(start).unwrap() >= Duration::from_millis(20));
        assert_eq!(
            stalled.wait_blocking_until(Deadline::at(start), clock),
            Err(WaitError::Expired)
        );
        release.send(()).unwrap();
        assert_eq!(stalled.wait_blocking_until(after(10_000), clock), Ok(true));

        for _ in 0..20 {
            let mut racing = submitter
                .submit(|| std::thread::sleep(Duration::from_millis(1)))
                .unwrap();
            match racing.wait_blocking_until(after(1), clock) {
                Ok(()) => {}
                expired => {
                    assert_eq!(expired, Err(WaitError::Expired));
                    assert_eq!(racing.wait_blocking(), Ok(()));
                }
            }
        }

        // A dropped waiter leaves its job, which ends and frees its place for the next job.
        let (release, stall) = mpsc::channel::<()>();
        drop(submitter.submit(move || stall.recv().is_ok()).unwrap());
        release.send(()).unwrap();
        assert_eq!(
            submitter
                .submit(|| 9)
                .unwrap()
                .wait_blocking_until(after(10_000), clock),
            Ok(9)
        );
    }
    let advances = NativeClock::new(Suspend::Advances).unwrap();
    let pauses = NativeClock::new(Suspend::Pauses).unwrap();
    let mut job = submitter.submit(|| 10).unwrap();
    assert_eq!(
        job.wait_blocking_until(Deadline::at(pauses.now()), advances),
        Err(WaitError::Foreign)
    );
    assert_eq!(job.wait_blocking(), Ok(10));
    service.teardown();
}
