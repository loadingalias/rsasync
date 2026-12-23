//! The loads are the CPU time of one completion, in nanoseconds, and its bytes, with the sleep, the
//! look, and the gather, and the completions that a gather takes. The measurements of R334 on two
//! hosts gave the first six of them.

use core::time::Duration;

use super::{Choice, EPOCH, FileLimit, PAUSE_MAX, Wait};

type Load = ([(u64, u64); 3], u64);

/// Requests of many connections, with several completions for each sleep.
const REQUESTS: Load = ([(6_700, 64), (7_270, 64), (7_620, 64)], 2);
/// Bursts of datagrams on a host whose sleep already collects them.
const COLLECTED: Load = ([(1_550, 1_200), (1_890, 1_200), (1_640, 1_200)], 8);
/// The same bursts on a host that wakes for each datagram.
const BURSTS: Load = ([(1_900, 1_200), (2_600, 1_200), (1_500, 1_200)], 7);
/// One request at a time.
const TURNS: Load = ([(8_000, 64), (4_900, 64), (9_600, 64)], 1);
/// Separate datagrams at an even rate. The gather saves a sixth, but it takes only two of them, so
/// its delay shows in the latency of each one.
const DELAYED: Load = ([(2_400, 1_200), (3_300, 1_200), (1_980, 1_200)], 2);
/// The same datagrams on a host whose wakes cost more. There, the sender keeps its rate only with the
/// gather.
const SLOWED: Load = ([(2_750, 1_200), (3_900, 1_200), (1_940, 1_200)], 2);
/// A stream of small messages: the look splits the data of one completion into ten.
const SPLIT: Load = ([(4_500, 1_000), (2_000, 100), (5_000, 1_000)], 1);
/// The same stream, on a host where the gather joins three completions.
const JOINED: Load = ([(2_300, 100), (2_400, 100), (3_000, 300)], 4);

/// R334: after each change of the load, an owner finds the wait whose work costs the least CPU
/// time, and uses it for all but a small part of its work. A wait that stays from an earlier load
/// costs up to twice the CPU time of the correct one.
#[test]
fn the_owner_uses_the_wait_whose_work_costs_the_least() {
    let loads = [
        (REQUESTS, Wait::Sleep),
        (COLLECTED, Wait::Sleep),
        (BURSTS, Wait::Gather),
        (TURNS, Wait::Look),
        (DELAYED, Wait::Sleep),
        (SLOWED, Wait::Gather),
        (SPLIT, Wait::Sleep),
        (JOINED, Wait::Gather),
    ];
    for (before, _) in loads {
        for (load, best) in loads {
            let mut choice = Choice::new([Wait::Sleep, Wait::Look, Wait::Gather]);
            let mut run = |load: Load, epochs: u32| {
                let mut in_best = 0;
                for _ in 0..epochs {
                    let wait = choice.wait();
                    in_best += u32::from(wait == best);
                    let (cpu, bytes) = load.0[wait as usize];
                    let gathers = if wait == Wait::Gather { EPOCH / load.1 } else { 0 };
                    choice.end(cpu * EPOCH, EPOCH, bytes * EPOCH, gathers);
                }
                in_best
            };
            run(before, 1_000);
            // The time to find the new wait: a trial of each other wait after the longest pause.
            run(load, 2 * PAUSE_MAX[1]);
            let in_best = run(load, 1_000);
            assert!(
                in_best >= 980,
                "{before:?} then {load:?}: {best:?} in {in_best} of 1,000 epochs"
            );
        }
    }
}

/// The limit of a file wait follows the prediction of the `menu` governor of Linux. The sleeps are the
/// means of R804 on an i7ie.2xlarge. At a depth of 32, each timer only costs CPU time. At a depth of
/// 1, a wait with no timer reached C6 and gave a p99 of 340 µs, not 95 µs.
#[test]
fn the_file_limit_applies_only_while_the_sleeps_are_long() {
    let mut limit = FileLimit {
        possible: true,
        long: u8::MAX,
    };
    let mut after = |sleeps: usize, micros: u64| {
        (0..sleeps).for_each(|_| limit.record(Duration::from_micros(micros)));
        limit.applies()
    };
    assert!(after(0, 0), "the first waits have no history");
    assert!(!after(8, 11), "the reads of a depth of 32");
    assert!(!after(1, 90), "one long sleep is an outlier");
    assert!(after(1, 90), "the reads of a depth of 1");
    assert!(after(100, 2), "a wait that did not sleep changes nothing");
}
