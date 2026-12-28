# Explore concurrent code

[Loom](https://docs.rs/loom/0.7.3/loom/) runs production Rust under different thread schedules and memory orderings.
Use it for lost wakes, double releases and races on shared cells.
Use the [design models](design-models.md) for protocol rules and [native tests](platform-support.md) for operating system behavior.
To test an application, use a [replay](testing.md).

## Run the tests

```sh
cargo xtask explore --no-fail-fast
```

The command selects the `explore` modules of `rsasync` and `rstypes`.
It builds with `--cfg loom` and debug assertions in `target/loom/release`.
An empty selection fails. Check the count of tests that ran. Nextest excludes ordinary tests from this build.

- To narrow the run, add `-p rsasync` or a test name. A second `-E` filter can include ordinary tests.
- To trace a failure, set `LOOM_LOG=trace` and `LOOM_LOCATION=1` for that test.
- Each test sets its own preemption bound or uses the full search.
  The command clears `LOOM_MAX_PREEMPTIONS`, `LOOM_MAX_DURATION`, `LOOM_MAX_PERMUTATIONS` and `LOOM_CHECKPOINT_FILE`.
  These settings can omit schedules without failing the test.

## What the tests cover

| Risk | Start here |
| --- | --- |
| Early worker exit, handle limits and an accepted task on a failed worker | [Worker counts and handles](../../src/runtime/explore.rs), [movable pool](../../src/task/pool/explore.rs), [channel close](../../src/channel/mpmc/explore.rs) |
| Lost cancellation, stale wakes, concurrent steals or access after withdrawal | [Local tasks](../../src/task/explore.rs), [deque](../../src/task/deque/explore.rs), [driver access](../../src/task/gate/explore.rs), [owner lifetime](../../src/task/late/explore.rs) |
| Wrong operation or duplicate release | [Operation table](../../src/table/explore.rs), [completion](../../src/completion/explore.rs), [file access](../../src/driver/plain/gate/explore.rs) |
| A movable send blocks in a lease destructor or misses a wake | [Send queue](../../src/driver/plain/explore.rs) |
| Lost wake or stale time | [Waiters](../../src/wait/explore.rs), [movable pool](../../src/task/pool/explore.rs), [channels](../../src/channel), [events](../../src/event/explore.rs), [permits](../../rstypes/src/capacity/order/explore.rs), [timers](../../src/timer/explore.rs), [clock readers](../../src/clock/measured/sequence/explore.rs) |
| A charge, buffer or shared value returns twice | [Capacity](../../rstypes/src/capacity/explore.rs), [leases](../../rstypes/src/buffer/explore.rs), [pools](../../rstypes/src/buffer/pool/explore.rs), [counted pointers](../../rstypes/src/memory/explore.rs) |

## Write an exploration test

1. Name a failure a caller can observe. Arrange the smallest race that can cause it.
2. Put a test in `#[cfg(all(test, loom))] mod explore` beside the production code.
3. Call the real operations in a Loom model. Start peers with `loom::thread::spawn`.
4. Check the result, including any required wake or release. An extra poll can hide a lost wake.
5. Make the named failure in a scratch copy, and run the test there. If the test passes, it does not reach the race.

## The `sync` module

Use the [runtime](../../src/sync.rs) or [shared types](../../rstypes/src/sync.rs) module for synchronization.
These modules select native types in normal builds and Loom types in the crate's own unit tests.
Each access to a Loom atomic there first notifies a condition variable. Otherwise Loom 0.7 misses the race of a load with a later exchange.
Access shared cells through `with` and `with_mut` so Loom can track each access.

## Limits

A pass covers the tested schedules and bounds. Keep the memory-order argument with the code.
Loom can miss relaxed load buffering and can report impossible orders for sequentially consistent loads and stores.

The file gate runs on Windows and macOS. A Linux run excludes those two tests.
Dependencies keep native synchronization. Test `rstypes` races in `rstypes`.
Loom sees the worker count, but the runtime's `OnceLock` and OS waits stay native.
The [worker exit tests](../../models/task-lifecycle/README.md#worker-exit-in-the-runtime) check actual thread exit and I/O progress.
Kernel ring words, signal handlers and native reference counts for wakers and trait objects also stay outside Loom.
