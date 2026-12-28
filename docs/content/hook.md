# Instrumentation hook

`rsasync::hook` gives the events of the runtime to one consumer of the process, such as a tracing
or a telemetry library. The consumer makes its own spans and metrics from them. The runtime has no
dependency on a telemetry library.

[Add the crate](../../README.md#add-it-to-your-project) to your project. Then select the feature `hook`, which is off
by default:

```sh
cargo add rsasync --features hook
```

## Install a consumer

1. Implement `Hook`, which has one method, `fn event(&self, event: Event)`.
2. Give the process its consumer with `hook::install(&CONSUMER)`, before the first runtime or
   driver starts. An event before the install goes to no consumer.

`install` takes a `&'static dyn Hook`, and a process has one hook. A second call gives
`Err(Installed)` and changes nothing.

```rust
use std::sync::atomic::{AtomicU64, Ordering};

use rsasync::hook::{self, Event, Hook};

/// Counts the polls of the process, with no allocation and no lock.
struct Polls(AtomicU64);

impl Hook for Polls {
    fn event(&self, event: Event) {
        if let Event::Poll { .. } = event {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

static POLLS: Polls = Polls(AtomicU64::new(0));

fn main() -> Result<(), Box<dyn std::error::Error>> {
    hook::install(&POLLS)?;
    Ok(())
}
```

`event` runs on the thread of the event, inside the runtime, on the path that it observes. Do not
block in it, and keep it short. The runtime does not allocate, lock, or wait for an event, and no
event carries the bytes of an operation. A panic of `event` ends there: the runtime continues.

## Events

`Event` is `#[non_exhaustive]`, so a `match` needs a `_` arm.

| Event | When |
| --- | --- |
| `Spawn { task, parent }` | A spawn. `parent` is the task whose poll spawned it, or `None` for code that no task runs |
| `Poll { task, worker }` | A poll starts on this thread. `worker` is this thread if it is a worker of a runtime |
| `Polled { task }` | The poll ended |
| `Wake { task, worker }` | A wake on this thread. A waker that outlived its task can give it after the end of the task |
| `Transfer { task, worker }` | A movable task moved to this worker, which polls it next |
| `End { task, end }` | A task ended: `Ended::Completed`, `Ended::Cancelled`, or `Ended::Panicked` |
| `Submit { operation }` | An operation started at its home, the driver of this thread |
| `Complete { operation }` | The terminal event of an operation: the kernel uses its resources and buffers no more |
| `Arm { timer, deadline }` | A timer entered its storage |
| `Fire { timer }` | A turn of the storage of a timer reached its deadline |
| `Cancel { timer }` | A timer that did not fire dropped |
| `Started`, `Stopping`, `Stopped` | A runtime started, its shutdown or drop started, and each of its threads ended |

The identities are `Copy` and implement `Eq`, `Ord`, and `Hash`, so a consumer can key a table with
them:

- `TaskId`: no two tasks of the process have one identity.
- `OperationId`: the identity that `Operation::id` gives, of the operation of one driver.
- `TimerId`: the identity of a timer while it is in its storage. A later timer can take it again.
- `WorkerId`: the worker of a runtime.

## Keep a context across suspension and movement

A task can move to another worker at each poll, and it can wait between two polls. The events
`Spawn`, `Poll`, and `Polled` let a consumer keep its context with the task: at `Spawn`, the task
takes the context of its parent, and at `Poll`, the consumer makes the context of the task the
context of its thread. Code of the task then reads it on each worker that polls it, with no
argument and no wrapper of its future.

The example `examples/hook` keeps a trace in this way. Run it on Linux, macOS, or Windows with
`cargo run --locked -p hook`. A task reads its trace, spawns a child on a parked worker with
`spawn_movable_spread`, waits for it, and reads its trace again:

```text
trace of the task: Some(1)
trace of its child on another worker: Some(1)
trace of the task after its wait: Some(1)
```

Its consumer locks a map at each event, which is enough for an example. A consumer for production
use keeps its table with no lock on the paths of `Poll` and `Polled`.

## Cost

A build with no `hook` feature has no code of the hook. `cargo bench --bench hook` measures a task that a
local owner spawns, polls two times, wakes and ends, with its 7 events:

| Processor | No feature | The feature, no consumer | A consumer that counts |
| --- | --- | --- | --- |
| Xeon 6975P-C, Linux 7.0 | 159 ns | 177 ns | 213 ns |
| Graviton 4, Linux 7.0 | 238 ns | 264 ns | 338 ns |
