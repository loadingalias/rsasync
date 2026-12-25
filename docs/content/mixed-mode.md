# Run local and movable work in one runtime

Use a local task for state that one thread owns. It can keep an `Rc` across a wait.
Use movable tasks for `Send` work with uneven load. An idle worker can take a task from another worker in the pool.
The default features enable both modes. See [platform support](platform-support.md) for the available I/O on each target.

## Start both modes

```rust
use rsasync::runtime::{Mode, Runtime};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Runtime::builder().local_workers(2).movable_workers(2).build()?;
    for (index, worker) in runtime.report().workers().iter().enumerate() {
        println!("worker {index}: {:?}, shares CPUs {:?}", worker.mode(), worker.shared());
    }
    assert_eq!(runtime.report().workers()[2].mode(), Mode::Movable);
    Ok(())
}
```

The local workers come first, so `WorkerId`s 0 and 1 are local and 2 and 3 are movable. One plan
places all of them, and a plan with more workers than CPUs refuses unless you allow it: see
[Share CPUs](runtime.md#share-cpus). `shared()` gives the CPUs that a worker shares with another
worker of either mode.

## Hand values between the modes

A local task and a movable task exchange values through the bounded channels of
[`rsasync::channel`](channels.md). Each channel is `Send` for a `Send` value, so either end can be
in a task of either mode. A request can carry the sender of its reply:

```rust
use rsasync::capacity::Budget;
use rsasync::channel::{mpmc, oneshot};
use rsasync::runtime::{Runtime, WorkerId};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Runtime::builder().local_workers(1).movable_workers(1).build()?;
    let mut handle = runtime.handle()?;
    let budget = Budget::new(core::num::NonZeroU64::new(1 << 20).unwrap());
    let (requests, inbox) = mpmc::channel::<(u32, oneshot::Sender<u32>)>(&budget, 4)?;

    // A movable task serves the requests until the channel closes.
    let server = handle.spawn_movable(async move {
        while let Ok((value, reply)) = inbox.recv().await {
            let _sent = reply.send(value * 2);
        }
    })?;
    // A local task on worker 0 sends a request and waits for its reply.
    let client = handle.spawn_on(WorkerId::new(0), move || async move {
        let (reply, mut answer) = oneshot::channel(&budget).ok()?;
        requests.send((21, reply)).await.ok()?;
        answer.recv().await.ok()
    })?;
    assert_eq!(client.join_blocking()?, Some(42));
    server.join_blocking()?;
    Ok(())
}
```

When the channel fills, `send` waits and `try_send` returns the value.
A local stream stays on its worker.
A [movable stream](tcp.md#use-tcp-from-a-movable-task) can move while its pending operation stays on the original driver.

## Stop both modes

`runtime.shutdown()` requests cancellation in both modes and returns one `Shutdown` report.

- `workers()` lists one `WorkerShutdown` per worker in `WorkerId` order.
- `cancelled()` counts local tasks that shutdown cancelled, including queued factories that never ran.
- `debt()` counts operations still running when the grace period ended. Each reached its terminal event before shutdown returned.
- `movable_cancelled()` counts the movable tasks that the shutdown cancelled.

Every worker stays until all local and movable tasks end.
For example, a local driver can finish a receive for a movable task during its last poll.
The [shared grace period](runtime.md#stop-a-runtime) limits how long operations can finish before the runtime requests cancellation.

## A build with one mode

`default-features = false, features = ["local"]` gives the local mode only: no movable pool, no
movable workers, no `spawn_movable`, and no `rsasync::movable`. The movable mode needs `local`
too, because each movable worker, as each `block_on`, is a local owner that runs the pool.

## Run the examples

Run from the repository root with the [pinned toolchain](../../rust-toolchain.toml). Both examples use loopback TCP.

| Command | CPUs | What to check |
| --- | ---: | --- |
| `cargo run --locked -p movable_only` | 2 | 64 echo tasks, 8 CPU tasks, buffer reuse and cancellation of a waiting receive |
| `cargo run --locked -p mixed_mode` | 4 | One local worker, two movable workers and one compute thread. Check the three sums and the shutdown report. |

### Expected output of `movable_only`

<!-- The same text as `EXPECTED` of `examples/movable_only/src/main.rs`. Edit both. -->
```text
pressure: 64 echo tasks each got their 4 KiB back in order
pressure: 8 tasks that use the CPU each summed 1000000 numbers
tcp: the receive gave 8 of the 11 sent bytes: "hello wo"
tcp: the same buffer then received the rest: "rld"
tcp: after a dropped receive, the next receive gave "late"
tcp: a send to a peer that reset failed, and the same lease then went on a new stream: "again"
tcp: closed each stream and the listener
shutdown: 1 movable task cancelled, 0 operations of debt, grace period expired: false
```

### Expected output of `mixed_mode`

<!-- The same text as `EXPECTED` of `examples/mixed_mode/src/main.rs`. Edit both. -->
```text
plan: worker 0 is local, workers 1 and 2 are movable, and 1 compute thread runs beside them
handoff: the local task sent 3 requests, and the movable task sent back the sums [45, 4950, 499500]
handoff: a full channel gave the request back, and the same request then went through: 10
tcp: the local stream received 8 of the 11 bytes that the movable stream sent: "hello wo"
tcp: the same buffer then received the rest: "rld"
state: one Rc kept the 4 notes of the local task on worker 0
cancel: the local task cancelled the movable task that waited: Err(Cancelled)
handoff: the local task dropped 1 wait, and its reply came back to the movable task
shutdown: 1 local and 1 movable task cancelled, 0 operations of debt, 0 compute jobs ran at the end, grace period expired: false
```
