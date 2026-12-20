# rsasync

rsasync runs local and movable Rust tasks in one runtime. They share a resource budget and one shutdown report.

- A **local task** stays on its worker. It can keep an `Rc` across a wait.
- An idle worker can steal a ready **movable task**. Its pending I/O stays with the driver that submitted it.
- A **driver** can also run in your own event loop without the scheduler.

## Run both kinds of task

Use a checkout with the [pinned Rust toolchain](rust-toolchain.toml).
The example needs four available CPUs on Linux or Windows (x86_64 or ARM64) or macOS (ARM64).
From the repository root, run

```sh
cargo run --locked -p mixed_mode
```

A local task sends three requests through a bounded channel. A movable task returns the sums `[45, 4950, 499500]`.
The local task also reads 11 bytes from a TCP stream in two parts. Shutdown reports zero outstanding operations.

See the [example source](examples/mixed_mode/src/journey.rs) and [expected output](docs/content/mixed-mode.md#run-the-examples).
On Linux or macOS with one CPU, start with [the driver example](docs/content/driver-only.md#run-the-example).

## Choose an interface

| Goal | Start here |
| --- | --- |
| Start workers, spawn tasks and stop the runtime | [Runtime](docs/content/runtime.md) |
| Pass work between local and movable tasks | [Mixed mode](docs/content/mixed-mode.md) |
| Integrate completion I/O into another loop | [Driver only](docs/content/driver-only.md) |
| Check an operating system or backend | [Platform support](docs/content/platform-support.md) |

I/O takes owned buffers. If you drop or forget a future, the driver keeps its buffer until the kernel releases it.
Queues, tasks, timers and buffers have limits. A refused spawn returns the future or factory.
See [the guides](docs/content/index.md) for capacity planning, cancellation and recovery.

The API can change during alpha development. These guides describe this checkout.
The runtime uses Rust and the system ABI. It supplies no HTTP stack or TLS handshake.

[Apache License 2.0](LICENSE)
