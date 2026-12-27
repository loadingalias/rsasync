# rsasync

**DO NOT USE IN PRODUCTION.**

rsasync is a Rust async runtime. Local and movable tasks share one resource budget and shut down together.

## Choose an interface

| Interface | Purpose |
| --- | --- |
| [Local tasks](docs/content/tasks.md) | Keep state such as `Rc` on one worker across `.await` |
| [Movable tasks](docs/content/runtime.md#spawn-movable-work) | Let idle workers take ready `Send` tasks |
| [Driver only](docs/content/driver-only.md#run-the-example) | Run completion I/O in your own event loop |

Even when a task moves, its pending operations stay with their driver. The driver keeps each buffer until the kernel releases it.
A refused spawn returns the future or factory.

## Run both kinds of task

Use four available CPUs on a [supported host](docs/content/platform-support.md#native-operations).
Run the [mixed-mode example](examples/mixed_mode/src/journey.rs) from the repository root.

```sh
cargo run --locked -p mixed_mode
```

Look for `[45, 4950, 499500]` and `0 operations of debt` in the [output](docs/content/mixed-mode.md#expected-output-of-mixed_mode).
On Linux or macOS with one CPU, use the [driver example](docs/content/driver-only.md#run-the-example).

## Add it to your project

1. Add the crate. It needs stable Rust 1.101 or later. Version 0.1.0 is not on crates.io yet, so take it from Git.

   ```sh
   cargo add rsasync --git https://github.com/loadingalias/rsasync
   ```

2. [Write a TCP service](docs/content/service.md), or [port a Tokio application](docs/content/tokio-port.md).
3. [Test your application](docs/content/testing.md) with simulated time and a simulated network. A failure comes back from its seed.

Each minor version before 1.0 can change the API. Applications supply HTTP and handle TLS handshakes.

[All guides](docs/content/index.md) · [Apache License 2.0](LICENSE)
