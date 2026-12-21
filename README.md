# rsasync

A Rust async runtime for local and movable tasks. Both share one resource budget and shut down together.

## Choose an interface

| Goal | Use |
| --- | --- |
| Keep state such as `Rc` on one worker | [Local tasks](docs/content/tasks.md) |
| Let idle workers take ready `Send` tasks | [Movable tasks](docs/content/runtime.md#spawn-movable-work) |
| Run completion I/O in your own event loop | [Driver only](docs/content/driver-only.md#run-the-example) |

Pending I/O stays with the driver that started it. The driver keeps each buffer until the kernel releases it.
A refused spawn returns the future or factory.

## Run both kinds of task

Use the [pinned Rust nightly](rust-toolchain.toml) and four available CPUs.
Run from the repository root on Linux or Windows (x86_64 or ARM64) or macOS (ARM64).

```sh
cargo run --locked -p mixed_mode
```

The [example](examples/mixed_mode/src/journey.rs) computes `[45, 4950, 499500]` and reads 11 TCP bytes in two parts.
Check the [output](docs/content/mixed-mode.md#expected-output-of-mixed_mode) for zero outstanding operations at shutdown.
With one CPU on Linux or macOS, run the [driver example](docs/content/driver-only.md#run-the-example).

[Start a runtime](docs/content/runtime.md#start-a-runtime) · [Check platform support](docs/content/platform-support.md) · [All guides](docs/content/index.md)

The API can change during alpha development. Applications supply HTTP and handle TLS handshakes.

[Apache License 2.0](LICENSE)
