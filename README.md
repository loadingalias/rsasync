# rsasync

Run local and movable Rust tasks under one budget. Shutdown waits for all tasks and reports outstanding I/O.

- **Local tasks** stay on one worker and can hold an `Rc` across a wait.
- **Movable tasks** can move to an idle worker. Pending I/O stays with the driver that submitted it.
- **Driver only** lets you run completion I/O in your own event loop.

## Run both kinds of task

Use the [pinned Rust toolchain](rust-toolchain.toml) and four available CPUs.
Run this example on Linux or Windows (x86_64 or ARM64) or macOS (ARM64).

```sh
cargo run --locked -p mixed_mode
```

Expect sums of `[45, 4950, 499500]`, an 11-byte TCP read in two parts and zero outstanding operations at shutdown.
See the [source](examples/mixed_mode/src/journey.rs) and [output](docs/content/mixed-mode.md#run-the-examples).
With one CPU on Linux or macOS, use the [driver example](docs/content/driver-only.md#run-the-example).

## Choose an interface

| Goal | Start here |
| --- | --- |
| Start workers, spawn tasks and stop the runtime | [Runtime](docs/content/runtime.md) |
| Pass work between local and movable tasks | [Mixed mode](docs/content/mixed-mode.md) |
| Integrate completion I/O into another loop | [Driver only](docs/content/driver-only.md) |
| Check an operating system or backend | [Platform support](docs/content/platform-support.md) |

The driver keeps each owned buffer until the kernel releases it, even if you drop or forget the future.
A refused spawn returns the future or factory.

[All guides](docs/content/index.md) describe this checkout. The API can change during alpha development.
The runtime uses Rust and the system ABI. Applications supply HTTP and TLS handshakes.

[Apache License 2.0](LICENSE)
