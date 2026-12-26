# rsasync guides

Start with [a TCP service](service.md), or [port a Tokio application](tokio-port.md).
You can also run [local and movable tasks together](../../README.md#run-both-kinds-of-task) or [drive I/O in your own loop](driver-only.md#run-the-example).
Check [platform support](platform-support.md) and [nightly Rust requirements](unstable-features.md).
Each Rust example is a whole program for `src/main.rs`, or a function. `cargo xtask test` compiles them all.

## Run work

- [Start and stop a runtime](runtime.md), [spawn tasks](tasks.md) and [pass work between modes](mixed-mode.md)
- [Schedule workers](scheduling.md) and [run blocking calls and compute jobs](blocking-service.md)
- [Check driver capabilities](capability-report.md) and [handle refusals and errors](errors.md)

## Share data and time

- [Shared types](shared-types.md), [buffer ownership](buffer-ownership.md) and [capacity permits](capacity.md)
- [Channels, events and once-cells](channels.md)
- [Clocks](clocks.md), [timers](timers.md) and [physical time with error bounds](physical-time.md)

## Use I/O

| Resource | Guides |
| --- | --- |
| Network | [TCP](tcp.md), [kernel TLS of a TCP stream](kernel-tls.md#use-kernel-tls-on-a-stream), [UDP](udp.md), [UDP receive buffers](udp.md#select-a-buffer-on-arrival) |
| Files and local communication | [Files and durability](files.md), [polled I/O](files.md#polled-io), [NVMe commands](nvme.md), [IPC streams](ipc-streams.md), [pipes](pipes.md) |
| Processes | [Child processes](processes.md), [signals](signals.md) |
| Other crates | [Crates with the I/O traits of futures-io or Tokio](io-traits.md), [a descriptor of another crate](io-traits.md#wait-for-a-descriptor-of-another-crate) |
| Sockets you own | [Datagrams](datagram-io.md), [packet steering](packet-steering.md), [packets past the network stack](af-xdp.md), [kernel TLS](kernel-tls.md) |
| Backends | [Linux io_uring](platform-support.md#the-io_uring-driver-on-linux), [epoll](epoll.md), [macOS kqueue](kqueue.md), [Windows IOCP and IoRing](iocp.md) |

## Test and inspect

- [Test your application](testing.md) with simulated time and a simulated network, and repeat a failure from its seed.
- [Observe runtime events](hook.md) or [control completion delivery](controlled-delivery.md).
- Check [thread races with Loom](concurrency-exploration.md) and [protocols with TLA+](design-models.md).
- [Find tests with special host requirements](platform-support.md#tests-that-need-a-host-setup).
