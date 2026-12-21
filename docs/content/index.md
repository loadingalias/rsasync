# rsasync guides

Start with the [mixed-mode example](../../README.md#run-both-kinds-of-task) or [run the driver in your own loop](driver-only.md#run-the-example).
These guides cover this checkout. Check [platform support](platform-support.md) and [nightly Rust requirements](unstable-features.md).

## Run work

| Goal | Guides |
| --- | --- |
| Start workers and shut down | [Runtime](runtime.md), [tasks](tasks.md), [mixed mode](mixed-mode.md) |
| Place work | [Scheduling](scheduling.md), [blocking calls and compute jobs](blocking-service.md) |
| Check a host | [Capability report](capability-report.md), [refusals and errors](errors.md) |

## Share data and time

- [Shared types](shared-types.md), [buffer ownership](buffer-ownership.md) and [capacity permits](capacity.md)
- [Channels and events](channels.md)
- [Clocks](clocks.md), [timers](timers.md) and [physical time with error bounds](physical-time.md)

## Use I/O

| Resource | Guides |
| --- | --- |
| Network | [TCP](tcp.md), [UDP](udp.md), [driver operations](driver-only.md) |
| Files and local communication | [Files and durability](files.md), [IPC streams](ipc-streams.md), [pipes](pipes.md) |
| Processes | [Child processes](processes.md), [signals](signals.md) |
| Sockets you own | [Datagrams](datagram-io.md), [packet steering](packet-steering.md), [kernel TLS](kernel-tls.md) |
| Backends | [Linux io_uring](platform-support.md#the-io_uring-driver-on-linux), [epoll](epoll.md), [macOS kqueue](kqueue.md), [Windows IOCP and IoRing](iocp.md) |

## Inspect behavior

- [Observe runtime events](hook.md) or [control completion delivery](controlled-delivery.md).
- Check [thread races with Loom](concurrency-exploration.md) and [protocols with TLA+](design-models.md).
- [Find tests with special host requirements](platform-support.md#tests-that-need-a-host-setup).
