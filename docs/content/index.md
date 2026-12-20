# rsasync guides

These guides describe the code in this checkout. An alpha release can have a different API.
Check [platform support](platform-support.md) and the [features that need nightly Rust](unstable-features.md) before you build.

## Run work

- [Start and stop a runtime](runtime.md) or [drive I/O from your own loop](driver-only.md).
- [Choose local or movable tasks](tasks.md), [combine both modes](mixed-mode.md) and [check scheduling costs](scheduling.md).
- [Run blocking calls and compute jobs](blocking-service.md) outside worker polls.
- [Check the selected backend](capability-report.md) and [handle refusals and errors](errors.md).

## Share data and time

| Goal | Guides |
| --- | --- |
| Control memory and ownership | [Shared types](shared-types.md), [buffer ownership](buffer-ownership.md), [capacity and permits](capacity.md) |
| Send values or signal an event | [Channels and events](channels.md) |
| Set a deadline or measure time | [Clocks](clocks.md), [timers](timers.md), [physical time and its error bound](physical-time.md) |

## Use I/O

| Resource | Guides |
| --- | --- |
| Network | [TCP streams](tcp.md), [UDP sockets](udp.md) |
| Files and local communication | [Files and durability](files.md), [IPC streams](ipc-streams.md), [pipes](pipes.md) |
| Processes | [Child processes](processes.md), [signals](signals.md) |
| A socket you already own | [Datagrams](datagram-io.md), [packet steering](packet-steering.md), [kernel TLS](kernel-tls.md) |
| Backend details | [Linux epoll](epoll.md), [macOS kqueue](kqueue.md), [Windows IOCP](iocp.md) |

## Inspect behavior

- [Observe runtime events](hook.md) and [control completion delivery in a test](controlled-delivery.md).
- [Check thread races with Loom](concurrency-exploration.md) or [check protocols with TLA+](design-models.md).
- [Identify tests that need special hosts](platform-support.md#tests-that-need-a-host-setup).
