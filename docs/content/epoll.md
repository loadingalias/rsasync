# The epoll backend

On Linux, the driver can use epoll when the kernel refuses io_uring.
Both backends use the same [operation and buffer ownership rules](driver-only.md#the-contract).
Check the [capability report](capability-report.md) before requesting optional features.

## Select the backend

| `Config` | Kernel refuses io_uring (`EPERM` or `ENOSYS` at ring creation) | Kernel allows io_uring |
| --- | --- | --- |
| `Config::new()`, the permissive selection | epoll, and `report().fallback()` gives the error number | io_uring |
| `Config::new().backend(Backend::IoUring)` | `Driver::new` gives `Error::Refused`, and no driver exists | io_uring |
| `Config::new().backend(Backend::Epoll)` | epoll | epoll |
| `Config::new().backend(Backend::Kqueue)`, `Backend::Iocp`, or `Backend::IoRing` | `Driver::new` gives `Error::Refused` with the kind `Unsupported` | `Driver::new` gives `Error::Refused` with the kind `Unsupported` |

On Android, the driver always runs epoll, because Android denies io_uring to apps. The driver makes
no ring there, so `fallback()` is `None`, and `Config::new().backend(Backend::IoUring)` gives
`Error::Refused` with the kind `Unsupported`.

The [capability report](capability-report.md) states the selection:

```rust
use rsasync::driver::{Backend, Config, Driver};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let driver = Driver::new(Config::new())?;
    let report = driver.report();
    if report.backend() == Backend::Epoll {
        // `fallback()` is `Some(1)` (`EPERM`) under `kernel.io_uring_disabled` or a seccomp profile.
        println!("io_uring refused with {:?}: the driver runs epoll", report.fallback());
    }
    Ok(())
}
```

On epoll, only [zero-copy sends](#zero-copy-sends) have a feature probe.
If a required feature is missing, `Driver::new` returns `Error::Unsupported`.

The movable I/O types (`rsasync::movable`) run on epoll too. A receive of a stream or of one datagram on a movable
worker waits in the readiness queue that the workers share, as on io_uring. Each other operation that must wait waits
at its home, the driver of the worker that started it, in a one-shot registration of the socket. A receive and a send
of one stream can wait there at one time. The driver first tries to change the stream registration with `epoll_ctl`.
If the registration does not exist, a second call adds it. A new child watch tries to add the process descriptor
first.
See [TCP from a movable task](tcp.md#use-tcp-from-a-movable-task).

## How each operation runs

| Operations | On epoll |
| --- | --- |
| TCP, [IPC streams](ipc-streams.md), and pipes: accept, connect, receive, send, vectored send, half-close, close | One nonblocking call on the thread of the driver when epoll reports the descriptor ready. A local bind and a local connect are system calls, ready at once, as on io_uring. A receive into a selected buffer ([`Driver::provide`](driver-only.md)) takes its buffer only when its data comes |
| UDP: one datagram, with its metadata, segments, and truncation | One nonblocking `sendmsg` or `recvmsg`, with the control messages of [datagram I/O](datagram-io.md) |
| UDP batches: `send_batch` and `recv_batch` | One `sendmmsg` or `recvmmsg` for the batch. A send that went only in part sends the rest in the next call |
| Bind and listen (`Call::Bind`, `Call::BindUdp`) | System calls on the thread of the driver (`Route::SystemCall`) |
| The exit of a child (`Call::WaitChild`) | epoll waits for the process descriptor, then one nonblocking `waitid` (`Route::Poll`). A poll that finds no status, for a traced child, waits for the timer of the children of the driver ([Wait for the exit](processes.md#wait-for-the-exit)) |
| Files and directories (`Call::File`, `Call::SetFileLen`) | A job of your [blocking service](blocking-service.md), with positional calls (`preadv2`, `pwritev2`, and the others), because epoll cannot wait on a regular file (`Route::BlockingService`) |
| A [file that a stream sends](tcp.md#send-a-file) (`Call::SendFile`) | epoll waits for room in the socket, then one `sendfile` in a job of your blocking service, as on io_uring (`Route::BlockingService`) |
| A [TLS record with its content type](kernel-tls.md#use-kernel-tls-on-a-stream) (`Call::SendRecord`) | epoll waits for room in the socket, then one nonblocking `sendmsg`, as on io_uring (`Route::Poll`) |
| Spawn of a child | A job of your blocking service, as on io_uring |
| [Signals](signals.md) | The same streams as on io_uring. The handler writes the wake descriptor that epoll watches |

An ordinary nonblocking call releases its buffer on return. A zero-copy send that transfers data waits for a release notice.
Cancellation ends a call that still waits for readiness with `ECANCELED`.
A file job runs to completion and releases its buffer on return.

## Helper threads

The driver starts no thread on either backend, and `report().helper_threads()` gives 0. On epoll,
each file operation runs on a thread of the blocking service that you give with
`Driver::use_blocking`, and you set the count of its threads (`blocking::Config::threads`). With no service, a file operation refuses with `Reason::Blocking` before it
starts, so no file call blocks the thread of the driver. Size the service for the file operations
that run at one time: a full service refuses with `Reason::Blocking`, and the caller keeps its
buffer.

```rust,no_run
use core::num::NonZeroU64;

use rsasync::blocking::{self, Service};
use rsasync::capacity::Budget;
use rsasync::driver::{Backend, Config, Driver};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let budget = Budget::new(NonZeroU64::new(16 << 20).unwrap());
    let service = Service::new(&budget, blocking::Config::new().threads(4).jobs(64))?;
    let mut driver = Driver::new(Config::new().backend(Backend::Epoll))?;
    driver.use_blocking(service.submitter());
    // Open, read, and write files on the driver here.
    driver.teardown()?;
    service.teardown();
    Ok(())
}
```

## Registrations

The driver registers each socket and pipe end in its epoll instance when it takes the descriptor,
and it removes the registration before the close. A pipe end gets `O_NONBLOCK` at the registration.
When epoll does not take a descriptor, for example at the limit of `fs.epoll.max_user_watches`, the
adoption refuses with `Reason::Register` and gives the descriptor back, open: `adopt_reader` and
`adopt_writer` give it in `Refused::into_inner`. An accepted connection that the driver cannot
register stays with the listener, and the accept gives `OutOfMemory`, as with no free resource
slot.

## Drive it

`turn`, `wait`, and `teardown` work as on io_uring ([driver-only use](driver-only.md)). Each turn
takes the events of epoll with no wait. The wake descriptor (`AsFd` of the driver) is the epoll
descriptor: it is readable when an event of a resource waits or another thread wakes the driver, so
a host reactor watches it as on io_uring.

## Zero-copy sends

Keep copy sends as the default. This experimental path has no measured size threshold.
The [native tests](platform-support.md#the-io_uring-driver-on-linux) cover TCP and UDP on the driver and local workers.

1. Check `driver.report().probed().contains(Feature::ZeroCopySend)`.
   The driver tests `SO_ZEROCOPY` on new IPv4 TCP and UDP sockets. It also enables the option on each socket before use.
2. Request a [TCP](tcp.md#request-a-zero-copy-send) or [UDP](udp.md#request-a-zero-copy-send) send through the driver or a local task.
   A [movable stream](tcp.md#send-in-order-through-a-queue) copies on epoll.
   For TCP, use a stream the driver connected or accepted. An adopted stream can have a send history the driver cannot count.
   A zero-copy request returns `Reason::Unsupported` for an adopted stream or a socket that refuses the option.
   Recover the payload with `into_inner()` and use `send`, `send_vectored` or `send_to`.
3. Start the next send after the send result. Keep driving the home driver until each release returns its payload.
   A failed call or a call that sends no data gives `SendUsage::NoNotice`.

Linux can report several [`MSG_ZEROCOPY` sends](https://docs.kernel.org/networking/msg_zerocopy.html) in one error queue notice.
The driver matches both ends of each range, including ranges that cross zero. Notices can arrive out of order.
In one ARM64 test, a single notice released two 4,096-byte TCP sends. The peer read all 8,192 bytes in order.
The driver keeps the socket open until its last notice. A [TCP reset](tcp.md#close-with-a-pending-release) can end the wait for the peer.
Only a notice releases a buffer that the kernel still holds. See also [UDP close](udp.md#close).
