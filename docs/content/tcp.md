# TCP on the driver

Use the [driver](driver-only.md), a [local task](#use-tcp-from-a-task) or a [movable task](#use-tcp-from-a-movable-task).
To give a stream to a crate that needs the traits of `futures-io` or `tokio::io`, use an [adapter](io-traits.md).
Linux uses io_uring or [epoll](epoll.md). macOS uses [kqueue](kqueue.md). Windows uses [IOCP](iocp.md).
On Windows, the driver also supports [Registered I/O](iocp.md#registered-io) for outbound connections.

## Operations

Each operation gives an `Operation` future. Turn the driver until the future is ready. The outer
`Result` of the output is `Err(Ended)` only if the driver ended first.

| Call | Borrows | Output | Refusal |
| --- | --- | --- | --- |
| `Driver::bind(address, options)` | Nothing | `io::Result<TcpListener>`: a nonblocking socket that listens. See [Bind and listen](#bind-and-listen) | `Refused<()>` |
| `Driver::connect(address, options)` | Nothing | `io::Result<TcpStream>`: a nonblocking stream to `address` | `Refused<()>` |
| `Driver::accept(&mut listener)` | The listener | `io::Result<(TcpStream, SocketAddr)>`: the stream and the address of its peer | `Refused<()>` |
| `Driver::recv(&mut stream, backing)` | The read half | `(io::Result<usize>, Backing)`: the count, and the buffer with the bytes after its earlier bytes | `Refused<Backing>`, with the buffer |
| `Driver::recv_selected(&mut stream)` | The read half | `io::Result<Backing>`: the buffer that the kernel selected from the pool of `Driver::provide`, with the bytes. With no free buffer, it waits until one returns ([Driver-only use](driver-only.md#receive-with-no-buffer-while-you-wait)) | `Refused<()>`, also with `Reason::Buffers` when the driver has no pool |
| `Driver::send(&mut stream, lease)` | The write half | `(io::Result<usize>, Lease)`: the count, and the lease | `Refused<Lease>`, with the lease |
| `Driver::send_all(&mut stream, lease)` | The write half | `(io::Result<usize>, Lease)`: the length of the lease, and the lease. See [Send each byte](#send-each-byte) | `Refused<Lease>`, with the lease |
| `Driver::send_vectored(&mut stream, regions)` | The write half | `(io::Result<usize>, Regions)`: the count across the regions, and the regions. See [Send several regions](#send-several-regions) | `Refused<Regions>`, with the regions |
| `Driver::send_zero_copy(&mut stream, lease)`, `Driver::send_vectored_zero_copy(&mut stream, regions)` | The write half until the send result | Two futures for the [count and the buffer release](#request-a-zero-copy-send). Linux only | `Refused<Lease>` or `Refused<Regions>`, with the payload |
| `Driver::shutdown_write(&mut stream)` | The write half | `io::Result<()>`. See [Half-close](#half-close) | `Refused<()>` |
| `Driver::close(stream)` | Takes the stream | `Closed` | `Refused<TcpStream>`, with the stream |
| `Driver::close_listener(listener)` | Takes the listener | `Closed` | `Refused<TcpListener>`, with the listener |
| `Driver::release_stream(stream)` | Takes the stream | `OwnedFd`, or `OwnedSocket` on Windows, at once, with no close. See [Give a connection to another worker](#give-a-connection-to-another-worker) | `Refused<TcpStream>`, with the stream |
| `Driver::adopt_stream(fd)` | Takes the descriptor | `TcpStream`, at once | `Refused<OwnedFd>`, or `Refused<OwnedSocket>` on Windows, with the descriptor |
| `Operation::cancel(&self)` | Nothing | The future gives its output later, as usual | None |
| `Driver::set_options(&socket, options)` | Nothing | `io::Result<()>`, at once. See [Socket options](#socket-options) | None |
| `Driver::options(&socket)` | Nothing | `io::Result<TcpOptions>`, at once | None |
| `Driver::peer_addr(&stream)`, `Driver::local_addr(&stream)` | Nothing | `io::Result<SocketAddr>`, at once. See [The addresses of a stream](#the-addresses-of-a-stream) | None |
| `Driver::set_send_limits(&mut writer, limits, &budget)` | Nothing | `()`, at once: the stream has a send queue. See [Send in order through a queue](#send-in-order-through-a-queue) | `Refused<()>` |
| `Driver::admit(&mut writer, lease)` | Nothing | `u64`, at once: the offset after the last byte of the lease | `Refused<Lease>`, with the lease |
| `Driver::admit_file(&mut writer, range)` | Nothing | `u64`, at once: the offset after the last byte of a range of a file. On Linux and macOS. See [Send a file](#send-a-file) | `Refused<FileRange>`, with the range |
| `Driver::install_send_keys`, `Driver::install_receive_keys`, `Driver::admit_record`, `Driver::received_record` | Nothing | At once. On Linux, with the feature `ktls`. See [Kernel TLS](#kernel-tls) | `Refused<Lease>` of `admit_record`, with the lease |
| `Driver::accepted(&writer)` | Nothing | `io::Result<Accepted>`, at once, with no system call | None |
| `Driver::poll_room(&mut writer, len, cx)`, `Driver::poll_settled(&mut writer, end, cx)` | Nothing | `Poll<io::Result<()>>` | None |

The future of `bind` and `connect` gives an error of the system, for example `ConnectionRefused`
when no listener has the port, or `OutOfMemory` when each resource slot of the driver is in use.

A refusal gives a `Reason`: `Operations` (each operation slot is in use), `Queue` (the submission
queue stays full), `Resource` (the driver does not own the socket), or `Buffers`. A release gives
`Busy`, and an adopt gives `NotTcp`, `Resources`, or `Register`.

`TcpStream::split` gives the read half and the write half, so that a receive and a send can run at
one time. A receive and a send take the stream or its half: `driver.recv(&mut stream, ...)` and
`driver.recv(reader, ...)` are the same operation.

`ReadHalf` and `WriteHalf` are unsized types, so `mem::swap` cannot exchange the halves of two
sockets. A generic function that takes a half needs the `?Sized` bound, for example
`fn send_it<W: AsMut<WriteHalf> + ?Sized>(writer: &mut W)`.

## Bind and listen

`Driver::bind` makes a nonblocking socket, sets its options, binds it, and listens on it. On
Linux and macOS, the listener reuses its address (`SO_REUSEADDR`), as `std` does. On Windows it
does not, because there the option lets another socket take a bound port. Its backlog is the most that the
kernel takes (`net.core.somaxconn`). The listener gives its local address with
`TcpListener::local_addr`, for example the port of a bind to port 0.

Where the kernel has the bind and listen operations of io_uring (Linux 6.11 and later), the ring
runs them, and the future is ready after the next turn. On an earlier kernel, the driver makes
the system calls, and the future is ready at once. The driver finds the operations with a probe
of the ring when it starts, not from the kernel version.

### Accept a burst of connections

Single accept is the default. To request multishot, use
`Config::new().accepts(Shot::Multi)` from `rsasync::driver`.
Pass the configuration to `Driver::new` or `Runtime::builder().driver(...)`.
Read [`Report::accepts()`](capability-report.md) to check the mode.

A local io_uring driver first accepts one connection. If Linux reports more waiting connections,
the next accept can drain a burst without waiting for a new arrival.
The driver reads the peer address of each connection with `getpeername` at delivery.
If that lookup fails, the accept returns the OS error.
Movable sockets, controlled delivery and drivers without the required kernel flags use single accepts.

The driver allocates one queue for all its TCP listeners when it enables multishot.
It reserves one descriptor per completion slot and one for the final result.
With the default ring, allow 513 extra open descriptors and 2,052 bytes for their numbers.
While one listener uses the queue, the other listeners use single accepts.

A full queue leaves later arrivals in the kernel backlog.
If the driver has no stream slot, accept returns `OutOfMemory` and keeps the connection.
Release a stream before accepting again. A dropped accept leaves the connections in order.
Closing the listener closes each connection that no caller took.

## The addresses of a stream

`Driver::peer_addr` and `Driver::local_addr` give the addresses of a stream with the values of the
kernel (`getpeername` and `getsockname`). They make one system call each time, so read them once
for each connection. Each stream has them: a stream from `connect`, from `accept`, and from
`adopt_stream`. A stream that a listener with a wildcard address accepted gives the concrete
local address, for example `127.0.0.1:8080` for a listener at `0.0.0.0:8080`.

A failed call gives the error of the system, for example `NotConnected` after the peer reset the
connection, or `NotFound` for a stream of another driver. It never gives an address that it did not
read from the kernel.

## Socket options

`TcpOptions` has one field for each option. `None` keeps the value of the system.
`Driver::bind` and `Driver::connect` set the options before the bind or the connect. Set
`reuse_port` and `only_v6` there, because the kernel uses them at the bind.
`Driver::set_options` sets the options of a stream or a listener later, and `Driver::options`
reads each one back, with the value of the kernel.

| Field | Option | Effect |
| --- | --- | --- |
| `no_delay` | `TCP_NODELAY` | Send small segments at once, with no Nagle delay |
| `keepalive` | `SO_KEEPALIVE` | Send keepalive probes on an idle connection |
| `only_v6` | `IPV6_V6ONLY` | An IPv6 socket takes no IPv4 traffic. `options` gives `None` for an IPv4 socket. Linux sets it on a socket that binds one IPv6 address, for example `::1` |
| `send_buffer` | `SO_SNDBUF` | The send buffer size in bytes |
| `receive_buffer` | `SO_RCVBUF` | The receive buffer size in bytes |
| `reuse_port` | `SO_REUSEPORT` | Sockets of one user can bind the same address, and the kernel spreads the connections between them |
| `close` | `SO_LINGER` | `Close::Reset`: each later close of the stream, also at a drop, resets the connection. `Close::Orderly`: a close gives the peer the end of the stream. `options` gives `None` for a linger with a time other than 0, which the runtime never sets. See [A close that resets](#a-close-that-resets) |

An accepted stream takes `no_delay` and `keepalive` from its listener on Linux and macOS, so set them there and
save a call for each stream. Set `close` on each stream: on macOS, a stream does not take it from its listener.

Linux takes a buffer size of at most `net.core.wmem_max` (send) or `net.core.rmem_max`
(receive), and it doubles the value for its own bookkeeping. So `options` gives twice the value
that you set, when that value is not above the limit. macOS and Windows keep the value.

## Send each byte

One `send` is one send of the kernel, which can send only part of the lease, for example when the
send buffer of the socket is full. `send_all` sends each byte of the lease, in as many sends of the
kernel as it takes, and the driver sends the rest itself. Its future gives the length of the lease.

- After `cancel()`, the future gives the count of the bytes that went before the cancel took
  effect, or `ECANCELED` if none went.
- If the stream fails after some bytes, for example at a reset of the peer, the future gives a
  `WriteFailed` with the exact count of the bytes that went. If no byte went, it gives the error of
  the kernel.
- A drop of the future does not stop the send. It runs on until each byte went or it failed, and
  the next send of the stream starts after it. If it fails, the write direction fails, and the next
  send gives the count, as [A failed write direction](#a-failed-write-direction) tells.

So a protocol can start the send of a response and receive the next request while the send runs.
It then takes the result of the send, which has ended by then, with no wait. A response whose lease
and count you do not need goes through the send queue instead, with no future for each send: see
[Send in order through a queue](#send-in-order-through-a-queue). On a local stream:

<!-- The same text as the doctest of `rsasync::local::TcpStream::send_all`. Edit both. -->
```rust
use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::driver::TcpOptions;
use rsasync::local::{TcpListener, TcpStream};
use rsasync::runtime::Runtime;

let runtime = Runtime::builder().build()?;
runtime.block_on(async {
    let mut listener = TcpListener::bind("127.0.0.1:0".parse()?, TcpOptions::default())?.await??;
    let connect = TcpStream::connect(listener.local_addr(), TcpOptions::default())?;
    let (mut server, _peer) = listener.accept()?.await??;
    let mut client = connect.await??;
    let (mut read, mut write) = server.split();

    // The server sends the response to the first request, and receives the second request while
    // the send runs. It then takes the result of the send, which ended.
    client.send_all(Lease::from(b"one".to_vec()))?.await?.0?;
    let request = read.recv_selected()?.await??;
    let send = write.send_all(Lease::from(request))?;
    client.send_all(Lease::from(b"two".to_vec()))?.await?.0?;
    let next = read.recv_selected()?.await??;
    let (sent, _lease) = send.await?;
    assert_eq!((sent?, next.bytes()), (3, &b"two"[..]));

    let (received, buffer) = client.recv(Backing::from(Vec::with_capacity(64)))?.await?;
    assert_eq!(&buffer.bytes()[..received?], b"one");
    Ok::<(), Box<dyn std::error::Error>>(())
})??;
```

## Send several regions

`Driver::send_vectored` sends the bytes of several leases, in order, in one operation, with no copy
that joins them. `Regions` owns the leases and the array that names them for the kernel. Make it
one time and use it again, so that each send allocates nothing. `into_leases` gives its leases back.

The count can end inside a region. On Linux and macOS, one operation takes only the first 1,024
regions. `Regions::advance` then drops each region that went and makes the region that went in part
a view of its rest, with no copy, so the next send continues the stream:

<!-- The same text as the doctest of `rsasync::driver::WriteFailed`. Edit both. -->
```rust
use rsasync::buffer::Lease;
use rsasync::driver::Regions;

let mut regions = Regions::with_capacity(3);
regions.push(Lease::from(b"HTTP/1.1 200 OK\r\n".to_vec()));
regions.push(Lease::from(b"content-length: 5\r\n\r\n".to_vec()));
regions.push(Lease::from(b"hello".to_vec()));
while !regions.is_empty() {
    let send = driver.send_vectored(&mut stream, regions)?;
    let (sent, back) = run(&mut driver, send)??;
    regions = back;
    regions.advance(sent?);
}
```

A vectored send is a send of the write direction: it waits for the sends before it, and the rules
for a dropped send apply to it.

## Request a zero-copy send

Use `send` by default. On Linux, check [`Feature::ZeroCopySend`](capability-report.md) before requesting zero-copy.
The kernel or device can still copy data. [epoll](epoll.md#zero-copy-sends) support is experimental and has no measured threshold.

On io_uring, consider zero-copy for a kernel send of at least 65,536 bytes.
The table compares host CPU time per byte for one TCP flow between two hosts on Linux 7.0.
Each ratio divides the cost of `send` by the cost of zero-copy. Values above 1 favor zero-copy.
The ranges cover ARM64 and x86_64.

| Bytes of one send | Ordinary buffer | Buffer of the registered pool |
| ---: | --- | --- |
| 8,192 or less | 0.6 to 0.8: a loss | 0.7 to 0.9: a loss |
| 16,384 to 24,576 | 0.9 to 1.1: no clear change | 1.0 to 1.4: no certain gain on x64 |
| 32,768 | 1.2 to 1.3: a gain, certain only on ARM64 | 1.3 to 1.5: a gain, certain only on ARM64 |
| 65,536 | 1.8 to 1.9 | 2.2 to 2.3 |

Count the bytes of one kernel send across all regions.
With 16 regions of 4,096 bytes, the ratio for `send_vectored_zero_copy` was 1.3 to 1.8.
Use copy sends on loopback. The kernel copies those bytes anyway.

A zero-copy send has two events. The send result gives the count and frees the write direction.
The release returns the buffer when the kernel stops using it. This can require an acknowledgment from the peer.

1. Call `let (sent, release) = driver.send_zero_copy(&mut stream, lease)?;`.
   For several regions, call `send_vectored_zero_copy`. A local task calls the same methods on the
   stream or on its write half.
2. Drive `sent` to get the count of the bytes that went, or the error. A send can go in part, as
   `send` does. You can now send again: the bytes keep the order of the sends.
3. Drive `release` for the copy report and the payload: `let (usage, lease) = release.await?;`.
   Drop `release` to discard both. The driver then drops the payload after the kernel releases it.

The [`SendUsage`](udp.md#request-a-zero-copy-send) of the release is that of a UDP send. On a
stream, `Copied` does not prove a copy. Linux can put the bytes of a send in the packet buffer of
an earlier zero-copy send, and it then sets the copy flag of the later release. Until
the caller takes or drops `release`, the payload keeps its pool slot and its charge. So a pool
whose slots all wait for a release gives no slot, and the next send waits for a release.

- A send reserves two operation slots, until its release. With no free slot, the call refuses with
  `Reason::Operations` and gives the payload back.
- A failed or cancelled send has its release too. A send that a cancel ends before its submission
  gives `SendUsage::NoNotice` and the payload at once.
- A dropped send runs on, and a dropped send that fails or goes in part fails the write direction
  ([A failed write direction](#a-failed-write-direction)). Its release still gives the payload.
- `Driver::release_stream` refuses with `Reason::Busy` while a release is pending.
- Close does not wait for a release. See [Close with a pending release](#close-with-a-pending-release).
- Use ordinary sends for Unix-domain streams. On epoll, also use them for adopted TCP descriptors.
- On `Reason::Unsupported`, take the payload with `into_inner()`. Use `send` or `send_vectored`.

### Close with a pending release

A release of a TCP send waits for the peer, and no cancel ends that wait. So a close does not wait
for it. After each operation of the stream ended, the close ends the write side and returns its
report. The peer reads each byte and then the end of the stream. The driver keeps the descriptor
and each payload until the last release.

The driver gives the stream one drain limit after the close. A stream that got a release since
its last limit gets a new limit, so a peer that still acknowledges bytes gets each byte. After one
full limit with no release, the driver resets the connection. Each release then comes with no
peer, and the peer gets a reset in place of the bytes that it did not read. That is at most two
limits after the last release.

| Setting or result | Use |
| --- | --- |
| `Config::drain_limit(limit, suspend)` | The drain limit, and the suspend rule of the native clock that counts it. The default is 5 s on the clock that pauses with the system. A runtime sets it to its grace period |
| `Turn::deadline()` | The earliest drain limit of a socket that still waits, or `None`. Turn the driver at that instant |
| `Closed::pending_releases()` | On Linux, the number of releases still pending when close returned |
| `Teardown::detached()`, `Teardown::resets()` | The closes that returned with a pending release, and the resets that ended such a wait |

- A reset is not a release. Each payload stays with the driver until the notice of the kernel.
- `Driver::teardown` waits for no peer. It resets each stream that still waits for a release.
- The driver resets only in a turn. With the driver alone, wait at most until `Turn::deadline()`.
- In a runtime, the drain limit is the [grace period](runtime.md#start-a-runtime). A worker wakes
  for it. `WorkerShutdown::detached()` and `WorkerShutdown::resets()` count the closes and the
  resets of each worker.
- [UDP close](udp.md#close) waits up to one drain limit for its releases.

A refused budget also resets. When a budget refuses the memory of a send queue or of a movable
operation with `Reason::Budget`, the driver of that call resets the streams that wait, oldest first.
It stops when the payloads of their pending releases hold the bytes of the refused charge. The
call still refuses. Each release then comes with no peer, and a payload that holds a charge of
the budget gives it back. Call again after those releases.

- Each refused call resets streams for its own charge. Do not call again in a loop with no wait.
- A drain limit after the last instant of the clock never comes. Only a refused budget and the
  teardown reset such a stream.

## Send in order through a queue

Use a queue to admit the next response while the previous send runs.
The driver sends the regions in order. You need no future for each region.
`accepted` counts bytes that the kernel took. The peer can still have unread data.

A local stream has the same calls with no driver argument: `TcpStream::set_send_limits(limits)`
charges the budget of its owner, and `TcpStream::admit(lease)`, `accepted`, `room`, and `settled`
follow the steps below. On io_uring, an empty local queue first tries a nonblocking send.
A full send uses no queue entry. After a short send, only the remaining bytes enter the queue.
The queue sends one waiting region without an operation slot.

Before you close a stream, call `stream.settled(end).await` if the last reply must reach the kernel.
Use the final offset from `admit`. A peer can finish sending requests while it still waits for replies.
A close cancels any send that still runs.

1. Call `Driver::set_send_limits(&mut stream, limits, &budget)` one time. `SendLimits` holds the
   most regions and the most bytes that the queue holds: the regions that did not go in full, and
   the bytes that the kernel did not take. `SendLimits::default()` gives 16 regions and 1 MiB. The
   queue charges its memory to `budget`, also its arrays for the regions, which take 96 bytes for
   each region. Only a gathered zero-copy send needs an extra array.
2. Call `Driver::admit(&mut stream, lease)` for each region. It returns at once with the offset
   after the last byte of the region, counted from the first byte that the queue admitted. An offset confirms admission. A send can still fail, even during admission.
3. Read the progress with `Driver::accepted(&stream)`: `Accepted::bytes` counts the bytes that
   the kernel took, and `Accepted::error` gives the error that failed the write direction. A
   region went in full when `bytes` reaches its offset.
4. To wait, poll `Driver::poll_room(&mut stream, len, cx)` for room for a region of `len` bytes,
   or `Driver::poll_settled(&mut stream, end, cx)` until `bytes` reaches `end`. A wait submits
   nothing, and a drop of it changes nothing: the queue sends on. In your own loop, poll it after
   each turn and before `Driver::wait`, because a turn can end the last send.

On io_uring, set `zero_copy_bytes_min: NonZeroUsize::new(65_536)` in the `SendLimits` of a stream that sends large regions. Its queue then selects [zero-copy sends](#request-a-zero-copy-send).
The setting also applies if the driver falls back to [epoll](epoll.md#zero-copy-sends). Measure your workload before you enable it there.
The queue counts bytes in one kernel send. A single large region goes alone and can use a registered buffer.
Small regions already waiting can reach the threshold together. An idle queue sends immediately without waiting for more regions.

The send result advances `accepted` and permits the next send. The driver keeps each accepted region until its release notice.
After a partial send, the unsent suffix goes first.

Between two hosts on Linux 7.0, an io_uring sender that admitted regions of 65,536 bytes used 1.8 times
less CPU for each byte on ARM64, and 3.5 times less from the registered pool. On x64 the estimate
was 1.5 to 1.6 times, and the measurement proved only that the setting is no loss there.

`Accepted::zero_copy_bytes` counts the bytes that the kernel released with no copy. `Accepted::copied_bytes` counts the bytes
that it released with its copy flag, which [does not prove a copy](#request-a-zero-copy-send) on a stream. So the first count is a lower bound.

The setting is off by default, because it changes what a close gives. The kernel sends the bytes
of a copy send after the close, also after the end of the process. The driver owns the region of a
zero-copy send until the peer acknowledges its bytes. So a teardown of the driver, or a drop of
the runtime, resets a stream with such bytes, and the peer loses them. With this setting, end the
runtime with `shutdown`, which waits one grace period for the releases. To be sure of each byte,
half-close the stream and wait for the end of the stream of the peer before the close.

| Fact | Detail |
| --- | --- |
| Setting | `SendLimits::zero_copy_bytes_min`, for one stream. The default is `None` for copy sends only. |
| Where it applies | The stream belongs to a driver or to a local task. The driver reports `Feature::ZeroCopySend` and the TCP peer has no loopback address. On epoll, the driver must also know the send counter and enable `SO_ZEROCOPY`. |
| Smaller regions | A gather stops before the next large region. Below the threshold, it uses a copy send |
| Operation slots | Each zero-copy send holds two slots until release. The queue uses copy sends when half or more of the slots are in use |
| Memory | A gathered zero-copy send charges one array of leases to the queue budget until release. A budget or allocation refusal selects a copy send |
| Close | A close with a region that waits for its release follows [Close with a pending release](#close-with-a-pending-release) |

The driver keeps one send of the kernel in flight for each stream. It gathers the regions that
wait, with no copy, in one vectored send of at most 1,024 regions. After a short send, the next
send starts at the first byte that the kernel did not take, before each later region. Two sends of
one socket in flight could run out of order on io_uring, so the driver never has two.

| Case | Result |
| --- | --- |
| The queue has no room | `Reason::Full` returns the lease. Wait for room before you try again. |
| The region exceeds the byte limit or its end exceeds `u64::MAX` | Admission returns the lease with `Reason::Full`. The wait returns `InvalidInput`. Split the region or use a new stream when offsets run out. |
| The write direction failed | `Reason::Failed` returns the lease. A wait for room returns the error. A wait for an accepted offset still succeeds. |
| Another send of the direction runs or waits, or the close started | `Refused` with `Reason::Busy`, with the lease |
| The stream has no send queue | `Refused` with `Reason::Unsupported` |
| An empty lease | The driver checks the limits first. On success, it returns the current offset without sending. |

While the queue holds bytes, it owns the write direction: `send`, `send_all`, `send_vectored`, and
`shutdown_write` refuse with `Reason::Busy`, so the bytes of the stream keep the order of the
calls. Wait with `poll_settled` for the last offset, and then half-close or send.

A send error, for example a reset of the peer, fails the write direction. The count stays exact:
the bytes before the error went, and no later byte goes. Each wait that is not ready gives the
error. A close cancels the send in flight, waits for its end, drops each region that did not go in
full, and does not wait for the peer.

### Send a file

Admit a range of a file to send its bytes in order with your regions, for example the body of a
response after its head. The stream needs a send queue. The driver needs a
[blocking service](blocking-service.md), which a runtime has by default. Linux and macOS have this
call. On Windows, read the file and admit the buffers.

<!-- The same text as the doctest of `rsasync::local::TcpStream::admit_file`. Edit both. -->
```rust
use std::error::Error;
use std::path::Path;

use rsasync::buffer::Lease;
use rsasync::driver::OpenOptions;
use rsasync::local::{File, TcpStream};

/// Sends the head of a response, and then the file at `path` as its body.
async fn respond(stream: &mut TcpStream, path: &Path) -> Result<(), Box<dyn Error>> {
    let file = File::open(path, OpenOptions::new().read(true))?.await??;
    let len = file.len()?.await??;

    let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {len}\r\n\r\n");
    stream.admit(Lease::from(head.into_bytes()))?;
    let end = stream.admit_file(file.range(0..len)?)?;
    // The queue sends with no wait too. This wait gives an error of the file or of the peer.
    stream.settled(end).await?;
    Ok(())
}
```

Make the range from the file that you have:

| File | Range |
| --- | --- |
| A file of a task | `local::File::range(0..len)` or `movable::File::range(0..len)` |
| A file of a driver | `Driver::file_range(&file, 0..len)` |
| Each other descriptor of a regular file, for example a `std::fs::File` | `driver::FileRange::new(Arc::new(file), 0..len)` |

To send one file on many streams, clone the range or share the `Arc`.

| Fact | Detail |
| --- | --- |
| Offsets | The range goes after each byte that the queue admitted before it, and before each later one. `accepted` and `settled` count its bytes, as the bytes of a region |
| Copies | On Linux, the kernel sends the bytes from the file (`sendfile`), and your process copies none of them. On macOS, the job reads the bytes and sends them (see [Stream sends](kqueue.md#stream-sends)) |
| Threads | A read of a file can block its thread, so the bytes go in jobs of the blocking service (`Call::SendFile`). A job starts when the socket has room, and sends at most 4 MiB. A slow peer holds no thread and no job slot |
| Jobs | One driver runs at most 4 of these jobs at one time, and its other ranges wait. The drivers of a runtime share one service, by default of 4 threads and 64 jobs. If its other jobs must not wait behind the reads of a slow disk, set `threads` and `jobs` above 4 for each worker that sends files |
| Limits | A range uses one of `SendLimits::regions` and none of `SendLimits::bytes`, because its bytes stay in the file. Wait for its room with a length of 0 |
| Memory | The first range of a stream charges a list of its ranges to the budget, for the life of the stream. No later step needs memory from the budget |
| The descriptor | The range keeps the descriptor open until its last byte went, also after the close of the file. It does not use the position of the file |
| Writes to the file | Do not change the file until the peer has the bytes. The peer can get the bytes of a later write |

A refusal gives the range back. It has the reasons of `admit`, `Reason::Blocking` with no blocking
service, and for the first range of a stream `Reason::Budget` or `Reason::Allocation`. A file with
[direct I/O](files.md#direct-io) gives no range: `file.range(...)` gives an error of the kind
`Unsupported`.

After the admission, an error fails the write direction. `accepted`, `room`, and `settled` give it:

| Error | Cause |
| --- | --- |
| `ENODATA` (61 on Linux, 96 on macOS) | The file ends before the range. The peer waits for the missing bytes, so no later byte can take their place. Close the stream |
| `EPIPE` or `ECONNRESET` | The peer closed the stream. No signal comes to your process |
| `EIO` | The file system gave it, or the blocking service stopped |
| Another error of the system, for example `EINVAL` | The descriptor is not a regular file |

## Kernel TLS

On Linux, the feature `ktls` of `rsasync` lets the kernel seal and open the TLS 1.3 records of a
stream. Your TLS library does the handshake. You then install its traffic keys, and the sends, file
ranges, and receives of the stream carry the content of the records. `rsasync::ktls` has the keys,
the refusals, and the probe: first read [what the kernel needs](kernel-tls.md#before-you-start).

<!-- The same text as the doctest of `rsasync::local::TcpStream::recv_record`. Edit both. -->
```rust
use std::error::Error;

use rsasync::buffer::Lease;
use rsasync::ktls::{ContentType, Keys};
use rsasync::local::TcpStream;

/// Sends back the application data of a session after its handshake, until the alert of the peer.
/// `send` and `receive` hold the traffic keys and the sequence number of the next record. The stream
/// has a send queue.
async fn echo(stream: &mut TcpStream, send: (Keys, u64), receive: (Keys, u64)) -> Result<(), Box<dyn Error>> {
    stream.install_send_keys(&send.0, send.1)?;
    stream.install_receive_keys(&receive.0, receive.1)?;
    loop {
        match stream.recv_record().await?? {
            Some((content, ContentType::APPLICATION_DATA)) => {
                let end = stream.admit(Lease::from(content))?;
                stream.settled(end).await?;
            }
            Some((_, ContentType::ALERT)) => {
                // `close_notify`, the last record of this side.
                let end = stream.admit_record(ContentType::ALERT, Lease::from(vec![1, 0]))?;
                return Ok(stream.settled(end).await?);
            }
            Some(_) => return Err("this example takes no KeyUpdate".into()),
            None => return Err("the stream ended with no alert, so it can be cut".into()),
        }
    }
}
```

| Call | What it does |
| --- | --- |
| `stream.install_send_keys(&keys, sequence)` | The kernel seals each later record, from the number `sequence`. While an earlier byte did not go, it gives `ResourceBusy`: wait with `settled` |
| `stream.install_receive_keys(&keys, sequence)` | The kernel opens each later record, from the number `sequence`. While the driver holds a byte of the stream, it gives `ResourceBusy`: see the first rule |
| `stream.admit_record(content_type, lease)` | Sends an alert or a handshake message in the order of the [send queue](#send-in-order-through-a-queue). Each other send carries application data |
| `stream.recv_record()`, `stream.poll_recv_record(cx)` | Gives the content of one record, or of several records of one type, with its `ContentType`. Gives `None` at the end of the stream |

A local and a movable stream and their halves have these calls. On a driver, give the output of
`Driver::recv_selected` to `Driver::received_record`.

- **Before the receive keys**, receive each record in its exact size with `recv` or `poll_recv`, the
  header of 5 bytes and then the body, and open it yourself. The kernel cannot open a record whose
  bytes the driver holds. After a `recv_selected`, the install can give `ResourceBusy`: receive and
  open the next record in its exact size, and then install.
- **For a key update**, send the KeyUpdate with `admit_record`, wait with `settled`, and install the
  next send keys with the sequence number 0. After a KeyUpdate of the peer, install the next receive
  keys. Until then, each receive gives `ktls::Error::KeyExpired`. Before Linux 6.14, the kernel
  takes no next keys, and a KeyUpdate ends the connection. `ktls::probe()` tells.
- **`recv` and `recv_selected`** take application data only, and so do the [adapters](io-traits.md).
  At another record they give `EIO`, and the record waits for `recv_record`.
- **An end of the stream with no `close_notify` alert** can be the work of an attacker who cut it.
- **The kernel has no zero-copy send** for such a stream. The send queue copies, and
  `send_zero_copy` gives `EOPNOTSUPP`.
- **On Linux 6.1 with io_uring**, a receive can hold a worker thread of the kernel until the last byte
  of a record comes.

## Half-close

`Driver::shutdown_write` ends the write side of the stream (`SHUT_WR`) after the sends before it.
The peer reads the bytes of those sends, and then the end of the stream. Receives on this side go
on, so you can read the reply of the peer. A dropped half-close still runs, as a send does.

On a failed write direction (see [A failed write direction](#a-failed-write-direction)), the
half-close gives `WriteFailed` and does nothing. So the peer never reads a clean end of the stream
after a message that was cut.

## One operation for each direction

An operation borrows its direction exclusively. A stream can send and receive at the same time.
If you drop or forget the future, the next operation in that direction waits for the previous one to end.

- A waiting receive or accept that loses its future ends without starting.
- A dropped send keeps its place, even when the task moves to another worker.
- Each waiting operation uses a slot. A full table returns `Reason::Operations`. Set the limit with `Config::operations`.

Local stream sockets can share a pool slot across several receives with
[incremental stream buffers](driver-only.md#use-incremental-stream-buffers).
Each receive gives an exclusive region. A view of that region keeps the whole slot alive.

The poll forms `poll_recv_selected` and `poll_recv` of a local or a movable stream have no future. The
stream holds that receive, and each other receive of the stream ends it first. See
[Share one stream among tasks](#share-one-stream-among-tasks).

## Dropped, forgotten, and cancelled operations

No byte and no connection is lost. These rules apply:

| Operation | Its future drops or is forgotten | `Operation::cancel` |
| --- | --- | --- |
| Receive | The driver asks the kernel to cancel. The bytes that the receive got before the cancel took effect stay with the stream, in the receive's own buffer. The next receive gives them before it submits: `recv` copies as many as fit its buffer, and the stream keeps the rest; `recv_selected` gives that buffer. An error of the receive also stays, and the next receive gives it. Close releases the bytes that no receive took. A dropped `recv_selected` asks for no cancel when the stream has a [multishot receive](driver-only.md#one-multishot-receive-for-each-stream) (`Shot::Multi`, the default on io_uring) or is a [movable stream](#use-tcp-from-a-movable-task): the next `recv_selected` takes its bytes with no submission. So a protocol can drop a selected receive at the end of each call and lose nothing. With `Shot::Single`, the drop asks for a cancel, and the next receive submits again | The future gives the original buffer with the bytes that came before the cancel took effect, with no copy, or `ECANCELED` |
| Send, send of each byte, vectored send, and half-close | The operation is not cancelled, and a send of each byte sends each byte. If a send sends all its bytes, it reports nothing. If it fails, sends only part of its bytes, or was cancelled, the write direction fails: see below | The future gives the lease or the regions with the exact count, or `ECANCELED`. The direction stays usable. On Windows, the kernel ends a send that runs: the cancel waits for that end, also while the peer does not read. To stop such a send at once, close the stream: see [IOCP backend](iocp.md#differences-from-linux) |
| Accept | The listener keeps each [accepted connection](#accept-a-burst-of-connections) in order, with its peer address. The next accept takes the first one. Listener close releases the rest. | The future gives the connection if delivery won the race, or `ECANCELED`. The listener keeps any remaining connections. |
| Connect | The driver asks the kernel to cancel. A connection that completes after the drop is closed at its end, so no descriptor stays open, and the peer reads the end of the stream | The future gives the stream that the connect made before the cancel took effect, or `ECANCELED` |
| Bind | The driver asks the kernel to cancel, and it closes the listener that the bind made | The future gives the listener that the bind made before the cancel took effect, or `ECANCELED` |

`Driver::copied()` gives the total of the bytes that receives copied from bytes that a dropped or
forgotten receive left. Each other byte of a receive goes from the kernel into its buffer with no
copy.

### A failed write direction

After a dropped send fails or sends only part of its bytes, you no longer know the framing of your
stream. The next send does not submit. It gives an `io::Error` whose payload is `WriteFailed`, with
`WriteFailed::sent()`: a `SendCount`, the count of the bytes that the dropped sends sent, from the
first byte of the first send whose result no future took. Each later send gives `WriteFailed` with
`SendCount::Settled`. Close the stream.

| `SendCount` | Meaning for you |
| --- | --- |
| `Settled` | No count is owed: each dropped send sent all its bytes, or an earlier result gave the count |
| `Sent(n)` | The dropped sends sent `n` bytes, and the peer can have read them |
| `Unknown` | The kernel gave no count, so you cannot know which bytes reached the peer. Only on [IOCP](iocp.md), when the connection aborted while a send ran, for example at a close |

A next send that succeeds shows that each earlier dropped send sent all its bytes.

<!-- The same text as the doctest of `rsasync::driver::Regions`. Edit both. -->
```rust
use rsasync::buffer::Lease;
use rsasync::driver::WriteFailed;

let next = driver.send(&mut stream, Lease::from(b"next".to_vec()))?;
let (result, _lease) = run(&mut driver, next)??;
match result {
    Ok(_) => {} // Each earlier dropped send sent all its bytes.
    Err(error) => match WriteFailed::of(&error) {
        // `failed.sent()` gives the count of the bytes of the dropped sends. Close the stream.
        Some(failed) => eprintln!("{failed}"),
        None => return Err(error.into()),
    },
}
```

`run` is the helper of [Accept, receive, and send on TCP](driver-only.md#accept-receive-and-send-on-tcp).

## Close

`Driver::close` takes the stream. It ends waiting operations immediately and requests cancellation of each running operation, including dropped sends.
It waits for their terminal events, releases unread data and closes the socket.
[Zero-copy releases](#close-with-a-pending-release) can still be pending.

Dropping a send future does not cancel its send. Moving the task to another worker does not stop the first driver.
If the first completion still waits when close cancels a second send, only the first send can contribute bytes.
If the first driver published the result earlier, the second send can also transfer bytes before cancellation.

Check `Closed::sent()` for progress. This count cannot confirm that the peer processed a message.

| Result | Meaning |
| --- | --- |
| `SendCount::Sent(n)` | A failed or cancelled send left a count. Dropped sends transferred `n` bytes in total since the last report. |
| `SendCount::Settled` | No count remains due. A previous `WriteFailed` can already have reported the bytes. |
| `SendCount::Unknown` | [IOCP](iocp.md#differences-from-linux) aborted a running send without an exact count. |

`Driver::close_listener` cancels the accept that runs, waits until it ends, closes each connection
that no accept took, and closes the socket.

### A close that resets

A peer reads the end of the stream after an orderly close. When the connection has no clean end,
for example when a response did not go out in full, the peer must not read that end as the end of
a message. Set `TcpOptions { close: Some(Close::Reset), .. }` with `set_options` before the close,
here on a `driver` and its `stream`:

```rust
use rsasync::driver::{Close, TcpOptions};

let reset = TcpOptions { close: Some(Close::Reset), ..TcpOptions::default() };
driver.set_options(&stream, reset)?;
let close = driver.close(stream)?;
```

The call sets `SO_LINGER` with a time of 0 at once, and a failed call returns its error and keeps
the orderly close. The kernel keeps the mode, so each later close of the descriptor resets: the
close of the driver, and the drop of a `rsasync::local::TcpStream` or a
`rsasync::movable::TcpStream`. The close cancels the
operations of the stream as an orderly close does, and the reset goes out when the descriptor
closes. The peer reads the bytes that went before it, and then the error `ConnectionReset`. The
bytes that did not go are lost. Set `Close::Orderly` to undo the mode.

## Use TCP from a task

A task of a [runtime](runtime.md) owner uses `rsasync::local::TcpListener` and
`rsasync::local::TcpStream` (Linux, macOS, and Windows). Each call takes no driver argument: it submits its operation
to the driver of the owner of its thread, and that driver is the home of the resource that it
makes. The operations, their outputs, the `Operation` future, and the rules of this page are the
same as on the driver.

| Local call | Driver call |
| --- | --- |
| `TcpListener::bind(address, options)` | `Driver::bind` |
| `listener.accept()` | `Driver::accept` |
| `TcpStream::connect(address, options)` | `Driver::connect` |
| `stream.recv(backing)`, `stream.send_vectored(regions)` | `Driver::recv`, `Driver::send_vectored` |
| `stream.send(lease)`, `stream.send_all(lease)` | `Driver::send`, `Driver::send_all`. The future is a `rsasync::local::Transmit` |
| `stream.recv_selected()` | `Driver::recv_selected`, into the provided buffers of the owner. The future is a `rsasync::local::Receive` |
| `stream.poll_recv_selected(cx)` | The same receive with no future: see [Share one stream among tasks](#share-one-stream-among-tasks) |
| `stream.send_zero_copy(lease)`, `stream.send_vectored_zero_copy(regions)` | `Driver::send_zero_copy`, `Driver::send_vectored_zero_copy`, on Linux. See [Request a zero-copy send](#request-a-zero-copy-send) |
| `stream.shutdown_write()` | `Driver::shutdown_write` |
| `options()`, `set_options(options)` | `Driver::options`, `Driver::set_options` |
| `stream.peer_addr()`, `stream.local_addr()` | `Driver::peer_addr`, `Driver::local_addr` |
| `stream.set_send_limits(limits)`, `stream.admit(lease)`, `stream.accepted()` | `Driver::set_send_limits`, charged to the budget of the runtime, `Driver::admit`, `Driver::accepted` |
| `stream.admit_file(range)` | `Driver::admit_file`, on Linux and macOS. See [Send a file](#send-a-file) |
| `stream.install_send_keys`, `stream.install_receive_keys`, `stream.admit_record`, `stream.recv_record` | See [Kernel TLS](#kernel-tls) |
| `stream.room(len)`, `stream.settled(end)` | `Driver::poll_room`, `Driver::poll_settled`. The future is a `rsasync::local::SendWait` |
| `stream.close()`, `listener.close()` | `Driver::close`, `Driver::close_listener` |
| `stream.into_fd()`, `TcpStream::adopt(fd)` | `Driver::release_stream`, `Driver::adopt_stream` |

`stream.split()` gives a `rsasync::local::ReadHalf` and a `WriteHalf`, so a receive and a
send run at one time. `recv_selected()` waits with no buffer and gives a buffer from the provided
buffers of the driver of the owner when the bytes come. Each worker and each `block_on` has these
buffers by [`receive_buffers`](runtime.md#start-a-runtime). On io_uring, the receives of a stream
take the buffers of one multishot receive by default: see
[Driver-only use](driver-only.md#one-multishot-receive-for-each-stream).

The future of `recv_selected()` is a `rsasync::local::Receive`, with `cancel()` and the output
`io::Result<Backing>`. With the multishot receive, a `Receive` is no operation of the driver, so it
holds no operation slot. Its poll takes the next buffer that the multishot receive of the stream
filled. When no buffer waits, the driver keeps the waker of the poll with the stream:

- A drop of the future loses no byte. The next `recv_selected()` takes each buffer that no receive
  took: also the buffer that woke the future before the drop, for example when a timer wins a race
  with the receive.
- `cancel()` ends the wait. The future then gives a buffer or the end of the stream that came
  before the cancel, or the error `ECANCELED` (`io::Error::raw_os_error`).
- With `Shot::Single`, or after an earlier receive of the stream that still runs or left a
  result, the `Receive` is an operation of `Driver::recv_selected`, with the rules of
  [Dropped, forgotten, and cancelled operations](#dropped-forgotten-and-cancelled-operations).

The future of `send(lease)` and of `send_all(lease)` is a `rsasync::local::Transmit`, with `cancel()` and the output
`(io::Result<usize>, Lease)`. On io_uring, a `Transmit` is no operation of the driver, so it holds
no operation slot: the driver keeps the lease with the stream until the kernel ends the send, and
that completion wakes the future. The rules of a send stay the same:

- A drop of the future does not cancel the send, which runs on. The next send of the stream
  starts after it ends. If the dropped send sent only part of its bytes, the write direction fails,
  as [A failed write direction](#a-failed-write-direction) tells.
- `cancel()` asks the kernel to cancel the send. The future then gives the exact count of the
  bytes that went, or the error `ECANCELED`, and the stream can send again. On IOCP the kernel
  ends a send that runs, and the future gives its count then
  ([IOCP backend](iocp.md#differences-from-linux)).
- On epoll, after a failed write direction, or while a dropped send still runs, the `Transmit` is
  an operation of `Driver::send`.

```rust
use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::driver::TcpOptions;
use rsasync::local::{TcpListener, TcpStream};
use rsasync::runtime::Runtime;

let runtime = Runtime::builder().build()?;
runtime.block_on(async {
    let mut listener = TcpListener::bind("127.0.0.1:0".parse()?, TcpOptions::default())?.await??;
    let connect = TcpStream::connect(listener.local_addr(), TcpOptions::default())?;
    let (mut server, _peer) = listener.accept()?.await??;
    let mut client = connect.await??;

    let (sent, _lease) = client.send(Lease::from(b"ping".to_vec()))?.await?;
    assert_eq!(sent?, 4);
    let (received, buffer) = server.recv(Backing::from(Vec::with_capacity(64)))?.await?;
    assert_eq!(&buffer.bytes()[..received?], b"ping");

    server.close()?.await?;
    client.close()?.await?;
    Ok::<(), Box<dyn std::error::Error>>(())
})??;
# Ok::<(), Box<dyn std::error::Error>>(())
```

The local types differ from the driver types in two points:

- They are not `Send`, so a resource stays on the thread of its home. The future of each call,
  `rsasync::local::Operation`, `rsasync::local::Receive`, or `rsasync::local::Transmit`, is not `Send` either, so the resource starts on that thread and each
  operation ends there. The driver takes the result in place and wakes the task that polls the
  future. A poll outside the owner of the home gives `Ended`, and the drop of the future then ends
  the operation as a drop does. A local call
  on another owner refuses with `Reason::Resource`, also after the `block_on` that made the
  resource ended. A local call on a thread with no driver, or in a destructor that a turn of the
  driver runs, refuses with `Reason::NoDriver`. Each refusal gives back what you gave, such as the
  buffer. An option call gives an `io::Result` instead: with no driver, or on another owner, it
  gives an error of the kind `NotFound`.
- A drop of a listener or a stream closes it, as `close` does, but with no future. The drop needs
  no free operation slot. The driver ends each operation of the resource and closes its socket.
  When the drop cannot use the driver at once, the next turn of the driver starts the close. For
  example, the drop runs in a destructor that a turn of the driver runs. A drop after the end of
  the `block_on` of the resource does nothing, because that `block_on` closed the socket.

For one listener on each worker, see [Bind one socket on each worker](runtime.md#bind-one-socket-on-each-worker).

## Share one stream among tasks

Several tasks can use one stream, for example the streams of an HTTP/2 connection, each in a task
of its own. The future of `recv_selected()` borrows the stream while it waits, so no other task
can send then. `stream.poll_recv_selected(cx)` receives into a selected buffer with no future. The
stream keeps the receive and its waiter between two polls, so each task borrows the stream only
for one call. It adds no allocation.

1. Give the stream a [send queue](#send-in-order-through-a-queue) with `set_send_limits`.
2. Put the stream in a cell that the tasks share: an `Rc<RefCell<TcpStream>>` on a local worker,
   or an `Arc<Mutex<TcpStream>>` for [movable tasks](#use-tcp-from-a-movable-task).
3. In the task that waits for bytes, call `poll_recv_selected(cx)` in each poll, for example in
   `std::future::poll_fn`. Release the cell before the poll returns.
4. In each other task, call `admit(lease)` at any time. It returns at once.
5. To wait for the queue, make `room(len)` or `settled(end)`, poll it one time, and drop it in the
   same poll. The queue keeps the waker of the latest poll of a wait, so let one task wait for the
   queue.

<!-- The same text as the doctest of `rsasync::local::TcpStream::poll_recv_selected`. Edit both. -->
```rust
use std::cell::RefCell;
use std::future::poll_fn;
use std::rc::Rc;

use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::driver::{SendLimits, TcpOptions};
use rsasync::local::{TcpListener, TcpStream};
use rsasync::runtime::Runtime;
use rsasync::task;

let runtime = Runtime::builder().build()?;
runtime.block_on(async {
    let mut listener = TcpListener::bind("127.0.0.1:0".parse()?, TcpOptions::default())?.await??;
    let connect = TcpStream::connect(listener.local_addr(), TcpOptions::default())?;
    let (mut server, _peer) = listener.accept()?.await??;
    let mut client = connect.await??;
    server.set_send_limits(SendLimits::default())?;
    let server = Rc::new(RefCell::new(server));

    // This task waits for the request. It borrows the stream only in each poll.
    let reader = Rc::clone(&server);
    let request = task::spawn_local(async move {
        poll_fn(|cx| reader.borrow_mut().poll_recv_selected(cx)).await
    })?;

    // While it waits, the root sends on the same stream.
    server.borrow_mut().admit(Lease::from(b"hello".to_vec()))?;
    let (received, buffer) = client.recv(Backing::from(Vec::with_capacity(64)))?.await?;
    assert_eq!(&buffer.bytes()[..received?], b"hello");

    client.send_all(Lease::from(b"ping".to_vec()))?.await?.0?;
    assert_eq!(request.await???.bytes(), b"ping");
    Ok::<(), Box<dyn std::error::Error>>(())
})??;
# Ok::<(), Box<dyn std::error::Error>>(())
```

`poll_recv_selected(cx)` gives `Poll<Result<io::Result<Backing>, Refused<()>>>`:

| Result | Meaning | What you do |
| --- | --- | --- |
| `Pending` | The receive waits. The waker of the latest poll wakes when the receive has a buffer, the end of the stream, or an error. No other event of the stream wakes it, so an admission of another task costs the task that waits no poll | Poll again after the wake |
| `Ready(Ok(Ok(buffer)))` | The buffer with the bytes, or an empty buffer at the end of the stream. The receive ended | The next poll starts a new receive |
| `Ready(Ok(Err(error)))` | An error of the system. The receive ended | Close the stream |
| `Ready(Err(refused))` | The driver refused the poll, with the reasons of `recv_selected()`: for example `Reason::Operations` when each operation slot is in use, or `Reason::Buffers` when the worker has no provided buffers. `Reason::Resource` also says that the driver of the receive ended before the receive gave its result | For `Reason::Operations` and `Reason::Queue`, poll again later. Else correct the cause, or close the stream |

These rules apply:

- The stream has one receive at a time. `stream.recv(backing)`, `stream.recv_selected()`, and
  `stream.split()` first end a polled receive that waits, as the drop of the future of
  `recv_selected()` does. No byte is lost: the next receive gives the bytes.
- A close or a drop of the stream ends a polled receive that waits.
- On a local stream, poll in a task of the owner of the stream. A poll with no driver on its
  thread, or in a turn of the driver, refuses with `Reason::NoDriver` or `Reason::Resource`, and
  it ends a receive that waits.
- On a movable stream, the home of the receive is the driver of the worker whose poll started it.
  A poll on any worker takes its result.
- A receive that waits holds no buffer, as each `recv_selected()` does.

`stream.poll_recv(cx, &mut buffer)` is the same form of `recv(backing)`, for a protocol that needs an
exact count of bytes, such as the rest of a record. The poll that starts the receive takes the
buffer out of `buffer`. `Ready` gives the count and the buffer.

## Give a connection to another worker

One acceptor can give each connection to another worker. On Windows, which has no reuse-port
group, this is how the connections of one listener reach each worker. The acceptor accepts, calls
`stream.into_fd()`, and sends the descriptor (`OwnedFd`, or `OwnedSocket` on Windows) to the
worker, for example in the factory of [`handle.spawn_on`](runtime.md#spawn-on-a-worker). There,
`TcpStream::adopt(fd)` makes a stream whose home is that worker.

- `into_fd` gives the descriptor with no close only when the stream has no state: no operation
  runs or waits, and no bytes, error, report, or multishot receive stays from an earlier
  operation. An accepted stream that ran no operation has no state. Else the call refuses with
  `Reason::Busy` and gives the stream back. So bytes that a dropped receive took stay with the
  stream.
- `adopt` takes only a connected TCP socket. It refuses a UDP socket, a listener, a Unix-domain
  socket, or a socket with no peer, with `Reason::NotTcp`, and gives the descriptor back. On Linux
  and macOS, it sets `O_NONBLOCK` of the open file description.
- On epoll and kqueue, the release removes the registration of the descriptor, and the adopt
  registers it with the poller of the new home.
- On epoll, an adopted descriptor has no known zero-copy send counter. The queue uses copy sends.
  An explicit zero-copy request returns `Reason::Unsupported` with its payload.
- On IOCP, the release ends the association of the socket with the port of its home
  (`FileReplaceCompletionInformation`, Windows 8.1 and later), and the adopt associates it with the
  port of the new home. A release that the system refuses gives `Reason::Register` and the stream.
  An adopt refuses with `Reason::Register` a socket that another port holds, for example a socket
  of another runtime. A socket keeps its skip-on-success mode from its first port, because no call
  turns the mode off: the new home then skips the packets of that socket too, and a driver with
  controlled delivery refuses the socket with `Reason::Register`.

The example of `rsasync::local::TcpStream::into_fd` accepts on the `block_on` owner, and worker 0
echoes one message on the connection.

## Use TCP from a movable task

A [movable task](runtime.md#spawn-movable-work) uses `rsasync::movable::TcpListener` and
`rsasync::movable::TcpStream` (io_uring and epoll on Linux, kqueue on macOS, IOCP and IoRing on
Windows). They are `Send`, so the task
keeps them on each worker that polls it. A movable resource has no home. It owns its socket, and
only its operations have a home:

- A call submits its operation to the driver of the worker that polls the task at that time. That
  driver is the home of the operation until its terminal event.
- When an idle worker steals the task, an operation that runs stays at its home, which stays
  driven. Its future gives the result on the worker that polls the task then.
- The next operation goes to the driver of that worker, with no message to another thread.
- A cancel, a drop, or a close sends a request to the home of each operation that runs. Only that
  home cancels the operation in its ring.
- On Linux, `recv(backing)` and the `recv(backing)` of a `ReadHalf` on a movable worker start no
  operation when no earlier operation of the read direction runs or left a result. The first such
  receive adds the stream to the [readiness queue](scheduling.md#the-turn-of-a-movable-worker) that
  the movable workers share. The queue has room for `Config::resources` sockets for each movable
  worker, and each receive of a stream with no place there is an operation. The receive calls the
  socket on the worker that polls the task, with no wait, and it waits in the queue when no data
  waits. The kernel never holds its buffer, a drop of its future loses no byte, `cancel()` ends it
  with `ECANCELED`, and `id()` gives `None`. A close with no other operation of the stream needs no
  memory, so the budget never refuses it. When the runtime of the queue ends, a receive that waits
  there gives `Err(Ended)`. Under `Delivery::Controlled`, each receive is an operation.
- On Linux and macOS, `send(lease)` and `send_all(lease)`, also of a `WriteHalf`, first try the send
  on the worker that polls the task, with no wait, when no earlier operation of the write direction
  runs or left a result. When the stream takes each byte, the send ends in the call: its future is
  ready at its first poll, it holds no operation slot, and `id()` gives `None`. When the stream
  takes a part of the bytes, `send_all` sends the rest at its home. A `send` ends at once with that
  count, as an operation, so a drop of its future fails the write direction as for each short send.
  An error of the stream, for example after a reset of the peer, ends each of the two in the same
  way. Under `Delivery::Controlled`, each send is an operation. On c7i.metal-48xl, with a movable echo
  server at 100,000 requests each second on 4 workers, this used 41% fewer user instructions and 6%
  less CPU for each request.

| Movable call | Same meaning as |
| --- | --- |
| `TcpListener::bind(address, options)`, `listener.local_addr()` | `Driver::bind`, `TcpListener::local_addr` |
| `listener.accept()` | `Driver::accept` |
| `TcpStream::connect(address, options)` | `Driver::connect` |
| `TcpStream::adopt(fd)`: a connected TCP socket (`OwnedFd`, or `OwnedSocket` on Windows), for example of a `std::net::TcpStream` whose clone you keep | `Driver::adopt_stream`, with its refusal `Reason::NotTcp`, and `Reason::Budget` or `Reason::Allocation` for the memory of the stream. On Linux and macOS, it sets `O_NONBLOCK` of the open file description, which each handle of the socket shares. The stream has no home, so the adoption registers nothing: on Windows, the socket can stay on the port of another runtime, and no call of the stream completes there. A movable stream has no `into_fd` |
| `stream.recv(backing)`, `stream.send(lease)`, `stream.send_all(lease)`, `stream.send_vectored(regions)` | `Driver::recv`, `Driver::send`, `Driver::send_all`, `Driver::send_vectored` |
| `stream.recv_selected()` | `Driver::recv_selected`, into the provided buffers of the driver of the worker |
| `stream.poll_recv_selected(cx)` | The same receive with no future: see [Share one stream among tasks](#share-one-stream-among-tasks) |
| `stream.shutdown_write()` | `Driver::shutdown_write` |
| `stream.split()` | `TcpStream::split`: a `movable::ReadHalf` (`recv`, `recv_selected`) and a `movable::WriteHalf` (`send`, `send_all`, `send_vectored`, `shutdown_write`) |
| `stream.options()`, `stream.set_options(options)` | `Driver::options`, `Driver::set_options`, with no driver |
| `stream.peer_addr()`, `stream.local_addr()` | `Driver::peer_addr`, `Driver::local_addr`, with no driver |
| `stream.set_send_limits(limits)`, `stream.admit(lease)`, `stream.accepted()`, `stream.room(len)`, `stream.settled(end)`, and the same on `movable::WriteHalf` | The [send queue](#send-in-order-through-a-queue) of `Driver::set_send_limits`, charged to the budget of the runtime. One drain at a time sends the regions, at the worker where an admission started it, so the regions go in order while the task moves. `accepted`, `room`, and `settled` need no driver. A close and a drop of the stream cancel the drain at its home, and the close ends after its end |
| `stream.admit_file(range)`, and the same on `movable::WriteHalf` | `Driver::admit_file`, on Linux and macOS. See [Send a file](#send-a-file) |
| `stream.install_send_keys`, `stream.install_receive_keys`, `stream.admit_record`, `stream.recv_record` | See [Kernel TLS](#kernel-tls) |
| `stream.close()`, `listener.close()` | `Driver::close`, `Driver::close_listener` |

Each call gives a `rsasync::movable::Operation` future, with `cancel()` and the same outputs as
on the driver. [UDP sockets](udp.md#use-udp-from-a-movable-task) are movable too. On Linux and
macOS, so are [IPC streams](ipc-streams.md#use-ipc-streams-from-a-movable-task),
[pipe ends](pipes.md#use-pipes-from-a-movable-task), and
[files](files.md#use-files-from-a-movable-task). There, a movable task registers a
[signal stream](signals.md#use-signals-from-a-task) with `rsasync::movable::signal`, and it owns
[child processes](processes.md#use-child-processes-from-a-movable-task) with
`rsasync::movable::Child`.

A movable resource charges its memory to the one budget of the runtime, as each worker charges
its tables there: the socket of each stream and listener, and the state that a direction keeps
after an operation whose future dropped. So the budget bounds the movable resources of all of the
workers together. With no room in the budget, a connect, a bind, or an accept gives `OutOfMemory`
and closes its socket, and an operation that needs that state refuses with `Reason::Budget` and
gives back what you gave. A drop of a stream needs no memory.

```rust
use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::driver::TcpOptions;
use rsasync::movable::{TcpListener, TcpStream};
use rsasync::runtime::Runtime;
use rsasync::task;

type Error = Box<dyn std::error::Error + Send + Sync>;

let runtime = Runtime::builder().movable_workers(2).build()?;
runtime.block_on(async {
    let mut listener = TcpListener::bind("127.0.0.1:0".parse()?, TcpOptions::default())?.await??;
    let address = listener.local_addr();
    // The listener and its stream go with the task to each worker that polls it.
    let server = task::spawn_movable(async move {
        let (mut stream, _peer) = listener.accept()?.await??;
        let (received, buffer) = stream.recv(Backing::from(Vec::with_capacity(64)))?.await?;
        received?;
        let (sent, _lease) = stream.send_all(Lease::from(buffer))?.await?;
        stream.close()?.await?;
        Ok::<_, Error>(sent?)
    })?;

    let mut client = TcpStream::connect(address, TcpOptions::default())?.await??;
    let (sent, _lease) = client.send(Lease::from(b"ping".to_vec()))?.await?;
    assert_eq!(sent?, 4);
    let (received, buffer) = client.recv(Backing::from(Vec::with_capacity(64)))?.await?;
    assert_eq!(&buffer.bytes()[..received?], b"ping");
    client.close()?.await?;
    assert_eq!(server.await??, 4);
    Ok::<(), Error>(())
})??;
# Ok::<(), Box<dyn std::error::Error>>(())
```

The rules of this page apply, with these differences from the local types:

- If you drop a `recv_selected` future without calling `cancel()`, the receive continues at its home.
  The next `recv_selected` on any worker takes it over without a new submission.
  `Operation::id` gives the same identity. The stream also keeps the receive between calls to
  `poll_recv_selected(cx)`. A plain `recv` or a close cancels it.
- Dropping the stream on another thread wakes the home to cancel a pending receive.
  With [`Close::Reset`](#a-close-that-resets), the peer gets the reset when the last descriptor closes.
  You need no further poll or runtime shutdown.
- Each direction still runs one operation at a time, and a dropped receive leaves its bytes to
  the next receive. The stream keeps a dropped operation, not a driver. An operation that starts
  while a dropped one of its direction still runs gets its slot at once, at the driver of its own
  worker. That driver waits for the end of the dropped operation, takes what it left, and then
  starts the new one. So an accepted operation never refuses later, a dropped send that waits
  still runs, and the bytes of the stream keep their order when the two operations have different
  homes.
- A cancel of an operation that still waits for a dropped one ends it at once, as on the driver.
- A call never refuses with `Reason::Resource`, because no driver owns the resource. A call on a
  thread with no driver refuses with `Reason::NoDriver`. A call when the allocator gives no
  memory for the wait refuses with `Reason::Allocation`.
- On [epoll](epoll.md), the home driver uses a one-shot registration for a socket wait.
  It can enable an existing registration with one `epoll_ctl` call. The rules above apply to io_uring and epoll.
- A drop of a listener or a stream cancels each of its operations, a dropped send too. It needs
  no driver, so it also works after the task moved or on a thread with no driver. The socket
  closes when each operation ended.

When the worker of its home holds its thread in a long poll, another worker takes a completion of
a movable stream after about 1 ms, and a ready task after about 2 ms
([a task that waits for a busy worker](scheduling.md#a-task-that-waits-for-a-busy-worker)). Keep each
poll short: give CPU work that cannot yield to the
[compute service](blocking-service.md#the-compute-service), and a blocking call to the blocking
service.

In an accept loop, spawn the task of each connection with `task::spawn_movable_spread`. A parked
worker then polls the task first, so the operations of the connection start at its driver. With
`task::spawn_movable`, each connection starts at the driver of the loop while the other workers are
parked ([where a spawned task starts](scheduling.md#where-a-spawned-task-starts)).
