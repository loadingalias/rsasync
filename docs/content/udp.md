# UDP on the driver

Use the [driver](driver-only.md), a [local task](#use-udp-from-a-task) or a [movable task](#use-udp-from-a-movable-task).
For sockets you own, use [datagram I/O](datagram-io.md). Both interfaces share metadata and control messages.

Linux supports [zero-copy sends](#request-a-zero-copy-send) on io_uring and experimentally on [epoll](epoll.md#zero-copy-sends).
See [kqueue](kqueue.md) for macOS and [IOCP](iocp.md#udp) for Windows.
Windows [Registered I/O](iocp.md#registered-io) supports one peer address per datagram.

## Operations

Each operation gives an `Operation` future. Turn the driver until the future is ready.

| Call | Borrows | Output | Refusal |
| --- | --- | --- | --- |
| `Driver::bind_udp(address, options)` | Nothing | `io::Result<UdpSocket>`. See [Bind and options](#bind-and-options) | `Refused<()>` |
| `Driver::send_to(&mut socket, datagram)` | The write half | `(io::Result<usize>, Datagram)`: the datagrams that went, all or none | `Refused<Datagram>` |
| `Driver::send_to_zero_copy(&mut socket, datagram)` | The write half until the send result | Two futures for the [datagram count and buffer release](#request-a-zero-copy-send) | `Refused<Datagram>` |
| `Driver::send_batch(&mut socket, datagrams)` | The write half | `(io::Result<usize>, Datagrams)`: the datagrams that went, from the first | `Refused<Datagrams>` |
| `Driver::recv_from(&mut socket, backing)` | The read half | `(io::Result<Received>, Backing)`: the facts of the datagram, and the buffer with its bytes | `Refused<Backing>` |
| `Driver::recv_selected_from(&mut socket)` | The read half | `io::Result<(Received, Backing)>`: the facts, and the buffer that the kernel selected from the pool of `Driver::provide` | `Refused<()>`, also with `Reason::Buffers` when the driver has no pool |
| `Driver::recv_batch(&mut socket, arrivals)` | The read half | `(io::Result<usize>, Arrivals)`: the datagrams that came, each in a selected buffer with its facts | `Refused<Arrivals>`, also with `Reason::Buffers` when the driver has no pool |
| `Driver::close_udp(socket)` | Takes the socket | `Closed` | `Refused<UdpSocket>` |

`UdpSocket::split` gives the read half and the write half, so that a receive and a send can run at
one time. Each direction runs one operation at a time, as on a TCP stream.
Use a UDP receive for a UDP read half. A stream receive on a UDP socket or a UDP receive on a stream returns `Reason::Unsupported`.

`rsasync::udp` is the `udp` module of `rssocket`, whose types the UDP operations use: `Ecn`,
`Received`, `Metadata`, `ScopedIp`, and `Refused`. `Received` gives `len`, the peer address
`source`, `truncated`, and `metadata` with the ECN codepoint, the local destination address, and
the segment size of a coalesced receive. The local destination address of a link-local datagram
keeps the index of its interface ([local addresses and their zones](datagram-io.md#local-addresses-and-their-zones)).

A datagram with its ECN codepoint, from one socket to another, with the `run` helper of
[Accept, receive, and send on TCP](driver-only.md#accept-receive-and-send-on-tcp):

<!-- The same text as the doctest of `rsasync::driver::UdpSocket`. Edit both. -->
```rust
use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::udp::Ecn;
use rsasync::driver::{Config, Datagram, Driver, UdpOptions};

let mut driver = Driver::new(Config::new())?;
// The receiver reports the ECN codepoint and the local address of each datagram.
let options = UdpOptions { metadata: true, ..UdpOptions::default() };
let bind = driver.bind_udp("127.0.0.1:0".parse()?, options)?;
let mut receiver = run(&mut driver, bind)???;
let bind = driver.bind_udp("127.0.0.1:0".parse()?, UdpOptions::default())?;
let mut sender = run(&mut driver, bind)???;

let datagram = Datagram {
    ecn: Some(Ecn::Ect0),
    ..Datagram::new(Lease::from(b"hello".to_vec()), receiver.local_addr())
};
let send = driver.send_to(&mut sender, datagram)?;
let (sent, _datagram) = run(&mut driver, send)??;
assert_eq!(sent?, 1);

let receive = driver.recv_from(&mut receiver, Backing::from(Vec::with_capacity(1500)))?;
let (received, buffer) = run(&mut driver, receive)??;
let received = received?;
assert_eq!(buffer.bytes(), b"hello");
assert_eq!((received.truncated, received.metadata.ecn), (false, Some(Ecn::Ect0)));
```

## Bind and options

`Driver::bind_udp` makes a socket, sets `UdpOptions`, and binds it. The bind runs on the ring where
the kernel has the bind operation (Linux 6.11 and later), and as a system call elsewhere.

| Field | Effect |
| --- | --- |
| `only_v6`, `send_buffer`, `receive_buffer`, `reuse_port` | As in `TcpOptions`. Linux doubles the buffer sizes, and macOS and Windows keep them |
| `metadata` | Each receive reports the ECN codepoint and the local destination address |
| `dont_fragment` | A datagram above the path MTU is refused with `Refused::TooLarge`, which path MTU discovery needs |
| `gro` | One receive can give several datagrams of one peer, with their segment size. macOS has no coalesced receive, so there the bind gives `Unsupported` |

## Send a datagram

A `Datagram` owns its bytes (`contents`, a `Lease`) and its metadata: the `destination`, the
`ecn` codepoint, and the local `source` address. The kernel reads the bytes in place. A reply
from the `metadata.destination` of a received datagram goes from the address and the link that the
datagram came to.

With a `segment_size`, the datagram is a batch of segments: the kernel or the device sends one
datagram for each segment, the last one can be shorter. The send is accepted or refused as a
whole, so the count is each segment or an error. A path that cannot segment gives
`Refused::NoSegmentation`, and none of the segments went: send them as separate datagrams with
`Driver::send_batch`, and use no segment size on that path again. macOS has no segmentation offload,
so there each send with a segment size gives `NoSegmentation`, and a batch ends before its first
datagram with a segment size ([the kqueue backend](kqueue.md#udp-has-no-segmentation-offload)).

## Request a zero-copy send

Use `send_to` by default. On Linux, check [`Feature::ZeroCopySend`](capability-report.md) before requesting zero-copy.
The socket or device can still copy data. The driver never switches to zero-copy based on datagram size.

On io_uring, no size showed a clear gain on both ARM64 and x86_64.
Between two Linux 7.0 hosts, 1,200-byte datagrams cost 10% to 20% more CPU than `send_to`.
Registered buffers reduced CPU use at some sizes from 4,096 to 8,192 bytes. The winning sizes differed by architecture.
These measurements apply only to io_uring.

1. Call `let (sent, release) = driver.send_to_zero_copy(&mut socket, datagram)?;`.
   A local task can call `socket.send_to_zero_copy(datagram)` or use the write half.
2. Drive `sent` to get the datagram count or send error. You can now send again.
3. Drive `release` for the copy report and the lease: `let (usage, lease) = release.await?;`.
   Drop `release` to discard both. The driver then drops the lease after the kernel releases it.
   Keep driving the home until it releases each lease, even after an error.

| `driver::SendUsage` | When `release` gives the lease |
| --- | --- |
| `Copied` | The kernel sends a notice that it copied some or all of the data. |
| `ZeroCopy` | The kernel sends a notice without the copy flag. |
| `NoNotice` | The send ends without a promised notice, for example after a cancel before its submission. The lease is free at the send result. |

A send reserves two operation slots. A notice keeps the send identity valid after the caller takes the result.
A lease stays with `release` until the caller takes it or drops `release`. Its pool slot and its charge stay in use until then.
You can take the release after [socket close](#close). You can also await it before you take the send result.

A refusal returns the datagram in `error.into_inner()`. Use `send_to` on `Reason::Unsupported`.
On `Reason::Operations`, collect or drop outstanding reports and turn the driver to reclaim slots.
Never resend solely because the kernel reported a copy.

On epoll, the driver uses `sendmsg`. An empty datagram still goes to the peer and gives `NoNotice`.
On io_uring, a datagram without control messages uses `SEND_ZC`. A lease inside the [home ring's registered pool](files.md#registered-file-buffers)
uses the registered index, including a view into a slot. ECN, source selection and segmentation use `SENDMSG_ZC` without that index.

### Measure before you opt in

The [send benchmark](../../benches/udp_send.rs) timed one local send through buffer release on Linux `7.0.0-1021-aws`.
An isolated dummy device counted 225,792 packets per host without drops or errors. It has no physical network or receiver.
The table gives the median elapsed time for registered sends relative to ordinary sends across six orders.

| UDP payload | x64 (c8i.xlarge) | ARM64 (c8g.xlarge) |
| --- | ---: | ---: |
| 1,200 bytes | 5.8% longer | 6.9% longer |
| 4 KiB | 1.2% longer | 4.7% shorter |
| 8 KiB | 15.6% shorter | 21.3% shorter |
| 60 KiB | 59.8% shorter | 54.4% shorter |

Measure your own route and payload sizes. Check the copy reports and how long each lease stays in use.

## Batches

`Driver::send_batch` sends the datagrams of `Datagrams`, each with its own metadata, in one kernel
entry: one linked send for each, in order. A datagram that the kernel refuses ends the batch. The
report is the count of the datagrams that went, from the first; the datagrams after the refused one
did not go. `Datagrams::advance` then keeps the rest, and the next batch sends them. A rest never
joins another datagram.

`Driver::recv_batch` receives up to `Arrivals::capacity` datagrams in one kernel entry, each into a
buffer that the kernel selects: the first receive waits for a datagram, and the next ones take only
the datagrams that wait. So the wait holds no buffer. The report is the count of the datagrams,
and `Arrivals::drain` gives each one with its facts.

Make `Datagrams` and `Arrivals` one time and use them again, so that each batch allocates nothing.

A batch needs one entry of the submission queue for each datagram, at one time. A batch that does
not fit in the free entries refuses with `Reason::Queue` and gives its value back, with each
datagram that it held from an earlier batch. An accepted batch drops those datagrams before it
receives. A batch of more
datagrams than the queue has entries (`Config::submissions`, which the kernel rounds up to a power
of two) never fits, so it always refuses: use smaller batches.

## Receive and truncation

A receive gives one datagram, with its facts. If the datagram does not fit the buffer, the receive
gives the bytes that fit, and `truncated` is `true`: the kernel drops the rest of that datagram.
With the `gro` option, one receive can give several datagrams of one peer in one buffer, with
`metadata.segment_size`: each segment is one datagram, the last one can be shorter.

On Windows Server 2025 x64 and Windows 11 ARM64, a queued oversized datagram gave the same results in both [IOCP packet modes](iocp.md#skip-on-success).

- With your buffer, `WSARecvMsg` returned `WSA_IO_PENDING`. The driver kept the buffer until one packet reported `STATUS_BUFFER_OVERFLOW`.
- With a selected buffer, the nonblocking read after the peek returned `WSAEMSGSIZE` immediately. That read queues no packet.

Neither system produced an immediate warning on the overlapped receive. That path has no native qualification.

### Select a buffer on arrival

Use `recv_selected_from` when the application can process bytes in the worker pool.
The result gives `(Received, Backing)`. Read or change the payload in place.
Check `truncated` before parsing. Release the buffer and its views when you finish.
With no pool, the call returns `Reason::Buffers`. With an exhausted pool, a single selected receive waits for a slot.
A batch can end early. Use only the datagrams in its report.

The [runtime](runtime.md) defaults to single UDP receives and 128 slots of 4,096 bytes per worker.
Use `Builder::receive_buffers` to size each slot for the largest receive.
With generic receive offload (GRO), include all datagrams that can arrive together.

On Linux io_uring, `Config::datagram_receives(Shot::Multi)` enables multishot receives for driver and local sockets.
Check the [active mode](capability-report.md) with `Report::datagram_receives()`.
Multishot uses 192 bytes of each slot for the header, peer address and metadata.
This leaves 3,904 payload bytes in a default slot. A slot of 192 bytes or less fails multishot pool setup.

| Payload per receive | Single slot | Multishot slot |
| --- | ---: | ---: |
| 4 KiB | 4,096 bytes | 4,288 bytes |
| 32 × 1,200 bytes with GRO | 38,400 bytes | 38,592 bytes |
| 64 KiB | 65,536 bytes | 65,728 bytes |

At 128 slots per worker, single receives reserve 512 KiB, 4,800 KiB or 8 MiB for these payloads.
Multishot adds 24 KiB per worker for the same payload space. These figures exclude pool bookkeeping.

The driver serves completed datagrams in order. An empty datagram has length zero and can end the kernel submission.
The socket remains open. Keep polling for the next datagram.
A batch takes queued datagrams first. A new batch submission still uses linked receives.

With GRO, start with single receives.
In a [loopback comparison](../../probe/qualification.md#r615--udp-receive-modes) on Linux 7.0, one receive delivered 32 datagrams of 1,200 bytes each.
One local worker used io_uring at 90% of the lower calibrated rate. Each slot had 64 KiB of payload space.
Multishot used 3.2% less CPU time per datagram on x64 and 1.8% less on ARM64 than single receives.
Both architectures passed the p99 and p99.9 latency checks. The socket memory results were inconclusive.

## Dropped, forgotten, and cancelled operations

| Operation | Its future drops or is forgotten |
| --- | --- |
| Receive | The socket keeps every datagram that arrived before cancellation, in order, with the source, metadata and truncation result. A multishot receive can remain armed. Close releases any remaining datagrams. |
| Send | The send is not cancelled. Its result is lost, as a datagram can be lost, and it fails no direction, because datagram boundaries are not at risk |

A later `recv_from` copies a retained payload into the caller's buffer. It sets `truncated` if more bytes were available.
A selected receive or batch takes the retained buffer. If an earlier caller supplied a prefix, the driver moves the payload to the start.
`Driver::copied` counts these bytes. A receive error also stays for the next receive.

`Operation::cancel` keeps the interest: a receive gives the original buffer with the datagram that
came before the cancel took effect, with no copy, or `ECANCELED`.

## Close

`Driver::close_udp` cancels outstanding operations and waits for their results. It discards unread datagrams.
On Linux, it then waits up to one `Config::drain_limit` for pending zero-copy releases.
The default is five seconds. A runtime uses its grace period.

Check `Closed::pending_releases()` on Linux. A positive count means that the driver still owns those buffers and the socket.
This can also happen if the driver cannot schedule the deadline.
Keep driving until the releases arrive. Use `Turn::deadline()` to limit the wait between turns.
Each notice releases its own buffer. The last notice closes the socket. Teardown still waits for the notices.

A UDP socket has no half-close. `Driver::shutdown_write` on it refuses with `Reason::Unsupported`
before any submission, and the socket does not change.

## Use UDP from a task

A task of a [runtime](runtime.md) owner uses `rsasync::local::UdpSocket` (Linux, macOS, and Windows), with no driver
argument, as [TCP from a task](tcp.md#use-tcp-from-a-task) does. `UdpSocket::bind(address,
options)`, `send_to`, `send_batch`, `recv_from`, and `close` are the driver calls of this page.
`socket.split()` gives a `rsasync::local::udp::ReadHalf` and a `WriteHalf`, so a receive and a send
run at one time. The socket and the future of its bind are not `Send`, and its refusals give back
what you gave. A drop closes it with no free operation slot, as the [drop of a TCP
stream](tcp.md#use-tcp-from-a-task) does.

The local socket and its read half also provide `recv_selected_from()` and `recv_batch(arrivals)`.
Both use the [worker pool](#select-a-buffer-on-arrival). A refused batch returns the original `Arrivals` unchanged.

### Keep a receive and a send in flight with no future

A task that owns its socket across its polls, such as a QUIC driver, cannot hold a future that
borrows the socket. Use the poll forms. The socket keeps each operation and its waker between two
polls:

- `socket.poll_recv_from(cx, &mut spare)` starts a receive with the buffer of `spare:
  Option<Backing>`, and takes it. `Ready` gives `(io::Result<Received>, Backing)`, and the next
  poll starts a new receive. An empty `spare` at the start refuses with `Reason::Buffers`.
- `socket.poll_recv_selected_from(cx)` needs no spare buffer. Use
  `let (facts, buffer) = poll_fn(|cx| socket.poll_recv_selected_from(cx)).await??;` to wait for the next datagram.
- `socket.poll_send_batch(cx, &mut batch)` starts a send of `batch: Datagrams`. `Ready` gives the
  number of datagrams that went, and puts the batch back in `batch`, so the next batch allocates
  nothing.

A refusal leaves the supplied buffer or batch with the caller. A different receive form or a local split ends a pending receive.
The next receive takes any retained datagram first.
`send_to`, `send_to_zero_copy`, `send_batch`, and `split` discard a pending send result. The send can still finish.

<!-- The same text as the doctest of `rsasync::local::UdpSocket::poll_recv_from`. Edit both. -->
```rust
use core::future::poll_fn;

use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::driver::{Datagram, Datagrams, UdpOptions};
use rsasync::local::UdpSocket;
use rsasync::runtime::Runtime;

let runtime = Runtime::builder().build()?;
runtime.block_on(async {
    let mut socket = UdpSocket::bind("127.0.0.1:0".parse()?, UdpOptions::default())?.await??;
    let own = socket.local_addr();
    let mut spare = Some(Backing::from(Vec::with_capacity(1500)));
    let mut batch = Datagrams::with_capacity(8);
    batch.push(Datagram::new(Lease::from(b"ping".to_vec()), own));

    // Each poll borrows the socket only for its call.
    let sent = poll_fn(|cx| socket.poll_send_batch(cx, &mut batch)).await?;
    assert_eq!((sent?, batch.len()), (1, 1));
    let (received, buffer) = poll_fn(|cx| socket.poll_recv_from(cx, &mut spare)).await?;
    assert_eq!((received?.source, buffer.bytes()), (own, &b"ping"[..]));
    Ok::<(), Box<dyn std::error::Error>>(())
})??;
```

For one socket on each worker, see [Bind one socket on each worker](runtime.md#bind-one-socket-on-each-worker).

## Use UDP from a movable task

A movable task uses `rsasync::movable::UdpSocket`. The type is `Send`, so a socket moves with its
task to each worker that polls it. `UdpSocket::bind(address, options)`, `local_addr()`,
`send_to`, `send_batch`, `recv_from`, and `close` have the meaning and the output of the local
calls. `socket.split()` gives a `rsasync::movable::udp::ReadHalf` and a `WriteHalf`, so a receive
and a send run at one time. `poll_recv_from`, `poll_recv_selected_from` and `poll_send_batch` are the [poll forms of the local
socket](#keep-a-receive-and-a-send-in-flight-with-no-future). A poll on any worker takes the
result of the operation that a poll on another worker started.

The socket owns its descriptor and takes no resource slot of a driver. Its memory is charged to the
budget of the runtime, and with no room in the budget, the bind gives `OutOfMemory`. Each operation
runs at the driver of the worker that starts it, which is its home until its end, as for
[TCP from a movable task](tcp.md#use-tcp-from-a-movable-task):

- When another worker takes the task, an operation stays at its home, and its future gives the
  result on the new worker.
- The next operation of a direction starts at the driver of its own worker, after the earlier one
  ended. A datagram that a dropped receive took goes to the next receive, with its metadata and
  its truncation result.
- A dropped send runs on, and its result is lost. It fails no direction.
- A batch is one operation at its home, with one linked entry for each datagram on io_uring.

For a selected receive, use `poll_recv_selected_from` on the movable socket.
Its single receive uses the pool of the worker that started it. The result can move to another worker.
Use a local socket or the driver for `recv_batch`.
