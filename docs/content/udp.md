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
`Received`, `Metadata`, `ScopedIp`, and `SendError`. `Received` gives `len`, the peer address
`source`, `truncated`, and `metadata` with the ECN codepoint, the local destination address, and
the segment size of a coalesced receive. The local destination address of a link-local datagram
keeps the index of its interface ([local addresses and their zones](datagram-io.md#local-addresses-and-their-zones)).

A datagram with its ECN codepoint, from one socket to another:

```rust
use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::driver::{Config, Datagram, Driver, UdpOptions};
use rsasync::udp::Ecn;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut driver = Driver::new(Config::new())?;
    // The receiver reports the ECN codepoint and the local address of each datagram.
    let options = UdpOptions {
        metadata: true,
        ..UdpOptions::default()
    };
    let bind = driver.bind_udp("127.0.0.1:0".parse()?, options)?;
    let mut receiver = driver.block_on(bind)???;
    let bind = driver.bind_udp("127.0.0.1:0".parse()?, UdpOptions::default())?;
    let mut sender = driver.block_on(bind)???;

    let datagram = Datagram {
        ecn: Some(Ecn::Ect0),
        ..Datagram::new(Lease::from(b"hello".to_vec()), receiver.local_addr())
    };
    let send = driver.send_to(&mut sender, datagram)?;
    let (sent, _datagram) = driver.block_on(send)??;
    assert_eq!(sent?, 1);

    let receive = driver.recv_from(&mut receiver, Backing::from(Vec::with_capacity(1500)))?;
    let (received, buffer) = driver.block_on(receive)??;
    let received = received?;
    assert_eq!(buffer.bytes(), b"hello");
    assert_eq!((received.truncated, received.metadata.ecn), (false, Some(Ecn::Ect0)));
    Ok(())
}
```

## Bind and options

`Driver::bind_udp` makes a socket, sets `UdpOptions`, and binds it. The bind runs on the ring where
the kernel has the bind operation (Linux 6.11 and later), and as a system call elsewhere.

| Field | Effect |
| --- | --- |
| `only_v6`, `send_buffer`, `receive_buffer`, `reuse_port` | As in `TcpOptions`. Linux doubles the buffer sizes, and macOS and Windows keep them |
| `metadata` | Each receive reports the ECN codepoint and the local destination address |
| `dont_fragment` | A datagram above the path MTU is refused with `udp::SendError::TooLarge`, which path MTU discovery needs |
| `gro` | One receive can give several datagrams of one peer, with their segment size. macOS has no coalesced receive, so there the bind gives `Unsupported` |

## Send a datagram

A `Datagram` owns its bytes (`contents`, a `Lease`) and its metadata: the `destination`, the
`ecn` codepoint, and the local `source` address. The kernel reads the bytes in place. A reply
from the `metadata.destination` of a received datagram goes from the address and the link that the
datagram came to.

With a `segment_size`, the datagram is a batch of segments: the kernel or the device sends one
datagram for each segment, the last one can be shorter. The send is accepted or refused as a
whole, so the count is each segment or an error. A path that cannot segment gives
`udp::SendError::NoSegmentation`, and none of the segments went: send them as separate datagrams with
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
On io_uring, a datagram without control messages uses `SEND_ZC`. A lease of a pinned [pool for files](files.md#buffers-for-files) of the same driver,
also a view into a slot, saves the pin of its pages. ECN, source selection and segmentation use `SENDMSG_ZC`, which always pins them.

### Measure before you opt in

The [send benchmark](../../benches/udp_send.rs) timed one local send through buffer release on Linux `7.0.0-1021-aws`.
An isolated dummy device counted 225,792 packets per host without drops or errors. It has no physical network or receiver.
The table gives the median elapsed time for zero-copy sends from a pinned pool relative to ordinary sends across six orders.

| UDP payload | x64 (c8i.xlarge) | ARM64 (c8g.xlarge) |
| --- | ---: | ---: |
| 1,200 bytes | 5.8% longer | 6.9% longer |
| 4 KiB | 1.2% longer | 4.7% shorter |
| 8 KiB | 15.6% shorter | 21.3% shorter |
| 60 KiB | 59.8% shorter | 54.4% shorter |

Measure your own route and payload sizes. Check the copy reports and how long each lease stays in use.

## Batches

Reuse `Datagrams` and `Arrivals` to avoid allocating storage for each batch.
`Driver::send_batch` sends datagrams in order, each with its own metadata. The first error stops the batch.
Pass the reported count to `Datagrams::advance` to keep only the unsent datagrams.

`Driver::recv_batch` takes up to `arrivals.capacity()` datagrams. Only the first receive waits.
Each datagram takes a [pool buffer](#select-a-buffer-on-arrival) on arrival.
Use `Arrivals::drain` to take the buffers and metadata in order. The next accepted receive batch drops any you leave.

On io_uring, select [multishot](#select-a-buffer-on-arrival) when you receive batches. A batch then takes its
datagrams from one receive. With `Shot::Single`, a batch submits one linked receive for each datagram of its
capacity, also when fewer datagrams come. On Linux 7.0 such a batch of 16 used 1.2 times the CPU time of
multishot on x64, and 1.8 times on ARM64. On epoll, one `recvmmsg` takes the batch.

A refusal returns the original batch through `Refused::into_inner`, including any earlier arrivals.
Another driver gives `Reason::Resource` first. A receive without a pool gives `Reason::Buffers`.
Allow one submission queue entry per send or receive. If you get `Reason::Queue`, drive pending work to free entries.
Reduce the batch size if it exceeds the queue capacity set with `Config::submissions`.

## Receive and truncation

Check `truncated` before parsing. If it is true, the buffer holds only the bytes that fit. The kernel discarded the rest.
With generic receive offload (GRO), one buffer can hold several datagrams from one peer. Set `gro` to enable it.
When `metadata.segment_size` is present, split the payload at that interval. The last datagram can be shorter.

`Driver::set_gro(&socket, on)`, or `socket.set_gro(on)` in a task, changes this on a bound socket for the receives that start after the call.
Turn it off when a receive holds several datagrams with no segment size:
[some network drivers of Windows](https://github.com/quinn-rs/quinn/issues/2041) combine datagrams and do not give their size.
Datagrams that the system combined before the call can still arrive together. Discard such a receive.

On Windows Server 2025 x64 and Windows 11 ARM64, a queued oversized datagram gave the same results in both [IOCP packet modes](iocp.md#skip-on-success).

- With your buffer, `WSARecvMsg` returned `WSA_IO_PENDING`. The driver kept the buffer until one packet reported `STATUS_BUFFER_OVERFLOW`.
- With a selected buffer, the nonblocking read after the peek returned `WSAEMSGSIZE` immediately. That read queues no packet.

Neither system produced an immediate warning on the overlapped receive. That path has no native qualification.

### Select a buffer on arrival

The [runtime](runtime.md) defaults to single UDP receives and 128 slots of 4,096 bytes per worker.
Size each slot with `Builder::receive_buffers` for the largest receive, including all datagrams that GRO can combine.

Use `recv_selected_from` to process a payload in place. The result is `(Received, Backing)`.
Drop the buffer and its views to return the slot. Without a pool, the call returns `Reason::Buffers`.
A receive that waits holds no slot. On io_uring, a selected buffer cost the same CPU time as your own buffer
in twelve comparisons on Linux 7.0: from 0.7% less to 1.2% more.
When all slots are in use, [the budget pays for further buffers](driver-only.md#receive-with-no-buffer-while-you-wait).
A [batch](#batches) gives the datagrams that found a buffer. It waits only when its first datagram found none.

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
The kernel uses only [as many slots as datagrams come at one time](driver-only.md#receive-with-no-buffer-while-you-wait).

The driver serves completed datagrams in order. An empty datagram has length zero and can end the kernel submission.
The socket remains open. Keep polling for the next datagram.
A batch takes queued datagrams first, and then the datagrams of the same multishot receive.

### When to use multishot

Use multishot for [batches](#batches). For one datagram at a time, keep single receives unless multishot improves your workload.
A lower submission count alone does not establish a CPU saving.
The [loopback comparisons](../../probe/qualification.md#r615--udp-receive-modes) used one local io_uring worker on Linux 7.0.
Each burst contained 32 datagrams of 1,200 bytes. The load is a share of the lower calibrated rate.
Without GRO, the one sender core has no reserve at 90%, so those runs used 50%.

| Multishot in place of single receives | x64 | ARM64 |
| --- | --- | --- |
| GRO, 90% load, 64 KiB of payload space per slot | 2.6% less CPU time. p99 35.2 → 34.8 µs, p99.9 42.1 → 40.1 µs | 1.5% less CPU time. p99 16.6 → 17.0 µs, p99.9 19.6 → 19.9 µs |
| No GRO, 50% load, slots of 4,288 bytes | 5.0% less CPU time. p99 78.0 → 81.4 µs, p99.9 86.1 → 89.3 µs | 15.2% less CPU time. p99 75.1 → 80.3 µs, p99.9 92.8 → 99.3 µs |

The latency checks passed on x64. On ARM64 they were inconclusive.
Multishot uses more slots, because the kernel fills one for each datagram that comes between two turns.
With slots of 64 KiB, it used up to 6 MB of the pool in one ARM64 run, and single receives up to 2.5 MB.

## Dropped, forgotten, and cancelled operations

| Operation | Its future drops or is forgotten |
| --- | --- |
| Receive | The socket keeps every datagram that arrived before cancellation, in order, with the source, metadata and truncation result. A multishot receive can remain armed. Close releases any remaining datagrams. |
| Send | The send continues. The caller loses the result. Both directions stay usable. |

A later `recv_from` copies a retained payload into the caller's buffer. It sets `truncated` if more bytes were available.
A selected receive or batch takes the retained buffer. If an earlier caller supplied a prefix, the driver moves the payload to the start.
`Driver::copied` counts these bytes. A receive error also stays for the next receive.

With `Operation::cancel`, you still get the receive result.
If the driver received the datagram before cancellation, you get it in the original buffer without a copy.
If cancellation took effect first, you get `ECANCELED`.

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

Use `rsasync::local::UdpSocket` on Linux, macOS or Windows. The bind future and the socket stay on one worker.
Call `UdpSocket::bind(address, options)` without a driver argument. Use `split()` to send and receive at the same time.
Both the socket and its read half support `recv_selected_from()` and `recv_batch(arrivals)` from the [worker pool](#select-a-buffer-on-arrival).
Dropping the socket closes it even when no operation slot is free.

### Keep a receive and a send in flight with no future

Use these methods to borrow the socket only during each call. The socket keeps the operation and its latest waker between polls.

- `socket.poll_recv_from(cx, &mut spare)` takes the buffer from `spare: Option<Backing>` at the first poll or when the
  datagram comes, by the backend. An empty spare at that point gives `Reason::Buffers`. The result includes the buffer,
  even on an I/O error.
- `socket.poll_recv_selected_from(cx)` needs no spare buffer. Use
  `let (facts, buffer) = poll_fn(|cx| socket.poll_recv_selected_from(cx)).await??;` to wait for the next datagram.
- `socket.poll_send_batch(cx, &mut batch)` takes the batch. On completion it restores the batch and reports the count sent or an error.

A refusal leaves the supplied buffer or batch with the caller. A different receive form or a local split ends a pending receive.
The next receive takes any retained datagram first.
`send_to`, `send_to_zero_copy`, `send_batch`, and `split` discard a pending send result. The send can still finish.

```rust
use core::future::poll_fn;

use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::driver::{Datagram, Datagrams, UdpOptions};
use rsasync::local::UdpSocket;
use rsasync::runtime::Runtime;

fn main() -> Result<(), Box<dyn std::error::Error>> {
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
    Ok(())
}
```

For one socket on each worker, see [Bind one socket on each worker](runtime.md#bind-one-socket-on-each-worker).

## Use UDP from a movable task

`rsasync::movable::UdpSocket` is `Send`. It supports `bind`, `local_addr`, `set_gro`, `send_to`, `send_batch`, `recv_from`, `close`, `split` and the [three poll methods](#keep-a-receive-and-a-send-in-flight-with-no-future).
The socket owns its descriptor and uses no driver resource slot. If the runtime budget cannot cover it, bind returns `OutOfMemory`.

The starting worker's driver keeps each operation until it ends. Any worker can take the result.
The next operation in that direction can then start on the new worker.
Two calls need no operation when no earlier operation of their direction runs. `Operation::id()` then gives `None`:

- On Linux and macOS, a receive waits in the [readiness queue](scheduling.md#the-turn-of-a-movable-worker) of the workers, as a [stream receive](tcp.md#use-tcp-from-a-movable-task) does.
- On Linux and macOS, `send_to` ends in its call when the socket takes the datagram, or refuses it, with no wait.

A send batch stays together as one operation. On io_uring, each datagram uses one linked entry.
The same [drop rules](#dropped-forgotten-and-cancelled-operations) apply.

Use `poll_recv_selected_from` for a single receive into a buffer of the worker.
For multishot or `recv_batch`, use a local socket or the driver.
