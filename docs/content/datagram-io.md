# Datagram I/O on any socket

`rssocket::udp` sends and receives UDP datagrams on a socket that you own, with no wait, and with
no scheduler, driver, or runtime. It works on a socket of Tokio, of another runtime, or of your own
event loop. Each call is one system call. The `rssocket` crate holds the kernel calls on a socket
that you own, which the rsasync runtime and the networking family share. Its `udp` module takes the
place of quinn-udp. With its `driver` feature, which is on by default, rsasync gives this module as
`rsasync::udp`, so a user of rsasync adds no dependency. The io_uring driver of rsasync gives
the same datagrams, metadata, and control messages as operations: see [UDP on the driver](udp.md).
The `ktls` module of `rssocket` moves the record layer of a TLS connection into the kernel: see
[Kernel TLS on any socket](kernel-tls.md#use-kernel-tls-on-any-socket).
For a reuse-port group or XDP, see [Route packets on Linux](packet-steering.md), and for whole packets of an
interface, [AF_XDP](af-xdp.md).

The calls need the `std` feature, which is on by default.
The tests ran on Linux and Windows on x86_64 and aarch64, and on macOS on aarch64.
Linux tests cover both glibc and musl.
The [iOS build](platform-support.md#ios) links the public datagram calls and excludes the private macOS batch calls.
The [Android build](platform-support.md#android) also links the datagram calls. Neither mobile target has run evidence.

## Calls

Each call takes a `BorrowedFd` of a UDP socket, or a `BorrowedSocket` on Windows, and does not
block: when the socket is not ready, it gives an `io::Error` of the kind `WouldBlock`.

| Call | What it does |
| --- | --- |
| `send(socket, &transmit)` | Sends one datagram, or on Linux and Windows one batch of segments (see below). Gives the number of datagrams. The kernel sends all of them or none |
| `send_batch(socket, &transmits)` | Sends up to `BATCH` (32) transmits, each with its own metadata: in one call on Linux (`sendmmsg`), and with one call for each transmit on macOS and Windows. Gives how many the kernel sent, from the first. Send the rest again |
| `recv(socket, &mut buffer)` | Receives one datagram, or on Linux and Windows one coalesced receive. Gives the bytes that the kernel wrote and a `Received` |
| `recv_batch(socket, &mut buffers, each)` | Receives up to 32 datagrams, one into each buffer, gives each to `each` with its bytes and its `Received`, and gives their number: in one call on Linux (`recvmmsg`), and with one call for each datagram on macOS and Windows |
| `configure(socket)` | Asks the kernel to report the ECN codepoint and the local address of each received datagram. On a dual-stack IPv6 socket, also for IPv4 datagrams |
| `set_gro(socket, on)` | Linux only. Turns coalesced receive (GRO) on or off |
| `set_uro(socket, on)` | Windows only. Turns coalesced receive (URO) on or off |
| `set_dont_fragment(socket)` | Turns on the don't-fragment option, which path MTU discovery needs |

A batch stops at the first datagram that the kernel refuses. The datagrams before it go out, and
the count names only them. The refused datagram and the rest stay unsent, so the next call with
the rest gives the refusal.

## Receive buffers

A receive writes into memory that needs no initialized byte, a `&mut [MaybeUninit<u8>]`, so you
write no zeros before a receive. It gives the bytes that the kernel wrote, as a `&mut [u8]` at the
start of the buffer, and it never gives a byte that the kernel did not write. You need no unsafe
code to read them:

- An array works: `[MaybeUninit::uninit(); 1500]`.
- A pool region works through the loan of the region. For example, `WriteLoan::fill_with` of
  rsasync ([buffer ownership](buffer-ownership.md)) lends its spare capacity as uninitialized
  bytes, and it records the bytes that `recv` gives. When `recv` fails, give back an empty slice
  from the closure: the loan then records nothing.
- `recv_batch` takes a slice of buffers. Each buffer that takes a datagram moves into `each` with
  its bytes, and its entry in the slice becomes empty. A buffer that takes no datagram stays. So
  after a call that gave `count`, the next call takes `&mut buffers[count..]`.

## Send metadata

A `Transmit` is one send:

- `destination`: the peer, or `None` for the peer of a connected socket. A dual-stack IPv6 socket
  sends to an IPv4 peer at its IPv4-mapped address. On a connected socket, the socket fixes the
  peer of each datagram, so `None` names that peer, and the send gives the kernel no address. With
  `None`, the ECN codepoint goes in both the IPv4 and the IPv6 message, because the family of the
  peer is not known; Linux and macOS skip the message of the other family. Windows refuses it, so
  there a send with `None` and an ECN codepoint first reads the peer of the socket (`getpeername`)
  and names it.
- `contents`: the bytes.
- `segment_size`: `None` for one datagram. With `Some(size)`, the kernel or the device sends the
  bytes as one datagram for each `size` bytes: GSO on Linux, USO on Windows. The last datagram can
  be shorter.
  Each datagram has the same metadata. macOS has no segmentation offload, so there each segment
  size gives `SendError::NoSegmentation`.
- `ecn`: the ECN codepoint (`Ect0`, `Ect1`, or `Ce`), or `None` for Not-ECT.
- `source`: the local source address as a `ScopedIp`, or `None` to let the route choose it. The
  zone of an IPv6 source is the interface of the send, so a reply from a link-local address goes
  out on the link of that address.

## Receive metadata

A `Received` gives:

- `len`: the number of bytes that the receive wrote, the length of the bytes that it gives.
- `source`: the peer. A dual-stack IPv6 socket gives an IPv4 peer as its IPv4-mapped address.
- `truncated`: the datagram did not fit in the buffer, and the kernel dropped the rest of it.
- `metadata.segment_size`: with GRO on Linux or URO on Windows, the size of each datagram of a
  coalesced receive. The last one can be shorter. `None` for one datagram, and always `None` on
  macOS.
- `metadata.ecn` and `metadata.destination`: the ECN codepoint and the local address that the
  datagram came to, after `configure`. On a dual-stack socket, an IPv4 datagram gives its IPv4
  address.

## Local addresses and their zones

A link-local IPv6 address (`fe80::/10`) is the same on each link of a host. Only the index of its
interface, the zone of [RFC 4007, section 6](https://www.rfc-editor.org/rfc/rfc4007.html#section-6),
names the link. So `metadata.destination` and `source` are a `ScopedIp`:

- `ScopedIp::V4(ip)`: an IPv4 address, which has no zone.
- `ScopedIp::V6(ip, zone)`: an IPv6 address, with `Some(index)` for a link-local address and `None`
  for each other address, for example `::1` or a global address. The index is the interface that
  took the datagram (`ipi6_ifindex` of `IPV6_PKTINFO`). A host that gives no index gives `None`.
- `with_port(port)` gives the socket address, with the zone as its scope identifier. `From<SocketAddr>`
  takes the address and the zone of a socket address, and `From<IpAddr>` takes an address with no
  zone.

A server on a wildcard socket replies from the address and the link that a datagram came to. The
example runs on Linux and macOS:

```rust
use std::mem::MaybeUninit;
use std::net::UdpSocket;
use std::os::fd::AsFd;

use rssocket::udp::{Transmit, configure, recv, send};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = UdpSocket::bind("[::]:0")?;
    let port = server.local_addr()?.port();
    configure(server.as_fd())?;
    let client = UdpSocket::bind("[::1]:0")?;
    client.send_to(b"ping", ("::1", port))?;

    // `recv` does not wait, so wait for the datagram first.
    server.peek_from(&mut [0])?;
    let mut buffer = [MaybeUninit::uninit(); 64];
    let (bytes, received) = recv(server.as_fd(), &mut buffer)?;
    let local = received
        .metadata
        .destination
        .expect("`configure` reports the local address");
    let reply = Transmit {
        destination: Some(received.source),
        contents: bytes,
        segment_size: None,
        ecn: None,
        source: Some(local),
    };
    send(server.as_fd(), &reply)?;

    let mut answer = [0; 64];
    let (len, from) = client.recv_from(&mut answer)?;
    assert_eq!((&answer[..len], from), (&b"ping"[..], local.with_port(port)));
    Ok(())
}
```

To give the local address to a protocol that names a path by socket addresses, as QUIC does, use
`received.metadata.destination.map(|local| local.with_port(port))`, with the port of the socket.

## Refusals

A send that the kernel refuses for one of these reasons gives an `io::Error` with a `SendError`
payload. Read it with `SendError::of(&error)`:

| `SendError` | Cause | What to do |
| --- | --- | --- |
| `SendError::TooLarge` | The datagram is larger than the MTU, and the don't-fragment option is on (`EMSGSIZE`, `WSAEMSGSIZE` on Windows). On macOS, also a datagram that is larger than the send buffer of the socket, 9,216 bytes by default | Send smaller datagrams |
| `SendError::NoSegmentation` | The path cannot segment the batch. On Linux, the device cannot (`EIO` on a send with a segment size). On Windows, the stack refuses the segment size (`WSAEINVAL` or `WSAEOPNOTSUPP`). macOS has no segmentation offload. No datagram of it was sent | Send the segments as separate datagrams, for example with `send_batch`, and use no segment size on this path again |

Each other failure is the `io::Error` of the system call. The crate never drops a datagram
silently: a send reports what the kernel accepted, and a receive reports truncation.

## Use it with Tokio

Call each function in `UdpSocket::try_io`, which clears the readiness of the socket when the call
gives `WouldBlock`. The example needs Tokio with its `net` and `rt` features. It sends three
datagrams in one batch, and receives them with their ECN codepoint. It runs on Linux and macOS:

```rust
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::AsFd;

use rssocket::udp::{Ecn, Transmit, configure, recv, send_batch};
use tokio::io::Interest;
use tokio::net::UdpSocket;

fn main() -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_io().build()?;
    runtime.block_on(async {
        let sender = UdpSocket::bind("127.0.0.1:0").await?;
        let receiver = UdpSocket::bind("127.0.0.1:0").await?;
        // The receiver reports the ECN codepoint and the local address of each datagram.
        configure(receiver.as_fd())?;

        // One batch of three datagrams of 1000 bytes. A batch can send only its first datagrams:
        // send the rest again.
        let contents = [7; 1000];
        let transmits = [Transmit {
            destination: Some(receiver.local_addr()?),
            contents: &contents,
            segment_size: None,
            ecn: Some(Ecn::Ect0),
            source: None,
        }; 3];
        let mut sent = 0;
        while sent < transmits.len() {
            sender.writable().await?;
            match sender.try_io(Interest::WRITABLE, || send_batch(sender.as_fd(), &transmits[sent..])) {
                Ok(count) => sent += count,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                Err(error) => return Err(error),
            }
        }

        let mut buffer = [MaybeUninit::uninit(); 1500];
        for _ in 0..3 {
            let (bytes, received) = loop {
                receiver.readable().await?;
                match receiver.try_io(Interest::READABLE, || recv(receiver.as_fd(), &mut buffer)) {
                    Ok(datagram) => break datagram,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(error) => return Err(error),
                }
            };
            assert_eq!((&*bytes, received.metadata.ecn), (&contents[..], Some(Ecn::Ect0)));
        }
        Ok(())
    })
}
```

On Windows, import `std::os::windows::io::AsSocket` and call `as_socket()` in place of `as_fd()`.

The crate depends on no other crate: `cargo tree -p rssocket -e normal,build` shows only
`rssocket`. Tokio is only a development dependency of its tests, so a plain `cargo tree` in
this repository also lists it.

## macOS

macOS has no segmentation offload and no coalesced receive. Thus `send` refuses each segment size
with `SendError::NoSegmentation`, a received datagram has no segment size, and `set_gro` does not
exist. A batch is one `sendmsg` or `recvmsg` for each datagram.

The `macos-private-batch` feature makes `send_batch` and `recv_batch` use one system call for the
batch: `sendmsg_x` and `recvmsg_x`. These are private calls of macOS, so a release of macOS can
change them, and an app that uses private calls can fail App Store review. The feature is off by
default, and it has no effect on another target, so an iOS build never uses the calls.

On an Apple M1 Pro with macOS 27.2.1, each build sent and received 1.6 million IPv4 loopback
datagrams. Each datagram had 1,200 bytes. The benchmark used batches of 32 and checked every
received length. The table gives the mean time inside each operation per datagram.

| Operation | Default | `macos-private-batch` |
| --- | ---: | ---: |
| Send | 4,026 ns | 3,532 ns |
| Receive | 1,888 ns | 1,315 ns |

The benchmark is `rssocket/benches/macos_batch.rs`.

With the feature, these limits also apply:

- `recvmsg_x` does not report truncation. Thus a datagram that fills its buffer reports
  `truncated`, also when it fits exactly. Give each buffer more room than the largest datagram.
- In the published xnu source, a `sendmsg_x` that refuses a datagram after it sent others gives
  the count of the sent ones only when the refusal is `EMSGSIZE`, `ENOBUFS`, `EWOULDBLOCK`,
  `EINTR`, or `ERESTART`. For each other error it gives only the error, so a send of the batch
  again can repeat datagrams that went out.

## Windows

On Windows, a send uses `WSASendMsg`, and a receive uses `WSARecvMsg`, which the crate gets one
time from `WSAIoctl`. A segment size (USO) is the control message `UDP_SEND_MSG_SIZE`. After
`set_uro(socket, true)`, a coalesced receive (URO) reports its segment size from
`UDP_COALESCED_INFO`. Windows can still deliver each datagram separately. Its segment size is then
`None`. [Winsock UDP socket options](https://learn.microsoft.com/en-us/windows/win32/winsock/ipproto-udp-socket-options)

The ECN codepoint is `IP_ECN` or `IPV6_ECN` on send and on receive, after
`configure`. A datagram larger than the buffer fills the buffer, and the receive reports
`truncated`. A stack that refuses a segment size gives `SendError::NoSegmentation`. A batch is one
`WSASendMsg` or `WSARecvMsg` for each datagram.

Windows differs from Linux and macOS in these ways:

- Windows sends ECT(0) and ECT(1), and refuses a send with CE (`WSAEINVAL`). Loopback marks no
  datagram with CE, so a received CE codepoint has no run evidence on Windows.
- Loopback checks no MTU, also with the don't-fragment option. Thus the test of the option sends to
  TEST-NET-1 (192.0.2.1), a path off the host, and it needs an IPv4 default route. With no route,
  the test fails with a message that names that need.
- A Windows IPv6 socket takes no IPv4 traffic by default. For a dual-stack socket, turn
  `IPV6_V6ONLY` off before you bind the socket: Windows refuses the change after the bind. Tokio
  binds at once, so make the socket yourself and give it to the `UdpSocket::from_std` of Tokio.
- A source address must be an address of the host. Windows refuses another one (`WSAEINVAL`), also
  127.0.0.2.
- `configure` and `set_dont_fragment` read the family of the socket from its provider
  (`SO_PROTOCOL_INFOW`), so they also work on a socket before its bind.

## Validate segmentation offload

A path can accept a segment size and still lose datagrams, or coalesce datagrams and not report the
segment size. A receiver alone cannot tell such data from one large datagram. A `Probe` checks a
path whose two ends you control, for example loopback or a paired endpoint, with a known pattern:

1. Make `Probe::new(segments, size)`, and send `probe.transmit(destination)` with `send`.
2. Give each receive of the other end to `probe.observe(&received, bytes)`, until it gives a
   verdict.
3. At your own deadline, call `probe.expired()`. The probe has no clock.

When the send of step 1 gives `SendError::NoSegmentation`, the path has no segmentation offload: fall
back at once, with no receive. On macOS, the send of each probe gives it, with no system call, and
macOS has no coalesced receive to turn on.

`Verdict::Valid` means that each segment arrived once with its boundaries, as its own datagram or in
a coalesced receive with its segment size. `Verdict::Fallback` names the fault:
`Reason::NoSegmentSize`, `Reason::Lost`, or `Reason::Altered`. Then fall back on that path: send no
segment size, and turn coalesced receive off with `set_gro` or `set_uro`. A transport with its own
acknowledgements, such as QUIC, can detect the loss of offloaded datagrams itself and make the same
fallback.

## Other options of a socket

`rssocket::option::get` and `rssocket::option::set` read and set an option that this page does not name,
with the type of its value. Each one is one system call, on any socket:

```rust
use std::net::UdpSocket;
use std::os::fd::AsFd;

use rssocket::option;
use rssocket::sys::{SO_RCVBUF, SOL_SOCKET};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let socket = UdpSocket::bind("127.0.0.1:0")?;
    option::set(socket.as_fd(), SOL_SOCKET, SO_RCVBUF, &65_536)?;
    let bytes: i32 = option::get(socket.as_fd(), SOL_SOCKET, SO_RCVBUF)?;
    println!("{bytes} bytes");
    Ok(())
}
```

A value is an integer, an array of integers, or a structure for which you implement `option::Value`, for
example the `struct tcp_info` of your kernel. The type must agree with the option: the system refuses
a value that is too short for the option.

## Declarations for other backends

`rssocket::sys` declares the message headers (`MsgHdr` and `IoVec`, with `MmsgHdr` on Linux,
and `MsgHdrX` on macOS with the `macos-private-batch` feature, or `WsaMsg` and `WsaBuf` on
Windows), the packet information, and the
constants of the calls and of the control messages, each with the values and the layout of the
target system. With the `std` feature, it also declares the socket calls that the networking
family and its runtimes share: `setsockopt`, `getsockopt`, and `getsockname`; on Linux and macOS
`socket`, `bind`, `listen`, `sendmsg`, and `recvmsg`, with the TCP socket options, and on Linux also
`sendmmsg` and `recvmmsg`; and on Windows `bind`, `getpeername`, `WSAIoctl`, `WSASendMsg`, and
`WSAPROTOCOL_INFOW`. The drivers of rsasync make their sockets with them. `rssocket::Control` is the one
encoding of the control messages: `Control::encode` writes those of a `Transmit`, and
`Control::decode` reads those of a received datagram. `rssocket::SockAddrInet` is the 28 bytes of the peer
address of a datagram message (`SOCKADDR_INET` on Windows), and `udp::Received::from_message` reads a
received message from it. `udp::Ecn::from_bits` reads the codepoint of a traffic class. They need only
`core`, except `Received`, so a completion backend, such as the io_uring driver of rsasync, builds its
messages with them. `udp::SendError::of_send` adds the `SendError` payload to the error of such a send.
The calls need the `std` feature, which is on by default.

## Limits

- On Linux, the don't-fragment option refuses a datagram above the path MTU. An IPv4 path MTU on
  the loopback interface cannot be lowered without privilege, so the tests check the refusal on
  IPv6, where a socket can lower its own MTU.
- On macOS, the don't-fragment option refuses a datagram above the MTU of the interface, 16,384
  bytes on loopback. A datagram above a smaller path MTU goes out unfragmented, and the path can
  drop it. The tests check the refusal on IPv4 and IPv6.
- On a connected socket, send with no destination. macOS refuses a destination there
  (`EISCONN`).
- On Windows, the test of the don't-fragment option lowers the IPv4 MTU of the socket to 1280 bytes
  with `IP_USER_MTU`. The host refuses the large datagram before it leaves, and the network drops
  the two others. The batch test refuses a datagram above the largest UDP payload of IPv6 (65,527
  bytes) instead.
- macOS and Windows have only 127.0.0.1 on loopback, so there the address tests use one IPv4
  address. They cannot tell a source address that a send sets from the one that the route chooses.
- `SendError::NoSegmentation` from Linux comes from a device that cannot segment, for example one
  with no checksum offload. No test host has such a device, so that path has no run evidence yet.
- A path that loses offloaded datagrams, or that coalesces with no segment size, cannot be made
  on a test host. The `Probe` checks its verdict for each fault with built receives, and over
  loopback it checks a healthy path. The faults on a real path have no run evidence.

## Migrate to receives into uninitialized memory

On 2026-12-09, `recv` and `recv_batch` changed from initialized buffers (`&mut [u8]`) to buffers
with no initialized byte. Change each receive:

| Before | Now |
| --- | --- |
| `let mut buffer = [0; 1500];` | `let mut buffer = [MaybeUninit::uninit(); 1500];` |
| `let received = recv(socket, &mut buffer)?;`, then `&buffer[..received.len]` | `let (bytes, received) = recv(socket, &mut buffer)?;`, then `bytes` |
| `recv_batch(socket, &mut buffers, &mut received)`, with `buffers` of `&mut [u8]` | `recv_batch(socket, &mut buffers, each)`, with `buffers` of `&mut [MaybeUninit<u8>]`, and `each` a closure that takes the bytes and the `Received` of each datagram |
| A pool region that you filled with zeros before each receive | Give `recv` the spare capacity of the region, for example in `WriteLoan::fill_with`, and remove the fill |

## Migrate from rsnetwork-udp

Before 2026-12-03, the crate had the name `rsnetwork-udp`, and its datagram calls and types were at
its root. The calls and their behavior did not change. Change each path:

| Before | Now |
| --- | --- |
| `rsnetwork-udp` in `Cargo.toml` | `rssocket` |
| `rsnetwork_udp::send`, and each other datagram call and type | `rssocket::udp::send` |
| `rsnetwork_udp::sys`, `rsnetwork_udp::Control`, and the socket addresses | `rssocket::sys`, `rssocket::Control`, and `rssocket::SockAddrStorage` |
| `rsasync::datagram` | `rsasync::udp` |
