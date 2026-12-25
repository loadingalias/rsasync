# Kernel TLS on any socket

`rssocket::ktls` moves the TLS 1.3 record layer of a TCP connection into the Linux kernel (kTLS).
Your own TLS library does the handshake. You then give the traffic keys of each direction to the
kernel, and the kernel, or a network card with TLS offload, seals and opens each record. The calls
work on a TCP socket that you own: a `std` socket, a Tokio socket, or a socket of your own event
loop. Each call is one system call with no wait, and none needs a runtime. A stream of rsasync has
[calls of its own](tcp.md#kernel-tls).

The crate is in development, and these calls are not in a published release yet.

## Before you start

- **The `ktls` feature.** It is off by default. With kTLS, the kernel seals your records, so the
  feature graph of your build shows whether a build uses it. Add
  `rssocket = { ..., features = ["ktls"] }`.
- **Linux on x86_64 or aarch64**, with glibc or musl. On other targets the module does not exist.
- **The `tls` module of the kernel.** A process with no privilege cannot load it. Load it at boot,
  for example with a file in `/etc/modules-load.d/` that contains the line `tls`. Without it, each
  call gives `Refused::NoModule`, and the socket stays plain.
- **One of three suites**: `TLS_AES_128_GCM_SHA256`, `TLS_AES_256_GCM_SHA384`, or
  `TLS_CHACHA20_POLY1305_SHA256`, the TLS 1.3 suites of rustls.

## Use kernel TLS on a connection

1. At startup, call `probe()`. It gives the suites and directions that the kernel takes, and
   whether it takes a key update on each direction. An older kernel takes no key update.
2. Use kTLS on a direction only where the kernel takes its suite and its key update. Else a
   KeyUpdate from the peer ends the connection. Keep such a direction with your own record layer.
3. After the handshake, call `install(socket, Direction::Send, &keys, sequence)` before the first
   record that the kernel must seal. `sequence` is the sequence number of that record.
4. Call `install(socket, Direction::Receive, &keys, sequence)` at a record boundary: after the last
   record that you opened yourself, before the kernel reads the next one.
5. Send and receive. A plain write sends application data. `send` and `recv` carry the content
   type, so an alert or a KeyUpdate is a record of its own.
6. For a key update of the send direction, send the KeyUpdate record with `send`, then install the
   next keys with a sequence number of 0. When `recv` gives `Refused::KeyExpired`, the peer sent a
   KeyUpdate: install the next receive keys with a sequence number of 0, and receive again.

`install` copies the keys into the kernel and clears its own copy before it returns. `Keys` stays
with you, so you can keep a refused direction with your own record layer. Its `Debug` output names
the suite and never a key.

Two connected sockets of one process, each with the keys of the other, exchange a record:

<!-- The same text as the doctest of `rssocket::ktls`. Edit both. -->
```rust
use std::io::Write as _;
use std::mem::MaybeUninit;
use std::net::{TcpListener, TcpStream};
use std::os::fd::AsFd;

use rssocket::ktls::{ContentType, Direction, Keys, install, probe, recv};

let support = probe()?;
let listener = TcpListener::bind("127.0.0.1:0")?;
let mut client = TcpStream::connect(listener.local_addr()?)?;
let (server, _) = listener.accept()?;

// The keys and the IV of the client's traffic, from the key schedule of the handshake, and the
// sequence number of the first record that the kernel seals.
let keys = Keys::Aes128Gcm { key: [0x11; 16], iv: [0x22; 12] };
if !support.suite(keys.suite()).send || !support.suite(keys.suite()).receive {
    return Ok(()); // This kernel keeps the suite with the caller's own record layer.
}
install(client.as_fd(), Direction::Send, &keys, 0)?;
install(server.as_fd(), Direction::Receive, &keys, 0)?;

// A plain write sends application data. A peek waits until the kernel opens the record.
client.write_all(b"hello")?;
server.peek(&mut [0])?;
let mut buffer = [MaybeUninit::uninit(); 64];
let (bytes, content_type) = recv(server.as_fd(), &mut buffer)?.expect("the stream is open");
assert_eq!((&*bytes, content_type), (&b"hello"[..], ContentType::APPLICATION_DATA));
```

With Tokio, call `send` and `recv` in `TcpStream::try_io`, as the
[datagram calls](datagram-io.md#use-it-with-tokio) do.

## Calls

Each call takes a `BorrowedFd` of a connected TCP socket.

| Call | What it does |
| --- | --- |
| `install(socket, direction, &keys, sequence)` | Installs the record layer of `direction` with `keys` and the sequence number of the next record. The first install on a socket also installs the `tls` upper-layer protocol. On a direction that has keys, it installs the next keys of a key update |
| `installed(socket, direction)` | Tells whether `direction` has keys in the kernel |
| `send(socket, content_type, bytes)` | Sends `bytes` as records of `content_type`, with no wait. Gives the number of bytes that the kernel took: send the rest again with the same type. The kernel seals records of at most 16 KiB. First send each earlier byte whole (see [Limits](#limits)) |
| `recv(socket, &mut buffer)` | Receives the bytes of one record, or of several records of one type, with no wait. Gives them with their `ContentType`, or `None` at the end of the stream. An empty record gives no byte and does not end the stream, but a plain read can give 0 for it. `buffer` needs no initialized byte |
| `probe()` | Installs kTLS on new loopback connections of this process, and gives a `Support`: the directions of each suite, and of the key update |
| `sessions()` | Gives the kTLS sessions of the network namespace that run now, in software and in a device, from `/proc/net/tls_stat` |

`Keys` has one variant for each suite: `Aes128Gcm`, `Aes256Gcm`, and `ChaCha20Poly1305`, each with
its `key` and its 12-byte `iv`, as RFC 8446, section 7.3, derives them. `ContentType` has the
constants `ALERT` (21), `HANDSHAKE` (22), and `APPLICATION_DATA` (23).

## Refusals

A refusal is the payload of the `io::Error`: `Refused::of(&error)` gives it, also for the raw
`EKEYEXPIRED` of a plain read. A refused install leaves the direction as it was.

| `Refused` | Cause | What to do |
| --- | --- | --- |
| `NoModule` | The kernel has no `tls` module | Load it at boot. Until then, keep each direction with your own record layer |
| `Suite` | The kernel does not take this suite on this direction | Keep the direction with your own record layer |
| `NoKeyUpdate` | The direction has keys, and the kernel takes no key update on it | `probe` reports this before a connection starts. On such a kernel, keep the direction with your own record layer |
| `KeyExpired` | The peer sent a KeyUpdate, and the receive waits for its next keys | Install the next receive keys with a sequence number of 0, and receive again |

`recv` also gives `InvalidData` when the receive direction has no kTLS, and the raw OS error
`EBADMSG` (74) for a record that does not open. The connection cannot continue after it: close
it.

## Limits

- The crate does no handshake and no key schedule. Your TLS library, for example rustls with its
  `KernelConnection`, gives the keys, the IV, and the sequence number of each direction.
- There is no CCM suite: rustls never negotiates one.
- Linux takes a key update from 6.14.
- A write with `MSG_MORE`, or a `sendfile` that ended short, leaves a record open. When the socket has
  no room, `send` can then add its bytes to that record, as application data. Linux 6.18, 6.12.58,
  6.6.117, and 6.1.158 correct this.
- On 2026-12-14 the calls passed on AWS EC2 hosts with Ubuntu 26.04 (Linux 7.0) and Debian 12
  (Linux 6.1), each on x86_64 and aarch64, with glibc and musl. On each host, every record of
  each content type crossed in each direction for each suite that `probe` reported, rscrypto
  opened and sealed each record, and each key update gave the result that `probe` reported. A host
  with no `tls` module refused each call and kept the socket plain.
- No result names the network card of one connection. `sessions()` counts the device sessions of
  the namespace. No evidence host has a network card with TLS offload, so no offload is claimed.
