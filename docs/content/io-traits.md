# Crates with the I/O traits of futures-io or Tokio

Many crates do their I/O through the traits of `futures-io` or of `tokio::io`, and need no more of a runtime.
`rsasync::adapter` gives these traits to a TCP stream or a file of a [local or a movable task](mixed-mode.md).
Such a crate then runs with no change.

An adapter gives the I/O traits only. It has no reactor, no timer, and no spawn, and it starts no runtime of Tokio.
A crate that calls `tokio::spawn`, `tokio::time`, or `tokio::net` does not work through an adapter.
For your own code, see [Port a Tokio application](tokio-port.md).
A UDP socket has no adapter, because a stream of bytes hides the limits of its datagrams. Use the [native UDP calls](udp.md).

In your own code, use the native calls of [TCP](tcp.md#use-tcp-from-a-task) and [files](files.md#use-files-from-a-task).
They take owned buffers, and the traits cost [copies](#copies).

## Enable the traits

| Feature | Traits | Dependencies |
| --- | --- | --- |
| `futures-io` | `futures_io::AsyncRead` and `futures_io::AsyncWrite` | `futures-io` |
| `tokio-io` | `tokio::io::AsyncRead` and `tokio::io::AsyncWrite` | `tokio` with no feature, so with no runtime, and `pin-project-lite` |

Both features are off by default. The adapters exist on the [Linux, macOS, and Windows targets](platform-support.md#native-operations) of the runtime.
[Add the crate](../../README.md#add-it-to-your-project) to your project. Then select the feature. This example also uses the helpers of Tokio:

```sh
cargo add rsasync --features tokio-io
cargo add tokio --no-default-features --features io-util
```

## Give a stream to a crate

`TcpAdapter::new(stream)` takes a stream of `rsasync::local` or of `rsasync::movable`. The adapter of a movable stream is `Send`.
In this example, the `split` and the `copy` of Tokio run in a movable task:

```rust
use rsasync::adapter::TcpAdapter;
use rsasync::driver::TcpOptions;
use rsasync::movable::{TcpListener, TcpStream};
use rsasync::runtime::Runtime;
use rsasync::task::spawn_movable;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, copy, split};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Runtime::builder().movable_workers(1).build()?;
    runtime.block_on(async {
        let mut listener = TcpListener::bind("127.0.0.1:0".parse()?, TcpOptions::default())?.await??;
        let connect = TcpStream::connect(listener.local_addr(), TcpOptions::default())?;
        let (server, _peer) = listener.accept()?.await??;
        let echo = spawn_movable(async move {
            let (mut read, mut write) = split(TcpAdapter::new(server));
            copy(&mut read, &mut write).await?;
            write.shutdown().await
        })?;

        let mut client = TcpAdapter::new(connect.await??);
        client.write_all(b"ping").await?;
        client.shutdown().await?;
        let mut echoed = Vec::new();
        client.read_to_end(&mut echoed).await?;
        assert_eq!(echoed, b"ping");
        echo.await??;
        Ok::<(), Box<dyn std::error::Error>>(())
    })??;
    Ok(())
}
```

`get_ref` gives the stream, for example to set its options. `into_inner` gives the stream back, with the received bytes that no read took.

## Close a TCP adapter

Flush or close an adapter before you drop it. The drop closes the stream, and the written bytes that the kernel does not have are lost.

- On Linux and macOS, a write gives its bytes to the socket at once while the socket has room.
- When the socket is full, and always on Windows, a write takes at most 64 KiB into memory of the adapter.
  The driver sends these bytes, also when the task makes no call. The next write waits until they went, or gives their error.
- A flush waits until the kernel has each written byte.
- A close, or `shutdown` in Tokio, flushes and ends the write side of the stream. The reads go on until the peer ends its side.

A read receives into one of the [receive buffers](runtime.md#start-a-runtime) of its worker, so a read that waits holds no buffer.
It gives at most one buffer, by default 4096 bytes. For large transfers, give the runtime larger buffers with `Builder::receive_buffers`.
With `receive_buffers(None)`, the driver refuses each read with `Reason::Buffers`.

## Read and write a file

`FileAdapter::new(file, offset)` starts at the file offset `offset`. Reads and writes share one offset, as in `std::fs::File`.

- A read takes at most 64 KiB from the file in one operation, and the next reads give the bytes that it took ahead.
- A write goes after the last byte that a read gave, or that an earlier write took. It gives its count before the file has the bytes.
  An error of the write comes from the next call, so flush after the last write.
- After an error, `into_inner` gives the file and the offset of the first byte that did not go to the file.
- A flush does not make the bytes durable. Flush, and then call `adapter.get_ref().sync(mode)` ([Durability](files.md#durability)).

A file that `Cache::Direct` opened refuses the operations of an adapter, because their buffers do not have the alignment of [direct I/O](files.md#direct-io).

## Wait for a descriptor of another crate

Some crates give you a descriptor and make the calls on it themselves, such as a netlink socket, a `timerfd`, or an
[`AF_XDP` socket](af-xdp.md). On Linux, Android, macOS, and iOS, `driver::Readiness` waits for one in a local or a movable task:

1. Set the descriptor to nonblocking.
2. Make one `Readiness::new(&descriptor)?`. It owns a duplicate of the descriptor.
3. Make the call of the crate. When it gives `WouldBlock`, wait with `readiness.readable()?.await??`. Then make the call again.

`writable` waits for room in the same way. A `Readiness` has one wait at a time, so make one for each direction that waits
at the same time. In [your own event loop](driver-only.md), wait with `driver.readable(&mut readiness)?`.

## Copies

The traits lend the memory of the caller for one call only, and the kernel can use the buffer of an operation for a longer time.
So an operation never gets the memory of the caller, and the adapter copies the bytes:

| Call | Copies of each byte |
| --- | --- |
| TCP read | 1. A read that takes only a part of a received buffer copies the rest one more time |
| TCP write on Linux and macOS | 0 while the socket has room, and 1 when it is full |
| TCP write on Windows | 1 |
| File read and file write | 1 |

`adapter.copied()` gives the bytes that the reads and the writes copied.
To avoid the second copy of a TCP read, let the crate read with a buffer at least as large as a receive buffer.

The budget of the runtime charges each buffer of an adapter until its operation ends, also when the adapter drops first.
See [errors](errors.md#io-trait-adapters) for a budget that refuses a buffer.
