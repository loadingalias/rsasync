# Pipes on the driver

This page is the reference for pipe ends on the driver, `rsasync::driver::Driver`, on io_uring and
epoll on Linux, on kqueue on macOS, and on the completion port of Windows: how to give a pipe end to
the driver, each operation, and its result. A pipe end follows the stream
rules of [TCP on the driver](tcp.md): one operation for each direction, the rules for a dropped,
forgotten, or cancelled operation, and close. [Drive the I/O driver yourself](driver-only.md)
tells how to start, turn, and end the driver.

## Give a pipe end to the driver

`Driver::adopt_reader(fd)` takes the read end of a pipe or a FIFO and gives a `PipeReader`.
`Driver::adopt_writer(fd)` takes the write end and gives a `PipeWriter`. The descriptor is an
`OwnedFd`, for example from `std::io::pipe()`, or from the standard output of a child:
`OwnedFd::from(child.stdout.take().unwrap())`. On Windows, it is an `OwnedHandle` that is open for
overlapped I/O, for example `OwnedHandle::from(child.stdout.take().unwrap())` of a child of
`std::process::Command`. A child of the driver has its piped streams as pipe ends already (see
[Child processes on the driver](processes.md#standard-streams)).

The driver changes `O_NONBLOCK` of the open file description of the end, as
[Backends](#backends) tells. Another descriptor of the same open file description, for example a
duplicate, gets the same flag.

If adoption fails, call `Refused::reason()` to find the cause.
Call `Refused::into_inner()` to recover the same open descriptor or Windows handle.
The table lists the flags that can change.
Use [controlled delivery](controlled-delivery.md#control-calls) to check recovery from a registration failure on epoll, kqueue or IOCP.

| `Refused::reason()` | Cause |
| --- | --- |
| `Reason::NotPipe` | The descriptor is not a pipe or a FIFO, for example a socket |
| `Reason::Direction` | A write end to `adopt_reader`, or a read end to `adopt_writer`. On Windows, a handle with no read access, or no write access |
| `Reason::Unsupported` | On Windows, a handle with no overlapped I/O, for example an end of `std::io::pipe()` (`CreatePipe`): each read or write of it would stop the thread of the driver. Open the pipe with `FILE_FLAG_OVERLAPPED`, or take the ends of a child of `std::process::Command` |
| `Reason::Resources` | Each resource slot of the driver is in use (`Config::resources`) |
| `Reason::Register` | On epoll, epoll did not take the descriptor, for example at the limit of `fs.epoll.max_user_watches`. On kqueue, kqueue refused the registration, for example with no kernel memory. On Windows, the port did not take the handle. The descriptor has `O_NONBLOCK` then on epoll and kqueue |

## Operations

Each operation gives an `Operation` future. Turn the driver until the future is ready. The outer
`Result` of the output is `Err(Ended)` only if the driver ended first.

| Call | Borrows | Output | Refusal |
| --- | --- | --- | --- |
| `Driver::recv(&mut reader, backing)` | The reader | `(io::Result<usize>, Backing)`: the count, and the buffer with the bytes. A count of 0 is the end of the stream | `Refused<Backing>`, with the buffer |
| `Driver::recv_selected(&mut reader)` | The reader | `io::Result<Backing>`: the buffer that the kernel selected from the pool of `Driver::provide`, with the bytes | `Refused<()>`, also with `Reason::Buffers` when the driver has no pool |
| `Driver::send(&mut writer, lease)` | The writer | `(io::Result<usize>, Lease)`: the count, and the lease | `Refused<Lease>`, with the lease |
| `Driver::send_all(&mut writer, lease)` | The writer | `(io::Result<usize>, Lease)`: the length of the lease, and the lease. See [Send each byte](tcp.md#send-each-byte) | `Refused<Lease>`, with the lease |
| `Driver::send_vectored(&mut writer, regions)` | The writer | `(io::Result<usize>, Regions)`: the count across the regions, and the regions | `Refused<Regions>`, with the regions |
| `Driver::shutdown_write(&mut writer)` | Nothing | None: a pipe has no half-close | `Refused<()>` with `Reason::Unsupported`, at once. Close the writer instead |
| `Driver::close_reader(reader)` | Takes the reader | `Closed` | `Refused<PipeReader>`, with the reader |
| `Driver::close_writer(writer)` | Takes the writer | `Closed`, with the progress that dropped sends owe | `Refused<PipeWriter>`, with the writer |

A receive on an idle reader waits for data. A selecting receive holds no buffer while it waits:
the kernel takes a buffer from the pool only when the data comes.

A send of more bytes than the pipe has room for depends on the backend (see [Backends](#backends)).
Each count is exact.

This example sends through a pipe, closes the writer, and receives until the end of the stream.
It runs on Linux and macOS: on Windows, `std::io::pipe()` gives ends
with no overlapped I/O, which the driver refuses.

```rust
use std::os::fd::OwnedFd;

use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::driver::{Config, Driver};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut driver = Driver::new(Config::new())?;
    let (read, write) = std::io::pipe()?;
    let mut reader = driver.adopt_reader(OwnedFd::from(read))?;
    let mut writer = driver.adopt_writer(OwnedFd::from(write))?;

    let send = driver.send(&mut writer, Lease::from(b"hello".to_vec()))?;
    let (sent, _lease) = driver.block_on(send)??;
    assert_eq!(sent?, 5);
    let close = driver.close_writer(writer)?;
    driver.block_on(close)??;

    let receive = driver.recv(&mut reader, Backing::from(Vec::with_capacity(64)))?;
    let (received, buffer) = driver.block_on(receive)??;
    assert_eq!((received?, buffer.bytes()), (5, &b"hello"[..]));
    let receive = driver.recv(&mut reader, Backing::from(Vec::with_capacity(64)))?;
    let (end, _buffer) = driver.block_on(receive)??;
    assert_eq!(end?, 0, "the end of the stream");
    Ok(())
}
```

## Backends

| Backend | Reads and writes | `O_NONBLOCK` of the end | A send of more bytes than the pipe has room for |
| --- | --- | --- | --- |
| io_uring, `Route::Ring` for `Call::PipeData` (Linux 7.0) | A read, a write, or a vectored write entry of the ring, which waits with a poll of the kernel | Cleared, because a nonblocking read or write ends at once instead of waiting | It ends with the count of the bytes that fit |
| io_uring, `Route::Poll` for `Call::PipeData` (Linux 6.1) | A poll entry of the ring, and when the end is ready, the read, write, or vectored write entry, which the kernel runs at once. A call that finds the end not ready polls again | Set, at the adoption | It ends with the count of the bytes that fit |
| [epoll](epoll.md) | One nonblocking `read`, `write`, or `writev` on the thread of the driver, when epoll reports the end ready | Set, at the adoption | It ends with the count of the bytes that fit |
| [kqueue](kqueue.md), on macOS | One nonblocking `read`, `write`, or `writev` on the thread of the driver, when kqueue reports the end ready (`EVFILT_READ` or `EVFILT_WRITE`) | Set, at the adoption | It ends with the count of the bytes that fit |
| [IOCP](iocp.md) and IoRing, on Windows, `Route::Port` for `Call::PipeData` | One overlapped `ReadFile` or `WriteFile` on the handle, which the port holds, as for a [named pipe](ipc-streams.md): its packet ends it. A vectored write is one call for each region, in order | No flag: the handle must be open for overlapped I/O | It waits until the reader takes the bytes, and gives each byte |

No receive or send that waits holds a thread, on each backend. On Linux 6.1, the ring waits for
a pipe that blocks with a poll, but then it runs the read or the write on a kernel worker thread
(`iou-wrk`). A write of more bytes than the pipe has room for holds that thread until the reader
takes the rest. So there the driver gives each pipe end `O_NONBLOCK` and waits with a poll in the
ring, and the call that follows ends at once. The driver finds the path at its start: a read of an empty pipe with `RWF_NOWAIT` ends with
`EAGAIN` where the ring waits with a poll of its own, and Linux 6.1 refuses the flag.
`report().route(Call::PipeData)` names the path (see [Capability report](capability-report.md#routes)).
A cancel ends a waiting receive or send at once on each path.

Linux tells a pipe or a FIFO by its capacity (`F_GETPIPE_SZ`), macOS by the type of its file
(`fstat`), and Windows by the type of its file (`GetFileType`), its access, and its mode of
synchronous I/O (`NtQueryInformationFile`).

## End of the stream and a closed reader

- The close of the writer, and of each other descriptor of the write end, is the end of the
  stream: the next receive after the last byte gives 0.
- A send after the reader closed gives an error of kind `io::ErrorKind::BrokenPipe` (`EPIPE`),
  where the process ignores `SIGPIPE`, as a Rust program does by default. Where the process does
  not ignore it, the signal ends the process. The driver changes no disposition (see
  [Signal streams](signals.md)). On Windows, the error is `ERROR_NO_DATA`, of the same kind.

## Dropped, forgotten, and cancelled operations

The rules of [TCP on the driver](tcp.md#dropped-forgotten-and-cancelled-operations) apply, with
one difference on Windows for a cancelled send:

- A dropped receive asks for a cancel. Bytes that it took go to the next receive, before it
  submits, in order.
- A dropped send still runs. A dropped send that fails or sends only part of its bytes fails the
  write direction, and the next send gives `WriteFailed` with the sent count.
- An explicit cancel gives the buffer back with its exact progress. On Windows, a pipe end is a
  named pipe, and the cancel of a send that waits for the reader ends at once: the send gives
  `ERROR_OPERATION_ABORTED` (995), no byte of it went, and the end stays usable (Windows Server
  2025 x86_64).

## Close

`Driver::close_reader` and `Driver::close_writer` cancel the operation that runs on the end, a
dropped send too, wait until it ends, and close the descriptor. A close does not wait for the other
end: it returns also when the other end neither reads nor writes. The `Closed` result of a writer
reports the progress that its dropped sends owe, for example `Some(0)` for a send that waited for
room in a full pipe.

## Use pipes from a task

A task of a [runtime](runtime.md) owner uses `rsasync::local::PipeReader` and
`rsasync::local::PipeWriter`. `PipeReader::adopt(fd)` and `PipeWriter::adopt(fd)` take a
pipe end, as `Driver::adopt_reader` and `Driver::adopt_writer` do. A local
[child](processes.md#use-child-processes-from-a-task) gives its piped standard streams as these
types. `recv`, `send`, `send_all`, `send_vectored`, and `close` have the meaning and the output of their
driver calls. The rules of [TCP from a task](tcp.md#use-tcp-from-a-task) apply. The types are not `Send`. A call refuses with `Reason::NoDriver` on a thread with no driver, and with `Reason::Resource` on another owner. A drop closes the resource, as `close` does, with no future. The drop of a write end is the end of the stream for its reader.

## Use pipes from a movable task

A movable task uses `rsasync::movable::PipeReader` and `rsasync::movable::PipeWriter`, on Linux,
macOS, and Windows. On Windows, a pipe end is an `OwnedHandle` that is open for overlapped I/O, as
for the driver. The types
are `Send`, so a pipe end moves with its task to each worker that polls it. `PipeReader::adopt(fd)`
and `PipeWriter::adopt(fd)` take a pipe end with the checks of `Driver::adopt_reader` and
`Driver::adopt_writer`. The pipe end owns its descriptor and takes no resource slot of a driver.
Its memory is charged to the budget of the runtime.

`recv`, `send`, `send_all`, `send_vectored`, and `close` have the meaning and the output of the local calls.
Each operation runs at the driver of the worker that starts it, which is its home until its end.
When another worker takes the task, the operation stays at its home, and its future gives the
result on the new worker. The next operation of the pipe end starts at the driver of its own
worker, after the earlier one ended, so the bytes keep their order. Each worker of one runtime has
the same backend, so `O_NONBLOCK` of the pipe end, as [Backends](#backends) gives it, holds on each
worker.

An adoption refuses with the reasons of the driver other than `Reason::Resources`, and also with
`Reason::Unsupported` when the flag of the descriptor does not change, `Reason::Budget` or
`Reason::Allocation` for the memory of the pipe end, and `Reason::NoDriver` on a thread with no
driver. Each refusal gives the descriptor back. A drop of a pipe end cancels its operation and
closes the descriptor when the operation ended. The drop of a write end is the end of the stream
for its reader.
