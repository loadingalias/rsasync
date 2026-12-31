# The kqueue backend

On macOS, the driver runs on kqueue. TCP, UDP, IPC streams, pipes, child processes, signal
streams, and files have the same API and the same ownership rules as on io_uring and epoll: the terminal event of an operation releases its buffer and
its charge, and a dropped or forgotten future ends only the interest. This page tells how each
operation runs on kqueue, what you give the driver, and what differs from Linux.

The [runtime](runtime.md) runs its local workers, its movable workers, and `block_on` on kqueue
too. Its local and movable I/O types call the operations of this page. macOS has no CPU binding:
see [Placement on macOS](runtime.md#placement-on-macos-and-windows).

The [iOS build](platform-support.md#ios) shares the kqueue driver and excludes runtime workers.
Only macOS has run evidence for the operations on this page.

## Select the backend

kqueue is the one backend of the driver on macOS on aarch64 (`aarch64-apple-darwin`).
`Config::new()` selects it, and `report().backend()` gives `Backend::Kqueue`.
`Config::new().backend(Backend::IoUring)`, `Backend::Epoll`, `Backend::Iocp`, or `Backend::IoRing` makes `Driver::new`
refuse with `Error::Refused`, with the kind `Unsupported`. A feature of `Config::require` is a
feature of io_uring, so a macOS driver with a required feature refuses with `Error::Unsupported`.

```rust
use rsasync::driver::{Backend, Config, Driver};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let driver = Driver::new(Config::new())?;
    assert_eq!(driver.report().backend(), Backend::Kqueue);
    Ok(())
}
```

## How each operation runs

The kqueue backend is the readiness poller of [the epoll backend](epoll.md), with kqueue in place
of epoll. Each operation runs as one nonblocking system call on the thread of the driver when
kqueue reports its socket ready. The [receives with no operation](epoll.md#how-each-operation-runs) are the same.

| Operations | On kqueue |
| --- | --- |
| TCP, [IPC streams](ipc-streams.md), and [pipes](pipes.md): accept, connect, receive, send, vectored send, half-close, close | One nonblocking call when the socket or the pipe end is ready. A send on a TCP or IPC stream is several calls ([Stream sends](#stream-sends)). A local bind and a local connect are system calls, ready at once. A receive into a selected buffer ([`Driver::provide`](driver-only.md)) takes its buffer only when its data comes. A send to a closed peer gives `EPIPE` and raises no `SIGPIPE` (`MSG_NOSIGNAL`) |
| UDP: one datagram, with its metadata and truncation | One nonblocking `sendmsg` or `recvmsg`, with the control messages of [datagram I/O](datagram-io.md) |
| UDP batches: `send_batch` and `recv_batch` | One `sendmsg` or `recvmsg` for each datagram, in order. A batch stops at the first datagram that the kernel does not take, and its report counts the datagrams before it |
| Bind and listen (`Call::Bind`, `Call::BindUdp`, and `Driver::bind_ipc`) | System calls on the thread of the driver (`Route::SystemCall`) |
| Files and directories (`Call::File`, `Call::SetFileLen`) | A job of your [blocking service](blocking-service.md), with positional calls, because kqueue cannot wait on a regular file (`Route::BlockingService`). See [Files](#files) |
| A [file that a stream sends](tcp.md#send-a-file) (`Call::SendFile`) | kqueue waits for room in the socket, then a job of your blocking service reads the file and sends the bytes (`Route::BlockingService`). See [Stream sends](#stream-sends) |
| Spawn of a [child](processes.md) | A job of your blocking service, as on Linux |
| The exit of a child (`Call::WaitChild`) | kqueue waits for the exit event of the process (`EVFILT_PROC` with `NOTE_EXIT`), then one nonblocking `waitid` (`Route::Poll`). A registration that finds no process is the exit event. When the status is not ready yet, a one-shot kqueue timer waits from 100 µs, doubling up to 10 ms, and the wait repeats each 10 ms until the status comes ([Wait for the exit](processes.md#wait-for-the-exit)) |
| [Signals](signals.md) | The handler writes the wake pipe of the home |

macOS has no flags of `socket` and `accept` for a close at `exec` and for no blocking. So the driver
sets `FD_CLOEXEC` and `O_NONBLOCK` with `fcntl` on each socket that it makes or accepts, after the
call. Another thread of your process that forks between the two calls can give the socket to its
child, as for the sockets of the standard library on macOS.

The terminal event of each socket operation is the return of its nonblocking call, and the terminal
event of a file operation is the return of its job. After that return, the kernel keeps no
reference to the buffer. A cancel finds no socket operation running: the operation waits for its
socket, and it ends at once with `ECANCELED`, or it already ended. A file job cannot be cancelled,
so its operation ends when the job returns.

## Stream sends

Each send on a TCP stream or an IPC stream runs in calls of at most 16 KiB. That is so for each
form of a send, on the driver, on a local stream, and on a movable stream, and for a write of a
[`TcpAdapter`](io-traits.md). The first send sets the send low-water mark of the socket
(`SO_SNDLOWAT`) to 16 KiB, or to the send buffer when it is smaller. macOS then takes each call whole
or not at all.

- The send ends with the bytes of the calls that the socket took. It ends at the first call that
  does not fit, after 8 MiB, or at its last byte, so its count is exact.
- When macOS refuses network memory (`ENOBUFS`, or `ENOMEM` of its memory accounting) before a byte
  went, the send waits. It runs again after at most 1 ms. The wait doubles up to 10 ms while macOS
  refuses. So a stream send on kqueue never gives `ENOBUFS`.
- A cancel or a close ends a waiting send, as for each operation.

The calls exist because macOS can refuse network memory after it took a part of a larger call, and
it then gives no count. A call of at most 16 KiB also keeps the send buffer full enough for macOS
to make the buffer of a TCP stream larger, as one large call does.

A [range of a file](tcp.md#send-a-file) goes in the same calls. Its job reads at most 16 KiB of the
file, sends them, and goes on until the socket has no more room. The driver does not use `sendfile`
of macOS. When macOS has no free network memory, that call waits in the kernel. After 5 s of such a
wait, macOS disconnects the sockets of the process that holds the most network memory, which can be
another process.

## UDP has no segmentation offload

macOS has no segmentation offload and no coalesced receive. A caller that checks each path with
`udp::Probe` learns it at the first step on macOS: the send of the probe gives
`udp::SendError::NoSegmentation` ([validate segmentation offload](datagram-io.md#validate-segmentation-offload)).
That is the check of each other system too. On the driver:

- `send_to` of a `Datagram` with a `segment_size` sends nothing, and its future gives
  `udp::SendError::NoSegmentation`.
- `send_batch` sends the datagrams before its first datagram with a segment size, and its report
  counts them. That datagram and the datagrams after it stay unsent. The next batch, which starts
  with that datagram, gives `NoSegmentation`. Send its contents as one datagram for each segment.
- `bind_udp` with `UdpOptions::gro` gives `Unsupported` (`ENOTSUP`), and the driver binds nothing.
  `Driver::set_gro` gives the same error when it turns the coalesced receive on.

The driver does not use the private batch calls `sendmsg_x` and `recvmsg_x` of
[datagram I/O](datagram-io.md#macos). A batch is one call for each datagram.

## Helper threads

The driver starts no thread, and `report().helper_threads()` gives 0. Each file operation runs on a
thread of the [blocking service](blocking-service.md) that you give with `Driver::use_blocking`, as
on [epoll](epoll.md#helper-threads), and you set the count of its threads
(`blocking::Config::threads`). With no service, a file operation refuses with `Reason::Blocking`
before it starts, so no file call blocks the thread of the driver. A full service also refuses with
`Reason::Blocking`, and the caller keeps its buffer.

```rust
use core::num::NonZeroU64;

use rsasync::blocking::{self, Service};
use rsasync::capacity::Budget;
use rsasync::driver::{Config, Driver};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let budget = Budget::new(NonZeroU64::new(16 << 20).unwrap());
    let service = Service::new(&budget, blocking::Config::new().threads(4).jobs(64))?;
    let mut driver = Driver::new(Config::new())?;
    driver.use_blocking(service.submitter());
    // Open, read, and write files on the driver here.
    driver.teardown()?;
    service.teardown();
    Ok(())
}
```

## Files

Use the same [file operations](files.md) on kqueue. Each call runs as one job of the blocking service.
The job holds a reference to the descriptor until the call ends. This saves a duplicate and a close per job.

| Operation | macOS call |
| --- | --- |
| `open_file`, `open_directory` | `openat`. `Cache::Direct` then turns the data cache of the file off (`F_NOCACHE`) |
| `read_at`, `read_vectored_at` | `pread`, `preadv` |
| `write_at`, `write_vectored_at` | `pwrite`, `pwritev`. The same job then calls `F_BARRIERFSYNC` for `WriteMode::Ordered` or `F_FULLFSYNC` for `WriteMode::DataSync` |
| `file_len`, `set_file_len` | `fstat`, `ftruncate` |
| `sync` | `F_BARRIERFSYNC` for `SyncMode::Ordered`. `F_FULLFSYNC` for `SyncMode::Data` and `SyncMode::All` |
| `sync_directory` | `F_FULLFSYNC` only on APFS and HFS+ (`fstatfs`) |
| `allocate` | `F_PREALLOCATE`, then `ftruncate` for `Length::Extend`. See [Preallocation](#preallocation) |
| `punch_hole` | `F_PUNCHHOLE`, and zeros in the partial blocks. See [Hole punching](#hole-punching) |
| `rename`, `unlink` | `renameat`, `unlinkat` |

A read or a write moves at most `INT_MAX` bytes in one call, because macOS refuses a larger count.
The count of the result then tells where to go on, as on Linux.

### Durability

Use `SyncMode::Data`, `SyncMode::All`, or `WriteMode::DataSync` when the contents must survive a power loss.
The driver uses `F_FULLFSYNC` to flush the device cache. A plain `fsync` leaves bytes in that cache.

Use `Ordered` only when a power loss can lose the last writes. The barrier keeps earlier writes
ahead of later writes on the media. A [shared flush](files.md#durability) uses the strongest mode
in the group. The driver reports `Durability::FullFsync` on macOS. If the file system lacks the
requested command, the operation gives `Unsupported`.

The sync of a directory makes its creates, renames, and unlinks durable only on a file system that
journals them: APFS and HFS+. Its job reads the type of the file system with `fstatfs`, and on each
other file system, such as exFAT or FAT32, it gives `Unsupported` with no sync. The tests run each
sync on APFS, HFS+, and exFAT disk images ([File systems](files.md#file-systems)).

### Direct I/O

macOS has no `O_DIRECT`. A `Cache::Direct` open turns the data cache of the file off with
`F_NOCACHE`, and `File::alignment` gives one page for the memory and the offset: 16 KiB on Apple
silicon. A read or write with less alignment refuses with `Reason::Alignment`, as on Linux.

### Preallocation

`F_PREALLOCATE` reserves blocks only after the physical end of the file. So `Driver::allocate`
reads the bytes that the file has allocated, and asks for the blocks from there to the end of the
range, all of them or none. No free space gives `StorageFull`. Then `Length::Extend` changes the
length with `ftruncate` when the range ends after it.

- A hole inside the file stays a hole: the job reserves no block for it, so a later write into the
  hole can still fail for space. On Linux, `fallocate` fills the hole.
- On HFS+ and exFAT, the last close of the file frees the blocks that a `Length::Keep`
  preallocation reserved after the end of the file. APFS keeps them.
- The preallocation and the length change are two calls. So an allocation with `Length::Extend`
  runs alone on its file: it starts when each other operation of the file ended, and each later
  operation of the file waits until it ends. Thus a write that ends after the range keeps each of
  its bytes. Another process that writes the file at the same time is outside that order, as for
  each `ftruncate`.

### Hole punching

`F_PUNCHHOLE` frees only whole blocks of the file system, with the block size of `fstatfs`
(4096 bytes on APFS). So `Driver::punch_hole` frees the whole blocks of the range, and then writes
zeros into the bytes of the range in its first and last block, before the end of the file. The
whole range reads as zeros, the bytes outside it stay, and the length stays, as on Linux. On HFS+,
exFAT, and FAT32, macOS has no hole punching: the operation gives `Unsupported` before it changes a
byte.

## Registrations

The driver registers both directions of a socket for edge-triggered events (`EV_CLEAR`).
It removes both filters before it releases the socket.
For a [pipe end](pipes.md#backends), the driver sets `O_NONBLOCK` and registers only the direction you use.
A reader uses `EVFILT_READ`. A writer uses `EVFILT_WRITE`. Closing the descriptor removes the filter.

A [child exit](processes.md#wait-for-the-exit) and each later status check use one-shot registrations.
The driver also uses one timer for refused stream sends. A file needs no registration.
If kqueue refuses a pipe end, adoption returns the end with `Reason::Register`.
If kqueue refuses an accepted connection, the accept returns `OutOfMemory`. The listener keeps the connection for the next accept.

## Drive it

`turn`, `wait`, and `teardown` work as in [driver-only use](driver-only.md).
Each turn calls `kevent64` with `KEVENT_FLAG_IMMEDIATE` to take ready events without a wait.
A zero timeout can suspend the thread on an empty queue. Each driver reserves 6 KiB for 128 events.

A completed service job or a returned buffer triggers a user event (`EVFILT_USER`).
The kernel clears this event when it delivers it. If the trigger fails, the driver uses its wake pipe.

A `WakeHandle`, a request from a future on another thread, and a [signal handler](signals.md) write the wake pipe.
The pipe lets the handler use the async-signal-safe `write` call. It costs two descriptors per driver.
The read end stays ready until the driver reads the bytes. A write ends a wait, and a turn drains the pipe.
Both ends stay open while a `WakeHandle` or a signal stream of the driver lives.
Thus a write after the driver drops raises no `SIGPIPE`.

Use `poll` or your own reactor to watch the wake descriptor (`driver.as_fd()`) for readability.
It is the driver's kqueue. Leave its registrations and events to the driver.

`Driver::wait_until` uses a one-shot timer on the clock of the deadline.
If a wake or an I/O event ends the wait early, the timer stays armed.
Use the same deadline to wait again. A different deadline or clock replaces the timer.

## Limits

- A hole inside a file stays a hole after a preallocation, and another process can write a file
  during an allocation with `Length::Extend` (see [Preallocation](#preallocation)).
- The backend has no zero-copy sends.
- The driver runs no feature probe on kqueue. The set in `report().probed()` is empty.
- The [Intel macOS build](platform-support.md#macos) links the driver. No test ran on an Intel Mac.
