# The IOCP and IoRing backends

On Windows, the driver runs on an I/O completion port (IOCP). Where the system has an I/O ring
(IoRing) of version 3 or later, the reads, writes, and syncs of files run on the ring, and all else
stays on the port. TCP, UDP, files, and IPC streams have the same API and the same ownership rules
as on io_uring and epoll: the terminal event of an operation releases its buffer and its charge, and
a dropped or forgotten future ends only the interest. This page tells how each TCP, UDP, file, and
IPC stream operation runs, when the port skips a packet, which file operations run on your
blocking service, and what differs from Linux.

## Select the backend

The driver has two backends on Windows x86_64 and ARM64.

| `Config` | The system has IoRing version 3 or later | The system has no such ring |
| --- | --- | --- |
| `Config::new()`, the permissive selection | `Backend::IoRing` | `Backend::Iocp`, and `report().fallback()` gives the `HRESULT` of the refusal |
| `Config::new().backend(Backend::IoRing)` | `Backend::IoRing` | `Driver::new` gives `Error::Refused` with that `HRESULT`, and no driver exists |
| `Config::new().backend(Backend::Iocp)` | `Backend::Iocp` | `Backend::Iocp` |

`Backend::IoRing` differs from `Backend::Iocp` only in its files ([IoRing files](#ioring-files)).
Require `Backend::Iocp` to run each file operation on the port also on a system with a ring, for
example to measure one against the other. `Config::new().backend(Backend::IoUring)`,
`Backend::Epoll`, or `Backend::Kqueue` makes `Driver::new` refuse with `Error::Refused`, with the
kind `Unsupported`. A feature of `Config::require` is a feature of io_uring, so a Windows driver
with a required feature refuses with `Error::Unsupported`.

```rust
use rsasync::driver::{Backend, Config, Driver};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let driver = Driver::new(Config::new())?;
    let report = driver.report();
    if report.backend() == Backend::Iocp {
        // No IoRing of version 3: the files run on the port.
        println!(
            "IoRing refused with {:?}",
            report.fallback().map(|error| format!("{error:#010X}"))
        );
    }
    Ok(())
}
```

## Registered I/O

Windows Registered I/O (RIO) is an opt-in socket path for a [driver that you drive](driver-only.md).
Use it for a TCP connection that you open or for UDP with a destination address per datagram.
Use ordinary sockets for accepts, control messages, segmentation, selected buffers, vectored sends and batches.
They keep the existing IOCP path. The file backend does not change.

1. Call `driver.register_socket_pool(&budget, slots, bytes)` once on each driver.
   Both counts are `NonZeroU32`. The budget covers descriptors and the pool. Each slot rounds up to 4 KiB.
   A refusal gives `Error::Refused` with the system error. Keep using ordinary sockets on that driver.
2. Check `driver.report().route(Call::RegisteredSocket)` for `Route::Registered`.
   `Call::Socket` reports `Route::Port` for ordinary sockets.
3. Call `driver.connect_registered(address, options)` for TCP or `driver.bind_registered_udp(address, options)` for UDP.
   Drive the operation as for [ordinary TCP](tcp.md#operations). The result contains a `Registered` socket.
4. Take a buffer with `driver.socket_buffer()`. If it returns `None`, wait for a slot to return.
   Use `socket.recv(&mut driver, buffer)` or `socket.recv_from(&mut driver, buffer)`.
   For a send, use `socket.send(&mut driver, lease)` or `socket.send_to(&mut driver, datagram)`.
   Give each datagram a destination. A receive needs free space. A send needs a nonempty lease from this pool.
   Drop all other views and writable parts of the slot before a send.
   If you make a view from a temporary lease, finish that statement before the send.
   `Reason::Buffers` returns your input so you can correct it.
5. Use `let (mut reader, mut writer) = socket.split()` to run a receive and a send together.
   Post the receive and turn the driver before you send. UDP can lose a reply if no receive waits.
6. Call `socket.close(&mut driver)` and drive its result. Call `driver.teardown()` to end the driver.

Each socket gets one request queue on first use. A refusal gives `Reason::Register` and returns your input.
The first use can fail when the driver has more active registered sockets than pool slots.
A driver turn reads ready entries directly. Before it waits, the driver asks the completion port to wake it.
Only the entry for that request ends the use of its buffer.
Winsock cannot cancel one RIO request. A receive can still take bytes after you drop its future.
Close ends the socket and waits for each outstanding entry. A forgotten future cannot release the slot early.

Run `cargo run --locked --release -p probe -- rio` on Windows to compare both paths on loopback.
It checks each numbered echo and reports the mean send and receive times in nanoseconds per batch.
Receive time includes submission and the wait after the send completes.
On Windows Server 2025 x64 loopback, RIO reduced median exchange time by 6.6% for TCP and 12.8% for UDP.
The TCP send alone took 4.7% longer. This test had one exchange in flight.
Measure your workload before you select RIO.

## How each operation runs

| Operation | On IOCP |
| --- | --- |
| Bind and listen | System calls on the thread of the driver (`Route::SystemCall`). A listener does not set `SO_REUSEADDR`, which on Windows lets another socket take a bound port |
| Accept | One `AcceptEx` with a socket that the driver makes. The accepted socket then takes the state of its listener (`SO_UPDATE_ACCEPT_CONTEXT`) |
| Connect | One `ConnectEx`, after a bind of the new socket to the wildcard address of its family |
| Receive into your buffer | One overlapped `WSARecv` |
| Receive into a selected buffer (`Driver::provide`) | A receive of zero bytes, which waits for data and holds no buffer. When data comes, one nonblocking `WSARecv` reads into a free slot of the pool |
| Send and vectored send | One overlapped `WSASend` of the lease, or of the `WSABUF` array of the regions |
| Half-close | One `shutdown` with `SD_SEND`, which ends at its return |
| Close | The driver cancels each operation of the socket that runs with `CancelIoEx`, waits for each terminal event, and then closes the socket |

The driver makes each socket itself, overlapped and with no inheritance
(`WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT`), and it associates each socket with its port
when it takes it. A socket stays associated with that port until its close. When the association
fails, the operation gives `OutOfMemory`, as with no free resource slot, and an accepted connection
stays with its listener for the next accept.

## The terminal event

Before each overlapped call, the driver sets the NT status of the `OVERLAPPED` to
`STATUS_PENDING`. The Win32 return separates three cases, and the NT status decides the third:

| Return of the call | Terminal event |
| --- | --- |
| Pending (`WSA_IO_PENDING`) | The completion packet. After `CancelIoEx`, the `OVERLAPPED` and the buffer stay owned until that packet comes, whatever status it gives |
| Success at once | The completion packet, or on a socket that skips packets, the return |
| Failure at once, with a warning status such as `STATUS_BUFFER_OVERFLOW` | The completion packet, or on a socket that skips packets, the return. Win32 reports this warning as a failure (`WSAEMSGSIZE`), and its packet still comes. The I/O manager skips the packet of each status that is not an error, so a skipping socket gets none. This case has no run evidence: on Windows Server 2025, an overlapped receive of a datagram larger than its buffer returns pending, also when the datagram waits |
| Failure at once, with an error status (`NT_ERROR`), or with the status still `STATUS_PENDING` because the call did not reach the I/O manager | The return. No packet comes |

The driver never classifies a failed return as terminal by the Win32 result alone: a warning status
means that the kernel still writes the buffer and queues a packet.

## UDP

UDP runs on the port with the API of [UDP on the driver](udp.md), and the datagram calls and control
messages of [datagram I/O](datagram-io.md#windows):

| Operation | On IOCP |
| --- | --- |
| Bind (`Driver::bind_udp`) | System calls on the thread of the driver. `UdpOptions::gro` turns on coalesced receive (URO) with `UDP_RECV_MAX_COALESCED_SIZE` |
| One datagram, with its metadata and segment size (USO) | One overlapped `WSASendMsg` or `WSARecvMsg`, with the control messages of `rssocket` |
| Receive into a selected buffer | A receive of zero bytes with `MSG_PEEK`, which waits for a datagram and holds no buffer. When one waits, one nonblocking `WSARecvMsg` reads it into a free slot of the pool |
| Batches: `send_batch` and `recv_batch` | One call for each datagram, one at a time. A send that the stack refuses ends the batch, and the report counts the datagrams before it. A batch receive waits for its first datagram, and then takes only the datagrams that wait |

A datagram larger than its buffer fills the buffer, and the receive reports `truncated`. The stack
gives the warning status `STATUS_BUFFER_OVERFLOW` for it, which Win32 reports as the failure
`WSAEMSGSIZE`. The driver keeps the buffer until the terminal event of the receive and reports the
truncation, never an error. On Windows Server 2025, an overlapped receive of a datagram that waits
returns pending, on both forms of socket, so the receive ends at its packet, which carries the
warning. No run shows the immediate form of this warning.

The validation of USO and URO on a path is the [probe of datagram I/O](datagram-io.md#validate-segmentation-offload): send
its segments through the driver, give each received datagram to `Probe::observe`, and turn the
offload off when the verdict is `Verdict::Fallback`, which names the reason. Windows loopback keeps
the segment sizes and each datagram, so no run shows a fallback.

Windows refuses to send the CE codepoint (`WSAEINVAL`), and it has one IPv4 loopback address.

## Files

On `Backend::Iocp`, files run on the port with the API of [files on the driver](files.md). A read,
a write, and a hole punch are overlapped calls on the port (`Route::Port` for `Call::FileData` and
`Call::PunchHole`). Windows has no overlapped form of the other file calls, so each one runs as a
job of the [blocking service](blocking-service.md) that `Driver::use_blocking` gives
(`Route::BlockingService` for `Call::SyncFile`, `Call::File`, and `Call::SetFileLen`). With no
service, such a call refuses with `Reason::Blocking`. On `Backend::IoRing`, the reads, the writes,
and the syncs are entries of the ring instead ([IoRing files](#ioring-files)). Give the driver a
service before the first open, on both backends:

```rust
use core::num::NonZeroU64;

use rsasync::blocking::{self, Service};
use rsasync::capacity::Budget;
use rsasync::driver::{Config, Driver};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut driver = Driver::new(Config::new())?;
    let budget = Budget::new(NonZeroU64::new(16 << 20).unwrap());
    let service = Service::new(&budget, blocking::Config::new())?;
    driver.use_blocking(service.submitter());
    Ok(())
}
```

| Operation | On IOCP |
| --- | --- |
| Open and directory open | A job: one `CreateFileW` with `FILE_FLAG_OVERLAPPED`, which lets other handles read, write, rename, and delete the file. A file with writes gets a second handle of the same file with `FILE_FLAG_WRITE_THROUGH` (`ReOpenFile`), for the durable writes. A directory open uses `FILE_FLAG_BACKUP_SEMANTICS` and asks for read and write access, because the flush of the directory needs write access. When the system denies write access (`ERROR_ACCESS_DENIED`), the open takes read access only, and the sync of the directory then gives `PermissionDenied`. Each other error is the error of the open. On `Backend::Iocp`, the driver associates each handle with its port |
| Read and write | One overlapped `ReadFile` or `WriteFile` at the offset of the `OVERLAPPED`. A read at or after the end of the file gives 0 |
| Durable write (`WriteMode::DataSync`) | One overlapped `WriteFile` on the write-through handle |
| Vectored read and write | One overlapped call for each region, in order: the next region starts at the packet of the one before it. A short or failed region ends the operation, with the bytes before it |
| Length and its change | A job: `GetFileInformationByHandleEx` with `FileStandardInfo`, and `SetFileInformationByHandle` with `FileEndOfFileInfo` |
| Preallocation | A job: `FileAllocationInfo`, and `FileEndOfFileInfo` for `Length::Extend`. It runs alone on its file (see [Length and space](files.md#length-and-space)) |
| Hole punch | Two overlapped `DeviceIoControl` calls: `FSCTL_SET_SPARSE`, then `FSCTL_SET_ZERO_DATA` |
| Sync | A job: `FlushFileBuffers` |
| Directory sync | A job: `FlushFileBuffers` of the directory, only on NTFS (`GetVolumeInformationByHandleW`). On each other file system, such as ReFS or exFAT, it gives `Unsupported` with no flush (see [Durability](files.md#durability)) |
| Rename and unlink | A job: `MoveFileExW` with `MOVEFILE_REPLACE_EXISTING`, and `DeleteFileW` |
| NVMe report (`Driver::nvme_path`) | A job that reads the driver of each disk of the volume of the file (see [Native NVMe](#native-nvme)) |
| Close | `CloseHandle` of each handle of the file, on the thread of the driver, after each operation of the file ended |

A file never skips packets: each job owns a duplicate of the file handle, so that it never names a
handle that the driver closed, and the port skips packets only on a handle that is never
duplicated. So each overlapped file call that does not fail at once ends at its packet, and the file
cases pass the same on both forms of the suites. A transfer moves at most `i32::MAX` bytes in one
operation, and the rest stays for the next one, as on Linux.

### IoRing files

On `Backend::IoRing`, the driver keeps one I/O ring beside its port, and no file is on the port:
the ring refuses a read or a write of a file on a port with `E_INVALIDARG` (`0x80070057`). Sockets
and IPC streams stay on the port, as on `Backend::Iocp`.

| Operation | On IoRing |
| --- | --- |
| Read and write | One entry of the ring (`BuildIoRingReadFile`, `BuildIoRingWriteFile`) at the offset of the operation. Its completion queue entry ends it and gives its count of bytes. A read at or after the end of the file gives 0 |
| Durable write (`WriteMode::DataSync`) | One write entry on the write-through handle. The ring refuses its own write-through flag on a handle that the cache holds (`ERROR_NOT_SUPPORTED_WITH_CACHED_HANDLE`), so the driver keeps the write-through handle |
| Vectored read and write | One entry for each region, in order: the next region starts at the completion queue entry of the one before it |
| Sync | One flush entry with `FILE_FLUSH_DEFAULT` for each `SyncMode`, which the SDK header `winbase.h` defines as "same as WIN32 FlushFileBuffers(); Flushes data, metadata, AND sends a SYNC command to the hardware" (`Route::Ring` for `Call::SyncFile`) |
| Hole punch | A job: `FSCTL_SET_SPARSE`, then `FSCTL_SET_ZERO_DATA`, each an overlapped `DeviceIoControl` on a handle that no port holds, which the job waits for on its own event (`Route::BlockingService` for `Call::PunchHole`) |
| Each other file call | A job, as on `Backend::Iocp` |
| Cancel | One cancel entry (`BuildIoRingCancelRequest`). The operation still ends at its own completion queue entry, with `ERROR_OPERATION_ABORTED` (995) when the cancel stopped it, and the driver keeps its buffer until then |

The kernel signals an event when the completion queue of the ring goes from empty to not empty. A
wait completion packet turns that signal into one packet on the port, so the one port wait of the
driver also wakes for the ring, with no thread. At that packet, the driver takes each entry of the
completion queue before it waits again. The completion queue has an entry for each operation that
the driver can have in flight, so it never fills.

The probe runs at `Driver::new`, and it reads facts of the system, never its version. It takes the
functions of the ring from `kernel32.dll` at run time, so a program still loads on a system with no
ring. Each step that fails gives the `HRESULT` of `report().fallback()`:

| Step | Refusal |
| --- | --- |
| The functions of the ring and of the wait completion packet exist | `0x8007007F` (`ERROR_PROC_NOT_FOUND`): no IoRing, as before Windows build 22000 |
| `QueryIoRingCapabilities` gives a kernel ring with a completion event | `0x80070032` (`ERROR_NOT_SUPPORTED`) for a ring that the system emulates in user mode, or one with no completion event |
| `CreateIoRing` makes a ring of version 3 | `0x80460003` (`IORING_E_VERSION_NOT_SUPPORTED`) on a system with only version 1 or 2, which have no write or flush |
| `IsIoRingOpSupported` gives the read, the write, the flush, and the cancel | `0x80070032` |
| The completion event and the wait completion packet start | The `HRESULT` of the call |

The probed versions:

| System | IoRing | Files |
| --- | --- | --- |
| Windows Server 2025, build 10.0.26100.33822 | Version 4 at most, with each operation of the probe | Reads, writes, and syncs on the ring; the rest as on IOCP |
| Windows 11 Enterprise ARM64, build 10.0.26300.9974 | Version 4 at most. The driver opens version 3 | The native tests use the ring for file I/O |

A close of the ring ends no operation: the kernel still writes the buffer of an operation after the
close. So the drop of a driver closes its ring only when no operation of the ring runs, and else
leaks the ring, as it leaks the buffers of such an operation. `Driver::teardown` cancels each
operation and waits for each completion queue entry first.

### Native NVMe

`Driver::nvme_path(&file)` gives `NvmePath::Native` when the native NVMe path of Windows Server
2025 serves each disk of the volume of the file, and `NvmePath::Other` when another driver serves a
disk, or when the volume has no local disk. A job reads the driver service of the device node of
each disk (`nvmedisk` for the native path, `disk` for the disk class driver over the SCSI
translation of the port driver). It never infers the path from the version of the system. When
the allocator refuses the list of the devices, the report gives `OutOfMemory`.

## IPC streams

An IPC stream is a byte-mode named pipe, with the API of
[IPC streams on the driver](ipc-streams.md#windows). The bind (`CreateNamedPipeW`) and the
connect (`CreateFileW`) are calls on the thread of the driver, which end at once. An accept is one
overlapped `ConnectNamedPipe` on the instance of the listener, and a receive, a send, and a
vectored send are overlapped `ReadFile` and `WriteFile` calls, as for a file: a vectored send is one
call for each region, in order. A pipe never skips packets, as a file does not. A cancel of a
waiting accept, for example at the close of its listener, is `CancelIoEx`, and the instance stays
owned until the packet of the accept. A read after the close of the other end gives the end of the
stream (`ERROR_BROKEN_PIPE`), and a write that moved bytes before it failed gives their count.

## Pipe ends, children, and console events

- A [pipe end](pipes.md#backends) is a handle of a pipe that is open for overlapped I/O. Its
  receives and sends are the overlapped calls of an IPC stream. An adoption refuses a handle with
  no overlapped I/O, such as an end of `std::io::pipe()`, with `Reason::Unsupported`.
- A [child](processes.md#wait-for-the-exit) has its process handle on the port: a wait
  completion packet takes one packet at its exit, and no thread waits. Its piped standard streams
  are pipe ends. A kill is `TerminateProcess`, and a tree is a Job Object that the child joins at
  its creation ([A tree on Windows](processes.md#a-tree-on-windows)).
- A [signal stream](signals.md) takes a console control event. The console control handler posts
  a wake packet to the port of the home of each stream of the event.

## Skip-on-success

A socket skips the packet of a call that ends at once (`FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`) only
when both checks pass:

- Its provider gives handles of the installable file system (`XP1_IFS_HANDLES` in
  `SO_PROTOCOL_INFOW`).
- No layered provider is above the base provider: `SIO_BASE_HANDLE` gives the same socket.

The rule needs one more fact: no other handle of the socket exists. The driver makes each socket
itself with no inheritance, and no API of the driver duplicates a socket or adopts one, so this
holds for each socket of the driver. A socket that fails a check gets a packet for each call, and the
driver ends each call at its packet. Both forms pass the same suites. Under
[controlled delivery](controlled-delivery.md), no socket skips, so each completion comes through the
port.

## Drive it

`turn`, `wait`, and `teardown` work as on Linux ([driver-only use](driver-only.md)). Each turn
removes up to 128 packets from the port with no wait. A wait blocks in
`GetQueuedCompletionStatusEx`, and a wake from another thread (`WakeHandle::wake`) posts a packet
that ends it. At most one wake packet waits in the port.

The turn checks the results of file and spawn jobs after it takes the packets.
If a submission takes a wake between a turn and a wait, the wait returns without blocking.
Check the work of other threads after each turn, before you wait.

## Local workers

The [runtime](runtime.md) gives each local worker, and each call of `block_on`, a driver with its own
port. The types of `rsasync::local` run their TCP, UDP, file, and IPC stream operations on the port
of their worker, and a wake of a local task from another thread posts the wake packet of that port.
A socket stays associated with one port, so a local stream goes to another worker only through
`into_fd` and `adopt` ([Give a connection to another worker](tcp.md#give-a-connection-to-another-worker)).
Windows has no reuse-port group, so this is how the connections of one listener reach each worker.
The runtime binds no worker to a CPU on Windows ([Placement](runtime.md#placement-on-macos-and-windows)).

## Movable workers

Each movable worker has a port of its own, as each local worker has. The TCP and UDP types of
`rsasync::movable` move with their task ([TCP from a movable task](tcp.md#use-tcp-from-a-movable-task)),
and a socket stays on one port for its life. Each operation runs at the driver of the worker that
starts it, which is its home:

- The first operation of a socket puts it on the port of its home. Each later operation at that
  worker runs as an operation of a local stream, with skip-on-success.
- An operation at another worker, after its task moved, names an event of its home in its
  `OVERLAPPED`. A call that ends at once, as a send usually does, ends at its return. After a call
  that waits returns, a wait completion packet gives the event to the port of the home, and its
  packet is the terminal event of the call. That costs one system call more, and on
  Windows Server 2025 it also adds latency, up to about 2 ms at p99 with 10,000 connections.
- If the system refuses that wait completion packet, the home keeps the call and looks at its
  event at each turn. The call then ends at its event with its exact result, and a send that runs
  keeps its connection. While such a call runs, each wait of the port ends after at most 1 ms.
- No packet of an operation reaches the port of another worker, so a worker that ends leaves no
  operation of another worker without its terminal event.

In a loopback echo on an AWS EC2 c8i.4xlarge with Windows Server 2025, at 1,000 connections and
100,000 requests each second on 4 workers, local tasks with movable streams used 20.5 µs of CPU
for each request, as local streams did, with a p99 of 75 µs against 73 µs. An event for each
operation had cost 24.0 µs and a p99 of 99 µs. The same echo from movable tasks used 28.8 µs, with
a p99 of 102 µs: the work of the pool, as on Linux.
- A cancel, a drop, or a close sends its request to the home, which calls `CancelIoEx` there. The
  cancel of a send that runs is the exception: see [Differences from Linux](#differences-from-linux).
- When a worker holds its thread in a long poll, another worker takes the packets of its port, as
  on the other backends ([A task that waits for a busy worker](scheduling.md#a-task-that-waits-for-a-busy-worker)).

A movable pipe end takes the same two paths. Its handle joins the port of the worker of its first
operation, and an operation at another worker ends at the event of its slot. A movable child has
its exit wait at the worker that spawned or adopted it, and a kill runs at once on any worker. A
movable signal stream has its home at the worker that registered it.

A movable IPC listener holds the instances of its pipe that wait for a client. The stream of an
accept takes one instance, which joins the port of the worker of its first operation, as a pipe end
does.

A movable file or directory takes the routes of a file of the driver. On `Backend::Iocp`, its
handles join the port of the worker of its first read, write, or hole punch, and such a call at
another worker ends at the event of its slot, as for a pipe end. On `Backend::IoRing`, the file
joins no port, and the ring of each worker takes its handle. Each other call is a job of the
blocking service, with a duplicate of the handle. A preallocation runs alone on the file at each
home: it starts when each other operation of the file ended, and each later operation waits for it
at its worker, with no thread ([Use files from a movable task](files.md#use-files-from-a-movable-task)).

## Helper threads

The driver starts no thread, and `report().helper_threads()` gives 0. The file calls with no
overlapped form run on the threads of your blocking service: open, directory open, length
inspection and change, preallocation, sync, rename, unlink, and the NVMe report. On
`Backend::IoRing`, the sync is an entry of the ring, and the hole punch is a job too.

## Differences from Linux

- A send goes whole or fails. The stack takes each byte of a send while its send buffer has room, and
  with the default buffer it takes a send of 64 MiB at once, also when the peer does not read. A
  send ends with part of its bytes only when the connection fails, for example at a reset: the
  packet then gives the count of the bytes that went, and the driver reports it as the progress of
  the send, as on Linux.
- `CancelIoEx` of a TCP send that runs in the kernel aborts the connection, and its packet gives no
  count of the bytes that went. So `cancel()` of such a send calls nothing in the kernel. The send
  ends at its packet with its exact count, and the stream stays usable. While the peer does not
  read and the send buffer has no room, for example with `send_buffer: Some(0)`, the cancel waits.
- To stop a send that runs at once, close the stream. The close cancels the send, which aborts
  the connection, and `Closed::sent()` gives `SendCount::Unknown`. A drop of the stream and the
  teardown of the driver abort such a send in the same way.
- A send that waits behind another send in the driver has not started, so its cancel gives the
  lease back with `ERROR_OPERATION_ABORTED`, and the direction stays usable.
- For a named pipe, check the exact count after a cancellation. The pipe stays usable.
  On Windows Server 2025 x86_64, a send that waited for the reader ended with
  `ERROR_OPERATION_ABORTED` and zero bytes sent. The ARM64 test checked the count against
  the bytes that the peer received.
- `TcpOptions::reuse_port` has no Windows option: a value gives the error `WSAENOPROTOOPT` (10042),
  and `Driver::options` gives `None`. Windows keeps the buffer sizes that you set, with no doubling.
- The driver has no `AsFd` on Windows: a port handle is not a handle that another reactor can wait
  on. Turn and wait the driver on its own thread.
- A cancelled operation gives `ERROR_OPERATION_ABORTED` (995), where Linux gives `ECANCELED`. A
  selecting receive of a stream with no free buffer waits for a returned one, as on Linux.

## Limits

- The driver, local workers and movable workers have run on Windows Server 2025 x86_64 and
  Windows 11 ARM64. See [Platform support](platform-support.md#windows) for the builds and operations.
- The ring registers no file handle and no buffer: each entry names its handle and its buffer.
