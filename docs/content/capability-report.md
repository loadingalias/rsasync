# Capability report

`Driver::report()` gives a snapshot of the selected backend, kernel features, operation routes and worker settings.
Read the report again after you register incremental buffers or first use the wake descriptor.

## Read the report

```rust
use rsasync::driver::{Call, Config, Driver, Feature};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let driver = Driver::new(Config::new())?;
    let report = driver.report();
    println!("file length route: {:?}", report.route(Call::SetFileLen));
    println!("zero-copy send: {}", report.probed().contains(Feature::ZeroCopySend));
    println!("UDP receives: {:?}", report.datagram_receives());
    Ok(())
}
```

| Part | Method | What it gives |
| --- | --- | --- |
| Requested | `requested()` | The backend of `Config::backend`, or `None` for the permissive selection |
| Resolved | `backend()` | Linux uses io_uring or [epoll](epoll.md). macOS uses [kqueue](kqueue.md). Windows uses [IOCP or IoRing](iocp.md). |
| Resolved | `fallback()` | Why [permissive selection](#strict-and-permissive-selection) changed the backend. Otherwise, `None`. |
| Requested | `required()` | Features you specified with `Config::require`. A running driver has all of them. |
| Resolved | `probed()` | Features that the driver found. On epoll, it probes only `ZeroCopySend`. On kqueue, IOCP and IoRing, the set is `Features::NONE`. |
| Resolved | `route(call)` | How the driver runs [each operation](#routes). |
| Resolved | `durability()` | `Fsync` on Linux, `FullFsync` on macOS or `FlushFileBuffers` on Windows. Check the [durability level](files.md#durability) and [file system](files.md#file-systems). |
| Resolved | `receives()` | [Selected stream receives](driver-only.md#one-multishot-receive-for-each-stream). The io_uring default is `Shot::Multi`. Other backends use `Shot::Single`. |
| Resolved | `accepts()` | [Local TCP accepts](tcp.md#accept-a-burst-of-connections) use `Shot::Single` by default. With `Shot::Multi`, a backlog can trigger a nonwaiting burst on io_uring. |
| Resolved | `incremental_streams()` | Whether the driver registered a separate [incremental stream pool](driver-only.md#use-incremental-stream-buffers). These receives use `Shot::Single`. |
| Resolved | `datagram_receives()` | [Selected UDP receives](udp.md#select-a-buffer-on-arrival) on driver and local sockets. The default is `Shot::Single`. Only io_uring supports `Shot::Multi`. Movable sockets always use single receives. |
| Applied | `files()` | `Files::Registered` if the driver registered its [file table](driver-only.md#registered-files). Otherwise, `Files::Plain`. |
| Applied | `helper_threads()` | Zero. A call on `Route::BlockingService` uses a thread from your service. |
| Applied | `rearms_wake()` | Whether the driver registers its [wake descriptor](driver-only.md#drive-it-from-another-reactor) again after a wake. False before the first `as_fd()` call. |

Check [UDP segmentation](datagram-io.md#validate-segmentation-offload) separately with `udp::Probe` on each path.
On kqueue, the probe returns `udp::SendError::NoSegmentation`.

The kernel features include `ChildWait` (Linux 6.7), `Truncate` (6.9), `Bundles` (6.10), `Bind` and `Listen`
(6.11), `IncrementalBufferRings` and `AbsoluteTimer` (6.12), `RinglessMessages` (6.13), and
`ZeroCopyReceive` (6.15). With `AbsoluteTimer`, a timed wait ends at its deadline on the clock of
the deadline (see [Wait until a deadline](driver-only.md#wait-until-a-deadline)).
`PipeNowait` is no operation of the ring: a read of an empty pipe with `RWF_NOWAIT` ends with
`EAGAIN`, so the ring waits on a pipe with a poll of its own. Linux 6.1 refuses the flag.
Only a driver that requires `NvmeCommands` has it, for [NVMe commands](nvme.md).

Check `report.probed().contains(Feature::ZeroCopySend)` before you request a zero-copy send.
On [epoll](epoll.md#zero-copy-sends), the experimental probe checks the socket option for TCP and UDP.
On io_uring, the probe checks both send opcodes and the kernel copy report.
The driver checks the flag on a descriptor that cannot send data. It consumes the failure and any promised notification.
[Upstream Linux v6.1](https://github.com/torvalds/linux/blob/v6.1/io_uring/net.c#L882-L884) lists both opcodes but rejects the flag.
Debian 12 on x64 (`6.1.0-59-cloud-amd64`) accepted the flag and reported a copy on loopback.
Use `Config::require(Feature::ZeroCopySend)` to refuse startup without this support.
The probe leaves send defaults unchanged. Use the release report of a [UDP](udp.md#request-a-zero-copy-send) or a [TCP](tcp.md#request-a-zero-copy-send) send to check a particular send.

## Routes

On Windows, `Call::Socket` and `Call::RegisteredSocket` start on `Route::Port`.
After `Driver::register_socket_pool` succeeds, take a new report.
`Call::RegisteredSocket` now gives `Route::Registered` for [Registered I/O](iocp.md#registered-io).
Ordinary socket operations, including control messages and batches, stay on `Route::Port`.

| Call | `Route::Ring` when the kernel has | Else |
| --- | --- | --- |
| `Call::Bind` (`Driver::bind`) | `Bind` and `Listen` | `Route::SystemCall`: the bind and the listen are system calls, and the future is ready at once |
| `Call::BindUdp` (`Driver::bind_udp`) | `Bind` | `Route::SystemCall` |
| `Call::SetFileLen` (`Driver::set_file_len`) | `Truncate` | `Route::BlockingService`: the call is a job of the service of `Driver::use_blocking`. With no service, it refuses with `Reason::Blocking` |
| `Call::WaitChild` (the exit of a `Child`, see [child processes](processes.md)) | `ChildWait` | `Route::Poll`: the ring or epoll polls the process descriptor of the child, and kqueue waits for the exit event of its process. Then the driver takes the status with one nonblocking `waitid`. `Route::Port` on IOCP and IoRing: a wait completion packet of the process handle, and then `GetExitCodeProcess`. On no route does a wait hold a thread |
| `Call::PipeData` (the receives and sends of a pipe end, see [pipes](pipes.md#backends)) | `PipeNowait` | `Route::Poll`: on io_uring, a poll entry of the ring, then the read or write entry on the end with `O_NONBLOCK`, which the kernel runs at once. On epoll and kqueue, one nonblocking call when the end is ready. `Route::Port` on IOCP and IoRing. On no route does a waiting receive or send hold a thread |
| `Call::FileData` (the positional and vectored reads and writes of a file, see [files](files.md)) | The io_uring and IoRing backends | `Route::Port` on IOCP: overlapped calls on the completion port. `Route::BlockingService` on epoll and kqueue |
| `Call::SendFile` (`Driver::admit_file`, on Linux and macOS, see [Send a file](tcp.md#send-a-file)) | None: io_uring has no operation that sends a file on a socket | `Route::BlockingService`, on each backend. The ring, epoll, or kqueue polls the socket for room, and then a job sends the next bytes with no wait for the peer |
| `Call::SendRecord` (`Driver::admit_record`, on Linux with the feature `ktls`, see [Kernel TLS](kernel-tls.md#use-kernel-tls-on-a-stream)) | None: the content type of the record goes with a system call | `Route::Poll`, on each backend: a poll for room, then one nonblocking `sendmsg`. `ktls::probe()` tells what the kernel takes |
| `Call::PunchHole` (`Driver::punch_hole`) | The io_uring backend | `Route::Port` on IOCP. `Route::BlockingService` on epoll, kqueue, and IoRing, whose ring has no hole punch |
| `Call::SyncFile` (`Driver::sync`) | The io_uring and IoRing backends | `Route::BlockingService` on epoll, kqueue, and IOCP |
| `Call::SyncDirectory` (`Driver::sync_directory`) | The io_uring backend | `Route::BlockingService` on epoll, kqueue, IOCP, and IoRing. On macOS, the job syncs only on APFS and HFS+, and on Windows only on NTFS. On each other file system there, the call gives `Unsupported` with no sync (see [Durability](files.md#durability)) |
| `Call::File` (each other file and directory operation: open, length, preallocation, rename, and unlink, and on Windows the NVMe report) | The io_uring backend | `Route::BlockingService`, on epoll, kqueue, IOCP, and IoRing |

On epoll, kqueue, IOCP, and IoRing, `Call::Bind`, `Call::BindUdp`, `Call::SetFileLen`,
`Call::WaitChild`, and `Call::PipeData` use the route in the last column.

The identity of the peer of an IPC stream (`Driver::ipc_peer`) has one rule that only Windows
has: Windows gives the user of a named pipe client only after its security context exists. A
client of the driver gives its user at the accept. A client of dynamic tracking, the default of
`CreateFileW`, gives it at the first receive that takes its data, and before it `ipc_peer` gives
`ERROR_CANNOT_IMPERSONATE` (1368): receive the first bytes, then check the user (see
[IPC streams on Windows](ipc-streams.md#windows)).
On IOCP and IoRing, `Call::Bind` and `Call::BindUdp` are `Route::SystemCall`, and
`Call::SetFileLen` is `Route::BlockingService`, because Windows has no overlapped form of a length
change.

## Strict and permissive selection

By default, the driver can select another backend. Read `fallback()` to find out why.

- On Linux, `EPERM` or `ENOSYS` from ring creation selects epoll.
- On Windows, a failed [IoRing probe](iocp.md#ioring-files) selects IOCP for files. The report gives the failing step's `HRESULT`.
  For example, a ring before version 3 gives `0x80460003` (`IORING_E_VERSION_NOT_SUPPORTED`).

Use `Config::backend` to require a backend. If the system refuses the requested ring, startup returns `Error::Refused`.
Use `Config::require` to require specific features. Startup returns `Error::Unsupported(missing)` if any are absent.

```rust
use rsasync::driver::{Config, Driver, Error, Feature};

fn main() {
    match Driver::new(Config::new().require(Feature::Truncate)) {
        Ok(driver) => assert!(driver.report().required().contains(Feature::Truncate)),
        Err(Error::Unsupported(missing)) => eprintln!("this kernel has no {missing:?}"),
        Err(error) => eprintln!("the driver did not start: {error}"),
    }
}
```

## Accelerations

The default io_uring driver uses plain descriptors and starts no submission poller.
Request a file table with `Config::files(Files::Registered)`. Check `report.files()` after startup.
A refused registration leaves the driver on plain descriptors.

Use `Driver::provide` for whole slots. The submission modes alone do not show whether a pool exists.
Use `Driver::provide_with_regions` to supply both pools. The probe shows kernel support. `incremental_streams()` confirms registration.

## Reports on three systems

An earlier run on Debian 12, `6.1.0-54-cloud-arm64`, recorded this report before the file and receive modes appeared.
Each optional feature took its fallback route.

```text
Report {
    requested: None,
    backend: IoUring,
    fallback: None,
    required: {},
    probed: {},
    routes: {
        Bind: SystemCall,
        BindUdp: SystemCall,
        SetFileLen: BlockingService,
        WaitChild: Poll,
        FileData: Ring,
        SyncDirectory: Ring,
        File: Ring,
    },
    helper_threads: 0,
    rearms_wake: false,
}
```

That run came before the calls `PunchHole` and `SyncFile`, which this revision also lists. Each one
takes `Route::Ring` on io_uring, as the calls that they came from do.

On Ubuntu 26.04, `7.0.0-1016-aws`, the earlier probes found these features.

```text
probed: {ChildWait, Truncate, Bundles, Bind, Listen, IncrementalBufferRings, RinglessMessages, ZeroCopyReceive}
```

There, each call has `Route::Ring`, and `rearms_wake` is `true`. That run came before the probe of
`AbsoluteTimer`. On `7.0.0-1021-aws`, on 2026-12-14, the probes found each feature of the list
above, `PipeNowait`, and `AbsoluteTimer`.

On Windows Server 2025, build 10.0.26100.33822, the permissive selection runs IoRing, and the report
gives the routes of [IoRing files](iocp.md#ioring-files):

```text
Report {
    requested: None,
    backend: IoRing,
    fallback: None,
    required: {},
    probed: {},
    routes: {
        Bind: SystemCall,
        BindUdp: SystemCall,
        SetFileLen: BlockingService,
        WaitChild: Poll,
        FileData: Ring,
        PunchHole: BlockingService,
        SyncFile: Ring,
        SyncDirectory: Unsupported,
        File: BlockingService,
    },
    helper_threads: 0,
    rearms_wake: false,
}
```

A Windows report of this revision gives `WaitChild: Port` and `PipeData: Port`.

These reports come from earlier revisions. A report of this revision also lists `PipeData`, after
`WaitChild`: `Poll` on Linux 6.1, and `Ring` on Linux 7.0, whose probes also find `PipeNowait`.
It also prints `durability` after
`routes`, for example `durability: Fsync` on Linux, and the `files` and `receives` of the driver. On
Windows, `SyncDirectory` is `BlockingService` in this revision.
