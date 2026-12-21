# Capability report

`Driver::report()` gives a snapshot of the selected backend, kernel features, operation routes and worker settings.
Read the report again after you register incremental buffers or first use the wake descriptor.

## Read the report

```rust
use rsasync::driver::{Call, Config, Driver, Feature, Route};

let driver = Driver::new(Config::new())?;
let report = driver.report();
if report.route(Call::SetFileLen) == Route::BlockingService {
    // This kernel has no `IORING_OP_FTRUNCATE`: give the driver a blocking service.
}
println!("truncate on the ring: {}", report.probed().contains(Feature::Truncate));
println!("{report:#?}");
```

| Part | Method | What it gives |
| --- | --- | --- |
| Requested | `requested()` | The backend of `Config::backend`, or `None` for the permissive selection |
| Resolved | `backend()` | The backend that runs: `Backend::IoUring` or `Backend::Epoll` ([the epoll backend](epoll.md)) on Linux, `Backend::Kqueue` ([the kqueue backend](kqueue.md)) on macOS, and `Backend::IoRing` or `Backend::Iocp` ([the IOCP and IoRing backends](iocp.md)) on Windows. The report states no segmentation offload: check each path with `udp::Probe` ([validate segmentation offload](datagram-io.md#validate-segmentation-offload)). On `Backend::Kqueue`, the send of the probe gives `Refused::NoSegmentation` |
| Resolved | `fallback()` | The error number of the ring creation (`EPERM` or `ENOSYS`) when the permissive selection runs epoll for that reason, else `None`. On Windows, the `HRESULT` of the step of the IoRing probe that refused the ring when the permissive selection runs IOCP for that reason, for example `0x80460003` (`IORING_E_VERSION_NOT_SUPPORTED`) for a ring before version 3 (see [IoRing files](iocp.md#ioring-files)) |
| Requested | `required()` | The features of `Config::require`. The driver has each of them |
| Resolved | `probed()` | The features that the driver found on its backend. A probe runs the feature or reads it from the kernel. On epoll, the driver probes only `ZeroCopySend`. On kqueue, IOCP, and IoRing, the set is empty. |
| Resolved | `route(call)` | How `call` runs on this kernel: `Route::Ring` (an entry of io_uring, or of the I/O ring on `Backend::IoRing`), `Route::SystemCall`, `Route::BlockingService`, `Route::Poll`, or on Windows `Route::Port` and `Route::Registered` |
| Resolved | `durability()` | The calls that make writes durable: `Durability::Fsync` on io_uring and epoll (`fdatasync`, `fsync`, and `RWF_DSYNC`), `Durability::FullFsync` on kqueue (`F_FULLFSYNC`, and `F_BARRIERFSYNC` for the ordered level, never a plain `fsync`), and `Durability::FlushFileBuffers` on IOCP and IoRing. See [Durability](files.md#durability) and [File systems](files.md#file-systems) |
| Resolved | `receives()` | [Selected stream receives](driver-only.md#one-multishot-receive-for-each-stream). The io_uring default is `Shot::Multi`. Other backends use `Shot::Single`. |
| Resolved | `accepts()` | [Local TCP accepts](tcp.md#accept-a-burst-of-connections) use `Shot::Single` by default. With `Shot::Multi`, a backlog can trigger a nonwaiting burst on io_uring. |
| Resolved | `incremental_streams()` | Whether the driver registered a separate [incremental stream pool](driver-only.md#use-incremental-stream-buffers). These receives use `Shot::Single`. |
| Resolved | `datagram_receives()` | [Selected UDP receives](udp.md#select-a-buffer-on-arrival) on driver and local sockets. The default is `Shot::Single`. Only io_uring supports `Shot::Multi`. Movable sockets always use single receives. |
| Applied | `files()` | `Files::Registered` if the driver registered its [file table](driver-only.md#registered-files). Otherwise, `Files::Plain`. |
| Applied | `helper_threads()` | The threads that the driver starts: 0. A call on `Route::BlockingService` runs on a thread of your service |
| Applied | `rearms_wake()` | Whether the driver registers its wake descriptor again in each turn that takes a wake. It does so on a kernel whose registered event descriptor signals deferred work one time, such as Ubuntu 26.04 `7.0.0-1016-aws`. It also does so when a deferred signal came late during the probe of the kernel. A driver registers its wake descriptor only at its first use (`AsFd`), so this gives `false` before that use. It always gives `false` for a driver whose caller waits only in `Driver::wait` or `Driver::wait_until`, such as the driver of a runtime worker |

The kernel features include `ChildWait` (Linux 6.7), `Truncate` (6.9), `Bundles` (6.10), `Bind` and `Listen`
(6.11), `IncrementalBufferRings` and `AbsoluteTimer` (6.12), `RinglessMessages` (6.13), and
`ZeroCopyReceive` (6.15). With `AbsoluteTimer`, a timed wait ends at its deadline on the clock of
the deadline (see [Wait until a deadline](driver-only.md#wait-until-a-deadline)).
`PipeNowait` is no operation of the ring: a read of an empty pipe with `RWF_NOWAIT` ends with
`EAGAIN`, so the ring waits on a pipe with a poll of its own. Linux 6.1 refuses the flag.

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

With no requirement, selection is permissive: the driver starts on each supported kernel, and the
report gives the backend and the route that each call takes. Where the kernel refuses io_uring, the
driver runs epoll, and `fallback()` gives the error number. `Config::new().backend(Backend::IoUring)`
makes `Driver::new` refuse there with `Error::Refused` instead, before a driver exists. On Windows,
the permissive selection runs IoRing where its probe passes, and IOCP else, with the `HRESULT` of
the refusal in `fallback()`. `Config::new().backend(Backend::IoRing)` refuses there with
`Error::Refused`, and `Config::new().backend(Backend::Iocp)` runs the files on the port also where
the ring exists. A requirement is strict:
`Config::new().require(Feature::Truncate)` makes `Driver::new` refuse on a kernel with no such
feature. It gives `Error::Unsupported(missing)`, with each missing feature, and no driver exists.
Use it when a fallback route is not acceptable to you.

```rust
use rsasync::driver::{Config, Driver, Error, Feature};

match Driver::new(Config::new().require(Feature::Truncate)) {
    Ok(driver) => assert!(driver.report().required().contains(Feature::Truncate)),
    Err(Error::Unsupported(missing)) => eprintln!("this kernel has no {missing:?}"),
    Err(error) => eprintln!("the driver did not start: {error}"),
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
