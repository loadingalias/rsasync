# Platform support

Check [native operations](#native-operations) for the operations that each backend supports.
Check the [capability report](capability-report.md) for the backend and limits on your host.

- On Linux, check the [C library](#linux-c-libraries), [io_uring driver](#the-io_uring-driver-on-linux) and [runtime](#the-runtime-on-linux).
- For other systems, see [macOS](#macos), [iOS](#ios), [Android](#android), [Windows](#windows) or [WebAssembly](#webassembly).

Each result applies to its host and revision. See [tests that need a host setup](#tests-that-need-a-host-setup) for current exclusions.
Before 2026-12-03, tests used the name `rsnetwork-udp` for `rssocket`.

## Linux C libraries

Linux support includes two C libraries, glibc and musl, on x86_64 and aarch64:

| C library | Rust targets |
| --- | --- |
| glibc | `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` |
| musl | `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl` |

The pinned toolchain in `rust-toolchain.toml` includes the two musl targets. The datagram calls of
`rssocket` support the same four targets: see [Datagram I/O on any socket](datagram-io.md).
The kernel TLS calls of `rssocket` (its `ktls` feature) also support the same four targets: see
[Kernel TLS on any socket](kernel-tls.md).

## The io_uring driver on Linux

The driver-only surface, `rsasync::driver` on io_uring, is supported on these four hosts, each
with glibc and musl:

| Distribution | Architecture | Kernel |
| --- | --- | --- |
| Debian 12 | x86_64 | `6.1.0-54-cloud-amd64` |
| Debian 12 | aarch64 | `6.1.0-54-cloud-arm64` |
| Ubuntu 26.04 | x86_64 | `7.0.0-1016-aws` |
| Ubuntu 26.04 | aarch64 | `7.0.0-1016-aws` |

On 2026-11-14, at revision `10f7987`, one run on each host passed these commands. Each host was an
AWS EC2 instance:

```sh
cargo xtask test
cargo xtask test --target <arch>-unknown-linux-musl   # x86_64 or aarch64
cargo run -p driver_only
```

Each test command ran 276 tests of the whole workspace, and the glibc command also ran the doctests.
Six tests need root or `CAP_SYS_TIME`, so they did not run. The last command runs the example of
[Drive the I/O driver yourself](driver-only.md#run-the-example), and it printed the documented
output on each host. The tests cover file, TCP, UDP, IPC stream, and pipe operations on owned
buffers, child processes, signal streams, cancellation, close, teardown, and the capability report.
The negative-path cases also ran with injected completions, from the test seam that
[controlled delivery](controlled-delivery.md) replaced. Debian 12 and Ubuntu 26.04 take
different routes for some calls: see the [capability report](capability-report.md).

## Evidence today

### Tests that need a host setup

The default workspace run skips these tests. Counts include each backend that runs the same case.
Use a disposable host for changes to users, devices, the clock or kernel settings.

| Host | Identity checks | File systems | Other requirements |
| --- | --- | --- | --- |
| macOS | 6 need root to change the peer or file owner | 3 attach APFS, HFS+ and exFAT images | None |
| Linux | 15 need root to change the peer or file owner | 4 mount ramfs or loop devices with ext4, XFS or exFAT | 6 need `fe80::1` on loopback, 5 create control groups, 2 need disabled io_uring and 1 steps the clock |
| Windows | 4 need a second account and its password | 3 attach NTFS, ReFS and exFAT virtual disks | 3 need `fe80::1` on loopback |

Select one group at a time. For example, on macOS, run the disk images in sequence.

```sh
cargo xtask test --run-ignored ignored-only -E 'test(driver::file::tests::on_)' -j 1 --no-fail-fast
```

The optional [packet steering](packet-steering.md) tests need a private network namespace and BPF privileges.
The [kernel TLS](kernel-tls.md) refusal test needs an unprivileged process with the `tls` module absent at run time.
A test outside the selected group counts as skipped.

### Native operations

The table lists the backends that ran each group of operations. A local task stays on its worker.
A movable task can resume on another worker. The driver keeps an operation and its buffers at the worker that started it.

| Operations | Target | Driver only | Local task | Movable task |
| --- | --- | --- | --- | --- |
| TCP, UDP and IPC streams | Linux x86_64 and ARM64, glibc and musl | io_uring, epoll | io_uring, epoll | io_uring, epoll |
| Files, directories, pipes, children and signals | Linux x86_64 and ARM64, glibc and musl | io_uring, epoll | io_uring, epoll | io_uring, epoll |
| TCP, UDP, IPC streams, files, directories, pipes, children and signals | macOS ARM64 | kqueue | kqueue | kqueue |
| TCP, UDP and IPC streams | Windows x86_64 and ARM64 | IOCP | IOCP | IOCP |
| Outbound TCP and addressed UDP with [Registered I/O](iocp.md#registered-io) | Windows x86_64 | RIO | — | — |
| File reads, writes and syncs | Windows x86_64 and ARM64 | IOCP, IoRing | IOCP, IoRing | IOCP, IoRing |
| Other file and directory operations | Windows x86_64 and ARM64 | IOCP, IoRing | IOCP, IoRing | IOCP, IoRing |
| Pipes, children and console events | Windows x86_64 and ARM64 | IOCP | IOCP | IOCP |

The [file system table](files.md#file-systems) gives the result of each space and durability operation.
On Windows, [IoRing](iocp.md#ioring-files) handles only file reads, writes and syncs.
Both Windows backends use the [blocking service](iocp.md#files) for directory operations.
IOCP uses the port for a hole punch. The IoRing backend sends that call to the blocking service.
The [datagram tests](datagram-io.md) also use sockets that Tokio owns on each native system.

The runs on 2026-12-16 used the source, tests and dependency lock of `f30bab6`.
[CI run 49731356900](https://github.com/loadingalias/rsasync/actions/runs/49731356900) includes both Windows systems and Linux x86_64.
The suite counts exclude doctests and the additional volume tests.

| System | Suite | Additional volume tests on the driver and both workers |
| --- | --- | --- |
| Linux x86_64 | [Linux job](https://github.com/loadingalias/rsasync/actions/runs/49731356900/job/153197971046), 1,024 tests per C library | `20261216T060036Z-28559`, ext4, XFS and exFAT |
| Linux ARM64 | `20261216T060022Z-27823`, 1,024 tests per C library | Same run, ext4, XFS and exFAT |
| macOS ARM64 | macOS 27.2.1, 562 tests | APFS, HFS+ and exFAT |
| Windows x86_64 | [Windows Server 2025](https://github.com/loadingalias/rsasync/actions/runs/49731356900/job/153197970535), 548 tests | Same job, NTFS, ReFS and exFAT |
| Windows ARM64 | [Windows 11](https://github.com/loadingalias/rsasync/actions/runs/49731356900/job/153197970957), 548 tests | Same job, NTFS, ReFS and exFAT |

On both Windows systems a local worker sent a console event to a child and read its exit code.
After a controlled registration refusal, the caller recovered the same [pipe](pipes.md) and read the bytes from its peer.

On Linux 7.0.0-1021-aws, the kernel refused io_uring with `EPERM` when the host set `kernel.io_uring_disabled=2`.
On both architectures and both C libraries, the default driver selected epoll and reported the reason.
A driver that required io_uring refused to start.
The [controlled delivery tests](controlled-delivery.md#control-calls) supply a registration refusal without exhausting the resources of the host.

### Linux CI

On each push to `main`, CI builds, links, and runs the tests on x86_64 Linux two times, with
these commands:

| C library | Command |
| --- | --- |
| glibc | `cargo xtask test` |
| musl | `cargo xtask test --target x86_64-unknown-linux-musl` |

Each command runs the tests of the whole workspace. Only the glibc run includes the doctests.

Today, the tests check the repository tools, the shared types, and the io_uring ring of the Linux
driver: ring creation, a message from one ring to another, the probes of kernel features, the
operation table with the completions of the kernel, the driver-only surface (turns, waits, wakes,
and teardown), and TCP and UDP on the driver. The TCP tests bind, listen, and accept; receive into
an owned buffer and into a buffer that the kernel selects; send from a lease and from several
regions; connect; half-close; set and read the socket options; and close. Bind and listen run on the
ring where the kernel has them (Ubuntu 26.04), and as system calls elsewhere (Debian 12). They also
check that a dropped, forgotten, or cancelled receive, send, or accept loses no byte and no
connection, on IPv4 and IPv6. The UDP tests send and receive datagrams with their metadata,
segmented sends and coalesced receives, batches in one kernel entry, and truncation. They also
check that a dropped receive keeps its datagram. The [file](files.md) tests, on ext4, read and write
at an offset, also vectored and with direct I/O, read exactly, inspect and change the length,
preallocate, punch holes, sync, rename, unlink, and sync a directory. The length change runs on the
ring on Ubuntu 26.04, and on the blocking service on Debian 12. They also check that a dropped write
changes the file and keeps its lease until its completion. The [IPC stream](ipc-streams.md)
tests bind at a path with a socket file of mode 0600, refuse the path of a live listener, replace
only a stale socket file, refuse a path that does not fit a socket address, and carry a numbered
stream with no gap through a dropped accept, send, and receive. Run as root on Debian 12 on x86_64,
they also check that a second OS user cannot connect, that an accepted stream reports the user,
group, and process of its peer, and that a bind does not replace the socket file of another user.
The [child process](processes.md) tests spawn and adopt children, report each exit once, signal and
kill through the process descriptor, kill a process tree, and apply each end policy. They also check
that the driver installs no `SIGCHLD` handler and never reaps a child that the test started itself.

The receive into an owned buffer and the send from a lease keep the addresses of their buffers and
allocate nothing for each operation. The tests also check the
[blocking service](blocking-service.md): its bound of jobs, its refusals, its teardown, and the
charges of its threads. Only the driver, the blocking service, the local tasks, and `rssocket`
make system calls: the io_uring ring and its waits in the kernel, its two event descriptors, the
socket, option, and bind calls of a socket, the listen call of a TCP socket, the `statx` call of a
direct-I/O open, the threads that the blocking service starts through `std` and their length changes
of a file and spawns of a child, the process descriptor, `waitid`, and `kill` calls of a child, the
park and unpark of the thread of a local owner through `std`, and the datagram calls of
`rssocket`. Thus a pass shows that the build links and runs on musl, and that these calls work
through the system calls of musl.

Each stage exit also runs the tests on x86_64 and aarch64 Linux hosts with both C libraries, as
[The io_uring driver on Linux](#the-io_uring-driver-on-linux) shows for the driver.

On 2026-11-26, the [file-system tests](files.md#file-systems) of revision `48dc2e7` passed as root
on two AWS EC2 c8i.4xlarge instances: Ubuntu 26.04 with `7.0.0-1018-aws` (run
`20261126T063300Z-36779`), and Debian 12 with `6.1.0-56-cloud-amd64` (run `20261126T063300Z-36780`).
They made ext4, xfs, and exFAT volumes on loop devices, and ran the space and sync cases on io_uring
and on epoll, with the crash test on ext4 and xfs. Debian 12 has no `xfsprogs` and no `exfatprogs`,
so the run installed them from its archive. In the same runs, `cargo xtask test` ran the 761 tests of
the whole workspace and the doctests.

## The runtime on Linux

The [runtime](runtime.md), `rsasync::runtime`, is on Linux, macOS, and Windows. [macOS](#macos)
and [Windows](#windows) give their evidence. On Linux, its local workers, its movable
workers, and both together ([mixed mode](mixed-mode.md)) run on io_uring on these four hosts, with
glibc. The local and the movable I/O types also run on [epoll](epoll.md) there. Each host was an
AWS EC2 instance:

| Distribution | Architecture | Kernel | Instance |
| --- | --- | --- | --- |
| Debian 12 | x86_64 | `6.1.0-56-cloud-amd64` | c8i.4xlarge, 8 cores with SMT |
| Debian 12 | aarch64 | `6.1.0-56-cloud-arm64` | c8g.4xlarge, 16 cores |
| Ubuntu 26.04 | x86_64 | `7.0.0-1018-aws` | c8i.4xlarge, 8 cores with SMT |
| Ubuntu 26.04 | aarch64 | `7.0.0-1018-aws` | c8g.4xlarge, 16 cores |

On 2026-11-25, `cargo xtask check` and `cargo xtask test` passed on each host. Each run passed 761
tests and the doctests. Nineteen tests need root, `CAP_SYS_TIME`, or a second OS user, so they did
not run. Each example of [Run the examples](runtime.md#run-the-examples) printed its documented
output. The runtime tests check a start that fails at one worker of four at the
descriptor limit, the factory spawn and its refusals, `Dedicated` placement on one CPU of each
physical core, the release of the operations of `block_on` before it returns, a wake from another
thread, a task that yields at its poll budget, a receive that one task submits and another task
awaits, the shutdown with its grace period and its report, and the generators of each owner. They
also check the TCP, UDP, IPC stream, file, pipe, child, and signal types of a task. The factory
spawn, the release, and the wake also run on epoll. No host with two NUMA nodes or two cache
domains ran them, so the spread of `Domain` and `Dedicated` over nodes and domains has only the
test of the plan on the facts of such a host.

The discovery of the CPUs of the network interrupts (`Host::network_interrupts`) has run on one
host: the Linux VM of Docker Desktop on macOS (aarch64, musl), with the host network, where the
virtio network device has one line interrupt on CPU 0. `Dedicated` then gave two workers CPUs 1
and 2. The MSI and MSI-X interrupts of a PCI network device have only the test of the plan on given
facts. The order of `Dedicated` on an SMT host with interrupt CPUs also has only that test.

The movable workers and the [movable TCP types](tcp.md#use-tcp-from-a-movable-task),
`rsasync::movable`, ran on io_uring in the runs of 2026-11-25. Those runs passed their tests on
each of the four hosts. The pool tests check a steal by an idle worker, a spawn from another thread while the queue
of its worker never empties, each outcome of a movable task, and a close that cancels each task
of a full list.
The tests of the movable types check a receive whose task goes to the other worker, a cancel and a
close from the other worker, the bytes of a dropped receive, the order of two sends with different
homes, and a shutdown. The mixed-mode tests check typed values between a local task and a movable
task, the plan of both modes on the CPUs of the host, the compute service, and one shutdown
report for both modes. The `movable_only` and `mixed_mode` examples of
[Run the examples](mixed-mode.md#run-the-examples) printed their documented output on io_uring.

On 2026-11-29, `cargo xtask check` and `cargo xtask test` passed again on each of the four hosts,
with 892 tests and the doctests in each run. The local and the movable tests ran on io_uring and on
epoll in each run, with the driver suites on epoll. On epoll they check the same outcomes as on
io_uring: a task that another worker takes during its receive, a cancel and a close from the other
worker, the send queue, and a receive and a send of one movable stream that wait at one time. The
examples ran on io_uring only.

Two exploration campaigns checked the loom models of the task code with more forced thread
switches than the test suite uses:

- On 2026-11-22, on the aarch64 Debian 12 host: the 14 models of wake publication, waker
  replacement, cancellation, close, and slot reuse. Each model passed with at most 4, 5, and 6
  forced thread switches, and with no limit, which checks each thread order of the model.
- On 2026-11-25, on an aarch64 Ubuntu 26.04 host (`7.0.0-1018-aws`, c8g.2xlarge): the 21 models of
  the movable pool and of the code that it builds on. They add the run queue of a worker, a steal,
  a close that races a spawn, and a cancel from another thread that races a steal. Each model
  passed with at most 2, 3, and 4 forced thread switches. This campaign has no run with no limit,
  so it does not check each thread order: the model of the cancel takes 17 minutes at 4 switches.

The timed wait of the driver, `Driver::wait_until`, runs on each backend. On 2026-11-24, its cases
passed on io_uring and epoll on the x86_64 Debian 12 host (`6.1.0-56-cloud-amd64`) and the aarch64
Ubuntu 26.04 host (`7.0.0-1018-aws`), on kqueue on macOS 27.2.1 (aarch64), and on IOCP on Windows
Server 2025 x86_64 (build `10.0.26100.33822`) and Windows 11 aarch64 (build `10.0.26300.9974`).
The cases check a wait with no work, a deadline that passed, an earlier completion, and a wake of
another thread. On Linux and macOS, one more case checks signals that come faster than the time of
the wait.

On 2026-12-14, the timer of each backend changed to a timer on the clock of the deadline (see
[Wait until a deadline](driver-only.md#wait-until-a-deadline)). The cases passed on io_uring and
epoll on x86_64 Debian 12 (`6.1.0-58-cloud-amd64`) and Ubuntu 26.04 (`7.0.0-1021-aws`), on kqueue
on macOS 27.2 (aarch64), and on IOCP on Windows Server 2025 x86_64 (build `10.0.26100.34034`). In
500 waits of 2 to 2.9 ms on each clock, no wait ended before its deadline. The p99 of the time
after the deadline was:

| Backend | Host | p99 after the deadline |
| --- | --- | --- |
| io_uring, relative timeout | Linux 6.1, c8i.4xlarge | 14 µs |
| epoll | Linux 6.1, c8i.4xlarge | 12 µs |
| io_uring, `AbsoluteTimer` | Linux 7.0, c8i.4xlarge | 153 µs |
| epoll | Linux 7.0, c8i.4xlarge | 145 µs |
| kqueue | macOS 27.2, this Mac, debug build | 91 µs |
| IOCP | Windows Server 2025, c8i.2xlarge | 725 µs |

No run suspended the system during a wait. The [Windows 11 ARM64 run](#windows) also passed the
four timed wait cases. It did not measure p99.

## macOS

The Intel macOS target (`x86_64-apple-darwin`) compiles and links with the macOS 27.2 SDK.
The linked test binaries include the kqueue driver and datagram operations. These binaries have no Intel Mac run evidence.
CI checks this target on each push to `main`. Use this command on a Mac to link its tests.

```sh
cargo test --locked --workspace --no-run --target x86_64-apple-darwin
```

The driver runs TCP, UDP, IPC streams, [pipes](pipes.md), [child processes](processes.md),
[signal streams](signals.md), and files on macOS on aarch64 (`aarch64-apple-darwin`), on
[kqueue](kqueue.md), in driver-only use and from the tasks of the [runtime](runtime.md), whose
local and movable workers run there too. The files run on your blocking service, with the macOS
calls of [Files](kqueue.md#files). The datagram calls of `rssocket` also support macOS on aarch64:
see [Datagram I/O on any socket](datagram-io.md). CI does not run on macOS.

On 2026-11-17, these runs passed on an aarch64 Mac (MacBookPro18,3, Apple M1 Pro) with macOS 27.2.1
(build 26B131), Darwin 27.2.0, xnu-13432.41.4:

- At revision `b5f0d71`, `cargo xtask test -j 2` ran the 197 tests of the whole workspace, and
  `cargo test --locked --doc --workspace` ran the 25, 1, and 9 doctests. The tests include the TCP,
  UDP, and ownership cases of the driver suites on kqueue, and the tests of `rssocket` through
  Tokio sockets.
- In the same tree, a C build of the macOS 27.2 SDK headers showed that the 57 checked values and
  layouts and the 18 checked signatures of the new macOS declarations of the driver and
  `rssocket` match them.
- At revision `9a90403`, `cargo xtask test -j 2` ran the 208 tests of the whole workspace, and
  `cargo test --locked --doc --workspace` ran the 27, 1, and 9 doctests. The tests include the file
  cases of the driver suites on kqueue, on APFS: reads, writes, direct I/O, length, preallocation,
  hole punching, names, and directory sync.
- In the same tree, a C build of the macOS 27.2 SDK headers showed that the 47 checked values and
  layouts and the 12 checked signatures of the macOS file declarations of the driver match them.
  Revision `f8ea665` is `9a90403` on a later `main`, whose change is only in `models/` and the
  design-models page.
- A probe on exFAT and FAT32 disk images (`hdiutil`, with no root) showed that `F_PUNCHHOLE` gives
  `ENOTTY` there, which the driver gives as `Unsupported`, and that `F_PREALLOCATE` and
  `F_FULLFSYNC` work there.

On 2026-11-26, on the same Mac with the same macOS build, the
[file-system tests](files.md#file-systems) of revision `48dc2e7` passed on kqueue, on APFS, HFS+,
and exFAT disk images (`hdiutil`, with no root).

On 2026-11-29, on the same Mac with the same macOS build, the runtime ran on kqueue at revision
`344a097`:

- `cargo xtask check` and `cargo xtask test` passed. The tests passed 493 tests and the 40, 2, 2,
  and 14 doctests, and 9 tests were skipped. The kqueue cases are 94 cases of the driver suites, the
  30 local and the 19 movable cases (`local::tests::kqueue::*` and `movable::tests::kqueue::*`), and
  4 cases of the runtime (`runtime::tests::*_on_kqueue`). The movable cases include a task that
  another worker takes during its receive. The runtime cases include a start that fails at the
  descriptor limit, the [placement on macOS](runtime.md#placement-on-macos-and-windows), and a child that runs
  on after the shutdown.
- Each example of [Run the examples](runtime.md#run-the-examples) printed its documented output.
- Both native clock domains of `rsasync::clock` were monotonic across threads, each with a
  resolution of 42 ns.
- In the same tree, a C build of the macOS 27.2 SDK headers showed that the 9 checked values and
  layouts and the 2 checked signatures of the new macOS declarations of the runtime and its tests
  match them.

On the same Mac, the tests of `rssocket` pass with each of these commands:

```sh
cargo xtask test -p rssocket
cargo xtask test -p rssocket --features macos-private-batch
```

## iOS

The [driver-only example](driver-only.md#run-the-example) and the workspace tests link for `aarch64-apple-ios` with the iPhoneOS 27.2 SDK.
The example selects `Backend::Kqueue` and links file, TCP and UDP calls.
The build includes the portable subset and the driver. It excludes local and movable workers.
No device or simulator ran these tests. CI checks the target on each push to `main`.

On a Mac with Xcode, build the example first. Then link the workspace tests.

```sh
cargo build --locked -p driver_only --target aarch64-apple-ios
cargo test --locked --workspace --no-run --target aarch64-apple-ios
```

## Android

The Android target (`aarch64-linux-android`) compiles and links with the linker of the Android NDK
r30 at API level 21, the lowest API level of that NDK. It gives the driver-only surface on
[epoll](epoll.md) and the portable subset. The runtime and the local and movable types also compile
and link for it. The target has no run evidence: no device and no emulator ran its tests. CI checks
and links the target on each push to `main`.

On Android, the driver always runs epoll, because Android denies io_uring to apps. The runtime reads
its seed with the `getrandom` system call of Linux 3.17. On an earlier kernel, its start fails with
`Cause::Seed` and `ENOSYS`: give the seed with `Builder::generator` there.

Use these commands on a Mac with the NDK at `$ANDROID_NDK_HOME` to link its tests. On a Linux host,
the directory `darwin-x86_64` is `linux-x86_64`.

```sh
export CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/darwin-x86_64/bin/aarch64-linux-android21-clang"
cargo test --locked --workspace --no-run --target aarch64-linux-android
```

## Windows

The datagram API, driver and [runtime](runtime.md) run on Windows x86_64 and ARM64.
The targets are `x86_64-pc-windows-msvc` and `aarch64-pc-windows-msvc`.
The driver uses an [I/O completion port](iocp.md) for TCP, [UDP](datagram-io.md#windows),
files, IPC streams, [pipe ends, children and console events](iocp.md#pipe-ends-children-and-console-events).
The runtime supports `block_on`, [local workers](iocp.md#local-workers) and
[movable workers](iocp.md#movable-workers). Windows has no reuse-port groups.

[Registered I/O](iocp.md#registered-io) needs a driver that you turn yourself.
Windows Server 2025 x86_64 passed the TCP and UDP tests for this path.
For native ARM64 results, open the Windows ARM64 job for your commit in [CI](https://github.com/loadingalias/rsasync/actions/workflows/ci.yml).
Look for `driver::suite::law::rio`. These tests require a registered socket and check that close waits for its last entry.

On NTFS, the IoRing backend reads, writes, and syncs files on a version 3 ring.
The route for each other file operation depends on the call.
[IoRing files](iocp.md#ioring-files) and [IOCP files](iocp.md#files).

On each push to `main`, CI checks the build for `x86_64-pc-windows-msvc` on Linux.
For Windows ARM64, CI runs `cargo xtask test` on GitHub's standard `windows-11-arm` runner while the repository is public.
This job runs the tests and doctests. It gives no performance measurements.

On 2026-11-15, these runs passed on an AWS EC2 c8i.2xlarge instance with
Windows Server 2025, OS build 10.0.26100.33822. The tests use Tokio sockets. Revision `285cc44` has
the same `rssocket` files and the same datagram page as the two trees that ran:

- Run `20261115T062154Z-19708`: `cargo xtask test` ran the 153 tests of the whole workspace and
  the doctests. In the same run, an MSVC build of the Windows SDK 10.0.28000.0 headers showed that
  the 40 checked `ws2_32` declarations of `rssocket` match them.
- Run `20261115T063750Z-50670`: `cargo xtask test -p rssocket` ran the 13 tests of the
  crate.

On the same instance type and OS build, run `20261115T092057Z-52931` of revision `ac235f2` ran
`cargo xtask test`: 211 tests of the workspace and the doctests passed. They include the 23 TCP
cases of the driver suites on the port, each one with skip-on-success and with no skip. In the same
run, an MSVC build of the Windows SDK headers showed that the 53 checked values and layouts and the
15 signatures of the IOCP declarations of the driver match them.

UDP on the port then passed in run `20261115T100000Z-87983` of the same instance type and OS
build: `cargo xtask test` ran 228 tests of the workspace and the doctests. They include the 31 TCP
and UDP cases of the driver suites, each one with skip-on-success and with no skip, and the header
check matched 57 values and layouts. Revision `067075e` differs from the tree of that run only in
the classification of a warning at once on a skipping socket, which no host run can make, and in
its docs.

Files on the port then passed in run `20261118T060435Z-36193` of revision `7855dd4`, on the same
instance type and OS build: `cargo xtask test` ran 252 tests of the workspace and the doctests.
They include the 12 file cases of the driver suites on NTFS, each one with skip-on-success and with
no skip, and the header check matched 41 values and layouts and 17 signatures of the file and
device declarations. On that host, the disk is an EBS volume behind the AWS NVMe adapter
(`AWSNVMe`) and the disk class driver (`disk`), so `Driver::nvme_path` gives `NvmePath::Other`, as
the driver service of the disk says. No run shows `NvmePath::Native`, which needs a host with the
native NVMe path on. At that revision a directory sync gave `Unsupported`.
See the [file system table](files.md#file-systems) for current NTFS support.

IoRing files then passed in run `20261119T130017Z-65169` of revision `ba8c9c5`, on the same
instance type and OS build: `cargo xtask test` ran 285 tests of the workspace and the doctests.
They include the 14 file cases of the driver suites on IoRing, and the same cases on the port with
`Backend::Iocp`. The permissive selection gave `Backend::IoRing`. In the same run, the header check
matched 22 values, 22 layouts, and 15 signatures of the IoRing and loader declarations.

On 2026-11-24 UTC, the native ARM64 suite passed on an Azure Cobalt 100 in West US 3.
The `Standard_D8ps_v6` host ran Windows 11 Enterprise build `10.0.26300.9974` from image
`MicrosoftWindowsDesktop:windows11preview-arm64:win11-26h2-ent:26300.9974.261109`.
At revision `d85222f`, 319 tests and 43 doctests passed. Nextest skipped four tests.

The run passed 54 IOCP cases, 15 IoRing file cases, and all 14 tests of `rssocket`.
The backend selection test also checked the route for each file call. The system reported
IoRing version 4 as its maximum. The driver used version 3.

On 2026-11-26, the [file-system tests](files.md#file-systems) passed as an administrator on IOCP
and on IoRing, on NTFS, ReFS, and exFAT virtual disks (`diskpart`). On an AWS EC2 c8i.2xlarge with
Windows Server 2025, build `10.0.26100.33822`, they passed at revision `420138b`, whose directory
sync runs on NTFS and gives `Unsupported` on ReFS and exFAT. On the Azure `Standard_D8ps_v6` with
Windows 11 Enterprise, build `10.0.26300.9974`, they passed at revision `977bf9e` (run
`20261126T080320Z-89386`), which also opens a directory that you may only read. In the same runs,
`cargo xtask test` ran the tests of the whole workspace and the doctests: 329 on EC2 and 332 on
Azure. On the EC2 host, an MSVC build of the
Windows SDK 10.0.28000.0 headers showed that the new `GetVolumeInformationByHandleW` declaration
matches them. The [power-loss test](files.md#file-systems) of NTFS ran on the same EC2 host.

On 2026-12-09, the runtime passed on an AWS EC2 c8i.xlarge with Windows Server 2025, build
`10.0.26100.33822`, at revision `9b4c5ce` (run `20261209T222924Z-10680`). `cargo xtask test` ran
441 tests of the workspace, and the doctests passed. Nextest skipped the 10 ignored cases, which
need an administrator or a second OS user. The tests include:

- The 152 cases of the driver suites, with skip-on-success and with no skip.
- The 22 cases of `rsasync::local` on `Backend::Iocp` and the same 22 on `Backend::IoRing`. One of
  them gives a stream that one worker accepted to another worker (`into_fd` and `adopt`).
- 21 runtime cases, 11 cases of the movable pool, and the `standard_futures` example.
- The native clocks: each one stayed monotonic across four threads, with a resolution of 100 ns.
- A receive that waits when the cancel of a running send aborts its connection: it ends with
  `WSAECONNABORTED` (10053), never with the end of the stream.

On 2026-12-09, the movable types passed on the same instance type and OS build, at the code of
revision `f4abeb8` (run `20261210T005841Z-95588`). `cargo xtask test --no-fail-fast` ran 492 tests
of the workspace, and the doctests passed. The tests include:

- The 22 cases of `rsasync::movable` on `Backend::Iocp` and the same 22 on `Backend::IoRing`. In
  one, another worker takes a task during its receive, and the task gets the bytes there. In
  another, a receive ends within 20 ms after its bytes come, while its home holds its thread for
  100 ms.
- A close of a local and of a movable stream that releases the bytes and the connection that no
  operation took, on each backend.
- The `movable_only` and `mixed_mode` examples, with their documented output.

On 2026-12-10, revision `28c50ed`, which puts a movable socket on the port of its first worker,
passed the same tests (493) and the doctests on an AWS EC2 c8i.4xlarge with the same OS build (run
`20261210T044127Z-96372`).

On 2026-12-13, the pipe ends, child processes, and console control events passed on an AWS EC2
c8i.2xlarge with Windows Server 2025, build `10.0.26100.34034` (run `20261213T040050Z-47584`).
`cargo xtask test --no-fail-fast` ran 508 tests of the workspace, and Nextest skipped the 10
ignored cases. The doctests passed in run `20261213T041134Z-63669`. The tests include:

- The exit code of a child, reported once through the wait completion packet, with no thread that
  waits, and `Route::Port` for `Call::WaitChild` in the report.
- A tree kill that ends a grandchild that the child started at once, before the driver took the
  child. This case ran again in run `20261213T043732Z-7842`, with a grandchild that runs until the
  kill. A child that joined its job only after it started failed it there.
- The input of a child, written while both of its outputs drain, 1 MiB each.
- 64 children, each with a receive that waits on its error stream, with no thread that waits.
- A close that kills a child with `End::Kill`, and a teardown that counts a child with
  `End::Keep`, which runs on.
- A Ctrl-Break that reaches the stream of a child, and a second one that ends the child through
  the default handler of the system, with an escalation from the second delivery.
- The refusal of a read end with no overlapped I/O, and of a write end as a read end.

On 2026-12-16 UTC, each of these native runs passed 546 tests and 63 doctests.
Each run skipped 10 tests and ignored 2 doctests.
The driver, local workers and movable workers ran the IOCP and IoRing cases.
The tests covered process trees, pipe cancellation, console interrupts, job wakes and the shutdown count of children that still ran.

| System | OS build | Runtime revision | Run |
| --- | --- | --- | --- |
| Windows 11 ARM64 | `10.0.26200.10251` | `9b90c22` | [49720699902](https://github.com/loadingalias/rsasync/actions/runs/49720699902) |
| Windows 11 ARM64 | `10.0.26200.9974` | `2360da1` | [49722023364](https://github.com/loadingalias/rsasync/actions/runs/49722023364) |
| Windows Server 2025 x86_64 | `10.0.26100.34034` | `2360da1` | `20261216T045155Z-83334` |

The ARM64 workflow revisions `c41b0ef` and `cd8f0a5` differ from the listed revisions only in the workflow.
Both runs of `2360da1` used rscrypto 0.15.0.
The 64-child pipe test passed 200 additional runs on ARM64 at `9b90c22` and 200 on x86_64 at `2360da1`.

## WebAssembly

The portable subset is the part of rsasync that runs on WebAssembly. It builds without `std`, and
it uses only `core` and `alloc`. It needs no scheduler and no driver. It has these items:

| Item | Path | Not in the subset |
| --- | --- | --- |
| The shared buffer, capacity, and time types | `rsasync::buffer`, `rsasync::capacity`, `rsasync::time` (the `rstypes` crate) | Nothing |
| The channels (see [Channels](channels.md)) | `rsasync::channel::spsc`, `mpsc`, `mpmc`, `oneshot` | The blocking forms, `send_blocking` and `recv_blocking`, which need `std` |
| The event (see [Events](channels.md#events)) | `rsasync::event` | Nothing |
| The waiting reservations (see [Wait for free units](capacity.md#wait-for-free-units)) | `rsasync::acquire` | Nothing |
| The timer storage (see [Timers](timers.md)) | `rsasync::timer` | Nothing |
| The injected clock (see [Inject the time in a test](clocks.md#inject-the-time-in-a-test)) | `rsasync::clock::InjectedClock` | `NativeClock` and `PhysicalClock`, which need `std` |

The channels, the event, and the waiting reservations are not in a published release yet.

| Target | What runs | Evidence today |
| --- | --- | --- |
| `wasm32-unknown-unknown` | The library builds of `rstypes` and `rsasync` without `std` | The builds compile. No test runs on this target |
| `wasm32-wasip1` | The unit tests of `rstypes` and `rsasync`, with both crates built without `std`, in Wasmtime | The tests pass in Wasmtime 50.0.1 on an aarch64 macOS host and on x86_64 Linux in CI |

Both targets are 32-bit and have one thread. The tests on `wasm32-wasip1` use the same code and
features as the `wasm32-unknown-unknown` build. The pinned toolchain in `rust-toolchain.toml`
includes the two targets.

### Limits

- On `wasm32-unknown-unknown`, `std` compiles, but its clocks, threads, and blocking waits fail
  when they run. The subset does not use `std`, so it cannot call them.
- A test that needs a second thread does not run on these targets. The native tests and the
  exploration tests (see [Explore concurrent code](concurrency-exploration.md)) check the
  concurrent behavior of the subset.
- Without `std`, the lock of rsasync is a spin lock. When something preempts a holder of the lock,
  the other users spin until the holder runs again. On a target with one thread, the lock never
  spins.
- The doctests do not run on WebAssembly.
- A test that panics stops its process. Nextest runs each test in a separate process, so it
  reports that test as failed, with the panic message.
- CI runs the test command in Wasmtime 50.0.1 on x86_64 Linux at each push to `main`. It does not
  run the build for `wasm32-unknown-unknown`. A WebAssembly result does not depend on the host.

### Build and test the subset

You need Wasmtime on your `PATH`; `.cargo/config.toml` makes it the test runner for
`wasm32-wasip1`. Run these commands from the repository root:

```sh
cargo build --locked -p rstypes -p rsasync --lib --target wasm32-unknown-unknown --no-default-features
cargo xtask test -p rstypes -p rsasync --target wasm32-wasip1 --no-default-features
```

`--no-default-features` builds both crates without their `std` feature, and rsasync also without
its `ntp` feature, its `driver` feature, and its `local` feature, the scheduler. The test harness uses the `std` of `wasm32-wasip1`, but the
crates under test do not. The test command passes when Nextest reports that each test passed, for
example `117 tests run: 117 passed, 0 skipped`.
