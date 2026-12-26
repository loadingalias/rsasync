# Platform support

Use the [native operations](#native-operations) table to choose a backend.
At startup, check the [capability report](capability-report.md) for the actual backend, features and fallback reason.

- [Linux](#the-io_uring-driver-on-linux), [macOS on ARM64](#macos) and [Windows](#windows) have native runtime tests.
- Intel macOS, [iOS](#ios) and [Android](#android) have build evidence only.
- [WebAssembly](#webassembly) supports a subset without a scheduler or I/O driver.

## Native operations

The driver, local tasks and movable tasks support the following operations except where the table limits the interface.
The [file system table](files.md#file-systems) gives the results for space allocation, sync and durability.

| Target | Backend | Operations |
| --- | --- | --- |
| Linux x86_64 and ARM64, glibc and musl | io_uring or [epoll](epoll.md) | TCP, UDP, IPC streams, files, directories, pipes, children and signals |
| macOS ARM64 | [kqueue](kqueue.md) | TCP, UDP, IPC streams, files, directories, pipes, children and signals |
| Windows x86_64 and ARM64 | [IOCP](iocp.md) | TCP, UDP, IPC streams, files, directories, pipes, children and console events |
| Windows x86_64 and ARM64 | [IoRing](iocp.md#ioring-files) | File reads, writes and syncs. The driver uses IOCP or the blocking service for other operations. |
| Windows x86_64 and ARM64 | [Registered I/O](iocp.md#registered-io) | Driver only. Outbound TCP and UDP with a destination address per datagram. |

For a socket you already own, use [datagram I/O](datagram-io.md).
The [I/O trait adapters](io-traits.md) for TCP streams and files and the [event hook](hook.md) are optional features on Linux, macOS and Windows.
A [replay](testing.md) of a test runs on Linux and macOS, over readiness and sockets in memory.
Linux also supports [kernel TLS](kernel-tls.md), [packet steering](packet-steering.md) and [AF_XDP](af-xdp.md) through optional features, and [NVMe commands](nvme.md) on io_uring.

## Evidence today

Each result applies to the listed revision and target. The counts exclude [tests with additional host requirements](#tests-that-need-a-host-setup).

| Host | Revision and run | Passed |
| --- | --- | --- |
| Linux x86_64, `7.0.0-1021-aws` | `eec32bd`, `20261223T095241Z-1507` | 1,128 tests and 67 doctests on glibc |
| Linux x86_64, `6.1.0-59` (Debian 12) | `eec32bd`, `20261223T094435Z-78481` | 1,128 tests on glibc |
| Linux x86_64 | [`0ef4032`, CI](https://github.com/loadingalias/rsasync/actions/runs/51257428505/job/158331139665) | 1,121 tests on musl |
| Linux ARM64, `7.0.0-1021-aws` | `eec32bd`, `20261223T095241Z-1513` | 1,128 tests and 67 doctests on glibc |
| Linux ARM64, `6.1.0-59` (Debian 12) | `eec32bd`, `20261223T094435Z-78501` | 1,128 tests on glibc |
| macOS ARM64 | `eec32bd`, local run | 588 tests and 67 doctests |
| Windows 11 ARM64 | [`0ef4032`, CI](https://github.com/loadingalias/rsasync/actions/runs/51257428505/job/158331139115) | 580 tests and 67 doctests |
| Windows Server 2025 x86_64 | `eec32bd`, `20261223T095239Z-1520` | 584 tests and 67 doctests |

The Linux x86_64, Linux ARM64 and Windows Server runs of `eec32bd` tested its code before the commit.

On Linux ARM64, the [driver example](driver-only.md#run-the-example) matched the documented output with and without zero-copy support.
An earlier ARM64 run (`0e7979b`, `20261221T031637Z-95966`) passed 88 [Loom tests](concurrency-exploration.md).
The 77 Loom tests of `rsasync` passed again at `eec32bd` on macOS ARM64.

The [TCP close tests](tcp.md#close) at `0e7979b` checked the count against the bytes that the peer read.
They covered both completion orders on io_uring, epoll, kqueue, IOCP and the Windows IoRing backend.
Both Windows runs passed all eight Registered I/O tests.

See the [earlier host, kernel and volume results](https://github.com/loadingalias/rsasync/blob/0e7979b658819cd588fa26b3ec09ae3276aced33/docs/content/platform-support.md#native-operations) for individual runs.
Before December 3, 2026, tests used the name `rsnetwork-udp` for `rssocket`.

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

The optional [packet steering](packet-steering.md) and [AF_XDP](af-xdp.md) tests need root. Run each one in its own network namespace.
The [NVMe](nvme.md) tests need root and a namespace that they overwrite, which `RSASYNC_NVME=ng1n1` names. One of them needs Flexible Data Placement.
On Linux, load the module of [kernel TLS](kernel-tls.md) before the default run: `sudo modprobe tls`.
The refusal test of kernel TLS needs an unprivileged process with the `tls` module absent at run time.
A test outside the selected group counts as skipped.

## Linux C libraries

| C library | Rust targets |
| --- | --- |
| glibc | `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` |
| musl | `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl` |

The [pinned toolchain](../../rust-toolchain.toml) includes both musl targets.

## The io_uring driver on Linux

The default driver tries io_uring. If ring creation returns `EPERM` or `ENOSYS`, it selects [epoll](epoll.md#select-the-backend).
Set `Config::new().backend(Backend::IoUring)` to make startup fail instead.
With `kernel.io_uring_disabled=2`, both architectures and both C libraries passed these checks on Linux `7.0.0-1021-aws`.

[Zero-copy sends on epoll](epoll.md#zero-copy-sends) remain experimental.
The driver and local worker tests passed on both architectures with glibc and Linux `7.0.0-1021-aws` at `79edce9`.
Use copy sends for adopted TCP sockets. No measurement establishes a size threshold for epoll.

### Linux CI

On each push to `main`, [CI](../../.github/workflows/ci.yml) runs both commands on x86_64 Linux.
Only the first runs doctests.

```sh
cargo xtask test
cargo xtask test --target x86_64-unknown-linux-musl
```

## The runtime on Linux

[Local and movable tasks](mixed-mode.md) ran on io_uring and epoll on these glibc hosts.

| Distribution | Architecture | Kernel | Instance |
| --- | --- | --- | --- |
| Debian 12 | x86_64 | `6.1.0-56-cloud-amd64` | c8i.4xlarge, 8 cores with SMT |
| Debian 12 | aarch64 | `6.1.0-56-cloud-arm64` | c8g.4xlarge, 16 cores |
| Ubuntu 26.04 | x86_64 | `7.0.0-1018-aws` | c8i.4xlarge, 8 cores with SMT |
| Ubuntu 26.04 | aarch64 | `7.0.0-1018-aws` | c8g.4xlarge, 16 cores |

The placement tests use supplied topology data for multiple NUMA nodes and cache domains.
`Host::network_interrupts` detected one virtio interrupt in an ARM64 Linux VM.
MSI and MSI-X placement also relies on supplied data. See [scheduling](scheduling.md).

## macOS

The ARM64 runtime uses [kqueue](kqueue.md) and the [blocking service](blocking-service.md) for files.
CI checks the Intel build. The tests link with the macOS 27.2 SDK, but no Intel Mac ran them.
To link them on a Mac, run the following command.

```sh
cargo test --locked --workspace --no-run --target x86_64-apple-darwin
```

For datagram batching, see [datagram I/O](datagram-io.md).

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

CI checks and links `aarch64-linux-android` with Android NDK r30 at API level 21.
The build includes the portable subset, [epoll](epoll.md), local workers and movable workers.
No device or emulator ran the tests.

The driver always selects epoll. The runtime uses `getrandom` for its seed.
On a kernel without that call, startup returns `Cause::Seed` with `ENOSYS`. Supply a generator with `Builder::generator`.

On a Mac, set `ANDROID_NDK_HOME` to the NDK directory. On Linux, replace `darwin-x86_64` with `linux-x86_64`.

```sh
export CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/darwin-x86_64/bin/aarch64-linux-android21-clang"
cargo test --locked --workspace --no-run --target aarch64-linux-android
```

## Windows

The runtime supports `x86_64-pc-windows-msvc` and `aarch64-pc-windows-msvc`.
CI runs native tests on Windows ARM64 and checks the x86_64 build on Linux.
Windows has no reuse-port groups.

- Use [IOCP](iocp.md) for ordinary sockets. [Registered I/O](iocp.md#registered-io) requires a dedicated pool and a driver you run yourself.
- On NTFS, [IoRing](iocp.md#ioring-files) uses a version 3 ring for file reads, writes and syncs.
- Both backends use the [blocking service](iocp.md#files) for directory operations.
  IOCP uses the port for a hole punch. IoRing sends that call to the blocking service.

## Timed waits

The [deadline tests](driver-only.md#wait-until-a-deadline) checked 500 waits of 2 to 2.9 ms per clock on December 14, 2026.
No wait ended early. The table gives the 99th percentile of the delay after the deadline.
The tests did not suspend the host. Windows ARM64 passed the functional tests without a latency measurement.

| Backend | Host | p99 after the deadline |
| --- | --- | --- |
| io_uring, relative timeout | Linux 6.1, c8i.4xlarge | 14 µs |
| epoll | Linux 6.1, c8i.4xlarge | 12 µs |
| io_uring, `AbsoluteTimer` | Linux 7.0, c8i.4xlarge | 153 µs |
| epoll | Linux 7.0, c8i.4xlarge | 145 µs |
| kqueue | macOS 27.2, ARM64, debug build | 91 µs |
| IOCP | Windows Server 2025, c8i.2xlarge | 725 µs |

## WebAssembly

Disable default features to use the portable subset with `core` and `alloc`.

| Available | Guide |
| --- | --- |
| Buffers, capacity and time | [Shared types](shared-types.md) |
| Channels and events | [Channels](channels.md) |
| Waiting reservations | [Capacity](capacity.md#wait-for-free-units) |
| Timer storage and an injected clock | [Timers](timers.md), [clocks](clocks.md#inject-the-time-in-a-test) |

### Limits

Both WebAssembly targets are 32-bit and single-threaded. The subset excludes blocking waits, native clocks, physical time, workers and I/O.
Without `std`, locks spin. Use [native tests and Loom](concurrency-exploration.md) to check concurrency.
WebAssembly runs no doctests. Nextest isolates each test in its own process, so a panic fails that test.

### Build and test the subset

Use the pinned Rust toolchain and put Wasmtime on `PATH`.
The first command builds the libraries. The second runs the WASI tests in Wasmtime.

```sh
cargo build --locked -p rstypes -p rsasync --lib --target wasm32-unknown-unknown --no-default-features
cargo xtask test -p rstypes -p rsasync --target wasm32-wasip1 --no-default-features
```

CI runs the second command on x86_64 Linux. Wasmtime 50.0.1 passed 121 tests at `fad87e8`.
The test harness uses the WASI standard library. Both libraries build without `std`.
The `wasm32-unknown-unknown` target has build evidence only.
