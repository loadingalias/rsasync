# Platform support

Use the [native operations](#native-operations) table to choose a backend.
At startup, check the [capability report](capability-report.md) for the actual backend, features and fallback reason.

- [Linux](#the-io_uring-driver-on-linux) on x86_64 and ARM64, [macOS on ARM64](#macos) and [Windows](#windows) have native runtime tests.
- Linux on [riscv64, powerpc64le and s390x](#linux-on-riscv64-powerpc64le-and-s390x) passed the tests in an emulator only.
- Intel macOS, [iOS](#ios) and [Android](#android) have build evidence only.
- [WebAssembly](#webassembly) supports a subset without a scheduler or I/O driver.

## Native operations

The driver, local tasks and movable tasks support the following operations except where the table limits the interface.
The [file system table](files.md#file-systems) gives the results for space allocation, sync and durability.

| Target | Backend | Operations |
| --- | --- | --- |
| Linux x86_64, ARM64, riscv64, powerpc64le and s390x | io_uring or [epoll](epoll.md) | TCP, UDP, IPC streams, files, directories, pipes, children and signals |
| macOS ARM64 | [kqueue](kqueue.md) | TCP, UDP, IPC streams, files, directories, pipes, children and signals |
| Windows x86_64 and ARM64 | [IOCP](iocp.md) | TCP, UDP, IPC streams, files, directories, pipes, children and console events |
| Windows x86_64 and ARM64 | [IoRing](iocp.md#ioring-files) | File reads, writes and syncs. The driver uses IOCP or the blocking service for other operations. |
| Windows x86_64 and ARM64 | [Registered I/O](iocp.md#registered-io) | Driver only. Outbound TCP and UDP with a destination address per datagram. |

For a socket you already own, use [datagram I/O](datagram-io.md).
The [I/O trait adapters](io-traits.md) for TCP streams and files and the [event hook](hook.md) are optional features on Linux, macOS and Windows.
A [replay](testing.md) of a test runs on Linux and macOS, over readiness and sockets in memory.
Linux also supports [packet steering](packet-steering.md) and [AF_XDP](af-xdp.md) through optional features, and [NVMe commands](nvme.md) on io_uring.

## Evidence today

The code of 0.2.0 passed on each host.
The runs on Ubuntu x86_64 and Debian ARM64 used the pinned nightly and then Rust 1.101.0. Each other run used the nightly.
The counts exclude [tests with additional host requirements](#tests-that-need-a-host-setup).

| Host | Run | Passed |
| --- | --- | --- |
| Linux x86_64, `7.0.0-1021-aws` (Ubuntu 26.04) | `20261229T223139Z-91546` | 1,330 tests, 167 doctests |
| Linux x86_64, `6.1.0-59` (Debian 12) | `20261229T223139Z-91548` | 1,330 tests, 167 doctests. On musl, 1,330 tests |
| Linux ARM64, `7.0.0-1021-aws` (Ubuntu 26.04) | `20261229T223139Z-91547` | 1,330 tests, 167 doctests. On musl, 1,330 tests |
| Linux ARM64, `6.1.0-59` (Debian 12) | `20261229T223138Z-91549` | 1,330 tests, 167 doctests |
| macOS 27.2 ARM64 | Local | 688 tests, 165 doctests |
| Windows Server 2025 x86_64 | `20261229T223136Z-91550` | 674 tests, 77 doctests |
| Windows 11 ARM64 | [CI](https://github.com/loadingalias/rsasync/actions/workflows/ci.yml) at each push | 674 tests, 77 doctests |
| WebAssembly in Wasmtime 51.0.0 | Local | 118 tests |

### Tests that need a host setup

The default workspace run skips these tests. Counts include each backend that runs the same case.
Use a disposable host for changes to users, devices, the clock or kernel settings.

| Host | Identity checks | File systems | Other requirements |
| --- | --- | --- | --- |
| macOS | 6 need root to change the peer or file owner | 3 attach APFS, HFS+ and exFAT images | None |
| Linux | 15 need root to change the peer or file owner | 4 mount ramfs or loop devices with ext4, XFS or exFAT | 6 need `fe80::1` on loopback, 6 create control groups, 2 need disabled io_uring and 1 steps the clock |
| Windows | 4 need a second account and its password | 3 attach NTFS, ReFS and exFAT virtual disks | 3 need `fe80::1` on loopback |

Select one group at a time. For example, on macOS, run the disk images in sequence.

```sh
cargo xtask test --run-ignored ignored-only -E 'test(driver::file::tests::on_)' -j 1 --no-fail-fast
```

The optional [packet steering](packet-steering.md) and [AF_XDP](af-xdp.md) tests need root. Run each one in its own network namespace with the loopback interface up.
The [NVMe](nvme.md) tests need root and a namespace that they overwrite, which `RSASYNC_NVME=ng1n1` names. One of them needs Flexible Data Placement.
The two [polled I/O](files.md#polled-io) tests need root and a block device with a poll queue, which `RSASYNC_POLLED=nullb0` names. They overwrite it.
`sudo modprobe null_blk memory_backed=1 gb=1` makes such a device in memory.
A test outside the selected group counts as skipped.

## Linux on riscv64, powerpc64le and s390x

The release after 0.2.0 adds these processors. Each feature for Linux works on them.
With stable Rust, also enable the feature `portable-only` of `rscrypto`: its fast code needs a nightly there. The driver alone does not need it.

The tests ran in QEMU 10.2.1 with the kernel of Ubuntu 26.04. No hardware ran them, and no measurement shows the speed.
The emulator of s390x is slow, so some tests there needed a longer time limit, a quiet host, or a network delay of 5 ms.

| Processor | Kernel | Memory page | Tests on glibc | Tests on musl | Tests with a [host setup](#tests-that-need-a-host-setup) |
| --- | --- | --- | --- | --- | --- |
| riscv64 | `7.0.0-43-generic` | 4 KiB | 1,334 | 1,334 | 46, and 4 for NVMe |
| powerpc64le | `7.0.0-48-generic` | 64 KiB | 1,334 | 1,334 | 46, and 4 for NVMe |
| s390x, big-endian | `7.0.0-48-generic` | 4 KiB | 1,334 | None | 46, and 4 for NVMe |

## Linux C libraries

| C library | Rust targets |
| --- | --- |
| glibc | `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `riscv64gc-unknown-linux-gnu`, `powerpc64le-unknown-linux-gnu`, `s390x-unknown-linux-gnu` |
| musl | `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `riscv64gc-unknown-linux-musl`, `powerpc64le-unknown-linux-musl` |

The [pinned toolchain](../../rust-toolchain.toml) includes the musl targets of x86_64 and ARM64.

## The io_uring driver on Linux

The default driver tries io_uring. If ring creation returns `EPERM` or `ENOSYS`, it selects [epoll](epoll.md#select-the-backend).
Set `Config::new().backend(Backend::IoUring)` to make startup fail instead.
With `kernel.io_uring_disabled=2`, both architectures and both C libraries passed these checks on Linux `7.0.0-1021-aws`.

Linux ends a ring some milliseconds after its driver, and then it interrupts one blocking call of each thread that made
the ring or used it: the caller of `build()`, and the caller of a `block_on` with I/O. A call with a timeout, such as a
socket read, then gives `ErrorKind::Interrupted`. Make the call again.

[Zero-copy sends on epoll](epoll.md#zero-copy-sends) remain experimental.
Use copy sends for adopted TCP sockets. No measurement establishes a size threshold for epoll.

### Linux CI

On each push to `main`, [CI](../../.github/workflows/ci.yml) runs both commands on x86_64 Linux.
Only the first runs doctests.

```sh
cargo xtask test
cargo xtask test --target x86_64-unknown-linux-musl
```

## Worker placement on Linux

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

CI runs the second command on x86_64 Linux.
The test harness uses the WASI standard library. Both libraries build without `std`.
The `wasm32-unknown-unknown` target has build evidence only.
