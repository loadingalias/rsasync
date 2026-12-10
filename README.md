# rsasync

rsasync is an async runtime for Rust that makes ownership explicit. It states where each task runs,
who owns each buffer, what a cancellation does, and what remains after shutdown.

- **One runtime for both models.** Thread-per-core local tasks and work-stealing movable tasks run
  under one lifecycle and one memory budget. An application does not run two runtimes to get both.
- **Completion I/O that is safe to cancel.** I/O takes owned buffers. A dropped or forgotten future
  never frees memory that the kernel can still write: the driver keeps each buffer until the kernel
  releases it.
- **Bounded by construction.** Each queue, task slot, timer, registration, and buffer has a limit,
  and its memory is charged before it grows. A refused spawn gives the future back.
- **A shutdown that reports.** Shutdown ends each task and each operation, and its report names
  what remained.
- **Physical time with a bound.** Each reading of the civil time carries its error bound and its
  source. On EC2 with the ENA PTP clock, the bound against that clock is about 1 µs, and a read
  makes no system call.
- **The driver without the scheduler.** Another runtime, or the loop of a host, can use the I/O
  driver alone.
- **Pure Rust.** No C enters a shipped build. rsasync declares only the system calls that it uses.

The workers run on io_uring or epoll on Linux, on kqueue on macOS, and on IOCP on Windows, where
the movable I/O types are TCP and UDP. The driver alone runs on each of these backends.
[Platform support](docs/content/platform-support.md) gives the evidence for each
target. rsasync is in development, and each alpha release can change the API.

rsasync is one part of a family of Rust libraries:
[rscrypto](https://github.com/loadingalias/rscrypto) (cryptography),
rsasync (runtime),
[rsnetwork](https://github.com/loadingalias/rsnetwork) (networking),
[rsauthnz](https://github.com/loadingalias/rsauthnz) (auth), and
[rscodec](https://github.com/loadingalias/rscodec) (codecs).

License: Apache-2.0.
