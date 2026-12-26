# Files on the driver

This page is the reference for files on the driver, `rsasync::driver::Driver`: open, positional and
vectored reads and writes, the exact read, direct I/O, length and space, durability, names and
directories, and close. It also tells what happens when you drop a future. Files run on io_uring
and [epoll](epoll.md) on Linux, on [kqueue](kqueue.md) on macOS, and on an
[I/O completion port](iocp.md#files) on Windows, with the reads, writes, and syncs on an
[I/O ring](iocp.md#ioring-files) where the system has one, with the same API.
[Drive the I/O driver yourself](driver-only.md) tells how to start, turn, and end the driver.
An [adapter](io-traits.md) gives a file to a crate that needs the traits of `futures-io` or `tokio::io`.

Each file operation is positional, with an explicit offset. So several operations of one file can
run at one time, and the file has no position that they share.

## Open and use a file

This example makes a file, writes to it, makes the bytes durable, reads them, closes the file, and
removes it. On epoll and kqueue, each file call is a job of a [blocking service](blocking-service.md), and on IOCP each
file call with no overlapped form, such as the open, so the example gives the driver one:

```rust
use core::num::NonZeroU64;

use rsasync::blocking::{self, Service};
use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::capacity::Budget;
use rsasync::driver::{Config, Driver, OpenOptions, SyncMode, WriteMode};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut driver = Driver::new(Config::new())?;
    // On epoll and kqueue, each file call is a job of a blocking service, and on IOCP each file
    // call with no overlapped form.
    let budget = Budget::new(NonZeroU64::new(16 << 20).unwrap());
    let service = Service::new(&budget, blocking::Config::new())?;
    driver.use_blocking(service.submitter());
    let path = std::env::temp_dir().join(format!("rsasync-file-{}", std::process::id()));

    let options = OpenOptions::new().read(true).write(true).create(true);
    let open = driver.open_file(&path, options)?;
    let file = driver.block_on(open)???;
    let write = driver.write_at(&file, Lease::from(b"hello".to_vec()), 0, WriteMode::Plain)?;
    let (written, _lease) = driver.block_on(write)??;
    assert_eq!(written?, 5);
    // The written bytes become durable.
    let sync = driver.sync(&file, SyncMode::Data)?;
    driver.block_on(sync)???;

    // A read gives the exact count, which is fewer at the end of the file.
    let read = driver.read_at(&file, Backing::from(Vec::with_capacity(64)), 0)?;
    let (read, buffer) = driver.block_on(read)??;
    assert_eq!((read?, buffer.bytes()), (5, &b"hello"[..]));

    let close = driver.close_file(file)?;
    driver.block_on(close)??;
    let unlink = driver.unlink(&path)?;
    driver.block_on(unlink)???;
    Ok(())
}
```

`OpenOptions` sets the open. Its defaults are read only, the page cache, and mode `0o666`:

| Setting | Meaning |
| --- | --- |
| `read(bool)` and `write(bool)` | The access. At least one of them is set |
| `create(bool)` | Make the file if it does not exist. It needs `write` |
| `create_new(bool)` | Make the file, and fail with `AlreadyExists` if it exists. It needs `write` |
| `truncate(bool)` | Set the length of an existing file to 0. It needs `write` |
| `mode(u32)` | The mode of a file that the open makes, less the umask. Windows has no mode: a new file takes the security of its directory |
| `cache(Cache)` | `Cache::Buffered`, through the page cache, or `Cache::Direct` (`O_DIRECT`, `F_NOCACHE` on macOS, and `FILE_FLAG_NO_BUFFERING` on Windows). See [Direct I/O](#direct-io) |

The descriptor closes on `exec`, and a Windows handle is not inherited. Options that no open can
take, and a path with a NUL byte, give `InvalidInput`. On Windows, the open lets other handles read,
write, rename, and delete the file, as on Linux and macOS. A relative path, or a path that can be
longer than `MAX_PATH` (260 units), goes to the system in its absolute verbatim form (`\\?\`, or
`\\?\UNC\` for a network path), as `std::fs` gives it, so each path that `std::fs` opens also opens
on the driver. A rename and an unlink take their paths in the same way.

## Operations

Each operation gives an `Operation` future. Turn the driver until the future is ready. The outer
`Result` of the output is `Err(Ended)` only if the driver ended first.

| Call | Borrows | Output | Refusal |
| --- | --- | --- | --- |
| `Driver::open_file(path, options)` | Nothing | `io::Result<File>` | `Refused<()>` |
| `Driver::open_file_in(&directory, path, options)` | The directory, shared | `io::Result<File>`. See [Names in a held directory](#names-in-a-held-directory) | `Refused<()>` |
| `Driver::read_at(&file, backing, offset)` | The file, shared | `(io::Result<usize>, Backing)`: the count, and the buffer with the bytes after its earlier bytes | `Refused<Backing>` |
| `Driver::read_exact_at(&file, backing, offset)` | The file, shared | `(io::Result<()>, Backing)`. See [Exact read](#exact-read) | `Refused<Backing>` |
| `Driver::read_vectored_at(&file, buffers, offset)` | The file, shared | `(io::Result<usize>, Buffers)`: the count across the buffers | `Refused<Buffers>` |
| `Driver::write_at(&file, lease, offset, mode)` | The file, shared | `(io::Result<usize>, Lease)`: the count, and the lease | `Refused<Lease>` |
| `Driver::write_vectored_at(&file, regions, offset, mode)` | The file, shared | `(io::Result<usize>, Regions)`: the count across the regions | `Refused<Regions>` |
| `Driver::file_len(&file)` | The file, shared | `io::Result<u64>` | `Refused<()>` |
| `Driver::file_device(&file)` | The file, shared | `io::Result<Device>`: the major and minor numbers of the device of its file system, on Linux and macOS | `Refused<()>` |
| `Driver::set_file_len(&file, len)` | The file, shared | `io::Result<()>`. See [Length and space](#length-and-space) | `Refused<()>` |
| `Driver::allocate(&file, offset, len, length)` | The file, shared | `io::Result<()>` | `Refused<()>` |
| `Driver::punch_hole(&file, offset, len)` | The file, shared | `io::Result<()>` | `Refused<()>` |
| `Driver::sync(&file, mode)` | The file, shared | `io::Result<()>`. See [Durability](#durability) | `Refused<()>` |
| `Driver::rename(from, to)` | Nothing | `io::Result<()>` | `Refused<()>` |
| `Driver::rename_in(&directory, from, to)` | The directory, shared | `io::Result<()>` | `Refused<()>` |
| `Driver::unlink(path)` | Nothing | `io::Result<()>` | `Refused<()>` |
| `Driver::file_range(&file, range)`, on Linux and macOS | Nothing | `io::Result<FileRange>`, at once: a range of the bytes of the file, for the send queue of a stream. See [Send a file](tcp.md#send-a-file) | None |
| `Driver::open_directory(path)` | Nothing | `io::Result<Directory>` | `Refused<()>` |
| `Driver::sync_directory(&directory)` | The directory, shared | `io::Result<()>` | `Refused<()>` |
| `Driver::close_file(file)` | Takes the file | `()`. See [Close](#close) | `Refused<File>` |
| `Driver::close_directory(directory)` | Takes the directory | `()` | `Refused<Directory>` |
| `Driver::nvme_path(&file)`, on Windows | The file, shared | `io::Result<NvmePath>`. See [Native NVMe on Windows](#native-nvme-on-windows) | `Refused<()>` |

A refusal gives a `Reason` and changes nothing: `Operations`, `Queue`, `Resource`, `Alignment`
(see [Direct I/O](#direct-io)), or `Blocking` (see [Length and space](#length-and-space)).

A read fills the capacity of the buffer after its initialized bytes. It gives 0 at or after the end
of the file. `Buffers` holds the buffers of a vectored read: the read fills each one to its
capacity before the next one, and `Buffers::into_buffers` gives them back in order. `Regions`, the
type of a vectored send, holds the leases of a vectored write. On Linux and macOS, one operation
takes only the first 1,024 buffers or regions. Its count tells how far it went.

On io_uring, the default file wait limits the idle states that the kernel can select.
With a host wake latency limit, use [`FileWait::Host`](driver-only.md#wake-latency-of-a-wait) to omit the driver timer.

## Exact read

`Driver::read_exact_at` reads into the whole capacity of the buffer after its initialized bytes, in
one read. It gives `Ok(())` when the read filled that capacity.

A read that put in fewer bytes gives an error of the kind `UnexpectedEof`. Its inner error is
`Incomplete`, and `Incomplete::read` gives the count. This happens at the end of the file, or on a
file system that gives short reads. The buffer holds the bytes that the read put in. To read the
rest, read again at the offset of the read plus that count.

## Direct I/O

`Cache::Direct` opens the file with `O_DIRECT`: the reads and writes move bytes between the device
and your buffers, with no copy in the page cache. The open reads the alignment of the file with
`statx` (`STATX_DIOALIGN`, Linux 6.1). `File::alignment` gives it: `Alignment::memory` for the
address of each buffer, and `Alignment::offset` for each file offset and each length. A file system
that does not report it gets 4096 bytes for both. A file system with no direct I/O for the file
makes the open give `Unsupported`. macOS has no `O_DIRECT`: the open turns the data cache of the
file off with `F_NOCACHE`, and the alignment is one page for both values, 16 KiB on Apple silicon.
On Windows, the open uses `FILE_FLAG_NO_BUFFERING`, and reads the sector sizes of the device with
`FileStorageInfo`: `Alignment::offset` is the logical sector, which the flag requires for each
offset and length, and `Alignment::memory` is the physical sector, which its documentation asks for
each buffer. A device that reports no sector size gets 4096 bytes.

A read or write whose buffer, length, or offset does not have that alignment refuses with
`Reason::Alignment` before the submission, and gives the buffer back. A read uses the capacity of
the buffer after its initialized bytes, so that part needs the alignment. Use a `Pool` whose slots
have the alignment:

```rust
use core::alloc::Layout;
use core::num::{NonZeroU32, NonZeroU64};

use rsasync::blocking::{self, Service};
use rsasync::buffer::{Buffer as _, Pool};
use rsasync::capacity::Budget;
use rsasync::driver::{Cache, Config, Driver, OpenOptions};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut driver = Driver::new(Config::new())?;
    let budget = Budget::new(NonZeroU64::new(16 << 20).unwrap());
    let service = Service::new(&budget, blocking::Config::new())?;
    driver.use_blocking(service.submitter());
    let path = std::env::temp_dir().join(format!("rsasync-direct-{}", std::process::id()));
    std::fs::write(&path, vec![7; 16384])?;

    let open = driver.open_file(&path, OpenOptions::new().cache(Cache::Direct))?;
    let file = driver.block_on(open)???;
    let alignment = file.alignment().expect("a direct-I/O file has its alignment");
    // Each slot starts at the memory alignment, and its size is a multiple of the offset
    // alignment.
    let align = alignment.memory().max(alignment.offset()) as usize;
    let slot = Layout::from_size_align(align.max(4096), align)?;
    let mut pool = Pool::new(&budget, NonZeroU32::MIN, slot)?;
    let read = driver.read_at(&file, pool.acquire()?, 0)?;
    let (read, buffer) = driver.block_on(read)??;
    assert_eq!(read?, slot.size());
    assert!(buffer.bytes().iter().all(|&byte| byte == 7));

    let close = driver.close_file(file)?;
    driver.block_on(close)??;
    std::fs::remove_file(&path)?;
    Ok(())
}
```

## Registered file buffers

On Linux, an io_uring driver can pin one pool. Pinning keeps the pages in memory between operations.
Use it only when repeated reads or writes justify the locked memory. Ordinary buffers remain the default.
You can use either setting of the [file table](driver-only.md#registered-files).

1. Make a `driver::FilePool` with `FilePool::new(&budget, slots, slot)`. Use the [file alignment](#direct-io).
   The alignment cannot exceed the page size. The budget pays for whole pages and pool metadata.
   `mapped_bytes()` gives the number of bytes that registration will pin.
2. Pass the pool to `driver.register_file_pool(pool)`, or to `local::file::register_pool(pool)` on a local worker.
   Success gives a [`Pool`](buffer-ownership.md#receive-into-pool-slots). Acquire its slots as usual.
3. On refusal, inspect `error.reason()`. Use `error.into_inner().into_plain()` to keep the same memory for ordinary I/O.
4. To release the pin early, finish the operations and call `driver.unregister_file_pool()` or `local::file::unregister_pool()`.
   A busy driver returns `ResourceBusy` and keeps the registration. Teardown also ends the registration.

| Refusal | Meaning |
| --- | --- |
| `Full` | This ring already has a registered pool. |
| `Register` | Linux refused the pin. Check the locked memory limit. |
| `Unsupported` | The driver uses epoll. |
| `NoDriver` | The local call has no driver on this thread. |

Single-buffer file reads and writes on the home ring use the registration.
A [UDP zero-copy send](udp.md#request-a-zero-copy-send) without control messages can use the same pool.
A [TCP zero-copy send](tcp.md#request-a-zero-copy-send) of one lease can use it too.
This includes a read after an initialized prefix and a write from a lease view.
Other rings, movable files and vectored operations use ordinary I/O.
A dropped future keeps its slot until the [terminal event](#dropped-forgotten-and-cancelled-operations).
The registration, the pool and each live slot keep the pages charged. Dropping the pool alone leaves the pin in place.
A driver that [polls](#polled-io) uses the registration only for the reads and writes that end with a poll.
Call [`Driver::teardown`](driver-only.md#end-the-driver) before dropping a busy driver.
Otherwise, a local waker can keep the ring open and the pages charged after the driver drops.

## Polled I/O

On Linux, an io_uring driver can ask an NVMe device whether a direct read or write ended, in place of a wait for
its interrupt. This removes the interrupt and the wake, but a CPU is busy while an operation runs. So it is opt-in.
Use it when a storage engine owns its device and its CPUs.

1. Give the device poll queues. Add `nvme.poll_queues=2` to the command line of the kernel, and start the host again.
   Then `cat /sys/block/nvme1n1/queue/io_poll` prints `1`.
2. Select who polls, with `Config::file_wait`, for a driver that one thread owns:
   - `FileWait::Polled`: the thread of the driver. Its wait does not sleep while such an operation runs. Use it when
     each worker has a CPU of its own.
   - `FileWait::PolledOn { cpu, idle }`: one kernel thread on `cpu`, which all workers of a runtime share. The workers
     make no system call for these operations, and they can sleep. The kernel thread uses its whole CPU until `idle`
     after the last operation. The runtime [counts this thread](runtime.md#share-cpus) in its plan.
3. Open the file with [`Cache::Direct`](#direct-io). Then check `file.polling()`, or `driver.file_polling(&file)` in a
   loop of your own.

| `Polling` | How the reads and the writes of the file end |
| --- | --- |
| `On` | With a poll. |
| `NoPollQueue` | With an interrupt, because the device has no poll queue. Do step 1. |
| `FileSystem` | With an interrupt, because the file system cannot poll. Use ext4, XFS, or the block device itself. |
| `Off` | With an interrupt, because the file uses the page cache or its driver does not poll. [epoll](epoll.md), a movable worker and a movable file never poll. |

[NVMe commands](nvme.md#rules-for-a-command) can poll too. Each other operation of the driver, such as a sync or a
receive, ends as before.

Measure your device before you give it a CPU. For random 4 KiB reads at depth 1 on Linux 7.0, `Polled` changed the
default as follows:

| Host | p50 | p99 | CPU for each read |
| --- | --- | --- | --- |
| i7ie.2xlarge | 84.0 to 75.3 µs | 94.2 to 82.9 µs | 5.8 to 75.1 µs |
| c8gd.4xlarge | 65.3 to 63.5 µs | 76.3 to 74.8 µs | 2.4 to 66.7 µs |

At depth 32 the device sets the time: p50 stayed equal, and p99 fell by 7% and 0%.
`PolledOn` stayed within 5% of the default in each of these cells.

## Length and space

`Driver::file_len` gives the length of the file (`statx`). `Driver::set_file_len` sets it: a
longer file reads as zeros after its old end.

From Linux 6.9, `set_file_len` runs on the ring (`IORING_OP_FTRUNCATE`). Before Linux 6.9, it runs
as a job of the [blocking service](blocking-service.md), because the kernel has no ring operation
for it:

- `Driver::report().route(Call::SetFileLen)` is `Route::BlockingService` on such a kernel. The
  driver knows it when it starts, before the first operation (see the
  [capability report](capability-report.md)). `Config::require(Feature::Truncate)` makes such a
  kernel refuse the driver.
- `Driver::use_blocking(submitter)` gives the driver a `Submitter` of your service. Until then, the
  change refuses with `Reason::Blocking`. A full or stopped service also refuses with
  `Reason::Blocking`, and a refusal of the allocator refuses with `Reason::Allocation`. Each
  refusal gives the value back.
- The admission of the job comes before the operation exists: its job slot, its charge, and its
  memory. An operation that waits for an operation that runs alone on its file keeps that
  admission, so an accepted operation never refuses later.
- On Linux, the job owns a duplicate of the descriptor. On macOS, it holds a reference to the open file.
  A close and a teardown wait for the job to finish.

On epoll and kqueue, each file operation is such a job, `set_file_len` too. On IOCP, each file
operation with no overlapped form is such a job, `set_file_len` too (see [Files](iocp.md#files)).
On IoRing, each file operation that the ring does not have is such a job, the hole punch too (see
[IoRing files](iocp.md#ioring-files)).

`Driver::allocate` reserves the blocks of a range (`fallocate`), so that a later write there does
not fail for space. `Length::Keep` keeps the length. `Length::Extend` makes the length the end of
the range when the range ends after it. `Driver::punch_hole` frees the blocks of a range, which then
reads as zeros, and keeps the length (`FALLOC_FL_PUNCH_HOLE` with `FALLOC_FL_KEEP_SIZE`). A block
that the range holds only in part keeps its blocks, and the bytes of the range in it become zeros.
A file system without the operation gives `Unsupported` (`EOPNOTSUPP`), as a hole punch on ramfs
does, and a range of 0 bytes gives `InvalidInput`.

On macOS, the calls are `F_PREALLOCATE` and `F_PUNCHHOLE`, with the same results and two limits: a
hole inside the file stays a hole after a preallocation, and an allocation with `Length::Extend`
runs alone on its file. HFS+, exFAT, and FAT32 have no hole punching there. See
[Preallocation](kqueue.md#preallocation) and [Hole punching](kqueue.md#hole-punching).

On Windows, a preallocation is `SetFileInformationByHandle` with `FileAllocationInfo`, and then
`FileEndOfFileInfo` for `Length::Extend`. `FileAllocationInfo` sets the allocation to its value,
and a value below the length cuts the file, so the job reads the allocation and the length first
and never sets less than either. Thus each preallocation runs alone on its file: it starts when
each other operation of the file ended, and each later one waits until it ends. Another process
that writes the file at the same time is outside that order. NTFS frees the clusters after the end
of the file at the last close of the file, so `Length::Keep` reserves them only while the file is
open, and `Length::Extend` keeps them. In a sparse file, a hole can stay a hole after a
preallocation, so a later write into it can still fail for space. A hole punch makes the file sparse (`FSCTL_SET_SPARSE`), and
then `FSCTL_SET_ZERO_DATA` frees the clusters of the range, which then reads as zeros, and keeps the
length, also for a range that ends after the end of the file. A file system without sparse files
gives `Unsupported`.

[File systems](#file-systems) gives the result of each operation on each file system that the
tests ran.

## Names in a held directory

On Linux and macOS, `open_file_in` and `rename_in` take their names relative to a `Directory` that
the driver holds (`openat` and `renameat` with its descriptor). A rename or a replacement of the
path of that directory does not move them, so `sync_directory` of the same `Directory` makes their
names durable. A path lookup can find another directory after such a rename. Each operation keeps
the directory open until it ends. `file_device` gives the device of an open file from the same
inspection as `file_len`, with no second lookup by path.

## Durability

The end of a write tells only that the kernel has the bytes. Durability is a separate result, as
this table gives:

| Result | Call | Linux | macOS | Windows |
| --- | --- | --- | --- | --- |
| Durable contents | `Driver::sync(&file, SyncMode::Data)` or `SyncMode::All` after the writes, or each write with `WriteMode::DataSync` | `fdatasync`, `fsync`, and `RWF_DSYNC` | `F_FULLFSYNC` for each of them | `FlushFileBuffers` for a sync, or on IoRing a flush entry with `FILE_FLUSH_DEFAULT`, which the SDK defines as `FlushFileBuffers`, and a write through the write-through handle of the file (`FILE_FLAG_WRITE_THROUGH`) for `WriteMode::DataSync` |
| Ordered contents: the writes before reach the media before each write after, and a power loss can lose only the last ones | `Driver::sync(&file, SyncMode::Ordered)` after the writes, or each write with `WriteMode::Ordered` | The calls of durable contents: Linux has no call that only orders | `F_BARRIERFSYNC`, which does not wait for the cache of the device: on an internal Apple SSD, about 0.25 ms against 5 ms for `F_FULLFSYNC` | The calls of durable contents |
| Durable namespace change | `Driver::sync_directory(&directory)` on the parent directory, after a create, a rename, or an unlink | `fsync` of the directory | `F_FULLFSYNC` of the directory, on APFS and HFS+. On each other file system, the sync gives `Unsupported` with no sync | `FlushFileBuffers` of the directory, on NTFS. On each other file system, the sync gives `Unsupported` with no sync |

`Driver::report().durability()` names these calls for the backend of the driver:
`Durability::Fsync` on Linux, `Durability::FullFsync` on macOS, and `Durability::FlushFileBuffers`
on Windows (see the [capability report](capability-report.md)).

On macOS, a plain `fsync` leaves the bytes in the cache of the device, so the driver never uses it
for durability. A file system with no `F_FULLFSYNC` gives `Unsupported` (see
[Durability](kqueue.md#durability)). APFS and HFS+ journal their creates, renames, and unlinks, so
the sync of a directory makes them durable there. No source states it for another file system, such
as exFAT, where `F_FULLFSYNC` of a directory also succeeds. So there the sync gives `Unsupported`,
and the driver makes no weaker sync.

On Windows, `Driver::sync_directory` is `FlushFileBuffers` of the directory, as a job of the
[blocking service](blocking-service.md), and it runs only on NTFS. MS-FSA 2.1.5.7 states that a
flush of a directory makes the directory structure durable on NTFS only, and a power-loss test kept
each name that the flush made durable ([File systems](#file-systems)). On each other file system,
such as ReFS or exFAT, the sync gives `Unsupported` with no flush. A directory sync on NTFS needs
write access to the directory, so a directory open on Windows asks for read and write access. When
the system denies write access (`ERROR_ACCESS_DENIED`), the open takes read access only, and each
other error is the error of the open. The sync of a directory that you may read but not write then
gives `PermissionDenied`, the refusal of the flush, and the driver makes no weaker flush. On Linux and
macOS, a directory opens with read access only, which is all that its sync needs.

On Windows, the open of a file with writes makes the write-through handle, so that a
`WriteMode::DataSync` write is one overlapped call, or one entry of the ring on IoRing.

A sync covers the writes that ended before it. Start it after their futures are ready.

On macOS, a separate sync sends a second job to the blocking service. For one write, use
`WriteMode::Ordered` to run the barrier in the write job. Use `WriteMode::DataSync` there
when the bytes must survive a power loss. On Linux, both modes request `RWF_DSYNC` on the write.

Syncs of one file share flushes (group commit). A sync that starts while a flush of the file runs
waits for the next flush, and that one flush serves each sync that waits, with the strongest of
their modes. So many tasks that each commit a write and a sync pay about one flush for each batch:
on an internal Apple SSD, 64 commits at a time gave 3,306 commits each second, and the same commits
in turn gave 146. A sync that waits holds its operation slot, as a sync that runs does.

To learn the namespace result of a directory before your first commit, open the directory and sync
it once when your program starts. A sync that gives `Unsupported` tells that the file system of the
directory has no qualified sync of a directory, so choose a commit that does not need one.

### Cost of an ordered sync on macOS

After a 4 KiB write on APFS, a separate `SyncMode::Ordered` took 410.7 µs at the median.
The bare `F_BARRIERFSYNC` took 411.9 µs in the same run on an Apple M1 Pro.
The comparison alternated the order of 4,000 pairs at depth one. It timed only the sync.
A separate service measurement gave a median handoff of 6.0 µs.
Device times varied between runs. Measure on your volume before you choose a commit strategy.

### Cost of a direct write

For a single durable write on Linux, use `WriteMode::DataSync`.
On io_uring, poll the write first. If it returns `Pending` and no other work waits, call `Driver::wait`.
This submits the write and waits in one ring call. Take a turn and poll the write again.

The table compares 4 KiB random writes at depth one on a 4 GiB ext4 file on local NVMe.
Both programs used direct I/O and data sync on io_uring. Neither registered the file or the buffer.
Each row gives rsasync first and fio 3.41 second.

| Host | CPU per write (µs) | Median latency (µs) |
| --- | ---: | ---: |
| x64 (i7ie.2xlarge) | 3.58 / 3.19 | 16.90 / 16.56 |
| ARM64 (c8gd.4xlarge) | 2.92 / 2.93 | 17.33 / 16.77 |

Both programs ran on one CPU with a 1 µs wake limit on Linux 7.0.0-1021-aws.
Each result covers five rounds of 40,000 writes. The latency column gives the mean of the five medians.
The driver used [`FileWait::Host`](driver-only.md#wake-latency-of-a-wait).
Without the host limit, x64 took 20.10 µs against 18.82 µs. A lower wake limit can increase idle power use.

## File systems

The results of preallocation, hole punching, and durability depend on the file system. The tests
make a volume of each file system in this table and run the cases of each operation on each backend
of the system: io_uring and epoll on Linux, kqueue on macOS, and IOCP and IoRing on Windows.
"Qualified" means that the cases gave the result that this page states. "Unsupported" means that the
operation gave `Unsupported` and changed no byte.

With the default features, the volume tests check the driver, a local worker and a movable worker.
Each writes one block with `WriteMode::DataSync` and one with `WriteMode::Ordered`.
Each calls `sync` with `SyncMode::Data`, `SyncMode::All` and `SyncMode::Ordered`.
The tests check both blocks after close and the result of a directory sync after a worker renames the file.
The separate crash tests below check which changes survive a loss of power.

| File system | System | Preallocation | Hole punching | Durable contents | Durable namespace change |
| --- | --- | --- | --- | --- | --- |
| ext4 | Linux | Qualified | Qualified | Qualified, also across a crash | Qualified, also across a crash |
| xfs | Linux | Qualified | Qualified | Qualified, also across a crash | Qualified, also across a crash |
| exFAT | Linux | Unsupported before Linux 7.1 | Unsupported | The sync gives `Ok` | The sync gives `Ok` |
| APFS | macOS | Qualified | Qualified | Qualified | Qualified |
| HFS+ | macOS | Qualified | Unsupported | Qualified | Qualified |
| exFAT | macOS | Not tested | Unsupported | The sync gives `Ok` | Unsupported |
| NTFS | Windows | Qualified | Qualified | Qualified | Qualified, also across a power loss |
| ReFS | Windows | Qualified | Qualified | Qualified | Unsupported |
| exFAT | Windows | Not tested | Unsupported | The sync gives `Ok` | Unsupported |

On ext4 and xfs, the crash test stops the file system at once after the syncs, as a power loss
does (`FS_IOC_SHUTDOWN` with `FS_SHUTDOWN_FLAGS_NOLOGFLUSH`), and then mounts it again. The bytes of
a file after a `SyncMode::Data` sync, a `SyncMode::All` sync, or a `WriteMode::DataSync` write stay,
and so do a create and a rename after the sync of their directory. A write and a rename after the last sync
are lost, so the stop is a real crash.

On NTFS, a power-loss test of 2026-11-26 stopped an AWS EC2 instance with Windows Server 2025 with
no shutdown of the system, nine times, and started it again. Before each stop, a program created
and renamed files in batches on an NTFS volume, and flushed their directory after each batch. Each
name of each flushed batch stayed: 268,320 names in all. The renames that came after the last flush
were lost in each test, although a durable record on another volume showed that each of them
ended. So the stop was a real power loss, and the flush made the names durable.

On the other file systems, a test shows only that each sync gives its result, because the system
has no such stop.

Linux has no `fallocate` on exFAT before Linux 7.1, so a preallocation there gives `Unsupported`.
On macOS, HFS+ and exFAT free the blocks that a `Length::Keep` preallocation reserved after the end
of the file at the last close of the file, as NTFS does, and APFS keeps them (a probe of the free
space on macOS 27.2.1, on 2026-11-26).

## Native NVMe on Windows

Windows Server 2025 has a native NVMe path, which sends NVMe commands to the device with no SCSI
translation, so the same reads and writes cost less. `Driver::nvme_path(&file)` tells whether that
path serves the device of a file. It runs as a job of the blocking service, and reads the driver
service of each disk of the volume of the file: `nvmedisk` for the native path. It never infers the
path from the version of Windows.

| Result | Meaning |
| --- | --- |
| `NvmePath::Native` | The native NVMe driver serves each disk of the volume |
| `NvmePath::Other` | Another driver serves a disk of the volume, for example the disk class driver `disk` over the SCSI translation of `stornvme` or of the NVMe driver of a cloud provider, or the volume has no local disk |

## Dropped, forgotten, and cancelled operations

The driver keeps the buffer of each operation until its terminal event, also after a drop or a
forget of its future.

An operation that changes the file system runs to its end when its future drops: a write, a sync,
a change of length or space, a rename, an unlink, and an open with `create`, `create_new`, or
`truncate`. Thus its effect never depends on a race with the drop. The driver keeps the lease of a
write until the kernel ends the write.

The other operations ask for a cancel when their future drops: a read, an open with none of those
options, and a length inspection. The kernel can still run such an operation. The driver releases
the buffer of a read after its end. The driver closes the file that an open gives after a drop of
its future.

`Operation::cancel` asks for a cancel and keeps the future: it gives the result later, as usual.

## Close

`Driver::close_file` takes the file. It waits until each operation of the file ends, also each
operation whose future dropped, and then closes the descriptor. A close makes nothing durable: sync
before it. `Driver::close_directory` closes a directory in the same way.

A close does not wait for a [range of the file that a stream sends](tcp.md#send-a-file). The range
keeps a descriptor of the file open until its last byte went.

## Use files from a task

A task of a [runtime](runtime.md) owner uses `rsasync::local::File` and
`rsasync::local::Directory` (Linux, macOS, and Windows). Each call takes no driver argument, and it has the meaning and
the output of its driver call. The rules of [TCP from a task](tcp.md#use-tcp-from-a-task) apply. The types are not `Send`. A call refuses with `Reason::NoDriver` on a thread with no driver, and with `Reason::Resource` on another owner. A drop closes the resource, as `close` does, with no future. The drop of a file waits, as its close does, until each
operation of the file ends.

| Local call | Driver call |
| --- | --- |
| `File::open(path, options)`, `Directory::open(path)` | `Driver::open_file`, `Driver::open_directory` |
| `file.read_at`, `read_exact_at`, `read_vectored_at` | `Driver::read_at`, `read_exact_at`, `read_vectored_at` |
| `file.write_at`, `write_vectored_at` | `Driver::write_at`, `write_vectored_at` |
| `file.len()`, `set_len(len)` | `Driver::file_len`, `set_file_len` |
| `file.allocate`, `punch_hole` | `Driver::allocate`, `punch_hole` |
| `file.sync(mode)`, `directory.sync()` | `Driver::sync`, `sync_directory` |
| `file.range(range)`, on Linux and macOS | `Driver::file_range` |
| `rename(from, to)`, `unlink(path)` | `Driver::rename`, `unlink` |
| `file.close()`, `directory.close()` | `Driver::close_file`, `close_directory` |

On an epoll worker, each file call runs on the [blocking service of the
runtime](runtime.md#the-blocking-service).

## Use files from a movable task

A movable task uses `rsasync::movable::File` and `rsasync::movable::Directory`, with
`rsasync::movable::rename` and `rsasync::movable::unlink` for names. The types are `Send`, so a file
moves with its task to each worker that polls it. The calls have the names, the meaning, and the
outputs of the local calls in [Use files from a task](#use-files-from-a-task).

A movable file owns its descriptor and takes no resource slot of a driver. Its memory is charged to
the budget of the runtime, and with no room in the budget, the open gives `OutOfMemory`. Each
operation runs at the driver of the worker that starts it, which is its home until its end:

- When another worker takes the task, an operation stays at its home, and its future gives the
  result on the new worker. The next operation starts at the driver of the new worker, also while
  the worker of the earlier operations runs a task that does not yield.
- Several operations of one file run at one time, at one home or at several, each at its own
  offset.
- A drop of the future of a read asks for a cancel. A dropped write runs to its end, as on the
  driver.
- `close()` ends after each operation of the file ended, at each home, also each one whose future
  dropped. A forgotten future does not stop the close: the count of an operation ends at its
  terminal event. A drop of the file closes the descriptor after the same operations, with no
  future.
- An allocation that runs alone on its file does so at each home: on macOS an allocation with
  `Length::Extend`, and on Windows each allocation ([Length and space](#length-and-space)). It
  starts when each other operation of the file ended, at each home, also an operation whose future
  dropped. Each operation that starts after it waits until it ends. An operation that waits stays
  at the driver of its worker and holds no thread, and the driver starts it when it can run. When
  the budget of the runtime has no room for that wait, the operation gives `OutOfMemory`.

On epoll and kqueue, each file call runs on the blocking service of the runtime, as for a local
file. On Windows, each file call takes the route of a local file
([Files](iocp.md#files) and [IoRing files](iocp.md#ioring-files)). On `Backend::Iocp`, a movable
file joins the port of the worker of its first read, write, or hole punch, and such a call on
another worker ends at the event of its call ([Movable workers](iocp.md#movable-workers)). On
`Backend::IoRing`, the ring of each worker takes the handle of the file.
