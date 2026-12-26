# NVMe commands

On Linux, `rsasync::driver::nvme` reads and writes the blocks of an NVMe namespace with commands of the
device, past the file system and the block layer. It also reads the health of the device. Use it for a
storage engine that owns a whole namespace. For other data, use [direct I/O on a file](files.md#direct-io).

It is **opt-in, no default**. Only a driver that requires `Feature::NvmeCommands` takes a command, because
the entries of its io_uring ring use two times the memory. On a host with no io_uring, the driver refuses to start.

## Write and read a block

**This program destroys the data of the first block.**

1. Run `lsblk`, and select a namespace that nothing uses. The commands of `/dev/nvme1n1` go to `/dev/ng1n1`.
2. Build the program, and run it with `sudo target/release/<name> /dev/ng1n1`. It prints the model of the
   device, and then `4096 bytes` or the size of its blocks.

```rust,no_run
use std::error::Error;
use std::fs::File;

use rsasync::buffer::{Backing, Buffer, Lease};
use rsasync::driver::nvme::Namespace;
use rsasync::driver::{Config, Feature, WriteMode};
use rsasync::runtime::Runtime;

fn main() -> Result<(), Box<dyn Error>> {
    let path = std::env::args().nth(1).ok_or("give the device")?;
    let namespace = Namespace::new(File::options().read(true).write(true).open(path)?)?;
    println!("{}", namespace.controller()?.model);

    let driver = Config::new().require(Feature::NvmeCommands);
    Runtime::builder().driver(driver).build()?.block_on(async {
        let block = vec![7; namespace.block_bytes()];
        let write = namespace.write(Lease::from(block), 0, WriteMode::DataSync, None)?;
        let (written, block) = write.await?;
        written?;

        let buffer = Backing::from(Vec::with_capacity(namespace.block_bytes()));
        let (read, buffer) = namespace.read(buffer, 0)?.await?;
        read?;
        assert_eq!(buffer.bytes(), block.bytes());
        println!("{} bytes", buffer.initialized());
        Ok(())
    })?
}
```

In [a loop of your own](driver-only.md), use `Driver::nvme_read`, `Driver::nvme_write` and `Driver::nvme_flush`.

## Get the permission

| Call | Linux 6.2 and later | Linux 6.1 |
| --- | --- | --- |
| `Namespace::new`, `controller` | The permission of the device file | `CAP_SYS_ADMIN` |
| `read`, `write`, `flush` | The permission of the device file, when the device reports the effects of the command. Else `CAP_SYS_ADMIN` | `CAP_SYS_ADMIN` |
| `health`, `placement`, `log_page` | `CAP_SYS_ADMIN` | `CAP_SYS_ADMIN` |

EBS volumes and EC2 instance storage do not report the effects.
The device file gives access to each block of the namespace, also to the blocks of its partitions.

## Rules for a command

- It moves 1 to 65,536 whole blocks. Another length gives `Reason::Alignment`. The kernel refuses more than
  `/sys/block/<name>/queue/max_hw_sectors_kb` with `InvalidInput`.
- A write with `WriteMode::DataSync` is durable at its end. After writes with `WriteMode::Plain`, call `flush`.
  A device with no `volatile_cache` needs neither.
- The page cache does not see it. Do not use the block device or a file system of the namespace at the same time.
- Nothing cancels it. The driver keeps the buffer of a dropped or forgotten future until the device ends
  the command, and a dropped write still changes the blocks.
- A buffer from a [registered file pool](files.md#registered-file-buffers) saves the kernel the pin of its pages.
- With [polled I/O](files.md#polled-io), a read or a write ends with a poll when `namespace.poll_queue()` is true. A
  flush ends with an interrupt.
- It counts a reference to the device. Open one `Namespace` for each worker.

## Place data

A device with Flexible Data Placement puts the writes of one identifier into one reclaim unit, which it
erases as a whole. Give data that you delete together one identifier. The device then moves less data.

1. Call `namespace.placement()?`. It gives `None` for a device with no placement, or when it is off. EBS
   volumes and EC2 instance storage have none.
2. Give the `id` of one of its `handles` to `write`, as its last argument. `blocks_left` tells how many blocks
   still fit in the reclaim unit, and `reclaim_unit_bytes` gives its size.
3. To see the write amplification, divide `media_written_bytes` by `host_written_bytes`.

## Read the health

`namespace.health()?` gives the warnings, the temperature, the used life and the counters of the device. A
device that does not report them, such as an EBS volume, gives `Unsupported`.
`namespace.log_page(page, &mut bytes)` reads a page that rsasync does not decode, such as page `0xC0` of the Open
Compute Project. Each of these calls waits for the device, so make it before the tasks start or on the
[blocking service](blocking-service.md).

## Handle an error

An error of the device is an `io::Error` with a `nvme::Status` in it, which `error.downcast::<Status>()` gives.
The kind `Unsupported` means that the device does not have the command, a field of it, or the log page. An
absent page never reads as zeros.
