//! NVMe commands to a namespace, past the file system and the block layer of Linux.
//!
//! The ring of the driver carries the reads, the writes, and the flushes. The other commands are system
//! calls. The numbers come from `include/uapi/linux/nvme_ioctl.h`, and the fields from the NVM Express
//! base specification 2.1 and its NVM command set.

#![expect(unsafe_code, reason = "a command names the memory that the device reads or writes")]

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use std::fs::{self, File};
use std::io;
use std::os::fd::{AsRawFd as _, OwnedFd};
use std::os::unix::fs::FileTypeExt as _;

use super::file::{self, Op, Target};
use super::polled::has_poll_queue;
use super::{Completion, Device, Driver, Feature, Held, Operation, Payload, Reason, Refused, WriteMode, out_of_memory};
use crate::buffer::{Backing, Buffer as _, BufferMut as _, Lease, WriteLoan};
use crate::ioctl::{Request, ioctl};
use crate::memory::{Arc, put};
use crate::uring::NvmeCommand;

/// `NVME_IOCTL_ID`, `NVME_IOCTL_ADMIN64_CMD`, and `NVME_IOCTL_IO64_CMD`. A request with no argument has a bit of
/// its own on powerpc64 (`arch/powerpc/include/uapi/asm/ioctl.h`).
const ID: Request = 0x4E40 | if cfg!(target_arch = "powerpc64") { 1 << 29 } else { 0 };
const ADMIN: Request = (3 << 30) | (80 << 16) | 0x4E47;
const IO: Request = ADMIN + 1;

const WRITE: u8 = 0x01;
const READ: u8 = 0x02;

/// `struct nvme_passthru_cmd64`.
#[repr(C)]
struct Call {
    command: NvmeCommand,
    result: u64,
}

const _: () = assert!(size_of::<Call>() == 80);

/// The two command words of `value`, the low one first.
const fn words(value: u64) -> [u32; 2] {
    [(value & 0xFFFF_FFFF) as u32, (value >> 32) as u32]
}

/// The namespace of an NVMe device.
///
/// ```no_run
/// use std::fs::File;
///
/// use rsasync::buffer::{Backing, Lease};
/// use rsasync::driver::nvme::Namespace;
/// use rsasync::driver::{Config, Feature, WriteMode};
/// use rsasync::runtime::Runtime;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let device = File::options().read(true).write(true).open("/dev/ng0n1")?;
/// let namespace = Namespace::new(device)?;
/// let driver = Config::new().require(Feature::NvmeCommands);
/// Runtime::builder().driver(driver).build()?.block_on(async {
///     // This write destroys the data of the first block.
///     let block = vec![7; namespace.block_bytes()];
///     let (written, _) = namespace.write(Lease::from(block), 0, WriteMode::DataSync, None)?.await?;
///     written?;
///     let buffer = Vec::with_capacity(namespace.block_bytes());
///     let (read, _buffer) = namespace.read(Backing::from(buffer), 0)?.await?;
///     read?;
///     Ok::<_, Box<dyn std::error::Error>>(())
/// })??;
/// # Ok(())
/// # }
/// ```
///
/// Each command counts a reference to the device, so open one namespace for each worker.
#[derive(Debug, Clone)]
pub struct Namespace {
    device: Arc<OwnedFd>,
    poll_queue: bool,
    id: u32,
    endurance_group: u16,
    block_shift: u8,
    blocks: u64,
}

/// What a controller tells about its device.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Controller {
    /// The serial number.
    pub serial: String,
    /// The model number.
    pub model: String,
    /// The firmware revision.
    pub firmware: String,
    /// The device has a volatile write cache: a write is durable after a flush, or with
    /// [`WriteMode::DataSync`]. Without one, each write is durable at its end.
    pub volatile_cache: bool,
}

/// The health log page of a controller (SMART).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Health {
    /// One bit for each critical warning. 0 is no warning.
    pub warnings: u8,
    /// The temperature of the device.
    pub temperature_kelvin: u16,
    /// The spare capacity that is left.
    pub spare_percent: u8,
    /// The spare capacity below which the device warns.
    pub spare_percent_min: u8,
    /// The used part of the life of the device. It can be more than 100.
    pub used_percent: u8,
    /// The bytes that the hosts read, or `None` when the device does not count them.
    pub read_bytes: Option<u128>,
    /// The bytes that the hosts wrote, or `None` when the device does not count them.
    pub written_bytes: Option<u128>,
    /// The hours with power.
    pub power_on_hours: u128,
    /// The losses of power with no shutdown.
    pub unsafe_shutdowns: u128,
    /// The errors that the device could not correct.
    pub media_errors: u128,
}

/// The Flexible Data Placement of a namespace, and the counters of its endurance group.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Placement {
    /// The bytes of a reclaim unit, which the device erases as a whole.
    pub reclaim_unit_bytes: u64,
    /// What a write can name, in the order of the placement handles of the namespace.
    pub handles: Vec<PlacementHandle>,
    /// The bytes that the hosts wrote.
    pub host_written_bytes: u128,
    /// The bytes that the device wrote to its media, also for its own moves. Divided by the bytes of the
    /// hosts, they are the write amplification.
    pub media_written_bytes: u128,
    /// The bytes that the device erased.
    pub media_erased_bytes: u128,
}

/// One placement identifier of a namespace, and the reclaim unit that its writes fill now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PlacementHandle {
    /// The identifier for [`Namespace::write`].
    pub id: u16,
    /// The blocks that fit in the reclaim unit.
    pub blocks_left: u64,
}

/// The status with which a device refused a command: its code in the bits 0 to 7, the type of the code
/// in the bits 8 to 10, and in bit 14 that a retry cannot succeed.
///
/// It is the inner error of an [`io::Error`] of a command. A command, a field, or a log page that the
/// device does not have gives the kind `Unsupported`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Status(pub u16);

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the NVMe device refused the command with the status {:#x}", self.0)
    }
}

impl core::error::Error for Status {}

impl From<Status> for io::Error {
    fn from(status: Status) -> Self {
        let kind = match status.0 & 0x7FF {
            // An invalid opcode, field, or log page.
            0x001 | 0x002 | 0x109 => io::ErrorKind::Unsupported,
            _ => io::ErrorKind::Other,
        };
        Self::new(kind, status)
    }
}

/// The end of a command: 0, a status of the device, or a negative error number.
fn ended(result: i32) -> io::Result<()> {
    match u16::try_from(result) {
        Ok(0) => Ok(()),
        Ok(status) => Err(Status(status).into()),
        Err(_) => Err(io::Error::from_raw_os_error(result.saturating_neg())),
    }
}

/// The block device of the generic character device `device`, such as `nvme0n1` for `ng0n1`.
fn block_device(device: &OwnedFd) -> Option<Device> {
    let [major, minor] = file::stat(device).ok()?.rdev;
    let path = fs::read_link(alloc::format!("/sys/dev/char/{major}:{minor}")).ok()?;
    let name = path.file_name()?.to_str()?.strip_prefix("ng")?;
    let number = fs::read_to_string(alloc::format!("/sys/class/block/nvme{name}/dev")).ok()?;
    let (major, minor) = number.trim_end().split_once(':')?;
    Some(Device {
        major: major.parse().ok()?,
        minor: minor.parse().ok()?,
    })
}

/// The bytes of a number at `at` in the data of a device.
fn number<const N: usize>(data: &[u8], at: usize) -> io::Result<[u8; N]> {
    let bytes = data.get(at..).and_then(<[u8]>::first_chunk);
    bytes.copied().ok_or_else(|| io::ErrorKind::InvalidData.into())
}

impl Namespace {
    /// The namespace of an open generic character device, such as `/dev/ng0n1`.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for a file that is no character device, `Unsupported` for a format with metadata,
    /// and the error of the system, for example for a device that is no NVMe namespace.
    pub fn new(device: File) -> io::Result<Self> {
        // The block device takes the same system calls, but no command of a ring.
        if !device.metadata()?.file_type().is_char_device() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let device = Arc::try_new(OwnedFd::from(device)).map_err(out_of_memory)?;
        // SAFETY: the request takes no argument.
        let id = unsafe { ioctl(device.as_raw_fd(), ID) };
        let poll_queue = block_device(&device).is_some_and(has_poll_queue);
        let mut namespace = Self {
            device,
            poll_queue,
            id: u32::try_from(id).map_err(|_| io::Error::last_os_error())?,
            endurance_group: 0,
            block_shift: 0,
            blocks: 0,
        };
        let data = namespace.identify(namespace.id, 0)?;
        let format = 128 + 4 * usize::from(data[26] & 0x0F | data[26] >> 1 & 0x30);
        let [metadata @ .., block_shift, _] = number::<4>(&data, format)?;
        if metadata != [0; 2] || !(9..32).contains(&block_shift) {
            return Err(io::ErrorKind::Unsupported.into());
        }
        namespace.block_shift = block_shift;
        namespace.blocks = u64::from_le_bytes(number(&data, 0)?);
        namespace.endurance_group = u16::from_le_bytes(number(&data, 102)?);
        Ok(namespace)
    }

    /// The number of blocks.
    #[must_use]
    pub const fn blocks(&self) -> u64 {
        self.blocks
    }

    /// The bytes of a block.
    #[must_use]
    pub const fn block_bytes(&self) -> usize {
        1 << self.block_shift
    }

    /// Whether the device has a poll queue. A driver that polls ([`FileWait`](super::FileWait)) then ends
    /// the reads and the writes with a poll.
    #[must_use]
    pub const fn poll_queue(&self) -> bool {
        self.poll_queue
    }

    /// Reads the facts of the controller. The call waits for the device.
    ///
    /// # Errors
    ///
    /// The error of the system or of the device.
    pub fn controller(&self) -> io::Result<Controller> {
        let data = self.identify(0, 1)?;
        // The specification fills with spaces, and some devices with zeros.
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).trim_matches([' ', '\0']).into();
        Ok(Controller {
            serial: text(&data[4..24]),
            model: text(&data[24..64]),
            firmware: text(&data[64..72]),
            volatile_cache: data[525] & 1 != 0,
        })
    }

    /// Reads the health of the device. The call waits for the device, and it needs `CAP_SYS_ADMIN`.
    ///
    /// # Errors
    ///
    /// `Unsupported` for a device that does not report its health, such as an EBS volume, and the error of
    /// the system or of the device.
    pub fn health(&self) -> io::Result<Health> {
        let mut data = [0; 512];
        self.log_page(0x02, &mut data)?;
        if data == [0; 512] {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let count = |at| number(&data, at).map(u128::from_le_bytes);
        // The device counts 1000 units of 512 bytes, and rounds up.
        let bytes = |at| count(at).map(|units| (units > 0).then(|| units.saturating_mul(512_000)));
        Ok(Health {
            warnings: data[0],
            temperature_kelvin: u16::from_le_bytes([data[1], data[2]]),
            spare_percent: data[3],
            spare_percent_min: data[4],
            used_percent: data[5],
            read_bytes: bytes(32)?,
            written_bytes: bytes(48)?,
            power_on_hours: count(128)?,
            unsafe_shutdowns: count(144)?,
            media_errors: count(160)?,
        })
    }

    /// Reads the Flexible Data Placement of the namespace, or `None` when the device has none or when it
    /// is off. The call waits for the device, and it needs `CAP_SYS_ADMIN`.
    ///
    /// # Errors
    ///
    /// The error of the system or of the device, or `InvalidData` for a log that does not hold its
    /// configuration in 4096 bytes.
    pub fn placement(&self) -> io::Result<Option<Placement>> {
        if self.identify(0, 1)?[98] & 1 << 3 == 0 {
            return Ok(None);
        }
        let group = self.endurance_group;
        // SAFETY: the feature 0x1D gives only a result: whether the placement is on, and the index of its
        // configuration.
        let mode = unsafe { self.call(ADMIN, 0x0A, 0, 0x1D | u64::from(group) << 32, &mut []) }?;
        if mode & 1 == 0 {
            return Ok(None);
        }
        // A device can refuse a buffer that is longer than its data, so read the length first.
        let mut configurations = [0; 4096];
        self.log(0, 0x20, group, &mut configurations[..16])?;
        let len = u32::from_le_bytes(number(&configurations, 4)?) as usize & !3;
        let log = configurations.get_mut(..len).ok_or(io::ErrorKind::InvalidData)?;
        self.log(0, 0x20, group, log)?;
        let mut at = 16;
        for _ in 0..mode >> 8 & 0xFF {
            at += usize::from(u16::from_le_bytes(number(&configurations, at)?));
        }
        let mut counters = [0; 64];
        self.log(0, 0x22, group, &mut counters)?;
        let count = |at| number(&counters, at).map(u128::from_le_bytes);
        let read = |handles: &mut [u8]| {
            let last = (handles.len() / 4 - 1) as u64;
            // SAFETY: the command asks for the bytes of `handles`.
            unsafe { self.call(IO, 0x12, self.id, 1 | last << 32, handles) }
        };
        let mut handles = alloc::vec![0; 16];
        read(&mut handles)?;
        handles.resize(16 + 32 * usize::from(u16::from_le_bytes(number(&handles, 14)?)), 0);
        read(&mut handles)?;
        Ok(Some(Placement {
            reclaim_unit_bytes: u64::from_le_bytes(number(&configurations, at + 16)?),
            handles: handles[16..]
                .as_chunks::<32>()
                .0
                .iter()
                .map(|handle| {
                    Ok(PlacementHandle {
                        id: u16::from_le_bytes(number(handle, 0)?),
                        blocks_left: u64::from_le_bytes(number(handle, 8)?),
                    })
                })
                .collect::<io::Result<_>>()?,
            host_written_bytes: count(0)?,
            media_written_bytes: count(16)?,
            media_erased_bytes: count(32)?,
        }))
    }

    /// Reads the first bytes of the log page `page` of the controller into `data`, for a page that this
    /// type does not decode: a page of the Open Compute Project (`0xC0`) or of the vendor. A device can
    /// refuse more bytes than the page has. The call waits for the device, and it needs `CAP_SYS_ADMIN`.
    ///
    /// # Errors
    ///
    /// `Unsupported` when the device does not have the page, `InvalidInput` when `data` is empty or no
    /// multiple of 4 bytes, and the error of the system or of the device.
    pub fn log_page(&self, page: u8, data: &mut [u8]) -> io::Result<()> {
        self.log(u32::MAX, page, 0, data)
    }

    /// Reads a log page of the scope `namespace`, with the log specific identifier `specific`.
    fn log(&self, namespace: u32, page: u8, specific: u16, data: &mut [u8]) -> io::Result<()> {
        let (words, []) = data.as_chunks::<4>() else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        let last = words.len().checked_sub(1).and_then(|last| u32::try_from(last).ok());
        let last = last.ok_or(io::ErrorKind::InvalidInput)?;
        let scope = u64::from(page) | u64::from(last) << 16 | u64::from(specific) << 48;
        // SAFETY: the command asks for the bytes of `data`.
        unsafe { self.call(ADMIN, 0x02, namespace, scope, data) }.map(drop)
    }

    /// Reads the data structure `structure` of the Identify command.
    fn identify(&self, namespace: u32, structure: u64) -> io::Result<[u8; 4096]> {
        let mut data = [0; 4096];
        // SAFETY: each structure has 4096 bytes.
        unsafe { self.call(ADMIN, 0x06, namespace, structure, &mut data) }?;
        Ok(data)
    }

    /// Runs a command that reads `data` from the device with a system call, and gives its result.
    ///
    /// # Safety
    ///
    /// The device writes at most the bytes of `data` for the opcode and `cdw10`, its words 10 and 11.
    unsafe fn call(
        &self,
        request: Request,
        opcode: u8,
        namespace: u32,
        cdw10: u64,
        data: &mut [u8],
    ) -> io::Result<u64> {
        let mut call = Call {
            command: NvmeCommand {
                opcode,
                nsid: namespace,
                addr: data.as_mut_ptr().expose_provenance() as u64,
                data_len: u32::try_from(data.len()).map_err(|_| io::ErrorKind::InvalidInput)?,
                cdw10: words(cdw10),
                ..NvmeCommand::default()
            },
            result: 0,
        };
        // SAFETY: the kernel uses `call` only during the call, and the caller gives the promise for `data`.
        match unsafe { ioctl(self.device.as_raw_fd(), request, &raw mut call) } {
            -1 => Err(io::Error::last_os_error()),
            status => ended(status).map(|()| call.result),
        }
    }

    /// The command that moves `len` bytes at `address`, or `None` for no whole number of blocks and for
    /// more blocks than one command moves.
    fn transfer(&self, opcode: u8, address: *const u8, len: usize, block: u64) -> Option<NvmeCommand> {
        // The kernel does not compare this count with the length, and a device can trust it.
        let last = u16::try_from((len >> self.block_shift).checked_sub(1)?).ok()?;
        let data_len = u32::try_from(len).ok()?;
        len.is_multiple_of(self.block_bytes()).then(|| NvmeCommand {
            opcode,
            nsid: self.id,
            addr: address.expose_provenance() as u64,
            data_len,
            cdw10: words(block),
            cdw12: [last.into(), 0],
            ..NvmeCommand::default()
        })
    }

    /// [`Driver::nvme_read`] with the driver of the owner of this thread.
    ///
    /// # Errors
    ///
    /// As for the driver, and `Reason::NoDriver` when no driver runs on this thread.
    #[cfg(local_io)]
    pub fn read(
        &self,
        buffer: Backing,
        block: u64,
    ) -> Result<Operation<'static, (io::Result<()>, Backing)>, Refused<Backing>> {
        crate::local::submit_any(buffer, |driver, buffer| driver.nvme_read(self, buffer, block))
    }

    /// [`Driver::nvme_write`] with the driver of the owner of this thread.
    ///
    /// # Errors
    ///
    /// As for [`read`](Self::read).
    #[cfg(local_io)]
    pub fn write(
        &self,
        lease: Lease,
        block: u64,
        mode: WriteMode,
        placement: Option<u16>,
    ) -> Result<Operation<'static, (io::Result<()>, Lease)>, Refused<Lease>> {
        crate::local::submit_any(lease, |driver, lease| {
            driver.nvme_write(self, lease, block, mode, placement)
        })
    }

    /// [`Driver::nvme_flush`] with the driver of the owner of this thread.
    ///
    /// # Errors
    ///
    /// As for [`read`](Self::read).
    #[cfg(local_io)]
    pub fn flush(&self) -> Result<Operation<'static, io::Result<()>>, Refused<()>> {
        crate::local::submit_any((), |driver, ()| driver.nvme_flush(self))
    }
}

impl Driver {
    /// Reads the blocks from `block` on into the free space of `buffer`, which one command fills.
    ///
    /// The kernel cannot cancel a command, so the driver keeps the buffer of a dropped or forgotten future
    /// until the device ends the command.
    ///
    /// # Errors
    ///
    /// `Reason::Unsupported` for a driver that does not require [`Feature::NvmeCommands`], and
    /// `Reason::Alignment` when the space is not 1 to 65,536 whole blocks. The future gives the error of
    /// the system or of the device, for example `InvalidInput` for more bytes than
    /// `/sys/block/<name>/queue/max_hw_sectors_kb`.
    pub fn nvme_read(
        &mut self,
        namespace: &Namespace,
        mut buffer: Backing,
        block: u64,
    ) -> Result<Operation<'static, (io::Result<()>, Backing)>, Refused<Backing>> {
        // The loan that the operation makes starts after the initialized bytes.
        let start = buffer.initialized();
        let address = buffer.as_mut_ptr().wrapping_add(start);
        let Some(command) = namespace.transfer(READ, address, buffer.capacity() - start, block) else {
            return Refused::err(Reason::Alignment, buffer);
        };
        let completion = self.start_nvme(namespace, command, buffer, |buffer, held| {
            put(&mut held.loan, Some(WriteLoan::new(buffer)));
            None
        })?;
        Ok(Operation::new(completion, |status, held| {
            let mut loan = held.loan.take()?;
            let result = ended(status);
            if result.is_ok() {
                let len = loan.capacity();
                // SAFETY: the device wrote each block of the command, which fill the loan.
                unsafe { loan.set_filled(len) };
            }
            Some((result, loan.into_inner()))
        }))
    }

    /// Writes `lease` to the blocks from `block` on, with one command. With [`WriteMode::DataSync`], the
    /// blocks are durable at its end (FUA). `placement` is the `id` of a [`PlacementHandle`].
    ///
    /// A dropped write is not cancelled: it can still change the blocks.
    ///
    /// # Errors
    ///
    /// As for [`nvme_read`](Self::nvme_read), for the bytes of `lease`.
    pub fn nvme_write(
        &mut self,
        namespace: &Namespace,
        lease: Lease,
        block: u64,
        mode: WriteMode,
        placement: Option<u16>,
    ) -> Result<Operation<'static, (io::Result<()>, Lease)>, Refused<Lease>> {
        let Some(mut command) = namespace.transfer(WRITE, lease.as_ptr(), lease.initialized(), block) else {
            return Refused::err(Reason::Alignment, lease);
        };
        if mode != WriteMode::Plain {
            command.cdw12[0] |= 1 << 30;
        }
        if let Some(id) = placement {
            // The directive of the type 2, data placement.
            command.cdw12[0] |= 2 << 20;
            command.cdw12[1] |= u32::from(id) << 16;
        }
        let completion = self.start_nvme(namespace, command, lease, |lease, _| Some(lease))?;
        Ok(Operation::new(completion, |status, held| {
            Some((ended(status), held.payload.take_lease()?))
        }))
    }

    /// Makes each write that ended before durable.
    ///
    /// # Errors
    ///
    /// `Reason::Unsupported` as for [`nvme_read`](Self::nvme_read). The future gives the error of the
    /// system or of the device.
    pub fn nvme_flush(&mut self, namespace: &Namespace) -> Result<Operation<'static, io::Result<()>>, Refused<()>> {
        let command = NvmeCommand {
            nsid: namespace.id,
            ..NvmeCommand::default()
        };
        let completion = self.start_nvme(namespace, command, (), |(), _| None)?;
        Ok(Operation::new(completion, |status, _| Some(ended(status))))
    }

    /// Starts `command`, whose memory `fill` puts in the resources of the operation. It counts as a file
    /// operation, so the driver also limits its waits for it ([`FileWait`](super::FileWait)).
    fn start_nvme<P>(
        &mut self,
        namespace: &Namespace,
        command: NvmeCommand,
        value: P,
        fill: impl FnOnce(P, &mut Held) -> Option<Lease>,
    ) -> Result<Completion, Refused<P>> {
        if !self.report.probed().contains(Feature::NvmeCommands) {
            return Refused::err(Reason::Unsupported, value);
        }
        // Linux 6.1 ends a flush, which moves no data, only with an interrupt.
        let polls = namespace.poll_queue && command.data_len > 0 && self.polled_room();
        let fd = Arc::clone(&namespace.device);
        let device = fd.as_raw_fd();
        let id = self.open_counted(&Target::Path, Op::Plain, u32::from(!polls), value, |value, held| {
            let lease = fill(value, held);
            put(&mut held.payload, Payload::Descriptor { _fd: fd, lease });
        })?;
        let ring = match &mut self.resources.polled {
            Some(polled) if polls => Some(&mut polled.ring),
            _ => self.queue.ring(),
        };
        if let Some(ring) = ring {
            // SAFETY: the resources of `id` hold the descriptor and the memory of the command until its
            // terminal event.
            let pushed = unsafe { ring.push_command(device, command, id.user_data()) };
            assert!(pushed.is_ok(), "the queue has room for the entry");
        }
        Ok(self.completion(id, false))
    }
}

// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(not(loom))]
mod tests;
