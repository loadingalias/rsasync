//! Files on the driver: open with an explicit cache mode, positional and vectored reads and
//! writes, an exact read, length, space, sync, rename, unlink, directories, and close.
//!
//! Each operation of a file is positional, so several operations of one file run at one time, and
//! the close of the file waits until each of them ends. Each operation keeps its buffer until its
//! terminal event, also after a drop of its future. A dropped write is not cancelled: it can still
//! change the file.
//!
//! On Windows, the reads, the writes, and the hole punches are overlapped calls on the port of the
//! driver, and each other operation runs on the blocking service ([`windows`]).

#[cfg(target_os = "windows")]
pub(super) mod windows;

mod group;
pub(crate) use group::Group;

use alloc::vec::Vec;
use core::alloc::AllocError;
#[cfg(unix)]
use core::ffi::{c_int, c_void};
use core::fmt;
use core::sync::atomic::Ordering;
use core::task::{Context, Poll};
#[cfg(unix)]
use std::ffi::CString;
use std::fs;
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd as _, OwnedFd as Duplicate, OwnedFd, RawFd};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt as _;
#[cfg(target_os = "windows")]
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle, OwnedHandle as Duplicate};
use std::path::Path;

// One region of a vectored read: `struct iovec` on Linux and macOS, and `WSABUF` on Windows.
#[cfg(unix)]
use rssocket::sys::IoVec as Region;

// The open flags and the structures of the file calls: the declarations of the driver on Linux,
// those of the poller on macOS, where only the file jobs of the poller make file calls, and those
// of the port on Windows.
#[cfg(target_os = "windows")]
use super::iocp::sys::{self, WsaBuf as Region};
#[cfg(linux_kernel)]
use super::polled::Polling;
#[cfg(unix)]
use super::poller;
#[cfg(target_vendor = "apple")]
use super::poller::sys;
#[cfg(target_vendor = "apple")]
use super::queue::Queue;
#[cfg(linux_kernel)]
use super::sys;
#[cfg(unix)]
use super::tcp::GATHER_MAX;
use super::tcp::{Regions, count};
use super::{
    Call, Completion, Driver, ECANCELED, Held, Kind, Medium, OpId, Operation, Owner, Payload, Reason, Refused,
    Resource, Resources, Route, Tag,
};
#[cfg(any(target_vendor = "apple", target_os = "windows"))]
use crate::blocking::Reservation;
use crate::blocking::{Job, Submitter};
use crate::buffer::{Backing, Buffer as _, BufferMut as _, Lease, WriteLoan};
use crate::memory::put;
use crate::sync::Arc;
use crate::uring::Sqe;
use crate::uring::sys::{FALLOC_FL_KEEP_SIZE, FALLOC_FL_PUNCH_HOLE, IORING_FSYNC_DATASYNC, ORDERED, RWF_DSYNC};

/// The empty path of a call on the descriptor itself.
#[cfg(linux_kernel)]
const EMPTY: &core::ffi::CStr = c"";

/// `EIO` (`include/uapi/asm-generic/errno-base.h` of Linux, and `sys/errno.h` of macOS), for a job
/// of the blocking service that gives no error number. On Windows, `ERROR_GEN_FAILURE`
/// (`winerror.h`).
#[cfg(unix)]
const EIO: i32 = 5;
#[cfg(target_os = "windows")]
const EIO: i32 = 31;
/// `EINVAL`, for options or a path that no call can take. On Windows, `ERROR_INVALID_PARAMETER`,
/// which also reads as `InvalidInput`.
#[cfg(unix)]
const EINVAL: i32 = 22;
#[cfg(target_os = "windows")]
const EINVAL: i32 = sys::ERROR_INVALID_PARAMETER;
/// `ENOMEM` (`sys/errno.h` of macOS), for an operation whose wait at the gate of its movable file
/// got no memory. On Windows, `ERROR_NOT_ENOUGH_MEMORY` (`winerror.h`). Each reads as
/// `OutOfMemory`.
#[cfg(all(movable_io, target_vendor = "apple"))]
const ENOMEM: i32 = 12;
#[cfg(all(movable_io, target_os = "windows"))]
const ENOMEM: i32 = sys::ERROR_NOT_ENOUGH_MEMORY;
/// The descriptor of an entry that names no file: `AT_FDCWD` for a path relative to the working
/// directory on Linux and macOS. A Windows call of a path takes no handle.
#[cfg(unix)]
const CWD: RawFd = sys::AT_FDCWD;
#[cfg(target_os = "windows")]
const CWD: i32 = -1;

/// A path as the system calls take it: a C string on Linux and macOS, and a NUL-terminated UTF-16
/// string on Windows.
#[cfg(unix)]
pub(crate) type Name = CString;
#[cfg(target_os = "windows")]
pub(crate) type Name = Vec<u16>;

/// The driver and its blocking jobs keep one descriptor open until the last user drops it.
#[cfg(target_vendor = "apple")]
pub(super) type Handles = alloc::sync::Arc<OwnedFd>;

#[cfg(target_vendor = "apple")]
enum JobFile {
    Local(Handles),
    #[cfg(movable_io)]
    Movable(super::PlainFd),
}

#[cfg(not(target_vendor = "apple"))]
type JobFile = Duplicate;

/// The handles of a file that the driver owns on Windows: the file, and for a file with writes a
/// second handle of the same file with `FILE_FLAG_WRITE_THROUGH`, for the durable writes
/// ([`WriteMode::DataSync`]).
#[cfg(target_os = "windows")]
#[derive(Debug)]
pub(crate) struct Handles {
    pub(crate) file: OwnedHandle,
    pub(crate) through: Option<OwnedHandle>,
}

#[cfg(target_os = "windows")]
pub(crate) use windows::Opening;

/// What the open of a movable file gives: its descriptor on Linux and macOS, and its handles on
/// Windows.
#[cfg(all(movable_io, unix))]
type Opened = OwnedFd;
#[cfg(all(movable_io, target_os = "windows"))]
type Opened = Handles;

/// The open of a file or a directory on Linux and macOS: the path and the flags of `openat`, its
/// mode, and the alignment of direct I/O of the file that the open gave.
#[cfg(unix)]
#[derive(Debug)]
pub(crate) struct Opening {
    path: CString,
    flags: c_int,
    mode: u32,
    alignment: Option<Alignment>,
    /// The descriptor that the open of a movable file gave, which its output takes.
    #[cfg(movable_io)]
    made: Option<OwnedFd>,
}

#[cfg(unix)]
impl Opening {
    /// The open of the file at `path` with `options`, or `None` for options that no open can take
    /// or a path with a NUL byte.
    fn file(path: &Path, options: OpenOptions) -> Option<Self> {
        Some(Self {
            path: name(path)?,
            flags: options.flags()?,
            mode: options.mode,
            alignment: None,
            #[cfg(movable_io)]
            made: None,
        })
    }

    /// The open of the directory at `path`, or `None` for a path with a NUL byte.
    fn directory(path: &Path) -> Option<Self> {
        Some(Self {
            path: name(path)?,
            flags: sys::O_RDONLY | sys::O_DIRECTORY | sys::O_CLOEXEC,
            mode: 0,
            alignment: None,
            #[cfg(movable_io)]
            made: None,
        })
    }
}

/// The alignment of direct I/O when the file system does not report it: one page.
#[cfg(linux_kernel)]
const PAGE: Alignment = Alignment {
    memory: 4096,
    offset: 4096,
};

/// The structure that the length inspection of a file fills: `struct statx` on Linux,
/// `struct stat` on macOS, and `FILE_STANDARD_INFO` on Windows.
#[cfg(linux_kernel)]
pub(crate) type Stat = sys::Statx;
#[cfg(target_vendor = "apple")]
pub(crate) type Stat = sys::Stat;
#[cfg(target_os = "windows")]
pub(crate) type Stat = sys::FileStandardInfo;

/// The file operation of [`Kind::File`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    /// An open of the path of [`Payload::Open`]: the result is a new descriptor, which becomes a
    /// resource of the driver or the descriptor of a movable file, as `owner` says. A direct-I/O
    /// open also reads the alignment of the file.
    Open { direct: bool, owner: Owner },
    /// A read into the loan.
    Read,
    /// A vectored read into the buffers.
    ReadVectored,
    /// A write, or a vectored write, with its mode. It gives only its result. On Windows, a durable
    /// write goes through the write-through handle of its file.
    Write(WriteMode),
    /// A hole punch. It gives only its result.
    Punch,
    /// A sync of the writes of a file. It gives only its result.
    Sync,
    /// A sync of the creates, renames, and unlinks of a directory. It gives only its result.
    SyncDirectory,
    /// An operation that gives only its result: a change of length or space, a `statx`, a rename,
    /// or an unlink.
    Plain,
    /// An operation that runs alone on its file, because it is more than one call
    /// ([`Driver::allocate`]): on macOS, a preallocation that extends the length, and on Windows,
    /// each preallocation.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    Alone,
}

impl Op {
    /// The call of the report that names the route of the operation.
    const fn call(self) -> Call {
        match self {
            Self::Read | Self::ReadVectored | Self::Write(_) => Call::FileData,
            Self::Punch => Call::PunchHole,
            Self::Sync => Call::SyncFile,
            Self::SyncDirectory => Call::SyncDirectory,
            _ => Call::File,
        }
    }
}

/// A file operation that waits on macOS and Windows until it can run, because an operation runs
/// alone on its file ([`Op::Alone`]): its operation, its file, and how it starts. A movable file
/// has no resource: the gate of its descriptor orders its operations.
#[cfg(any(target_vendor = "apple", target_os = "windows"))]
pub(super) struct Waiting {
    id: OpId,
    resource: Option<Resource>,
    op: Op,
    start: Start,
}

/// What the gate of a movable file gives a file operation at its home, on macOS and Windows.
#[cfg(all(movable_io, any(target_vendor = "apple", target_os = "windows")))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Admission {
    /// The operation passed the gate, or it has no gate, and it starts.
    Start,
    /// The operation waits at its home, which the gate wakes.
    Wait,
    /// The memory of the wait was refused, and the operation ended with `OutOfMemory`.
    Ended,
}

/// How a waiting file operation starts: as a job of the blocking service, or on Windows as an
/// overlapped entry of the port.
#[cfg(any(target_vendor = "apple", target_os = "windows"))]
enum Start {
    /// The job, with its admission, which it keeps while it waits.
    Job(Reservation<FileJob>, FileJob),
    #[cfg(target_os = "windows")]
    Port(Sqe),
}

#[cfg(any(target_vendor = "apple", target_os = "windows"))]
impl Waiting {
    /// The operation that waits.
    pub(super) const fn id(&self) -> OpId {
        self.id
    }
}

/// A file that the driver owns.
///
/// Its operations borrow it shared, so several of them run at one time, each at its own offset.
/// [`Driver::close_file`] takes it, and waits until each operation of it ends, also each operation
/// whose future dropped.
///
/// A file that is made, written, made durable, read, closed, and removed:
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use core::num::NonZeroU64;
///
/// use rsasync::blocking::{self, Service};
/// use rsasync::buffer::{Backing, Buffer as _, Lease};
/// use rsasync::capacity::Budget;
/// use rsasync::driver::{Config, Driver, OpenOptions, SyncMode, WriteMode};
///
/// let mut driver = Driver::new(Config::new())?;
/// // On epoll and kqueue, each file call is a job of a blocking service, and on IOCP each file
/// // call with no overlapped form.
/// let budget = Budget::new(NonZeroU64::new(16 << 20).unwrap());
/// let service = Service::new(&budget, blocking::Config::new())?;
/// driver.use_blocking(service.submitter());
/// let path = std::env::temp_dir().join(format!("rsasync-file-{}", std::process::id()));
///
/// let options = OpenOptions::new().read(true).write(true).create(true);
/// let open = driver.open_file(&path, options)?;
/// let file = driver.block_on(open)???;
/// let write = driver.write_at(&file, Lease::from(b"hello".to_vec()), 0, WriteMode::Plain)?;
/// let (written, _lease) = driver.block_on(write)??;
/// assert_eq!(written?, 5);
/// // The written bytes become durable.
/// let sync = driver.sync(&file, SyncMode::Data)?;
/// driver.block_on(sync)???;
///
/// // A read gives the exact count, which is fewer at the end of the file.
/// let read = driver.read_at(&file, Backing::from(Vec::with_capacity(64)), 0)?;
/// let (read, buffer) = driver.block_on(read)??;
/// assert_eq!((read?, buffer.bytes()), (5, &b"hello"[..]));
///
/// let close = driver.close_file(file)?;
/// driver.block_on(close)??;
/// let unlink = driver.unlink(&path)?;
/// driver.block_on(unlink)???;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct File {
    resource: Resource,
    alignment: Option<Alignment>,
}

impl File {
    /// The resource of the file, whose close a local type records at its drop.
    #[cfg(local_io)]
    pub(crate) const fn resource(&self) -> Resource {
        self.resource
    }

    /// The alignment of direct I/O, for a file that [`Cache::Direct`] opened. `None` for a file
    /// that uses the page cache.
    #[must_use]
    pub const fn alignment(&self) -> Option<Alignment> {
        self.alignment
    }

    /// The file of an operation of this file.
    const fn target(&self) -> Target {
        Target::Resource(self.resource, self.alignment)
    }
}

/// The file of a file operation: a file or a directory of the driver, the descriptor of a movable
/// file or directory, or none for an operation on a path.
#[derive(Debug, Clone)]
pub(crate) enum Target {
    /// An operation on a path, relative to the working directory.
    Path,
    /// A file or a directory that the driver owns, with the alignment of its direct I/O.
    Resource(Resource, Option<Alignment>),
    /// The descriptor of a movable file or directory, which no driver owns, with the alignment of
    /// its direct I/O. Each operation holds the descriptor until its terminal event, and the
    /// descriptor counts the operation until then.
    #[cfg(movable_io)]
    Plain(super::PlainFd, Option<Alignment>),
}

impl Target {
    /// Whether `other` names the same file.
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Resource(one, _), Self::Resource(two, _)) => one == two,
            #[cfg(movable_io)]
            (Self::Plain(one, _), Self::Plain(two, _)) => super::PlainFd::ptr_eq(one, two),
            _ => false,
        }
    }

    /// The resource of the file, when the driver owns it.
    const fn resource(&self) -> Option<Resource> {
        match self {
            Self::Resource(resource, _) => Some(*resource),
            _ => None,
        }
    }

    /// The alignment of the direct I/O of the file.
    pub(crate) const fn alignment(&self) -> Option<Alignment> {
        match self {
            Self::Path => None,
            Self::Resource(_, alignment) => *alignment,
            #[cfg(movable_io)]
            Self::Plain(_, alignment) => *alignment,
        }
    }

    /// Whether a transfer of `len` bytes at `address` and the file offset `offset` has the
    /// alignment of the file.
    fn allows(&self, address: usize, len: usize, offset: u64) -> bool {
        // Each value is a power of two, so a mask gives the rest of the division.
        self.alignment().is_none_or(|alignment| {
            let offset_mask = u64::from(alignment.offset) - 1;
            address & (alignment.memory as usize - 1) == 0 && (len as u64 | offset) & offset_mask == 0
        })
    }

    /// Puts the descriptor of a movable file in `held`, for the count of the operation.
    #[inline]
    pub(super) fn hold(&self, held: &mut Held) {
        #[cfg(movable_io)]
        if let Self::Plain(fd, _) = self {
            held.plain = Some(super::plain::Plain::file(fd));
        }
        #[cfg(not(movable_io))]
        let _unused = held;
    }
}

/// The device of a file system ([`Driver::file_device`]): the major and minor numbers of its
/// `st_dev`. On Linux, a block device is `/sys/dev/block/<major>:<minor>`.
#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Device {
    /// The major number.
    pub major: u32,
    /// The minor number.
    pub minor: u32,
}

/// A directory that the driver owns, for the sync that makes a create, a rename, or an unlink in
/// it durable.
#[derive(Debug)]
pub struct Directory {
    resource: Resource,
}

impl Directory {
    /// The resource of the directory, whose close a local type records at its drop.
    #[cfg(local_io)]
    pub(crate) const fn resource(&self) -> Resource {
        self.resource
    }

    /// The file of an operation of this directory.
    const fn target(&self) -> Target {
        Target::Resource(self.resource, None)
    }
}

/// The alignment that direct I/O needs, from `statx` (`STATX_DIOALIGN`, Linux 6.1). Each value is a
/// power of two.
///
/// A file system that does not report it gets 4096 bytes for both values. On macOS, both values
/// are one page: 16 KiB on Apple silicon.
///
/// A direct-I/O read into a buffer of a pool whose slots have the alignment:
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use core::alloc::Layout;
/// use core::num::{NonZeroU32, NonZeroU64};
///
/// use rsasync::buffer::{Buffer as _, Pool};
/// use rsasync::capacity::Budget;
/// use rsasync::driver::{Cache, Config, Driver, OpenOptions};
///
/// let mut driver = Driver::new(Config::new())?;
/// # let budget = Budget::new(NonZeroU64::new(16 << 20).unwrap());
/// # let service = rsasync::blocking::Service::new(&budget, rsasync::blocking::Config::new())?;
/// # driver.use_blocking(service.submitter());
/// let path = std::env::temp_dir().join(format!("rsasync-direct-{}", std::process::id()));
/// std::fs::write(&path, vec![7; 16384])?;
///
/// let open = driver.open_file(&path, OpenOptions::new().cache(Cache::Direct))?;
/// let file = driver.block_on(open)???;
/// let alignment = file.alignment().expect("a direct-I/O file has its alignment");
/// // Each slot starts at the memory alignment, and its size is a multiple of the offset
/// // alignment.
/// let align = alignment.memory().max(alignment.offset()) as usize;
/// let slot = Layout::from_size_align(align.max(4096), align)?;
/// let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
/// let mut pool = Pool::new(&budget, NonZeroU32::MIN, slot)?;
/// let read = driver.read_at(&file, pool.acquire()?, 0)?;
/// let (read, buffer) = driver.block_on(read)??;
/// assert_eq!(read?, slot.size());
/// assert!(buffer.bytes().iter().all(|&byte| byte == 7));
/// # let close = driver.close_file(file)?;
/// # driver.block_on(close)??;
/// # std::fs::remove_file(&path)?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Alignment {
    memory: u32,
    offset: u32,
}

impl Alignment {
    /// The bytes to which the address of each buffer is aligned.
    #[must_use]
    pub const fn memory(self) -> u32 {
        self.memory
    }

    /// The bytes to which each file offset and each length is aligned.
    #[must_use]
    pub const fn offset(self) -> u32 {
        self.offset
    }
}

/// How the reads and writes of a file use the page cache.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum Cache {
    /// Through the page cache.
    #[default]
    Buffered,
    /// Between the device and the buffers of the caller, with no copy in the page cache
    /// (`O_DIRECT`, `F_NOCACHE` after the open on macOS, and `FILE_FLAG_NO_BUFFERING` on Windows).
    /// Each buffer, length, and offset has the [`Alignment`] of the file.
    Direct,
}

/// How [`Driver::open_file`] opens a file. The defaults: read only, through the page cache, and mode
/// `0o666` (less the umask) for a file that the open makes. On Windows, the open lets other handles
/// read, write, rename, and delete the file, as on Linux and macOS, and a file that the open makes
/// takes the security of its directory, with no mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenOptions {
    read: bool,
    write: bool,
    create: bool,
    create_new: bool,
    truncate: bool,
    mode: u32,
    cache: Cache,
}

impl OpenOptions {
    /// Read only, through the page cache, and mode `0o666`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            read: true,
            write: false,
            create: false,
            create_new: false,
            truncate: false,
            mode: 0o666,
            cache: Cache::Buffered,
        }
    }

    /// Opens for reads.
    #[must_use]
    pub const fn read(self, read: bool) -> Self {
        Self { read, ..self }
    }

    /// Opens for writes.
    #[must_use]
    pub const fn write(self, write: bool) -> Self {
        Self { write, ..self }
    }

    /// Makes the file if it does not exist. It needs writes.
    #[must_use]
    pub const fn create(self, create: bool) -> Self {
        Self { create, ..self }
    }

    /// Makes the file, and fails if it exists. It needs writes.
    #[must_use]
    pub const fn create_new(self, create_new: bool) -> Self {
        Self { create_new, ..self }
    }

    /// Sets the length of an existing file to 0. It needs writes.
    #[must_use]
    pub const fn truncate(self, truncate: bool) -> Self {
        Self { truncate, ..self }
    }

    /// The mode of a file that the open makes, less the umask. Windows has no mode.
    #[must_use]
    pub const fn mode(self, mode: u32) -> Self {
        Self { mode, ..self }
    }

    /// How the reads and writes use the page cache.
    #[must_use]
    pub const fn cache(self, cache: Cache) -> Self {
        Self { cache, ..self }
    }

    /// The flags of `openat`, or `None` for options that no open can take, as for
    /// `std::fs::OpenOptions`.
    #[cfg(unix)]
    fn flags(self) -> Option<c_int> {
        let access = match (self.read, self.write) {
            (true, false) => sys::O_RDONLY,
            (false, true) => sys::O_WRONLY,
            (true, true) => sys::O_RDWR,
            (false, false) => return None,
        };
        if !self.write && (self.create || self.create_new || self.truncate) {
            return None;
        }
        let mut flags = access | sys::O_CLOEXEC;
        if self.create_new {
            flags |= sys::O_CREAT | sys::O_EXCL;
        } else if self.create {
            flags |= sys::O_CREAT;
        }
        if self.truncate {
            flags |= sys::O_TRUNC;
        }
        // macOS has no such flag: the open turns the cache of the file off after the call.
        #[cfg(linux_kernel)]
        if self.cache == Cache::Direct {
            flags |= sys::O_DIRECT;
        }
        Some(flags)
    }
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self::new()
    }
}

/// The ordering or durability that [`Driver::sync`] gives. On macOS, `Data` and `All` are `F_FULLFSYNC`, which also
/// writes the cache of the device to its media: a plain `fsync` of macOS leaves the bytes in that
/// cache. On Windows, each mode is `FlushFileBuffers`, which writes the contents and the metadata
/// of the file and the cache of the device.
///
/// Syncs of one file share flushes: a sync that starts while a flush of the file runs waits for
/// the next flush, and that one flush serves each sync that waits, with the strongest of their
/// modes. So each sync covers each write that ended before it started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    /// The contents, and the metadata that a later read needs, such as the length (`fdatasync`).
    Data,
    /// The contents and all metadata (`fsync`).
    All,
    /// The writes before the sync reach the media before each write after it, with no wait for
    /// the media: `F_BARRIERFSYNC` on macOS, much faster than `F_FULLFSYNC`. A power loss can lose
    /// the last writes, never only an earlier one. Linux and Windows have no such call, so there
    /// it is [`Data`](Self::Data), which is durable.
    Ordered,
}

impl SyncMode {
    /// The flags of the sync entry.
    const fn flags(self) -> u32 {
        match self {
            Self::Data => IORING_FSYNC_DATASYNC,
            Self::All => 0,
            Self::Ordered => IORING_FSYNC_DATASYNC | ordered(),
        }
    }
}

/// The flag that makes a sync or a data-sync write ordered on macOS, and none elsewhere.
const fn ordered() -> u32 {
    if cfg!(target_vendor = "apple") { ORDERED } else { 0 }
}

/// The result that a write must give before it ends.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    /// The write ends when the kernel has the bytes. A later [`Driver::sync`] makes them durable.
    #[default]
    Plain,
    /// The write ends when its bytes are durable, as with a `fdatasync` after it (`RWF_DSYNC`). On
    /// macOS, the job of the write makes an `F_FULLFSYNC` after it. On Windows, the write goes
    /// through a second handle of the file with `FILE_FLAG_WRITE_THROUGH`, which the open makes for
    /// a file with writes.
    DataSync,
    /// The write ends when its bytes are ordered before each later write, as with a
    /// [`SyncMode::Ordered`] after it: on macOS, the job of the write makes an `F_BARRIERFSYNC`
    /// after it. Elsewhere it is [`DataSync`](Self::DataSync).
    Ordered,
}

impl WriteMode {
    const fn flags(self) -> u32 {
        match self {
            Self::Plain => 0,
            Self::DataSync => RWF_DSYNC,
            Self::Ordered => RWF_DSYNC | ordered(),
        }
    }
}

/// Whether [`Driver::allocate`] changes the length of the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Length {
    /// The length stays the same, also when the range ends after it (`FALLOC_FL_KEEP_SIZE`).
    Keep,
    /// The length becomes the end of the range when the range ends after it.
    Extend,
}

/// An exact read that ended before the end of its buffer: at the end of the file, or on a file
/// system that gives short reads. The buffer holds the bytes that the read put in. Continue at
/// the offset of the read plus [`read`](Self::read).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Incomplete {
    read: usize,
}

impl Incomplete {
    /// The bytes that the read put in the buffer.
    #[must_use]
    pub const fn read(self) -> usize {
        self.read
    }
}

impl fmt::Display for Incomplete {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the read ended after {} bytes, before the end of its buffer",
            self.read
        )
    }
}

impl core::error::Error for Incomplete {}

/// The buffers of a vectored read, in order: the read fills each one after its initialized bytes,
/// up to its capacity, before the next one. On Linux and macOS, one read fills only the first 1,024
/// buffers.
#[derive(Debug)]
pub struct Buffers {
    loans: Vec<WriteLoan<Backing>>,
    /// The iovec array of the read, whose capacity the pushes reserve.
    vectors: Vec<Region>,
}

#[expect(unsafe_code, reason = "the array holds only addresses of memory that the loans own")]
#[expect(
    clippy::non_send_fields_in_send_ty,
    reason = "the raw pointers name only the loans of this value"
)]
// SAFETY: `vectors` holds only addresses of the capacity of `loans`, which this value owns, and
// only the kernel writes through them, during a read whose resources the home keeps. A move to
// another thread moves that memory with them, and a backing is `Send`.
unsafe impl Send for Buffers {}

impl Buffers {
    /// Makes an empty set with room for `buffers` buffers.
    #[must_use]
    pub fn with_capacity(buffers: usize) -> Self {
        Self {
            loans: Vec::with_capacity(buffers),
            vectors: Vec::with_capacity(buffers),
        }
    }

    /// Adds `buffer` after the others.
    pub fn push(&mut self, buffer: Backing) {
        self.loans.push(WriteLoan::new(buffer));
        self.vectors
            .reserve(self.loans.len().saturating_sub(self.vectors.len()));
    }

    /// The buffers, in order, each with the bytes that reads put in.
    #[must_use]
    pub fn into_buffers(self) -> Vec<Backing> {
        self.loans.into_iter().map(WriteLoan::into_inner).collect()
    }

    /// The iovec array of the capacity of the buffers, and its length: at most [`GATHER_MAX`]
    /// buffers on Unix. The count of the read reports the part that it filled. Its capacity holds
    /// the array, so it allocates nothing.
    fn vectors(&mut self) -> (*const Region, u32) {
        self.vectors.clear();
        #[cfg(unix)]
        self.vectors
            .extend(self.loans.iter_mut().take(GATHER_MAX).map(|loan| Region {
                iov_base: loan.as_mut_ptr().cast::<c_void>(),
                iov_len: loan.capacity(),
            }));
        // A `WSABUF` holds at most `u32::MAX` bytes, so a larger buffer takes a prefix, and the
        // count of the read reports it.
        #[cfg(target_os = "windows")]
        self.vectors.extend(self.loans.iter_mut().map(|loan| Region {
            len: u32::try_from(loan.capacity()).unwrap_or(u32::MAX),
            buf: loan.as_mut_ptr().cast(),
        }));
        (
            self.vectors.as_ptr(),
            u32::try_from(self.vectors.len()).unwrap_or(u32::MAX),
        )
    }

    /// Records that a read filled the first `count` bytes of the capacity, in order.
    #[expect(unsafe_code, reason = "the kernel initialized the bytes that the result counts")]
    fn fill(&mut self, count: usize) {
        let mut rest = count;
        for loan in &mut self.loans {
            let filled = rest.min(loan.capacity());
            // SAFETY: the read named the capacity of each loan in order, and the kernel wrote
            // `count` bytes from the start, so it initialized the first `filled` bytes of this one.
            unsafe { loan.set_filled(filled) };
            rest -= filled;
        }
    }

    /// Whether each region of the read has the alignment of `file` at `offset`.
    fn aligned(&mut self, file: &Target, offset: u64) -> bool {
        self.loans
            .iter_mut()
            .all(|loan| file.allows(loan.as_mut_ptr().addr(), loan.capacity(), offset))
    }
}

/// The home finishes the file operation `op` of `held` at its terminal event, whose result is
/// `result`: an open makes its descriptor a resource, and a read records the bytes that it put in.
#[expect(
    unsafe_code,
    reason = "the kernel gave the descriptor, and initialized the bytes that the result counts"
)]
pub(super) fn finish(held: &mut Held, op: Op, result: i32, abandoned: bool, resources: &mut Resources) {
    #[cfg(movable_io)]
    super::plain::file_ended(held);
    let Ok(count) = usize::try_from(result) else {
        return;
    };
    match op {
        #[cfg(unix)]
        Op::Open { direct, owner } => {
            // SAFETY: the kernel gave a new descriptor, which only this operation names.
            let fd = unsafe { OwnedFd::from_raw_fd(result) };
            if abandoned {
                // No caller takes the file, so the drop closes it.
                return;
            }
            let alignment = match direct.then(|| alignment(&fd)).transpose() {
                Ok(alignment) => alignment,
                Err(kind) => {
                    held.error = Some(kind);
                    return;
                }
            };
            // The descriptor of a movable file stays with the open, and its output takes it.
            #[cfg(movable_io)]
            if owner == Owner::Movable {
                if let Payload::Open(opening) = &mut held.payload {
                    (opening.made, opening.alignment) = (Some(fd), alignment);
                }
                return;
            }
            #[cfg(not(movable_io))]
            let Owner::Driver = owner;
            #[cfg(linux_kernel)]
            let polling = match &mut resources.polled {
                Some(polled) if direct => polled.polling(&fd),
                _ => Polling::Off,
            };
            #[cfg(linux_kernel)]
            let accepted = resources.adopt(fd, Medium::File);
            #[cfg(target_vendor = "apple")]
            let accepted = {
                let Ok(file) = Handles::try_new(fd) else {
                    held.error = Some(io::ErrorKind::OutOfMemory);
                    return;
                };
                resources.adopt_handles(file, Medium::File)
            };
            match accepted {
                Ok(resource) => {
                    #[cfg(linux_kernel)]
                    {
                        resources.slots[resource.index() as usize].polling = polling;
                    }
                    held.accepted = Some(resource);
                    if let Payload::Open(opening) = &mut held.payload {
                        opening.alignment = alignment;
                    }
                }
                Err((_, _closed)) => held.error = Some(io::ErrorKind::OutOfMemory),
            }
        }
        // The job of the open read the alignment, and made the write-through handle.
        #[cfg(target_os = "windows")]
        Op::Open { owner, .. } => {
            // SAFETY: the job gave the number of a new handle, which only this operation names.
            let file = unsafe { OwnedHandle::from_raw_handle(windows::handle(result)) };
            let through = match &mut held.payload {
                Payload::Open(opening) => opening.through.take(),
                _ => None,
            };
            if abandoned {
                // No caller takes the file, so the drops close its handles.
                return;
            }
            let handles = Handles { file, through };
            // The handles of a movable file stay with the open, and its output takes them.
            #[cfg(movable_io)]
            if owner == Owner::Movable {
                if let Payload::Open(opening) = &mut held.payload {
                    opening.made = Some(handles);
                }
                return;
            }
            #[cfg(not(movable_io))]
            let Owner::Driver = owner;
            match resources.adopt_handles(handles, Medium::File, true) {
                Ok(resource) => held.accepted = Some(resource),
                Err((_, _closed)) => held.error = Some(io::ErrorKind::OutOfMemory),
            }
        }
        Op::Read => {
            if let Some(loan) = held.loan.as_mut() {
                // SAFETY: the read named the capacity of the loan, and the kernel wrote `count`
                // bytes at its start, at most that capacity.
                unsafe { loan.set_filled(count) };
            }
        }
        Op::ReadVectored => {
            if let Payload::Buffers(buffers) = &mut held.payload {
                buffers.fill(count);
            }
        }
        Op::Write(_) | Op::Punch | Op::Sync | Op::SyncDirectory | Op::Plain => {}
        #[cfg(any(target_vendor = "apple", target_os = "windows"))]
        Op::Alone => {}
    }
}

/// A file operation reached its terminal event: the driver and its file, `resource`, count one
/// running operation less, and the close of the file goes on when no other runs.
pub(super) fn ended(resources: &mut Resources, pending: &mut Vec<Resource>, resource: Option<Resource>) {
    // Each start of an operation counted it, and this is its one terminal event.
    resources.file_operations -= 1;
    if let Some(resource) = resource
        && let Some(owned) = resources.get(resource)
    {
        owned.running -= 1;
        if owned.directions.needs_home() {
            pending.push(resource);
        }
    }
}

/// The attributes that the kernel has of the open file `fd`, with its alignment of direct I/O. It
/// never waits for a remote server.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the call writes only the structure")]
pub(super) fn stat(fd: &OwnedFd) -> Result<Stat, io::ErrorKind> {
    let mut stat = Stat::default();
    // SAFETY: the path is an empty C string, the flags name the descriptor itself, and the call
    // writes only `stat`, which is a `struct statx`.
    let result = unsafe {
        sys::syscall(
            sys::SYS_STATX,
            fd.as_raw_fd(),
            EMPTY.as_ptr(),
            sys::AT_EMPTY_PATH | sys::AT_STATX_DONT_SYNC,
            sys::STATX_TYPE | sys::STATX_DIOALIGN,
            &raw mut stat,
        )
    };
    if result < 0 {
        return Err(io::Error::last_os_error().kind());
    }
    Ok(stat)
}

/// The block device of the bytes of the open file `fd`: the file itself, or the device of its file
/// system.
#[cfg(linux_kernel)]
pub(super) fn data_device(fd: &OwnedFd) -> Result<Device, io::ErrorKind> {
    let stat = stat(fd)?;
    let block = stat.mode & sys::S_IFMT == sys::S_IFBLK;
    let [major, minor] = if block { stat.rdev } else { stat.dev };
    Ok(Device { major, minor })
}

/// The alignment of direct I/O of the open file `fd`.
#[cfg(linux_kernel)]
fn alignment(fd: &OwnedFd) -> Result<Alignment, io::ErrorKind> {
    let stat = stat(fd)?;
    if stat.mask & sys::STATX_DIOALIGN == 0 {
        return Ok(PAGE);
    }
    // A file system with no direct I/O for the file reports 0, which is no power of two.
    if !(stat.dio_mem_align.is_power_of_two() && stat.dio_offset_align.is_power_of_two()) {
        return Err(io::ErrorKind::Unsupported);
    }
    Ok(Alignment {
        memory: stat.dio_mem_align,
        offset: stat.dio_offset_align,
    })
}

/// Turns the data cache of the open file `fd` off (`F_NOCACHE`), and gives the alignment of its
/// direct I/O: one page, as `sysconf` gives it. xnu moves a transfer whose address, offset, and
/// length are multiples of a page between the device and the buffer, with no copy in the cache.
#[cfg(target_vendor = "apple")]
#[expect(
    unsafe_code,
    reason = "the command takes one `int` argument, and `sysconf` takes no pointer"
)]
fn alignment(fd: &OwnedFd) -> Result<Alignment, io::ErrorKind> {
    // SAFETY: the command takes one `int` argument.
    if unsafe { sys::fcntl(fd.as_raw_fd(), sys::F_NOCACHE, 1_i32) } < 0 {
        return Err(io::Error::last_os_error().kind());
    }
    // SAFETY: the call takes no pointer.
    let page = u32::try_from(unsafe { sys::sysconf(sys::_SC_PAGESIZE) }).map_err(|_| io::ErrorKind::Unsupported)?;
    Ok(Alignment {
        memory: page,
        offset: page,
    })
}

/// The length of a file in the structure of its inspection.
#[cfg(linux_kernel)]
fn length(stat: &Stat) -> io::Result<u64> {
    if stat.mask & sys::STATX_SIZE == 0 {
        return Err(io::ErrorKind::Unsupported.into());
    }
    Ok(stat.size)
}

/// The length of a file in the structure of its inspection.
#[cfg(target_vendor = "apple")]
fn length(stat: &Stat) -> io::Result<u64> {
    u64::try_from(stat.st_size).map_err(|_| io::ErrorKind::InvalidData.into())
}

/// The length of a file in the structure of its inspection.
#[cfg(target_os = "windows")]
fn length(stat: &Stat) -> io::Result<u64> {
    u64::try_from(stat.end).map_err(|_| io::ErrorKind::InvalidData.into())
}

/// The C string of `path`, or `None` when it holds a NUL byte.
#[cfg(unix)]
fn name(path: &Path) -> Option<Name> {
    CString::new(path.as_os_str().as_bytes()).ok()
}

/// The UTF-16 string of `path`, or `None` when it holds a NUL unit.
#[cfg(target_os = "windows")]
fn name(path: &Path) -> Option<Name> {
    windows::wide(path)
}

/// The result of an operation that gives no value, or the error of the home.
fn done(result: i32, held: &Held) -> io::Result<()> {
    if let Some(kind) = held.error {
        return Err(kind.into());
    }
    count(result).map(|_| ())
}

/// The output of the open of a file.
pub(crate) fn file_opened(result: i32, held: &mut Held) -> Option<io::Result<File>> {
    Some(opened(result, held).map(|(resource, alignment)| File { resource, alignment }))
}

/// The output of the open of a directory.
pub(crate) fn directory_opened(result: i32, held: &mut Held) -> Option<io::Result<Directory>> {
    Some(opened(result, held).map(|(resource, _)| Directory { resource }))
}

/// The output of the open of a movable file or directory: its descriptor or its handles, and the
/// alignment of its direct I/O.
#[cfg(movable_io)]
pub(crate) fn movable_opened(result: i32, held: &mut Held) -> io::Result<(Opened, Option<Alignment>)> {
    count(result)?;
    if let Some(kind) = held.error {
        return Err(kind.into());
    }
    let Payload::Open(opening) = &mut held.payload else {
        return Err(io::ErrorKind::InvalidData.into());
    };
    let fd = opening.made.take().ok_or(io::ErrorKind::InvalidData)?;
    Ok((fd, opening.alignment))
}

/// The output of a read: the bytes that it put in, and the buffer with them.
pub(crate) fn read(result: i32, held: &mut Held) -> Option<(io::Result<usize>, Backing)> {
    Some((count(result), held.loan.take()?.into_inner()))
}

/// The output of a read that fills its buffer: `Ok` for a full buffer, and else `UnexpectedEof`
/// with [`Incomplete`], and the buffer with the bytes.
pub(crate) fn read_exact(result: i32, held: &mut Held) -> Option<(io::Result<()>, Backing)> {
    let loan = held.loan.take()?;
    let wanted = submitted(loan.capacity()) as usize;
    let read = match count(result) {
        Ok(read) if read == wanted => Ok(()),
        Ok(read) => Err(io::Error::new(io::ErrorKind::UnexpectedEof, Incomplete { read })),
        Err(error) => Err(error),
    };
    Some((read, loan.into_inner()))
}

/// The output of a vectored read: the bytes that it put in, and the buffers with them.
pub(crate) fn read_vectored(result: i32, held: &mut Held) -> Option<(io::Result<usize>, Buffers)> {
    let Payload::Buffers(buffers) = core::mem::take(&mut held.payload) else {
        return None;
    };
    Some((count(result), buffers))
}

/// The output of a write: the bytes that it wrote, and the lease.
pub(crate) fn written(result: i32, held: &mut Held) -> Option<(io::Result<usize>, Lease)> {
    Some((count(result), held.payload.take_lease()?))
}

/// The output of a vectored write: the bytes that it wrote, and the regions.
pub(crate) fn written_regions(result: i32, held: &mut Held) -> Option<(io::Result<usize>, Regions)> {
    let Payload::Regions(regions) = core::mem::take(&mut held.payload) else {
        return None;
    };
    Some((count(result), regions))
}

/// The output of the inspection of the length of a file.
pub(crate) fn length_of(result: i32, held: &mut Held) -> Option<io::Result<u64>> {
    let Payload::Stat(stat) = &held.payload else {
        return None;
    };
    Some(count(result).and_then(|_| length(stat)))
}

/// The output of a device inspection: the device of the file system of the file.
#[cfg(unix)]
fn device_of(result: i32, held: &mut Held) -> Option<io::Result<Device>> {
    let Payload::Stat(stat) = &held.payload else {
        return None;
    };
    #[cfg(linux_kernel)]
    let device = {
        let [major, minor] = stat.dev;
        Device { major, minor }
    };
    // `major` and `minor` of `<sys/types.h>` on macOS.
    #[cfg(target_vendor = "apple")]
    let device = Device {
        major: stat.st_dev.cast_unsigned() >> 24,
        minor: stat.st_dev.cast_unsigned() & 0xff_ffff,
    };
    Some(count(result).map(|_| device))
}

/// The output of an operation that gives no value: its result, or the error of the home.
pub(crate) fn finished(result: i32, held: &mut Held) -> Option<io::Result<()>> {
    Some(done(result, held))
}

/// The resource and the alignment of a file that an open gave.
fn opened(result: i32, held: &Held) -> io::Result<(Resource, Option<Alignment>)> {
    count(result)?;
    if let Some(kind) = held.error {
        return Err(kind.into());
    }
    let alignment = match &held.payload {
        Payload::Open(opening) => opening.alignment,
        _ => None,
    };
    held.accepted
        .map(|resource| (resource, alignment))
        .ok_or_else(|| io::ErrorKind::OutOfMemory.into())
}

/// The length of the submission of a transfer of `len` bytes. Linux moves at most about 2 GiB in
/// one call, and the rest of the bytes stay for the next one.
fn submitted(len: usize) -> u32 {
    u32::try_from(len).unwrap_or(u32::MAX)
}

/// Polls the job of an operation, for [`Driver::poll_jobs`].
fn poll_job(held: Option<&mut Held>, cx: &Context<'_>) -> Option<i32> {
    let Payload::Job(job) = &mut held?.payload else {
        return None;
    };
    match job.poll(cx) {
        Poll::Ready(result) => Some(result.unwrap_or(-ECANCELED)),
        Poll::Pending => None,
    }
}

/// Whether the file operation `op` can start on the file of `owned` on macOS and Windows, with
/// `waiting` of its operations that wait: no operation that runs alone runs, and such an operation
/// starts only when no other operation of the file runs.
#[cfg(any(target_vendor = "apple", target_os = "windows"))]
fn free(owned: &super::Owned, table: &crate::table::Table<Tag>, op: Op, waiting: usize) -> bool {
    let exclusive = owned.exclusive.is_some_and(|id| table.runs(id));
    let others = (owned.running as usize).saturating_sub(waiting);
    !exclusive && (op != Op::Alone || others == 0)
}

/// The job keeps its descriptor open even if the driver drops before the call ends.
struct FileJob {
    sqe: Sqe,
    _fd: Option<JobFile>,
}

impl Job for FileJob {
    type Output = i32;

    #[cfg(unix)]
    fn run(self) -> i32 {
        poller::run_file(&self.sqe)
    }

    #[cfg(target_os = "windows")]
    fn run(self) -> i32 {
        windows::run_file(&self.sqe)
    }
}

/// The number of the descriptor `fd` in an entry.
#[cfg(linux_kernel)]
fn raw(fd: &Duplicate) -> Option<i32> {
    Some(fd.as_raw_fd())
}

/// The number of the handle `fd` in an entry, or `None` for a handle with significant bits above
/// the low 32.
#[cfg(target_os = "windows")]
fn raw(fd: &Duplicate) -> Option<i32> {
    windows::number(fd.as_raw_handle())
}

/// Whether the native NVMe path of Windows Server 2025 serves the device of a file
/// ([`Driver::nvme_path`]). The driver reads the driver service of the device node of each disk of
/// the volume of the file, never the version of the system.
#[cfg(target_os = "windows")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum NvmePath {
    /// The native NVMe driver (`nvmedisk`) serves each disk of the volume: an NVMe command goes to
    /// the device with no SCSI translation, so each read and write costs less.
    Native,
    /// Another driver serves a disk of the volume, for example the disk class driver (`disk`) over
    /// the SCSI translation of `stornvme` or of the NVMe driver of a cloud provider, or the volume
    /// has no local disk, as a network share has none.
    Other,
}

/// The handle of a file with `handles` for `op`: the write-through handle for a durable write,
/// where the file has one.
#[cfg(target_os = "windows")]
fn handle(handles: &Handles, op: Op) -> &OwnedHandle {
    match (op, &handles.through) {
        (Op::Write(WriteMode::DataSync), Some(through)) => through,
        _ => &handles.file,
    }
}

/// The waker of the driver: it wakes the driver, also in a wait, at the end of a job of the
/// blocking service and at the return of a slot of the provided pool.
struct DriverWaker {
    wake: super::WakeHandle,
    #[cfg(target_vendor = "apple")]
    registrar: poller::Registrar,
}

/// The waker of the driver whose shared state is `shared`. The driver makes it with its other
/// state, so [`Driver::use_blocking`] and a wait for a slot of its pool allocate nothing.
pub(super) fn driver_waker(
    shared: &Arc<super::Shared>,
    #[cfg(target_vendor = "apple")] Queue::Soft(poller): &Queue,
) -> Result<core::task::Waker, AllocError> {
    let waker = alloc::sync::Arc::try_new(DriverWaker {
        wake: super::WakeHandle(Arc::clone(shared)),
        #[cfg(target_vendor = "apple")]
        registrar: poller.registrar(),
    })?;
    Ok(core::task::Waker::from(waker))
}

impl alloc::task::Wake for DriverWaker {
    fn wake(self: alloc::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &alloc::sync::Arc<Self>) {
        // Release each reply before the wake. The read-modify-write keeps the release
        // sequence of other jobs that finished before the same check.
        self.wake.0.jobs_woken.fetch_or(true, Ordering::Release);
        #[cfg(target_vendor = "apple")]
        if self.registrar.notify().is_ok() {
            return;
        }
        self.wake.wake();
    }
}

impl Driver {
    /// Pins one pool on this ring. Local reads and writes can use any part of a slot.
    /// Movable files, vectored I/O and other rings still use ordinary buffers.
    /// A driver that polls ([`FileWait::Polled`](super::FileWait::Polled)) pins the pool only for the
    /// transfers that end with a poll.
    ///
    /// # Errors
    ///
    /// Returns the pool with [`Reason::Full`] if a pool already occupies the ring,
    /// [`Reason::Unsupported`] on epoll, or [`Reason::Register`] if Linux refuses the pin.
    #[cfg(linux_kernel)]
    pub fn register_file_pool(
        &mut self,
        pool: super::FilePool,
    ) -> Result<crate::buffer::Pool, Refused<super::FilePool>> {
        let Some(ring) = self.file_ring() else {
            return Refused::err(Reason::Unsupported, pool);
        };
        if ring.fixed.is_some() {
            return Refused::err(Reason::Full, pool);
        }
        ring.register_pool(pool)
            .map_err(|value| Refused::new(Reason::Register, value))
    }

    /// Unpins the pool before teardown. Each live slot stays usable for ordinary I/O.
    ///
    /// # Errors
    ///
    /// Returns `ResourceBusy` while operations run, `Unsupported` on epoll or the kernel error.
    /// A refusal keeps the registration.
    #[cfg(linux_kernel)]
    pub fn unregister_file_pool(&mut self) -> io::Result<()> {
        if self.busy() {
            return Err(io::ErrorKind::ResourceBusy.into());
        }
        self.file_ring().ok_or(io::ErrorKind::Unsupported)?.unregister_pool()
    }

    /// Gives the driver the blocking service of `submitter`, for the operations that the kernel
    /// has no ring operation for ([`Route::BlockingService`]), and for the file ranges of the send
    /// queues. The driver keeps the submitter, and each such operation is one job of the service.
    pub fn use_blocking(&mut self, submitter: Submitter) {
        #[cfg(unix)]
        self.file_sends.use_service(&submitter);
        self.blocking = Some(submitter);
    }

    /// `range` of the bytes of `file`, for the send queue of a stream
    /// ([`Driver::admit_file`]). Each call on Linux duplicates the descriptor of the file. To send
    /// one file many times, clone the range, or share one descriptor with
    /// [`FileRange::new`](super::FileRange::new).
    ///
    /// # Errors
    ///
    /// `Unsupported` for a file with [`Cache::Direct`], whose transfers cannot start at each byte,
    /// `NotFound` for a file of another driver, the error of the duplicate, or `OutOfMemory`.
    #[cfg(unix)]
    pub fn file_range(&mut self, file: &File, range: core::ops::Range<u64>) -> io::Result<super::FileRange> {
        if file.alignment.is_some() {
            return Err(io::ErrorKind::Unsupported.into());
        }
        #[cfg(target_vendor = "apple")]
        let shared = self.resources.get(file.resource).and_then(|owned| owned.file.clone());
        #[cfg(linux_kernel)]
        let shared = self
            .duplicate(file.resource)
            .transpose()?
            .map(alloc::sync::Arc::try_new)
            .transpose()
            .map_err(super::out_of_memory)?;
        Ok(super::FileRange::new(shared.ok_or(io::ErrorKind::NotFound)?, range))
    }

    /// Opens the file at `path` with `options` (`IORING_OP_OPENAT`). The descriptor closes on
    /// `exec`. A [`Cache::Direct`] open also reads the [`Alignment`] of the file. An open that
    /// creates or truncates changes the file system, so a drop of its future does not cancel it:
    /// it runs to its end. A drop of the future of another open asks for a cancel. The driver
    /// closes a file that an open gives after a drop of its future.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation. The future gives an error of the
    /// system, `InvalidInput` for options that no open can take or a path with a NUL byte,
    /// `Unsupported` for direct I/O on a file system without it, or `OutOfMemory` when each
    /// resource slot of the driver is in use.
    pub fn open_file(
        &mut self,
        path: &Path,
        options: OpenOptions,
    ) -> Result<Operation<'static, io::Result<File>>, Refused<()>> {
        let completion = self.begin_open_file(&Target::Path, path, options, Owner::Driver)?;
        Ok(Operation::new(completion, file_opened))
    }

    /// Opens the file at `path` relative to `directory`, as [`Driver::open_file`] opens a path
    /// (`openat` with the descriptor of `directory`). A rename or a replacement of the path of
    /// `directory` does not change where the open looks, so the sync of `directory` makes a name
    /// that the open makes durable. The operation keeps `directory` open until it ends.
    ///
    /// # Errors
    ///
    /// As for [`Driver::open_file`], and [`Reason::Resource`] for a directory of another driver.
    #[cfg(unix)]
    pub fn open_file_in<'a>(
        &mut self,
        directory: &'a Directory,
        path: &Path,
        options: OpenOptions,
    ) -> Result<Operation<'a, io::Result<File>>, Refused<()>> {
        let completion = self.begin_open_file(&directory.target(), path, options, Owner::Driver)?;
        Ok(Operation::new(completion, file_opened))
    }

    /// Starts the open of the file at `path` relative to `base` with `options`, for a file of
    /// `owner`.
    pub(crate) fn begin_open_file(
        &mut self,
        base: &Target,
        path: &Path,
        options: OpenOptions,
        owner: Owner,
    ) -> Result<Completion, Refused<()>> {
        let op = Op::Open {
            direct: options.cache == Cache::Direct,
            owner,
        };
        // An open that changes the file system runs to its end.
        let changes = options.create || options.create_new || options.truncate;
        self.begin_open(base, Opening::file(path, options), op, !changes)
    }

    /// Opens the directory at `path` (`O_DIRECTORY`, and `FILE_FLAG_BACKUP_SEMANTICS` on Windows),
    /// for [`Driver::sync_directory`]. The open changes nothing, so a drop of its future asks for a
    /// cancel.
    ///
    /// # Errors
    ///
    /// As for [`Driver::open_file`]: the future gives `NotADirectory` for a path that is not a
    /// directory.
    pub fn open_directory(&mut self, path: &Path) -> Result<Operation<'static, io::Result<Directory>>, Refused<()>> {
        let completion = self.begin_open_directory(path, Owner::Driver)?;
        Ok(Operation::new(completion, directory_opened))
    }

    /// Starts the open of the directory at `path`, for a directory of `owner`.
    pub(crate) fn begin_open_directory(&mut self, path: &Path, owner: Owner) -> Result<Completion, Refused<()>> {
        let op = Op::Open { direct: false, owner };
        self.begin_open(&Target::Path, Opening::directory(path), op, true)
    }

    /// Reads into the capacity of `buffer` after its initialized bytes, from the file offset
    /// `offset` (`IORING_OP_READ`). The future gives the bytes that the read put in, which are
    /// fewer at the end of the file, and 0 at or after it, and the buffer with them. A drop of the
    /// future asks for a cancel, and the driver keeps the buffer until the read ends.
    ///
    /// # Errors
    ///
    /// A refusal, with the buffer, when the driver has no room for the operation, and
    /// [`Reason::Alignment`] for a direct-I/O file when the buffer, its capacity, or the offset
    /// does not have the alignment of the file.
    #[inline]
    pub fn read_at<'a>(
        &mut self,
        file: &'a File,
        buffer: Backing,
        offset: u64,
    ) -> Result<Operation<'a, (io::Result<usize>, Backing)>, Refused<Backing>> {
        let completion = self.begin_read(&file.target(), buffer, offset)?;
        Ok(Operation::new(completion, read))
    }

    /// Reads into the whole capacity of `buffer` after its initialized bytes, from the file offset
    /// `offset`, as [`Driver::read_at`] does, in one read. The future gives `Ok` when the read
    /// filled the capacity. A read that put in fewer bytes gives an error of the kind
    /// `UnexpectedEof` whose inner error is [`Incomplete`], with the count, and the buffer holds
    /// those bytes. A drop of the future asks for a cancel, as for [`Driver::read_at`].
    ///
    /// # Errors
    ///
    /// As for [`Driver::read_at`].
    #[inline]
    pub fn read_exact_at<'a>(
        &mut self,
        file: &'a File,
        buffer: Backing,
        offset: u64,
    ) -> Result<Operation<'a, (io::Result<()>, Backing)>, Refused<Backing>> {
        let completion = self.begin_read(&file.target(), buffer, offset)?;
        Ok(Operation::new(completion, read_exact))
    }

    /// Reads into the capacity of each buffer of `buffers`, in order, from the file offset
    /// `offset` (`IORING_OP_READV`). The future gives the bytes that the read put in, and the
    /// buffers with them. A drop of the future asks for a cancel, as for [`Driver::read_at`].
    ///
    /// # Errors
    ///
    /// As for [`Driver::read_at`], for each buffer.
    pub fn read_vectored_at<'a>(
        &mut self,
        file: &'a File,
        buffers: Buffers,
        offset: u64,
    ) -> Result<Operation<'a, (io::Result<usize>, Buffers)>, Refused<Buffers>> {
        let completion = self.begin_read_vectored(&file.target(), buffers, offset)?;
        Ok(Operation::new(completion, read_vectored))
    }

    /// Starts a vectored read of `file` into `buffers` from `offset`.
    pub(crate) fn begin_read_vectored(
        &mut self,
        file: &Target,
        mut buffers: Buffers,
        offset: u64,
    ) -> Result<Completion, Refused<Buffers>> {
        if !buffers.aligned(file, offset) {
            return Err(self.misaligned(file, buffers));
        }
        let start = |mut buffers: Buffers, fd, held: &mut Held| {
            let (vectors, count) = buffers.vectors();
            held.payload = Payload::Buffers(buffers);
            Sqe::readv(fd, vectors, count).at(offset)
        };
        self.begin_file(file, Op::ReadVectored, buffers, start, true)
    }

    /// Writes the bytes of `lease` at the file offset `offset`, with `mode` (`IORING_OP_WRITE`).
    /// The future gives the bytes that the write wrote, and the lease. A drop of the future does
    /// not cancel the write: it can still change the file, and the driver keeps the lease until it
    /// ends.
    ///
    /// # Errors
    ///
    /// A refusal, with the lease, when the driver has no room for the operation, and
    /// [`Reason::Alignment`] for a direct-I/O file when the bytes or the offset do not have the
    /// alignment of the file.
    #[inline]
    pub fn write_at<'a>(
        &mut self,
        file: &'a File,
        lease: Lease,
        offset: u64,
        mode: WriteMode,
    ) -> Result<Operation<'a, (io::Result<usize>, Lease)>, Refused<Lease>> {
        let completion = self.begin_write(&file.target(), lease, offset, mode)?;
        Ok(Operation::new(completion, written))
    }

    /// Starts a write of the bytes of `lease` into `file` at `offset`, with `mode`.
    #[inline]
    pub(crate) fn begin_write(
        &mut self,
        file: &Target,
        lease: Lease,
        offset: u64,
        mode: WriteMode,
    ) -> Result<Completion, Refused<Lease>> {
        let len = submitted(lease.initialized());
        if !file.allows(lease.as_ptr().addr(), len as usize, offset) {
            return Err(self.misaligned(file, lease));
        }
        let start = |lease: Lease, fd, held: &mut Held| {
            let sqe = Sqe::write(fd, lease.as_ptr(), len);
            put(&mut held.payload, Payload::Lease(lease));
            sqe.at(offset).with_rw_flags(mode.flags())
        };
        self.begin_file(file, Op::Write(mode), lease, start, false)
    }

    /// Writes the bytes of each region of `regions`, in order, at the file offset `offset`, with
    /// `mode` (`IORING_OP_WRITEV`), as [`Driver::write_at`] writes one lease. A drop of the future
    /// does not cancel the write.
    ///
    /// # Errors
    ///
    /// As for [`Driver::write_at`], for each region.
    pub fn write_vectored_at<'a>(
        &mut self,
        file: &'a File,
        regions: Regions,
        offset: u64,
        mode: WriteMode,
    ) -> Result<Operation<'a, (io::Result<usize>, Regions)>, Refused<Regions>> {
        let completion = self.begin_write_vectored(&file.target(), regions, offset, mode)?;
        Ok(Operation::new(completion, written_regions))
    }

    /// Starts a write of the bytes of `regions`, in order, into `file` at `offset`, with `mode`.
    pub(crate) fn begin_write_vectored(
        &mut self,
        file: &Target,
        regions: Regions,
        offset: u64,
        mode: WriteMode,
    ) -> Result<Completion, Refused<Regions>> {
        let aligned = regions
            .leases()
            .iter()
            .all(|lease| file.allows(lease.as_ptr().addr(), lease.initialized(), offset));
        if !aligned {
            return Err(self.misaligned(file, regions));
        }
        let start = |mut regions: Regions, fd, held: &mut Held| {
            let (vectors, count) = regions.vectors();
            held.payload = Payload::Regions(regions);
            Sqe::writev(fd, vectors, count).at(offset).with_rw_flags(mode.flags())
        };
        self.begin_file(file, Op::Write(mode), regions, start, false)
    }

    /// The length of `file` in bytes (`IORING_OP_STATX`, and `fstat` on macOS). A drop of the
    /// future asks for a cancel.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation. The future gives an error of the
    /// system.
    pub fn file_len<'a>(&mut self, file: &'a File) -> Result<Operation<'a, io::Result<u64>>, Refused<()>> {
        let completion = self.begin_len(&file.target())?;
        Ok(Operation::new(completion, length_of))
    }

    /// The device of the file system that holds `file`, from the inspection of
    /// [`Driver::file_len`], with no lookup of a path. A drop of the future asks for a cancel.
    ///
    /// # Errors
    ///
    /// As for [`Driver::file_len`].
    #[cfg(unix)]
    pub fn file_device<'a>(&mut self, file: &'a File) -> Result<Operation<'a, io::Result<Device>>, Refused<()>> {
        let completion = self.begin_len(&file.target())?;
        Ok(Operation::new(completion, device_of))
    }

    /// How the reads and the writes of `file` end, which the driver found at the open. A file of another
    /// driver gives [`Polling::Off`].
    #[cfg(linux_kernel)]
    #[must_use]
    pub fn file_polling(&mut self, file: &File) -> Polling {
        self.resources
            .get(file.resource)
            .map_or(Polling::Off, |owned| owned.polling)
    }

    /// Starts the inspection of the length of `file`.
    pub(crate) fn begin_len(&mut self, file: &Target) -> Result<Completion, Refused<()>> {
        // The job of another backend makes an `fstat` of the descriptor of the entry into its
        // structure, and on Windows a `GetFileInformationByHandleEx` of the handle. It reads no path.
        let start = |(), fd, held: &mut Held| {
            held.payload = Payload::Stat(Stat::default());
            let Payload::Stat(stat) = &mut held.payload else {
                return Sqe::nop();
            };
            let stat = (&raw mut *stat).cast();
            cfg_select! {
                linux_kernel => Sqe::statx(
                    fd,
                    EMPTY.as_ptr().cast(),
                    sys::AT_EMPTY_PATH.cast_unsigned(),
                    sys::STATX_SIZE,
                    stat,
                ),
                _ => Sqe::statx(fd, core::ptr::null(), 0, 0, stat),
            }
        };
        self.begin_file(file, Op::Plain, (), start, true)
    }

    /// Sets the length of `file` to `len` bytes: a longer file reads as zeros after its old end.
    /// It runs on the ring with `IORING_OP_FTRUNCATE` (Linux 6.9), and else as a job of the
    /// blocking service ([`Route::BlockingService`]). A drop of the future does not cancel it.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, and [`Reason::Blocking`] when the
    /// change runs on the blocking service and the driver has none, or the service refused the
    /// job, or [`Reason::Allocation`] when the allocator refused it. The future gives an error of
    /// the system.
    pub fn set_file_len<'a>(&mut self, file: &'a File, len: u64) -> Result<Operation<'a, io::Result<()>>, Refused<()>> {
        let completion = self.begin_set_len(&file.target(), len)?;
        Ok(Operation::new(completion, finished))
    }

    /// Starts the change of the length of `file` to `len` bytes.
    pub(crate) fn begin_set_len(&mut self, file: &Target, len: u64) -> Result<Completion, Refused<()>> {
        // The ring has the call from Linux 6.9, and on epoll and kqueue it is a file job.
        let entry = self.report.route(Call::SetFileLen) == Route::Ring
            || self.report.route(Call::File) == Route::BlockingService;
        if entry {
            return self.begin_file(file, Op::Plain, (), |(), fd, _| Sqe::ftruncate(fd, len), false);
        }
        let job = move |fd: Duplicate| match fs::File::from(fd).set_len(len) {
            Ok(()) => 0,
            Err(error) => -error.raw_os_error().unwrap_or(EIO),
        };
        self.begin_job(file, job)
    }

    /// Reserves blocks for `len` bytes from `offset` of `file` (`IORING_OP_FALLOCATE`), so that a
    /// later write there does not fail for space. With [`Length::Extend`], the length becomes the
    /// end of the range when the range ends after it. A drop of the future does not cancel it.
    ///
    /// On macOS, `F_PREALLOCATE` reserves blocks only after the physical end of the file: the job
    /// asks for the blocks from the allocated bytes to the end of the range, all of them or none.
    /// A hole before the physical end stays a hole, so a later write into it can still fail for
    /// space. Then `ftruncate` makes the length for [`Length::Extend`]. The two calls are not one
    /// change, so such an allocation runs alone on its file: it starts when each other operation
    /// of the file ended, and each later one waits until it ends. Another process that writes the
    /// file at the same time is outside that order, as for each `ftruncate`.
    ///
    /// On Windows, the job sets `FileAllocationInfo`, and then `FileEndOfFileInfo` for
    /// [`Length::Extend`]. A value of `FileAllocationInfo` below the length cuts the file, so the
    /// job reads the allocation and the length first, and each preallocation runs alone on its
    /// file, as above. NTFS frees the clusters after the end of the file at its last close, so
    /// [`Length::Keep`] reserves them only while the file is open. In a sparse file, a hole can stay
    /// a hole.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation. The future gives an error of the
    /// system, for example `Unsupported` on a file system without preallocation, `StorageFull`
    /// when the space is not free, and `InvalidInput` for 0 bytes.
    pub fn allocate<'a>(
        &mut self,
        file: &'a File,
        offset: u64,
        len: u64,
        length: Length,
    ) -> Result<Operation<'a, io::Result<()>>, Refused<()>> {
        let completion = self.begin_allocate(&file.target(), offset, len, length)?;
        Ok(Operation::new(completion, finished))
    }

    /// Starts the allocation of the blocks of `len` bytes from `offset` of `file`, with `length`.
    pub(crate) fn begin_allocate(
        &mut self,
        file: &Target,
        offset: u64,
        len: u64,
        length: Length,
    ) -> Result<Completion, Refused<()>> {
        let mode = match length {
            Length::Keep => FALLOC_FL_KEEP_SIZE,
            Length::Extend => 0,
        };
        #[cfg(target_vendor = "apple")]
        let op = match length {
            Length::Keep => Op::Plain,
            Length::Extend => Op::Alone,
        };
        // `FileAllocationInfo` sets the allocation, and a value below the length cuts the file, so
        // the job reads both first, and no write of the driver can end between the calls.
        #[cfg(target_os = "windows")]
        let op = Op::Alone;
        #[cfg(linux_kernel)]
        let op = Op::Plain;
        self.begin_fallocate(file, op, mode, offset, len)
    }

    /// Frees the blocks of `len` bytes from `offset` of `file`, which then read as zeros, and
    /// keeps the length (`IORING_OP_FALLOCATE` with `FALLOC_FL_PUNCH_HOLE` and
    /// `FALLOC_FL_KEEP_SIZE`). A block that the range holds only in part keeps its blocks, and the
    /// bytes of the range in it become zeros. A drop of the future does not cancel it.
    ///
    /// On macOS, `F_PUNCHHOLE` frees the whole blocks of the file system in the range, and then
    /// the job writes zeros into the bytes of the range in its first and last block, before the
    /// end of the file. On Windows, the punch makes the file sparse (`FSCTL_SET_SPARSE`), and then
    /// `FSCTL_SET_ZERO_DATA` frees the clusters of the range, both overlapped calls on the port. On
    /// [`Backend::IoRing`](super::Backend::IoRing), the file is not on the port, so the two calls
    /// run as a job of the blocking service ([`Call::PunchHole`]).
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation. The future gives an error of the
    /// system: `Unsupported` (`EOPNOTSUPP`, and `ENOTTY` on macOS) on a file system without hole
    /// punching, before the operation changes a byte, and `InvalidInput` for 0 bytes.
    pub fn punch_hole<'a>(
        &mut self,
        file: &'a File,
        offset: u64,
        len: u64,
    ) -> Result<Operation<'a, io::Result<()>>, Refused<()>> {
        let completion = self.begin_punch(&file.target(), offset, len)?;
        Ok(Operation::new(completion, finished))
    }

    /// Starts the hole punch of `len` bytes from `offset` of `file`.
    pub(crate) fn begin_punch(&mut self, file: &Target, offset: u64, len: u64) -> Result<Completion, Refused<()>> {
        self.begin_fallocate(file, Op::Punch, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, offset, len)
    }

    /// Orders the completed writes of `file` or makes them durable, as [`SyncMode`] specifies.
    /// On macOS, [`SyncMode::Ordered`] uses `F_BARRIERFSYNC`. A power loss can still lose the
    /// last writes. Use [`SyncMode::Data`] or [`SyncMode::All`] for `F_FULLFSYNC`.
    ///
    /// The io_uring backend uses `IORING_OP_FSYNC`. Windows uses `FlushFileBuffers`. On
    /// [`Backend::IoRing`](super::Backend::IoRing), it is a flush entry of the I/O ring with
    /// `FILE_FLUSH_DEFAULT`, which the SDK defines as `FlushFileBuffers`, for each mode. A drop of
    /// the future does not cancel it.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation. The future gives the system
    /// error. On macOS, a file system that lacks the requested command gives `Unsupported`.
    /// The driver never makes a weaker sync in its place.
    pub fn sync<'a>(&mut self, file: &'a File, mode: SyncMode) -> Result<Operation<'a, io::Result<()>>, Refused<()>> {
        let completion = self.begin_sync(&file.target(), mode)?;
        Ok(Operation::new(completion, finished))
    }

    /// Starts the sync of the writes of `file` by `mode`.
    pub(crate) fn begin_sync(&mut self, file: &Target, mode: SyncMode) -> Result<Completion, Refused<()>> {
        self.begin_grouped(file, mode.flags())
    }

    /// Makes the creates, renames, and unlinks in `directory` that ended before it durable
    /// (`IORING_OP_FSYNC` on the directory, and `F_FULLFSYNC` on macOS). A drop of the future does
    /// not cancel it. On macOS, the sync runs only on APFS and HFS+, which journal these changes,
    /// and on each other file system, such as exFAT, the future gives `Unsupported` with no sync.
    /// On Windows, the sync is `FlushFileBuffers` of the directory, as a job of the blocking
    /// service, and it runs only on NTFS, where a power-loss test kept each name that it made
    /// durable. On each other file system, such as ReFS or exFAT, the future gives `Unsupported`
    /// with no sync.
    ///
    /// # Errors
    ///
    /// As for [`Driver::sync`].
    pub fn sync_directory<'a>(
        &mut self,
        directory: &'a Directory,
    ) -> Result<Operation<'a, io::Result<()>>, Refused<()>> {
        let completion = self.begin_sync_directory(&directory.target())?;
        Ok(Operation::new(completion, finished))
    }

    /// Starts the sync of the names of `directory`.
    pub(crate) fn begin_sync_directory(&mut self, directory: &Target) -> Result<Completion, Refused<()>> {
        self.begin_fsync(directory, Op::SyncDirectory, 0)
    }

    /// Renames `from` to `to`, and replaces a file at `to` (`IORING_OP_RENAMEAT`). A sync of each
    /// parent directory makes the change durable. A drop of the future does not cancel it: the
    /// rename runs to its end, so its effect never depends on a race with the drop.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation. The future gives an error of the
    /// system, or `InvalidInput` for a path with a NUL byte.
    pub fn rename(&mut self, from: &Path, to: &Path) -> Result<Operation<'static, io::Result<()>>, Refused<()>> {
        let completion = self.begin_rename(&Target::Path, from, to)?;
        Ok(Operation::new(completion, finished))
    }

    /// Renames `from` to `to`, both relative to `directory`, as [`Driver::rename`] renames two
    /// paths (`renameat` with the descriptor of `directory`). A rename or a replacement of the
    /// path of `directory` does not change where the rename runs, so the sync of `directory` makes
    /// it durable. The operation keeps `directory` open until it ends.
    ///
    /// # Errors
    ///
    /// As for [`Driver::rename`], and [`Reason::Resource`] for a directory of another driver.
    #[cfg(unix)]
    pub fn rename_in<'a>(
        &mut self,
        directory: &'a Directory,
        from: &Path,
        to: &Path,
    ) -> Result<Operation<'a, io::Result<()>>, Refused<()>> {
        let completion = self.begin_rename(&directory.target(), from, to)?;
        Ok(Operation::new(completion, finished))
    }

    /// Starts the rename of `from` to `to`, both relative to `base`.
    pub(crate) fn begin_rename(&mut self, base: &Target, from: &Path, to: &Path) -> Result<Completion, Refused<()>> {
        let (Some(from), Some(to)) = (name(from), name(to)) else {
            return self.fail_now(EINVAL);
        };
        // The names are on the heap, so their addresses stay the same in the resources.
        let start = |(), fd, held: &mut Held| {
            let sqe = Sqe::renameat(fd, from.as_ptr().cast(), fd, to.as_ptr().cast(), 0);
            held.payload = Payload::Paths {
                _path: from,
                _target: Some(to),
            };
            sqe
        };
        self.begin_file(base, Op::Plain, (), start, false)
    }

    /// Removes the file at `path` (`IORING_OP_UNLINKAT`). A sync of the parent directory makes the
    /// change durable. A drop of the future does not cancel it, as for [`Driver::rename`].
    ///
    /// # Errors
    ///
    /// As for [`Driver::rename`].
    pub fn unlink(&mut self, path: &Path) -> Result<Operation<'static, io::Result<()>>, Refused<()>> {
        let completion = self.begin_unlink(path)?;
        Ok(Operation::new(completion, finished))
    }

    /// Starts the removal of the name `path`.
    pub(crate) fn begin_unlink(&mut self, path: &Path) -> Result<Completion, Refused<()>> {
        let Some(path) = name(path) else {
            return self.fail_now(EINVAL);
        };
        let start = |(), fd, held: &mut Held| {
            let sqe = Sqe::unlinkat(fd, path.as_ptr().cast(), 0);
            held.payload = Payload::Paths {
                _path: path,
                _target: None,
            };
            sqe
        };
        self.begin_file(&Target::Path, Op::Plain, (), start, false)
    }

    /// Closes `file`. The close waits until each operation of the file ends, also each operation
    /// whose future dropped, and then closes the descriptor. It makes nothing durable: use
    /// [`Driver::sync`] for that.
    ///
    /// # Errors
    ///
    /// A refusal, with the file, when the driver has no room for the operation.
    pub fn close_file(&mut self, file: File) -> Result<Operation<'static, ()>, Refused<File>> {
        let completion = self.close_resource(file.resource, file)?;
        Ok(Operation::new(completion, |_, _| Some(())))
    }

    /// Closes `directory`, as [`Driver::close_file`] closes a file.
    ///
    /// # Errors
    ///
    /// A refusal, with the directory, when the driver has no room for the operation.
    pub fn close_directory(&mut self, directory: Directory) -> Result<Operation<'static, ()>, Refused<Directory>> {
        let completion = self.close_resource(directory.resource, directory)?;
        Ok(Operation::new(completion, |_, _| Some(())))
    }

    /// Whether the native NVMe path of Windows Server 2025 serves the device of `file`: a job of the
    /// blocking service reads the driver of each disk of the volume of the file
    /// ([`Route::BlockingService`]). A drop of the future does not cancel it.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, and [`Reason::Blocking`] when the
    /// driver has no blocking service, or the service refused the job, or [`Reason::Allocation`]
    /// when the allocator refused it. The future gives an error of the system, `OutOfMemory` when
    /// the allocator refuses the list of the devices.
    #[cfg(target_os = "windows")]
    pub fn nvme_path<'a>(&mut self, file: &'a File) -> Result<Operation<'a, io::Result<NvmePath>>, Refused<()>> {
        let job = |file: Duplicate| match windows::nvme_path(file.as_raw_handle()) {
            Ok(NvmePath::Native) => 1,
            Ok(NvmePath::Other) => 0,
            Err(error) => error,
        };
        let completion = self.begin_job(&file.target(), job)?;
        Ok(Operation::new(completion, |result, held| {
            let path = done(result, held).map(|()| match result {
                1 => NvmePath::Native,
                _ => NvmePath::Other,
            });
            Some(path)
        }))
    }

    /// Poll new jobs on their first turn. After a wake, check all pending replies.
    #[inline(always)]
    pub(super) fn poll_jobs(&mut self) {
        if self.jobs.is_empty() {
            return;
        }
        // Acquire the replies before looking. A later wake sets the flag again.
        if self.shared.jobs_woken.swap(false, Ordering::Acquire) {
            self.armed_jobs = 0;
        }
        if self.armed_jobs < self.jobs.len() {
            self.poll_each_job(self.armed_jobs);
        }
    }

    /// A removal moves the last job into the current position. Check it before advancing.
    #[inline(never)]
    fn poll_each_job(&mut self, mut index: usize) {
        let waker = self.waker.clone();
        let cx = Context::from_waker(&waker);
        let mut first_unarmed = usize::MAX;
        while let Some(&id) = self.jobs.get(index) {
            if let Some(&Tag {
                kind: Kind::Spawn(child),
                ..
            }) = self.table.resources(id)
            {
                // The end of a spawn pushes the entry of the exit operation of its child, so its
                // result waits for room in the queue.
                if !self.room(1) {
                    first_unarmed = first_unarmed.min(index);
                    index += 1;
                    continue;
                }
                match self.poll_spawn(id, &cx) {
                    Some(spawned) => {
                        self.jobs.swap_remove(index);
                        self.spawn_ended(id, child, spawned);
                    }
                    None => index += 1,
                }
                continue;
            }
            let mut ended = None;
            if let Some(slot) = self.shared.entries.get(id.index() as usize) {
                slot.update(id, |held| ended = poll_job(held.as_mut(), &cx));
            }
            match ended {
                Some(result) => {
                    self.jobs.swap_remove(index);
                    self.complete_now(id, result);
                }
                None => index += 1,
            }
        }
        self.armed_jobs = first_unarmed.min(self.jobs.len());
    }

    /// Starts the open `opening` relative to `base`, or an operation that fails at once with
    /// `EINVAL` when it is `None`, for options that no open can take or a path with a NUL byte. A
    /// drop of the future asks for a cancel when `cancel_on_drop` holds.
    fn begin_open(
        &mut self,
        base: &Target,
        opening: Option<Opening>,
        op: Op,
        cancel_on_drop: bool,
    ) -> Result<Completion, Refused<()>> {
        let Some(opening) = opening else {
            return self.fail_now(EINVAL);
        };
        let start = |(), fd, held: &mut Held| {
            held.payload = Payload::Open(opening);
            match &mut held.payload {
                #[cfg(unix)]
                Payload::Open(opening) => Sqe::openat(
                    fd,
                    opening.path.as_ptr().cast(),
                    opening.flags.cast_unsigned(),
                    opening.mode,
                ),
                // The job of the open reads the open from the entry, and writes what it gives there.
                #[cfg(target_os = "windows")]
                Payload::Open(opening) => Sqe::openat(fd, core::ptr::from_mut(opening).cast(), 0, 0),
                _ => Sqe::nop(),
            }
        };
        self.begin_file(base, op, (), start, cancel_on_drop)
    }

    /// Starts a read of `file` into `buffer` at `offset`.
    #[inline]
    pub(crate) fn begin_read(
        &mut self,
        file: &Target,
        mut buffer: Backing,
        offset: u64,
    ) -> Result<Completion, Refused<Backing>> {
        // The loan that the operation makes starts after the initialized bytes, and keeps their
        // address.
        let start = buffer.initialized();
        let len = submitted(buffer.capacity() - start);
        let at = buffer.as_mut_ptr().wrapping_add(start);
        if !file.allows(at.addr(), len as usize, offset) {
            return Err(self.misaligned(file, buffer));
        }
        let start = |buffer, fd, held: &mut Held| {
            put(&mut held.loan, Some(WriteLoan::new(buffer)));
            Sqe::read(fd, at, len).at(offset)
        };
        self.begin_file(file, Op::Read, buffer, start, true)
    }

    /// Starts a `fallocate` of `file` with `mode`, as the file operation `op`.
    fn begin_fallocate(
        &mut self,
        file: &Target,
        op: Op,
        mode: u32,
        offset: u64,
        len: u64,
    ) -> Result<Completion, Refused<()>> {
        self.begin_file(file, op, (), |(), fd, _| Sqe::fallocate(fd, mode, offset, len), false)
    }

    /// Starts the sync `op` of `file`: `fdatasync` when `data` holds, else `fsync`.
    fn begin_fsync(&mut self, file: &Target, op: Op, flags: u32) -> Result<Completion, Refused<()>> {
        self.begin_file(file, op, (), |(), fd, _| Sqe::fsync(fd, flags), false)
    }

    /// Starts an operation that ends at once with the error `errno`, with no submission.
    fn fail_now(&mut self, errno: i32) -> Result<Completion, Refused<()>> {
        let id = self.open_counted(&Target::Path, Op::Plain, 0, (), |(), _| ())?;
        self.complete_now(id, -errno);
        Ok(self.completion(id, false))
    }

    /// Records the file operation `op` of `file`, as [`Driver::open`] records an operation, and
    /// counts it until its terminal event ([`ended`]). The caller found that this driver owns the
    /// file.
    pub(super) fn open_counted<P>(
        &mut self,
        file: &Target,
        op: Op,
        entries: u32,
        value: P,
        fill: impl FnOnce(P, &mut Held),
    ) -> Result<OpId, Refused<P>> {
        let tag = self.tag(file.resource(), Kind::File(op));
        let id = self.open(tag, entries, value, |value, held| {
            file.hold(held);
            fill(value, held);
        })?;
        self.resources.file_operations += 1;
        match file {
            Target::Path => {}
            Target::Resource(resource, _) => self.resources.slots[resource.index() as usize].running += 1,
            #[cfg(movable_io)]
            Target::Plain(fd, _) => fd.start_operation(),
        }
        Ok(id)
    }

    /// The future of the file operation `op` on `file`, which [`start_file`](Self::start_file)
    /// starts. A drop of the future asks for a cancel when `cancel_on_drop` holds.
    // Inline: the frame of the caller then makes the future, which does not move out of a call.
    #[inline(always)]
    fn begin_file<P>(
        &mut self,
        file: &Target,
        op: Op,
        value: P,
        start: impl FnOnce(P, i32, &mut Held) -> Sqe,
        cancel_on_drop: bool,
    ) -> Result<Completion, Refused<P>> {
        let id = self.start_file(file, op, value, start)?;
        Ok(self.completion(id, cancel_on_drop))
    }

    /// Starts the file operation `op` on `file`. `start` puts `value` in the resources of the
    /// operation, which are in their final place, and makes its submission for the descriptor that
    /// it gets. A refusal gives back `value`.
    fn start_file<P>(
        &mut self,
        file: &Target,
        op: Op,
        value: P,
        start: impl FnOnce(P, i32, &mut Held) -> Sqe,
    ) -> Result<OpId, Refused<P>> {
        let mut place = None;
        #[cfg(linux_kernel)]
        let mut polled = false;
        let fd = match file {
            Target::Path => Some(CWD),
            Target::Resource(resource, _) => self
                .resources
                .get(*resource)
                .filter(|owned| owned.medium == Medium::File)
                .and_then(|owned| {
                    place = owned.place(*resource);
                    #[cfg(linux_kernel)]
                    {
                        polled = owned.polling == Polling::On && op.call() == Call::FileData;
                        owned.number()
                    }
                    #[cfg(target_vendor = "apple")]
                    {
                        Some(owned.file.as_ref()?.as_raw_fd())
                    }
                    #[cfg(target_os = "windows")]
                    {
                        windows::number(handle(owned.file.as_ref()?, op).as_raw_handle())
                    }
                }),
            #[cfg(all(movable_io, unix))]
            Target::Plain(fd, _) => Some(fd.as_raw_fd()),
            #[cfg(all(movable_io, target_os = "windows"))]
            Target::Plain(fd, _) => fd
                .handles()
                .and_then(|handles| windows::number(handle(handles, op).as_raw_handle())),
        };
        let Some(fd) = fd else {
            return Refused::err(Reason::Resource, value);
        };
        if self.report.route(op.call()) == Route::BlockingService {
            return self.start_file_job(file, op, value, start);
        }
        let entries = cfg_select! {
            linux_kernel => u32::from(!(polled && self.polled_room())),
            _ => 1,
        };
        #[cfg(target_os = "windows")]
        let resource = file.resource();
        #[cfg(target_os = "windows")]
        let waits = resource.is_some_and(|resource| self.waits(resource, op));
        let mut sqe = Sqe::nop();
        let id = self.open_counted(file, op, entries, value, |value, held| sqe = start(value, fd, held))?;
        #[cfg(linux_kernel)]
        if entries == 0 {
            self.push_polled(id, sqe);
            return Ok(id);
        }
        // An operation on the port or the ring waits while an operation runs alone on its file.
        #[cfg(all(movable_io, target_os = "windows"))]
        let waits = match self.pass_gate(id, op) {
            Admission::Start => waits,
            Admission::Wait => true,
            Admission::Ended => return Ok(id),
        };
        #[cfg(target_os = "windows")]
        if waits {
            // At most one entry for each operation, so the capacity of the list holds it.
            self.waiting.push(Waiting {
                id,
                resource,
                op,
                start: Start::Port(sqe),
            });
            return Ok(id);
        }
        let sqe = sqe.file_slot(fd, place);
        #[cfg(linux_kernel)]
        let sqe = match (file, self.queue.as_ring()) {
            (Target::Resource(..), Some(ring)) => sqe.file_buffer(ring.file_region()),
            _ => sqe,
        };
        // SAFETY: the entry names only the loan, the lease, the regions, the buffers, the paths,
        // or the structure in the resources of `id`, which the home keeps until its terminal
        // event, and the descriptor of `file`, which stays open until its close, after each of its
        // operations ends, or the descriptor of a movable file, which those resources hold.
        // `open_counted` found room in the queue.
        #[expect(unsafe_code, reason = "the kernel uses the memory of the resources of the operation")]
        unsafe {
            self.push_made(id, sqe);
        }
        Ok(id)
    }

    /// Whether the polled ring has room for a transfer. Without room, the main ring takes it.
    #[cfg(linux_kernel)]
    pub(super) fn polled_room(&mut self) -> bool {
        self.resources
            .polled
            .as_mut()
            .is_some_and(|polled| polled.ring.make_room())
    }

    /// Gives the entry `sqe` of the transfer `id` to the polled ring, which has room for it. That ring
    /// has no table of the open files.
    #[cfg(linux_kernel)]
    #[expect(unsafe_code, reason = "the kernel uses the memory of the resources of the operation")]
    #[inline(never)]
    fn push_polled(&mut self, id: OpId, sqe: Sqe) {
        let ring = &mut self.resources.polled.as_mut().expect("the driver polls").ring;
        let sqe = sqe.file_buffer(ring.file_region()).with_user_data(id.user_data());
        // SAFETY: as in `start_file`.
        unsafe { ring.push(sqe) }.expect("the polled ring has room for the entry");
    }

    /// A duplicate of the descriptor of the file `resource`, for a job, or `None` when the driver
    /// does not own it.
    #[cfg(unix)]
    fn duplicate(&mut self, resource: Resource) -> Option<io::Result<Duplicate>> {
        let owned = self
            .resources
            .get(resource)
            .filter(|owned| owned.medium == Medium::File)?;
        #[cfg(target_vendor = "apple")]
        let fd = owned.file.as_deref();
        #[cfg(linux_kernel)]
        let fd = owned.fd.as_ref();
        fd.map(OwnedFd::try_clone)
    }

    /// A duplicate of the handle of the file `resource`, for a job, or `None` when the driver does
    /// not own it.
    #[cfg(target_os = "windows")]
    fn duplicate(&mut self, resource: Resource) -> Option<io::Result<Duplicate>> {
        let owned = self
            .resources
            .get(resource)
            .filter(|owned| owned.medium == Medium::File)?;
        owned.file.as_ref().map(|handles| handles.file.try_clone())
    }

    /// Starts the file operation `op` of [`Driver::start_file`] as a job of the blocking service,
    /// which makes the call of its entry with one positional call (`run_file`), because epoll and
    /// kqueue cannot wait on a file, and IOCP has no overlapped form of the call. The job owns a
    /// reference to the file, so it never names a descriptor number that the driver closed
    /// and the system gave to another file. The job posts the completion of the entry to the
    /// poller or the port when it returns.
    fn start_file_job<P>(
        &mut self,
        file: &Target,
        op: Op,
        value: P,
        start: impl FnOnce(P, i32, &mut Held) -> Sqe,
    ) -> Result<OpId, Refused<P>> {
        let Some(submitter) = &self.blocking else {
            return Refused::err(Reason::Blocking, value);
        };
        // The reservation comes first, so a full service refuses before the operation exists. A
        // waiting operation keeps it, so an accepted operation never refuses later.
        let reservation = match submitter.reserve::<FileJob>() {
            Ok(reservation) => reservation,
            Err(reason) => return Refused::err(blocking_reason(reason), value),
        };
        #[cfg(any(target_vendor = "apple", target_os = "windows"))]
        let resource = file.resource();
        #[cfg(any(target_vendor = "apple", target_os = "windows"))]
        let waits = resource.is_some_and(|resource| self.waits(resource, op));
        // The descriptor of the entry, or the error that ends the operation with no job.
        #[cfg(target_vendor = "apple")]
        let (fd, raw) = {
            let fd = match file {
                Target::Path => None,
                Target::Resource(resource, _) => self
                    .resources
                    .get(*resource)
                    .and_then(|owned| owned.file.clone())
                    .map(JobFile::Local),
                #[cfg(movable_io)]
                Target::Plain(fd, _) => Some(JobFile::Movable(fd.clone())),
            };
            let raw = match &fd {
                Some(JobFile::Local(file)) => Ok(file.as_raw_fd()),
                #[cfg(movable_io)]
                Some(JobFile::Movable(file)) => Ok(file.as_raw_fd()),
                None if resource.is_none() => Ok(CWD),
                None => Err(EINVAL),
            };
            (fd, raw)
        };
        #[cfg(not(target_vendor = "apple"))]
        let (fd, raw) = {
            let duplicate = match file {
                Target::Path => Ok(None),
                Target::Resource(resource, _) => self.duplicate(*resource).transpose(),
                #[cfg(movable_io)]
                Target::Plain(fd, _) => fd.duplicate().map(Some),
            };
            match duplicate {
                Ok(None) => (None, Ok(CWD)),
                Ok(Some(fd)) => {
                    let raw = raw(&fd).ok_or(EINVAL);
                    (Some(fd), raw)
                }
                Err(error) => (None, Err(error.raw_os_error().unwrap_or(EIO))),
            }
        };
        let mut sqe = Sqe::nop();
        let id = self.open_counted(file, op, 0, value, |value, held| {
            sqe = start(value, raw.unwrap_or(CWD), held);
        })?;
        if let Err(errno) = raw {
            self.complete_now(id, -errno);
            return Ok(id);
        }
        // A job waits while an operation runs alone on its file.
        #[cfg(all(movable_io, any(target_vendor = "apple", target_os = "windows")))]
        let waits = match self.pass_gate(id, op) {
            Admission::Start => waits,
            Admission::Wait => true,
            Admission::Ended => return Ok(id),
        };
        #[cfg(any(target_vendor = "apple", target_os = "windows"))]
        if waits {
            // At most one entry for each operation, so the capacity of the list holds it.
            self.waiting.push(Waiting {
                id,
                resource,
                op,
                start: Start::Job(reservation, FileJob { sqe, _fd: fd }),
            });
            return Ok(id);
        }
        #[cfg(any(target_vendor = "apple", target_os = "windows"))]
        self.started(resource, op, id);
        match self.queue.soft() {
            Some(queues) => queues.add_job(id.user_data(), reservation.send(FileJob { sqe, _fd: fd }), &self.waker),
            None => self.complete_now(id, -EINVAL),
        }
        Ok(id)
    }

    /// Whether a new file operation `op` of `resource` waits on macOS and Windows: an earlier
    /// operation of the file waits, an operation that runs alone on the file runs, or `op` is such
    /// an operation and another operation of the file runs.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    fn waits(&mut self, resource: Resource, op: Op) -> bool {
        let waiting = self
            .waiting
            .iter()
            .filter(|waiting| waiting.resource == Some(resource))
            .count();
        let (table, resources) = (&self.table, &mut self.resources);
        waiting > 0
            || resources
                .get(resource)
                .is_some_and(|owned| !free(owned, table, op, waiting))
    }

    /// Records that the file operation `id` of `resource` started on macOS and Windows: an
    /// operation of [`Op::Alone`] then runs alone on it.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    fn started(&mut self, resource: Option<Resource>, op: Op, id: OpId) {
        if op == Op::Alone
            && let Some(owned) = resource.and_then(|resource| self.resources.get(resource))
        {
            owned.exclusive = Some(id);
        }
    }

    /// Starts each waiting file operation that can run now, in the order of their starts on each
    /// file of the driver, or when the gate of its movable file lets it pass, on macOS and Windows.
    /// A job has its admission from its start, so it never refuses here. A full submission queue
    /// starts no entry: a later turn submits the queue, and a later turn tries again. A stopped
    /// service ends each job, as it ends a job that runs.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    pub(super) fn start_waiting(&mut self) {
        let mut index = 0;
        // Each step starts, ends, or skips one entry, and the list holds at most one entry for each
        // operation, so the loop ends after at most `Config::operations` steps.
        while let Some(waiting) = self.waiting.get(index) {
            let (id, resource, op) = (waiting.id, waiting.resource, waiting.op);
            let job = matches!(waiting.start, Start::Job(..));
            let starts = match resource {
                Some(resource) => {
                    // An earlier operation of the same file waits, and it starts first.
                    let first = !self.waiting[..index]
                        .iter()
                        .any(|earlier| earlier.resource == Some(resource));
                    let count = self
                        .waiting
                        .iter()
                        .filter(|other| other.resource == Some(resource))
                        .count();
                    let (table, resources) = (&self.table, &mut self.resources);
                    first
                        && resources
                            .get(resource)
                            .is_none_or(|owned| free(owned, table, op, count))
                }
                #[cfg(movable_io)]
                None => match self.pass_gate(id, op) {
                    Admission::Start => true,
                    Admission::Wait => false,
                    Admission::Ended => {
                        drop(self.waiting.remove(index));
                        continue;
                    }
                },
                #[cfg(not(movable_io))]
                None => true,
            };
            if !starts {
                index += 1;
                continue;
            }
            if job {
                let waiting = self.waiting.remove(index);
                self.started(resource, op, id);
                if let (Start::Job(reservation, file_job), Some(queues)) = (waiting.start, self.queue.soft()) {
                    queues.add_job(id.user_data(), reservation.send(file_job), &self.waker);
                }
                continue;
            }
            #[cfg(target_os = "windows")]
            {
                if !self.room(1) {
                    return;
                }
                let waiting = self.waiting.remove(index);
                self.started(resource, op, id);
                if let Start::Port(sqe) = waiting.start {
                    // SAFETY: the entry names only the resources of its operation, which the home
                    // keeps until its terminal event, and its file, which stays open until its
                    // close, after each of its operations ends, or the descriptor of a movable file,
                    // which those resources hold. The queue has room.
                    #[expect(unsafe_code, reason = "the kernel uses the memory of the resources of the operation")]
                    unsafe {
                        self.push_made(id, sqe);
                    }
                }
            }
        }
    }

    /// What the gate of its movable file gives the file operation `id` of `op` at this home, on
    /// macOS and Windows, with the waker of this driver: an operation of no movable file starts.
    /// The gate wakes this driver when the operation can pass, and its next turn asks again
    /// ([`Driver::start_waiting`]). A refusal of the memory of the wait ends the operation with
    /// `OutOfMemory`.
    #[cfg(all(movable_io, any(target_vendor = "apple", target_os = "windows")))]
    fn pass_gate(&mut self, id: OpId, op: Op) -> Admission {
        let Some(slot) = self.shared.entries.get(id.index() as usize) else {
            return Admission::Start;
        };
        let cx = Context::from_waker(&self.waker);
        let mut passed = Poll::Ready(Ok(()));
        slot.update(id, |held| {
            if let Some(plain) = held.as_mut().and_then(|held| held.plain.as_mut()) {
                passed = plain.enter(op == Op::Alone, &cx);
            }
        });
        match passed {
            Poll::Ready(Ok(())) => Admission::Start,
            Poll::Pending => Admission::Wait,
            Poll::Ready(Err(_)) => {
                self.complete_now(id, -ENOMEM);
                Admission::Ended
            }
        }
    }

    /// Ends the waiting file operation `id` on macOS and Windows, which never ran. Gives whether it
    /// waited.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    pub(super) fn unwait(&mut self, id: OpId) -> bool {
        let Some(index) = self.waiting.iter().position(|waiting| waiting.id == id) else {
            return false;
        };
        drop(self.waiting.remove(index));
        self.complete_now(id, -ECANCELED);
        true
    }

    /// Starts `job` on a duplicate of the descriptor of the file `resource`, as a job of the
    /// blocking service: the job gives the result of the operation. The job owns the duplicate, so
    /// it never names a descriptor number that the driver closed and the system gave to another
    /// file.
    fn begin_job(
        &mut self,
        file: &Target,
        job: impl FnOnce(Duplicate) -> i32 + Send + 'static,
    ) -> Result<Completion, Refused<()>> {
        self.own_target(file, ())?;
        let Some(submitter) = &self.blocking else {
            return Refused::err(Reason::Blocking, ());
        };
        let reservation = match submitter.reserve() {
            Ok(reservation) => reservation,
            Err(reason) => return Refused::err(blocking_reason(reason), ()),
        };
        let duplicate = match file {
            Target::Path => None,
            Target::Resource(resource, _) => self.duplicate(*resource),
            #[cfg(movable_io)]
            Target::Plain(fd, _) => Some(fd.duplicate()),
        };
        let fd = match duplicate {
            Some(Ok(fd)) => fd,
            Some(Err(error)) => return self.fail_now(error.raw_os_error().unwrap_or(EIO)),
            None => return Refused::err(Reason::Resource, ()),
        };
        let fill = |(), held: &mut Held| held.payload = Payload::Job(reservation.send(move || job(fd)));
        let id = self.open_counted(file, Op::Plain, 0, (), fill)?;
        // At most one entry for each operation, so the capacity of the list holds it.
        self.jobs.push(id);
        Ok(self.completion(id, false))
    }

    /// The refusal of a transfer of `value` that does not have the alignment of `file`: a file that
    /// the driver does not own gives its reason first.
    #[cold]
    fn misaligned<P>(&mut self, file: &Target, value: P) -> Refused<P> {
        self.own_target(file, value)
            .map_or_else(|refused| refused, |value| Refused::new(Reason::Alignment, value))
    }

    /// Checks that the driver owns the file of `file`, as [`Driver::own`] does, and gives `value`
    /// back. A path or a movable file needs no owner.
    fn own_target<P>(&mut self, file: &Target, value: P) -> Result<P, Refused<P>> {
        match file {
            Target::Resource(resource, _) => self.own(*resource, value),
            _ => Ok(value),
        }
    }
}

/// The reason of a driver refusal for a refusal of the blocking service: `Allocation` when the
/// allocator refused, else `Blocking`.
pub(super) fn blocking_reason(reason: crate::blocking::Reason) -> Reason {
    match reason {
        crate::blocking::Reason::Allocation => Reason::Allocation,
        _ => Reason::Blocking,
    }
}

// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(not(loom))]
pub(super) mod tests;
