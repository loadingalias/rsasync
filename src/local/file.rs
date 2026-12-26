//! Files and directories on a local owner.
//!
//! Each call has the meaning of the [`Driver`] call of the same name. Several operations of one
//! file run at one time, and each borrows the file. A close waits until each operation of the file
//! ends, also each one whose future dropped, and a drop of the file starts the same close.

use std::io;
use std::path::Path;

use super::{Homed, Operation, submit};
use crate::buffer::{Backing, Lease};
use crate::driver::{
    self, Alignment, Buffers, Cleanup, Driver, Length, OpenOptions, Reason, Refused, Regions, Shared, SyncMode,
    WriteMode,
};
use crate::sync::Arc;

/// Registers the pool on this thread as [`Driver::register_file_pool`] does.
///
/// # Errors
///
/// As for the driver, plus [`driver::Reason::NoDriver`] when this thread has no driver.
#[cfg(linux_kernel)]
pub fn register_pool(pool: driver::FilePool) -> Result<crate::buffer::Pool, Refused<driver::FilePool>> {
    super::submit_any(pool, Driver::register_file_pool)
}

/// Unpins the file pool of this thread. Each live slot stays usable.
///
/// # Errors
///
/// As for [`Driver::unregister_file_pool`], plus `NotFound` when this thread has no driver.
#[cfg(linux_kernel)]
pub fn unregister_pool() -> io::Result<()> {
    super::call(Driver::unregister_file_pool)
}

/// A file whose home is the driver of the owner of this thread.
#[derive(Debug)]
pub struct File {
    inner: Homed<driver::File>,
}

impl File {
    /// The file that `operation` opened.
    fn new(file: driver::File, home: &Arc<Shared>) -> Self {
        let cleanup = Cleanup::new(home, file.resource());
        Self {
            inner: Homed::new(file, cleanup),
        }
    }

    /// Opens the file at `path` with `options`, as [`Driver::open_file`] does.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The future gives an error of the system.
    pub fn open(path: &Path, options: OpenOptions) -> Result<Operation<'static, io::Result<Self>>, Refused<()>> {
        let open = submit((), |driver, ()| driver.open_file(path, options))?;
        Ok(Operation::home(open.with_output(|result, held, home| {
            driver::file_opened(result, held).map(|opened| opened.map(|file| Self::new(file, home)))
        })))
    }

    /// The alignment of direct I/O, for a file that `Cache::Direct` opened.
    #[must_use]
    pub const fn alignment(&self) -> Option<Alignment> {
        self.inner.resource.alignment()
    }

    /// How the reads and the writes of the file end, as [`Driver::file_polling`] gives it.
    #[cfg(linux_kernel)]
    #[must_use]
    pub fn polling(&self) -> driver::Polling {
        super::call(|driver| Ok(driver.file_polling(&self.inner.resource))).unwrap_or_default()
    }

    /// `range` of the bytes of the file, for the send queue of a stream
    /// ([`TcpStream::admit_file`](super::TcpStream::admit_file)), as [`Driver::file_range`] gives
    /// it. The range keeps the descriptor open, also after the close of the file.
    ///
    /// # Errors
    ///
    /// As for `Driver::file_range`, plus `NotFound` when no driver runs on this thread.
    #[cfg(unix)]
    pub fn range(&self, range: core::ops::Range<u64>) -> io::Result<driver::FileRange> {
        super::call(|driver| driver.file_range(&self.inner.resource, range))
    }

    /// Reads into the capacity of `buffer` after its initialized bytes, from `offset`, as
    /// [`Driver::read_at`] does.
    ///
    /// # Errors
    ///
    /// A refusal, with the buffer, when the driver has no room for the operation, when no driver
    /// runs on this thread, with `Reason::Resource` when the file has another home, or with
    /// `Reason::Alignment`.
    #[inline]
    pub fn read_at(
        &self,
        buffer: Backing,
        offset: u64,
    ) -> Result<Operation<'_, (io::Result<usize>, Backing)>, Refused<Backing>> {
        self.start_read(buffer, offset)
    }

    /// [`File::read_at`] with no borrow of the file, for an adapter that keeps both. The close of
    /// the file waits for the operation.
    #[inline]
    pub(crate) fn start_read(
        &self,
        buffer: Backing,
        offset: u64,
    ) -> Result<Operation<'static, (io::Result<usize>, Backing)>, Refused<Backing>> {
        let file = &self.inner.resource;
        submit(buffer, |driver, buffer| driver.read_at(file, buffer, offset)).map(Operation::detached)
    }

    /// Reads until `buffer` is full, from `offset`, as [`Driver::read_exact_at`] does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    #[inline]
    pub fn read_exact_at(
        &self,
        buffer: Backing,
        offset: u64,
    ) -> Result<Operation<'_, (io::Result<()>, Backing)>, Refused<Backing>> {
        let file = &self.inner.resource;
        submit(buffer, |driver, buffer| driver.read_exact_at(file, buffer, offset)).map(Operation::home)
    }

    /// Reads into `buffers` in order, from `offset`, as [`Driver::read_vectored_at`] does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`], with the buffers.
    pub fn read_vectored_at(
        &self,
        buffers: Buffers,
        offset: u64,
    ) -> Result<Operation<'_, (io::Result<usize>, Buffers)>, Refused<Buffers>> {
        let file = &self.inner.resource;
        submit(buffers, |driver, buffers| {
            driver.read_vectored_at(file, buffers, offset)
        })
        .map(Operation::home)
    }

    /// Writes the bytes of `lease` at `offset`, with `mode`, as [`Driver::write_at`] does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`], with the lease.
    #[inline]
    pub fn write_at(
        &self,
        lease: Lease,
        offset: u64,
        mode: WriteMode,
    ) -> Result<Operation<'_, (io::Result<usize>, Lease)>, Refused<Lease>> {
        self.start_write(lease, offset, mode)
    }

    /// [`File::write_at`] with no borrow of the file, as [`File::start_read`] has none.
    #[inline]
    pub(crate) fn start_write(
        &self,
        lease: Lease,
        offset: u64,
        mode: WriteMode,
    ) -> Result<Operation<'static, (io::Result<usize>, Lease)>, Refused<Lease>> {
        let file = &self.inner.resource;
        submit(lease, |driver, lease| driver.write_at(file, lease, offset, mode)).map(Operation::detached)
    }

    /// Writes the bytes of `regions` in order at `offset`, as [`Driver::write_vectored_at`] does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`], with the regions.
    pub fn write_vectored_at(
        &self,
        regions: Regions,
        offset: u64,
        mode: WriteMode,
    ) -> Result<Operation<'_, (io::Result<usize>, Regions)>, Refused<Regions>> {
        let file = &self.inner.resource;
        submit(regions, |driver, regions| {
            driver.write_vectored_at(file, regions, offset, mode)
        })
        .map(Operation::home)
    }

    /// The length of the file, as [`Driver::file_len`] does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    pub fn len(&self) -> Result<Operation<'_, io::Result<u64>>, Refused<()>> {
        let file = &self.inner.resource;
        submit((), |driver, ()| driver.file_len(file)).map(Operation::home)
    }

    /// Changes the length of the file to `len`, as [`Driver::set_file_len`] does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    pub fn set_len(&self, len: u64) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        let file = &self.inner.resource;
        submit((), |driver, ()| driver.set_file_len(file, len)).map(Operation::home)
    }

    /// Allocates the blocks of `len` bytes at `offset`, as [`Driver::allocate`] does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    pub fn allocate(
        &self,
        offset: u64,
        len: u64,
        length: Length,
    ) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        let file = &self.inner.resource;
        submit((), |driver, ()| driver.allocate(file, offset, len, length)).map(Operation::home)
    }

    /// Frees the blocks of `len` bytes at `offset`, as [`Driver::punch_hole`] does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    pub fn punch_hole(&self, offset: u64, len: u64) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        let file = &self.inner.resource;
        submit((), |driver, ()| driver.punch_hole(file, offset, len)).map(Operation::home)
    }

    /// Makes the contents of the file durable by `mode`, as [`Driver::sync`] does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    pub fn sync(&self, mode: SyncMode) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        let file = &self.inner.resource;
        submit((), |driver, ()| driver.sync(file, mode)).map(Operation::home)
    }

    /// Closes the file, as [`Driver::close_file`] does: the future ends after each operation of the
    /// file ended.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The file then closes as at its drop.
    pub fn close(self) -> Result<Operation<'static, ()>, Reason> {
        self.inner.close(Driver::close_file)
    }
}

/// A directory whose home is the driver of the owner of this thread, for [`Directory::sync`].
#[derive(Debug)]
pub struct Directory {
    inner: Homed<driver::Directory>,
}

impl Directory {
    /// Opens the directory at `path`, as [`Driver::open_directory`] does.
    ///
    /// # Errors
    ///
    /// As for [`File::open`].
    pub fn open(path: &Path) -> Result<Operation<'static, io::Result<Self>>, Refused<()>> {
        let open = submit((), |driver, ()| driver.open_directory(path))?;
        Ok(Operation::home(open.with_output(|result, held, home| {
            driver::directory_opened(result, held).map(|opened| {
                opened.map(|directory| {
                    let cleanup = Cleanup::new(home, directory.resource());
                    Self {
                        inner: Homed::new(directory, cleanup),
                    }
                })
            })
        })))
    }

    /// Makes the names of the directory durable, as [`Driver::sync_directory`] does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    pub fn sync(&self) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        let directory = &self.inner.resource;
        submit((), |driver, ()| driver.sync_directory(directory)).map(Operation::home)
    }

    /// Closes the directory, as [`Driver::close_directory`] does.
    ///
    /// # Errors
    ///
    /// As for [`File::close`].
    pub fn close(self) -> Result<Operation<'static, ()>, Reason> {
        self.inner.close(Driver::close_directory)
    }
}

/// Renames `from` to `to`, as [`Driver::rename`] does, on the driver of this thread.
///
/// # Errors
///
/// A refusal when the driver has no room for the operation, or when no driver runs on this thread.
/// The future gives an error of the system.
pub fn rename(from: &Path, to: &Path) -> Result<Operation<'static, io::Result<()>>, Refused<()>> {
    submit((), |driver, ()| driver.rename(from, to)).map(Operation::home)
}

/// Removes the name `path`, as [`Driver::unlink`] does, on the driver of this thread.
///
/// # Errors
///
/// As for [`rename`].
pub fn unlink(path: &Path) -> Result<Operation<'static, io::Result<()>>, Refused<()>> {
    submit((), |driver, ()| driver.unlink(path)).map(Operation::home)
}
