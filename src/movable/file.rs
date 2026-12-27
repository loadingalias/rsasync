//! Files and directories that move with their task.
//!
//! Each call has the meaning of the call of [`local::File`](crate::local::File) with the same name.
//! Each operation runs at the driver of the worker that starts it, which is its home until its
//! terminal event, as each call of [`movable`](super) does. Several operations of one file run at
//! one time, each at its own offset, at one home or at several, and each borrows the file. A close
//! waits until each operation of the file ended, at each home, also each one whose future dropped.

use std::io;
use std::path::Path;

use super::{Operation, submit_any};
use crate::buffer::{Backing, Lease};
use crate::driver::{
    self, Alignment, Buffers, Length, OpenOptions, Owner, Reason, Refused, Regions, Single, SyncMode, Target, WriteMode,
};

/// A file that moves with its task.
///
/// A drop of the file closes the descriptor when each operation of the file ended, as
/// [`File::close`] does, with no future.
#[derive(Debug)]
pub struct File(Target);

impl File {
    /// Opens the file at `path` with `options`, as
    /// [`local::File::open`](crate::local::File::open) does. The file owns its descriptor, and its
    /// memory is charged to the budget of the runtime.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The future gives an error of the system, or `OutOfMemory` when the budget of the
    /// runtime refuses the memory of the file.
    pub fn open(path: &Path, options: OpenOptions) -> Result<Operation<'static, io::Result<Self>>, Refused<()>> {
        let open = submit_any((), |driver, ()| {
            driver
                .begin_open_file(&Target::Path, path, options, Owner::Movable)
                .map(Single::from)
        })?;
        Ok(Operation::single(open, |result, held| {
            driver::plain_opened_file(result, held)
                .map(|opened| opened.map(|(fd, alignment)| Self(Target::Plain(fd, alignment))))
        }))
    }

    /// The alignment of direct I/O, for a file that `Cache::Direct` opened.
    #[must_use]
    pub const fn alignment(&self) -> Option<Alignment> {
        self.0.alignment()
    }

    /// `range` of the bytes of the file, for the send queue of a stream
    /// ([`TcpStream::admit_file`](super::TcpStream::admit_file)). The range shares the descriptor of
    /// the file and keeps it open, also after the close of the file.
    ///
    /// # Errors
    ///
    /// `Unsupported` for a file with [`Cache::Direct`](driver::Cache::Direct), whose transfers cannot
    /// start at each byte, or `OutOfMemory`.
    #[cfg(unix)]
    pub fn range(&self, range: core::ops::Range<u64>) -> io::Result<driver::FileRange> {
        match &self.0 {
            Target::Plain(file, None) => {
                let file = driver::RangeFile::Movable(file.clone());
                Ok(driver::FileRange::of(file, range))
            }
            _ => Err(io::ErrorKind::Unsupported.into()),
        }
    }

    /// Reads into the capacity of `buffer` after its initialized bytes, from `offset`, as
    /// [`local::File::read_at`](crate::local::File::read_at) does. A drop of the future asks for a
    /// cancel.
    ///
    /// # Errors
    ///
    /// A refusal, with the buffer, when the driver has no room for the operation, when no driver
    /// runs on this thread, or with `Reason::Alignment`.
    pub fn read_at(
        &self,
        buffer: Backing,
        offset: u64,
    ) -> Result<Operation<'_, (io::Result<usize>, Backing)>, Refused<Backing>> {
        self.start_read(buffer, offset)
    }

    /// [`File::read_at`] with no borrow of the file, for an adapter that keeps both. The close of
    /// the file waits for the operation.
    pub(crate) fn start_read(
        &self,
        buffer: Backing,
        offset: u64,
    ) -> Result<Operation<'static, (io::Result<usize>, Backing)>, Refused<Backing>> {
        let read = submit_any(buffer, |driver, buffer| {
            driver.begin_read(&self.0, buffer, offset).map(Single::from)
        })?;
        Ok(Operation::single(read, driver::file_read))
    }

    /// Reads until `buffer` is full, from `offset`, as
    /// [`local::File::read_exact_at`](crate::local::File::read_exact_at) does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    pub fn read_exact_at(
        &self,
        buffer: Backing,
        offset: u64,
    ) -> Result<Operation<'_, (io::Result<()>, Backing)>, Refused<Backing>> {
        let read = submit_any(buffer, |driver, buffer| {
            driver.begin_read(&self.0, buffer, offset).map(Single::from)
        })?;
        Ok(Operation::single(read, driver::file_read_exact))
    }

    /// Reads into `buffers` in order, from `offset`, as
    /// [`local::File::read_vectored_at`](crate::local::File::read_vectored_at) does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`], with the buffers.
    pub fn read_vectored_at(
        &self,
        buffers: Buffers,
        offset: u64,
    ) -> Result<Operation<'_, (io::Result<usize>, Buffers)>, Refused<Buffers>> {
        let read = submit_any(buffers, |driver, buffers| {
            driver.begin_read_vectored(&self.0, buffers, offset).map(Single::from)
        })?;
        Ok(Operation::single(read, driver::file_read_vectored))
    }

    /// Writes the bytes of `lease` at `offset`, with `mode`, as
    /// [`local::File::write_at`](crate::local::File::write_at) does. A drop of the future does not
    /// cancel the write.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`], with the lease.
    pub fn write_at(
        &self,
        lease: Lease,
        offset: u64,
        mode: WriteMode,
    ) -> Result<Operation<'_, (io::Result<usize>, Lease)>, Refused<Lease>> {
        self.start_write(lease, offset, mode)
    }

    /// [`File::write_at`] with no borrow of the file, as [`File::start_read`] has none.
    pub(crate) fn start_write(
        &self,
        lease: Lease,
        offset: u64,
        mode: WriteMode,
    ) -> Result<Operation<'static, (io::Result<usize>, Lease)>, Refused<Lease>> {
        let write = submit_any(lease, |driver, lease| {
            driver.begin_write(&self.0, lease, offset, mode).map(Single::from)
        })?;
        Ok(Operation::single(write, driver::file_written))
    }

    /// Writes the bytes of `regions` in order at `offset`, as
    /// [`local::File::write_vectored_at`](crate::local::File::write_vectored_at) does.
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
        let write = submit_any(regions, |driver, regions| {
            driver
                .begin_write_vectored(&self.0, regions, offset, mode)
                .map(Single::from)
        })?;
        Ok(Operation::single(write, driver::file_written_regions))
    }

    /// The length of the file, as [`local::File::len`](crate::local::File::len) does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    pub fn len(&self) -> Result<Operation<'_, io::Result<u64>>, Refused<()>> {
        let len = submit_any((), |driver, ()| driver.begin_len(&self.0).map(Single::from))?;
        Ok(Operation::single(len, driver::length_of))
    }

    /// Changes the length of the file to `len`, as
    /// [`local::File::set_len`](crate::local::File::set_len) does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    pub fn set_len(&self, len: u64) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        let set = submit_any((), |driver, ()| driver.begin_set_len(&self.0, len).map(Single::from))?;
        Ok(Operation::single(set, driver::finished))
    }

    /// Allocates the blocks of `len` bytes at `offset`, as
    /// [`local::File::allocate`](crate::local::File::allocate) does. On macOS, an allocation that
    /// extends the length runs alone on the file, and on Windows each allocation does: it starts
    /// when each other operation of the file ended, on each worker, also an operation whose future
    /// dropped, and each later operation waits until it ends. Each operation waits at the driver of
    /// its worker, with no thread.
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
        let allocate = submit_any((), |driver, ()| {
            driver.begin_allocate(&self.0, offset, len, length).map(Single::from)
        })?;
        Ok(Operation::single(allocate, driver::finished))
    }

    /// Frees the blocks of `len` bytes at `offset`, as
    /// [`local::File::punch_hole`](crate::local::File::punch_hole) does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    pub fn punch_hole(&self, offset: u64, len: u64) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        let punch = submit_any((), |driver, ()| {
            driver.begin_punch(&self.0, offset, len).map(Single::from)
        })?;
        Ok(Operation::single(punch, driver::finished))
    }

    /// Makes the contents of the file durable by `mode`, as
    /// [`local::File::sync`](crate::local::File::sync) does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    pub fn sync(&self, mode: SyncMode) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        let sync = submit_any((), |driver, ()| driver.begin_sync(&self.0, mode).map(Single::from))?;
        Ok(Operation::single(sync, driver::finished))
    }

    /// Closes the file: the future ends after each operation of the file ended, at each home, also
    /// each one whose future dropped, and the descriptor closes then.
    ///
    /// # Errors
    ///
    /// A refusal when the driver has no room for the operation, or when no driver runs on this
    /// thread. The file then closes as at its drop.
    pub fn close(self) -> Result<Operation<'static, ()>, Reason> {
        close(self.0)
    }
}

/// A directory that moves with its task, for [`Directory::sync`].
#[derive(Debug)]
pub struct Directory(Target);

impl Directory {
    /// Opens the directory at `path`, as
    /// [`local::Directory::open`](crate::local::Directory::open) does.
    ///
    /// # Errors
    ///
    /// As for [`File::open`].
    pub fn open(path: &Path) -> Result<Operation<'static, io::Result<Self>>, Refused<()>> {
        let open = submit_any((), |driver, ()| {
            driver.begin_open_directory(path, Owner::Movable).map(Single::from)
        })?;
        Ok(Operation::single(open, |result, held| {
            driver::plain_opened_file(result, held).map(|opened| opened.map(|(fd, _)| Self(Target::Plain(fd, None))))
        }))
    }

    /// Makes the names of the directory durable, as
    /// [`local::Directory::sync`](crate::local::Directory::sync) does.
    ///
    /// # Errors
    ///
    /// As for [`File::read_at`].
    pub fn sync(&self) -> Result<Operation<'_, io::Result<()>>, Refused<()>> {
        let sync = submit_any((), |driver, ()| driver.begin_sync_directory(&self.0).map(Single::from))?;
        Ok(Operation::single(sync, driver::finished))
    }

    /// Closes the directory, as [`File::close`] closes a file.
    ///
    /// # Errors
    ///
    /// As for [`File::close`].
    pub fn close(self) -> Result<Operation<'static, ()>, Reason> {
        close(self.0)
    }
}

/// Closes a file or a directory. After a refusal, the drop of `target` closes it.
fn close(target: Target) -> Result<Operation<'static, ()>, Reason> {
    match submit_any(target, |driver, target| {
        driver.close_plain_file(target).map(Single::from)
    }) {
        Ok(close) => Ok(Operation::single(close, |_, _| Some(()))),
        Err(refused) => Err(refused.reason()),
    }
}

/// Renames `from` to `to`, as [`local::rename`](crate::local::rename) does, at the driver of this
/// worker.
///
/// # Errors
///
/// A refusal when the driver has no room for the operation, or when no driver runs on this thread.
/// The future gives an error of the system.
pub fn rename(from: &Path, to: &Path) -> Result<Operation<'static, io::Result<()>>, Refused<()>> {
    let rename = submit_any((), |driver, ()| {
        driver.begin_rename(&Target::Path, from, to).map(Single::from)
    })?;
    Ok(Operation::single(rename, driver::finished))
}

/// Removes the name `path`, as [`local::unlink`](crate::local::unlink) does, at the driver of this
/// worker.
///
/// # Errors
///
/// As for [`rename`].
pub fn unlink(path: &Path) -> Result<Operation<'static, io::Result<()>>, Refused<()>> {
    let unlink = submit_any((), |driver, ()| driver.begin_unlink(path).map(Single::from))?;
    Ok(Operation::single(unlink, driver::finished))
}
