//! The second ring of a driver, which polls for its direct reads and writes ([`FileWait::Polled`] and
//! [`FileWait::PolledOn`]). It uses the operation table of the driver.
//!
//! The kernel takes only transfers there, so each other operation stays on the main ring. A cancel
//! there finds no transfer, and the device ends each transfer soon.

use alloc::boxed::Box;
use std::fs;
use std::os::fd::{AsRawFd as _, OwnedFd};

use super::{Config, Device, Error, FileWait, Issuers, file, refused, start_error};
use crate::memory::{Space, try_box};
use crate::uring::{Cqe, Entries, Ring};

/// How the reads and the writes of a file end ([`Driver::file_polling`](super::Driver::file_polling)).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum Polling {
    /// With an interrupt of the device: the file uses the page cache, or its driver does not poll
    /// ([`FileWait`]).
    #[default]
    Off,
    /// With a poll.
    On,
    /// With an interrupt, because the device has no poll queue.
    NoPollQueue,
    /// With an interrupt, because the file system cannot poll.
    FileSystem,
}

/// The polled ring, and the ring that asks for each direct file whether the kernel polls for it.
#[derive(Debug)]
pub(super) struct Polled {
    pub(super) ring: Ring,
    /// No other entry is in this ring.
    probe: Ring,
}

impl Polled {
    /// The ring of a valid `config`, or `None` for a driver that does not poll. `wake` ends a wait in
    /// the main ring.
    pub(super) fn new(
        config: &Config,
        completions: u32,
        entries: Entries,
        wake: &fs::File,
        space: &mut Space,
    ) -> Result<Option<Box<Self>>, Error> {
        let thread = config.poll_thread();
        let polls = thread.is_some() || config.file_wait == FileWait::Polled;
        if !polls || config.issuers != Issuers::Owner {
            return Ok(None);
        }
        let ring = Ring::polled(config.submissions, completions, entries, thread, space).map_err(start_error)?;
        if thread.is_some() {
            // The owner can sleep in the main ring when the kernel thread posts a completion.
            ring.register_eventfd(wake.as_raw_fd()).map_err(Error::System)?;
        }
        let probe = Ring::polled(1, 1, Entries::Narrow, None, space).map_err(Error::System)?;
        try_box(Self { ring, probe }).map(Some).map_err(refused)
    }

    /// How the transfers of the direct file `fd` end.
    pub(super) fn polling(&mut self, fd: &OwnedFd) -> Polling {
        if !self.probe.polls(fd.as_raw_fd()) {
            Polling::FileSystem
        } else if file::data_device(fd).is_ok_and(has_poll_queue) {
            Polling::On
        } else {
            Polling::NoPollQueue
        }
    }

    /// The next completion of a transfer. It is out of line, so the harvest of a driver that does not
    /// poll stays small.
    #[inline(never)]
    pub(super) fn next(&mut self) -> Option<Cqe> {
        self.ring.completions().next()
    }
}

/// Whether the block device `device`, or the disk of the partition `device`, has a poll queue.
pub(super) fn has_poll_queue(device: Device) -> bool {
    ["queue", "../queue"].iter().any(|queue| {
        let path = alloc::format!("/sys/dev/block/{}:{}/{queue}/io_poll", device.major, device.minor);
        fs::read(path).is_ok_and(|value| value == b"1\n")
    })
}
