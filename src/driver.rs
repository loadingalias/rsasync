//! Driver-only use: the caller owns a driver, submits operations to it, and drives it with bounded
//! nonblocking turns. No scheduler runs. On Linux, the driver runs on io_uring, or on epoll where the
//! kernel refuses io_uring. On macOS, it runs TCP, UDP, IPC (inter-process communication) streams, pipes, child processes, and
//! signal streams on kqueue, and files on the blocking service. On Windows, it runs TCP, UDP, IPC
//! streams, and files on an I/O completion port, with the reads, writes, and syncs of files on an
//! I/O ring where the system has one, and the other file calls on the blocking service
//! ([`Backend`]). Each backend has
//! the same operations and the same ownership rules.
//!
//! A [`Driver`] is the home of each operation that it accepts, from the submission to the
//! terminal event of the operation, which releases its buffer and its charge. Its future can move
//! to another thread, while the home stays on the thread that created the driver. The caller keeps
//! the home driven until the end:
//!
//! - [`Driver::turn`] does a bounded amount of work, and it never blocks. It takes the requests of
//!   other threads, such as the cancel of a dropped future, submits, enters the kernel when there
//!   is work for it, and gives each ready completion to its future, up to
//!   [`Config::completions_per_turn`]. [`Turn::more`] says that work remains.
//! - [`Driver::wait`] blocks in the kernel until work comes: a completion, or a request or wake
//!   from another thread. The kernel runs its deferred work during the wait.
//! - On Linux and macOS, the wake descriptor, `AsFd` of the driver, becomes readable when work
//!   comes, so a host's reactor can wait for it.
//! - [`Driver::teardown`] cancels each running operation, drives until each terminal event, and
//!   closes each resource. Its [`Teardown`] reports the cancelled operations.
//!
//! TCP runs on the driver: [`Driver::bind`], [`Driver::accept`], [`Driver::recv`] into an owned
//! buffer, [`Driver::recv_selected`] into a buffer of [`Driver::provide`], [`Driver::send`] from a
//! lease, and [`Driver::close`]. The kernel reads and writes each buffer in place. Each direction of
//! a stream runs one operation at a time, and the rules for a dropped or forgotten future keep each
//! byte and each connection: see [`TcpStream`].
//!
//! Files run on the driver too: [`Driver::open_file`] with an explicit cache mode, positional and
//! vectored reads and writes, length, space, sync, rename, unlink, directories, and
//! [`Driver::close_file`]. Several operations of one file run at one time: see [`File`].
//!
//! [`Driver::report`] states what the driver found and applied when it started: the backend, the
//! features of the kernel, and the [`Route`] of each [`Call`] that depends on them. The driver
//! starts no helper thread. A kernel with no ring operation for a file call runs that call on the
//! blocking service of the caller, which [`Driver::use_blocking`] gives. On epoll and kqueue each
//! file call runs there, and on IOCP each file call with no overlapped form. The send of a file
//! range on a stream (`Driver::admit_file`) runs there on each backend. [`Config::require`] makes a
//! missing feature refuse the driver, and [`Config::backend`] a missing backend.
//!
//! ```no_run
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! use rsasync::driver::{Config, Driver};
//!
//! let mut driver = Driver::new(Config::new())?;
//! // Submit operations here, and keep their futures.
//! loop {
//!     let turn = driver.turn()?;
//!     // Poll your futures here, and stop when your work is done.
//!     if !turn.more() {
//!         driver.wait()?;
//!     }
//! }
//! # }
//! ```

// A waker needs the `Arc` of `alloc`, which loom replaces.
#[cfg(not(all(test, loom)))]
mod block_on;
mod capability;
mod completion;
mod control;
#[cfg(local_io)]
mod direct;
mod file;
#[cfg(local_io)]
mod home;
#[cfg(local_io)]
pub(crate) use home::LocalTask;
#[cfg(linux_kernel)]
mod idle;
#[cfg(target_os = "windows")]
mod iocp;
#[cfg(target_os = "windows")]
mod registered;
#[cfg(target_os = "windows")]
pub use registered::Registered;
mod ipc;
#[cfg(linux_kernel)]
pub mod nvme;
mod pipe;
#[cfg(movable_io)]
mod plain;
#[cfg_attr(not(local_io), expect(dead_code, reason = "only a runtime gives tickets"))]
pub(crate) mod plan;
#[cfg(linux_kernel)]
mod polled;
#[cfg(unix)]
pub(crate) mod poller;
#[cfg(linux_kernel)]
mod probe;
mod process;
mod queue;
#[cfg(unix)]
mod range;
#[cfg(unix)]
mod readiness;
#[cfg(all(movable_io, unix))]
mod ready;
mod signal;
mod sleep;
#[cfg(all(linux_kernel, local_io))]
mod steer;
#[cfg(all(linux_kernel, local_io))]
pub(crate) use steer::Spread;
// Two attributes each, so that Clippy sees the test modules (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(not(loom))]
mod suite;
#[cfg(linux_kernel)]
mod sys;
mod tcp;
#[cfg(replay_io)]
pub(crate) use tcp::new_socket;
#[cfg(test)]
#[cfg(not(loom))]
pub(crate) mod tests;
mod udp;
#[cfg(linux_kernel)]
mod zero_copy;

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::alloc::AllocError;
#[cfg(linux_kernel)]
use core::cell::Cell;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::mem::{self, ManuallyDrop};
use core::num::NonZeroU64;
use core::pin::Pin;
use core::sync::atomic::{AtomicU64, Ordering};
use core::task::{Context, Poll, Waker};
#[cfg(unix)]
use std::fs;
use std::io;
#[cfg(unix)]
use std::io::{Read as _, Write as _};
#[cfg(linux_kernel)]
use std::os::fd::AsRawFd as _;
#[cfg(unix)]
use std::os::fd::{AsFd, BorrowedFd, FromRawFd as _, OwnedFd};
// The descriptor of a resource, as the platform names it: a file descriptor on Linux and macOS,
// and a socket handle on Windows, where the driver owns only sockets.
#[cfg(unix)]
use std::os::fd::{BorrowedFd as Borrowed, OwnedFd as Handle};
#[cfg(target_os = "windows")]
use std::os::windows::io::{BorrowedSocket as Borrowed, OwnedSocket as Handle};

use rssocket::SockAddrStorage;

use crate::buffer::{Arm, Backing, Buffer as _, BufferMut as _, Lease, LocalPool, WriteLoan};
use crate::capacity::Acquirer;
#[cfg(linux_kernel)]
use crate::memory::try_uninit;
use crate::memory::{Groups, List, Space, SpaceError, put, room, try_box};
use crate::sync::{Arc, atomic::AtomicBool, try_arc};
use crate::table::{
    CONTROL, Cause, Ended as Done, Event, MAX_SLOTS, OpId, Outcome, Request, Requests, Shape, Table, Taken,
};
use crate::uring::{BufferRing, Cqe, Sqe};
#[cfg(linux_kernel)]
use crate::uring::{Entries, Ring, SetupError, Thread};
use plan::{Ticket, Tickets};
use queue::Queue;
use sleep::Sleep;

pub use capability::{Backend, Call, Durability, Feature, Features, Files, Report, Route, Shot};
pub use control::{Control, ControlError, Delivery, OperationId};
#[cfg(local_io)]
pub(crate) use direct::{DATAGRAM, PIPE, Receives, SELECTED, SELECTED_DATAGRAM, STREAM};
#[cfg(unix)]
pub use file::Device;
#[cfg(target_os = "windows")]
pub use file::NvmePath;
pub use file::{Alignment, Buffers, Cache, Directory, File, Incomplete, Length, OpenOptions, SyncMode, WriteMode};
#[cfg(target_os = "windows")]
pub use ipc::Sid;
pub use ipc::{IpcListener, IpcStream, Peer, Stale};
pub use pipe::{PipeReader, PipeWriter};
#[cfg(linux_kernel)]
pub use polled::Polling;
pub use process::{Child, ChildOptions, ChildPipe, End, SignalChildError, Tree, Wait};
#[cfg(unix)]
pub use range::FileRange;
#[cfg(all(unix, movable_io))]
pub(crate) use range::RangeFile;
#[cfg(unix)]
pub use readiness::Readiness;
pub use signal::{Escalation, Recv, Signal, SignalError, SignalStream};
pub use tcp::{
    Accepted, Close, Closed, ReadHalf, Regions, SendCount, SendLimits, Socket, TcpListener, TcpOptions, TcpStream,
    WriteFailed, WriteHalf,
};
pub use udp::{Arrivals, Datagram, Datagrams, UdpOptions, UdpSocket};
#[cfg(linux_kernel)]
pub use zero_copy::{Release, SendUsage, ZeroCopy};
// The outputs of the operations that make a resource, which the local I/O types wrap.
#[cfg(local_io)]
pub(crate) use process::{ChildState, spawned_child};
#[cfg(local_io)]
pub(crate) use tcp::{Detached, Want, accepted, bound as tcp_bound, connected};
#[cfg(local_io)]
pub(crate) use udp::{ReceivedFrom, SelectedFrom, bound as udp_bound};
#[cfg(local_io)]
pub(crate) use {
    file::{directory_opened, file_opened},
    ipc::{ipc_bound, ipc_connected},
};

use crate::completion::{Entry, Place};
pub(crate) use completion::Completion;
#[cfg(local_io)]
pub(crate) use home::{Cleanup, Mark};
// The operations of the movable I/O types, and their outputs.
#[cfg(movable_io)]
pub(crate) use file::{
    Target, finished, length_of, read as file_read, read_exact as file_read_exact, read_vectored as file_read_vectored,
    written as file_written, written_regions as file_written_regions,
};
#[cfg(all(movable_io, target_os = "windows"))]
pub(crate) use ipc::Listening;
#[cfg(movable_io)]
pub(crate) use pipe::End as PipeEnd;
#[cfg(movable_io)]
pub(crate) use plain::Room;
#[cfg(movable_io)]
pub(crate) use plain::{
    CloseParts, Direction, PlainFd, QueueHandle, local_addr as plain_local_addr, options as plain_options,
    peer_addr as plain_peer_addr, set_gro as set_plain_gro, set_options as set_plain_options, socket as plain_socket,
    udp_socket as plain_udp_socket,
};
#[cfg(movable_io)]
pub(crate) use plain::{Single, opened_file as plain_opened_file};
#[cfg(movable_io)]
pub(crate) use plain::{connection as plain_connection, ipc_peer as plain_ipc_peer, made as plain_made};
#[cfg(movable_io)]
pub(crate) use process::{MovableChild, MovableExit, spawned_movable};
#[cfg(all(movable_io, unix))]
pub(crate) use ready::{Events, ReadyQueue};
#[cfg(all(movable_io, unix))]
pub(crate) use tcp::ENOBUFS;
#[cfg(local_io)]
pub(crate) use tcp::{ReceivedBytes, refuse_leases};
#[cfg(movable_io)]
pub(crate) use tcp::{sent, sent_all, sent_regions, shut};
#[cfg(any(local_io, movable_io))]
pub(crate) use udp::sent_batch;
#[cfg(movable_io)]
pub(crate) use udp::sent_datagram;

/// The owner of what an operation makes: the caller of the driver or a local type, whose resources
/// the driver owns, or a movable type, which owns its descriptor, such as a file or a child.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Owner {
    #[default]
    Driver,
    #[cfg(movable_io)]
    Movable,
}

/// The limits of a driver, each of which bounds memory that the driver reserves when it starts, and
/// the features that it requires. The system gives the memory of an operation or of a resource only
/// at its first use, so a large limit costs little.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    submissions: u32,
    /// `None` for two for each resource ([`Config::operation_slots`]).
    operations: Option<u32>,
    resources: u32,
    children: u32,
    completions_per_turn: u32,
    required: Features,
    backend: Option<Backend>,
    delivery: Delivery,
    files: Files,
    #[cfg(linux_kernel)]
    file_wait: FileWait,
    /// The ring whose kernel thread the polled ring shares: a runtime starts one for its workers.
    #[cfg(linux_kernel)]
    poll_thread: Option<std::os::fd::RawFd>,
    receives: Shot,
    datagram_receives: Shot,
    /// The threads that can turn a ring of the driver.
    #[cfg(linux_kernel)]
    issuers: Issuers,
    /// The drain limit for TCP and UDP and the suspend rule of its clock.
    #[cfg(linux_kernel)]
    drain: (core::time::Duration, crate::time::Suspend),
}

/// What ends the wait for a file operation on io_uring: an interrupt of the device, or a poll of it.
///
/// A poll costs no interrupt and no wake, but a CPU is busy while an operation runs. It needs an NVMe
/// device with poll queues. So it is opt-in: measure its gain on your device.
///
/// The two polled modes are for a driver that one thread owns, such as that of a local worker. They
/// apply to the reads and the writes of its files with [`Cache::Direct`] and of its [`nvme`]
/// namespaces. Each other operation ends with an interrupt. [`Driver::file_polling`] tells whether the
/// operations of a file end with a poll.
#[cfg(linux_kernel)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileWait {
    /// Limit each kernel wait to 250 µs while the CPU can enter an idle state that delays the
    /// completion. A longer operation enters the kernel again. The driver sets no timer while its
    /// sleeps are short, or when the host reports no such state.
    Bounded,
    /// Let the host control wake latency. The driver sets no timer for a file operation.
    /// Use this on CPUs with a host latency limit.
    Host,
    /// The thread of the driver polls. While such a read or write runs, a wait of the driver never
    /// sleeps, and [`Turn::more`] is true. Use it when the thread has a CPU of its own.
    Polled,
    /// A kernel thread takes the reads and the writes and polls, so the thread of the driver makes no
    /// system call for them and can sleep. The kernel thread uses its whole CPU while one runs.
    /// Then it sleeps after `idle`, in whole milliseconds.
    ///
    /// The workers of a runtime share one kernel thread. A driver of its own starts its own one.
    PolledOn {
        /// The CPU of the kernel thread. Give it to no worker.
        cpu: u32,
        /// How long the kernel thread still polls after the last operation: at least 1 ms.
        idle: core::time::Duration,
    },
}

/// The threads that can turn a ring of a driver.
#[cfg(linux_kernel)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Issuers {
    /// Only the first thread that enters it, which runs the deferred task work of the kernel: a local
    /// worker and `block_on`.
    Owner,
    /// Each thread, one at a time: a movable worker, whose driver a parked worker harvests while
    /// the worker runs a long poll. The kernel posts a completion while the owner runs.
    #[cfg(movable_io)]
    Any,
}

impl Config {
    /// 64 submission entries, 4096 resources, two operations for each resource and 64 more, 64
    /// children, 64 completions per turn, no required feature, the permissive selection of the
    /// backend, native delivery, plain descriptors, multishot stream receives on io_uring, and
    /// single UDP receives.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            submissions: 64,
            operations: None,
            resources: 4096,
            children: 64,
            completions_per_turn: 64,
            required: Features::NONE,
            backend: None,
            delivery: Delivery::Native,
            files: Files::Plain,
            #[cfg(linux_kernel)]
            file_wait: FileWait::Bounded,
            #[cfg(linux_kernel)]
            poll_thread: None,
            receives: Shot::Multi,
            datagram_receives: Shot::Single,
            #[cfg(linux_kernel)]
            issuers: Issuers::Owner,
            #[cfg(linux_kernel)]
            drain: (core::time::Duration::from_secs(5), crate::time::Suspend::Pauses),
        }
    }

    /// The drain limit of a stream that closes while its zero-copy sends still wait for a release.
    /// The close returns at once. The first turn at `limit` after it, or later, resets the
    /// connection, so that each release comes with no peer. The driver counts the limit on the
    /// native clock with `suspend`, and [`Turn::deadline`] gives the earliest limit as an instant
    /// of that clock. A stream that got a release since its last limit gets a new limit, so the
    /// reset comes only after one full limit with no release, and a peer that still acknowledges
    /// bytes gets each byte. The default is 5 s on the clock that pauses with the system. A limit after
    /// the last instant of the clock never comes: only a refused budget
    /// ([`Driver::set_send_limits`]) and the teardown reset the connection then.
    /// UDP close waits for release notices up to this limit, then reports the pending count.
    /// The driver retains the buffers until their notices.
    #[cfg(linux_kernel)]
    #[must_use]
    pub const fn drain_limit(self, limit: core::time::Duration, suspend: crate::time::Suspend) -> Self {
        Self {
            drain: (limit, suspend),
            ..self
        }
    }

    /// The threads that can turn a ring of the driver.
    #[cfg(all(linux_kernel, movable_io))]
    pub(crate) const fn issuers(self, issuers: Issuers) -> Self {
        Self { issuers, ..self }
    }

    /// Gives the completions of the backend by `delivery`. With [`Delivery::Controlled`],
    /// [`Driver::control`] gives the [`Control`] that holds, fails, or repeats them, so a test of
    /// the caller makes each order of completions and requests on demand.
    ///
    /// ```
    /// # #[cfg(any(linux_kernel, target_vendor = "apple", target_os = "windows"))]
    /// # fn main() -> Result<(), rsasync::driver::Error> {
    /// use rsasync::driver::{Config, Delivery, Driver};
    ///
    /// let mut driver = Driver::new(Config::new().delivery(Delivery::Controlled))?;
    /// assert!(driver.control().is_some());
    /// # Ok(())
    /// # }
    /// # #[cfg(not(any(linux_kernel, target_vendor = "apple", target_os = "windows")))]
    /// # fn main() {}
    /// ```
    #[must_use]
    pub const fn delivery(self, delivery: Delivery) -> Self {
        Self { delivery, ..self }
    }

    /// Requires `backend`: with [`Backend::IoUring`], a kernel that refuses io_uring makes
    /// [`Driver::new`] refuse with [`Error::Refused`], before a driver exists. With no
    /// requirement, the driver runs io_uring, and it runs epoll when the creation of the ring
    /// fails with `EPERM` or `ENOSYS`. [`Report::backend`] and [`Report::fallback`] state it.
    ///
    /// On Windows, [`Backend::IoRing`] runs the reads, writes, and syncs of files on an I/O ring,
    /// and a system whose probe refuses the ring makes [`Driver::new`] refuse with
    /// [`Error::Refused`]. [`Backend::Iocp`] runs each file operation as on a system with no ring.
    /// With no requirement, the driver runs IoRing where the probe passes, and IOCP else.
    #[must_use]
    pub const fn backend(self, backend: Backend) -> Self {
        Self {
            backend: Some(backend),
            ..self
        }
    }

    /// Requires `feature`: on a kernel with no such feature, [`Driver::new`] refuses with
    /// [`Error::Unsupported`], before a driver exists. With no requirement, the driver uses the
    /// route of each call that the kernel has, and [`Driver::report`] states it.
    #[must_use]
    pub const fn require(self, feature: Feature) -> Self {
        Self {
            required: self.required.with(feature),
            ..self
        }
    }

    /// The entries of the submission queue. The kernel rounds the number up to a power of two.
    #[must_use]
    pub const fn submissions(self, submissions: u32) -> Self {
        Self { submissions, ..self }
    }

    /// The number of operation slots: by default, two for each of the [`Config::resources`] and 64
    /// more, so each connection can wait for its next request while it sends a reply. A zero-copy
    /// send reserves two until the kernel releases it. The driver refuses a submission that needs
    /// more slots than are free.
    #[must_use]
    pub const fn operations(self, operations: u32) -> Self {
        Self {
            operations: Some(operations),
            ..self
        }
    }

    /// The number of operation slots of a driver of this value.
    pub(crate) const fn operation_slots(&self) -> u32 {
        match self.operations {
            Some(operations) => operations,
            None => self.resources.saturating_mul(2).saturating_add(64),
        }
    }

    /// The room for the completions of a driver of this value.
    fn completions(&self) -> u32 {
        (self.operation_slots().max(self.submissions))
            .saturating_mul(2)
            .min(1 << 16)
    }

    /// The size of the entries of the ring of a driver of this value.
    #[cfg(linux_kernel)]
    fn entries(&self) -> Entries {
        if self.required.contains(Feature::NvmeCommands) {
            Entries::Wide
        } else {
            Entries::Narrow
        }
    }

    /// The descriptors that the operations of the resources name: [`Files::Plain`], the default,
    /// or [`Files::Registered`], a file table of the ring. [`Report::files`] gives the table in use.
    #[must_use]
    pub const fn files(self, files: Files) -> Self {
        Self { files, ..self }
    }

    /// Selects how the driver waits for file operations on io_uring.
    /// The default is [`FileWait::Bounded`]. No mode changes host settings or caller deadlines.
    #[cfg(linux_kernel)]
    #[must_use]
    pub const fn file_wait(self, file_wait: FileWait) -> Self {
        Self { file_wait, ..self }
    }

    /// The kernel thread of [`FileWait::PolledOn`], or `None` for another mode.
    #[cfg(linux_kernel)]
    pub(crate) const fn poll_thread(&self) -> Option<Thread> {
        match self.file_wait {
            FileWait::PolledOn { cpu, idle } => Some(Thread {
                cpu,
                idle,
                of: self.poll_thread,
            }),
            _ => None,
        }
    }

    /// Starts the kernel thread of [`FileWait::PolledOn`], which the drivers of this value then share
    /// while the descriptor lives. Gives `None` for another mode, and for drivers with no ring.
    #[cfg(all(linux_kernel, local_io))]
    pub(crate) fn start_poll_thread(&mut self) -> Result<Option<OwnedFd>, Error> {
        let thread = match self.poll_thread() {
            Some(thread) if rings() && self.backend != Some(Backend::Epoll) => thread,
            _ => return Ok(None),
        };
        match thread.start() {
            Ok(ring) => {
                self.poll_thread = Some(ring.as_raw_fd());
                Ok(Some(ring))
            }
            // Each driver finds the same refusal. It then runs epoll, or it gives the error.
            Err(SetupError::Refused(_)) => Ok(None),
            Err(SetupError::Failed(error)) => Err(start_error(error)),
        }
    }

    /// Selects how the driver receives into whole stream buffers. On io_uring, [`Shot::Multi`]
    /// is the default. [`Shot::Single`] submits once per receive. [`Driver::provide_with_regions`]
    /// always uses [`Shot::Single`] for stream sockets.
    /// [`Report::receives`] gives the form in use.
    #[must_use]
    pub const fn receives(self, receives: Shot) -> Self {
        Self { receives, ..self }
    }

    /// Selects how [`Driver::recv_selected_from`] receives UDP datagrams on io_uring.
    /// [`Shot::Single`] is the default. [`Shot::Multi`] reserves 192 bytes of each slot
    /// for the message header, address and metadata. Add these bytes to the largest payload.
    /// [`Driver::recv_batch`] then takes its datagrams from the same receive. Movable sockets use
    /// single receives. [`Report::datagram_receives`] gives the mode in use.
    #[must_use]
    pub const fn datagram_receives(self, datagram_receives: Shot) -> Self {
        Self {
            datagram_receives,
            ..self
        }
    }

    /// The resources, such as descriptors, that the driver can own at one time: at most 2^28. An accept
    /// waits while none is free. Three quarters of the resources of all workers also bound the accepted
    /// connections of a runtime (`Startup::connections`). On Linux and macOS, each movable worker also adds
    /// this number of sockets to the readiness queue that the movable workers share. A receive of a socket
    /// above that number is an operation of the driver.
    #[must_use]
    pub const fn resources(self, resources: u32) -> Self {
        Self { resources, ..self }
    }

    /// At least `resources`, but no more than the operation slots of a driver serve.
    #[cfg(local_io)]
    pub(crate) fn raise_resources(self, resources: u32) -> Self {
        self.resources(self.resources.max(resources.min((MAX_SLOTS - 64) / 2)))
    }

    /// The resources that the driver can own at one time.
    #[cfg(local_io)]
    pub(crate) const fn resource_slots(&self) -> u32 {
        self.resources
    }

    /// The child processes that the driver can own at one time ([`Driver::spawn`]). Each one also
    /// holds an operation slot until its status is taken or it drops.
    #[must_use]
    pub const fn children(self, children: u32) -> Self {
        Self { children, ..self }
    }

    /// The most completions that one turn gives to their futures.
    #[must_use]
    pub const fn completions_per_turn(self, completions: u32) -> Self {
        Self {
            completions_per_turn: completions,
            ..self
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new()
    }
}

/// Why the driver did not start.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The kernel or its policy refuses io_uring (`EPERM` or `ENOSYS`), for example under the
    /// default seccomp profile of a container or with `kernel.io_uring_disabled`, and
    /// [`Config::backend`] requires [`Backend::IoUring`]. On Windows, the IoRing probe refuses the
    /// ring and [`Config::backend`] requires [`Backend::IoRing`]: the error is the `HRESULT` of
    /// [`Report::fallback`]. [`Config::backend`] also refuses with this error, of the kind
    /// `Unsupported`, a backend that the system does not have.
    Refused(io::Error),
    /// A limit of [`Config`] is 0 or above what the kernel takes, or no kernel thread can run on the CPU
    /// that it names.
    Config,
    /// The budget of the runtime refused a table of the driver.
    Budget(crate::capacity::Exhausted),
    /// Another failure of the system, for example no memory.
    System(io::Error),
    /// The kernel has no feature of these, which [`Config::require`] required.
    Unsupported(Features),
}

impl From<SpaceError> for Error {
    fn from(error: SpaceError) -> Self {
        match error {
            SpaceError::Allocation => refused(AllocError),
            #[cfg(local_io)]
            SpaceError::Budget(exhausted) => Self::Budget(exhausted),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(error) => write!(f, "the system refuses the required backend: {error}"),
            Self::Config => f.write_str("a limit of the driver configuration is 0 or too large, or its CPU is offline"),
            Self::Budget(error) => write!(f, "the budget refused a driver table: {error}"),
            Self::System(error) => write!(f, "the driver did not start: {error}"),
            Self::Unsupported(missing) => write!(f, "the kernel has no required feature of {missing:?}"),
        }
    }
}

impl core::error::Error for Error {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Refused(error) | Self::System(error) => Some(error),
            Self::Budget(error) => Some(error),
            Self::Config | Self::Unsupported(_) => None,
        }
    }
}

/// When a turn enters the kernel for its pushed entries and the deferred work of the kernel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Enter {
    /// In the turn: [`Driver::turn`].
    Now,
    /// In the turn of an owner with ready work: [`Driver::turn_busy`].
    #[cfg(local_io)]
    Busy,
    /// In the wait that follows a turn with no work, which submits and waits in one entry.
    AtWait,
}

/// What one [`Driver::turn`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Turn {
    completed: u32,
    more: bool,
    #[cfg(linux_kernel)]
    deadline: Option<crate::time::Deadline>,
}

impl Turn {
    /// The completions that the turn took from the ring, which the bound of the turn counts.
    /// They include the completions of the driver itself, such as the result of a cancel and the
    /// end of the poll of its wake descriptor, so the count can exceed the operations that
    /// the turn ended.
    #[must_use]
    pub const fn completed(self) -> u32 {
        self.completed
    }

    /// Work remains for another turn: completions beyond the bound of the turn, work of the
    /// kernel, or requests of other threads. Turn again before a wait.
    #[must_use]
    pub const fn more(self) -> bool {
        self.more
    }

    /// The earliest drain limit of a socket that waits for a release, or `None` if none is due.
    /// Turn the driver again at that instant to apply [`Config::drain_limit`].
    #[cfg(linux_kernel)]
    #[must_use]
    pub const fn deadline(self) -> Option<crate::time::Deadline> {
        self.deadline
    }
}

/// What [`Driver::teardown`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Teardown {
    cancelled: u32,
    kept: u32,
    #[cfg(linux_kernel)]
    detached: u32,
    #[cfg(linux_kernel)]
    resets: u32,
}

impl Teardown {
    /// The operations that were still running, which teardown cancelled. Each one has ended.
    #[must_use]
    pub const fn cancelled(self) -> u32 {
        self.cancelled
    }

    /// The children with [`End::Keep`] that teardown left unreaped, because they still ran.
    /// Nothing reaps them now: each one stays a zombie after its end until this process ends. On
    /// Windows, the driver closed the handle of each one, and the system frees it at its end.
    #[must_use]
    pub const fn kept(self) -> u32 {
        self.kept
    }

    /// The closes of this driver that returned while a zero-copy send of the stream still waited
    /// for its release, with the streams that teardown closed in that state.
    #[cfg(linux_kernel)]
    #[must_use]
    pub const fn detached(self) -> u32 {
        self.detached
    }

    /// The resets that ended the wait of such a stream for its peer: at its drain limit, or in
    /// this teardown.
    #[cfg(linux_kernel)]
    #[must_use]
    pub const fn resets(self) -> u32 {
        self.resets
    }
}

/// A vector of `count` items from `make`, or `AllocError` when the allocator refuses it.
pub(crate) fn filled<T>(count: usize, make: impl FnMut() -> T) -> Result<Vec<T>, AllocError> {
    let mut items = room(count)?;
    items.resize_with(count, make);
    Ok(items)
}

/// The I/O error of a refusal of the allocator.
pub(crate) fn out_of_memory(_: AllocError) -> io::Error {
    io::ErrorKind::OutOfMemory.into()
}

/// The error of a driver to which the allocator gave no memory.
fn refused(error: AllocError) -> Error {
    Error::System(out_of_memory(error))
}

/// Whether a driver of this process can start a ring. Android denies io_uring to apps, and a replay has
/// only the readiness backend.
#[cfg(linux_kernel)]
fn rings() -> bool {
    cfg!(not(target_os = "android")) && !crate::sync::replaying()
}

/// The error of a backend that did not start: each backend refuses a limit with `InvalidInput`.
fn start_error(error: io::Error) -> Error {
    match error.kind() {
        io::ErrorKind::InvalidInput => Error::Config,
        _ => Error::System(error),
    }
}

/// Wakes the driver from any thread: its wake descriptor becomes readable.
#[derive(Debug, Clone)]
pub struct WakeHandle(Arc<Shared>);

impl WakeHandle {
    /// Makes the wake descriptor of the driver readable, so that its caller turns it.
    pub fn wake(&self) {
        self.0.wake();
    }

    /// The runtime reads the count at shutdown and after it joins this worker.
    #[cfg(local_io)]
    pub(crate) fn dropped_sent(&self) -> u64 {
        // The join orders the final read after each add. The first read is a snapshot.
        self.0.dropped_sent.load(Ordering::Relaxed)
    }
}

/// The resources of a driver operation. The driver keeps them until the terminal event of the
/// operation, in the slot of the operation, so each address that the kernel uses stays the same.
/// The fields hold what the home writes for the kinds of more than one medium, and the payload
/// holds the resources of the kind.
///
/// The order of the fields is stated: the fields of each kind come first, and the large payload
/// last, so a receive or a send touches the first cache lines of its slot. A start writes the
/// fields of its kind in place, over the empty ones.
#[derive(Debug, Default)]
#[repr(C)]
pub(crate) struct Held {
    /// The loan of the buffer that a receive or a read fills.
    pub(crate) loan: Option<WriteLoan<Backing>>,
    /// The next operation that waits in the same direction, in start order.
    pub(crate) next: Option<OpId>,
    /// The home asked the kernel to cancel the operation.
    pub(crate) cancelled: bool,
    /// The call of a pipe operation on a ring that waits for readiness first is in the kernel,
    /// after the end of its poll ([`tcp::Path::PipeAfterPoll`]). The poll and the call have the
    /// user data of the operation, so this flag tells their completions apart.
    #[cfg(linux_kernel)]
    pub(crate) called: bool,
    /// An error of the home that the future gives in place of the result of the kernel.
    pub(crate) error: Option<io::ErrorKind>,
    /// The bytes that a receive copied from the data that an abandoned receive left, the bytes
    /// that the earlier sends of the kernel of a send of each byte sent ([`Kind::SendAll`]), or the
    /// accepted prefix that a zero-copy send queue already moved to its release slot.
    pub(crate) copied: usize,
    /// A send on a failed direction gives this error, with no submission.
    pub(crate) failed: Option<WriteFailed>,
    /// The socket that an accept, a connect, or a bind gave, or the file that an open gave.
    pub(crate) accepted: Option<Resource>,
    /// The report of a close.
    pub(crate) closed: Option<Closed>,
    /// The descriptor and the chain of an operation of a movable resource, which no driver owns.
    #[cfg(movable_io)]
    pub(crate) plain: Option<plain::Plain>,
    /// The receive waits for data before its first try (`IORING_RECVSEND_POLL_FIRST`): the receive
    /// before it on its direction did not fill its buffer, so the socket is likely empty.
    #[cfg(movable_io)]
    pub(crate) poll_first: bool,
    /// The count, or the negative error number, with which the first try of a movable send ended it
    /// in its call. 0 for an operation that needs its submission.
    #[cfg(movable_io)]
    pub(crate) tried: i32,
    /// The resources of the kind of the operation. Its start sets the variant, and nothing
    /// changes the variant before the terminal event.
    pub(crate) payload: Payload,
}

impl Held {
    /// The identity in the kernel of the operation `id` of these resources: a zero-copy send of a
    /// movable send queue has that of its release slot.
    #[cfg_attr(
        not(all(movable_io, linux_kernel)),
        expect(clippy::unused_self, reason = "only a movable queue on Linux has another identity")
    )]
    fn target(&self, id: OpId) -> OpId {
        cfg_select! {
            all(movable_io, linux_kernel) => match &self.payload {
                Payload::Queued { front, .. } => front.loan.unwrap_or(id),
                _ => id,
            },
            _ => id,
        }
    }
}

#[cfg(local_io)]
impl Held {
    /// The resources of a receive that no driver records.
    #[cold]
    pub(crate) fn receive(loan: Option<WriteLoan<Backing>>) -> Self {
        Self {
            loan,
            ..Self::default()
        }
    }
}

// Each of the `Config::operations` slots holds one `Held`, so a kind with large inline resources
// goes into its own variant of `Payload`, and a larger bound needs a reviewed change. With the 48
// other bytes of its `completion::Entry`, a `Held` of the bound fills 9 cache lines. On a 64-bit
// target, the largest variant is `Payload::SendTo`, and `Held` has 504 bytes on Linux.
const _: () = assert!(
    size_of::<Held>() <= 528,
    "the resources of an operation grew: put the new resources into the payload of their kind"
);

/// The resources of one kind of operation.
#[derive(Debug, Default)]
pub(crate) enum Payload {
    /// No resources: for example a shutdown, a close, a receive, or a sync of a file.
    #[default]
    Empty,
    /// The lease of a send or a write.
    Lease(Lease),
    /// The regions of a vectored send or write, and the message header that names them.
    Regions(Regions),
    /// The accepted leases of a gathered queue send, until its release notice.
    #[cfg(linux_kernel)]
    Gather {
        leases: Vec<Lease>,
        _charge: crate::capacity::Permit,
    },
    /// The regions of a zero-copy send of a movable send queue, until its release notice.
    #[cfg(all(movable_io, linux_kernel))]
    Lent(plain::Lent),
    /// The step of a file range of the send queue of a stream of the driver.
    #[cfg(unix)]
    Range(range::RangeSend),
    /// The descriptor of a wait for readiness or of an NVMe command, which stays open until its end,
    /// and the lease of a write command.
    #[cfg(unix)]
    Descriptor {
        _fd: crate::memory::Arc<OwnedFd>,
        lease: Option<Lease>,
    },
    /// What the drain of the send queue of a movable stream sends now, and that queue. The end of
    /// each send of the drain updates both ([`plain::drained`]).
    #[cfg(movable_io)]
    Queued {
        front: plain::Front,
        queue: Arc<plain::Queue>,
    },
    /// The socket that the bind or the connect of a movable IPC resource made at once, and the
    /// lock of a listener ([`plain::made`]).
    #[cfg(all(movable_io, unix))]
    Made { socket: Handle, lock: Option<Handle> },
    /// The pipe instance or client that the bind or the connect of a movable IPC resource made at
    /// once on Windows, and what a listener keeps for its next instances ([`plain::made`]).
    #[cfg(all(movable_io, target_os = "windows"))]
    Made {
        socket: std::os::windows::io::OwnedHandle,
        listening: Option<Box<ipc::Listening>>,
    },
    /// The address of a connect or a bind, the local address that a bind gives, or the peer
    /// address that an accept writes, and the connection.
    Socket(Arrival),
    /// The message of a datagram receive, which the kernel writes.
    Receive(udp::Message),
    /// The facts of a datagram that an earlier receive took, for a receive with no entry in the
    /// kernel.
    Received(rssocket::udp::Received),
    /// The datagram of a send, and its message, which the kernel reads.
    SendTo { message: udp::Message, datagram: Datagram },
    /// The send result no longer owns the datagram.
    #[cfg(linux_kernel)]
    SentTo(io::Result<usize>),
    /// The payload of a zero-copy send on a stream moved to its release slot. The abandoned rule
    /// still needs its length.
    #[cfg(linux_kernel)]
    Sent(usize),
    /// The datagrams of a batch, and its progress while its completions come.
    Batch { batch: udp::Batch, progress: udp::Progress },
    /// The paths of a rename or an unlink, which the kernel reads: C strings, and UTF-16 strings on
    /// Windows.
    Paths {
        _path: file::Name,
        _target: Option<file::Name>,
    },
    /// The open of a file or a directory: its path, which the kernel reads, and what the open
    /// gives, such as the alignment of direct I/O.
    Open(file::Opening),
    /// The structure that a `statx` of a file writes on Linux, an `fstat` on macOS, and
    /// `GetFileInformationByHandleEx` on Windows.
    Stat(file::Stat),
    /// The buffers of a vectored read of a file.
    Buffers(Buffers),
    /// The waiter of the job of an operation that runs on the blocking service.
    Job(crate::blocking::Waiter<i32>),
    /// The waiter of the job of a spawn, and the child that the home makes at the end of the job.
    Spawn {
        waiter: crate::blocking::Waiter<io::Result<process::Spawned>>,
        child: Option<process::Registered>,
    },
    /// The status of a child, which a `waitid` of the exit operation writes.
    Exit(process::SigInfo),
}

/// A connection before a resource takes it.
#[derive(Debug)]
pub(crate) struct Arrival {
    pub(crate) peer: SockAddrStorage,
    pub(crate) peer_len: u32,
    /// The socket, until a resource of the driver or a movable resource takes it.
    pub(crate) connection: Option<Handle>,
    /// The ticket of the connection, which its resource then keeps.
    pub(crate) ticket: Option<Ticket>,
}

impl Payload {
    /// The address `peer` of `peer_len` bytes, with no connection.
    pub(crate) const fn socket(peer: SockAddrStorage, peer_len: u32) -> Self {
        Self::Socket(Arrival {
            peer,
            peer_len,
            connection: None,
            ticket: None,
        })
    }

    /// The facts of the datagram of a receive with `result`.
    fn datagram(&self, result: i32) -> io::Result<rssocket::udp::Received> {
        let len = tcp::count(result)?;
        match self {
            Self::Receive(message) => message.received(len),
            Self::Received(received) => Ok(*received),
            _ => Err(io::ErrorKind::InvalidData.into()),
        }
    }

    /// The length of the payload of a send on a stream.
    fn sent_len(&self) -> usize {
        match self {
            Self::Lease(lease) => lease.initialized(),
            Self::Regions(regions) => regions.total(),
            #[cfg(linux_kernel)]
            Self::Sent(len) => *len,
            #[cfg(linux_kernel)]
            Self::Gather { leases, .. } => leases.iter().map(Lease::initialized).sum(),
            #[cfg(all(movable_io, linux_kernel))]
            Self::Lent(lent) => lent.leases.iter().map(Lease::initialized).sum(),
            _ => 0,
        }
    }

    /// Takes only the lease. An empty static slice needs no allocation or release.
    fn take_lease(&mut self) -> Option<Lease> {
        match self {
            Self::Lease(lease) => Some(mem::replace(lease, Lease::from(&[][..]))),
            #[cfg(unix)]
            Self::Descriptor { lease, .. } => lease.take(),
            _ => None,
        }
    }

    /// The step of a file range of a send queue.
    #[cfg(unix)]
    fn range(&mut self) -> Option<&mut range::RangeSend> {
        match self {
            Self::Range(send) => Some(send),
            #[cfg(movable_io)]
            Self::Queued { front, .. } => front.range.as_mut(),
            _ => None,
        }
    }

    /// The address of a connect or a bind, the local address that a bind gives, or the peer
    /// address that an accept writes, with its length.
    pub(crate) fn peer(&mut self) -> Option<(&mut SockAddrStorage, &mut u32)> {
        match self {
            Self::Socket(Arrival { peer, peer_len, .. }) => Some((peer, peer_len)),
            _ => None,
        }
    }

    /// The datagrams of a batch.
    pub(crate) fn batch(&mut self) -> Option<&mut udp::Batch> {
        match self {
            Self::Batch { batch, .. } => Some(batch),
            _ => None,
        }
    }
}

/// What an operation is: the direction that it uses, and what the home does at its terminal
/// event.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// An operation with no direction, for example a read of a pipe in a test.
    #[default]
    Other,
    /// A receive into the loan of the caller's buffer.
    Recv,
    /// A receive into a buffer that the kernel selects, which becomes the loan.
    Selected,
    /// A send of the lease.
    Send,
    /// A send of each byte of the lease, in as many sends of the kernel as it takes: a send that
    /// sent only part of its bytes goes again with the rest (`Held::copied` counts the bytes that
    /// went), until each byte went, the send failed, or a cancel took effect.
    SendAll,
    /// A send of the regions, in order.
    Vectored,
    /// A send of the regions of the send queue of a stream ([`Driver::admit`]), which no future
    /// owns: its end gives its count to the queue, and the next send starts at the first byte that
    /// the kernel did not take.
    Queued,
    /// A shutdown of the write side of a stream.
    Shutdown,
    /// A connect of a new socket, which `accepted` holds.
    Connect,
    /// A bind and a listen of a new socket, which `accepted` holds.
    Bind,
    /// An accept: the result is a new descriptor.
    Accept,
    /// A receive of one datagram into the loan of the caller's buffer.
    RecvFrom,
    /// A receive of one datagram into a buffer that the kernel selects.
    RecvSelectedFrom,
    /// A receive of several datagrams into buffers that the kernel selects: one linked receive for
    /// each, or the multishot receive of the socket.
    RecvBatch,
    /// A send of one datagram, or of a batch of segments.
    SendTo,
    /// A send of several datagrams, one linked send for each.
    SendBatch,
    /// A close, which ends after each operation of its resource ends.
    Close,
    /// An operation of a file or a directory, which runs at the same time as the others of its
    /// file.
    File(file::Op),
    /// A spawn of a child in the child slot of the index, as a job of the blocking service.
    Spawn(u32),
    /// The exit of the child in the child slot of the index: it ends when the driver reaps the
    /// child.
    Exit(u32),
}

impl Kind {
    /// A close or spawn runs to completion even if the caller cancels or drops its future.
    const fn runs_alone(self) -> bool {
        matches!(self, Self::Close | Self::Spawn(_))
    }

    /// Whether the operation uses the write direction of a stream. A drop of its future does not
    /// cancel it.
    pub(crate) const fn writes(self) -> bool {
        matches!(
            self,
            Self::Send
                | Self::SendAll
                | Self::Vectored
                | Self::Queued
                | Self::Shutdown
                | Self::SendTo
                | Self::SendBatch
        )
    }

    /// A datagram receive returns the source and control messages as well as the payload.
    const fn reads_datagram(self) -> bool {
        matches!(self, Self::RecvFrom | Self::RecvSelectedFrom | Self::RecvBatch)
    }

    /// A stream or datagram receive can take buffers from an armed receive.
    const fn reads_socket(self) -> bool {
        matches!(self, Self::Recv | Self::Selected) || self.reads_datagram()
    }

    /// These receives select a buffer from the driver's pool on arrival.
    const fn needs_pool(self) -> bool {
        matches!(self, Self::Selected | Self::RecvSelectedFrom | Self::RecvBatch)
    }

    /// Whether the operation is a batch of linked entries, one completion for each, in order.
    pub(crate) const fn batch(self) -> bool {
        matches!(self, Self::SendBatch | Self::RecvBatch)
    }

    /// The direction of a stream whose bytes the operation moves.
    #[cfg(linux_kernel)]
    const fn half(self) -> Option<Half> {
        match self {
            Self::Recv | Self::Selected => Some(Half::Read),
            Self::Send | Self::SendAll | Self::Vectored | Self::Queued => Some(Half::Write),
            _ => None,
        }
    }

    /// The harvest must process part of `result` before it reaches the table.
    const fn before_table(self, result: i32) -> bool {
        match self {
            Self::RecvBatch | Self::SendBatch | Self::Queued | Self::SendAll | Self::Exit(_) => true,
            Self::Selected | Self::RecvSelectedFrom => result == -tcp::ENOBUFS,
            #[cfg(target_os = "windows")]
            Self::Accept => iocp::client_left(result),
            _ => false,
        }
    }
}

/// The facts of an operation that the operation table keeps for the home: its resource, its
/// kind, buffer group and consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Tag {
    pub(crate) resource: Option<Resource>,
    pub(crate) kind: Kind,
    pub(crate) consumer: Consumer,
    group: u16,
    /// The form of the entry of a zero-copy send. Its kind is the kind of the copy send, so each
    /// rule of its direction applies. Two flat fields keep the size of the tag.
    #[cfg(linux_kernel)]
    form: Option<zero_copy::Form>,
    /// The index of the release slot of a zero-copy send.
    #[cfg(linux_kernel)]
    release: u32,
}

impl Tag {
    /// The tag of an operation of `kind` on `resource`, whose consumer can be on any thread.
    pub(crate) const fn new(resource: Option<Resource>, kind: Kind) -> Self {
        Self {
            resource,
            kind,
            consumer: Consumer::Any,
            group: GROUP,
            #[cfg(linux_kernel)]
            form: None,
            #[cfg(linux_kernel)]
            release: 0,
        }
    }

    /// The tag of a zero-copy send whose entry has `form`, with the release slot `release`.
    #[cfg(linux_kernel)]
    fn zero_copy(self, release: OpId, form: zero_copy::Form) -> Self {
        Self {
            form: Some(form),
            release: release.index(),
            ..self
        }
    }

    /// Whether the operation is a zero-copy send of a movable send queue ([`plain::Lent`]).
    #[cfg(all(movable_io, linux_kernel))]
    const fn lent(&self) -> bool {
        self.form.is_some() && self.resource.is_none()
    }

    /// Remember the group through resubmission and completion, even after cancellation.
    fn grouped(mut self, medium: Medium, report: &Report) -> Self {
        if self.kind == Kind::Selected && medium.is_stream() && report.incremental_streams() {
            self.group = crate::uring::REGIONS;
        }
        self
    }

    /// The completions that the operation posts.
    fn shape(&self) -> Shape {
        #[cfg(linux_kernel)]
        if self.form.is_some() {
            return Shape::ZeroCopy;
        }
        if self.kind.batch() {
            Shape::Multishot
        } else {
            Shape::Single
        }
    }

    /// The harvest must process part of `result` before it reaches the table.
    const fn before_table(&self, result: i32) -> bool {
        #[cfg(linux_kernel)]
        if self.form.is_some() {
            return true;
        }
        self.kind.before_table(result)
    }
}

/// Where the consumer of an operation polls it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Consumer {
    /// On any thread: the completion entry and its waiter give the result and the wake.
    Any,
    /// On the thread of the home, through its driver: the operation of a local type, whose future
    /// is not `Send`. The home takes the result in place and wakes the waiter that the driver
    /// keeps.
    #[cfg(local_io)]
    Home,
}

/// Why the driver refused an operation. The caller keeps what it gave.
// A full word: beside a buffer in a result, a byte splits each move of a buffer into odd pieces,
// and the next load of a word waits for the stores of its pieces.
#[repr(u64)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reason {
    /// Each operation slot is in use.
    Operations,
    /// The submission queue is full, also after one submit.
    Queue,
    /// The descriptor or the child is not one that this driver owns: another driver made it, or it
    /// closed.
    Resource,
    /// A call of `rsasync::local` or `rsasync::movable` has no driver on this thread that it can
    /// use: the thread runs no owner of a `Runtime`, its owner is a `task::LocalOwner`, which has no
    /// driver, or the driver of `Runtime::block_on` did not start, and `block_on` then gives its
    /// error. A turn of the driver also uses it, so a call in a destructor that the turn runs gets
    /// this refusal.
    #[cfg(local_io)]
    NoDriver,
    /// The driver has no provided buffers ([`Driver::provide`]). A Windows registered
    /// send needs a nonempty lease that owns its pool slot alone. A receive needs space.
    Buffers,
    /// Each resource slot of the driver is in use.
    Resources,
    /// The descriptor is not a pipe or a FIFO.
    NotPipe,
    /// The descriptor is not a connected TCP socket: for example a UDP socket, a listener, a
    /// Unix-domain socket, or a socket with no peer.
    NotTcp,
    /// The stream has an operation that runs or waits, or a state that a later operation or its
    /// close takes: bytes, an error, or a report that a dropped operation left, or a multishot
    /// receive. A send also gives it while the send queue of the stream holds bytes
    /// ([`Driver::admit`]), and an admission while another send runs or waits.
    Busy,
    /// The region, the file range, or the record exceeds the room or offset range of the send queue.
    /// See [`Driver::poll_room`].
    Full,
    /// The write direction of the stream failed, so its send queue admits nothing:
    /// [`Driver::accepted`] gives the error and the bytes that went.
    Failed,
    /// The pipe end does not have the direction of the adoption: a read end for a writer, or a
    /// write end for a reader.
    Direction,
    /// The operation does not apply to this resource: for example a half-close of a pipe, or a
    /// record with a content type on a stream with no send keys in the kernel. Or the driver does not
    /// have the [`Feature`] that the operation needs.
    Unsupported,
    /// The buffer, the length, or the offset of a direct-I/O operation does not have the
    /// [`Alignment`] of its file.
    Alignment,
    /// The operation runs on the blocking service on this kernel or backend
    /// ([`Route::BlockingService`]), and the driver has no service ([`Driver::use_blocking`]), or
    /// the service refused the job.
    Blocking,
    /// The allocator did not give the memory of the operation, such as the job of an operation on
    /// the blocking service. A later operation can succeed.
    Allocation,
    /// The budget refused the memory of the operation: a call of `rsasync::movable` charges the
    /// state that its direction keeps to the budget of the owner of the thread, as each owner of a
    /// runtime charges its memory to the one budget of the runtime, and
    /// [`Driver::set_send_limits`] charges its queue. On Linux and macOS, the first file range or
    /// record of a queue charges the list of them. On Linux, also the socket memory of the runtime
    /// (`Builder::socket_memory`) refused a connect or an adoption. A later operation can succeed.
    Budget,
    /// Each child slot of the driver is in use ([`Config::children`]).
    Children,
    /// The child ended, and the [`std::process::Child`] that the refusal gives back has its
    /// status.
    Exited,
    /// The process descriptor names no unreaped child of this process: the descriptor of another
    /// process, of a child that something reaped, or a descriptor that is no process descriptor
    /// ([`Driver::adopt_pidfd`]).
    #[cfg(linux_kernel)]
    NotChild,
    /// The child does not lead its process group, so it has no tree that the caller made
    /// ([`Tree::Made`]).
    #[cfg(unix)]
    NoGroup,
    /// The handle names no process with the access that the driver needs (`SYNCHRONIZE`,
    /// `PROCESS_QUERY_LIMITED_INFORMATION`, and `PROCESS_TERMINATE`), or the handle of the tree
    /// names no Job Object with `JOB_OBJECT_QUERY` and `JOB_OBJECT_TERMINATE`
    /// ([`Driver::adopt_process`]).
    #[cfg(target_os = "windows")]
    Access,
    /// The Job Object that the caller gave as the tree does not hold the child
    /// ([`Driver::adopt_process`]).
    #[cfg(target_os = "windows")]
    NoJob,
    /// The kernel refused to register the descriptor. On epoll, `epoll_ctl` failed, for example at the
    /// limit of `fs.epoll.max_user_watches`. On kqueue, `kevent64` refused a registration, for
    /// example with no kernel memory. On IOCP, the association of the socket with the port failed
    /// (`CreateIoCompletionPort`), or the socket handle has significant bits above the low 32.
    Register,
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Operations => "each operation slot of the driver is in use: raise Config::operations",
            Self::Queue => "the submission queue of the driver is full",
            Self::Resource => "this driver does not own the descriptor or the child",
            #[cfg(local_io)]
            Self::NoDriver => "this thread has no driver that the call can use",
            Self::Buffers => "the driver has no buffer for the operation",
            Self::Resources => "each resource slot of the driver is in use: raise Config::resources",
            Self::NotPipe => "the descriptor is not a pipe",
            Self::NotTcp => "the descriptor is not a connected TCP socket",
            Self::Busy => "an earlier operation of the stream did not end",
            Self::Full => "the send queue has no room",
            Self::Failed => "the write direction of the stream failed",
            Self::Direction => "the pipe end has the other direction",
            Self::Unsupported => "the resource or the backend does not have this operation",
            Self::Alignment => "the buffer, the length, or the offset is not aligned",
            Self::Blocking => "the blocking service refused the operation, or the driver has none",
            Self::Allocation => "the allocator did not give the memory of the operation",
            Self::Budget => "the budget cannot charge the operation",
            Self::Children => "each child slot of the driver is in use: raise Config::children",
            Self::Exited => "the child ended",
            #[cfg(linux_kernel)]
            Self::NotChild => "the descriptor names no unreaped child of this process",
            #[cfg(unix)]
            Self::NoGroup => "the child does not lead its process group",
            #[cfg(target_os = "windows")]
            Self::Access => "the handle does not give the access that the driver needs",
            #[cfg(target_os = "windows")]
            Self::NoJob => "the job object does not hold the child",
            Self::Register => "the system did not register the descriptor",
        })
    }
}

impl core::error::Error for Reason {}

/// A refused operation: the reason, and the buffer or the resource that the caller gave.
pub type Refused<T> = crate::Refused<T, Reason>;

/// The driver ended before the operation gave its result to its future: teardown released the
/// result, or the driver dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ended;

impl fmt::Display for Ended {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the driver ended before the operation gave its result")
    }
}

impl core::error::Error for Ended {}

/// The future of one operation. It can move to another thread while the driver stays driven, and
/// it wakes the waker of its latest poll. Dropping the future gives up its result. Keep turning
/// the driver until the kernel releases the resources of the operation.
///
/// The future borrows the direction of its stream, or its listener, for `'a`, so no other
/// operation can start in that direction while it exists. A poll makes the output on the thread
/// of the poll, so the future is `Send` only when its output is.
///
/// Poll the future while you turn the driver. [`Driver::block_on`] does both for one future.
///
/// # Panics
///
/// A poll after the future gave `Ready` panics, as for the futures of the standard library.
#[must_use = "drive the operation to completion or explicitly drop it and keep turning the driver"]
pub struct Operation<'a, T> {
    completion: Completion,
    output: Output<T>,
    /// The direction that the future borrows, and the output that its poll makes: a local resource
    /// is not `Send`, so the future that makes one stays on the thread of its home.
    marker: PhantomData<(&'a mut (), T)>,
}

/// How an operation makes its output from its result and its resources.
enum Output<T> {
    /// The output of a call of the driver.
    Driver(fn(i32, &mut Held) -> Option<T>),
    /// The output of a call of a local type, which also gets the state of the driver: each resource
    /// that it makes keeps the home of its close ([`Cleanup`]).
    #[cfg(local_io)]
    Local(fn(i32, &mut Held, &Arc<Shared>) -> Option<T>),
}

// The future never pins its output, which exists only at the end of a poll.
impl<T> Unpin for Operation<'_, T> {}

impl<'a, T> Operation<'a, T> {
    fn new(completion: Completion, output: fn(i32, &mut Held) -> Option<T>) -> Self {
        Self {
            completion,
            output: Output::Driver(output),
            marker: PhantomData,
        }
    }

    /// The same operation, with `output` in place of its output: the local I/O types give their own
    /// resources.
    #[cfg(local_io)]
    pub(crate) fn with_output<U>(self, output: fn(i32, &mut Held, &Arc<Shared>) -> Option<U>) -> Operation<'a, U> {
        Operation {
            completion: self.completion,
            output: Output::Local(output),
            marker: PhantomData,
        }
    }

    /// The same future with no borrow of its direction, for a local stream that keeps its receive
    /// between two polls. That stream ends the future before it starts another receive.
    #[cfg(local_io)]
    pub(crate) fn detached(self) -> Operation<'static, T> {
        Operation {
            completion: self.completion,
            output: self.output,
            marker: PhantomData,
        }
    }

    /// The completion of the operation, for a local socket that keeps its operation between two
    /// polls and makes the output itself.
    #[cfg(local_io)]
    pub(crate) fn into_completion(self) -> Completion {
        self.completion
    }

    /// The identity of the operation, which the [`Control`] of its driver takes.
    #[must_use]
    pub fn id(&self) -> OperationId {
        self.completion.id()
    }

    /// Asks the driver to cancel the operation. The future keeps its interest: it later gives
    /// the result, with the original buffer and its exact progress. A receive gives the bytes
    /// that it received before the cancel took effect, with no copy, and a send leaves its
    /// direction usable.
    pub fn cancel(&self) {
        self.completion.cancel(Cause::Consumer);
    }
}

impl<T> Operation<'_, T> {
    /// The poll of the future by `consumer`: at the home for a local type, and else on any thread.
    #[inline(always)]
    pub(crate) fn poll_by(&mut self, consumer: Consumer, cx: &mut Context<'_>) -> Poll<Result<T, Ended>> {
        // The output has its place here, and each layer below gives only a state.
        let mut output = None;
        let polled = self.completion.poll_with(consumer, cx, |result, held, shared| {
            put(&mut output, self.output.make(result, held, shared));
        });
        if polled.is_pending() {
            return Poll::Pending;
        }
        Poll::Ready(output.ok_or(Ended))
    }
}

impl<T> Future for Operation<'_, T> {
    type Output = Result<T, Ended>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().poll_by(Consumer::Any, cx)
    }
}

impl<T> Output<T> {
    #[inline(always)]
    fn make(&self, result: i32, held: &mut Held, _shared: &Arc<Shared>) -> Option<T> {
        match self {
            Self::Driver(output) => output(result, held),
            #[cfg(local_io)]
            Self::Local(output) => output(result, held, _shared),
        }
    }
}

impl<T> fmt::Debug for Operation<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Operation")
            .field("completion", &self.completion)
            .finish_non_exhaustive()
    }
}

/// The identity of a driver. No two drivers of the process have one identity, so a resource or a
/// child that one driver made never names a slot of another driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DriverId(NonZeroU64);

impl DriverId {
    /// A new identity. At the end of the count, `Driver::new` refuses with the kind
    /// `QuotaExceeded`, so no identity repeats. At one new driver each nanosecond, the count needs
    /// 584 years to reach its end.
    fn next() -> Result<Self, Error> {
        // Not 0 is the niche that keeps `Option<Resource>` at 16 bytes.
        static NEXT: AtomicU64 = AtomicU64::new(1);
        NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |next| next.checked_add(1))
            .ok()
            .and_then(NonZeroU64::new)
            .map(Self)
            .ok_or_else(|| Error::System(io::ErrorKind::QuotaExceeded.into()))
    }
}

/// A descriptor that the driver owns.
// Two full words, which a call takes in registers. After a copy of 16 bytes, a load of 4 bytes that
// starts in the last quarter waits until the copy is in the cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Resource {
    driver: DriverId,
    /// The index of the slot, above the generation of the slot.
    slot: u64,
}

impl Resource {
    const fn new(driver: DriverId, index: u32, generation: u32) -> Self {
        let slot = (index as u64) << 32 | generation as u64;
        Self { driver, slot }
    }

    const fn index(self) -> u32 {
        (self.slot >> 32) as u32
    }

    #[expect(clippy::cast_possible_truncation, reason = "the generation is the low 32 bits")]
    const fn generation(self) -> u32 {
        self.slot as u32
    }

    /// The user data of the completions of `half` of the record of the stream of this resource.
    const fn record(self, half: Half) -> u64 {
        let write = match half {
            Half::Read => 0,
            Half::Write => RECORD_WRITE,
        };
        RECORD | write | self.slot
    }
}

/// One descriptor slot of the driver.
///
/// The order of the fields is stated: each look checks the generation and the descriptor, and a
/// receive or a send uses the medium and its direction, so these come first. A slot starts at a
/// cache line, so the fields of a local receive and a local send of the record of a stream are in
/// its first two lines ([`tcp::Directions`]).
#[derive(Debug, Default)]
#[repr(C, align(64))]
struct Owned {
    generation: u32,
    fd: Option<Handle>,
    /// The descriptor is in the place of this slot in the file table of the ring.
    #[cfg(linux_kernel)]
    registered: bool,
    /// How the reads and the writes of the file end. Only a slot of a file is read.
    #[cfg(linux_kernel)]
    polling: Polling,
    /// State of SO_ZEROCOPY on the current epoll socket.
    #[cfg(linux_kernel)]
    zero_copy: zero_copy::Socket,
    /// What the descriptor is, which selects the calls of its operations.
    medium: Medium,
    /// The bytes that the stream sends until the next look at its send buffer.
    #[cfg(linux_kernel)]
    sends: plan::Left,
    /// The send low-water mark of a stream socket.
    #[cfg(target_vendor = "apple")]
    mark: poller::Mark,
    /// The directions of a stream or a listener, and what they keep.
    directions: tcp::Directions,
    /// The next free slot after this free slot, or `NO_SLOT`.
    next_free: u32,
    /// File operations or zero-copy notices that still need this descriptor.
    running: u32,
    /// The last operation of the file that runs alone on it (`file::Op::Alone`), on macOS and
    /// Windows, while the table says that it runs.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    exclusive: Option<OpId>,
    /// The port queues no packet for an operation of the socket that ends at its call
    /// (skip-on-success).
    #[cfg(target_os = "windows")]
    skips: bool,
    /// The request queue marks a closed RIO socket until its last entry.
    #[cfg(target_os = "windows")]
    rio: Option<core::num::NonZeroUsize>,
    /// The file or directory of this slot. On Windows this can also hold a named pipe.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    file: Option<file::Handles>,
    /// What a pipe listener keeps to make its next instance, on Windows.
    #[cfg(target_os = "windows")]
    listening: Option<Box<ipc::Listening>>,
    /// What the driver knows of the user of the client of an accepted pipe stream, on Windows.
    #[cfg(target_os = "windows")]
    client: Option<ipc::Client>,
    /// The lock file of an IPC listener, whose lock lives while the socket lives.
    #[cfg(any(linux_kernel, target_vendor = "apple"))]
    lock: Option<OwnedFd>,
    /// The ticket of a connection.
    ticket: Option<Ticket>,
}

/// What a resource of the driver is.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Medium {
    /// A TCP stream or listener: its operations are receives and sends.
    #[default]
    Stream,
    /// A Unix-domain stream or listener, with the operations of a TCP one.
    #[cfg(unix)]
    Unix,
    /// A pipe end: its operations are reads and writes, because a receive and a send need a
    /// socket. It has no half-close. On Windows, a named pipe of an IPC stream.
    Pipe,
    /// A UDP socket: its operations are datagram receives and sends. It has no half-close.
    Udp,
    /// A file or a directory: its operations are positional, and several run at one time.
    File,
}

impl Medium {
    /// Whether the resource is a stream socket or a listener.
    const fn is_stream(self) -> bool {
        cfg_select! {
            unix => matches!(self, Self::Stream | Self::Unix),
            _ => matches!(self, Self::Stream),
        }
    }
}

impl Owned {
    /// The direction `half` of the stream moved `result` bytes, or it failed ([`plan::Left`]).
    #[cfg(linux_kernel)]
    #[inline(always)]
    fn moved(&self, half: Half, result: impl TryInto<u32>) {
        let left = match half {
            Half::Read => self.directions.receives(),
            Half::Write => &self.sends,
        };
        if let Some(fd) = &self.fd {
            left.moved(self.ticket.as_ref(), borrow(fd), half, result);
        }
    }

    /// The place of the descriptor in the file table of the ring, when it is there: the index of
    /// the slot of `resource`.
    #[cfg_attr(
        not(linux_kernel),
        expect(clippy::unused_self, reason = "only io_uring has a file table")
    )]
    const fn place(&self, resource: Resource) -> Option<u32> {
        #[cfg(linux_kernel)]
        if self.registered {
            return Some(resource.index());
        }
        let _ = resource;
        None
    }

    /// How the entries of an operation of `kind` reach the descriptor, on a driver whose ring waits
    /// for the readiness of a pipe first when `polls` holds.
    #[cfg_attr(
        not(target_vendor = "apple"),
        expect(unused_variables, reason = "only macOS sends a stream in pieces")
    )]
    #[inline(always)]
    fn path(&self, kind: Kind, polls: bool) -> tcp::Path {
        let path = tcp::Path::of(self.medium, polls);
        #[cfg(target_vendor = "apple")]
        if let Some(fd) = &self.fd {
            return path.marked(kind, borrow(fd), &self.mark);
        }
        path
    }

    /// Whether the slot holds a resource.
    #[cfg(linux_kernel)]
    const fn used(&self) -> bool {
        self.fd.is_some()
    }

    /// A file and a socket use different fields on macOS and Windows.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    const fn used(&self) -> bool {
        #[cfg(target_os = "windows")]
        if self.rio.is_some() {
            return true;
        }
        self.fd.is_some() || self.file.is_some()
    }

    /// The number of the descriptor of the slot in an entry.
    #[cfg(unix)]
    #[inline]
    fn number(&self) -> Option<i32> {
        self.fd.as_ref().map(|fd| number(borrow(fd)))
    }

    /// The number of the socket or the handle of the slot in an entry.
    #[cfg(target_os = "windows")]
    fn number(&self) -> Option<i32> {
        self.fd.as_ref().map(|fd| number(borrow(fd))).or_else(|| {
            let handles = self.file.as_ref()?;
            file::windows::number(std::os::windows::io::AsRawHandle::as_raw_handle(&handles.file))
        })
    }
}

/// The descriptors that the driver owns.
#[derive(Debug)]
struct Resources {
    /// The driver of the resources.
    driver: DriverId,
    /// The slots that resources used, with room for each one of the limit.
    slots: List<Owned>,
    /// The entries of [`Shared::closes`], which come with the slots.
    #[cfg(local_io)]
    closes: Requests,
    /// The first free slot of these, or `NO_SLOT`: a release puts its slot first, so a new resource
    /// gets the slot that freed last, with no search.
    first_free: u32,
    /// The number of free slots, with those that no resource used yet.
    free: u32,
    /// The file operations that run, also those of a path or a movable file. A wait of the ring can
    /// bound each entry of the kernel while one runs (`FILE_WAIT`).
    file_operations: u32,
    /// The descriptor of the ring whose file table has a place for each slot ([`Files::Registered`]).
    #[cfg(linux_kernel)]
    files: Option<std::os::fd::RawFd>,
    /// The ring reads a pipe that blocks only on a kernel worker thread, so each pipe end has
    /// `O_NONBLOCK`, and each of its operations waits for readiness in the ring first
    /// ([`Route::Poll`] of [`Call::PipeData`]).
    #[cfg(linux_kernel)]
    pipes_poll: bool,
    /// The ring that polls for the direct reads and writes.
    #[cfg(linux_kernel)]
    polled: Option<Box<polled::Polled>>,
    /// The free slots that spawns keep for the pipe ends of their children, and accepts for their
    /// connections.
    reserved: u32,
    /// An accept waits for a free slot ([`Driver::follow`]).
    short: bool,
    /// The tickets of the runtime, and the line of the accepts of this driver.
    tickets: Option<(Tickets, Pin<Box<Acquirer>>)>,
    /// The registrations in the poller, on the epoll and kqueue backends, or the associations with
    /// the port.
    registrar: Registrar,
    /// The next registration fails ([`Control::fail_next_registration`]).
    fail_registration: bool,
    /// The buffers of the provided ring by identifier, and the buffers that the multishot receives
    /// of the streams keep for their next receives. A release of a stream gives its buffers back
    /// here.
    shelf: tcp::Shelf,
    #[cfg(linux_kernel)]
    regions: Option<Box<StreamRegions>>,
    /// The listeners of the groups that steer their connections.
    #[cfg(all(linux_kernel, local_io))]
    steered: Vec<steer::Steered>,
    /// The multishot receives and the sends of the records of the streams that run: a completion
    /// of each one can still come.
    in_flight: u32,
    /// A cancel of a completion of the record of a stream that closes found the queue full, so the
    /// next turn asks again ([`Driver::recancel`]).
    recancel: bool,
}

/// No resource slot: the end of the free list.
const NO_SLOT: u32 = u32::MAX;

/// The registrations of the backend: the poller on epoll and kqueue, none on io_uring.
#[cfg(unix)]
type Registrar = Option<poller::Registrar>;
/// The associations with the port.
#[cfg(target_os = "windows")]
type Registrar = iocp::Registrar;

impl Resources {
    /// Room for `count` resource slots of `driver` in `space`.
    fn new(driver: DriverId, count: u32, registrar: Registrar, space: &mut Space) -> Result<Self, SpaceError> {
        Ok(Self {
            driver,
            slots: space.room(count as usize)?,
            #[cfg(local_io)]
            closes: Requests::new(count)?,
            first_free: NO_SLOT,
            free: count,
            file_operations: 0,
            #[cfg(linux_kernel)]
            files: None,
            #[cfg(linux_kernel)]
            pipes_poll: false,
            #[cfg(linux_kernel)]
            polled: None,
            reserved: 0,
            short: false,
            tickets: None,
            registrar,
            fail_registration: false,
            shelf: tcp::Shelf::default(),
            #[cfg(linux_kernel)]
            regions: None,
            #[cfg(all(linux_kernel, local_io))]
            steered: Vec::new(),
            in_flight: 0,
            recancel: false,
        })
    }

    /// Whether each pipe operation waits for readiness in the ring first ([`tcp::Path::PipeAfterPoll`]).
    const fn waits_for_pipes(&self) -> bool {
        cfg_select! {
            linux_kernel => self.pipes_poll,
            _ => false,
        }
    }

    /// Whether the backend registers each socket and pipe: the poller and the port do, and a ring
    /// with a file table registers each resource.
    #[cfg(unix)]
    const fn registers(&self) -> bool {
        #[cfg(linux_kernel)]
        if self.files.is_some() {
            return true;
        }
        self.registrar.is_some()
    }

    /// Whether the backend registers each socket and pipe: the port does.
    #[cfg(target_os = "windows")]
    #[expect(clippy::unused_self, reason = "the same call as on Unix, where the backend decides")]
    const fn registers(&self) -> bool {
        true
    }

    /// Takes `fd`, a descriptor of `medium`. Refuses with `fd` and [`Reason::Resources`] when each
    /// slot that no spawn keeps is in use, or with [`Reason::Register`] when the poller does not
    /// take it.
    fn adopt(&mut self, fd: Handle, medium: Medium) -> Result<Resource, (Reason, Handle)> {
        self.take(fd, medium, None)
    }

    /// Gives the connection that `held` has, if any, to a slot. With no registration, `listener` keeps it
    /// for the next accept, and this one gives `OutOfMemory`.
    fn accept(&mut self, listener: Resource, held: &mut Held) {
        let Payload::Socket(arrival) = &mut held.payload else {
            return;
        };
        let Some(fd) = arrival.connection.take() else {
            return;
        };
        #[cfg(all(linux_kernel, local_io))]
        self.arrived(listener, borrow(&fd));
        let medium = self.get(listener).map_or(Medium::Stream, |listener| listener.medium);
        match self.adopt(fd, medium) {
            Ok(stream) => {
                self.slots[stream.index() as usize].ticket = arrival.ticket.take();
                held.accepted = Some(stream);
            }
            Err((_, fd)) => {
                arrival.connection = Some(fd);
                if let (Some(owned), Payload::Socket(arrival)) = (self.get(listener), mem::take(&mut held.payload)) {
                    owned.directions.keep_connection(arrival);
                }
            }
        }
    }

    /// A ticket for the connection of an accept, or `None` on a driver with no runtime. While there is
    /// none, `waker` waits for the end of a connection.
    fn poll_ticket(&mut self, waker: &Waker) -> Poll<Option<Ticket>> {
        match &mut self.tickets {
            Some((tickets, line)) => tickets.poll_accept(line.as_mut(), waker).map(Some),
            None => Poll::Ready(None),
        }
    }

    /// The ticket of a connection that this process starts or adopts ([`Tickets::own`]).
    fn own_ticket(&self) -> Result<Option<Ticket>, Reason> {
        self.tickets.as_ref().map_or(Ok(None), |(tickets, _)| tickets.own())
    }

    /// The first send buffer of the connections, when the tickets pay for it.
    fn first_send(&self) -> Option<u32> {
        self.tickets.as_ref().and_then(|(tickets, _)| tickets.first_send())
    }

    /// Takes `socket`, which the caller gives, as [`Resources::adopt`] does. The socket can skip its
    /// packets already, from an earlier port, and the slot then keeps that mode
    /// ([`iocp::Registrar::given`]).
    #[cfg(target_os = "windows")]
    fn adopt_given(&mut self, socket: Handle, medium: Medium) -> Result<Resource, (Reason, Handle)> {
        let Ok(skips) = self.registrar.given(borrow(&socket)) else {
            return Err((Reason::Register, socket));
        };
        let resource = self.adopt(socket, medium)?;
        if let Some(slot) = self.slots.get_mut(resource.index() as usize) {
            slot.skips |= skips;
        }
        Ok(resource)
    }

    /// Takes a pipe end. On Windows, creation or adoption already ensured overlapped I/O.
    fn adopt_pipe(&mut self, end: pipe::End, _half: Half) -> Result<Resource, (Reason, pipe::End)> {
        cfg_select! {
            unix => self.take(end, Medium::Pipe, Some(_half)),
            _ => {
                let handles = file::Handles {
                    file: end,
                    through: None,
                };
                self.adopt_handles(handles, Medium::Pipe, true)
                    .map_err(|(reason, handles)| (reason, handles.file))
            }
        }
    }

    /// Refuses an operation that makes a resource when only the slots that spawns keep are free.
    fn vacancy(&self) -> Result<(), Refused<()>> {
        (self.free > self.reserved).ok_or(Refused::new(Reason::Resources, ()))
    }

    /// The free slot of the next resource, or `None` when only the slots that spawns keep are free.
    fn vacant(&mut self) -> Option<u32> {
        self.vacancy().ok()?;
        if self.first_free == NO_SLOT {
            let next = u32::try_from(self.slots.len()).ok()?;
            #[cfg(local_io)]
            self.closes.reach(next)?;
            self.first_free = next;
            self.slots.push(Owned {
                next_free: NO_SLOT,
                ..Owned::default()
            });
        }
        Some(self.first_free)
    }

    /// Keeps `count` free slots for the pipes of one child.
    fn reserve(&mut self, count: u32) -> bool {
        let free = self.free.saturating_sub(self.reserved);
        if free < count {
            return false;
        }
        self.reserved += count;
        true
    }

    /// Ends the keep of `count` slots.
    fn unreserve(&mut self, count: u32) {
        assert!(count <= self.reserved);
        self.reserved -= count;
    }

    /// Takes `fd` into the first free slot, and registers it in the poller on the epoll and kqueue
    /// backends, or associates it with the port on IOCP. A file has no readiness, so it has no
    /// registration.
    fn take(&mut self, fd: Handle, medium: Medium, _pipe: Option<Half>) -> Result<Resource, (Reason, Handle)> {
        let Some(index) = self.vacant() else {
            return Err((Reason::Resources, fd));
        };
        let slot = &mut self.slots[index as usize];
        #[cfg(unix)]
        let registers = medium != Medium::File;
        #[cfg(unix)]
        if let Some(registrar) = &self.registrar
            && registers
        {
            let token = poller::Token {
                index,
                generation: slot.generation,
            };
            // A pipe end gets `O_NONBLOCK` first, because a read or a write that waits would stop
            // the driver. A failure changes nothing but that flag.
            if medium == Medium::Pipe && !pipe::set_nonblocking(fd.as_fd(), true) {
                return Err((Reason::Register, fd));
            }
            if mem::take(&mut self.fail_registration) || registrar.add(fd.as_fd(), token, medium, _pipe).is_err() {
                return Err((Reason::Register, fd));
            }
        }
        // A ring needs a nonblocking end only when it polls before the pipe call.
        #[cfg(linux_kernel)]
        if self.registrar.is_none() && medium == Medium::Pipe && !pipe::set_nonblocking(fd.as_fd(), self.pipes_poll) {
            return Err((Reason::Unsupported, fd));
        }
        #[cfg(target_os = "windows")]
        {
            let added = if mem::take(&mut self.fail_registration) {
                Err(())
            } else {
                self.registrar.add(&fd).map_err(drop)
            };
            match added {
                Ok(skips) => slot.skips = skips,
                Err(()) => return Err((Reason::Register, fd)),
            }
        }
        // A failed update leaves the resource on its plain descriptor.
        #[cfg(linux_kernel)]
        if let Some(ring) = self.files {
            slot.registered = !mem::take(&mut self.fail_registration)
                && crate::uring::update_file(ring, index, fd.as_raw_fd()).is_ok();
        }
        slot.fd = Some(fd);
        slot.medium = medium;
        self.first_free = slot.next_free;
        self.free -= 1;
        Ok(Resource::new(self.driver, index, slot.generation))
    }

    /// Takes a file or directory into the first free slot. On Windows the port can also
    /// associate a named pipe.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    fn adopt_handles(
        &mut self,
        file: file::Handles,
        medium: Medium,
        #[cfg(target_os = "windows")] associate: bool,
    ) -> Result<Resource, (Reason, file::Handles)> {
        let Some(index) = self.vacant() else {
            return Err((Reason::Resources, file));
        };
        let slot = &mut self.slots[index as usize];
        #[cfg(target_os = "windows")]
        {
            if associate && medium == Medium::Pipe && mem::take(&mut self.fail_registration) {
                return Err((Reason::Register, file));
            }
            // The ring refuses a file on a port, so a driver with a ring keeps its files off the port.
            let associated = !associate
                || medium == Medium::File && self.registrar.ring
                || self.registrar.add_file(&file.file).is_ok()
                    && file
                        .through
                        .as_ref()
                        .is_none_or(|through| self.registrar.add_file(through).is_ok());
            if !associated {
                return Err((Reason::Register, file));
            }
            slot.skips = false;
        }
        slot.file = Some(file);
        slot.medium = medium;
        self.first_free = slot.next_free;
        self.free -= 1;
        Ok(Resource::new(self.driver, index, slot.generation))
    }

    /// The resource that the slot `index` has now, and the slot.
    fn at(&mut self, index: usize) -> Option<(Resource, &mut Owned)> {
        let owned = self.slots.get_mut(index)?;
        let resource = Resource::new(self.driver, u32::try_from(index).ok()?, owned.generation);
        Some((resource, owned))
    }

    #[inline]
    fn get(&mut self, resource: Resource) -> Option<&mut Owned> {
        let driver = self.driver;
        self.slots
            .get_mut(resource.index() as usize)
            .filter(|slot| resource.driver == driver && slot.generation == resource.generation() && slot.used())
    }

    /// The resource and the half of the record whose completion has the user data `user_data`,
    /// when it is a record.
    const fn of_record(&self, user_data: u64) -> Option<(Resource, Half)> {
        if user_data & RECORD_MASK != RECORD {
            return None;
        }
        let resource = Resource {
            driver: self.driver,
            slot: user_data & !(RECORD_MASK | RECORD_WRITE),
        };
        let half = if user_data & RECORD_WRITE == 0 {
            Half::Read
        } else {
            Half::Write
        };
        Some((resource, half))
    }

    /// Asks the CPU to load the first three cache lines of the slot of `resource`, which hold the
    /// record of a stream and the counts of its send queue ([`Owned`]).
    fn prefetch(&self, resource: Resource) {
        if let Some(slot) = self.slots.get(resource.index() as usize) {
            crate::prefetch::lines(slot, 192);
        }
    }

    /// The resource and the shelf of the buffers that its directions keep.
    fn with_shelf(&mut self, resource: Resource) -> Option<(&mut Owned, &mut tcp::Shelf)> {
        let driver = self.driver;
        let owned = self
            .slots
            .get_mut(resource.index() as usize)
            .filter(|slot| resource.driver == driver && slot.generation == resource.generation() && slot.used())?;
        Some((owned, &mut self.shelf))
    }

    /// Whether a drain limit still applies to this generation of the socket.
    #[cfg(linux_kernel)]
    fn draining(&self, resource: Resource) -> bool {
        self.slot(resource).is_some_and(|owned| owned.directions.draining())
    }

    /// The slot of `resource`, when this driver made it and the slot has its generation.
    fn slot(&self, resource: Resource) -> Option<&Owned> {
        self.slots
            .get(resource.index() as usize)
            .filter(|slot| resource.driver == self.driver && slot.generation == resource.generation())
    }

    /// The descriptor of `resource`, while the driver owns it.
    fn borrow(&self, resource: Resource) -> Option<Borrowed<'_>> {
        self.slot(resource)?.fd.as_ref().map(borrow)
    }

    /// Ends `resource` and its registration, and gives its descriptor. The identity is stale from
    /// now on.
    fn release(&mut self, resource: Resource) -> Option<Handle> {
        #[cfg(unix)]
        let registrar = self.registrar.as_ref();
        let slot = self
            .slots
            .get_mut(resource.index() as usize)
            .filter(|slot| resource.driver == self.driver && slot.generation == resource.generation() && slot.used())?;
        #[cfg(linux_kernel)]
        {
            #[cfg(local_io)]
            self.steered.retain(|steered| steered.listener != resource);
            slot.zero_copy = zero_copy::Socket::Fresh;
            slot.sends = plan::Left::default();
        }
        slot.ticket = None;
        slot.generation = slot.generation.wrapping_add(1);
        // The buffers that the stream keeps go back to their pool.
        slot.directions.unshelve(&mut self.shelf);
        slot.directions = tcp::Directions::default();
        slot.running = 0;
        slot.next_free = self.first_free;
        self.first_free = resource.index();
        self.free += 1;
        #[cfg(any(target_vendor = "apple", target_os = "windows"))]
        {
            slot.exclusive = None;
        }
        #[cfg(target_vendor = "apple")]
        slot.mark.clear();
        // A file or a pipe closes here. It stays associated with its port until then, as a socket
        // does.
        #[cfg(any(target_vendor = "apple", target_os = "windows"))]
        drop(slot.file.take());
        #[cfg(target_os = "windows")]
        {
            slot.listening = None;
            slot.client = None;
            slot.rio = None;
        }
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        {
            slot.lock = None;
        }
        // The table holds its own reference of the file, so the place empties before the close, and
        // the close then closes the file. A failed update keeps the file open until the ring ends.
        #[cfg(linux_kernel)]
        if mem::take(&mut slot.registered)
            && let Some(ring) = self.files
        {
            drop(crate::uring::update_file(ring, resource.index(), -1));
        }
        let fd = slot.fd.take()?;
        // A pipe never leaves the driver open. On Darwin close removes the filter for this
        // descriptor, even when another descriptor refers to the same pipe.
        #[cfg(target_vendor = "apple")]
        if slot.medium == Medium::Pipe {
            return None;
        }
        // A socket stays associated with its port until its close, and no system call ends the
        // association.
        #[cfg(unix)]
        if let Some(registrar) = registrar {
            registrar.delete(fd.as_fd());
        }
        Some(fd)
    }
}

/// The buffer group of the provided ring.
const GROUP: u16 = 0;

/// The filled buffers that the read direction of a stream keeps before it ends its multishot
/// receive ([`Shot::Multi`]), when no receive waits. The buffers that the kernel filled before the
/// end still come, so a direction can keep more for a time. A low count shares the provided buffers
/// among the streams, and the kernel keeps the later bytes in the socket.
pub const KEPT_BUFFERS: u32 = 4;

/// The user data of the poll of the wake descriptor that a wait keeps in the ring.
#[cfg(linux_kernel)]
const WAKE: u64 = CONTROL;

/// The most entries of the completion queue of a ring: 64 KiB that the kernel gives at the start. The
/// kernel keeps each completion above it in a list, until the driver takes the first ones.
#[cfg(linux_kernel)]
const RING_COMPLETIONS_MAX: u32 = 4096;

/// The most completions whose records a harvest asks the CPU to load before it reads the first.
#[cfg(linux_kernel)]
const RECORDS_AHEAD: u32 = 16;

/// The user data of a completion of the record of a stream: this tag, the half of the stream in
/// bit 60 ([`RECORD_WRITE`]), the index of its resource slot in bits 32 to 59, and the generation
/// of its resource ([`Resource::record`]).
const RECORD: u64 = CONTROL | 1 << 61;

/// The bit of the user data of a record that names the write half: the send of the record. With
/// no bit, the completion is of the multishot receive of the read half.
const RECORD_WRITE: u64 = 1 << 60;

/// The bits of the user data that tell a record from the other control completions.
const RECORD_MASK: u64 = 0b111 << 61;

/// The user data of the result of a cancel of a completion of a record. The harvest ignores it: the
/// terminal completion of the target ends it.
const RECORD_CANCEL: u64 = CONTROL | 2;

/// The most resource slots of a driver: the index of a slot has 28 bits of the user data of a
/// record.
const MAX_RESOURCES: u32 = 1 << 28;

/// One direction of a stream or a pipe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Half {
    Read,
    Write,
}

/// The longest entry of the kernel in a wait that [`idle::FileLimit`] limits. The kernel
/// selects the idle state of the CPU from the time to its next timer, so the CPU then enters no
/// state whose target residency is longer, such as C6 of an Intel Xeon server: a residency of
/// 600 µs and an exit of 190 µs. The device wakes the CPU at once when the operation ends, and
/// most file operations end before this time. A longer one costs one more entry for each 250 µs.
#[cfg(linux_kernel)]
const FILE_WAIT: core::time::Duration = core::time::Duration::from_micros(250);

/// The next entry of a pipe operation on a ring that waits for the readiness of a pipe first.
#[cfg(linux_kernel)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    /// The poll again: the call found the pipe not ready (`EAGAIN`).
    Poll,
    /// The call: the poll ended, and the pipe is ready.
    Call,
}

/// The user data of the poll of the timer of the children whose poll found no status, on the
/// ring or on epoll.
#[cfg(linux_kernel)]
const CHILD_TIMER: u64 = CONTROL | 1;

/// A separate pool lets datagrams and pipes use whole slots even when a stream leaves one byte.
#[cfg(linux_kernel)]
#[derive(Debug)]
struct StreamRegions {
    buffers: Selected,
    shelf: tcp::Shelf,
    /// The rings with waiters after a scan. A new wait or a cancellation invalidates the scan.
    waiting: Option<[bool; 2]>,
}

/// A pool and the buffer ring that selects its slots. The shelf owns each kernel-writable suffix.
#[derive(Debug)]
struct Selected {
    pool: LocalPool,
    /// The wait for units of the budget of the pool, from its first refusal until no receive waits.
    units: Option<Pin<Box<Acquirer>>>,
    ring: BufferRing,
    /// The slots of the pool, which bound `depth`.
    slots: u32,
    /// The capacity of each slot.
    len: u32,
    /// A multishot UDP header can contain padding that the kernel leaves untouched.
    #[cfg(linux_kernel)]
    datagrams: Shot,
    /// The buffers that the kernel ring holds.
    provided: u32,
    /// The most buffers that a refill gives the kernel ring. The kernel takes the buffers of the ring
    /// in order, so it uses each of them, also when the load needs one at a time: a deep ring keeps
    /// more memory in use, and gives a slot whose memory left the cache. So the ring starts with one
    /// buffer, and follows the load: [`grow`](Self::grow) and [`refill`](Self::refill).
    depth: u32,
    /// Whether the last refill reached `depth`. Without it, no buffer is free, and more depth gives none.
    full: bool,
    /// A receive waited while each slot was in use. So the budget of the pool pays for the buffers that
    /// the slots do not give, also in a turn with no waiter, until a look at the depth finds no need.
    short: bool,
    /// The buffers that the refills gave since the last look at the depth ([`RING_LOOK`]).
    given: u32,
    /// The fewest buffers that a refill found in the ring since the last look.
    unused: u32,
}

/// The buffers that a ring gives between two looks at its depth. The first burst after a look can find
/// the ring too small and wait one turn, so the looks are rare enough to stay out of p99.9.
const RING_LOOK: u32 = 4096;

/// A selected receive that found no buffer in the ring, and waits with no submission until the ring
/// has one: a slot of the pool that returned, or a buffer that the budget of the pool pays for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Starved {
    /// The receive operation, which runs with no entry in the kernel.
    Receive(OpId),
    /// The multishot receive of the stream, for which a receive waits.
    Multishot(Resource),
}

impl Resources {
    /// One wait per running operation or resource record. Cancellation removes its wait.
    fn starve(&mut self, list: &mut VecDeque<Starved>, wait: Starved) {
        assert!(list.len() < list.capacity());
        list.push_back(wait);
        #[cfg(linux_kernel)]
        if let Some(regions) = &mut self.regions {
            regions.waiting = None;
        }
    }
}

impl Selected {
    /// A new provided ring of `queue` with an identifier for each free slot of `pool`, up to 32768.
    /// The shelf holds the buffer of each identifier that the ring has, and the other slots stay in
    /// the pool, for the refills.
    fn new(queue: &mut Queue, mut pool: LocalPool, datagrams: Shot, group: u16) -> io::Result<(Self, tcp::Shelf)> {
        let mut buffers = Vec::new();
        while buffers.len() < 1 << 15 {
            let Ok(backing) = pool.acquire() else { break };
            buffers.try_reserve(1).map_err(|_| io::ErrorKind::OutOfMemory)?;
            buffers.push(backing);
        }
        let count = u16::try_from(buffers.len()).map_err(|_| io::ErrorKind::InvalidInput)?;
        let len = buffers
            .first()
            .and_then(|buffer| u32::try_from(buffer.capacity()).ok())
            .ok_or(io::ErrorKind::InvalidInput)?;
        // The memory comes before the buffer ring, so a refusal of the allocator provides nothing.
        #[cfg(linux_kernel)]
        if datagrams == Shot::Multi && len as usize <= udp::multishot::PREFIX {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        #[cfg(not(linux_kernel))]
        let _unused = datagrams;
        // The slots go back to the pool, for the refills.
        drop(buffers);
        let mut shelf = tcp::Shelf::new(count).map_err(out_of_memory)?;
        let mut selected = Self {
            ring: queue.provide(count.next_power_of_two(), group)?,
            pool,
            units: None,
            slots: u32::from(count),
            len,
            #[cfg(linux_kernel)]
            datagrams,
            provided: 0,
            depth: 1,
            full: false,
            short: false,
            given: 0,
            unused: u32::MAX,
        };
        selected.refill(&mut shelf, None);
        Ok((selected, shelf))
    }

    /// Takes the buffer that the kernel selected as `bid` for an operation from `shelf`.
    #[inline]
    fn take(&mut self, shelf: &mut tcp::Shelf, bid: u16) -> Option<Backing> {
        self.provided -= 1;
        shelf.take_filled(bid)
    }

    /// Gives slots that came back to the pool to the kernel ring again, up to `depth` in the ring,
    /// the last free identifier of `shelf` and the last returned slot first. Receives that wait give
    /// `waker`. Then the budget of the pool pays for the buffers that the slots do not give. Each turn
    /// calls it, so it is always inline: with its second caller, `restart_starved`, `#[inline]` gave a
    /// call in each turn.
    #[inline(always)]
    fn refill(&mut self, shelf: &mut tcp::Shelf, waker: Option<&core::task::Waker>) {
        let found = self.provided;
        self.unused = self.unused.min(found);
        if waker.is_some() && self.short && self.full && found == 0 {
            // The receives that wait took each buffer that the budget paid for.
            self.deepen(self.depth.saturating_mul(2));
        }
        self.fill(shelf, |selected| selected.pool.acquire().ok());
        let short = self.provided < self.depth && (self.short || waker.is_some() && self.provided == 0);
        if short {
            self.buy(shelf, waker);
        }
        self.full = self.provided >= self.depth;
        if self.provided > found {
            self.ring.publish();
            self.given += self.provided - found;
            // After a stall, the ring can be deeper than the usual load needs.
            if self.given >= RING_LOOK {
                if self.unused >= self.depth / 2 {
                    self.depth = (self.depth / 2).max(1);
                }
                (self.given, self.unused, self.short) = (0, u32::MAX, short);
            }
        }
    }

    /// Gives the buffers of `acquire` to the kernel ring, up to `depth` in the ring.
    #[inline(always)]
    fn fill(&mut self, shelf: &mut tcp::Shelf, mut acquire: impl FnMut(&mut Self) -> Option<Backing>) {
        while self.provided < self.depth
            && let Some((bid, buffer)) = shelf.provide(|| acquire(self))
        {
            #[cfg(linux_kernel)]
            if self.datagrams == Shot::Multi {
                udp::multishot::prepare(buffer);
            }
            self.ring.add(bid, buffer.as_mut_ptr(), self.len);
            self.provided += 1;
        }
    }

    /// Fills the ring with buffers that the budget of the pool pays for until their last view drops.
    /// When the budget refuses, `waker` waits in its order.
    #[cold]
    #[inline(never)]
    fn buy(&mut self, shelf: &mut tcp::Shelf, waker: Option<&core::task::Waker>) {
        if !core::mem::replace(&mut self.short, true) {
            // An earlier load set the depth. The receives that wait for bytes share one buffer.
            self.depth = 1;
        }
        self.fill(shelf, |Self { pool, units, .. }| {
            pool.acquire_extra(|budget, amount| {
                let Some(waker) = waker else {
                    return budget.reserve(amount).ok();
                };
                if units.is_none() {
                    *units = Some(Box::into_pin(try_box(budget.acquirer()).ok()?));
                }
                let cx = &mut Context::from_waker(waker);
                match units.as_mut()?.as_mut().poll_acquire(cx, amount) {
                    Poll::Ready(permit) => permit.ok(),
                    Poll::Pending => None,
                }
            })
        });
    }

    /// Whether the receives of `waiting` need another turn, because the ring has a buffer or the pool
    /// a slot. Else the next returned slot wakes `waker`. A ring with no waiter pays for no wake.
    fn wait(&mut self, waiting: [bool; 2], waker: &core::task::Waker) -> bool {
        if waiting[usize::from(self.ring.group())] {
            return self.provided > 0 || self.pool.arm(waker) == Arm::Returned;
        }
        self.end_wait();
        false
    }

    /// Ends the wait for a slot and for units. A wait that stays blocks each later wait of the budget.
    fn end_wait(&mut self) {
        self.pool.disarm();
        self.units = None;
    }

    /// The ring holds at least `depth` buffers from now on, up to the slots of the pool.
    fn deepen(&mut self, depth: u32) {
        self.depth = self.depth.max(depth).min(self.slots);
    }

    /// A receive found the kernel ring empty: the ring holds one more buffer from now on. A free slot costs
    /// no budget. But the budget pays only for buffers that receives take ([`refill`](Self::refill)).
    fn grow(&mut self) {
        if !self.short {
            self.deepen(self.depth.saturating_add(1));
        }
    }
}

/// The state that the futures and the wake handles share with the home.
pub(crate) struct Shared {
    /// The driver of the operations: their identity names it ([`Operation::id`]).
    driver: DriverId,
    entries: Groups<Entry<Held>>,
    requests: Requests,
    /// The waker of a job ran since the last check. Other users of that waker can also set it.
    jobs_woken: AtomicBool,
    /// What local types record for their resources in a turn of the driver ([`home::Mark`]).
    #[cfg(local_io)]
    closes: Requests,
    /// The wake descriptor: the one descriptor that a wake of another thread writes, and a signal
    /// handler. On Linux, an `eventfd`. The poller watches it. A ring polls it during a wait, and
    /// registers it at its first use by a host, so that the kernel also signals it at each
    /// completion and for its deferred work (`Driver::use_wake`). So a wake needs no flag and no
    /// order with that first use: it writes the descriptor in each case. On macOS, the write end
    /// of the wake pipe, whose read end the kqueue watches: a pipe, because a signal handler wakes
    /// the home too, and `write` is async-signal-safe.
    #[cfg(unix)]
    wake: fs::File,
    /// The read end of the wake pipe, which each turn clears. It lives as long as the write end,
    /// so a wake or a signal handler never writes a pipe with no reader, which raises `SIGPIPE`.
    #[cfg(target_vendor = "apple")]
    wake_read: fs::File,
    /// The wake of the port: a packet that another thread posts, which ends a wait.
    #[cfg(target_os = "windows")]
    wake: iocp::Wake,
    /// The bytes that dropped sends had sent when the closes of their dropped resources ended
    /// them: of a resource of this driver, and at the home of a send of a movable resource. Only
    /// the thread of the driver adds, and the shutdown of a runtime reads it ([`WakeHandle::dropped_sent`]).
    #[cfg(local_io)]
    dropped_sent: AtomicU64,
    /// How the thread of the driver waits.
    sleep: Sleep,
}

/// A share of `shared` for an operation that starts: the `spare` one of an operation that ended, or
/// a new one.
fn share(spare: &mut Option<Arc<Shared>>, shared: &Arc<Shared>) -> Arc<Shared> {
    spare.take().unwrap_or_else(|| Arc::clone(shared))
}

/// Takes a slot of `table` for a new operation, with its entry in `shared`.
#[inline(always)]
fn begin(table: &mut Table<Tag>, shared: &Shared, tag: Tag, shape: Shape) -> Option<OpId> {
    let id = table.begin(tag, shape)?;
    if shared.entries.reach(id.index(), |_| Entry::new()).is_none() {
        table.withdraw(id);
        return None;
    }
    Some(id)
}

impl Shared {
    /// Adds `sent`, the bytes that the dropped sends of a dropped resource sent, to the count of
    /// the shutdown report. A driver of no runtime counts nothing.
    fn add_dropped_sent(&self, sent: usize) {
        #[cfg(local_io)]
        {
            let sent = u64::try_from(sent).unwrap_or(u64::MAX);
            // Ordering: `Relaxed`: only the thread of the driver adds, as `WakeHandle::dropped_sent` says.
            let total = self.dropped_sent.load(Ordering::Relaxed).saturating_add(sent);
            self.dropped_sent.store(total, Ordering::Relaxed);
        }
        #[cfg(not(local_io))]
        let _uncounted = sent;
    }

    /// Ends the wait of the driver, or its next one.
    pub(crate) fn wake(&self) {
        self.sleep.wake(|| self.signal());
    }

    /// Ends a wait in the queue of the driver.
    fn signal(&self) {
        cfg_select! {
            // A full counter or a full pipe is a pending wake already. A pipe takes the 8 bytes whole
            // or not at all, as it takes the writes of a signal handler.
            unix => drop((&self.wake).write(&1_u64.to_ne_bytes())),
            _ => self.wake.post(),
        }
    }

    /// What a signal handler wakes, as a number: the descriptor that a wake writes, and on Windows
    /// the handle of the port.
    fn wake_raw(&self) -> usize {
        cfg_select! {
            unix => usize::try_from(std::os::fd::AsRawFd::as_raw_fd(&self.wake)).unwrap_or(usize::MAX),
            _ => self.wake.port(),
        }
    }

    /// Clears the wake descriptor. Gives `true` when it had a wake. A wake that comes after the
    /// read completes the next poll of the ring at once, and wakes the poller or a host again.
    #[cfg(linux_kernel)]
    fn clear(&self) -> bool {
        let mut count = [0; 8];
        // A descriptor with no wake gives `WouldBlock`, which is the clear state.
        (&self.wake).read(&mut count).is_ok()
    }

    /// Clears the wake pipe. One read takes at most 64 wakes of 8 bytes, and bytes that remain
    /// keep the level-triggered registration readable, so the next wait ends at once.
    #[cfg(target_vendor = "apple")]
    fn clear(&self) {
        let mut bytes = [0; 512];
        // An empty pipe gives `WouldBlock`, which is the clear state.
        drop((&self.wake_read).read(&mut bytes));
    }
}

impl fmt::Debug for Shared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shared").finish_non_exhaustive()
    }
}

/// A driver that its caller owns and drives, on io_uring, epoll, kqueue, or IOCP ([`Backend`]). It
/// stays on the thread that created it.
pub struct Driver {
    /// The queues of the backend: the ring, or the poller.
    queue: Queue,
    table: Table<Tag>,
    shared: Arc<Shared>,
    /// The share of `shared` of the last operation that ended here, for the next one that starts:
    /// an operation that follows another one changes no atomic count.
    spare: Option<Arc<Shared>>,
    resources: Resources,
    /// The resources whose directions need the home after an operation ended: an operation waits
    /// for that one, or a close waits for it. Each resource is in it at most one time.
    pending: List<Resource>,
    /// The bytes that receives copied from the data that an abandoned receive left.
    copied: u64,
    selected: Option<Selected>,
    /// The selected receives that found no buffer, first in first ([`Starved`]): at most one for each
    /// stream. It is outside `selected`, so the check of each turn is one load and a branch. With no
    /// provided buffers, it has no room.
    starved: VecDeque<Starved>,
    /// What the driver found and applied when it started.
    report: Report,
    completions_per_turn: u32,
    /// The ring polls the wake descriptor, so that a request or wake from another thread ends a
    /// wait.
    #[cfg(linux_kernel)]
    waking: bool,
    /// No host can watch the wake descriptor: a task owner has this driver ([`Driver::home`]).
    #[cfg(linux_kernel)]
    private: bool,
    #[cfg(linux_kernel)]
    file_limit: idle::FileLimit,
    /// The wait of a ring that only its owner enters. The owner of another ring always sleeps: the
    /// kernel interrupts its look, and each completion ends its gather.
    #[cfg(linux_kernel)]
    idle: Option<idle::Idle>,
    /// Sockets that wait for zero-copy releases at close.
    #[cfg(linux_kernel)]
    detached: zero_copy::Detached,
    /// Something reads the wake descriptor outside a wait: the poller, from the start, or the
    /// reactor of a host, from the first `AsFd` of a ring. Each turn then clears the descriptor.
    /// A ring that only its caller waits in never sets it: the kernel then signals no descriptor
    /// at a completion, and no turn reads one. Only the thread of the driver uses the flag.
    #[cfg(linux_kernel)]
    watched: Cell<bool>,
    /// The kernel signals the wake descriptor for deferred work only one time in each
    /// registration, or a signal of the probe came late (`probe`). Each turn that takes a wake thus
    /// registers it again. The first use of the descriptor sets it.
    #[cfg(linux_kernel)]
    rearm_wake: Cell<bool>,
    /// The failure of the registration of the wake descriptor at its first use, which the next
    /// turn gives.
    #[cfg(linux_kernel)]
    wake_failed: Cell<Option<io::Error>>,
    /// The signal streams whose home is this driver.
    signals: signal::Homes,
    /// The child processes that this driver owns.
    children: process::Children,
    /// The blocking service of the operations that the kernel cannot run
    /// ([`Driver::use_blocking`]), and the waker that its jobs wake.
    blocking: Option<crate::blocking::Submitter>,
    /// The waker that wakes this driver, also in a wait: of the jobs of [`Driver::use_blocking`],
    /// and of the waits for a slot and for units of the provided pool.
    waker: core::task::Waker,
    /// The operations that run on the blocking service. New operations go at the end.
    jobs: List<OpId>,
    /// The prefix that registered the waker and needs no poll until it wakes.
    armed_jobs: usize,
    /// The steps of the file ranges of the send queues, which run on the blocking service.
    #[cfg(unix)]
    file_sends: range::Sends,
    /// The flushes of the files that run, and the syncs that wait for the next one.
    group: file::Group,
    /// The file operations that wait for an operation that runs alone on their file, or that such
    /// an operation waits for, in start order: at most one entry for each operation.
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    waiting: List<file::Waiting>,
    /// The operations that wait here before their submission: an accept for the ticket of its
    /// connection, and an operation of a movable resource for an earlier one of its direction, or for
    /// room in the queue. At most one entry for each operation.
    following: List<OpId>,
    /// The readiness queue of the pool of this worker, and its lane.
    #[cfg(all(movable_io, unix))]
    ready: Option<(Arc<ReadyQueue>, u32)>,
    /// The pipe operations whose next entry the home pushes after the harvest, on a ring that waits
    /// for the readiness of a pipe first ([`tcp::Path::PipeAfterPoll`]). At most one entry for each
    /// operation.
    #[cfg(linux_kernel)]
    stepping: List<(OpId, Step)>,
    /// The consumers of the home operations: the operations of local types.
    #[cfg(local_io)]
    consumers: home::Consumers,
    /// The state of [`Delivery::Controlled`].
    control: Option<control::Controlled>,
    /// The driver has a control or a polled ring. The steps of a turn read only this flag, so the two cost
    /// nothing in another driver.
    indirect: bool,
}

impl fmt::Debug for Driver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("Driver");
        debug
            .field("queue", &self.queue)
            .field("resources", &self.resources.slots.len())
            .field("selected", &self.selected)
            .field("completions_per_turn", &self.completions_per_turn);
        #[cfg(linux_kernel)]
        debug.field("rearm_wake", &self.rearm_wake.get());
        debug.finish_non_exhaustive()
    }
}

impl Driver {
    /// Starts a driver with the limits of `config`. It takes the room of its tables here, and the first
    /// use of a slot can allocate the records of 64 slots. On io_uring, it
    /// opens three descriptors: the ring, the wake descriptor, and the timer of the children whose
    /// status a poll did not find. On epoll, the epoll descriptor takes the place of the ring. On
    /// macOS, it opens one kqueue and the two ends of its wake pipe, and on Windows one completion port.
    ///
    /// # Errors
    ///
    /// [`Error::Refused`] when the kernel refuses io_uring and [`Config::backend`] requires it, or
    /// when [`Config::backend`] requires a backend that the target does not have, [`Error::Config`]
    /// for a limit that is 0 or too large, [`Error::Unsupported`] for a required feature that the
    /// kernel or the backend does not have, and [`Error::System`] for another failure, of the kind
    /// `OutOfMemory` when the allocator does not give the memory of the driver. After 2^64 - 2
    /// drivers of the process, it gives the kind `QuotaExceeded`, so no two drivers have one
    /// identity.
    pub fn new(config: Config) -> Result<Self, Error> {
        Self::with_space(config, &mut Space::new().map_err(refused)?)
    }

    /// Starts a driver whose runtime charges the tables to `budget`.
    #[cfg(local_io)]
    pub(crate) fn charged(config: Config, budget: &crate::capacity::Budget) -> Result<Self, Error> {
        Self::with_space(config, &mut Space::charged(budget).map_err(refused)?)
    }

    /// Starts a driver as [`Driver::new`] does, with its tables in `space`.
    pub(crate) fn with_space(config: Config, space: &mut Space) -> Result<Self, Error> {
        let operations = config.operation_slots();
        if operations == 0
            || operations > MAX_SLOTS
            || config.resources == 0
            || config.resources > MAX_RESOURCES
            || config.submissions == 0
            || config.completions_per_turn == 0
        {
            return Err(Error::Config);
        }
        let completions = config.completions();
        let mut driver = Self::start_backend(config, completions, space)?;
        if config.delivery == Delivery::Controlled {
            driver.control = Some(control::Controlled::new(operations, completions).map_err(refused)?);
            driver.indirect = true;
        }
        Ok(driver)
    }

    /// Starts the port of a valid `config` with room for `completions` operations in flight, and
    /// the ring of its files where the IoRing probe passes, or where the caller requires it.
    #[cfg(target_os = "windows")]
    fn start_backend(config: Config, completions: u32, space: &mut Space) -> Result<Self, Error> {
        if config
            .backend
            .is_some_and(|backend| !matches!(backend, Backend::Iocp | Backend::IoRing))
        {
            return Err(Error::Refused(io::ErrorKind::Unsupported.into()));
        }
        let mut port =
            iocp::Port::new(config.submissions, completions, config.operation_slots()).map_err(start_error)?;
        let mut selection = capability::Selection {
            requested: config.backend,
            backend: Backend::IoRing,
            fallback: None,
        };
        if config.backend == Some(Backend::Iocp) {
            selection.backend = Backend::Iocp;
        } else if let Err(error) = port.start_ring() {
            // The permissive selection runs the files on the port where the probe refuses the ring.
            if config.backend.is_some() {
                return Err(Error::Refused(io::Error::from_raw_os_error(error)));
            }
            selection.backend = Backend::Iocp;
            selection.fallback = Some(error);
        }
        let wake = port.wake();
        Self::assemble(config, selection, Features::NONE, Queue::Soft(port), space, wake)
    }

    /// Starts the kqueue poller of a valid `config` with room for `completions` operations in
    /// flight.
    #[cfg(target_vendor = "apple")]
    fn start_backend(config: Config, completions: u32, space: &mut Space) -> Result<Self, Error> {
        if config.backend.is_some_and(|backend| backend != Backend::Kqueue) {
            return Err(Error::Refused(io::ErrorKind::Unsupported.into()));
        }
        let selection = capability::Selection {
            requested: config.backend,
            backend: Backend::Kqueue,
            fallback: None,
        };
        let (wake_read, wake) = wake_pipe().map_err(Error::System)?;
        let poller = poller::Poller::new(&config, completions, wake_read.as_fd()).map_err(start_error)?;
        Self::assemble(
            config,
            selection,
            Features::NONE,
            Queue::Soft(poller),
            space,
            wake,
            wake_read,
        )
    }

    /// Starts the backend of a valid `config` with room for `completions` completions: io_uring,
    /// or epoll where the kernel refuses io_uring, and epoll on Android.
    #[cfg(linux_kernel)]
    fn start_backend(config: Config, completions: u32, space: &mut Space) -> Result<Self, Error> {
        // io_uring and epoll are the backends of Linux.
        let rings = rings();
        if config.backend.is_some_and(|backend| {
            !matches!(backend, Backend::Epoll) && !(rings && matches!(backend, Backend::IoUring))
        }) {
            return Err(Error::Refused(io::ErrorKind::Unsupported.into()));
        }
        let wake = fs::File::from(eventfd().map_err(Error::System)?);
        let mut selection = capability::Selection {
            requested: config.backend,
            backend: Backend::IoUring,
            fallback: None,
        };
        let entries = config.entries();
        let ring_completions = completions.min(RING_COMPLETIONS_MAX);
        let ring = match config.backend {
            Some(Backend::Epoll) => None,
            _ if !rings => None,
            requested => match Ring::new(config.submissions, ring_completions, config.issuers, entries, space) {
                Ok(ring) => Some(ring),
                // The permissive selection runs epoll where the kernel refuses io_uring.
                Err(SetupError::Refused(error)) if requested.is_none() => {
                    selection.fallback = error.raw_os_error();
                    None
                }
                Err(SetupError::Refused(error)) => return Err(Error::Refused(error)),
                Err(SetupError::Failed(error)) => return Err(start_error(error)),
            },
        };
        let Some(mut ring) = ring else {
            selection.backend = Backend::Epoll;
            let poller = poller::Poller::new(&config, completions, wake.as_fd()).map_err(start_error)?;
            return Self::assemble(
                config,
                selection,
                zero_copy::epoll_features(),
                Queue::Soft(poller),
                space,
                wake,
            );
        };
        // The first entry gives a ring to its thread (`Ring`), and another thread can own the driver. So the
        // start makes none. Nothing reads the wake descriptor yet, so it gets no registration, and the
        // kernel does not signal it (`Driver::use_wake`).
        let probed = Features::probed(ring.probe().map_err(Error::System)?);
        // A ring with no table names the plain descriptors. The kernel refuses a table with more places than
        // this process can have descriptors.
        let places = u32::try_from(plan::descriptors(0)).map_or(config.resources, |limit| limit.min(config.resources));
        let registered = config.files == Files::Registered && ring.register_files(places).is_ok();
        let native = config.issuers == Issuers::Owner && config.delivery == Delivery::Native;
        let polled = polled::Polled::new(&config, ring_completions, entries, &wake, space)?;
        // The CPU time of the polls would hide what a sleep costs.
        let idle = if native && polled.is_none() {
            idle::Idle::new(&ring)
        } else {
            None
        };
        let own_thread = polled.is_some() && config.poll_thread().is_some_and(|thread| thread.of.is_none());
        let fd = ring.fd();
        let mut driver = Self::assemble(config, selection, probed, Queue::Ring(ring), space, wake)?;
        driver.idle = idle;
        driver.indirect = polled.is_some();
        driver.resources.polled = polled;
        driver.report.helper_threads = u32::from(own_thread);
        driver.resources.pipes_poll = !probed.contains(Feature::PipeNowait);
        driver.report.receives = config.receives;
        driver.report.datagram_receives = config.datagram_receives;
        if registered {
            driver.resources.files = Some(fd);
            driver.report.files = Files::Registered;
        }
        Ok(driver)
    }

    /// Makes the driver of a valid `config` on its started `queue`, whose kernel has the `probed`
    /// features, with its tables in `space`. `wake` ends a wait of the queue.
    fn assemble(
        config: Config,
        selection: capability::Selection,
        probed: Features,
        queue: Queue,
        space: &mut Space,
        #[cfg(unix)] wake: fs::File,
        #[cfg(target_os = "windows")] wake: iocp::Wake,
        #[cfg(target_vendor = "apple")] wake_read: fs::File,
    ) -> Result<Self, Error> {
        // A strict requirement refuses before the driver exists.
        let missing = config.required.without(probed);
        if !missing.is_empty() {
            return Err(Error::Unsupported(missing));
        }
        let slots = config.operation_slots();
        let operations = slots as usize;
        let table = Table::new(slots, space)?;
        let driver = DriverId::next()?;
        let registrar = match &queue {
            #[cfg(linux_kernel)]
            Queue::Ring(_) => None,
            #[cfg(unix)]
            Queue::Soft(poller) => Some(poller.registrar()),
            #[cfg(target_os = "windows")]
            Queue::Soft(port) => port.registrar(config.delivery),
        };
        let resources = Resources::new(driver, config.resources, registrar, space)?;
        let shared = try_arc(Shared {
            driver,
            entries: Groups::new(slots).map_err(refused)?,
            requests: table.requests(),
            jobs_woken: AtomicBool::new(false),
            #[cfg(local_io)]
            closes: resources.closes.clone(),
            wake,
            #[cfg(target_vendor = "apple")]
            wake_read,
            #[cfg(local_io)]
            dropped_sent: AtomicU64::new(0),
            sleep: Sleep::new(),
        })
        .map_err(refused)?;
        Ok(Self {
            waker: file::driver_waker(
                &shared,
                #[cfg(target_vendor = "apple")]
                &queue,
            )
            .map_err(refused)?,
            // The poller waits on the wake descriptor from its start.
            #[cfg(linux_kernel)]
            watched: Cell::new(matches!(queue, Queue::Soft(_))),
            #[cfg(linux_kernel)]
            file_limit: idle::FileLimit::new(&queue, config.file_wait),
            queue,
            table,
            shared,
            spare: None,
            resources,
            pending: space.room(config.resources as usize)?,
            copied: 0,
            selected: None,
            starved: VecDeque::new(),
            report: Report::new(selection, config.required, probed),
            completions_per_turn: config.completions_per_turn,
            #[cfg(linux_kernel)]
            waking: false,
            #[cfg(linux_kernel)]
            private: false,
            #[cfg(linux_kernel)]
            idle: None,
            #[cfg(linux_kernel)]
            detached: zero_copy::Detached::new(config.drain),
            #[cfg(linux_kernel)]
            rearm_wake: Cell::new(false),
            #[cfg(linux_kernel)]
            wake_failed: Cell::new(None),
            signals: room(signal::STREAMS).map_err(refused)?,
            children: process::Children::new(config.children, driver).map_err(Error::System)?,
            blocking: None,
            jobs: space.room(operations)?,
            armed_jobs: 0,
            #[cfg(unix)]
            file_sends: range::Sends::new(operations).map_err(refused)?,
            group: file::Group::new(operations, space)?,
            #[cfg(any(target_vendor = "apple", target_os = "windows"))]
            waiting: space.room(operations)?,
            following: space.room(operations)?,
            #[cfg(all(movable_io, unix))]
            ready: None,
            #[cfg(linux_kernel)]
            stepping: space.room(operations)?,
            #[cfg(local_io)]
            consumers: home::Consumers::new(operations, space)?,
            control: None,
            indirect: false,
        })
    }

    /// The connections of this driver take the `tickets` of its runtime.
    #[cfg(local_io)]
    pub(crate) fn use_tickets(&mut self, tickets: Option<Tickets>) -> Result<(), Error> {
        let line = tickets.as_ref().map(Tickets::line).transpose().map_err(refused)?;
        self.resources.tickets = tickets.zip(line);
        Ok(())
    }

    /// What the driver found and applied. [`Report::rearms_wake`] gives what the
    /// first use of the wake descriptor found, and `false` before it.
    #[must_use]
    pub fn report(&self) -> Report {
        #[cfg(linux_kernel)]
        return self.report.with_ring(
            self.rearm_wake.get(),
            [
                self.queue.as_ring(),
                self.resources.polled.as_ref().map(|polled| &polled.ring),
            ]
            .into_iter()
            .flatten()
            .map(Ring::pinned_bytes)
            .sum(),
        );
        #[cfg(not(linux_kernel))]
        self.report
    }

    /// The bytes that receives copied, in total, from the data that a dropped or forgotten receive
    /// left. Each other byte of a receive goes from the kernel to its buffer with no copy.
    #[must_use]
    pub const fn copied(&self) -> u64 {
        self.copied
    }

    /// Whether an operation of the driver, or the multishot receive of a stream, runs, so that a
    /// completion can still come.
    pub(crate) fn busy(&self) -> bool {
        self.table.busy() || self.resources.in_flight > 0
    }

    /// The [`Control`] of a driver under [`Delivery::Controlled`], or `None` under native
    /// delivery.
    pub fn control(&mut self) -> Option<Control<'_>> {
        let state = self.control.as_mut()?;
        Some(Control {
            state,
            table: &self.table,
            resources: &mut self.resources,
            #[cfg(all(movable_io, target_os = "windows"))]
            queue: &mut self.queue,
        })
    }

    /// A handle that wakes the driver from any thread.
    #[must_use]
    pub fn wake_handle(&self) -> WakeHandle {
        WakeHandle(Arc::clone(&self.shared))
    }

    /// A stream of `signal`, whose home is this driver: a turn wakes it when the signal arrived.
    /// The first stream of a signal installs its handler, and the last stream that closes restores
    /// the earlier disposition. The driver connects no signal to its own end.
    ///
    /// # Errors
    ///
    /// [`SignalError`] gives the reason, and nothing changes.
    pub fn signal(&mut self, signal: Signal, escalation: Escalation) -> Result<SignalStream, SignalError> {
        signal::register(&self.shared, &mut self.signals, signal, escalation)
    }

    /// Makes this thread the home of the provided buffers, which only the driver has until now.
    #[cfg(local_io)]
    pub(crate) fn arrive(&mut self) {
        if let Some(selected) = &mut self.selected {
            selected.pool.settle();
        }
        #[cfg(linux_kernel)]
        if let Some(regions) = &mut self.resources.regions {
            regions.buffers.pool.settle();
        }
    }

    /// Gives the slots of `pool` to the kernel as the buffers of [`Driver::recv_selected`]: a
    /// receive then takes a buffer only when its data comes. A selected buffer comes back to the
    /// kernel when its last lease or view drops, on any thread, at the next turn.
    ///
    /// When each slot is in use, the budget of the pool pays for further buffers of the size of a slot,
    /// each until its last view drops ([`LocalPool::acquire_extra`]). A receive waits for a buffer only
    /// when that budget has no room, or when the pool is in memory of its caller.
    ///
    /// For example:
    ///
    /// ```no_run
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let mut driver = rsasync::driver::Driver::new(rsasync::driver::Config::new())?;
    /// # let bind = driver.bind("127.0.0.1:8080".parse()?, rsasync::driver::TcpOptions::default())?;
    /// # let mut listener = driver.block_on(bind)???;
    /// # let accept = driver.accept(&mut listener)?;
    /// # let (mut stream, _) = driver.block_on(accept)???;
    /// use core::alloc::Layout;
    /// use core::num::{NonZeroU32, NonZeroU64};
    ///
    /// use rsasync::buffer::LocalPool;
    /// use rsasync::capacity::Budget;
    ///
    /// // The pool charges its memory to a budget: 64 slots of 4096 bytes.
    /// let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    /// let slot = Layout::from_size_align(4096, 4096)?;
    /// driver.provide(LocalPool::new(&budget, NonZeroU32::new(64).unwrap(), slot)?)?;
    /// let receive = driver.recv_selected(&mut stream)?;
    /// let request = driver.block_on(receive)???;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// `AlreadyExists` when the driver has its buffers, `InvalidInput` for a pool with no free slot
    /// or a slot above `u32::MAX` bytes or too small for multishot UDP, `OutOfMemory` when the allocator refuses, and an error of
    /// the registration.
    pub fn provide(&mut self, pool: LocalPool) -> io::Result<()> {
        if self.selected.is_some() {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        // The memory comes before the buffer ring, so a refusal of the allocator provides nothing.
        let mut starved = VecDeque::new();
        starved
            // Movable operations have no resource slot. A local record can wait without an operation.
            .try_reserve_exact(self.resources.slots.capacity() + self.table.limit() as usize)
            .map_err(|_| io::Error::from(io::ErrorKind::OutOfMemory))?;
        let (selected, shelf) = Selected::new(&mut self.queue, pool, self.report.datagram_receives(), GROUP)?;
        self.resources.shelf = shelf;
        self.selected = Some(selected);
        self.starved = starved;
        Ok(())
    }

    /// Provides whole slots for datagrams and pipes and a separate incremental pool for streams.
    /// Use this instead of [`Self::provide`]. Each selected stream receive submits once and returns
    /// only its writable bytes. Linux can fill the remaining space while the caller holds a view.
    /// [`Report::incremental_streams`] reports successful registration.
    ///
    /// # Errors
    ///
    /// As for [`Self::provide`]. Returns `Unsupported` without native incremental buffer rings.
    pub fn provide_with_regions(&mut self, whole: LocalPool, streams: LocalPool) -> io::Result<()> {
        if self.selected.is_some() {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        #[cfg(linux_kernel)]
        if self.control.is_none() && self.report.probed().contains(Feature::IncrementalBufferRings) {
            let regions = try_uninit().map_err(out_of_memory)?;
            let (buffers, shelf) = Selected::new(&mut self.queue, streams, Shot::Single, crate::uring::REGIONS)?;
            if let Err(error) = self.provide(whole) {
                drop(self.queue.release(buffers.ring));
                return Err(error);
            }
            self.resources.regions = Some(Box::write(
                regions,
                StreamRegions {
                    buffers,
                    shelf,
                    waiting: None,
                },
            ));
            self.report = self.report.with_stream_regions();
            return Ok(());
        }
        drop((whole, streams));
        Err(io::ErrorKind::Unsupported.into())
    }

    /// One bounded turn. It never blocks.
    ///
    /// # Errors
    ///
    /// A failure of the kernel entry other than an interrupt or a full completion queue, which
    /// leave work for the next turn.
    pub fn turn(&mut self) -> io::Result<Turn> {
        self.turn_with(Enter::Now)
    }

    /// Takes ready completions and defers submission to [`wait`](Self::wait) or [`wait_until`](Self::wait_until).
    /// Use this only when the loop will wait next if it finds no work. If work remains,
    /// call [`turn`](Self::turn) to submit before running it.
    ///
    /// # Errors
    ///
    /// As for [`turn`](Self::turn).
    pub fn turn_before_wait(&mut self) -> io::Result<Turn> {
        self.turn_with(Enter::AtWait)
    }

    /// One turn of a worker with ready tasks. The pushed entries start now. A poller and a port take the events only when
    /// the last look is long enough ago, because each look is a call of the kernel.
    ///
    /// # Errors
    ///
    /// As for [`turn`](Self::turn).
    #[cfg(local_io)]
    pub(crate) fn turn_busy(&mut self) -> io::Result<()> {
        self.turn_with(Enter::Busy).map(drop)
    }

    /// One turn, which enters the kernel for its pushed entries and the deferred work of the kernel
    /// at `enter`.
    fn turn_with(&mut self, enter: Enter) -> io::Result<Turn> {
        self.begin_turn();
        let now = enter != Enter::AtWait;
        let mut more = match (enter, &mut self.queue) {
            #[cfg(local_io)]
            (Enter::Busy, Queue::Soft(soft)) => again(soft.submit_busy())?,
            _ => now && self.enter_now()?,
        };
        #[cfg(linux_kernel)]
        if self.indirect && now {
            more |= self.poll_devices()?;
        }
        let completed = self.harvest(self.completions_per_turn);
        let (left, _deadline) = self.settle()?;
        // At `Enter::AtWait`, the pushed entries and the deferred work of the kernel wait for the
        // entry of the wait, which comes next.
        more |= left || now && (self.queue.unsubmitted() > 0 || self.queue.more(completed));
        Ok(Turn {
            completed,
            more,
            #[cfg(linux_kernel)]
            deadline: _deadline,
        })
    }

    /// Enters the kernel for the pushed entries and for its deferred work, when there are any. Gives whether
    /// work remains for the next turn.
    #[inline(always)]
    fn enter_now(&mut self) -> io::Result<bool> {
        if self.queue.unsubmitted() > 0 || self.queue.needs_enter() {
            return again(self.queue.submit(0));
        }
        Ok(false)
    }

    /// One turn of an owner that has nothing ready. It does the work that the last harvest and the
    /// polls after it left. When none remains, it calls `wait`, which waits in this driver or
    /// returns at once. Then it takes the completions. So the owner makes one call for each wake.
    ///
    /// # Errors
    ///
    /// As for [`turn`](Self::turn), and the failure of `wait`.
    #[inline(always)]
    pub(crate) fn turn_around(&mut self, wait: impl FnOnce(&mut Self) -> io::Result<()>) -> io::Result<()> {
        self.begin_turn();
        if !self.settle()?.0 {
            wait(self)?;
        }
        self.harvest(self.completions_per_turn);
        // The next operation of a direction starts before the tasks run. The next turn does the
        // rest before its wait.
        self.attend_left();
        Ok(())
    }

    /// The start of a turn: the requests, the closes, and the buffers that came back.
    #[inline(always)]
    fn begin_turn(&mut self) {
        self.take_requests();
        // While receives wait, `restart_starved` refills the rings.
        if self.starved.is_empty()
            && let Some(selected) = &mut self.selected
        {
            selected.refill(&mut self.resources.shelf, None);
            #[cfg(linux_kernel)]
            if let Some(regions) = &mut self.resources.regions {
                regions.buffers.refill(&mut regions.shelf, None);
            }
        }
    }

    /// The work of a turn besides its harvest. Gives whether work remains for the next turn, and
    /// the drain deadline of the detached streams.
    #[inline(always)]
    fn settle(&mut self) -> io::Result<(bool, Option<crate::time::Deadline>)> {
        // Clear the wake descriptor, then look: each look below sees the work that came before the
        // clear, and later work wakes the descriptor again. A look before the clear lost the wake
        // of a signal and of a buffer that came back between the two.
        #[cfg(linux_kernel)]
        if self.watched.get() {
            if let Some(error) = self.wake_failed.take() {
                return Err(error);
            }
            if self.queue.take_woken()
                && self.shared.clear()
                && self.rearm_wake.get()
                && let Some(ring) = self.queue.ring()
            {
                // On a kernel with the defect of `probe`, the next deferred work signals only a new
                // registration. Deferred work that comes before the new registration sets
                // `IORING_SQ_TASKRUN` before it tries the signal, so the look below sees it.
                rearm(ring, &self.shared.wake)?;
            }
        }
        #[cfg(target_vendor = "apple")]
        if self.queue.take_woken() {
            self.shared.clear();
        }
        #[cfg(target_os = "windows")]
        self.queue.port().clear_wake();
        signal::wake(&mut self.signals);
        // A job can release a close, so the jobs come before the rest. The first look at a job also
        // registers the waker that its end wakes, so no wait can come before it.
        self.poll_jobs();
        // Not in `attend_left`: the tasks that run after a harvest first give their buffers back, and the
        // harvest before this look tells how many buffers the last receives took.
        let mut more = !self.starved.is_empty() && self.restart_starved();
        more |= self.attend_left();
        // A completion can start a close or give the last release in this turn.
        let deadline = cfg_select! {
            linux_kernel => self.drain_detached(),
            _ => None,
        };
        more |= self.resources.short && self.resources.free > self.resources.reserved;
        more |= self.queue.ready() || !self.shared.requests.is_empty() || self.indirect && self.due();
        // A drop that this turn ran, for example of a buffer, can record a close. The owner turns
        // again before it waits, so the close needs no wake.
        #[cfg(local_io)]
        {
            more |= !self.shared.closes.is_empty();
        }
        Ok((more, deadline))
    }

    /// Goes on with what an operation that ended left: the next poll of a child, the next step of a
    /// file range or a pipe, the next operation of a direction or of a file, and the next send of a
    /// queue. Each look is inline, and the work after it is a call of its own. Gives whether work
    /// remains for the next turn.
    #[inline(always)]
    fn attend_left(&mut self) -> bool {
        self.poll_again();
        // The end of a step starts the next send of its queue, so the steps come before the queues.
        #[cfg(unix)]
        self.send_files();
        let more = cfg_select! {
            linux_kernel => !self.stepping.is_empty() && self.step_pipes(),
            _ => false,
        };
        self.attend();
        if !self.following.is_empty() {
            self.follow();
        }
        #[cfg(any(target_vendor = "apple", target_os = "windows"))]
        self.start_waiting();
        more
    }

    /// Blocks in the kernel until a completion is ready, or a request or wake from another thread
    /// came. The kernel runs its deferred work during the wait, so the wait does not depend on a
    /// signal of the wake descriptor for that work. A handled signal also ends the wait.
    ///
    /// Call [`turn`](Self::turn) after submission and before waiting. A turn registers the
    /// waker for a pending spawn. One wake can cover several replies.
    ///
    /// On io_uring, the driver measures the CPU time of its thread for each completion, and it uses
    /// the wait that costs the least. It blocks at once, or it first looks at the queue for at most
    /// 2 µs, or it blocks for 5 µs and takes the completions of that time together. While 16 or more
    /// file operations run, and nothing else completes, this last wait ends when an eighth of them
    /// ended, at most 8, or after 2 µs for each, at most 128 µs. So it can delay a completion or a
    /// wake by that time.
    ///
    /// # Errors
    ///
    /// A failure of the kernel entry other than an interrupt or a full queue, which leave work for
    /// the next turn.
    pub fn wait(&mut self) -> io::Result<()> {
        self.wait_in(None).map(|_| ())
    }

    /// Blocks as [`wait`](Self::wait) does, but at most until `deadline`, an instant of `clock`. A
    /// loop that owns the driver waits with it for its I/O and for its next timer in one call: the
    /// kernel ends the wait, and the driver starts no timer thread.
    ///
    /// A deadline that passed gives no block: the call takes the pushed entries and returns. The
    /// wait can also end before the deadline with no work, for example at a handled signal. Call
    /// it again with the same deadline then: the time does not start again, because the driver
    /// reads the time that is left at each entry of the kernel.
    ///
    /// Each backend sets one kernel timer in nanoseconds on the clock of the deadline, so a wait with
    /// no work ends at its deadline, never before it: an absolute timeout of io_uring on its
    /// registered clock ([`Feature::AbsoluteTimer`]), a `timerfd` on epoll, an absolute timer of
    /// kqueue, and a high-resolution waitable timer on IOCP. On a ring with no absolute timeout,
    /// before Linux 6.12, the kernel counts the time that is left on a clock that pauses in a
    /// suspend. There, with a clock of [`Suspend::Advances`](crate::time::Suspend::Advances), a
    /// suspend during the wait ends the wait late.
    ///
    /// ```no_run
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use core::time::Duration;
    ///
    /// use rsasync::clock::NativeClock;
    /// use rsasync::driver::{Config, Driver};
    /// use rsasync::time::{Deadline, Suspend};
    ///
    /// let clock = NativeClock::new(Suspend::Pauses)?;
    /// let mut driver = Driver::new(Config::new())?;
    /// loop {
    ///     // Poll the futures of your operations here, and run each timer that is due.
    ///     let next_timer = Deadline::at(clock.now().checked_add(Duration::from_millis(250))?);
    ///     if !driver.turn()?.more() {
    ///         driver.wait_until(next_timer, clock)?;
    ///     }
    /// }
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// The kind `InvalidInput`, with no wait, when `deadline` is not an instant of the domain of
    /// `clock`. A failure of the kernel entry, as for [`wait`](Self::wait).
    pub fn wait_until(&mut self, deadline: crate::time::Deadline, clock: crate::clock::NativeClock) -> io::Result<()> {
        let until = crate::clock::Until::checked(deadline.instant(), clock).ok_or(io::ErrorKind::InvalidInput)?;
        self.wait_in(Some(until)).map(|_| ())
    }

    /// Clears a wake descriptor that something watches outside a wait, after a harvest with no
    /// turn: the poller watches it, and so does the ring after its first use by a host. A wake
    /// that stays there ends each later wait at once.
    #[cfg(unix)]
    fn clear_watched(&mut self) {
        #[cfg(linux_kernel)]
        if self.watched.get() && self.queue.take_woken() {
            self.shared.clear();
        }
        #[cfg(target_vendor = "apple")]
        if self.queue.take_woken() {
            self.shared.clear();
        }
    }

    /// The wait of [`wait`](Self::wait), with no limit or until `until`. On IOCP, a request or a
    /// wake of another thread posts a packet to the port, which ends the wait.
    /// Gives false if a wake or ready work prevented the wait.
    pub(crate) fn wait_in(&mut self, until: Option<crate::clock::Until>) -> io::Result<bool> {
        let waited = self.wait_in_queue(until);
        self.shared.sleep.end();
        waited
    }

    /// The wait of [`wait_in`](Self::wait_in), before the owner runs again.
    fn wait_in_queue(&mut self, until: Option<crate::clock::Until>) -> io::Result<bool> {
        #[cfg(all(movable_io, unix))]
        self.disarm()?;
        if !self.starts_wait()? {
            return Ok(false);
        }
        #[cfg(linux_kernel)]
        let entered = if self.file_limit.watches(self.resources.file_operations) {
            self.wait_for_files(until)
        } else {
            self.enter_wait(until)
        };
        #[cfg(not(linux_kernel))]
        let entered = self.enter_wait(until);
        // A handled signal ends the wait with `Interrupted`, also under `SA_RESTART`. The wait
        // then returns: a second entry with the same time left would wait the whole time again,
        // so signals that come faster than that time would keep it past `until`.
        match entered {
            Err(error) if !retryable(&error) => Err(error),
            _ => Ok(true),
        }
    }

    /// The start of a wait. Gives `false` when the next turn has work, so the caller does not wait.
    #[inline(always)]
    fn starts_wait(&mut self) -> io::Result<bool> {
        if self.indirect && !self.sleeps()? {
            return Ok(false);
        }
        // A wait in the ring ends only at a completion, so a request or a wake from another
        // thread, which only writes the wake descriptor, would not end it. The ring polls that
        // descriptor, and the poll then completes. While no host uses the descriptor, the kernel
        // does not signal it, so no completion ends the poll. After the first use by a host, each
        // completion signals it: such a wait can end one time more for a completion. The poller
        // watches the descriptor itself.
        #[cfg(linux_kernel)]
        if self.queue.as_ring().is_some() && !self.waking {
            match self.watch_wake() {
                Ok(()) => self.waking = true,
                // A full queue leaves work for the next turn.
                Err(error) if retryable(&error) => return Ok(false),
                Err(error) => return Err(error),
            }
        }
        Ok(self.shared.sleep.start())
    }

    /// Whether a driver with a control or a polled ring can sleep now.
    #[inline(never)]
    fn sleeps(&mut self) -> io::Result<bool> {
        #[cfg(linux_kernel)]
        if self.poll_devices()? {
            // No wait enters the ring now.
            self.enter_now()?;
            return Ok(false);
        }
        Ok(!self.due())
    }

    /// Gives the pushed transfers of the polled ring to the kernel, and asks the devices one time. Gives
    /// whether the owner must ask again before it sleeps, because no interrupt ends a transfer.
    #[cfg(linux_kernel)]
    #[inline(never)]
    fn poll_devices(&mut self) -> io::Result<bool> {
        match &mut self.resources.polled {
            Some(polled) if polled.ring.running() > 0 => Ok(again(polled.ring.poll())? || polled.ring.needs_poll()),
            _ => Ok(false),
        }
    }

    /// Whether the next turn gives a completion that is not in `queue`: one that the control keeps, or one
    /// of the polled ring.
    #[inline(never)]
    fn due(&self) -> bool {
        #[cfg(linux_kernel)]
        if self
            .resources
            .polled
            .as_ref()
            .is_some_and(|polled| polled.ring.ready_len() > 0)
        {
            return true;
        }
        self.control.as_ref().is_some_and(control::Controlled::due)
    }

    /// Asks the ring to poll the wake descriptor, for its next wait.
    #[cfg(linux_kernel)]
    #[expect(unsafe_code, reason = "a poll names no memory")]
    #[inline(never)]
    fn watch_wake(&mut self) -> io::Result<()> {
        let wake = self.shared.wake.as_raw_fd();
        // A host has the kernel write the descriptor at each completion. A poll that stays would then complete for
        // its own completions.
        let poll = if self.private {
            Sqe::poll_each(wake)
        } else {
            Sqe::poll_readable(wake)
        }
        .with_user_data(WAKE);
        // SAFETY: a poll names no memory.
        unsafe { push_now(&mut self.queue, &poll) }
    }

    /// Enters the kernel for a wait until a completion is ready, or until `until`.
    #[inline(always)]
    fn enter_wait(&mut self, until: Option<crate::clock::Until>) -> io::Result<u32> {
        #[cfg(linux_kernel)]
        if let (Some(idle), Queue::Ring(ring)) = (&mut self.idle, &mut self.queue) {
            return idle.wait(ring, self.resources.file_operations, until);
        }
        match until {
            None => self.queue.submit(1),
            Some(until) => self.queue.submit_until(1, until),
        }
    }

    /// [`enter_wait`](Self::enter_wait) while a file operation runs on a ring. With the limit of
    /// [`idle::FileLimit`], it enters again after each `FILE_WAIT`.
    #[cfg(linux_kernel)]
    #[inline(never)]
    fn wait_for_files(&mut self, until: Option<crate::clock::Until>) -> io::Result<u32> {
        let start = self.file_limit.start();
        let entered = match self.queue.ring() {
            Some(ring) if self.file_limit.applies() => loop {
                let left = until.map_or(FILE_WAIT, |until| until.remaining().min(FILE_WAIT));
                let taken = ring.submit_timeout(1, left);
                // A shorter entry ended at the deadline.
                if taken.is_err() || ring.ready_len() > 0 || ring.needs_enter() || left < FILE_WAIT {
                    break taken;
                }
            },
            _ => self.enter_wait(until),
        };
        let gathered = self.idle.as_mut().map(|idle| core::mem::take(&mut idle.gathered));
        if let Some(start) = start {
            self.file_limit
                .record(start.elapsed().saturating_sub(gathered.unwrap_or_default()));
        }
        entered
    }

    /// Cancels each running operation, drives until each terminal event, and closes each
    /// resource. Each future that has not taken its result then gives [`Ended`]. The bytes that wait
    /// in a send queue ([`Driver::admit`]) do not go. A job of the blocking service
    /// ([`Route::BlockingService`]) cannot be cancelled, so the teardown waits until it returns.
    ///
    /// On Linux and macOS, teardown applies the `End` of each child: it kills a child with `End::Kill`, or
    /// each process of its tree, and waits until the driver reaps it. A child with `End::Keep` runs
    /// on, and `Teardown::kept` counts it.
    ///
    /// # Errors
    ///
    /// A failure of the kernel entry other than an interrupt, or a failure to unpin the file pool.
    pub fn teardown(mut self) -> io::Result<Teardown> {
        // A hold would keep a terminal event that the teardown waits for.
        if let Some(control) = &mut self.control {
            control.deliver_all();
        }
        // A spawn cannot be cancelled, and its child starts at the end of its job, so teardown
        // applies the end of each child after each spawn ended.
        while self.spawns() {
            self.take_requests();
            self.poll_jobs();
            if self.spawns() {
                self.wait()?;
                self.harvest(u32::MAX);
                #[cfg(unix)]
                self.clear_watched();
                self.attend();
            }
        }
        // An operation that waits for an earlier one of its direction never ran, so it ends now.
        // After the last harvest before the cancels: a harvest can make an operation wait again,
        // and no cancel reaches an operation with no entry in the kernel.
        self.end_following();
        // A sync that waits for a flush that has not started ends now: no flush starts later.
        self.end_waiting_syncs();
        // An operation that waits for the one before it never ran, so it ends now.
        #[cfg(any(target_vendor = "apple", target_os = "windows"))]
        while let Some(waiting) = self.waiting.pop() {
            self.complete_now(waiting.id(), -ECANCELED);
        }
        // A selected receive that waits for a free buffer has no entry in the kernel, so it ends
        // now. A receive that waits for a multishot receive ends with its stream below.
        while let Some(starved) = self.starved.pop_front() {
            if let Starved::Receive(id) = starved
                && self.table.runs(id)
            {
                self.complete_now(id, -ECANCELED);
            }
        }
        self.end_buffer_waits();
        for index in 0..self.resources.slots.len() {
            let Some((resource, owned)) = self.resources.at(index) else {
                continue;
            };
            // A cancel ends the send of a send queue that runs, and its end would start the next one.
            owned.directions.stop_queue();
            for kind in [Kind::Recv, Kind::Send] {
                while let Some(id) = self.dequeue(resource, kind) {
                    self.complete_now(id, -ECANCELED);
                }
            }
            #[cfg(target_os = "windows")]
            self.close_registered(resource);
            // A receive that waits for the multishot receive of its stream has no submission.
            self.end_awaiting(resource);
            self.cancel_armed(resource)?;
            #[cfg(local_io)]
            self.cancel_record_send(resource)?;
        }
        // A file range that waits for its job has no entry in the kernel, so it ends now.
        #[cfg(unix)]
        self.end_file_waits();
        let mut cancelled = 0_u32;
        self.children.ending = true;
        for id in self.table.running() {
            match self.table.resources(id).map(|tag| tag.kind) {
                // A close ends when the operations of its resource end.
                Some(Kind::Close) => continue,
                // The exit of a child with `End::Kill` ends after its kill. A cancel ends the exit
                // operation of a child with `End::Keep`.
                Some(Kind::Exit(child)) if self.children.kills(child) => {
                    self.children.kill(child);
                    continue;
                }
                _ => {}
            }
            // A send of each byte between two of its sends ends at its next start.
            let mut target = id;
            self.hold(id, |held| {
                held.cancelled = true;
                target = held.target(id);
            });
            push_cancel(&mut self.queue, target)?;
            cancelled = cancelled.saturating_add(1);
        }
        while self.busy() {
            self.take_requests();
            self.poll_jobs();
            // The status of a child can come after its exit event.
            self.poll_again();
            #[cfg(unix)]
            self.send_files();
            // A pipe operation between its poll and its call has no entry in the kernel, and its
            // cancel ends it here.
            #[cfg(linux_kernel)]
            self.step_pipes();
            // A release notice of a stream waits for its peer. A reset ends that wait.
            #[cfg(linux_kernel)]
            self.reset_waiting();
            if !self.busy() {
                break;
            }
            // The wait also ends when a job of the blocking service ends, because the job wakes
            // the driver: the wake descriptor on Linux, the wake pipe on macOS, and a packet of
            // the port on Windows.
            self.wait()?;
            self.harvest(u32::MAX);
            #[cfg(unix)]
            self.clear_watched();
            self.attend();
        }
        self.take_requests();
        #[cfg(linux_kernel)]
        if let Some(ring) = self.file_ring() {
            ring.unpin_all()?;
        }
        Ok(Teardown {
            cancelled,
            kept: self.children.kept,
            #[cfg(linux_kernel)]
            detached: self.detached.drains,
            #[cfg(linux_kernel)]
            resets: self.detached.resets,
        })
    }

    /// The ring of the file pools ([`Driver::file_pool`]).
    #[cfg(linux_kernel)]
    fn file_ring(&mut self) -> Option<&mut Ring> {
        match &mut self.resources.polled {
            Some(polled) => Some(&mut polled.ring),
            None => self.queue.ring(),
        }
    }

    /// Whether the job of a spawn runs.
    fn spawns(&self) -> bool {
        self.jobs.iter().any(|&id| {
            matches!(
                self.table.resources(id),
                Some(Tag {
                    kind: Kind::Spawn(_),
                    ..
                })
            )
        })
    }

    /// Takes `fd`, a descriptor of `medium`, so that teardown closes it. Refuses with `fd` and the
    /// reason when each resource slot is in use or the poller does not take it.
    fn adopt(&mut self, fd: Handle, medium: Medium) -> Result<Resource, (Reason, Handle)> {
        self.resources.adopt(fd, medium)
    }

    /// Whether the submission queue has room for `entries` entries, after one submit if it does
    /// not.
    #[inline(always)]
    fn room(&mut self, entries: u32) -> bool {
        self.queue.room() >= entries || self.make_room(entries)
    }

    #[cold]
    fn make_room(&mut self, entries: u32) -> bool {
        self.queue.submit(0).is_ok() && self.queue.room() >= entries
    }

    /// Whether this driver has provided buffers.
    #[cfg(all(movable_io, unix))]
    #[inline]
    pub(crate) const fn provides(&self) -> bool {
        self.selected.is_some()
    }

    /// Whether [`open`](Self::open) takes an operation of one entry now, or the reason of its refusal.
    /// A send asks before it calls its socket, because no refusal can follow a part of its bytes.
    #[cfg(any(movable_io, all(local_io, unix)))]
    #[inline]
    fn can_open(&mut self) -> Result<(), Reason> {
        if self.table.is_full() {
            self.take_requests();
        }
        if self
            .table
            .prepare()
            .and_then(|slot| self.shared.entries.reach(slot, |_| Entry::new()))
            .is_none()
        {
            Err(Reason::Operations)
        } else if self.room(1) {
            Ok(())
        } else {
            Err(Reason::Queue)
        }
    }

    /// The future of the operation `id`, which this call of the driver opened. Its drop cancels the
    /// operation when `cancel_on_drop` is true.
    #[inline(always)]
    pub(crate) fn completion(&mut self, id: OpId, cancel_on_drop: bool) -> Completion {
        Completion::new(share(&mut self.spare, &self.shared), id, cancel_on_drop)
    }

    /// The tag of an operation of `kind` on `resource` whose future this call gives. A local type
    /// polls that future at the home. [`Tag::new`] is for a future that can poll on any thread.
    #[inline(always)]
    fn tag(&self, resource: Option<Resource>, kind: Kind) -> Tag {
        Tag {
            #[cfg(local_io)]
            consumer: self.consumers.consumer,
            ..Tag::new(resource, kind)
        }
    }

    /// Gives `value` back when this driver owns `resource`, and else refuses it with
    /// [`Reason::Resource`]. A call that can refuse for another reason checks this first, so a
    /// resource of another driver always gives this reason.
    fn own<P>(&mut self, resource: Resource, value: P) -> Result<P, Refused<P>> {
        match self.resources.get(resource) {
            Some(_) => Ok(value),
            None => Refused::err(Reason::Resource, value),
        }
    }

    /// Records a new operation at the home, before its submission, with the resources that
    /// `fill` makes from `value` in their slot, and with room in the queue for its `entries`
    /// submission entries. Refuses with `value` when each operation slot is in use or the queue
    /// has no room.
    pub(crate) fn open<P>(
        &mut self,
        tag: Tag,
        entries: u32,
        value: P,
        fill: impl FnOnce(P, &mut Held),
    ) -> Result<OpId, Refused<P>> {
        // The reservation refuses with a reason only, so `value` moves one time, into its slot.
        match self.reserve(tag, entries) {
            Ok((id, mut place)) => {
                fill(value, place.fill());
                Ok(id)
            }
            Err(reason) => Refused::err(reason, value),
        }
    }

    /// Takes the slot of a new operation. Futures that ended give their slots back at a take of
    /// requests.
    #[inline(always)]
    fn reserve_operation(&mut self, tag: Tag, shape: Shape) -> Option<OpId> {
        if self.table.is_full() {
            self.take_requests();
        }
        begin(&mut self.table, &self.shared, tag, shape)
    }

    /// Takes the slot of a new operation and room in the queue for its `entries` entries. Gives the
    /// operation and the place of its resources, or the reason of the refusal.
    // Inline: the tag then goes from registers into its slot. Through memory, each load of a field
    // waits for the store of the whole tag.
    #[inline(always)]
    fn reserve(&mut self, tag: Tag, entries: u32) -> Result<(OpId, Place<'_, Held>), Reason> {
        let id = self.reserve_operation(tag, tag.shape()).ok_or(Reason::Operations)?;
        // The check of room comes after the take of requests, because their cancels and the
        // operations that they let start push entries.
        if !self.room(entries) {
            self.table.withdraw(id);
            return Err(Reason::Queue);
        }
        hook!(emit(crate::hook::Event::Submit {
            operation: OperationId {
                driver: self.shared.driver,
                op: id
            }
        }));
        Ok((id, self.shared.entries[id.index()].start(id)))
    }

    /// Submits the operation `id`: `entry` makes its submission from its resources at the home.
    ///
    /// # Safety
    ///
    /// The memory that the entry names belongs to the resources of `id`, and each descriptor that
    /// it names stays open until the terminal event of `id`. The queue has room.
    #[expect(unsafe_code, reason = "the kernel uses the memory that the entry names")]
    pub(crate) unsafe fn push(&mut self, id: OpId, entry: impl FnOnce(&mut Held) -> Sqe) {
        let mut sqe = None;
        if let Some(slot) = self.shared.entries.get(id.index()) {
            slot.update(id, |held| sqe = held.as_mut().map(entry));
        }
        if let Some(sqe) = sqe {
            // SAFETY: the caller gives the same promise.
            unsafe { self.push_made(id, sqe) }
        }
    }

    /// Submits the operation `id` with `sqe`, which its resources made already.
    ///
    /// # Safety
    ///
    /// As for [`push`](Self::push).
    // Inline: the entry then goes straight into the ring, with no copy of it on the stack.
    #[expect(unsafe_code, reason = "the kernel uses the memory that the entry names")]
    #[inline(always)]
    unsafe fn push_made(&mut self, id: OpId, sqe: Sqe) {
        // An entry waits on the readiness of the resource of its tag, or else of the socket that its
        // operation made and holds, as a connect holds its new socket. That socket has the
        // registration of a resource, and a one-shot registration of its descriptor would replace it,
        // so that no later receive or send of the socket could wait. On IOCP, the entry takes the
        // facts of that socket, which its port holds, or of a movable socket on this port
        // (`plain::Plain::token`): an entry with no token is a call on a socket of another port or of
        // no port. A ring makes no token.
        let token = || {
            let mut made = None;
            #[cfg(all(movable_io, target_os = "windows"))]
            let mut joined = None;
            self.shared.entries[id.index()].update(id, |held| {
                let Some(held) = held else { return };
                made = held.accepted;
                #[cfg(all(movable_io, target_os = "windows"))]
                {
                    let (driver, registrar) = (self.resources.driver, &self.resources.registrar);
                    joined = held.plain.as_ref().and_then(|plain| plain.token(driver, registrar));
                }
            });
            let resource = self.table.resources(id).and_then(|tag| tag.resource).or(made);
            #[cfg(unix)]
            let token = resource.map(|resource| poller::Token {
                index: resource.index(),
                generation: resource.generation(),
            });
            #[cfg(target_os = "windows")]
            let ring = self.resources.registrar.ring;
            #[cfg(target_os = "windows")]
            let token = resource
                .and_then(|resource| self.resources.get(resource))
                .map(|owned| iocp::Token {
                    skips: owned.skips,
                    rio: owned.rio,
                    file: owned.file.is_some(),
                    ring: ring && owned.medium == Medium::File,
                    away: false,
                });
            #[cfg(all(movable_io, target_os = "windows"))]
            let token = token.or(joined);
            token
        };
        // SAFETY: the entry of the slot keeps the resources in place until the terminal event of
        // `id`, and nothing changes the variant of their payload before it. The caller keeps the
        // descriptor open. The queue has room.
        let pushed = unsafe { self.queue.push(sqe.with_user_data(id.user_data()), token) }.is_ok();
        assert!(pushed, "the queue has room for the entry");
    }

    /// Pushes the next entry of each pipe operation that the harvest found: the call after the end
    /// of its poll, or the poll again after a call that found the pipe not ready. An operation with
    /// a cancel request ends with `ECANCELED`, because its cancel found no entry in the kernel.
    /// Gives `true` when work remains for the next turn: an entry that it pushed, which the next
    /// turn submits, or a step that found no room in the queue.
    #[cfg(linux_kernel)]
    #[expect(unsafe_code, reason = "a call names the memory of the resources of its operation")]
    fn step_pipes(&mut self) -> bool {
        let group = self.selected.as_ref().map_or(0, |selected| selected.ring.group());
        let slot_len = self.selected.as_ref().map_or(0, |selected| selected.len as usize);
        let mut pushed = false;
        // Each step takes an entry out of the list, or returns.
        while let Some(&(id, step)) = self.stepping.last() {
            let Some(tag) = self.table.resources(id).copied().filter(|_| self.table.runs(id)) else {
                self.stepping.pop();
                continue;
            };
            // The descriptor of a pipe end of the driver, and its place in the file table of the
            // ring. A pipe end that no driver owns has none: the resources of the operation hold
            // its descriptor.
            let owned = match tag.resource {
                Some(resource) => {
                    let owned = self.resources.get(resource);
                    let Some(owned) = owned.and_then(|owned| Some((owned.number()?, owned.place(resource)))) else {
                        self.stepping.pop();
                        continue;
                    };
                    Some(owned)
                }
                None => None,
            };
            if !self.room(1) {
                return true;
            }
            self.stepping.pop();
            let mut entry = None;
            if let Some(slot) = self.shared.entries.get(id.index()) {
                slot.update(id, |held| {
                    let Some(held) = held.as_mut().filter(|held| !held.cancelled) else {
                        return;
                    };
                    let Some(fd) = owned.map(|(fd, _)| fd).or_else(|| plain_pipe(held)) else {
                        return;
                    };
                    held.called = step == Step::Call;
                    let path = match step {
                        Step::Call => tcp::Path::Pipe,
                        Step::Poll => tcp::Path::PipeAfterPoll,
                    };
                    let sqe = tcp::submission(held, tag.kind, fd, path, group, slot_len);
                    entry = Some((sqe.with_user_data(id.user_data()), fd));
                });
            }
            let Some((sqe, fd)) = entry else {
                self.complete_now(id, -ECANCELED);
                continue;
            };
            let sqe = match owned {
                Some((_, Some(place))) => sqe.fixed_file(fd, place),
                _ => sqe,
            };
            // SAFETY: the call names the loan, the lease, or the regions in the resources of `id`,
            // which the home keeps in their slot until its terminal event, and the descriptor of
            // its resource, which stays open until its close, after each of its operations ends, or
            // the descriptor that those resources hold. A poll names no memory. The queue has room.
            let accepted = unsafe { self.queue.push(sqe, || None) }.is_ok();
            assert!(accepted, "the queue has room for the entry");
            pushed = true;
        }
        pushed
    }

    /// Ends the operation `id` at the home with `result`, with no kernel event, as its terminal
    /// event.
    pub(crate) fn complete_now(&mut self, id: OpId, result: i32) {
        self.group.ended(id, result);
        let Some(&tag) = self.table.resources(id) else {
            return;
        };
        let event = Event { result, more: false };
        let abandoned = match self.table.complete(id.user_data(), event) {
            Outcome::Ready => None,
            Outcome::Abandoned(ended) => Some(ended),
            _ => return,
        };
        hook!(emit(crate::hook::Event::Complete {
            operation: OperationId {
                driver: self.shared.driver,
                op: id
            }
        }));
        #[cfg(movable_io)]
        match tag.kind {
            Kind::File(_) => self.hold(id, plain::file_ended),
            // A cancel between submissions has no kernel event to finish the drain.
            Kind::Queued if tag.resource.is_none() => {
                self.hold(id, |held| assert!(!plain::drained(held, result, drop)));
            }
            _ => {}
        }
        #[cfg(linux_kernel)]
        if tag.form.is_some() {
            zero_copy::completed(&self.shared, &mut self.table, &mut self.resources, id, tag, event);
        }
        if matches!(tag.kind, Kind::File(_)) {
            file::ended(&mut self.resources, &mut self.pending, tag.resource);
        }
        match abandoned {
            Some(ended) => self.claimed(id, ended),
            None => self.give(id, tag.consumer, result),
        }
    }

    /// Applies the requests that other threads posted, and the closes that drops of local resources
    /// recorded.
    #[inline(always)]
    fn take_requests(&mut self) {
        // A post that a wake announces happens before the turn that the wake starts, so this load
        // sees it. Another post waits for the next take.
        if !self.shared.requests.is_empty() {
            self.apply_requests();
        }
        #[cfg(local_io)]
        self.take_closes();
        if self.resources.recancel {
            self.resources.recancel = false;
            self.recancel();
        }
        self.attend();
    }

    /// Applies the requests that other threads posted.
    #[inline(never)]
    fn apply_requests(&mut self) {
        let requests = self.shared.requests.clone();
        requests.take(|id, request| match self.table.apply(id, request) {
            Some(Taken::Cancel(id, cause)) => self.cancel(id, cause),
            Some(Taken::Abandoned(id, ended)) => self.claimed(id, ended),
            None => {}
        });
    }

    /// The operation `id` ended, and its consumer ended its interest. If the consumer took the
    /// result, the home only frees the slot. If it did not, the home applies the abandoned rule.
    fn claimed(&mut self, id: OpId, ended: Done<Tag>) {
        let held = self.shared.entries.get(id.index()).and_then(|slot| slot.reclaim(id));
        let tag = ended.resources;
        match held {
            Some(held) => self
                .shared
                .add_dropped_sent(tcp::abandon(&mut self.resources, tag, ended.result, held)),
            None => tcp::taken(&mut self.resources, tag, id),
        }
        tcp::after(&mut self.resources, &mut self.pending, tag.resource);
    }

    /// Restart waits in order within each ring. A full stream pool must not block a UDP reader. Gives
    /// whether the next turn can restart more of them.
    #[cold]
    #[inline(never)]
    fn restart_starved(&mut self) -> bool {
        let Some(selected) = self.selected.as_mut() else {
            return false;
        };
        selected.refill(&mut self.resources.shelf, Some(&self.waker));
        let mut room = [selected.provided, 0];
        #[cfg(linux_kernel)]
        if let Some(regions) = &mut self.resources.regions {
            regions.buffers.refill(&mut regions.shelf, Some(&self.waker));
            room[1] = regions.buffers.provided;
            // Another socket can keep the worker busy while every waiter still lacks a slot.
            if let Some(waiting) = regions.waiting
                && !(waiting[0] && room[0] > 0 || waiting[1] && room[1] > 0)
            {
                return selected.wait(waiting, &self.waker) | regions.buffers.wait(waiting, &self.waker);
            }
        }
        let mut waiting = [false; 2];
        let mut full = false;
        // The list is empty while it gives the buffers, so each start takes one and does not join the list again.
        let mut waits = mem::take(&mut self.starved);
        // Visit each waiter once. Move blocked entries to the back in their original order.
        for _ in 0..waits.len() {
            // The default has one FIFO. Stop as soon as it runs out of buffers.
            if !self.report.incremental_streams() && room[0] == 0 {
                waiting[0] = true;
                break;
            }
            let Some(starved) = waits.pop_front() else { break };
            let group = match starved {
                Starved::Receive(id) if !self.table.runs(id) => continue,
                Starved::Receive(id) => self.table.resources(id).map_or(0, |tag| usize::from(tag.group)),
                Starved::Multishot(_) => 0,
            };
            if room[group] > 0 && !full {
                room[group] -= 1;
                full = !match starved {
                    Starved::Receive(id) => self.resubmit(id),
                    Starved::Multishot(resource) => self.rearm(resource),
                };
                if !full {
                    continue;
                }
                if !self.report.incremental_streams() {
                    waits.push_front(starved);
                    self.starved = waits;
                    return true;
                }
            }
            waiting[group] = true;
            waits.push_back(starved);
        }
        self.starved = waits;
        if let Some(selected) = self.selected.as_mut() {
            full |= selected.wait(waiting, &self.waker);
        }
        #[cfg(linux_kernel)]
        if let Some(regions) = &mut self.resources.regions {
            regions.waiting = Some(waiting);
            full |= regions.buffers.wait(waiting, &self.waker);
        }
        if full {
            // A receive that finds no byte leaves its buffer in the ring. So the kernel takes these
            // receives before the next turn counts the buffers for the ones that still wait.
            self.attend();
            drop(self.queue.submit(0));
        }
        full
    }

    /// Ends the waits for a buffer of both rings: no receive waits for one now.
    fn end_buffer_waits(&mut self) {
        if let Some(selected) = &mut self.selected {
            selected.end_wait();
        }
        #[cfg(linux_kernel)]
        if let Some(regions) = &mut self.resources.regions {
            regions.buffers.end_wait();
        }
    }

    /// Moves each operation that waits forward. A turn calls it after its harvest, so an operation
    /// starts in the turn that ends the one before it at this home. The end of an earlier operation at
    /// another home, or of a connection of another driver, wakes this driver.
    fn follow(&mut self) {
        self.resources.short = false;
        let mut at = self.following.len();
        while at > 0 {
            at -= 1;
            // An operation that waits on goes to the end, so each one gets one look.
            let id = self.following.swap_remove(at);
            if !self.resubmit(id) {
                self.following.push(id);
            }
        }
    }

    /// Takes `id` out of the operations that wait, if it waits there: it never ran, so a cancel
    /// ends it at once. Gives whether it waited.
    fn unfollow(&mut self, id: OpId) -> bool {
        let Some(at) = self.following.iter().position(|&waiting| waiting == id) else {
            return false;
        };
        self.following.swap_remove(at);
        // The next turn looks again for the other accepts.
        self.resources.short = false;
        if let Some((_, line)) = &mut self.resources.tickets {
            line.as_mut().stop();
        }
        true
    }

    /// Ends each operation that waits, before a teardown or a drop: none of them ran, and each one
    /// gives the earlier operations of its chain to its consumer.
    fn end_following(&mut self) {
        while let Some(&id) = self.following.last() {
            self.unfollow(id);
            self.complete_now(id, -ECANCELED);
        }
    }

    /// Submits the operation `id` again, after a wait. Gives `false`, and changes nothing, when it has to
    /// wait again.
    fn resubmit(&mut self, id: OpId) -> bool {
        let Some(&tag) = self.table.resources(id) else {
            return true;
        };
        match tag.resource {
            Some(resource) => self.start(id, resource, tag.kind),
            #[cfg(movable_io)]
            None => self.advance(id),
            #[cfg(not(movable_io))]
            None => true,
        }
    }

    /// Removes a wait for a free buffer. A cancel can then end it without a kernel event.
    fn unstarve(&mut self, wait: Starved) -> bool {
        let Some(place) = self.starved.iter().position(|&starved| starved == wait) else {
            return false;
        };
        self.starved.remove(place);
        #[cfg(linux_kernel)]
        if let Some(regions) = &mut self.resources.regions {
            regions.waiting = None;
        }
        if self.starved.is_empty() {
            self.end_buffer_waits();
        }
        true
    }

    /// Asks the kernel to cancel the running operation `id` for `cause`, once. An operation that
    /// waits for the one before it never ran, so it ends now.
    fn cancel(&mut self, id: OpId, cause: Cause) {
        let Some(&tag) = self.table.resources(id) else {
            return;
        };
        if tag.kind.runs_alone() {
            return;
        }
        #[cfg(all(movable_io, linux_kernel))]
        if tag.lent() {
            self.detach_lent(id);
            return;
        }
        // The cancel of the exit of a child is a kill by its end policy, and no cancel of the
        // kernel: the operation ends when the child ends.
        if let Kind::Exit(child) = tag.kind {
            self.children.kill(child);
            return;
        }
        if self.unqueue(tag, id) || self.unstarve(Starved::Receive(id)) {
            self.complete_now(id, -ECANCELED);
            return;
        }
        #[cfg(unix)]
        if tag.kind == Kind::Queued && self.unsend(id) {
            self.complete_now(id, -ECANCELED);
            return;
        }
        if self.unfollow(id) {
            self.complete_now(id, -ECANCELED);
            return;
        }
        if self.unawait(tag, id) {
            self.complete_now(id, -ECANCELED);
            return;
        }
        #[cfg(any(target_vendor = "apple", target_os = "windows"))]
        if self.unwait(id) {
            return;
        }
        #[cfg(target_os = "windows")]
        if cause == Cause::Consumer && self.keeps_send(tag, id) {
            return;
        }
        let (mut first, mut target) = (false, id);
        if let Some(slot) = self.shared.entries.get(id.index()) {
            slot.update(id, |held| {
                if let Some(held) = held {
                    first = !held.cancelled;
                    held.cancelled = true;
                    target = held.target(id);
                }
            });
        }
        if first && push_cancel(&mut self.queue, target).is_err() {
            // The queue stays full: the next turn takes the request again.
            if let Some(slot) = self.shared.entries.get(id.index()) {
                slot.update(id, |held| {
                    if let Some(held) = held {
                        held.cancelled = false;
                    }
                });
            }
            self.shared.requests.post(id, Request::Cancel(cause));
        }
    }

    /// Whether IOCP keeps the running operation `id` of `tag` at the cancel of its consumer: a
    /// send of a stream socket. `CancelIoEx` of such a send in the kernel aborts the connection,
    /// and its packet gives no count. So the send ends at its packet with its exact count, and
    /// only a close cancels it. The cancel leaves no mark, so the cancel of a later close still
    /// reaches the kernel.
    #[cfg(target_os = "windows")]
    fn keeps_send(
        &self,
        tag: Tag,
        #[cfg_attr(
            not(movable_io),
            expect(unused_variables, reason = "only a movable send names no resource of the driver")
        )]
        id: OpId,
    ) -> bool {
        if !matches!(tag.kind, Kind::Send | Kind::SendAll | Kind::Vectored) {
            return false;
        }
        if let Some(resource) = tag.resource {
            return self
                .resources
                .slot(resource)
                .is_some_and(|owned| owned.medium.is_stream());
        }
        // A movable send names no resource of the driver: its resources hold its descriptor.
        cfg_select! {
            movable_io => {
                let mut stream = false;
                if let Some(slot) = self.shared.entries.get(id.index()) {
                    slot.update(id, |held| {
                        stream = held
                            .as_ref()
                            .and_then(|held| held.plain.as_ref())
                            .is_some_and(plain::Plain::stream);
                    });
                }
                stream
            }
            _ => false,
        }
    }

    /// Gives up to `limit` ready completions to their operations. Gives their number. Under
    /// [`Delivery::Controlled`], they are the completions of earlier turns that no hold keeps, and
    /// the completions that the backend posted wait for the next turn.
    #[inline(always)]
    fn harvest(&mut self, limit: u32) -> u32 {
        // The turn before a wait finds no completion, so it pays no setup of the harvest.
        let ready = if self.indirect {
            limit
        } else {
            self.queue.ready_len().min(limit)
        };
        if ready == 0 { 0 } else { self.harvest_ready(ready) }
    }

    /// The work of [`harvest`](Self::harvest) for up to `limit` completions: the ready ones, or the
    /// ones that a control gives.
    #[inline(never)]
    fn harvest_ready(&mut self, limit: u32) -> u32 {
        // The records of the first completions load together, before the harvest reads the first of
        // them.
        #[cfg(linux_kernel)]
        if limit > 1 && self.control.is_none() {
            let resources = &self.resources;
            self.queue.completions().ahead(limit.min(RECORDS_AHEAD), |user_data| {
                if let Some((resource, _)) = resources.of_record(user_data) {
                    resources.prefetch(resource);
                }
            });
        }
        let mut completed = 0;
        #[cfg(linux_kernel)]
        let (files, mut bytes) = (self.resources.file_operations, 0);
        while completed < limit
            && let Some(cqe) = self.next_completion()
        {
            completed += 1;
            #[cfg(linux_kernel)]
            {
                bytes += u64::from(cqe.res.max(0).cast_unsigned());
            }
            // The user data names an operation, a record, or what the driver asked for itself.
            if let Some(id) = OpId::from_user_data(cqe.user_data) {
                self.complete_operation(id, &cqe);
            } else if let Some((resource, half)) = self.resources.of_record(cqe.user_data) {
                // The ring already loaded the first records together.
                #[cfg(linux_kernel)]
                let ahead = completed <= RECORDS_AHEAD;
                #[cfg(not(linux_kernel))]
                let ahead = false;
                if !ahead {
                    self.resources.prefetch(resource);
                }
                match half {
                    Half::Read => self.complete_receive(resource, &cqe),
                    Half::Write => self.complete_send(resource, cqe.res),
                }
            } else {
                self.complete_own(&cqe);
            }
        }
        if let Some(control) = &mut self.control {
            #[cfg(linux_kernel)]
            {
                let (table, resources, shared) = (&self.table, &mut self.resources, &self.shared);
                let stepping = &mut self.stepping;
                control.take(
                    self.queue
                        .completions()
                        .filter(|cqe| !pipe_step(cqe, table, resources, shared, stepping)),
                );
                if let Some(polled) = &mut self.resources.polled {
                    control.take(core::iter::from_fn(|| polled.next()));
                }
            }
            #[cfg(not(linux_kernel))]
            control.take(self.queue.completions());
        }
        #[cfg(linux_kernel)]
        if let Some(idle) = &mut self.idle {
            idle.count(completed, files.saturating_sub(self.resources.file_operations), bytes);
        }
        completed
    }

    /// The next completion: of the backend, or a kept one of [`Delivery::Controlled`].
    #[inline(always)]
    fn next_completion(&mut self) -> Option<Cqe> {
        match &mut self.control {
            None => {
                let next = self.queue.completions().next();
                #[cfg(linux_kernel)]
                let next = next.or_else(|| self.resources.polled.as_mut()?.next());
                next
            }
            Some(control) => control.give(),
        }
    }

    /// Applies the completion `cqe` of the operation `id`.
    #[inline(always)]
    fn complete_operation(&mut self, id: OpId, cqe: &Cqe) {
        #[cfg(linux_kernel)]
        if let Some(copied) = cqe.copied() {
            if let Some(loan) = self.table.take_notice(id) {
                let (table, resources) = (&mut self.table, &mut self.resources);
                zero_copy::notified(&self.shared, table, resources, &mut self.pending, loan, copied);
            }
            return;
        }
        // Under controlled delivery, the pipe steps ran when the control took the completions. A
        // ring that does not poll its pipes first has no step.
        #[cfg(linux_kernel)]
        if self.resources.pipes_poll && self.control.is_none() {
            let (resources, stepping) = (&mut self.resources, &mut self.stepping);
            if pipe_step(cqe, &self.table, resources, &self.shared, stepping) {
                return;
            }
        }
        let Some(tag) = self.table.resources(id) else {
            return;
        };
        #[cfg(linux_kernel)]
        if let Some(half) = tag.kind.half() {
            if let Some(resource) = tag.resource {
                if let Some(owned) = self.resources.get(resource) {
                    owned.moved(half, cqe.res);
                }
            } else {
                #[cfg(movable_io)]
                self.hold(id, |held| {
                    if let Some(plain) = &held.plain {
                        plain.moved(half, cqe.res);
                    }
                });
            }
        }
        let mut event = cqe.event();
        if tag.before_table(cqe.res) && !self.read_completion(id, *tag, cqe, &mut event) {
            return;
        }
        let abandoned = match self.table.complete(id.user_data(), event) {
            Outcome::Ready => None,
            Outcome::Abandoned(ended) => Some(ended),
            _ => return,
        };
        // The slot keeps the tag until the consumer took the result. The steps below read it there:
        // each load of a field of a copy waits for the store of the whole copy.
        let kept = abandoned.as_ref().map(|ended| &ended.resources);
        let Some(tag) = kept.or_else(|| self.table.resources(id)) else {
            return;
        };
        hook!(emit(crate::hook::Event::Complete {
            operation: OperationId {
                driver: self.shared.driver,
                op: id
            }
        }));
        // A failed open or accept still owns the descriptor of a hidden success. Only the terminal
        // transition can take it. A repeated completion cannot.
        let hidden = match tag.kind {
            Kind::Accept | Kind::File(file::Op::Open { .. }) => self
                .control
                .as_ref()
                .and_then(|control| control.hidden)
                .map(|res| Cqe { res, ..*cqe }),
            _ => None,
        };
        let Some(slot) = self.shared.entries.get(id.index()) else {
            return;
        };
        slot.update(id, |held| {
            let Some(held) = held else {
                return;
            };
            let dropped = abandoned.is_some() || hidden.is_some();
            let done = hidden.as_ref().unwrap_or(cqe);
            finish(held, tag, done, dropped, &mut self.resources, self.selected.as_mut());
            if hidden.is_some()
                && let Payload::Socket(arrival) = &mut held.payload
            {
                arrival.connection = None;
            }
        });
        if let Kind::File(op) = tag.kind {
            file::ended(&mut self.resources, &mut self.pending, tag.resource);
            if op == file::Op::Sync {
                self.group.ended(id, event.result);
            }
        }
        let consumer = tag.consumer;
        match abandoned {
            Some(ended) => self.claimed(id, ended),
            None => self.give(id, consumer, event.result),
        }
    }

    /// Gives the `result` of the operation `id`, which ended, to `consumer`.
    #[inline(always)]
    fn give(&mut self, id: OpId, consumer: Consumer, result: i32) {
        let Some(slot) = self.shared.entries.get(id.index()) else {
            return;
        };
        match consumer {
            Consumer::Any => slot.publish(id, result),
            #[cfg(local_io)]
            Consumer::Home => {
                slot.publish_home(id, result);
                self.consumers.wake(id);
            }
        }
    }

    /// Reads the completion `cqe` of a running operation of a kind that does so before the table
    /// ([`Tag::before_table`]), and gives its result to `event`. Gives `false` when the operation
    /// runs on: the table does not see that completion.
    fn read_completion(&mut self, id: OpId, tag: Tag, cqe: &Cqe, event: &mut Event) -> bool {
        #[cfg(all(movable_io, linux_kernel))]
        if tag.lent() {
            self.lent(id, *event);
            return false;
        }
        // The poll of a file range ended, and its job follows. A record goes at the end of its poll.
        #[cfg(unix)]
        if tag.kind == Kind::Queued && self.table.runs(id) && self.polled(id, event) {
            return false;
        }
        let Some(slot) = self.shared.entries.get(id.index()).filter(|_| self.table.runs(id)) else {
            return true;
        };
        #[cfg(linux_kernel)]
        if tag.form.is_some() {
            if tag.kind == Kind::Queued
                && zero_copy::refused(event.result)
                && let Some(owned) = tag.resource.and_then(|resource| self.resources.get(resource))
            {
                event.result = 0;
                owned.directions.stop_zero_copy();
            }
            zero_copy::completed(&self.shared, &mut self.table, &mut self.resources, id, tag, *event);
        }
        match tag.kind {
            // The completion of an exit operation ends it when the home has the status of its
            // child.
            Kind::Exit(child) => {
                let ring_wait = self.report.route(Call::WaitChild) == Route::Ring;
                let mut ended = Some(cqe.res);
                slot.update(id, |held| {
                    if let Some(Held {
                        payload: Payload::Exit(info),
                        ..
                    }) = held
                    {
                        ended = self.children.exited(id, child, cqe.res, ring_wait, info);
                    }
                });
                match ended {
                    Some(result) => event.result = result,
                    None => return false,
                }
            }
            // A completion of a batch is one of its entries: its last one ends the batch, and the
            // result of the batch is its count.
            Kind::RecvBatch | Kind::SendBatch => {
                let buffer = cqe
                    .buffer()
                    .zip(self.selected.as_mut())
                    .and_then(|(bid, selected)| selected.take(&mut self.resources.shelf, bid));
                slot.update(id, |held| {
                    if let Some(held) = held {
                        (event.more, event.result) = udp::batch_completion(held, cqe.res, buffer);
                    }
                });
            }
            // The client left before the accept took its connection: the accept goes again after the harvest,
            // for the next client.
            #[cfg(target_os = "windows")]
            Kind::Accept => {
                let mut ticket = None;
                slot.update(id, |held| {
                    if let Some(Held {
                        payload: Payload::Socket(arrival),
                        ..
                    }) = held
                    {
                        ticket = arrival.ticket.take();
                    }
                });
                drop(ticket);
                if tag.resource.is_some() {
                    self.resources.unreserve(1);
                }
                self.following.push(id);
                return false;
            }
            // The drain of a movable send queue ([`plain::drained`]) and a movable send of each byte
            // go again with the bytes that wait, at this home, after the harvest. The last
            // completion ends the operation.
            #[cfg(movable_io)]
            Kind::Queued | Kind::SendAll if tag.resource.is_none() => {
                let mut again = false;
                slot.update(id, |held| {
                    if let Some(held) = held {
                        again = if tag.kind == Kind::Queued {
                            plain::drained(held, event.result, drop)
                        } else {
                            tcp::sent_part(held, event)
                        };
                    }
                });
                if again {
                    // At most one entry for each operation, so the capacity of the list holds it.
                    self.following.push(id);
                    return false;
                }
            }
            // A send of each byte that sent only part of its bytes goes again with the rest, after
            // the harvest. Its last completion ends it.
            Kind::SendAll => {
                let mut again = false;
                slot.update(id, |held| {
                    if let Some(held) = held {
                        again = tcp::sent_part(held, event);
                    }
                });
                if again {
                    if let Some(resource) = tag.resource
                        && self
                            .resources
                            .get(resource)
                            .is_some_and(|owned| owned.directions.send_again())
                    {
                        self.pending.push(resource);
                    }
                    return false;
                }
            }
            _ => {}
        }
        if !tag.kind.needs_pool() {
            return true;
        }
        if cqe.res == -tcp::ENOBUFS
            && let Some(selected) = &mut self.selected
        {
            #[cfg(linux_kernel)]
            let selected = match &mut self.resources.regions {
                Some(regions) if tag.group == crate::uring::REGIONS => &mut regions.buffers,
                _ => selected,
            };
            selected.grow();
        }
        // A receive that found no free buffer, or a batch whose first receive found none, waits
        // until the ring has one, with no result. A cancel ends it, and a receive whose cancel came
        // first ends with the cancel.
        if event.result == -tcp::ENOBUFS && !event.more {
            let mut cancelled = false;
            slot.update(id, |held| cancelled = held.as_ref().is_some_and(|held| held.cancelled));
            if !cancelled {
                self.resources.starve(&mut self.starved, Starved::Receive(id));
                return false;
            }
            event.result = -ECANCELED;
        }
        true
    }

    /// Applies a completion of the multishot receive of the stream `resource` to its record, with
    /// no operation slot: its buffer goes to the shelf, and the local receive that waits wakes. The
    /// operation that waits takes it after the harvest, and a full shelf ends the multishot receive
    /// there.
    #[inline(always)]
    fn complete_receive(&mut self, resource: Resource, cqe: &Cqe) {
        let more = cqe.event().more;
        // Only a receive that selects a buffer finds the kernel ring empty. A send or an accept
        // that the kernel refuses with `ENOBUFS` must not grow the ring.
        if cqe.res == -tcp::ENOBUFS
            && let Some(selected) = &mut self.selected
        {
            selected.grow();
        }
        let bid = match (cqe.buffer(), &mut self.selected) {
            (Some(bid), Some(selected)) => {
                // The kernel took the buffer of `bid` from the ring.
                selected.provided -= 1;
                Some(bid)
            }
            _ => None,
        };
        let Some((owned, shelf)) = self.resources.with_shelf(resource) else {
            // The stream ended, and its buffer goes back to its pool.
            if let Some(bid) = bid {
                self.resources.shelf.free(bid);
            }
            return;
        };
        // For a receive that needs no slot, an empty ring ends the multishot receive as a cancel does.
        let result = if cqe.res == -tcp::ENOBUFS && owned.directions.waits_with_its_buffer(&self.table) {
            -ECANCELED
        } else {
            cqe.res
        };
        if owned.directions.received(bid, result, more, shelf) {
            self.pending.push(resource);
        } else if owned.directions.starves(result, more) {
            // The receive waits on until the ring has a buffer. The home then arms the multishot
            // receive again, and a local reader wakes. A wake now would arm it on an empty ring.
            self.resources.starve(&mut self.starved, Starved::Multishot(resource));
            self.resources.in_flight -= 1;
            return;
        }
        #[cfg(local_io)]
        owned.directions.take_reader().wake();
        #[cfg(linux_kernel)]
        owned.moved(Half::Read, result);
        if !more {
            self.resources.in_flight -= 1;
        }
    }

    /// Applies the completion of the send of the record of the stream `resource`. It wakes the
    /// future, or the abandoned rule applies to it. A part of a send of each byte goes again after
    /// the harvest.
    #[inline(always)]
    fn complete_send(&mut self, resource: Resource, result: i32) {
        #[cfg(local_io)]
        if let Some(owned) = self.resources.get(resource) {
            #[cfg(linux_kernel)]
            owned.moved(Half::Write, result);
            let (needs, waiter) = owned.directions.record_sent(result);
            if needs {
                self.pending.push(resource);
            }
            if let Some(waiter) = waiter {
                waiter.wake();
                self.resources.in_flight -= 1;
            }
        }
        #[cfg(not(local_io))]
        let _none = (resource, result);
    }

    /// Applies a completion that the driver asked for itself.
    fn complete_own(&mut self, cqe: &Cqe) {
        match self.table.complete(cqe.user_data, cqe.event()) {
            // The poll of the wake descriptor ended: the next wait polls it again. When something
            // watches the descriptor, the turn clears it, and registers it again on a kernel with
            // the defect of `probe`.
            #[cfg(linux_kernel)]
            Outcome::Control(WAKE) => {
                if !cqe.event().more {
                    self.waking = false;
                    if !self.watched.get() {
                        self.shared.clear();
                    }
                }
            }
            // The timer of the children ended: the poll of each child whose time came follows.
            #[cfg(linux_kernel)]
            Outcome::Control(CHILD_TIMER) => self.children.timed(),
            // The other ones, such as the result of a cancel, change nothing.
            _ => {}
        }
    }
}

/// The step of a pipe operation on a ring that waits for readiness first
/// ([`tcp::Path::PipeAfterPoll`]): the end of its poll starts its call after the harvest
/// (`Driver::step_pipes`), and a call that found the pipe not ready polls again. The flag `called`
/// of its resources tells the two completions apart, because both have the user data of the
/// operation. Gives whether `cqe` is a step, which the caller drops: `false` for the end of its
/// operation. It runs where the driver takes a completion from the backend, so a hold of the
/// control and the table see only the end of the call.
#[cfg(linux_kernel)]
fn pipe_step(
    cqe: &Cqe,
    table: &Table<Tag>,
    resources: &mut Resources,
    shared: &Shared,
    stepping: &mut List<(OpId, Step)>,
) -> bool {
    let Some(id) = OpId::from_user_data(cqe.user_data).filter(|&id| resources.pipes_poll && table.runs(id)) else {
        return false;
    };
    let Some(Tag {
        kind: Kind::Recv | Kind::Selected | Kind::Send | Kind::SendAll | Kind::Vectored | Kind::Queued,
        resource,
        ..
    }) = table.resources(id).copied()
    else {
        return false;
    };
    // A pipe end of the driver, or with no resource, a pipe end that no driver owns.
    let owned = resource.map(|resource| {
        resources
            .get(resource)
            .is_some_and(|owned| owned.medium == Medium::Pipe)
    });
    if owned == Some(false) {
        return false;
    }
    let mut called = None;
    if let Some(slot) = shared.entries.get(id.index()) {
        slot.update(id, |held| {
            if owned.is_some() || held.as_ref().and_then(plain_pipe).is_some() {
                called = Some(held.as_mut().is_some_and(|held| core::mem::take(&mut held.called)));
            }
        });
    }
    let Some(called) = called else {
        return false;
    };
    let step = match (called, cqe.res) {
        (false, 0..) => Step::Call,
        (true, result) if result == -tcp::EAGAIN => Step::Poll,
        _ => return false,
    };
    // At most one entry for each operation, so the capacity of the list holds it.
    stepping.push((id, step));
    true
}

/// The descriptor of the operation of `held` on a pipe end that no driver owns.
#[cfg(linux_kernel)]
fn plain_pipe(held: &Held) -> Option<std::os::fd::RawFd> {
    cfg_select! {
        movable_io => plain::pipe_fd(held),
        _ => {
            let _ = held;
            None
        }
    }
}

/// The error of an operation that a cancel ended: `ECANCELED` (`include/uapi/asm-generic/errno.h`)
/// on Linux, `ECANCELED` (`sys/errno.h`) on macOS, and `ERROR_OPERATION_ABORTED` (`winerror.h`),
/// which is also `WSA_OPERATION_ABORTED`, on Windows.
#[cfg(linux_kernel)]
pub(crate) const ECANCELED: i32 = 125;
#[cfg(target_vendor = "apple")]
pub(crate) const ECANCELED: i32 = 89;
#[cfg(target_os = "windows")]
pub(crate) const ECANCELED: i32 = 995;

/// The home finishes the operation of `held` at its terminal event `cqe`, before its consumer
/// takes the result, or before the home applies the abandoned rule.
#[expect(unsafe_code, reason = "the kernel initialized the bytes that the result counts")]
fn finish(
    held: &mut Held,
    tag: &Tag,
    cqe: &Cqe,
    abandoned: bool,
    resources: &mut Resources,
    selected: Option<&mut Selected>,
) {
    let count = usize::try_from(cqe.res);
    match tag.kind {
        Kind::File(op) => file::finish(held, op, cqe.res, abandoned, resources),
        Kind::Other
        | Kind::Send
        | Kind::SendAll
        | Kind::Vectored
        | Kind::Queued
        | Kind::Shutdown
        | Kind::Close
        | Kind::SendTo
        | Kind::SendBatch
        | Kind::RecvBatch => {}
        Kind::Spawn(_) | Kind::Exit(_) => {}
        // A failed connect or bind closes its socket. The abandoned rule closes the socket of an
        // operation with no consumer.
        Kind::Connect | Kind::Bind if abandoned => {}
        Kind::Connect | Kind::Bind => match held.accepted {
            Some(socket) if cqe.res < 0 => {
                drop(resources.release(socket));
                held.accepted = None;
            }
            Some(socket) if tag.kind == Kind::Connect => {
                if let Some(owned) = resources.get(socket) {
                    Ticket::fit(owned.ticket.as_ref(), owned.fd.as_ref());
                }
            }
            // A listener gives its local address, for example the port of a bind to port 0.
            Some(socket) => {
                if let Some((address, len)) = resources
                    .get(socket)
                    .and_then(|owned| tcp::local_address(owned.fd.as_ref()?))
                    && let Some((peer, peer_len)) = held.payload.peer()
                {
                    (*peer, *peer_len) = (address, len);
                }
            }
            None => {
                if cqe.res >= 0
                    && let Payload::Socket(arrival) = &held.payload
                {
                    Ticket::fit(arrival.ticket.as_ref(), arrival.connection.as_ref());
                }
            }
        },
        Kind::Recv | Kind::RecvFrom => {
            if let (Ok(count), Some(loan)) = (count, held.loan.as_mut()) {
                // SAFETY: the receive named the capacity of the loan, and the kernel wrote `count`
                // bytes at its start, at most that capacity.
                unsafe { loan.set_filled(count) };
                // The first data of a client of a pipe gives its user.
                #[cfg(target_os = "windows")]
                if count > 0 && tag.kind == Kind::Recv {
                    ipc::first_data(resources, tag.resource);
                }
            }
        }
        Kind::Selected | Kind::RecvSelectedFrom => {
            let (Some(bid), Some(selected)) = (cqe.buffer(), selected) else {
                return;
            };
            let (buffers, shelf) = (selected, &mut resources.shelf);
            #[cfg(linux_kernel)]
            let (buffers, shelf) = if tag.group == crate::uring::REGIONS {
                let regions = resources.regions.as_mut().expect("the pool owns the submitted group");
                if cqe.flags & crate::uring::sys::IORING_CQE_F_BUF_MORE != 0 {
                    held.loan = regions.shelf.region(bid, count.unwrap_or(0)).map(WriteLoan::new);
                    return;
                }
                (&mut regions.buffers, &mut regions.shelf)
            } else {
                (buffers, shelf)
            };
            if let Some(buffer) = buffers.take(shelf, bid) {
                let mut loan = WriteLoan::new(buffer);
                // SAFETY: Linux released the entire remaining region. Every backend starts
                // at the first uninitialized byte and reports the number of bytes it wrote.
                unsafe { loan.set_filled(count.unwrap_or(0)) };
                put(&mut held.loan, Some(loan));
            }
        }
        // The accept of a pipe listener takes its instance, and the listener makes the next one.
        #[cfg(target_os = "windows")]
        Kind::Accept
            if tag
                .resource
                .and_then(|listener| resources.get(listener))
                .is_some_and(|owned| owned.medium == Medium::Pipe) =>
        {
            resources.unreserve(1);
            ipc::accepted(held, *tag, cqe.res, abandoned, resources);
        }
        // The accept of a movable pipe listener made no descriptor: its instance has its client,
        // and the stream takes that instance (`plain::connection`).
        #[cfg(all(movable_io, target_os = "windows"))]
        Kind::Accept if held.plain.as_ref().is_some_and(plain::Plain::pipe) => {}
        Kind::Accept => {
            // An accept always has its address.
            if cqe.res >= 0
                && let Payload::Socket(arrival) = &mut held.payload
            {
                // SAFETY: the kernel gave a new descriptor that nothing else owns.
                arrival.connection = Some(unsafe { owned(cqe.res) });
                Ticket::fit(arrival.ticket.as_ref(), arrival.connection.as_ref());
            }
            // The connection of a listener that no driver owns stays a plain descriptor.
            if let Some(listener) = tag.resource {
                resources.unreserve(1);
                if !abandoned {
                    resources.accept(listener, held);
                }
            }
        }
    }
}

#[cfg(unix)]
impl AsFd for Driver {
    /// The wake descriptor. It becomes readable when a completion is ready, when the kernel has
    /// deferred work for the driver, and when another thread posts a request or a wake. Turn the
    /// driver when it is readable. On epoll and kqueue, it is the epoll descriptor or the kqueue,
    /// which is readable when an event of a resource or a wake waits.
    ///
    /// On io_uring, the first call registers the descriptor with the ring, and it is readable
    /// then, so that the first turn takes the work that came before. A driver whose caller never
    /// asks for the descriptor, and waits only in [`Driver::wait`] or [`Driver::wait_until`], has
    /// no registration: the kernel signals no descriptor at a completion, and no turn reads one.
    /// When the registration fails, the next [`Driver::turn`] gives its error.
    ///
    /// A Linux kernel with the io_uring change `cd305ee3633a` and not `04fe9aeb4f3c` signals the
    /// descriptor for deferred work only one time in each registration, for example Ubuntu 26.04
    /// with `7.0.0-1016-aws`. The first use of a wake descriptor in a process finds such a kernel
    /// with a probe, and each driver then registers the descriptor again in each turn that takes a
    /// wake, so the descriptor still becomes readable for each completion and each deferred work.
    /// A kernel with no defect makes no extra system call.
    fn as_fd(&self) -> BorrowedFd<'_> {
        #[cfg(linux_kernel)]
        {
            self.use_wake();
            self.queue.readable(self.shared.wake.as_fd())
        }
        #[cfg(target_vendor = "apple")]
        return self.queue.readable();
    }
}

#[cfg(linux_kernel)]
impl Driver {
    /// The first use of the wake descriptor of a ring: the reactor of a host reads it from now on.
    /// Registers it with the ring, so that the kernel signals it at each completion, and finds
    /// whether the kernel has the defect of `probe`. Each turn clears it from now on. A wake of
    /// another thread writes the descriptor before and after this step, so the two need no order.
    fn use_wake(&self) {
        if self.watched.get() {
            return;
        }
        let Some(ring) = self.queue.as_ring() else {
            return;
        };
        match ring.register_eventfd(self.shared.wake.as_raw_fd()) {
            Ok(()) => self.rearm_wake.set(probe::defect()),
            Err(error) => self.wake_failed.set(Some(error)),
        }
        self.watched.set(true);
        // A completion that came before the registration signalled nothing. The descriptor is
        // readable now, so the host turns the driver one time and takes that work.
        self.shared.signal();
    }
}

impl Drop for Driver {
    /// Ends each future: it gives [`Ended`]. The resources of a running operation leak, because the
    /// kernel can still use them, and so do the provided buffers then. A stream leaks its socket
    /// while a job of the blocking service sends a file range on it. [`Driver::teardown`] ends the
    /// operations first.
    fn drop(&mut self) {
        // The file table holds its own reference of each file in it. The kernel ends the table
        // with the ring, after this drop, so the table ends here, and the close of each descriptor
        // then closes its file at once, as a plain descriptor does.
        #[cfg(linux_kernel)]
        if self.resources.files.take().is_some()
            && let Some(ring) = self.queue.ring()
        {
            drop(ring.unregister_files());
        }
        // The kernel uses nothing of an operation that waits for its start, so it leaks nothing.
        self.end_following();
        #[cfg(unix)]
        {
            self.end_file_waits();
            self.leak_file_sockets();
        }
        let busy = self.busy();
        #[cfg(linux_kernel)]
        let idle = self.resources.file_operations == 0 && !self.table.has_releases();
        #[cfg(linux_kernel)]
        if let Some(ring) = self.file_ring() {
            // Linux can wait for a fixed operation during removal. A release slot stays live
            // from admission through the last kernel reference, including after a failed send.
            if idle {
                drop(ring.unpin_all());
            }
        }
        for index in self.table.entries() {
            self.shared.entries[index].close();
        }
        #[cfg(local_io)]
        {
            self.consumers.end();
            for owned in &mut self.resources.slots {
                // The kernel can still read the lease of a send that runs, so it leaks.
                for waiter in owned.directions.end_records() {
                    if let home::Waiter::Waker(waker) = waiter {
                        waker.wake();
                    }
                }
            }
        }
        signal::end(&self.signals);
        // Before the leaks below: a leaked wait keeps its place in the order of the budget.
        self.end_buffer_waits();
        #[cfg(linux_kernel)]
        if let Some(regions) = self.resources.regions.take() {
            if busy {
                // The kernel may still write the suffix of a slot with live views.
                let _leaked = ManuallyDrop::new(regions);
            } else {
                drop(self.queue.release(regions.buffers.ring));
            }
        }
        if let Some(selected) = self.selected.take() {
            if busy {
                // The kernel can still write the buffers of the ring, so they leak. The buffers that
                // the streams keep go back to their pool.
                let mut shelf = mem::take(&mut self.resources.shelf);
                for owned in &mut self.resources.slots {
                    owned.directions.unshelve(&mut shelf);
                }
                let _leaked = ManuallyDrop::new((selected, shelf));
            } else {
                // A failure leaves the ring registered, and then its memory leaks.
                drop(self.queue.release(selected.ring));
            }
        }
    }
}

/// The wake pipe of a kqueue driver: its read end and its write end. Both ends close at an exec,
/// and neither blocks, so a wake or a signal handler never waits for a full pipe.
#[cfg(target_vendor = "apple")]
fn wake_pipe() -> io::Result<(fs::File, fs::File)> {
    let (read, write) = io::pipe()?;
    let (read, write) = (OwnedFd::from(read), OwnedFd::from(write));
    if !(pipe::set_nonblocking(read.as_fd(), true) && pipe::set_nonblocking(write.as_fd(), true)) {
        return Err(io::Error::last_os_error());
    }
    Ok((fs::File::from(read), fs::File::from(write)))
}

/// Pushes a cancel of `id` by its own user data, and submits once when the queue is full.
#[expect(unsafe_code, reason = "a cancel names no memory")]
fn push_cancel(ring: &mut Queue, id: OpId) -> io::Result<()> {
    // SAFETY: a cancel names no memory.
    unsafe { push_now(ring, &Sqe::cancel(id.user_data(), id.cancel_user_data())) }
}

/// Pushes `entry`, and submits once when the queue is full.
///
/// # Safety
///
/// `entry` names no memory, as a cancel or a poll does.
#[expect(unsafe_code, reason = "the caller gives an entry that names no memory")]
unsafe fn push_now(ring: &mut Queue, entry: &Sqe) -> io::Result<()> {
    // SAFETY: the entry names no memory.
    if unsafe { ring.push(*entry, || None) }.is_ok() {
        return Ok(());
    }
    ring.submit(0)?;
    // SAFETY: as above.
    unsafe { ring.push(*entry, || None) }.map_err(|_| io::ErrorKind::WouldBlock.into())
}

/// Ends the registration of the wake descriptor and makes a new one, which starts with no
/// deferred signal (`probe`).
#[cfg(linux_kernel)]
fn rearm(ring: &Ring, wake: &fs::File) -> io::Result<()> {
    ring.unregister_eventfd()?;
    ring.register_eventfd(wake.as_raw_fd())
}

/// Whether a kernel entry of a turn left work for the next turn ([`retryable`]).
fn again(entered: io::Result<u32>) -> io::Result<bool> {
    match entered {
        Ok(_) => Ok(false),
        Err(error) if retryable(&error) => Ok(true),
        Err(error) => Err(error),
    }
}

/// A failure of the kernel entry that leaves the work for the next turn: an interrupt, or a full
/// completion queue (`EAGAIN`, `EBUSY`).
fn retryable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock | io::ErrorKind::ResourceBusy
    )
}

/// Grows the Linux file descriptor table of this process to at least `slots` entries.
///
/// Call once before starting threads if many files, sockets or child pipes will open at once.
/// Linux can delay growth when threads share the table. It can round the size up and keep the
/// memory after runtime shutdown. This call reserves no descriptor and leaves the file limit unchanged.
///
/// # Errors
///
/// Returns an error if the size is too large or Linux cannot open two temporary descriptors.
#[cfg(target_os = "linux")]
#[expect(unsafe_code, reason = "F_DUPFD_CLOEXEC returns a new descriptor or an error")]
pub fn prepare_descriptors(slots: core::num::NonZeroU32) -> io::Result<()> {
    let first = i32::try_from(slots.get() - 1).map_err(|_| io::ErrorKind::InvalidInput)?;
    let source = eventfd()?;
    // SAFETY: the source stays open. This command takes an int and never replaces a live descriptor.
    let fd = unsafe { sys::fcntl(source.as_raw_fd(), sys::F_DUPFD_CLOEXEC, first) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: only this call owns the new descriptor.
    drop(unsafe { OwnedFd::from_raw_fd(fd) });
    Ok(())
}

/// A new nonblocking `eventfd`.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the C library returns a new descriptor")]
fn eventfd() -> io::Result<OwnedFd> {
    // SAFETY: the call takes no pointer.
    let fd = unsafe { sys::eventfd(0, sys::EFD_CLOEXEC | sys::EFD_NONBLOCK) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the C library returned a new descriptor that nothing else owns.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// The borrowed descriptor of `handle`.
#[cfg(unix)]
fn borrow(handle: &Handle) -> Borrowed<'_> {
    handle.as_fd()
}

/// The borrowed socket of `handle`.
#[cfg(target_os = "windows")]
fn borrow(handle: &Handle) -> Borrowed<'_> {
    std::os::windows::io::AsSocket::as_socket(handle)
}

/// The number of `handle` in a submission entry: its descriptor.
#[cfg(unix)]
fn number(handle: Borrowed<'_>) -> i32 {
    std::os::fd::AsRawFd::as_raw_fd(&handle)
}

/// The number of `handle` in a submission entry: the low 32 bits of the socket handle, its
/// significant bits, because 64-bit Windows uses 32-bit handles for interoperability. The port
/// extends the number again with its sign ([`iocp::socket`]), and the adoption of each socket
/// checks that the two agree.
#[cfg(target_os = "windows")]
#[expect(
    clippy::cast_possible_truncation,
    reason = "the adoption of each socket checks that its handle has no significant bit above the low 32"
)]
fn number(handle: Borrowed<'_>) -> i32 {
    std::os::windows::io::AsRawSocket::as_raw_socket(&handle) as i32
}

/// The descriptor that the completion of an accept gives as `number`.
///
/// # Safety
///
/// `number` is a new descriptor that nothing else owns.
#[cfg(unix)]
#[expect(unsafe_code, reason = "the caller gives a new descriptor")]
unsafe fn owned(number: i32) -> Handle {
    // SAFETY: the caller's contract.
    unsafe { OwnedFd::from_raw_fd(number) }
}

/// The socket that the completion of an accept gives as `number`.
///
/// # Safety
///
/// `number` is the number of a new socket that nothing else owns.
#[cfg(target_os = "windows")]
#[expect(unsafe_code, reason = "the caller gives a new socket")]
unsafe fn owned(number: i32) -> Handle {
    // SAFETY: the caller's contract.
    unsafe { std::os::windows::io::FromRawSocket::from_raw_socket(iocp::socket(number)) }
}
