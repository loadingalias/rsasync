//! The capability report of a driver: the backend that its caller required and the backend that
//! runs, the features that its caller required, the features that the probes of its kernel found,
//! the route of each call that depends on them, and what the driver applied.
//! [`Driver::report`](super::Driver::report) gives the current settings.

use core::fmt;

#[cfg(linux_kernel)]
use crate::uring;

/// The kernel interface that runs the operations of a driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Backend {
    /// io_uring: the kernel runs each operation and posts its completion.
    IoUring,
    /// epoll: the driver runs each socket and pipe operation as one nonblocking call on its own
    /// thread when epoll reports its descriptor ready. Each file operation runs on the blocking
    /// service ([`Route::BlockingService`]), because epoll cannot wait on regular files.
    Epoll,
    /// IOCP, on Windows: each socket operation, and each read, write, and hole punch of a file, is
    /// one overlapped call or a few in order, and its completion packet or the return of the call
    /// ends it, by the NT status of the call. Each other file operation has no overlapped form, so
    /// it runs on the blocking service ([`Route::BlockingService`]).
    Iocp,
    /// IoRing, on Windows: each read, write, and sync of a file is an entry of an I/O ring of
    /// version 3 or later, and its completion queue entry ends it ([`Route::Ring`]). Sockets and
    /// named pipes run as on [`Backend::Iocp`]. The ring has no hole punch, so a hole punch runs on
    /// the blocking service, as each other file operation does.
    IoRing,
    /// kqueue, on macOS: the driver runs each socket and pipe operation as one nonblocking call on
    /// its own thread when kqueue reports its descriptor ready, as on epoll. UDP has no segmentation
    /// offload and no coalesced receive: a send with a segment size gives
    /// `udp::SendError::NoSegmentation` with no call, and the `gro` option of a UDP socket gives
    /// `Unsupported`. A caller learns it as on each system, from the send of a `udp::Probe`.
    /// Each file operation runs on the blocking service ([`Route::BlockingService`]), as on epoll.
    Kqueue,
}

/// A feature of the kernel that the driver probes when it starts. A probe runs the
/// feature, or reads it from the kernel: the version of the kernel proves nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Feature {
    /// `IORING_OP_WAITID`: a wait for a child (Linux 6.7).
    ChildWait,
    /// `IORING_OP_FTRUNCATE`: a change of the length of a file (Linux 6.9).
    Truncate,
    /// `IORING_FEAT_RECVSEND_BUNDLE`: send and receive bundles (Linux 6.10).
    Bundles,
    /// `IORING_OP_BIND`: a bind on the ring (Linux 6.11).
    Bind,
    /// `IORING_OP_LISTEN`: a listen on the ring (Linux 6.11).
    Listen,
    /// `IOU_PBUF_RING_INC`: incremental buffer rings (Linux 6.12).
    IncrementalBufferRings,
    /// `IORING_REGISTER_SEND_MSG_RING`: a cross-ring message from a thread with no ring (Linux
    /// 6.13).
    RinglessMessages,
    /// `IORING_OP_RECV_ZC`: zero-copy receive (Linux 6.15).
    ZeroCopyReceive,
    /// A pipe that ends a read at once with no data (`FMODE_NOWAIT`, which a read with
    /// `RWF_NOWAIT` shows): the ring waits on a pipe with a poll of its own, and no kernel worker
    /// thread reads it. Linux 6.1 has none.
    PipeNowait,
    /// `IORING_ENTER_ABS_TIMER` with `IORING_REGISTER_CLOCK` (Linux 6.12): a timed wait
    /// ([`Driver::wait_until`](super::Driver::wait_until)) ends at its deadline on the clock of the
    /// deadline, also after a suspend for a clock that advances in it. With none, the wait counts
    /// the time that is left on `CLOCK_MONOTONIC`, which pauses in a suspend.
    AbsoluteTimer,
    /// Both zero-copy send opcodes with copy reports on io_uring, or TCP and UDP
    /// `SO_ZEROCOPY` on epoll. A particular socket can still refuse the option.
    ZeroCopySend,
    /// The commands of `driver::nvme` on io_uring. The entries of their ring use two times the memory,
    /// so only a driver that requires this feature has it ([`Config::require`](super::Config::require)).
    NvmeCommands,
}

/// Each feature, in the order of the bits of [`Features`].
const ALL: [Feature; 12] = [
    Feature::ChildWait,
    Feature::Truncate,
    Feature::Bundles,
    Feature::Bind,
    Feature::Listen,
    Feature::IncrementalBufferRings,
    Feature::RinglessMessages,
    Feature::ZeroCopyReceive,
    Feature::PipeNowait,
    Feature::AbsoluteTimer,
    Feature::ZeroCopySend,
    Feature::NvmeCommands,
];

impl Feature {
    const fn bit(self) -> u16 {
        1 << self as u16
    }
}

/// A set of [`Feature`] values.
#[derive(Clone, Copy, PartialEq, Eq, Default)]
pub struct Features(u16);

impl Features {
    /// The set with no feature.
    pub const NONE: Self = Self(0);

    /// This set and `feature`.
    #[must_use]
    pub const fn with(self, feature: Feature) -> Self {
        Self(self.0 | feature.bit())
    }

    /// Whether the set holds `feature`.
    #[must_use]
    pub const fn contains(self, feature: Feature) -> bool {
        self.0 & feature.bit() != 0
    }

    /// Whether the set holds no feature.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// The features of this set that `other` does not hold.
    #[must_use]
    pub const fn without(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }

    /// Each feature of the set.
    pub fn iter(self) -> impl Iterator<Item = Feature> {
        ALL.into_iter().filter(move |feature| self.contains(*feature))
    }
}

impl fmt::Debug for Features {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

#[cfg(linux_kernel)]
impl Features {
    /// The features that `probed` found.
    pub(super) fn probed(probed: uring::Features) -> Self {
        let found = [
            probed.child_wait,
            probed.truncate,
            probed.bundles,
            probed.bind,
            probed.listen,
            probed.incremental_buffer_rings,
            probed.ringless_messages,
            probed.zero_copy_receive,
            probed.pipe_nowait,
            probed.absolute_timer,
            probed.zero_copy_send,
            probed.nvme_commands,
        ];
        ALL.into_iter()
            .zip(found)
            .filter(|&(_, found)| found)
            .fold(Self::NONE, |set, (feature, _)| set.with(feature))
    }
}

/// A call of the driver whose path depends on the features of the kernel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Call {
    /// One buffer on a registered TCP socket or one addressed UDP datagram on Windows.
    #[cfg(target_os = "windows")]
    RegisteredSocket,
    /// Ordinary socket data, including batches, vectored sends and control messages.
    #[cfg(target_os = "windows")]
    Socket,
    /// [`Driver::bind`](super::Driver::bind): a bind and a listen of a TCP listener.
    Bind,
    /// `Driver::bind_udp`, on Linux: a bind of a UDP socket.
    BindUdp,
    /// [`Driver::set_file_len`](super::Driver::set_file_len): a change of the length of a file.
    SetFileLen,
    /// The exit of a `Child`: the reap of the child and its status.
    WaitChild,
    /// The receives and sends of a pipe end (`Driver::adopt_reader` and `Driver::adopt_writer`),
    /// and of the piped standard streams of a child. On no route does a receive or a send that
    /// waits hold a thread.
    PipeData,
    /// The operations on the bytes of a file: the positional and vectored reads and writes.
    FileData,
    /// [`Driver::admit_file`](super::Driver::admit_file): the send of a range of a file on a
    /// stream.
    #[cfg(unix)]
    SendFile,
    /// [`Driver::admit_record`](super::Driver::admit_record): the send of a TLS record that is not
    /// application data. [`ktls::probe`](crate::ktls::probe) tells whether the kernel has kernel TLS.
    #[cfg(ktls_io)]
    SendRecord,
    /// [`Driver::punch_hole`](super::Driver::punch_hole): a hole punch in a file.
    PunchHole,
    /// [`Driver::sync`](super::Driver::sync): the sync that makes the writes of a file durable.
    SyncFile,
    /// [`Driver::sync_directory`](super::Driver::sync_directory): the sync that makes the creates,
    /// renames, and unlinks of a directory durable.
    SyncDirectory,
    /// Each other operation of a file or a directory: open, length inspection, preallocation,
    /// rename, and unlink. On Windows, also the report of the device of a file.
    File,
}

/// How a call runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Route {
    /// Winsock Registered I/O. The driver polls the queue and arms a port notification before a wait.
    #[cfg(target_os = "windows")]
    Registered,
    /// An entry of the ring: io_uring on Linux, and the I/O ring on Windows ([`Backend::IoRing`]).
    Ring,
    /// System calls on the thread of the driver, which end at once.
    SystemCall,
    /// A job of the blocking service that [`Driver::use_blocking`](super::Driver::use_blocking)
    /// gives. With no service, the call refuses with
    /// [`Reason::Blocking`](super::Reason::Blocking).
    BlockingService,
    /// A poll of a descriptor on the ring or the poller, then one nonblocking call when the
    /// descriptor is ready: a system call on the thread of the driver, or on io_uring, an entry of
    /// the ring on a descriptor with `O_NONBLOCK`, which the kernel runs at once in the entry of
    /// that thread. On kqueue, the poll of the exit of a child is the exit event of its process
    /// (`EVFILT_PROC`).
    Poll,
    /// Overlapped calls on the completion port, on Windows: the packet of each call, or its return,
    /// ends it. The exit of a child is a wait completion packet, which associates its process
    /// handle with the port: its packet comes at the exit, and no thread waits.
    Port,
}

/// The calls that make the writes of a file durable on a backend ([`Report::durability`]). The end
/// of a write tells only that the kernel has the bytes: durable contents and durable creates,
/// renames, and unlinks are separate results.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Durability {
    /// Linux: `fdatasync` for [`SyncMode::Data`](super::SyncMode::Data) and
    /// [`SyncMode::Ordered`](super::SyncMode::Ordered), `fsync` for
    /// [`SyncMode::All`](super::SyncMode::All) and for a directory, and `RWF_DSYNC` for a
    /// [`WriteMode::DataSync`](super::WriteMode::DataSync) or
    /// [`WriteMode::Ordered`](super::WriteMode::Ordered) write: Linux has no call that only
    /// orders. The sync of a directory makes its creates, renames, and unlinks durable on each file
    /// system, as its `fsync` gives them.
    Fsync,
    /// macOS: `F_FULLFSYNC` for each durable sync and write, which also writes the cache of the
    /// device to its media, and `F_BARRIERFSYNC` for each ordered one, which only orders the
    /// writes. No path makes a plain `fsync`, which leaves the bytes in that cache. The sync of a
    /// directory runs only on APFS and HFS+, and on each other file system it gives `Unsupported`
    /// with no sync.
    FullFsync,
    /// Windows: `FlushFileBuffers` for each sync, also an ordered one, which on
    /// [`Backend::IoRing`] is a flush entry with `FILE_FLUSH_DEFAULT`, the same call in the SDK. A
    /// durable or ordered write goes through the write-through handle of its file
    /// (`FILE_FLAG_WRITE_THROUGH`). The sync of a directory is `FlushFileBuffers` of the directory,
    /// only on NTFS, and on each other file system it gives `Unsupported` with no sync.
    FlushFileBuffers,
}

/// Each call, in the order of the report.
const CALLS: &[Call] = &[
    #[cfg(target_os = "windows")]
    Call::RegisteredSocket,
    #[cfg(target_os = "windows")]
    Call::Socket,
    Call::Bind,
    Call::BindUdp,
    Call::SetFileLen,
    Call::WaitChild,
    Call::PipeData,
    Call::FileData,
    #[cfg(unix)]
    Call::SendFile,
    #[cfg(ktls_io)]
    Call::SendRecord,
    Call::PunchHole,
    Call::SyncFile,
    Call::SyncDirectory,
    Call::File,
];

/// The descriptor that the operations of a resource name ([`Config::files`](super::Config::files)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Files {
    /// The descriptor of the resource: the kernel takes a reference of the file for each
    /// operation.
    #[default]
    Plain,
    /// A place of a file table that the ring registers at its start, one for each resource slot:
    /// the kernel takes no reference of the file for an operation. Only io_uring has the table.
    /// The ring uses it only where a probe at its start finds that the kernel frees the file of a
    /// place when the place empties, also while other operations of the table run, so that a
    /// close closes its file at once. Linux 6.1 does not, and the driver then names the plain
    /// descriptors. File data, sync, space and length changes can use the table. Path operations,
    /// blocking jobs, movable resources and failed registrations keep their plain descriptors.
    Registered,
}

/// How the driver submits selected receives and TCP accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Shot {
    /// One submission per operation. This is the default for UDP and TCP accepts.
    Single,
    /// A single submission can produce several results. See [`Config::accepts`](super::Config::accepts)
    /// and [`Config::datagram_receives`](super::Config::datagram_receives) for TCP accepts and UDP.
    /// On io_uring, the first selected receive on a stream arms it, and it stays
    /// armed in the read direction of the stream. The kernel takes a provided buffer for each
    /// arrival of bytes, and each filled buffer goes to the receive that waits, or stays in the
    /// direction for the next receive, in order. So a receive in steady state submits nothing, and
    /// a dropped receive loses no byte. A direction that keeps [`KEPT_BUFFERS`](super::KEPT_BUFFERS)
    /// buffers ends its multishot receive, and the next receive that finds none arms it again. A
    /// pipe, a receive into the caller's buffer that finds no armed receive, and each other backend
    /// use one submission for each receive. This is the stream default. On the thread-per-core TCP cell it
    /// uses less CPU for each request than [`Shot::Single`].
    #[default]
    Multi,
}

/// A snapshot of the driver. Its `Debug` form also gives the route of each call, the durability
/// calls, and the helper threads.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Report {
    requested: Option<Backend>,
    backend: Backend,
    fallback: Option<i32>,
    required: Features,
    probed: Features,
    rearms_wake: bool,
    pub(super) files: Files,
    pub(super) receives: Shot,
    pub(super) datagram_receives: Shot,
    pub(super) accepts: Shot,
    incremental_streams: bool,
    pub(super) helper_threads: u32,
    #[cfg(target_os = "windows")]
    pub(super) registered: bool,
}

impl Report {
    pub(super) const fn new(selection: Selection, required: Features, probed: Features) -> Self {
        Self {
            requested: selection.requested,
            backend: selection.backend,
            fallback: selection.fallback,
            required,
            probed,
            rearms_wake: false,
            files: Files::Plain,
            receives: Shot::Single,
            datagram_receives: Shot::Single,
            accepts: Shot::Single,
            incremental_streams: false,
            helper_threads: 0,
            #[cfg(target_os = "windows")]
            registered: false,
        }
    }

    /// Only a requested receive can take a stream region. This bounds the number of pending results.
    #[cfg(linux_kernel)]
    pub(super) const fn with_stream_regions(self) -> Self {
        Self {
            receives: Shot::Single,
            incremental_streams: true,
            ..self
        }
    }

    /// Whether local stream receives use a separate incremental buffer ring.
    #[must_use]
    pub const fn incremental_streams(&self) -> bool {
        self.incremental_streams
    }

    /// The TCP accept mode. [`Shot::Multi`] drains a burst only when the kernel signals a backlog.
    #[must_use]
    pub const fn accepts(&self) -> Shot {
        self.accepts
    }

    /// The selected UDP receive mode for driver and local sockets. Movable sockets use single receives.
    #[must_use]
    pub const fn datagram_receives(&self) -> Shot {
        self.datagram_receives
    }

    /// How the driver submits selected stream receives. Incremental buffers use [`Shot::Single`].
    #[must_use]
    pub const fn receives(&self) -> Shot {
        self.receives
    }

    /// The descriptors that the operations of the resources name: [`Files::Registered`] when the
    /// caller asked for it and the ring registered its table, and else [`Files::Plain`].
    #[must_use]
    pub const fn files(&self) -> Files {
        self.files
    }

    /// The backend that the caller required with [`Config::backend`](super::Config::backend), or
    /// `None` for the permissive selection: on Linux io_uring, and epoll when the kernel refuses
    /// io_uring; on Windows IoRing for files where its probe passes, and IOCP else.
    #[must_use]
    pub const fn requested(&self) -> Option<Backend> {
        self.requested
    }

    /// The backend that runs the operations of the driver.
    #[must_use]
    pub const fn backend(&self) -> Backend {
        self.backend
    }

    /// The error number with which the kernel refused to create a ring (`EPERM` or `ENOSYS`), when
    /// the permissive selection runs epoll for that reason. `EPERM` comes, for example, from the
    /// default seccomp profile of a container or from `kernel.io_uring_disabled`.
    ///
    /// On Windows, the error of the step of the IoRing probe that refused the ring, when the
    /// permissive selection runs IOCP for files for that reason. It is an `HRESULT`: a Win32
    /// error is in its `HRESULT_FROM_WIN32` form, for example `0x8007007F` for a function that the
    /// system does not have, and an NT status is in its `HRESULT_FROM_NT` form. An I/O ring of a
    /// version before 3 gives `IORING_E_VERSION_NOT_SUPPORTED` (`0x80460003`), and a ring with no
    /// read, write, flush, or cancel gives `0x80070032` (`ERROR_NOT_SUPPORTED`).
    #[must_use]
    pub const fn fallback(&self) -> Option<i32> {
        self.fallback
    }

    /// The features that the caller required with [`Config::require`](super::Config::require).
    /// The driver has each of them: a kernel with no such feature refuses the driver.
    #[must_use]
    pub const fn required(&self) -> Features {
        self.required
    }

    /// The features that the probes of the kernel found.
    #[must_use]
    pub const fn probed(&self) -> Features {
        self.probed
    }

    /// The route of `call` on this kernel and backend.
    #[must_use]
    pub const fn route(&self, call: Call) -> Route {
        let uring = matches!(self.backend, Backend::IoUring);
        let ring = match call {
            #[cfg(target_os = "windows")]
            Call::RegisteredSocket | Call::Socket => false,
            Call::Bind => self.probed.contains(Feature::Bind) && self.probed.contains(Feature::Listen),
            Call::BindUdp => self.probed.contains(Feature::Bind),
            Call::SetFileLen => self.probed.contains(Feature::Truncate),
            Call::WaitChild => self.probed.contains(Feature::ChildWait),
            Call::PipeData => self.probed.contains(Feature::PipeNowait),
            Call::FileData | Call::SyncFile => uring || matches!(self.backend, Backend::IoRing),
            // A ring has no entry that sends a file on a socket.
            #[cfg(unix)]
            Call::SendFile => false,
            // The type of a record goes with a call after a poll, on each backend.
            #[cfg(ktls_io)]
            Call::SendRecord => false,
            Call::PunchHole | Call::SyncDirectory | Call::File => uring,
        };
        match (ring, call) {
            #[cfg(target_os = "windows")]
            (false, Call::RegisteredSocket) if self.registered => Route::Registered,
            #[cfg(target_os = "windows")]
            (false, Call::Socket | Call::RegisteredSocket) => Route::Port,
            (true, _) => Route::Ring,
            #[cfg(unix)]
            (false, Call::SendFile) => Route::BlockingService,
            #[cfg(ktls_io)]
            (false, Call::SendRecord) => Route::Poll,
            (false, Call::FileData | Call::PunchHole) if matches!(self.backend, Backend::Iocp) => Route::Port,
            (false, Call::WaitChild | Call::PipeData) if matches!(self.backend, Backend::Iocp | Backend::IoRing) => {
                Route::Port
            }
            (false, Call::Bind | Call::BindUdp) => Route::SystemCall,
            (
                false,
                Call::SetFileLen | Call::FileData | Call::PunchHole | Call::SyncFile | Call::SyncDirectory | Call::File,
            ) => Route::BlockingService,
            (false, Call::WaitChild | Call::PipeData) => Route::Poll,
        }
    }

    /// The calls that make the writes of a file durable on this backend.
    #[must_use]
    pub const fn durability(&self) -> Durability {
        match self.backend {
            Backend::IoUring | Backend::Epoll => Durability::Fsync,
            Backend::Kqueue => Durability::FullFsync,
            Backend::Iocp | Backend::IoRing => Durability::FlushFileBuffers,
        }
    }

    /// The threads that the driver started: none, or on Linux the kernel thread of
    /// `FileWait::PolledOn`, unless a runtime started it for its workers. A call on
    /// [`Route::BlockingService`] runs on a thread of the service that
    /// [`Driver::use_blocking`](super::Driver::use_blocking) gives, which the caller owns.
    #[must_use]
    pub const fn helper_threads(&self) -> u32 {
        self.helper_threads
    }

    /// Whether the driver registers its wake descriptor again in each turn that takes a wake. It
    /// does so on a kernel whose registered event descriptor signals deferred work one time. It
    /// also does so when a deferred signal came late during the probe of the kernel (see the
    /// `AsFd` form of the driver on Linux). Before the first use of the wake descriptor, the
    /// driver has no registration, and this gives `false`.
    #[must_use]
    pub const fn rearms_wake(&self) -> bool {
        self.rearms_wake
    }

    /// The report with what the first use of the wake descriptor found.
    #[cfg(linux_kernel)]
    pub(super) const fn with_rearms_wake(self, rearms_wake: bool) -> Self {
        Self { rearms_wake, ..self }
    }
}

impl fmt::Debug for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        /// The route of each call, as a map.
        struct Routes<'a>(&'a Report);

        impl fmt::Debug for Routes<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_map()
                    .entries(CALLS.iter().map(|&call| (call, self.0.route(call))))
                    .finish()
            }
        }

        f.debug_struct("Report")
            .field("requested", &self.requested)
            .field("backend", &self.backend)
            .field("fallback", &self.fallback)
            .field("required", &self.required)
            .field("probed", &self.probed)
            .field("routes", &Routes(self))
            .field("durability", &self.durability())
            .field("helper_threads", &self.helper_threads())
            .field("rearms_wake", &self.rearms_wake)
            .field("files", &self.files)
            .field("receives", &self.receives)
            .field("incremental_streams", &self.incremental_streams)
            .field("datagram_receives", &self.datagram_receives)
            .field("accepts", &self.accepts)
            .finish()
    }
}

/// The backend selection of [`Driver::new`](super::Driver::new): what the caller required, what
/// runs, and the refusal of io_uring that made the permissive selection run epoll.
#[derive(Debug, Clone, Copy)]
pub(super) struct Selection {
    pub(super) requested: Option<Backend>,
    pub(super) backend: Backend,
    pub(super) fallback: Option<i32>,
}
