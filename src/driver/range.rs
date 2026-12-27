//! The parts of a send queue that go alone, between its regions: the ranges of files, and with the
//! feature `ktls`, the records of kernel TLS with their content type. On Linux, the kernel sends the
//! bytes of a file, and the process copies none of them.
//!
//! A part stands in the queue in stream order. It goes in steps, as the send of the queue that runs.
//! Each step polls the socket for room first. One call on the thread of the driver then sends a
//! record ([`super::ktls`]), and one job of the blocking service sends the next bytes of a file,
//! because a read of a cold file blocks its thread. The socket does not block, so a slow peer holds
//! no thread and no job slot.
//!
//! The job makes one `sendfile` on Linux. On macOS it reads the file and sends what it read
//! ([`poller::send_file`]).
//!
//! No step can fail for the memory of its job: the queue pays for one job at its first part, and the
//! steps wait for a job slot in the order of the service. One driver runs at most [`JOBS_MAX`]
//! of these jobs at one time, so the ranges of many streams leave the service to its other jobs.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::sync::Arc;
use core::alloc::AllocError;
use core::fmt;
use core::ops::Range;
use core::pin::Pin;
use core::task::{Context, Poll, ready};
use std::os::fd::{AsFd, BorrowedFd, OwnedFd, RawFd};

#[cfg(target_vendor = "apple")]
use super::poller::send_file;
use super::tcp::{EAGAIN, SendLimits};
use super::{Driver, ECANCELED, OpId};
use crate::blocking::{Job, Reservation, Submitter, Waiter};
#[cfg(ktls_io)]
use crate::buffer::{Buffer as _, Lease};
use crate::capacity::{Acquirer, Permit};
#[cfg(ktls_io)]
use crate::ktls::ContentType;
use crate::memory::{self, room, try_box};
use crate::table::Event;
use crate::uring::{Cqe, Sqe};

/// The most jobs of file ranges that one driver runs at one time. The default blocking service has
/// 64 job slots, which the drivers of a runtime share with each other job.
const JOBS_MAX: usize = 4;

/// The most bytes of one step. A step holds a thread of the service while it reads them, and a
/// socket takes fewer in almost each call.
const STEP_BYTES_MAX: u32 = 4 << 20;

/// `EIO`, for a step that the blocking service cannot run.
const EIO: i32 = 5;
/// `EINTR`: a signal ended the call before its first byte.
const EINTR: i32 = 4;
/// `ENODATA`, for a file that ends before the range.
#[cfg(linux_kernel)]
const ENODATA: i32 = 61;
#[cfg(target_vendor = "apple")]
const ENODATA: i32 = 96;

/// A range of the bytes of a file, for the send queue of a stream ([`Driver::admit_file`]). On Linux,
/// the kernel sends the bytes from the file, so the process copies none of them.
///
/// Make it from a file of the driver with [`Driver::file_range`], and from each other descriptor
/// with [`FileRange::new`]. Many streams can send one file: share one `Arc<std::fs::File>`.
///
/// The range keeps the descriptor open until its last byte went, also after the close of the file.
/// It does not use or change the position of the file. A write to the file can change the bytes
/// that go until the peer has them, so do not change the file before then.
///
/// ```
/// use std::sync::Arc;
///
/// use rsasync::driver::FileRange;
///
/// # let path = std::env::temp_dir().join(format!("rsasync-range-{}", std::process::id()));
/// # std::fs::write(&path, b"hello")?;
/// let file = Arc::new(std::fs::File::open(&path)?);
/// let len = file.metadata()?.len();
/// let whole = FileRange::new(Arc::clone(&file), 0..len);
/// let head = FileRange::new(file, 0..len.min(1024));
/// # drop((whole, head));
/// # std::fs::remove_file(&path)?;
/// # Ok::<(), std::io::Error>(())
/// ```
#[derive(Clone)]
pub struct FileRange {
    file: RangeFile,
    offset: u64,
    len: u64,
}

/// The shared descriptor of a [`FileRange`].
#[derive(Clone)]
pub(crate) enum RangeFile {
    Caller(Arc<dyn AsFd + Send + Sync>),
    Local(memory::Arc<OwnedFd>),
    #[cfg(movable_io)]
    Movable(super::plain::PlainFd),
}

impl AsFd for RangeFile {
    fn as_fd(&self) -> BorrowedFd<'_> {
        match self {
            Self::Caller(file) => file.as_fd(),
            Self::Local(file) => file.as_fd(),
            #[cfg(movable_io)]
            Self::Movable(file) => file.as_fd(),
        }
    }
}

impl FileRange {
    /// The bytes of `file` from the start of `range` to its end, which it does not include. A range
    /// whose end is not after its start has no byte.
    ///
    /// The descriptor must be a regular file with no direct I/O. The kernel refuses each other one
    /// when the range goes, and that error fails the write direction of the stream.
    #[must_use]
    pub fn new(file: Arc<impl AsFd + Send + Sync + 'static>, range: Range<u64>) -> Self {
        Self::of(RangeFile::Caller(file), range)
    }

    pub(crate) const fn of(file: RangeFile, range: Range<u64>) -> Self {
        Self {
            file,
            offset: range.start,
            len: range.end.saturating_sub(range.start),
        }
    }

    /// Takes away the first `sent` bytes, which went.
    const fn advance(&mut self, sent: u64) {
        self.offset += sent;
        self.len -= sent;
    }
}

impl fmt::Debug for FileRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileRange")
            .field("file", &self.file.as_fd())
            .field("offset", &self.offset)
            .field("len", &self.len)
            .finish()
    }
}

/// The bytes of a send queue that go alone, and did not go.
#[derive(Debug)]
pub(super) enum Part {
    /// The bytes of a file.
    File(FileRange),
    /// The bytes of a record of kernel TLS with its content type ([`Driver::admit_record`]).
    #[cfg(ktls_io)]
    Record(ContentType, Lease),
}

impl Part {
    /// The number of the bytes.
    pub(super) fn len(&self) -> u64 {
        match self {
            Self::File(range) => range.len,
            #[cfg(ktls_io)]
            Self::Record(_, lease) => lease.initialized() as u64,
        }
    }

    /// The range of a file, or `None` for a record.
    const fn file(&self) -> Option<&FileRange> {
        match self {
            Self::File(range) => Some(range),
            #[cfg(ktls_io)]
            Self::Record(..) => None,
        }
    }

    /// The lease of a record, or `None` for a file range.
    #[cfg(ktls_io)]
    pub(super) fn into_lease(self) -> Option<Lease> {
        match self {
            Self::Record(_, lease) => Some(lease),
            Self::File(_) => None,
        }
    }

    /// The number of the bytes that stay in a file, so they use no memory.
    pub(super) fn in_file(&self) -> u64 {
        self.file().map_or(0, |range| range.len)
    }

    /// The file range that a refusal gives back.
    pub(super) fn into_range(self) -> Option<FileRange> {
        match self {
            Self::File(range) => Some(range),
            #[cfg(ktls_io)]
            Self::Record(..) => None,
        }
    }
}

/// The parts of a send queue that wait. The regions of the queue wait beside them, so each part has
/// the offset of its next byte in the bytes of the queue, which gives the order.
#[derive(Debug, Default)]
pub(super) struct Parts {
    parts: VecDeque<(u64, Part)>,
    /// The memory of the list and of the job of one step, from the first part of the queue.
    charge: Option<Permit>,
}

impl Parts {
    /// The memory of the parts of a queue of `limits`, which its charge counts.
    pub(super) const fn size(limits: SendLimits) -> usize {
        limits.regions.get() as usize * size_of::<(u64, Part)>() + Reservation::<SendFile>::SIZE
    }

    /// The list of a queue of `limits`, with the memory that `charge` holds. `None` when the
    /// allocator refuses.
    pub(super) fn new(limits: SendLimits, charge: Permit) -> Option<Self> {
        Some(Self {
            parts: room(usize::from(limits.regions.get())).ok()?.into(),
            charge: Some(charge),
        })
    }

    /// Whether the queue has its memory for parts.
    pub(super) const fn made(&self) -> bool {
        self.charge.is_some()
    }

    pub(super) fn len(&self) -> usize {
        self.parts.len()
    }

    /// The bytes that go before the first part that waits, in a queue whose first `accepted` bytes
    /// went: 0 when that part is next, and `None` when no part waits.
    pub(super) fn ahead(&self, accepted: u64) -> Option<u64> {
        self.parts.front().map(|(at, _)| at - accepted)
    }

    /// Adds `part`, whose first byte has the offset `at` in the bytes of the queue, after the
    /// others.
    pub(super) fn push(&mut self, at: u64, part: Part) {
        // The limit of the queue counts each part, and it is the capacity of the list.
        self.parts.push_back((at, part));
    }

    /// Takes the first part for its next step.
    pub(super) fn take_first(&mut self) -> Option<Part> {
        self.parts.pop_front().map(|(_, part)| part)
    }

    /// Puts back the first part after a step. The offset of its next byte is `at`.
    pub(super) fn put_back(&mut self, at: u64, part: Part) {
        self.parts.push_front((at, part));
    }
}

/// The step of a part in the send that runs, in the resources of that operation.
#[derive(Debug)]
pub(crate) struct PartSend {
    part: Part,
    /// The number of the socket that the poll of the step names, for its job.
    socket: RawFd,
    /// The waiter of the job of the step of a file. `None` until the poll of the step ended and the
    /// job started.
    job: Option<Waiter<i32>>,
}

impl PartSend {
    /// The next step of `part`, before its poll.
    pub(super) const fn new(part: Part) -> Self {
        Self {
            part,
            socket: -1,
            job: None,
        }
    }

    /// The part of a step that did not start.
    #[cfg(movable_io)]
    pub(super) fn into_part(self) -> Part {
        self.part
    }

    /// The poll of the step for room in `socket`.
    pub(super) fn poll(&mut self, socket: RawFd) -> Sqe {
        self.socket = socket;
        Sqe::poll_writable(socket)
    }

    /// Ends a step that sent `sent` bytes. Gives the number of them that a file held, and the rest of
    /// the part, or `None` when each byte went.
    pub(super) fn sent(mut self, sent: usize) -> (u64, Option<Part>) {
        let in_file = self.part.in_file();
        match &mut self.part {
            Part::File(range) => range.advance(sent as u64),
            #[cfg(ktls_io)]
            Part::Record(_, lease) => lease.narrow(sent..).expect("the kernel took bytes of the record"),
        }
        (
            in_file - self.part.in_file(),
            (self.part.len() > 0).then_some(self.part),
        )
    }

    /// Starts the job of the step of a file on `service`, when it has none, and looks at it. Gives the
    /// result of the job, or `None` while it runs. `Pending` tells that it waits for a job slot in the
    /// order of `slots`.
    fn run(&mut self, service: &Submitter, slots: Pin<&mut Acquirer>, cx: &mut Context<'_>) -> Poll<Option<i32>> {
        if self.job.is_none()
            && let Some(range) = self.part.file()
        {
            // One slot is never above the bound of the service.
            let mut slot = ready!(slots.poll_acquire(cx, 1)).expect("a service has a job slot");
            // The queue holds the charge of the job, so the job brings none.
            let paid = slot.split(0).expect("a permit gives no unit");
            let job = SendFile {
                socket: self.socket,
                range: range.clone(),
            };
            self.job = service.reserve_in(slot, paid).ok().map(|place| place.send(job));
        }
        // The service stopped, or the allocator refused the job.
        let Some(job) = &mut self.job else {
            return Poll::Ready(Some(-EIO));
        };
        Poll::Ready(match job.poll(cx) {
            Poll::Ready(result) => Some(result.unwrap_or(-EIO)),
            Poll::Pending => None,
        })
    }
}

/// The steps of file ranges at one home whose socket has room.
#[derive(Debug)]
pub(super) struct Sends {
    /// The steps in the order of the ends of their polls: at most one for each operation. The first
    /// `started` steps have a job.
    ready: VecDeque<OpId>,
    started: usize,
    /// The place of the driver in the order of the job slots of its service. Its memory comes with
    /// the driver, so [`Driver::use_blocking`] allocates nothing.
    slots: Pin<Box<Option<Acquirer>>>,
}

impl Sends {
    /// No step, with room for `operations` of them.
    pub(super) fn new(operations: usize) -> Result<Self, AllocError> {
        Ok(Self {
            ready: room(operations)?.into(),
            started: 0,
            slots: Box::into_pin(try_box(None)?),
        })
    }

    /// The next jobs run on `service`.
    pub(super) fn use_service(&mut self, service: &Submitter) {
        self.slots.as_mut().set(Some(service.slot()));
    }
}

impl Driver {
    /// Reads the `event` of the send `id` of a send queue. After the end of its poll, the step of a
    /// file waits here for its job, and this gives `true`. The step of a record sends its next bytes
    /// here, and their count is the result. A cancel that came first ends the step.
    pub(super) fn polled(&mut self, id: OpId, event: &mut Event) -> bool {
        let mut waits = false;
        self.hold(id, |held| {
            let Some(send) = held.payload.part().filter(|send| send.job.is_none()) else {
                return;
            };
            if held.cancelled {
                event.result = -ECANCELED;
            } else if event.result >= 0 {
                waits = send.part.file().is_some();
                #[cfg(ktls_io)]
                if let Part::Record(content_type, lease) = &send.part {
                    let socket = self
                        .table
                        .resources(id)
                        .and_then(|tag| self.resources.borrow(tag.resource?));
                    #[cfg(movable_io)]
                    let socket = socket.or_else(|| held.plain.as_ref().map(super::plain::Plain::socket));
                    event.result = super::ktls::send(socket.expect("a send has its socket"), *content_type, lease);
                }
            }
        });
        if waits {
            self.file_sends.ready.push_back(id);
        }
        waits
    }

    /// Goes on with the file ranges whose socket has room: starts their jobs, and ends the step of
    /// each job that ended. Each turn calls it, so the look at the list is inline.
    #[inline(always)]
    pub(super) fn send_files(&mut self) {
        if !self.file_sends.ready.is_empty() {
            self.send_each_file();
        }
    }

    /// The work of [`send_files`](Self::send_files) for a list with a step.
    #[inline(never)]
    fn send_each_file(&mut self) {
        let waker = self.waker.clone();
        let mut cx = Context::from_waker(&waker);
        let mut index = 0;
        while index < JOBS_MAX
            && let Some(&id) = self.file_sends.ready.get(index)
        {
            // A driver with no service admits no file range.
            let mut step = Poll::Ready(Some(-EIO));
            if let Some(slot) = self.shared.entries.get(id.index() as usize)
                && let Some(service) = &self.blocking
                && let Some(slots) = self.file_sends.slots.as_mut().as_pin_mut()
            {
                slot.update(id, |held| {
                    if let Some(send) = held.as_mut().and_then(|held| held.payload.part()) {
                        step = send.run(service, slots, &mut cx);
                    }
                });
            }
            match step {
                // Each later step waits behind this one for its job slot.
                Poll::Pending => return,
                Poll::Ready(None) => {
                    index += 1;
                    self.file_sends.started = self.file_sends.started.max(index);
                }
                Poll::Ready(Some(result)) => {
                    self.file_sends.ready.remove(index);
                    if index < self.file_sends.started {
                        self.file_sends.started -= 1;
                    }
                    let end = Cqe {
                        user_data: id.user_data(),
                        res: result,
                        flags: 0,
                    };
                    self.complete_operation(id, &end);
                }
            }
        }
    }

    /// Takes the send `id` out of the steps that wait for their job, for its cancel. Gives whether
    /// it waited there. A job that runs ends its step itself.
    pub(super) fn unsend(&mut self, id: OpId) -> bool {
        let Sends { ready, started, slots } = &mut self.file_sends;
        let Some(index) = ready.iter().rposition(|&waiting| waiting == id) else {
            return false;
        };
        if index < *started {
            return false;
        }
        ready.remove(index);
        if ready.len() == *started
            && let Some(slots) = slots.as_mut().as_pin_mut()
        {
            slots.stop();
        }
        true
    }

    /// Ends each send that waits for its job, before a teardown or a drop.
    pub(super) fn end_file_waits(&mut self) {
        while let Some(&id) = self.file_sends.ready.back()
            && self.unsend(id)
        {
            self.complete_now(id, -ECANCELED);
        }
    }

    /// Leaks the socket of each stream of the driver whose job still uses its number. The driver
    /// drops, so nothing waits for the end of that job. A movable socket leaks with the resources
    /// of its operation.
    pub(super) fn leak_file_sockets(&mut self) {
        for &id in &self.file_sends.ready {
            if let Some(resource) = self.table.resources(id).and_then(|tag| tag.resource)
                && let Some(owned) = self.resources.get(resource)
            {
                let _leaked = core::mem::ManuallyDrop::new(owned.fd.take());
            }
        }
    }
}

/// The job of one step of a file.
struct SendFile {
    /// The number of the socket of the stream. The home keeps that socket open until it takes the
    /// result of this job: a close waits for the step, and a drop of the driver leaks the socket.
    socket: RawFd,
    range: FileRange,
}

impl Job for SendFile {
    type Output = i32;

    /// Gives the number of bytes that the socket took, which is 0 when it has no room, or the
    /// negated `errno`.
    #[expect(unsafe_code, reason = "the socket is open while a job has its number")]
    fn run(self) -> i32 {
        // The kernel names no byte of a file above this offset, so the file ends before the range.
        let Ok(offset) = i64::try_from(self.range.offset) else {
            return -ENODATA;
        };
        let len = u32::try_from(self.range.len).map_or(STEP_BYTES_MAX, |len| len.min(STEP_BYTES_MAX));
        // SAFETY: the home keeps the socket open until this job ended.
        let socket = unsafe { BorrowedFd::borrow_raw(self.socket) };
        #[cfg(replay_io)]
        let send_file = if crate::sync::replaying() { send_copy } else { send_file };
        match send_file(socket, self.range.file.as_fd(), offset, len) {
            Ok(0) => -ENODATA,
            Ok(sent) => sent,
            Err(EAGAIN | EINTR) => 0,
            Err(errno) => -errno,
        }
    }
}

/// As [`send_file`], for a socket in the memory of a replay, which takes its bytes from a buffer.
#[cfg(replay_io)]
fn send_copy(socket: BorrowedFd<'_>, file: BorrowedFd<'_>, offset: i64, len: u32) -> Result<i32, i32> {
    use std::os::fd::AsRawFd as _;

    let mut bytes = [0; 4096];
    let len = len.min(4096);
    let read = Sqe::read(file.as_raw_fd(), bytes.as_mut_ptr(), len).at(offset.cast_unsigned());
    match super::poller::run_file(&read) {
        0 => Ok(0),
        read => match u32::try_from(read) {
            Ok(read) => super::poller::call(&Sqe::send(socket.as_raw_fd(), bytes.as_ptr(), read), None),
            Err(_) => Err(-read),
        },
    }
}

/// Sends at most `len` bytes of `file` from `offset` on `socket` with one call. Gives the count of
/// the bytes that went, which is 0 at the end of the file, or the error of the call.
///
/// `sendfile` has no form of `MSG_NOSIGNAL`. A socket whose peer closed raises `SIGPIPE` for the
/// calling thread, also after a part of the bytes went, and its default action ends the process. So
/// the thread blocks that signal for the call and takes it. A thread that blocks it already keeps
/// its mask. The mask does not stay, because a child process that a later job spawns inherits it.
#[cfg(linux_kernel)]
#[expect(
    unsafe_code,
    reason = "each call uses only the values of this function and two open descriptors"
)]
fn send_file(socket: BorrowedFd<'_>, file: BorrowedFd<'_>, mut offset: i64, len: u32) -> Result<i32, i32> {
    use core::ptr;
    use std::os::fd::AsRawFd as _;

    use super::sys;

    let mut pipe = [0; 16];
    pipe[0] = 1 << (sys::SIGPIPE - 1);
    let mut mask: sys::SignalSet = [0; 16];
    // SAFETY: the call reads one set and writes the other.
    unsafe { sys::pthread_sigmask(sys::SIG_BLOCK, &raw const pipe, &raw mut mask) };
    // SAFETY: the call writes `offset`.
    let sent = unsafe { sys::sendfile(socket.as_raw_fd(), file.as_raw_fd(), &raw mut offset, len as usize) };
    let sent = super::poller::counted(sent);
    if mask[0] & pipe[0] == 0 {
        let no_time = [0_i64; 2];
        // SAFETY: the calls read the sets and the time.
        unsafe {
            sys::syscall(
                sys::SYS_RT_SIGTIMEDWAIT,
                &raw const pipe,
                ptr::null_mut::<core::ffi::c_void>(),
                &raw const no_time,
                size_of::<u64>(),
            );
            sys::pthread_sigmask(sys::SIG_SETMASK, &raw const mask, ptr::null_mut());
        }
    }
    sent
}

// Two attributes, so that Clippy sees the test module (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(not(loom))]
pub(super) mod tests;
