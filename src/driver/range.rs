//! The ranges of files in the send queue of a stream. On Linux, the kernel sends the bytes of the
//! file, and the process copies none of them.
//!
//! A range stands in the queue in stream order, between its regions. It goes in steps, as the send
//! of the queue that runs. Each step polls the socket for room, and then one job of the blocking
//! service sends the next bytes, because a read of a cold file blocks its thread. The socket does
//! not block, so a slow peer holds no thread and no job slot.
//!
//! The job makes one `sendfile` on Linux. On macOS it reads the file and sends what it read
//! ([`poller::send_file`]).
//!
//! No step can fail for the memory of its job: the queue pays for one job at its first range, and
//! the steps wait for a job slot in the order of the service. One driver runs at most [`JOBS_MAX`]
//! of these jobs at one time, so the ranges of many streams leave the service to its other jobs.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::sync::Arc;
use core::alloc::AllocError;
use core::fmt;
use core::ops::Range;
use core::pin::Pin;
use core::task::{Context, Poll, ready};
use std::os::fd::{AsFd, BorrowedFd, RawFd};

#[cfg(target_vendor = "apple")]
use super::poller::send_file;
use super::tcp::{EAGAIN, SendLimits};
use super::{Driver, ECANCELED, OpId};
use crate::blocking::{Job, Reservation, Submitter, Waiter};
use crate::capacity::{Acquirer, Permit};
use crate::memory::room;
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
    file: Arc<dyn AsFd + Send + Sync>,
    offset: u64,
    len: u64,
}

impl FileRange {
    /// The bytes of `file` from the start of `range` to its end, which it does not include. A range
    /// whose end is not after its start has no byte.
    ///
    /// The descriptor must be a regular file with no direct I/O. The kernel refuses each other one
    /// when the range goes, and that error fails the write direction of the stream.
    #[must_use]
    pub fn new(file: Arc<impl AsFd + Send + Sync + 'static>, range: Range<u64>) -> Self {
        Self {
            file,
            offset: range.start,
            len: range.end.saturating_sub(range.start),
        }
    }

    /// The number of the bytes that did not go.
    pub(super) const fn len(&self) -> u64 {
        self.len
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

/// The file ranges of a send queue that wait. The regions of the queue wait beside them, so each
/// range has the offset of its next byte in the bytes of the queue, which gives the order.
#[derive(Debug, Default)]
pub(super) struct Ranges {
    parts: VecDeque<(u64, FileRange)>,
    /// The memory of the list and of the job of one step, from the first range of the queue.
    charge: Option<Permit>,
}

impl Ranges {
    /// The memory of the ranges of a queue of `limits`, which its charge counts.
    pub(super) const fn size(limits: SendLimits) -> usize {
        limits.regions.get() as usize * size_of::<(u64, FileRange)>() + Reservation::<SendFile>::SIZE
    }

    /// The list of a queue of `limits`, with the memory that `charge` holds. `None` when the
    /// allocator refuses.
    pub(super) fn new(limits: SendLimits, charge: Permit) -> Option<Self> {
        Some(Self {
            parts: room(usize::from(limits.regions.get())).ok()?.into(),
            charge: Some(charge),
        })
    }

    /// Whether the queue has its memory for file ranges.
    pub(super) const fn made(&self) -> bool {
        self.charge.is_some()
    }

    pub(super) fn len(&self) -> usize {
        self.parts.len()
    }

    /// The bytes that go before the first range that waits, in a queue whose first `accepted` bytes
    /// went: 0 when that range is next, and `None` when no range waits.
    pub(super) fn ahead(&self, accepted: u64) -> Option<u64> {
        self.parts.front().map(|(at, _)| at - accepted)
    }

    /// Adds `range`, whose first byte has the offset `at` in the bytes of the queue, after the
    /// others.
    pub(super) fn push(&mut self, at: u64, range: FileRange) {
        // The limit of the queue counts each range, and it is the capacity of the list.
        self.parts.push_back((at, range));
    }

    /// Takes the first range for its next step.
    pub(super) fn take_first(&mut self) -> Option<FileRange> {
        self.parts.pop_front().map(|(_, range)| range)
    }

    /// Puts back the first range after a step. The offset of its next byte is `at`.
    pub(super) fn put_back(&mut self, at: u64, range: FileRange) {
        self.parts.push_front((at, range));
    }
}

/// A file range in the send that runs, in the resources of that operation.
#[derive(Debug)]
pub(crate) struct FileSend {
    range: FileRange,
    /// The number of the socket that the poll of the step names, for its job.
    socket: RawFd,
    /// The waiter of the job of the step. `None` until the poll of the step ended and the job
    /// started.
    job: Option<Waiter<i32>>,
}

impl FileSend {
    /// The next step of `range`, before its poll.
    pub(super) const fn new(range: FileRange) -> Self {
        Self {
            range,
            socket: -1,
            job: None,
        }
    }

    /// The poll of the step for room in `socket`.
    pub(super) fn poll(&mut self, socket: RawFd) -> Sqe {
        self.socket = socket;
        Sqe::poll_writable(socket)
    }

    /// Ends a step that sent `sent` bytes. Gives the rest of the range, or `None` when each byte
    /// went.
    pub(super) fn sent(mut self, sent: usize) -> Option<FileRange> {
        self.range.advance(sent as u64);
        (self.range.len > 0).then_some(self.range)
    }

    /// Starts the job of the step on `service`, when it has none, and looks at it. Gives the result
    /// of the job, or `None` while it runs. `Pending` tells that it waits for a job slot in the
    /// order of `slots`.
    fn run(&mut self, service: &Submitter, slots: Pin<&mut Acquirer>, cx: &mut Context<'_>) -> Poll<Option<i32>> {
        if self.job.is_none() {
            // One slot is never above the bound of the service.
            let mut slot = ready!(slots.poll_acquire(cx, 1)).expect("a service has a job slot");
            // The queue holds the charge of the job, so the job brings none.
            let paid = slot.split(0).expect("a permit gives no unit");
            let job = SendFile {
                socket: self.socket,
                range: self.range.clone(),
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
            slots: Box::into_pin(Box::try_new(None)?),
        })
    }

    /// The next jobs run on `service`.
    pub(super) fn use_service(&mut self, service: &Submitter) {
        self.slots.as_mut().set(Some(service.slot()));
    }
}

impl Driver {
    /// Reads the `event` of the send `id` of a send queue. After the end of the poll of a file
    /// range, the step waits here for its job, and this gives `true`. A cancel that came first ends
    /// the step.
    pub(super) fn polled(&mut self, id: OpId, event: &mut Event) -> bool {
        let mut cancelled = None;
        self.hold(id, |held| {
            if held.payload.file().is_some_and(|send| send.job.is_none()) {
                cancelled = Some(held.cancelled);
            }
        });
        match cancelled {
            Some(false) if event.result >= 0 => {
                self.file_sends.ready.push_back(id);
                return true;
            }
            Some(true) => event.result = -ECANCELED,
            _ => {}
        }
        false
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
                    if let Some(send) = held.as_mut().and_then(|held| held.payload.file()) {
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

/// The job of one step.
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
        match send_file(socket, self.range.file.as_fd(), offset, len) {
            Ok(0) => -ENODATA,
            Ok(sent) => sent,
            Err(EAGAIN | EINTR) => 0,
            Err(errno) => -errno,
        }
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
