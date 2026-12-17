//! Child processes on the driver: a spawn of a [`Command`] on the blocking service, or the adoption
//! of a [`std::process::Child`], of a process descriptor on Linux, or of a process handle on
//! Windows; the exit, which the driver reaps once and reports once; signals that never reach a
//! reused process ID; a process tree; and the end policy.
//!
//! On Linux, the driver holds a process descriptor (pidfd) for each child. The exit is an operation
//! with a home: on Linux 6.7 and later, `IORING_OP_WAITID` takes the status in the ring; before
//! 6.7, on epoll, and for a child that a movable type owns, the ring or the poller polls the
//! descriptor, and when it becomes readable, the home takes the status with one nonblocking
//! `waitid`.
//!
//! The handle of each child is under a lock of its slot ([`Unreaped`]). The home reaps under it, and
//! each signal looks and signals under it, so a movable child signals from any thread.
//!
//! macOS has no process descriptor, so there the driver holds the process ID of each child. The
//! kqueue waits for the exit event of the process (`EVFILT_PROC` with `NOTE_EXIT`), and the home
//! then takes the status with one nonblocking `waitid` of that process ID. A registration that
//! finds no process, because the child ended first, is an exit event too. The ID names the child
//! only while the driver holds it unreaped, so the driver signals a child only then.
//!
//! On Windows, the driver holds the process handle of each child. The exit is a wait completion
//! packet that associates the handle with the port of the home, and the home then takes the exit
//! code (`GetExitCodeProcess`) and closes the handle. A kill ends the process through its handle
//! (`TerminateProcess`), and a tree kill ends its Job Object (`TerminateJobObject`).
//!
//! Each wait names one child, so the driver never takes the status of a child that it does not
//! own. It installs no `SIGCHLD` handler and starts no thread for a wait.

#[cfg(unix)]
mod sys;
#[cfg(target_os = "windows")]
#[path = "process/windows.rs"]
mod sys;
#[cfg(target_os = "windows")]
use sys as unsafe_call;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::ffi::c_int;
use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::io;
#[cfg(linux_kernel)]
use std::os::fd::OwnedFd;
#[cfg(unix)]
use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
#[cfg(target_os = "windows")]
use std::os::windows::io::{AsRawHandle as _, OwnedHandle};
#[cfg(target_os = "windows")]
use std::os::windows::process::ExitStatusExt as _;
use std::process::{Command, ExitStatus};
use std::sync::{Mutex, MutexGuard, PoisonError};

pub(super) use sys::SigInfo;

#[cfg(unix)]
use super::Signal;
use super::pipe::End as PipeEnd;
use super::tcp::{ReadHalf, WriteHalf};
use super::{
    Call, Completion, Driver, DriverId, ECANCELED, Ended, Half, Held, Kind, Operation, Owner, Payload, PipeReader,
    PipeWriter, Reason, Refused, Route, Tag,
};
use crate::blocking::{Failed, Job};
#[cfg(linux_kernel)]
use crate::clock::NativeClock;
use crate::driver::out_of_memory;
use crate::memory::{items, room};
use crate::table::OpId;
#[cfg(linux_kernel)]
use crate::time::{Instant, Suspend};
use crate::uring::Sqe;

/// `SIGKILL`, on Linux and macOS.
const SIGKILL: c_int = 9;

/// `ESRCH`, on Linux and macOS: no process has the identity.
const ESRCH: i32 = 3;

/// The error of a spawn whose job gave no result: `EIO` on Linux and macOS, and `ERROR_IO_DEVICE`
/// on Windows.
#[cfg(unix)]
const EIO: i32 = 5;
#[cfg(target_os = "windows")]
const EIO: i32 = 1117;

/// `EINVAL`, on Linux and macOS, for a spawn with [`Tree::Made`] whose child leads no group.
#[cfg(unix)]
const EINVAL: i32 = 22;

/// The first wait after a poll of the exit that found no status, in microseconds: on macOS 27.2.1,
/// the status came 1 ms after the exit event on average and 12 ms after it at most.
#[cfg(unix)]
const DELAY_US_FIRST: u64 = 100;

/// The longest wait after a poll of the exit that found no status, in microseconds. The driver
/// then polls once in each such wait until the status comes, the kernel gives `ECHILD`, a cancel,
/// or teardown: at most one poll each 10 ms for each waiting child, and the child slots bound the
/// children (`Config::children`). On Linux, only a child whose status a tracer holds waits so.
#[cfg(unix)]
const DELAY_US_MAX: u64 = 10_000;

/// The wait after the poll of the exit that found no status for the `misses`-th time, in
/// microseconds: [`DELAY_US_FIRST`], which doubles at each miss up to [`DELAY_US_MAX`].
#[cfg(unix)]
fn delay_us(misses: u32) -> u64 {
    // Seven doublings pass the longest wait, and a larger shift would lose bits.
    let doublings = misses.saturating_sub(1).min(7);
    (DELAY_US_FIRST << doublings).min(DELAY_US_MAX)
}

/// The handle of a child that the driver holds unreaped, through which it signals and reaps the
/// child: its process descriptor on Linux.
#[cfg(linux_kernel)]
type Process = OwnedFd;

/// The handle of a child that the driver holds unreaped, through which it signals and reaps the
/// child: its process ID on macOS, which has no process descriptor. The ID names the child only
/// while the driver holds it unreaped.
#[cfg(target_vendor = "apple")]
#[derive(Debug)]
struct Process(c_int);

/// The handle of a child that the driver holds unreaped on Windows: its process handle, through
/// which it waits, kills, and takes the exit code, and the Job Object of its tree.
#[cfg(target_os = "windows")]
#[derive(Debug)]
struct Process {
    handle: OwnedHandle,
    job: Option<OwnedHandle>,
}

/// The number that names the child of `process` in an entry: its process handle. A handle of a
/// process is below 2^26, so the number holds it.
#[cfg(target_os = "windows")]
fn number(process: &Process) -> c_int {
    super::file::windows::number(process.handle.as_raw_handle()).unwrap_or(-1)
}

/// The number that names the child of `process` in a system call: its process descriptor.
#[cfg(linux_kernel)]
fn number(process: &Process) -> c_int {
    std::os::fd::AsRawFd::as_raw_fd(process)
}

/// The number that names the child of `process` in a system call: its process ID.
#[cfg(target_vendor = "apple")]
const fn number(process: &Process) -> c_int {
    process.0
}

/// The resource slots that a spawn reserves while its job runs: one for each standard stream that
/// the command can pipe.
const STREAMS: u32 = 3;

/// What a close, a drop, and a teardown do to a child that still runs.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum End {
    /// The child runs on. The driver still reaps it when it ends, while the driver exists.
    /// [`Teardown::kept`](super::Teardown::kept) counts each such child that still runs.
    #[default]
    Keep,
    /// The driver kills the child, or each process of its tree, and then reaps it.
    Kill,
}

/// The process tree of a child. On Linux and macOS, the process group that it leads, with the group
/// ID equal to its process ID: `Driver::signal_tree` and [`Driver::kill_tree`] signal each
/// process of the group. On Windows, a Job Object that the child joins before it runs, or the one
/// that the caller gives to `Driver::adopt_process`: [`Driver::kill_tree`] ends the job.
/// [`End::Kill`] kills each process of the tree. A descendant that leaves the group or the job is
/// outside the tree.
///
/// The driver signals the group, or ends the job, only while it holds the child unreaped, so the
/// group ID cannot name another group.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum Tree {
    /// No tree: the driver signals the child alone.
    #[default]
    Alone,
    /// The spawn makes the child lead a new process group (`setpgid(0, 0)`), or on Windows join a
    /// new Job Object when the system creates it (`PROC_THREAD_ATTRIBUTE_JOB_LIST`), so its first
    /// grandchild is in the tree too. A spawn whose child cannot join the job fails with the error
    /// of the system, and no child runs. An adoption refuses this tree with
    /// [`Reason::Unsupported`]: a child that runs already cannot get a new group or join the job
    /// before its first instruction.
    New,
    /// The caller made the group: its own hook made the child lead a group, with `setsid` or
    /// `setpgid`, for example in [`CommandExt::pre_exec`](std::os::unix::process::CommandExt::pre_exec).
    /// The driver checks that the child leads its group (`getpgid(pid) == pid`). An adoption
    /// refuses a child that does not with [`Reason::NoGroup`], and a spawn kills and reaps such a
    /// child and gives `EINVAL` (`InvalidInput`). Adopt the child after its hook ran, for example
    /// after its exec.
    #[cfg(unix)]
    Made,
}

/// The options of [`Driver::spawn`] and of each adoption of a child.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ChildOptions {
    tree: Tree,
    end: End,
}

impl ChildOptions {
    /// No process tree, and [`End::Keep`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            tree: Tree::Alone,
            end: End::Keep,
        }
    }

    /// The process tree of the child.
    #[must_use]
    pub const fn tree(self, tree: Tree) -> Self {
        Self { tree, ..self }
    }

    /// What a close, a drop, and a teardown do to the child while it runs.
    #[must_use]
    pub const fn end(self, end: End) -> Self {
        Self { end, ..self }
    }
}

/// Why the driver sent no signal to a child.
#[derive(Debug)]
#[non_exhaustive]
pub enum SignalChildError {
    /// The driver reaped the child: no process has its identity for the driver now.
    Reaped,
    /// Another driver spawned or adopted the child. Signal it through that driver.
    OtherDriver,
    /// A tree signal of a child that leads no process tree ([`Tree::Alone`]).
    NoTree,
    /// The system refused the signal, for example `EINVAL` for a number that is not a signal.
    System(io::Error),
}

impl fmt::Display for SignalChildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reaped => f.write_str("the driver reaped the child"),
            Self::OtherDriver => f.write_str("another driver owns the child"),
            Self::NoTree => f.write_str("the child leads no process tree"),
            Self::System(error) => write!(f, "the system refused the signal: {error}"),
        }
    }
}

impl core::error::Error for SignalChildError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::System(error) => Some(error),
            Self::Reaped | Self::OtherDriver | Self::NoTree => None,
        }
    }
}

/// The identity of a child slot of a driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChildId {
    driver: DriverId,
    index: u32,
}

/// A standard stream of a child. `None` means the command did not pipe this stream or you took it.
/// A requested stream gives its pipe end or the reason that the driver closed that end.
/// A failure leaves the child, its exit status and the other streams with you.
pub type ChildPipe<T> = Option<Result<T, Refused<()>>>;

/// A child process that a driver owns, from [`Driver::spawn`], [`Driver::adopt_child`], or, on
/// Linux, `Driver::adopt_pidfd`.
///
/// The driver reaps the child exactly once, when it ends, also after a drop of this handle, and
/// [`Child::wait`] gives the status. Each piped standard stream is a pipe end of the driver, a
/// resource of its own, so a caller writes the input while it receives both outputs.
///
/// A close ([`Driver::close_child`]) or a drop applies the [`End`] of the child. A drop of a pipe
/// end keeps its descriptor open until teardown, as for each resource of the driver: close the
/// pipe ends that you take.
///
/// A spawn of `echo`, a receive of its output, and the wait for its exit, with `run` as in
/// [`Operation`]. On Windows, `echo` is a command of `cmd.exe`, not a program:
///
#[cfg_attr(unix, doc = "```")]
#[cfg_attr(not(unix), doc = "```ignore")]
/// # fn run<F: std::future::Future>(driver: &mut rsasync::driver::Driver, future: F) -> std::io::Result<F::Output> {
/// #     use std::future::Future as _;
/// #     let mut future = std::pin::pin!(future);
/// #     let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
/// #     loop {
/// #         if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut cx) {
/// #             return Ok(output);
/// #         }
/// #         if !driver.turn()?.more() {
/// #             if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut cx) {
/// #                 return Ok(output);
/// #             }
/// #             driver.wait()?;
/// #         }
/// #     }
/// # }
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::process::{Command, Stdio};
///
/// use rsasync::blocking::{self, Service};
/// use rsasync::buffer::{Backing, Buffer as _};
/// use rsasync::capacity::Budget;
/// use rsasync::driver::{ChildOptions, Config, Driver};
///
/// let budget = Budget::new(core::num::NonZeroU64::new(4 << 20).unwrap());
/// let service = Service::new(&budget, blocking::Config::new().threads(1).stack(256 << 10))?;
/// let mut driver = Driver::new(Config::new())?;
/// driver.use_blocking(service.submitter());
///
/// let mut command = Command::new("echo");
/// command.arg("hello").stdout(Stdio::piped());
/// let spawn = driver.spawn(command, ChildOptions::new())?;
/// let mut child = run(&mut driver, spawn)???;
///
/// let mut stdout = child.stdout.take().expect("the command pipes its output")?;
/// let receive = driver.recv(&mut stdout, Backing::from(Vec::with_capacity(64)))?;
/// let (received, buffer) = run(&mut driver, receive)??;
/// assert_eq!((received?, buffer.bytes()), (6, &b"hello\n"[..]));
/// let status = run(&mut driver, child.wait())??;
/// assert!(status?.success());
///
/// let close = driver.close_reader(stdout)?;
/// run(&mut driver, close)??;
/// driver.teardown()?;
/// service.teardown();
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Child {
    /// The write end of the standard input, when the command piped it.
    pub stdin: ChildPipe<PipeWriter>,
    /// The read end of the standard output, when the command piped it.
    pub stdout: ChildPipe<PipeReader>,
    /// The read end of the standard error, when the command piped it.
    pub stderr: ChildPipe<PipeReader>,
    pub(crate) state: ChildState,
}

/// The identity and wait move together when the local owner takes the streams.
#[derive(Debug)]
pub(crate) struct ChildState {
    id: ChildId,
    pub(crate) pid: u32,
    exit: Exit,
}

/// The consumer holds the exit operation until it takes the status. Later waits use that status.
#[derive(Debug)]
enum Exit {
    Waiting(Completion),
    Taken(Result<Result<ExitStatus, i32>, Ended>),
}

impl Exit {
    fn signal(&self, unreaped: &Mutex<Unreaped>, signal: c_int, tree: bool) -> Result<(), SignalChildError> {
        // A pending result still owns its operation slot, even if the home reused the child slot.
        // Taking the result needs exclusive access to this handle and ends the right to signal.
        let Self::Waiting(operation) = self else {
            return Err(SignalChildError::Reaped);
        };
        let unreaped = lock(unreaped);
        if unreaped.exit_index != operation.id().op.index() {
            return Err(SignalChildError::Reaped);
        }
        send(&unreaped, signal, tree)
    }
}

impl Child {
    /// The process ID of the child. After the reap, the system can give the number to another
    /// process, so signal the child through the driver, which uses its process descriptor on
    /// Linux, and on macOS signals it only while it holds the child unreaped.
    #[must_use]
    pub const fn id(&self) -> u32 {
        self.state.pid
    }

    /// Gives a future of the exit status of the child. A drop of the future ends nothing: the
    /// driver still reaps the child, and the next wait gives the status. A wait after the status
    /// gives it again at once.
    pub const fn wait(&mut self) -> Wait<'_> {
        self.state.wait()
    }
}

impl ChildState {
    pub(crate) const fn wait(&mut self) -> Wait<'_> {
        Wait(&mut self.exit)
    }

    #[cfg(unix)]
    pub(crate) fn signal(&self, home: &Driver, signal: Signal) -> Result<(), SignalChildError> {
        home.children.signal(self, signal.as_raw(), false)
    }

    pub(crate) fn kill(&self, home: &Driver) -> Result<(), SignalChildError> {
        home.children.signal(self, SIGKILL, false)
    }

    #[cfg(unix)]
    pub(crate) fn signal_tree(&self, home: &Driver, signal: Signal) -> Result<(), SignalChildError> {
        home.children.signal(self, signal.as_raw(), true)
    }

    pub(crate) fn kill_tree(&self, home: &Driver) -> Result<(), SignalChildError> {
        home.children.signal(self, SIGKILL, true)
    }
}

/// The future of [`Child::wait`]. It gives an error when another waiter of the process took the
/// status first (`ECHILD`), for example a `SIGCHLD` disposition of `SIG_IGN`, and [`Ended`] when
/// the driver ended first.
#[derive(Debug)]
pub struct Wait<'a>(&'a mut Exit);

impl Future for Wait<'_> {
    type Output = Result<io::Result<ExitStatus>, Ended>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let exit = &mut *self.0;
        let status = match exit {
            Exit::Taken(status) => *status,
            Exit::Waiting(operation) => {
                let Poll::Ready(taken) = operation.poll_with(cx, |result, held, _| match (result, &held.payload) {
                    (0, Payload::Exit(info)) => Ok(Ok(status(info))),
                    // Only teardown cancels an exit operation, and the driver then ends first.
                    (result, _) if result == -ECANCELED => Err(Ended),
                    (result, _) => Ok(Err(result.min(-1).saturating_neg())),
                }) else {
                    return Poll::Pending;
                };
                let status = taken.unwrap_or(Err(Ended));
                *exit = Exit::Taken(status);
                status
            }
        };
        Poll::Ready(status.map(|status| status.map_err(io::Error::from_raw_os_error)))
    }
}

/// The exit status that `info`, the exit code of the child, gives.
#[cfg(target_os = "windows")]
fn status(info: &SigInfo) -> ExitStatus {
    ExitStatus::from_raw(info.status)
}

/// The exit status that `info`, the result of a `waitid`, gives.
#[cfg(unix)]
fn status(info: &SigInfo) -> ExitStatus {
    // The form of `wait(2)`: an exit code in bits 8 to 15, or a signal in bits 0 to 6, and bit 7
    // for a core dump.
    let raw = match info.code {
        sys::CLD_EXITED => (info.status & 0xff) << 8,
        sys::CLD_DUMPED => (info.status & 0x7f) | 0x80,
        _ => info.status & 0x7f,
    };
    ExitStatus::from_raw(raw)
}

/// What a spawn job gives the home: the handle and the process ID of the child, and the parent
/// ends of its piped standard streams.
#[derive(Debug)]
pub(crate) struct Spawned {
    process: Process,
    pid: u32,
    pipes: [Option<PipeEnd>; 3],
}

/// Take an existing pidfd before trying to open another descriptor at the file limit.
#[cfg(unix)]
fn take_process(child: std::process::Child) -> Result<Process, (io::Error, std::process::Child)> {
    #[cfg(target_os = "linux")]
    let child = match std::os::linux::process::ChildExt::into_pidfd(child) {
        Ok(fd) => return Ok(fd.into()),
        Err(child) => child,
    };
    unsafe_call::open(child.id()).map_err(|error| (error, child))
}

/// Taking a pidfd consumes the child. Keep its pipes and restore them on refusal.
#[cfg(unix)]
fn spawned(mut child: std::process::Child) -> Result<Spawned, (io::Error, std::process::Child)> {
    let pid = child.id();
    let (stdin, stdout, stderr) = (child.stdin.take(), child.stdout.take(), child.stderr.take());
    let process = match take_process(child) {
        Ok(process) => process,
        Err((error, mut child)) => {
            (child.stdin, child.stdout, child.stderr) = (stdin, stdout, stderr);
            return Err((error, child));
        }
    };
    Ok(Spawned {
        process,
        pid,
        pipes: [
            stdin.map(PipeEnd::from),
            stdout.map(PipeEnd::from),
            stderr.map(PipeEnd::from),
        ],
    })
}

/// What the driver takes of `child`, which runs unreaped: its process handle, with `job`, the Job
/// Object of its tree, and the parent ends of its piped standard streams.
#[cfg(target_os = "windows")]
fn spawned(mut child: std::process::Child, job: Option<OwnedHandle>) -> Spawned {
    let (pid, stdin, stdout, stderr) = (child.id(), child.stdin.take(), child.stdout.take(), child.stderr.take());
    Spawned {
        process: Process {
            handle: child.into(),
            job,
        },
        pid,
        pipes: [
            stdin.map(PipeEnd::from),
            stdout.map(PipeEnd::from),
            stderr.map(PipeEnd::from),
        ],
    }
}

/// The job of a spawn on the blocking service. A refusal gives it back, with its command.
struct SpawnJob {
    command: Command,
    tree: Tree,
}

impl Job for SpawnJob {
    type Output = io::Result<Spawned>;

    #[cfg(unix)]
    fn run(mut self) -> io::Result<Spawned> {
        if self.tree == Tree::New {
            self.command.process_group(0);
        }
        let child = self.command.spawn()?;
        // The spawn returns after the exec of the child, so its hook ran.
        let opened = if self.tree == Tree::Made && unsafe_call::leads_group(child.id()).is_none() {
            Err((io::Error::from_raw_os_error(EINVAL), child))
        } else {
            spawned(child)
        };
        opened.map_err(|(error, mut child)| {
            // Nothing has reaped this child. Its ID still names it.
            drop(child.kill());
            drop(child.wait());
            error
        })
    }

    #[cfg(target_os = "windows")]
    fn run(mut self) -> io::Result<Spawned> {
        use std::os::windows::process::{CommandExt as _, ProcThreadAttributeList};
        // A wait of a pipe end on the port needs a handle open for overlapped I/O.
        self.command.async_pipes(true);
        let job = (self.tree == Tree::New).then(unsafe_call::job).transpose()?;
        let child = match &job {
            Some(job) => {
                let job = job.as_raw_handle();
                let attributes = ProcThreadAttributeList::build()
                    .attribute(sys::JOB_LIST, &job)
                    .finish()?;
                self.command.spawn_with_attributes(&attributes)?
            }
            None => self.command.spawn()?,
        };
        Ok(spawned(child, job))
    }
}

/// Checks the tree `tree` of the child `pid`, which the caller holds unreaped: a child of
/// [`Tree::Made`] leads its process group. An adoption cannot give a running child a new group.
#[cfg_attr(
    target_os = "windows",
    expect(unused_variables, reason = "only Unix has a tree that the caller made")
)]
fn grouped(tree: Tree, pid: u32) -> Result<(), Reason> {
    match tree {
        Tree::Alone => Ok(()),
        Tree::New => Err(Reason::Unsupported),
        #[cfg(unix)]
        Tree::Made => unsafe_call::leads_group(pid).ok_or(Reason::NoGroup),
    }
}

/// The process ID of the child of the process descriptor `process`, from the `Pid:` line of its
/// `/proc/self/fdinfo` file: `Unsupported` with no such file. The line gives 0 for a process of
/// another PID namespace, and -1 for one that ended and was reaped, so each is `NotChild`.
#[cfg(linux_kernel)]
fn pid_of(process: &OwnedFd) -> Result<u32, Reason> {
    use std::io::{Read as _, Write as _};
    // The longest path has 18 bytes and 10 digits. A path this short and the text need no
    // allocation.
    let mut path = [0_u8; 32];
    let mut text = [0_u8; 512];
    let fd = std::os::fd::AsRawFd::as_raw_fd(process);
    let mut rest = &mut path[..];
    write!(rest, "/proc/self/fdinfo/{fd}").map_err(|_| Reason::Unsupported)?;
    let length = 32 - rest.len();
    let path = core::str::from_utf8(&path[..length]).map_err(|_| Reason::Unsupported)?;
    let mut file = std::fs::File::open(path).map_err(|_| Reason::Unsupported)?;
    let mut read = 0;
    // The text of a process descriptor has six short lines. Each step reads more bytes or ends,
    // so the loop ends at the end of the file or of the buffer.
    while read < text.len() {
        match file.read(&mut text[read..]) {
            Ok(0) => break,
            Ok(count) => read += count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => return Err(Reason::Unsupported),
        }
    }
    let line = text[..read]
        .split(|&byte| byte == b'\n')
        .find_map(|line| line.strip_prefix(b"Pid:"))
        .ok_or(Reason::Unsupported)?;
    let pid = core::str::from_utf8(line)
        .ok()
        .and_then(|pid| pid.trim().parse::<i32>().ok());
    pid.and_then(|pid| u32::try_from(pid).ok())
        .filter(|&pid| pid > 0)
        .ok_or(Reason::NotChild)
}

/// A free entry links to the next free index. The length of the table ends the list.
#[derive(Debug)]
enum Entry {
    Free(u32),
    Live(Slot),
}

/// A child holds its slot from spawn or adoption through reap.
/// A separate lock protects [`Unreaped`] for signals from other threads.
#[derive(Debug)]
struct Slot {
    exit: OpId,
    end: End,
    /// A movable child signals its child from any thread under the lock of its [`Unreaped`]. So
    /// its exit waits with a poll, and the home reaps it under that lock, never in the ring
    /// (`IORING_OP_WAITID`).
    owner: Owner,
    /// The polls of the exit that found no status: the wait before the next one doubles.
    misses: u32,
    /// The time of the next poll of the exit, after a poll that found no status, on the clock of
    /// the children.
    #[cfg(linux_kernel)]
    due: Option<Instant>,
}

/// What a signal of the child of a slot needs, while the driver holds the child unreaped: its
/// handle, its identity, and its tree. The home changes it, and reaps the child, under its lock. A
/// signal looks at it and signals under the same lock, on the home or, for a movable child, on any
/// thread. So no reap comes between the look that finds the child unreaped and the signal, and the
/// signal never reaches a reused process ID or group.
#[derive(Debug, Default)]
pub(crate) struct Unreaped {
    /// The exit operation that owns the process in this slot.
    exit_index: u32,
    /// The handle of the child, from the end of the spawn job to the reap.
    process: Option<Process>,
    pid: c_int,
    tree: bool,
}

/// The [`Unreaped`] of each child slot of a driver, which the movable children of the driver share.
pub(crate) type Locks = alloc::sync::Arc<Box<[Mutex<Unreaped>]>>;

/// Takes the lock of `unreaped`. A poisoned lock is used as is: each change of it is one step.
fn lock(unreaped: &Mutex<Unreaped>) -> MutexGuard<'_, Unreaped> {
    unreaped.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Sends the signal under the same lock that protects the identity check and the reap.
fn send(unreaped: &Unreaped, signal: c_int, tree: bool) -> Result<(), SignalChildError> {
    let process = unreaped.process.as_ref().ok_or(SignalChildError::Reaped)?;
    if tree && !unreaped.tree {
        return Err(SignalChildError::NoTree);
    }
    // The group ID names this group only while the driver holds its leader unreaped, and on macOS
    // the process ID names the child only then. Another waiter of the process can take the status
    // of a child, so the driver looks first, and the look reaps nothing. The home reaps under the
    // lock that this call holds. On io_uring, the kernel reaps for `IORING_OP_WAITID` in an entry
    // of the home to the ring, and only a child that no movable type owns waits so: only the home
    // signals it, with no entry to the ring at the same time. So no reap of the driver comes
    // between this look and the signal. On Windows, the handles name the process and its job until
    // the driver closes them at the reap.
    #[cfg(unix)]
    if (tree || cfg!(target_vendor = "apple")) && !unsafe_call::held(process) {
        return Err(SignalChildError::Reaped);
    }
    if tree {
        cfg_select! {
            unix => unsafe_call::kill_group(unreaped.pid, signal),
            _ => unsafe_call::kill_job(process),
        }
    } else {
        unsafe_call::send_signal(process, signal)
    }
    .map_err(refusal)
}

/// The child slots of a driver, in a slice that it allocates once.
#[derive(Debug)]
pub(super) struct Children {
    /// The driver of the children.
    driver: DriverId,
    slots: Box<[Entry]>,
    first_free: u32,
    /// The [`Unreaped`] of each slot, with the index of the slot.
    unreaped: Locks,
    /// Only a successful probe proves that the kernel can open a process descriptor.
    #[cfg(linux_kernel)]
    can_open_pidfd: bool,
    /// The exit operations whose poll ended before the status of their child was ready, which the
    /// home polls again: on macOS at once, with a timer entry, and on Linux at the due time of the
    /// child.
    again: Vec<OpId>,
    /// The children with [`End::Keep`] that teardown left unreaped.
    pub(super) kept: u32,
    /// Teardown runs: a child with [`End::Keep`] whose status is not ready ends its exit
    /// operation, because the cancel of teardown can miss a poll that the home pushes again.
    pub(super) ending: bool,
    /// The timer of the children whose poll found no status, a `timerfd`, and the end that it is
    /// armed for. The driver polls it as a control entry while its poll is in flight (`timing`).
    #[cfg(linux_kernel)]
    timer: std::fs::File,
    #[cfg(linux_kernel)]
    armed: Option<Instant>,
    /// The clock of the due times and of the end of the timer: `CLOCK_MONOTONIC`, as the timer's.
    #[cfg(linux_kernel)]
    clock: NativeClock,
    #[cfg(linux_kernel)]
    timing: bool,
}

impl Children {
    /// The child slots of a driver. On Linux, it also makes the timer of the children.
    ///
    /// # Errors
    ///
    /// The error of `timerfd_create` on Linux, `Unsupported` when the target has no native clock
    /// that pauses while the system is suspended, and `OutOfMemory` when the allocator refuses.
    pub(super) fn new(children: u32, driver: DriverId) -> io::Result<Self> {
        Ok(Self {
            driver,
            slots: items(children, |index| Entry::Free(index + 1)).map_err(out_of_memory)?,
            first_free: 0,
            unreaped: alloc::sync::Arc::try_new(
                items(children, |_| Mutex::new(Unreaped::default())).map_err(out_of_memory)?,
            )
            .map_err(out_of_memory)?,
            #[cfg(linux_kernel)]
            can_open_pidfd: false,
            again: room(children as usize).map_err(out_of_memory)?,
            kept: 0,
            ending: false,
            #[cfg(linux_kernel)]
            timer: unsafe_call::timer()?,
            #[cfg(linux_kernel)]
            armed: None,
            #[cfg(linux_kernel)]
            timing: false,
            #[cfg(linux_kernel)]
            clock: NativeClock::new(Suspend::Pauses).map_err(|_| io::Error::from(io::ErrorKind::Unsupported))?,
        })
    }

    /// The timer of the children ended: it takes the end, so the timer is not readable, and the
    /// next miss arms it again.
    #[cfg(linux_kernel)]
    pub(super) fn timed(&mut self) {
        let mut ends = [0; 8];
        // A timer with no end gives `WouldBlock`, which is the clear state.
        drop(std::io::Read::read(&mut &self.timer, &mut ends));
        (self.armed, self.timing) = (None, false);
    }

    /// The index of a free slot.
    fn free(&self) -> Option<u32> {
        ((self.first_free as usize) < self.slots.len()).then_some(self.first_free)
    }

    fn slot(&self, index: u32) -> Option<&Slot> {
        match self.slots.get(index as usize)? {
            Entry::Live(slot) => Some(slot),
            Entry::Free(_) => None,
        }
    }

    /// Only the home returns a slot, after it invalidates the old identity under the lock.
    fn return_slot(&mut self, index: u32) {
        let entry = &mut self.slots[index as usize];
        assert!(matches!(entry, Entry::Live(_)));
        *entry = Entry::Free(self.first_free);
        self.first_free = index;
    }

    /// The lock of the [`Unreaped`] of the slot `index`.
    fn unreaped(&self, index: u32) -> Option<&Mutex<Unreaped>> {
        self.unreaped.get(index as usize)
    }

    /// Claims the free slot `index` for a child of `owner` with `options`, whose exit operation is
    /// `exit`.
    fn claim(&mut self, index: u32, exit: OpId, options: ChildOptions, owner: Owner) {
        // No other admission or reap can run between free and claim on the home.
        assert_eq!(index, self.first_free);
        let entry = &mut self.slots[index as usize];
        assert!(matches!(entry, Entry::Free(_)));
        if let Entry::Free(next) = entry {
            self.first_free = *next;
            *entry = Entry::Live(Slot {
                exit,
                end: options.end,
                owner,
                misses: 0,
                #[cfg(linux_kernel)]
                due: None,
            });
        }
        if let Some(unreaped) = self.unreaped(index) {
            lock(unreaped).tree = options.tree != Tree::Alone;
        }
    }

    /// The owner of the child of the slot `index`.
    fn owner(&self, index: u32) -> Owner {
        self.slot(index).map_or(Owner::Driver, |slot| slot.owner)
    }

    fn signal(&self, child: &ChildState, signal: c_int, tree: bool) -> Result<(), SignalChildError> {
        if child.id.driver != self.driver {
            return Err(SignalChildError::OtherDriver);
        }
        let unreaped = self.unreaped(child.id.index).ok_or(SignalChildError::Reaped)?;
        child.exit.signal(unreaped, signal, tree)
    }

    /// Whether the child of the slot `index` has [`End::Kill`].
    pub(super) fn kills(&self, index: u32) -> bool {
        self.slot(index).is_some_and(|slot| slot.end == End::Kill)
    }

    /// Applies [`End::Kill`] to the child of the slot `index`: a kill of the child, or of each
    /// process of its tree. A child with [`End::Keep`], or one that ended already, changes nothing.
    pub(super) fn kill(&self, index: u32) {
        if self.kills(index)
            && let Some(unreaped) = self.unreaped(index)
        {
            let unreaped = lock(unreaped);
            drop(send(&unreaped, SIGKILL, unreaped.tree));
        }
    }

    /// Applies the completion `res` of the exit operation of the slot `index`, whose status the
    /// kernel wrote in `info` when `ring` holds (`IORING_OP_WAITID`), or whose poll ended when it
    /// does not. Gives the result of the operation `id`, or `None` when the status is not ready and
    /// the home polls again. A result ends the slot.
    pub(super) fn exited(
        &mut self,
        id: OpId,
        index: u32,
        res: i32,
        ring: bool,
        info: &mut sys::SigInfo,
    ) -> Option<i32> {
        // The ring reaps for a child that no movable child owns.
        let ring = ring && self.owner(index) == Owner::Driver;
        let keeps = self.ending && !self.kills(index);
        // The home reaps under the lock of the child, and the handle ends in the same hold. So a
        // signal of a movable child on another thread comes before the reap, or finds no handle.
        let ended = {
            let Some(unreaped) = self.unreaped.get(index as usize) else {
                return Some(res);
            };
            let mut unreaped = lock(unreaped);
            // An exit operation has its entry only while its slot has the handle.
            let Some(process) = unreaped.process.as_ref() else {
                return Some(res);
            };
            let reaped = (res == -ECANCELED || (res >= 0 && !ring)).then(|| unsafe_call::reap(process, info));
            let ended = match (res, reaped) {
                (res, None) => Some((res, Kept::No)),
                (_, Some(Ok(true))) => Some((0, Kept::No)),
                // Only teardown cancels an exit operation, for a child with `End::Keep`. The home
                // reaps a child that ended just then, and it counts a child that runs.
                (res, Some(_)) if res == -ECANCELED => Some((-ECANCELED, Kept::Yes)),
                // The descriptor is readable, or the exit event of the process came: the child
                // ended. A child that another process traces shows its status to that process
                // first, and on macOS the exit event can come before the status, so the poll
                // repeats until the status is ready.
                (_, Some(Ok(false))) if keeps => Some((-ECANCELED, Kept::Yes)),
                (_, Some(Ok(false))) => None,
                (_, Some(Err(errno))) => Some((-errno, Kept::No)),
            };
            if ended.is_some() {
                unreaped.process = None;
            }
            ended
        };
        let Some((result, kept)) = ended else {
            // At most one entry for each child, so the capacity of the list holds it.
            self.again.push(id);
            #[cfg(linux_kernel)]
            let now = self.clock.now();
            if let Some(Entry::Live(slot)) = self.slots.get_mut(index as usize) {
                slot.misses = slot.misses.saturating_add(1);
                #[cfg(linux_kernel)]
                {
                    let delay = core::time::Duration::from_micros(delay_us(slot.misses));
                    // A due time past the last instant of the clock never comes.
                    slot.due = now.checked_add(delay).ok();
                }
            }
            return None;
        };
        if kept == Kept::Yes {
            self.kept = self.kept.saturating_add(1);
        }
        self.return_slot(index);
        Some(result)
    }
}

/// Whether teardown left a child unreaped, because it still ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kept {
    Yes,
    No,
}

/// The error of a signal that the system refused. A child that ended and that the kernel reaped
/// has no process for its descriptor.
fn refusal(errno: i32) -> SignalChildError {
    match errno {
        ESRCH => SignalChildError::Reaped,
        errno => SignalChildError::System(io::Error::from_raw_os_error(errno)),
    }
}

/// The system calls of children. Each one names no memory, or only the structure that it gets.
#[cfg(unix)]
#[expect(unsafe_code, reason = "each call names no memory or only the structure that it gets")]
mod unsafe_call {
    use core::ffi::c_int;
    use std::io;
    #[cfg(linux_kernel)]
    use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};

    use super::{Process, SigInfo, sys};

    /// The `errno` of the last failed call.
    fn errno() -> i32 {
        io::Error::last_os_error().raw_os_error().unwrap_or(super::EIO)
    }

    /// The handle of the child `pid`, which the caller holds unreaped: its process descriptor,
    /// which closes on `exec`.
    #[cfg(linux_kernel)]
    pub(super) fn open(pid: u32) -> io::Result<Process> {
        // SAFETY: `pidfd_open` names no memory.
        let fd = unsafe { sys::syscall(sys::SYS_PIDFD_OPEN, pid, 0_u32) };
        match c_int::try_from(fd) {
            // SAFETY: the kernel gave a new descriptor that nothing else owns.
            Ok(fd) if fd >= 0 => Ok(unsafe { OwnedFd::from_raw_fd(fd) }),
            _ => Err(io::Error::last_os_error()),
        }
    }

    /// The handle of the child `pid`, which the caller holds unreaped: its process ID.
    #[cfg(target_vendor = "apple")]
    pub(super) fn open(pid: u32) -> io::Result<Process> {
        c_int::try_from(pid)
            .map(Process)
            .map_err(|_| io::ErrorKind::InvalidInput.into())
    }

    /// A timer of the monotonic clock that does not block and closes at an exec.
    #[cfg(linux_kernel)]
    pub(super) fn timer() -> io::Result<std::fs::File> {
        // SAFETY: `timerfd_create` names no memory.
        let fd = unsafe { sys::timerfd_create(sys::CLOCK_MONOTONIC, sys::TFD_NONBLOCK | sys::TFD_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the kernel gave a new descriptor that nothing else owns.
        Ok(std::fs::File::from(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    /// Arms `timer` to end once after `after`, at least 1 ns, because a time of 0 disarms it. A
    /// timer of `timer` and a time below 2^63 s cannot fail, so the call has no error.
    #[cfg(linux_kernel)]
    pub(super) fn arm(timer: &std::fs::File, after: core::time::Duration) {
        let spec = sys::ITimerSpec {
            it_value: sys::Timespec {
                tv_sec: i64::try_from(after.as_secs()).unwrap_or(i64::MAX),
                tv_nsec: i64::from(after.subsec_nanos()).max(i64::from(after.is_zero())),
            },
            ..sys::ITimerSpec::default()
        };
        // SAFETY: the call reads only `spec`, and a null `old_value` is allowed.
        unsafe { sys::timerfd_settime(timer.as_raw_fd(), 0, &raw const spec, core::ptr::null_mut()) };
    }

    /// The kind of the identity of the child of `process` for `waitid`, and the identity.
    fn identity(process: &Process) -> (c_int, u32) {
        #[cfg(linux_kernel)]
        let kind = sys::P_PIDFD;
        #[cfg(target_vendor = "apple")]
        let kind = sys::P_PID;
        (kind, super::number(process).cast_unsigned())
    }

    /// Sends `signal` to the child of `process`: through its process descriptor on Linux, and to
    /// its process ID on macOS.
    #[cfg(linux_kernel)]
    pub(super) fn send_signal(process: &Process, signal: c_int) -> Result<(), i32> {
        // SAFETY: a null `info` makes the kernel fill the information as `kill` does.
        let result = unsafe {
            sys::syscall(
                sys::SYS_PIDFD_SEND_SIGNAL,
                process.as_raw_fd(),
                signal,
                core::ptr::null::<u8>(),
                0_u32,
            )
        };
        if result == 0 { Ok(()) } else { Err(errno()) }
    }

    /// Sends `signal` to the child of `process`: through its process descriptor on Linux, and to
    /// its process ID on macOS.
    #[cfg(target_vendor = "apple")]
    pub(super) fn send_signal(process: &Process, signal: c_int) -> Result<(), i32> {
        kill(process.0, signal)
    }

    /// Whether the process `pid` leads its process group.
    pub(super) fn leads_group(pid: u32) -> Option<()> {
        let pid = c_int::try_from(pid).ok()?;
        // SAFETY: `getpgid` names no memory.
        (unsafe { sys::getpgid(pid) } == pid).then_some(())
    }

    pub(super) fn kill_group(group: c_int, signal: c_int) -> Result<(), i32> {
        kill(group.saturating_neg(), signal)
    }

    /// `kill`, with its `errno`.
    fn kill(pid: c_int, signal: c_int) -> Result<(), i32> {
        // SAFETY: `kill` names no memory.
        if unsafe { sys::kill(pid, signal) } == 0 {
            Ok(())
        } else {
            Err(errno())
        }
    }

    /// Whether the driver still holds the child of `process` unreaped. The look reaps nothing.
    pub(super) fn held(process: &Process) -> bool {
        let (kind, id) = identity(process);
        let mut info = SigInfo::default();
        let options = sys::WEXITED | sys::WNOHANG | sys::WNOWAIT;
        // SAFETY: the call writes only `info`.
        unsafe { sys::waitid(kind, id, &raw mut info, options) == 0 }
    }

    /// Reaps the child of `process` into `info` when it ended. Gives whether it ended.
    pub(super) fn reap(process: &Process, info: &mut SigInfo) -> Result<bool, i32> {
        let (kind, id) = identity(process);
        *info = SigInfo::default();
        let options = sys::WEXITED | sys::WNOHANG;
        // SAFETY: the call writes only `info`.
        if unsafe { sys::waitid(kind, id, info, options) } == 0 {
            Ok(info.pid != 0)
        } else {
            Err(errno())
        }
    }
}

/// The entry of the exit operation of the child of the number `child` ([`number`]): an
/// `IORING_OP_WAITID` that writes the status into the payload of `held` when `ring` holds, or a
/// poll of its exit.
#[cfg(linux_kernel)]
fn exit_entry(ring: bool, child: c_int, held: &mut Held) -> Sqe {
    match &mut held.payload {
        Payload::Exit(info) if ring => {
            let options = sys::WEXITED.cast_unsigned();
            Sqe::waitid(sys::P_PIDFD.cast_unsigned(), child, options, (&raw mut *info).cast())
        }
        _ => exit_poll(child),
    }
}

/// The entry of the exit operation of the child of the number `child`: a poll of its exit. No
/// ring of Linux runs on macOS and Windows.
#[cfg(not(linux_kernel))]
fn exit_entry(_ring: bool, child: c_int, _held: &mut Held) -> Sqe {
    exit_poll(child)
}

/// A poll of the exit of the child of the number `child`: on Linux, its process descriptor
/// becomes readable, and on Windows, its process handle is signaled.
#[cfg(not(target_vendor = "apple"))]
fn exit_poll(child: c_int) -> Sqe {
    Sqe::poll_readable(child)
}

/// A poll of the exit of the child of the number `child`: on macOS, the exit event of its process
/// ID, which the kqueue poller waits for.
#[cfg(target_vendor = "apple")]
fn exit_poll(child: c_int) -> Sqe {
    Sqe {
        rw_flags: super::poller::EXITED,
        ..Sqe::poll_readable(child)
    }
}

/// The poll of the exit of the child of `slot`, whose handle is `process`, after a poll that found
/// no status, at its due time. On Linux, the process descriptor stays readable after the exit, also
/// while a tracer holds the status, so the driver waits for the due time with the timer of the
/// children first. On Windows, a signaled process has its exit code, so no poll comes again.
#[cfg(not(target_vendor = "apple"))]
fn again_poll(_slot: &Slot, process: &Process) -> Sqe {
    exit_poll(number(process))
}

/// The poll of the exit of the child of `slot`, whose handle is `process`, after a poll that found
/// no status. On macOS, the exit event can come before the status: on macOS 27.2.1, the status was
/// not ready at the event in 16 % to 56 % of the exits, in four runs of 2000. The exit event came
/// already, so the kqueue waits the time of [`delay_us`] in a timer entry.
#[cfg(target_vendor = "apple")]
fn again_poll(slot: &Slot, process: &Process) -> Sqe {
    Sqe {
        rw_flags: super::poller::ELAPSED,
        off: delay_us(slot.misses),
        ..Sqe::poll_readable(number(process))
    }
}

#[cfg(movable_io)]
impl Driver {
    /// Takes `child` for a movable child, with `options`, as [`Driver::adopt_child`] does, with no
    /// resource slot for its pipe ends.
    ///
    /// # Errors
    ///
    /// As for [`Driver::adopt_child`], with no [`Reason::Resources`].
    pub(crate) fn adopt_movable(
        &mut self,
        child: std::process::Child,
        options: ChildOptions,
    ) -> Result<MovableChild, Refused<std::process::Child>> {
        let registration = self.adopt_into_slot(child, options, Owner::Movable, adopted)?;
        Ok(self.movable_child(registration))
    }

    /// Takes the child of the process descriptor `process` for a movable child, with `options`, as
    /// [`Driver::adopt_pidfd`] does.
    ///
    /// # Errors
    ///
    /// As for [`Driver::adopt_pidfd`].
    #[cfg(linux_kernel)]
    pub(crate) fn adopt_pidfd_movable(
        &mut self,
        process: OwnedFd,
        options: ChildOptions,
    ) -> Result<MovableChild, Refused<OwnedFd>> {
        let registration = self.adopt_into_slot(process, options, Owner::Movable, adopted_pidfd)?;
        Ok(self.movable_child(registration))
    }

    /// Takes the child of the process handle `process` for a movable child, with `job` and `end`,
    /// as [`Driver::adopt_process`] does.
    ///
    /// # Errors
    ///
    /// As for [`Driver::adopt_process`].
    #[cfg(target_os = "windows")]
    pub(crate) fn adopt_process_movable(
        &mut self,
        process: OwnedHandle,
        job: Option<OwnedHandle>,
        end: End,
    ) -> Result<MovableChild, Refused<(OwnedHandle, Option<OwnedHandle>)>> {
        let options = ChildOptions::new().end(end);
        let registration = self.adopt_into_slot((process, job), options, Owner::Movable, adopted_process)?;
        Ok(self.movable_child(registration))
    }
}

/// Takes the handle of `child`, which the caller started and holds unreaped, with the tree `tree`,
/// and its piped standard streams. A refusal gives the child back.
fn adopted(mut child: std::process::Child, tree: Tree) -> Result<Spawned, (Reason, std::process::Child)> {
    // The standard library keeps the status that its own wait took. Such a child is reaped, and
    // its process ID can name another process now, so the driver opens no handle for it. A child
    // that is not reaped keeps its process ID, so the handle names it.
    // On Windows, the handle of the child names it until its close.
    let checked = match child.try_wait() {
        Ok(None) => grouped(tree, child.id()),
        Ok(Some(_)) | Err(_) => Err(Reason::Exited),
    };
    match checked {
        #[cfg(unix)]
        Ok(()) => spawned(child).map_err(|(_, child)| (Reason::Unsupported, child)),
        #[cfg(target_os = "windows")]
        Ok(()) => Ok(spawned(child, None)),
        Err(reason) => Err((reason, child)),
    }
}

/// Takes the child of the process descriptor `process`, with the tree `tree`. A refusal gives the
/// descriptor back.
#[cfg(linux_kernel)]
fn adopted_pidfd(process: OwnedFd, tree: Tree) -> Result<Spawned, (Reason, OwnedFd)> {
    // A descriptor of no unreaped child of this process gives `ECHILD`, and one that is no
    // process descriptor gives `EINVAL`.
    let pid = if unsafe_call::held(&process) {
        pid_of(&process)
    } else {
        Err(Reason::NotChild)
    };
    match pid.and_then(|pid| grouped(tree, pid).map(|()| pid)) {
        Ok(pid) => Ok(Spawned {
            process,
            pid,
            pipes: [const { None }; 3],
        }),
        Err(reason) => Err((reason, process)),
    }
}

/// Takes the child of the process handle `handle`, with `job`, the Job Object of its tree. A
/// refusal gives both back.
#[cfg(target_os = "windows")]
fn adopted_process(
    (handle, job): (OwnedHandle, Option<OwnedHandle>),
    _tree: Tree,
) -> Result<Spawned, (Reason, (OwnedHandle, Option<OwnedHandle>))> {
    match unsafe_call::adopted(&handle, job.as_ref()) {
        Ok(pid) => Ok(Spawned {
            process: Process { handle, job },
            pid,
            pipes: [const { None }; 3],
        }),
        Err(reason) => Err((reason, (handle, job))),
    }
}

/// What a caller gives for an adoption: the count of its piped standard streams.
pub(crate) trait Streams {
    fn streams(&self) -> u32;
}

impl Streams for std::process::Child {
    fn streams(&self) -> u32 {
        [self.stdin.is_some(), self.stdout.is_some(), self.stderr.is_some()]
            .into_iter()
            .map(u32::from)
            .sum()
    }
}

/// A process descriptor has no standard streams for the driver.
#[cfg(linux_kernel)]
impl Streams for OwnedFd {
    fn streams(&self) -> u32 {
        0
    }
}

/// A process handle and its Job Object have no standard streams for the driver.
#[cfg(target_os = "windows")]
impl Streams for (OwnedHandle, Option<OwnedHandle>) {
    fn streams(&self) -> u32 {
        0
    }
}

impl Owner {
    /// The resource slots that `streams` pipe ends of a child of this owner take. The pipe ends of
    /// a movable child stay with the child, which also signals it from any thread ([`MovableExit`]).
    const fn streams(self, streams: u32) -> u32 {
        match self {
            Self::Driver => streams,
            #[cfg(movable_io)]
            Self::Movable => 0,
        }
    }
}

/// A child that its home registered: its identity, its exit, and the parent ends of its piped
/// standard streams, which its owner takes.
#[derive(Debug)]
pub(crate) struct Registration {
    id: ChildId,
    pid: u32,
    exit: Exit,
    pipes: [ChildPipe<PipeEnd>; 3],
}

#[cfg(any(movable_io, target_os = "windows"))]
impl Registration {
    /// Close only the ends whose mode cannot support the operation.
    fn check_pipes(mut self, ready: impl Fn(&PipeEnd) -> bool) -> Self {
        for pipe in &mut self.pipes {
            if let Some(Ok(end)) = pipe
                && !ready(end)
            {
                *pipe = Some(Err(Refused::new(Reason::Unsupported, ())));
            }
        }
        self
    }
}

/// The child that the end of a spawn gives: a child of the driver, or a movable child.
#[derive(Debug)]
pub(crate) enum Registered {
    Driver(Child),
    #[cfg(movable_io)]
    Movable(MovableChild),
}

/// The parts of a child that a movable type owns: its exit, which its home observes, the lock
/// through which a signal reaches it from any thread, and the parent ends of its piped standard
/// streams, which no driver owns. Each pipe end has `O_NONBLOCK` as each worker of the backend
/// needs it.
#[cfg(movable_io)]
#[derive(Debug)]
pub(crate) struct MovableChild {
    pub(crate) pid: u32,
    pub(crate) exit: MovableExit,
    pub(crate) pipes: [ChildPipe<PipeEnd>; 3],
}

/// The lock of the slot of a movable child at its home, through which a signal reaches the child
/// from any thread ([`Unreaped`]).
#[cfg(movable_io)]
#[derive(Debug)]
pub(crate) struct MovableExit {
    locks: Locks,
    index: u32,
    exit: Exit,
}

#[cfg(movable_io)]
impl MovableExit {
    pub(crate) const fn wait(&mut self) -> Wait<'_> {
        Wait(&mut self.exit)
    }

    /// Sends `signal` to the child, or to each process of its tree when `tree` holds, as
    /// [`Driver::signal_child`] and [`Driver::signal_tree`] do.
    #[cfg(unix)]
    pub(crate) fn send(&self, signal: Signal, tree: bool) -> Result<(), SignalChildError> {
        self.raw(signal.as_raw(), tree)
    }

    /// Kills the child, or each process of its tree when `tree` holds.
    pub(crate) fn kill(&self, tree: bool) -> Result<(), SignalChildError> {
        self.raw(SIGKILL, tree)
    }

    fn raw(&self, signal: c_int, tree: bool) -> Result<(), SignalChildError> {
        let unreaped = self.locks.get(self.index as usize).ok_or(SignalChildError::Reaped)?;
        self.exit.signal(unreaped, signal, tree)
    }
}

/// No caller took the child, so no operation can use its pipes. A movable child owns its ends
/// directly. The drop of either child applies its end policy.
pub(super) fn abandon(resources: &mut super::Resources, held: Held) {
    if let Payload::Spawn {
        child: Some(Registered::Driver(child)),
        ..
    } = held.payload
    {
        if let Some(Ok(input)) = child.stdin {
            drop(resources.release(input.write.resource));
        }
        for output in [child.stdout, child.stderr].into_iter().flatten().flatten() {
            drop(resources.release(output.read.resource));
        }
    }
}

/// The output of a spawn: the child, or the error of the spawn.
pub(crate) fn spawned_child(result: i32, held: &mut Held) -> Option<io::Result<Child>> {
    Some(match registered(result, held) {
        Ok(Registered::Driver(child)) => Ok(child),
        #[cfg(movable_io)]
        Ok(Registered::Movable(_)) => Err(io::Error::from_raw_os_error(EIO)),
        Err(error) => Err(error),
    })
}

/// The output of the spawn of a movable child: its parts, or the error of the spawn.
#[cfg(movable_io)]
pub(crate) fn spawned_movable(result: i32, held: &mut Held) -> Option<io::Result<MovableChild>> {
    Some(registered(result, held).and_then(|registered| match registered {
        Registered::Movable(child) => Ok(child),
        Registered::Driver(_) => Err(io::Error::from_raw_os_error(EIO)),
    }))
}

/// The child that the end of a spawn registered, or the error of the spawn.
fn registered(result: i32, held: &mut Held) -> io::Result<Registered> {
    if result >= 0
        && let Payload::Spawn { child, .. } = &mut held.payload
        && let Some(child) = child.take()
    {
        return Ok(child);
    }
    Err(io::Error::from_raw_os_error(
        result.checked_neg().filter(|errno| *errno > 0).unwrap_or(EIO),
    ))
}

impl Driver {
    /// Spawns `command` as a child of the driver, with `options`. The spawn runs as a job of the
    /// blocking service of [`Driver::use_blocking`], because process creation blocks. The future
    /// gives the [`Child`] or a launch error. Each [`ChildPipe`] reports its own registration result.
    /// A failed pipe closes. You still get the child and all other streams.
    /// If you drop the future, the job still runs. The driver closes the unclaimed pipe ends
    /// and applies the child's [`End`].
    ///
    /// While its job runs, a spawn holds an operation slot, a job slot of the service, and three
    /// resource slots for the pipe ends. Each child holds a child slot ([`Config::children`]) until
    /// the driver reaps it, and an operation slot until its status is taken or it drops.
    ///
    /// [`Config::children`]: super::Config::children
    ///
    /// # Errors
    ///
    /// A refusal, with `command`, that gives [`Reason::Children`] when each child slot is in use,
    /// [`Reason::Blocking`] when the driver has no service or the service refused the job,
    /// [`Reason::Allocation`] when the allocator refused the job,
    /// [`Reason::Resources`] for fewer than three free resource slots, [`Reason::Unsupported`] on
    /// a kernel with no process descriptor, or [`Reason::Operations`] or [`Reason::Queue`] when
    /// the driver has no room for the operations.
    #[expect(
        clippy::result_large_err,
        reason = "a refusal gives the caller its `Command` back, which the design requires, and a refusal ends the call"
    )]
    pub fn spawn(
        &mut self,
        command: Command,
        options: ChildOptions,
    ) -> Result<Operation<'static, io::Result<Child>>, Refused<Command>> {
        let completion = self.start_spawn(command, options, Owner::Driver)?;
        Ok(Operation::new(completion, spawned_child))
    }

    /// Starts the spawn of `command` with `options` for a child of `owner`, as [`Driver::spawn`]
    /// does. A movable child takes no resource slot for its pipe ends.
    #[expect(
        clippy::result_large_err,
        reason = "a refusal gives the caller its `Command` back, which the design requires, and a refusal ends the call"
    )]
    pub(crate) fn start_spawn(
        &mut self,
        command: Command,
        options: ChildOptions,
        owner: Owner,
    ) -> Result<Completion, Refused<Command>> {
        #[expect(clippy::result_large_err, reason = "the refusal gives the command back")]
        let refuse = |reason, value| Err(Refused { reason, value });
        let Some(index) = self.children.free() else {
            return refuse(Reason::Children, command);
        };
        #[cfg(linux_kernel)]
        if !self.children.can_open_pidfd {
            if unsafe_call::open(std::process::id()).is_err() {
                return refuse(Reason::Unsupported, command);
            }
            self.children.can_open_pidfd = true;
        }
        let Some(submitter) = self.blocking.clone() else {
            return refuse(Reason::Blocking, command);
        };
        let streams = owner.streams(STREAMS);
        if !self.resources.reserve(streams) {
            return refuse(Reason::Resources, command);
        }
        // The exit operation starts with the spawn, so the end of the job always has its slot.
        let exit = match self.open_exit(index, 0) {
            Ok(exit) => exit,
            Err(reason) => {
                self.resources.unreserve(streams);
                return refuse(reason, command);
            }
        };
        let tag = Tag::new(None, Kind::Spawn(index));
        let job = SpawnJob {
            command,
            tree: options.tree,
        };
        #[expect(clippy::result_large_err, reason = "the refusal of the service gives the job back")]
        let held = move |job| match submitter.submit_spawn(job) {
            Ok(waiter) => Ok(Held {
                payload: Payload::Spawn { waiter, child: None },
                ..Held::default()
            }),
            Err(refused) => Err((super::file::blocking_reason(refused.reason), refused.job)),
        };
        match self.open_with(tag, 0, job, held) {
            Ok(id) => {
                self.children.claim(index, exit, options, owner);
                // At most one entry for each operation, so the capacity of the list holds it.
                self.jobs.push(id);
                Ok(self.completion(id, false).wake_on_drop())
            }
            Err((reason, job)) => {
                self.end_exit(exit);
                self.resources.unreserve(streams);
                refuse(reason, job.command)
            }
        }
    }

    /// Takes `child`, which the caller started, for example suspended or with its own launcher,
    /// with `options`. The driver sets the mode of each piped stream as for [`Driver::adopt_reader`]
    /// and [`Driver::adopt_writer`]. On Windows, a pipe with no overlapped I/O closes. Its
    /// [`ChildPipe`] reports [`Reason::Unsupported`]. The tree is [`Tree::Alone`], or on Linux and macOS
    /// `Tree::Made` when the hook of the caller made the child lead a group.
    ///
    /// # Errors
    ///
    /// A refusal, with `child`, that gives [`Reason::Children`] when each child slot is in use,
    /// [`Reason::Exited`] when the child ended and its status is in `child` (call its `wait`),
    /// `Reason::NoGroup` for `Tree::Made` and a child that does not lead its group,
    /// [`Reason::Resources`] when the driver has no resource slot for a pipe end,
    /// [`Reason::Unsupported`] for [`Tree::New`] or when the kernel gives no process descriptor,
    /// or [`Reason::Operations`] or [`Reason::Queue`] when the driver has no room for the operation.
    pub fn adopt_child(
        &mut self,
        child: std::process::Child,
        options: ChildOptions,
    ) -> Result<Child, Refused<std::process::Child>> {
        let streams = child.streams();
        let registration = self.adopt_into_slot(child, options, Owner::Driver, adopted)?;
        Ok(self.driver_child(registration, streams))
    }

    /// Takes the child of the process descriptor `process` (pidfd), with `options`: a child of
    /// this process that the caller started with a spawn path of its own, such as `clone3` with
    /// `CLONE_PIDFD` into a control group. The caller keeps its control group and its hook, and
    /// the driver reaps the child, reports its exit, and signals it through `process`. The child has
    /// no piped standard streams for the driver: adopt each pipe end with
    /// [`Driver::adopt_reader`] or [`Driver::adopt_writer`].
    ///
    /// The driver reads the process ID of the child from the descriptor, in its
    /// `/proc/self/fdinfo` file, and a look that reaps nothing (`waitid` with `WNOWAIT`) checks that
    /// the descriptor names an unreaped child of this process. A child that ended and that nothing
    /// reaped is such a child: its wait gives the status at once.
    ///
    /// # Errors
    ///
    /// A refusal, with `process`, that gives [`Reason::NotChild`] when the descriptor names no
    /// unreaped child of this process, [`Reason::NoGroup`] for [`Tree::Made`] and a child that does
    /// not lead its group, [`Reason::Unsupported`] for [`Tree::New`], when the kernel gives no
    /// process descriptor, or with no `/proc`, [`Reason::Children`] when each child slot is in use,
    /// or [`Reason::Operations`] or [`Reason::Queue`] when the driver has no room for the operation.
    #[cfg(linux_kernel)]
    pub fn adopt_pidfd(&mut self, process: OwnedFd, options: ChildOptions) -> Result<Child, Refused<OwnedFd>> {
        let registration = self.adopt_into_slot(process, options, Owner::Driver, adopted_pidfd)?;
        Ok(self.driver_child(registration, 0))
    }

    /// Takes the child of the process handle `process`, with the end `end`: a child that the
    /// caller started with a spawn path of its own, such as `CreateProcessW` with
    /// `CREATE_SUSPENDED`. The driver reports its exit through the wait completion packet of the
    /// port, kills it through `process`, and closes `process` at the reap. The handle can name a
    /// process that ended: its wait gives the exit code at once. The child has no piped standard
    /// streams for the driver: adopt each pipe end with [`Driver::adopt_reader`] or
    /// [`Driver::adopt_writer`].
    ///
    /// With `job`, the Job Object that holds the child is its tree: [`Driver::kill_tree`] and
    /// [`End::Kill`] end the job. The caller keeps the limits and the accounting of its job, and
    /// the driver changes neither. The driver closes `job` with `process`, at the reap or at
    /// teardown: to keep a handle of the job, give a duplicate ([`OwnedHandle::try_clone`]).
    ///
    /// # Errors
    ///
    /// A refusal, with `process` and `job`, that gives [`Reason::Access`] when `process` names no
    /// process or lacks `SYNCHRONIZE`, `PROCESS_QUERY_LIMITED_INFORMATION`, or `PROCESS_TERMINATE`,
    /// or when `job` lacks `JOB_OBJECT_QUERY` or `JOB_OBJECT_TERMINATE`, [`Reason::NoJob`] when
    /// `job` does not hold the child, [`Reason::Children`] when each child slot is in use, or
    /// [`Reason::Operations`] or [`Reason::Queue`] when the driver has no room for the operation.
    #[cfg(target_os = "windows")]
    pub fn adopt_process(
        &mut self,
        process: OwnedHandle,
        job: Option<OwnedHandle>,
        end: End,
    ) -> Result<Child, Refused<(OwnedHandle, Option<OwnedHandle>)>> {
        let options = ChildOptions::new().end(end);
        let registration = self.adopt_into_slot((process, job), options, Owner::Driver, adopted_process)?;
        Ok(self.driver_child(registration, 0))
    }

    /// Takes the child that `take` gives from `value` and the tree of `options`, with each of its
    /// piped standard streams, into a free child slot, for `owner`. A child of the driver reserves
    /// a resource slot for each stream. A refusal of `take` gives `value` back with its reason.
    pub(crate) fn adopt_into_slot<T: Streams>(
        &mut self,
        value: T,
        options: ChildOptions,
        owner: Owner,
        take: impl FnOnce(T, Tree) -> Result<Spawned, (Reason, T)>,
    ) -> Result<Registration, Refused<T>> {
        let refuse = |reason, value| Err(Refused { reason, value });
        let Some(index) = self.children.free() else {
            return refuse(Reason::Children, value);
        };
        let streams = owner.streams(value.streams());
        if !self.resources.reserve(streams) {
            return refuse(Reason::Resources, value);
        }
        let exit = match self.open_exit(index, 1) {
            Ok(exit) => exit,
            Err(reason) => {
                self.resources.unreserve(streams);
                return refuse(reason, value);
            }
        };
        let spawned = match take(value, options.tree) {
            Ok(spawned) => spawned,
            Err((reason, value)) => {
                self.end_exit(exit);
                self.resources.unreserve(streams);
                return refuse(reason, value);
            }
        };
        self.children.claim(index, exit, options, owner);
        let registration = self.register(index, exit, spawned);
        // Only our own commands request asynchronous pipes at creation.
        #[cfg(target_os = "windows")]
        let registration = registration.check_pipes(super::pipe::waits);
        Ok(registration)
    }

    /// Sends `signal` to `child`, so that a reused process ID is never the target: on Linux through
    /// its process descriptor. macOS has no process descriptor, so there the driver signals the
    /// process ID only while it holds the child unreaped, after a look that reaps nothing. A
    /// signal ends no wait: the wait ends when the child ends.
    ///
    /// # Errors
    ///
    /// [`SignalChildError::Reaped`] after the reap, also after a reap by another waiter of the
    /// process, and [`SignalChildError::System`] when the system refuses the signal.
    #[cfg(unix)]
    pub fn signal_child(&mut self, child: &Child, signal: Signal) -> Result<(), SignalChildError> {
        child.state.signal(self, signal)
    }

    /// Kills `child`, so that a reused process ID is never the target: with `SIGKILL`, as
    /// `Driver::signal_child` signals it, and on Windows through its process handle
    /// (`TerminateProcess`), whose exit code is then 1. A child that ended and that the driver has
    /// not reaped takes the kill with no change. The wait then gives the status.
    ///
    /// # Errors
    ///
    /// [`SignalChildError::Reaped`] after the reap, and [`SignalChildError::System`] when the
    /// system refuses the kill.
    pub fn kill_child(&mut self, child: &Child) -> Result<(), SignalChildError> {
        child.state.kill(self)
    }

    /// Sends `signal` to each process of the tree of `child` ([`Tree`]): its process group. The
    /// driver signals the group only while it holds the child unreaped, so the group
    /// ID cannot name another group.
    ///
    /// # Errors
    ///
    /// [`SignalChildError::NoTree`] for a child with no tree, [`SignalChildError::Reaped`] after
    /// the reap of the child, and [`SignalChildError::System`] when the system refuses the signal.
    #[cfg(unix)]
    pub fn signal_tree(&mut self, child: &Child, signal: Signal) -> Result<(), SignalChildError> {
        child.state.signal_tree(self, signal)
    }

    /// Kills each process of the tree of `child` ([`Tree`]): with `SIGKILL` to its process group,
    /// as `Driver::signal_tree` signals it, and on Windows through its Job Object
    /// (`TerminateJobObject`). The driver kills the tree only while it holds the child unreaped.
    ///
    /// # Errors
    ///
    /// [`SignalChildError::NoTree`] for a child with no tree, [`SignalChildError::Reaped`] after
    /// the reap of the child, and [`SignalChildError::System`] when the system refuses the kill.
    pub fn kill_tree(&mut self, child: &Child) -> Result<(), SignalChildError> {
        child.state.kill_tree(self)
    }

    /// Closes `child` now by its [`End`], as its drop does at the next turn: with [`End::Kill`],
    /// the driver kills the child, or each process of its tree, and then reaps it; with
    /// [`End::Keep`], the child runs on, and the driver reaps it when it ends.
    ///
    /// # Errors
    ///
    /// A refusal, with `child`, that gives [`Reason::Resource`] when another driver made the child.
    /// That driver applies the end at a close or a drop of the child.
    #[expect(
        clippy::result_large_err,
        reason = "a refused close returns the child with its streams intact"
    )]
    pub fn close_child(&mut self, child: Child) -> Result<(), Refused<Child>> {
        self.close_child_state(child.state).map_err(|refused| Refused {
            reason: refused.reason,
            value: Child {
                state: refused.value,
                ..child
            },
        })
    }

    /// A local caller keeps its pipe ends until the home applies the end policy.
    pub(crate) fn close_child_state(&mut self, child: ChildState) -> Result<(), Refused<ChildState>> {
        if child.id.driver != self.resources.driver {
            return Err(Refused {
                reason: Reason::Resource,
                value: child,
            });
        }
        drop(child);
        self.take_requests();
        Ok(())
    }

    /// Begins the exit operation of the child slot `index`, with room for `entries` entries.
    fn open_exit(&mut self, index: u32, entries: u32) -> Result<OpId, Reason> {
        let tag = Tag::new(None, Kind::Exit(index));
        let held = |()| Held {
            payload: Payload::Exit(sys::SigInfo::default()),
            ..Held::default()
        };
        self.open(tag, entries, (), held).map_err(|(reason, ())| reason)
    }

    /// Ends the exit operation `exit`, which never had its entry, with no consumer.
    fn end_exit(&mut self, exit: OpId) {
        // The operation runs, so the end of the interest gives no result.
        self.table.end_interest(exit);
        self.complete_now(exit, -ECANCELED);
    }

    /// Registers the child of `spawned` in the slot `index`: its handle, which goes under the lock
    /// of the slot, and the entry of its exit operation `exit`. A child that a movable type owns
    /// waits for its exit with a poll, so that the home reaps it under that lock. The queue has
    /// room for the entry. Gives the child with the parent ends of its piped standard streams.
    #[expect(unsafe_code, reason = "the entry of the exit operation names its own payload")]
    fn register(&mut self, index: u32, exit: OpId, spawned: Spawned) -> Registration {
        let Spawned { process, pid, pipes } = spawned;
        let child = number(&process);
        let (end, owner) = self
            .children
            .slot(index)
            .map_or((End::Keep, Owner::Driver), |slot| (slot.end, slot.owner));
        if let Some(unreaped) = self.children.unreaped(index) {
            let mut unreaped = lock(unreaped);
            // The tree of a child on Windows is its Job Object, also one that the caller gave.
            #[cfg(target_os = "windows")]
            {
                unreaped.tree = process.job.is_some();
            }
            (unreaped.process, unreaped.pid) = (Some(process), pid.cast_signed());
            unreaped.exit_index = exit.index();
        }
        let ring = self.report.route(Call::WaitChild) == Route::Ring && owner == Owner::Driver;
        // SAFETY: the entry names the status structure in the payload of `exit`, which stays in
        // its slot until the terminal event, and the descriptor, which the child slot keeps open
        // until that event. The caller made room in the queue.
        unsafe { self.push(exit, |held| exit_entry(ring, child, held)) };
        Registration {
            id: ChildId {
                driver: self.children.driver,
                index,
            },
            pid,
            exit: Exit::Waiting(self.completion(exit, end == End::Kill)),
            pipes: pipes.map(|end| end.map(Ok)),
        }
    }

    /// The child of the driver of `registration`: each pipe end becomes a resource of the driver,
    /// in one of the `reserved` resource slots, and the slots that no pipe end takes return.
    fn driver_child(&mut self, registration: Registration, reserved: u32) -> Child {
        let Registration {
            id,
            pid,
            exit,
            pipes: [stdin, stdout, stderr],
        } = registration;
        // The home has exclusive access through all three adoptions. Release this reservation once,
        // even if the backend refuses a pipe. Other spawns keep their reservations.
        self.resources.unreserve(reserved);
        let mut pipe = |end: Result<PipeEnd, _>, half| {
            self.resources
                .adopt_pipe(end?, half)
                .map_err(|(reason, _)| Refused::new(reason, ()))
        };
        let stdin = stdin.map(|end| {
            pipe(end, Half::Write).map(|resource| PipeWriter {
                write: WriteHalf { resource },
            })
        });
        let [stdout, stderr] = [stdout, stderr].map(|end| {
            end.map(|end| {
                pipe(end, Half::Read).map(|resource| PipeReader {
                    read: ReadHalf { resource },
                })
            })
        });
        Child {
            stdin,
            stdout,
            stderr,
            state: ChildState { id, pid, exit },
        }
    }

    /// The parts of the movable child of `registration`: each pipe end gets `O_NONBLOCK` as each
    /// worker of the backend needs it, and the lock of its slot lets a signal reach it from any
    /// thread. Windows pipe ends already support overlapped I/O.
    #[cfg(movable_io)]
    fn movable_child(&self, registration: Registration) -> MovableChild {
        #[cfg(unix)]
        let registration = registration
            .check_pipes(|fd| super::pipe::set_nonblocking(std::os::fd::AsFd::as_fd(fd), self.polls_pipes()));
        MovableChild {
            pid: registration.pid,
            exit: MovableExit {
                locks: alloc::sync::Arc::clone(&self.children.unreaped),
                index: registration.id.index,
                exit: registration.exit,
            },
            pipes: registration.pipes,
        }
    }

    /// The child of `registration` for the owner that its slot names: a child of the driver, or a
    /// movable child. The pipe ends of the child took `reserved` resource slots.
    fn registered(&mut self, registration: Registration, reserved: u32) -> Registered {
        #[cfg(movable_io)]
        if self.children.owner(registration.id.index) == Owner::Movable {
            self.resources.unreserve(reserved);
            return Registered::Movable(self.movable_child(registration));
        }
        Registered::Driver(self.driver_child(registration, reserved))
    }

    /// Applies the end of the job of the spawn `id` for the child slot `index`.
    pub(super) fn spawn_ended(&mut self, id: OpId, index: u32, ended: Result<io::Result<Spawned>, Failed>) {
        let Some(exit) = self.children.slot(index).map(|slot| slot.exit) else {
            return;
        };
        let spawned = match ended {
            Ok(Ok(spawned)) => spawned,
            failed => {
                let errno = match failed {
                    Ok(Err(error)) => error.raw_os_error().unwrap_or(EIO),
                    _ => EIO,
                };
                let streams = self.children.owner(index).streams(STREAMS);
                // A failed spawn never installed a process in the slot.
                self.children.return_slot(index);
                self.end_exit(exit);
                self.resources.unreserve(streams);
                self.complete_now(id, -errno);
                return;
            }
        };
        let reserved = self.children.owner(index).streams(STREAMS);
        let registration = self.register(index, exit, spawned);
        let child = self.registered(registration, reserved);
        if let Some(slot) = self.shared.entries.get(id.index() as usize) {
            slot.update(id, |held| {
                if let Some(Held {
                    payload: Payload::Spawn { child: place, .. },
                    ..
                }) = held
                {
                    *place = Some(child);
                }
            });
        }
        self.complete_now(id, 0);
    }

    /// Polls the job of the spawn `id`.
    pub(super) fn poll_spawn(&mut self, id: OpId, cx: &Context<'_>) -> Option<Result<io::Result<Spawned>, Failed>> {
        let mut ended = None;
        if let Some(slot) = self.shared.entries.get(id.index() as usize) {
            slot.update(id, |held| {
                if let Some(Held {
                    payload: Payload::Spawn { waiter, .. },
                    ..
                }) = held
                    && let Poll::Ready(result) = waiter.poll(cx)
                {
                    ended = Some(result);
                }
            });
        }
        ended
    }

    /// Polls again each exit operation whose poll ended before the status of its child was ready.
    /// On Linux, a child waits until its due time, and the timer of the children is armed for the
    /// earliest one. One that finds no room in the queue stays for the next turn.
    pub(super) fn poll_again(&mut self) {
        // Each harvest looks, and a list with an entry is rare: its work is a call of its own.
        if !self.children.again.is_empty() {
            self.poll_each_again();
        }
    }

    /// The work of [`poll_again`](Self::poll_again) for a list with an entry.
    #[cold]
    #[expect(unsafe_code, reason = "a poll names no memory")]
    fn poll_each_again(&mut self) {
        #[cfg(linux_kernel)]
        let (now, mut earliest) = (self.children.clock.now(), None::<Instant>);
        #[cfg_attr(
            not(linux_kernel),
            expect(unused_mut, reason = "only Linux passes over an entry, which waits for its due time")
        )]
        let mut index = 0;
        // Each step takes an entry out of the list or passes it, so the loop ends after at most
        // two steps for each entry.
        while let Some(&id) = self.children.again.get(index) {
            let (slot, unreaped) = match self.table.resources(id) {
                Some(&Tag {
                    kind: Kind::Exit(child),
                    ..
                }) => (self.children.slot(child), self.children.unreaped(child)),
                _ => (None, None),
            };
            // One clock gives each instant of the children, so their nanoseconds compare.
            #[cfg(linux_kernel)]
            if let Some(due) = slot
                .and_then(|slot| slot.due)
                .filter(|due| due.as_nanos() > now.as_nanos())
            {
                earliest = Some(earliest.map_or(due, |earliest| {
                    if due.as_nanos() < earliest.as_nanos() {
                        due
                    } else {
                        earliest
                    }
                }));
                index += 1;
                continue;
            }
            let poll = slot.zip(unreaped).and_then(|(slot, unreaped)| {
                let unreaped = lock(unreaped);
                unreaped.process.as_ref().map(|process| again_poll(slot, process))
            });
            if let Some(poll) = poll {
                let entry = poll.with_user_data(id.user_data());
                // SAFETY: a poll names no memory.
                if unsafe { super::push_now(&mut self.queue, &entry) }.is_err() {
                    return;
                }
            }
            self.children.again.swap_remove(index);
        }
        #[cfg(linux_kernel)]
        if let Some(earliest) = earliest {
            self.time_children(earliest.duration_since(now).unwrap_or(core::time::Duration::ZERO));
        }
    }

    /// Arms the timer of the children to end after `after`, when it has no earlier end, and polls
    /// it as a control entry when no poll of it is in flight. A poll that finds no room in the
    /// queue comes at the next turn.
    #[cfg(linux_kernel)]
    #[expect(unsafe_code, reason = "a poll names no memory")]
    fn time_children(&mut self, after: core::time::Duration) {
        let children = &mut self.children;
        // An end past the last instant of the clock never comes, and arms nothing.
        let Ok(end) = children.clock.now().checked_add(after) else {
            return;
        };
        if children.armed.is_none_or(|armed| end.as_nanos() < armed.as_nanos()) {
            unsafe_call::arm(&children.timer, after);
            children.armed = Some(end);
        }
        if !children.timing {
            let raw = std::os::fd::AsRawFd::as_raw_fd(&children.timer);
            let poll = Sqe::poll_readable(raw).with_user_data(super::CHILD_TIMER);
            // SAFETY: a poll names no memory.
            children.timing = unsafe { super::push_now(&mut self.queue, &poll) }.is_ok();
        }
    }
}

// Two attributes each, so that Clippy sees the test modules (`allow-unwrap-in-tests`).
#[cfg(test)]
#[cfg(all(not(loom), unix))]
pub(super) mod tests;
#[cfg(test)]
#[cfg(all(not(loom), target_os = "windows"))]
#[path = "process/windows_tests.rs"]
pub(super) mod windows_tests;
