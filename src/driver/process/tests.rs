//! Each test runs in a process of its own (nextest), so the children, the threads, and the signal
//! state of one test do not reach another.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::assert_matches;
use core::cell::RefCell;
use core::ffi::c_int;
use core::future::Future;
use core::mem::DropGuard;
use core::num::NonZeroU64;
use core::pin::{Pin, pin};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::io::{BufRead as _, BufReader};
#[cfg(linux_kernel)]
use std::os::fd::AsRawFd as _;
use std::os::unix::process::ExitStatusExt as _;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Instant;

use super::super::suite::{self, Backend};
#[cfg(linux_kernel)]
use super::super::tests::driver;
use super::super::tests::{Bound, drive, drive_until, drop_ready_spawn, numbered};
#[cfg(linux_kernel)]
use super::super::{Call, Route};
use super::super::{Config, Driver, ECANCELED, PipeReader, Reason, Signal};
use super::{Child, ChildOptions, End, SignalChildError, Tree, sys};
use crate::blocking::{self, Service};
use crate::buffer::{Backing, Buffer as _, Lease};
use crate::capacity::Budget;

/// `P_ALL` and `P_PID` (`include/uapi/linux/wait.h`, and `sys/wait.h` of macOS): a `waitid` of
/// each child, and of one process ID.
const P_ALL: c_int = 0;
const P_PID: c_int = 1;
const ECHILD: i32 = 10;

/// `ESRCH` (`include/uapi/asm-generic/errno-base.h`).
#[cfg(linux_kernel)]
const ESRCH: i32 = 3;

/// A driver on `backend` with a blocking service of one thread and `jobs` job slots, for its
/// spawns. The thread starts at once, so a count of the threads of the process before a spawn
/// already holds it.
fn with_service(config: Config, jobs: u32, backend: Backend) -> (Driver, Service) {
    let budget = Budget::new(NonZeroU64::new(64 << 20).expect("not 0"));
    let limits = blocking::Config::new()
        .threads(1)
        .started(1)
        .jobs(jobs)
        .stack(256 << 10);
    let service = Service::new(&budget, limits).expect("the test budget holds the service");
    let mut driver = suite::driver(config, backend);
    driver.use_blocking(service.submitter());
    (driver, service)
}

/// A command that runs `script` in the shell.
fn sh(script: &str) -> Command {
    let mut command = Command::new("sh");
    command.args(["-c", script]);
    command
}

/// A command that runs for 10 minutes, or until a signal ends it.
fn sleeper() -> Command {
    let mut command = Command::new("sleep");
    command.arg("600");
    command
}

/// Spawns `command` with `options` and drives the driver until the spawn ends.
fn spawn(driver: &mut Driver, command: Command, options: ChildOptions) -> Child {
    let spawn = driver
        .spawn(command, options)
        .expect("the test driver admits the spawn");
    drive(driver, spawn)
        .expect("the driver runs")
        .expect("the test host starts the command")
}

/// The state of the process `pid` for this process, as `waitid` shows it with no reap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    Running,
    Zombie,
    /// No child of this process has the process ID: something reaped it.
    Reaped,
}

#[expect(unsafe_code, reason = "the call writes only the structure that it gets")]
pub(crate) fn state(pid: u32) -> State {
    let mut info = sys::SigInfo::default();
    let options = sys::WEXITED | sys::WNOHANG | sys::WNOWAIT;
    // SAFETY: the call writes only `info`.
    match unsafe { sys::waitid(P_PID, pid, &raw mut info, options) } {
        0 if info.pid == 0 => State::Running,
        0 => State::Zombie,
        _ => {
            assert_eq!(std::io::Error::last_os_error().raw_os_error(), Some(ECHILD));
            State::Reaped
        }
    }
}

/// Turns nothing, and waits until `done` holds, at most 10 s. Gives whether it held.
fn wait_until(mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        if Instant::now() > deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(1));
    }
    true
}

/// Whether a child of this process ended and waits for its reap. The look reaps nothing.
#[expect(unsafe_code, reason = "the call writes only the structure that it gets")]
fn a_zombie_waits() -> bool {
    let mut info = sys::SigInfo::default();
    let options = sys::WEXITED | sys::WNOHANG | sys::WNOWAIT;
    // SAFETY: the call writes only `info`.
    (unsafe { sys::waitid(P_ALL, 0, &raw mut info, options) }) == 0 && info.pid != 0
}

/// The threads of this process.
#[cfg(linux_kernel)]
fn threads() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("the test host has procfs")
        .count()
}

/// The threads of this process: `pti_threadnum` of `struct proc_taskinfo` (`sys/proc_info.h`),
/// which `proc_pidinfo` of `libproc.h` writes for `PROC_PIDTASKINFO`.
#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "the call writes only the structure that it gets")]
fn threads() -> usize {
    const PROC_PIDTASKINFO: c_int = 4;
    /// Six `uint64_t` counts, then twelve `int32_t` counts, of which `pti_threadnum` is the tenth.
    #[repr(C)]
    struct TaskInfo {
        times: [u64; 6],
        counts: [i32; 12],
    }
    #[expect(unsafe_code, reason = "libSystem of macOS gives this function")]
    unsafe extern "C" {
        fn proc_pidinfo(pid: c_int, flavor: c_int, arg: u64, buffer: *mut core::ffi::c_void, size: c_int) -> c_int;
    }
    let mut info = TaskInfo {
        times: [0; 6],
        counts: [0; 12],
    };
    let size = c_int::try_from(size_of::<TaskInfo>()).expect("96 bytes");
    let pid = c_int::try_from(std::process::id()).expect("a process ID");
    // SAFETY: the call writes at most `size` bytes into `info`.
    let written = unsafe { proc_pidinfo(pid, PROC_PIDTASKINFO, 0, (&raw mut info).cast(), size) };
    assert_eq!(written, size, "proc_pidinfo");
    usize::try_from(info.counts[9]).expect("a count")
}

/// Whether this process catches or ignores `SIGCHLD`: bit 16 of `SigCgt` or of `SigIgn` in
/// `/proc/self/status`.
#[cfg(linux_kernel)]
fn sigchld_changed() -> bool {
    let status = std::fs::read_to_string("/proc/self/status").expect("the test host has procfs");
    status
        .lines()
        .filter_map(|line| line.strip_prefix("SigCgt:").or_else(|| line.strip_prefix("SigIgn:")))
        .map(|mask| u64::from_str_radix(mask.trim(), 16).expect("procfs gives a hexadecimal mask"))
        .any(|mask| mask & (1 << 16) != 0)
}

/// Whether this process catches or ignores `SIGCHLD` (20): its handler is not `SIG_DFL` (0) in
/// `struct sigaction` of `sys/signal.h`.
#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "the call writes only the structure that it gets")]
fn sigchld_changed() -> bool {
    #[repr(C)]
    struct SigAction {
        handler: usize,
        mask: u32,
        flags: c_int,
    }
    #[expect(unsafe_code, reason = "libSystem of macOS gives this function")]
    unsafe extern "C" {
        fn sigaction(sig: c_int, act: *const SigAction, oact: *mut SigAction) -> c_int;
    }
    let mut action = SigAction {
        handler: 0,
        mask: 0,
        flags: 0,
    };
    // SAFETY: a null `act` only reads the disposition into `action`.
    assert_eq!(unsafe { sigaction(20, core::ptr::null(), &raw mut action) }, 0);
    action.handler != 0
}

/// Whether the process `pid`, which is no child of this process, ends within 10 s: its process
/// descriptor becomes readable, or no process has its ID.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "a poll writes only the structure that it gets")]
fn ends(pid: u32) -> bool {
    let fd = match super::unsafe_call::open(pid) {
        Ok(fd) => fd,
        Err(error) => return error.raw_os_error() == Some(ESRCH),
    };
    let mut poll = crate::driver::sys::PollFd {
        fd: fd.as_raw_fd(),
        events: crate::driver::sys::POLLIN,
        revents: 0,
    };
    // SAFETY: the call writes only `poll`.
    (unsafe { crate::driver::sys::poll(&raw mut poll, 1, 10_000) }) == 1
}

/// Whether the process `pid`, which is no child of this process, ends within 10 s: no process has
/// its ID, after `launchd` reaped it. macOS has no process descriptor.
#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "a kill of signal 0 names no memory")]
fn ends(pid: u32) -> bool {
    let pid = c_int::try_from(pid).expect("a process ID");
    // SAFETY: `kill` names no memory, and signal 0 sends nothing.
    wait_until(|| unsafe { sys::kill(pid, 0) } != 0)
}

fn drive_to_reap(driver: &mut Driver, pid: u32) {
    drive_until(driver, |_| (state(pid) == State::Reaped).then_some(()))
        .unwrap_or_else(|| panic!("the child stays {:?}", state(pid)));
}

/// Receives on `reader` until the end of the stream.
async fn receive_all(driver: &RefCell<Driver>, reader: &mut PipeReader) -> Vec<u8> {
    let mut received = Vec::new();
    loop {
        let receive = driver
            .borrow_mut()
            .recv(reader, Backing::from(Vec::with_capacity(1 << 16)))
            .expect("the test driver has room");
        let (count, buffer) = receive.await.expect("the driver runs");
        if count.expect("the receive works") == 0 {
            return received;
        }
        received.extend_from_slice(buffer.bytes());
    }
}

/// The output of `future` when one poll gives it.
fn poll_ready<F: Future + ?Sized>(future: Pin<&mut F>, cx: &mut Context<'_>) -> Option<F::Output> {
    match future.poll(cx) {
        Poll::Ready(output) => Some(output),
        Poll::Pending => None,
    }
}

/// The exit status is the one of the child, the driver installs no `SIGCHLD` handler, and no
/// thread waits for the child. A second wait gives the same status at once.
pub(in crate::driver) fn a_child_exit_status_is_reported_once_with_no_sigchld_handler_and_no_helper_thread(
    backend: Backend,
) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let before = threads();
    let mut command = sh("read line; exit 3");
    command.stdin(Stdio::piped());
    let mut child = spawn(&mut driver, command, ChildOptions::new());
    assert!(poll_ready(pin!(child.wait()), &mut Context::from_waker(Waker::noop())).is_none());
    assert_eq!(threads(), before, "no thread waits for the child");
    assert!(!sigchld_changed(), "the disposition of SIGCHLD is the default");

    let stdin = child.stdin.take().expect("the command pipes its input").unwrap();
    let close = driver.close_writer(stdin).expect("the test driver has room");
    drive(&mut driver, close).expect("the driver runs");
    let status = drive(&mut driver, child.wait()).expect("the driver runs");
    let status = status.expect("the wait works");
    assert_eq!(status.code(), Some(3));
    assert_eq!(state(child.id()), State::Reaped);
    let again = poll_ready(pin!(child.wait()), &mut Context::from_waker(Waker::noop()));
    assert_matches!(again, Some(Ok(Ok(again))) if again == status);
    assert_eq!(threads(), before);
    assert!(!sigchld_changed());
}

/// A drop of the wait and of the child ends the interest only: the driver still reaps the child
/// when it ends, so no zombie remains.
pub(in crate::driver) fn a_dropped_wait_and_child_leave_no_zombie_after_the_exit(backend: Backend) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let mut command = sh("read line");
    command.stdin(Stdio::piped());
    let mut child = spawn(&mut driver, command, ChildOptions::new());
    let pid = child.id();
    let stdin = child.stdin.take().expect("the command pipes its input").unwrap();
    assert!(poll_ready(pin!(child.wait()), &mut Context::from_waker(Waker::noop())).is_none());
    drop(child);
    // The home applies the requests of the drop while the child still runs.
    let _turn = driver.turn().expect("a turn works");
    assert_eq!(state(pid), State::Running);

    let close = driver.close_writer(stdin).expect("the test driver has room");
    drive(&mut driver, close).expect("the driver runs");
    drive_to_reap(&mut driver, pid);
}

/// A drop of a spawn ends the interest only: the job of the blocking service still starts the
/// child, and the return of the job is the terminal event of the spawn. The driver then applies the
/// end policy of the child, as at a drop of the child: with [`End::Kill`], it kills the child and
/// reaps it. With either policy the driver must release the pipes that no caller received.
pub(in crate::driver) fn a_dropped_spawn_ends_at_the_return_of_its_job_and_its_child_ends_by_its_policy(
    backend: Backend,
) {
    let (mut driver, _service) = with_service(Config::new().resources(3), 4, backend);
    // The child writes its process ID into a pipe of the test, not into a pipe end of the driver.
    let (reader, writer) = std::io::pipe().expect("the test host makes a pipe");
    let mut command = sh("echo $$; exec sleep 600");
    command.stdin(Stdio::piped()).stdout(writer).stderr(Stdio::piped());
    let options = ChildOptions::new().end(End::Kill);
    drop(
        driver
            .spawn(command, options)
            .expect("the test driver admits the spawn"),
    );
    let mut line = String::new();
    BufReader::new(reader)
        .read_line(&mut line)
        .expect("the child writes its process ID");
    let pid = line.trim().parse::<u32>().expect("the child gives a process ID");
    drive_to_reap(&mut driver, pid);

    // This time the result is ready before the drop. Closing the input must let the kept child finish.
    let (reader, writer) = std::io::pipe().unwrap();
    let mut command = sh("echo $$ >&2; read line || echo eof >&2");
    command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(writer);
    drop_ready_spawn(&mut driver, command);
    let mut reader = BufReader::new(reader);
    line.clear();
    reader.read_line(&mut line).unwrap();
    let pid = line.trim().parse().unwrap();
    assert_eq!(state(pid), State::Reaped);
    line.clear();
    reader.read_line(&mut line).unwrap();
    assert_eq!(line, "eof\n");

    let mut next = spawn(&mut driver, sh("exit 19"), ChildOptions::new());
    assert_eq!(drive(&mut driver, next.wait()).unwrap().unwrap().code(), Some(19));
    assert_eq!(driver.teardown().expect("the teardown works").kept(), 0);
}

/// A wait for any child, or a `SIGCHLD` handler that reaps, would take the zombie of the test's
/// own child. The driver reaps only its own children: a spawned one and an adopted one.
pub(in crate::driver) fn the_driver_never_reaps_a_child_that_the_test_starts_itself(backend: Backend) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let mut own = Command::new("true").spawn().expect("the test host runs true");
    assert!(
        wait_until(|| state(own.id()) == State::Zombie),
        "the test's own child ends"
    );

    // The child waits for the end of its input, which the test keeps until after the adoption. A
    // child that ended before the adoption gets the refusal `Reason::Exited`.
    let mut adopted = sh("read line; exit 4")
        .stdin(Stdio::piped())
        .spawn()
        .expect("the test host runs sh");
    let input = adopted.stdin.take();
    let mut adopted = driver
        .adopt_child(adopted, ChildOptions::new())
        .expect("the test driver has room");
    drop(input);
    let status = drive(&mut driver, adopted.wait()).expect("the driver runs");
    assert_eq!(status.expect("the wait works").code(), Some(4));
    let mut spawned = spawn(&mut driver, sh("exit 5"), ChildOptions::new());
    let status = drive(&mut driver, spawned.wait()).expect("the driver runs");
    assert_eq!(status.expect("the wait works").code(), Some(5));

    assert_eq!(state(own.id()), State::Zombie);
    assert!(own.wait().expect("the test's own wait takes the status").success());
}

/// A refused pipe of an adopted child must leave all three slots of a pending spawn intact.
#[test]
fn a_failed_pipe_registration_preserves_another_spawns_reservations() {
    #[cfg(linux_kernel)]
    let backend = Backend::Epoll;
    #[cfg(target_vendor = "apple")]
    let backend = Backend::Kqueue;
    let config = Config::new().resources(5).delivery(super::super::Delivery::Controlled);
    let (mut driver, _service) = with_service(config, 1, backend);
    let mut command = sh("exit 0");
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let options = ChildOptions::new().end(End::Kill);
    let pending = driver.spawn(command, options).unwrap();

    // No turn can collect the spawn before the adoption. Closing the refused input releases the child.
    let child = sh("read line; printf k")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    driver.control().unwrap().fail_next_registration().unwrap();
    let mut adopted = driver.adopt_child(child, options).unwrap();
    assert_eq!(adopted.stdin.take().unwrap().unwrap_err().reason(), Reason::Register);
    assert!(adopted.stderr.is_none(), "the child inherited its error stream");
    let (read, write) = std::io::pipe().unwrap();
    let _reader = driver.adopt_reader(read.into()).unwrap();
    let refused = driver.adopt_writer(write.into()).unwrap_err();
    assert_eq!(refused.reason(), Reason::Resources);

    let mut spawned = drive(&mut driver, pending).unwrap().unwrap();
    assert_matches!(
        (&spawned.stdin, &spawned.stdout, &spawned.stderr),
        (Some(Ok(_)), Some(Ok(_)), Some(Ok(_)))
    );
    let mut output = adopted.stdout.take().unwrap().unwrap();
    let read = driver.recv(&mut output, Backing::from(Vec::with_capacity(1))).unwrap();
    let (count, bytes) = drive(&mut driver, read).unwrap();
    assert_eq!((count.unwrap(), bytes.bytes()), (1, &b"k"[..]));
    for child in [&mut spawned, &mut adopted] {
        assert!(drive(&mut driver, child.wait()).unwrap().unwrap().success());
    }
}

/// A spawn that finds each child slot in use, and one that finds the service full, refuse and
/// give the command back.
pub(in crate::driver) fn a_full_child_table_and_a_full_blocking_service_give_the_command_back(backend: Backend) {
    let (mut driver, service) = with_service(Config::new().children(1), 1, backend);
    let mut first = spawn(&mut driver, sleeper(), ChildOptions::new());
    let refused = driver
        .spawn(Command::new("true"), ChildOptions::new())
        .expect_err("each child slot is in use");
    assert_eq!(refused.reason(), Reason::Children);
    assert_eq!(refused.into_inner().get_program(), "true");
    driver.kill_child(&first).expect("the child runs");
    let status = drive(&mut driver, first.wait()).expect("the driver runs");
    assert_eq!(status.expect("the wait works").signal(), Some(9));

    // The one job slot of the service holds a job that waits for the test.
    let (release, held) = mpsc::channel::<()>();
    let mut job = service
        .submitter()
        .submit(move || held.recv().is_ok())
        .map_err(|refused| refused.reason())
        .expect("the service has a job slot");
    let refused = driver
        .spawn(Command::new("false"), ChildOptions::new())
        .expect_err("the service is full");
    assert_eq!(refused.reason(), Reason::Blocking);
    assert_eq!(refused.into_inner().get_program(), "false");
    release.send(()).expect("the job waits");
    job.wait_blocking().expect("the job returns");
}

/// Two spawns finish before the next turn. Each caller must get its own child after the driver clears the wake.
pub(in crate::driver) fn one_turn_collects_both_spawn_replies_after_the_worker_wakes_it(backend: Backend) {
    let (mut driver, service) = with_service(Config::new(), 4, backend);
    let worker = service.submitter();
    let (release, held) = mpsc::channel::<()>();
    let mut blocker = worker
        .submit(move || held.recv_timeout(Duration::from_secs(10)))
        .unwrap();
    let options = ChildOptions::new().end(End::Kill);
    let first = driver.spawn(sh("exit 17"), options).unwrap();
    driver.turn().unwrap();
    let second = driver.spawn(sh("exit 23"), options).unwrap();
    driver.turn().unwrap();

    // The only worker runs this job after it sends both replies.
    let mut last = worker.submit(|| ()).unwrap();
    release.send(()).unwrap();
    blocker.wait_blocking().unwrap().unwrap();
    last.wait_blocking().unwrap();
    driver.turn().unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let mut children =
        [first, second].map(|mut spawn| poll_ready(Pin::new(&mut spawn), &mut cx).unwrap().unwrap().unwrap());
    for (child, code) in children.iter_mut().zip([17, 23]) {
        assert_eq!(drive(&mut driver, child.wait()).unwrap().unwrap().code(), Some(code));
    }
}

/// A failed spawn returns the only slot. A signal to a reaped child cannot reach its replacement.
pub(in crate::driver) fn a_kill_ends_the_child_and_a_signal_after_the_reap_refuses(backend: Backend) {
    let (mut driver, _service) = with_service(Config::new().children(1), 4, backend);
    let options = ChildOptions::new().end(End::Kill);
    let missing = driver.spawn(Command::new("/dev/null/missing"), options).unwrap();
    drive(&mut driver, missing).unwrap().unwrap_err();
    let mut child = spawn(&mut driver, sleeper(), options);
    driver.kill_child(&child).expect("the child runs");
    // The driver can reuse the child slot before the caller takes the first status.
    let spawn = drive_until(&mut driver, |driver| match driver.spawn(sleeper(), options) {
        Ok(spawn) => Some(spawn),
        Err(refused) => {
            assert_eq!(refused.reason(), Reason::Children);
            None
        }
    })
    .expect("the driver returns the slot before the wait");
    let mut replacement = drive(&mut driver, spawn).unwrap().unwrap();
    assert_matches!(driver.kill_child(&child), Err(SignalChildError::Reaped));
    let status = drive(&mut driver, child.wait()).expect("the driver runs");
    assert_eq!(status.expect("the wait works").signal(), Some(9));
    let signal = driver.signal_child(&child, Signal::TERMINATE);
    assert_matches!(signal, Err(SignalChildError::Reaped));
    driver.kill_child(&replacement).unwrap();
    assert_eq!(
        drive(&mut driver, replacement.wait()).unwrap().unwrap().signal(),
        Some(9)
    );
}

/// Each driver spawns its first child in slot 0. On the other driver, a kill of
/// that child gives `OtherDriver`, and a close refuses with `Reason::Resource` and gives the child
/// back, so its drop does not ask its own driver for the kill of `End::Kill`. No child gets a kill.
/// Each child runs on until a kill of its own driver ends it.
pub(in crate::driver) fn a_child_of_another_driver_refuses_and_no_child_gets_the_kill() {
    let backend = cfg_select! {
        linux_kernel => Backend::Kernel,
        _ => Backend::Kqueue,
    };
    let (first, _first_service) = with_service(Config::new(), 4, backend);
    let (second, _second_service) = with_service(Config::new(), 4, backend);
    // The teardown kills and reaps each child of `End::Kill`, also after an assertion that fails.
    let mut drivers = DropGuard::new([first, second], |drivers| {
        for driver in drivers {
            drop(driver.teardown());
        }
    });
    let [first, second] = &mut *drivers;
    let mut command = sleeper();
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let theirs = spawn(first, command, ChildOptions::new().end(End::Kill));
    let mut ours = spawn(second, sleeper(), ChildOptions::new().end(End::Kill));

    assert_matches!(second.kill_child(&theirs), Err(SignalChildError::OtherDriver));
    let refused = second.close_child(theirs).unwrap_err();
    assert_eq!(refused.reason(), Reason::Resource);
    let mut theirs = refused.into_inner();
    assert_matches!(
        (&theirs.stdin, &theirs.stdout, &theirs.stderr),
        (Some(Ok(_)), Some(Ok(_)), Some(Ok(_)))
    );
    // A turn of the first driver applies a kill that a drop asked for.
    let _turn = first.turn().expect("a turn works");
    assert_eq!([theirs.id(), ours.id()].map(state), [State::Running; 2]);

    for (driver, child) in [(&mut *first, &mut theirs), (&mut *second, &mut ours)] {
        driver.kill_child(child).expect("the child runs");
        let status = drive(driver, child.wait()).expect("the driver runs");
        assert_eq!(status.expect("the wait works").signal(), Some(9));
    }
}

/// A shell that starts a grandchild, gives its process ID on its output, and waits for it.
fn with_grandchild() -> Command {
    let mut command = sh("sleep 600 & echo $!; wait");
    command.stdout(Stdio::piped());
    command
}

/// The process ID of the grandchild that the shell of [`with_grandchild`] gives on its output.
fn grandchild(driver: &mut Driver, child: &mut Child) -> u32 {
    let mut stdout = child.stdout.take().expect("the command pipes its output").unwrap();
    let mut line = Vec::new();
    while !line.ends_with(b"\n") {
        let receive = driver
            .recv(&mut stdout, Backing::from(Vec::with_capacity(64)))
            .expect("the test driver has room");
        let (count, buffer) = drive(driver, receive).expect("the driver runs");
        assert!(count.expect("the receive works") > 0, "the shell gives the grandchild");
        line.extend_from_slice(buffer.bytes());
    }
    let grandchild = core::str::from_utf8(&line).expect("text").trim().parse::<u32>();
    grandchild.expect("a process ID")
}

/// A tree kill ends each process of the group of the child, also a grandchild. A tree signal
/// after the reap of the leader refuses, because its group ID can name another group then.
pub(in crate::driver) fn a_tree_kill_ends_a_grandchild_and_a_tree_signal_after_the_reap_refuses(backend: Backend) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let mut child = spawn(&mut driver, with_grandchild(), ChildOptions::new().tree(Tree::New));
    let grandchild = grandchild(&mut driver, &mut child);

    driver.kill_tree(&child).expect("the leader runs");
    let status = drive(&mut driver, child.wait()).expect("the driver runs");
    assert_eq!(status.expect("the wait works").signal(), Some(9));
    assert!(ends(grandchild), "the grandchild ends");
    let signal = driver.signal_tree(&child, Signal::TERMINATE);
    assert_matches!(signal, Err(SignalChildError::Reaped));
}

/// The input and both outputs are separate pipe ends, so the caller writes the input while both
/// outputs drain, and no full pipe stops the child.
pub(in crate::driver) fn the_caller_writes_the_input_while_both_outputs_drain(backend: Backend) {
    let (driver, _service) = with_service(Config::new(), 4, backend);
    let driver = RefCell::new(driver);
    // Not `tee /dev/stderr`: the `tee` of uutils 0.10.0 aborts when its user holds so many pipes that
    // Linux makes the next ones smaller than 64 KiB.
    let mut command = sh("head -c 1048576 /dev/zero >&2 & cat; wait");
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = spawn(&mut driver.borrow_mut(), command, ChildOptions::new());
    let input = numbered(0, 1 << 20);
    let mut stdin = child.stdin.take().expect("the command pipes its input").unwrap();
    let mut stdout = child.stdout.take().expect("the command pipes its output").unwrap();
    let mut stderr = child.stderr.take().expect("the command pipes its error").unwrap();
    let write = async {
        let mut sent = 0;
        while sent < input.len() {
            let chunk = input.iter().skip(sent).take(1 << 16).copied().collect::<Vec<u8>>();
            let send = driver
                .borrow_mut()
                .send(&mut stdin, Lease::from(chunk))
                .expect("the test driver has room");
            sent += send.await.expect("the driver runs").0.expect("the send works");
        }
        let close = driver
            .borrow_mut()
            .close_writer(stdin)
            .expect("the test driver has room");
        close.await.expect("the driver runs");
    };
    let mut write = pin!(write);
    let mut out = pin!(receive_all(&driver, &mut stdout));
    let mut err = pin!(receive_all(&driver, &mut stderr));
    let (mut wrote, mut output, mut error) = (false, None, None);
    let mut cx = Context::from_waker(Waker::noop());
    let bound = Bound::new();
    while !wrote || output.is_none() || error.is_none() {
        let more = driver.borrow_mut().turn().expect("a turn works").more();
        wrote = wrote || poll_ready(write.as_mut(), &mut cx).is_some();
        output = output.or_else(|| poll_ready(out.as_mut(), &mut cx));
        error = error.or_else(|| poll_ready(err.as_mut(), &mut cx));
        if !more && !(wrote && output.is_some() && error.is_some()) {
            bound.wait(&mut driver.borrow_mut(), || {
                format!(
                    "the write ({wrote}) and the receives of stdout ({}) and stderr ({})",
                    output.is_some(),
                    error.is_some()
                )
            });
        }
    }
    assert!(output.as_ref() == Some(&input), "the output is the input");
    let whole = error.is_some_and(|error| error.len() == 1 << 20 && error.iter().all(|byte| *byte == 0));
    assert!(whole, "the error stream has each zero of the child");
    let status = drive(&mut driver.borrow_mut(), child.wait()).expect("the driver runs");
    assert!(status.expect("the wait works").success());
}

/// With [`End::Keep`], a close and a drop leave the child running, and teardown counts each one.
#[expect(
    unsafe_code,
    reason = "a kill names no memory, and the wait writes only its structure"
)]
pub(in crate::driver) fn the_keep_policy_leaves_a_closed_and_a_dropped_child_running_and_teardown_counts_them(
    backend: Backend,
) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let closed = spawn(&mut driver, sleeper(), ChildOptions::new());
    let dropped = spawn(&mut driver, sleeper(), ChildOptions::new());
    let pids = [closed.id(), dropped.id()];
    driver.close_child(closed).expect("the driver made the child");
    drop(dropped);
    // A turn applies the requests of the drop.
    let _turn = driver.turn().expect("a turn works");
    assert_eq!(pids.map(state), [State::Running; 2]);
    assert_eq!(driver.teardown().expect("the teardown works").kept(), 2);
    assert_eq!(pids.map(state), [State::Running; 2]);

    // The driver no longer owns them, so the test ends them.
    for pid in pids {
        // SAFETY: `kill` names no memory.
        assert_eq!(unsafe { sys::kill(pid.cast_signed(), 9) }, 0);
        let mut info = sys::SigInfo::default();
        // SAFETY: the call writes only `info`.
        assert_eq!(unsafe { sys::waitid(P_PID, pid, &raw mut info, sys::WEXITED) }, 0);
    }
}

/// With [`End::Kill`], a close kills the child, and the driver reaps it.
pub(in crate::driver) fn the_kill_policy_close_kills_and_reaps_the_child(backend: Backend) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let options = ChildOptions::new().end(End::Kill);
    let child = spawn(&mut driver, sleeper(), options);
    let pid = child.id();
    driver.close_child(child).expect("the driver made the child");
    drive_to_reap(&mut driver, pid);
    assert_eq!(driver.teardown().expect("the teardown works").kept(), 0);
}

/// With [`End::Kill`], a teardown kills a child that runs, and it returns after the reap.
pub(in crate::driver) fn a_teardown_kills_and_reaps_a_child_of_the_kill_policy(backend: Backend) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let child = spawn(&mut driver, sleeper(), ChildOptions::new().end(End::Kill));
    assert_eq!(driver.teardown().expect("the teardown works").kept(), 0);
    assert_eq!(state(child.id()), State::Reaped);
}

/// A child that ends before the driver registers its exit still has its exit reported once: on
/// kqueue, the registration then finds no process, and the home takes the status at once. The
/// spawn ends its job, and the child its run, before the turn that registers the exit.
pub(in crate::driver) fn a_child_that_ends_before_its_registration_has_its_exit_reported_once(backend: Backend) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let spawn = driver
        .spawn(sh("exit 6"), ChildOptions::new())
        .expect("the test driver admits the spawn");
    assert!(wait_until(a_zombie_waits), "the child ends before the next turn");
    let mut child = drive(&mut driver, spawn)
        .expect("the driver runs")
        .expect("the test host starts the command");
    let status = drive(&mut driver, child.wait()).expect("the driver runs");
    assert_eq!(status.expect("the wait works").code(), Some(6));
    assert_eq!(state(child.id()), State::Reaped);
}

/// With `SIGCHLD` ignored, the kernel reaps each child at its end, so the status is lost for the
/// driver: the wait ends with `ECHILD`, and it does not wait for a status that cannot come. On
/// macOS, the exit event can come before the kernel reaps the child, so the driver waits again
/// with its bound.
pub(in crate::driver) fn an_ignored_sigchld_ends_the_wait_with_echild(backend: Backend) {
    /// `SIGCHLD`.
    #[cfg(linux_kernel)]
    const SIGCHLD: c_int = 17;
    #[cfg(target_vendor = "apple")]
    const SIGCHLD: c_int = 20;
    crate::driver::signal::tests::ignore(SIGCHLD);
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let mut command = sh("read line; exit 3");
    command.stdin(Stdio::piped());
    let mut child = spawn(&mut driver, command, ChildOptions::new());
    let stdin = child.stdin.take().expect("the command pipes its input").unwrap();
    let close = driver.close_writer(stdin).expect("the test driver has room");
    drive(&mut driver, close).expect("the driver runs");
    let status = drive(&mut driver, child.wait()).expect("the driver runs");
    let error = status.expect_err("the kernel took the status");
    assert_eq!(error.raw_os_error(), Some(ECHILD));
}

/// The test whose roles the child and the tracer of [`traced`] run.
#[cfg(linux_kernel)]
const TRACED: &str =
    "driver::suite::operation::epoll::a_child_whose_status_a_tracer_holds_does_not_make_the_driver_spin";

/// The variable that names the role: `child`, or the process ID that the tracer seizes.
#[cfg(linux_kernel)]
const TRACED_ROLE: &str = "RSASYNC_TRACED_ROLE";

/// A child of `driver` with `options`, and the tracer that seized it. The child ends when its input
/// ends. The tracer holds the status of the child until its own input ends.
#[cfg(linux_kernel)]
fn traced(driver: &mut Driver, options: ChildOptions) -> (Child, std::process::Child) {
    let role = |role: &str| {
        let mut command = Command::new(std::env::current_exe().expect("the test binary"));
        // `--nocapture`: libtest keeps the output of a test from its pipe otherwise.
        command.args(["--exact", TRACED, "--nocapture"]).env(TRACED_ROLE, role);
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        command
    };
    let child = spawn(driver, role("child"), options);
    let mut tracer = role(&format!("{}", child.id()))
        .stdout(Stdio::piped())
        .spawn()
        .expect("the test host runs the tracer");
    let mut lines = BufReader::new(tracer.stdout.take().expect("the tracer pipes its output")).lines();
    assert!(
        lines.any(|line| line.is_ok_and(|line| line == "seized")),
        "the tracer seizes the child"
    );
    (child, tracer)
}

/// Whether the child `pid` ended and a tracer holds its status, which `waitid` does not show.
#[cfg(linux_kernel)]
fn held_by_tracer(pid: u32) -> bool {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).expect("procfs");
    stat.rsplit_once(") ").is_some_and(|(_, rest)| rest.starts_with('Z')) && state(pid) == State::Running
}

/// A teardown waits for a status that comes after the exit event: it polls again until the tracer
/// gives the status of the killed child back, and then reaps the child.
#[cfg(linux_kernel)]
pub(in crate::driver) fn a_teardown_reaps_a_killed_child_whose_status_comes_late(backend: Backend) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let (child, mut tracer) = traced(&mut driver, ChildOptions::new().end(End::Kill));
    let (pid, hold) = (child.id(), tracer.stdin.take());
    let release = thread::spawn(move || {
        assert!(wait_until(|| held_by_tracer(pid)), "the teardown kills the child");
        // The teardown finds no status in this time.
        thread::sleep(Duration::from_millis(50));
        drop(hold);
    });
    assert_eq!(driver.teardown().expect("the teardown works").kept(), 0);
    assert_eq!(state(pid), State::Reaped);
    release.join().expect("the tracer held the status");
    assert!(tracer.wait().expect("the tracer ends").success());
}

/// A child whose status a tracer holds after its exit does not make the driver spin. Its process
/// descriptor is readable, and each poll of the driver finds no status, so the driver waits with
/// the backoff of its children before each poll: from 100 µs, doubling to 10 ms, then one poll
/// each 10 ms. A driver that polls again at once turns thousands of times in `WINDOW`. The child
/// lets any process of its user trace it (`PR_SET_PTRACER_ANY`), so the tracer needs no
/// privilege. On io_uring from Linux 6.7, `IORING_OP_WAITID` waits in the kernel and makes no poll.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the calls name no memory, or only the status that they write")]
pub(in crate::driver) fn a_child_whose_status_a_tracer_holds_does_not_make_the_driver_spin(backend: Backend) {
    const WINDOW_MS: u64 = 300;
    /// `prctl` and `ptrace` requests (`include/uapi/linux/prctl.h` and `ptrace.h`), and the
    /// option of `waitpid` that waits for a traced process that is no child (`__WALL`).
    const PR_SET_PTRACER: c_int = 0x5961_6D61;
    const PR_SET_PTRACER_ANY: core::ffi::c_ulong = core::ffi::c_ulong::MAX;
    const PTRACE_SEIZE: c_int = 0x4206;
    const WALL: c_int = 0x4000_0000;
    #[expect(unsafe_code, reason = "the C library of each Linux target gives these functions")]
    unsafe extern "C" {
        fn prctl(option: c_int, ...) -> c_int;
        fn ptrace(request: c_int, ...) -> core::ffi::c_long;
        fn waitpid(pid: c_int, status: *mut c_int, options: c_int) -> c_int;
    }
    match std::env::var(TRACED_ROLE).as_deref() {
        // The child lets a tracer in, and it ends when its input ends.
        Ok("child") => {
            // SAFETY: the option names no memory.
            let allowed = unsafe { prctl(PR_SET_PTRACER, PR_SET_PTRACER_ANY, 0_u64, 0_u64, 0_u64) };
            // A kernel with no Yama, such as that of Docker Desktop, has no such option
            // (`EINVAL`), and no rule of Yama stops the tracer.
            let error = std::io::Error::last_os_error();
            assert!(
                allowed == 0 || error.kind() == std::io::ErrorKind::InvalidInput,
                "prctl: {error}"
            );
            std::io::copy(&mut std::io::stdin(), &mut std::io::sink()).expect("the child reads its input");
            std::process::exit(7);
        }
        // The tracer seizes the child, holds its status while its own input lasts, and then takes
        // the status, which goes on to the parent.
        Ok(pid) => {
            let pid = pid.parse::<c_int>().expect("a process ID");
            let null = core::ptr::null_mut::<core::ffi::c_void>();
            let seize = || {
                // SAFETY: a seize names no memory.
                unsafe { ptrace(PTRACE_SEIZE, pid, null, null) == 0 }
            };
            assert!(
                wait_until(seize),
                "the tracer seizes the child: {}",
                std::io::Error::last_os_error()
            );
            std::println!("seized");
            std::io::copy(&mut std::io::stdin(), &mut std::io::sink()).expect("the tracer reads its input");
            let mut status = 0;
            // SAFETY: the call writes only `status`.
            assert_eq!(unsafe { waitpid(pid, &raw mut status, WALL) }, pid);
            std::process::exit(0);
        }
        Err(_) => {}
    }
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let (mut child, mut tracer) = traced(&mut driver, ChildOptions::new());

    // The child ends, and the tracer holds its status.
    let stdin = child.stdin.take().expect("the command pipes its input").unwrap();
    let close = driver.close_writer(stdin).expect("the test driver has room");
    drive(&mut driver, close).expect("the driver runs");
    let deadline = Instant::now() + Duration::from_millis(WINDOW_MS);
    let wake = driver.wake_handle();
    let ticker = thread::spawn(move || {
        thread::sleep(Duration::from_millis(WINDOW_MS));
        wake.wake();
    });
    let mut turns = 0_u64;
    while Instant::now() < deadline {
        let more = driver.turn().expect("a turn works").more();
        turns += 1;
        if !more && Instant::now() < deadline {
            driver.wait().expect("a wait works");
        }
    }
    ticker.join().expect("the ticker ends");
    // The child ended and nothing reaped it, so its descriptor is readable and each poll missed.
    assert!(
        held_by_tracer(child.id()),
        "the tracer holds the status of the ended child"
    );
    // Seven waits take 12.7 ms, and then one poll comes each 10 ms. Each poll takes three turns:
    // the end of the timer, the poll of the descriptor, which finds no status, and the next poll
    // of the timer. The bound allows twice that. A driver that polls again at once turns thousands
    // of times.
    let polls = 8 + WINDOW_MS / 10;
    assert!(turns <= 6 * polls, "{turns} turns in {WINDOW_MS} ms");

    // The tracer gives the status back, and the wait gives it.
    drop(tracer.stdin.take());
    let status = drive(&mut driver, child.wait()).expect("the driver runs");
    assert_eq!(status.expect("the wait works").code(), Some(7));
    assert!(tracer.wait().expect("the tracer ends").success());
}

/// The release of the kernel of the test host, and its major and minor numbers.
#[cfg(linux_kernel)]
fn kernel() -> (String, (u32, u32)) {
    let release = std::fs::read_to_string("/proc/sys/kernel/osrelease").expect("the test host has procfs");
    let mut numbers = release.split(['.', '-']).map(|part| part.parse::<u32>().unwrap_or(0));
    let version = (numbers.next().unwrap_or(0), numbers.next().unwrap_or(0));
    (String::from(release.trim()), version)
}

/// The report names the wait path of the kernel: `IORING_OP_WAITID` from Linux 6.7, and a poll of
/// the process descriptor before.
#[cfg(linux_kernel)]
#[test]
fn the_report_names_the_wait_path_of_the_kernel() {
    let (release, version) = kernel();
    let route = driver(Config::new()).report().route(Call::WaitChild);
    std::println!("Linux {release}: the wait of a child takes {route:?}");
    let expected = if version >= (6, 7) { Route::Ring } else { Route::Poll };
    assert_eq!(route, expected);
}

/// The report names the wait path of a pipe on the kernel: on Linux 6.1, whose ring reads a pipe
/// that blocks only on a kernel worker thread, a poll and then a call, and on Linux 7.0 the ring.
/// The kernels between them are on no host of the tests, so the test only prints their path.
#[cfg(linux_kernel)]
#[test]
fn the_report_names_the_wait_path_of_a_pipe_on_the_kernel() {
    let (release, version) = kernel();
    let route = driver(Config::new()).report().route(Call::PipeData);
    std::println!("Linux {release}: a pipe receive or send takes {route:?}");
    match version {
        (6, 1) => assert_eq!(route, Route::Poll),
        version if version >= (7, 0) => assert_eq!(route, Route::Ring),
        _ => {}
    }
}

/// The kernel worker threads of this process: `iou-wrk-<thread>` in `/proc/self/task/*/comm`.
#[cfg(linux_kernel)]
pub(in crate::driver) fn kernel_workers() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("the test host has procfs")
        .filter_map(|task| std::fs::read_to_string(task.ok()?.path().join("comm")).ok())
        .filter(|name| name.starts_with("iou-wrk"))
        .count()
}

#[cfg(linux_kernel)]
/// A future of a test, which borrows the driver of the test.
type Task<'a, T> = Pin<alloc::boxed::Box<dyn Future<Output = T> + 'a>>;

#[cfg(linux_kernel)]
/// Turns the driver and polls each of `tasks` until each one gave its output.
fn drive_all<T>(driver: &RefCell<Driver>, tasks: &mut [Task<'_, T>]) -> Vec<T> {
    let mut outputs: Vec<Option<T>> = tasks.iter().map(|_| None).collect();
    let mut cx = Context::from_waker(Waker::noop());
    let bound = Bound::new();
    loop {
        let more = driver.borrow_mut().turn().expect("a turn works").more();
        for (task, output) in tasks.iter_mut().zip(&mut outputs) {
            if output.is_none() {
                *output = poll_ready(task.as_mut(), &mut cx);
            }
        }
        let left = outputs.iter().filter(|output| output.is_none()).count();
        if left == 0 {
            return outputs.into_iter().flatten().collect();
        }
        if !more {
            bound.wait(&mut driver.borrow_mut(), || format!("{left} tasks wait"));
        }
    }
}

/// 256 children each hold a waiting receive on their output and on their error for 1 s, and no
/// kernel worker thread waits for them: the `iou-wrk` threads of the process are no more than
/// with no child. Each output then arrives complete and in order. The children share one input
/// pipe, so the test holds 3 descriptors for each child, below the usual limit of 1024.
#[cfg(linux_kernel)]
pub(in crate::driver) fn waiting_receives_of_256_children_hold_no_kernel_worker_and_each_output_arrives_in_order(
    backend: Backend,
) {
    const CHILDREN: u32 = 256;
    let config = Config::new()
        .submissions(1024)
        .operations(2048)
        .resources(1024)
        .children(CHILDREN);
    let (driver, _service) = with_service(config, 4, backend);
    let driver = RefCell::new(driver);
    let before = kernel_workers();
    let (input, start) = std::io::pipe().expect("the test host makes a pipe");
    let mut children: Vec<Child> = (0..CHILDREN)
        .map(|_| {
            let mut command = sh("read line; seq 1 5000; seq 5001 10000 >&2");
            let input = input.try_clone().expect("the test host clones the read end");
            command.stdin(input).stdout(Stdio::piped()).stderr(Stdio::piped());
            spawn(&mut driver.borrow_mut(), command, ChildOptions::new())
        })
        .collect();
    drop(input);
    let mut outputs: Vec<PipeReader> = children
        .iter_mut()
        .flat_map(|child| [child.stdout.take(), child.stderr.take()])
        .map(|end| end.expect("the command pipes its outputs").unwrap())
        .collect();
    let mut receives: Vec<Task<'_, Vec<u8>>> = outputs
        .iter_mut()
        .map(|reader| alloc::boxed::Box::pin(receive_all(&driver, reader)) as Task<'_, Vec<u8>>)
        .collect();
    // Each receive starts, and a turn gives its entry to the kernel. Each child waits for the end
    // of its input, so each receive waits.
    let mut cx = Context::from_waker(Waker::noop());
    for receive in &mut receives {
        assert!(poll_ready(receive.as_mut(), &mut cx).is_none());
    }
    driver.borrow_mut().turn().expect("a turn works");
    thread::sleep(Duration::from_secs(1));
    let during = kernel_workers();
    assert!(
        during <= before,
        "{during} kernel worker threads, and {before} with no child"
    );

    // The end of the input ends the wait of each child.
    drop(start);
    let received = drive_all(&driver, &mut receives);
    let numbers = |range: core::ops::RangeInclusive<u32>| range.map(|number| format!("{number}\n")).collect::<String>();
    let expected = [numbers(1..=5000), numbers(5001..=10000)];
    for (index, bytes) in received.iter().enumerate() {
        assert!(
            *bytes == expected[index % 2].as_bytes(),
            "the output {index} is complete and in order"
        );
    }
    for child in &mut children {
        let status = drive(&mut driver.borrow_mut(), child.wait()).expect("the driver runs");
        assert!(status.expect("the wait works").success());
    }
}

/// A cancel ends a waiting receive of the output of a child at once: the child writes nothing
/// before the next input. The next receive on the same end gets the bytes that the child writes
/// after the cancel.
pub(in crate::driver) fn a_cancel_ends_a_waiting_pipe_receive_at_once_and_the_next_receive_gets_the_later_bytes(
    backend: Backend,
) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let mut command = sh("read line; echo \"$line\"");
    command.stdin(Stdio::piped()).stdout(Stdio::piped());
    let mut child = spawn(&mut driver, command, ChildOptions::new());
    let mut stdin = child.stdin.take().expect("the command pipes its input").unwrap();
    let mut stdout = child.stdout.take().expect("the command pipes its output").unwrap();
    let receive = driver
        .recv(&mut stdout, Backing::from(Vec::with_capacity(64)))
        .expect("the test driver has room");
    let mut receive = pin!(receive);
    assert!(poll_ready(receive.as_mut(), &mut Context::from_waker(Waker::noop())).is_none());
    driver.turn().expect("a turn works");
    receive.cancel();
    let (count, _buffer) = drive(&mut driver, receive).expect("the driver runs");
    assert_eq!(
        count.expect_err("the cancel ended the receive").raw_os_error(),
        Some(ECANCELED)
    );

    let send = driver
        .send(&mut stdin, Lease::from(b"later\n".to_vec()))
        .expect("the test driver has room");
    let (sent, _lease) = drive(&mut driver, send).expect("the driver runs");
    assert_eq!(sent.expect("the send works"), 6);
    let receive = driver
        .recv(&mut stdout, Backing::from(Vec::with_capacity(64)))
        .expect("the test driver has room");
    let (count, buffer) = drive(&mut driver, receive).expect("the driver runs");
    assert_eq!(
        (count.expect("the receive works"), buffer.bytes()),
        (6, &b"later\n"[..])
    );
    let status = drive(&mut driver, child.wait()).expect("the driver runs");
    assert!(status.expect("the wait works").success());
    let close = driver.close_writer(stdin).expect("the test driver has room");
    drive(&mut driver, close).expect("the driver runs");
    let close = driver.close_reader(stdout).expect("the test driver has room");
    drive(&mut driver, close).expect("the driver runs");
}

#[expect(unsafe_code, reason = "the C library of each Unix target gives this function")]
unsafe extern "C" {
    /// `pid_t setsid(void)`: the caller leads a new session and a new process group.
    fn setsid() -> c_int;
}

/// `command`, whose hook makes the child lead a new session and group, as a caller's own hook
/// does.
#[expect(unsafe_code, reason = "the hook calls only `setsid`, which is safe after a fork")]
fn in_own_session(mut command: Command) -> Command {
    // SAFETY: `setsid` is async-signal-safe and allocates nothing.
    unsafe {
        std::os::unix::process::CommandExt::pre_exec(&mut command, || {
            if setsid() < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    command
}

/// A tree that the hook of the caller made, given at a spawn and at an adoption: a tree kill ends
/// the child and its grandchild. A child that leads no group of its own is refused at its
/// adoption and given back, and at its spawn it is killed and reaped, and the spawn gives
/// `EINVAL`.
pub(in crate::driver) fn a_tree_that_the_caller_made_ends_with_its_grandchild_and_a_child_with_no_group_is_refused(
    backend: Backend,
) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let made = ChildOptions::new().tree(Tree::Made);
    let mut spawned = spawn(&mut driver, in_own_session(with_grandchild()), made);
    let adopted = in_own_session(with_grandchild())
        .spawn()
        .expect("the test host starts the shell");
    // The spawn of the standard library returns after the exec, so the hook ran.
    let mut adopted = driver.adopt_child(adopted, made).expect("the child leads its group");
    for child in [&mut spawned, &mut adopted] {
        let grandchild = grandchild(&mut driver, child);
        driver.kill_tree(child).expect("the leader runs");
        let status = drive(&mut driver, child.wait()).expect("the driver runs");
        assert_eq!(status.expect("the wait works").signal(), Some(9));
        assert!(ends(grandchild), "the grandchild ends");
    }

    let alone = sleeper().spawn().expect("the test host starts the sleeper");
    let pid = alone.id();
    let refused = driver.adopt_child(alone, made).expect_err("the child leads no group");
    assert_eq!(refused.reason(), Reason::NoGroup);
    let mut alone = refused.into_inner();
    assert_eq!((alone.id(), state(pid)), (pid, State::Running));
    alone.kill().expect("the sleeper runs");
    alone.wait().expect("the test reaps the sleeper");

    let spawn = driver.spawn(sleeper(), made).expect("the test driver admits the spawn");
    let error = drive(&mut driver, spawn)
        .expect("the driver runs")
        .expect_err("the child leads no group");
    assert_eq!(error.raw_os_error(), Some(22));
    assert!(!a_zombie_waits(), "the spawn reaped the child that it killed");
}

/// The Linux declarations of the tests that start a child with `clone3`, as the spawn path of a
/// caller does.
#[cfg(linux_kernel)]
mod clone {
    use alloc::vec::Vec;
    use core::ffi::{CStr, c_char, c_int, c_long};
    use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};

    use super::sys;

    /// `struct clone_args` of `include/uapi/linux/sched.h` of Linux 6.1 and 7.0, to `cgroup`
    /// (`CLONE_ARGS_SIZE_VER2`, Linux 5.7).
    #[repr(C)]
    #[derive(Default)]
    struct CloneArgs {
        flags: u64,
        pidfd: u64,
        child_tid: u64,
        parent_tid: u64,
        exit_signal: u64,
        stack: u64,
        stack_size: u64,
        tls: u64,
        set_tid: u64,
        set_tid_size: u64,
        cgroup: u64,
    }

    const _: () = {
        assert!(size_of::<CloneArgs>() == 88);
        assert!(core::mem::offset_of!(CloneArgs, exit_signal) == 32);
        assert!(core::mem::offset_of!(CloneArgs, cgroup) == 80);
    };

    /// `clone3` (`include/uapi/asm-generic/unistd.h`; the same number on x86_64), the flags of
    /// `clone3`, and `SIGCHLD`.
    const SYS_CLONE3: c_long = 435;
    const CLONE_PIDFD: u64 = 0x1000;
    const CLONE_INTO_CGROUP: u64 = 0x2_0000_0000;
    const SIGCHLD: u64 = 17;

    #[expect(unsafe_code, reason = "the C library of each Linux target gives this function")]
    unsafe extern "C" {
        /// `int execve(const char *path, char *const argv[], char *const envp[])`.
        fn execve(path: *const c_char, argv: *const *const c_char, envp: *const *const c_char) -> c_int;
        /// `void _exit(int status)`, which is safe after a fork.
        fn _exit(status: c_int) -> !;
    }

    /// Starts `argv`, a program path and its arguments, as a child of this process with `clone3`
    /// and `CLONE_PIDFD`, in the control group of `cgroup` when it is given. Gives the process
    /// descriptor of the child.
    #[expect(unsafe_code, reason = "the child calls only `execve` and `_exit` after the clone")]
    pub(super) fn start(argv: &[&CStr], cgroup: Option<&std::fs::File>) -> OwnedFd {
        // Each pointer is ready before the clone, so the child allocates nothing.
        let arguments: Vec<*const c_char> = argv
            .iter()
            .map(|argument| argument.as_ptr())
            .chain([core::ptr::null()])
            .collect();
        let environment = [core::ptr::null::<c_char>()];
        let mut pidfd: c_int = -1;
        let mut args = CloneArgs {
            flags: CLONE_PIDFD | cgroup.map_or(0, |_| CLONE_INTO_CGROUP),
            pidfd: (&raw mut pidfd).addr() as u64,
            exit_signal: SIGCHLD,
            cgroup: cgroup.map_or(0, |cgroup| cgroup.as_raw_fd().cast_unsigned().into()),
            ..CloneArgs::default()
        };
        // SAFETY: the kernel reads `args` and writes only `pidfd`. With no `CLONE_VM`, the child
        // runs in a copy of this process, and it calls only `execve` and `_exit`, which are safe
        // after a fork of a process with threads.
        let pid = unsafe { sys::syscall(SYS_CLONE3, &raw mut args, size_of::<CloneArgs>()) };
        if pid == 0 {
            // SAFETY: each pointer names a string that lives in this copy, or is null.
            unsafe {
                execve(arguments[0], arguments.as_ptr(), environment.as_ptr());
                _exit(127)
            }
        }
        assert!(pid > 0, "clone3 starts the child: {}", std::io::Error::last_os_error());
        // SAFETY: `CLONE_PIDFD` gave a new descriptor that nothing else owns.
        unsafe { OwnedFd::from_raw_fd(pidfd) }
    }
}

/// A child that the caller starts with `clone3` and `CLONE_PIDFD` reports its exit status once
/// through its adopted process descriptor: the driver reaps it once, and a second wait gives the
/// same status at once.
#[cfg(linux_kernel)]
pub(in crate::driver) fn a_child_that_clone3_starts_reports_its_exit_once_through_its_adopted_descriptor(
    backend: Backend,
) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let process = clone::start(&[c"/bin/sh", c"-c", c"exit 7"], None);
    let mut child = driver
        .adopt_pidfd(process, ChildOptions::new())
        .expect("the child is a child of the test");
    let status = drive(&mut driver, child.wait()).expect("the driver runs");
    assert_eq!(status.expect("the wait works").code(), Some(7));
    assert_eq!(state(child.id()), State::Reaped);
    let again = poll_ready(pin!(child.wait()), &mut Context::from_waker(Waker::noop()));
    let again = again
        .expect("a second wait gives the status at once")
        .expect("the driver runs");
    assert_eq!(again.expect("the wait works").code(), Some(7));
}

/// A signal and a kill through an adopted descriptor reach the child. After its reap, a kill gives
/// `Reaped` and reaches no process.
#[cfg(linux_kernel)]
pub(in crate::driver) fn a_signal_and_a_kill_through_an_adopted_descriptor_reach_the_child_and_a_kill_after_the_reap_refuses(
    backend: Backend,
) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let sleep = [c"/bin/sleep", c"600"];
    let mut signalled = driver
        .adopt_pidfd(clone::start(&sleep, None), ChildOptions::new())
        .expect("the child is a child of the test");
    let mut killed = driver
        .adopt_pidfd(clone::start(&sleep, None), ChildOptions::new())
        .expect("the child is a child of the test");
    driver
        .signal_child(&signalled, Signal::TERMINATE)
        .expect("the child runs");
    driver.kill_child(&killed).expect("the child runs");
    for (child, signal) in [(&mut signalled, 15), (&mut killed, 9)] {
        let status = drive(&mut driver, child.wait()).expect("the driver runs");
        assert_eq!(status.expect("the wait works").signal(), Some(signal));
    }
    assert_matches!(driver.kill_child(&killed), Err(SignalChildError::Reaped));
}

/// The process descriptor of the parent of the test, the descriptor of a child that the test
/// reaped first, and a descriptor that is no process descriptor are each refused with `NotChild`
/// and given back.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the calls name no memory, or only the status that they write")]
pub(in crate::driver) fn a_descriptor_of_no_unreaped_child_is_refused_and_given_back() {
    #[expect(unsafe_code, reason = "the C library of each Linux target gives this function")]
    unsafe extern "C" {
        /// `pid_t getppid(void)`.
        fn getppid() -> c_int;
    }
    let mut driver = driver(Config::new());
    // SAFETY: the calls name no memory.
    let parent = unsafe { sys::syscall(sys::SYS_PIDFD_OPEN, getppid(), 0_u32) };
    let parent = c_int::try_from(parent).expect("the parent of the test runs");
    // SAFETY: `pidfd_open` gave a new descriptor that nothing else owns.
    let parent = unsafe { std::os::fd::FromRawFd::from_raw_fd(parent) };
    let reaped = clone::start(&[c"/bin/true"], None);
    let mut info = sys::SigInfo::default();
    // SAFETY: the call writes only `info`.
    let waited = unsafe {
        sys::waitid(
            sys::P_PIDFD,
            reaped.as_raw_fd().cast_unsigned(),
            &raw mut info,
            sys::WEXITED,
        )
    };
    assert_eq!(waited, 0, "the test reaps its child");
    let (pipe, _writer) = std::io::pipe().expect("the test host makes a pipe");
    for process in [parent, reaped, std::os::fd::OwnedFd::from(pipe)] {
        let number = process.as_raw_fd();
        let refused = driver
            .adopt_pidfd(process, ChildOptions::new())
            .expect_err("no unreaped child");
        assert_eq!(
            (refused.reason(), refused.into_inner().as_raw_fd()),
            (Reason::NotChild, number)
        );
    }
}

/// A child that the caller starts with `clone3` into a new control group (`CLONE_INTO_CGROUP`)
/// runs in that group, and its adopted descriptor reports its exit once.
#[cfg(linux_kernel)]
pub(in crate::driver) fn a_child_that_clone3_starts_in_a_new_control_group_reports_its_exit_once(backend: Backend) {
    let (mut driver, _service) = with_service(Config::new(), 4, backend);
    let group = std::path::PathBuf::from(format!("/sys/fs/cgroup/rsasync-test-{}", std::process::id()));
    std::fs::create_dir(&group).expect("root makes a control group");
    let _remove = DropGuard::new(&group, |group| drop(std::fs::remove_dir(group)));
    let directory = std::fs::File::open(&group).expect("the group opens");
    let process = clone::start(&[c"/bin/sleep", c"600"], Some(&directory));
    let mut child = driver
        .adopt_pidfd(process, ChildOptions::new())
        .expect("the child is a child of the test");
    let groups = std::fs::read_to_string(format!("/proc/{}/cgroup", child.id())).expect("the child runs");
    assert!(
        groups.contains(&format!("/rsasync-test-{}", std::process::id())),
        "{groups}"
    );
    driver.kill_child(&child).expect("the child runs");
    let status = drive(&mut driver, child.wait()).expect("the driver runs");
    assert_eq!(status.expect("the wait works").signal(), Some(9));
}
