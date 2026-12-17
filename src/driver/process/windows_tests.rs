//! The children, pipe ends, and console control events of Windows. Each test runs in a process of
//! its own (nextest), and its children are the test binary again, which runs the role that the test
//! names: libtest writes its header on the output of a child, and nothing on its error stream.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::assert_matches;
use core::cell::RefCell;
use core::num::{NonZeroU32, NonZeroU64};
use core::pin::{Pin, pin};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
use std::os::windows::process::CommandExt as _;
use std::process::{Command, Stdio};
use std::time::Instant;

use super::super::iocp::sys::{Handle, WaitForSingleObject};
use super::super::tests::{Bound, drive, drop_ready_spawn, numbered};
use super::super::{Call, Config, Driver, Escalation, PipeReader, Reason, Route, Signal};
use super::{Child, ChildOptions, End, Tree};
use crate::blocking::{self, Service};
use crate::buffer::{Backing, Buffer as _, Lease};
use crate::capacity::Budget;

/// The variable that names the role of a child.
pub(crate) const ROLE: &str = "RSASYNC_CHILD_ROLE";
/// `CREATE_NEW_PROCESS_GROUP` (`winbase.h`): the child leads a process group of the console.
pub(crate) const CREATE_NEW_PROCESS_GROUP: u32 = 0x200;
/// `CTRL_BREAK_EVENT` (`wincon.h`).
const CTRL_BREAK_EVENT: u32 = 1;
/// `STATUS_CONTROL_C_EXIT`: the exit code that the default console handler gives.
const STATUS_CONTROL_C_EXIT: u32 = 0xC000_013A;
/// `SYNCHRONIZE`, `PROCESS_TERMINATE`, `TH32CS_SNAPTHREAD`, and `WAIT_OBJECT_0`.
const SYNCHRONIZE: u32 = 0x0010_0000;
const PROCESS_TERMINATE: u32 = 0x1;
const TH32CS_SNAPTHREAD: u32 = 4;
const WAIT_OBJECT_0: u32 = 0;
/// `CREATE_SUSPENDED` (`winbase.h`), `THREAD_SUSPEND_RESUME`, and
/// `PROCESS_QUERY_LIMITED_INFORMATION` (`winnt.h`).
const CREATE_SUSPENDED: u32 = 0x4;
const THREAD_SUSPEND_RESUME: u32 = 0x2;
const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
/// `JobObjectExtendedLimitInformation` of `JOBOBJECTINFOCLASS`, and `JOB_OBJECT_LIMIT_JOB_MEMORY`
/// (`winnt.h`).
const EXTENDED_LIMITS: u32 = 9;
const LIMIT_JOB_MEMORY: u32 = 0x200;
/// The memory limit that a test gives its Job Object: 1 GiB.
const JOB_MEMORY: usize = 1 << 30;

/// `JOBOBJECT_EXTENDED_LIMIT_INFORMATION` (`winnt.h`) of a 64-bit target.
#[repr(C)]
#[derive(Default)]
struct ExtendedLimits {
    times: [i64; 2],
    flags: u32,
    working_set: [usize; 2],
    active: u32,
    affinity: usize,
    classes: [u32; 2],
    io: [u64; 6],
    process_memory: usize,
    job_memory: usize,
    peaks: [usize; 2],
}

const _: () = assert!(
    size_of::<ExtendedLimits>() == 144
        && core::mem::offset_of!(ExtendedLimits, flags) == 16
        && core::mem::offset_of!(ExtendedLimits, job_memory) == 120
);

/// `THREADENTRY32` (`tlhelp32.h`).
#[repr(C)]
#[derive(Default)]
struct ThreadEntry {
    size: u32,
    usage: u32,
    thread: u32,
    owner: u32,
    base_priority: i32,
    delta_priority: i32,
    flags: u32,
}

#[expect(unsafe_code, reason = "kernel32.dll gives these functions")]
#[link(name = "kernel32")]
unsafe extern "system" {
    fn CreateToolhelp32Snapshot(flags: u32, process: u32) -> Handle;
    fn Thread32First(snapshot: Handle, entry: *mut ThreadEntry) -> i32;
    fn Thread32Next(snapshot: Handle, entry: *mut ThreadEntry) -> i32;
    fn OpenProcess(access: u32, inherit: i32, process: u32) -> Handle;
    fn TerminateProcess(process: Handle, code: u32) -> i32;
    fn GenerateConsoleCtrlEvent(event: u32, group: u32) -> i32;
    fn AllocConsole() -> i32;
    fn AssignProcessToJobObject(job: Handle, process: Handle) -> i32;
    fn SetInformationJobObject(job: Handle, class: u32, information: *const ExtendedLimits, length: u32) -> i32;
    fn QueryInformationJobObject(
        job: Handle,
        class: u32,
        information: *mut ExtendedLimits,
        length: u32,
        returned: *mut u32,
    ) -> i32;
    fn OpenThread(access: u32, inherit: i32, thread: u32) -> Handle;
    fn ResumeThread(thread: Handle) -> u32;
}

/// Runs the role of this process when it is a child of a test, and then ends the process.
pub(crate) fn run_role() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    match role.as_str() {
        // Ends with 3 after its input ends.
        "exit" => {
            std::io::copy(&mut std::io::stdin(), &mut std::io::sink()).expect("the child reads its input");
            std::process::exit(3);
        }
        "sleep" => std::thread::sleep(Duration::from_secs(600)),
        // Writes the first line of its input to its error stream, and ends with 3.
        "line" => {
            let mut line = String::new();
            std::io::stdin()
                .read_line(&mut line)
                .expect("the child reads its input");
            std::io::stderr()
                .write_all(line.as_bytes())
                .expect("the error stream takes the line");
            std::process::exit(3);
        }
        // Copies its input to its output and its error stream.
        "copy" => {
            let mut input = std::io::stdin().lock();
            let mut buffer = [0; 1 << 16];
            loop {
                let read = input.read(&mut buffer).expect("the child reads its input");
                if read == 0 {
                    std::process::exit(0);
                }
                std::io::stdout()
                    .write_all(&buffer[..read])
                    .expect("the output takes the bytes");
                std::io::stderr()
                    .write_all(&buffer[..read])
                    .expect("the error stream takes the bytes");
            }
        }
        // Starts a grandchild at once, gives its process ID, and waits. The grandchild writes no
        // output: libtest would write into the pipe of the test, whose reader closes, and end it.
        "tree" => {
            let exe = std::env::current_exe().expect("the test binary");
            let mut command = Command::new(exe);
            command
                .args(std::env::args_os().skip(1))
                .env(ROLE, "sleep")
                .stdout(Stdio::null());
            let mut grandchild = command.spawn().expect("the child starts the grandchild");
            std::println!("grandchild {}", grandchild.id());
            drop(grandchild.wait());
        }
        // Reports each Ctrl-Break to its output, and from the second one on the default handler
        // ends it.
        "break" => {
            let mut driver = Driver::new(Config::new()).expect("the child makes a driver");
            let second = Escalation::At(NonZeroU32::new(2).expect("not 0"));
            let mut stream = driver.signal(Signal::BREAK, second).expect("the child registers");
            std::println!("ready");
            drive(&mut driver, pin!(stream.recv())).expect("the driver runs");
            std::println!("first");
            std::thread::sleep(Duration::from_secs(600));
        }
        _ => {}
    }
    std::process::exit(1);
}

/// A command of the test binary that runs the test `name` with `role`.
pub(crate) fn role(name: &str, role: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().expect("the test binary"));
    command
        .args(["--exact", name, "--nocapture"])
        .env(ROLE, role)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}

/// The name of the test `case` of this module.
fn name(case: &str) -> String {
    alloc::format!("driver::process::windows_tests::{case}")
}

/// A driver with a blocking service of one thread, which runs already, for its spawns.
fn with_service(config: Config) -> (Driver, Service) {
    let budget = Budget::new(NonZeroU64::new(64 << 20).expect("not 0"));
    let limits = blocking::Config::new().threads(1).started(1).jobs(4).stack(256 << 10);
    let service = Service::new(&budget, limits).expect("the test budget holds the service");
    let mut driver = Driver::new(config).expect("the test host makes a driver");
    driver.use_blocking(service.submitter());
    (driver, service)
}

/// Spawns `command` with `options`, and drives the driver until the spawn ends.
fn spawn(driver: &mut Driver, command: Command, options: ChildOptions) -> Child {
    let spawn = driver
        .spawn(command, options)
        .expect("the test driver admits the spawn");
    drive(driver, spawn)
        .expect("the driver runs")
        .expect("the test host starts the command")
}

/// The count of the threads of this process.
fn threads() -> usize {
    threads_of(std::process::id()).len()
}

/// The threads of the process `pid`.
#[expect(unsafe_code, reason = "the calls write only the entry that they get")]
fn threads_of(pid: u32) -> Vec<u32> {
    // SAFETY: the call names no memory, and gives a new handle.
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    assert!(snapshot.addr() != usize::MAX, "the snapshot of the threads");
    // SAFETY: the call gave a new handle, which nothing else owns.
    let snapshot = unsafe { OwnedHandle::from_raw_handle(snapshot) };
    let mut entry = ThreadEntry {
        size: u32::try_from(size_of::<ThreadEntry>()).expect("a small structure"),
        ..ThreadEntry::default()
    };
    let mut found = Vec::new();
    // SAFETY: the entry has its size, and the calls write only it.
    let mut more = unsafe { Thread32First(snapshot.as_raw_handle(), &raw mut entry) } != 0;
    while more {
        if entry.owner == pid {
            found.push(entry.thread);
        }
        // SAFETY: as above.
        more = unsafe { Thread32Next(snapshot.as_raw_handle(), &raw mut entry) } != 0;
    }
    found
}

/// Starts `command` as a caller with a spawn path of its own does: suspended, then in a new Job
/// Object with a memory limit, then resumed. Gives the child and the job.
#[expect(
    unsafe_code,
    reason = "the calls take open handles and read only the structure that they get"
)]
fn start_in_job(mut command: Command) -> (std::process::Child, OwnedHandle) {
    let child = command
        .creation_flags(CREATE_SUSPENDED)
        .spawn()
        .expect("the test host starts the child");
    let job = super::sys::job().expect("the test host makes a job");
    let limits = ExtendedLimits {
        flags: LIMIT_JOB_MEMORY,
        job_memory: JOB_MEMORY,
        ..ExtendedLimits::default()
    };
    let first = threads_of(child.id());
    assert_eq!(first.len(), 1, "a suspended child has its first thread");
    // SAFETY: the handles are open, the call reads the 144 bytes of `limits`, and `OpenThread`
    // gives a new handle, which nothing else owns, or null.
    unsafe {
        assert!(SetInformationJobObject(job.as_raw_handle(), EXTENDED_LIMITS, &raw const limits, 144) != 0);
        let joined = AssignProcessToJobObject(job.as_raw_handle(), child.as_raw_handle());
        assert!(
            joined != 0,
            "the child joins the job: {}",
            std::io::Error::last_os_error()
        );
        let thread = OpenThread(THREAD_SUSPEND_RESUME, 0, first[0]);
        assert!(!thread.is_null(), "the first thread opens");
        let thread = OwnedHandle::from_raw_handle(thread);
        assert_eq!(ResumeThread(thread.as_raw_handle()), 1, "the child was suspended once");
    }
    (child, job)
}

/// The memory limit of `job`.
#[expect(unsafe_code, reason = "the call writes only the structure that it gets")]
fn job_memory(job: &OwnedHandle) -> usize {
    let mut limits = ExtendedLimits::default();
    // SAFETY: the handle is open, and the call writes at most the 144 bytes of `limits`.
    let read = unsafe {
        QueryInformationJobObject(
            job.as_raw_handle(),
            EXTENDED_LIMITS,
            &raw mut limits,
            144,
            core::ptr::null_mut(),
        )
    };
    assert!(
        read != 0 && limits.flags & LIMIT_JOB_MEMORY != 0,
        "the job has a memory limit"
    );
    limits.job_memory
}

/// Whether the process `pid` ends within `ms` milliseconds. With `kill`, the test ends it first.
#[expect(unsafe_code, reason = "the calls name no memory")]
pub(crate) fn ends(pid: u32, ms: u32, kill: bool) -> bool {
    // SAFETY: the call names no memory.
    let process = unsafe { OpenProcess(SYNCHRONIZE | PROCESS_TERMINATE, 0, pid) };
    if process.is_null() {
        return true;
    }
    // SAFETY: the call gave a new handle, which nothing else owns.
    let process = unsafe { OwnedHandle::from_raw_handle(process) };
    // SAFETY: the handle is open.
    unsafe {
        if kill {
            TerminateProcess(process.as_raw_handle(), 1);
        }
        WaitForSingleObject(process.as_raw_handle(), ms) == WAIT_OBJECT_0
    }
}

/// Gives this process a console when it has none: a child shares the console of the test.
#[expect(unsafe_code, reason = "the call names no memory")]
pub(crate) fn console() {
    // SAFETY: the call names no memory, and fails when the process has a console.
    unsafe { AllocConsole() };
}

/// Sends a Ctrl-Break to each process of the process group `group` of the console.
#[expect(unsafe_code, reason = "the call names no memory")]
pub(crate) fn send_break(group: u32) {
    // SAFETY: the call names no memory.
    let sent = unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, group) };
    assert!(sent != 0, "the event goes: {}", std::io::Error::last_os_error());
}

/// A named pipe of one instance: its server end, which is open for overlapped I/O and reads when
/// `reads` holds and else writes, and its client end, a file whose calls wait. The tests of the
/// movable pipe ends, and the cancel of a pipe write of the driver suite, use it.
#[expect(
    unsafe_code,
    reason = "the call reads the name during the call, and gives a new handle"
)]
pub(crate) fn overlapped_pipe(reads: bool) -> (OwnedHandle, std::fs::File) {
    use super::super::iocp::sys;
    static NEXT: core::sync::atomic::AtomicU32 = core::sync::atomic::AtomicU32::new(0);
    let next = NEXT.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
    let path = alloc::format!(r"\\.\pipe\rsasync-test-{}-{next}", std::process::id());
    let name = path.encode_utf16().chain([0]).collect::<Vec<u16>>();
    // `PIPE_ACCESS_INBOUND` and `PIPE_ACCESS_OUTBOUND` (`winbase.h`).
    let access = if reads { 0x1 } else { 0x2 };
    // SAFETY: the name ends with 0 and lives during the call, and null attributes are allowed.
    let server = unsafe {
        sys::CreateNamedPipeW(
            name.as_ptr(),
            access | sys::FILE_FLAG_OVERLAPPED | sys::FILE_FLAG_FIRST_PIPE_INSTANCE,
            sys::PIPE_BYTES | sys::PIPE_REJECT_REMOTE_CLIENTS,
            1,
            1 << 16,
            1 << 16,
            0,
            core::ptr::null_mut(),
        )
    };
    assert!(
        server.addr() != sys::INVALID_HANDLE_VALUE,
        "the pipe: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: the call gave a new handle, which nothing else owns.
    let server = unsafe { OwnedHandle::from_raw_handle(server) };
    let client = std::fs::OpenOptions::new()
        .read(!reads)
        .write(reads)
        .open(&path)
        .expect("the client opens the pipe");
    (server, client)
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
fn poll_ready<F: Future + ?Sized>(future: Pin<&mut F>) -> Option<F::Output> {
    match future.poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => Some(output),
        Poll::Pending => None,
    }
}

/// The wait completion packet of the port reports the exit code once, the report names that path,
/// and no thread waits for the child. A second wait gives the same status at once.
#[test]
fn a_child_exit_status_is_reported_once_through_the_wait_packet_with_no_thread() {
    run_role();
    let (mut driver, _service) = with_service(Config::new());
    let report = driver.report();
    assert_eq!(
        (report.route(Call::WaitChild), report.helper_threads()),
        (Route::Port, 0)
    );
    let before = threads();
    let mut command = role(
        &name("a_child_exit_status_is_reported_once_through_the_wait_packet_with_no_thread"),
        "exit",
    );
    command.stdin(Stdio::piped());
    let mut child = spawn(&mut driver, command, ChildOptions::new());
    assert!(poll_ready(pin!(child.wait())).is_none(), "the child runs");
    // A loader thread of the process can end meanwhile, so the count can fall.
    assert!(threads() <= before, "no thread waits for the child");

    let stdin = child.stdin.take().expect("the command pipes its input").unwrap();
    let close = driver.close_writer(stdin).expect("the test driver has room");
    drive(&mut driver, close).expect("the driver runs");
    let status = drive(&mut driver, child.wait())
        .expect("the driver runs")
        .expect("the wait works");
    assert_eq!(status.code(), Some(3));
    assert_matches!(poll_ready(pin!(child.wait())), Some(Ok(Ok(again))) if again == status);
    assert!(threads() <= before);
}

/// The child joins its Job Object before it runs, so a tree kill ends a grandchild that it starts
/// at once. The test reads the grandchild before the home takes the child: a join after the start
/// of the child comes too late for that grandchild.
#[test]
fn a_tree_kill_ends_a_grandchild_that_the_child_starts_at_once() {
    run_role();
    let (mut driver, _service) = with_service(Config::new());
    let (reader, writer) = std::io::pipe().expect("the test host makes a pipe");
    let mut command = role(
        &name("a_tree_kill_ends_a_grandchild_that_the_child_starts_at_once"),
        "tree",
    );
    command.stdout(writer);
    let spawn = driver
        .spawn(command, ChildOptions::new().tree(Tree::New))
        .expect("the test driver admits the spawn");
    let grandchild = BufReader::new(reader)
        .lines()
        .find_map(|line| line.ok()?.strip_prefix("grandchild ")?.parse::<u32>().ok())
        .expect("the child gives its grandchild");
    let mut child = drive(&mut driver, spawn)
        .expect("the driver runs")
        .expect("the child starts");
    assert!(!ends(grandchild, 0, false), "the grandchild runs before the kill");

    driver.kill_tree(&child).expect("the child runs");
    let status = drive(&mut driver, child.wait()).expect("the driver runs");
    assert_eq!(status.expect("the wait works").code(), Some(1));
    assert!(ends(grandchild, 10_000, false), "the grandchild ends with the tree");
}

/// A caller starts a child suspended, puts it in its own Job Object with a memory limit, and
/// resumes it. The adopted process handle reports the exit code once through the wait completion
/// packet of the port, and the job keeps its limit: the driver changes nothing of it.
#[test]
fn an_adopted_process_handle_reports_its_exit_once_and_the_job_of_the_caller_keeps_its_limit() {
    run_role();
    let mut driver = Driver::new(Config::new()).expect("the test host makes a driver");
    assert_eq!(driver.report().route(Call::WaitChild), Route::Port);
    let mut command = role(
        &name("an_adopted_process_handle_reports_its_exit_once_and_the_job_of_the_caller_keeps_its_limit"),
        "exit",
    );
    command.stdin(Stdio::piped());
    let (mut started, job) = start_in_job(command);
    let (pid, stdin) = (started.id(), started.stdin.take());
    let kept = job.try_clone().expect("the test keeps a handle of its job");
    let mut child = driver
        .adopt_process(OwnedHandle::from(started), Some(job), End::Keep)
        .expect("the handles have the access, and the job holds the child");
    assert_eq!(child.id(), pid);
    assert!(poll_ready(pin!(child.wait())).is_none(), "the child runs");
    assert_eq!(
        job_memory(&kept),
        JOB_MEMORY,
        "the job keeps its limit after the adoption"
    );

    drop(stdin);
    let status = drive(&mut driver, child.wait())
        .expect("the driver runs")
        .expect("the wait works");
    assert_eq!(status.code(), Some(3));
    assert_matches!(poll_ready(pin!(child.wait())), Some(Ok(Ok(again))) if again == status);
}

/// A tree kill of an adopted child ends the Job Object that the caller gave, so it also ends a
/// grandchild, which a kill of the child alone leaves.
#[test]
fn a_tree_kill_ends_the_job_that_the_caller_gave_with_its_grandchild() {
    run_role();
    let mut driver = Driver::new(Config::new()).expect("the test host makes a driver");
    let (reader, writer) = std::io::pipe().expect("the test host makes a pipe");
    let mut command = role(
        &name("a_tree_kill_ends_the_job_that_the_caller_gave_with_its_grandchild"),
        "tree",
    );
    command.stdout(writer);
    let (started, job) = start_in_job(command);
    let grandchild = BufReader::new(reader)
        .lines()
        .find_map(|line| line.ok()?.strip_prefix("grandchild ")?.parse::<u32>().ok())
        .expect("the child gives its grandchild");
    let mut child = driver
        .adopt_process(OwnedHandle::from(started), Some(job), End::Keep)
        .expect("the handles have the access, and the job holds the child");
    assert!(!ends(grandchild, 0, false), "the grandchild runs before the kill");

    driver.kill_tree(&child).expect("the child runs");
    let status = drive(&mut driver, child.wait()).expect("the driver runs");
    assert_eq!(status.expect("the wait works").code(), Some(1));
    assert!(ends(grandchild, 10_000, false), "the grandchild ends with the tree");
}

/// An adoption refuses a process handle with no access for a wait and a kill, and a Job Object that
/// does not hold the child, and gives each handle back.
#[test]
#[expect(unsafe_code, reason = "the call names no memory")]
fn an_adoption_refuses_a_handle_with_too_little_access_and_a_job_that_does_not_hold_the_child() {
    run_role();
    let mut driver = Driver::new(Config::new()).expect("the test host makes a driver");
    let started = role(
        &name("an_adoption_refuses_a_handle_with_too_little_access_and_a_job_that_does_not_hold_the_child"),
        "sleep",
    )
    .spawn()
    .expect("the test host starts the child");
    let pid = started.id();
    // SAFETY: the call names no memory.
    let limited = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    assert!(!limited.is_null(), "the child opens");
    // SAFETY: the call gave a new handle, which nothing else owns.
    let limited = unsafe { OwnedHandle::from_raw_handle(limited) };
    let raw = limited.as_raw_handle();
    let refused = driver
        .adopt_process(limited, None, End::Keep)
        .expect_err("a handle with no access for a wait and a kill");
    assert_eq!(refused.reason(), Reason::Access);
    assert_matches!(refused.into_inner(), (process, None) if process.as_raw_handle() == raw);

    let other = super::sys::job().expect("the test host makes a job");
    let refused = driver
        .adopt_process(OwnedHandle::from(started), Some(other), End::Keep)
        .expect_err("a job that does not hold the child");
    assert_eq!(refused.reason(), Reason::NoJob);
    assert_matches!(refused.into_inner(), (_, Some(_)));
    // No driver owns the child, so the test ends it.
    assert!(ends(pid, 10_000, true));
}

/// The input and both outputs are pipe ends of the port, so the caller writes the input while both
/// outputs drain, and no full pipe stops the child.
#[test]
fn the_caller_writes_the_input_while_both_outputs_drain() {
    run_role();
    let (driver, _service) = with_service(Config::new());
    let driver = RefCell::new(driver);
    let mut command = role(&name("the_caller_writes_the_input_while_both_outputs_drain"), "copy");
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
            let send = driver.borrow_mut().send(&mut stdin, Lease::from(chunk)).expect("room");
            sent += send.await.expect("the driver runs").0.expect("the send works");
        }
        let close = driver.borrow_mut().close_writer(stdin).expect("room");
        close.await.expect("the driver runs");
    };
    let (mut write, mut out, mut err) = (
        pin!(write),
        pin!(receive_all(&driver, &mut stdout)),
        pin!(receive_all(&driver, &mut stderr)),
    );
    let (mut wrote, mut output, mut error) = (false, None, None);
    let bound = Bound::new();
    while !wrote || output.is_none() || error.is_none() {
        let more = driver.borrow_mut().turn().expect("a turn works").more();
        wrote = wrote || poll_ready(write.as_mut()).is_some();
        output = output.or_else(|| poll_ready(out.as_mut()));
        error = error.or_else(|| poll_ready(err.as_mut()));
        if !more && !(wrote && output.is_some() && error.is_some()) {
            bound.wait(&mut driver.borrow_mut(), || "the write and the receives".into());
        }
    }
    // libtest writes its header on the output first.
    assert!(
        output.is_some_and(|output| output.ends_with(&input)),
        "the output ends with the input"
    );
    assert!(error.as_ref() == Some(&input), "the error stream is the input");
    let status = drive(&mut driver.borrow_mut(), child.wait()).expect("the driver runs");
    assert!(status.expect("the wait works").success());
}

/// Dropping the result must wake the port, close the input and free both the child and pipe slots.
#[test]
fn a_dropped_spawn_wakes_the_port_and_returns_the_pipes() {
    run_role();
    let (mut driver, _service) = with_service(Config::new().children(1).resources(3));
    let case = name("a_dropped_spawn_wakes_the_port_and_returns_the_pipes");
    let mut command = role(&case, "exit");
    command.stdin(Stdio::piped()).stderr(Stdio::piped());
    drop_ready_spawn(&mut driver, command);
    let mut next = spawn(&mut driver, role(&case, "exit"), ChildOptions::new());
    assert_eq!(drive(&mut driver, next.wait()).unwrap().unwrap().code(), Some(3));
}

/// A spawn that finds each child slot in use refuses and gives the command back.
#[test]
fn a_full_child_table_gives_the_command_back() {
    run_role();
    let (mut driver, _service) = with_service(Config::new().children(1));
    let mut first = spawn(
        &mut driver,
        role(&name("a_full_child_table_gives_the_command_back"), "sleep"),
        ChildOptions::new(),
    );
    let refused = driver
        .spawn(Command::new("whoami"), ChildOptions::new())
        .expect_err("each child slot is in use");
    assert_eq!(refused.reason(), Reason::Children);
    assert_eq!(refused.into_inner().get_program(), "whoami");
    driver.kill_child(&first).expect("the child runs");
    let status = drive(&mut driver, first.wait()).expect("the driver runs");
    assert_eq!(status.expect("the wait works").code(), Some(1));
}

/// A close of a child with [`End::Kill`] kills it. Teardown ends the wait of a child with
/// [`End::Keep`] that runs: no packet of the wait comes after its cancel, so teardown returns, the
/// child runs on, and the report counts it.
#[test]
fn a_close_kills_a_kill_child_and_teardown_counts_a_keep_child_that_runs_on() {
    run_role();
    let (mut driver, _service) = with_service(Config::new());
    let sleeper = || {
        role(
            &name("a_close_kills_a_kill_child_and_teardown_counts_a_keep_child_that_runs_on"),
            "sleep",
        )
    };
    let killed = spawn(&mut driver, sleeper(), ChildOptions::new().end(End::Kill));
    let kept = spawn(&mut driver, sleeper(), ChildOptions::new());
    let (killed_pid, kept_pid) = (killed.id(), kept.id());
    driver.close_child(killed).expect("the driver made the child");
    assert!(ends(killed_pid, 10_000, false), "the close kills the child");
    drop(kept);
    assert_eq!(driver.teardown().expect("the teardown works").kept(), 1);
    // The driver no longer owns it, so the test ends it.
    assert!(!ends(kept_pid, 0, false), "the child runs on");
    assert!(ends(kept_pid, 10_000, true));
}

/// While 64 children each have a receive that waits on their error stream, no thread waits: each
/// receive is an overlapped read on the port. Each one ends at the end of its stream.
#[test]
fn waiting_receives_of_64_children_add_no_thread() {
    run_role();
    let (mut driver, _service) = with_service(Config::new());
    let children = (0..64)
        .map(|_| {
            let mut command = role(&name("waiting_receives_of_64_children_add_no_thread"), "exit");
            command.stdin(Stdio::piped()).stderr(Stdio::piped());
            spawn(&mut driver, command, ChildOptions::new())
        })
        .collect::<Vec<_>>();
    let mut ends = Vec::new();
    let mut receives = Vec::new();
    for mut child in children {
        ends.push(child.stdin.take().expect("the command pipes its input").unwrap());
        receives.push(child.stderr.take().expect("the command pipes its error").unwrap());
    }
    // Process creation can start a system thread. Measure only the threads that the reads add.
    let before = threads_of(std::process::id());
    let mut waiting = receives
        .iter_mut()
        .map(|reader| {
            let receive = driver.recv(reader, Backing::from(Vec::with_capacity(64)));
            Box::pin(receive.expect("the test driver has room"))
        })
        .collect::<Vec<_>>();
    let _turn = driver.turn().expect("a turn works");
    assert!(waiting.iter_mut().all(|receive| poll_ready(receive.as_mut()).is_none()));
    for thread in threads_of(std::process::id()) {
        assert!(before.contains(&thread), "new thread {thread} during the pipe waits");
    }

    for stdin in ends {
        let close = driver.close_writer(stdin).expect("the test driver has room");
        drive(&mut driver, close).expect("the driver runs");
    }
    for receive in waiting {
        let (count, _buffer) = drive(&mut driver, receive).expect("the driver runs");
        assert_eq!(count.expect("the receive works"), 0, "the end of the stream");
    }
}

/// A read end with no overlapped I/O, from `CreatePipe`, would block the thread of the driver, so
/// its adoption refuses and gives it back. So does a write end adopted as a read end.
#[test]
fn an_adoption_refuses_a_read_end_with_no_overlapped_io_and_a_wrong_direction() {
    let mut driver = Driver::new(Config::new()).expect("the test host makes a driver");
    let (reader, writer) = std::io::pipe().expect("the test host makes a pipe");
    let refused = driver
        .adopt_reader(OwnedHandle::from(reader))
        .expect_err("a handle with no overlapped I/O");
    assert_eq!(refused.reason(), Reason::Unsupported);
    let refused = driver.adopt_reader(OwnedHandle::from(writer)).expect_err("a write end");
    assert_eq!(refused.reason(), Reason::Direction);
    let _handle: OwnedHandle = refused.into_inner();
}

/// The input refusal closes that end. The same child reads EOF and gives its status.
#[test]
fn a_child_survives_a_refused_port_association() {
    use crate::driver::{Backend, Delivery};

    run_role();
    let config = Config::new().backend(Backend::Iocp).delivery(Delivery::Controlled);
    let mut driver = Driver::new(config).unwrap();
    let child = role(&name("a_child_survives_a_refused_port_association"), "exit")
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    driver.control().unwrap().fail_next_registration().unwrap();
    let mut child = driver.adopt_child(child, ChildOptions::new()).unwrap();
    assert_eq!(child.stdin.take().unwrap().unwrap_err().reason(), Reason::Register);
    assert_eq!(drive(&mut driver, child.wait()).unwrap().unwrap().code(), Some(3));
}

/// A refused port association returns the same open handle. The caller can still use it
/// to receive bytes that the peer sent before the refusal.
#[test]
fn a_refused_port_association_returns_the_open_pipe_with_its_reason() {
    use crate::driver::{Backend, Delivery};

    let config = Config::new().backend(Backend::Iocp).delivery(Delivery::Controlled);
    let mut driver = Driver::new(config).unwrap();
    let (read, mut write) = overlapped_pipe(true);
    let raw = read.as_raw_handle();
    write.write_all(b"kept").unwrap();
    driver.control().unwrap().fail_next_registration().unwrap();
    let refused = driver.adopt_reader(read).unwrap_err();
    assert_eq!(refused.reason(), Reason::Register);
    let read = refused.into_inner();
    assert_eq!(read.as_raw_handle(), raw);
    let mut reader = driver.adopt_reader(read).unwrap();
    let receive = driver.recv(&mut reader, Backing::from(Vec::with_capacity(4))).unwrap();
    let (count, buffer) = drive(&mut driver, receive).unwrap();
    assert_eq!((count.unwrap(), buffer.bytes()), (4, &b"kept"[..]));
}

/// A local worker sends the exit code through a pipe. The child waits on its own local worker
/// for Ctrl-Break. Only its process group receives the event.
#[cfg(feature = "local")]
#[test]
fn a_local_worker_gets_the_exit_code_after_the_child_receives_a_break() {
    use crate::local;
    use crate::runtime::{Runtime, WorkerId};
    use crate::task::Outcome;

    const CASE: &str = "a_local_worker_gets_the_exit_code_after_the_child_receives_a_break";
    let runtime = Runtime::builder()
        .driver(Config::new().backend(crate::driver::Backend::Iocp))
        .local_workers(1)
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    if std::env::var(ROLE).as_deref() == Ok("local") {
        let mut code = [0];
        std::io::stdin().read_exact(&mut code).unwrap();
        let task = handle
            .spawn_on(WorkerId::new(0), || async {
                let mut stream = local::signal(Signal::BREAK, Escalation::Never).unwrap();
                std::io::stderr().write_all(b"!").unwrap();
                stream.recv().await.unwrap();
            })
            .unwrap();
        assert_matches!(task.join_blocking(), Outcome::Completed(()));
        std::process::exit(i32::from(code[0]));
    }

    console();
    let task = handle
        .spawn_on(WorkerId::new(0), || async {
            let mut command = role(&name(CASE), "local");
            command
                .stdin(Stdio::piped())
                .stderr(Stdio::piped())
                .creation_flags(CREATE_NEW_PROCESS_GROUP);
            let mut child = local::Child::spawn(command, ChildOptions::new().end(End::Kill))
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let mut input = child.stdin.take().unwrap().unwrap();
            let mut output = child.stderr.take().unwrap().unwrap();
            let (sent, _) = input.send(Lease::from(alloc::vec![37])).unwrap().await.unwrap();
            assert_eq!(sent.unwrap(), 1);
            let (read, ready) = output
                .recv(Backing::from(Vec::with_capacity(1)))
                .unwrap()
                .await
                .unwrap();
            assert_eq!((read.unwrap(), ready.bytes()), (1, &b"!"[..]));
            send_break(child.id());
            child.wait().await.unwrap().unwrap().code()
        })
        .unwrap();
    assert_matches!(task.join_blocking(), Outcome::Completed(Some(37)));
}

/// A Ctrl-Break that the test sends to the process group of a child reaches the stream of the
/// child. With an escalation from the second delivery, the handler declines the second, and the
/// default handler of the system ends the child.
#[test]
fn a_break_reaches_the_stream_of_a_child_and_the_second_ends_it_by_escalation() {
    run_role();
    console();
    let mut command = role(
        &name("a_break_reaches_the_stream_of_a_child_and_the_second_ends_it_by_escalation"),
        "break",
    );
    command.stdout(Stdio::piped()).creation_flags(CREATE_NEW_PROCESS_GROUP);
    let mut child = command.spawn().expect("the test host starts the child");
    let mut lines = BufReader::new(child.stdout.take().expect("the output")).lines();
    let mut until = |wanted: &str| lines.any(|line| line.is_ok_and(|line| line == wanted));
    assert!(until("ready"), "the child registers");
    send_break(child.id());
    assert!(until("first"), "the first event reaches the stream");
    send_break(child.id());
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().expect("the test waits") {
            break status;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "the second event ends the child"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(status.code(), Some(STATUS_CONTROL_C_EXIT.cast_signed()));
}
