use alloc::borrow::ToOwned as _;
use alloc::format;
use alloc::string::String;
#[cfg(unix)]
use alloc::task::Wake;
use core::alloc::Layout;
use core::assert_matches;
use core::future::Future;
use core::mem::{self, ManuallyDrop};
use core::num::{NonZeroU16, NonZeroU32, NonZeroU64, NonZeroUsize};
use core::pin::Pin;
#[cfg(unix)]
use core::pin::pin;
use core::ptr::NonNull;
#[cfg(linux_kernel)]
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
#[cfg(unix)]
use std::fs::File;
use std::io::{self, ErrorKind, Read as _, Write as _};
#[cfg(unix)]
use std::os::fd::OwnedFd;
#[cfg(unix)]
use std::os::fd::{AsFd as _, AsRawFd as _};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
#[cfg(unix)]
use std::thread::Thread;
#[cfg(unix)]
use std::time::Instant;
use std::vec::Vec;

use core::net::IpAddr;

use rssocket::udp::{Ecn, Received};

#[cfg(all(movable_io, linux_kernel))]
pub(crate) use super::ipc::tests::send_around_descriptor;
#[cfg(all(unix, local_io))]
pub(crate) use super::process::tests::{State as ChildState, state as child_state};
// The console and the pipes of the movable tests, and the children of both worker types.
#[cfg(all(movable_io, target_os = "windows"))]
pub(crate) use super::process::windows_tests::{CREATE_NEW_PROCESS_GROUP, ROLE, console, overlapped_pipe, send_break};
#[cfg(all(local_io, target_os = "windows"))]
pub(crate) use super::process::windows_tests::{ends, role, run_role};
use super::suite::{self, Backend};
use super::{
    Arrivals, Close, Config, Datagram, Datagrams, Delivery, Driver, ECANCELED, Error, OpenOptions, Operation,
    OperationId, Reason, Refused, SendCount, SendLimits, Shot, TcpListener, TcpOptions, TcpStream, UdpOptions,
    UdpSocket, WriteFailed,
};
#[cfg(linux_kernel)]
use super::{Call, Feature, Features, Files, KEPT_BUFFERS, Route, eventfd, probe, sys};
#[cfg(unix)]
use super::{Ended, PipeReader, ReadHalf};
use crate::buffer::{Backing, Buffer as _, BufferMut as _, Lease, LocalPool, Release, WriteLoan};
use crate::capacity::{Budget, Permit};
#[cfg(linux_kernel)]
use crate::memory::Space;
#[cfg(linux_kernel)]
use crate::uring::Ring;
#[cfg(unix)]
use crate::uring::Sqe;

#[cfg(all(movable_io, linux_kernel))]
pub(in crate::driver) mod lent;

/// `struct pollfd` and `poll` of macOS (`sys/poll.h` of the macOS 27.2 SDK), with `nfds_t` an
/// `unsigned int`: the reactor of a host in `wait_readable`.
#[cfg(target_vendor = "apple")]
mod sys {
    use core::ffi::{c_int, c_short, c_uint};

    #[repr(C)]
    pub(super) struct PollFd {
        pub(super) fd: c_int,
        pub(super) events: c_short,
        pub(super) revents: c_short,
    }

    pub(super) const POLLIN: c_short = 0x1;

    #[expect(unsafe_code, reason = "libSystem of macOS gives this function")]
    unsafe extern "C" {
        pub(super) fn poll(fds: *mut PollFd, nfds: c_uint, timeout: c_int) -> c_int;
    }
}

/// Blocks until the wake descriptor of `driver` is readable, as the reactor of a host waits for
/// it.
#[cfg(unix)]
fn wait_readable(driver: &Driver) {
    assert!(readable_within(driver, -1));
}

/// Whether the wake descriptor of `driver` becomes readable in at most `millis` milliseconds, or
/// with no limit for -1.
#[expect(unsafe_code, reason = "poll reads and writes one pollfd")]
#[cfg(unix)]
fn readable_within(driver: &Driver, millis: core::ffi::c_int) -> bool {
    let mut fd = sys::PollFd {
        fd: driver.as_fd().as_raw_fd(),
        events: sys::POLLIN,
        revents: 0,
    };
    // SAFETY: `fd` is one valid `pollfd` during the call.
    let ready = unsafe { sys::poll(&raw mut fd, 1, millis) };
    assert!(ready >= 0, "poll failed");
    ready == 1
}

/// A nonblocking pipe that closes at an exec: its read end and its write end, from
/// `std::io::pipe` and then `fcntl`, on each system. Linux 6.1 then waits for its readiness and
/// reads it in the task work of the ring, as Linux 7.0 does for each pipe. A read of a blocking
/// pipe on 6.1 goes to an io-wq worker instead, because 6.1 pipes lack `FMODE_NOWAIT`.
#[cfg(unix)]
pub(crate) fn pipe() -> (OwnedFd, File) {
    let (read, write) = std::io::pipe().expect("the test host makes a pipe");
    let (read, write) = (OwnedFd::from(read), OwnedFd::from(write));
    let nonblocking = super::pipe::set_nonblocking(read.as_fd(), true);
    assert!(
        nonblocking && super::pipe::set_nonblocking(write.as_fd(), true),
        "fcntl"
    );
    (read, File::from(write))
}

/// A descriptor of the wake descriptor of `driver`, which shares its count, so a read takes the
/// writes of the other threads since the last read: the `eventfd` on Linux, and the read end of
/// the wake pipe on macOS. On Linux, the kernel signals the descriptor only after a host used it,
/// which these tests do not do.
#[cfg(all(local_io, unix))]
pub(crate) fn interrupts(driver: &Driver) -> File {
    #[cfg(linux_kernel)]
    let wake = &driver.shared.wake;
    #[cfg(target_vendor = "apple")]
    let wake = &driver.shared.wake_read;
    wake.try_clone().expect("the test process has a free descriptor")
}

/// The order of the events of a test, from any thread.
pub(crate) type Log = Arc<Mutex<Vec<&'static str>>>;

/// Turns nothing, and waits until `done` holds, at most 10 s. Gives whether it held.
pub(crate) fn wait_until(mut done: impl FnMut() -> bool) -> bool {
    let start = std::time::Instant::now();
    while !done() {
        if start.elapsed() > core::time::Duration::from_secs(10) {
            return false;
        }
        thread::sleep(core::time::Duration::from_millis(1));
    }
    true
}

/// The bytes of one send that fills the socket buffers.
#[cfg(local_io)]
pub(crate) const FILL: usize = 64 << 20;

/// Waits until the bytes that wait at `peer` stay the same for 100 ms, while the owner of the task
/// turns: the receive window of the peer is closed, so no acknowledgment frees room in the send
/// buffer.
#[cfg(local_io)]
pub(crate) async fn until_window_closes(peer: &std::net::TcpStream) {
    let mut probe = alloc::vec![0; FILL];
    let mut before = None;
    loop {
        // A turn of the owner submits a new send, and its bytes then reach the peer.
        crate::task::tests::wake_after(core::time::Duration::from_millis(100)).await;
        let waiting = peer.peek(&mut probe).unwrap();
        if before == Some(waiting) {
            return;
        }
        before = Some(waiting);
    }
}

pub(super) fn note(log: &Log, what: &'static str) {
    log.lock().expect("no test thread panics with the log").push(what);
}

pub(crate) fn taken(log: &Log) -> Vec<&'static str> {
    mem::take(&mut *log.lock().expect("no test thread panics with the log"))
}

/// A backing of `capacity` bytes whose release, through its release hook, records "released".
#[expect(
    unsafe_code,
    reason = "the test maps its own block into a backing, as a library does"
)]
pub(crate) fn recorded(log: &Log, capacity: usize) -> Backing {
    let mut block = ManuallyDrop::new(Vec::<u8>::with_capacity(capacity));
    let ptr = NonNull::new(block.as_mut_ptr()).expect("a vector gives a pointer that is not null");
    let data = Arc::into_raw(Arc::clone(log)).cast::<()>();
    // SAFETY: the block of the vector is valid for `capacity` bytes and only the backing uses it.
    // `release_recorded` frees it, on any thread.
    unsafe {
        Backing::from_raw_parts(
            ptr,
            block.capacity(),
            0,
            block.capacity(),
            Release::new(data, release_recorded),
        )
    }
}

/// The release hook of `recorded`: records the release, then frees the block.
///
/// # Safety
///
/// `data` is from `Arc::into_raw` of a `Log`, and `ptr` and `capacity` are the block of a
/// vector that nothing dropped. Nothing uses them after this call.
#[expect(
    unsafe_code,
    reason = "the hook takes back the log and the block that `recorded` gave"
)]
unsafe fn release_recorded(data: *const (), ptr: NonNull<u8>, capacity: usize) {
    // SAFETY: `recorded` made `data` with `Arc::into_raw`, and this call is its only use.
    let log = unsafe { Arc::from_raw(data.cast::<Mutex<Vec<&'static str>>>()) };
    note(&log, "released");
    // SAFETY: the caller gives the block of a vector that nothing dropped.
    drop(unsafe { Vec::from_raw_parts(ptr.as_ptr(), 0, capacity) });
}

/// A budget for a test pool of a few small slots, with the entries and the shared state that the
/// pool also charges.
pub(super) fn pool_budget() -> Budget {
    Budget::new(NonZeroU64::new(4096).unwrap())
}

pub(super) fn driver(config: Config) -> Driver {
    Driver::new(config).expect("the test host allows io_uring")
}

/// A partial send on a new worker must record the remaining bytes even if the allocator now refuses.
#[cfg(any(movable_io, all(local_io, unix)))]
#[test]
fn a_partial_send_needs_no_allocation_after_the_driver_checks_room() {
    use crate::table::tests::allocations::count;

    let mut driver = driver(Config::new());
    let tag = super::Tag::new(None, super::Kind::Queued);
    driver.can_open().unwrap();
    let before = count();
    let id = driver.reserve_operation(tag, tag.shape()).unwrap();
    driver.table.withdraw(id).unwrap();
    assert_eq!(count(), before);
}

/// A limit of 0, for example from a settings file, refuses the driver on each backend.
#[test]
fn a_limit_of_0_refuses_the_driver() {
    let config = Config::new();
    for config in [
        config.submissions(0),
        config.operations(0),
        config.resources(0),
        config.completions_per_turn(0),
    ] {
        assert_matches!(Driver::new(config), Err(Error::Config));
    }
}

/// The read end `fd` of a pipe, which the driver then owns.
#[cfg(unix)]
fn reader(driver: &mut Driver, fd: OwnedFd) -> PipeReader {
    driver
        .adopt_reader(fd)
        .expect("the test driver has a free resource slot")
}

/// A pipe whose read end the driver owns, and whose write end holds one byte for it.
#[cfg(unix)]
fn ready_reader(driver: &mut Driver) -> (PipeReader, File) {
    let (read, mut write) = pipe();
    write.write_all(b"x").expect("the pipe has room");
    (reader(driver, read), write)
}

/// Holds each completion of `operation` in the control of `driver`, which runs under
/// `Delivery::Controlled`, and gives its identity.
pub(super) fn hold<T>(driver: &mut Driver, operation: &Operation<'_, T>) -> OperationId {
    let id = operation.id();
    driver
        .control()
        .expect("the test driver is controlled")
        .hold(id)
        .expect("the operation is of the driver");
    id
}

/// The longest time that a test loop waits for the driver. It is below the limit of 30 s of
/// nextest, so a hang fails with the operation that did not end, not with no message.
const WAIT_MAX: core::time::Duration = core::time::Duration::from_secs(10);

/// The bound of the waits of one test loop: `WAIT_MAX` after its creation.
pub(super) struct Bound {
    clock: crate::clock::NativeClock,
    deadline: crate::time::Deadline,
}

impl Bound {
    pub(super) fn new() -> Self {
        let clock = deadline_clock();
        Self {
            clock,
            deadline: deadline_after(clock, WAIT_MAX),
        }
    }

    /// Waits as [`Driver::wait`] does, but at most until the bound. At the bound, the test fails
    /// with `what`, the operation that the loop waits for, and the state of the queue: a ready
    /// completion that the wait did not see, or none.
    pub(super) fn wait(&self, driver: &mut Driver, what: impl FnOnce() -> String) {
        driver
            .wait_until(self.deadline, self.clock)
            .expect("the wait of the test driver works");
        let reached = self
            .deadline
            .is_reached(self.clock.now())
            .expect("the deadline is an instant of its clock");
        assert!(
            !reached,
            "the driver did not end {} in {WAIT_MAX:?}: {} entries not submitted, a completion ready: {}",
            what(),
            driver.queue.unsubmitted(),
            driver.queue.ready()
        );
    }
}

/// Drive the child until the caller observes the result or the deadline expires.
pub(super) fn drive_until<T>(driver: &mut Driver, mut observe: impl FnMut(&mut Driver) -> Option<T>) -> Option<T> {
    let bound = Bound::new();
    loop {
        let more = driver.turn().unwrap().more();
        if let Some(result) = observe(driver) {
            return Some(result);
        }
        if bound.deadline.is_reached(bound.clock.now()).unwrap() {
            return None;
        }
        if !more {
            driver.wait_until(bound.deadline, bound.clock).unwrap();
        }
    }
}

/// Drop a ready spawn on another thread. The child waits for the end of its input.
pub(super) fn drop_ready_spawn(driver: &mut Driver, command: std::process::Command) {
    let ready = driver
        .spawn(command, super::ChildOptions::new())
        .expect("room for the pipes");
    drive_until(driver, |driver| (!driver.spawns()).then_some(())).expect("the spawn finished");
    // Consume the worker wake. Only the other thread knows that the result can go.
    let _turn = driver.turn().unwrap();
    assert!(driver.busy(), "the driver must still wait for the child");
    thread::spawn(move || drop(ready)).join().unwrap();
    Bound::new().wait(driver, || {
        String::from("the wait after the other thread dropped the spawn")
    });
    drive_until(driver, |driver| (!driver.busy()).then_some(())).expect("the kept child could not finish");
}

/// Check that the operation still waits for submission after a turn at its home.
#[cfg(movable_io)]
pub(crate) fn assert_waiting(driver: &mut Driver, id: OperationId) {
    assert_eq!(driver.resources.driver, id.driver);
    driver.turn().unwrap();
    assert!(
        driver.following.contains(&id.op),
        "{id:?} did not wait for the earlier send"
    );
}

/// Turns `driver` until its control keeps a completion of `id`, and gives the result of the first
/// one. The hold stays.
pub(crate) fn held(driver: &mut Driver, id: OperationId) -> io::Result<u32> {
    let bound = Bound::new();
    loop {
        // The turn takes the completion into the control, so the look comes before each wait.
        let more = driver.turn().expect("a turn of the test driver works").more();
        if let Some(result) = driver
            .control()
            .expect("the test driver is controlled")
            .posted(id)
            .expect("the operation is of the driver")
            .next()
        {
            return result;
        }
        if !more {
            bound.wait(driver, || format!("the held completion of {id:?}"));
        }
    }
}

/// As [`held`], and then ends the hold: the next turn gives the completion, after the requests of
/// that turn.
pub(super) fn posted(driver: &mut Driver, id: OperationId) -> io::Result<u32> {
    let result = held(driver, id);
    driver
        .control()
        .expect("the test driver is controlled")
        .deliver(id)
        .expect("the operation is of the driver");
    result
}

/// Turns the driver until its turns gave a completion and no work remains, so the operation got
/// its completion: on a ring that polls a pipe first, the call of a pipe operation completes in a
/// turn after its poll.
fn drive_until_completed(driver: &mut Driver) {
    let bound = Bound::new();
    let mut completed = false;
    loop {
        let turn = driver.turn().expect("a turn of the test driver works");
        completed |= turn.completed() > 0;
        if completed && !turn.more() {
            return;
        }
        if !turn.more() {
            bound.wait(driver, || "a completion of its operation".to_owned());
        }
    }
}

/// Counts its wakes.
#[derive(Default)]
#[cfg(linux_kernel)]
struct Count(AtomicUsize);

#[cfg(linux_kernel)]
impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Polls `future` to its end on this thread.
#[cfg(unix)]
fn block_on<F: Future>(future: F) -> F::Output {
    struct Unpark(Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        thread::park();
    }
}

/// A future polled with waker A, then with waker B, wakes only B at the completion.
#[test]
#[cfg(linux_kernel)]
fn a_completion_wakes_only_the_waker_of_its_latest_poll() {
    let mut driver = driver(Config::new());
    let (read, mut writer) = pipe();
    let mut reader = reader(&mut driver, read);
    let mut future = driver.recv(&mut reader, Backing::from(Vec::with_capacity(16))).unwrap();
    assert!(!driver.turn().unwrap().more());
    let (a, b) = (Arc::new(Count::default()), Arc::new(Count::default()));
    for waker in [&a, &b] {
        let waker = Waker::from(Arc::clone(waker));
        assert!(
            Pin::new(&mut future)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
    }

    writer.write_all(b"x").unwrap();
    drive_until_completed(&mut driver);
    assert_eq!((a.0.load(Ordering::SeqCst), b.0.load(Ordering::SeqCst)), (0, 1));
    let waker = Waker::from(b);
    let Poll::Ready(Ok((Ok(1), _))) = Pin::new(&mut future).poll(&mut Context::from_waker(&waker)) else {
        panic!("the read gives its byte");
    };
}

/// A forgotten future ends no operation: the buffer stays until the terminal completion, and
/// teardown releases it after it.
#[expect(clippy::mem_forget, reason = "the test forgets a future, as a caller can")]
#[cfg(unix)]
pub(in crate::driver) fn a_forgotten_future_releases_its_buffer_only_after_the_terminal_completion(backend: Backend) {
    let log = Log::default();
    let mut driver = suite::driver(Config::new(), backend);
    let (read, mut writer) = pipe();
    let mut reader = reader(&mut driver, read);
    let (mut earlier, _writer) = ready_reader(&mut driver);
    let first = driver.recv(&mut earlier, Backing::from(Vec::with_capacity(1))).unwrap();
    mem::forget(driver.recv(&mut reader, recorded(&log, 16)).unwrap());
    driver.turn().unwrap();
    assert!(taken(&log).is_empty());

    writer.write_all(b"x").unwrap();
    settle(&mut driver);
    // Free the first slot. The driver must still close the forgotten result after the gap.
    assert_matches!(block_on(first), Ok((Ok(1), _)));
    note(&log, "completed");
    assert_eq!(driver.teardown().unwrap().cancelled(), 0);
    assert_eq!(taken(&log), ["completed", "released"]);
}

/// A future on a second thread completes while the first thread drives the home.
#[test]
#[cfg(linux_kernel)]
fn a_future_on_a_second_thread_completes_while_the_first_drives() {
    let log = Log::default();
    let mut driver = driver(Config::new());
    let (read, mut writer) = pipe();
    let mut reader = reader(&mut driver, read);
    let future = driver.recv(&mut reader, recorded(&log, 16)).unwrap();
    thread::scope(|scope| {
        let consumer =
            scope.spawn(move || block_on(future).map(|(count, buffer)| (count.unwrap(), buffer.bytes().to_vec())));
        driver.turn().unwrap();
        writer.write_all(b"data").unwrap();
        drive_until_completed(&mut driver);
        assert_eq!(consumer.join().unwrap(), Ok((4, b"data".to_vec())));
    });
    assert_eq!(taken(&log), ["released"]);
}

/// A turn gives at most its bound of completions, and it reports the work that remains. Each send
/// of one byte finds room in its socket buffer, so the kernel completes it when it takes it.
#[test]
#[cfg(linux_kernel)]
fn a_turn_stops_at_its_bound_and_reports_the_remaining_work() {
    let mut driver = driver(Config::new().completions_per_turn(2));
    let mut streams: Vec<_> = (0..3).map(|_| connected(&mut driver, "127.0.0.1:0")).collect();
    let futures: Vec<_> = streams
        .iter_mut()
        .map(|(stream, _)| driver.send(stream, Lease::from(b"x".to_vec())).unwrap())
        .collect();
    let turns = [driver.turn().unwrap(), driver.turn().unwrap()];
    assert_eq!(
        turns.map(|turn| (turn.completed(), turn.more())),
        [(2, true), (1, false)]
    );
    for future in futures {
        assert_matches!(block_on(future), Ok((Ok(1), _)));
    }
}

/// With the task-run flag set and no entry to submit, a turn enters the kernel, which runs the
/// deferred work, and the pending receive completes: the data of a socket that a receive waits for
/// reaches the receive in that work. The test waits for the wake descriptor, as a host reactor
/// does, because `Driver::wait` runs the deferred work itself.
#[test]
#[cfg(linux_kernel)]
fn a_turn_enters_the_kernel_for_deferred_work_with_nothing_to_submit() {
    let mut driver = driver(Config::new());
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let future = driver.recv(&mut stream, Backing::from(Vec::with_capacity(16))).unwrap();
    // The first use of the wake descriptor makes it readable one time, and the turn clears it. So
    // the wait below ends only at the signal of the kernel.
    let _first_use = driver.as_fd();
    driver.turn().unwrap();
    peer.write_all(b"x").unwrap();
    wait_readable(&driver);
    assert!(driver.queue.needs_enter(), "the kernel holds no deferred work");
    assert_eq!(driver.queue.unsubmitted(), 0);
    assert_eq!(driver.turn().unwrap().completed(), 1);
    assert_matches!(block_on(future), Ok((Ok(1), _)));
}

/// The kernel adds deferred work before it sets the flag of that work. When a driver runs the
/// work between the two, the flag stays with no work. The loop "turn again while work remains" then
/// still comes to its wait. It used a whole CPU until the next work.
#[test]
#[cfg(linux_kernel)]
fn a_flag_of_deferred_work_that_ran_leaves_no_work_for_another_turn() {
    let mut driver = driver(Config::new());
    if let Some(ring) = driver.queue.ring() {
        crate::uring::tests::flag_deferred_work(ring);
    }
    assert!(!driver.turn().unwrap().more());
}

/// A wake from another thread ends a wait of the home that has no completion to wait for, also
/// when the wake comes before the wait.
#[test]
fn a_wake_from_another_thread_ends_a_wait() {
    let mut driver = driver(Config::new());
    let wake = driver.wake_handle();
    let waker = thread::spawn(move || wake.wake());
    driver.wait().unwrap();
    waker.join().unwrap();
}

/// The future of `block_on` can wait for another thread: its wake ends the wait of the driver.
#[test]
fn a_value_from_another_thread_ends_the_wait_of_block_on() {
    let mut driver = driver(Config::new());
    let budget = Budget::new(NonZeroU64::new(4096).unwrap());
    let (sender, mut receiver) = crate::channel::oneshot::channel(&budget).unwrap();
    let other = thread::spawn(move || {
        thread::sleep(core::time::Duration::from_millis(20));
        sender.send(7).unwrap();
    });
    assert_eq!(driver.block_on(receiver.recv()).unwrap(), Ok(7));
    other.join().unwrap();
}

/// A submit to make room can take the only packet of a wake after the caller checked its work.
#[cfg(target_os = "windows")]
#[test]
fn a_submit_between_a_turn_and_a_wait_preserves_the_wake_once() {
    let mut driver = Driver::new(Config::new()).unwrap();
    driver.turn().unwrap();
    driver.wake_handle().wake();
    driver.queue.submit(0).unwrap();
    driver.queue.submit(0).unwrap();
    Bound::new().wait(&mut driver, || String::from("the wait after a wake"));

    let clock = deadline_clock();
    let until = deadline_after(clock, core::time::Duration::from_millis(2));
    driver.wait_until(until, clock).unwrap();
    assert!(until.is_reached(clock.now()).unwrap(), "one packet ended two waits");
}

/// A completion during a wait adds no other completion. The poll that a wait keeps in the ring
/// watches the wake descriptor, which only the other threads signal while no host uses it: the
/// ring registers it with the kernel only at its first use by a host.
#[test]
#[cfg(linux_kernel)]
fn a_completion_during_a_wait_adds_no_other_completion() {
    let mut driver = driver(Config::new());
    let (read, mut writer) = pipe();
    let mut reader = reader(&mut driver, read);
    let future = driver.recv(&mut reader, Backing::from(Vec::with_capacity(16))).unwrap();
    driver.turn().unwrap();
    writer.write_all(b"x").unwrap();
    driver.wait().unwrap();
    let mut completed = 0;
    loop {
        let turn = driver.turn().unwrap();
        completed += turn.completed();
        if !turn.more() {
            break;
        }
    }
    // The completions of the receive: its poll and its read where the ring polls a pipe first.
    let report = driver.report();
    let polls = report.backend() == super::Backend::IoUring && report.route(Call::PipeData) == Route::Poll;
    assert_eq!(completed, 1 + u32::from(polls));
    assert_matches!(block_on(future), Ok((Ok(1), _)));
}

/// Teardown cancels a read that gets no data, returns after the completion of the read, closes
/// the pipe, and reports the cancelled read. Its future then gets `Ended`.
#[cfg(unix)]
pub(in crate::driver) fn teardown_cancels_a_read_with_no_data_closes_its_pipe_and_reports_it(backend: Backend) {
    let log = Log::default();
    let mut driver = suite::driver(Config::new(), backend);
    let (read, mut writer) = pipe();
    let mut reader = reader(&mut driver, read);
    let future = driver.recv(&mut reader, recorded(&log, 16)).unwrap();
    driver.turn().unwrap();

    assert_eq!(driver.teardown().unwrap().cancelled(), 1);
    assert_eq!(taken(&log), ["released"]);
    assert_eq!(writer.write(b"x").unwrap_err().kind(), ErrorKind::BrokenPipe);
    assert_matches!(block_on(future), Err(Ended));
}

/// A driver that drops with a running read ends the future with `Ended`, and it keeps the buffer
/// that the kernel can still use.
#[cfg(unix)]
pub(in crate::driver) fn a_dropped_driver_ends_its_futures_and_keeps_the_buffers_of_running_operations(
    backend: Backend,
) {
    let log = Log::default();
    let mut driver = suite::driver(Config::new(), backend);
    let (read, _writer) = pipe();
    let mut reader = reader(&mut driver, read);
    let future = driver.recv(&mut reader, recorded(&log, 16)).unwrap();
    driver.turn().unwrap();
    drop(driver);
    assert_matches!(block_on(future), Err(Ended));
    assert!(taken(&log).is_empty());
}

/// A driver with each operation slot in use refuses the next submission with a typed reason, and
/// it gives back the buffer.
#[cfg(unix)]
pub(in crate::driver) fn a_full_driver_refuses_a_submission_and_returns_its_resources() {
    let log = Log::default();
    let mut driver = driver(Config::new().operations(1));
    let (first, _first) = pipe();
    let (second, _second) = pipe();
    let (mut first, mut second) = (reader(&mut driver, first), reader(&mut driver, second));
    let running = driver.recv(&mut first, Backing::from(Vec::with_capacity(16))).unwrap();
    let Err(refused) = driver.recv(&mut second, recorded(&log, 16)) else {
        panic!("a full driver refuses");
    };
    assert_eq!(refused.reason(), Reason::Operations);
    let buffer = refused.into_inner();
    assert_eq!(buffer.capacity(), 16);
    assert!(taken(&log).is_empty());
    drop(buffer);
    assert_eq!(taken(&log), ["released"]);
    drop(running);
}

/// The message of a refused send names the reason and none of the bytes that the refusal gives
/// back, so a log of the error shows no data of the caller.
#[test]
fn the_debug_of_a_refused_send_shows_its_reason_and_none_of_its_bytes() {
    let refused = Refused::new(Reason::Queue, Lease::from(b"secret".to_vec()));
    assert_eq!(alloc::format!("{refused:?}"), "Refused { reason: Queue, .. }");
}

/// A submission that finds the table full takes the requests of ended futures first, and the
/// cancel of one of them takes the last free entry of the queue. The submission then still gets an
/// entry, so it goes to the kernel and completes. Each send of one byte finds room in its socket
/// buffer, so the kernel completes it when it takes it, and the receive waits for data that does
/// not come.
#[test]
#[cfg(linux_kernel)]
fn a_submission_completes_after_the_requests_that_it_takes_fill_the_queue() {
    let mut driver = driver(Config::new().operations(9).submissions(8));
    let byte = || Lease::from(b"x".to_vec());
    let mut streams: Vec<_> = (0..10).map(|_| connected(&mut driver, "127.0.0.1:0")).collect();
    let ((idle, _), rest) = streams.split_first_mut().unwrap();
    let ((first, _), rest) = rest.split_first_mut().unwrap();
    let mut done = driver.send(first, byte()).unwrap();
    let waiting = driver.recv(idle, Backing::from(Vec::with_capacity(1))).unwrap();
    driver.turn().unwrap();
    let ready = Pin::new(&mut done).poll(&mut Context::from_waker(Waker::noop()));
    assert_matches!(ready, Poll::Ready(Ok((Ok(1), _))), "the first send did not complete");
    // Seven entries wait in the queue of eight, and nine operations fill the table.
    let (queued, last) = rest.split_at_mut(7);
    let queued: Vec<_> = queued
        .iter_mut()
        .map(|(stream, _)| driver.send(stream, byte()).unwrap())
        .collect();
    // The ended send gives its slot back, and the cancel of the waiting receive takes the last
    // entry.
    drop(done);
    drop(waiting);
    let last = driver.send(&mut last[0].0, byte()).unwrap();
    for future in queued.into_iter().chain([last]) {
        assert_matches!(drive(&mut driver, future), Ok((Ok(1), _)));
    }
}

/// A future polled after it gave `Ready` panics, as the futures of the standard library do. It
/// does not report that the driver ended, which it did not.
#[test]
#[should_panic(expected = "polled after it gave `Ready`")]
#[cfg(unix)]
fn a_poll_after_ready_panics() {
    let mut driver = driver(Config::new());
    let (mut reader, _writer) = ready_reader(&mut driver);
    let mut read = driver.recv(&mut reader, Backing::from(Vec::with_capacity(1))).unwrap();
    assert_matches!(drive(&mut driver, &mut read), Ok((Ok(1), _)));
    drop(Pin::new(&mut read).poll(&mut Context::from_waker(Waker::noop())));
}

/// Turns the driver and polls `future` on the home thread, until it gives its output. It polls
/// once after each turn, so it never polls a future that gave its output.
pub(super) fn drive<F: Future + Unpin>(driver: &mut Driver, mut future: F) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    let bound = Bound::new();
    loop {
        let more = driver.turn().expect("a turn of the test driver works").more();
        if let Poll::Ready(output) = Pin::new(&mut future).poll(&mut cx) {
            return output;
        }
        if !more {
            bound.wait(driver, || format!("the future {}", core::any::type_name::<F>()));
        }
    }
}

/// Enters the kernel until it posts a completion, and gives the `len` bytes at `address` before
/// the driver takes that completion. A copy that the driver makes when it takes the completion is
/// not in them, so they are the bytes that the kernel itself wrote at `address`.
#[expect(unsafe_code, reason = "the test reads initialized memory that nothing writes now")]
fn written_in_place(driver: &mut Driver, address: *const u8, len: usize) -> Vec<u8> {
    while !driver.queue.ready() {
        driver.queue.submit(1).expect("the test ring enters the kernel");
    }
    // SAFETY: `address` is in a buffer that the driver holds for the completed operation, and the
    // test initialized its first `len` bytes before the submission. The kernel ended its writes
    // before it posted the completion, and the driver writes nothing before it takes it.
    unsafe { core::slice::from_raw_parts(address, len) }.to_vec()
}

/// A connection receives a request into an owned buffer after its earlier bytes, and sends a
/// response from a lease. Each buffer comes back with its exact extent and at its own address. The
/// request is at the address of the buffer when the kernel completes, before the driver takes the
/// completion: the kernel wrote it in place, with no staging buffer.
pub(in crate::driver) fn a_request_into_an_owned_buffer_and_a_response_from_a_lease_keep_their_addresses(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new(), backend);
    let mut listener = listen(&mut driver, "127.0.0.1:0");
    let address = listener.local_addr();
    let client = thread::spawn(move || {
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream.write_all(b"GET / HTTP/1.1\r\n\r\n").unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).unwrap();
        (stream.local_addr().unwrap(), response)
    });
    let accept = driver.accept(&mut listener).unwrap();
    let (mut stream, peer) = drive(&mut driver, accept).unwrap().unwrap();

    // Zero capacity, so that the check of the bytes in place reads initialized memory.
    let mut request = Vec::from([0; 64]);
    request.clear();
    request.extend_from_slice(b"seen:");
    let request = Backing::from(request);
    let request_address = request.as_ptr();
    let receive = driver.recv(&mut stream, request).unwrap();
    assert_eq!(
        written_in_place(&mut driver, request_address, 23),
        b"seen:GET / HTTP/1.1\r\n\r\n"
    );
    let (received, request) = drive(&mut driver, receive).unwrap();
    assert_eq!(received.unwrap(), 18);
    assert_eq!(request.as_ptr(), request_address);
    assert_eq!(request.bytes(), b"seen:GET / HTTP/1.1\r\n\r\n");

    let response = Lease::from(b"HTTP/1.1 200 OK\r\n\r\n".to_vec());
    let response_address = response.as_ptr();
    let send = driver.send(&mut stream, response).unwrap();
    let (sent, response) = drive(&mut driver, send).unwrap();
    assert_eq!(sent.unwrap(), 19);
    assert_eq!(response.as_ptr(), response_address);
    let close = driver.close(stream).unwrap();
    assert_eq!(drive(&mut driver, close).unwrap().sent(), SendCount::Settled);
    let (client_address, bytes) = client.join().unwrap();
    assert_eq!(peer, client_address);
    assert_eq!(bytes, b"HTTP/1.1 200 OK\r\n\r\n");
}

/// A record in a buffer that the kernel selected is decrypted in place, at the address of the one
/// slot of the pool, where the kernel wrote it before the driver took the completion. The receive
/// gives the slot as a writable backing, so the decryption needs no copy, and the decrypted bytes
/// become a lease at the same address. When the last view of that buffer drops on another thread,
/// the buffer comes back to the kernel ring through the home, so the next selecting receive gets it
/// again. The peer keeps the connection open until the driver closes it.
pub(in crate::driver) fn a_selected_buffer_is_decrypted_in_place_and_returns_to_its_ring_when_its_last_view_drops_elsewhere(
    backend: Backend,
) {
    let budget = pool_budget();
    let slot = Layout::from_size_align(64, 64).unwrap();
    let mut pool = LocalPool::new(&budget, NonZeroU32::MIN, slot).unwrap();
    // Zero the slot, so that the check of the bytes in place reads initialized memory.
    let mut zeroed = WriteLoan::new(pool.acquire().unwrap());
    zeroed.fill_from(&[0; 64]);
    let slot = zeroed.into_inner().as_ptr();
    let mut driver = suite::driver(Config::new(), backend);
    driver.provide(pool).unwrap();
    let mut listener = listen(&mut driver, "127.0.0.1:0");
    let address = listener.local_addr();
    let (next, wait) = std::sync::mpsc::channel::<()>();
    // The "cipher" of the record: each byte XOR this key.
    const KEY: u8 = 0x5a;
    let client = thread::spawn(move || {
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream.write_all(&b"first".map(|byte| byte ^ KEY)).unwrap();
        wait.recv_timeout(WAIT_MAX)
            .expect("the driver requests the second record");
        stream.write_all(b"second").unwrap();
        stream.set_read_timeout(Some(WAIT_MAX)).unwrap();
        let count = stream.read(&mut [0]).expect("the driven close gives the peer EOF");
        assert_eq!(count, 0, "the server sent unexpected data");
    });
    let accept = driver.accept(&mut listener).unwrap();
    let (mut stream, _) = drive(&mut driver, accept).unwrap().unwrap();

    let receive = driver.recv_selected(&mut stream).unwrap();
    assert_eq!(written_in_place(&mut driver, slot, 5), b"first".map(|byte| byte ^ KEY));
    let mut first = drive(&mut driver, receive).unwrap().unwrap();
    for byte in first.bytes_mut() {
        *byte ^= KEY;
    }
    let first = Lease::from(first);
    assert_eq!((first.bytes(), first.as_ptr()), (&b"first"[..], slot));
    let view = first.view(1..).unwrap();
    drop(first);
    thread::spawn(move || assert_eq!(view.bytes(), b"irst")).join().unwrap();

    next.send(()).unwrap();
    let receive = driver.recv_selected(&mut stream).unwrap();
    let second = drive(&mut driver, receive).unwrap().unwrap();
    assert_eq!((second.bytes(), second.as_ptr()), (&b"second"[..], slot));
    let close = driver.close(stream).unwrap();
    drive(&mut driver, close).unwrap();
    client.join().unwrap();
}

/// Turns the driver each time that its wake descriptor is readable, as the reactor of a host does,
/// and polls `future` after each turn, until it gives its output. It never calls `Driver::wait`.
#[cfg(unix)]
fn drive_from_reactor<F: Future + Unpin>(driver: &mut Driver, mut future: F) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        let more = driver.turn().expect("a turn of the test driver works").more();
        if let Poll::Ready(output) = Pin::new(&mut future).poll(&mut cx) {
            return output;
        }
        if !more {
            wait_readable(driver);
        }
    }
}

/// A reactor that waits only for the wake descriptor sees each of two selecting receives that wait
/// for their data. On a kernel with the eventfd defect of `probe`, the second receive completes
/// only because the driver registers the descriptor again. On macOS, the descriptor is the kqueue.
#[test]
#[cfg(unix)]
fn a_host_reactor_wakes_for_two_selecting_receives_that_wait_for_data() {
    let budget = pool_budget();
    let slot = Layout::from_size_align(64, 64).unwrap();
    let mut driver = driver(Config::new());
    driver
        .provide(LocalPool::new(&budget, NonZeroU32::MIN, slot).unwrap())
        .unwrap();
    let mut listener = listen(&mut driver, "127.0.0.1:0");
    let address = listener.local_addr();
    let (next, wait) = std::sync::mpsc::channel::<&'static [u8]>();
    let client = thread::spawn(move || {
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        for bytes in wait {
            stream.write_all(bytes).unwrap();
        }
    });
    let accept = driver.accept(&mut listener).unwrap();
    let (mut stream, _) = drive_from_reactor(&mut driver, accept).unwrap().unwrap();
    for bytes in [&b"first"[..], b"second"] {
        let receive = driver.recv_selected(&mut stream).unwrap();
        // The turn submits the receive, which finds no data and waits for it.
        driver.turn().unwrap();
        next.send(bytes).unwrap();
        let received = drive_from_reactor(&mut driver, receive).unwrap().unwrap();
        assert_eq!(received.bytes(), bytes);
    }
    drop(next);
    client.join().unwrap();
}

/// Only the first use of a wake descriptor in a process probes the kernel: a second driver gets
/// the same result and makes no probe. On a kernel with the defect, the probe waits for a deferred
/// signal that does not come, so the first use by the second driver is then far shorter than the
/// first use by the first. Before that use, a driver has no registration, and its report says so.
#[test]
#[cfg(linux_kernel)]
fn only_the_first_use_of_a_wake_descriptor_in_a_process_probes_the_kernel() {
    let (first, second) = (driver(Config::new()), driver(Config::new()));
    assert!(!first.report().rearms_wake());
    let start = Instant::now();
    let _first_use = first.as_fd();
    let probed = start.elapsed();
    let start = Instant::now();
    let _first_use = second.as_fd();
    let read = start.elapsed();
    assert_eq!(second.report().rearms_wake(), first.report().rearms_wake());
    if first.report().rearms_wake() {
        assert!(
            read * 10 < probed,
            "the second first use took {read:?}, and the first {probed:?}"
        );
    }
}

/// The probe finds the eventfd defect on the kernels of the evidence hosts that have it: the
/// kernel `7.0.0-1016-aws` of Ubuntu 26.04 has `cd305ee3633a` and not `04fe9aeb4f3c`, and Linux
/// 6.1 of Debian 12 has neither. On a kernel with the defect, it also finds the defect when the
/// first deferred signal comes after the first wait, as after a slow grace period. On another
/// kernel, only the first use of the wake descriptor is checked.
#[test]
#[cfg(linux_kernel)]
fn the_probe_finds_the_eventfd_defect_on_the_kernels_that_have_it() {
    let release = std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap();
    let driver = driver(Config::new());
    let _first_use = driver.as_fd();
    let expected = match release.trim() {
        "7.0.0-1016-aws" => Some(true),
        release if release.starts_with("6.1.") => Some(false),
        _ => None,
    };
    if let Some(expected) = expected {
        assert_eq!(driver.report().rearms_wake(), expected, "the kernel {release}");
    }
    if expected == Some(true) {
        // A first wait of zero ends before the grace period of the first signal.
        let mut ring = Ring::new(
            4,
            8,
            crate::driver::Issuers::Owner,
            crate::uring::Entries::Narrow,
            &mut Space::new().unwrap(),
        )
        .unwrap();
        let wake = File::from(eventfd().unwrap());
        ring.register_eventfd(wake.as_raw_fd()).unwrap();
        let defect = probe::probe(&mut ring, &wake, core::time::Duration::ZERO).unwrap();
        assert!(defect, "a late first signal hid the defect of the kernel {release}");
    }
}

/// A ring registers its wake descriptor at its first use, so the kernel signalled nothing
/// for the work that came before. The descriptor is readable at that first use, and the turn of
/// the reactor then takes that work. Here, the bytes of the receive come before the first use.
#[test]
#[cfg(linux_kernel)]
fn the_wake_descriptor_is_readable_at_its_first_use_for_the_work_that_came_before_it() {
    let mut driver = suite::driver(Config::new(), Backend::Kernel);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(8))).unwrap();
    // The turn submits the receive, which waits for its bytes.
    driver.turn().unwrap();
    peer.write_all(b"early").unwrap();
    wait_readable(&driver);
    let (count, bytes) = drive_from_reactor(&mut driver, receive).unwrap();
    assert_eq!((count.unwrap(), bytes.bytes()), (5, &b"early"[..]));
}

/// Each wake of another thread writes the wake descriptor itself, so it reaches the reactor
/// of a host at once, with no flag, also after a turn took a wake before it. A second descriptor
/// that only the ring polls does not do this: the kernel defers the signal of the wake descriptor
/// for that poll, and on Linux 7.0.14 it gave the first wake 11 ms late and the second one never.
#[test]
#[cfg(linux_kernel)]
fn each_wake_of_another_thread_makes_the_wake_descriptor_of_a_ring_readable() {
    let mut driver = suite::driver(Config::new(), Backend::Kernel);
    let wake = driver.wake_handle();
    // The first use makes the descriptor readable one time, and the turns of the host take that
    // signal.
    let _host = driver.as_fd();
    while driver.turn().unwrap().more() {}
    for _ in 0..3 {
        assert!(
            !readable_within(&driver, 0),
            "the turns left the wake descriptor readable"
        );
        let wake = wake.clone();
        thread::spawn(move || wake.wake()).join().unwrap();
        assert!(
            readable_within(&driver, 5_000),
            "the wake did not reach the wake descriptor"
        );
        // The host turns while the driver reports more work, and then it waits again.
        while driver.turn().unwrap().more() {}
    }
}

/// A host that uses the wake descriptor can also wait in the driver. The kernel then
/// signals the descriptor that the wait polls, so a wait can end one time more for a completion.
/// The waits do not spin: after a completion, a loop waits a few times in 100 ms with no work. A
/// wake descriptor that no turn clears ends thousands of waits in that time.
#[test]
#[cfg(linux_kernel)]
fn the_waits_of_a_ring_whose_host_uses_the_wake_descriptor_do_not_spin() {
    let mut driver = suite::driver(Config::new(), Backend::Kernel);
    let _host = driver.as_fd();
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(8))).unwrap();
    peer.write_all(b"x").unwrap();
    // The receive completes in a wait of the driver, and the kernel signals the wake descriptor.
    assert_matches!(drive(&mut driver, receive), Ok((Ok(1), _)));
    let clock = deadline_clock();
    let deadline = deadline_after(clock, core::time::Duration::from_millis(100));
    let mut waits = 0;
    while !deadline.is_reached(clock.now()).unwrap() {
        while driver.turn().unwrap().more() {}
        driver.wait_until(deadline, clock).unwrap();
        waits += 1;
    }
    assert!(waits <= 8, "the wait returned {waits} times in 100 ms");
}

/// The owner of a ring changes how it waits with the cost of its work. After each amount of
/// work, a wake of another thread ends its wait, and a wait with no work uses no CPU time: the
/// owner of an idle server leaves its CPU to other work.
#[test]
#[cfg(linux_kernel)]
fn an_owner_wakes_at_each_wake_and_uses_no_cpu_time_without_one() {
    const IDLE: core::time::Duration = core::time::Duration::from_millis(2);
    let mut driver = suite::driver(Config::new(), Backend::Kernel);
    let clock = deadline_clock();
    let cpu = crate::clock::ThreadClock::new().unwrap();
    let wake = driver.wake_handle();
    let (ask, asked) = std::sync::mpsc::channel();
    let waker = thread::spawn(move || {
        for () in asked {
            wake.wake();
        }
    });
    // A host can take the CPU in one round, and the clock counts that time. A wait stays in use for
    // 256 completions, which cover three rounds.
    let mut busy = 0;
    for round in 0..150 {
        for _ in 0..64 {
            ask.send(()).unwrap();
            let limit = deadline_after(clock, core::time::Duration::from_secs(5));
            driver.wait_until(limit, clock).unwrap();
            assert!(
                !limit.is_reached(clock.now()).unwrap(),
                "a wake of round {round} is lost"
            );
            while driver.turn().unwrap().more() {}
        }
        let deadline = deadline_after(clock, IDLE);
        let start = cpu.now();
        while !deadline.is_reached(clock.now()).unwrap() {
            driver.wait_until(deadline, clock).unwrap();
            while driver.turn().unwrap().more() {}
        }
        let used = core::time::Duration::from_nanos(cpu.now() - start);
        busy = if used < IDLE / 2 { 0 } else { busy + 1 };
        assert!(busy < 3, "round {round}: an idle wait of {IDLE:?} used {used:?}");
    }
    drop(ask);
    waker.join().unwrap();
}

/// The bytes of a numbered stream from `start`: each byte is its position modulo 251, so a lost
/// or a repeated run of bytes changes the bytes after it.
pub(crate) fn numbered(start: usize, len: usize) -> Vec<u8> {
    let cycle: Vec<u8> = (0..251).collect();
    let first = start % cycle.len();
    let mut bytes = cycle.repeat((first + len).div_ceil(cycle.len()));
    bytes.truncate(first + len);
    bytes.drain(..first);
    bytes
}

/// An open file of `bytes` for the file ranges. It has no name, so nothing of it stays after the
/// test.
#[cfg(unix)]
pub(crate) fn unnamed_file(bytes: &[u8]) -> Arc<File> {
    let path = std::env::temp_dir().join(format!("rsasync-range-{}", std::process::id()));
    let mut file = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .expect("the test makes its file");
    std::fs::remove_file(&path).expect("the test removes the name of its file");
    file.write_all(bytes).expect("the volume has room");
    Arc::new(file)
}

/// A listener of the driver at `address`, with the default options.
fn listen(driver: &mut Driver, address: &str) -> TcpListener {
    let address = address.parse().expect("the test gives a socket address");
    let bind = driver
        .bind(address, TcpOptions::default())
        .expect("the test driver has room");
    drive(driver, bind)
        .expect("the driver runs")
        .expect("the test host binds loopback")
}

/// A local worker and the lazy driver of block_on must agree about the pool. A host without
/// incremental rings must still give the caller whole, independent buffers.
#[cfg(local_io)]
#[test]
fn incremental_streams_on_a_local_runtime_keep_whole_slots_on_other_backends() {
    use crate::local;
    use crate::runtime::{ReceiveBuffers, Runtime};

    let whole = ReceiveBuffers::new(NonZeroU32::new(2).unwrap(), Layout::new::<[u8; 64]>());
    let runtime = Runtime::builder()
        .local_workers(1)
        .receive_buffers(whole.with_stream_regions(NonZeroU32::MIN, Layout::new::<[u8; 4096]>()))
        .build()
        .unwrap();
    let worker = runtime.report().workers()[0].driver();
    let enabled = worker.probed().contains(super::Feature::IncrementalBufferRings);
    assert_eq!(worker.incremental_streams(), enabled);
    runtime
        .block_on(async {
            let mut listener = local::TcpListener::bind("127.0.0.1:0".parse().unwrap(), TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let mut peer = std::net::TcpStream::connect(listener.local_addr()).unwrap();
            let (mut stream, _) = listener.accept().unwrap().await.unwrap().unwrap();
            peer.write_all(b"abc").unwrap();
            let first = stream.recv_selected().unwrap().await.unwrap().unwrap();
            peer.write_all(b"defg").unwrap();
            let second = core::future::poll_fn(|cx| stream.poll_recv_selected(cx))
                .await
                .unwrap()
                .unwrap();
            assert_eq!((first.bytes(), second.bytes()), (&b"abc"[..], &b"defg"[..]));
            if enabled {
                assert_eq!(second.as_ptr(), first.as_ptr().wrapping_add(3));
                assert_eq!((first.capacity(), second.capacity()), (3, 4));
            } else {
                assert_eq!((first.capacity(), second.capacity()), (64, 64));
            }
        })
        .unwrap();
}

/// Two streams share one slot. A later write must wait for the last view, even if the first
/// region has returned. The datagram ring makes progress independently.
#[cfg(linux_kernel)]
#[test]
fn incremental_streams_never_overwrite_a_live_view_and_wake_at_its_last_drop() {
    let mut driver = driver(Config::new().backend(super::Backend::IoUring));
    let budget = pool_budget();
    let pool = || LocalPool::new(&budget, NonZeroU32::MIN, Layout::new::<[u8; 64]>()).unwrap();
    let registered = driver.provide_with_regions(pool(), pool());
    if linux_release() < (6, 12) {
        assert_eq!(registered.unwrap_err().kind(), ErrorKind::Unsupported);
        driver.provide(pool()).unwrap();
        return;
    }
    registered.unwrap();
    // So the budget pays for no other buffer.
    let _rest = budget.reserve(budget.available()).unwrap();
    assert!(driver.report().incremental_streams());
    assert_eq!(driver.report().receives(), Shot::Single);
    let (mut one, mut first) = connected(&mut driver, "127.0.0.1:0");
    let (mut two, mut second) = connected(&mut driver, "127.0.0.1:0");
    let mut socket = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();

    first.write_all(b"head").unwrap();
    let receive = driver.recv_selected(&mut one).unwrap();
    let mut head = drive(&mut driver, receive).unwrap().unwrap();
    let start = head.as_ptr();
    assert_eq!((head.bytes(), head.capacity()), (&b"head"[..], 4));
    head.bytes_mut().make_ascii_uppercase();
    second.write_all(&[7; 60]).unwrap();
    let receive = driver.recv_selected(&mut two).unwrap();
    let last = Lease::from(drive(&mut driver, receive).unwrap().unwrap());
    assert_eq!(last.as_ptr(), start.wrapping_add(4));
    assert_eq!(last.bytes(), &[7; 60]);
    assert_eq!(head.bytes(), b"HEAD");
    let view = last.view(..4).unwrap();
    drop(last);
    drop(head);

    first.write_all(&[9; 64]).unwrap();
    let mut waiting = driver.recv_selected(&mut one).unwrap();
    drive_until_completed(&mut driver);
    assert_eq!(view.bytes(), &[7; 4], "a live stream view must retain the slot");
    assert!(
        Pin::new(&mut waiting)
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );

    sender.send_to(&[3; 64], socket.local_addr()).unwrap();
    let datagram = driver.recv_selected_from(&mut socket).unwrap();
    let (facts, whole) = drive(&mut driver, datagram).unwrap().unwrap();
    assert!(!facts.truncated);
    assert_eq!(whole.bytes(), &[3; 64]);
    sender.send_to(b"next", socket.local_addr()).unwrap();
    let mut datagram = driver.recv_selected_from(&mut socket).unwrap();
    waits_for_a_buffer(&mut driver, &mut datagram);
    drop(whole);
    let (_, whole) = drive(&mut driver, datagram).unwrap().unwrap();
    assert_eq!(whole.bytes(), b"next");

    waiting.cancel();
    let error = drive(&mut driver, waiting).unwrap().unwrap_err();
    assert_eq!(error.raw_os_error(), Some(ECANCELED));
    let mut waiting = driver.recv_selected(&mut one).unwrap();
    waits_for_a_buffer(&mut driver, &mut waiting);
    let release = thread::spawn(move || drop(view));
    let next = drive(&mut driver, waiting).unwrap().unwrap();
    release.join().unwrap();
    assert_eq!((next.as_ptr(), next.bytes()), (start, &[9; 64][..]));
}

/// An abandoned region comes before later bytes. EOF and teardown leave the retained prefix
/// and its charge with the caller, even with a large unused suffix in the ring.
#[cfg(linux_kernel)]
#[test]
fn incremental_streams_preserve_a_dropped_receive_through_eof_and_teardown() {
    let budget = Budget::new(NonZeroU64::new(128 << 10).unwrap());
    let whole = LocalPool::new(&budget, NonZeroU32::MIN, Layout::new::<[u8; 64]>()).unwrap();
    let streams = LocalPool::new(&budget, NonZeroU32::MIN, Layout::new::<[u8; 65536]>()).unwrap();
    let mut driver = driver(Config::new().backend(super::Backend::IoUring));
    if linux_release() < (6, 12) {
        driver.provide(whole).unwrap();
        drop(streams);
    } else {
        driver.provide_with_regions(whole, streams).unwrap();
    }
    let incremental = driver.report().incremental_streams();
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    peer.write_all(b"prefix").unwrap();
    let receive = driver.recv_selected(&mut stream).unwrap();
    drive_until_completed(&mut driver);
    drop(receive);
    let receive = driver.recv_selected(&mut stream).unwrap();
    let prefix = drive(&mut driver, receive).unwrap().unwrap();
    assert_eq!(prefix.bytes(), b"prefix");
    let address = prefix.as_ptr();
    let view = incremental.then(|| Lease::from(prefix));
    peer.write_all(b"body").unwrap();
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    let receive = driver.recv_selected(&mut stream).unwrap();
    let body = drive(&mut driver, receive).unwrap().unwrap();
    assert_eq!(body.bytes(), b"body");
    if incremental {
        assert_eq!(body.as_ptr(), address.wrapping_add(6));
        assert_eq!(body.capacity(), 4);
    }
    drop(body);
    let receive = driver.recv_selected(&mut stream).unwrap();
    let eof = drive(&mut driver, receive).unwrap().unwrap();
    assert!(eof.bytes().is_empty());
    drop(eof);
    driver.teardown().unwrap();
    if let Some(view) = view {
        assert_eq!(view.bytes(), b"prefix");
        assert!(budget.bound() - budget.available() >= 65536);
        drop(view);
    }
    assert_eq!(budget.available(), budget.bound());
}

/// A stream of the driver that a listener at `address` accepted, and its peer. The listener is
/// closed.
pub(super) fn connected(driver: &mut Driver, address: &str) -> (TcpStream, std::net::TcpStream) {
    let mut listener = listen(driver, address);
    let peer = std::net::TcpStream::connect(listener.local_addr()).expect("the peer connects");
    let accept = driver.accept(&mut listener).expect("the test driver has room");
    let (stream, _) = drive(driver, accept)
        .expect("the driver runs")
        .expect("the listener accepts");
    let close = driver.close_listener(listener).expect("the test driver has room");
    drive(driver, close).expect("the driver runs");
    (stream, peer)
}

/// Sends `before`, one urgent byte, which no usual receive gives, and `after`.
#[cfg(unix)]
pub(crate) fn send_around_urgent(peer: &mut std::net::TcpStream) {
    const MSG_OOB: u32 = 1;
    let urgent = b"!";
    let urgent = Sqe {
        rw_flags: MSG_OOB,
        ..Sqe::send(peer.as_raw_fd(), urgent.as_ptr(), 1)
    };
    peer.write_all(b"before").unwrap();
    assert_eq!(super::poller::call(&urgent, None), Ok(1));
    peer.write_all(b"after").unwrap();
}

/// Lets the driver take the event of the bytes that `stream` has, and then receives until it has `beforeafter`.
#[cfg(unix)]
pub(in crate::driver) fn receive_before_and_after(driver: &mut Driver, stream: &mut impl AsMut<ReadHalf>) {
    let start = Instant::now();
    while start.elapsed() < core::time::Duration::from_millis(20) {
        driver.turn().unwrap();
    }
    let mut received = Vec::new();
    while received.len() < b"beforeafter".len() {
        let receive = driver.recv(stream, Backing::from(Vec::with_capacity(64))).unwrap();
        received.extend_from_slice(drive(driver, receive).unwrap().1.bytes());
    }
    assert_eq!(received, b"beforeafter");
}

/// A receive of a TCP stream stops at urgent data, and no event tells of the bytes after it. So the next receive looks
/// into the socket, and does not wait for an event.
#[cfg(unix)]
pub(in crate::driver) fn the_bytes_after_urgent_data_come_with_no_later_event(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    send_around_urgent(&mut peer);
    receive_before_and_after(&mut driver, &mut stream);
}

/// The bytes of a stream cross its multishot receive in order and with no gap. The receives
/// alternate between selected buffers and the caller's buffer, which ends the multishot receive
/// and copies the kept bytes, also a part of one buffer. With no receive, the direction keeps its
/// most buffers, the receive ends, the pool runs out, and each later receive arms it again.
#[test]
#[cfg(linux_kernel)]
fn the_bytes_of_a_stream_cross_its_multishot_receive_in_order_through_its_bound_and_an_empty_pool() {
    let budget = pool_budget();
    let slot = Layout::from_size_align(64, 64).unwrap();
    let mut driver = driver(Config::new().receives(Shot::Multi));
    driver
        .provide(LocalPool::new(&budget, NonZeroU32::new(KEPT_BUFFERS * 2).unwrap(), slot).unwrap())
        .unwrap();
    // So the budget pays for no other buffer.
    let _rest = budget.reserve(budget.available()).unwrap();
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let sent = numbered(0, 64 * 48);
    let first = driver.recv_selected(&mut stream).unwrap();
    driver.turn().unwrap();
    peer.write_all(&sent).unwrap();
    let mut received = drive(&mut driver, first).unwrap().unwrap().bytes().to_vec();
    // No receive waits: the multishot receive fills buffers until its end.
    for _ in 0..64 {
        driver.turn().unwrap();
    }
    for selected in [true, false].into_iter().cycle() {
        if received.len() == sent.len() {
            break;
        }
        let bytes = if selected {
            let receive = driver.recv_selected(&mut stream).unwrap();
            drive(&mut driver, receive).unwrap().unwrap().bytes().to_vec()
        } else {
            let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(48))).unwrap();
            let (count, buffer) = drive(&mut driver, receive).unwrap();
            assert_eq!(count.unwrap(), buffer.bytes().len());
            buffer.bytes().to_vec()
        };
        assert!(
            (1..=64).contains(&bytes.len()),
            "a receive gives the bytes of one buffer"
        );
        received.extend_from_slice(&bytes);
    }
    assert_eq!(received, sent);
}

/// A receive that drops while it waits loses no byte: the multishot receive of its direction
/// fills a buffer with the bytes that come after the drop, and the next receive gets that buffer.
#[test]
#[cfg(linux_kernel)]
fn the_next_receive_gets_the_bytes_that_the_multishot_receive_took_after_a_dropped_receive() {
    let budget = pool_budget();
    let slot = Layout::from_size_align(64, 64).unwrap();
    let mut pool = LocalPool::new(&budget, NonZeroU32::MIN, slot).unwrap();
    let mut zeroed = WriteLoan::new(pool.acquire().unwrap());
    zeroed.fill_from(&[0; 64]);
    let slot = zeroed.into_inner().as_ptr();
    let mut driver = driver(Config::new().receives(Shot::Multi));
    driver.provide(pool).unwrap();
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let receive = driver.recv_selected(&mut stream).unwrap();
    driver.turn().unwrap();
    drop(receive);
    driver.turn().unwrap();
    peer.write_all(b"kept").unwrap();
    assert_eq!(written_in_place(&mut driver, slot, 4), b"kept");
    let receive = driver.recv_selected(&mut stream).unwrap();
    let kept = drive(&mut driver, receive).unwrap().unwrap();
    assert_eq!((kept.bytes(), kept.as_ptr()), (&b"kept"[..], slot));
}

/// A stream that closes gives the buffers that its multishot receive kept to the ring again, so the
/// next stream receives into each slot of the pool at one time.
#[test]
#[cfg(linux_kernel)]
fn a_stream_that_closes_gives_the_buffers_that_it_kept_to_the_ring_again() {
    let budget = pool_budget();
    let slot = Layout::from_size_align(64, 64).unwrap();
    let mut driver = driver(Config::new().receives(Shot::Multi));
    driver
        .provide(LocalPool::new(&budget, NonZeroU32::new(KEPT_BUFFERS).unwrap(), slot).unwrap())
        .unwrap();
    // So the budget pays for no other buffer.
    let _rest = budget.reserve(budget.available()).unwrap();
    // The bytes of each stream fill each slot of the pool: they are in the socket before the
    // first receive, so each slot gets 64 of them.
    let sent = numbered(0, 64 * KEPT_BUFFERS as usize);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    peer.write_all(&sent).unwrap();
    let receive = driver.recv_selected(&mut stream).unwrap();
    let held = drive(&mut driver, receive).unwrap().unwrap();
    // No receive waits: the multishot receive fills the other slots, and the stream keeps them.
    for _ in 0..64 {
        driver.turn().unwrap();
    }
    let close = driver.close(stream).unwrap();
    drive(&mut driver, close).unwrap();
    drop(held);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    peer.write_all(&sent).unwrap();
    let (mut buffers, mut received) = (Vec::new(), Vec::new());
    while received.len() < sent.len() {
        let receive = driver.recv_selected(&mut stream).unwrap();
        let buffer = drive(&mut driver, receive).unwrap().unwrap();
        received.extend_from_slice(buffer.bytes());
        buffers.push(buffer);
    }
    assert_eq!(received, sent);
}

/// The kernel never writes a buffer that a caller holds: the multishot receive fills only the
/// buffers of the ring, and a held buffer goes back to the ring only after its drop.
#[test]
#[cfg(linux_kernel)]
fn the_multishot_receive_never_writes_a_buffer_that_a_caller_holds() {
    let budget = pool_budget();
    let slot = Layout::from_size_align(64, 64).unwrap();
    let mut driver = driver(Config::new().receives(Shot::Multi));
    driver
        .provide(LocalPool::new(&budget, NonZeroU32::new(2).unwrap(), slot).unwrap())
        .unwrap();
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    peer.write_all(&[1; 64]).unwrap();
    let receive = driver.recv_selected(&mut stream).unwrap();
    let mut held = drive(&mut driver, receive).unwrap().unwrap();
    held.bytes_mut().fill(0xa5);
    for round in 2..10 {
        peer.write_all(&[round; 64]).unwrap();
        let receive = driver.recv_selected(&mut stream).unwrap();
        let buffer = drive(&mut driver, receive).unwrap().unwrap();
        assert_eq!(buffer.bytes(), [round; 64]);
    }
    assert_eq!(held.bytes(), [0xa5; 64]);
}

/// The expected capabilities of the test host. The driver probes the operations themselves.
#[cfg(linux_kernel)]
fn linux_release() -> (u32, u32) {
    let release = std::fs::read_to_string("/proc/sys/kernel/osrelease").expect("Linux gives its release");
    let mut numbers = release.split(['.', '-']).map(|number| number.trim().parse::<u32>());
    let version = (numbers.next(), numbers.next());
    let (Some(Ok(major)), Some(Ok(minor))) = version else {
        panic!("the release {release:?} starts with its version")
    };
    (major, minor)
}

/// The files that a ring with `Files::Registered` names on the kernel of the host.
#[cfg(linux_kernel)]
pub(in crate::driver) fn registered_files() -> Files {
    // Linux 6.13 gives each file its own reference count. Removal releases its descriptor at once.
    if linux_release() >= (6, 13) {
        Files::Registered
    } else {
        Files::Plain
    }
}

/// A stream that gets no place in the file table of the ring, as at a refusal of the kernel,
/// keeps its plain descriptor: its send and its receive run on it, and its close closes it. A
/// kernel that keeps the file of an emptied place open gives the ring no table.
#[cfg(linux_kernel)]
pub(in crate::driver) fn a_stream_with_no_place_in_the_file_table_runs_on_its_plain_descriptor() {
    let mut driver = driver(Config::new().files(Files::Registered).delivery(Delivery::Controlled));
    assert_eq!(driver.report().files(), registered_files());
    if driver.report().files() == Files::Plain {
        return;
    }
    let mut listener = listen(&mut driver, "127.0.0.1:0");
    let mut peer = std::net::TcpStream::connect(listener.local_addr()).unwrap();
    driver.control().unwrap().fail_next_registration().unwrap();
    let accept = driver.accept(&mut listener).unwrap();
    let (mut stream, _) = drive(&mut driver, accept).unwrap().unwrap();

    let send = driver.send(&mut stream, Lease::from(b"ping".to_vec())).unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 4);
    let mut received = [0; 4];
    peer.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"ping");
    peer.write_all(b"pong").unwrap();
    let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(4))).unwrap();
    let (count, buffer) = drive(&mut driver, receive).unwrap();
    assert_eq!((count.unwrap(), buffer.bytes()), (4, &b"pong"[..]));

    let close = driver.close(stream).unwrap();
    drive(&mut driver, close).unwrap();
    assert_eq!(peer.read(&mut received).unwrap(), 0, "the close ends the stream");
}

/// On Windows, the socket of `stream` gets no send buffer (`SO_SNDBUF` 0), so a send larger than
/// the window of a peer that does not read waits in the kernel. With a send buffer, the stack takes
/// each byte of a send of 64 MiB at once.
#[cfg(target_os = "windows")]
fn unbuffered(driver: &mut Driver, stream: &TcpStream) {
    let options = TcpOptions {
        send_buffer: Some(0),
        ..TcpOptions::default()
    };
    driver
        .set_options(stream, options)
        .expect("the socket takes the option");
}

/// On Windows, a send goes in part only when its connection fails, so the case resets the
/// connection of the send that waits (`unbuffered`): after turns that submit it and a pause in
/// which the window of the peer fills, a close of `peer`, which has unread bytes, resets the
/// connection. The send then ends with the count of the bytes that went, and no peer remains to
/// read them. A send that ended before the reset gives each byte, which its case refuses.
#[cfg(target_os = "windows")]
fn reset(driver: &mut Driver, peer: std::net::TcpStream) {
    for _ in 0..10 {
        driver.turn().expect("a turn of the test driver works");
    }
    thread::sleep(core::time::Duration::from_millis(100));
    drop(peer);
}

/// Whether `future` is still pending after turns of `driver`, which give each completion that the
/// backend posted to its future.
pub(in crate::driver) fn waits<F: Future + Unpin>(driver: &mut Driver, future: &mut F) -> bool {
    for _ in 0..10 {
        driver.turn().expect("a turn of the test driver works");
    }
    Pin::new(future)
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
}

/// Sends a numbered stream from 0 until the socket buffers hold no more bytes while the peer does
/// not read, and gives the count that went. The loopback can deliver the segments of a send after
/// its return: on macOS each time, and on Linux under load. The window of the peer then fills after
/// the send, and the send buffer has room again. Each next send of 4 MiB takes that room, until one
/// send finds no room for 200 ms. Its cancel then ends it with no byte sent. A send that waits
/// wakes only when the socket has much room again, so less room can be there after its wait: one
/// more send takes it with its first attempt, and the fill ends when that send also finds no room
/// for 200 ms. The socket buffers hold at most 8 MiB on each side (`kern.ipc.maxsockbuf` of macOS,
/// and the `tcp_wmem` and `tcp_rmem` maxima of Linux), so `SENDS_MAX` sends of 4 MiB are more than
/// they hold.
#[cfg(unix)]
fn fill(driver: &mut Driver, stream: &mut TcpStream) -> usize {
    const SENDS_MAX: usize = 64;
    let mut filled = 0;
    // The send before this one waited for 200 ms and sent no byte.
    let mut full = false;
    'fill: for _ in 0..SENDS_MAX {
        let mut send = driver
            .send(stream, Lease::from(numbered(filled, 4 << 20)))
            .expect("the test driver has room");
        let start = Instant::now();
        while start.elapsed() < core::time::Duration::from_millis(200) {
            driver.turn().expect("a turn of the test driver works");
            if let Poll::Ready(output) = Pin::new(&mut send).poll(&mut Context::from_waker(Waker::noop())) {
                filled += output.expect("the driver runs").0.expect("the send works");
                full = false;
                continue 'fill;
            }
            thread::sleep(core::time::Duration::from_millis(1));
        }
        send.cancel();
        match drive(driver, send).expect("the driver runs").0 {
            // Room came at the end of the wait, before the cancel.
            Ok(sent) => {
                filled += sent;
                full = false;
            }
            Err(error) => {
                assert_eq!(error.raw_os_error(), Some(ECANCELED), "the send failed");
                if full {
                    return filled;
                }
                full = true;
            }
        }
    }
    panic!("the socket took {SENDS_MAX} sends of 4 MiB while its peer did not read");
}

/// A send of 64 MiB that waits in the kernel, because the peer does not read and the socket has no
/// send buffer (`unbuffered`), and whose future drops. A dropped send is not cancelled: it holds the
/// write direction until the peer reads each of its bytes, so each later send waits behind it.
/// Gives its count. A send on Windows goes whole or fails, so this form takes the place of a send
/// that goes only in part.
#[cfg(target_os = "windows")]
fn fill(driver: &mut Driver, stream: &mut TcpStream) -> usize {
    unbuffered(driver, stream);
    let mut send = driver
        .send(stream, Lease::from(numbered(0, 64 << 20)))
        .expect("the test driver has room");
    assert!(waits(driver, &mut send), "the send did not wait");
    drop(send);
    64 << 20
}

/// A receive whose future drops after its bytes came leaves them with the stream. The next
/// receives give them before they submit, as many as fit each buffer, with one counted copy, and
/// the stream keeps the rest. Each byte comes once and in order with the bytes after it.
pub(in crate::driver) fn a_dropped_receive_leaves_its_bytes_to_the_next_receives_in_order(backend: Backend) {
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    peer.write_all(&numbered(0, 1000)).unwrap();
    let receive = driver
        .recv(&mut stream, Backing::from(Vec::with_capacity(4096)))
        .unwrap();
    let id = hold(&mut driver, &receive);
    let kept = usize::try_from(posted(&mut driver, id).unwrap()).unwrap();
    drop(receive);
    peer.write_all(&numbered(1000, 500)).unwrap();
    peer.shutdown(std::net::Shutdown::Write).unwrap();

    // Receive until the end of the stream, so that a lost run of bytes shows as a short stream.
    let mut received = Vec::new();
    loop {
        let receive = driver
            .recv(&mut stream, Backing::from(Vec::with_capacity(300)))
            .unwrap();
        let (count, buffer) = drive(&mut driver, receive).unwrap();
        if count.unwrap() == 0 {
            break;
        }
        received.extend_from_slice(buffer.bytes());
    }
    assert_eq!(received, numbered(0, 1500));
    assert_eq!(driver.copied(), u64::try_from(kept).unwrap());
}

/// A stream that one driver accepted and released runs on a second driver that adopts it, as one
/// acceptor gives each connection to another worker: the bytes cross it in order both ways. The
/// release refuses while a dropped receive left its bytes with the stream, so they stay with the
/// connection. An adopt refuses each descriptor that is not a connected TCP socket, and gives it
/// back.
#[cfg(unix)]
pub(in crate::driver) fn a_stream_that_one_driver_releases_runs_on_the_driver_that_adopts_it(backend: Backend) {
    let mut acceptor = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let mut worker = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (stream, mut peer) = connected(&mut acceptor, "127.0.0.1:0");
    let fd = acceptor
        .release_stream(stream)
        .expect("an accepted stream has no state");
    let mut stream = worker
        .adopt_stream(fd)
        .expect("the descriptor is a connected TCP socket");

    peer.write_all(&numbered(0, 1000)).unwrap();
    let mut received = Vec::new();
    while received.len() < 1000 {
        let receive = worker
            .recv(&mut stream, Backing::from(Vec::with_capacity(4096)))
            .unwrap();
        let (count, buffer) = drive(&mut worker, receive).unwrap();
        assert!(count.unwrap() > 0, "the stream ended after {} bytes", received.len());
        received.extend_from_slice(buffer.bytes());
    }
    assert_eq!(received, numbered(0, 1000));
    let send = worker.send(&mut stream, Lease::from(numbered(1000, 1000))).unwrap();
    assert_eq!(drive(&mut worker, send).unwrap().0.unwrap(), 1000);
    let mut echoed = [0; 1000];
    peer.read_exact(&mut echoed).unwrap();
    assert_eq!(echoed[..], numbered(1000, 1000));

    // A receive whose future drops after its bytes came leaves them with the stream.
    peer.write_all(&numbered(2000, 10)).unwrap();
    let receive = worker
        .recv(&mut stream, Backing::from(Vec::with_capacity(4096)))
        .unwrap();
    let id = hold(&mut worker, &receive);
    assert_eq!(posted(&mut worker, id).unwrap(), 10);
    drop(receive);
    let refused = worker.release_stream(stream).expect_err("the stream keeps the bytes");
    assert_eq!(refused.reason(), Reason::Busy);
    let mut stream = refused.into_inner();
    let receive = worker
        .recv(&mut stream, Backing::from(Vec::with_capacity(4096)))
        .unwrap();
    let (count, buffer) = drive(&mut worker, receive).unwrap();
    assert_eq!((count.unwrap(), buffer.bytes()), (10, &numbered(2000, 10)[..]));

    // Each descriptor fails one check: the type, the peer, and the address family.
    let udp = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    udp.connect(udp.local_addr().unwrap()).unwrap();
    let udp = OwnedFd::from(udp);
    let listener = OwnedFd::from(std::net::TcpListener::bind("127.0.0.1:0").unwrap());
    let (local, _other) = std::os::unix::net::UnixStream::pair().unwrap();
    for fd in [udp, listener, OwnedFd::from(local)] {
        let raw = fd.as_raw_fd();
        let refused = worker
            .adopt_stream(fd)
            .expect_err("the descriptor is not a connected TCP socket");
        assert_eq!(
            (refused.reason(), refused.into_inner().as_raw_fd()),
            (Reason::NotTcp, raw)
        );
    }
}

/// `ECONNRESET` (`include/uapi/asm-generic/errno.h`, and `sys/errno.h` of macOS).
#[cfg(linux_kernel)]
const ECONNRESET: i32 = 104;
#[cfg(target_vendor = "apple")]
const ECONNRESET: i32 = 54;
#[cfg(target_os = "windows")]
const ECONNRESET: i32 = 10054;

/// A receive whose future drops after it failed leaves its error with the stream, and the next
/// receive gives it. The peer resets the connection: it closes with bytes that it did not read.
pub(in crate::driver) fn a_dropped_receive_that_failed_leaves_its_error_to_the_next_receive(backend: Backend) {
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (mut stream, peer) = connected(&mut driver, "127.0.0.1:0");
    let send = driver.send(&mut stream, Lease::from(b"unread".to_vec())).unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 6);
    assert_eq!(peer.peek(&mut [0; 6]).unwrap(), 6, "the bytes wait in the peer");
    let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(64))).unwrap();
    let id = hold(&mut driver, &receive);
    drop(peer);
    let failed = posted(&mut driver, id).unwrap_err();
    assert_eq!(failed.raw_os_error(), Some(ECONNRESET));
    drop(receive);

    let next = driver.recv(&mut stream, Backing::from(Vec::with_capacity(64))).unwrap();
    let error = drive(&mut driver, next).unwrap().0.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ConnectionReset);
}

/// An explicit cancel of a receive whose bytes came gives the original buffer with the bytes,
/// with no copy.
pub(in crate::driver) fn an_explicit_cancel_of_a_receive_gives_its_buffer_and_bytes_with_no_copy(backend: Backend) {
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    peer.write_all(b"hello").unwrap();
    let buffer = Backing::from(Vec::with_capacity(64));
    let address = buffer.as_ptr();
    let receive = driver.recv(&mut stream, buffer).unwrap();
    let id = hold(&mut driver, &receive);
    posted(&mut driver, id).unwrap();
    receive.cancel();
    let (count, buffer) = drive(&mut driver, receive).unwrap();
    assert_eq!(
        (count.unwrap(), buffer.as_ptr(), buffer.bytes()),
        (5, address, &b"hello"[..])
    );
    assert_eq!(driver.copied(), 0);
}

/// A receive whose future is forgotten after its bytes came leaves them to the next receive on
/// its half, which gives them before it submits.
#[expect(clippy::mem_forget, reason = "the test forgets a future, as a caller can")]
pub(in crate::driver) fn a_forgotten_receive_leaves_its_bytes_to_the_next_receive_which_gives_them_before_it_submits(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, mut peer) = connected(&mut driver, "[::1]:0");
    let (reader, _) = stream.split();
    let receive = driver.recv(reader, Backing::from(Vec::with_capacity(64))).unwrap();
    peer.write_all(b"kept").unwrap();
    drive_until_completed(&mut driver);
    mem::forget(receive);

    let next = driver.recv(reader, Backing::from(Vec::with_capacity(64))).unwrap();
    assert_eq!(driver.queue.unsubmitted(), 0, "the receive submitted");
    let (count, buffer) = drive(&mut driver, next).unwrap();
    assert_eq!((count.unwrap(), buffer.bytes()), (4, &b"kept"[..]));
    assert_eq!(driver.copied(), 4);
}

/// A send whose future drops sends only part of its bytes, so the write direction fails. The next
/// send gives the count of the bytes that went, each later send gives no count, and the close
/// reports none: the count is reported once. The peer reads exactly those bytes.
pub(in crate::driver) fn a_dropped_partial_send_fails_the_write_direction_and_reports_its_count_once(backend: Backend) {
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (mut stream, peer) = connected(&mut driver, "127.0.0.1:0");
    #[cfg(target_os = "windows")]
    unbuffered(&mut driver, &stream);
    let send = driver.send(&mut stream, Lease::from(numbered(0, 64 << 20))).unwrap();
    let id = hold(&mut driver, &send);
    drop(send);
    #[cfg(target_os = "windows")]
    reset(&mut driver, peer);
    let sent = usize::try_from(posted(&mut driver, id).unwrap()).unwrap();
    assert!(0 < sent && sent < 64 << 20, "the send sent all or nothing: {sent}");
    driver.turn().unwrap();

    let next = driver.send(&mut stream, Lease::from(b"next".to_vec())).unwrap();
    let failed = drive(&mut driver, next).unwrap().0.unwrap_err();
    assert_eq!(
        WriteFailed::of(&failed).map(WriteFailed::sent),
        Some(SendCount::Sent(sent))
    );
    let later = driver.send(&mut stream, Lease::from(b"later".to_vec())).unwrap();
    let failed = drive(&mut driver, later).unwrap().0.unwrap_err();
    assert_eq!(
        WriteFailed::of(&failed).map(WriteFailed::sent),
        Some(SendCount::Settled)
    );
    let close = driver.close(stream).unwrap();
    assert_eq!(drive(&mut driver, close).unwrap().sent(), SendCount::Settled);

    #[cfg(unix)]
    {
        let mut peer = peer;
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        assert!(received == numbered(0, sent), "the peer read other bytes");
    }
}

/// A send of each byte of a lease that is larger than the buffers of the socket sends each byte, in
/// as many sends of the kernel as it takes: the future gives the length of the lease. A send of
/// each byte whose future drops at once runs on and sends each byte too, and the next send follows
/// it with no failure. The peer reads each byte in order.
pub(in crate::driver) fn a_send_of_each_byte_sends_each_byte_also_after_its_drop(backend: Backend) {
    const LEN: usize = 16 << 20;
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let reader = thread::spawn(move || {
        let mut received = alloc::vec![0; 2 * LEN + 4];
        peer.read_exact(&mut received).unwrap();
        received
    });
    let send = driver.send_all(&mut stream, Lease::from(numbered(0, LEN))).unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), LEN);
    drop(driver.send_all(&mut stream, Lease::from(numbered(LEN, LEN))).unwrap());
    let next = driver.send(&mut stream, Lease::from(b"next".to_vec())).unwrap();
    assert_eq!(drive(&mut driver, next).unwrap().0.unwrap(), 4);
    let received = reader.join().unwrap();
    assert!(received[..2 * LEN] == numbered(0, 2 * LEN), "the peer read other bytes");
    assert_eq!(&received[2 * LEN..], b"next");
    driver.teardown().unwrap();
}

/// A send of each byte that a reset of the connection ends after some bytes gives the exact count
/// of the bytes that went, in a [`WriteFailed`], and the kind of the kernel error. When its future
/// dropped, the write direction fails, and the next send gives that count and that kind.
#[cfg(unix)]
pub(in crate::driver) fn a_send_of_each_byte_that_a_reset_ends_gives_the_count_of_the_bytes_that_went(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new(), backend);
    for dropped in [false, true] {
        let (mut stream, peer) = connected(&mut driver, "127.0.0.1:0");
        let send = driver
            .send_all(&mut stream, Lease::from(numbered(0, 64 << 20)))
            .unwrap();
        let send = if dropped {
            drop(send);
            None
        } else {
            Some(send)
        };
        // The first sends fill the buffers of both sockets, and then the send waits for room. A
        // close with unread bytes resets the connection.
        for _ in 0..10 {
            driver.turn().unwrap();
        }
        thread::sleep(core::time::Duration::from_millis(100));
        drop(peer);
        let failed = match send {
            Some(send) => drive(&mut driver, send).unwrap().0.unwrap_err(),
            None => {
                let next = driver.send(&mut stream, Lease::from(b"next".to_vec())).unwrap();
                drive(&mut driver, next).unwrap().0.unwrap_err()
            }
        };
        let Some(SendCount::Sent(went)) = WriteFailed::of(&failed).map(WriteFailed::sent) else {
            panic!("the send gives the count of the bytes that went: {failed}");
        };
        assert!(0 < went && went < 64 << 20, "the send sent all or nothing: {went}");
        assert!(
            matches!(
                failed.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
            ),
            "{failed:?}"
        );
        let close = driver.close(stream).unwrap();
        drive(&mut driver, close).unwrap();
    }
    driver.teardown().unwrap();
}

/// A send whose future drops and that sends all its bytes reports nothing, and the next send
/// succeeds after it.
pub(in crate::driver) fn a_dropped_send_that_sends_all_its_bytes_reports_nothing_and_the_next_send_succeeds(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    drop(driver.send(&mut stream, Lease::from(numbered(0, 1000))).unwrap());
    let next = driver.send(&mut stream, Lease::from(numbered(1000, 1000))).unwrap();
    assert_eq!(drive(&mut driver, next).unwrap().0.unwrap(), 1000);
    let close = driver.close(stream).unwrap();
    assert_eq!(drive(&mut driver, close).unwrap().sent(), SendCount::Settled);

    let mut received = Vec::new();
    peer.read_to_end(&mut received).unwrap();
    assert_eq!(received, numbered(0, 2000));
}

/// Two sends whose futures drop, one in the kernel and one that waits for it, still run, and a
/// third send waits behind them and completes after both. Each submits after the end of the one
/// before it: the peer reads one numbered stream in order.
pub(in crate::driver) fn two_dropped_sends_and_a_third_send_run_in_start_order(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let filled = fill(&mut driver, &mut stream);
    let first = driver.send(&mut stream, Lease::from(numbered(filled, 4096))).unwrap();
    driver.turn().unwrap();
    drop(first);
    drop(
        driver
            .send(&mut stream, Lease::from(numbered(filled + 4096, 4096)))
            .unwrap(),
    );
    let third = driver
        .send(&mut stream, Lease::from(numbered(filled + 8192, 4096)))
        .unwrap();
    assert_eq!(
        driver.queue.unsubmitted(),
        0,
        "a send submitted before the send before it ended"
    );

    let reader = thread::spawn(move || {
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        received
    });
    assert_eq!(drive(&mut driver, third).unwrap().0.unwrap(), 4096);
    let close = driver.close(stream).unwrap();
    assert_eq!(drive(&mut driver, close).unwrap().sent(), SendCount::Settled);
    assert!(
        reader.join().unwrap() == numbered(0, filled + 3 * 4096),
        "the peer read other bytes"
    );
}

/// A lease of 4096 numbered bytes from `start`, whose release records "released" in `log`.
fn recorded_lease(log: &Log, start: usize) -> Lease {
    let mut loan = WriteLoan::new(recorded(log, 4096));
    assert_eq!(loan.fill_from(&numbered(start, 4096)), 4096);
    Lease::from(loan.into_inner())
}

/// A dropped send that waits in the driver behind a send in the kernel never runs when the close
/// comes first: the close ends it with no submission, and its lease returns once, through its
/// release hook, before the close returns. The peer reads none of its bytes.
#[cfg(linux_kernel)]
pub(in crate::driver) fn close_ends_a_waiting_send_unsent_and_releases_its_lease_once(backend: Backend) {
    let log = Log::default();
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let filled = fill(&mut driver, &mut stream);
    drop(driver.send(&mut stream, Lease::from(numbered(filled, 4096))).unwrap());
    driver.turn().unwrap();
    drop(driver.send(&mut stream, recorded_lease(&log, filled + 4096)).unwrap());
    assert_eq!(driver.queue.unsubmitted(), 0, "the waiting send submitted");

    let close = driver.close(stream).unwrap();
    assert_eq!(
        driver.queue.unsubmitted(),
        1,
        "the close did not push exactly the cancel of the send in the kernel"
    );
    assert_eq!(drive(&mut driver, close).unwrap().sent(), SendCount::Sent(0));
    assert_eq!(taken(&log), ["released"]);
    let mut received = Vec::new();
    peer.read_to_end(&mut received).unwrap();
    assert!(
        received == numbered(0, filled),
        "the peer read bytes of a cancelled send"
    );
}

/// A send that waits in the driver behind a send in the kernel never runs when teardown comes
/// first: teardown ends it with no submission and cancels only the send in the kernel. The lease
/// of the waiting send returns once, through its release hook, and its future gives `Ended`.
#[cfg(linux_kernel)]
pub(in crate::driver) fn teardown_ends_a_waiting_send_unsent_and_releases_its_lease_once(backend: Backend) {
    let log = Log::default();
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, _peer) = connected(&mut driver, "127.0.0.1:0");
    let filled = fill(&mut driver, &mut stream);
    drop(driver.send(&mut stream, Lease::from(numbered(filled, 4096))).unwrap());
    driver.turn().unwrap();
    let waiting = driver.send(&mut stream, recorded_lease(&log, filled + 4096)).unwrap();
    assert_eq!(driver.queue.unsubmitted(), 0, "the waiting send submitted");

    assert_eq!(driver.teardown().unwrap().cancelled(), 1);
    assert_eq!(taken(&log), ["released"]);
    assert_matches!(block_on(waiting), Err(Ended));
}

/// An explicit cancel of a send that waits for room gives its lease and its progress, and the
/// next send in the direction succeeds.
pub(in crate::driver) fn an_explicit_cancel_of_a_send_gives_its_progress_and_keeps_the_direction_usable(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let filled = fill(&mut driver, &mut stream);
    let send = driver.send(&mut stream, Lease::from(numbered(filled, 4096))).unwrap();
    driver.turn().unwrap();
    send.cancel();
    let (result, lease) = drive(&mut driver, send).unwrap();
    assert_eq!(result.unwrap_err().raw_os_error(), Some(ECANCELED));
    assert_eq!(lease.initialized(), 4096);

    let reader = thread::spawn(move || {
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        received
    });
    let next = driver.send(&mut stream, lease).unwrap();
    assert_eq!(drive(&mut driver, next).unwrap().0.unwrap(), 4096);
    let close = driver.close(stream).unwrap();
    assert_eq!(drive(&mut driver, close).unwrap().sent(), SendCount::Settled);
    assert!(
        reader.join().unwrap() == numbered(0, filled + 4096),
        "the peer read other bytes"
    );
}

/// A server at its limit of resources loses no connection and gives no error: the accept waits, and
/// it ends with the connection of the client after a close.
pub(in crate::driver) fn a_full_driver_keeps_the_connection_for_the_accept_after_a_close(backend: Backend) {
    let mut driver = suite::driver(Config::new().resources(2), backend);
    let mut listener = listen(&mut driver, "127.0.0.1:0");
    let _first = std::net::TcpStream::connect(listener.local_addr()).unwrap();
    let accept = driver.accept(&mut listener).unwrap();
    let (held, _) = drive(&mut driver, accept).unwrap().unwrap();
    let client = std::net::TcpStream::connect(listener.local_addr()).unwrap();
    let mut accept = driver.accept(&mut listener).unwrap();
    turn_a_while(&mut driver);
    assert!(
        Pin::new(&mut accept)
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending(),
        "the accept did not wait"
    );

    let close = driver.close(held).unwrap();
    drive(&mut driver, close).unwrap();
    let (_stream, peer) = drive(&mut driver, accept).unwrap().unwrap();
    assert_eq!(peer, client.local_addr().unwrap());
}

/// A user of a driver with each resource slot in use learns the cause: a connect, a bind or an open refuses at the
/// call, and an open that loses the last slot while it runs fails. Each text names the setting to raise. An "out of
/// memory" alone hid the cause.
pub(in crate::driver) fn a_full_driver_refuses_a_new_resource_and_names_the_setting(backend: Backend) {
    let mut driver = suite::driver(Config::new().resources(2), backend);
    let _listener = listen(&mut driver, "127.0.0.1:0");
    // Another socket can have the UDP port with the number of the TCP port.
    let address = "127.0.0.1:0".parse().unwrap();
    let program = std::env::current_exe().unwrap();
    let open = driver.open_file(&program, OpenOptions::new().read(true)).unwrap();
    let _last = driver.bind_udp(address, UdpOptions::default()).unwrap();
    let error = drive(&mut driver, open).unwrap().unwrap_err();
    assert!(format!("{error}").contains("Config::resources"));

    let refusals = [
        driver.connect(address, TcpOptions::default()).map(drop),
        driver.bind_udp(address, UdpOptions::default()).map(drop),
        driver.connect_ipc(Path::new("none")).map(drop),
        driver
            .open_file(Path::new("none"), OpenOptions::new().read(true))
            .map(drop),
    ];
    for refused in refusals.map(Result::unwrap_err) {
        assert_eq!(refused.reason(), Reason::Resources);
        assert!(format!("{refused}").contains("Config::resources"));
    }
}

/// An accept whose future drops after the kernel accepted a connection leaves it with the
/// listener, and the next accept gives it, with its peer address, before it submits. On IPv4 and
/// on IPv6.
pub(in crate::driver) fn a_dropped_accept_leaves_its_connection_to_the_next_accept(backend: Backend) {
    for address in ["127.0.0.1:0", "[::1]:0"] {
        let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
        let mut listener = listen(&mut driver, address);
        let address = listener.local_addr();
        let accept = driver.accept(&mut listener).unwrap();
        let id = hold(&mut driver, &accept);
        let mut client = std::net::TcpStream::connect(address).unwrap();
        posted(&mut driver, id).unwrap();
        drop(accept);
        driver.turn().unwrap();

        let next = driver.accept(&mut listener).unwrap();
        assert_eq!(driver.queue.unsubmitted(), 0, "the accept submitted");
        let (mut stream, peer) = drive(&mut driver, next).unwrap().unwrap();
        assert_eq!(peer, client.local_addr().unwrap());
        client.write_all(b"up").unwrap();
        let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(8))).unwrap();
        assert_eq!(drive(&mut driver, receive).unwrap().1.bytes(), b"up");
    }
}

/// A close releases the bytes that no receive took, through the release hook of their buffer,
/// and a close of a listener closes the connection that no accept took: its client reads the end
/// of the stream.
pub(in crate::driver) fn close_releases_the_bytes_and_the_connection_that_no_operation_took(backend: Backend) {
    let log = Log::default();
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    peer.write_all(b"unread").unwrap();
    let receive = driver.recv(&mut stream, recorded(&log, 64)).unwrap();
    let id = hold(&mut driver, &receive);
    posted(&mut driver, id).unwrap();
    drop(receive);
    driver.turn().unwrap();
    assert!(taken(&log).is_empty(), "the stream did not keep the bytes");
    let close = driver.close(stream).unwrap();
    drive(&mut driver, close).unwrap();
    assert_eq!(taken(&log), ["released"]);

    let mut listener = listen(&mut driver, "127.0.0.1:0");
    let address = listener.local_addr();
    let accept = driver.accept(&mut listener).unwrap();
    let id = hold(&mut driver, &accept);
    let mut client = std::net::TcpStream::connect(address).unwrap();
    posted(&mut driver, id).unwrap();
    drop(accept);
    driver.turn().unwrap();
    let close = driver.close_listener(listener).unwrap();
    drive(&mut driver, close).unwrap();
    let mut byte = [0];
    assert_eq!(client.read(&mut byte).unwrap(), 0);
}

/// A close of a stream whose peer neither reads nor sends, with a dropped receive and a dropped
/// send in the kernel, sends one cancel for each of them, by its own user data. Each cancel finds
/// its operation in flight, each operation gets its own result, and the close returns and reports
/// the count of the send.
pub(in crate::driver) fn close_cancels_each_dropped_operation_by_its_own_request_and_reports_the_send(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (mut stream, _peer) = connected(&mut driver, "127.0.0.1:0");
    let filled = fill(&mut driver, &mut stream);
    let (reader, writer) = stream.split();
    let receive = driver.recv(reader, Backing::from(Vec::with_capacity(64))).unwrap();
    let send = driver.send(writer, Lease::from(numbered(filled, 4096))).unwrap();
    // On Windows, the dropped send in the kernel is the send of `fill`, and this send waits in the
    // driver behind it. The cancel of the send of `fill` aborts the connection: it gives the abort
    // and no count, and the close reports the unknown count.
    #[cfg(unix)]
    let (ids, sent) = (
        [hold(&mut driver, &receive), hold(&mut driver, &send)],
        SendCount::Sent(0),
    );
    #[cfg(target_os = "windows")]
    let (ids, sent) = ([hold(&mut driver, &receive)], SendCount::Unknown);
    driver.turn().unwrap();
    drop((receive, send));

    let close = driver.close(stream).unwrap();
    assert_eq!(
        driver.queue.unsubmitted(),
        2,
        "the close did not push one cancel for each operation"
    );
    // Each operation in the kernel ends only by its own cancel, so a cancel that missed its target,
    // or that named another operation, leaves an operation that does not end with `ECANCELED`.
    for id in ids {
        let end = posted(&mut driver, id).unwrap_err();
        assert_eq!(end.raw_os_error(), Some(ECANCELED), "a cancel missed its target");
    }
    assert_eq!(drive(&mut driver, close).unwrap().sent(), sent);
}

/// On Windows, an explicit cancel of a send that runs in the kernel calls no `CancelIoEx`, which
/// would abort the connection: the send ends at its packet when the peer reads, with its exact
/// count, and a next send and a receive on the stream succeed. With no send buffer and a peer that
/// does not read, the cancel waits, and a close then aborts the dropped send and reports no count.
#[cfg(target_os = "windows")]
pub(in crate::driver) fn an_explicit_cancel_of_a_send_in_the_kernel_waits_for_its_packet_and_a_close_aborts_it(
    backend: Backend,
) {
    const LEN: usize = 64 << 20;
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    unbuffered(&mut driver, &stream);
    let mut send = driver.send(&mut stream, Lease::from(numbered(0, LEN))).unwrap();
    assert!(waits(&mut driver, &mut send), "the send did not wait");
    send.cancel();
    assert!(waits(&mut driver, &mut send), "the cancel ended the send that runs");
    let reader = thread::spawn(move || {
        let mut received = alloc::vec![0; LEN + 4];
        peer.read_exact(&mut received).unwrap();
        peer.write_all(b"up").unwrap();
        (received, peer)
    });
    let (sent, lease) = drive(&mut driver, send).unwrap();
    assert_eq!(sent.unwrap(), LEN);
    assert_eq!(lease.initialized(), LEN);
    let next = driver.send(&mut stream, Lease::from(b"next".to_vec())).unwrap();
    assert_eq!(drive(&mut driver, next).unwrap().0.unwrap(), 4);
    let (received, _peer) = reader.join().unwrap();
    assert!(
        received == [numbered(0, LEN), b"next".to_vec()].concat(),
        "the peer read other bytes"
    );
    let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(8))).unwrap();
    assert_eq!(drive(&mut driver, receive).unwrap().1.bytes(), b"up");

    let (mut stream, _peer) = connected(&mut driver, "127.0.0.1:0");
    unbuffered(&mut driver, &stream);
    let mut send = driver.send(&mut stream, Lease::from(numbered(0, LEN))).unwrap();
    assert!(waits(&mut driver, &mut send), "the second send did not wait");
    send.cancel();
    assert!(waits(&mut driver, &mut send), "the cancel ended the second send");
    drop(send);
    let close = driver.close(stream).unwrap();
    assert_eq!(drive(&mut driver, close).unwrap().sent(), SendCount::Unknown);
}

/// On Windows, a buffer stays owned after `CancelIoEx` until the packet of its operation: the
/// close of a stream with a forgotten receive cancels the receive, the cancel gives its own result
/// at once, and the receive gives its result, `ERROR_OPERATION_ABORTED`, only from its packet.
/// The buffer returns once, after that packet.
#[cfg(target_os = "windows")]
#[expect(clippy::mem_forget, reason = "the test forgets a future, as a caller can")]
pub(in crate::driver) fn a_cancelled_receive_keeps_its_buffer_until_its_packet(backend: Backend) {
    let log = Log::default();
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (mut stream, _peer) = connected(&mut driver, "127.0.0.1:0");
    let receive = driver.recv(&mut stream, recorded(&log, 16)).unwrap();
    let id = hold(&mut driver, &receive);
    mem::forget(receive);
    driver.turn().unwrap();
    let close = driver.close(stream).unwrap();
    let ended = held(&mut driver, id).unwrap_err();
    assert_eq!(ended.raw_os_error(), Some(ECANCELED));
    assert!(
        taken(&log).is_empty(),
        "the buffer returned before the driver took the packet"
    );
    driver.control().unwrap().deliver(id).unwrap();
    drive(&mut driver, close).unwrap();
    assert_eq!(taken(&log), ["released"]);
}

/// Idle connections whose receives wait for a buffer that the kernel selects hold no receive
/// buffer: eight receives wait while the pool has one slot, and its charge does not change. The
/// data of the last connection then arrives in that slot.
pub(in crate::driver) fn idle_connections_with_a_waiting_selecting_receive_hold_no_receive_buffer(backend: Backend) {
    let budget = pool_budget();
    let slot = Layout::from_size_align(64, 64).unwrap();
    let mut driver = suite::driver(Config::new(), backend);
    driver
        .provide(LocalPool::new(&budget, NonZeroU32::MIN, slot).unwrap())
        .unwrap();
    let charged = budget.available();
    let (mut streams, mut peers): (Vec<_>, Vec<_>) = (0..8).map(|_| connected(&mut driver, "127.0.0.1:0")).unzip();
    let mut waiting = Vec::new();
    for stream in &mut streams {
        waiting.push(driver.recv_selected(stream).unwrap());
    }
    driver.turn().unwrap();
    assert_eq!(budget.available(), charged);

    peers.last_mut().unwrap().write_all(b"last").unwrap();
    let last = waiting.pop().unwrap();
    assert_eq!(drive(&mut driver, last).unwrap().unwrap().bytes(), b"last");
    drop(waiting);
    driver.teardown().unwrap();
}

/// Turns the driver until no operation runs and no event can come, for at most 1000 turns.
#[cfg(unix)]
fn settle(driver: &mut Driver) {
    let bound = Bound::new();
    for _ in 0..1000 {
        if !driver.busy() {
            break;
        }
        let more = driver.turn().expect("a turn of the test driver works").more();
        // A wait with no operation in flight would wait for an event that cannot come.
        if !more && driver.busy() {
            bound.wait(driver, || "each running operation".to_owned());
        }
    }
    assert!(!driver.busy(), "an operation still runs after 1000 turns");
}

/// The descriptors that this process has open: Linux lists them in `/proc/self/fd`, and macOS in
/// `/dev/fd`.
#[cfg(unix)]
fn descriptors() -> usize {
    let directory = if cfg!(linux_kernel) { "/proc/self/fd" } else { "/dev/fd" };
    std::fs::read_dir(directory)
        .expect("the system lists the descriptors of a process")
        .count()
}

#[cfg(target_os = "linux")]
#[test]
fn descriptor_preparation_grows_the_table_and_preserves_open_files() {
    let file = File::open("/proc/self/status").unwrap();
    let before = descriptors();
    let occupied = u32::try_from(file.as_raw_fd()).unwrap();
    super::prepare_descriptors(NonZeroU32::new(occupied + 1).unwrap()).unwrap();
    super::prepare_descriptors(NonZeroU32::new(256).unwrap()).unwrap();
    let status = io::read_to_string(&file).unwrap();
    let slots = status.lines().find_map(|line| line.strip_prefix("FDSize:")).unwrap();
    assert!(slots.trim().parse::<u32>().unwrap() >= 256);
    assert_eq!(descriptors(), before);

    // The minimum fits in an int but exceeds the kernel limit. The source must close on error.
    assert!(super::prepare_descriptors(NonZeroU32::new(1 << 31).unwrap()).is_err());
    assert_eq!(descriptors(), before);
}

/// A connect to a port with no listener gives the typed refusal of the system, on IPv4 and IPv6.
pub(in crate::driver) fn a_connect_to_a_port_with_no_listener_is_refused(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    for address in ["127.0.0.1:0", "[::1]:0"] {
        // A port that was free and has no listener now.
        let free = std::net::TcpListener::bind(address).unwrap().local_addr().unwrap();
        let connect = driver.connect(free, TcpOptions::default()).unwrap();
        let refused = drive(&mut driver, connect).unwrap().unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::ConnectionRefused);
    }
}

/// A stream that the driver connected waits for bytes that come after its receive, and for room to
/// send while its peer does not read, and each wait ends. On epoll and kqueue, the wait of the
/// connect does not replace the registration of the socket, which each later wait needs.
pub(in crate::driver) fn a_connected_stream_waits_for_late_bytes_and_for_room_to_send(backend: Backend) {
    const TOTAL: usize = 16 << 20;
    let mut driver = suite::driver(Config::new(), backend);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let connect = driver
        .connect(listener.local_addr().unwrap(), TcpOptions::default())
        .unwrap();
    let mut stream = drive(&mut driver, connect).unwrap().unwrap();
    let (mut peer, _) = listener.accept().unwrap();

    // The receive starts before the peer sends, so it waits.
    let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(64))).unwrap();
    for _ in 0..3 {
        driver.turn().unwrap();
    }
    peer.write_all(b"late").unwrap();
    let (count, bytes) = drive(&mut driver, receive).unwrap();
    assert_eq!((count.unwrap(), bytes.bytes()), (4, &b"late"[..]));

    // The peer reads only after the sends fill the buffers of the socket, so a send waits.
    let reader = thread::spawn(move || {
        thread::sleep(core::time::Duration::from_millis(200));
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        received
    });
    let lease = Lease::from(numbered(0, TOTAL));
    let mut sent = 0;
    while sent < TOTAL {
        let send = driver.send(&mut stream, lease.view(sent..).unwrap()).unwrap();
        sent += drive(&mut driver, send).unwrap().0.unwrap();
    }
    let close = driver.close(stream).unwrap();
    drive(&mut driver, close).unwrap();
    assert!(
        reader.join().unwrap() == numbered(0, TOTAL),
        "the peer did not read the sent bytes"
    );
}

/// A connect whose future drops after the kernel connected leaves no descriptor open after its
/// terminal event: the driver closes the connection, and the peer reads the end of the stream.
#[cfg(unix)]
pub(in crate::driver) fn a_dropped_connect_that_completes_closes_its_connection(backend: Backend) {
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let open = descriptors();
    let connect = driver
        .connect(listener.local_addr().unwrap(), TcpOptions::default())
        .unwrap();
    let id = hold(&mut driver, &connect);
    assert_eq!(posted(&mut driver, id).unwrap(), 0, "the kernel did not connect");
    drop(connect);
    settle(&mut driver);
    assert_eq!(descriptors(), open, "a descriptor stayed open");
    listener.set_nonblocking(true).unwrap();
    let start = Instant::now();
    let mut peer = loop {
        match listener.accept() {
            Ok((peer, _)) => break peer,
            Err(error) if error.kind() == ErrorKind::WouldBlock && start.elapsed().as_secs() < 2 => {}
            Err(error) => panic!("the listener has no connection: {error}"),
        }
    };
    peer.set_nonblocking(false).unwrap();
    peer.set_read_timeout(Some(core::time::Duration::from_secs(2))).unwrap();
    let mut byte = [0];
    assert_eq!(peer.read(&mut byte).unwrap(), 0, "the peer read a byte");
}

/// The regions of a numbered stream from `start`, with these lengths.
fn regions(start: usize, lens: &[usize]) -> super::Regions {
    let mut regions = super::Regions::with_capacity(lens.len());
    let mut at = start;
    for &len in lens {
        regions.push(Lease::from(numbered(at, len)));
        at += len;
    }
    regions
}

/// A vectored send that the socket buffers stop gives the exact count across its regions: it
/// ends in the third region, and the peer reads exactly those bytes. After `Regions::advance`, a
/// second vectored send sends the rest, and the peer reads one numbered stream.
pub(in crate::driver) fn a_vectored_send_gives_its_exact_progress_across_regions(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, peer) = connected(&mut driver, "[::1]:0");
    let lens = [1000, 2000, 64 << 20];
    #[cfg(target_os = "windows")]
    unbuffered(&mut driver, &stream);
    let send = driver.send_vectored(&mut stream, regions(0, &lens)).unwrap();
    #[cfg(target_os = "windows")]
    reset(&mut driver, peer);
    let (sent, mut rest) = drive(&mut driver, send).unwrap();
    let sent = sent.unwrap();
    assert!(
        3000 < sent && sent < 3000 + (64 << 20),
        "the send ended outside the third region: {sent}"
    );
    rest.advance(sent);
    assert_eq!(rest.total(), 3000 + (64 << 20) - sent);
    // On Windows, the reset connection takes no more bytes.
    #[cfg(unix)]
    send_the_rest(&mut driver, stream, peer, rest);
}

/// Sends `rest` of a numbered stream of the regions `[1000, 2000, 64 MiB]` on `stream` until each
/// byte went, closes it, and checks that `peer` read the whole numbered stream.
#[cfg(unix)]
fn send_the_rest(driver: &mut Driver, mut stream: TcpStream, mut peer: std::net::TcpStream, mut rest: super::Regions) {
    let reader = thread::spawn(move || {
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        received
    });
    while !rest.is_empty() {
        let send = driver.send_vectored(&mut stream, rest).unwrap();
        let (more, back) = drive(driver, send).unwrap();
        rest = back;
        rest.advance(more.unwrap());
    }
    let close = driver.close(stream).unwrap();
    assert_eq!(drive(driver, close).unwrap().sent(), SendCount::Settled);
    assert!(
        reader.join().unwrap() == numbered(0, 3000 + (64 << 20)),
        "the peer read other bytes"
    );
}

/// A vectored send whose future drops sends only part of its regions, so the write direction
/// fails, and the next send gives the count of the bytes that went: the bytes that the peer
/// reads.
pub(in crate::driver) fn a_dropped_partial_vectored_send_fails_the_write_direction_with_its_count(backend: Backend) {
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (mut stream, peer) = connected(&mut driver, "127.0.0.1:0");
    #[cfg(target_os = "windows")]
    unbuffered(&mut driver, &stream);
    let send = driver
        .send_vectored(&mut stream, regions(0, &[1000, 64 << 20]))
        .unwrap();
    let id = hold(&mut driver, &send);
    drop(send);
    #[cfg(target_os = "windows")]
    reset(&mut driver, peer);
    let sent = usize::try_from(posted(&mut driver, id).unwrap()).unwrap();
    driver.turn().unwrap();
    let next = driver.send(&mut stream, Lease::from(b"next".to_vec())).unwrap();
    let failed = drive(&mut driver, next).unwrap().0.unwrap_err();
    assert_eq!(
        WriteFailed::of(&failed).map(WriteFailed::sent),
        Some(SendCount::Sent(sent))
    );
    let close = driver.close(stream).unwrap();
    drive(&mut driver, close).unwrap();
    #[cfg(unix)]
    {
        let mut peer = peer;
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        assert!(received == numbered(0, sent), "the peer read other bytes");
    }
}

/// Each option reads back the value that the caller set, on a listener that set them before its
/// bind and on a stream that sets them after its accept. Linux doubles the buffer sizes. A stream takes
/// `no_delay` from its listener. By default it is on, because the Nagle delay holds a part of a message for 40 ms.
pub(in crate::driver) fn each_socket_option_reads_back_the_value_that_was_set(backend: Backend) {
    // Linux doubles each buffer size for its own bookkeeping, and macOS and Windows keep it.
    // Windows has no `SO_REUSEPORT`, so the option reads `None` there.
    #[cfg(linux_kernel)]
    let (scale, reuse_port) = (2, |off| Some(off));
    #[cfg(target_vendor = "apple")]
    let (scale, reuse_port) = (1, |off| Some(off));
    #[cfg(target_os = "windows")]
    let (scale, reuse_port) = (1, |_| None);
    let mut driver = suite::driver(Config::new(), backend);
    let close = |reset| Some(if reset { Close::Reset } else { Close::Orderly });
    for (on, off) in [(true, false), (false, true)] {
        let options = TcpOptions {
            no_delay: Some(on),
            keepalive: Some(off),
            only_v6: Some(on),
            send_buffer: Some(64 << 10),
            receive_buffer: Some(32 << 10),
            reuse_port: reuse_port(off),
            close: close(on),
        };
        // A bind to one IPv6 address makes Linux set `only_v6` itself, so the test binds `::`.
        let bind = driver.bind("[::]:0".parse().unwrap(), options).unwrap();
        let mut listener = drive(&mut driver, bind).unwrap().unwrap();
        let doubled = TcpOptions {
            send_buffer: Some(scale * (64 << 10)),
            receive_buffer: Some(scale * (32 << 10)),
            ..options
        };
        assert_eq!(driver.options(&listener).unwrap(), doubled);

        let port = listener.local_addr().port();
        let _client = std::net::TcpStream::connect(("::1", port)).unwrap();
        let accept = driver.accept(&mut listener).unwrap();
        let (stream, _) = drive(&mut driver, accept).unwrap().unwrap();
        assert_eq!(driver.options(&stream).unwrap().no_delay, Some(on));
        let options = TcpOptions {
            no_delay: Some(off),
            keepalive: Some(on),
            send_buffer: Some(16 << 10),
            receive_buffer: Some(8 << 10),
            close: close(off),
            ..TcpOptions::default()
        };
        driver.set_options(&stream, options).unwrap();
        let read = driver.options(&stream).unwrap();
        assert_eq!(
            (
                read.no_delay,
                read.keepalive,
                read.send_buffer,
                read.receive_buffer,
                read.close
            ),
            (
                Some(off),
                Some(on),
                Some(scale * (16 << 10)),
                Some(scale * (8 << 10)),
                close(off)
            )
        );
    }
    // Windows refuses the option that it does not have, and binds nothing.
    #[cfg(target_os = "windows")]
    {
        let options = TcpOptions {
            reuse_port: Some(true),
            ..TcpOptions::default()
        };
        let bind = driver.bind("127.0.0.1:0".parse().unwrap(), options).unwrap();
        let refused = drive(&mut driver, bind).unwrap().unwrap_err();
        assert_eq!(refused.raw_os_error(), Some(10042), "not `WSAENOPROTOOPT`");
    }
    let bind = driver
        .bind("127.0.0.1:0".parse().unwrap(), TcpOptions::default())
        .unwrap();
    let mut listener = drive(&mut driver, bind).unwrap().unwrap();
    assert_eq!(
        driver.options(&listener).unwrap().only_v6,
        None,
        "an IPv4 socket has no IPv6 option"
    );
    let connect = driver.connect(listener.local_addr(), TcpOptions::default()).unwrap();
    let client = drive(&mut driver, connect).unwrap().unwrap();
    let accept = driver.accept(&mut listener).unwrap();
    let (server, _) = drive(&mut driver, accept).unwrap().unwrap();
    for stream in [client, server] {
        assert_eq!(driver.options(&stream).unwrap().no_delay, Some(true));
    }
}

/// A half-close ends the peer's receive after the bytes that went before it, and the receives of
/// this side still complete.
pub(in crate::driver) fn a_half_close_ends_the_peer_receive_at_the_sent_count_and_local_receives_go_on(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let send = driver.send(&mut stream, Lease::from(numbered(0, 1000))).unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 1000);
    let shutdown = driver.shutdown_write(&mut stream).unwrap();
    drive(&mut driver, shutdown).unwrap().unwrap();
    let mut received = Vec::new();
    peer.read_to_end(&mut received).unwrap();
    assert_eq!(received, numbered(0, 1000));

    peer.write_all(b"reply").unwrap();
    let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(8))).unwrap();
    assert_eq!(drive(&mut driver, receive).unwrap().1.bytes(), b"reply");
}

/// On a failed write direction, a half-close gives `WriteFailed` and sends nothing: the peer reads
/// the bytes that went, and then no end of the stream, until the close.
pub(in crate::driver) fn a_half_close_on_a_failed_write_direction_sends_no_end_of_stream(backend: Backend) {
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (mut stream, peer) = connected(&mut driver, "127.0.0.1:0");
    #[cfg(target_os = "windows")]
    unbuffered(&mut driver, &stream);
    let send = driver.send(&mut stream, Lease::from(numbered(0, 64 << 20))).unwrap();
    let id = hold(&mut driver, &send);
    drop(send);
    #[cfg(target_os = "windows")]
    reset(&mut driver, peer);
    let sent = usize::try_from(posted(&mut driver, id).unwrap()).unwrap();
    driver.turn().unwrap();
    let shutdown = driver.shutdown_write(&mut stream).unwrap();
    let failed = drive(&mut driver, shutdown).unwrap().unwrap_err();
    assert_eq!(
        WriteFailed::of(&failed).map(WriteFailed::sent),
        Some(SendCount::Sent(sent))
    );
    // On Windows, the reset peer cannot show that no end of the stream came.
    #[cfg(unix)]
    no_end_of_stream_after(peer, sent);
}

/// `peer` reads the `sent` bytes of a numbered stream, and then no end of the stream.
#[cfg(unix)]
fn no_end_of_stream_after(mut peer: std::net::TcpStream, sent: usize) {
    let mut received = std::vec![0; sent];
    peer.read_exact(&mut received).unwrap();
    assert!(received == numbered(0, sent), "the peer read other bytes");
    peer.set_read_timeout(Some(core::time::Duration::from_millis(200)))
        .unwrap();
    let mut byte = [0];
    let wait = peer.read(&mut byte).unwrap_err();
    assert_matches!(
        wait.kind(),
        ErrorKind::WouldBlock | ErrorKind::TimedOut,
        "the peer read the end of the stream"
    );
}

/// The bind and the listen run as linked entries of the ring where the report gives
/// `Route::Ring`, and as system calls with a future that is ready at once elsewhere. On IPv4 and IPv6, the
/// listener then accepts.
#[test]
#[cfg(linux_kernel)]
fn bind_and_listen_run_on_the_ring_exactly_where_the_report_gives_the_ring() {
    let mut driver = driver(Config::new().delivery(Delivery::Controlled));
    let ring = driver.report().route(Call::Bind) == Route::Ring;
    for address in ["127.0.0.1:0", "[::1]:0"] {
        let mut bind = driver.bind(address.parse().unwrap(), TcpOptions::default()).unwrap();
        let unsubmitted = driver.queue.unsubmitted();
        let mut listener = match Pin::new(&mut bind).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(listener) => {
                assert!(!ring && unsubmitted == 0, "the bind did not use the ring that has it");
                listener.unwrap().unwrap()
            }
            Poll::Pending => {
                assert!(ring && unsubmitted == 2, "the bind used the ring that lacks it");
                let id = hold(&mut driver, &bind);
                // The bind posts no completion when it succeeds, and the listen posts 0.
                assert_eq!(posted(&mut driver, id).unwrap(), 0, "the ring did not bind and listen");
                drive(&mut driver, bind).unwrap().unwrap()
            }
        };
        let client = std::net::TcpStream::connect(listener.local_addr()).unwrap();
        let accept = driver.accept(&mut listener).unwrap();
        let (_, peer) = drive(&mut driver, accept).unwrap().unwrap();
        assert_eq!(peer, client.local_addr().unwrap());
    }
}

/// A UDP socket of the driver at `address`, with `options`.
fn udp(driver: &mut Driver, address: &str, options: UdpOptions) -> UdpSocket {
    let address = address.parse().expect("the test gives a socket address");
    let bind = driver.bind_udp(address, options).expect("the test driver has room");
    drive(driver, bind)
        .expect("the driver runs")
        .expect("the test host binds loopback")
}

/// Keep the first notice until after the second send and its release. A failed result with MORE
/// has the same lifetime as a successful one. A copy on loopback still needs its notice. Each
/// release gives its own lease, and the driver does not drop it.
#[cfg(linux_kernel)]
pub(in crate::driver) fn zero_copy_udp_releases_each_lease_at_its_notice_and_close_waits_for_the_last(
    backend: Backend,
) {
    let mut driver = suite::driver(
        Config::new().delivery(Delivery::Controlled).completions_per_turn(1),
        backend,
    );
    let mut sender = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let mut receiver = udp(&mut driver, "127.0.0.1:0", METADATA);
    let (first, second) = (Log::default(), Log::default());
    let mut one = Datagram::new(recorded_lease(&first, 0), receiver.local_addr());
    one.ecn = Some(Ecn::Ect0);
    let (send, mut release) = driver.send_to_zero_copy(&mut sender, one).unwrap();
    let id = send.id();
    driver
        .control()
        .unwrap()
        .fail(id, &io::Error::from_raw_os_error(ECANCELED))
        .unwrap();
    drive(&mut driver, send).unwrap().unwrap_err();
    assert!(taken(&first).is_empty(), "released at the failed send result");
    driver.control().unwrap().hold(id).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    assert!(Pin::new(&mut release).poll(&mut cx).is_pending());

    let two = Datagram::new(recorded_lease(&second, 4096), receiver.local_addr());
    let (send, other) = driver.send_to_zero_copy(&mut sender, two).unwrap();
    assert_eq!(
        driver.queue.unsubmitted(),
        1,
        "the first notice blocked the second submission"
    );
    // The kernel posts the send result first. The caller can take its release first.
    let (usage, lease) = drive(&mut driver, other).unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().unwrap(), 1);
    assert_eq!(usage, super::SendUsage::Copied);
    assert!(
        taken(&second).is_empty(),
        "the driver dropped a lease that its release gives"
    );
    drop(lease);
    assert_eq!(taken(&second), ["released"]);
    let (received, bytes) = receive(&mut driver, &mut receiver, 4096);
    assert_eq!(received.metadata.ecn, Some(Ecn::Ect0));
    assert!(bytes == numbered(0, 4096));
    assert!(receive(&mut driver, &mut receiver, 4096).1 == numbered(4096, 4096));

    let mut close = driver.close_udp(sender).unwrap();
    driver.turn().unwrap();
    assert!(Pin::new(&mut close).poll(&mut cx).is_pending());
    assert!(taken(&first).is_empty());
    driver.control().unwrap().deliver(id).unwrap();
    assert_eq!(drive(&mut driver, close).unwrap().pending_releases(), 0);
    let (usage, lease) = drive(&mut driver, release).unwrap();
    assert_eq!(usage, super::SendUsage::Copied);
    assert!(taken(&first).is_empty());
    drop(lease);
    assert_eq!(taken(&first), ["released"]);
    driver.control().unwrap().repeat(id).unwrap();
    driver.turn().unwrap();
    driver.teardown().unwrap();
    assert!(taken(&first).is_empty() && taken(&second).is_empty());
}

/// A UDP close ends at its deadline even when a notice is late. Neither a budget refusal nor
/// that deadline frees the lease. The notice still returns it once, with no TCP reset.
#[cfg(linux_kernel)]
pub(in crate::driver) fn a_udp_close_reports_a_late_release_without_reusing_its_buffer(backend: Backend) {
    let config = Config::new()
        .delivery(Delivery::Controlled)
        .completions_per_turn(1)
        .drain_limit(core::time::Duration::from_millis(100), crate::time::Suspend::Pauses);
    let mut driver = suite::driver(config, backend);
    let mut socket = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let log = Log::default();
    let datagram = Datagram::new(recorded_lease(&log, 0), socket.local_addr());
    let (send, release) = driver.send_to_zero_copy(&mut socket, datagram).unwrap();
    let id = send.id();
    assert_eq!(drive(&mut driver, send).unwrap().unwrap(), 1);
    driver.control().unwrap().hold(id).unwrap();
    drop(release);
    let close = driver.close_udp(socket).unwrap();
    driver.relieve(1);
    let deadline = driver.turn().unwrap().deadline().expect("the close has its limit");
    let clock = deadline_clock();
    while !deadline.is_reached(clock.now()).unwrap() {
        driver.wait_until(deadline, clock).unwrap();
    }
    assert_eq!(drive(&mut driver, close).unwrap().pending_releases(), 1);
    assert!(taken(&log).is_empty());
    driver.control().unwrap().deliver(id).unwrap();
    let report = driver.teardown().unwrap();
    assert_eq!((report.detached(), report.resets()), (0, 0));
    assert_eq!(taken(&log), ["released"]);
}

/// A send that the kernel refuses with ENOBUFS cannot consume extra receive pool slots.
#[cfg(linux_kernel)]
#[test]
fn a_refused_send_leaves_the_provided_ring_at_its_original_depth() {
    let mut driver = driver(Config::new().delivery(Delivery::Controlled));
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let pool = LocalPool::new(&budget, NonZeroU32::new(512).unwrap(), Layout::new::<[u8; 64]>()).unwrap();
    driver.provide(pool).unwrap();
    let (mut stream, _peer) = connected(&mut driver, "127.0.0.1:0");
    let before = driver.selected.as_ref().unwrap().depth;
    assert!(before < 512, "the ring needs room to grow");
    let send = driver.send(&mut stream, Lease::from(b"data".to_vec())).unwrap();
    driver
        .control()
        .unwrap()
        .fail(send.id(), &io::Error::from_raw_os_error(super::tcp::ENOBUFS))
        .unwrap();
    assert_eq!(
        drive(&mut driver, send).unwrap().0.unwrap_err().raw_os_error(),
        Some(super::tcp::ENOBUFS)
    );
    assert_eq!(driver.selected.as_ref().unwrap().depth, before);
}

/// A send that waits for a dropped send has no kernel request. Its cancel gives the buffer back
/// immediately, through its release. Teardown must still drain the dropped send, and the driver
/// drops the lease of a dropped release.
#[cfg(linux_kernel)]
pub(in crate::driver) fn zero_copy_udp_cancellation_before_submission_needs_no_notice(backend: Backend) {
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let mut socket = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let peer = socket.local_addr();
    let (first, waiting) = (Log::default(), Log::default());
    let (send, report) = driver
        .send_to_zero_copy(&mut socket, Datagram::new(recorded_lease(&first, 0), peer))
        .unwrap();
    let id = hold(&mut driver, &send);
    drop((send, report));
    assert_eq!(held(&mut driver, id).unwrap(), 4096);
    let (send, report) = driver
        .send_to_zero_copy(&mut socket, Datagram::new(recorded_lease(&waiting, 1), peer))
        .unwrap();
    assert_eq!(driver.queue.unsubmitted(), 0);
    send.cancel();
    drive(&mut driver, send).unwrap().unwrap_err();
    let (usage, lease) = drive(&mut driver, report).unwrap();
    assert_eq!(usage, super::SendUsage::NoNotice);
    assert!(lease.bytes() == numbered(1, 4096) && taken(&waiting).is_empty());
    drop(lease);
    assert_eq!(taken(&waiting), ["released"]);
    assert!(taken(&first).is_empty());
    driver.teardown().unwrap();
    assert_eq!(taken(&first), ["released"]);
    assert!(taken(&waiting).is_empty());
}

/// Neither a failed send nor an empty datagram can consume the ID of the next payload.
#[cfg(linux_kernel)]
#[test]
fn epoll_counts_only_udp_sends_that_transfer_data() {
    let mut driver = driver(
        Config::new()
            .backend(super::Backend::Epoll)
            .require(Feature::ZeroCopySend),
    );
    for address in ["127.0.0.1:0", "[::1]:0"] {
        let mut socket = udp(&mut driver, address, UdpOptions::default());
        let peer = socket.local_addr();
        let mut missing = Datagram::new(Lease::from(b"unsent".to_vec()), peer);
        missing.destination = None;
        let (send, release) = driver.send_to_zero_copy(&mut socket, missing).unwrap();
        drive(&mut driver, send).unwrap().unwrap_err();
        let (usage, lease) = drive(&mut driver, release).unwrap();
        assert_eq!((usage, lease.bytes()), (super::SendUsage::NoNotice, &b"unsent"[..]));
        for (bytes, expected) in [
            (&b""[..], super::SendUsage::NoNotice),
            (&b"next"[..], super::SendUsage::Copied),
        ] {
            let datagram = Datagram::new(Lease::from(bytes.to_vec()), peer);
            let (send, release) = driver.send_to_zero_copy(&mut socket, datagram).unwrap();
            assert_eq!(drive(&mut driver, send).unwrap().unwrap(), 1);
            let (usage, lease) = drive(&mut driver, release).unwrap();
            assert_eq!((usage, lease.bytes()), (expected, bytes));
            assert_eq!(receive(&mut driver, &mut socket, 16).1, bytes);
        }
        let close = driver.close_udp(socket).unwrap();
        assert_eq!(drive(&mut driver, close).unwrap().pending_releases(), 0);
    }
}

/// A descriptor that has sent before adoption has no known starting ID.
#[cfg(linux_kernel)]
#[test]
fn epoll_returns_the_lease_for_a_copy_send_after_raw_descriptor_transfer() {
    let mut driver = driver(Config::new().backend(super::Backend::Epoll));
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let (send, release) = driver
        .send_zero_copy(&mut stream, Lease::from(b"one".to_vec()))
        .unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().unwrap(), 3);
    let (_, lease) = drive(&mut driver, release).unwrap();
    let fd = driver.release_stream(stream).unwrap();
    let mut stream = driver.adopt_stream(fd).unwrap();
    let refused = driver.send_zero_copy(&mut stream, lease).unwrap_err();
    assert_eq!(refused.reason(), Reason::Unsupported);
    let send = driver.send(&mut stream, refused.into_inner()).unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 3);
    let mut received = [0; 6];
    peer.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"oneone");
}

/// A driver with one slot can still send the refused datagram normally. The release reservation
/// must roll back when there is no room for the send.
#[cfg(linux_kernel)]
#[test]
fn zero_copy_udp_refusal_keeps_the_datagram_and_the_ordinary_send_slot() {
    for backend in [super::Backend::IoUring, super::Backend::Epoll] {
        let mut driver = driver(Config::new().backend(backend).operations(1));
        let mut socket = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
        let log = Log::default();
        let datagram = Datagram::new(recorded_lease(&log, 0), socket.local_addr());
        let refused = driver.send_to_zero_copy(&mut socket, datagram).unwrap_err();
        assert_eq!(refused.reason(), Reason::Operations);
        assert!(taken(&log).is_empty());
        let send = driver.send_to(&mut socket, refused.into_inner()).unwrap();
        assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 1);
        assert_eq!(taken(&log), ["released"]);
        assert!(receive(&mut driver, &mut socket, 4096).1 == numbered(0, 4096));
    }
}

/// A view uses the registered iovec at its byte offset. The last slot cannot return to the pool
/// before its notice. Remove the kernel registration before a second submission to prove that
/// the send really uses the index. An ordinary send would succeed.
#[cfg(linux_kernel)]
#[test]
fn zero_copy_udp_keeps_a_registered_view_until_its_own_notice() {
    let mut driver = driver(
        Config::new()
            .files(Files::Registered)
            .delivery(Delivery::Controlled)
            .completions_per_turn(1),
    );
    let mut socket = udp(&mut driver, "[::1]:0", UdpOptions::default());
    let address = socket.local_addr();
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let mut pool = driver
        .file_pool(&budget, NonZeroU32::MIN, Layout::new::<[u8; 4096]>())
        .unwrap();
    let datagram = |slot| {
        let mut loan = WriteLoan::new(slot);
        loan.fill_from(b"-fixed");
        Datagram::new(Lease::from(loan.into_inner()).view(1..).unwrap(), address)
    };
    let (send, release) = driver
        .send_to_zero_copy(&mut socket, datagram(pool.acquire().unwrap()))
        .unwrap();
    let id = send.id();
    assert_eq!(drive(&mut driver, send).unwrap().unwrap(), 1);
    driver.control().unwrap().hold(id).unwrap();
    assert_eq!(receive(&mut driver, &mut socket, 16).1, b"fixed");
    assert_eq!(pool.acquire().unwrap_err(), crate::buffer::PoolEmpty);
    driver.control().unwrap().deliver(id).unwrap();
    assert_eq!(drive(&mut driver, release).unwrap().0, super::SendUsage::Copied);

    let (send, release) = driver
        .send_to_zero_copy(&mut socket, datagram(pool.acquire().unwrap()))
        .unwrap();
    driver.queue.ring().unwrap().unpin_all().unwrap();
    const EFAULT: i32 = 14;
    assert_eq!(
        drive(&mut driver, send).unwrap().unwrap_err().raw_os_error(),
        Some(EFAULT)
    );
    drive(&mut driver, release).unwrap();
    drop(pool);
    assert_eq!(budget.available(), budget.bound());
    driver.teardown().unwrap();
}

/// The second send of a stream starts after the first send result, before the first notice. A
/// failed result with MORE keeps its lease until its notice. Each release gives the lease of its
/// own send. The peer reads the numbered bytes in order. A stream with a pending notice keeps its
/// slot: the release of the stream refuses, and the close returns while the notice is pending.
#[cfg(linux_kernel)]
pub(in crate::driver) fn zero_copy_stream_sends_keep_their_order_and_each_release_gives_its_lease_at_its_notice(
    backend: Backend,
) {
    let mut driver = suite::driver(
        Config::new().delivery(Delivery::Controlled).completions_per_turn(1),
        backend,
    );
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let (first, second) = (Log::default(), Log::default());
    let (send, mut release) = driver.send_zero_copy(&mut stream, recorded_lease(&first, 0)).unwrap();
    let id = send.id();
    driver
        .control()
        .unwrap()
        .fail(id, &io::Error::from_raw_os_error(ECANCELED))
        .unwrap();
    drive(&mut driver, send).unwrap().unwrap_err();
    assert!(taken(&first).is_empty(), "the failed send result dropped the lease");
    driver.control().unwrap().hold(id).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        Pin::new(&mut release).poll(&mut cx).is_pending(),
        "released at the send result"
    );

    let (send, other) = driver
        .send_zero_copy(&mut stream, recorded_lease(&second, 4096))
        .unwrap();
    assert_eq!(
        driver.queue.unsubmitted(),
        1,
        "the first notice blocked the second submission"
    );
    assert_eq!(drive(&mut driver, send).unwrap().unwrap(), 4096);
    let mut received = std::vec![0; 8192];
    peer.read_exact(&mut received).unwrap();
    assert!(received == numbered(0, 8192), "the peer read other bytes");
    let (usage, lease) = drive(&mut driver, other).unwrap();
    assert_eq!(usage, super::SendUsage::Copied);
    assert!(lease.bytes() == numbered(4096, 4096) && taken(&second).is_empty());
    drop(lease);
    assert_eq!(taken(&second), ["released"]);

    let refused = driver
        .release_stream(stream)
        .expect_err("the stream waits for a release notice");
    assert_eq!(refused.reason(), Reason::Busy);
    let close = driver.close(refused.into_inner()).unwrap();
    assert_eq!(drive(&mut driver, close).unwrap().sent(), SendCount::Settled);
    assert!(
        Pin::new(&mut release).poll(&mut cx).is_pending(),
        "the close released the lease before its notice"
    );
    driver.control().unwrap().deliver(id).unwrap();
    let (usage, lease) = drive(&mut driver, release).unwrap();
    assert_eq!(usage, super::SendUsage::Copied);
    assert!(lease.bytes() == numbered(0, 4096) && taken(&first).is_empty());
    drop(lease);
    assert_eq!(taken(&first), ["released"]);
    driver.control().unwrap().repeat(id).unwrap();
    driver.turn().unwrap();
    driver.teardown().unwrap();
    assert!(taken(&first).is_empty() && taken(&second).is_empty());
}

/// A zero-copy send that waits for a dropped send has no kernel request. Its cancel gives the
/// lease back immediately, through its release, and the stream stays usable. Teardown drains the
/// dropped send, and the driver drops the lease of a dropped release.
#[cfg(linux_kernel)]
pub(in crate::driver) fn zero_copy_stream_cancellation_before_submission_gives_the_lease_back(backend: Backend) {
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (mut stream, _peer) = connected(&mut driver, "127.0.0.1:0");
    let (first, waiting) = (Log::default(), Log::default());
    let (send, release) = driver.send_zero_copy(&mut stream, recorded_lease(&first, 0)).unwrap();
    let id = hold(&mut driver, &send);
    drop((send, release));
    assert_eq!(held(&mut driver, id).unwrap(), 4096);
    let (send, release) = driver.send_zero_copy(&mut stream, recorded_lease(&waiting, 1)).unwrap();
    assert_eq!(driver.queue.unsubmitted(), 0);
    send.cancel();
    let cancelled = drive(&mut driver, send).unwrap().unwrap_err();
    assert_eq!(cancelled.raw_os_error(), Some(ECANCELED));
    let (usage, lease) = drive(&mut driver, release).unwrap();
    assert_eq!(usage, super::SendUsage::NoNotice);
    assert!(lease.bytes() == numbered(1, 4096) && taken(&waiting).is_empty());
    drop(lease);
    assert_eq!(taken(&waiting), ["released"]);
    assert!(taken(&first).is_empty());
    driver.teardown().unwrap();
    assert_eq!(taken(&first), ["released"]);
}

/// A dropped zero-copy send that sends only part of its bytes fails the write direction, as a
/// dropped copy send does: the next send gives the count. The release still gives the whole lease,
/// after the peer read the bytes that went.
#[cfg(linux_kernel)]
pub(in crate::driver) fn a_dropped_partial_zero_copy_send_fails_the_write_direction_with_its_count(backend: Backend) {
    // More than the buffers of both sockets hold. The tests share the 8 MiB of memory that Linux
    // lets a user lock, so a larger send fails while other tests lock pages.
    const LEN: usize = 1 << 20;
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let options = TcpOptions {
        send_buffer: Some(256 << 10),
        ..TcpOptions::default()
    };
    driver.set_options(&stream, options).unwrap();
    let (send, release) = driver
        .send_zero_copy(&mut stream, Lease::from(numbered(0, LEN)))
        .unwrap();
    let id = hold(&mut driver, &send);
    drop(send);
    let sent = usize::try_from(posted(&mut driver, id).unwrap()).unwrap();
    assert!(0 < sent && sent < LEN, "the send sent all or nothing: {sent}");
    driver.turn().unwrap();

    let next = driver.send(&mut stream, Lease::from(b"next".to_vec())).unwrap();
    let failed = drive(&mut driver, next).unwrap().0.unwrap_err();
    assert_eq!(
        WriteFailed::of(&failed).map(WriteFailed::sent),
        Some(SendCount::Sent(sent))
    );
    let mut received = std::vec![0; sent];
    peer.read_exact(&mut received).unwrap();
    assert!(received == numbered(0, sent), "the peer read other bytes");
    let (_, lease) = drive(&mut driver, release).unwrap();
    assert_eq!(lease.initialized(), LEN);
    let close = driver.close(stream).unwrap();
    assert_eq!(drive(&mut driver, close).unwrap().sent(), SendCount::Settled);
    driver.teardown().unwrap();
}

/// A vectored zero-copy send goes as one message, in the order of its regions. Its release gives
/// the regions.
#[cfg(linux_kernel)]
pub(in crate::driver) fn a_vectored_zero_copy_send_goes_in_order_and_its_release_gives_the_regions(backend: Backend) {
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let (send, release) = driver
        .send_vectored_zero_copy(&mut stream, regions(0, &[100, 4096, 7]))
        .unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().unwrap(), 4203);
    let mut received = std::vec![0; 4203];
    peer.read_exact(&mut received).unwrap();
    assert!(received == numbered(0, 4203), "the peer read other bytes");
    let (usage, regions) = drive(&mut driver, release).unwrap();
    assert_eq!(usage, super::SendUsage::Copied);
    let bytes: Vec<u8> = regions
        .leases()
        .iter()
        .flat_map(|lease| lease.bytes())
        .copied()
        .collect();
    assert!(bytes == numbered(0, 4203), "the release gave other regions");
    driver.teardown().unwrap();
}

/// A stream send from a slot of the registered pool uses the registered buffer at its byte offset.
/// The slot cannot return to the pool before its notice, so the next send waits for that charge.
/// Remove the kernel registration before a second submission to prove that the send uses the
/// index. An ordinary send would succeed.
#[cfg(linux_kernel)]
#[test]
fn zero_copy_stream_keeps_a_registered_view_until_its_own_notice() {
    let mut driver = driver(
        Config::new()
            .files(Files::Registered)
            .delivery(Delivery::Controlled)
            .completions_per_turn(1),
    );
    let (mut stream, mut peer) = connected(&mut driver, "[::1]:0");
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let mut pool = driver
        .file_pool(&budget, NonZeroU32::MIN, Layout::new::<[u8; 4096]>())
        .unwrap();
    let view = |slot| {
        let mut loan = WriteLoan::new(slot);
        loan.fill_from(b"-fixed");
        Lease::from(loan.into_inner()).view(1..).unwrap()
    };
    let (send, release) = driver
        .send_zero_copy(&mut stream, view(pool.acquire().unwrap()))
        .unwrap();
    let id = send.id();
    assert_eq!(drive(&mut driver, send).unwrap().unwrap(), 5);
    driver.control().unwrap().hold(id).unwrap();
    let mut received = [0; 5];
    peer.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"fixed");
    assert_eq!(pool.acquire().unwrap_err(), crate::buffer::PoolEmpty);
    driver.control().unwrap().deliver(id).unwrap();
    assert_eq!(drive(&mut driver, release).unwrap().0, super::SendUsage::Copied);

    let (send, release) = driver
        .send_zero_copy(&mut stream, view(pool.acquire().unwrap()))
        .unwrap();
    driver.queue.ring().unwrap().unpin_all().unwrap();
    const EFAULT: i32 = 14;
    assert_eq!(
        drive(&mut driver, send).unwrap().unwrap_err().raw_os_error(),
        Some(EFAULT)
    );
    drive(&mut driver, release).unwrap();
    drop(pool);
    assert_eq!(budget.available(), budget.bound());
    driver.teardown().unwrap();
}

/// A reset cannot retire registered pages. Each late notice returns just its own slot, even
/// when the second notice comes first and both release futures have dropped.
#[cfg(linux_kernel)]
#[test]
fn a_reset_keeps_each_registered_slot_until_its_own_late_notice() {
    let config = Config::new()
        .files(Files::Registered)
        .delivery(Delivery::Controlled)
        .completions_per_turn(1)
        .drain_limit(core::time::Duration::ZERO, crate::time::Suspend::Pauses);
    let mut driver = driver(config);
    let (mut stream, _peer) = connected(&mut driver, "127.0.0.1:0");
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let mut pool = driver
        .file_pool(&budget, NonZeroU32::new(2).unwrap(), Layout::new::<[u8; 4096]>())
        .unwrap();
    let [(first, _), (second, address)] = [1, 2].map(|marker| {
        let mut page = WriteLoan::new(pool.acquire().unwrap());
        let address = page.as_mut_ptr();
        page.fill_from(&[marker; 4096]);
        let (send, release) = driver
            .send_zero_copy(&mut stream, Lease::from(page.into_inner()))
            .unwrap();
        let id = send.id();
        drop(release);
        assert_eq!(drive(&mut driver, send).unwrap().unwrap(), 4096);
        driver.control().unwrap().hold(id).unwrap();
        (id, address)
    });
    let close = driver.close(stream).unwrap();
    assert_eq!(drive(&mut driver, close).unwrap().pending_releases(), 2);
    driver.turn().unwrap();
    assert_eq!(driver.detached.resets, 1);
    assert_eq!(pool.acquire().unwrap_err(), crate::buffer::PoolEmpty);
    driver.control().unwrap().deliver(second).unwrap();
    turn_until(&mut driver, "the second registered page", |driver| {
        !driver.table.awaits_notice(second.op)
    });
    let returned = pool.acquire().unwrap();
    assert_eq!(returned.as_ptr(), address.cast_const());
    assert_eq!(pool.acquire().unwrap_err(), crate::buffer::PoolEmpty);
    driver.control().unwrap().deliver(first).unwrap();
    turn_until(&mut driver, "the first registered page", |driver| {
        !driver.table.awaits_notice(first.op)
    });
    drop((returned, pool));
    driver.teardown().unwrap();
    assert_eq!(budget.available(), budget.bound());
}

/// The options of a stream that asks for a send buffer of 256 KiB, or of 32 larger pages, because each packet
/// of a zero-copy send counts whole pages. With the default limits of Debian 12 and the smallest receive
/// buffer at the peer, 256 KiB hold about 120 KiB.
#[cfg(linux_kernel)]
pub(crate) fn large_send_buffer() -> TcpOptions {
    TcpOptions {
        send_buffer: Some((32 * crate::uring::sys::getpagesize().cast_unsigned()).max(256 << 10)),
        ..TcpOptions::default()
    }
}

/// A stream with a [`large_send_buffer`] to `address` of this host and its peer on one driver. With
/// `receive_buffer`, the peer has that receive buffer: the smallest one takes few bytes while the peer
/// reads none, and the kernel then moves its bytes slowly.
#[cfg(linux_kernel)]
fn stream_to_a_receiver(driver: &mut Driver, address: IpAddr, receive_buffer: Option<u32>) -> (TcpStream, TcpStream) {
    let options = TcpOptions {
        receive_buffer,
        ..TcpOptions::default()
    };
    let bind = driver.bind(core::net::SocketAddr::new(address, 0), options).unwrap();
    let mut listener = drive(driver, bind).unwrap().unwrap();
    let connect = driver.connect(listener.local_addr(), large_send_buffer()).unwrap();
    let accept = driver.accept(&mut listener).unwrap();
    let (peer, _) = drive(driver, accept).unwrap().unwrap();
    let stream = drive(driver, connect).unwrap().unwrap();
    let close = driver.close_listener(listener).unwrap();
    drive(driver, close).unwrap();
    (stream, peer)
}

/// A stream and its peer on one driver, with two zero-copy sends of 4096 bytes whose release
/// notices wait for the peer: the peer has the smallest receive buffer and reads no byte, and a
/// copy send of 64 KiB before them holds the send queue. The peer gets a numbered stream.
#[cfg(linux_kernel)]
fn stream_with_two_pending_notices(
    driver: &mut Driver,
    logs: [&Log; 2],
) -> (TcpStream, TcpStream, [super::Release; 2]) {
    const FILL: usize = 64 << 10;
    let (mut stream, peer) = stream_to_a_receiver(driver, IpAddr::V4(core::net::Ipv4Addr::LOCALHOST), Some(1));
    let fill = driver.send(&mut stream, Lease::from(numbered(0, FILL))).unwrap();
    assert_eq!(
        drive(driver, fill).unwrap().0.unwrap(),
        FILL,
        "the send queue is too small"
    );
    let mut releases = [0, 1].map(|index| {
        let lease = recorded_lease(logs[index], FILL + index * 4096);
        let (send, release) = driver.send_zero_copy(&mut stream, lease).unwrap();
        assert_eq!(drive(driver, send).unwrap().unwrap(), 4096);
        release
    });
    let mut cx = Context::from_waker(Waker::noop());
    for release in &mut releases {
        assert!(
            Pin::new(release).poll(&mut cx).is_pending(),
            "a notice preceded the burst end"
        );
    }
    (stream, peer, releases)
}

/// The close of a stream returns while its peer reads no byte and two release notices wait. The
/// peer then reads each byte and the end of the stream, and each notice releases its lease with
/// no reset.
#[cfg(linux_kernel)]
pub(in crate::driver) fn a_close_with_pending_notices_returns_and_the_peer_reads_each_byte_then_the_end(
    backend: Backend,
) {
    const SENT: usize = (64 << 10) + 8192;
    let mut driver = suite::driver(Config::new(), backend);
    let (first, second) = (Log::default(), Log::default());
    let (stream, mut peer, [mut one, two]) = stream_with_two_pending_notices(&mut driver, [&first, &second]);
    let close = driver.close(stream).unwrap();
    assert_eq!(drive(&mut driver, close).unwrap().sent(), SendCount::Settled);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        Pin::new(&mut one).poll(&mut cx).is_pending(),
        "the close released a lease"
    );
    assert!(
        driver.turn().unwrap().deadline().is_some(),
        "the detached stream has no drain limit"
    );

    let mut received = Vec::new();
    loop {
        let receive = driver
            .recv(&mut peer, Backing::from(Vec::with_capacity(65536)))
            .unwrap();
        let (count, buffer) = drive(&mut driver, receive).unwrap();
        if count.unwrap() == 0 {
            break;
        }
        received.extend_from_slice(buffer.bytes());
    }
    assert!(received == numbered(0, SENT), "the peer read other bytes");
    for (release, log) in [(one, &first), (two, &second)] {
        drop(drive(&mut driver, release).unwrap());
        assert_eq!(taken(log), ["released"]);
    }
    assert_eq!(driver.turn().unwrap().deadline(), None);
    let teardown = driver.teardown().unwrap();
    assert_eq!((teardown.detached(), teardown.resets()), (1, 0));
}

/// The first turn after the drain limit resets a detached stream whose peer reads no byte, and
/// each notice then releases its lease. The turn before it reports the limit as its deadline.
#[cfg(linux_kernel)]
pub(in crate::driver) fn the_drain_limit_resets_a_detached_stream_and_its_notices_release_the_leases(backend: Backend) {
    const LIMIT: core::time::Duration = core::time::Duration::from_millis(500);
    let clock = deadline_clock();
    let mut driver = suite::driver(Config::new().drain_limit(LIMIT, crate::time::Suspend::Pauses), backend);
    let (first, second) = (Log::default(), Log::default());
    let (stream, _peer, [mut one, two]) = stream_with_two_pending_notices(&mut driver, [&first, &second]);
    let before = clock.now();
    let close = driver.close(stream).unwrap();
    drive(&mut driver, close).unwrap();
    let after = clock.now();
    let deadline = driver
        .turn()
        .unwrap()
        .deadline()
        .expect("the detached stream has a drain limit");
    // The limit counts from the close, which is between the two readings.
    let earliest = crate::time::Deadline::at(before.checked_add(LIMIT).unwrap());
    assert!(
        earliest.is_reached(deadline.instant()).unwrap()
            && deadline.is_reached(after.checked_add(LIMIT).unwrap()).unwrap(),
        "the deadline is not the drain limit after the close"
    );
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        Pin::new(&mut one).poll(&mut cx).is_pending(),
        "released before the drain limit"
    );
    assert!(taken(&first).is_empty() && taken(&second).is_empty());

    // Nothing but the limit ends the wait for the first release.
    for (release, log) in [(one, &first), (two, &second)] {
        drop(driver.block_on(release).unwrap().unwrap());
        assert!(deadline.is_reached(clock.now()).unwrap());
        assert_eq!(taken(log), ["released"]);
    }
    assert_eq!(driver.turn().unwrap().deadline(), None);
    let teardown = driver.teardown().unwrap();
    assert_eq!((teardown.detached(), teardown.resets()), (1, 1));
}

/// Teardown waits for no peer. It resets a detached stream and a stream that is still open, each
/// with two release notices that wait, and it returns after their notices.
#[cfg(linux_kernel)]
pub(in crate::driver) fn teardown_resets_each_stream_that_waits_for_a_release_notice(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let logs: [Log; 4] = core::array::from_fn(|_| Log::default());
    let (closed, _peer, _releases) = stream_with_two_pending_notices(&mut driver, [&logs[0], &logs[1]]);
    let (_open, _other, _waiting) = stream_with_two_pending_notices(&mut driver, [&logs[2], &logs[3]]);
    let close = driver.close(closed).unwrap();
    drive(&mut driver, close).unwrap();
    assert!(logs.iter().all(|log| taken(log).is_empty()));
    let teardown = driver.teardown().unwrap();
    assert_eq!((teardown.detached(), teardown.resets()), (2, 2));
    for log in &logs {
        assert_eq!(taken(log), ["released"]);
    }
}

/// A budget refusal of a send queue is budget pressure. It resets detached streams, oldest first,
/// until the payloads of their pending releases hold the bytes of the refused charge. A small
/// charge resets only the oldest stream, and a charge above each payload resets each stream. The
/// admission still refuses. No drain limit ends a wait here: the bound of a wait fails the test.
#[cfg(linux_kernel)]
pub(in crate::driver) fn a_budget_refusal_resets_detached_streams_oldest_first_until_their_payloads_hold_the_charge(
    backend: Backend,
) {
    /// A budget with no room refuses the send queue of `regions` regions on `stream`.
    fn refuse(driver: &mut Driver, stream: &mut TcpStream, regions: NonZeroU16) {
        let limits = SendLimits {
            regions,
            ..SendLimits::default()
        };
        let refused = driver
            .set_send_limits(stream, limits, &Budget::new(NonZeroU64::MIN))
            .unwrap_err();
        assert_eq!(refused.reason(), Reason::Budget);
    }

    let mut driver = suite::driver(Config::new().drain_limit(NEVER, crate::time::Suspend::Pauses), backend);
    let logs: [[Log; 2]; 3] = Default::default();
    // Each stream holds 8192 bytes in two payloads, and the streams close in this order.
    let [(_first, oldest), (_second, mut next), (_third, newest)] = logs.each_ref().map(|[first, last]| {
        let (stream, peer, releases) = stream_with_two_pending_notices(&mut driver, [first, last]);
        let close = driver.close(stream).unwrap();
        drive(&mut driver, close).unwrap();
        (peer, releases)
    });
    let (mut open, _peer) = connected(&mut driver, "127.0.0.1:0");
    let released = |driver: &mut Driver, releases: [super::Release; 2], logs: &[Log; 2]| {
        for (release, log) in releases.into_iter().zip(logs) {
            drop(drive(driver, release).unwrap());
            assert_eq!(taken(log), ["released"]);
        }
    };

    // The queue of one region needs less memory than the 8192 bytes of the oldest stream.
    refuse(&mut driver, &mut open, NonZeroU16::MIN);
    released(&mut driver, oldest, &logs[0]);
    driver.turn().unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        Pin::new(&mut next[0]).poll(&mut cx).is_pending(),
        "a small charge reset more than the oldest stream"
    );
    // The queue of the most regions needs more memory than both streams hold.
    refuse(&mut driver, &mut open, NonZeroU16::MAX);
    released(&mut driver, next, &logs[1]);
    released(&mut driver, newest, &logs[2]);
    let teardown = driver.teardown().unwrap();
    assert_eq!((teardown.detached(), teardown.resets()), (3, 3));
}

/// Close after two sends. Release only the first before the drain limit.
#[cfg(linux_kernel)]
fn partly_released_stream(driver: &mut Driver, logs: &[Log; 2]) -> (TcpStream, super::Release, crate::time::Deadline) {
    // The kernel links the notices of two zero-copy sends in one packet buffer of 64 KiB, and
    // they then come together. So the stream holds 16 KiB, the first zero-copy send, 64 KiB, and
    // the second one: two packet buffers have them.
    const HEAD: usize = 16 << 10;
    const GAP: usize = 64 << 10;
    let (mut stream, mut peer) = stream_to_a_receiver(driver, IpAddr::V4(core::net::Ipv4Addr::LOCALHOST), Some(1));
    let copy = |driver: &mut Driver, stream: &mut TcpStream, start: usize, len: usize| {
        let send = driver.send(stream, Lease::from(numbered(start, len))).unwrap();
        assert_eq!(
            drive(driver, send).unwrap().0.unwrap(),
            len,
            "the send buffer is too small"
        );
    };
    let zero_copy = |driver: &mut Driver, stream: &mut TcpStream, log: &Log, start: usize| {
        let (send, release) = driver.send_zero_copy(stream, recorded_lease(log, start)).unwrap();
        assert_eq!(drive(driver, send).unwrap().unwrap(), 4096);
        release
    };
    copy(driver, &mut stream, 0, HEAD);
    let one = zero_copy(driver, &mut stream, &logs[0], HEAD);
    copy(driver, &mut stream, HEAD + 4096, GAP);
    let last = zero_copy(driver, &mut stream, &logs[1], HEAD + 4096 + GAP);
    let close = driver.close(stream).unwrap();
    drive(driver, close).unwrap();
    assert!(taken(&logs[0]).is_empty(), "a release came before the peer read a byte");
    let first = driver
        .turn()
        .unwrap()
        .deadline()
        .expect("the detached stream has a drain limit");

    // The peer reads 64 KiB: each byte of the packet buffer of the first zero-copy send, and
    // no byte of the second one, which is the last 4096 bytes of the stream.
    let mut left = 64 << 10;
    while left > 0 {
        let receive = driver
            .recv(&mut peer, Backing::from(Vec::with_capacity(left.min(65536))))
            .unwrap();
        let count = drive(driver, receive).unwrap().0.unwrap();
        assert!(count > 0, "the peer saw an early end of stream");
        left -= count;
    }
    drop(drive(driver, one).unwrap());
    assert_eq!(taken(&logs[0]), ["released"]);
    assert!(
        !first.is_reached(deadline_clock().now()).unwrap(),
        "the release came after the first limit"
    );
    (peer, last, first)
}

#[cfg(linux_kernel)]
fn pass_drain_limit(driver: &mut Driver, limit: crate::time::Deadline) -> Option<crate::time::Deadline> {
    let clock = deadline_clock();
    while !limit.is_reached(clock.now()).unwrap() {
        driver.wait_until(limit, clock).unwrap();
    }
    driver.turn().unwrap().deadline()
}

/// A detached stream that gets a release before its drain limit keeps its connection, and gets a
/// new limit. With no release for one full limit, the driver resets it, and the last release
/// comes with no peer.
#[cfg(linux_kernel)]
pub(in crate::driver) fn a_release_before_the_drain_limit_gives_a_detached_stream_a_new_limit(backend: Backend) {
    const LIMIT: core::time::Duration = core::time::Duration::from_millis(500);
    let mut driver = suite::driver(Config::new().drain_limit(LIMIT, crate::time::Suspend::Pauses), backend);
    let logs = Default::default();
    let (_peer, mut last, first) = partly_released_stream(&mut driver, &logs);
    let second = pass_drain_limit(&mut driver, first).expect("a stream with a release gets a new limit");
    assert!(second != first && first.is_reached(second.instant()).unwrap());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        Pin::new(&mut last).poll(&mut cx).is_pending(),
        "the driver reset the stream at its first limit"
    );
    // No release comes before the new limit, so the driver resets the stream there.
    assert_eq!(pass_drain_limit(&mut driver, second), None);
    drop(drive(&mut driver, last).unwrap());
    assert_eq!(taken(&logs[1]), ["released"]);
    let teardown = driver.teardown().unwrap();
    assert_eq!((teardown.detached(), teardown.resets()), (1, 1));
}

/// The younger stream has the earlier deadline after renewal. Pressure must still reset
/// the older stream first. Its last lease waits for its notice even after the refusal.
#[cfg(linux_kernel)]
pub(in crate::driver) fn pressure_resets_the_oldest_stream_after_its_deadline_renews(backend: Backend) {
    const LIMIT: core::time::Duration = core::time::Duration::from_millis(500);
    let mut driver = suite::driver(Config::new().drain_limit(LIMIT, crate::time::Suspend::Pauses), backend);
    let older = Default::default();
    let (mut peer, last, first) = partly_released_stream(&mut driver, &older);
    let younger: [Log; 2] = Default::default();
    let (other, _other_peer, releases) = stream_with_two_pending_notices(&mut driver, [&younger[0], &younger[1]]);
    // Separate the deadlines so the second stream cannot expire in the pressure check.
    let clock = deadline_clock();
    let halfway = deadline_after(clock, LIMIT / 2);
    while !halfway.is_reached(clock.now()).unwrap() {
        driver.wait_until(halfway, clock).unwrap();
    }
    let before = deadline_after(clock, LIMIT);
    let close = driver.close(other).unwrap();
    assert_eq!(drive(&mut driver, close).unwrap().pending_releases(), 2);
    let after = deadline_after(clock, LIMIT);
    assert!(!first.is_reached(clock.now()).unwrap());
    let next = pass_drain_limit(&mut driver, first).unwrap();
    assert!(before.is_reached(next.instant()).unwrap() && next.is_reached(after.instant()).unwrap());
    let limits = SendLimits::default();
    let refusal = driver
        .set_send_limits(&mut peer, limits, &Budget::new(NonZeroU64::MIN))
        .unwrap_err();
    assert_eq!(refusal.reason(), Reason::Budget);
    assert!(taken(&older[1]).is_empty());
    drop(drive(&mut driver, last).unwrap());
    assert_eq!(taken(&older[1]), ["released"]);
    assert_eq!(driver.turn().unwrap().deadline(), Some(next));
    assert_eq!(driver.detached.resets, 1);
    drop(releases);
    assert!(younger.iter().all(|log| taken(log).is_empty()));
    assert_eq!(driver.teardown().unwrap().resets(), 2);
    for log in &younger {
        assert_eq!(taken(log), ["released"]);
    }
}

/// An address of this host that is not a loopback address: the source of its default route. The
/// connect of a UDP socket sends no packet.
#[cfg(linux_kernel)]
pub(crate) fn host() -> IpAddr {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").expect("the test host binds UDP");
    socket
        .connect("192.0.2.1:9")
        .expect("the test host has a default route");
    let address = socket.local_addr().expect("a connected socket has an address").ip();
    assert!(!address.is_loopback(), "the test host has no address but loopback");
    address
}

/// A stream to `address` of this host with a send queue, and its peer, which has the smallest
/// receive buffer and reads no byte. The queue gets 64 KiB in small regions, then a region of
/// 8192 bytes with the release hook of `log`, then one small region. The kernel takes each
/// byte into the send buffer, so each send of the queue ended. The regions hold a numbered stream.
#[cfg(linux_kernel)]
fn queue_with_a_large_region(driver: &mut Driver, address: IpAddr, log: &Log) -> (TcpStream, TcpStream) {
    const SMALL: usize = 4096;
    const FILL: usize = 64 << 10;
    let (mut stream, peer) = stream_to_a_receiver(driver, address, Some(1));
    let limits = SendLimits {
        zero_copy_bytes_min: NonZeroUsize::new(LARGE_REGION),
        ..SendLimits::default()
    };
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    driver.set_send_limits(&mut stream, limits, &budget).unwrap();
    // Keep the prefix below the threshold on each call. One large gather can fill the
    // kernel send buffer before the region under test reaches the kernel.
    for start in (0..FILL).step_by(SMALL) {
        let end = driver.admit(&mut stream, Lease::from(numbered(start, SMALL))).unwrap();
        turn_until(driver, "the small region", |driver| accepted(driver, &stream) == end);
    }
    let mut region = WriteLoan::new(recorded(log, LARGE_REGION));
    assert_eq!(region.fill_from(&numbered(FILL, LARGE_REGION)), LARGE_REGION);
    driver.admit(&mut stream, Lease::from(region.into_inner())).unwrap();
    let end = driver
        .admit(&mut stream, Lease::from(numbered(FILL + LARGE_REGION, SMALL)))
        .unwrap();
    assert_eq!(end, QUEUED_WITH_A_LARGE_REGION as u64);
    turn_until(driver, "each admitted byte", |driver| accepted(driver, &stream) == end);
    (stream, peer)
}

/// The bytes of the large region of [`queue_with_a_large_region`], and of each of its regions.
#[cfg(linux_kernel)]
const LARGE_REGION: usize = 8192;
#[cfg(linux_kernel)]
const QUEUED_WITH_A_LARGE_REGION: usize = (64 << 10) + LARGE_REGION + 4096;

/// The send queue sends a region of at least `SendLimits::zero_copy_bytes_min` alone with a zero-copy
/// send, and the region drops at its release notice, not at its send result. The progress then counts
/// its bytes. The next send of the queue does not wait for that notice. The peer reads the bytes of
/// each form in order.
#[cfg(linux_kernel)]
pub(in crate::driver) fn the_send_queue_sends_a_large_region_with_a_zero_copy_send_and_drops_it_at_its_release(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new(), backend);
    let log = Log::default();
    let (stream, mut peer) = queue_with_a_large_region(&mut driver, host(), &log);
    let released = |driver: &mut Driver| {
        let progress = driver.accepted(&stream).unwrap();
        // The kernel of one host can copy at the receive, and then sets its flag.
        progress.zero_copy_bytes + progress.copied_bytes
    };
    // The kernel took each byte, also of the region after the large one. The peer read no byte,
    // so the release of the large region waits.
    turn_a_while(&mut driver);
    assert_eq!(released(&mut driver), 0);
    assert!(
        taken(&log).is_empty(),
        "the large region dropped before its release notice"
    );
    let mut received = Vec::new();
    while received.len() < QUEUED_WITH_A_LARGE_REGION {
        let receive = driver
            .recv(&mut peer, Backing::from(Vec::with_capacity(65536)))
            .unwrap();
        let (count, buffer) = drive(&mut driver, receive).unwrap();
        assert!(count.unwrap() > 0, "the stream ended early");
        received.extend_from_slice(buffer.bytes());
    }
    assert!(
        received == numbered(0, QUEUED_WITH_A_LARGE_REGION),
        "the peer read other bytes"
    );
    turn_until(&mut driver, "the release of the large region", |driver| {
        released(driver) > 0
    });
    assert_eq!(released(&mut driver), LARGE_REGION as u64);
    assert_eq!(taken(&log), ["released"]);
    let close = driver.close(stream).unwrap();
    drive(&mut driver, close).unwrap();
    let teardown = driver.teardown().unwrap();
    assert_eq!((teardown.detached(), teardown.resets()), (0, 0));
}

/// Sixteen small regions reach the threshold together. A send holds each lease until the
/// notice unless its charge was refused. Both paths must deliver the same bytes in order.
#[cfg(linux_kernel)]
pub(in crate::driver) fn a_gathered_send_keeps_each_lease_until_release_and_copies_on_budget_refusal(backend: Backend) {
    const FILL: usize = 1;
    const GATHER: usize = 65536;
    for room in [true, false] {
        // The first byte waits for its result as the other regions enter the queue. The
        // gathered send and its notice then end on separate turns, even on a fast peer.
        let mut driver = suite::driver(
            Config::new().delivery(Delivery::Controlled).completions_per_turn(1),
            backend,
        );
        let (mut stream, mut peer) = stream_to_a_receiver(&mut driver, host(), None);
        let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
        let limits = SendLimits {
            regions: NonZeroU16::new(17).unwrap(),
            bytes: NonZeroUsize::new(FILL + GATHER).unwrap(),
            zero_copy_bytes_min: NonZeroUsize::new(GATHER),
        };
        driver.set_send_limits(&mut stream, limits, &budget).unwrap();
        let _full = (!room).then(|| budget.reserve(budget.available()).unwrap());
        let before = budget.available();
        driver.admit(&mut stream, Lease::from(numbered(0, FILL))).unwrap();
        let log = Log::default();
        for offset in (FILL..FILL + GATHER).step_by(4096) {
            driver.admit(&mut stream, recorded_lease(&log, offset)).unwrap();
        }
        turn_until(&mut driver, "the gathered send result", |driver| {
            let progress = driver.accepted(&stream).unwrap();
            assert!(progress.error.is_none(), "{progress:?}");
            progress.bytes == (FILL + GATHER) as u64
        });
        assert_eq!(taken(&log).len(), if room { 0 } else { 16 });
        assert_eq!(budget.available() < before, room);
        assert_eq!(driver.table.has_releases(), room);
        let mut received = Vec::new();
        while received.len() < FILL + GATHER {
            let read = driver
                .recv(&mut peer, Backing::from(Vec::with_capacity(GATHER)))
                .unwrap();
            let (count, bytes) = drive(&mut driver, read).unwrap();
            assert!(count.unwrap() > 0);
            received.extend_from_slice(bytes.bytes());
        }
        assert!(received == numbered(0, FILL + GATHER));
        turn_until(&mut driver, "the last release", |driver| !driver.table.has_releases());
        assert_eq!(taken(&log).len(), if room { 16 } else { 0 });
        assert_eq!(budget.available(), before);
        assert_eq!(driver.teardown().unwrap().resets(), 0);
    }
}

/// A large region that the buffers of both sockets do not hold goes in several zero-copy sends:
/// the queue sends the rest of a region that went in part before each later region. The peer
/// reads each byte in order, and the region drops one time, after its last release.
#[cfg(linux_kernel)]
pub(in crate::driver) fn the_send_queue_sends_the_rest_of_a_large_region_that_went_in_part(backend: Backend) {
    const REGION: usize = 1 << 20;
    const TAIL: usize = 4096;
    let mut driver = suite::driver(Config::new(), backend);
    let log = Log::default();
    // The peer has the default receive buffer and reads no byte before the check of the part.
    let (mut stream, mut peer) = stream_to_a_receiver(&mut driver, host(), None);
    let small = TcpOptions {
        send_buffer: Some(256 << 10),
        ..TcpOptions::default()
    };
    driver.set_options(&stream, small).unwrap();
    let limits = SendLimits {
        bytes: NonZeroUsize::new(2 * REGION).unwrap(),
        zero_copy_bytes_min: NonZeroUsize::new(LARGE_REGION),
        ..SendLimits::default()
    };
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    driver.set_send_limits(&mut stream, limits, &budget).unwrap();
    let mut region = WriteLoan::new(recorded(&log, REGION));
    assert_eq!(region.fill_from(&numbered(0, REGION)), REGION);
    driver.admit(&mut stream, Lease::from(region.into_inner())).unwrap();
    let end = driver.admit(&mut stream, Lease::from(numbered(REGION, TAIL))).unwrap();
    turn_a_while(&mut driver);
    let part = accepted(&mut driver, &stream);
    assert!(
        part > 0 && part < REGION as u64,
        "the send buffer took {part} bytes of the region, not a part"
    );
    let mut received = Vec::new();
    while received.len() < REGION + TAIL {
        let receive = driver
            .recv(&mut peer, Backing::from(Vec::with_capacity(65536)))
            .unwrap();
        let (count, buffer) = drive(&mut driver, receive).unwrap();
        assert!(count.unwrap() > 0, "the stream ended early");
        received.extend_from_slice(buffer.bytes());
    }
    assert!(received == numbered(0, REGION + TAIL), "the peer read other bytes");
    assert_eq!(accepted(&mut driver, &stream), end);
    let mut released = Vec::new();
    turn_until(&mut driver, "the release of the region", |_| {
        released.extend(taken(&log));
        !released.is_empty()
    });
    turn_a_while(&mut driver);
    released.extend(taken(&log));
    assert_eq!(released, ["released"]);
    driver.teardown().unwrap();
}

/// Each zero-copy send of a send queue holds two operation slots until its release. So the queue
/// selects it only while more than half of the slots are free, and a large region then goes with
/// a copy send: it drops at its send result, while the peer reads no byte.
#[cfg(linux_kernel)]
pub(in crate::driver) fn the_send_queue_uses_no_zero_copy_send_while_half_of_the_operation_slots_are_in_use(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new().operations(8), backend);
    // Four accepts with no connection hold half of the slots.
    let mut listeners: [TcpListener; 4] = core::array::from_fn(|_| listen(&mut driver, "127.0.0.1:0"));
    let _accepts = listeners.each_mut().map(|listener| driver.accept(listener).unwrap());
    let log = Log::default();
    let (_stream, _peer) = queue_with_a_large_region(&mut driver, host(), &log);
    assert_eq!(taken(&log), ["released"]);
}

/// A send of a send queue that finds no free operation slot waits for one. The turn returns, and
/// the queue sends its region when an operation ends.
#[test]
fn a_send_queue_with_no_free_operation_slot_sends_when_an_operation_ends() {
    let mut driver = driver(Config::new().operations(4));
    let (mut stream, mut peer) = queued(&mut driver, SendLimits::default());
    let (mut other, _connected) = connected(&mut driver, "127.0.0.1:0");
    // Four accepts with no connection hold each operation slot.
    let mut listeners: [TcpListener; 4] = core::array::from_fn(|_| listen(&mut driver, "127.0.0.1:0"));
    let [first, _second, _third, _fourth] = listeners.each_mut().map(|listener| driver.accept(listener).unwrap());
    assert_eq!(
        driver.shutdown_write(&mut other).unwrap_err().reason(),
        Reason::Operations,
        "the accepts do not hold each operation slot"
    );
    let end = driver.admit(&mut stream, Lease::from(numbered(0, 4096))).unwrap();
    // With no free slot, each turn returns, and the region waits or went with no operation.
    turn_a_while(&mut driver);
    first.cancel();
    drop(drive(&mut driver, first));
    turn_until(&mut driver, "the admitted region", |driver| {
        accepted(driver, &stream) == end
    });
    let mut received = [0; 4096];
    peer.read_exact(&mut received).unwrap();
    assert!(received[..] == numbered(0, 4096)[..], "the peer read other bytes");
}

/// The kernel copies a zero-copy send to a peer on a loopback address. So the send queue of such
/// a stream uses copy sends, and a large region drops at its send result, while the peer reads
/// no byte.
#[cfg(linux_kernel)]
pub(in crate::driver) fn the_send_queue_of_a_stream_to_a_loopback_address_uses_no_zero_copy_send(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let log = Log::default();
    let loopback = IpAddr::V4(core::net::Ipv4Addr::LOCALHOST);
    let (stream, _peer) = queue_with_a_large_region(&mut driver, loopback, &log);
    assert_eq!(taken(&log), ["released"]);
    let progress = driver.accepted(&stream).unwrap();
    assert_eq!((progress.zero_copy_bytes, progress.copied_bytes), (0, 0));
    driver.teardown().unwrap();
}

/// The options of a receiver that reports the metadata of each datagram.
const METADATA: UdpOptions = UdpOptions {
    only_v6: None,
    send_buffer: None,
    receive_buffer: None,
    reuse_port: None,
    metadata: true,
    dont_fragment: false,
    gro: false,
};

/// Receives one datagram on `socket` into a buffer of `capacity` bytes.
fn receive(driver: &mut Driver, socket: &mut UdpSocket, capacity: usize) -> (Received, Vec<u8>) {
    let receive = driver
        .recv_from(socket, Backing::from(Vec::with_capacity(capacity)))
        .expect("the test driver has room");
    let (received, buffer) = drive(driver, receive).expect("the driver runs");
    (received.expect("the receive works"), buffer.bytes().to_vec())
}

/// A segmented send reports the number of datagrams. Each datagram keeps its bytes on IPv4 and IPv6.
/// A receive that combines datagrams reports their segment size.
#[cfg(not(target_vendor = "apple"))]
pub(in crate::driver) fn a_segmented_send_arrives_as_its_datagrams_and_a_coalesced_receive_reports_its_segment_size(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new(), backend);
    for address in ["127.0.0.1:0", "[::1]:0"] {
        let mut sender = udp(&mut driver, address, UdpOptions::default());
        let mut plain = udp(&mut driver, address, UdpOptions::default());
        let gro = UdpOptions {
            gro: true,
            ..UdpOptions::default()
        };
        let mut coalescing = udp(&mut driver, address, gro);
        for receiver in [plain.local_addr(), coalescing.local_addr()] {
            let datagram = Datagram {
                segment_size: Some(1000),
                ..Datagram::new(Lease::from(numbered(0, 4000)), receiver)
            };
            let send = driver.send_to(&mut sender, datagram).unwrap();
            assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 4);
        }
        for segment in 0..4 {
            let (received, bytes) = receive(&mut driver, &mut plain, 2000);
            assert_eq!((received.len, received.metadata.segment_size), (1000, None));
            assert!(
                bytes == numbered(segment * 1000, 1000),
                "the segments came out of order"
            );
        }
        let contents = numbered(0, 4000);
        let mut expected = contents.chunks(1000);
        for _ in 0..expected.len() {
            let (received, bytes) = receive(&mut driver, &mut coalescing, 8000);
            #[cfg(linux_kernel)]
            assert_eq!(received.len, contents.len(), "Linux loopback combines this send");
            assert_eq!(received.len, bytes.len());
            assert!(!bytes.is_empty() && !received.truncated);
            assert_eq!(received.metadata.segment_size, (received.len > 1000).then_some(1000));
            for segment in bytes.chunks(1000) {
                assert_eq!(Some(segment), expected.next());
            }
            if expected.len() == 0 {
                break;
            }
        }
        assert_eq!(expected.len(), 0);
    }
}

/// macOS has no segmentation offload. A send with a segment size gives
/// `Reason::NoSegmentation` and sends nothing, and the bind of a socket with the GRO option gives
/// `Unsupported`. A batch sends its datagrams before its first datagram with a segment size, and
/// its report counts them: that datagram and each one after it stay unsent, and no part of them
/// arrives. The next batch, which starts with that datagram, gives `NoSegmentation`. On IPv4 and
/// IPv6.
#[cfg(target_vendor = "apple")]
pub(in crate::driver) fn a_segment_size_gives_no_segmentation_and_a_batch_sends_only_the_datagrams_before_it(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new(), backend);
    let no_segmentation = |error: std::io::Error| rssocket::udp::SendError::of(&error);
    for address in ["127.0.0.1:0", "[::1]:0"] {
        let gro = UdpOptions {
            gro: true,
            ..UdpOptions::default()
        };
        let bind = driver.bind_udp(address.parse().unwrap(), gro).unwrap();
        assert_eq!(
            drive(&mut driver, bind).unwrap().unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        let mut sender = udp(&mut driver, address, UdpOptions::default());
        let mut receiver = udp(&mut driver, address, UdpOptions::default());
        let segmented = |start, to| Datagram {
            segment_size: Some(1000),
            ..Datagram::new(Lease::from(numbered(start, 4000)), to)
        };
        let send = driver
            .send_to(&mut sender, segmented(0, receiver.local_addr()))
            .unwrap();
        let (sent, _) = drive(&mut driver, send).unwrap();
        assert_eq!(
            sent.map_err(no_segmentation).unwrap_err(),
            Some(rssocket::udp::SendError::NoSegmentation)
        );

        let mut batch = Datagrams::with_capacity(3);
        batch.push(Datagram::new(Lease::from(numbered(0, 100)), receiver.local_addr()));
        batch.push(segmented(100, receiver.local_addr()));
        batch.push(Datagram::new(Lease::from(numbered(4100, 300)), receiver.local_addr()));
        let send = driver.send_batch(&mut sender, batch).unwrap();
        let (sent, mut rest) = drive(&mut driver, send).unwrap();
        assert_eq!(sent.unwrap(), 1);
        rest.advance(1);
        let send = driver.send_batch(&mut sender, rest).unwrap();
        let (sent, rest) = drive(&mut driver, send).unwrap();
        assert_eq!(
            sent.map_err(no_segmentation).unwrap_err(),
            Some(rssocket::udp::SendError::NoSegmentation)
        );
        assert_eq!(rest.len(), 2);

        let (received, bytes) = receive(&mut driver, &mut receiver, 8000);
        assert!(
            received.len == 100 && bytes == numbered(0, 100),
            "the first datagram differs"
        );
        let receive = driver
            .recv_from(&mut receiver, Backing::from(Vec::with_capacity(8000)))
            .unwrap();
        driver.turn().unwrap();
        receive.cancel();
        let (more, _) = drive(&mut driver, receive).unwrap();
        assert_eq!(
            more.unwrap_err().raw_os_error(),
            Some(ECANCELED),
            "an unsent datagram arrived"
        );
    }
}

/// A batch that sends no datagram gives the error of its first datagram, read with the segment
/// size of that datagram. On Linux, `EIO` on a send with a segment size means that the device
/// cannot segment it, so the batch gives `Reason::NoSegmentation`. The control gives the `EIO` of
/// the first datagram, because the loopback device segments each datagram.
#[test]
#[cfg(linux_kernel)]
fn a_batch_that_fails_at_its_first_segmented_datagram_gives_no_segmentation() {
    let mut driver = suite::driver(Config::new(), Backend::Controlled);
    let mut sender = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let receiver = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let mut batch = Datagrams::with_capacity(2);
    batch.push(Datagram {
        segment_size: Some(1000),
        ..Datagram::new(Lease::from(numbered(0, 4000)), receiver.local_addr())
    });
    batch.push(Datagram::new(Lease::from(numbered(4000, 100)), receiver.local_addr()));
    let send = driver.send_batch(&mut sender, batch).unwrap();
    driver
        .control()
        .unwrap()
        .fail(send.id(), &io::Error::from_raw_os_error(rssocket::sys::EIO))
        .unwrap();
    let (sent, rest) = drive(&mut driver, send).unwrap();
    let refused = sent.unwrap_err();
    assert_eq!(
        rssocket::udp::SendError::of(&refused),
        Some(rssocket::udp::SendError::NoSegmentation),
        "{refused}"
    );
    assert_eq!(rest.len(), 2);
}

/// The receiver reports the local destination address and the ECN codepoint that the sender set,
/// and the source address that the sender chose. On IPv4, with a source that is not the address
/// of the route, and on IPv6.
pub(in crate::driver) fn send_metadata_sets_the_source_and_ecn_that_the_receive_metadata_reports(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    // macOS has one IPv4 loopback address unless an administrator adds more, and so does
    // Windows, so the source there is that address.
    #[cfg(linux_kernel)]
    let ipv4 = "127.0.0.2";
    #[cfg(not(linux_kernel))]
    let ipv4 = "127.0.0.1";
    for (any, receiver, source) in [("0.0.0.0:0", "127.0.0.1:0", ipv4), ("[::]:0", "[::1]:0", "::1")] {
        let mut sender = udp(&mut driver, any, UdpOptions::default());
        let mut receiver = udp(&mut driver, receiver, METADATA);
        let source: IpAddr = source.parse().unwrap();
        let datagram = Datagram {
            ecn: Some(Ecn::Ect1),
            source: Some(source.into()),
            ..Datagram::new(Lease::from(b"metadata".to_vec()), receiver.local_addr())
        };
        let send = driver.send_to(&mut sender, datagram).unwrap();
        assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 1);
        let (received, bytes) = receive(&mut driver, &mut receiver, 64);
        assert_eq!(bytes, b"metadata");
        assert_eq!(received.source.ip(), source);
        assert_eq!(received.metadata.ecn, Some(Ecn::Ect1));
        assert_eq!(received.metadata.destination, Some(receiver.local_addr().ip().into()));
    }
}

/// A wildcard socket reports the link-local address of a datagram with the index of the interface
/// that took it, and a reply from that address and index reaches the peer from them. The loopback
/// address `::1` has no zone, as a global address has none
/// (`send_metadata_sets_the_source_and_ecn_that_the_receive_metadata_reports`).
pub(in crate::driver) fn a_link_local_destination_keeps_the_index_of_its_interface(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let mut server = udp(&mut driver, "[::]:0", METADATA);
    let mut client = udp(&mut driver, "[::1]:0", UdpOptions::default());
    // `fe80::1` on the loopback interface: `lo0` of macOS has it, and Linux and Windows need it
    // added (`rssocket/src/udp/tests.rs`, `loopback_link_local`).
    let name = if cfg!(target_vendor = "apple") {
        "fe80::1%lo0"
    } else if cfg!(linux_kernel) {
        "fe80::1%lo"
    } else {
        "fe80::1%1"
    };
    let link_local = std::net::ToSocketAddrs::to_socket_addrs(&(name, server.local_addr().port()))
        .unwrap()
        .next()
        .unwrap();
    let send = driver
        .send_to(&mut client, Datagram::new(Lease::from(b"scope".to_vec()), link_local))
        .unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 1);
    let (received, bytes) = receive(&mut driver, &mut server, 64);
    assert_eq!(bytes, b"scope");
    let local = received.metadata.destination.unwrap();
    assert_eq!(local.with_port(link_local.port()), link_local);

    let reply = Datagram {
        source: Some(local),
        ..Datagram::new(Lease::from(b"reply".to_vec()), received.source)
    };
    let send = driver.send_to(&mut server, reply).unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 1);
    let (received, bytes) = receive(&mut driver, &mut client, 64);
    assert_eq!((received.source, &bytes[..]), (link_local, &b"reply"[..]));
}

/// Streams with their peers and with a buffer that the consumer of each one holds.
type Holders = Vec<(TcpStream, std::net::TcpStream, Backing)>;

/// A driver of `config` with a pool of 4 slots of 4096 bytes, and 4 streams whose receives came at one
/// time and hold each slot. A permit holds the rest of the budget of the pool, so it pays for no other
/// buffer.
fn starved_pool(config: Config, backend: Backend) -> (Driver, Holders, (Budget, Permit)) {
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let slot = Layout::from_size_align(4096, 64).unwrap();
    let pool = LocalPool::new(&budget, NonZeroU32::new(4).unwrap(), slot).unwrap();
    let rest = budget.reserve(budget.available()).unwrap();
    let mut driver = suite::driver(config, backend);
    driver.provide(pool).unwrap();
    let mut streams: Vec<_> = (0..4).map(|_| connected(&mut driver, "127.0.0.1:0")).collect();
    let mut receives = Vec::new();
    for (stream, peer) in &mut streams {
        peer.write_all(b"held").unwrap();
        receives.push(driver.recv_selected(stream).unwrap());
    }
    let buffers: Vec<_> = receives
        .into_iter()
        .map(|receive| drive(&mut driver, receive).unwrap().unwrap())
        .collect();
    let holders = streams.into_iter().zip(buffers).map(|((stream, peer), buffer)| {
        assert_eq!(buffer.bytes(), b"held");
        (stream, peer, buffer)
    });
    (driver, holders.collect(), (budget, rest))
}

/// Turns `driver` for about 100 ms, and checks that `receive` gives no result in that time.
fn waits_for_a_buffer<T: core::fmt::Debug>(driver: &mut Driver, receive: &mut Operation<'_, T>) {
    for _ in 0..20 {
        driver.turn().expect("a turn of the test driver works");
        let polled = Pin::new(&mut *receive).poll(&mut Context::from_waker(Waker::noop()));
        assert!(polled.is_pending(), "the receive ended with no buffer: {polled:?}");
        thread::sleep(core::time::Duration::from_millis(5));
    }
}

/// The consumer holds each slot of the pool, so the budget of the pool pays for the buffer of the next
/// receive, until that buffer drops. While the budget has no room, the receive waits, and the units
/// that another thread gives back end its wait.
pub(in crate::driver) fn a_selected_receive_with_no_free_slot_takes_a_buffer_from_the_budget(backend: Backend) {
    let (mut driver, _holders, (budget, rest)) = starved_pool(Config::new(), backend);
    let (mut fifth, mut peer) = connected(&mut driver, "127.0.0.1:0");
    peer.write_all(b"fifth").unwrap();
    let mut receive = driver.recv_selected(&mut fifth).unwrap();
    waits_for_a_buffer(&mut driver, &mut receive);
    let returns = thread::spawn(move || {
        thread::sleep(core::time::Duration::from_millis(50));
        drop(rest);
    });
    let buffer = drive(&mut driver, receive).unwrap().unwrap();
    returns.join().unwrap();
    assert_eq!(buffer.bytes(), b"fifth");

    let mut socket = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    sender.send_to(b"datagram", socket.local_addr()).unwrap();
    let receive = driver.recv_selected_from(&mut socket).unwrap();
    let (_, datagram) = drive(&mut driver, receive).unwrap().unwrap();
    assert_eq!(datagram.bytes(), b"datagram");

    let free = budget.available();
    drop(buffer);
    assert!(
        budget.available() >= free + 4096,
        "the budget pays for a buffer that dropped"
    );
}

/// A receive that waits for bytes holds no buffer. So while the consumer holds each slot, the budget
/// pays for one more buffer, not for one for each receive that waits. Each of them still gets its bytes.
pub(in crate::driver) fn receives_that_wait_for_bytes_share_one_buffer_of_the_budget(backend: Backend) {
    let (mut driver, _holders, (budget, rest)) = starved_pool(Config::new(), backend);
    drop(rest);
    let free = budget.available();
    let mut streams: Vec<_> = (0..32).map(|_| connected(&mut driver, "127.0.0.1:0")).collect();
    let (mut receives, mut peers) = (Vec::new(), Vec::new());
    for (stream, peer) in &mut streams {
        receives.push(driver.recv_selected(stream).unwrap());
        peers.push(peer);
    }
    while driver.turn().unwrap().more() {}
    let paid = free - budget.available();
    assert!(
        paid < 2 * 4096,
        "the budget paid {paid} bytes for receives with no bytes"
    );
    for (receive, peer) in receives.into_iter().zip(peers).rev() {
        peer.write_all(b"bytes").unwrap();
        assert_eq!(drive(&mut driver, receive).unwrap().unwrap().bytes(), b"bytes");
    }
}

/// The multishot receive of a stream that nobody reads can keep each slot of the pool. Another stream
/// still receives.
pub(in crate::driver) fn a_stream_that_nobody_reads_stops_no_other_receive(backend: Backend) {
    let slot = Layout::from_size_align(64, 64).unwrap();
    let mut driver = suite::driver(Config::new(), backend);
    driver
        .provide(LocalPool::new(&pool_budget(), NonZeroU32::MIN, slot).unwrap())
        .unwrap();
    let (mut unread, mut unread_peer) = connected(&mut driver, "127.0.0.1:0");
    let receive = driver.recv_selected(&mut unread).unwrap();
    driver.turn().unwrap();
    drop(receive);
    // No receive waits: the multishot receive fills the one slot, and the stream keeps it.
    unread_peer.write_all(b"unread").unwrap();
    for _ in 0..64 {
        driver.turn().unwrap();
    }
    let (mut other, mut peer) = connected(&mut driver, "127.0.0.1:0");
    peer.write_all(b"other").unwrap();
    let receive = driver.recv_selected(&mut other).unwrap();
    assert_eq!(drive(&mut driver, receive).unwrap().unwrap().bytes(), b"other");
}

/// A selected receive that finds no free buffer, and a budget with no room, waits until a buffer
/// returns, with no `ENOBUFS`. Four streams hold each slot of a pool of 4, a fifth stream with data
/// waits, and the drop of one held buffer on another thread, while the driver waits, ends the wait: the
/// fifth receive gives its data.
pub(in crate::driver) fn a_selected_receive_with_no_free_buffer_waits_until_a_buffer_returns(backend: Backend) {
    let (mut driver, mut holders, _rest) = starved_pool(Config::new(), backend);
    let (mut fifth, mut peer) = connected(&mut driver, "127.0.0.1:0");
    peer.write_all(b"fifth").unwrap();
    let mut receive = driver.recv_selected(&mut fifth).unwrap();
    waits_for_a_buffer(&mut driver, &mut receive);
    let (_stream, _peer, buffer) = holders.pop().unwrap();
    let returns = thread::spawn(move || {
        thread::sleep(core::time::Duration::from_millis(50));
        drop(buffer);
    });
    let buffer = drive(&mut driver, receive).unwrap().unwrap();
    assert_eq!(buffer.bytes(), b"fifth");
    returns.join().unwrap();
}

/// Receives wait for a buffer, and only the last one has bytes. One buffer returns, and it goes to that
/// receive: the others wait for their bytes with no buffer.
pub(in crate::driver) fn a_returned_buffer_goes_to_the_receive_that_has_bytes(backend: Backend) {
    let (mut driver, mut holders, _rest) = starved_pool(Config::new(), backend);
    let mut idle: Vec<_> = (0..4).map(|_| connected(&mut driver, "127.0.0.1:0")).collect();
    let (mut last, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let _waiting: Vec<_> = idle
        .iter_mut()
        .map(|(stream, _)| driver.recv_selected(stream).unwrap())
        .collect();
    peer.write_all(b"last").unwrap();
    let mut receive = driver.recv_selected(&mut last).unwrap();
    waits_for_a_buffer(&mut driver, &mut receive);
    drop(holders.pop());
    let buffer = driver.block_on(receive).unwrap().unwrap().unwrap();
    assert_eq!(buffer.bytes(), b"last");
}

/// A receive into the buffer of its caller needs no buffer of the pool, so it waits for none. Here the
/// stream receives ahead on io_uring and finds no free buffer, and the turn before the receive leaves
/// that result unread: a program that holds each buffer until this receive ends would wait forever.
pub(in crate::driver) fn a_receive_into_a_caller_buffer_waits_for_no_buffer_of_the_pool(backend: Backend) {
    let (mut driver, _holders, _rest) = starved_pool(Config::new().completions_per_turn(1), backend);
    let (mut first, mut first_peer) = connected(&mut driver, "127.0.0.1:0");
    let (mut ahead, mut ahead_peer) = connected(&mut driver, "127.0.0.1:0");
    let mut dropped = driver.recv_selected(&mut ahead).unwrap();
    waits_for_a_buffer(&mut driver, &mut dropped);
    drop(dropped);
    let receive = driver.recv(&mut first, Backing::from(Vec::with_capacity(8))).unwrap();
    driver.turn().unwrap();
    first_peer.write_all(b"first").unwrap();
    ahead_peer.write_all(b"ahead").unwrap();
    let (received, buffer) = drive(&mut driver, receive).unwrap();
    assert_eq!((received.unwrap(), buffer.bytes()), (5, &b"first"[..]));
    let receive = driver.recv(&mut ahead, Backing::from(Vec::with_capacity(8))).unwrap();
    let (received, buffer) = drive(&mut driver, receive).unwrap();
    assert_eq!((received.unwrap(), buffer.bytes()), (5, &b"ahead"[..]));
}

/// A batch receive that finds no free buffer waits until a buffer returns, as a receive of one
/// datagram does. Then it gives the datagram that waited.
pub(in crate::driver) fn a_batch_receive_with_no_free_buffer_waits_until_a_buffer_returns(backend: Backend) {
    let (mut driver, mut holders, _rest) = starved_pool(Config::new(), backend);
    let mut socket = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let peer = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    peer.send_to(b"waits", socket.local_addr()).unwrap();
    let mut receive = driver.recv_batch(&mut socket, Arrivals::with_capacity(2)).unwrap();
    waits_for_a_buffer(&mut driver, &mut receive);
    drop(holders.pop());
    let (count, arrivals) = drive(&mut driver, receive).unwrap();
    assert_eq!(count.unwrap(), 1);
    assert_eq!(arrivals.datagrams()[0].0.bytes(), b"waits");
}

/// The kernel uses the slots that the driver gives it in turn. So the driver gives it only as many
/// as arrive at one time. A burst of 32 receives ends in a few turns, because each receive that finds no
/// slot in the kernel gets one from the next turn. After the burst, receives that come one at a time use
/// fewer and fewer slots of the pool, so their memory stays in the cache.
pub(in crate::driver) fn receives_use_only_about_as_many_slots_as_arrive_at_one_time(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let budget = Budget::new(NonZeroU64::new(1 << 13).unwrap());
    let slot = Layout::from_size_align(64, 64).unwrap();
    driver
        .provide(LocalPool::new(&budget, NonZeroU32::new(64).unwrap(), slot).unwrap())
        .unwrap();
    let mut streams: Vec<_> = (0..32).map(|_| connected(&mut driver, "127.0.0.1:0")).collect();
    let mut receives = Vec::new();
    for (stream, peer) in &mut streams {
        peer.write_all(b"burst").unwrap();
        receives.push(driver.recv_selected(stream).unwrap());
    }
    // Each peer's data arrives before the first turn.
    thread::sleep(core::time::Duration::from_millis(20));
    let mut turns = 0;
    while !receives.is_empty() {
        let before = receives.len();
        driver.turn().unwrap();
        receives.retain_mut(|receive| {
            Pin::new(receive)
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        });
        turns += usize::from(receives.len() < before);
    }
    assert!(turns <= 3, "a burst of 32 receives took {turns} turns");
    let (stream, peer) = &mut streams[0];
    for (receives, most) in [(64, 40), (5 << 12, 40), (64, 4)] {
        let mut used = std::collections::BTreeSet::new();
        for _ in 0..receives {
            peer.write_all(b"one").unwrap();
            let receive = driver.recv_selected(stream).unwrap();
            used.insert(drive(&mut driver, receive).unwrap().unwrap().as_ptr().addr());
        }
        assert!(
            used.len() <= most,
            "{receives} receives one at a time used {} slots of 64",
            used.len()
        );
    }
}

/// A cancel and a close of a selected receive that waits for a free buffer end it with their
/// usual results, and its data stays in the socket: after a buffer returns, the next receive
/// gives it. The close ends with no wait for a buffer. After each of them, and after the drop of the
/// driver, the wait has no place in the order of the budget, where it would stop each later wait.
pub(in crate::driver) fn a_cancel_and_a_close_end_the_wait_of_a_selected_receive_for_a_buffer(backend: Backend) {
    let (mut driver, mut holders, (budget, mut rest)) = starved_pool(Config::new(), backend);
    // One free unit is enough for another wait, and too few for a buffer.
    drop(rest.split(1).unwrap());
    let stops_a_later_wait = || {
        let later = core::pin::pin!(budget.acquire(1));
        later.poll(&mut Context::from_waker(Waker::noop())).is_pending()
    };
    let (mut fifth, mut peer) = connected(&mut driver, "127.0.0.1:0");
    peer.write_all(b"fifth").unwrap();
    let mut receive = driver.recv_selected(&mut fifth).unwrap();
    waits_for_a_buffer(&mut driver, &mut receive);
    assert!(
        stops_a_later_wait(),
        "the receive does not wait in the order of the budget"
    );
    receive.cancel();
    let cancelled = drive(&mut driver, receive).unwrap().unwrap_err();
    assert_eq!(cancelled.raw_os_error(), Some(ECANCELED));
    assert!(!stops_a_later_wait(), "a cancelled receive waits in the budget");

    let (mut sixth, _peer) = connected(&mut driver, "127.0.0.1:0");
    let mut waiting = driver.recv_selected(&mut sixth).unwrap();
    waits_for_a_buffer(&mut driver, &mut waiting);
    drop(waiting);
    let close = driver.close(sixth).unwrap();
    drive(&mut driver, close).unwrap();
    assert!(
        !stops_a_later_wait(),
        "a receive of a closed stream waits in the budget"
    );

    drop(holders.pop());
    let receive = driver.recv_selected(&mut fifth).unwrap();
    let buffer = drive(&mut driver, receive).unwrap().unwrap();
    assert_eq!(buffer.bytes(), b"fifth");

    peer.write_all(b"again").unwrap();
    let mut waiting = driver.recv_selected(&mut fifth).unwrap();
    waits_for_a_buffer(&mut driver, &mut waiting);
    drop(driver);
    assert!(
        !stops_a_later_wait(),
        "a receive of a dropped driver waits in the budget"
    );
}

/// The limits of the send queues of the tests: 8 regions and 32 MiB.
pub(super) const QUEUE: SendLimits = SendLimits {
    regions: NonZeroU16::new(8).unwrap(),
    bytes: NonZeroUsize::new(32 << 20).unwrap(),
    zero_copy_bytes_min: None,
};

#[cfg(movable_io)]
#[test]
fn close_between_two_sends_of_a_movable_send_queue_finishes_without_another_kernel_event() {
    use super::{Direction, QueueHandle};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    crate::task::LocalOwner::new(&budget, 1).unwrap().block_on(async {
        let mut driver = driver(Config::new());
        let fd = driver.adopt_plain_stream(listener.accept().unwrap().0.into()).unwrap();
        let queue = QueueHandle::new(QUEUE).unwrap();
        let mut write = Direction::default();
        // The peer reads nothing yet, so the socket takes at most a part of the first region at once.
        for len in [8 << 20, 1] {
            queue
                .admit(&mut driver, &fd, &mut write, Lease::from(alloc::vec![1; len]))
                .unwrap();
        }
        let at_once = queue.accepted().bytes;
        let reader = thread::spawn(move || std::io::copy(&mut peer, &mut std::io::sink()));
        // Stop after the first completion, before the home submits the second send.
        let bound = Bound::new();
        while driver.following.is_empty() {
            bound.wait(&mut driver, || "the first send".to_owned());
            driver.harvest(u32::MAX);
        }
        assert!(queue.accepted().bytes > at_once);
        let parts = (fd, Direction::default(), write, Some(queue));
        let mut close = Direction::close(&mut driver, parts).unwrap();
        driver.turn().unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        core::assert_matches!(close.poll(&mut cx, |result, _| Some(result)), Poll::Ready(Ok(Some(0))));
        reader.join().unwrap().unwrap();
    });
}

#[test]
fn a_send_queue_accepts_its_last_offset_and_never_waits_for_an_offset_that_would_wrap() {
    use super::tcp::{SendProgress, Want};

    let mut progress = SendProgress {
        admitted: u64::MAX - 1,
        accepted: u64::MAX - 1 - u64::from(QUEUE.regions.get()),
        files: 0,
        regions: usize::from(QUEUE.regions.get()),
    };
    assert!(progress.ready(QUEUE, Want::Room(1), None).is_none());
    let error = progress.ready(QUEUE, Want::Room(2), None).unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    progress.regions = 0;
    progress.accepted = progress.admitted;
    assert_eq!(progress.room(QUEUE, 1).unwrap().unwrap(), u64::MAX);
    progress.room(QUEUE, 2).unwrap().unwrap_err();
}

/// The bytes of the send queue of `stream` that the kernel took.
fn accepted(driver: &mut Driver, stream: &TcpStream) -> u64 {
    driver.accepted(stream).expect("the stream has a send queue").bytes
}

/// Turns `driver` until `done` holds, at most until the bound of a test loop.
pub(super) fn turn_until(driver: &mut Driver, what: &str, mut done: impl FnMut(&mut Driver) -> bool) {
    let bound = Bound::new();
    while !done(driver) {
        if !driver.turn().expect("a turn of the test driver works").more() && !done(driver) {
            bound.wait(driver, || what.to_owned());
        }
    }
}

/// Turns `driver` for about 100 ms, so that the kernel takes what it can.
pub(super) fn turn_a_while(driver: &mut Driver) {
    for _ in 0..20 {
        driver.turn().expect("a turn of the test driver works");
        thread::sleep(core::time::Duration::from_millis(5));
    }
}

/// A stream with a send queue and a send buffer of 64 KiB, and its peer, which reads with a bound.
pub(super) fn queued(driver: &mut Driver, limits: SendLimits) -> (TcpStream, std::net::TcpStream) {
    let (mut stream, peer) = connected(driver, "127.0.0.1:0");
    peer.set_read_timeout(Some(WAIT_MAX)).unwrap();
    let small = TcpOptions {
        send_buffer: Some(64 << 10),
        ..TcpOptions::default()
    };
    driver.set_options(&stream, small).unwrap();
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    driver.set_send_limits(&mut stream, limits, &budget).unwrap();
    (stream, peer)
}

/// The send queue of a stream sends each admitted region once and in order, across short sends of
/// the kernel, while the caller makes no call: the peer reads nothing, so the kernel takes only a
/// prefix, and when the peer reads again, the rest goes with turns of the driver alone. The
/// accepted prefix then is the admitted length, with no error.
pub(in crate::driver) fn the_send_queue_sends_each_admitted_region_once_in_order_with_no_call(backend: Backend) {
    const SIZE: usize = 4 << 20;
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, mut peer) = queued(&mut driver, QUEUE);
    let mut end = 0;
    for region in 0..4 {
        end = driver
            .admit(&mut stream, Lease::from(numbered(region * SIZE, SIZE)))
            .unwrap();
    }
    let total = 4 * SIZE;
    assert_eq!(end, total as u64);

    turn_until(&mut driver, "the first accepted byte", |driver| {
        accepted(driver, &stream) > 0
    });
    turn_a_while(&mut driver);
    let paused = accepted(&mut driver, &stream);
    // The loopback buffers of Windows take each of the 16 MiB, so only the other backends show a
    // short send here.
    #[cfg(unix)]
    assert!(paused > 0 && paused < end, "the kernel took {paused} of {end} bytes");
    #[cfg(target_os = "windows")]
    assert!(paused > 0, "the kernel took no byte");

    let reader = thread::spawn(move || {
        let mut bytes = alloc::vec![0; total];
        peer.read_exact(&mut bytes).unwrap();
        bytes
    });
    turn_until(&mut driver, "each admitted byte", |driver| {
        accepted(driver, &stream) == end
    });
    assert!(
        reader.join().unwrap() == numbered(0, total),
        "the peer read other bytes"
    );
    let progress = driver.accepted(&stream).unwrap();
    assert_eq!((progress.bytes, progress.error.map(|error| error.kind())), (end, None));
    let close = driver.close(stream).unwrap();
    drive(&mut driver, close).unwrap();
}

/// A full send queue refuses a region and gives it back, and room for it comes when the kernel
/// takes an earlier region. While the queue holds bytes, another send and the half-close refuse
/// with `Busy`, so the bytes of the stream keep the order of the calls.
pub(in crate::driver) fn a_full_send_queue_refuses_with_the_region_and_keeps_the_order_of_the_calls(backend: Backend) {
    const SIZE: usize = 512 << 10;
    let mut driver = suite::driver(Config::new(), backend);
    let limits = SendLimits {
        regions: NonZeroU16::new(2).unwrap(),
        ..QUEUE
    };
    let (mut stream, mut peer) = queued(&mut driver, limits);
    for region in 0..2 {
        driver
            .admit(&mut stream, Lease::from(numbered(region * SIZE, SIZE)))
            .unwrap();
    }
    let refused = driver
        .admit(&mut stream, Lease::from(numbered(2 * SIZE, SIZE)))
        .unwrap_err();
    assert_eq!(refused.reason(), Reason::Full);
    let third = refused.into_inner();
    let refused = driver.send(&mut stream, Lease::from(b"cut".to_vec())).unwrap_err();
    assert_eq!(refused.reason(), Reason::Busy);
    assert_eq!(driver.shutdown_write(&mut stream).unwrap_err().reason(), Reason::Busy);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(driver.poll_room(&mut stream, SIZE, &mut cx).is_pending());

    let reader = thread::spawn(move || {
        let mut bytes = alloc::vec![0; 3 * SIZE];
        peer.read_exact(&mut bytes).unwrap();
        bytes
    });
    turn_until(&mut driver, "room for the third region", |driver| {
        driver.poll_room(&mut stream, SIZE, &mut cx).is_ready()
    });
    let end = driver.admit(&mut stream, third).unwrap();
    assert_eq!(end, 3 * SIZE as u64);
    turn_until(&mut driver, "each admitted byte", |driver| {
        accepted(driver, &stream) == end
    });
    assert!(
        reader.join().unwrap() == numbered(0, 3 * SIZE),
        "the peer read other bytes"
    );
    let close = driver.close(stream).unwrap();
    drive(&mut driver, close).unwrap();
}

/// A close of a stream whose send queue holds regions that the peer never reads ends with no
/// wait for the peer, and each region goes back once, before the close returns.
pub(in crate::driver) fn a_close_with_queued_regions_ends_and_gives_back_each_region_once(backend: Backend) {
    const AHEAD: usize = 16 << 20;
    let log = Log::default();
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, _peer) = queued(&mut driver, QUEUE);
    // A region that the peer never reads in full keeps the recorded regions behind it.
    driver.admit(&mut stream, Lease::from(numbered(0, AHEAD))).unwrap();
    for region in 0..3 {
        driver
            .admit(&mut stream, recorded_lease(&log, AHEAD + region * 4096))
            .unwrap();
    }
    turn_a_while(&mut driver);
    let close = driver.close(stream).unwrap();
    drive(&mut driver, close).unwrap();
    assert_eq!(taken(&log), ["released"; 3]);
}

/// A teardown of a driver with an open stream, whose send queue holds regions that the peer never
/// reads, starts no send for them. It ends with no wait for the peer, and each region goes back once.
pub(in crate::driver) fn a_teardown_with_queued_regions_ends_and_gives_back_each_region_once(backend: Backend) {
    const AHEAD: usize = 16 << 20;
    let log = Log::default();
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, _peer) = queued(&mut driver, QUEUE);
    // A region that the peer never reads in full keeps the recorded regions behind it.
    driver.admit(&mut stream, Lease::from(numbered(0, AHEAD))).unwrap();
    for region in 0..3 {
        driver
            .admit(&mut stream, recorded_lease(&log, AHEAD + region * 4096))
            .unwrap();
    }
    turn_a_while(&mut driver);
    driver.teardown().unwrap();
    assert_eq!(taken(&log), ["released"; 3]);
}

/// A send error of the queue fails the write direction and keeps the exact prefix: the peer
/// closes with bytes that it did not read, which resets the connection while regions wait. The
/// queue gives the error with the bytes that went, an admission then refuses with `Failed`, and a
/// wait for the rest gives the error.
pub(in crate::driver) fn a_send_error_of_the_queue_keeps_its_prefix_and_fails_the_write_direction(backend: Backend) {
    const SIZE: usize = 256 << 10;
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, peer) = queued(&mut driver, QUEUE);
    let mut end = 0;
    for region in 0..4 {
        end = driver
            .admit(&mut stream, Lease::from(numbered(region * SIZE, SIZE)))
            .unwrap();
    }
    turn_until(&mut driver, "the first accepted byte", |driver| {
        accepted(driver, &stream) > 0
    });
    drop(peer);
    turn_until(&mut driver, "the send error", |driver| {
        driver.accepted(&stream).unwrap().error.is_some()
    });
    let progress = driver.accepted(&stream).unwrap();
    let kind = progress.error.map(|error| error.kind());
    assert!(
        matches!(kind, Some(ErrorKind::ConnectionReset | ErrorKind::BrokenPipe)),
        "the send failed with {kind:?}"
    );
    assert!(
        progress.bytes > 0 && progress.bytes < end,
        "the kernel took {} bytes",
        progress.bytes
    );
    let refused = driver.admit(&mut stream, Lease::from(b"late".to_vec())).unwrap_err();
    assert_eq!(refused.reason(), Reason::Failed);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(driver.poll_room(&mut stream, 1, &mut cx), Poll::Ready(Err(_))));
    assert!(matches!(
        driver.poll_settled(&mut stream, progress.bytes, &mut cx),
        Poll::Ready(Ok(()))
    ));
    assert!(matches!(
        driver.poll_settled(&mut stream, end, &mut cx),
        Poll::Ready(Err(_))
    ));
    let close = driver.close(stream).unwrap();
    drive(&mut driver, close).unwrap();
}

/// The close of a stream with `Close::Reset` resets the connection: its peer reads the bytes that
/// came before, and then a reset, not the end of the stream. With `Close::Orderly`, a close after
/// each byte went gives the peer the end of the stream.
pub(in crate::driver) fn a_close_with_the_reset_mode_gives_the_peer_a_reset_after_its_bytes(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    for close in [Close::Reset, Close::Orderly] {
        let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
        peer.set_read_timeout(Some(WAIT_MAX)).unwrap();
        let options = TcpOptions {
            close: Some(close),
            ..TcpOptions::default()
        };
        driver.set_options(&stream, options).unwrap();
        let send = driver.send_all(&mut stream, Lease::from(b"prefix".to_vec())).unwrap();
        assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 6);
        let mut prefix = [0; 6];
        peer.read_exact(&mut prefix).unwrap();
        assert_eq!(&prefix, b"prefix");
        let end = driver.close(stream).unwrap();
        drive(&mut driver, end).unwrap();
        let next = peer.read(&mut [0; 1]);
        match close {
            Close::Reset => assert_eq!(next.unwrap_err().kind(), io::ErrorKind::ConnectionReset),
            Close::Orderly => assert_eq!(next.unwrap(), 0),
        }
    }
}

/// A stream gives the addresses of the kernel, as an independent peer sees them from its end: the
/// local address of the stream is the remote address of the peer, and the reverse. An accepted
/// stream of a wildcard listener gives its concrete local address. On IPv4 and IPv6, for an
/// accepted and a connected stream.
pub(in crate::driver) fn a_stream_gives_the_addresses_that_its_peer_sees(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    for (wildcard, loopback) in [("0.0.0.0:0", "127.0.0.1"), ("[::]:0", "::1")] {
        let mut listener = listen(&mut driver, wildcard);
        let peer = std::net::TcpStream::connect((loopback, listener.local_addr().port())).unwrap();
        let accept = driver.accept(&mut listener).unwrap();
        let (accepted, _) = drive(&mut driver, accept).unwrap().unwrap();
        assert_eq!(
            (
                driver.local_addr(&accepted).unwrap(),
                driver.peer_addr(&accepted).unwrap()
            ),
            (peer.peer_addr().unwrap(), peer.local_addr().unwrap())
        );

        let server = std::net::TcpListener::bind((loopback, 0)).unwrap();
        let connect = driver
            .connect(server.local_addr().unwrap(), TcpOptions::default())
            .unwrap();
        let connected = drive(&mut driver, connect).unwrap().unwrap();
        let (other, _) = server.accept().unwrap();
        assert_eq!(
            (
                driver.local_addr(&connected).unwrap(),
                driver.peer_addr(&connected).unwrap()
            ),
            (other.peer_addr().unwrap(), other.local_addr().unwrap())
        );
        for close in [driver.close(accepted).unwrap(), driver.close(connected).unwrap()] {
            drive(&mut driver, close).unwrap();
        }
        let close = driver.close_listener(listener).unwrap();
        drive(&mut driver, close).unwrap();
    }
}

/// A half-close of a UDP socket refuses before any submission, and the socket goes on: a datagram
/// goes and arrives after it.
pub(in crate::driver) fn a_half_close_of_a_udp_socket_refuses_and_changes_nothing(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let mut sender = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let mut receiver = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let wrong = driver
        .recv(&mut receiver, Backing::from(Vec::with_capacity(32)))
        .unwrap_err();
    assert_eq!(wrong.reason(), Reason::Unsupported);
    let refused = driver.shutdown_write(&mut sender).unwrap_err();
    assert_eq!(refused.reason(), Reason::Unsupported);
    let send = driver
        .send_to(
            &mut sender,
            Datagram::new(Lease::from(numbered(0, 100)), receiver.local_addr()),
        )
        .unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 1);
    let (received, bytes) = receive(&mut driver, &mut receiver, 200);
    assert_eq!((received.len, received.source), (100, sender.local_addr()));
    assert!(bytes == numbered(0, 100), "the receive gave other bytes");
}

/// A datagram larger than its buffer gives the bytes that fit and returns its buffer once.
pub(in crate::driver) fn an_oversized_datagram_gives_the_truncation_outcome(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let mut sender = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let mut receiver = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let send = driver
        .send_to(
            &mut sender,
            Datagram::new(Lease::from(numbered(0, 2000)), receiver.local_addr()),
        )
        .unwrap();
    drive(&mut driver, send).unwrap().0.unwrap();
    let log = Log::default();
    let receive = driver.recv_from(&mut receiver, recorded(&log, 1000)).unwrap();
    let (received, buffer) = drive(&mut driver, receive).unwrap();
    assert!(received.unwrap().truncated, "the receive did not report the truncation");
    assert!(taken(&log).is_empty(), "the receive released its buffer early");
    assert_eq!(buffer.bytes(), numbered(0, 1000));
    drop(buffer);
    assert_eq!(taken(&log), ["released"]);
}

/// A receive whose future drops after its datagram came leaves the datagram, its metadata, and its
/// truncation result to the next receive, which gives them before it submits, with one counted
/// copy. A close then releases a datagram that no receive took.
pub(in crate::driver) fn a_dropped_receive_leaves_its_datagram_metadata_and_truncation_to_the_next_receive(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let mut sender = udp(&mut driver, "[::1]:0", UdpOptions::default());
    let mut receiver = udp(&mut driver, "[::1]:0", METADATA);
    let to = receiver.local_addr();
    // The datagram waits in the socket, so the receive takes it in its first kernel entry.
    let datagram = Datagram {
        ecn: Some(Ecn::Ect0),
        ..Datagram::new(Lease::from(numbered(0, 150)), to)
    };
    let send = driver.send_to(&mut sender, datagram).unwrap();
    drive(&mut driver, send).unwrap().0.unwrap();
    let mut buffer = Vec::with_capacity(103);
    buffer.extend_from_slice(b"old");
    let receive = driver.recv_from(&mut receiver, Backing::from(buffer)).unwrap();
    let id = hold(&mut driver, &receive);
    assert_eq!(posted(&mut driver, id).unwrap(), 100);
    drop(receive);
    driver.turn().unwrap();

    let next = driver
        .recv_from(&mut receiver, Backing::from(Vec::with_capacity(200)))
        .unwrap();
    assert_eq!(driver.queue.unsubmitted(), 0, "the receive submitted");
    let (received, buffer) = drive(&mut driver, next).unwrap();
    let received = received.unwrap();
    assert!(buffer.bytes() == numbered(0, 100), "the kept bytes differ");
    assert_eq!(
        (received.len, received.truncated, received.source, received.metadata.ecn),
        (100, true, sender.local_addr(), Some(Ecn::Ect0))
    );
    assert_eq!(driver.copied(), 100);

    // Another datagram stays with the socket, and the close releases it.
    let send = driver
        .send_to(&mut sender, Datagram::new(Lease::from(b"kept".to_vec()), to))
        .unwrap();
    drive(&mut driver, send).unwrap().0.unwrap();
    let receive = driver
        .recv_from(&mut receiver, Backing::from(Vec::with_capacity(100)))
        .unwrap();
    let id = hold(&mut driver, &receive);
    assert_eq!(posted(&mut driver, id).unwrap(), 4);
    drop(receive);
    driver.turn().unwrap();
    let close = driver.close_udp(receiver).unwrap();
    drive(&mut driver, close).unwrap();
}

/// A batch of datagrams of different sizes goes in one kernel entry, one linked send for each, and
/// arrives as those datagrams, each with its own size. Its report counts them.
#[test]
#[cfg(linux_kernel)]
fn a_batch_of_datagrams_arrives_as_each_datagram_after_one_kernel_entry() {
    let mut driver = driver(Config::new());
    let mut sender = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let mut receiver = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let sizes = [100, 2000, 300];
    let mut batch = Datagrams::with_capacity(sizes.len());
    let mut at = 0;
    for size in sizes {
        batch.push(Datagram::new(Lease::from(numbered(at, size)), receiver.local_addr()));
        at += size;
    }
    let mut send = driver.send_batch(&mut sender, batch).unwrap();
    assert_eq!(
        driver.queue.unsubmitted(),
        3,
        "the batch did not push one entry for each datagram"
    );
    driver.turn().unwrap();
    let Poll::Ready(sent) = Pin::new(&mut send).poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("the batch needs more than one kernel entry");
    };
    assert_eq!(sent.unwrap().0.unwrap(), 3);
    let mut at = 0;
    for size in sizes {
        let (received, bytes) = receive(&mut driver, &mut receiver, 4000);
        assert_eq!(received.len, size);
        assert!(bytes == numbered(at, size), "a datagram arrived with other bytes");
        at += size;
    }
}

/// A datagram of a batch that the kernel refuses ends the batch: the report counts the datagrams
/// before it, and the datagrams after it do not go, so no rest becomes a new datagram. The
/// receiver gets exactly the counted datagrams.
pub(in crate::driver) fn a_refused_datagram_ends_its_batch_and_the_report_counts_the_datagrams_before_it(
    backend: Backend,
) {
    let mut driver = suite::driver(Config::new(), backend);
    let mut sender = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let mut receiver = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let mut batch = Datagrams::with_capacity(3);
    // A UDP datagram over IPv4 holds at most 65507 bytes, so the second one is refused.
    for (start, size) in [(0, 100), (100, 70_000), (70_100, 300)] {
        batch.push(Datagram::new(Lease::from(numbered(start, size)), receiver.local_addr()));
    }
    let send = driver.send_batch(&mut sender, batch).unwrap();
    let (sent, mut rest) = drive(&mut driver, send).unwrap();
    assert_eq!(sent.unwrap(), 1);
    rest.advance(1);
    assert_eq!(rest.len(), 2);

    let (received, bytes) = receive(&mut driver, &mut receiver, 4000);
    assert!(
        received.len == 100 && bytes == numbered(0, 100),
        "the first datagram differs"
    );
    let receive = driver
        .recv_from(&mut receiver, Backing::from(Vec::with_capacity(4000)))
        .unwrap();
    driver.turn().unwrap();
    receive.cancel();
    let (more, _) = drive(&mut driver, receive).unwrap();
    assert_eq!(
        more.unwrap_err().raw_os_error(),
        Some(ECANCELED),
        "another datagram arrived"
    );
}

/// Matching slot numbers do not let one driver use another driver's socket.
/// Only the owner can report a missing buffer pool.
pub(in crate::driver) fn a_resource_of_another_driver_refuses_and_each_driver_keeps_its_own() {
    let mut first = driver(Config::new().submissions(8));
    let mut second = driver(Config::new().submissions(8));
    let mut theirs = listen(&mut first, "127.0.0.1:0");
    let mut ours = listen(&mut second, "127.0.0.1:0");

    assert_eq!(second.accept(&mut theirs).unwrap_err().reason(), Reason::Resource);
    second.options(&theirs).unwrap_err();

    let _peer = std::net::TcpStream::connect(theirs.local_addr()).unwrap();
    let accept = first.accept(&mut theirs).unwrap();
    let (mut stream, _) = drive(&mut first, accept).unwrap().unwrap();
    let mut socket = udp(&mut first, "127.0.0.1:0", UdpOptions::default());
    for (driver, reason) in [(&mut second, Reason::Resource), (&mut first, Reason::Buffers)] {
        assert_eq!(driver.recv_selected(&mut stream).unwrap_err().reason(), reason);
        assert_eq!(driver.recv_selected_from(&mut socket).unwrap_err().reason(), reason);
        let refused = driver.recv_batch(&mut socket, Arrivals::with_capacity(9)).unwrap_err();
        assert_eq!(refused.reason(), reason);
    }

    for (driver, listener) in [(&mut first, &mut theirs), (&mut second, &mut ours)] {
        let _peer = std::net::TcpStream::connect(listener.local_addr()).unwrap();
        let accept = driver.accept(listener).unwrap();
        drive(driver, accept).unwrap().unwrap();
    }
}

/// Only the owner can refuse an oversized batch for lack of queue space.
/// Both refusals return the batch and leave the socket ready to send.
pub(in crate::driver) fn a_batch_larger_than_the_submission_queue_refuses_and_gives_its_datagrams_back() {
    let mut other = driver(Config::new().submissions(8));
    let mut driver = driver(Config::new().submissions(8));
    let mut sender = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let mut receiver = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let mut batch = Datagrams::with_capacity(9);
    for start in 0..9 {
        batch.push(Datagram::new(
            Lease::from(numbered(start * 10, 10)),
            receiver.local_addr(),
        ));
    }
    for (home, reason) in [(&mut other, Reason::Resource), (&mut driver, Reason::Queue)] {
        let refused = home.send_batch(&mut sender, batch).unwrap_err();
        assert_eq!(refused.reason(), reason);
        batch = refused.into_inner();
    }
    assert_eq!(batch.len(), 9);
    let send = driver
        .send_to(
            &mut sender,
            Datagram::new(Lease::from(numbered(0, 100)), receiver.local_addr()),
        )
        .unwrap();
    assert_eq!(drive(&mut driver, send).unwrap().0.unwrap(), 1);
    let (received, bytes) = receive(&mut driver, &mut receiver, 200);
    assert!(
        received.len == 100 && bytes == numbered(0, 100),
        "the datagram after the refusal differs"
    );
}

/// A batch receive takes the datagrams that wait in one kernel entry, each into a buffer that the
/// kernel selects, with its own metadata. Its report counts them. A multishot receive gives the
/// same batch.
pub(in crate::driver) fn a_batch_receive_returns_several_datagrams_each_with_its_metadata(backend: Backend) {
    let budget = Budget::new(NonZeroU64::new(4096).unwrap());
    let slot = Layout::from_size_align(256, 64).unwrap();
    for shot in [Shot::Single, Shot::Multi] {
        let mut driver = suite::driver(Config::new().datagram_receives(shot), backend);
        driver
            .provide(LocalPool::new(&budget, NonZeroU32::new(4).unwrap(), slot).unwrap())
            .unwrap();
        let mut sender = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
        let mut receiver = udp(&mut driver, "127.0.0.1:0", METADATA);
        // Windows refuses to send the CE codepoint (`WSAEINVAL`).
        #[cfg(unix)]
        let codepoints = [Ecn::Ect0, Ecn::Ect1, Ecn::Ce];
        #[cfg(target_os = "windows")]
        let codepoints = [Ecn::Ect0, Ecn::Ect1, Ecn::Ect0];
        for (index, ecn) in codepoints.into_iter().enumerate() {
            let datagram = Datagram {
                ecn: Some(ecn),
                ..Datagram::new(Lease::from(numbered(index, 10)), receiver.local_addr())
            };
            let send = driver.send_to(&mut sender, datagram).unwrap();
            drive(&mut driver, send).unwrap().0.unwrap();
        }
        #[cfg(target_vendor = "apple")]
        wait_datagrams(&mut driver, &mut receiver, 3);
        let receive = driver.recv_batch(&mut receiver, Arrivals::with_capacity(4)).unwrap();
        let (count, arrivals) = drive(&mut driver, receive).unwrap();
        assert_eq!(count.unwrap(), 3);
        // A refusal gives the datagrams of the batch back: here a queue with fewer entries than the
        // batch refuses it.
        let mut small = suite::driver(Config::new().submissions(2), backend);
        small
            .provide(LocalPool::new(&budget, NonZeroU32::MIN, slot).unwrap())
            .unwrap();
        let mut other = udp(&mut small, "127.0.0.1:0", UdpOptions::default());
        let Err(refused) = small.recv_batch(&mut other, arrivals) else {
            panic!("a batch above the entries of the queue refuses");
        };
        assert_eq!(refused.reason(), Reason::Queue);
        let mut arrivals = refused.into_inner();
        assert_eq!(arrivals.len(), 3, "the refusal gives each datagram of the batch back");
        for (index, (buffer, received)) in arrivals.drain().enumerate() {
            assert!(
                buffer.bytes() == numbered(index, 10),
                "a datagram arrived with other bytes"
            );
            assert_eq!(received.metadata.ecn, Some(codepoints[index]));
            assert_eq!(received.source, sender.local_addr());
        }
    }
}

/// Waits until `count` datagrams wait in `socket` (`SO_NUMRCVPKT` of `sys/socket.h`), for at most
/// 5 seconds. The loopback of macOS can deliver a datagram after its send returns, so a case whose
/// receive takes only the datagrams that wait first waits for them here.
#[cfg(target_vendor = "apple")]
fn wait_datagrams(driver: &mut Driver, socket: &mut UdpSocket, count: core::ffi::c_int) {
    const SO_NUMRCVPKT: core::ffi::c_int = 0x1112;
    let read: &mut super::ReadHalf = socket.as_mut();
    let owned = driver.resources.get(read.resource).expect("the driver owns the socket");
    let fd = super::borrow(owned.fd.as_ref().expect("the slot holds the socket"));
    let start = Instant::now();
    loop {
        let waiting: core::ffi::c_int =
            rssocket::option::get(fd, rssocket::sys::SOL_SOCKET, SO_NUMRCVPKT).expect("the socket gives its count");
        if waiting >= count {
            return;
        }
        assert!(start.elapsed().as_secs() < 5, "the datagrams did not arrive");
        thread::sleep(core::time::Duration::from_millis(1));
    }
}

/// A second drop must not replace the rest of an abandoned batch with its first datagram.
#[test]
fn dropped_udp_receives_restore_the_batch_prefix_in_order() {
    let mut driver = driver(Config::new());
    let pool = LocalPool::new(
        &pool_budget(),
        NonZeroU32::new(3).unwrap(),
        Layout::from_size_align(64, 64).unwrap(),
    )
    .unwrap();
    driver.provide(pool).unwrap();
    let mut socket = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let peer = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    for byte in 1..=3 {
        peer.send_to(&[byte], socket.local_addr()).unwrap();
    }
    #[cfg(target_vendor = "apple")]
    wait_datagrams(&mut driver, &mut socket, 3);
    let first = driver.recv_batch(&mut socket, Arrivals::with_capacity(3)).unwrap();
    turn_until(&mut driver, "the first batch", |driver| {
        !driver.table.runs(first.id().op)
    });
    drop(first);
    driver.turn().unwrap();
    drop(driver.recv_selected_from(&mut socket).unwrap());
    driver.turn().unwrap();
    drop(driver.recv_batch(&mut socket, Arrivals::with_capacity(2)).unwrap());
    driver.turn().unwrap();
    let next = driver.recv_batch(&mut socket, Arrivals::with_capacity(3)).unwrap();
    let (count, arrivals) = drive(&mut driver, next).unwrap();
    assert_eq!(count.unwrap(), 3);
    for (byte, (buffer, facts)) in (1..=3).zip(arrivals.datagrams()) {
        assert_eq!(
            (buffer.bytes(), facts.source),
            (&[byte][..], peer.local_addr().unwrap())
        );
    }
}

/// A QUIC task keeps a receive pending while it sends. The only slot must reach the
/// application at its original address, even after exhaustion and a return on another thread. The budget
/// has no room, so it pays for no other buffer.
#[cfg(movable_io)]
#[test]
fn selected_udp_polls_return_the_worker_slot_and_the_datagram_facts() {
    use core::future::poll_fn;

    use crate::runtime::{ReceiveBuffers, Runtime};

    let slot = Layout::from_size_align(65536 + 192, 64).unwrap();
    let budget = Budget::new(NonZeroU64::new(1 << 30).unwrap());
    let runtime = Runtime::builder()
        .movable_workers(1)
        .receive_buffers(ReceiveBuffers::new(NonZeroU32::MIN, slot))
        .driver(Config::new().datagram_receives(Shot::Multi))
        .budget(budget.clone())
        .build()
        .unwrap();
    let options = UdpOptions {
        metadata: true,
        gro: cfg!(linux_kernel),
        ..UdpOptions::default()
    };
    let address = "127.0.0.1:0".parse().unwrap();
    // Both task types run the same exchange.
    macro_rules! exchange {
        ($mode:ident) => {{
            let mut socket = crate::$mode::UdpSocket::bind(address, options).unwrap().await.unwrap().unwrap();
            let own = socket.local_addr();
            let first = poll_fn(|cx| Poll::Ready(socket.poll_recv_selected_from(cx))).await;
            assert!(first.is_pending());
            let rest = budget.reserve(budget.available()).unwrap();
            let (mut held, mut slot) = (None, None);
            for tag in [7, 9] {
                let bytes = alloc::vec![tag; if cfg!(linux_kernel) { 48_000 } else { 1200 }];
                let datagram = Datagram {
                    segment_size: cfg!(linux_kernel).then_some(1200),
                    ecn: Some(Ecn::Ect0),
                    ..Datagram::new(Lease::from(bytes.clone()), own)
                };
                socket.send_to(datagram).unwrap().await.unwrap().0.unwrap();
                if let Some(last) = held.take() {
                    let pending = poll_fn(|cx| Poll::Ready(socket.poll_recv_selected_from(cx))).await;
                    assert!(pending.is_pending(), "the only slot still has an owner");
                    thread::spawn(move || drop(last)).join().unwrap();
                }
                let (facts, buffer) = poll_fn(|cx| socket.poll_recv_selected_from(cx)).await.unwrap().unwrap();
                let at = buffer.as_ptr().addr();
                assert_eq!(at, *slot.get_or_insert(at), "the worker slot must reach the caller");
                assert_eq!(facts.source, own);
                assert_eq!(facts.metadata.destination, Some(own.into()));
                assert_eq!(facts.metadata.ecn, Some(Ecn::Ect0));
                assert_eq!(facts.metadata.segment_size, cfg!(linux_kernel).then_some(1200));
                assert_eq!((facts.len, facts.truncated), (bytes.len(), false));
                assert_eq!(buffer.bytes(), bytes);
                held = Some(buffer);
            }
            drop((held, rest));
            let pending = poll_fn(|cx| Poll::Ready(socket.poll_recv_selected_from(cx))).await;
            assert!(pending.is_pending());
            let mut spare = Some(Backing::from(Vec::with_capacity(16)));
            let pending = poll_fn(|cx| Poll::Ready(socket.poll_recv_from(cx, &mut spare))).await;
            assert!(pending.is_pending());
            let last = Datagram::new(Lease::from(b"last".to_vec()), own);
            socket.send_to(last).unwrap().await.unwrap().0.unwrap();
            let (facts, buffer) = poll_fn(|cx| socket.poll_recv_from(cx, &mut spare)).await.unwrap();
            assert_eq!((facts.unwrap().len, buffer.bytes()), (4, &b"last"[..]));
            assert_eq!(buffer.capacity(), 16, "a different receive must take the caller's buffer");
            socket.close().unwrap().await.unwrap();
        }};
    }
    runtime.block_on(async { exchange!(local) }).unwrap();
    let task = runtime
        .handle()
        .unwrap()
        .spawn_movable(async move { exchange!(movable) })
        .unwrap();
    assert!(matches!(task.join_blocking(), Ok(())));
}

/// A dropped receive leaves each datagram in order. An empty datagram can end the kernel
/// submission. The next selected receive must still get a new datagram.
#[cfg(linux_kernel)]
#[test]
fn multishot_udp_preserves_each_source_and_extent_after_drop() {
    let mut driver = driver(
        Config::new()
            .backend(super::Backend::IoUring)
            .datagram_receives(Shot::Multi),
    );
    assert_eq!(driver.report().datagram_receives(), Shot::Multi);
    let slot = Layout::from_size_align(192 + 64, 64).unwrap();
    driver
        .provide(LocalPool::new(&pool_budget(), NonZeroU32::new(4).unwrap(), slot).unwrap())
        .unwrap();
    for address in ["127.0.0.1:0", "[::1]:0"] {
        let mut socket = udp(&mut driver, address, UdpOptions::default());
        let peer = std::net::UdpSocket::bind(address).unwrap();
        let other = std::net::UdpSocket::bind(address).unwrap();
        let local = socket.local_addr();
        // The ring holds a slot for each of the three datagrams that come at one time.
        driver.selected.as_mut().unwrap().deepen(3);
        let pending = driver.recv_selected_from(&mut socket).unwrap();
        driver.turn().unwrap();
        peer.send_to(b"first", local).unwrap();
        other.send_to(&[9; 65], local).unwrap();
        peer.send_to(b"", local).unwrap();
        // All three must reach selected slots before the caller can switch to a larger buffer.
        let bound = Bound::new();
        let mut completed = 0;
        while completed < 3 {
            let turn = driver.turn().unwrap();
            completed += turn.completed();
            if completed < 3 && !turn.more() {
                bound.wait(&mut driver, || "three multishot datagrams".to_owned());
            }
        }
        drop(pending);
        driver.turn().unwrap();
        let selected = driver.recv_selected_from(&mut socket).unwrap();
        let (facts, buffer) = drive(&mut driver, selected)
            .unwrap()
            .expect("read the source from the name length");
        assert_eq!(
            (facts.source, buffer.bytes()),
            (peer.local_addr().unwrap(), &b"first"[..])
        );
        drop(buffer);
        let (facts, bytes) = receive(&mut driver, &mut socket, 128);
        assert_eq!(
            (facts.source, facts.len, facts.truncated),
            (other.local_addr().unwrap(), 64, true)
        );
        assert_eq!(bytes, [9; 64]);
        let batch = driver.recv_batch(&mut socket, Arrivals::with_capacity(1)).unwrap();
        let (count, arrivals) = drive(&mut driver, batch).unwrap();
        assert_eq!(count.unwrap(), 1);
        let (empty, facts) = &arrivals.datagrams()[0];
        assert_eq!(
            (facts.source, facts.len, facts.truncated),
            (peer.local_addr().unwrap(), 0, false)
        );
        assert!(empty.bytes().is_empty());
        let next = driver.recv_selected_from(&mut socket).unwrap();
        other.send_to(b"next", local).unwrap();
        let (facts, buffer) = drive(&mut driver, next).unwrap().unwrap();
        assert_eq!(
            (facts.source, buffer.bytes()),
            (other.local_addr().unwrap(), &b"next"[..])
        );
        let close = driver.close_udp(socket).unwrap();
        drive(&mut driver, close).unwrap();
    }
}

/// A truncated datagram fills the only slot. After drop, the next datagram uses the same slot
/// and has its own length and truncation flag.
pub(in crate::driver) fn a_selected_datagram_arrives_in_the_slot_of_the_pool_which_returns_at_its_drop(
    backend: Backend,
) {
    let budget = pool_budget();
    let mut pool = LocalPool::new(&budget, NonZeroU32::MIN, Layout::from_size_align(64, 64).unwrap()).unwrap();
    // So the budget pays for no other buffer.
    let _rest = budget.reserve(budget.available()).unwrap();
    let slot = pool.acquire().unwrap().as_ptr();
    let mut driver = suite::driver(Config::new(), backend);
    driver.provide(pool).unwrap();
    let mut sender = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let mut receiver = udp(&mut driver, "127.0.0.1:0", UdpOptions::default());
    let to = receiver.local_addr();
    let mut held = None;
    for (bytes, len, truncated) in [(&[7; 65][..], 64, true), (b"second", 6, false)] {
        let mut receive = driver.recv_selected_from(&mut receiver).unwrap();
        // The turn submits the receive, which finds no datagram and waits for it.
        driver.turn().unwrap();
        let send = driver
            .send_to(&mut sender, Datagram::new(Lease::from(bytes.to_vec()), to))
            .unwrap();
        drive(&mut driver, send).unwrap().0.unwrap();
        if let Some(previous) = held.take() {
            waits_for_a_buffer(&mut driver, &mut receive);
            drop(previous);
        }
        let (received, buffer) = drive(&mut driver, receive).unwrap().unwrap();
        assert_eq!(
            (received.len, received.truncated, received.source),
            (len, truncated, sender.local_addr())
        );
        assert_eq!((buffer.bytes(), buffer.as_ptr()), (&bytes[..len], slot));
        held = Some(buffer);
    }
}

/// A strict requirement refuses before a driver exists: a kernel with no such feature gives
/// `Error::Unsupported` with that feature. A kernel with it gives a driver whose report states the
/// requirement. The test prints the report of the kernel.
#[test]
#[cfg(linux_kernel)]
fn a_strict_requirement_refuses_before_the_driver_is_ready() {
    let report = driver(Config::new()).report();
    std::println!("capability report: {report:#?}");
    let truncate = Features::NONE.with(Feature::Truncate);
    match Driver::new(Config::new().require(Feature::Truncate)) {
        Ok(strict) => {
            assert!(report.probed().contains(Feature::Truncate));
            assert_eq!(strict.report().required(), truncate);
        }
        Err(Error::Unsupported(missing)) => {
            assert!(!report.probed().contains(Feature::Truncate));
            assert_eq!(missing, truncate);
        }
        Err(error) => panic!("the driver did not start: {error}"),
    }
}

/// On Windows, the report gives the route of each file call on each backend, as the IoRing row of
/// the design states: IoRing runs the reads, the writes, and the syncs of a file on its ring, and a
/// hole punch and the sync of a directory on the blocking service, and IOCP runs the reads, the
/// writes, and the hole punches on the port. Where the probe refuses the ring, a strict IoRing driver refuses before it exists, and
/// the permissive driver runs IOCP and gives the `HRESULT` of the refusal. The test prints the
/// report.
#[test]
#[cfg(target_os = "windows")]
fn each_windows_backend_reports_the_route_of_each_file_call() {
    use super::{Backend, Call, Error, Report, Route};
    use Route::{BlockingService as Service, Port, Ring};

    let routes = |report: Report| {
        [
            Call::FileData,
            Call::PunchHole,
            Call::SyncFile,
            Call::SyncDirectory,
            Call::File,
            Call::SetFileLen,
        ]
        .map(|call| report.route(call))
    };
    let permissive = driver(Config::new()).report();
    std::println!("capability report: {permissive:#?}");
    let iocp = driver(Config::new().backend(Backend::Iocp)).report();
    assert_eq!(
        (iocp.requested(), iocp.backend(), iocp.fallback()),
        (Some(Backend::Iocp), Backend::Iocp, None)
    );
    assert_eq!(routes(iocp), [Port, Port, Service, Service, Service, Service]);
    match Driver::new(Config::new().backend(Backend::IoRing)) {
        Ok(strict) => {
            let report = strict.report();
            assert_eq!(
                (report.requested(), report.backend(), report.fallback()),
                (Some(Backend::IoRing), Backend::IoRing, None)
            );
            assert_eq!(routes(report), [Ring, Service, Ring, Service, Service, Service]);
            assert_eq!((permissive.backend(), permissive.fallback()), (Backend::IoRing, None));
        }
        Err(Error::Refused(error)) => {
            assert_eq!(
                (permissive.backend(), permissive.fallback()),
                (Backend::Iocp, error.raw_os_error())
            );
            assert_eq!(routes(permissive), routes(iocp));
        }
        Err(error) => panic!("the driver did not start: {error}"),
    }
}

/// A new driver registers no file and no buffer, and it starts no submission poller: the view of
/// the kernel of its ring (`/proc/self/fdinfo`) shows none.
#[test]
#[cfg(linux_kernel)]
fn a_new_driver_registers_no_file_or_buffer_and_starts_no_poller() {
    let mut driver = driver(Config::new());
    let ring = driver.queue.ring().expect("the test driver runs io_uring").fd();
    let info = std::fs::read_to_string(alloc::format!("/proc/self/fdinfo/{ring}")).unwrap();
    let field = |name: &str| info.lines().find_map(|line| line.strip_prefix(name)).map(str::trim);
    assert_eq!(
        (field("UserFiles:"), field("UserBufs:"), field("SqThread:")),
        (Some("0"), Some("0"), Some("-1")),
        "{info}"
    );
}

/// Each refusal of the allocator in the start of a driver and in `provide` gives `OutOfMemory`,
/// and keeps no memory. A driver whose allocation aborts the process fails.
#[test]
fn a_driver_that_the_allocator_refuses_keeps_no_memory() {
    use crate::table::tests::allocations::{each_refusal, held};

    let refusals = each_refusal(|| Driver::new(Config::new()).map(drop));
    assert!(!refusals.is_empty());
    for (error, held) in refusals {
        let super::Error::System(error) = error else {
            panic!("a refusal of the allocator gives `Error::System`, not {error:?}");
        };
        assert_eq!((error.kind(), held), (ErrorKind::OutOfMemory, 0));
    }

    let mut driver = Driver::new(Config::new()).unwrap();
    let budget = pool_budget();
    let slot = Layout::from_size_align(64, 64).unwrap();
    // The bytes and the units of one pool.
    let (bytes, units) = (held(), budget.available());
    let probe = LocalPool::new(&budget, NonZeroU32::MIN, slot).unwrap();
    let (bytes, units) = (held() - bytes, units - budget.available());
    drop(probe);
    // A pool for each run, made before the allocator refuses.
    let mut pools: Vec<_> = (0..16)
        .map(|_| LocalPool::new(&budget, NonZeroU32::MIN, slot).unwrap())
        .collect();
    let refusals = each_refusal(|| {
        let available = budget.available();
        driver
            .provide(pools.pop().unwrap())
            .map_err(|error| (error, budget.available() - available))
    });
    assert!(!refusals.is_empty());
    // A refused `provide` drops the pool that it took: it frees each byte and each unit of the
    // pool, and keeps nothing else.
    for ((error, refunded), held) in refusals {
        assert_eq!(error.kind(), ErrorKind::OutOfMemory);
        assert_eq!((held, refunded), (-bytes, units));
    }
    driver.teardown().unwrap();
}

/// The clock of the deadlines of a case. It pauses while the system is suspended, as the wait of
/// the kernel does.
fn deadline_clock() -> crate::clock::NativeClock {
    crate::clock::NativeClock::new(crate::time::Suspend::Pauses).expect("the test host has a monotonic clock")
}

/// The deadline `time` after now on `clock`.
fn deadline_after(clock: crate::clock::NativeClock, time: core::time::Duration) -> crate::time::Deadline {
    crate::time::Deadline::at(clock.now().checked_add(time).expect("the deadline is in the domain"))
}

/// A deadline that no case reaches: a wait that ends there fails its test at the time limit.
const NEVER: core::time::Duration = core::time::Duration::from_secs(600);

/// A timed wait with no work ends at its deadline, never before it, on each clock: a ring
/// wait returns after one entry, so an absolute timeout in the wrong unit ends it early. The case
/// prints the lateness of 500 waits of 2 to 2.9 ms on each clock, the evidence of the bound on a
/// quiet host. A timer on the wrong clock needs a suspend to show: the clocks differ only by the
/// time of each suspend.
pub(in crate::driver) fn a_timed_wait_with_no_work_ends_at_its_deadline_on_its_clock(backend: Backend) {
    use core::time::Duration;

    let mut driver = suite::driver(Config::new(), backend);
    driver.turn().unwrap();
    for suspend in [crate::time::Suspend::Pauses, crate::time::Suspend::Advances] {
        let clock = crate::clock::NativeClock::new(suspend).expect("the test host has each native clock");
        let mut late: Vec<Duration> = (0..500_u32)
            .map(|wait| {
                let deadline = deadline_after(clock, Duration::from_micros(2_000 + u64::from(wait % 10) * 100));
                driver.wait_until(deadline, clock).unwrap();
                clock
                    .now()
                    .duration_since(deadline.instant())
                    .unwrap_or_else(|_| panic!("a wait on {suspend:?} ended before its deadline"))
            })
            .collect();
        late.sort_unstable();
        std::println!(
            "{backend:?} {suspend:?} (probed {:?}): late p50 {:?}, p99 {:?}, max {:?}",
            driver.report().probed(),
            late[late.len() / 2],
            late[late.len() * 99 / 100],
            late[late.len() - 1]
        );
    }
}

/// A deadline that passed gives no block, also with no work that could end a wait. A
/// deadline of another clock refuses, and does not wait.
pub(in crate::driver) fn a_timed_wait_whose_deadline_passed_does_not_block(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let clock = deadline_clock();
    let passed = crate::time::Deadline::at(clock.now());
    driver.turn().unwrap();
    driver.wait_until(passed, clock).unwrap();

    let other = crate::time::ClockDomain::new(clock.domain().id() ^ 1, crate::time::Suspend::Pauses);
    let foreign = crate::time::Deadline::at(crate::time::Instant::new(other, u64::MAX));
    let refused = driver.wait_until(foreign, clock).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidInput);
}

/// A completion ends a timed wait before its deadline. The receive waits in the kernel
/// when the peer sends.
pub(in crate::driver) fn a_completion_ends_a_timed_wait_before_its_deadline(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let (mut stream, mut peer) = connected(&mut driver, "127.0.0.1:0");
    let clock = deadline_clock();
    let never = deadline_after(clock, NEVER);
    let mut receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(8))).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    driver.turn().unwrap();
    let sender = thread::spawn(move || {
        peer.write_all(b"now").unwrap();
        peer
    });
    let (count, bytes) = loop {
        let more = driver.turn().unwrap().more();
        if let Poll::Ready(output) = Pin::new(&mut receive).poll(&mut cx) {
            break output.unwrap();
        }
        if !more {
            driver.wait_until(never, clock).unwrap();
        }
    };
    assert_eq!((count.unwrap(), bytes.bytes()), (3, &b"now"[..]));
    assert!(!never.is_reached(clock.now()).unwrap());
    drop(sender.join().unwrap());
}

/// A wake from another thread ends a timed wait before its deadline, also when the wake
/// comes before the wait.
pub(in crate::driver) fn a_wake_ends_a_timed_wait_before_its_deadline(backend: Backend) {
    let mut driver = suite::driver(Config::new(), backend);
    let clock = deadline_clock();
    let never = deadline_after(clock, NEVER);
    let handle = driver.wake_handle();
    driver.turn().unwrap();
    // No turn takes the wake before the wait.
    let waker = thread::spawn(move || handle.wake());
    driver.wait_until(never, clock).unwrap();
    assert!(!never.is_reached(clock.now()).unwrap());
    waker.join().unwrap();
}

/// Handled signals that come faster than the time of a wait do not keep the loop past its
/// deadline. Each signal ends the wait in the kernel, and the next wait takes only the time that
/// is left. A wait that takes its whole time again at each signal ends only after the last signal.
#[cfg(unix)]
pub(in crate::driver) fn signals_do_not_delay_the_deadline_of_a_timed_wait(backend: Backend) {
    use core::ffi::c_int;
    use core::sync::atomic::AtomicU32;
    use core::time::Duration;
    use std::os::unix::thread::{JoinHandleExt as _, RawPthread};
    use std::sync::mpsc;

    /// `SIGUSR1` (`asm-generic/signal.h` of Linux, `sys/signal.h` of macOS).
    #[cfg(linux_kernel)]
    const SIGUSR1: c_int = 10;
    #[cfg(target_vendor = "apple")]
    const SIGUSR1: c_int = 30;
    /// The time from the first wait to the deadline: many intervals of the signals.
    const TIMEOUT: Duration = Duration::from_millis(100);
    const LATE: Duration = Duration::from_secs(1);
    static HANDLED: AtomicU32 = AtomicU32::new(0);
    extern "C" fn handle(_signal: c_int) {
        HANDLED.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
    }
    #[expect(unsafe_code, reason = "the C library of each Unix target gives these functions")]
    unsafe extern "C" {
        /// `sighandler_t signal(int sig, sighandler_t handler)`. `SIG_ERR` is `-1`.
        fn signal(sig: c_int, handler: extern "C" fn(c_int)) -> isize;
        /// `int pthread_kill(pthread_t thread, int sig)`.
        fn pthread_kill(thread: RawPthread, sig: c_int) -> c_int;
    }

    // SAFETY: the handler only adds to an atomic counter, which is async-signal-safe.
    #[expect(unsafe_code, reason = "the handler is async-signal-safe")]
    let installed = unsafe { signal(SIGUSR1, handle) };
    assert_ne!(installed, -1);
    let (ready, started) = mpsc::channel();
    let waiter = thread::spawn(move || {
        let mut driver = suite::driver(Config::new(), backend);
        let clock = deadline_clock();
        let deadline = deadline_after(clock, TIMEOUT);
        ready.send(()).unwrap();
        while !deadline.is_reached(clock.now()).unwrap() {
            driver.turn().unwrap();
            driver.wait_until(deadline, clock).unwrap();
        }
        clock.now().duration_since(deadline.instant()).unwrap()
    });
    started.recv().unwrap();
    let start = Instant::now();
    while !waiter.is_finished() && start.elapsed() < TIMEOUT + 2 * LATE {
        // SAFETY: the thread is not joined, so its handle is valid.
        #[expect(unsafe_code, reason = "the handle names a thread that is not joined")]
        unsafe {
            pthread_kill(waiter.as_pthread_t(), SIGUSR1);
        }
        thread::sleep(Duration::from_millis(1));
    }
    let late = waiter.join().unwrap();
    assert_ne!(
        HANDLED.load(core::sync::atomic::Ordering::Relaxed),
        0,
        "the signals reach the waiting thread"
    );
    assert!(late < LATE, "{late:?}");
}
