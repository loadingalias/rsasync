use alloc::vec::Vec;
use core::alloc::Layout;
use core::future::Future as _;
#[cfg(linux_kernel)]
use core::mem;
use core::num::{NonZeroU32, NonZeroU64};
use core::pin::Pin;
#[cfg(linux_kernel)]
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::fs;
use std::io;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};

use super::super::suite::{self, Backend};
#[cfg(linux_kernel)]
use super::super::tests::driver;
use super::super::tests::held;
use super::super::tests::{Log, drive, hold, note, numbered, posted, recorded, taken};
use super::super::{Call, Config, Delivery, Driver, Reason, Route};
use super::{Buffers, Cache, File, Incomplete, Length, OpenOptions, SyncMode, WriteMode};
use crate::blocking::{self, Service};
use crate::buffer::{Backing, Buffer as _, Lease, Pool, WriteLoan};
use crate::capacity::Budget;
use crate::driver::Regions;
#[cfg(linux_kernel)]
use crate::driver::{Device, FileWait, Polling};
use volume::{FileSystem, Volume};

mod volume;

std::thread_local! {
    /// The mount point of the volume on which a test of the file-system table runs its cases, or
    /// none for the directory of the test binary.
    static VOLUME: core::cell::RefCell<Option<PathBuf>> = const { core::cell::RefCell::new(None) };
}

/// A new empty directory for one test: on the volume of a test of the file-system table, and else
/// next to the test binary, so on the file system of the build and not on a `tmpfs`. Its drop
/// removes it.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let mut path = VOLUME.with_borrow(Clone::clone).unwrap_or_else(|| {
            let mut path = std::env::current_exe().expect("the test knows its binary");
            path.pop();
            path
        });
        path.push(alloc::format!("rsasync-file-{name}-{}", std::process::id()));
        drop(fs::remove_dir_all(&path));
        fs::create_dir_all(&path).expect("the test makes its directory");
        Self(path)
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        drop(fs::remove_dir_all(&self.0));
    }
}

/// Opens `path` on the driver with `options`.
fn open(driver: &mut Driver, path: &Path, options: OpenOptions) -> File {
    let open = driver.open_file(path, options).expect("the test driver has room");
    drive(driver, open)
        .expect("the driver runs")
        .expect("the test file opens")
}

/// Read and write, and made when it does not exist.
fn writable() -> OpenOptions {
    OpenOptions::new().write(true).create(true)
}

/// A backing with `bytes` as its initialized bytes and `capacity` bytes in all.
fn filled(bytes: &[u8], capacity: usize) -> Backing {
    let mut loan = WriteLoan::new(Backing::from(Vec::with_capacity(capacity)));
    assert_eq!(loan.fill_from(bytes), bytes.len());
    loan.into_inner()
}

fn write(driver: &mut Driver, file: &File, bytes: &[u8], offset: u64) {
    let write = driver
        .write_at(file, Lease::from(bytes.to_vec()), offset, WriteMode::Plain)
        .expect("the test driver has room");
    let written = drive(driver, write).expect("the driver runs").0;
    assert_eq!(written.expect("the write works"), bytes.len());
}

fn file_len(driver: &mut Driver, file: &File) -> u64 {
    let len = driver.file_len(file).expect("the test driver has room");
    drive(driver, len).expect("the driver runs").expect("the statx works")
}

fn sync(driver: &mut Driver, file: &File) {
    let sync = driver.sync(file, SyncMode::All).expect("the test driver has room");
    drive(driver, sync).expect("the driver runs").expect("the sync works");
}

/// The bytes that the file system allocated for the file at `path`: `st_blocks`, which counts
/// 512-byte units.
#[cfg(unix)]
fn allocated(path: &Path) -> u64 {
    fs::metadata(path).expect("the test file exists").blocks() * 512
}

/// The bytes that the file system allocated for the file at `path`: the `AllocationSize` of
/// `FILE_STANDARD_INFO`, which counts the clusters of a sparse file that hold data.
#[cfg(target_os = "windows")]
#[expect(unsafe_code, reason = "the call writes one structure of the test")]
fn allocated(path: &Path) -> u64 {
    use std::os::windows::io::AsRawHandle as _;

    use super::super::iocp::sys;

    let file = fs::File::open(path).expect("the test file exists");
    let mut info = sys::FileStandardInfo::default();
    let len = u32::try_from(size_of::<sys::FileStandardInfo>()).unwrap();
    // SAFETY: `info` holds `len` bytes, and the call writes at most that many.
    let read = unsafe {
        sys::GetFileInformationByHandleEx(
            file.as_raw_handle(),
            sys::FILE_STANDARD_INFO,
            core::ptr::from_mut(&mut info).cast(),
            len,
        )
    };
    assert_ne!(read, 0, "{}", io::Error::last_os_error());
    u64::try_from(info.allocation).unwrap()
}

/// Give the table and the ordinary descriptor different files. File data uses the table.
/// A path operation and an open whose registration failed must use their ordinary descriptors.
#[cfg(linux_kernel)]
#[test]
fn file_data_uses_its_registered_slot_and_a_refused_registration_keeps_the_descriptor() {
    use std::os::fd::AsRawFd as _;

    use crate::driver::Files;

    let scratch = Scratch::new("registered");
    let path = scratch.join("plain");
    let registered = scratch.join("registered");
    let mut driver = driver(Config::new().files(Files::Registered).delivery(Delivery::Controlled));
    assert_eq!(driver.report().files(), super::super::tests::registered_files());
    if driver.report().files() == Files::Registered {
        let file = open(&mut driver, &path, writable());
        let ring = driver.queue.ring().unwrap().fd();
        let other = fs::File::create_new(&registered).unwrap();
        crate::uring::update_file(ring, file.resource.index(), other.as_raw_fd()).unwrap();
        drop(other);
        write(&mut driver, &file, b"slot", 0);
        assert_eq!(fs::read(&registered).unwrap(), b"slot");
        assert_eq!(file_len(&mut driver, &file), 0);
        let read = driver.read_at(&file, Backing::from(Vec::with_capacity(4)), 0).unwrap();
        let (count, buffer) = drive(&mut driver, read).unwrap();
        assert_eq!(count.unwrap(), 4);
        assert_eq!(buffer.bytes(), b"slot");

        let close = driver.close_file(file).unwrap();
        drive(&mut driver, close).unwrap();
        driver.control().unwrap().fail_next_registration().unwrap();
    }
    let file = open(&mut driver, &path, writable());
    write(&mut driver, &file, b"plain", 0);
    assert_eq!(fs::read(&path).unwrap(), b"plain");
}

#[cfg(linux_kernel)]
fn file_pool(budget: &Budget, slots: u32) -> crate::driver::FilePool {
    crate::driver::FilePool::new(
        budget,
        NonZeroU32::new(slots).unwrap(),
        Layout::from_size_align(4096, 4096).unwrap(),
    )
    .unwrap()
}

/// A local waker can outlive the driver. Its duplicate must not keep the file pages pinned.
#[cfg(all(linux_kernel, local_io))]
#[test]
fn a_wake_descriptor_does_not_keep_a_registered_file_pool_after_teardown() {
    use std::os::fd::AsRawFd as _;

    let mut driver = driver(Config::new());
    let fd = driver.queue.duplicate().unwrap();
    let info = alloc::format!("/proc/self/fdinfo/{}", fd.as_raw_fd());
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    drop(driver.register_file_pool(file_pool(&budget, 2)).unwrap());
    assert!(
        fs::read_to_string(&info)
            .unwrap()
            .lines()
            .any(|line| line == "UserBufs:\t1")
    );
    assert!(budget.bound() - budget.available() >= 8192);
    driver.teardown().unwrap();
    assert!(
        fs::read_to_string(info)
            .unwrap()
            .lines()
            .any(|line| line == "UserBufs:\t0")
    );
    assert_eq!(budget.available(), budget.bound());
}

/// A wake can keep the ring open after a busy drop. An ordinary read owns no pool slot.
#[cfg(all(linux_kernel, local_io))]
#[test]
fn a_busy_drop_keeps_the_registered_file_charge_until_the_last_wake_closes() {
    let scratch = Scratch::new("file-pool-drop");
    let mut driver = driver(Config::new());
    let file = open(&mut driver, &scratch.join("data"), writable());
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    drop(driver.register_file_pool(file_pool(&budget, 2)).unwrap());
    let home = driver.home();
    let _read = driver.read_at(&file, Backing::from(Vec::with_capacity(1)), 0).unwrap();
    drop(driver);
    assert!(budget.bound() - budget.available() >= 8192);
    drop(home);
    assert_eq!(budget.available(), budget.bound());
}

/// A view can start partway into a slot. A dropped write keeps the only slot until delivery.
#[cfg(linux_kernel)]
#[test]
fn a_registered_file_slot_returns_only_after_its_dropped_write_completes() {
    use crate::driver::Files;

    struct Recorded {
        bytes: Lease,
        _release: Backing,
    }
    impl AsRef<[u8]> for Recorded {
        fn as_ref(&self) -> &[u8] {
            self.bytes.bytes()
        }
    }

    let scratch = Scratch::new("file-pool");
    for files in [Files::Plain, Files::Registered] {
        let mut driver = driver(Config::new().files(files).delivery(Delivery::Controlled));
        let file = open(&mut driver, &scratch.join("data"), writable().truncate(true));
        let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
        let mut pool = driver.register_file_pool(file_pool(&budget, 1)).unwrap();
        let log = Log::default();
        let mut loan = WriteLoan::new(pool.acquire().unwrap());
        loan.fill_from(b"-data");
        let owner = Recorded {
            bytes: Lease::from(loan.into_inner()).view(1..).unwrap(),
            _release: recorded(&log, 1),
        };
        let write = driver
            .write_at(&file, Lease::from_owner(owner, 4096).unwrap(), 0, WriteMode::DataSync)
            .unwrap();
        let id = hold(&mut driver, &write);
        drop(write);
        assert_eq!(
            driver.unregister_file_pool().unwrap_err().kind(),
            io::ErrorKind::ResourceBusy
        );
        assert_eq!(posted(&mut driver, id).unwrap(), 4);
        let before_delivery = pool.acquire();
        note(&log, "completed");
        while driver.turn().unwrap().more() {}
        assert_eq!(taken(&log), ["completed", "released"]);
        assert_eq!(before_delivery.unwrap_err(), crate::buffer::PoolEmpty);

        let mut loan = WriteLoan::new(pool.acquire().unwrap());
        loan.fill_from(b"+");
        let read = driver.read_at(&file, loan.into_inner(), 0).unwrap();
        let (count, slot) = drive(&mut driver, read).unwrap();
        assert_eq!(count.unwrap(), 4);
        assert_eq!(slot.bytes(), b"+data");
        drop(pool);
        driver.unregister_file_pool().unwrap();
        assert!(budget.bound() - budget.available() >= 4096);
        assert_eq!(slot.bytes(), b"+data");
        drop(slot);
        assert_eq!(budget.available(), budget.bound());
    }
}

/// Take away the kernel registration after submission preparation. Only the two entries that
/// use its index must fail. A slot of the refused pool still works on this ring.
#[cfg(linux_kernel)]
#[test]
fn only_the_home_pool_needs_the_kernel_registration_for_file_reads_and_writes() {
    // Linux io_uring reports EFAULT for an index with no registered buffer.
    const EFAULT: i32 = 14;
    let scratch = Scratch::new("file-pool-refusal");
    let mut driver = driver(Config::new());
    let file = open(&mut driver, &scratch.join("data"), writable());
    write(&mut driver, &file, b"plain", 0);
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let mut pool = driver.register_file_pool(file_pool(&budget, 2)).unwrap();
    let refused = driver.register_file_pool(file_pool(&budget, 1)).unwrap_err();
    assert_eq!(refused.reason(), Reason::Full);
    let mut plain = refused.into_inner().into_plain();

    let mut loan = WriteLoan::new(pool.acquire().unwrap());
    loan.fill_from(b"wrong");
    let write = driver
        .write_at(&file, Lease::from(loan.into_inner()), 0, WriteMode::Plain)
        .unwrap();
    let read = driver.read_at(&file, pool.acquire().unwrap(), 0).unwrap();
    let other = driver.read_at(&file, plain.acquire().unwrap(), 0).unwrap();
    driver.queue.ring().unwrap().unregister_pool().unwrap();
    assert_eq!(
        drive(&mut driver, write).unwrap().0.unwrap_err().raw_os_error(),
        Some(EFAULT)
    );
    assert_eq!(
        drive(&mut driver, read).unwrap().0.unwrap_err().raw_os_error(),
        Some(EFAULT)
    );
    let (count, slot) = drive(&mut driver, other).unwrap();
    assert_eq!(count.unwrap(), 5);
    assert_eq!(slot.bytes(), b"plain");
}

/// A read gives the exact count of the bytes that it put in, fewer at the end of the file and 0
/// after it. The exact read of the same range reports that it is incomplete, with that count.
pub(in crate::driver) fn a_short_read_gives_its_exact_extent_and_the_exact_read_reports_incomplete_progress(
    backend: Backend,
) {
    let scratch = Scratch::new("short");
    fs::write(scratch.join("data"), numbered(0, 10)).unwrap();
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("data"), OpenOptions::new());

    let read = driver.read_at(&file, Backing::from(Vec::with_capacity(64)), 4).unwrap();
    let (count, buffer) = drive(&mut driver, read).unwrap();
    assert_eq!(count.unwrap(), 6);
    assert_eq!(buffer.bytes(), &numbered(0, 10)[4..]);
    let read = driver
        .read_at(&file, Backing::from(Vec::with_capacity(64)), 10)
        .unwrap();
    assert_eq!(drive(&mut driver, read).unwrap().0.unwrap(), 0);

    let exact = driver
        .read_exact_at(&file, Backing::from(Vec::with_capacity(64)), 0)
        .unwrap();
    let (result, buffer) = drive(&mut driver, exact).unwrap();
    let error = result.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    let incomplete = error.get_ref().and_then(|inner| inner.downcast_ref::<Incomplete>());
    assert_eq!(incomplete.map(|incomplete| incomplete.read()), Some(10));
    assert_eq!(buffer.bytes(), numbered(0, 10));

    let exact = driver.read_exact_at(&file, filled(b"x", 11), 0).unwrap();
    let (result, buffer) = drive(&mut driver, exact).unwrap();
    result.unwrap();
    assert_eq!(&buffer.bytes()[1..], numbered(0, 10));
}

/// Two reads of one file that start in one turn each end with their own bytes: the end of one does
/// not hide the end of the other. A read of a file in the cache ends in the turn that submits it,
/// so on IoRing both completion queue entries wait before one packet of the ring.
pub(in crate::driver) fn two_reads_started_in_one_turn_each_end_with_their_bytes(backend: Backend) {
    /// The turns, 1 ms apart, in which both reads end: a read in the cache ends in its first turn,
    /// and a job of the blocking service in a few.
    const TURNS: usize = 1000;
    let scratch = Scratch::new("together");
    fs::write(scratch.join("data"), numbered(0, 8192)).unwrap();
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("data"), OpenOptions::new());
    let mut reads = [0, 4096].map(|offset| {
        driver
            .read_at(&file, Backing::from(Vec::with_capacity(4096)), offset)
            .unwrap()
    });
    let mut ended = [None, None];
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..TURNS {
        driver.turn().unwrap();
        for (read, ended) in reads.iter_mut().zip(&mut ended) {
            if ended.is_none()
                && let Poll::Ready(output) = Pin::new(read).poll(&mut cx)
            {
                *ended = Some(output);
            }
        }
        if ended.iter().all(Option::is_some) {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let [Some(first), Some(second)] = ended else {
        let count = ended.iter().filter(|ended| ended.is_some()).count();
        panic!("{count} of 2 reads ended in {TURNS} turns");
    };
    for ((count, buffer), offset) in [first, second].map(Result::unwrap).into_iter().zip([0, 4096]) {
        assert_eq!(count.unwrap(), 4096);
        assert_eq!(buffer.bytes(), numbered(offset, 4096));
    }
}

/// A direct-I/O file refuses a buffer, a length, or an offset that does not have its alignment,
/// before the submission, and gives the buffer back. An aligned read runs.
pub(in crate::driver) fn a_misaligned_direct_io_buffer_refuses_before_submission(backend: Backend) {
    // 256 KiB holds a read of four blocks after the first block, also with pages of 16 KiB.
    const LEN: usize = 1 << 18;
    let scratch = Scratch::new("direct");
    fs::write(scratch.join("data"), numbered(0, LEN)).unwrap();
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(
        &mut driver,
        &scratch.join("data"),
        OpenOptions::new().cache(Cache::Direct),
    );
    let alignment = file.alignment().expect("a direct-I/O file has an alignment");
    let (memory, offset) = (alignment.memory() as usize, alignment.offset() as usize);
    let block = memory.max(offset);
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let layout = Layout::from_size_align(4 * block, block).unwrap();
    let mut pool = Pool::new(&budget, NonZeroU32::new(1).unwrap(), layout).unwrap();
    let buffer = pool.acquire().unwrap();

    // One byte at the start moves the read one byte past an aligned address, and its length is
    // one byte short.
    let mut loan = WriteLoan::new(buffer);
    loan.fill_from(&[0]);
    let refused = driver.read_at(&file, loan.into_inner(), 0).unwrap_err();
    assert_eq!(refused.reason(), Reason::Alignment);
    assert_eq!(refused.into_inner().bytes(), [0]);

    let refused = driver.read_at(&file, pool.acquire().unwrap(), 1).unwrap_err();
    assert_eq!(refused.reason(), Reason::Alignment);
    let read = driver.read_at(&file, refused.into_inner(), offset as u64).unwrap();
    let (count, buffer) = drive(&mut driver, read).unwrap();
    assert_eq!(count.unwrap(), 4 * block);
    assert_eq!(buffer.bytes(), &numbered(0, LEN)[offset..offset + 4 * block]);
}

/// The kernel release, as `(major, minor)`.
#[cfg(linux_kernel)]
fn kernel() -> (u32, u32) {
    let release = fs::read_to_string("/proc/sys/kernel/osrelease").expect("Linux gives its release");
    let mut parts = release.trim().split(['.', '-']);
    let mut next = || {
        parts
            .next()
            .and_then(|part| part.parse().ok())
            .expect("a release starts with its major and minor numbers")
    };
    (next(), next())
}

/// The directory of this thread in `/proc`, at a path that another thread can read.
#[cfg(linux_kernel)]
fn this_thread() -> PathBuf {
    let link = fs::read_link("/proc/thread-self").expect("Linux names the thread");
    let thread = link.file_name().expect("the link ends with the thread");
    Path::new("/proc/self/task").join(thread)
}

/// The sleeps in the kernel of the thread of `status`: its voluntary context switches.
#[cfg(linux_kernel)]
fn sleeps(status: &Path) -> u64 {
    fs::read_to_string(status)
        .expect("Linux gives the status of a thread")
        .lines()
        .find_map(|line| line.strip_prefix("voluntary_ctxt_switches:"))
        .and_then(|count| count.trim().parse().ok())
        .expect("the status counts the voluntary context switches")
}

/// Waits in `driver`, and gives the sleeps of the wait in the kernel. Another thread counts them
/// from the time that the waiting thread is in `io_uring_enter`, so a sleep outside the system
/// call, such as a fault on a page of the code under memory pressure, does not enter the count.
/// It wakes the wait when it has counted `slept` sleeps, or after `at_most`, so the count does not
/// depend on the speed of the host. The wait must end at that wake, not before it.
#[cfg(linux_kernel)]
fn sleeps_of_a_wait(driver: &mut Driver, slept: u64, at_most: Duration) -> u64 {
    let thread = this_thread();
    let woken = Arc::new(AtomicBool::new(false));
    let waker = {
        let (woken, wake) = (Arc::clone(&woken), driver.wake_handle());
        std::thread::spawn(move || {
            // The first field is the system call, and 426 is `io_uring_enter` on each Linux target.
            // The waker must wake the wait, so it records an error and does not panic.
            let (call, start) = (thread.join("syscall"), std::time::Instant::now());
            let mut last = alloc::string::String::new();
            while start.elapsed() < Duration::from_secs(60) {
                last = fs::read_to_string(&call).unwrap_or_else(|error| alloc::format!("{error}"));
                if last.starts_with("426 ") {
                    break;
                }
                std::thread::sleep(Duration::from_micros(100));
            }
            let entered = last.starts_with("426 ");
            let (status, start) = (thread.join("status"), std::time::Instant::now());
            let before = sleeps(&status);
            while entered && sleeps(&status) - before < slept && start.elapsed() < at_most {
                std::thread::sleep(Duration::from_micros(100));
            }
            let counted = sleeps(&status) - before;
            woken.store(true, Ordering::SeqCst);
            wake.wake();
            entered.then_some(counted).ok_or(last)
        })
    };
    driver.wait().expect("the wait of the test driver works");
    let ended_at_its_wake = woken.load(Ordering::SeqCst);
    let slept = waker
        .join()
        .expect("the waker ends")
        .unwrap_or_else(|last| panic!("the waiting thread was in no io_uring_enter within 60 s: {last:?}"));
    assert!(
        ended_at_its_wake,
        "the wait ended after {slept} sleeps, before its wake"
    );
    slept
}

/// Holds the one job slot of a blocking service until its drop.
struct Hold(Arc<(Mutex<bool>, Condvar)>, blocking::Waiter<()>);

impl Hold {
    fn new(service: &Service) -> Self {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let job = {
            let gate = Arc::clone(&gate);
            move || {
                let open = gate.0.lock().expect("no test thread panics with the gate");
                drop(
                    gate.1
                        .wait_while(open, |open| !*open)
                        .expect("no test thread panics with the gate"),
                );
            }
        };
        let waiter = service
            .submitter()
            .submit(job)
            .expect("the service has a free job slot");
        Self(gate, waiter)
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        *self.0.0.lock().expect("no test thread panics with the gate") = true;
        self.0.1.notify_all();
        assert_eq!(self.1.wait_blocking(), Ok(()));
    }
}

/// A length change runs on the ring from Linux 6.9 (`IORING_OP_FTRUNCATE`), and on the blocking
/// service before it, on epoll, and on kqueue, and the report names the route before the first
/// operation. On the blocking service, a driver with no service and a full service refuse. On epoll
/// and kqueue, each file operation needs the service, so the case shows only the full service.
pub(in crate::driver) fn a_length_change_runs_on_the_ring_from_linux_6_9_and_on_the_blocking_service_before(
    backend: Backend,
) {
    let scratch = Scratch::new("length");
    let mut driver = suite::driver(Config::new(), backend);
    // A readiness backend runs each file operation on the service of the case.
    #[cfg(linux_kernel)]
    let (readiness, on_service) = (
        backend == Backend::Epoll,
        backend == Backend::Epoll || kernel() < (6, 9),
    );
    // On Windows, the length change has no overlapped form, and the open needs the service too.
    #[cfg(not(linux_kernel))]
    let (readiness, on_service) = (true, true);
    let route = driver.report().route(Call::SetFileLen);
    assert_eq!(route == Route::BlockingService, on_service);
    let file = open(&mut driver, &scratch.join("data"), writable());
    let budget = Budget::new(NonZeroU64::new(8 << 20).unwrap());
    let config = blocking::Config::new().threads(1).jobs(1).stack(256 << 10);
    let service = Service::new(&budget, config).unwrap();
    if on_service {
        if !readiness {
            let refused = driver.set_file_len(&file, 100).unwrap_err();
            assert_eq!(refused.reason(), Reason::Blocking);
        }
        driver.use_blocking(service.submitter());
        let hold = Hold::new(&service);
        let refused = driver.set_file_len(&file, 100).unwrap_err();
        assert_eq!(refused.reason(), Reason::Blocking);
        drop(hold);
    } else {
        // The ring changes the length with no thread, also with each job slot occupied.
        driver.use_blocking(service.submitter());
        let _hold = Hold::new(&service);
        let change = driver.set_file_len(&file, 100).unwrap();
        drive(&mut driver, change).unwrap().unwrap();
        assert_eq!(file_len(&mut driver, &file), 100);
    }
    // The waiter of the held job has its result, so the job slot is free.
    let change = driver.set_file_len(&file, 4000).unwrap();
    drive(&mut driver, change).unwrap().unwrap();
    assert_eq!(file_len(&mut driver, &file), 4000);
    assert_eq!(fs::metadata(scratch.join("data")).unwrap().len(), 4000);
    let close = driver.close_file(file).unwrap();
    drive(&mut driver, close).unwrap();
}

/// Syncs `directory`, on a file system whose table qualifies the sync of a directory.
fn sync_directory(driver: &mut Driver, directory: &super::Directory) {
    let sync = driver.sync_directory(directory).unwrap();
    drive(driver, sync).unwrap().unwrap();
}

/// A file and a directory of another driver refuse with `Reason::Resource` before each other check,
/// so no call reaches the slot of either on this driver. This driver has no blocking service, so a
/// length change on the service, and a directory sync on Windows, would refuse with
/// `Reason::Blocking` first.
pub(in crate::driver) fn a_file_of_another_driver_refuses_before_each_other_check(backend: Backend) {
    let scratch = Scratch::new("foreign");
    let mut first = suite::driver(Config::new(), backend);
    let mut second = super::super::tests::driver(Config::new());
    let file = open(&mut first, &scratch.join("data"), writable());
    let open = first.open_directory(&scratch.0).unwrap();
    let directory = drive(&mut first, open).unwrap().unwrap();

    assert_eq!(second.set_file_len(&file, 100).unwrap_err().reason(), Reason::Resource);
    assert_eq!(
        second.sync_directory(&directory).unwrap_err().reason(),
        Reason::Resource
    );

    let close = first.close_file(file).unwrap();
    drive(&mut first, close).unwrap();
    let close = first.close_directory(directory).unwrap();
    drive(&mut first, close).unwrap();
}

/// A rename, an unlink, and the sync of their directory complete, and the names change as they
/// say.
pub(in crate::driver) fn a_rename_an_unlink_and_a_directory_sync_complete(backend: Backend) {
    let scratch = Scratch::new("names");
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("first"), writable().create_new(true));
    write(&mut driver, &file, b"contents", 0);
    sync(&mut driver, &file);
    let open = driver.open_directory(&scratch.0).unwrap();
    let directory = drive(&mut driver, open).unwrap().unwrap();

    let rename = driver.rename(&scratch.join("first"), &scratch.join("second")).unwrap();
    drive(&mut driver, rename).unwrap().unwrap();
    sync_directory(&mut driver, &directory);
    assert!(!scratch.join("first").exists());
    assert_eq!(fs::read(scratch.join("second")).unwrap(), b"contents");

    let unlink = driver.unlink(&scratch.join("second")).unwrap();
    drive(&mut driver, unlink).unwrap().unwrap();
    sync_directory(&mut driver, &directory);
    assert!(!scratch.join("second").exists());
    let unlink = driver.unlink(&scratch.join("second")).unwrap();
    assert_eq!(
        drive(&mut driver, unlink).unwrap().unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    let close = driver.close_directory(directory).unwrap();
    drive(&mut driver, close).unwrap();
}

/// An open and a rename relative to a held directory stay in that directory after a rename of
/// its path, for an existing and a new file, and the device of a file is that of `stat`.
#[cfg(unix)]
pub(in crate::driver) fn an_open_and_a_rename_in_a_held_directory_follow_the_directory_not_its_path(backend: Backend) {
    let scratch = Scratch::new("held");
    let mut driver = suite::driver(Config::new(), backend);
    fs::create_dir(scratch.join("before")).unwrap();
    fs::write(scratch.join("before/existing"), b"kept").unwrap();
    let open = driver.open_directory(&scratch.join("before")).unwrap();
    let directory = drive(&mut driver, open).unwrap().unwrap();
    // A new directory takes the old path, so a lookup by path would find the wrong one.
    fs::rename(scratch.join("before"), scratch.join("after")).unwrap();
    fs::create_dir(scratch.join("before")).unwrap();

    let open = driver
        .open_file_in(&directory, Path::new("made"), writable().create_new(true))
        .unwrap();
    let made = drive(&mut driver, open).unwrap().unwrap();
    let open = driver
        .open_file_in(&directory, Path::new("existing"), OpenOptions::new())
        .unwrap();
    let existing = drive(&mut driver, open).unwrap().unwrap();
    let rename = driver
        .rename_in(&directory, Path::new("made"), Path::new("renamed"))
        .unwrap();
    drive(&mut driver, rename).unwrap().unwrap();
    sync_directory(&mut driver, &directory);
    assert!(scratch.join("after/renamed").exists());
    assert!(!scratch.join("before/made").exists() && !scratch.join("before/renamed").exists());

    for (file, path) in [(&made, "after/renamed"), (&existing, "after/existing")] {
        let inspect = driver.file_device(file).unwrap();
        let device = drive(&mut driver, inspect).unwrap().unwrap();
        let dev = fs::metadata(scratch.join(path)).unwrap().dev();
        // `major` and `minor` of the C library of each system.
        #[cfg(linux_kernel)]
        let (major, minor) = (
            ((dev >> 32) & 0xffff_f000) | ((dev >> 8) & 0xfff),
            ((dev >> 12) & 0xffff_ff00) | (dev & 0xff),
        );
        #[cfg(target_vendor = "apple")]
        let (major, minor) = ((dev >> 24) & 0xff, dev & 0xff_ffff);
        assert_eq!((u64::from(device.major), u64::from(device.minor)), (major, minor));
    }
    for file in [made, existing] {
        let close = driver.close_file(file).unwrap();
        drive(&mut driver, close).unwrap();
    }
    let close = driver.close_directory(directory).unwrap();
    drive(&mut driver, close).unwrap();
}

/// Takes the write access of each user to the directory at its path until its drop: mode 0555 on
/// Linux and macOS, and a deny of the rights to add a file and a directory for each user on
/// Windows (`icacls`). On Windows, the test process also gives up its backup and restore
/// privileges, which an elevated session can hold enabled, because with them an open with
/// `FILE_FLAG_BACKUP_SEMANTICS` passes each access check.
struct ReadOnly(PathBuf);

impl ReadOnly {
    fn new(path: &Path) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(path, fs::Permissions::from_mode(0o555)).unwrap();
        }
        #[cfg(target_os = "windows")]
        {
            icacls(path, &["/deny", "*S-1-1-0:(WD,AD)"]);
            give_up_privileges(&["SeBackupPrivilege", "SeRestorePrivilege"]);
        }
        Self(path.to_path_buf())
    }
}

/// Disables each privilege of `names` in the token of the test process. Each test runs in its own
/// process, so no other test sees the change.
#[cfg(target_os = "windows")]
#[expect(
    unsafe_code,
    reason = "the calls read and write only the structures of this function"
)]
fn give_up_privileges(names: &[&str]) {
    use std::os::windows::ffi::OsStrExt as _;

    use super::super::iocp::sys;

    /// `TOKEN_PRIVILEGES` with one `LUID_AND_ATTRIBUTES` (`winnt.h`).
    #[repr(C)]
    struct Privileges {
        count: u32,
        luid: [u32; 2],
        attributes: u32,
    }

    #[link(name = "advapi32")]
    unsafe extern "system" {
        fn LookupPrivilegeValueW(system: *const u16, name: *const u16, luid: *mut [u32; 2]) -> i32;
        fn AdjustTokenPrivileges(
            token: sys::Handle,
            disable_all: i32,
            state: *const Privileges,
            len: u32,
            previous: *mut Privileges,
            returned: *mut u32,
        ) -> i32;
    }
    /// `TOKEN_ADJUST_PRIVILEGES` and `TOKEN_QUERY` (`winnt.h`).
    const ACCESS: u32 = 0x20 | 0x8;
    let mut token: sys::Handle = core::ptr::null_mut();
    // SAFETY: the pseudo handle of the process needs no close, and the call writes only `token`.
    let opened = unsafe { sys::OpenProcessToken(sys::GetCurrentProcess(), ACCESS, &raw mut token) };
    assert_ne!(opened, 0);
    // SAFETY: the call gave a new handle that nothing else owns.
    let _token =
        unsafe { <std::os::windows::io::OwnedHandle as std::os::windows::io::FromRawHandle>::from_raw_handle(token) };
    for name in names {
        let wide: Vec<u16> = std::ffi::OsStr::new(name).encode_wide().chain([0]).collect();
        let mut state = Privileges {
            count: 1,
            luid: [0; 2],
            attributes: 0,
        };
        // SAFETY: `wide` ends with a NUL unit, and the call writes only the identifier of `state`.
        let found = unsafe { LookupPrivilegeValueW(core::ptr::null(), wide.as_ptr(), &raw mut state.luid) };
        assert_ne!(found, 0);
        // SAFETY: the call reads `state` and writes no previous state.
        let adjusted = unsafe {
            AdjustTokenPrivileges(
                token,
                0,
                &raw const state,
                0,
                core::ptr::null_mut(),
                core::ptr::null_mut(),
            )
        };
        assert_ne!(adjusted, 0, "{}", io::Error::last_os_error());
    }
}

impl Drop for ReadOnly {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            drop(fs::set_permissions(&self.0, fs::Permissions::from_mode(0o755)));
        }
        #[cfg(target_os = "windows")]
        icacls(&self.0, &["/remove:d", "*S-1-1-0"]);
    }
}

/// Changes the access control list of `path` with `icacls`.
#[cfg(target_os = "windows")]
fn icacls(path: &Path, args: &[&str]) {
    let status = std::process::Command::new("icacls")
        .arg(path)
        .args(args)
        .output()
        .unwrap()
        .status;
    assert!(status.success(), "icacls gave {status}");
}

/// A directory that its user may read but not write still opens. Its sync gives `Ok` on Linux and
/// macOS, whose sync of a directory needs no write access. On Windows, the flush of a directory
/// needs write access, so the sync gives the refusal of the flush, `PermissionDenied`, and the
/// driver makes no weaker flush.
pub(in crate::driver) fn a_directory_with_read_access_only_opens_and_its_sync_gives_the_result_of_its_system(
    backend: Backend,
) {
    let scratch = Scratch::new("read-only");
    let path = scratch.join("directory");
    fs::create_dir(&path).unwrap();
    let read_only = ReadOnly::new(&path);
    let mut driver = suite::driver(Config::new(), backend);
    let open = driver.open_directory(&path).unwrap();
    let directory = drive(&mut driver, open).unwrap().unwrap();
    let sync = driver.sync_directory(&directory).unwrap();
    let synced = drive(&mut driver, sync).unwrap();
    #[cfg(unix)]
    synced.unwrap();
    #[cfg(target_os = "windows")]
    assert_eq!(synced.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
    let close = driver.close_directory(directory).unwrap();
    drive(&mut driver, close).unwrap();
    drop(read_only);
}

/// A preallocation keeps or extends the length as asked, and the file system allocates its blocks.
pub(in crate::driver) fn a_preallocation_keeps_or_extends_the_length_and_allocates_its_blocks(backend: Backend) {
    const MIB: u64 = 1 << 20;
    let scratch = Scratch::new("allocate");
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("data"), writable());
    let allocate = driver.allocate(&file, 0, MIB, Length::Keep).unwrap();
    drive(&mut driver, allocate).unwrap().unwrap();
    assert_eq!(fs::metadata(scratch.join("data")).unwrap().len(), 0);
    let bytes = allocated(&scratch.join("data"));
    assert!(bytes >= MIB, "{bytes} bytes");

    let allocate = driver.allocate(&file, 0, 2 * MIB, Length::Extend).unwrap();
    drive(&mut driver, allocate).unwrap().unwrap();
    assert_eq!(fs::metadata(scratch.join("data")).unwrap().len(), 2 * MIB);
    let bytes = allocated(&scratch.join("data"));
    assert!(bytes >= 2 * MIB, "{bytes} bytes");
}

/// A punched hole reads as zeros, keeps the length, and frees its blocks.
pub(in crate::driver) fn a_punched_hole_reads_as_zeros_keeps_the_length_and_frees_its_blocks(backend: Backend) {
    const KIB: usize = 1 << 10;
    let scratch = Scratch::new("hole");
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("data"), writable().read(true));
    write(&mut driver, &file, &alloc::vec![0xab; 1024 * KIB], 0);
    sync(&mut driver, &file);
    let before = allocated(&scratch.join("data"));

    let punch = driver.punch_hole(&file, 256 * 1024, 512 * 1024).unwrap();
    drive(&mut driver, punch).unwrap().unwrap();
    sync(&mut driver, &file);
    assert_eq!(fs::metadata(scratch.join("data")).unwrap().len(), 1024 * 1024);
    let after = allocated(&scratch.join("data"));
    assert!(before - after >= 512 * 1024, "{before} bytes before, {after} after");
    let read = driver
        .read_at(&file, Backing::from(Vec::with_capacity(1024 * KIB)), 0)
        .unwrap();
    let (count, buffer) = drive(&mut driver, read).unwrap();
    assert_eq!(count.unwrap(), 1024 * KIB);
    let bytes = buffer.bytes();
    assert!(bytes[..256 * KIB].iter().all(|&byte| byte == 0xab));
    assert!(bytes[256 * KIB..768 * KIB].iter().all(|&byte| byte == 0));
    assert!(bytes[768 * KIB..].iter().all(|&byte| byte == 0xab));
}

/// A hole punch of a range that starts and ends inside blocks reads as zeros over the whole range,
/// and each byte outside it stays. So does a range inside one block, and a range that ends after
/// the end of the file, whose length stays.
pub(in crate::driver) fn an_unaligned_hole_reads_as_zeros_and_the_bytes_around_it_stay(backend: Backend) {
    const LEN: usize = 1 << 16;
    let scratch = Scratch::new("unaligned");
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("data"), writable().read(true));
    write(&mut driver, &file, &numbered(0, LEN), 0);
    let mut expected = numbered(0, LEN);
    // Across whole blocks, inside one block, and after the end of the file.
    for (offset, len) in [(1000, 20_000), (30_001, 99), (60_000, 10_000)] {
        let punch = driver.punch_hole(&file, offset as u64, len as u64).unwrap();
        drive(&mut driver, punch).unwrap().unwrap();
        expected[offset..(offset + len).min(LEN)].fill(0);
    }
    assert_eq!(file_len(&mut driver, &file), LEN as u64);
    let read = driver
        .read_at(&file, Backing::from(Vec::with_capacity(LEN)), 0)
        .unwrap();
    let (count, buffer) = drive(&mut driver, read).unwrap();
    assert_eq!(count.unwrap(), LEN);
    assert_eq!(buffer.bytes(), expected);
}

/// A write that ends after the end of an allocation that extends the file, and that starts while
/// the allocation runs, keeps each of its bytes. On macOS, the allocation is a preallocation and
/// then a length change, so it runs alone on its file, and the write waits for it.
pub(in crate::driver) fn a_write_after_the_end_of_an_extending_allocation_keeps_each_byte(backend: Backend) {
    const MIB: u64 = 1 << 20;
    let scratch = Scratch::new("extend");
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("data"), writable());
    // A large allocation runs long, and the small write after it ends 4 KiB after its end.
    let allocate = driver.allocate(&file, 0, 64 * MIB, Length::Extend).unwrap();
    let bytes = numbered(0, 8192);
    let write = driver
        .write_at(&file, Lease::from(bytes.clone()), 64 * MIB - 4096, WriteMode::Plain)
        .unwrap();
    let (written, _lease) = drive(&mut driver, write).unwrap();
    assert_eq!(written.unwrap(), 8192);
    drive(&mut driver, allocate).unwrap().unwrap();

    assert_eq!(file_len(&mut driver, &file), 64 * MIB + 4096);
    let read = driver
        .read_at(&file, Backing::from(Vec::with_capacity(8192)), 64 * MIB - 4096)
        .unwrap();
    let (count, buffer) = drive(&mut driver, read).unwrap();
    assert_eq!(count.unwrap(), 8192);
    assert_eq!(buffer.bytes(), bytes);
}

/// On ramfs, which has no `fallocate`, a hole punch gives `Unsupported`. A mount needs root.
#[cfg(linux_kernel)]
#[test]
#[ignore = "mounts a ramfs, which only root can do"]
fn a_file_system_without_hole_punching_refuses_with_unsupported() {
    let scratch = Scratch::new("ramfs");
    let mount = scratch.join("mount");
    fs::create_dir(&mount).unwrap();
    let status = std::process::Command::new("mount")
        .args(["-t", "ramfs", "ramfs"])
        .arg(&mount)
        .status()
        .unwrap();
    assert!(status.success(), "mount gave {status}");
    let result = {
        let mut driver = driver(Config::new());
        let file = open(&mut driver, &mount.join("data"), writable());
        write(&mut driver, &file, &[1; 8192], 0);
        let punch = driver.punch_hole(&file, 0, 4096).unwrap();
        let result = drive(&mut driver, punch).unwrap();
        let close = driver.close_file(file).unwrap();
        drive(&mut driver, close).unwrap();
        result
    };
    let status = std::process::Command::new("umount").arg(&mount).status().unwrap();
    assert!(status.success(), "umount gave {status}");
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Unsupported);
}

/// A dropped write still runs and changes the file, and the driver keeps its lease until the
/// completion: the release comes after it in the release record.
pub(in crate::driver) fn a_dropped_write_changes_the_file_and_keeps_its_lease_until_its_completion(backend: Backend) {
    let scratch = Scratch::new("dropped");
    let log = Log::default();
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let file = open(&mut driver, &scratch.join("data"), writable());
    let mut loan = WriteLoan::new(recorded(&log, 4096));
    loan.fill_from(&numbered(0, 4096));
    let write = driver
        .write_at(&file, Lease::from(loan.into_inner()), 0, WriteMode::DataSync)
        .unwrap();
    let id = hold(&mut driver, &write);
    drop(write);
    posted(&mut driver, id).unwrap();
    note(&log, "completed");
    while driver.turn().unwrap().more() {}
    assert_eq!(taken(&log), ["completed", "released"]);
    assert_eq!(fs::read(scratch.join("data")).unwrap(), numbered(0, 4096));
}

/// A vectored write writes its regions in order at its offset, and a vectored read fills its
/// buffers in order, each up to its capacity.
pub(in crate::driver) fn vectored_writes_and_reads_keep_the_order_of_their_regions(backend: Backend) {
    let scratch = Scratch::new("vectored");
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("data"), writable().read(true));
    let mut regions = Regions::with_capacity(2);
    regions.push(Lease::from(numbered(0, 300)));
    regions.push(Lease::from(numbered(300, 700)));
    let write = driver.write_vectored_at(&file, regions, 100, WriteMode::Plain).unwrap();
    assert_eq!(drive(&mut driver, write).unwrap().0.unwrap(), 1000);

    let mut buffers = Buffers::with_capacity(3);
    buffers.push(Backing::from(Vec::with_capacity(250)));
    buffers.push(filled(b"kept", 504));
    buffers.push(Backing::from(Vec::with_capacity(1000)));
    let read = driver.read_vectored_at(&file, buffers, 100).unwrap();
    let (count, buffers) = drive(&mut driver, read).unwrap();
    assert_eq!(count.unwrap(), 1000);
    let buffers = buffers.into_buffers();
    assert_eq!(buffers[0].bytes(), numbered(0, 250));
    assert_eq!(&buffers[1].bytes()[..4], b"kept");
    assert_eq!(&buffers[1].bytes()[4..], numbered(250, 500));
    assert_eq!(buffers[2].bytes(), numbered(750, 250));
}

/// Linux and macOS take at most 1,024 regions in one call, and refuse a call of more (`IOV_MAX`). A
/// vectored write or read of more gives the count of a part, as a short write or read does, and the
/// next call takes the rest.
pub(in crate::driver) fn a_vectored_write_and_read_of_many_regions_make_progress(backend: Backend) {
    const REGIONS: usize = 1500;
    let scratch = Scratch::new("many-regions");
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("data"), writable().read(true));
    let mut regions: Regions = (0..REGIONS)
        .map(|region| Lease::from(numbered(region, 1)))
        .collect::<Vec<_>>()
        .into();
    let mut at = 0;
    while !regions.is_empty() {
        let write = driver
            .write_vectored_at(&file, regions, at as u64, WriteMode::Plain)
            .unwrap();
        let (wrote, rest) = drive(&mut driver, write).unwrap();
        let wrote = wrote.unwrap();
        assert!(wrote > 0, "a write of a region made no progress");
        at += wrote;
        regions = rest;
        regions.advance(wrote);
    }
    assert_eq!(fs::read(scratch.join("data")).unwrap(), numbered(0, REGIONS));

    let mut buffers = Buffers::with_capacity(REGIONS);
    for _ in 0..REGIONS {
        buffers.push(Backing::from(Vec::with_capacity(1)));
    }
    let read = driver.read_vectored_at(&file, buffers, 0).unwrap();
    let (count, buffers) = drive(&mut driver, read).unwrap();
    let count = count.unwrap();
    assert!(count > 0, "a read into a buffer made no progress");
    let bytes: Vec<u8> = buffers
        .into_buffers()
        .iter()
        .flat_map(|buffer| buffer.bytes().to_vec())
        .collect();
    assert_eq!(bytes, numbered(0, count));
}

/// A backing of `capacity` bytes at an address that is a multiple of 4096, which holds the sector
/// alignment of direct I/O, whose release, through its release hook, records "released".
#[cfg(target_os = "windows")]
#[expect(
    unsafe_code,
    reason = "the test maps its own block into a backing, as a library does"
)]
fn recorded_aligned(log: &super::super::tests::Log, capacity: usize) -> Backing {
    use crate::buffer::Release;

    let layout = Layout::from_size_align(capacity, ALIGNED).unwrap();
    // SAFETY: the layout has a size above 0.
    let ptr = core::ptr::NonNull::new(unsafe { alloc::alloc::alloc(layout) }).expect("the test host has memory");
    let data = Arc::into_raw(Arc::clone(log)).cast::<()>();
    // SAFETY: the block is valid for `capacity` bytes and only the backing uses it.
    // `release_aligned` frees it, on any thread.
    unsafe { Backing::from_raw_parts(ptr, capacity, 0, capacity, Release::new(data, release_aligned)) }
}

/// The alignment of the blocks of `recorded_aligned`.
#[cfg(target_os = "windows")]
const ALIGNED: usize = 4096;

/// The release hook of `recorded_aligned`: records the release, then frees the block.
///
/// # Safety
///
/// `data` is from `Arc::into_raw` of a `Log`, and `ptr` and `capacity` are a block of
/// `recorded_aligned` that nothing freed. Nothing uses them after this call.
#[cfg(target_os = "windows")]
#[expect(
    unsafe_code,
    reason = "the hook takes back the log and the block that `recorded_aligned` gave"
)]
unsafe fn release_aligned(data: *const (), ptr: core::ptr::NonNull<u8>, capacity: usize) {
    // SAFETY: `recorded_aligned` made `data` with `Arc::into_raw`, and this call is its only use.
    let log = unsafe { Arc::from_raw(data.cast::<Mutex<Vec<&'static str>>>()) };
    note(&log, "released");
    // SAFETY: the caller gives a block of `recorded_aligned` with this layout that nothing freed.
    unsafe { alloc::alloc::dealloc(ptr.as_ptr(), Layout::from_size_align(capacity, ALIGNED).unwrap()) };
}

/// On Windows, a dropped write that returns pending keeps its lease until its packet. A write
/// with no cache inside the length of the file goes to the device, so its call returns pending.
/// While the control holds its packet, turns of the driver release nothing. The release comes
/// after the packet in the release record (R203).
#[cfg(target_os = "windows")]
pub(in crate::driver) fn a_dropped_write_that_returns_pending_keeps_its_lease_until_its_packet(backend: Backend) {
    const LEN: usize = 1 << 16;
    let scratch = Scratch::new("pending");
    let log = Log::default();
    // The bytes are on the device and not in the cache, so the write does not wait for a flush.
    let data = fs::File::create(scratch.join("data")).unwrap();
    data.set_len(16 * LEN as u64).unwrap();
    data.sync_all().unwrap();
    drop(data);
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let file = open(
        &mut driver,
        &scratch.join("data"),
        OpenOptions::new().write(true).cache(Cache::Direct),
    );
    let mut loan = WriteLoan::new(recorded_aligned(&log, LEN));
    loan.fill_from(&numbered(0, LEN));
    let write = driver
        .write_at(&file, Lease::from(loan.into_inner()), 4 * LEN as u64, WriteMode::Plain)
        .unwrap();
    let id = hold(&mut driver, &write);
    drop(write);
    held(&mut driver, id).unwrap();
    for _ in 0..4 {
        driver.turn().unwrap();
    }
    assert!(taken(&log).is_empty(), "the lease returned before its packet");

    driver.control().unwrap().deliver(id).unwrap();
    note(&log, "completed");
    while driver.turn().unwrap().more() {}
    assert_eq!(taken(&log), ["completed", "released"]);
    let close = driver.close_file(file).unwrap();
    drive(&mut driver, close).unwrap();
    let bytes = fs::read(scratch.join("data")).unwrap();
    assert_eq!(&bytes[4 * LEN..5 * LEN], numbered(0, LEN));
}

/// On Windows, the report of a file states whether the native NVMe path serves its disk, as the
/// driver service of that disk, which PowerShell reads through CIM, says.
#[cfg(target_os = "windows")]
pub(in crate::driver) fn the_nvme_report_of_a_file_follows_the_driver_of_its_disk(backend: Backend) {
    let scratch = Scratch::new("nvme");
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("data"), writable());
    let report = driver.nvme_path(&file).unwrap();
    let path = drive(&mut driver, report).unwrap().unwrap();

    let letter = scratch.0.to_str().unwrap().chars().next().unwrap();
    let script = alloc::format!(
        "$n = (Get-Partition -DriveLetter {letter}).DiskNumber; \
         $d = Get-CimInstance Win32_DiskDrive | Where-Object Index -eq $n; \
         (Get-PnpDeviceProperty -InstanceId $d.PNPDeviceID -KeyName DEVPKEY_Device_Service).Data"
    );
    let output = std::process::Command::new("powershell.exe")
        .args(["-NoProfile", "-NonInteractive", "-Command", &script])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        alloc::string::String::from_utf8_lossy(&output.stderr)
    );
    let service: alloc::string::String = alloc::string::String::from_utf8_lossy(&output.stdout).trim().into();
    assert!(
        !service.is_empty(),
        "PowerShell found no driver service for drive {letter}"
    );
    let expected = if service.eq_ignore_ascii_case("nvmedisk") {
        super::NvmePath::Native
    } else {
        super::NvmePath::Other
    };
    assert_eq!(
        path, expected,
        "the disk of drive {letter} has the driver service {service}"
    );
}

/// On Windows, a file at a path longer than `MAX_PATH` (260 units) opens, takes a write, and reads
/// it back, as with `std::fs`: the driver gives the system the verbatim form of the path.
#[cfg(target_os = "windows")]
pub(in crate::driver) fn a_file_at_a_path_longer_than_max_path_opens_writes_and_reads_back(backend: Backend) {
    let scratch = Scratch::new("long");
    let directory = scratch.join(&"d".repeat(120)).join("e".repeat(120));
    fs::create_dir_all(&directory).unwrap();
    let path = directory.join("data");
    assert!(path.as_os_str().len() > 260, "{}", path.display());
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &path, writable().read(true));
    write(&mut driver, &file, b"long", 0);
    let read = driver.read_at(&file, Backing::from(Vec::with_capacity(8)), 0).unwrap();
    let (count, buffer) = drive(&mut driver, read).unwrap();
    assert_eq!((count.unwrap(), buffer.bytes()), (4, &b"long"[..]));
    let close = driver.close_file(file).unwrap();
    drive(&mut driver, close).unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"long");
    let unlink = driver.unlink(&path).unwrap();
    drive(&mut driver, unlink).unwrap().unwrap();
    assert!(!path.exists());
}

/// Each refusal of the allocator at the admission of a file job is `Allocation`, gives the lease
/// back, and keeps no memory. A refusal that reads `Blocking` fails.
#[cfg(target_vendor = "apple")]
#[test]
fn a_file_job_that_the_allocator_refuses_gives_allocation_and_its_lease() {
    use crate::table::tests::allocations::each_refusal;

    let scratch = Scratch::new("refused");
    let mut driver = suite::driver(Config::new(), Backend::Kqueue);
    let file = open(&mut driver, &scratch.join("data"), writable());
    // A lease for each run, made before the allocator refuses.
    let mut leases: Vec<_> = (0..16).map(|_| Lease::from(numbered(0, 64))).collect();
    let refusals = each_refusal(|| {
        driver
            .write_at(&file, leases.pop().unwrap(), 0, WriteMode::Plain)
            .map(drop)
    });
    assert!(!refusals.is_empty());
    for (refused, held) in refusals {
        assert_eq!((refused.reason(), held), (Reason::Allocation, 0));
        assert_eq!(refused.into_inner().bytes(), numbered(0, 64));
    }
}

/// A file operation that waits behind an operation that runs alone on its file keeps its
/// admission, so it starts when that operation ends with no allocation. A start that reserves
/// again then fails, and nothing wakes the driver after it: the drive never ends.
#[cfg(target_vendor = "apple")]
#[test]
fn a_waiting_file_operation_starts_with_the_admission_that_it_kept() {
    use crate::table::tests::allocations::refused;

    let scratch = Scratch::new("waiting");
    let mut driver = suite::driver(Config::new(), Backend::Kqueue);
    let file = open(&mut driver, &scratch.join("data"), writable());
    let allocate = driver.allocate(&file, 0, 1 << 20, Length::Extend).unwrap();
    // The allocation runs alone on the file, so the write waits for it.
    let write = driver
        .write_at(&file, Lease::from(numbered(0, 4096)), 0, WriteMode::Plain)
        .unwrap();
    // Each turn of the driver refuses each allocation of this thread.
    let (written, _lease) = refused(|| drive(&mut driver, write)).unwrap();
    assert_eq!(written.unwrap(), 4096);
    drive(&mut driver, allocate).unwrap().unwrap();
}

/// Each refusal of the allocator in the NVMe report gives `ERROR_NOT_ENOUGH_MEMORY`, which reads as
/// `OutOfMemory`, and keeps no memory. A report whose allocation aborts the process fails.
#[cfg(target_os = "windows")]
#[test]
fn an_nvme_report_that_the_allocator_refuses_keeps_no_memory() {
    use std::os::windows::io::AsRawHandle as _;

    use crate::driver::iocp::sys;
    use crate::table::tests::allocations::each_refusal;

    let scratch = Scratch::new("nvme-refused");
    let file = fs::File::create(scratch.join("data")).unwrap();
    let refusals = each_refusal(|| super::windows::nvme_path(file.as_raw_handle()));
    assert!(
        !refusals.is_empty(),
        "the volume of the test has a disk, so the report lists the devices"
    );
    assert!(
        refusals
            .iter()
            .all(|refusal| *refusal == (-sys::ERROR_NOT_ENOUGH_MEMORY, 0))
    );
}

/// The default limits each sleep of a wait while a file operation runs, on a host with an idle state
/// whose target residency is above that limit. An open counts too: as an operation of a movable
/// file, it runs on no file of the driver.
#[cfg(linux_kernel)]
#[test]
fn only_the_default_file_wait_wakes_periodically_during_a_read() {
    let deep = (0..10).any(|state| {
        fs::read_to_string(alloc::format!(
            "/sys/devices/system/cpu/cpu0/cpuidle/state{state}/residency"
        ))
        .is_ok_and(|residency| residency.trim().parse::<u64>().unwrap() > 250)
    });
    for mode in [FileWait::Bounded, FileWait::Host] {
        let scratch = Scratch::new("bounded-wait");
        let path = scratch.join("data");
        fs::write(&path, b"data").expect("the test writes its file");
        let config = Config::new().delivery(Delivery::Controlled);
        // The first mode is the default.
        let mut driver = driver(if mode == FileWait::Host {
            config.file_wait(mode)
        } else {
            config
        });
        let wait_during = |driver: &mut Driver, operation: &str| {
            if deep && mode == FileWait::Bounded {
                let slept = sleeps_of_a_wait(driver, 4, Duration::from_secs(5));
                assert!(slept >= 4, "the wait slept {slept} times while {operation} ran");
            } else {
                // 50 ms is 200 entries of 250 µs.
                let slept = sleeps_of_a_wait(driver, u64::MAX, Duration::from_millis(50));
                assert!(
                    slept <= 3,
                    "{mode:?}: the wait slept {slept} times while {operation} ran"
                );
            }
        };
        let opening = driver
            .open_file(&path, OpenOptions::new())
            .expect("the test driver has room");
        let id = hold(&mut driver, &opening);
        held(&mut driver, id).expect("the open works");
        wait_during(&mut driver, "an open");
        posted(&mut driver, id).expect("the open works");
        let file = drive(&mut driver, opening)
            .expect("the driver runs")
            .expect("the test file opens");
        let read = driver
            .read_at(&file, Backing::from(Vec::with_capacity(4)), 0)
            .expect("the test driver has room");
        let id = hold(&mut driver, &read);
        assert_eq!(held(&mut driver, id).expect("the read works"), 4);
        // Hold the read through a caller deadline and then through an external wake.
        let clock = crate::clock::NativeClock::new(crate::time::Suspend::Pauses).unwrap();
        let end = clock.now().checked_add(Duration::from_millis(2)).unwrap();
        driver.wait_until(crate::time::Deadline::at(end), clock).unwrap();
        assert!(clock.now().as_nanos() >= end.as_nanos());
        wait_during(&mut driver, "a read");
        assert_eq!(posted(&mut driver, id).expect("the read works"), 4);
        let (read, _) = drive(&mut driver, read).expect("the driver runs");
        assert_eq!(read.expect("the read works"), 4);
        let slept = sleeps_of_a_wait(&mut driver, u64::MAX, Duration::from_millis(50));
        assert!(slept <= 3, "the wait slept {slept} times with no file operation");
    }
}

/// The modes of a driver that polls.
#[cfg(linux_kernel)]
const POLLED: [FileWait; 2] = [
    FileWait::Polled,
    FileWait::PolledOn {
        cpu: 0,
        idle: Duration::from_millis(1),
    },
];

/// The block device of the tests that poll. The poll queue of `null_blk` ends a command only when
/// something polls for it.
#[cfg(linux_kernel)]
fn polled_device() -> PathBuf {
    let name = std::env::var("RSASYNC_POLLED").expect("RSASYNC_POLLED names the device");
    Path::new("/dev").join(name)
}

/// Writes and reads blocks of the direct file `path` in each mode that polls. `polling` gives how its
/// transfers end on the device of the file.
#[cfg(linux_kernel)]
fn polled_transfers(path: &Path, polling: fn(Device) -> Polling) {
    for mode in POLLED {
        let mut driver = driver(Config::new().file_wait(mode));
        let options = writable().read(true).cache(Cache::Direct);
        let file = open(&mut driver, path, options);
        let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
        let mut pool = driver.register_file_pool(file_pool(&budget, 3)).unwrap();
        let mut plain = file_pool(&budget, 2).into_plain();
        let block = |mut loan: WriteLoan<Backing>, start| {
            loan.fill_from(&numbered(start, 4096));
            Lease::from(loan.into_inner())
        };

        let first = block(WriteLoan::new(pool.acquire().unwrap()), 1);
        let first = driver.write_at(&file, first, 0, WriteMode::Plain).unwrap();
        let regions = [2, 3].map(|start| block(WriteLoan::new(plain.acquire().unwrap()), start));
        let regions = Regions::from(Vec::from(regions));
        let second = driver
            .write_vectored_at(&file, regions, 4096, WriteMode::DataSync)
            .unwrap();
        assert_eq!(drive(&mut driver, first).unwrap().0.unwrap(), 4096);
        assert_eq!(drive(&mut driver, second).unwrap().0.unwrap(), 8192);

        let reads = [(0, 1), (4096, 2), (8192, 3)].map(|(offset, start)| {
            let read = driver.read_at(&file, pool.acquire().unwrap(), offset).unwrap();
            (read, start)
        });
        for (read, start) in reads {
            let (count, buffer) = drive(&mut driver, read).unwrap();
            assert_eq!(count.unwrap(), 4096);
            assert_eq!(buffer.bytes(), numbered(start, 4096));
        }
        let device = driver.file_device(&file).unwrap();
        let device = drive(&mut driver, device).unwrap().unwrap();
        let ends = (driver.file_polling(&file), device);
        assert_eq!(ends, (polling(device), device), "{mode:?} on {}", path.display());
    }
}

/// On a device with no poll queue, such as the disk of a test host, a driver that polls moves the bytes
/// with interrupts, and the file tells why. A driver that does not poll says so.
#[cfg(linux_kernel)]
#[test]
fn a_file_on_a_device_with_no_poll_queue_uses_interrupts_and_tells_why() {
    let scratch = Scratch::new("polled");
    let path = scratch.join("data");
    polled_transfers(&path, |device| {
        let block = alloc::format!("/sys/dev/block/{}:{}", device.major, device.minor);
        let polls = ["queue/io_poll", "../queue/io_poll"]
            .iter()
            .find_map(|file| fs::read_to_string(Path::new(&block).join(file)).ok());
        match polls.as_deref() {
            Some("1\n") => Polling::On,
            Some(_) => Polling::NoPollQueue,
            // Only a file system in memory or on other file systems has no block device.
            None => Polling::FileSystem,
        }
    });
    let direct = OpenOptions::new().cache(Cache::Direct);
    let mut interrupts = driver(Config::new());
    let file = open(&mut interrupts, &path, direct);
    assert_eq!(interrupts.file_polling(&file), Polling::Off);
}

/// On a device with a poll queue, the transfers of the device itself and of ext4 and XFS end with a poll.
/// exFAT has no poll, so its transfers end with interrupts.
#[cfg(linux_kernel)]
#[test]
#[ignore = "overwrites a block device with a poll queue, which only root can do"]
fn polled_transfers_move_their_bytes_on_each_file_system() {
    let device = polled_device();
    polled_transfers(&device, |_| Polling::On);
    for (file_system, polling) in [
        (FileSystem::Ext4, (|_| Polling::On) as fn(Device) -> Polling),
        (FileSystem::Xfs, |_| Polling::On),
        (FileSystem::ExFat, |_| Polling::FileSystem),
    ] {
        let volume = Volume::on(file_system, device.to_str().unwrap().into());
        polled_transfers(&volume.path().join("data"), polling);
    }
}

/// The buffer of a dropped or forgotten transfer returns only after a poll found its end, and a teardown
/// polls until then.
#[cfg(linux_kernel)]
#[test]
#[ignore = "needs a block device with a poll queue, which only root can open"]
#[expect(clippy::mem_forget, reason = "the test forgets futures")]
fn an_abandoned_polled_read_keeps_its_buffer_until_its_completion() {
    let options = OpenOptions::new().cache(Cache::Direct);
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    for mode in POLLED {
        for forgotten in [false, true] {
            let mut driver = driver(Config::new().file_wait(mode).delivery(Delivery::Controlled));
            let file = open(&mut driver, &polled_device(), options);
            let mut pool = driver.register_file_pool(file_pool(&budget, 1)).unwrap();
            let read = driver.read_at(&file, pool.acquire().unwrap(), 0).unwrap();
            let id = hold(&mut driver, &read);
            if forgotten {
                mem::forget(read);
            } else {
                drop(read);
            }
            assert_eq!(posted(&mut driver, id).unwrap(), 4096);
            pool.acquire().unwrap_err();
            if forgotten {
                driver.teardown().unwrap();
            } else {
                while driver.turn().unwrap().more() {}
            }
            pool.acquire().unwrap();
        }
        let mut driver = driver(Config::new().file_wait(mode));
        let file = open(&mut driver, &polled_device(), options);
        let mut pool = driver.register_file_pool(file_pool(&budget, 2)).unwrap();
        for offset in [0, 4096] {
            mem::forget(driver.read_at(&file, pool.acquire().unwrap(), offset).unwrap());
        }
        assert_eq!(driver.teardown().unwrap().cancelled(), 2);
        let _both = [pool.acquire().unwrap(), pool.acquire().unwrap()];
    }
}

/// The backends of this system that run the cases of the file-system table on each volume.
#[cfg(linux_kernel)]
const BACKENDS: [Backend; 2] = [Backend::Kernel, Backend::Epoll];
#[cfg(target_vendor = "apple")]
const BACKENDS: [Backend; 1] = [Backend::Kqueue];
#[cfg(target_os = "windows")]
const BACKENDS: [Backend; 2] = [Backend::Iocp, Backend::IoRing];

/// Runs `cases` on each backend of this system, on a new volume of `file_system`.
fn on_volume(file_system: FileSystem, cases: fn(&Volume, Backend)) {
    let volume = Volume::new(file_system);
    VOLUME.set(Some(volume.path().to_path_buf()));
    for backend in BACKENDS {
        cases(&volume, backend);
    }
    VOLUME.set(None);
}

/// A preallocation keeps or extends the length and allocates its blocks, also while a write after
/// its end runs.
fn preallocation(backend: Backend) {
    a_preallocation_keeps_or_extends_the_length_and_allocates_its_blocks(backend);
    a_write_after_the_end_of_an_extending_allocation_keeps_each_byte(backend);
}

/// A punched hole reads as zeros, keeps the length, and frees its blocks, also inside blocks.
fn hole_punching(backend: Backend) {
    a_punched_hole_reads_as_zeros_keeps_the_length_and_frees_its_blocks(backend);
    an_unaligned_hole_reads_as_zeros_and_the_bytes_around_it_stay(backend);
}

/// A rename, an unlink, and the sync of their directory complete on a qualified file system.
fn durability(backend: Backend) {
    a_rename_an_unlink_and_a_directory_sync_complete(backend);
    file_syncs(backend, Ok(()));
}

const SYNCS: [SyncMode; 3] = [SyncMode::Data, SyncMode::All, SyncMode::Ordered];
const WRITES: [(usize, WriteMode); 2] = [(0, WriteMode::DataSync), (4096, WriteMode::Ordered)];

/// The driver and both workers must give the result of the table for the same volume.
fn file_syncs(backend: Backend, expected: Result<(), io::ErrorKind>) {
    let scratch = Scratch::new("syncs");
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("data"), writable());
    for (offset, mode) in WRITES {
        let write = driver
            .write_at(&file, Lease::from(numbered(offset, 4096)), offset as u64, mode)
            .unwrap();
        assert_eq!(drive(&mut driver, write).unwrap().0.unwrap(), 4096);
    }
    for mode in SYNCS {
        let sync = driver.sync(&file, mode).unwrap();
        drive(&mut driver, sync).unwrap().unwrap();
    }
    let close = driver.close_file(file).unwrap();
    drive(&mut driver, close).unwrap();
    assert_eq!(fs::read(scratch.join("data")).unwrap(), numbered(0, 8192));
    let open = driver.open_directory(&scratch.0).unwrap();
    let directory = drive(&mut driver, open).unwrap().unwrap();
    let sync = driver.sync_directory(&directory).unwrap();
    assert_eq!(
        drive(&mut driver, sync).unwrap().map_err(|error| error.kind()),
        expected
    );
    let close = driver.close_directory(directory).unwrap();
    drive(&mut driver, close).unwrap();
    #[cfg(movable_io)]
    worker_syncs(driver.report().backend(), &scratch, expected);
}

/// R512. Pass the mount path to each worker. Only the test thread has `VOLUME`.
#[cfg(movable_io)]
fn worker_syncs(backend: crate::driver::Backend, scratch: &Scratch, expected: Result<(), io::ErrorKind>) {
    use crate::runtime::{Runtime, WorkerId};

    macro_rules! check {
        ($surface:ident, $root:ident) => {
            async move {
                use crate::$surface::{Directory, File, rename};

                let path = $root.join(concat!(stringify!($surface), ".tmp"));
                let file = File::open(&path, writable()).unwrap().await.unwrap().unwrap();
                for (offset, mode) in WRITES {
                    let bytes = Lease::from(numbered(offset, 4096));
                    let (written, _) = file.write_at(bytes, offset as u64, mode).unwrap().await.unwrap();
                    assert_eq!(written.unwrap(), 4096);
                }
                for mode in SYNCS {
                    file.sync(mode).unwrap().await.unwrap().unwrap();
                }
                file.close().unwrap().await.unwrap();
                let target = $root.join(stringify!($surface));
                rename(&path, &target).unwrap().await.unwrap().unwrap();
                let directory = Directory::open(&$root).unwrap().await.unwrap().unwrap();
                let synced = directory.sync().unwrap().await.unwrap();
                assert_eq!(synced.map_err(|error| error.kind()), expected);
                directory.close().unwrap().await.unwrap();
                target
            }
        };
    }

    let runtime = Runtime::builder()
        .local_workers(1)
        .movable_workers(1)
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    let root = scratch.0.clone();
    let local = handle.spawn_on(WorkerId::new(0), move || check!(local, root)).unwrap();
    let root = scratch.0.clone();
    let movable = handle.spawn_movable(check!(movable, root)).unwrap();
    for task in [local, movable] {
        let path = task.join_blocking().unwrap();
        assert_eq!(fs::read(path).unwrap(), numbered(0, 8192));
    }
}

/// R533: many syncs of one file that start together each end with `Ok`, in two flushes: the
/// first, and one that serves each sync that waited for it.
pub(in crate::driver) fn syncs_that_start_together_each_end(backend: Backend) {
    let scratch = Scratch::new("together");
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("data"), writable());
    write(&mut driver, &file, &numbered(0, 4096), 0);
    let syncs: Vec<_> = (0..64).map(|_| driver.sync(&file, SyncMode::Data).unwrap()).collect();
    for sync in syncs {
        drive(&mut driver, sync).unwrap().unwrap();
    }
}

/// R533: a sync that starts while a flush of its file runs waits for the next flush, so it covers
/// each write that ended before it started. A group commit that gives it the result of the flush
/// that ran at its start ends it in the turn that ends that flush, and fails.
pub(in crate::driver) fn a_sync_that_starts_during_a_flush_waits_for_the_next_one(backend: Backend) {
    let scratch = Scratch::new("grouped");
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let file = open(&mut driver, &scratch.join("data"), writable());
    write(&mut driver, &file, &numbered(0, 4096), 0);
    let mut first = driver.sync(&file, SyncMode::Data).unwrap();
    let id = hold(&mut driver, &first);
    held(&mut driver, id).unwrap();
    let mut later = [SyncMode::Data, SyncMode::Ordered].map(|mode| driver.sync(&file, mode).unwrap());
    let mut cx = Context::from_waker(Waker::noop());
    driver.turn().unwrap();
    assert!(later.iter_mut().all(|sync| Pin::new(sync).poll(&mut cx).is_pending()));
    driver.control().unwrap().deliver(id).unwrap();
    driver.turn().unwrap();
    assert!(matches!(Pin::new(&mut first).poll(&mut cx), Poll::Ready(Ok(Ok(())))));
    assert!(
        later.iter_mut().all(|sync| Pin::new(sync).poll(&mut cx).is_pending()),
        "a sync took the result of the flush that ran at its start"
    );
    for sync in later {
        drive(&mut driver, sync).unwrap().unwrap();
    }
}

/// On a file system with no hole punching, a hole punch gives `Unsupported` and changes no byte.
fn a_hole_punch_refuses_with_unsupported_and_changes_no_byte(backend: Backend) {
    const LEN: usize = 1 << 16;
    let scratch = Scratch::new("no-holes");
    let mut driver = suite::driver(Config::new(), backend);
    let file = open(&mut driver, &scratch.join("data"), writable().read(true));
    write(&mut driver, &file, &numbered(0, LEN), 0);
    let punch = driver.punch_hole(&file, 1000, 20_000).unwrap();
    let punched = drive(&mut driver, punch).unwrap();
    assert_eq!(punched.unwrap_err().kind(), io::ErrorKind::Unsupported);
    let read = driver
        .read_at(&file, Backing::from(Vec::with_capacity(LEN)), 0)
        .unwrap();
    let (count, buffer) = drive(&mut driver, read).unwrap();
    assert_eq!((count.unwrap(), buffer.bytes()), (LEN, &numbered(0, LEN)[..]));
}

/// The cases of ext4, xfs, APFS, and NTFS, which the table qualifies for preallocation, hole
/// punching, and the sync of a directory. On Linux, a crash after the syncs also keeps each synced
/// byte and name.
fn qualified(volume: &Volume, backend: Backend) {
    preallocation(backend);
    hole_punching(backend);
    durability(backend);
    #[cfg(linux_kernel)]
    synced_bytes_and_names_stay_after_a_crash(volume, backend);
    #[cfg(not(linux_kernel))]
    let _ = volume;
}

/// The cases of ReFS, which has preallocation and hole punching, and no qualified sync of a
/// directory.
#[cfg(target_os = "windows")]
fn refs(_volume: &Volume, backend: Backend) {
    preallocation(backend);
    hole_punching(backend);
    file_syncs(backend, Err(io::ErrorKind::Unsupported));
}

/// The cases of HFS+, which has preallocation and the sync of a directory, and no hole punching.
#[cfg(target_vendor = "apple")]
fn hfs(_volume: &Volume, backend: Backend) {
    preallocation(backend);
    a_hole_punch_refuses_with_unsupported_and_changes_no_byte(backend);
    durability(backend);
}

/// The cases of exFAT, which has no hole punching on Linux, macOS, or Windows. Each sync of a file
/// gives `Ok`. The sync of a directory gives `Ok` on Linux, whose table qualifies it on each file
/// system, and `Unsupported` on macOS and Windows, whose tables do not qualify it on exFAT. Linux
/// before 7.1 has no `fallocate` on exFAT (`fs/exfat/file.c`), so a preallocation also gives
/// `Unsupported` there. The table does not qualify preallocation on exFAT on macOS and Windows.
fn exfat(_volume: &Volume, backend: Backend) {
    a_hole_punch_refuses_with_unsupported_and_changes_no_byte(backend);
    #[cfg(linux_kernel)]
    {
        file_syncs(backend, Ok(()));
        let scratch = Scratch::new("exfat");
        let mut driver = suite::driver(Config::new(), backend);
        let file = open(&mut driver, &scratch.join("data"), writable());
        for length in [Length::Keep, Length::Extend] {
            let allocate = driver.allocate(&file, 0, 1 << 20, length).unwrap();
            let allocated = drive(&mut driver, allocate).unwrap();
            assert_eq!(allocated.unwrap_err().kind(), io::ErrorKind::Unsupported);
        }
    }
    #[cfg(any(target_vendor = "apple", target_os = "windows"))]
    file_syncs(backend, Err(io::ErrorKind::Unsupported));
}

/// `FS_IOC_SHUTDOWN` (`_IOR('X', 125, __u32)`, `include/uapi/linux/fs.h`), which ext4 and xfs
/// have, and its flag `FS_SHUTDOWN_FLAGS_NOLOGFLUSH`: the file system stops at once and writes
/// nothing more, as at a power loss.
#[cfg(linux_kernel)]
const FS_IOC_SHUTDOWN: crate::ioctl::Request = (1 << 31) | 0x0004_587D;
#[cfg(linux_kernel)]
const FS_SHUTDOWN_FLAGS_NOLOGFLUSH: u32 = 2;

/// Stops the file system of `volume` as a power loss does.
#[cfg(linux_kernel)]
#[expect(unsafe_code, reason = "the call reads one flag word of the test")]
fn shut_down(volume: &Volume) {
    use std::os::fd::AsRawFd as _;

    let root = fs::File::open(volume.path()).unwrap();
    let flags = FS_SHUTDOWN_FLAGS_NOLOGFLUSH;
    // SAFETY: the call reads the flag word, which lives until the call returns.
    let stopped = unsafe { crate::ioctl::ioctl(root.as_raw_fd(), FS_IOC_SHUTDOWN, &raw const flags) };
    assert_eq!(stopped, 0, "{}", io::Error::last_os_error());
}

/// A sync of each mode, a data-sync write, and the sync of a directory after a create and after a
/// rename keep their bytes and names when the file system stops at once after them, as at a power
/// loss. A write and a rename after the last sync are lost, so the stop is a real crash.
#[cfg(linux_kernel)]
fn synced_bytes_and_names_stay_after_a_crash(volume: &Volume, backend: Backend) {
    let scratch = Scratch::new("crash");
    let bytes = numbered(0, 8192);
    let mut driver = suite::driver(Config::new(), backend);
    let mut files = Vec::new();
    for (name, sync) in [
        ("data", Some(SyncMode::Data)),
        ("all", Some(SyncMode::All)),
        ("through", None),
    ] {
        let file = open(&mut driver, &scratch.join(name), writable().create_new(true));
        let mode = sync.map_or(WriteMode::DataSync, |_| WriteMode::Plain);
        let write = driver.write_at(&file, Lease::from(bytes.clone()), 0, mode).unwrap();
        assert_eq!(drive(&mut driver, write).unwrap().0.unwrap(), bytes.len());
        if let Some(mode) = sync {
            let sync = driver.sync(&file, mode).unwrap();
            drive(&mut driver, sync).unwrap().unwrap();
        }
        files.push(file);
    }
    let open = driver.open_directory(&scratch.0).unwrap();
    let directory = drive(&mut driver, open).unwrap().unwrap();
    sync_directory(&mut driver, &directory);
    let rename = driver.rename(&scratch.join("data"), &scratch.join("renamed")).unwrap();
    drive(&mut driver, rename).unwrap().unwrap();
    sync_directory(&mut driver, &directory);
    // After the last sync: the crash loses both.
    write(&mut driver, &files[1], &numbered(8192, 4096), 8192);
    let rename = driver.rename(&scratch.join("through"), &scratch.join("lost")).unwrap();
    drive(&mut driver, rename).unwrap().unwrap();

    shut_down(volume);
    for file in files {
        let close = driver.close_file(file).unwrap();
        drive(&mut driver, close).unwrap();
    }
    let close = driver.close_directory(directory).unwrap();
    drive(&mut driver, close).unwrap();
    volume.unmount();
    volume.mount();
    assert_eq!(fs::read(scratch.join("renamed")).unwrap(), bytes);
    assert!(!scratch.join("data").exists());
    assert_eq!(fs::read(scratch.join("all")).unwrap(), bytes);
    assert_eq!(fs::read(scratch.join("through")).unwrap(), bytes);
    assert!(!scratch.join("lost").exists());
}

/// On ext4, preallocation, hole punching, and each sync give the results of the table, also
/// across a crash.
#[cfg(linux_kernel)]
#[test]
#[ignore = "mounts a volume on a loop device, which only root can do"]
fn on_ext4_space_and_syncs_give_the_results_of_the_table() {
    on_volume(FileSystem::Ext4, qualified);
}

/// On xfs, preallocation, hole punching, and each sync give the results of the table, also
/// across a crash.
#[cfg(linux_kernel)]
#[test]
#[ignore = "mounts a volume on a loop device, which only root can do"]
fn on_xfs_space_and_syncs_give_the_results_of_the_table() {
    on_volume(FileSystem::Xfs, qualified);
}

/// On APFS, preallocation, hole punching, and each sync give the results of the table.
#[cfg(target_vendor = "apple")]
#[test]
#[ignore = "attaches a disk image"]
fn on_apfs_space_and_syncs_give_the_results_of_the_table() {
    on_volume(FileSystem::Apfs, qualified);
}

/// On HFS+, preallocation and each sync give the results of the table, and a hole punch refuses
/// with `Unsupported`.
#[cfg(target_vendor = "apple")]
#[test]
#[ignore = "attaches a disk image"]
fn on_hfs_space_and_syncs_give_the_results_of_the_table() {
    on_volume(FileSystem::Hfs, hfs);
}

/// On NTFS, preallocation, hole punching, and each sync give the results of the table.
#[cfg(target_os = "windows")]
#[test]
#[ignore = "attaches a virtual disk, which only an administrator can do"]
fn on_ntfs_space_and_syncs_give_the_results_of_the_table() {
    on_volume(FileSystem::Ntfs, qualified);
}

/// On ReFS, preallocation, hole punching, and each sync of a file give the results of the table,
/// and a directory sync refuses with `Unsupported`.
#[cfg(target_os = "windows")]
#[test]
#[ignore = "attaches a virtual disk, which only an administrator can do"]
fn on_refs_space_and_syncs_give_the_results_of_the_table() {
    on_volume(FileSystem::Refs, refs);
}

/// On exFAT, a hole punch refuses with `Unsupported`, and preallocation and each sync give the
/// results of the table.
#[test]
#[cfg_attr(linux_kernel, ignore = "mounts a volume on a loop device, which only root can do")]
#[cfg_attr(target_vendor = "apple", ignore = "attaches a disk image")]
#[cfg_attr(
    target_os = "windows",
    ignore = "attaches a virtual disk, which only an administrator can do"
)]
fn on_exfat_a_hole_punch_refuses_with_unsupported_and_each_sync_gives_the_result_of_the_table() {
    on_volume(FileSystem::ExFat, exfat);
}
