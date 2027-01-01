use alloc::boxed::Box;
use alloc::rc::Rc;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::assert_matches;
#[cfg(unix)]
use core::ffi::c_int;
use core::future::pending;
use core::num::NonZeroU64;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll, Waker};
use std::sync::mpsc;
#[cfg(unix)]
use std::sync::{Barrier, Mutex};
use std::thread;

use super::topology::{Host, Quota};
use super::*;
use crate::capacity::Budget;
use crate::channel::oneshot;
#[cfg(unix)]
use crate::driver::plan::{Limit, RLIMIT_NOFILE, getrlimit, setrlimit};
#[cfg(unix)]
use crate::driver::tests::pipe;
use crate::driver::tests::{Log, recorded, taken};
use crate::driver::{Backend, Config};
#[cfg(linux_kernel)]
use crate::driver::{Cache, FileWait, OpenOptions, Polling};
#[cfg(unix)]
use crate::task::yield_now;
use crate::task::{JoinError, Reason, generator, spawn_local, with_driver};

fn budget() -> Budget {
    Budget::new(NonZeroU64::new(1 << 20).unwrap())
}

/// The directory that lists the open descriptors of this process.
#[cfg(unix)]
const DESCRIPTORS: &str = if cfg!(linux_kernel) { "/proc/self/fd" } else { "/dev/fd" };

/// The open descriptors of this process. The descriptor of the listing itself is closed again, so
/// it is not in the list.
#[cfg(unix)]
fn descriptors() -> Vec<u32> {
    let listed: Vec<u32> = std::fs::read_dir(DESCRIPTORS)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_str().unwrap().parse().unwrap())
        .collect();
    listed
        .into_iter()
        .filter(|fd| std::path::Path::new(&alloc::format!("{DESCRIPTORS}/{fd}")).exists())
        .collect()
}

/// The threads of this process: each thread ID with its name.
#[cfg(linux_kernel)]
fn threads() -> Vec<(String, String)> {
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let name = std::fs::read_to_string(entry.path().join("comm")).ok()?;
            Some((
                entry.file_name().to_string_lossy().into_owned(),
                String::from(name.trim()),
            ))
        })
        .collect()
}

/// The `schedstat` of the thread of this process named `name`: its nanoseconds on a CPU, its nanoseconds in the wait for
/// one, and the number of times that it got one.
#[cfg(all(linux_kernel, feature = "movable"))]
fn schedule(name: &str) -> Vec<u64> {
    let (id, _) = threads()
        .into_iter()
        .find(|(_, thread)| thread == name)
        .expect("the thread runs");
    let stat = std::fs::read_to_string(alloc::format!("/proc/self/task/{id}/schedstat")).unwrap();
    stat.split_whitespace().map(|field| field.parse().unwrap()).collect()
}

/// The CPU time of the thread of this process named `name`.
#[cfg(all(linux_kernel, feature = "movable"))]
fn cpu_time(name: &str) -> Duration {
    Duration::from_nanos(schedule(name)[0])
}

/// `sizeof(struct proc_threadinfo)` of `sys/proc_info.h` of the macOS 27.2 SDK. Its first two
/// fields are `pth_user_time` and `pth_system_time`, in nanoseconds, and its last field, `pth_name`,
/// of `MAXTHREADNAMESIZE` (64) bytes, starts at `NAME_OFFSET`.
#[cfg(target_os = "macos")]
const INFO_BYTES: usize = 112;
#[cfg(target_os = "macos")]
const NAME_OFFSET: usize = 48;

/// The handle and the `struct proc_threadinfo` of each thread of this process, from `proc_pidinfo`
/// of `libproc.h`. A thread that ended after the list is not in it.
#[cfg(target_os = "macos")]
#[expect(unsafe_code, reason = "the kernel writes at most the buffer that each call names")]
fn thread_infos() -> Vec<(u64, [u8; INFO_BYTES])> {
    /// `PROC_PIDTHREADINFO`: a `struct proc_threadinfo` of one thread.
    const THREAD_INFO: c_int = 5;
    /// `PROC_PIDLISTTHREADS`: the `uint64_t` handle of each thread.
    const LIST_THREADS: c_int = 6;
    unsafe extern "C" {
        /// `int proc_pidinfo(int pid, int flavor, uint64_t arg, void *buffer, int buffersize)`.
        fn proc_pidinfo(pid: c_int, flavor: c_int, arg: u64, buffer: *mut core::ffi::c_void, size: c_int) -> c_int;
    }
    let pid = c_int::try_from(std::process::id()).unwrap();
    let mut handles = [0_u64; 1024];
    let room = c_int::try_from(size_of_val(&handles)).unwrap();
    // SAFETY: the buffer is `room` writable bytes.
    let listed = unsafe { proc_pidinfo(pid, LIST_THREADS, 0, handles.as_mut_ptr().cast(), room) };
    assert!(listed > 0 && listed < room, "the list of threads fits");
    let count = usize::try_from(listed).unwrap() / size_of::<u64>();
    handles[..count]
        .iter()
        .filter_map(|&handle| {
            let mut info = [0_u8; INFO_BYTES];
            let size = c_int::try_from(INFO_BYTES).unwrap();
            // SAFETY: the buffer is `size` writable bytes. A thread that ended gives 0 bytes.
            let wrote = unsafe { proc_pidinfo(pid, THREAD_INFO, handle, info.as_mut_ptr().cast(), size) };
            (wrote == size).then_some((handle, info))
        })
        .collect()
}

/// The name in a `struct proc_threadinfo`.
#[cfg(target_os = "macos")]
fn thread_name(info: &[u8; INFO_BYTES]) -> String {
    core::ffi::CStr::from_bytes_until_nul(&info[NAME_OFFSET..])
        .map_or_else(|_| String::new(), |name| String::from(name.to_str().unwrap()))
}

/// The threads of this process: each thread ID with its name.
#[cfg(target_os = "macos")]
fn threads() -> Vec<(String, String)> {
    thread_infos()
        .iter()
        .map(|(handle, info)| (alloc::format!("{handle}"), thread_name(info)))
        .collect()
}

/// The CPU time of the thread of this process named `name`: its user and its system time.
#[cfg(all(target_os = "macos", feature = "movable"))]
fn cpu_time(name: &str) -> Duration {
    let (_, info) = thread_infos()
        .into_iter()
        .find(|(_, info)| thread_name(info) == name)
        .expect("the thread runs");
    let field = |at: usize| Duration::from_nanos(u64::from_ne_bytes(info[at..at + 8].try_into().unwrap()));
    field(0).saturating_add(field(8))
}

/// Waits until this process has no thread that `before` does not have. A joined thread can stay in
/// `/proc` for a short time: the join returns when the kernel clears the thread ID, early in the
/// exit of the thread, and the kernel removes the thread later. The bound is far above that time,
/// and a thread that never ends stays past it.
#[cfg(unix)]
fn assert_no_new_thread(before: &[(String, String)]) {
    let deadline = std::time::Instant::now() + core::time::Duration::from_secs(5);
    loop {
        let new: Vec<_> = threads()
            .into_iter()
            .filter(|thread| !before.contains(thread))
            .collect();
        if new.is_empty() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "threads of the failed start remain: {new:?}"
        );
        thread::sleep(core::time::Duration::from_millis(1));
    }
}

/// Runs `f` while a new descriptor of this process gets a number below `limit`.
#[cfg(unix)]
fn with_descriptor_limit<R>(limit: u64, f: impl FnOnce() -> R) -> R {
    with_limit(RLIMIT_NOFILE, limit, f)
}

/// Runs `f` while the soft limit of `resource` for this process is `limit`.
#[expect(unsafe_code, reason = "each call names one valid `rlimit`")]
#[cfg(unix)]
pub(crate) fn with_limit<R>(resource: c_int, limit: u64, f: impl FnOnce() -> R) -> R {
    let mut before = Limit { current: 0, max: 0 };
    // SAFETY: `before` is one writable `rlimit`.
    assert_eq!(unsafe { getrlimit(resource, &raw mut before) }, 0);
    let lowered = Limit {
        current: limit,
        max: before.max,
    };
    // SAFETY: `lowered` is one readable `rlimit`.
    assert_eq!(unsafe { setrlimit(resource, &raw const lowered) }, 0);
    let result = f();
    // SAFETY: `before` is one readable `rlimit`.
    assert_eq!(unsafe { setrlimit(resource, &raw const before) }, 0);
    result
}

/// The smallest limit below which exactly `free` descriptor numbers are free, with `open` open.
#[cfg(unix)]
fn limit_for(open: &[u32], free: usize) -> u64 {
    (0_u32..)
        .find(|limit| *limit as usize - open.iter().filter(|fd| *fd < limit).count() == free)
        .map(u64::from)
        .unwrap()
}

#[cfg(target_os = "linux")]
#[test]
fn a_first_spawn_at_the_file_limit_does_not_disable_later_spawns() {
    use crate::driver::ChildOptions;
    use crate::local::Child;

    let runtime = Runtime::builder().build().unwrap();
    runtime
        .block_on(async {
            with_driver((), |_, ()| ()).unwrap();
            let options = ChildOptions::new();
            let command = std::process::Command::new("true");
            let refused = with_descriptor_limit(0, || Child::spawn(command, options).err()).unwrap();
            assert_eq!(refused.reason(), driver::Reason::Unsupported);
            let spawn = Child::spawn(refused.into_inner(), options).unwrap();
            let mut child = spawn.await.unwrap().unwrap();
            assert!(child.wait().await.unwrap().unwrap().success());
        })
        .unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn an_adoption_at_the_file_limit_gives_the_child_and_its_pipe_back() {
    use std::process::{Command, Stdio};

    use crate::local::Child;

    let mut command = Command::new("sh");
    command.args(["-c", "read line; exit 7"]).stdin(Stdio::piped());
    let child = command.spawn().unwrap();
    let runtime = Runtime::builder().build().unwrap();
    runtime
        .block_on(async {
            with_driver((), |_, ()| ()).unwrap();
            let options = driver::ChildOptions::new();
            let refused = with_descriptor_limit(0, || Child::adopt(child, options).err()).unwrap();
            assert_eq!(refused.reason(), driver::Reason::Unsupported);
            let mut child = Child::adopt(refused.into_inner(), options).unwrap();
            drop(child.stdin.take().unwrap().unwrap());
            assert_eq!(child.wait().await.unwrap().unwrap().code(), Some(7));
        })
        .unwrap();
}

/// A large operation limit must fit even with no live I/O and no receive buffers.
/// The caller can use the same budget after either start fails.
#[test]
fn a_budget_that_cannot_hold_the_driver_tables_refuses_workers_and_first_io() {
    let budget = budget();
    let builder = || {
        Runtime::builder()
            .blocking(None)
            .receive_buffers(None)
            .task_slots(4)
            .timers(NonZeroU32::MIN, Duration::from_millis(1))
            .driver(Config::new().resources(16).operations(65_536))
            .budget(budget.clone())
    };
    let failure = builder().local_workers(1).build().unwrap_err();
    assert_matches!(
        failure.cause(),
        Cause::Worker {
            index: 0,
            error: WorkerError::Driver(driver::Error::Budget(_)),
        }
    );
    assert_eq!(budget.available(), budget.bound());

    let runtime = builder().build().unwrap();
    runtime.block_on(async {}).unwrap();
    let failed = runtime.block_on(async {
        assert!(with_driver((), |_, ()| ()).is_err());
    });
    assert_matches!(failed, Err(BlockOnError::Start(driver::Error::Budget(_))));
    drop(runtime);
    assert_eq!(budget.available(), budget.bound());
}

/// When two workers share a region, its first table can end while another still holds the memory.
/// A new region must keep its own charge across this release.
#[test]
fn a_shared_region_keeps_its_table_charges_until_the_last_table_leaves() {
    const LARGE: usize = 16 << 20;
    let budget = Budget::new(NonZeroU64::new(LARGE as u64 + 8192).unwrap());
    let mut space = Space::charged(&budget).unwrap();
    let first = space.room::<u64>(512).unwrap();
    let second = space.room::<u32>(1024).unwrap();
    let last = space.room::<u8>(LARGE).unwrap();
    drop(space);
    drop(first);
    budget.reserve(1).unwrap_err();
    drop(second);
    assert_eq!(budget.available(), 8192);
    drop(last);
    assert_eq!(budget.available(), budget.bound());
}

/// A lazy driver of `block_on` that the descriptor limit does not let start fails the owner: the
/// local call refuses with `Reason::NoDriver`, and `block_on` gives the error of the start, also
/// after its root ended. A task that is live then ends with `OwnerFailed`, not with the
/// `Cancelled` of the normal end.
#[test]
#[cfg(unix)]
fn a_lazy_driver_that_does_not_start_fails_block_on_and_each_live_task() {
    const EMFILE: i32 = 24;
    let runtime = Runtime::builder().build().unwrap();
    let refused = core::cell::Cell::new(None);
    let live = core::cell::RefCell::new(None);
    let failed = with_descriptor_limit(limit_for(&descriptors(), 0), || {
        runtime.block_on(async {
            live.replace(Some(spawn_local(pending::<()>()).unwrap()));
            let bind = crate::local::TcpListener::bind("127.0.0.1:0".parse().unwrap(), driver::TcpOptions::default());
            refused.set(bind.err().map(|refused| refused.reason()));
        })
    });
    assert_eq!(refused.get(), Some(driver::Reason::NoDriver));
    assert_matches!(
        failed,
        Err(BlockOnError::Start(driver::Error::System(error))) if error.raw_os_error() == Some(EMFILE)
    );
    let task = live.take().unwrap();
    assert_matches!(task.join_blocking(), Err(JoinError::OwnerFailed));
}

/// A worker that the descriptor limit leaves no room for its driver fails the start. The start
/// stops and joins each worker that started, reports the cleanup of each one, also of the failed one, and
/// leaves no thread, including the pool monitor.
#[test]
#[cfg(unix)]
fn a_worker_that_fails_stops_the_start_which_joins_each_worker() {
    const WORKERS: u32 = 4;
    const STARTED: u32 = 2;
    let before = descriptors().len();
    let runtime = Runtime::builder().local_workers(1).build().unwrap();
    let held = descriptors().len() - before;
    drop(runtime);
    assert!(held > 1, "a worker holds the descriptors of its driver");
    let threads_before = threads();
    // At most STARTED workers get each descriptor that a worker holds.
    let limit = limit_for(&descriptors(), held * STARTED as usize + held - 1);
    #[cfg(feature = "movable")]
    let builder = Runtime::builder()
        .local_workers(STARTED)
        .movable_workers(WORKERS - STARTED);
    #[cfg(not(feature = "movable"))]
    let builder = Runtime::builder().local_workers(WORKERS);
    // The start raises the soft limit, so the hard one goes down too, for the life of this process.
    let limit = Limit {
        current: limit,
        max: limit,
    };
    // SAFETY: `limit` is one readable `rlimit`.
    #[expect(unsafe_code, reason = "the call names one valid `rlimit`")]
    let lowered = unsafe { setrlimit(RLIMIT_NOFILE, &raw const limit) };
    assert_eq!(lowered, 0);
    let failure = builder.build().unwrap_err();
    let Cause::Worker {
        index: failed,
        error: WorkerError::Driver(_),
    } = failure.cause()
    else {
        panic!("{failure}");
    };
    let mut started = 0;
    for cleanup in failure.cleanup() {
        assert_eq!(
            (cleanup.worker().index(), cleanup.outcome()),
            (started, &Outcome::Joined)
        );
        started += 1;
    }
    assert!((failed + 1..=WORKERS).contains(&started));
    assert_no_new_thread(&threads_before);
}

/// The factory runs on the thread of its worker, which makes a future that holds an `Rc`. A spawn
/// beyond the free slots of the worker comes back with its factory.
fn a_factory_makes_its_future_on_its_worker_and_a_spawn_beyond_the_free_slots_comes_back(backend: Backend) {
    let runtime = Runtime::builder()
        .local_workers(2)
        .task_slots(1)
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    assert!(
        runtime
            .report()
            .workers()
            .iter()
            .all(|worker| worker.driver().backend() == backend)
    );
    let mut handle = runtime.handle().unwrap();
    let budget = budget();
    let (release, mut released) = oneshot::channel::<()>(&budget).unwrap();
    let held = handle
        .spawn_on(WorkerId::new(1), move || {
            let local = Rc::new(thread::current().name().map(String::from));
            async move {
                released.recv().await.unwrap();
                (*local).clone()
            }
        })
        .unwrap();
    let refused = handle.spawn_on(WorkerId::new(1), || async {}).unwrap_err();
    assert_eq!(refused.reason(), Reason::NoSlot);
    let _factory = refused.into_inner();
    let missing = handle.spawn_on(WorkerId::new(2), || async {}).unwrap_err();
    assert_eq!(missing.reason(), Reason::NoWorker);
    release.send(()).unwrap();
    assert_eq!(held.join_blocking().unwrap().as_deref(), Some("rsasync-local-1"));
}

#[test]
#[cfg(linux_kernel)]
fn a_factory_makes_its_future_on_its_worker_and_a_spawn_beyond_the_free_slots_comes_back_on_io_uring() {
    a_factory_makes_its_future_on_its_worker_and_a_spawn_beyond_the_free_slots_comes_back(Backend::IoUring);
}

#[test]
#[cfg(linux_kernel)]
fn a_factory_makes_its_future_on_its_worker_and_a_spawn_beyond_the_free_slots_comes_back_on_epoll() {
    a_factory_makes_its_future_on_its_worker_and_a_spawn_beyond_the_free_slots_comes_back(Backend::Epoll);
}

#[test]
#[cfg(target_os = "macos")]
fn a_factory_makes_its_future_on_its_worker_and_a_spawn_beyond_the_free_slots_comes_back_on_kqueue() {
    a_factory_makes_its_future_on_its_worker_and_a_spawn_beyond_the_free_slots_comes_back(Backend::Kqueue);
}

#[test]
#[cfg(target_os = "windows")]
fn a_factory_makes_its_future_on_its_worker_and_a_spawn_beyond_the_free_slots_comes_back_on_iocp() {
    a_factory_makes_its_future_on_its_worker_and_a_spawn_beyond_the_free_slots_comes_back(Backend::Iocp);
}

/// A cancel ends a factory spawn whether it comes before the worker calls the factory, which then
/// drops uncalled, or after the task runs.
#[test]
fn a_cancel_ends_a_factory_spawn_before_or_after_its_worker_places_it() {
    let runtime = Runtime::builder().local_workers(1).build().unwrap();
    let mut handle = runtime.handle().unwrap();
    // The first factory holds the worker in its call, so the next spawn waits.
    let (unblock, blocked) = mpsc::channel::<()>();
    let blocker = handle
        .spawn_on(WorkerId::new(0), move || {
            blocked.recv().unwrap();
            async {}
        })
        .unwrap();
    let called = Arc::new(AtomicBool::new(false));
    let early = handle
        .spawn_on(WorkerId::new(0), {
            let called = Arc::clone(&called);
            move || {
                called.store(true, Ordering::Relaxed);
                pending::<()>()
            }
        })
        .unwrap();
    early.cancel();
    unblock.send(()).unwrap();
    assert_matches!(early.join_blocking(), Err(JoinError::Cancelled));
    assert!(
        !called.load(Ordering::Relaxed),
        "a cancel that came first drops the factory uncalled"
    );
    blocker.join_blocking().unwrap();
    let (polled, mut started) = oneshot::channel::<()>(&budget()).unwrap();
    let late = handle
        .spawn_on(WorkerId::new(0), move || async move {
            polled.send(()).unwrap();
            pending::<()>().await;
        })
        .unwrap();
    started.recv_blocking().unwrap();
    late.cancel();
    assert_matches!(late.join_blocking(), Err(JoinError::Cancelled));
}

/// The first CPU of the physical core of `cpu`, from the topology files of the kernel: a list in
/// ascending order begins with it.
#[cfg(linux_kernel)]
fn first_sibling(cpu: u32) -> u32 {
    let path = alloc::format!("/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list");
    let siblings = std::fs::read_to_string(path).unwrap();
    siblings.trim().split([',', '-']).next().unwrap().parse().unwrap()
}

/// Each worker of `Dedicated` runs on one CPU, of a physical core that no other worker has, and its
/// thread reports the same CPU as the start.
#[test]
#[cfg(linux_kernel)]
fn dedicated_placement_pins_each_worker_to_one_cpu_of_its_own_physical_core() {
    let mut cores: Vec<u32> = sys::affinity().unwrap().iter().map(first_sibling).collect();
    cores.sort_unstable();
    cores.dedup();
    let workers = u32::try_from(cores.len()).unwrap();
    let runtime = Runtime::builder()
        .local_workers(workers)
        .placement(Placement::Dedicated, Selection::Strict)
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    let mut pinned = Vec::new();
    for (index, report) in (0..).zip(runtime.report().workers()) {
        let applied = report.placement().applied().unwrap().clone();
        assert_eq!(applied.len(), 1, "worker {index} runs on {applied:?}");
        let inside = handle
            .spawn_on(WorkerId::new(index), || async { sys::affinity().unwrap() })
            .unwrap();
        assert_eq!(inside.join_blocking().unwrap(), applied);
        pinned.push(first_sibling(applied.iter().next().unwrap()));
    }
    pinned.sort_unstable();
    assert_eq!(pinned, cores, "each worker has its own physical core");
}

/// A worker waits for a shared CPU for a short slice, and a child process that it starts competes with it as each other
/// process of the host does. Linux shows the slice of a thread since 6.12.
#[test]
#[cfg(linux_kernel)]
fn a_worker_has_a_short_slice_and_its_child_process_has_the_one_of_the_host() {
    let slice = |sched: &str| {
        let line = sched.lines().find(|line| line.starts_with("se.slice"))?;
        line.rsplit(' ').next()?.parse::<u64>().ok()
    };
    let own = || std::fs::read_to_string("/proc/thread-self/sched").unwrap_or_default();
    let Some(host) = slice(&own()) else { return };
    let runtime = Runtime::builder().local_workers(1).build().unwrap();
    let mut handle = runtime.handle().unwrap();
    let slices = handle
        .spawn_on(WorkerId::new(0), move || async move {
            let child = std::process::Command::new("cat").arg("/proc/self/sched").output();
            (slice(&own()), slice(&String::from_utf8_lossy(&child.unwrap().stdout)))
        })
        .unwrap();
    assert_eq!(slices.join_blocking().unwrap(), (Some(100_000), Some(host)));
}

/// A group of pinned workers gives each connection to the worker on whose CPU it arrives, while
/// each of these CPUs gets its share. When each connection arrives on one CPU, the kernel spreads
/// them again, so the other worker does not starve. A connection of a client on this host arrives
/// on the CPU of the client.
#[test]
#[cfg(linux_kernel)]
fn a_pinned_tcp_group_steers_the_connections_to_their_cpus_and_starves_no_worker() {
    use std::io::Read as _;

    let allowed = sys::affinity().unwrap();
    let mut cpus = allowed.iter();
    let cpus = [cpus.next().unwrap(), cpus.next().unwrap()];
    let runtime = Runtime::builder()
        .local_workers(2)
        .placement(Placement::Exact(cpus.into()), Selection::Strict)
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    let serve = |worker: WorkerId, mut listener: crate::local::TcpListener| async move {
        loop {
            let (mut stream, _peer) = listener.accept().unwrap().await.unwrap().unwrap();
            let name = alloc::vec![u8::try_from(worker.index()).unwrap()];
            stream.send(name.into()).unwrap().await.unwrap().0.unwrap();
        }
    };
    let loopback = "127.0.0.1:0".parse().unwrap();
    let group = runtime
        .block_on(handle.tcp_group(loopback, driver::TcpOptions::default(), serve))
        .unwrap()
        .unwrap();
    // The worker that serves a client on `cpu`.
    let connect = |cpu: u32| {
        let mut only = CpuSet::new();
        only.insert(cpu);
        sys::bind(&only).unwrap();
        let mut worker = [u8::MAX];
        let mut client = std::net::TcpStream::connect(group.local_addr()).unwrap();
        client.read_exact(&mut worker).unwrap();
        worker[0]
    };
    // The first decision comes after 64 connections. Each listener follows it at its next accept.
    for _ in 0..64 {
        let _workers = cpus.map(connect);
    }
    for _ in 0..32 {
        assert_eq!(cpus.map(connect), [0, 1]);
    }
    for _ in 0..256 {
        connect(cpus[0]);
    }
    let other = (0..100).filter(|_| connect(cpus[0]) == 1).count();
    assert!(other >= 20, "worker 1 got {other} of 100 connections");
}

/// An exact CPU that is not in the CPU set of the process runs its worker unpinned with the
/// fallback in the report, and a strict selection refuses the plan before a worker starts.
#[test]
#[cfg(linux_kernel)]
fn an_exact_cpu_outside_the_cpu_set_runs_unpinned_and_a_strict_plan_refuses() {
    let allowed = sys::affinity().unwrap();
    let inside = allowed.iter().next().unwrap();
    let outside = allowed.iter().last().unwrap() + 1;
    let exact = || Placement::Exact([inside, outside].into());
    let runtime = Runtime::builder()
        .local_workers(2)
        .placement(exact(), Selection::Permissive)
        .build()
        .unwrap();
    let [first, second] = runtime.report().workers() else {
        panic!("two workers");
    };
    assert_eq!(
        first.placement().applied().map(|set| set.iter().collect()),
        Some(alloc::vec![inside])
    );
    assert_eq!(second.placement().applied(), None);
    assert_eq!(second.placement().fallback(), Some(Fallback::NotAllowed(outside)));
    drop(runtime);
    let threads_before = threads();
    let refused = Runtime::builder()
        .local_workers(2)
        .placement(exact(), Selection::Strict)
        .build()
        .unwrap_err();
    assert_matches!(
        refused.cause(),
        Cause::Plan(PlanError::Refused {
            worker: 1,
            fallback: Fallback::NotAllowed(cpu)
        }) if *cpu == outside
    );
    assert!(refused.cleanup().is_empty());
    assert_no_new_thread(&threads_before);
}

/// macOS has no CPU binding, and the runtime binds no thread on Windows: a placement that binds
/// runs its worker unpinned with its fallback in the report, and with a strict selection the start
/// fails.
#[test]
#[cfg(any(target_os = "macos", target_os = "windows"))]
fn a_placement_that_binds_runs_unpinned_and_a_strict_one_fails_the_start() {
    /// `ENOTSUP` of `sys/errno.h` of the macOS 27.2 SDK, and `ERROR_NOT_SUPPORTED` of `winerror.h`
    /// of the Windows 11 SDK.
    const ENOTSUP: i32 = if cfg!(target_os = "macos") { 45 } else { 50 };
    let start = |placement, selection| {
        Runtime::builder()
            .local_workers(1)
            .placement(placement, selection)
            .build()
    };
    let fallback = |placement| {
        let runtime = start(placement, Selection::Permissive).unwrap();
        let [worker] = runtime.report().workers() else {
            panic!("one worker");
        };
        assert_eq!(worker.placement().applied(), None);
        worker.placement().fallback()
    };
    assert_eq!(fallback(Placement::Dedicated), Some(Fallback::NoTopology));
    assert_eq!(fallback(Placement::Exact([0].into())), Some(Fallback::Refused(ENOTSUP)));
    assert_matches!(
        start(Placement::Dedicated, Selection::Strict).unwrap_err().cause(),
        Cause::Plan(PlanError::Refused {
            worker: 0,
            fallback: Fallback::NoTopology
        })
    );
    assert_matches!(
        start(Placement::Exact([0].into()), Selection::Strict).unwrap_err().cause(),
        Cause::Worker {
            index: 0,
            error: WorkerError::Placement(error)
        } if error.raw_os_error() == Some(ENOTSUP)
    );
}

/// A host of 16 CPUs: 8 physical cores with SMT siblings `c` and `c + 8`, two NUMA nodes, and
/// four cache domains of two cores each.
fn two_node_host() -> Host {
    let mut allowed = CpuSet::new();
    for cpu in 0..16 {
        allowed.insert(cpu);
    }
    Host {
        online: Some(allowed.clone()),
        allowed: Some(allowed),
        isolated: None,
        core: (0..16).map(|cpu| Some(cpu % 8)).collect(),
        domain: (0..16).map(|cpu| Some(cpu % 8 / 2 * 2)).collect(),
        node: (0..16).map(|cpu| Some(cpu % 8 / 4)).collect(),
        quota: Quota::None,
        network_interrupts: None,
    }
}

/// [`two_node_host`] with the interrupts of a network device on each CPU of core 0 (CPUs 0 and 8),
/// on one CPU of core 5 (CPU 5), and on CPU 20, which is not in the CPU set of the process.
fn network_host() -> Host {
    let mut network = CpuSet::new();
    for cpu in [0, 5, 8, 20] {
        network.insert(cpu);
    }
    Host {
        network_interrupts: Some(network),
        ..two_node_host()
    }
}

fn cpus(set: &CpuSet) -> Vec<u32> {
    set.iter().collect()
}

/// `Dedicated` gives each worker its own physical core while a core has no worker, also when a
/// network interrupt fires on each CPU of a core. In each round of siblings, the cores with no
/// interrupt CPU come first, then the other CPUs without an interrupt, then the interrupt CPUs.
#[test]
fn dedicated_placement_gives_each_worker_its_own_core_before_it_avoids_network_interrupts() {
    let order: Vec<u32> = placement::resolve(&Placement::Dedicated, Selection::Strict, 16, &network_host())
        .unwrap()
        .iter()
        .map(|plan| plan.resolved().unwrap().iter().next().unwrap())
        .collect();
    // Round 1: the six cores with no interrupt CPU in turn over the nodes and the domains, then CPU
    // 13 of core 5, then CPU 0 of core 0. Round 2: their siblings, then the interrupt CPUs 5 and 8.
    assert_eq!(order, [1, 4, 2, 6, 3, 7, 13, 0, 9, 12, 10, 14, 11, 15, 5, 8]);
}

/// `Dedicated` takes one CPU of each physical core first, in turn over the nodes and then over the
/// domains of each node, and the SMT siblings last. `Domain` spreads the workers over the domains
/// in proportion to their cores.
#[test]
fn the_plans_spread_over_nodes_and_domains_and_take_smt_siblings_last() {
    let host = two_node_host();
    let dedicated = placement::resolve(&Placement::Dedicated, Selection::Strict, 16, &host).unwrap();
    let order: Vec<u32> = dedicated
        .iter()
        .map(|plan| plan.resolved().unwrap().iter().next().unwrap())
        .collect();
    assert_eq!(order, [0, 4, 2, 6, 1, 5, 3, 7, 8, 12, 10, 14, 9, 13, 11, 15]);
    assert_eq!(dedicated[1].node(), Some(1));
    let domain = placement::resolve(&Placement::Domain, Selection::Strict, 6, &host).unwrap();
    let targets: Vec<Vec<u32>> = domain.iter().map(|plan| cpus(plan.resolved().unwrap())).collect();
    let domains = [[0, 1, 8, 9], [2, 3, 10, 11], [4, 5, 12, 13], [6, 7, 14, 15]];
    assert_eq!(
        targets,
        [
            &domains[0],
            &domains[1],
            &domains[2],
            &domains[3],
            &domains[0],
            &domains[1]
        ]
    );
    let too_many = placement::resolve(&Placement::Dedicated, Selection::Permissive, 17, &host);
    assert_matches!(
        too_many,
        Err(Cause::Plan(PlanError::TooFewCpus { workers: 17, cpus: 16 }))
    );
    let mut one_domain = host;
    one_domain.domain.fill(Some(0));
    let plans = placement::resolve(&Placement::Domain, Selection::Permissive, 2, &one_domain).unwrap();
    assert!(
        plans
            .iter()
            .all(|plan| plan.fallback() == Some(Fallback::OneDomain) && plan.resolved().is_none())
    );
}

/// The root completes while its task waits and while a receive that it started runs. `block_on`
/// cancels the task, waits for it, and releases the buffer of the receive before it returns. The
/// root forgets the future of the receive and never drops the reader, so no cancel request and no
/// close exists: only the teardown of `block_on` ends the receive.
#[expect(clippy::mem_forget, reason = "the test forgets a future, as a caller can")]
#[cfg(unix)]
fn block_on_returns_after_its_task_is_cancelled_and_its_receive_is_released(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    let log = Log::default();
    // The write end stays open, so the receive never completes by itself.
    let (read, _write) = pipe();
    let task = runtime
        .block_on(async {
            let local = Rc::new(());
            let task = spawn_local({
                let local = Rc::clone(&local);
                async move {
                    pending::<()>().await;
                    drop(local);
                }
            });
            // A drop of the reader would close the pipe, and the turns that wait for the task
            // would then end the receive before the teardown.
            let reader = Box::leak(Box::new(
                with_driver(read, |driver, read| driver.adopt_reader(read))
                    .unwrap()
                    .unwrap(),
            ));
            let receive = with_driver((), |driver, ()| driver.recv(reader, recorded(&log, 64)))
                .unwrap()
                .unwrap();
            // The root holds the `Rc` across an await. A drop of the future would request the
            // cancel of the receive, which the turns that wait for the task would end.
            yield_now().await;
            core::mem::forget(receive);
            drop(local);
            task
        })
        .unwrap();
    assert_eq!(taken(&log), ["released"], "the release came before block_on returned");
    assert_matches!(task.unwrap().join_blocking(), Err(JoinError::Cancelled));
}

#[test]
#[cfg(linux_kernel)]
fn block_on_returns_after_its_task_is_cancelled_and_its_receive_is_released_on_io_uring() {
    block_on_returns_after_its_task_is_cancelled_and_its_receive_is_released(Backend::IoUring);
}

#[test]
#[cfg(linux_kernel)]
fn block_on_returns_after_its_task_is_cancelled_and_its_receive_is_released_on_epoll() {
    block_on_returns_after_its_task_is_cancelled_and_its_receive_is_released(Backend::Epoll);
}

#[test]
#[cfg(target_os = "macos")]
fn block_on_returns_after_its_task_is_cancelled_and_its_receive_is_released_on_kqueue() {
    block_on_returns_after_its_task_is_cancelled_and_its_receive_is_released(Backend::Kqueue);
}

/// A root that only waits for a value from another thread makes no driver: it opens no descriptor,
/// and each driver opens some.
#[test]
#[cfg(unix)]
fn a_root_that_only_waits_starts_no_driver() {
    let runtime = Runtime::builder().build().unwrap();
    let before = descriptors();
    let (sender, mut receiver) = oneshot::channel::<u32>(&budget()).unwrap();
    let sending = thread::spawn(move || sender.send(7).unwrap());
    let (value, during) = runtime
        .block_on(async { (receiver.recv().await.unwrap(), descriptors()) })
        .unwrap();
    sending.join().unwrap();
    assert_eq!((value, during), (7, before));
}

/// The owner of `block_on` makes its driver at its first operation, and then waits in it. A wake
/// from a thread with no ring then ends that wait.
fn a_wake_from_another_thread_ends_the_wait_after_the_first_operation_made_the_driver(backend: Backend) {
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .build()
        .unwrap();
    let (sender, mut receiver) = oneshot::channel::<()>(&budget()).unwrap();
    let (made, wait) = mpsc::channel::<()>();
    let sending = thread::spawn(move || {
        wait.recv().unwrap();
        sender.send(()).unwrap();
    });
    let made_backend = runtime
        .block_on(async {
            let made_backend = with_driver((), |driver, ()| driver.report().backend()).unwrap();
            made.send(()).unwrap();
            receiver.recv().await.unwrap();
            made_backend
        })
        .unwrap();
    sending.join().unwrap();
    assert_eq!(made_backend, backend);
}

#[test]
#[cfg(linux_kernel)]
fn a_wake_from_another_thread_ends_the_wait_after_the_first_operation_made_the_driver_on_io_uring() {
    a_wake_from_another_thread_ends_the_wait_after_the_first_operation_made_the_driver(Backend::IoUring);
}

#[test]
#[cfg(linux_kernel)]
fn a_wake_from_another_thread_ends_the_wait_after_the_first_operation_made_the_driver_on_epoll() {
    a_wake_from_another_thread_ends_the_wait_after_the_first_operation_made_the_driver(Backend::Epoll);
}

#[test]
#[cfg(target_os = "macos")]
fn a_wake_from_another_thread_ends_the_wait_after_the_first_operation_made_the_driver_on_kqueue() {
    a_wake_from_another_thread_ends_the_wait_after_the_first_operation_made_the_driver(Backend::Kqueue);
}

#[test]
#[cfg(target_os = "windows")]
fn a_wake_from_another_thread_ends_the_wait_after_the_first_operation_made_the_driver_on_iocp() {
    a_wake_from_another_thread_ends_the_wait_after_the_first_operation_made_the_driver(Backend::Iocp);
}

#[test]
#[cfg(target_os = "windows")]
fn a_wake_from_another_thread_ends_the_wait_after_the_first_operation_made_the_driver_on_io_ring() {
    a_wake_from_another_thread_ends_the_wait_after_the_first_operation_made_the_driver(Backend::IoRing);
}

/// One value of a new generator of the owner of this thread.
fn draw() -> u64 {
    generator(b"draw\0\0\0\0").unwrap().next_u64()
}

/// Draws one value on each of two workers, and two in `block_on`.
fn draws(builder: Builder) -> Vec<u64> {
    let runtime = builder.local_workers(2).build().unwrap();
    let mut handle = runtime.handle().unwrap();
    let mut draws: Vec<u64> = (0..2)
        .map(|index| {
            let task = handle.spawn_on(WorkerId::new(index), || async { draw() }).unwrap();
            task.join_blocking().unwrap()
        })
        .collect();
    // Two calls on one owner give two children.
    let (first, second) = runtime.block_on(async { (draw(), draw()) }).unwrap();
    draws.extend([first, second]);
    draws
}

/// Two starts with one seed give each generator of each owner the same values, no two generators
/// of one start share a stream, and two starts with a seed from the system differ.
#[test]
fn one_seed_gives_each_generator_the_same_values_and_no_two_generators_share_a_stream() {
    let seed = [7; ChaCha20Rng::SEED_SIZE];
    let first = draws(Runtime::builder().seed(seed));
    assert_eq!(first, draws(Runtime::builder().seed(seed)));
    let mut distinct = first.clone();
    distinct.sort_unstable();
    distinct.dedup();
    assert_eq!(distinct.len(), first.len(), "{first:?}");
    assert_ne!(draws(Runtime::builder()), draws(Runtime::builder()));
}

/// Inline work shares one allowance across a yield. A wait renews it, also after the first I/O.
#[test]
fn a_root_renews_its_inline_budget_only_after_a_wait() {
    use crate::task::{root_waits, sleep, yield_now};

    let runtime = Runtime::builder().local_workers(1).build().unwrap();
    assert_eq!(root_waits(), None);
    for driver in [false, true] {
        runtime
            .block_on(async {
                assert_eq!(root_waits(), Some(0));
                if driver {
                    with_driver((), |_, ()| ()).unwrap();
                }
                yield_now().await;
                assert_eq!(root_waits(), Some(0));
                sleep(Duration::from_millis(50)).unwrap().await.unwrap();
                assert!(root_waits().unwrap() > 0);
            })
            .unwrap();
    }
    assert_eq!(root_waits(), None);
    let mut handle = runtime.handle().unwrap();
    let worker = handle.spawn_on(WorkerId::new(0), || async { root_waits() }).unwrap();
    assert_eq!(worker.join_blocking().unwrap(), None);
}

/// A timer that a root gives back belongs to the call that made it. It ends with that call, so the next call does not
/// wait for it.
#[test]
fn a_timer_that_a_root_gives_back_ends_with_its_call() {
    let runtime = Runtime::builder().build().unwrap();
    let kept = runtime.block_on(core::future::poll_fn(|_| {
        Poll::Ready(crate::task::sleep(Duration::from_secs(3600)).unwrap())
    }));
    let kept = kept.unwrap();
    assert_eq!(runtime.block_on(kept).unwrap(), Err(timer::Closed));
}

/// A runtime keeps the owner of a root for the next one. A runtime that moved to another thread runs its root there.
#[test]
fn a_runtime_that_ran_a_root_runs_the_next_one_on_another_thread() {
    let runtime = Runtime::builder().build().unwrap();
    let run =
        |runtime: &Runtime| runtime.block_on(async { spawn_local(async { thread::current().id() }).unwrap().await });
    assert_eq!(run(&runtime).unwrap().unwrap(), thread::current().id());
    let second = thread::spawn(move || (run(&runtime).unwrap().unwrap(), thread::current().id()));
    let (ran_on, spawned) = second.join().unwrap();
    assert_eq!(ran_on, spawned);
}

/// Asks for the driver when the teardown of `block_on` wakes it, and records whether the owner
/// refused.
#[cfg(unix)]
struct AsksForTheDriver(Mutex<Option<bool>>);

#[cfg(unix)]
impl alloc::task::Wake for AsksForTheDriver {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let refused = with_driver((), |_driver, ()| ()).is_err();
        *self.0.lock().unwrap() = Some(refused);
    }
}

/// The teardown of `block_on` ends a receive whose future the root forgot, and calls its waker. A
/// waker that then asks for the driver gets a refusal, and the owner makes no second driver.
#[test]
#[expect(clippy::mem_forget, reason = "the test forgets a future, as a caller can")]
#[cfg(unix)]
fn a_waker_that_the_teardown_calls_makes_no_second_driver() {
    let runtime = Runtime::builder().build().unwrap();
    let asks = Arc::new(AsksForTheDriver(Mutex::new(None)));
    let (read, _write) = pipe();
    runtime
        .block_on(async {
            let reader = Box::leak(Box::new(
                with_driver(read, |driver, read| driver.adopt_reader(read))
                    .unwrap()
                    .unwrap(),
            ));
            let mut receive = Box::pin(
                with_driver((), |driver, ()| {
                    driver.recv(reader, crate::buffer::Backing::from(Vec::with_capacity(64)))
                })
                .unwrap()
                .unwrap(),
            );
            let waker = Waker::from(Arc::clone(&asks));
            assert!(receive.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
            core::mem::forget(receive);
        })
        .unwrap();
    assert_eq!(*asks.0.lock().unwrap(), Some(true));
}

/// A waker of the root that the caller keeps after `block_on` returns holds no descriptor of the
/// driver of the call, and a wake then does nothing.
#[test]
#[cfg(unix)]
fn a_kept_waker_holds_no_descriptor_after_block_on_returns() {
    let runtime = Runtime::builder().build().unwrap();
    let before = descriptors().len();
    let waker = runtime
        .block_on(async {
            with_driver((), |_driver, ()| ()).unwrap();
            core::future::poll_fn(|cx| Poll::Ready(cx.waker().clone())).await
        })
        .unwrap();
    assert_eq!(descriptors().len(), before, "the descriptors of the driver closed");
    waker.wake();
}

/// A cancel handle of a factory spawn that the caller keeps after the task ended, and after the
/// runtime dropped, keeps its charge until it drops.
#[test]
fn a_kept_cancel_handle_of_a_factory_spawn_keeps_its_charge_until_it_drops() {
    let budget = Budget::new(NonZeroU64::new(DEFAULT_BUDGET).unwrap());
    let start = budget.available();
    let runtime = Runtime::builder()
        .local_workers(1)
        .budget(budget.clone())
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    // A cancel handle of an ended task holds nothing, so the task ends after the call that makes the handle.
    let (end, ended) = mpsc::channel();
    let task = handle
        .spawn_on(WorkerId::new(0), move || async move { ended.recv().unwrap() })
        .unwrap();
    let cancel = task.cancel_handle();
    end.send(()).unwrap();
    task.join_blocking().unwrap();
    drop((handle, runtime));
    assert!(budget.available() < start, "the kept cancel handle holds its charge");
    drop(cancel);
    assert_eq!(budget.available(), start);
}

/// Each refusal of the allocator gives `Allocation` with the factory, and keeps no memory on the
/// thread of the spawn. A factory spawn whose allocation aborts the process fails.
#[test]
fn a_factory_spawn_that_the_allocator_refuses_gives_its_factory_back() {
    use crate::table::tests::allocations::each_refusal;

    let budget = Budget::new(NonZeroU64::new(DEFAULT_BUDGET).unwrap());
    let runtime = Runtime::builder()
        .local_workers(1)
        .budget(budget.clone())
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    let before = budget.available();
    let refusals = each_refusal(|| {
        handle
            .spawn_on(WorkerId::new(0), || async { 7 })
            .map(drop)
            .map_err(|refused| (refused, budget.available()))
    });
    assert!(!refusals.is_empty());
    for ((refused, available), held) in refusals {
        assert_eq!((refused.reason(), available, held), (Reason::Allocation, before, 0));
        let _factory = refused.into_inner();
    }
}

/// Each refusal of the allocator in a start with no worker and no blocking service gives
/// `Cause::Allocation`, also the refusal of the default budget and of the facts of the host, and
/// keeps no memory. A start whose allocation aborts the process fails.
#[test]
fn a_start_that_the_allocator_refuses_gives_allocation() {
    use crate::table::tests::allocations::each_refusal;

    // `std::thread` aborts when the allocator refuses the memory of a new thread, so the start has
    // no worker and no blocking service, which each start threads.
    let refusals = each_refusal(|| Runtime::builder().local_workers(0).blocking(None).build().map(drop));
    assert!(!refusals.is_empty());
    for (failure, held) in refusals {
        assert_matches!(failure.cause(), Cause::Allocation);
        assert_eq!(held, 0);
    }
}

/// A service that expects 20,000 connections sets one number, and its worker has the slots, the tasks and the
/// timers for them. The start refuses a number that the process cannot have: a service that accepts fewer
/// leaves its clients in the backlog with no error.
#[test]
fn a_start_makes_room_for_the_connections_of_the_builder_or_refuses() {
    let start = |connections| {
        let connections = NonZeroU32::new(connections).unwrap();
        Runtime::builder().local_workers(1).connections(connections).build()
    };
    let runtime = start(20_000).unwrap();
    assert_eq!(runtime.report().connections(), 20_000);
    let spawned = runtime.block_on(async {
        let spawn = |_| spawn_local(crate::task::sleep(Duration::from_secs(3600)).ok()?).ok();
        (0..20_000).map_while(spawn).count()
    });
    assert_eq!(spawned.unwrap(), 20_000);
    let failure = start(u32::MAX).unwrap_err();
    assert_matches!(
        failure.cause(),
        Cause::Plan(PlanError::TooManyConnections {
            connections: u32::MAX,
            ..
        })
    );
}

/// In a control group with 64 MiB of memory, the default budget refuses work before the kernel kills
/// the process, and a start refuses a budget above the limit. The child of this test runs in the group.
#[test]
#[cfg(linux_kernel)]
#[ignore = "makes a control group, which needs root and a writable cgroup2 file system"]
fn the_default_budget_refuses_work_below_the_memory_limit_of_a_control_group() {
    const NAME: &str = "runtime::tests::the_default_budget_refuses_work_below_the_memory_limit_of_a_control_group";
    const CHILD: &str = "RSASYNC_SMALL_GROUP_CHILD";
    const LIMIT: u64 = 64 << 20;
    if std::env::var_os(CHILD).is_some() {
        let above = Budget::new(NonZeroU64::new(LIMIT + 1).unwrap());
        let failure = Runtime::builder().budget(above).build().unwrap_err();
        assert_matches!(
            failure.cause(),
            Cause::Plan(PlanError::BudgetAboveMemory { budget, memory: LIMIT, .. }) if *budget == LIMIT + 1
        );
        let runtime = Runtime::builder().task_slots(4096).build().unwrap();
        // Without a refusal, the tasks write 256 MiB.
        let refused = runtime.block_on(async {
            let mut tasks = Vec::new();
            while tasks.len() < 4096 {
                let task = spawn_local(async {
                    let written = [1_u8; 64 << 10];
                    pending::<()>().await;
                    core::hint::black_box(&written);
                });
                match task {
                    Ok(task) => tasks.push(task),
                    Err(refused) => return Some(refused.reason()),
                }
                yield_now().await;
            }
            None
        });
        assert_matches!(refused, Ok(Some(Reason::Budget(_))));
        return;
    }
    let group = std::path::PathBuf::from(alloc::format!("/sys/fs/cgroup/rsasync-test-{}", std::process::id()));
    std::fs::create_dir(&group).expect("root makes a control group");
    let _remove = core::mem::DropGuard::new(&group, |group| drop(std::fs::remove_dir(group)));
    std::fs::write(group.join("memory.max"), alloc::format!("{LIMIT}")).unwrap();
    let status = std::process::Command::new("/bin/sh")
        .args(["-c", "echo $$ > \"$0/cgroup.procs\" && exec \"$@\""])
        .arg(&group)
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", NAME, "--ignored"])
        .env(CHILD, "1")
        .status()
        .unwrap();
    assert!(status.success(), "{status}");
}

/// Each refusal of the allocator in the plans of `Dedicated`, with and without network CPUs, and of
/// `Domain` gives `Cause::Allocation`, and keeps no memory.
#[test]
fn a_plan_that_the_allocator_refuses_gives_allocation() {
    use crate::table::tests::allocations::each_refusal;

    let (host, network) = (two_node_host(), network_host());
    for (placement, workers, host) in [
        (Placement::Dedicated, 16, &host),
        (Placement::Dedicated, 16, &network),
        (Placement::Domain, 6, &host),
    ] {
        let refusals = each_refusal(|| placement::resolve(&placement, Selection::Strict, workers, host));
        assert!(!refusals.is_empty());
        for (cause, held) in refusals {
            assert_matches!(cause, Cause::Allocation);
            assert_eq!(held, 0);
        }
    }
}

/// Each refusal of the allocator in the setup of `block_on` keeps no memory and no charge, and polls
/// no root. So a root that its caller pinned runs in a later call. A second poll of the root after
/// its end panics.
#[test]
fn a_block_on_that_the_allocator_refuses_does_not_poll_its_root() {
    use crate::table::tests::allocations::each_refusal;

    let budget = Budget::new(NonZeroU64::new(DEFAULT_BUDGET).unwrap());
    let runtime = Runtime::builder()
        .local_workers(0)
        .budget(budget.clone())
        .build()
        .unwrap();
    // The blocking service of the runtime keeps its own charge.
    let before = budget.available();
    let mut root = core::pin::pin!(async { 7 });
    let refusals = each_refusal(|| match runtime.block_on(root.as_mut()) {
        Ok(output) => {
            assert_eq!(output, 7);
            Ok(())
        }
        Err(error) => Err((error, budget.available())),
    });
    assert!(!refusals.is_empty());
    for ((error, available), held) in refusals {
        assert_matches!(error, BlockOnError::Owner(_) | BlockOnError::Timers(_));
        assert_eq!((held, available), (0, before));
    }
}

/// The limit covers every handle, also with no local worker. A clone shares
/// the routes that the runtime published at startup.
#[test]
fn handles_share_one_limit_and_allocate_nothing() {
    use crate::table::tests::allocations::count;

    for locals in [0, 2] {
        let builder = Runtime::builder()
            .local_workers(locals)
            .oversubscription(Oversubscription::Allow)
            .handles(2);
        #[cfg(feature = "movable")]
        let builder = builder.movable_workers(1);
        let runtime = builder.build().unwrap();
        let before = count();
        let first = runtime.handle().unwrap();
        let second = first.try_clone().unwrap();
        assert_matches!(runtime.handle(), Err(HandleError::TooMany));
        assert_matches!(second.try_clone(), Err(HandleError::TooMany));
        drop(first);
        let _last = second.try_clone().unwrap();
        assert_eq!(count(), before);
    }
}

/// A waker of a user that panics.
struct Fail;

impl alloc::task::Wake for Fail {
    fn wake(self: Arc<Self>) {
        panic!("the waker failed");
    }
}

/// A timer calls the waker outside the task poll. Its panic fails the worker itself.
async fn fail_worker() {
    let clock = NativeClock::new(Suspend::Pauses).unwrap();
    let deadline = clock.now().checked_add(Duration::from_millis(20)).unwrap();
    let mut timer = task::timer(crate::time::Deadline::at(deadline)).unwrap();
    let waker = Waker::from(Arc::new(Fail));
    assert!(Pin::new(&mut timer).poll(&mut Context::from_waker(&waker)).is_pending());
    pending::<()>().await;
    drop(timer);
}

#[test]
fn shutdown_releases_the_peers_and_tasks_of_a_failed_worker() {
    let builder = Runtime::builder()
        .local_workers(2)
        .oversubscription(Oversubscription::Allow);
    #[cfg(feature = "movable")]
    let builder = builder.movable_workers(2);
    let runtime = builder.build().unwrap();
    let mut handle = runtime.handle().unwrap();
    let failed = handle.spawn_on(WorkerId::new(0), fail_worker).unwrap();
    assert_matches!(failed.join_blocking(), Err(JoinError::OwnerFailed));
    #[cfg(feature = "movable")]
    {
        let task = handle.spawn_movable(pending::<()>()).unwrap();
        // The survivor must run the next task. The last failure must end the pending one.
        for _ in 0..2 {
            let fail = handle.spawn_movable(async { spawn_local(fail_worker()) }).unwrap();
            let failed = fail.join_blocking().unwrap().unwrap();
            assert_matches!(failed.join_blocking(), Err(JoinError::OwnerFailed));
        }
        assert_matches!(task.join_blocking(), Err(JoinError::Cancelled));
        assert_eq!(handle.spawn_movable(async {}).unwrap_err().reason(), Reason::Closed);
        // Pool failure alone leaves the healthy local worker open.
        handle
            .spawn_on(WorkerId::new(1), || async {})
            .unwrap()
            .join_blocking()
            .unwrap();
    }
    let report = runtime.shutdown();
    assert_eq!(report.workers()[0].outcome(), &Outcome::Panicked);
    assert_eq!(report.workers()[1].outcome(), &Outcome::Joined);
    #[cfg(feature = "movable")]
    {
        assert_eq!(report.workers()[2].outcome(), &Outcome::Panicked);
        assert_eq!(report.workers()[3].outcome(), &Outcome::Panicked);
        assert_eq!(report.movable_cancelled(), 1);
    }
}

/// The last task of the pool ends at the shutdown, and the other worker waits for that end.
#[test]
#[cfg(feature = "movable")]
fn a_panic_of_the_waker_of_a_join_ends_no_movable_worker() {
    let runtime = Runtime::builder()
        .movable_workers(2)
        .oversubscription(Oversubscription::Allow)
        .build()
        .unwrap();
    let mut task = runtime.handle().unwrap().spawn_movable(pending::<()>()).unwrap();
    let waker = Waker::from(Arc::new(Fail));
    assert!(Pin::new(&mut task).poll(&mut Context::from_waker(&waker)).is_pending());
    let report = runtime.shutdown();
    assert!(
        report
            .workers()
            .iter()
            .all(|worker| *worker.outcome() == Outcome::Joined)
    );
}

/// The first poll needs the local task on the other lane to release a resource.
#[test]
#[cfg(feature = "movable")]
fn shutdown_cancels_local_tasks_before_the_pool_drains() {
    let runtime = Runtime::builder()
        .movable_workers(2)
        .oversubscription(Oversubscription::Allow)
        .build()
        .unwrap();
    let handle = runtime.handle().unwrap();
    let (resource, released) = mpsc::channel::<()>();
    let (polling, entered) = mpsc::channel();
    let held = handle
        .spawn_movable(async move {
            polling.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(3))
        })
        .unwrap();
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    let other = handle
        .spawn_movable(async move {
            spawn_local(async move {
                pending::<()>().await;
                drop(resource);
            })
        })
        .unwrap();
    let local = other.join_blocking().unwrap().unwrap();
    let report = runtime.shutdown();
    assert_matches!(held.join_blocking().unwrap(), Err(mpsc::RecvTimeoutError::Disconnected));
    assert_matches!(local.join_blocking(), Err(JoinError::Cancelled));
    assert_eq!(report.workers().iter().map(WorkerShutdown::cancelled).sum::<u32>(), 1);
}

/// Only thread exit drops the sender. The order of joins cannot hide an early exit.
async fn watch_exit(ready: mpsc::Sender<mpsc::Receiver<()>>) {
    std::thread_local! {
        static EXIT: Cell<Option<mpsc::Sender<()>>> = const { Cell::new(None) };
    }
    let (sender, exit) = mpsc::channel();
    EXIT.set(Some(sender));
    ready.send(exit).unwrap();
    pending::<()>().await;
}

#[test]
fn workers_stay_until_the_last_local_poll_ends() {
    const LIMIT: Duration = Duration::from_secs(5);
    let builder = Runtime::builder()
        .local_workers(2)
        .grace_period(Duration::ZERO)
        .oversubscription(Oversubscription::Allow);
    #[cfg(feature = "movable")]
    let builder = builder.movable_workers(1);
    let runtime = builder.build().unwrap();
    let mut handle = runtime.handle().unwrap();
    let (ready, started) = mpsc::channel();
    #[cfg(feature = "movable")]
    let pool_ready = ready.clone();
    let local = handle.spawn_on(WorkerId::new(0), move || watch_exit(ready)).unwrap();
    let local_exit = started.recv_timeout(LIMIT).unwrap();
    #[cfg(feature = "movable")]
    let movable = handle.spawn_movable(watch_exit(pool_ready)).unwrap();
    #[cfg(feature = "movable")]
    let movable_exit = started.recv_timeout(LIMIT).unwrap();
    let (release, wait) = mpsc::channel();
    let (polling, entered) = mpsc::channel();
    let held = handle
        .spawn_on(WorkerId::new(1), move || async move {
            polling.send(()).unwrap();
            wait.recv_timeout(LIMIT).unwrap();
            assert_eq!(spawn_local(async {}).unwrap_err().reason(), Reason::Closed);
        })
        .unwrap();
    entered.recv_timeout(LIMIT).unwrap();
    let prior = handle.spawn_on(WorkerId::new(1), pending::<()>).unwrap();
    prior.cancel();
    let queued = handle
        .spawn_on(WorkerId::new(1), || -> core::future::Ready<()> {
            panic!("shutdown called a queued factory");
        })
        .unwrap();
    let stop = thread::spawn(move || runtime.shutdown());
    assert_matches!(local.join_blocking(), Err(JoinError::Cancelled));
    #[cfg(feature = "movable")]
    assert_matches!(movable.join_blocking(), Err(JoinError::Cancelled));
    let early = local_exit.recv_timeout(Duration::from_millis(150));
    #[cfg(feature = "movable")]
    let pool = movable_exit.try_recv();
    release.send(()).unwrap();
    held.join_blocking().unwrap();
    assert_matches!(prior.join_blocking(), Err(JoinError::Cancelled));
    assert_matches!(queued.join_blocking(), Err(JoinError::Cancelled));
    let report = stop.join().unwrap();
    assert_eq!(
        report.workers()[1].cancelled(),
        1,
        "only shutdown's cancellation counts"
    );
    assert_matches!(local_exit.try_recv(), Err(mpsc::TryRecvError::Disconnected));
    assert_matches!(early, Err(mpsc::RecvTimeoutError::Timeout));
    #[cfg(feature = "movable")]
    assert_matches!(pool, Err(mpsc::TryRecvError::Empty));
    assert!(!report.expired());
    assert!(
        report
            .workers()
            .iter()
            .all(|worker| worker.outcome() == &Outcome::Joined)
    );
}

#[test]
fn a_nested_shutdown_ends_in_a_poll_of_a_runtime_with_a_driver() {
    let inner = Runtime::builder().local_workers(1).build().unwrap();
    let (ready, started) = mpsc::channel();
    let task = inner
        .handle()
        .unwrap()
        .spawn_on(WorkerId::new(0), move || async move {
            ready.send(()).unwrap();
            pending::<()>().await;
        })
        .unwrap();
    started.recv_timeout(Duration::from_secs(5)).unwrap();
    let (finished, report) = mpsc::channel();
    let caller = thread::spawn(move || {
        Runtime::builder()
            .build()
            .unwrap()
            .block_on(async {
                with_driver((), |_, ()| ()).unwrap();
                finished.send(inner.shutdown()).unwrap();
            })
            .unwrap();
    });
    assert_eq!(
        report.recv_timeout(Duration::from_secs(5)).unwrap().workers()[0].cancelled(),
        1
    );
    caller.join().unwrap();
    assert_matches!(task.join_blocking(), Err(JoinError::Cancelled));
}

/// A local driver completes a receive after its last task ends. The movable consumer
/// takes the byte before it returns from the poll in which shutdown found it.
#[test]
#[cfg(feature = "movable")]
fn shutdown_drives_a_receive_for_a_poll_on_another_worker() {
    use crate::buffer::Buffer as _;
    use std::io::Write as _;

    struct Ready(mpsc::Sender<()>);
    impl alloc::task::Wake for Ready {
        fn wake(self: Arc<Self>) {
            self.0.send(()).unwrap();
        }
    }

    const LIMIT: Duration = Duration::from_secs(5);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let runtime = Runtime::builder()
        .local_workers(1)
        .movable_workers(1)
        .oversubscription(Oversubscription::Allow)
        .grace_period(Duration::MAX)
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    let (ready, wake) = mpsc::channel();
    let (send, take) = mpsc::channel();
    let provider = handle
        .spawn_on(WorkerId::new(0), move || async move {
            let mut stream = crate::movable::TcpStream::connect(address, driver::TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let waker = Waker::from(Arc::new(Ready(ready)));
            assert!(stream.poll_recv_selected(&mut Context::from_waker(&waker)).is_pending());
            send.send(stream).unwrap();
            pending::<()>().await;
        })
        .unwrap();
    let mut stream = take.recv_timeout(LIMIT).unwrap();
    let mut peer = listener.accept().unwrap().0;
    let (polling, entered) = mpsc::channel();
    let consumer = handle
        .spawn_movable(async move {
            polling.send(()).unwrap();
            wake.recv_timeout(LIMIT).unwrap();
            let Poll::Ready(Ok(Ok(data))) = stream.poll_recv_selected(&mut Context::from_waker(Waker::noop())) else {
                panic!("the local driver did not deliver the receive");
            };
            assert_eq!(data.bytes(), b"x");
        })
        .unwrap();
    entered.recv_timeout(LIMIT).unwrap();
    let stop = thread::spawn(move || runtime.shutdown());
    assert_matches!(provider.join_blocking(), Err(JoinError::Cancelled));
    peer.write_all(b"x").unwrap();
    consumer.join_blocking().unwrap();
    let report = stop.join().unwrap();
    assert!(!report.expired());
    assert!(
        report
            .workers()
            .iter()
            .all(|worker| worker.outcome() == &Outcome::Joined && worker.debt() == 0)
    );
}

/// A worker task that connects to `address` and waits for a receive that no byte ends.
fn waiting_receive(handle: &mut Handle, worker: u32, address: core::net::SocketAddr) -> JoinHandle<()> {
    handle
        .spawn_on(WorkerId::new(worker), move || async move {
            let mut stream = crate::local::TcpStream::connect(address, driver::TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let _received = stream
                .recv(crate::buffer::Backing::from(Vec::with_capacity(64)))
                .unwrap()
                .await;
        })
        .unwrap()
}

/// A shutdown cancels each task at once: the drop of a task closes its stream, which cancels its
/// receive, and the shutdown returns after each terminal event, inside the grace period. Each peer
/// then reads the end of the stream, and the report counts the cancelled tasks and no debt.
#[test]
fn a_shutdown_cancels_waiting_receives_and_returns_after_their_terminal_events() {
    use std::io::Read as _;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let runtime = Runtime::builder().local_workers(2).build().unwrap();
    let mut handle = runtime.handle().unwrap();
    let tasks = [0, 1].map(|worker| waiting_receive(&mut handle, worker, address));
    let mut peers = [(); 2].map(|()| listener.accept().unwrap().0);
    let report = runtime.shutdown();
    assert!(!report.expired(), "the receives did not end inside the grace period");
    for worker in report.workers() {
        assert_eq!(
            (worker.outcome(), worker.cancelled(), worker.debt()),
            (&Outcome::Joined, 1, 0)
        );
    }
    for peer in &mut peers {
        assert_eq!(
            peer.read(&mut [0; 8]).unwrap(),
            0,
            "the stream of a cancelled task stayed open"
        );
    }
    for task in tasks {
        assert_matches!(task.join_blocking(), Err(JoinError::Cancelled));
    }
}

/// A receive of the driver whose future a task forgets outlives the task. At the end of the grace
/// period, the worker cancels it, and the shutdown returns only after its terminal event: its
/// buffer then has its one release. Gives the time of the shutdown and its report.
#[expect(clippy::mem_forget, reason = "the test forgets a future, as a caller can")]
fn shutdown_with_a_forgotten_receive(builder: Builder) -> (Duration, Shutdown) {
    let log = Log::default();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let runtime = builder.local_workers(1).build().unwrap();
    let mut handle = runtime.handle().unwrap();
    let (submitted, submit) = mpsc::channel();
    let buffer = recorded(&log, 64);
    let task = handle
        .spawn_on(WorkerId::new(0), move || async move {
            let stream = std::net::TcpStream::connect(address).unwrap();
            let forgotten = crate::task::with_driver(buffer, |driver, buffer| {
                let mut stream = driver.adopt_stream(stream.into()).unwrap();
                core::mem::forget(driver.recv(&mut stream, buffer).unwrap());
            });
            forgotten.unwrap();
            submitted.send(()).unwrap();
        })
        .unwrap();
    let _peer = listener.accept().unwrap();
    submit.recv().unwrap();
    assert_matches!(task.join_blocking(), Ok(()));
    assert!(taken(&log).is_empty());
    let start = std::time::Instant::now();
    let report = runtime.shutdown();
    let elapsed = start.elapsed();
    assert_eq!(taken(&log), ["released"]);
    (elapsed, report)
}

/// With a grace period of the builder, the operation that outlives its task ends at that time: the
/// report counts it as debt.
#[test]
fn an_operation_that_outlives_its_task_ends_at_the_grace_period_of_the_builder() {
    const GRACE: Duration = Duration::from_millis(300);
    let (elapsed, report) = shutdown_with_a_forgotten_receive(Runtime::builder().grace_period(GRACE));
    assert!(
        elapsed >= GRACE,
        "the shutdown ended the receive before its grace period: {elapsed:?}"
    );
    assert!(report.expired());
    assert_eq!((report.workers()[0].debt(), report.workers()[0].cancelled()), (1, 0));
}

/// A stream of the worker whose zero-copy send of 4096 bytes waits for its release, with its
/// peer. The peer has the smallest receive buffer and reads no byte, and a copy send holds the
/// send queue, so the release waits for the peer.
#[cfg(linux_kernel)]
async fn stream_with_a_pending_release() -> (crate::local::TcpStream, crate::local::TcpStream, driver::Release) {
    use crate::buffer::Lease;
    use crate::local::{TcpListener, TcpStream};

    const FILL: usize = 64 << 10;
    let small = driver::TcpOptions {
        receive_buffer: Some(1),
        ..driver::TcpOptions::default()
    };
    let mut listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), small)
        .unwrap()
        .await
        .unwrap()
        .unwrap();
    let connect = TcpStream::connect(listener.local_addr(), driver::tests::large_send_buffer()).unwrap();
    let (peer, _) = listener.accept().unwrap().await.unwrap().unwrap();
    let mut stream = connect.await.unwrap().unwrap();
    let fill = stream.send(Lease::from(alloc::vec![0; FILL])).unwrap();
    assert_eq!(fill.await.unwrap().0.unwrap(), FILL, "the send queue is too small");
    let (send, release) = stream.send_zero_copy(Lease::from(alloc::vec![1; 4096])).unwrap();
    assert_eq!(send.await.unwrap().unwrap(), 4096);
    (stream, peer, release)
}

/// The drain limit of a stream that closes with a pending zero-copy release is the grace period
/// of the runtime. A worker with no other work wakes for it and resets the connection, so the
/// release comes while the peer reads no byte. The report of the worker counts the close and the
/// reset.
#[cfg(linux_kernel)]
fn a_sleeping_worker_resets_a_detached_stream_at_the_grace_period(backend: Backend) {
    use crate::buffer::Buffer as _;

    const GRACE: Duration = Duration::from_millis(300);
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .grace_period(GRACE)
        .local_workers(1)
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    let task = handle
        .spawn_on(WorkerId::new(0), || async {
            let (stream, _peer, release) = stream_with_a_pending_release().await;
            let start = std::time::Instant::now();
            stream.close().unwrap().await.unwrap();
            // No other event wakes this worker: only the drain limit ends its sleep.
            let (_, lease) = release.await.unwrap();
            (start.elapsed(), lease.bytes().len())
        })
        .unwrap();
    let (elapsed, len) = task.join_blocking().unwrap();
    assert!(
        elapsed >= GRACE && len == 4096,
        "the release came {elapsed:?} after the close"
    );
    let report = runtime.shutdown();
    let [worker] = report.workers() else {
        panic!("the runtime has one worker");
    };
    assert_eq!((worker.detached(), worker.resets()), (1, 1));
}

#[cfg(linux_kernel)]
#[test]
fn a_sleeping_worker_resets_a_detached_stream_at_the_grace_period_on_io_uring() {
    a_sleeping_worker_resets_a_detached_stream_at_the_grace_period(Backend::IoUring);
}

#[cfg(linux_kernel)]
#[test]
fn a_sleeping_worker_resets_a_detached_stream_at_the_grace_period_on_epoll() {
    a_sleeping_worker_resets_a_detached_stream_at_the_grace_period(Backend::Epoll);
}

/// A send queue that the budget of the runtime refuses is budget pressure for the driver of the
/// worker. It resets the stream that closed with a pending zero-copy release, so the release
/// comes while the peer reads no byte. The grace period ends no wait here: without the reset,
/// the test fails at its time limit.
#[cfg(linux_kernel)]
fn a_refused_send_queue_resets_a_detached_stream_before_its_drain_limit(backend: Backend) {
    let budget = Budget::new(NonZeroU64::new(DEFAULT_BUDGET).unwrap());
    let runtime = Runtime::builder()
        .driver(Config::new().backend(backend))
        .budget(budget.clone())
        .grace_period(Duration::from_secs(600))
        .local_workers(1)
        .build()
        .unwrap();
    let mut handle = runtime.handle().unwrap();
    let task = handle
        .spawn_on(WorkerId::new(0), move || async move {
            let (stream, mut peer, release) = stream_with_a_pending_release().await;
            stream.close().unwrap().await.unwrap();
            let limits = driver::SendLimits::default();
            let all = budget.reserve(budget.available()).unwrap();
            let refused = peer.set_send_limits(limits).unwrap_err();
            drop(all);
            release.await.unwrap();
            refused.reason()
        })
        .unwrap();
    assert_matches!(task.join_blocking(), Ok(driver::Reason::Budget));
    let report = runtime.shutdown();
    let [worker] = report.workers() else {
        panic!("the runtime has one worker");
    };
    assert_eq!((worker.detached(), worker.resets()), (1, 1));
}

#[cfg(linux_kernel)]
#[test]
fn a_refused_send_queue_resets_a_detached_stream_before_its_drain_limit_on_io_uring() {
    a_refused_send_queue_resets_a_detached_stream_before_its_drain_limit(Backend::IoUring);
}

#[cfg(linux_kernel)]
#[test]
fn a_refused_send_queue_resets_a_detached_stream_before_its_drain_limit_on_epoll() {
    a_refused_send_queue_resets_a_detached_stream_before_its_drain_limit(Backend::Epoll);
}

/// With no grace period of the builder, the operation that outlives its task ends 5 s after the
/// request.
#[test]
fn an_operation_that_outlives_its_task_ends_5_s_after_the_request_by_default() {
    let (elapsed, report) = shutdown_with_a_forgotten_receive(Runtime::builder());
    assert!(
        elapsed >= DEFAULT_GRACE,
        "the default grace period ended early: {elapsed:?}"
    );
    assert!(report.expired());
}

/// After the start of a shutdown, a spawn refuses with `Reason::Closed` and gives its factory back.
#[test]
fn a_spawn_after_the_start_of_a_shutdown_refuses_with_closed() {
    let builder = Runtime::builder()
        .local_workers(1)
        .oversubscription(Oversubscription::Allow);
    #[cfg(feature = "movable")]
    let builder = builder.movable_workers(1);
    let runtime = builder.build().unwrap();
    let mut handle = runtime.handle().unwrap();
    // Pause the shutdown between the close of the admission and the close of the local owners.
    runtime.lifecycle.close(Drain::Now);
    let local = handle.spawn_on(WorkerId::new(0), || async { 7 });
    #[cfg(feature = "movable")]
    let movable = handle.spawn_movable(async {});
    stop(runtime.lifecycle.routes());
    drop(runtime);
    #[cfg(feature = "movable")]
    assert_eq!(movable.unwrap_err().reason(), Reason::Closed);
    let refused = local.unwrap_err();
    assert_eq!(refused.reason(), Reason::Closed);
    let factory = refused.into_inner();
    let mut future = core::pin::pin!(factory());
    assert_eq!(
        future.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(7)
    );
}

/// Whether the process `pid` is a zombie, or `None` when no process has the ID: from `/proc` on
/// Linux, and from `ps` on macOS.
#[cfg(unix)]
fn zombie(pid: u32) -> Option<bool> {
    cfg_select! {
        linux_kernel => {
            let stat = std::fs::read_to_string(alloc::format!("/proc/{pid}/stat")).ok()?;
            Some(stat.contains(") Z "))
        }
        _ => {
            let pid = alloc::format!("{pid}");
            let output = std::process::Command::new("ps")
                .args(["-o", "stat=", "-p", &pid])
                .output()
                .unwrap();
            let state = String::from_utf8(output.stdout).unwrap();
            let state = state.trim();
            (!state.is_empty()).then(|| state.starts_with('Z'))
        }
    }
}

/// At the shutdown, a child with the kill policy dies and the driver reaps it, so its process entry
/// goes. A child with the keep policy runs on, and the report counts it.
#[test]
fn a_kill_child_dies_and_a_keep_child_runs_on_and_the_report_counts_it() {
    #[cfg(unix)]
    use std::process::Command;

    use crate::driver::{ChildOptions, End};

    #[cfg(target_os = "windows")]
    crate::driver::tests::run_role();
    let runtime = Runtime::builder().local_workers(1).build().unwrap();
    let mut handle = runtime.handle().unwrap();
    let (ids, received) = mpsc::channel();
    let _task = handle
        .spawn_on(WorkerId::new(0), move || async move {
            let mut children = [End::Kill, End::Keep].map(|end| {
                #[cfg(unix)]
                let command = {
                    let mut command = Command::new("sleep");
                    command.arg("600");
                    command
                };
                #[cfg(target_os = "windows")]
                let command = crate::driver::tests::role(
                    "runtime::tests::a_kill_child_dies_and_a_keep_child_runs_on_and_the_report_counts_it",
                    "sleep",
                );
                crate::local::Child::spawn(command, ChildOptions::new().end(end)).unwrap()
            });
            let mut held = Vec::new();
            for spawn in &mut children {
                let child = spawn.await.unwrap().unwrap();
                ids.send(child.id()).unwrap();
                held.push(child);
            }
            // The task holds both children until the shutdown cancels it.
            pending::<()>().await;
            drop(held);
        })
        .unwrap();
    let [killed, kept] = [(); 2].map(|()| received.recv().unwrap());
    let report = runtime.shutdown();
    #[cfg(unix)]
    {
        assert_eq!(zombie(killed), None, "the child of the kill policy was not reaped");
        assert_eq!(zombie(kept), Some(false), "the child of the keep policy ended");
        let killed = Command::new("kill")
            .args(["-9", &alloc::format!("{kept}")])
            .status()
            .unwrap();
        assert!(killed.success());
    }
    #[cfg(target_os = "windows")]
    {
        use crate::driver::tests::ends;

        let running = !ends(kept, 0, false);
        assert!(ends(kept, 10_000, true));
        assert!(running, "the child of the keep policy ended");
        assert!(ends(killed, 0, false), "the child of the kill policy still runs");
    }
    assert_eq!(report.workers()[0].kept(), 1);
}

/// The report of a plan gives the mode of each worker, and the CPUs that it shares with another
/// worker: none for workers pinned to two CPUs, and each CPU of the process for unpinned workers.
#[test]
#[cfg(all(linux_kernel, feature = "movable"))]
fn the_report_gives_the_mode_of_each_worker_and_the_cpus_that_it_shares() {
    let allowed = sys::affinity().unwrap();
    let pinned = allowed.iter().take(2).collect();
    for (placement, shared) in [
        (Placement::Exact(pinned), CpuSet::new()),
        (Placement::Unpinned, allowed),
    ] {
        let runtime = Runtime::builder()
            .local_workers(1)
            .movable_workers(1)
            .placement(placement, Selection::Strict)
            .build()
            .unwrap();
        let workers = runtime.report().workers();
        assert_eq!(
            workers.iter().map(WorkerReport::mode).collect::<Vec<_>>(),
            [Mode::Local, Mode::Movable]
        );
        assert!(workers.iter().all(|worker| *worker.shared() == shared));
    }
}

/// A plan with more workers than CPUs refuses before a worker starts, with both counts, and the
/// same plan starts when the builder allows oversubscription.
#[test]
#[cfg(linux_kernel)]
fn a_plan_with_more_workers_than_cpus_refuses_unless_the_builder_allows_oversubscription() {
    let cpus = sys::affinity().unwrap().len();
    #[cfg(feature = "movable")]
    let builder = || Runtime::builder().local_workers(cpus).movable_workers(1);
    #[cfg(not(feature = "movable"))]
    let builder = || Runtime::builder().local_workers(cpus + 1);
    let failure = builder().build().unwrap_err();
    assert_matches!(
        failure.cause(),
        Cause::Plan(PlanError::Oversubscribed { threads, cpus: usable }) if *threads == cpus + 1 && *usable <= cpus
    );
    assert!(failure.cleanup().is_empty(), "no worker started");
    let runtime = builder().oversubscription(Oversubscription::Allow).build().unwrap();
    assert_eq!(runtime.report().workers().len(), cpus as usize + 1);
}

/// The monitor of an idle movable pool waits with no deadline: after the last task ended, its CPU
/// time stops growing, and then it does not grow in 100 ms.
#[test]
#[cfg(all(unix, feature = "movable"))]
fn the_monitor_of_an_idle_movable_pool_uses_no_cpu() {
    const MONITOR: &str = "rsasync-monitor";
    let runtime = Runtime::builder().movable_workers(2).build().unwrap();
    let handle = runtime.handle().unwrap();
    assert_matches!(handle.spawn_movable(async {}).unwrap().join_blocking(), Ok(()));
    // The monitor looks a few more times after the last return of a worker from its park, and it
    // can wait for a CPU on a busy host.
    let end = std::time::Instant::now() + Duration::from_secs(5);
    let mut idle = cpu_time(MONITOR);
    loop {
        thread::sleep(Duration::from_millis(10));
        let now = cpu_time(MONITOR);
        if now == idle {
            break;
        }
        assert!(
            std::time::Instant::now() < end,
            "the monitor of the idle pool ran in each interval"
        );
        idle = now;
    }
    thread::sleep(Duration::from_millis(100));
    assert_eq!(cpu_time(MONITOR), idle, "the monitor of the idle pool ran");
    drop(handle);
    drop(runtime.shutdown());
}

/// A server with few requests does not pay for the monitor: the worker that takes a request stops the alarm before the
/// monitor wakes. A busy host can hold a worker for longer, so less than one wake for each request passes.
#[test]
#[cfg(all(linux_kernel, feature = "movable"))]
fn a_short_task_in_an_idle_movable_pool_does_not_wake_the_monitor() {
    const TASKS: u32 = 50;
    let runtime = Runtime::builder().movable_workers(2).build().unwrap();
    let handle = runtime.handle().unwrap();
    let wakes = || schedule("rsasync-monitor")[2];
    let before = wakes();
    for _ in 0..TASKS {
        thread::sleep(Duration::from_millis(3));
        assert_matches!(handle.spawn_movable(async {}).unwrap().join_blocking(), Ok(()));
    }
    let wakes = wakes() - before;
    assert!(wakes < TASKS.into(), "the monitor woke {wakes} times for {TASKS} tasks");
    drop(handle);
    drop(runtime.shutdown());
}

/// A local task and a movable task hand typed values to each other through bounded channels: the
/// local task sends a request with the sender of its reply, and the movable task replies.
#[test]
#[cfg(feature = "movable")]
fn a_local_task_and_a_movable_task_hand_typed_values_to_each_other() {
    let runtime = Runtime::builder().local_workers(1).movable_workers(1).build().unwrap();
    let mut handle = runtime.handle().unwrap();
    let channels = budget();
    let (requests, inbox) = crate::channel::mpmc::channel::<(u32, oneshot::Sender<String>)>(&channels, 4).unwrap();
    let server = handle
        .spawn_movable(async move {
            let mut served = 0;
            while let Ok((value, reply)) = inbox.recv().await {
                reply.send(alloc::format!("{}", value * 2)).unwrap();
                served += 1;
            }
            served
        })
        .unwrap();
    let client = handle
        .spawn_on(WorkerId::new(0), move || async move {
            let mut replies = Vec::new();
            for value in [1, 21] {
                let (reply, mut answer) = oneshot::channel(&channels).unwrap();
                requests.send((value, reply)).await.unwrap();
                replies.push(answer.recv().await.unwrap());
            }
            replies
        })
        .unwrap();
    assert_eq!(client.join_blocking().unwrap(), ["2", "42"]);
    assert_eq!(
        server.join_blocking().unwrap(),
        2,
        "the end of the client closes the channel"
    );
}

/// A shutdown with a receive in flight on a local worker and one on a movable worker returns one
/// report: each worker of each mode with no debt, the cancelled local task of its worker, and the
/// cancelled movable task. Each stream closes.
#[test]
#[cfg(all(unix, feature = "movable"))]
fn a_shutdown_with_receives_in_both_modes_returns_one_report_of_each_worker() {
    use std::io::Read as _;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let runtime = Runtime::builder().local_workers(1).movable_workers(2).build().unwrap();
    let mut handle = runtime.handle().unwrap();
    let local = waiting_receive(&mut handle, 0, address);
    let movable = handle
        .spawn_movable(async move {
            let mut stream = crate::movable::TcpStream::connect(address, driver::TcpOptions::default())
                .unwrap()
                .await
                .unwrap()
                .unwrap();
            let _received = stream
                .recv(crate::buffer::Backing::from(Vec::with_capacity(64)))
                .unwrap()
                .await;
        })
        .unwrap();
    let mut peers = [(); 2].map(|()| listener.accept().unwrap().0);
    let report = runtime.shutdown();
    assert!(!report.expired(), "the receives did not end inside the grace period");
    assert_eq!(report.workers().len(), 3);
    for (index, worker) in (0..).zip(report.workers()) {
        assert_eq!(worker.worker(), WorkerId::new(index));
        let cancelled = u32::from(index == 0);
        assert_eq!(
            (worker.outcome(), worker.cancelled(), worker.debt()),
            (&Outcome::Joined, cancelled, 0)
        );
    }
    assert_eq!(report.movable_cancelled(), 1);
    for peer in &mut peers {
        assert_eq!(
            peer.read(&mut [0; 8]).unwrap(),
            0,
            "the stream of a cancelled task stayed open"
        );
    }
    assert_matches!(local.join_blocking(), Err(JoinError::Cancelled));
    assert_matches!(movable.join_blocking(), Err(JoinError::Cancelled));
}

/// A full compute service refuses a job with its reason and gives the job back: its one thread
/// runs a job, and its one job slot holds that job.
#[test]
#[cfg(unix)]
fn a_full_compute_service_refuses_a_job_with_its_reason_and_gives_it_back() {
    let runtime = Runtime::builder()
        .local_workers(1)
        .compute(blocking::Config::new().threads(1).jobs(1).stack(256 << 10))
        .build()
        .unwrap();
    let handle = runtime.handle().unwrap();
    let compute = handle.compute().unwrap();
    let (release, wait) = mpsc::channel::<()>();
    let mut running = compute.submit(move || wait.recv().is_ok()).unwrap();
    let refused = compute.submit(|| 7).unwrap_err();
    assert_eq!(refused.reason(), blocking::Reason::Full);
    assert_eq!(refused.into_inner()(), 7, "the refused job comes back and runs");
    release.send(()).unwrap();
    assert!(running.wait_blocking().unwrap());
}

/// A shutdown ends the compute service after the workers, and it waits for the job that runs:
/// the job returns its result, the queued job does not run, and the report counts both.
#[test]
#[cfg(unix)]
fn a_shutdown_waits_for_the_running_compute_job_and_reports_the_jobs() {
    let runtime = Runtime::builder()
        .local_workers(1)
        .compute(blocking::Config::new().threads(1).jobs(2).stack(256 << 10))
        .build()
        .unwrap();
    let handle = runtime.handle().unwrap();
    let compute = handle.compute().unwrap();
    // The job runs, and the second job waits in the queue, before the test continues.
    let both = Arc::new(Barrier::new(2));
    let (submitter, job) = (compute.clone(), Arc::clone(&both));
    let mut running = compute
        .submit(move || {
            job.wait();
            // The two jobs hold each job slot, so a submission is refused as full until the
            // teardown stops the service. A fixed sleep ends before a slow stop of the workers.
            loop {
                match submitter.submit(|| ()) {
                    Err(refused) if refused.reason() == blocking::Reason::Full => {
                        thread::sleep(Duration::from_millis(1));
                    }
                    other => return other.map(drop).map_err(|refused| refused.reason()),
                }
            }
        })
        .unwrap();
    let mut queued = compute.submit(|| 2).unwrap();
    both.wait();
    let report = runtime.shutdown();
    let teardown = report.compute().unwrap();
    assert_eq!((teardown.running(), teardown.dropped()), (1, 1));
    assert_eq!(running.wait_blocking().unwrap(), Err(blocking::Reason::Ended));
    assert_matches!(queued.wait_blocking(), Err(blocking::Failed::Ended));
}

/// The plan counts the compute threads with the workers: one thread more than the CPUs refuses,
/// and a plan that fits reports its compute threads, which share each CPU of each worker.
#[test]
#[cfg(linux_kernel)]
fn the_plan_counts_the_compute_threads_with_the_workers_and_reports_them() {
    let allowed = sys::affinity().unwrap();
    let cpus = allowed.len();
    let compute = |threads| blocking::Config::new().threads(threads).stack(256 << 10);
    let failure = Runtime::builder()
        .local_workers(cpus - 1)
        .compute(compute(2))
        .build()
        .unwrap_err();
    assert_matches!(
        failure.cause(),
        Cause::Plan(PlanError::Oversubscribed { threads, .. }) if *threads == cpus + 1
    );
    let runtime = Runtime::builder()
        .local_workers(cpus - 1)
        .compute(compute(1))
        .build()
        .unwrap();
    assert_eq!(runtime.report().compute_threads(), 1);
    for worker in runtime.report().workers() {
        let cpus = worker.placement().resolved().unwrap_or(&allowed);
        assert_eq!(
            worker.shared(),
            cpus,
            "a compute thread can run on each CPU of the worker"
        );
    }
}

/// The workers of a runtime share one kernel thread that polls. The plan counts it as one busy thread,
/// and it binds no worker to its CPU.
#[test]
#[cfg(linux_kernel)]
fn the_plan_counts_the_one_kernel_thread_that_polls_and_binds_no_worker_to_its_cpu() {
    let allowed = sys::affinity().unwrap();
    let cpus = allowed.len();
    let cpu = allowed.iter().next().unwrap();
    let polled = Config::new().file_wait(FileWait::PolledOn {
        cpu,
        idle: Duration::from_millis(1),
    });
    let builder = || {
        Runtime::builder()
            .placement(Placement::Dedicated, Selection::Strict)
            .driver(polled)
    };
    let runtime = builder().local_workers(cpus - 1).build().unwrap();
    let report = runtime.report();
    assert_eq!(report.polled_cpu(), Some(cpu));
    for worker in report.workers() {
        assert!(!worker.placement().resolved().unwrap().contains(cpu), "{worker:?}");
    }
    let threads = runtime.block_on(async {
        let direct = OpenOptions::new().cache(Cache::Direct);
        let file = crate::local::file::File::open(&std::env::current_exe().unwrap(), direct).unwrap();
        assert_ne!(file.await.unwrap().unwrap().polling(), Polling::Off);
        let threads = threads().into_iter().filter(|(_, name)| name.starts_with("iou-sqp"));
        threads.count()
    });
    assert_eq!(threads.unwrap(), 1);
    // Last, because the kernel thread of the refused build can outlive the call.
    let failure = builder().local_workers(cpus).build().unwrap_err();
    assert_matches!(
        failure.cause(),
        Cause::Plan(PlanError::Oversubscribed { threads, .. }) if *threads == cpus + 1
    );
}

/// The size of the future of the stack test.
const LARGE: usize = 256 << 10;

/// A future of `LARGE` bytes, which is ready at its first poll. The poll reads its bytes, so no
/// build removes a copy of the future as unused.
struct Large([u8; LARGE]);

impl Future for Large {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        core::hint::black_box(&self.0);
        Poll::Ready(())
    }
}

/// A `Large` on the heap, so that its caller moves it one time.
fn large() -> Box<Large> {
    Box::new(Large([0; LARGE]))
}

/// Runs `call` on a thread named `entry`, whose stack has the room that one call of that entry
/// with a `Large` can use: `copies` times the future for the entry, two times the future for its
/// caller, which holds the future and the result that can give it back, and 192 KiB for the frames
/// that do not grow with the future, such as the start of the thread, the root that polls the
/// caller, and the start of a driver. Less than one future of that room stays free. So a call that
/// holds one more copy overflows the stack, and the process of the test aborts with the name of the
/// thread.
fn on_stack_of<T: Send + 'static>(entry: &str, copies: usize, call: impl FnOnce() -> T + Send + 'static) -> T {
    thread::Builder::new()
        .name(entry.into())
        .stack_size((copies + 2) * LARGE + (192 << 10))
        .spawn(call)
        .unwrap()
        .join()
        .unwrap()
}

/// Below the caller, `block_on` holds one copy of the root and `spawn_local` holds five copies.
#[test]
fn block_on_and_spawn_local_hold_few_copies_of_a_large_future_on_the_stack() {
    let runtime = Box::new(Runtime::builder().build().unwrap());
    let future = large();
    let (runtime, ran) = on_stack_of("Runtime::block_on", 1, move || {
        let ran = runtime.block_on(*future).is_ok();
        (runtime, ran)
    });
    assert!(ran, "the root ran");

    let future = large();
    let spawned = on_stack_of("spawn_local", 5, move || {
        runtime.block_on(async move { spawn_local(*future).is_ok() }).ok()
    });
    assert_eq!(spawned, Some(true));
}

/// Each movable spawn holds at most four copies of its future below the caller.
#[test]
#[cfg(feature = "movable")]
fn movable_spawns_hold_few_copies_of_a_large_future_on_the_stack() {
    let runtime = Box::new(Runtime::builder().movable_workers(1).build().unwrap());
    let handle = runtime.handle().unwrap();
    let future = large();
    let task = on_stack_of("Handle::spawn_movable", 4, move || handle.spawn_movable(*future).ok());
    assert_matches!(task.unwrap().join_blocking(), Ok(()));

    let future = large();
    // The runtime lives until the join: its drop cancels a task that the worker did not poll yet.
    let (runtime, task) = on_stack_of("spawn_movable", 4, move || {
        let task = runtime.block_on(async move { crate::task::spawn_movable(*future).ok() });
        (runtime, task.ok().flatten())
    });
    assert_matches!(task.unwrap().join_blocking(), Ok(()));

    let future = large();
    let (_runtime, task) = on_stack_of("spawn_movable_spread", 4, move || {
        let task = runtime.block_on(async move { crate::task::spawn_movable_spread(*future).ok() });
        (runtime, task.ok().flatten())
    });
    assert_matches!(task.unwrap().join_blocking(), Ok(()));
}
