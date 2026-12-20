//! The cost of the durability levels and of the group commit of the syncs of a file (R533), from a
//! loop that owns its driver. Run it on a quiet host, on the file system to measure:
//! `cargo bench --locked --bench durability -- <directory>`. Add `--ordered` to measure only
//! ordered syncs and the cost of sending the same call to the blocking service.
//!
//! 1. Depth 1: a 4 KiB write, then a sync of each level, against the bare call of the system after
//!    a `pwrite`: the median of each, in nanoseconds.
//! 2. `COMMITS` commits at a time on one file, each a 4 KiB write and a sync, against the same
//!    commits in turn: commits each second.

#![expect(clippy::print_stdout, reason = "a measurement prints its table")]

#[cfg(all(
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
use measure::main;

/// The driver needs Linux, macOS, or Windows, on x86_64 or aarch64.
#[cfg(not(all(
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn main() {
    println!("the driver needs Linux, macOS, or Windows, on x86_64 or aarch64");
}

/// The measurement, on each target of the driver.
#[cfg(all(
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod measure {
    use core::future::Future;
    use core::num::NonZeroU64;
    use core::pin::Pin;
    use core::task::{Context, Poll, Waker};
    use std::fs;
    use std::path::PathBuf;
    use std::time::Instant;

    use rsasync::blocking::{self, Service};
    use rsasync::buffer::Lease;
    use rsasync::capacity::Budget;
    use rsasync::driver::{Config, Driver, File, OpenOptions, Operation, SyncMode, WriteMode};

    /// The syncs of each median, and the commits of each rate.
    const SAMPLES: usize = 400;
    /// The commits that run at one time.
    const COMMITS: usize = 64;
    /// The bytes of each write.
    const BLOCK: usize = 4096;

    pub(super) fn main() {
        let directory = PathBuf::from(std::env::args().nth(1).unwrap_or_else(|| ".".to_owned()));
        let path = directory.join("rsasync-durability");
        let mut driver = Driver::new(Config::new()).expect("a driver starts");
        // On epoll and kqueue, each file call is a job of a blocking service.
        let budget = Budget::new(NonZeroU64::new(64 << 20).expect("the budget is not zero"));
        let service = Service::new(
            &budget,
            blocking::Config::new()
                .threads(8)
                .jobs(u32::try_from(4 * COMMITS).expect("the jobs fit")),
        )
        .expect("the service starts");
        driver.use_blocking(service.submitter());
        let open = driver
            .open_file(&path, OpenOptions::new().write(true).create_new(true))
            .expect("the driver has room");
        let file = drive(&mut driver, open)
            .expect("the operation ends")
            .expect("the call works");
        println!("backend {:?}", driver.report().backend());
        let bare = fs::OpenOptions::new().write(true).open(&path).expect("the file opens");
        let ordered = std::env::args().any(|arg| arg == "--ordered");
        let samples = if ordered { 10 * SAMPLES } else { SAMPLES };
        for (name, mode) in [("Ordered", SyncMode::Ordered), ("Data", SyncMode::Data)] {
            let mut driven = Vec::with_capacity(samples);
            let mut direct = Vec::with_capacity(samples);
            // Reverse the order of each pair to spread device drift over both paths.
            for index in 0..samples {
                for side in 0..2 {
                    if side == index % 2 {
                        bare_write(&bare);
                        direct.push(bare_sync(&bare, mode));
                        continue;
                    }
                    commit(&mut driver, &file, 0);
                    let start = Instant::now();
                    let sync = driver.sync(&file, mode).expect("the driver has room");
                    drive(&mut driver, sync)
                        .expect("the operation ends")
                        .expect("the call works");
                    driven.push(start.elapsed().as_nanos());
                }
            }
            println!(
                "sync {name} ({samples} pairs): driver {} ns, bare call {} ns",
                median(&mut driven),
                median(&mut direct)
            );
            if ordered {
                break;
            }
        }
        if ordered {
            handoff(&service, bare, samples);
        } else {
            drop(bare);
            rates(&mut driver, &file);
        }
        let close = driver.close_file(file).expect("the driver has room");
        drive(&mut driver, close).expect("the close ends");
        fs::remove_file(path).expect("the file goes");
    }

    /// Time the same sync inside one job. The caller waits on its reply without the driver.
    fn handoff(service: &Service, mut file: fs::File, samples: usize) {
        let submitter = service.submitter();
        let mut calls = Vec::with_capacity(samples);
        let mut costs = Vec::with_capacity(samples);
        for _ in 0..samples {
            bare_write(&file);
            let start = Instant::now();
            let (call, returned) = submitter
                .submit(move || (bare_sync(&file, SyncMode::Ordered), file))
                .expect("the service has room")
                .wait_blocking()
                .expect("the job ends");
            costs.push(start.elapsed().as_nanos() - call);
            calls.push(call);
            file = returned;
        }
        println!(
            "service: call {} ns, handoff {} ns",
            median(&mut calls),
            median(&mut costs)
        );
    }

    /// Compare one commit at a time with groups of commits.
    fn rates(driver: &mut Driver, file: &File) {
        let start = Instant::now();
        for index in 0..SAMPLES {
            commit(driver, file, index % COMMITS);
            let sync = driver.sync(file, SyncMode::Data).expect("the driver has room");
            drive(driver, sync)
                .expect("the operation ends")
                .expect("the call works");
        }
        let in_turn = rate(SAMPLES, start);
        let start = Instant::now();
        grouped(driver, file);
        println!(
            "{COMMITS} commits at a time: {:.0} commits/s, in turn {in_turn:.0} commits/s",
            rate(SAMPLES, start)
        );
    }

    /// One commit of a write, or the step of one.
    enum Step<'a> {
        Write(Operation<'a, (std::io::Result<usize>, Lease)>),
        Sync(Operation<'a, std::io::Result<()>>),
    }

    /// Runs `SAMPLES` commits with `COMMITS` of them at a time: each starts its sync when its write
    /// ends, and a new commit starts when one ends.
    fn grouped(driver: &mut Driver, file: &File) {
        let mut cx = Context::from_waker(Waker::noop());
        let mut steps: Vec<Option<Step<'_>>> = (0..COMMITS)
            .map(|slot| Some(Step::Write(write(driver, file, slot))))
            .collect();
        let (mut started, mut ended) = (COMMITS, 0);
        while ended < SAMPLES {
            let more = driver.turn().expect("a turn works").more();
            for (slot, step) in steps.iter_mut().enumerate() {
                *step = match step.take() {
                    Some(Step::Write(mut write)) => match Pin::new(&mut write).poll(&mut cx) {
                        Poll::Ready(written) => {
                            assert_eq!(written.expect("the write ends").0.expect("the write works"), BLOCK);
                            Some(Step::Sync(
                                driver.sync(file, SyncMode::Data).expect("the driver has room"),
                            ))
                        }
                        Poll::Pending => Some(Step::Write(write)),
                    },
                    Some(Step::Sync(mut sync)) => match Pin::new(&mut sync).poll(&mut cx) {
                        Poll::Ready(synced) => {
                            synced.expect("the operation ends").expect("the call works");
                            ended += 1;
                            (started < SAMPLES).then(|| {
                                started += 1;
                                Step::Write(write(driver, file, slot))
                            })
                        }
                        Poll::Pending => Some(Step::Sync(sync)),
                    },
                    None => None,
                };
            }
            if !more && ended < SAMPLES {
                driver.wait().expect("a wait works");
            }
        }
    }

    /// The write of one block at block `slot` of `file`.
    fn write<'a>(driver: &mut Driver, file: &'a File, slot: usize) -> Operation<'a, (std::io::Result<usize>, Lease)> {
        driver
            .write_at(
                file,
                Lease::from(vec![0x5a; BLOCK]),
                (slot * BLOCK) as u64,
                WriteMode::Plain,
            )
            .expect("the driver has room")
    }

    /// Writes one block at block `slot` of `file`.
    fn commit(driver: &mut Driver, file: &File, slot: usize) {
        let write = write(driver, file, slot);
        let (written, _) = drive(driver, write).expect("the write ends");
        assert_eq!(written.expect("the write works"), BLOCK);
    }

    /// Make one whole block dirty before starting the timer.
    fn bare_write(file: &fs::File) {
        #[cfg(unix)]
        std::os::unix::fs::FileExt::write_all_at(file, &[0x5a; BLOCK], 0).expect("the write ends");
        #[cfg(windows)]
        assert_eq!(
            std::os::windows::fs::FileExt::seek_write(file, &[0x5a; BLOCK], 0).expect("the write ends"),
            BLOCK
        );
    }

    /// The nanoseconds of the bare sync after one write.
    fn bare_sync(file: &fs::File, mode: SyncMode) -> u128 {
        let start = Instant::now();
        #[cfg(target_os = "macos")]
        {
            use std::os::fd::AsRawFd as _;
            #[expect(unsafe_code, reason = "the command takes no argument")]
            unsafe extern "C" {
                fn fcntl(fd: core::ffi::c_int, command: core::ffi::c_int, ...) -> core::ffi::c_int;
            }
            // `F_BARRIERFSYNC` and `F_FULLFSYNC` (`sys/fcntl.h`).
            let command = if mode == SyncMode::Ordered { 85 } else { 51 };
            // SAFETY: the command takes no argument.
            #[expect(unsafe_code, reason = "the command takes no argument")]
            let result = unsafe { fcntl(file.as_raw_fd(), command) };
            assert_eq!(result, 0);
        }
        #[cfg(all(unix, not(target_os = "macos")))]
        {
            let _ = mode;
            file.sync_data().expect("the sync ends");
        }
        #[cfg(windows)]
        {
            let _ = mode;
            file.sync_all().expect("the flush ends");
        }
        start.elapsed().as_nanos()
    }

    /// Polls `future` and drives `driver` until the future gives its output.
    fn drive<F: Future + Unpin>(driver: &mut Driver, mut future: F) -> F::Output {
        let mut cx = Context::from_waker(Waker::noop());
        // At depth one, a file call that still waits has already queued its work.
        let mut more = false;
        loop {
            if let Poll::Ready(output) = Pin::new(&mut future).poll(&mut cx) {
                return output;
            }
            if !more {
                driver.wait().expect("a wait works");
            }
            more = driver.turn_before_wait().expect("a turn works").more();
        }
    }

    /// The median of `samples`.
    fn median(samples: &mut [u128]) -> u128 {
        samples.sort_unstable();
        samples[samples.len() / 2]
    }

    /// The commits each second of `count` commits since `start`.
    fn rate(count: usize, start: Instant) -> f64 {
        count as f64 / start.elapsed().as_secs_f64()
    }
}
