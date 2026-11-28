//! The cost of a read of measured physical time, against its floor: one read of
//! `CLOCK_MONOTONIC_RAW`. A publisher must write the model file, so the read measures the model
//! and not the fallback to the kernel (`probe/run-time.sh`).
//!
//! Run it on a quiet host: `cargo bench --locked --bench measured_read -- <model file> <writer>`.

#![expect(clippy::print_stdout, reason = "a measurement prints its table")]

/// The reads of one cost sample.
#[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
const READS: u32 = 10_000_000;
/// The cost samples of each operation. The table gives their median.
#[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
const SAMPLES: usize = 7;

#[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
fn main() {
    use core::ffi::{c_int, c_long};
    use core::hint::black_box;
    use std::path::Path;
    use std::time::Instant;

    use rsasync::clock::MeasuredClock;

    #[repr(C)]
    struct Timespec {
        sec: c_long,
        nsec: c_long,
    }

    #[expect(unsafe_code, reason = "the C library gives this function")]
    unsafe extern "C" {
        fn clock_gettime(clock: c_int, time: *mut Timespec) -> c_int;
    }

    /// One read of `CLOCK_MONOTONIC_RAW` (4).
    #[expect(unsafe_code, reason = "the call writes only the `timespec` that it gets")]
    fn floor() -> c_long {
        let mut time = Timespec { sec: 0, nsec: 0 };
        // SAFETY: `time` is a valid `timespec` for the call to write.
        unsafe { clock_gettime(4, &raw mut time) };
        time.nsec
    }

    /// The median of [`SAMPLES`] costs of `operation`, in nanoseconds.
    fn median(mut operation: impl FnMut()) -> f64 {
        let mut costs: Vec<f64> = (0..SAMPLES)
            .map(|_| {
                let start = Instant::now();
                for _ in 0..READS {
                    operation();
                }
                start.elapsed().as_secs_f64() * 1e9 / f64::from(READS)
            })
            .collect();
        costs.sort_by(f64::total_cmp);
        costs[SAMPLES / 2]
    }

    let arguments: Vec<String> = std::env::args()
        .skip(1)
        .filter(|argument| argument != "--bench")
        .collect();
    let [model, writer] = arguments.as_slice() else {
        println!("usage: cargo bench --bench measured_read -- <model file> <writer>");
        return;
    };
    let writer = writer.parse().expect("the writer is a user ID");
    let clock = MeasuredClock::open(&[Path::new(model)], writer).expect("the model file opens");
    let source = clock.read().0.source();
    let floor = median(|| {
        black_box(floor());
    });
    let read = median(|| {
        black_box(clock.read());
    });
    println!("| Operation | ns |\n| --- | --- |");
    println!("| One read of CLOCK_MONOTONIC_RAW, the floor | {floor:.1} |");
    println!("| MeasuredClock::read, source {source:?} | {read:.1} |");
    println!("| Ratio | {:.2} |", read / floor);
}

/// Measured physical time needs Linux on x86_64 or aarch64.
#[cfg(not(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64"))))]
fn main() {
    println!("measured physical time needs Linux on x86_64 or aarch64");
}
