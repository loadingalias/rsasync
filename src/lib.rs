//! A dual async runtime. A local task stays on one worker, an idle worker can take a movable task, and
//! both share one budget and one shutdown. The I/O is completion I/O on owned buffers.
//!
//! Do not use it in production. Each minor version before 1.0 can change the API.
//!
//! ```
//! use rsasync::runtime::Runtime;
//!
//! let runtime = Runtime::builder().movable_workers(2).build()?;
//! let task = runtime.handle()?.spawn_movable(async { 2 + 2 })?;
//! assert_eq!(task.join_blocking()?, 4);
//! assert!(!runtime.shutdown().expired());
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! # Modules
//!
//! | Module | Use it to |
//! | --- | --- |
//! | `runtime` | Start the workers, run a root future on this thread, and stop them all |
//! | `task` | Spawn, join, and cancel tasks, and wait for their timers |
//! | `local`, `movable` | Use TCP, UDP, files, IPC streams, pipes, child processes, and signals in a local or in a movable task |
//! | [`buffer`] | Own the bytes of an operation, and share them with no copy |
//! | [`capacity`] | Bound memory and work with a budget and its permits |
//! | [`channel`], [`event`], `once` | Move values between tasks and threads, wake waiting tasks, and make a value one time |
//! | [`clock`], [`time`], [`timer`] | Read clocks, compute deadlines, and keep bounded timers |
//! | `blocking` | Run blocking calls and compute jobs on a bounded number of threads |
//! | `driver`, `udp` | Drive the I/O in a loop of your own, or do datagram I/O on any socket |
//! | `ktls` | Let the Linux kernel seal and open the TLS records of a TCP stream |
//! | `xdp`, `bpf` | Send and receive the packets of a Linux interface past its network stack, and steer them with a program |
//! | `adapter` | Give a TCP stream or a file to a crate that needs the I/O traits of `futures-io` or Tokio |
//! | `hook` | Take the events of the runtime, for example for traces and metrics |
//! | `replay` | Run a test again from its seed, with simulated time and a simulated network |
//!
//! A spawn, an operation, or a job that cannot start gives your value back in a [`Refused`], with the reason.
//!
//! # Features
//!
//! `std`, `ntp`, `local`, and `movable` are on by default.
//!
//! | Feature | It adds |
//! | --- | --- |
//! | None | [`buffer`], [`capacity`], [`channel`], [`event`], [`time`], [`timer`], and the injected clocks, on `core` and `alloc` |
//! | `std` | `blocking`, `once`, the native clocks, the physical-time source, and the blocking waits |
//! | `ntp` | The publisher of the physical time of an NTP server |
//! | `driver` | `driver` and `udp`, with no scheduler |
//! | `local` | `runtime`, `task`, and `local`. It turns on `driver` |
//! | `movable` | `movable`, the movable workers of `runtime`, and the movable tasks of `task`. It turns on `local` |
//! | `ktls` | `ktls`, and the kernel TLS calls of the TCP streams, on Linux. It turns on `driver` |
//! | `xdp` | `xdp` and `bpf`, on Linux. It turns on `driver` |
//! | `hook` | `hook` |
//! | `replay` | `replay`, on Linux and macOS, for tests |
//! | `futures-io`, `tokio-io` | `adapter`, with the traits of that crate |
//!
//! `driver` needs Linux, Android, macOS, iOS, or Windows on x86_64 or AArch64. `runtime`, `local`, and
//! `movable` need one of these but iOS.

#![no_std]
// `Arc::try_new` and `Box::try_new_uninit`: each allocation on a refusal path refuses, and does
// not abort (docs/content/unstable-features.md).
#![feature(allocator_ext)]
#![cfg_attr(all(feature = "std", not(all(test, loom))), feature(thread_raw))]
#![cfg_attr(all(target_os = "linux", io_driver), feature(linux_pidfd))]
#![cfg_attr(
    all(test, not(loom), target_vendor = "apple", feature = "driver"),
    feature(setgroups)
)]
#![cfg_attr(
    all(target_os = "android", any(feature = "local", all(test, feature = "std"))),
    expect(
        clippy::missing_const_for_thread_local,
        reason = "each initializer is const: Clippy misreads the emulated thread-locals of Android"
    )
)]
// The spawn of a child on Windows: overlapped parent ends of its pipes, and its Job Object at its
// creation (docs/content/unstable-features.md).
#![cfg_attr(
    all(target_os = "windows", feature = "driver"),
    feature(windows_process_extensions_async_pipes, windows_process_extensions_raw_attribute)
)]

extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

/// Runs a call of `crate::hook`, binds its value to a name, or runs a block, in a build that selects
/// the instrumentation hook, and does nothing in another build: the hook exists with the feature
/// `hook` on the targets of the runtime.
macro_rules! hook {
    ({ $($block:tt)* }) => {
        #[cfg(all(feature = "hook", local_io))]
        {
            $($block)*
        }
    };
    (let $name:ident = $($call:tt)*) => {
        #[cfg(all(feature = "hook", local_io))]
        let $name = crate::hook::$($call)*;
    };
    ($($call:tt)*) => {
        #[cfg(all(feature = "hook", local_io))]
        crate::hook::$($call)*
    };
}

/// Implements `Debug` for a type with only its name: its state is not for a reader, or its generic
/// type need not be `Debug`.
macro_rules! opaque {
    (impl $(<$param:ident $(: $bound:ident)?>)? $name:ident $(<$($arg:tt),+>)?) => {
        impl $(<$param $(: $bound)?>)? core::fmt::Debug for $name $(<$($arg),+>)? {
            fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
                f.debug_struct(stringify!($name)).finish_non_exhaustive()
            }
        }
    };
}

// The blocking service needs the threads of `std`.
#[cfg(feature = "std")]
pub mod blocking;
pub mod channel;
pub mod event;
// The completion entries of the driver, which the exploration tests also check on each host.
#[cfg(any(all(test, loom), io_driver))]
#[cfg_attr(
    not(io_driver),
    expect(dead_code, reason = "with no driver, only the exploration tests use the entries")
)]
mod completion;
#[cfg(any(
    all(io_driver, unix),
    all(
        feature = "std",
        linux_kernel,
        any(target_arch = "aarch64", target_arch = "x86_64"),
        not(all(test, loom))
    )
))]
mod ioctl;
mod memory;
// The cell of `std` holds the value.
#[cfg(feature = "std")]
pub mod once;
// The cache hints of the driver and of the scheduler of a local owner.
#[cfg(any(feature = "local", io_driver))]
mod prefetch;
mod sync;
#[cfg_attr(
    not(io_driver),
    expect(dead_code, reason = "only the driver uses the table, and this target has no driver")
)]
mod table;
mod wait;

#[cfg(adapter_io)]
pub mod adapter;
pub mod clock;
/// The instrumentation hook: the events of the runtime for one consumer of the process.
#[cfg(all(feature = "hook", local_io))]
pub mod hook;
/// The I/O types of a local owner, on Linux, macOS, and Windows, where the runtime has its workers.
#[cfg(local_io)]
pub mod local;
/// The I/O types of a movable task, on Linux, macOS, and Windows.
#[cfg(movable_io)]
pub mod movable;
#[cfg(replay_io)]
pub mod replay;
/// Local workers and `block_on` on one lifecycle, on Linux, macOS, and Windows.
#[cfg(local_io)]
pub mod runtime;
#[cfg(feature = "local")]
pub mod task;
pub mod timer;

/// Driver-only use of the driver: on io_uring or epoll on Linux, on kqueue on macOS and iOS, and on IOCP,
/// with IoRing for files where the system has it, on Windows.
#[cfg(io_driver)]
pub mod driver;

// The io_uring declarations are checked against the kernel headers of these two architectures
// only. Another architecture has different constants, so it gets no ring. On Apple systems and Windows, the
// kqueue and IOCP backends take the same submission entries and post the same completions, so they
// use only those types of the module.
#[cfg(io_driver)]
#[cfg_attr(
    not(linux_kernel),
    expect(dead_code, reason = "on Apple systems and Windows, the driver uses only the entries")
)]
mod uring;

// By name, not `*`: a module of this crate with one of these names is then a
// compile error, not a module that hides the shared one.
use rstypes::coop;
#[doc(inline)]
pub use rstypes::{Refused, buffer, capacity, time};

// The datagram types of the UDP operations of the driver, and datagram I/O on any socket with no
// driver, so that their users add no dependency on `rssocket`. They have the targets of the driver,
// which are the targets of `rssocket::udp`.
#[cfg(io_driver)]
#[doc(inline)]
pub use rssocket::udp;

// Kernel TLS for the streams, so that their users add no dependency on `rssocket`.
#[cfg(ktls_io)]
#[doc(inline)]
pub use rssocket::ktls;

// The packets of an interface, as above.
#[cfg(xdp_io)]
#[doc(inline)]
pub use rssocket::{bpf, xdp};

/// The doctest lane compiles and runs each example of the guides that its target and features have.
#[cfg(all(doctest, unix))]
mod guides {
    macro_rules! guides {
        ($($(#[$cfg:meta])? $page:literal)*) => {$(
            $(#[$cfg])?
            #[doc = include_str!(concat!("../docs/content/", $page, ".md"))]
            const _: () = ();
        )*};
    }

    guides! {
        "blocking-service" "buffer-ownership" "capability-report" "capacity" "channels" "clocks"
        "controlled-delivery" "driver-only" "epoll" "files" "iocp" "ipc-streams" "mixed-mode" "physical-time"
        "pipes" "processes" "runtime" "service" "shared-types" "signals" "tasks" "tcp" "timers" "udp"
        #[cfg(target_os = "macos")] "kqueue"
        #[cfg(target_os = "linux")] "nvme"
        #[cfg(feature = "hook")] "hook"
        #[cfg(feature = "tokio-io")] "io-traits"
        #[cfg(all(feature = "ktls", target_os = "linux"))] "kernel-tls"
        #[cfg(all(feature = "xdp", target_os = "linux"))] "af-xdp"
        #[cfg(all(feature = "xdp", target_os = "linux"))] "packet-steering"
        #[cfg(feature = "replay")] "testing"
    }
}
