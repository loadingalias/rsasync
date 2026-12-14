//! Dual async runtime. This crate is in development.
//!
//! The [`buffer`], [`capacity`], and [`time`] modules hold the types that the runtime shares with
//! networking and applications. Use them through this crate:
//!
//! ```
//! use rsasync::{buffer, capacity, time};
//! ```
//!
//! The [`channel`] module holds the bounded channels, [`event`] holds the event that wakes waiting
//! tasks, [`acquire`] holds the waiting reservation of capacity, [`clock`] holds the native and the
//! injected clocks, and [`timer`] holds bounded timers. None of them needs a scheduler or driver. With the `local` feature, which turns on
//! `driver` and `std`, the [`task`] module runs local tasks on a local owner.
//!
//! With the `std` feature, the `blocking` module holds the bounded blocking service, which runs
//! blocking host work on a fixed number of threads, and [`clock`] has the native clocks and the
//! physical-time source. The `driver` feature gives the I/O driver and its datagram types.
//!
//! The features `std`, `local`, and `movable` are on by default. Without `std`, the crate needs
//! only `core` and `alloc`. With `std` and not `driver`, the crate builds no driver and no datagram
//! crate, so an application on another runtime takes a clock or the blocking service at that cost.
//! With `driver` and not `local`, the driver builds with no scheduler.

#![no_std]
// `Arc::try_new` and `Box::try_new_uninit`: each allocation on a refusal path refuses, and does
// not abort (docs/content/unstable-features.md).
#![feature(allocator_ext)]
#![cfg_attr(all(test, not(loom), target_os = "macos", feature = "driver"), feature(setgroups))]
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
        #[cfg(all(
            feature = "hook",
            any(linux_kernel, target_os = "macos", target_os = "windows"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        {
            $($block)*
        }
    };
    (let $name:ident = $($call:tt)*) => {
        #[cfg(all(
            feature = "hook",
            any(linux_kernel, target_os = "macos", target_os = "windows"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        let $name = crate::hook::$($call)*;
    };
    ($($call:tt)*) => {
        #[cfg(all(
            feature = "hook",
            any(linux_kernel, target_os = "macos", target_os = "windows"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        crate::hook::$($call)*
    };
}

pub mod acquire;
// The blocking service needs the threads of `std`.
#[cfg(feature = "std")]
pub mod blocking;
pub mod channel;
pub mod event;
// The completion entries of the driver, which the exploration tests also check on each host.
#[cfg(any(
    all(test, loom),
    all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64"),
        feature = "driver"
    )
))]
#[cfg_attr(
    not(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64"),
        feature = "driver"
    )),
    expect(dead_code, reason = "with no driver, only the exploration tests use the entries")
)]
mod completion;
// The poll budget of the runtime leaves.
mod coop;
mod memory;
// The cache hints of the driver and of the scheduler of a local owner.
#[cfg(any(
    feature = "local",
    all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64"),
        feature = "driver"
    )
))]
mod prefetch;
mod sync;
#[cfg_attr(
    not(all(
        any(linux_kernel, target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64"),
        feature = "driver"
    )),
    expect(dead_code, reason = "only the driver uses the table, and this target has no driver")
)]
mod table;
mod wait;

pub mod clock;
/// The instrumentation hook: the events of the runtime for one consumer of the process.
#[cfg(all(
    feature = "hook",
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub mod hook;
/// The I/O types of a local owner, on Linux, macOS, and Windows, where the runtime has its workers.
#[cfg(all(
    feature = "local",
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub mod local;
/// The I/O types of a movable task, on Linux, macOS, and Windows.
#[cfg(all(
    feature = "movable",
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub mod movable;
/// Local workers and `block_on` on one lifecycle, on Linux, macOS, and Windows.
#[cfg(all(
    feature = "local",
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub mod runtime;
#[cfg(feature = "local")]
pub mod task;
pub mod timer;

/// Driver-only use of the driver: on io_uring or epoll on Linux, on kqueue on macOS, and on IOCP,
/// with IoRing for files where the system has it, on Windows.
#[cfg(all(
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64"),
    feature = "driver"
))]
pub mod driver;

// The io_uring declarations are checked against the kernel headers of these two architectures
// only. Another architecture has different constants, so it gets no ring. On macOS and Windows, the
// kqueue and IOCP backends take the same submission entries and post the same completions, so they
// use only those types of the module.
#[cfg(all(
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64"),
    feature = "driver"
))]
#[cfg_attr(
    not(linux_kernel),
    expect(dead_code, reason = "on macOS and Windows, the driver uses only the entries")
)]
mod uring;

// By name, not `*`: a module of this crate with one of these names is then a
// compile error, not a module that hides the shared one.
#[doc(inline)]
pub use rstypes::{buffer, capacity, time};

// The datagram types of the UDP operations of the driver, and datagram I/O on any socket with no
// driver, so that their users add no dependency on `rssocket`. They have the targets of the driver,
// which are the targets of `rssocket::udp`.
#[cfg(all(
    any(linux_kernel, target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64"),
    feature = "driver"
))]
#[doc(inline)]
pub use rssocket::udp;
