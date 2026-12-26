//! The types that the rsasync runtime shares with networking and applications: owned buffers,
//! capacity, time, and the refusal of a call. This crate has no scheduler and no driver, and it
//! starts nothing.
//!
//! An application does not name this crate. It uses these types through `rsasync`, or through
//! the library whose API uses them. A library that uses them in its public API re-exports them.
//!
//! Without the `std` feature, which is on by default, the crate needs only `core` and `alloc`.

#![no_std]
// The reason for each feature is in docs/content/unstable-features.md.
#![feature(allocator_ext)]
#![cfg_attr(all(target_arch = "aarch64", not(all(test, loom))), feature(hint_prefetch))]
#![cfg_attr(
    all(target_os = "android", any(test, feature = "poll-budget")),
    expect(
        clippy::missing_const_for_thread_local,
        reason = "each initializer is const: Clippy misreads the emulated thread-locals of Android"
    )
)]

extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

// rsasync re-exports these modules by name. Write each doc example in them
// through `rsasync::`, the path that users write, after the hidden line
// `# extern crate rstypes as rsasync;`, so it builds without the runtime.
#[cfg(test)]
mod allocations;
pub mod buffer;
pub mod capacity;
// The poll budget, which rsasync gives to its tasks and each leaf spends. It is not for users.
#[doc(hidden)]
pub mod coop;
mod refused;
mod sync;
pub mod time;

pub use refused::Refused;
// The wait for the holder of a short lock, which the locks of rsasync share. It is not for users.
#[doc(hidden)]
pub use sync::pause;
