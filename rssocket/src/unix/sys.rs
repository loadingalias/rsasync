//! The declarations of the datagram calls, their message headers, and their control messages, for the target
//! system. An item with the same name has the same meaning on each system, with the value and the layout of that
//! system.

#[cfg(linux_kernel)]
mod linux;
#[cfg(linux_kernel)]
pub use linux::*;

#[cfg(target_vendor = "apple")]
mod macos;
#[cfg(target_vendor = "apple")]
pub use macos::*;
