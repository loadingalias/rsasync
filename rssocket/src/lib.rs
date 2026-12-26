//! The kernel calls on a socket that the caller owns, and the system declarations that the
//! runtime family shares, so each declaration exists once. The calls start no task and no thread,
//! and they work on a socket of any runtime or of no runtime, for example a Tokio socket.
//!
//! - `udp` sends and receives datagrams with no wait, with segmentation offload, ECN, packet
//!   information, and truncation.
//! - `bpf`, with the `bpf` feature on Linux, attaches a packet program to a socket group or an interface.
//! - `xdp`, with the `xdp` feature on Linux, sends and receives the packets of one queue of an
//!   interface in frames that the process shares with the kernel (`AF_XDP`). Its buffers and its
//!   budget are those of `buffer` and `capacity`, which the family shares.
//! - `ktls`, with the `ktls` feature on Linux, installs the TLS 1.3 record layer of a TCP socket in
//!   the kernel, and sends and receives records of a content type.
//! - `SockAddrStorage`, `SockAddrInet`, `SockAddrIn`, and `SockAddrIn6` are the socket addresses
//!   of the kernel, with their conversions to and from `SocketAddr`.
//! - `option` reads and sets an option of a socket by the type of its value.
//! - `Control` is the one encoding of the control messages, which a completion backend also uses.
//! - `Mapping`, on Linux, is memory that the process shares with the kernel, such as a ring.
//! - `sys` declares the socket calls, their message headers, and their control messages.
//!
//! The declarations, the addresses, and `Control` need only `core`. The calls need the `std`
//! feature, which is on by default.
//!
//! The `ktls` feature, which is off by default, adds `ktls` on Linux: kernel TLS on a TCP socket
//! that the caller owns. The kernel then seals and opens the TLS records, an exception of the
//! dependency contract of the family, so a build has it only by selection.
//!
//! The `macos-private-batch` feature, which is off by default, makes `udp::send_batch` and
//! `udp::recv_batch` of macOS use one call for the batch: the private system calls `sendmsg_x` and
//! `recvmsg_x`. A release of macOS can change them. The feature has no effect on another target.
//!
//! Each item agrees with the Linux 6.1 headers on x86_64 and aarch64, with the macOS 27.2 SDK on
//! aarch64, and with the Windows 11 SDK on x86_64, as the `sys` module names them.
//! The macOS declarations also compile and link for x86_64. The Windows declarations also compile for aarch64.

#![no_std]

#[cfg(feature = "xdp")]
extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

#[cfg(socket_io)]
mod addr;
#[cfg(all(feature = "bpf", linux_kernel, target_os = "linux"))]
pub mod bpf;
#[cfg(all(feature = "ktls", linux_kernel))]
pub mod ktls;
#[cfg(all(feature = "std", linux_kernel))]
mod mapping;
#[cfg(all(feature = "std", socket_io))]
pub mod option;
#[cfg(socket_io)]
pub mod udp;
#[cfg(all(socket_io, unix))]
mod unix;
#[cfg(all(socket_io, windows))]
mod windows;
#[cfg(all(feature = "xdp", linux_kernel, target_os = "linux"))]
pub mod xdp;

#[cfg(socket_io)]
pub use addr::{AF_INET, AF_INET6, SaFamily, SockAddrIn, SockAddrIn6, SockAddrInet, SockAddrStorage};
#[cfg(all(feature = "std", linux_kernel))]
pub use mapping::Mapping;
#[cfg(all(feature = "xdp", linux_kernel, target_os = "linux"))]
pub use rstypes::{buffer, capacity};
#[cfg(all(socket_io, unix))]
pub use unix::{Control, sys};
#[cfg(all(socket_io, windows))]
pub use windows::{Control, sys};

/// The doctest lane compiles and runs each example of the guide.
#[cfg(all(doctest, unix))]
#[doc = include_str!("../../docs/content/datagram-io.md")]
mod guide {}
