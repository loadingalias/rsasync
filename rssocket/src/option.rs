//! The options of a socket that the caller owns: [`get`] and [`set`], one system call each, for each
//! option and each type of its value.
//!
//! ```
//! # fn main() -> std::io::Result<()> {
//! # #[cfg(unix)] {
//! use std::net::UdpSocket;
//! use std::os::fd::AsFd;
//!
//! use rssocket::option;
//! use rssocket::sys::{SO_RCVBUF, SOL_SOCKET};
//!
//! let socket = UdpSocket::bind("127.0.0.1:0")?;
//! option::set(socket.as_fd(), SOL_SOCKET, SO_RCVBUF, &65_536)?;
//! // Linux doubles the size.
//! assert!(option::get::<i32>(socket.as_fd(), SOL_SOCKET, SO_RCVBUF)? >= 65_536);
//! # }
//! # Ok(())
//! # }
//! ```
#![expect(
    unsafe_code,
    reason = "the system reads and writes a value of which each byte pattern is valid"
)]

use core::ffi::c_int;
use core::mem::MaybeUninit;
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd as _, BorrowedFd as Socket};
#[cfg(windows)]
use std::os::windows::io::{AsRawSocket as _, BorrowedSocket as Socket};

use crate::sys;

/// A type of the value of an option.
///
/// # Safety
///
/// Each byte pattern is a value of the type, and the type has no padding.
pub unsafe trait Value {}

macro_rules! values {
    ($($type:ty),+) => {
        $(
            // SAFETY: an integer, or a `repr(C)` structure of integers with no padding.
            unsafe impl Value for $type {}
        )+
    };
}

values!(u8, i32, u32, u64, usize, sys::Linger);
#[cfg(windows)]
values!(sys::WsaProtocolInfoW);
#[cfg(all(feature = "ktls", linux_kernel))]
values!(
    sys::TlsCryptoInfo,
    sys::TlsCryptoInfoAesGcm128,
    sys::TlsCryptoInfoAesGcm256,
    sys::TlsCryptoInfoChaCha20Poly1305
);
// SAFETY: an array has no padding between its elements.
unsafe impl<T: Value, const N: usize> Value for [T; N] {}

/// The value of the option `name` of `level` of `socket`. The bytes that the system does not write
/// are 0.
///
/// # Errors
///
/// The error of `getsockopt`.
pub fn get<T: Value>(socket: Socket<'_>, level: c_int, name: c_int) -> io::Result<T> {
    let mut value = MaybeUninit::<T>::zeroed();
    let mut len = size_of::<T>().try_into().unwrap_or(0);
    // SAFETY: the system writes at most `len` bytes into `value`, and the length into `len`. Both
    // live during the call.
    let result = unsafe { sys::getsockopt(raw(socket), level, name, value.as_mut_ptr().cast(), &raw mut len) };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: each byte has a value, and each byte pattern is a value of the type.
    Ok(unsafe { value.assume_init() })
}

/// Sets the option `name` of `level` of `socket` to `value`.
///
/// # Errors
///
/// The error of `setsockopt`.
pub fn set<T: Value>(socket: Socket<'_>, level: c_int, name: c_int, value: &T) -> io::Result<()> {
    let len = size_of::<T>().try_into().unwrap_or(0);
    // SAFETY: the system reads `len` bytes of `value`, which lives during the call.
    let result = unsafe { sys::setsockopt(raw(socket), level, name, (&raw const *value).cast(), len) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(unix)]
fn raw(socket: Socket<'_>) -> c_int {
    socket.as_raw_fd()
}

#[cfg(windows)]
fn raw(socket: Socket<'_>) -> sys::Socket {
    socket.as_raw_socket()
}
