//! The request type of `ioctl` in `sys/ioctl.h` depends on the C library.

use core::ffi::c_int;

#[cfg(any(target_env = "musl", target_os = "android"))]
pub(crate) type Request = c_int;
#[cfg(not(any(target_env = "musl", target_os = "android")))]
pub(crate) type Request = core::ffi::c_ulong;

#[expect(unsafe_code, reason = "each caller supplies the argument of its request")]
unsafe extern "C" {
    pub(crate) fn ioctl(fd: c_int, request: Request, ...) -> c_int;
}
