//! The numbers of the Linux system calls that depend on the processor.
//!
//! The C headers of Linux 7.0 for x86_64, riscv64, powerpc64 and s390x give the same value for each other
//! constant of the driver, and the same layout for each structure, unless its declaration says so.

use core::ffi::c_long;

/// The number of a system call on the processor of the target: on x86_64
/// (`arch/x86/entry/syscalls/syscall_64.tbl`), in the generic table of aarch64 and riscv64
/// (`include/uapi/asm-generic/unistd.h`), on powerpc64 (`arch/powerpc/kernel/syscalls/syscall.tbl`), and on s390x
/// (`arch/s390/kernel/syscalls/syscall.tbl`). A call that is newer than Linux 5.0 has one number on each processor.
pub(crate) const fn number(x86_64: c_long, generic: c_long, powerpc64: c_long, s390x: c_long) -> c_long {
    if cfg!(target_arch = "x86_64") {
        x86_64
    } else if cfg!(target_arch = "powerpc64") {
        powerpc64
    } else if cfg!(target_arch = "s390x") {
        s390x
    } else {
        generic
    }
}
