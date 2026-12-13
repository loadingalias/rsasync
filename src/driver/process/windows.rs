//! The system calls of children on Windows. Each declaration agrees with `processthreadsapi.h`,
//! `jobapi2.h`, and `winbase.h` of the Windows SDK 10.0.26100. Each call names no memory, or only
//! the value that it writes.

use core::ffi::{c_int, c_void};
use core::ptr;
use std::io;
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};

use super::super::iocp::sys::{Handle, WaitForSingleObject};
use super::Process;

/// `PROC_THREAD_ATTRIBUTE_JOB_LIST` (`winbase.h`): the Job Objects that a new process joins when
/// the system creates it, before its first instruction.
pub(super) const JOB_LIST: usize = 0x0002_000D;

/// The exit code that a kill gives a child, as `std::process::Child::kill` gives it.
const KILLED: u32 = 1;

/// `WAIT_OBJECT_0`: the object is signaled. A process is signaled when it ended.
const WAIT_OBJECT_0: u32 = 0;

/// `ERROR_INVALID_HANDLE`: the child has no Job Object.
const ERROR_INVALID_HANDLE: i32 = 6;

/// The status of an ended child: its exit code, which `GetExitCodeProcess` gives.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct SigInfo {
    pub(super) status: u32,
}

#[expect(unsafe_code, reason = "kernel32.dll gives these functions")]
#[link(name = "kernel32")]
unsafe extern "system" {
    /// `HANDLE CreateJobObjectW(LPSECURITY_ATTRIBUTES lpJobAttributes, LPCWSTR lpName)`.
    fn CreateJobObjectW(attributes: *mut c_void, name: *const u16) -> Handle;
    /// `BOOL TerminateJobObject(HANDLE hJob, UINT uExitCode)`.
    fn TerminateJobObject(job: Handle, code: u32) -> i32;
    /// `BOOL TerminateProcess(HANDLE hProcess, UINT uExitCode)`.
    fn TerminateProcess(process: Handle, code: u32) -> i32;
    /// `BOOL GetExitCodeProcess(HANDLE hProcess, LPDWORD lpExitCode)`.
    fn GetExitCodeProcess(process: Handle, code: *mut u32) -> i32;
}

/// The Win32 error of the last failed call.
fn error() -> i32 {
    io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(ERROR_INVALID_HANDLE)
}

/// Each Windows gives the process handle of a child, so no probe runs.
pub(super) const fn descriptors() -> bool {
    true
}

/// A new Job Object with no limit and no name: the tree of a child.
#[expect(unsafe_code, reason = "the call names no memory, and gives a new handle or null")]
pub(super) fn job() -> io::Result<OwnedHandle> {
    // SAFETY: null attributes and a null name are allowed.
    let job = unsafe { CreateJobObjectW(ptr::null_mut(), ptr::null()) };
    if job.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the call gave a new handle, which nothing else owns.
    Ok(unsafe { OwnedHandle::from_raw_handle(job) })
}

/// Whether the child of `process` ended.
#[expect(unsafe_code, reason = "a wait of no time names no memory")]
fn ended(process: &Process) -> bool {
    // SAFETY: the handle is open.
    unsafe { WaitForSingleObject(process.handle.as_raw_handle(), 0) == WAIT_OBJECT_0 }
}

/// Ends the child of `process`: Windows has no signal. A child that ended already gives `Ok`, as
/// a signal of an unreaped child does on Unix.
#[expect(unsafe_code, reason = "the call takes an open handle and names no memory")]
pub(super) fn send_signal(process: &Process, _signal: c_int) -> Result<(), i32> {
    // SAFETY: the handle is open.
    if unsafe { TerminateProcess(process.handle.as_raw_handle(), KILLED) } != 0 || ended(process) {
        Ok(())
    } else {
        Err(error())
    }
}

/// Ends each process of the Job Object of the tree of `process`.
#[expect(unsafe_code, reason = "the call takes an open handle and names no memory")]
pub(super) fn kill_job(process: &Process) -> Result<(), i32> {
    let job = process.job.as_ref().ok_or(ERROR_INVALID_HANDLE)?;
    // SAFETY: the handle is open.
    if unsafe { TerminateJobObject(job.as_raw_handle(), KILLED) } != 0 {
        Ok(())
    } else {
        Err(error())
    }
}

/// Takes the exit code of the child of `process` into `info` when it ended. Gives whether it
/// ended. The driver then closes the handle, which is the reap on Windows.
#[expect(unsafe_code, reason = "the call writes only the code that it gets")]
pub(super) fn reap(process: &Process, info: &mut SigInfo) -> Result<bool, i32> {
    if !ended(process) {
        return Ok(false);
    }
    // SAFETY: the handle is open, and the call writes only `status`.
    if unsafe { GetExitCodeProcess(process.handle.as_raw_handle(), &raw mut info.status) } == 0 {
        return Err(error());
    }
    Ok(true)
}
