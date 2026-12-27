//! The system calls of children on Windows. Each declaration agrees with `processthreadsapi.h`,
//! `jobapi.h`, `jobapi2.h`, `winbase.h`, and `winternl.h` of the Windows SDK 10.0.26100. Each call
//! names no memory, or only the value that it writes.

use core::ffi::{c_int, c_void};
use core::ptr;
use std::io;
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
use std::os::windows::process::ChildExt as _;
use std::process::Child;

use super::super::iocp::sys::{Handle, WaitForSingleObject};
use super::{Process, Reason};

/// `CREATE_SUSPENDED` (`winbase.h`): the new process runs no instruction before a `ResumeThread`.
pub(super) const CREATE_SUSPENDED: u32 = 0x4;

/// The exit code that a kill gives a child, as `std::process::Child::kill` gives it.
const KILLED: u32 = 1;

/// `WAIT_OBJECT_0`: the object is signaled. A process is signaled when it ended.
const WAIT_OBJECT_0: u32 = 0;

/// `ERROR_INVALID_HANDLE`: the child has no Job Object.
const ERROR_INVALID_HANDLE: i32 = 6;

/// The access of a process handle that the driver needs (`winnt.h`): `SYNCHRONIZE` for the wait,
/// `PROCESS_QUERY_LIMITED_INFORMATION` for the exit code, and `PROCESS_TERMINATE` for a kill.
const PROCESS_ACCESS: u32 = 0x0010_0000 | 0x1000 | 0x1;

/// The access of a Job Object handle that the driver needs (`winnt.h`): `JOB_OBJECT_QUERY` for the
/// check of its processes, and `JOB_OBJECT_TERMINATE` for a tree kill.
const JOB_ACCESS: u32 = 0x4 | 0x8;

/// `ObjectBasicInformation` of `OBJECT_INFORMATION_CLASS` (`winternl.h`).
const OBJECT_BASIC_INFORMATION: u32 = 0;

/// `PUBLIC_OBJECT_BASIC_INFORMATION` (`winternl.h`): the access of a handle.
#[repr(C)]
#[derive(Default)]
struct ObjectBasicInformation {
    attributes: u32,
    granted_access: u32,
    handle_count: u32,
    pointer_count: u32,
    reserved: [u32; 10],
}

const _: () = assert!(
    size_of::<ObjectBasicInformation>() == 56 && core::mem::offset_of!(ObjectBasicInformation, granted_access) == 4
);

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
    /// `BOOL AssignProcessToJobObject(HANDLE hJob, HANDLE hProcess)`.
    fn AssignProcessToJobObject(job: Handle, process: Handle) -> i32;
    /// `DWORD ResumeThread(HANDLE hThread)`: `(DWORD) -1` for an error.
    fn ResumeThread(thread: Handle) -> u32;
    /// `BOOL TerminateJobObject(HANDLE hJob, UINT uExitCode)`.
    fn TerminateJobObject(job: Handle, code: u32) -> i32;
    /// `BOOL TerminateProcess(HANDLE hProcess, UINT uExitCode)`.
    fn TerminateProcess(process: Handle, code: u32) -> i32;
    /// `BOOL GetExitCodeProcess(HANDLE hProcess, LPDWORD lpExitCode)`.
    fn GetExitCodeProcess(process: Handle, code: *mut u32) -> i32;
    /// `DWORD GetProcessId(HANDLE Process)`.
    fn GetProcessId(process: Handle) -> u32;
    /// `BOOL IsProcessInJob(HANDLE ProcessHandle, HANDLE JobHandle, PBOOL Result)`.
    fn IsProcessInJob(process: Handle, job: Handle, result: *mut i32) -> i32;
}

#[expect(unsafe_code, reason = "ntdll.dll gives this function")]
#[link(name = "ntdll")]
unsafe extern "system" {
    /// `NTSTATUS NtQueryObject(HANDLE Handle, OBJECT_INFORMATION_CLASS ObjectInformationClass, PVOID
    /// ObjectInformation, ULONG ObjectInformationLength, PULONG ReturnLength)`.
    fn NtQueryObject(handle: Handle, class: u32, information: *mut c_void, length: u32, returned: *mut u32) -> i32;
}

/// The Win32 error of the last failed call.
fn error() -> i32 {
    io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(ERROR_INVALID_HANDLE)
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

/// Puts `child`, which is suspended, in `job`, and then lets it run.
#[expect(unsafe_code, reason = "the calls take open handles and name no memory")]
pub(super) fn run_in(job: &OwnedHandle, child: &Child) -> io::Result<()> {
    // SAFETY: the handles are open.
    let joined = unsafe { AssignProcessToJobObject(job.as_raw_handle(), child.as_raw_handle()) } != 0;
    // SAFETY: as above.
    if joined && unsafe { ResumeThread(child.main_thread_handle().as_raw_handle()) } != u32::MAX {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Whether `handle` has each access of `access`.
#[expect(unsafe_code, reason = "the call writes only the structure that it gets")]
fn has(handle: &OwnedHandle, access: u32) -> bool {
    let mut information = ObjectBasicInformation::default();
    // SAFETY: the handle is open, and the call writes at most the 56 bytes of `information`.
    let status = unsafe {
        NtQueryObject(
            handle.as_raw_handle(),
            OBJECT_BASIC_INFORMATION,
            (&raw mut information).cast(),
            56,
            ptr::null_mut(),
        )
    };
    status >= 0 && information.granted_access & access == access
}

/// The process ID of the child of the handle `process`, which the caller started, after the checks
/// of an adoption: the handle names a process and has the access that the driver needs, and so
/// does `job`, the Job Object that the caller gives as the tree of the child, which holds the child.
#[expect(
    unsafe_code,
    reason = "the calls take open handles and write only the value that they get"
)]
pub(super) fn adopted(process: &OwnedHandle, job: Option<&OwnedHandle>) -> Result<u32, Reason> {
    // SAFETY: the handle is open. A handle of no process gives 0.
    let pid = unsafe { GetProcessId(process.as_raw_handle()) };
    if pid == 0 || !has(process, PROCESS_ACCESS) || job.is_some_and(|job| !has(job, JOB_ACCESS)) {
        return Err(Reason::Access);
    }
    if let Some(job) = job {
        let mut held = 0;
        // SAFETY: the handles are open, and the call writes only `held`.
        let asked = unsafe { IsProcessInJob(process.as_raw_handle(), job.as_raw_handle(), &raw mut held) };
        if asked == 0 || held == 0 {
            return Err(Reason::NoJob);
        }
    }
    Ok(pid)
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
