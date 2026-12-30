//! Linux 6.1, `include/uapi/linux/{bpf,if_link}.h`, `include/uapi/asm-generic/{socket,errno-base,unistd}.h`,
//! `arch/x86/entry/syscalls/syscall_64.tbl` and `arch/{powerpc,s390}/kernel/syscalls/syscall.tbl`. Each
//! command takes only the prefix of `union bpf_attr` that it uses. Linux sets the remaining bytes to zero.

use core::ffi::{c_char, c_int, c_long};
use core::mem::{offset_of, size_of};
use core::num::NonZeroU32;
use core::ptr;
use std::io;
use std::os::fd::{AsRawFd as _, BorrowedFd, FromRawFd as _, OwnedFd};

use super::{Error, Instruction, Map, Program, Xdp};
use crate::sys;

const BPF: c_long = cfg_select! {
    target_arch = "x86_64" => 321,
    target_arch = "powerpc64" => 361,
    target_arch = "s390x" => 351,
    _ => 280,
};

const MAP_CREATE: u32 = 0;
const MAP_UPDATE_ELEM: u32 = 2;
const MAP_DELETE_ELEM: u32 = 3;
const PROG_LOAD: u32 = 5;
const LINK_CREATE: u32 = 28;

pub(super) const HASH: u32 = 1;
pub(super) const XSKMAP: u32 = 17;
pub(super) const REUSEPORT_SOCKARRAY: u32 = 20;
pub(super) const SK_REUSEPORT: u32 = 21;
pub(super) const XDP: u32 = 6;
const BPF_XDP: u32 = 37;
const SO_ATTACH_REUSEPORT_EBPF: c_int = 52;
const SO_DETACH_REUSEPORT_BPF: c_int = 68;
const E2BIG: i32 = 7;

#[repr(C)]
struct Create {
    kind: u32,
    key: u32,
    value: u32,
    entries: u32,
}

#[repr(C)]
struct Element {
    map: c_int,
    pad: u32,
    key: *const u8,
    value: *const u8,
    flags: u64,
}

#[repr(C)]
struct Load {
    kind: u32,
    count: u32,
    instructions: *const Instruction,
    license: *const c_char,
    log_level: u32,
    log_size: u32,
    log: *mut u8,
}

#[repr(C)]
struct Link {
    program: c_int,
    interface: u32,
    attach_type: u32,
    flags: u32,
}

const _: () = {
    assert!(size_of::<Instruction>() == 8 && offset_of!(Instruction, registers) == 1);
    assert!(offset_of!(Instruction, offset) == 2 && offset_of!(Instruction, immediate) == 4);
    assert!(size_of::<Create>() == 16 && offset_of!(Create, key) == 4);
    assert!(offset_of!(Create, value) == 8 && offset_of!(Create, entries) == 12);
    assert!(size_of::<Element>() == 32 && offset_of!(Element, key) == 8);
    assert!(offset_of!(Element, value) == 16 && offset_of!(Element, flags) == 24);
    assert!(size_of::<Load>() == 40 && offset_of!(Load, count) == 4);
    assert!(offset_of!(Load, instructions) == 8 && offset_of!(Load, license) == 16);
    assert!(offset_of!(Load, log_level) == 24 && offset_of!(Load, log_size) == 28 && offset_of!(Load, log) == 32);
    assert!(size_of::<Link>() == 16 && offset_of!(Link, interface) == 4);
    assert!(offset_of!(Link, attach_type) == 8 && offset_of!(Link, flags) == 12);
};

unsafe extern "C" {
    fn syscall(number: c_long, ...) -> c_long;
}

/// # Safety
///
/// `attr` must match `command` and have no uninitialized bytes. Each input must stay readable
/// through the call. Each output must stay writable and exclusive until the call returns.
unsafe fn call<T>(command: u32, attr: &T) -> io::Result<c_int> {
    // SAFETY: The caller supplies the command and each region that it names for the synchronous call.
    let result = unsafe { syscall(BPF, command, ptr::from_ref(attr), size_of::<T>()) };
    if result < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(c_int::try_from(result).expect("bpf returns a descriptor or zero"))
    }
}

fn size(bytes: usize) -> Result<u32, Error> {
    u32::try_from(bytes).ok().filter(|&n| n != 0).ok_or(Error::Size)
}

pub(super) fn create(kind: u32, key: usize, value: usize, entries: NonZeroU32) -> Result<OwnedFd, Error> {
    let attr = Create {
        kind,
        key: size(key)?,
        value: size(value)?,
        entries: entries.get(),
    };
    // SAFETY: MAP_CREATE reads four integers and gives a new descriptor on success.
    Ok(unsafe { OwnedFd::from_raw_fd(call(MAP_CREATE, &attr)?) })
}

pub(super) fn change<const K: usize, const V: usize>(
    map: &Map<K, V>,
    key: &[u8; K],
    value: Option<&[u8; V]>,
) -> Result<(), Error> {
    let attr = Element {
        map: map.0.as_raw_fd(),
        pad: 0,
        key: key.as_ptr(),
        value: value.map_or(ptr::null(), |bytes| bytes.as_ptr()),
        flags: 0, // BPF_ANY
    };
    let command = if value.is_some() {
        MAP_UPDATE_ELEM
    } else {
        MAP_DELETE_ELEM
    };
    // SAFETY: Map creation fixes K and V. Delete reads only the key. Update reads both arrays.
    match unsafe { call(command, &attr) } {
        Err(error) if error.raw_os_error() == Some(E2BIG) => Err(Error::Full),
        result => result.map(|_| ()).map_err(Error::from),
    }
}

pub(super) fn load(program: &Program<'_>, kind: u32, log: &mut [u8]) -> Result<OwnedFd, Error> {
    // Linux 6.1, include/linux/bpf_verifier.h, bpf_verifier_log_attr_valid.
    let log_size = size(log.len())?;
    if !(128..=u32::MAX >> 2).contains(&log_size) {
        return Err(Error::Size);
    }
    log[0] = 0;
    let attr = Load {
        kind,
        count: size(program.instructions.len())?,
        instructions: program.instructions.as_ptr(),
        license: program.license.as_ptr(),
        log_level: 1,
        log_size,
        log: log.as_mut_ptr(),
    };
    // SAFETY: The kernel reads count instructions and a C string. Only the log is writable.
    let fd = unsafe { call(PROG_LOAD, &attr) }.map_err(|error| {
        if log[0] == 0 {
            Error::from(error)
        } else {
            Error::Verifier(error)
        }
    })?;
    // SAFETY: A successful PROG_LOAD gives a new descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

pub(super) fn link(program: BorrowedFd<'_>, index: NonZeroU32, mode: Xdp) -> Result<OwnedFd, Error> {
    let attr = Link {
        program: program.as_raw_fd(),
        interface: index.get(),
        attach_type: BPF_XDP,
        flags: match mode {
            Xdp::Driver => 1 << 2,  // XDP_FLAGS_DRV_MODE
            Xdp::Generic => 1 << 1, // XDP_FLAGS_SKB_MODE
        },
    };
    // SAFETY: LINK_CREATE for XDP reads four integers and gives a new descriptor on success.
    Ok(unsafe { OwnedFd::from_raw_fd(call(LINK_CREATE, &attr)?) })
}

pub(super) fn reuse_port(socket: BorrowedFd<'_>, program: Option<BorrowedFd<'_>>) -> Result<(), Error> {
    let (name, value) = match program {
        Some(fd) => (SO_ATTACH_REUSEPORT_EBPF, fd.as_raw_fd()),
        None => (SO_DETACH_REUSEPORT_BPF, 0),
    };
    crate::option::set(socket, sys::SOL_SOCKET, name, &value).map_err(Error::from)
}
