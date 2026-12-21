//! Linux multishot RECVMSG. The input lengths set the offsets in each provided buffer.
//! The output lengths describe what the kernel wrote at those offsets.

use rssocket::sys::MsgHdr;
use rssocket::udp::Received;
use rssocket::{Control, SockAddrInet};

use crate::buffer::{Backing, Buffer as _, BufferMut as _};
use crate::uring::{Sqe, sys};

/// Reserve the address after the 16-byte header so the payload starts on a cache line.
const NAME: u32 = 48;
const MESSAGE: &MsgHdr = &MsgHdr {
    msg_namelen: NAME,
    msg_controllen: Control::LEN,
    ..super::EMPTY_HEADER
};

/// Linux 6.1 `include/uapi/linux/io_uring.h`, `io_uring_recvmsg_out`, then the two reserved areas.
#[repr(C)]
struct Output {
    name_len: u32,
    control_len: u32,
    payload_len: u32,
    flags: i32,
    name: SockAddrInet,
    padding: [u8; (NAME - SockAddrInet::LEN) as usize],
    control: Control,
}

pub(in crate::driver) const PREFIX: usize = size_of::<Output>();
const _: () = {
    use core::mem::offset_of;
    assert!(offset_of!(Output, name_len) == 0);
    assert!(offset_of!(Output, control_len) == 4);
    assert!(offset_of!(Output, payload_len) == 8);
    assert!(offset_of!(Output, flags) == 12);
    assert!(offset_of!(Output, name) == 16);
    assert!(offset_of!(Output, control) == 16 + NAME as usize);
    assert!(PREFIX == 16 + NAME as usize + Control::LEN);
};

/// The kernel reads only the lengths of this static header. It writes to the selected slot.
pub(in crate::driver) fn submission(fd: i32, group: u16) -> Sqe {
    Sqe {
        ioprio: sys::IORING_RECV_MULTISHOT,
        ..Sqe::recv_message_selected(fd, core::ptr::from_ref(MESSAGE).cast_mut(), 0, group)
    }
}

/// Initialize the padding and unused address and control bytes before publishing the slot.
#[expect(unsafe_code, reason = "the slot is exclusively owned until publication")]
pub(in crate::driver) fn prepare(buffer: &mut Backing) {
    assert!(buffer.capacity() >= PREFIX);
    // SAFETY: the full prefix is writable. The slot still has no readable payload.
    unsafe { buffer.as_mut_ptr().write_bytes(0, PREFIX) };
}

/// Read the header, then discard it without moving the payload. The slot keeps one owner.
/// A truncated packet has only the bytes in the completion.
#[expect(
    unsafe_code,
    reason = "the initialized prefix holds integers and byte arrays at any alignment"
)]
pub(in crate::driver) fn take(buffer: Backing) -> Option<(Backing, Received)> {
    let header = buffer.bytes().get(..PREFIX)?;
    // SAFETY: the prefix has exactly the size of Output. The kernel wrote the header and
    // prepare initialized each byte that the kernel skipped. All bit patterns are valid.
    let out = unsafe { header.as_ptr().cast::<Output>().read_unaligned() };
    let payload = buffer.discard_prefix(PREFIX).ok()?;
    let len = payload.initialized();
    if out.name_len > SockAddrInet::LEN || out.control_len as usize > Control::LEN || (out.payload_len as usize) < len {
        return None;
    }
    let mut facts = Received::from_message(
        &out.name,
        out.name_len,
        out.flags,
        &out.control,
        out.control_len as usize,
        len,
    )
    .ok()?;
    facts.truncated |= out.payload_len as usize > len;
    Some((payload, facts))
}
