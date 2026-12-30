//! The rings and the calls of an `AF_XDP` socket. The numbers and the structures are those of
//! `include/uapi/linux/if_xdp.h` and `include/linux/socket.h` of Linux 6.1 and 7.0.

use core::ffi::{c_int, c_void};
use core::marker::PhantomData;
use core::ptr;
use core::sync::atomic::{AtomicU32, Ordering};
use std::io;
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, FromRawFd as _, OwnedFd};

use super::Mode;
use crate::option::{get, set};
use crate::{Mapping, sys};

const AF_XDP: u16 = 44;
const SOCK_RAW: c_int = 3;
const SOL_XDP: c_int = 283;
const XDP_MMAP_OFFSETS: c_int = 1;
const XDP_UMEM_REG: c_int = 4;
const XDP_STATISTICS: c_int = 7;
const XDP_OPTIONS: c_int = 8;
const XDP_OPTIONS_ZEROCOPY: u32 = 1 << 0;
const XDP_COPY: u16 = 1 << 1;
const XDP_ZEROCOPY: u16 = 1 << 2;
const XDP_USE_NEED_WAKEUP: u16 = 1 << 3;
const XDP_RING_NEED_WAKEUP: u32 = 1 << 0;

unsafe extern "C" {
    /// `ssize_t send(int sockfd, const void *buf, size_t len, int flags)`.
    fn send(sockfd: c_int, buffer: *const c_void, len: usize, flags: c_int) -> isize;
    /// `ssize_t recv(int sockfd, void *buf, size_t len, int flags)`.
    fn recv(sockfd: c_int, buffer: *mut c_void, len: usize, flags: c_int) -> isize;
}

/// `struct xdp_desc`: one packet in a frame, as its offset in the frames and its length.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub(super) struct Descriptor {
    pub(super) address: usize,
    pub(super) len: u32,
    pub(super) options: u32,
}

/// `struct sockaddr_xdp`.
#[repr(C)]
struct Address {
    family: u16,
    flags: u16,
    interface: u32,
    queue: u32,
    shared: c_int,
}

const _: () = assert!(size_of::<Descriptor>() == 16 && size_of::<Address>() == 16);

/// One of the four rings: the option that sizes it, the offset of its memory, its row in
/// `struct xdp_mmap_offsets`, and whether this process adds its entries.
pub(super) struct Kind(c_int, i64, usize, bool);

pub(super) const RECEIVE: Kind = Kind(2, 0, 0, false);
pub(super) const TRANSMIT: Kind = Kind(3, 0x8000_0000, 1, true);
pub(super) const FILL: Kind = Kind(5, 0x1_0000_0000, 2, true);
pub(super) const COMPLETION: Kind = Kind(6, 0x1_8000_0000, 3, false);

/// A ring of entries that one side adds and the other side takes. Each side writes only its own
/// index, which counts the entries modulo 2^32.
#[derive(Debug)]
pub(super) struct Ring<T> {
    memory: Mapping,
    /// The offsets of the index of this process, of the index of the kernel, of the flags, and of
    /// the first entry.
    own: usize,
    kernel: usize,
    flags: usize,
    first: usize,
    mask: u32,
    /// The index of this process. The kernel sees it at the next publish.
    at: u32,
    /// The index of the kernel at the last look.
    seen: u32,
    entry: PhantomData<T>,
}

impl<T: Copy> Ring<T> {
    /// Makes the ring `kind` of `socket` with `entries` entries, a power of two.
    pub(super) fn new(socket: BorrowedFd<'_>, kind: &Kind, entries: u32) -> io::Result<Self> {
        let &Kind(option, page, row, adds) = kind;
        set(socket, SOL_XDP, option, &entries)?;
        let [producer, consumer, first, flags] = get::<[[usize; 4]; 4]>(socket, SOL_XDP, XDP_MMAP_OFFSETS)?[row];
        assert!(
            producer.max(consumer).max(flags) < first,
            "the kernel puts the entries of a ring last"
        );
        let len = first + entries as usize * size_of::<T>();
        let (own, kernel) = if adds {
            (producer, consumer)
        } else {
            (consumer, producer)
        };
        Ok(Self {
            memory: Mapping::new(socket, len, page)?,
            own,
            kernel,
            flags,
            first,
            mask: entries - 1,
            at: 0,
            seen: 0,
            entry: PhantomData,
        })
    }

    fn word(&self, offset: usize) -> &AtomicU32 {
        // SAFETY: the word is aligned and inside the mapping, which lives as long as the ring. The
        // kernel and this process use it only with atomic accesses.
        unsafe { AtomicU32::from_ptr(self.memory.base().as_ptr().add(offset).cast()) }
    }

    fn entry(&self) -> *mut T {
        // SAFETY: the masked index is an entry of the ring, which is inside the mapping.
        unsafe {
            let first = self.memory.base().as_ptr().add(self.first).cast::<T>();
            first.add((self.at & self.mask) as usize)
        }
    }

    /// Adds `entry`. The kernel sees it at the next publish. The caller keeps at most as many
    /// entries in the ring as it has.
    pub(super) fn push(&mut self, entry: T) {
        // SAFETY: the kernel does not read the entry before the publish of its index.
        unsafe { self.entry().write(entry) };
        self.at = self.at.wrapping_add(1);
    }

    /// Takes the next entry of the kernel.
    pub(super) fn pop(&mut self) -> Option<T> {
        if self.at == self.seen && self.look() == self.at {
            return None;
        }
        // SAFETY: the kernel published the entry, and does not write it before the publish of the
        // next index of this process.
        let entry = unsafe { self.entry().read() };
        self.at = self.at.wrapping_add(1);
        Some(entry)
    }

    /// The index of the kernel now.
    pub(super) fn look(&mut self) -> u32 {
        // Ordering: `Acquire` reads the entries that the kernel added, and ends its use of those that
        // it took.
        self.seen = self.word(self.kernel).load(Ordering::Acquire);
        self.seen
    }

    /// Whether the kernel took each entry, as of the last look.
    pub(super) const fn drained(&self) -> bool {
        self.seen == self.at
    }

    /// Shows the kernel the entries that this process added or took. A poll with no news writes
    /// nothing, so the kernel keeps the line in its cache.
    pub(super) fn publish(&self) {
        let own = self.word(self.own);
        if own.load(Ordering::Relaxed) != self.at {
            // Ordering: `Release` publishes the entries, or ends their use.
            own.store(self.at, Ordering::Release);
        }
    }

    /// Whether the kernel waits for a call before it looks at the ring again.
    pub(super) fn needs_wakeup(&self) -> bool {
        self.word(self.flags).load(Ordering::Relaxed) & XDP_RING_NEED_WAKEUP != 0
    }
}

/// A new socket with the frames `frames`, each one of `frame_bytes` bytes.
pub(super) fn socket(frames: &Mapping, frame_bytes: usize) -> io::Result<OwnedFd> {
    // SAFETY: the call takes only integers.
    let raw = unsafe { sys::socket(c_int::from(AF_XDP), SOCK_RAW | sys::SOCK_CLOEXEC, 0) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the call gave a new descriptor, which nothing else owns.
    let socket = unsafe { OwnedFd::from_raw_fd(raw) };
    // `struct xdp_umem_reg`: the address, the length, the size of a frame with no more headroom, and
    // no flag. The kernel pins the pages, so a later unmap takes no memory from it.
    // The size is a `u32`, and the headroom is the zero `u32` after it.
    let frame_bytes = if cfg!(target_endian = "big") {
        frame_bytes << 32
    } else {
        frame_bytes
    };
    let registration = [
        frames.base().as_ptr().expose_provenance(),
        frames.memory().len(),
        frame_bytes,
        0,
    ];
    set(socket.as_fd(), SOL_XDP, XDP_UMEM_REG, &registration)?;
    Ok(socket)
}

/// Binds `socket` to `queue` of `interface`, and gives the mode that the kernel selected.
pub(super) fn bind(socket: BorrowedFd<'_>, interface: u32, queue: u32, mode: Option<Mode>) -> io::Result<Mode> {
    let mode = match mode {
        None => 0,
        Some(Mode::Copy) => XDP_COPY,
        Some(Mode::ZeroCopy) => XDP_ZEROCOPY,
    };
    let address = Address {
        family: AF_XDP,
        flags: XDP_USE_NEED_WAKEUP | mode,
        interface,
        queue,
        shared: 0,
    };
    // SAFETY: the kernel reads the 16 bytes of `address` during the call.
    if unsafe { sys::bind(socket.as_raw_fd(), (&raw const address).cast(), 16) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let options: u32 = get(socket, SOL_XDP, XDP_OPTIONS)?;
    Ok(if options & XDP_OPTIONS_ZEROCOPY == 0 {
        Mode::Copy
    } else {
        Mode::ZeroCopy
    })
}

/// The packets that `struct xdp_statistics` counts as dropped: with no reason of its own, and at a
/// full receive ring.
pub(super) fn dropped(socket: BorrowedFd<'_>) -> io::Result<u64> {
    let [dropped, _, _, full, _, _] = get::<[u64; 6]>(socket, SOL_XDP, XDP_STATISTICS)?;
    Ok(dropped + full)
}

/// Makes the kernel send the packets of the transmit ring.
pub(super) fn wake_transmit(socket: BorrowedFd<'_>) -> io::Result<()> {
    // SAFETY: with no byte, the call reads no memory.
    let result = unsafe { send(socket.as_raw_fd(), ptr::null(), 0, sys::MSG_DONTWAIT) };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Makes the driver of the device look at the fill ring. An error has no other effect than that the
/// next look asks again.
pub(super) fn wake_receive(socket: BorrowedFd<'_>) {
    // SAFETY: with no byte, the call writes no memory.
    unsafe { recv(socket.as_raw_fd(), ptr::null_mut(), 0, sys::MSG_DONTWAIT) };
}
