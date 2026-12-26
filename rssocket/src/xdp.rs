//! Whole packets of one queue of a network interface, past the network stack of the kernel
//! (`AF_XDP`).
//!
//! A [`Socket`] shares a block of frames with the kernel. A received packet is a [`Backing`] of its
//! frame, and a send takes a [`Lease`] of a frame, so this process copies no packet. An answer that
//! changes the packet in place goes out from the frame that it came in.
//!
//! 1. Bind one socket to each receive queue of the interface.
//! 2. Put each socket into a [`SocketMap`](crate::bpf::SocketMap) at the index of its queue, and
//!    attach a program that gives it packets, such as that of
//!    [`redirect_udp`](crate::bpf::SocketMap::redirect_udp).
//! 3. Take packets with [`Socket::recv`] until it gives none. Then wait until the descriptor is
//!    readable.
//! 4. Add packets with [`Socket::send`], and give them to the kernel with [`Socket::flush`].
//!
//! No call waits, and none needs a runtime. The process needs `CAP_NET_RAW`, and for the program
//! `CAP_BPF` and `CAP_NET_ADMIN`.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::alloc::Layout;
use core::fmt;
use core::mem;
use core::num::NonZeroU32;
use core::ptr::NonNull;
use core::sync::atomic::{Ordering, fence};
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};

use abi::{Descriptor, Ring};
use rstypes::buffer::{Arena, Backing, Buffer as _, BufferMut as _, Lease, Pool, PoolError};
use rstypes::capacity::{Budget, Permit};

use crate::Mapping;

#[expect(unsafe_code, reason = "the kernel shares its rings and frames with the process")]
mod abi;

/// How the packets move between the frames and the device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// The kernel copies each packet. This works on each interface.
    Copy,
    /// The device reads and writes the frames itself, which only some drivers can do. The program
    /// must run in the driver ([`Xdp::Driver`](crate::bpf::Xdp::Driver)).
    ZeroCopy,
}

/// The limits and the mode of a [`Socket`]. End a literal with `..Options::default()`.
#[derive(Debug, Clone, Copy)]
pub struct Options {
    /// The frames that wait for packets at most. Default: 2,048.
    pub receives: NonZeroU32,
    /// The sends that the kernel has at most at one time. Default: 2,048.
    pub sends: NonZeroU32,
    /// All frames: those that wait, those that the kernel sends, and those that the process holds.
    /// Default: 4,096.
    pub frames: NonZeroU32,
    /// The size of a frame: a power of two from 2,048 to the page size. A received packet has at
    /// most this size less 256 bytes, and the kernel drops a larger one. Default: 2,048.
    pub frame_bytes: NonZeroU32,
    /// The mode that the socket must have. With `None`, the kernel selects zero-copy where the driver
    /// of the device has it, and [`Socket::mode`] gives the result. Default: [`Mode::Copy`].
    pub mode: Option<Mode>,
}

impl Default for Options {
    fn default() -> Self {
        const HALF: NonZeroU32 = NonZeroU32::new(2048).expect("not 0");
        Self {
            receives: HALF,
            sends: HALF,
            frames: NonZeroU32::new(4096).expect("not 0"),
            frame_bytes: HALF,
            mode: Some(Mode::Copy),
        }
    }
}

/// Why [`Socket::send`] did not take a packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reason {
    /// The kernel has [`Options::sends`] sends. Call [`Socket::flush`], and try again.
    Full,
    /// The packet is empty, or it is not in a frame of this socket ([`Socket::frame`]).
    Packet,
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Full => "the socket has no room for another send",
            Self::Packet => "the packet is empty or in no frame of the socket",
        })
    }
}

impl core::error::Error for Reason {}

/// A refused send, with its packet.
pub type Refused = rstypes::Refused<Lease, Reason>;

/// The frames of a socket. The kernel pins their pages, so it can use them after this unmaps them.
struct Frames {
    memory: Mapping,
    _charge: Permit,
}

#[expect(unsafe_code, reason = "one pool divides the mapping into its slots")]
// SAFETY: the memory stays mapped until the drop. Only the pool and the kernel use it. The kernel
// writes only a frame that the socket gave it, and the socket keeps the only backing of that frame.
unsafe impl Arena for Frames {
    fn memory(&self) -> NonNull<[u8]> {
        self.memory.memory()
    }
}

/// Who uses a frame.
#[derive(Default)]
enum Frame {
    /// The process, or nobody.
    #[default]
    Free,
    /// The kernel, which writes a packet into it.
    Receives(Backing),
    /// The kernel, which reads this number of packets from it. The lease keeps the frame out of the
    /// pool until the last of these sends ended.
    Sends(Lease, u32),
}

/// An `AF_XDP` socket on one queue of an interface, with its own frames.
///
/// A drop closes it at once. The kernel then loses the packets that it did not send yet, so first
/// call [`flush`](Self::flush) until it gives 0. The packets that the process holds stay valid.
pub struct Socket {
    socket: OwnedFd,
    fill: Ring<usize>,
    receive: Ring<Descriptor>,
    transmit: Ring<Descriptor>,
    completion: Ring<usize>,
    pool: Pool,
    /// The user of each frame.
    frames: Box<[Frame]>,
    frame_bytes: usize,
    /// The address of the first frame.
    start: usize,
    /// The most frames in `Receives`, and their number now.
    receives: u32,
    receiving: u32,
    /// The most sends that the kernel has, and their number now.
    sends: u32,
    sending: u32,
    /// The packets that `recv` dropped.
    dropped: u64,
    mode: Mode,
}

impl fmt::Debug for Socket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Socket")
            .field("socket", &self.socket)
            .field("mode", &self.mode)
            .field("receiving", &self.receiving)
            .field("sending", &self.sending)
            .finish_non_exhaustive()
    }
}

impl AsFd for Socket {
    /// The descriptor for a [`SocketMap`](crate::bpf::SocketMap), for the wait until it is
    /// readable, and for the options of the socket. A duplicate of it keeps the queue in use.
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.socket.as_fd()
    }
}

impl Socket {
    /// Makes a socket for the queue `queue` of the interface with the index `interface`, and gives
    /// the kernel frames for the first packets. It charges its frames and their table to `budget`.
    ///
    /// # Errors
    ///
    /// The error of the kernel: `PermissionDenied` with no `CAP_NET_RAW`, `ResourceBusy` when the
    /// queue has a socket, `InvalidInput` for a queue that the interface does not have or for limits
    /// that are not valid, and `Unsupported` when the driver has no zero-copy and the options need
    /// it. An error of the kind `OutOfMemory` holds the [`PoolError`] of the budget.
    pub fn bind(budget: &Budget, interface: NonZeroU32, queue: u32, options: Options) -> io::Result<Self> {
        let (count, frame_bytes) = (options.frames.get() as usize, options.frame_bytes.get() as usize);
        let invalid = |_| io::Error::from(io::ErrorKind::InvalidInput);
        let slot = Layout::from_size_align(frame_bytes, frame_bytes).map_err(invalid)?;
        let (memory, _) = slot.repeat(count).map_err(invalid)?;
        let table = Layout::array::<Frame>(count).map_err(invalid)?;
        let charge = (memory.size() + table.size()) as u64;
        let charge = budget
            .reserve(charge)
            .map_err(|error| refused(PoolError::Budget(error)))?;
        let mut frames = Vec::new();
        frames
            .try_reserve_exact(count)
            .map_err(|_| refused(PoolError::Allocation))?;
        frames.resize_with(count, Frame::default);

        let memory = Mapping::anonymous(memory.size())?;
        let start = memory.base().addr().get();
        let socket = abi::socket(&memory, frame_bytes)?;
        let fd = socket.as_fd();
        let entries = |limit: NonZeroU32| limit.checked_next_power_of_two().ok_or(io::ErrorKind::InvalidInput);
        let (receives, sends) = (entries(options.receives)?.get(), entries(options.sends)?.get());
        let mut this = Self {
            fill: Ring::new(fd, &abi::FILL, receives)?,
            receive: Ring::new(fd, &abi::RECEIVE, receives)?,
            transmit: Ring::new(fd, &abi::TRANSMIT, sends)?,
            completion: Ring::new(fd, &abi::COMPLETION, sends)?,
            pool: Pool::with_arena(
                budget,
                options.frames,
                slot,
                Frames {
                    memory,
                    _charge: charge,
                },
            )
            .map_err(refused)?,
            frames: frames.into_boxed_slice(),
            frame_bytes,
            start,
            receives: options.receives.get(),
            receiving: 0,
            sends: options.sends.get(),
            sending: 0,
            dropped: 0,
            mode: Mode::Copy,
            socket,
        };
        this.refill();
        this.mode = abi::bind(this.as_fd(), interface.get(), queue, options.mode)?;
        Ok(this)
    }

    /// The mode that the kernel selected.
    #[must_use]
    pub const fn mode(&self) -> Mode {
        self.mode
    }

    /// The next received packet, from its Ethernet header, or `None` when each one was taken. Then
    /// wait until the descriptor is readable. The kernel checks no checksum of the packet.
    ///
    /// The frame goes back to the kernel after the drop of the packet and of each part of it. When
    /// the process holds each other frame, the last frame stays with the kernel: `recv` drops its
    /// packet, so that a later packet still makes the descriptor readable.
    pub fn recv(&mut self) -> Option<Backing> {
        while let Some(Descriptor { address, len, .. }) = self.receive.pop() {
            let start = address & (self.frame_bytes - 1);
            let end = start + len as usize;
            let frame = self.index(address);
            // The kernel gives back only a frame that it has.
            let Frame::Receives(mut packet) = mem::take(&mut self.frames[frame]) else {
                continue;
            };
            self.receiving -= 1;
            if self.receiving <= self.receives / 2 {
                self.refill();
            }
            if self.receiving == 0 {
                self.dropped += 1;
                self.post(packet);
                continue;
            }
            assert!(end <= self.frame_bytes, "the kernel writes each packet into one frame");
            #[expect(unsafe_code, reason = "the kernel wrote the packet")]
            // SAFETY: the frame has `end` bytes. The kernel had it, and gave each byte a value: it
            // wrote the packet, and the mapping started with zeros.
            unsafe {
                packet.set_initialized(end);
            }
            return packet.discard_prefix(start).ok();
        }
        self.refill();
        None
    }

    /// A free frame for a packet, with no byte in it. `None` when the kernel and the process hold
    /// each frame.
    pub fn frame(&mut self) -> Option<Backing> {
        self.pool.acquire().ok().or_else(|| {
            self.complete();
            self.pool.acquire().ok()
        })
    }

    /// Adds `packet` to the packets that the next [`flush`](Self::flush) gives to the kernel. It is
    /// a whole packet from its Ethernet header, in a frame of this socket: a changed packet of
    /// [`recv`](Self::recv), or one that the process wrote into a [`frame`](Self::frame).
    ///
    /// # Errors
    ///
    /// A refusal with the packet: [`Reason::Full`] or [`Reason::Packet`].
    pub fn send(&mut self, packet: Lease) -> Result<(), Refused> {
        if self.sending == self.sends {
            self.complete();
            if self.sending == self.sends {
                return Refused::err(Reason::Full, packet);
            }
        }
        let address = packet.as_ptr().addr().wrapping_sub(self.start);
        let len = u32::try_from(packet.initialized()).unwrap_or(0);
        let frame = self.index(address);
        let Some(frame) = self.frames.get_mut(frame).filter(|_| len > 0) else {
            return Refused::err(Reason::Packet, packet);
        };
        *frame = match mem::take(frame) {
            Frame::Sends(first, sends) => Frame::Sends(first, sends + 1),
            _ => Frame::Sends(packet, 1),
        };
        self.transmit.push(Descriptor {
            address,
            len,
            options: 0,
        });
        self.sending += 1;
        Ok(())
    }

    /// Gives the kernel the packets of [`send`](Self::send), and takes back the frames of the sends
    /// that ended. Gives the number of sends that did not end: the queue of the device or the send
    /// buffer of the socket was full, or the device still reads the frames. Then call it again
    /// later, for example after a timer. No readiness event tells that a send ended.
    ///
    /// # Errors
    ///
    /// The error of the kernel, for example `NetworkDown`. The packets stay in the socket.
    pub fn flush(&mut self) -> io::Result<u32> {
        self.transmit.publish();
        // The kernel sees the packets, or this process sees that the kernel waits for a call.
        fence(Ordering::SeqCst);
        let mut before = self.transmit.look();
        let mut result = Ok(());
        // One call sends only some packets. An error also comes with a packet that the device
        // dropped, so only a call that took no packet ends the loop.
        while !self.transmit.drained() && self.transmit.needs_wakeup() {
            result = abi::wake_transmit(self.as_fd());
            if self.transmit.look() == before {
                break;
            }
            before = self.transmit.look();
            result = Ok(());
        }
        self.complete();
        match result {
            Err(error) if error.kind() != io::ErrorKind::WouldBlock => Err(error),
            _ => Ok(self.sending),
        }
    }

    /// The packets that this socket lost since its bind: they came while each frame was in use, or
    /// they were larger than a frame. In the mode [`Mode::ZeroCopy`], the device counts the packets
    /// that found no frame (`ethtool -S`).
    ///
    /// # Errors
    ///
    /// The error of the kernel.
    pub fn dropped(&self) -> io::Result<u64> {
        abi::dropped(self.as_fd()).map(|dropped| dropped + self.dropped)
    }

    /// The number of the frame at `address`. The size of a frame is a power of two.
    const fn index(&self, address: usize) -> usize {
        address >> self.frame_bytes.trailing_zeros()
    }

    /// Gives `frame` to the kernel for a packet. The kernel sees it at the next publish.
    fn post(&mut self, frame: Backing) {
        let address = frame.as_ptr().addr() - self.start;
        let index = self.index(address);
        self.fill.push(address);
        self.frames[index] = Frame::Receives(frame);
        self.receiving += 1;
    }

    /// Gives back the entries of the taken packets, and then free frames for the next ones: in this
    /// order, the receive ring always has room for each frame that the kernel has.
    fn refill(&mut self) {
        self.receive.publish();
        while self.receiving < self.receives
            && let Ok(frame) = self.pool.acquire()
        {
            self.post(frame);
        }
        self.fill.publish();
        if self.fill.needs_wakeup() {
            abi::wake_receive(self.as_fd());
        }
    }

    /// Takes the sends that ended. A frame returns to the pool with its last one.
    fn complete(&mut self) {
        while let Some(address) = self.completion.pop() {
            self.sending -= 1;
            let index = self.index(address);
            let frame = &mut self.frames[index];
            *frame = match mem::take(frame) {
                Frame::Sends(packet, sends) if sends > 1 => Frame::Sends(packet, sends - 1),
                _ => Frame::Free,
            };
        }
        self.completion.publish();
    }
}

/// A refusal of the memory of the socket as an error of the system.
fn refused(error: PoolError) -> io::Error {
    io::Error::new(io::ErrorKind::OutOfMemory, error)
}
