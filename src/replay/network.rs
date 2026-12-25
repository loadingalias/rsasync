//! The network of a replay: TCP and UDP sockets in memory, behind the calls and the registrations of
//! the readiness backend. The driver keeps a descriptor of the system for each socket, which names it
//! and holds its options, and no packet goes to the system.
//!
//! Each packet of a stream has a number. The receiver puts the packets in order, and a lost one goes
//! again. A closed socket answers data with a reset, as the system does.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec::Vec;
use core::ffi::c_int;
use core::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use core::time::Duration;
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, IntoRawFd as _, OwnedFd, RawFd};

use rssocket::sys::{EMSGSIZE, IoVec, MSG_TRUNC, MsgHdr, SO_REUSEPORT, SOCK_STREAM, SOL_SOCKET};
use rssocket::{AF_INET, AF_INET6, SaFamily, SockAddrInet};

use super::{State, with};
use crate::driver::new_socket;
use crate::driver::poller::sys::{EAGAIN, EINPROGRESS, EINVAL};
use crate::driver::poller::{POLLERR, POLLHUP, POLLIN, POLLOUT, POLLRDHUP, duplicate, pointer};
use crate::uring::{Sqe, sys as ring};

/// The bytes that a stream takes from its sender before its peer reads them, at most.
const WINDOW: usize = 64 << 10;
/// The datagrams that a socket keeps for its reader, at most.
const DATAGRAMS: usize = 256;
/// The shortest time of a packet with no rule, and the most that the seed adds to it, in nanoseconds.
const DELAY_NS: u64 = 10_000;
const DELAY_NS_MORE: u64 = 990_000;
/// The wait after the first loss of a packet of a stream. Each later wait is twice the one before.
const RESEND: Duration = Duration::from_millis(200);
/// The losses of one packet that end its stream.
const LOSSES: u32 = 10;
/// The first port that the system gives, and the ports that it tries.
const PORT: u16 = 49_152;
const PORTS: usize = 64;
/// The lowest number of the descriptor of a socket. A new file or pipe gets a lower one, because the
/// replay finds a closed socket by its number.
const FLOOR: RawFd = 128;

cfg_select! {
    linux_kernel => {
        const EPIPE: i32 = 32;
        const EADDRINUSE: i32 = 98;
        const ECONNRESET: i32 = 104;
        const ENOTCONN: i32 = 107;
        const ETIMEDOUT: i32 = 110;
        const ECONNREFUSED: i32 = 111;
    }
    _ => {
        const EPIPE: i32 = 32;
        const EADDRINUSE: i32 = 48;
        const ECONNRESET: i32 = 54;
        const ENOTCONN: i32 = 57;
        const ETIMEDOUT: i32 = 60;
        const ECONNREFUSED: i32 = 61;
    }
}

/// A packet of the simulated network.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct Packet {
    /// The address of the sender.
    pub from: SocketAddr,
    /// The address of the receiver.
    pub to: SocketAddr,
    /// The bytes of the payload: 0 for a packet that opens or ends a TCP connection.
    pub len: usize,
    /// The time that the seed selected, from 10 µs to 1 ms.
    pub delay: Duration,
}

/// The rule of [`super::link`].
pub(super) type Link = Box<dyn FnMut(&Packet) -> Option<Duration> + Send>;

/// A socket in memory.
pub(super) struct Socket {
    /// The descriptor, or -1 for a connection that no accept took.
    fd: RawFd,
    stream: bool,
    /// The address, with port 0 before the bind.
    local: SocketAddr,
    peer: Option<SocketAddr>,
    host: Option<IpAddr>,
    /// The socket at the other end of a connection.
    other: Option<u64>,
    /// The connections that wait for an accept, and their limit, which is 0 for no listener.
    backlog: VecDeque<u64>,
    backlog_max: usize,
    /// The packets that the reader did not take, with their senders.
    inbox: VecDeque<(SocketAddr, VecDeque<u8>)>,
    /// The bytes that the stream can send now.
    room: usize,
    /// The number of the next packet to send and to take, and the packets that came too early.
    sent: u64,
    taken: u64,
    early: BTreeMap<u64, Body>,
    /// The peer sent the end of its stream, and this side sent its own.
    ended: bool,
    shut: bool,
    /// The close resets the connection (`SO_LINGER` with a time of 0).
    resets: bool,
    /// The error that the next call gives.
    error: Option<i32>,
    watches: Vec<Watch>,
}

/// A registration of a selector.
struct Watch {
    selector: RawFd,
    data: u64,
    events: u32,
    /// The registration ends at its first event.
    once: bool,
}

/// An event of a registration that its driver did not take.
pub(super) struct Event {
    pub(super) selector: RawFd,
    pub(super) data: u64,
    pub(super) bits: u32,
    socket: u64,
}

/// What a packet carries.
enum Body {
    /// The start of a connection.
    Open,
    /// The listener has the connection, in this socket.
    Accept(u64),
    Data(VecDeque<u8>),
    End,
    /// The connection fails with this error.
    Reset(i32),
}

/// A packet on its way, or a lost one that goes again.
pub(super) struct Flight {
    packet: Packet,
    from: u64,
    /// The receiver of a packet of a connection.
    to: Option<u64>,
    stream: bool,
    number: u64,
    lost: bool,
    losses: u32,
    body: Body,
}

impl Socket {
    fn new(fd: RawFd, stream: bool, local: SocketAddr, host: Option<IpAddr>) -> Self {
        Self {
            fd,
            stream,
            local,
            peer: None,
            host,
            other: None,
            backlog: VecDeque::new(),
            backlog_max: 0,
            inbox: VecDeque::new(),
            room: WINDOW,
            sent: 0,
            taken: 0,
            early: BTreeMap::new(),
            ended: false,
            shut: false,
            resets: false,
            error: None,
            watches: Vec::new(),
        }
    }

    pub(super) const fn fd(&self) -> RawFd {
        self.fd
    }

    /// The `poll` bits that hold now.
    fn bits(&self) -> u32 {
        let connected = !self.stream || self.other.is_some();
        [
            (!self.inbox.is_empty() || !self.backlog.is_empty() || self.ended, POLLIN),
            (connected && (self.room > 0 || self.shut), POLLOUT),
            (self.ended, POLLRDHUP),
            (self.ended && self.shut, POLLHUP),
            (self.error.is_some(), POLLERR),
        ]
        .into_iter()
        .fold(0, |bits, (holds, bit)| if holds { bits | bit } else { bits })
    }

    /// `address`, where an unspecified or a loopback address names the host of this socket.
    fn place(&self, address: SocketAddr) -> SocketAddr {
        let own = |local: IpAddr| {
            self.host
                .filter(|host| host.is_ipv4() == local.is_ipv4())
                .unwrap_or(local)
        };
        let ip = match address.ip() {
            IpAddr::V4(Ipv4Addr::UNSPECIFIED | Ipv4Addr::LOCALHOST) => own(Ipv4Addr::LOCALHOST.into()),
            IpAddr::V6(Ipv6Addr::UNSPECIFIED | Ipv6Addr::LOCALHOST) => own(Ipv6Addr::LOCALHOST.into()),
            ip => ip,
        };
        SocketAddr::new(ip, address.port())
    }

    /// Ends the connection with `error`. No later packet has the next number.
    const fn fail(&mut self, error: i32) {
        (self.error, self.ended, self.shut) = (Some(error), true, true);
        (self.other, self.taken) = (None, u64::MAX);
    }
}

/// Opens the new `socket` in the network of the replay. With no replay, or for another family, it does
/// nothing.
pub(crate) fn open(socket: OwnedFd, family: SaFamily, kind: c_int) -> OwnedFd {
    let any = match family {
        AF_INET => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        AF_INET6 => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
        _ => return socket,
    };
    if super::now().is_none() {
        return socket;
    }
    let socket = duplicate(socket.as_fd(), FLOOR).unwrap_or(socket);
    with(|state, me| {
        // The number can be of a socket that closed in this turn.
        if let Some(before) = state.socket(socket.as_raw_fd()) {
            state.close(before);
        }
        let host = state.seats[me].host;
        let local = SocketAddr::new(any, 0);
        state.add(Socket::new(socket.as_raw_fd(), kind & SOCK_STREAM != 0, local, host));
    });
    socket
}

/// The local address of `socket`, or `None` for a socket that is not in memory.
pub(crate) fn local_address(socket: BorrowedFd<'_>) -> Option<SocketAddr> {
    with(|state, _| Some(state.sockets[&state.socket(socket.as_raw_fd())?].local)).flatten()
}

/// The address of the peer of `socket`, or `None` with no peer or for a socket that is not in memory.
pub(crate) fn peer_address(socket: BorrowedFd<'_>) -> Option<SocketAddr> {
    with(|state, _| state.sockets[&state.socket(socket.as_raw_fd())?].peer).flatten()
}

/// Selects whether the close of `socket` resets its connection.
pub(crate) fn set_reset(socket: BorrowedFd<'_>, resets: bool) {
    with(|state, _| {
        if let Some(socket) = state.socket_mut(socket.as_raw_fd()) {
            socket.resets = resets;
        }
    });
}

/// Registers the socket `fd` with `data` in the selector `selector`, for the `poll` bits `events`. A
/// registration that is not `once` is edge-triggered. Gives `false`, and does nothing, for a descriptor
/// that is no socket in memory.
pub(crate) fn watch(selector: BorrowedFd<'_>, fd: RawFd, data: u64, events: u32, once: bool) -> bool {
    // A poll of a process or of a timer names no descriptor.
    if events >> 16 != 0 {
        return false;
    }
    with(|state, _| {
        let id = state.socket(fd)?;
        let selector = selector.as_raw_fd();
        state.sockets.get_mut(&id)?.watches.push(Watch {
            selector,
            data,
            events,
            once,
        });
        // The state now is the first edge.
        state.notify(id);
        Some(())
    })
    .flatten()
    .is_some()
}

/// Ends the registration of `fd` with `data` in the selector `selector`, or each one for `None`.
pub(crate) fn unwatch(selector: BorrowedFd<'_>, fd: RawFd, data: Option<u64>) {
    with(|state, _| {
        let id = state.socket(fd)?;
        let of = |own: RawFd, its: u64| own == selector.as_raw_fd() && data.is_none_or(|data| data == its);
        let socket = state.sockets.get_mut(&id)?;
        socket.watches.retain(|watch| !of(watch.selector, watch.data));
        state
            .events
            .retain(|event| event.socket != id || !of(event.selector, event.data));
        Some(())
    });
}

/// Makes the call of the entry `sqe` on a socket in memory, or gives `None` for another descriptor.
/// `region` is the region of a receive with no message header.
///
/// # Safety
///
/// `sqe` and `region` name memory for the call, as they do for a call of the system.
#[expect(unsafe_code, reason = "the entry names the memory of the call")]
pub(crate) unsafe fn call(sqe: &Sqe, region: *mut u8, len: usize) -> Option<Result<i32, i32>> {
    if sqe.opcode == ring::IORING_OP_ACCEPT {
        // SAFETY: the contract of the caller.
        return unsafe { accept(sqe) };
    }
    with(|state, _| {
        let id = state.socket(sqe.fd)?;
        let header = matches!(sqe.opcode, ring::IORING_OP_SENDMSG | ring::IORING_OP_RECVMSG);
        // SAFETY: a message entry names its header, which nothing else uses during the call.
        let header = header.then(|| unsafe { &mut *pointer::<MsgHdr>(sqe.addr) });
        let regions: Vec<IoVec> = match &header {
            // SAFETY: the header names its regions.
            Some(header) => (0..)
                .zip(0..header.msg_iovlen)
                .map(|(at, _)| unsafe { *header.msg_iov.add(at) })
                .collect(),
            None => [IoVec {
                iov_base: region.cast(),
                iov_len: len,
            }]
            .into(),
        };
        // SAFETY: the entry of a connect or a bind names an address of the system.
        let named = || unsafe { address(pointer(sqe.addr), u32::try_from(sqe.off).unwrap_or(0)) };
        Some(match sqe.opcode {
            ring::IORING_OP_POLL_ADD => match state.sockets[&id].bits() & (sqe.rw_flags | POLLERR | POLLHUP) {
                0 => Err(EAGAIN),
                bits => Ok(bits.cast_signed()),
            },
            ring::IORING_OP_CONNECT => named().ok_or(EINVAL).and_then(|to| state.connect(id, to)),
            ring::IORING_OP_BIND => named().ok_or(EINVAL).and_then(|local| state.bind(id, local)),
            ring::IORING_OP_LISTEN => state.listen(id, sqe.len as usize),
            ring::IORING_OP_SHUTDOWN => state.shutdown(id),
            ring::IORING_OP_SEND | ring::IORING_OP_SENDMSG => {
                let mut bytes = Vec::new();
                for region in regions.iter().filter(|region| region.iov_len > 0) {
                    // SAFETY: the region has its length in initialized bytes.
                    bytes.extend_from_slice(unsafe {
                        core::slice::from_raw_parts(region.iov_base.cast::<u8>(), region.iov_len)
                    });
                }
                // SAFETY: the header names its address and its control messages.
                let (to, segment) = header.map_or((None, None), |header| unsafe {
                    (address(header.msg_name.cast(), header.msg_namelen), segment(header))
                });
                state.send(id, &bytes, to, segment)
            }
            // SAFETY: the regions and the header name memory for the call.
            ring::IORING_OP_RECV | ring::IORING_OP_RECVMSG => unsafe { state.recv(id, &regions, header) },
            _ => Err(EINVAL),
        })
    })
    .flatten()
}

/// The accept of [`call`]: it makes the descriptor of the connection between two uses of the state.
///
/// # Safety
///
/// As for [`call`].
#[expect(unsafe_code, reason = "the entry names the memory of the address")]
unsafe fn accept(sqe: &Sqe) -> Option<Result<i32, i32>> {
    let (waits, local) = with(|state, _| {
        let listener = state.socket_mut(sqe.fd)?;
        Some((!listener.backlog.is_empty(), listener.local))
    })
    .flatten()?;
    if !waits {
        return Some(Err(EAGAIN));
    }
    let fd = match new_socket(if local.is_ipv4() { AF_INET } else { AF_INET6 }, SOCK_STREAM) {
        Ok(socket) => socket.into_raw_fd(),
        Err(error) => return Some(Err(error.raw_os_error().unwrap_or(EINVAL))),
    };
    let peer = with(|state, _| {
        // The connection has its socket already, and the descriptor goes to it.
        let made = state.socket(fd)?;
        state.sockets.remove(&made);
        let id = state.socket_mut(sqe.fd)?.backlog.pop_front()?;
        let socket = state.sockets.get_mut(&id)?;
        socket.fd = fd;
        socket.peer
    })
    .flatten()?;
    if sqe.addr != 0 {
        let (name, len) = SockAddrInet::new(peer);
        // SAFETY: the entry of an accept names room for an address and its length.
        unsafe {
            pointer::<SockAddrInet>(sqe.addr).write_unaligned(name);
            pointer::<u32>(sqe.off).write_unaligned(len);
        }
    }
    Some(Ok(fd))
}

/// The address of `len` bytes at `name`, or `None` for no address.
///
/// # Safety
///
/// `name` is null, or it names the storage of an address of the system.
#[expect(unsafe_code, reason = "the caller names the address")]
unsafe fn address(name: *const SockAddrInet, len: u32) -> Option<SocketAddr> {
    if name.is_null() || len == 0 {
        return None;
    }
    // SAFETY: the contract of the caller.
    unsafe { name.read_unaligned() }.to_socket_addr(len)
}

/// The size of each datagram of a segmented send, whose control message is the first one.
///
/// # Safety
///
/// `header` names its control messages.
#[expect(unsafe_code, reason = "the header names its control messages")]
#[cfg(linux_kernel)]
unsafe fn segment(header: &MsgHdr) -> Option<usize> {
    use rssocket::sys::{SOL_UDP, UDP_SEGMENT};

    if header.msg_controllen < 18 {
        return None;
    }
    let control = header.msg_control.cast::<u8>();
    // SAFETY: a `struct cmsghdr` has its level and its type at the bytes 8 and 12, and its data at 16.
    unsafe {
        (control.add(8).cast::<[c_int; 2]>().read_unaligned() == [SOL_UDP, UDP_SEGMENT])
            .then(|| usize::from(control.add(16).cast::<u16>().read_unaligned()))
    }
}

/// macOS has no segmented send.
///
/// # Safety
///
/// None.
#[expect(unsafe_code, reason = "the form of Linux reads the memory of the header")]
#[cfg(target_vendor = "apple")]
const unsafe fn segment(_header: &MsgHdr) -> Option<usize> {
    None
}

impl State {
    /// The identifier of the socket with the descriptor `fd`.
    fn socket(&self, fd: RawFd) -> Option<u64> {
        self.sockets
            .iter()
            .find_map(|(id, socket)| (socket.fd == fd).then_some(*id))
    }

    fn socket_mut(&mut self, fd: RawFd) -> Option<&mut Socket> {
        self.sockets.values_mut().find(|socket| socket.fd == fd)
    }

    fn add(&mut self, socket: Socket) -> u64 {
        self.sequence += 1;
        self.sockets.insert(self.sequence, socket);
        self.sequence
    }

    /// The live socket `id`.
    fn get(&mut self, id: u64) -> Result<&mut Socket, i32> {
        self.sockets.get_mut(&id).ok_or(ENOTCONN)
    }

    /// Gives an event to each registration of the socket `id` that waits for its state.
    fn notify(&mut self, id: u64) {
        let Some(socket) = self.sockets.get_mut(&id) else {
            return;
        };
        let now = socket.bits();
        socket.watches.retain(|watch| {
            let bits = now & (watch.events | POLLERR | POLLHUP);
            if bits != 0 {
                self.events.push(Event {
                    selector: watch.selector,
                    data: watch.data,
                    bits,
                    socket: id,
                });
            }
            bits == 0 || !watch.once
        });
    }

    fn bind(&mut self, id: u64, address: SocketAddr) -> Result<i32, i32> {
        let socket = self.get(id)?;
        let (fd, stream, mut local) = (socket.fd, socket.stream, socket.place(address));
        let free = if address.port() == 0 {
            // The system gives a free port at random, too.
            (0..PORTS).any(|_| {
                local.set_port(PORT + u16::try_from(self.below(u64::from(u16::MAX - PORT))).unwrap_or(0));
                self.sockets.values().all(|socket| socket.local != local)
            })
        } else {
            // A connection does not hold its port, as with `SO_REUSEADDR`.
            !self.sockets.values().any(|socket| {
                let holds = socket.stream == stream && socket.local == local && (!stream || socket.peer.is_none());
                holds && !(shares(socket.fd) && shares(fd))
            })
        };
        if !free {
            return Err(EADDRINUSE);
        }
        self.get(id)?.local = local;
        Ok(0)
    }

    /// Gives the socket `id` a port, if it has none.
    fn bound(&mut self, id: u64) -> Result<i32, i32> {
        match self.get(id)?.local {
            local if local.port() == 0 => self.bind(id, local),
            _ => Ok(0),
        }
    }

    fn listen(&mut self, id: u64, backlog: usize) -> Result<i32, i32> {
        self.bound(id)?;
        self.get(id)?.backlog_max = backlog.max(1);
        Ok(0)
    }

    /// The first call starts the connection. A later one gives its result.
    fn connect(&mut self, id: u64, to: SocketAddr) -> Result<i32, i32> {
        let socket = self.get(id)?;
        if let Some(error) = socket.error.take() {
            return Err(error);
        }
        if socket.other.is_some() {
            return Ok(0);
        }
        if socket.peer.is_none() {
            self.bound(id)?;
            let socket = self.get(id)?;
            socket.peer = Some(socket.place(to));
            self.transmit(id, None, Body::Open);
        }
        Err(EINPROGRESS)
    }

    fn shutdown(&mut self, id: u64) -> Result<i32, i32> {
        let socket = self.get(id)?;
        if socket.other.is_none() {
            return Err(ENOTCONN);
        }
        if !core::mem::replace(&mut socket.shut, true) {
            self.transmit(id, None, Body::End);
            self.notify(id);
        }
        Ok(0)
    }

    fn send(&mut self, id: u64, bytes: &[u8], to: Option<SocketAddr>, segment: Option<usize>) -> Result<i32, i32> {
        let socket = self.get(id)?;
        if let Some(error) = socket.error.take() {
            return Err(error);
        }
        let len = if socket.stream {
            if socket.shut || socket.other.is_none() {
                return Err(if socket.shut { EPIPE } else { ENOTCONN });
            }
            let len = bytes.len().min(socket.room);
            if len < bytes.len() && len == 0 {
                return Err(EAGAIN);
            }
            socket.room -= len;
            // A part comes later than the other one, so a reader sees short reads.
            let cut = usize::try_from(self.below(len as u64)).unwrap_or(0);
            for part in [&bytes[..cut], &bytes[cut..len]] {
                if !part.is_empty() {
                    self.transmit(id, None, Body::Data(part.to_vec().into()));
                }
            }
            len
        } else {
            let to = socket.place(to.ok_or(ENOTCONN)?);
            let size = segment.unwrap_or(bytes.len()).max(1);
            // The most bytes that the system takes in one datagram.
            let size_max = match to {
                _ if cfg!(target_vendor = "apple") => 9_216,
                SocketAddr::V4(_) => 65_507,
                SocketAddr::V6(_) => 65_527,
            };
            if size > size_max {
                return Err(EMSGSIZE);
            }
            self.bound(id)?;
            // An empty datagram goes too.
            for datagram in bytes.chunks(size).chain(bytes.is_empty().then_some(bytes)) {
                self.transmit(id, Some(to), Body::Data(datagram.to_vec().into()));
            }
            bytes.len()
        };
        Ok(i32::try_from(len).unwrap_or(i32::MAX))
    }

    /// Receives from the first packet, so a receive of a stream can be short.
    ///
    /// # Safety
    ///
    /// The regions and `header` name memory for the call.
    #[expect(unsafe_code, reason = "the caller names the memory of the receive")]
    unsafe fn recv(&mut self, id: u64, regions: &[IoVec], header: Option<&mut MsgHdr>) -> Result<i32, i32> {
        let socket = self.get(id)?;
        let Some((from, mut packet)) = socket.inbox.pop_front() else {
            return match socket.error.take() {
                Some(error) => Err(error),
                None if socket.ended => Ok(0),
                None if socket.stream && socket.peer.is_none() => Err(ENOTCONN),
                None => Err(EAGAIN),
            };
        };
        let mut count = 0;
        for region in regions {
            let len = region.iov_len.min(packet.len());
            // SAFETY: the region has room for its length, and `len` is at most that.
            unsafe { core::ptr::copy_nonoverlapping(packet.make_contiguous().as_ptr(), region.iov_base.cast(), len) };
            packet.drain(..len);
            count += len;
        }
        let rest = !packet.is_empty();
        let sender = socket.other.filter(|_| socket.stream);
        if rest && socket.stream {
            socket.inbox.push_front((from, packet));
        }
        if let Some(header) = header {
            if !header.msg_name.is_null() {
                let (name, len) = SockAddrInet::new(from);
                // SAFETY: the header names room for an address.
                unsafe { header.msg_name.cast::<SockAddrInet>().write_unaligned(name) };
                header.msg_namelen = len;
            }
            header.msg_controllen = 0;
            header.msg_flags = if rest && sender.is_none() { MSG_TRUNC } else { 0 };
        }
        // The sender gets its room back at once.
        if let Some(id) = sender
            && let Some(sender) = self.sockets.get_mut(&id)
        {
            let full = sender.room == 0;
            sender.room += count;
            if full {
                self.notify(id);
            }
        }
        Ok(i32::try_from(count).unwrap_or(i32::MAX))
    }

    /// The descriptor of the socket `id` closed.
    pub(super) fn close(&mut self, id: u64) {
        let Some(socket) = self.sockets.get(&id) else {
            return;
        };
        if socket.stream && socket.other.is_some() {
            // Data with no reader, and a connection with no accept, end with a reset.
            if socket.resets || socket.fd < 0 || !socket.inbox.is_empty() {
                self.transmit(id, None, Body::Reset(ECONNRESET));
            } else if !socket.shut {
                self.transmit(id, None, Body::End);
            }
        }
        self.events.retain(|event| event.socket != id);
        for waiting in self
            .sockets
            .remove(&id)
            .map(|socket| socket.backlog)
            .unwrap_or_default()
        {
            self.close(waiting);
        }
    }

    /// Sends `body` from the socket `id` to `to`, or to its peer.
    fn transmit(&mut self, id: u64, to: Option<SocketAddr>, body: Body) {
        let Some(socket) = self.sockets.get_mut(&id) else {
            return;
        };
        let Some(to) = to.or(socket.peer) else {
            return;
        };
        let number = socket.sent;
        socket.sent += 1;
        let flight = Flight {
            packet: Packet {
                from: socket.local,
                to,
                len: if let Body::Data(bytes) = &body { bytes.len() } else { 0 },
                delay: Duration::ZERO,
            },
            from: id,
            to: socket.other,
            stream: socket.stream,
            number,
            lost: false,
            losses: 0,
            body,
        };
        self.launch(flight);
    }

    /// Asks the rule of the network for the time of `flight`.
    fn launch(&mut self, mut flight: Flight) {
        flight.packet.delay = Duration::from_nanos(DELAY_NS + self.below(DELAY_NS_MORE));
        let time = match &mut self.link {
            Some(rule) => rule(&flight.packet),
            None => Some(flight.packet.delay),
        };
        match time {
            Some(time) => self.fly(flight, time),
            None if flight.stream => self.lose(flight),
            None => {}
        }
    }

    /// Loses `flight`, which its sender sends again after a wait.
    fn lose(&mut self, mut flight: Flight) {
        flight.lost = true;
        let wait = RESEND * (1 << flight.losses);
        self.fly(flight, wait);
    }

    fn fly(&mut self, flight: Flight, time: Duration) {
        self.sequence += 1;
        self.flights.insert((self.after(time), self.sequence), flight);
    }

    /// Takes each packet whose time came.
    pub(super) fn land(&mut self) {
        while let Some(entry) = self.flights.first_entry()
            && entry.key().0 <= self.now
        {
            let mut flight = entry.remove();
            if core::mem::take(&mut flight.lost) {
                self.resend(flight);
            } else if flight.stream {
                self.arrive(flight);
            } else if let Some(id) = self.receiver(&flight)
                && let Some(socket) = self.sockets.get_mut(&id)
                && socket.inbox.len() < DATAGRAMS
                && let Body::Data(bytes) = core::mem::replace(&mut flight.body, Body::End)
            {
                socket.inbox.push_back((flight.packet.from, bytes));
                self.notify(id);
            }
        }
    }

    /// Sends a lost packet again, or ends its stream after the last loss.
    fn resend(&mut self, mut flight: Flight) {
        flight.losses += 1;
        if flight.losses < LOSSES {
            self.launch(flight);
        } else if let Some(socket) = self.sockets.get_mut(&flight.from) {
            socket.fail(ETIMEDOUT);
            self.notify(flight.from);
        }
    }

    /// The socket that takes the datagram or the new connection of `flight`.
    fn receiver(&self, flight: &Flight) -> Option<u64> {
        let takes = |socket: &Socket| {
            socket.stream == flight.stream
                && socket.local == flight.packet.to
                && (!socket.stream || socket.backlog_max > 0)
        };
        let found: Vec<u64> = (self.sockets.iter())
            .filter_map(|(id, socket)| takes(socket).then_some(*id))
            .collect();
        // The sockets of one address share its senders by their ports.
        let index = usize::from(flight.packet.from.port()).checked_rem(found.len())?;
        found.get(index).copied()
    }

    /// The packet `flight` of a stream comes to its receiver.
    fn arrive(&mut self, mut flight: Flight) {
        if let Body::Open = flight.body {
            return self.open(flight);
        }
        let Some((id, socket)) = flight.to.and_then(|id| Some((id, self.sockets.get_mut(&id)?))) else {
            // The receiver closed.
            if let Body::Data(_) | Body::Accept(_) = flight.body {
                self.reject(&flight, ECONNRESET);
            }
            return;
        };
        if let Body::Reset(error) = flight.body {
            // A reset can come before the data.
            socket.fail(error);
        } else {
            socket
                .early
                .insert(flight.number, core::mem::replace(&mut flight.body, Body::End));
        }
        while let Some(body) = socket.early.remove(&socket.taken) {
            socket.taken += 1;
            match body {
                Body::Accept(other) => socket.other = Some(other),
                Body::Data(bytes) => socket.inbox.push_back((flight.packet.from, bytes)),
                Body::Open | Body::End | Body::Reset(_) => socket.ended = true,
            }
        }
        self.notify(id);
    }

    /// A new connection comes to its listener, which has its socket until an accept.
    fn open(&mut self, flight: Flight) {
        let Some(id) = self.receiver(&flight) else {
            return self.reject(&flight, ECONNREFUSED);
        };
        let listener = &self.sockets[&id];
        if listener.backlog.len() >= listener.backlog_max {
            return self.lose(flight);
        }
        let mut socket = Socket::new(-1, true, listener.local, listener.host);
        (socket.peer, socket.other, socket.taken) = (Some(flight.packet.from), Some(flight.from), 1);
        // macOS does not give a connection this option of its listener.
        socket.resets = cfg!(linux_kernel) && listener.resets;
        let made = self.add(socket);
        self.transmit(made, None, Body::Accept(made));
        if let Some(listener) = self.sockets.get_mut(&id) {
            listener.backlog.push_back(made);
        }
        self.notify(id);
    }

    /// Answers `flight` with a reset, which gives its sender `error`.
    fn reject(&mut self, flight: &Flight, error: i32) {
        self.launch(Flight {
            packet: Packet {
                from: flight.packet.to,
                to: flight.packet.from,
                len: 0,
                ..flight.packet
            },
            from: 0,
            to: Some(flight.from),
            stream: true,
            number: 0,
            lost: false,
            losses: 0,
            body: Body::Reset(error),
        });
    }
}

/// Whether the socket `fd` shares its address with other sockets (`SO_REUSEPORT`).
#[expect(unsafe_code, reason = "the driver holds the descriptor of each socket of the replay")]
fn shares(fd: RawFd) -> bool {
    // SAFETY: the socket did not close: the replay checks it at each turn.
    fd >= 0
        && rssocket::option::get::<c_int>(unsafe { BorrowedFd::borrow_raw(fd) }, SOL_SOCKET, SO_REUSEPORT)
            .is_ok_and(|shares| shares != 0)
}
