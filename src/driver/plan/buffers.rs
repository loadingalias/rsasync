//! The sizes of the buffers of a connection whose memory has a limit. Each buffer starts small. It grows
//! while it limits the connection and the tickets have the memory.

use alloc::boxed::Box;
use core::ffi::c_int;
use core::sync::atomic::{AtomicU32, Ordering};
use std::io;
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::UnixDatagram;
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};

use rssocket::option;
use rssocket::sys::{IPPROTO_TCP, SO_RCVBUF, SO_SNDBUF, SOL_SOCKET};

use super::super::Half;
use super::Ticket;
use crate::capacity::{Budget, Permit};
use crate::memory::try_box;

/// The first sizes of the receive buffer and of the send buffer. Linux doubles each one.
pub(super) const FIRST: [u32; 2] = [40 << 10, 16 << 10];

/// `SO_BUF_LOCK` (`include/uapi/asm-generic/socket.h`, Linux 5.15): the buffers that Linux does not tune,
/// because the program set their size.
const SO_BUF_LOCK: c_int = 72;
/// `TCP_WINDOW_CLAMP` and `TCP_INFO` (`include/uapi/linux/tcp.h`).
const TCP_WINDOW_CLAMP: c_int = 10;
const TCP_INFO: c_int = 11;

/// The option of a buffer, its bit in [`SO_BUF_LOCK`], and the file with the limits of its tuning.
const fn option_of(half: Half) -> (c_int, c_int, &'static str) {
    match half {
        Half::Read => (SO_RCVBUF, 2, "/proc/sys/net/ipv4/tcp_rmem"),
        Half::Write => (SO_SNDBUF, 1, "/proc/sys/net/ipv4/tcp_wmem"),
    }
}

/// The two buffers of a connection.
#[derive(Debug)]
pub(super) struct Buffers {
    /// What pays for larger sizes.
    rest: Budget,
    /// Four round trips of the network in nanoseconds, from the first time that a buffer can limit it.
    pace: Option<u64>,
    halves: [Buffer; 2],
}

#[derive(Debug, Default)]
struct Buffer {
    /// The size that this runtime set, or 0 when Linux or the program selects it.
    size: u32,
    /// The time of the last look, in nanoseconds. A number, because each user of a movable stream proves
    /// its fields `Send`, to a limited depth.
    seen: Option<u64>,
    memory: Option<Permit>,
}

impl Buffers {
    /// The buffers of a new connection. With no memory for them, the connection keeps the first sizes.
    pub(super) fn new(rest: &Budget) -> Option<Box<Mutex<Self>>> {
        try_box(Mutex::new(Self {
            rest: rest.clone(),
            pace: None,
            halves: Default::default(),
        }))
        .ok()
    }

    /// `half` of `fd` moved the bytes of its last look. When that took at most four round trips, its size can
    /// limit the connection, and it gets four times the size. After the largest size that a program can set,
    /// Linux tunes it. One buffer gets at most a quarter of the free memory. Gives the bytes until the next look.
    fn look(&mut self, fd: BorrowedFd<'_>, half: Half) -> u32 {
        let buffer = &mut self.halves[half as usize];
        if buffer.size == 0 {
            return u32::MAX;
        }
        let now = crate::clock::nanos();
        let took = buffer.seen.replace(now).map(|seen| now.saturating_sub(seen));
        if took.is_some_and(|took| took <= *self.pace.get_or_insert_with(|| 4 * round_trip(fd))) {
            let (most, tuned) = limits(half);
            let next = most.min(4 * buffer.size);
            let (next, price) = match 2 * u64::from(next) {
                price if next > buffer.size && price < tuned => (next, price),
                _ => (0, tuned),
            };
            if price <= self.rest.available() / 4
                && let Ok(memory) = self.rest.reserve(price)
            {
                buffer.size = grow(fd, half, buffer.size, next).unwrap_or(0);
                buffer.memory = Some(memory);
            }
        }
        if buffer.size == 0 { u32::MAX } else { buffer.size }
    }
}

/// Gives the buffer of `half` the size `next` after `size`, or the tuning of Linux with 0. Gives `next`.
///
/// # Errors
///
/// An error of the system, or `Other` when the program set another size, which stays.
fn grow(fd: BorrowedFd<'_>, half: Half, size: u32, next: u32) -> io::Result<u32> {
    let (name, lock, _) = option_of(half);
    if option::get::<u32>(fd, SOL_SOCKET, name)? != 2 * size {
        return Err(io::ErrorKind::Other.into());
    }
    if next == 0 {
        tune(fd, lock)?;
    } else {
        option::set(fd, SOL_SOCKET, name, &next)?;
        // Linux keeps the window of the first size, also with a larger buffer.
        if half == Half::Read {
            drop(option::set(fd, IPPROTO_TCP, TCP_WINDOW_CLAMP, &(2 * next)));
        }
    }
    Ok(next)
}

/// Gives the new socket `fd` of a connect or a listener the first receive buffer before the handshake. A later,
/// smaller buffer does not hold the window that Linux offered before: Linux drops data, and the peer sends it
/// again after 200 ms. The tuning stays on, because with a fixed size, Linux never offers a larger window. Before
/// Linux 5.15 it does not come back, so there the socket keeps the size of Linux.
pub(in crate::driver) fn prepare(fd: BorrowedFd<'_>) {
    let (name, lock, _) = option_of(Half::Read);
    if option::get(fd, SOL_SOCKET, SO_BUF_LOCK).is_ok_and(|locks: c_int| locks & lock == 0)
        && option::set(fd, SOL_SOCKET, name, &FIRST[Half::Read as usize]).is_ok()
    {
        drop(tune(fd, lock));
    }
}

/// Lets Linux tune the buffers of `fd` whose bits `ours` has.
fn tune(fd: BorrowedFd<'_>, ours: c_int) -> io::Result<()> {
    let locks: c_int = option::get(fd, SOL_SOCKET, SO_BUF_LOCK)?;
    option::set(fd, SOL_SOCKET, SO_BUF_LOCK, &(locks & !ours))
}

/// The shortest round trip of the connection `fd` in nanoseconds, and at least 125 µs: on a short network, the
/// wake of the peer takes longer than its answer. A Unix-domain connection has none.
fn round_trip(fd: BorrowedFd<'_>) -> u64 {
    // `tcpi_min_rtt` is at byte 148 of `struct tcp_info`, in microseconds, and -1 before the first sample.
    let shortest = option::get(fd, IPPROTO_TCP, TCP_INFO).map_or(0, |info: [c_int; 38]| info[37]);
    u64::try_from(shortest).unwrap_or(0).max(125) * 1000
}

/// The largest size of a buffer that a program can set, and the most memory that Linux takes for one that it
/// tunes.
fn limits(half: Half) -> (u32, u64) {
    static LIMITS: [OnceLock<(u32, u64)>; 2] = [const { OnceLock::new() }; 2];
    *LIMITS[half as usize].get_or_init(|| {
        let (name, _, file) = option_of(half);
        // A container does not show `net.core.rmem_max`, so a socket gives it.
        let most = UnixDatagram::unbound().and_then(|probe| {
            option::set(probe.as_fd(), SOL_SOCKET, name, &c_int::MAX)?;
            option::get::<u32>(probe.as_fd(), SOL_SOCKET, name)
        });
        let limits = std::fs::read_to_string(file).unwrap_or_default();
        let tuned = limits.split_whitespace().next_back().and_then(|last| last.parse().ok());
        (most.map_or(0, |most| most / 2), tuned.unwrap_or(u64::MAX))
    })
}

impl Ticket {
    /// The work of [`Ticket::fit`]. A connection has the sizes that the program set on its listener, and these
    /// stay.
    pub(super) fn shrink(&self, fd: BorrowedFd<'_>) {
        let Some(mut buffers) = self.buffers() else {
            return;
        };
        let locks: c_int = option::get(fd, SOL_SOCKET, SO_BUF_LOCK).unwrap_or(0);
        for half in [Half::Read, Half::Write] {
            let ((name, lock, _), first) = (option_of(half), FIRST[half as usize]);
            if locks & lock == 0 && option::set(fd, SOL_SOCKET, name, &first).is_ok() {
                buffers.halves[half as usize].size = first;
            }
        }
    }

    /// The connection `fd` leaves the runtime: Linux tunes its buffers from now on.
    pub(in crate::driver) fn leave(self, fd: BorrowedFd<'_>) {
        if let Some(buffers) = self.buffers() {
            let ours = |half| (buffers.halves[half as usize].size > 0).then_some(option_of(half).1);
            let ours = [Half::Read, Half::Write].into_iter().filter_map(ours).sum();
            drop(tune(fd, ours));
        }
    }

    fn buffers(&self) -> Option<MutexGuard<'_, Buffers>> {
        Some(self.buffers.as_ref()?.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// The bytes that one direction of a connection moves until the next look at its buffer.
#[derive(Debug, Default)]
pub(in crate::driver) struct Left(AtomicU32);

impl Left {
    /// `half` of `fd`, the connection of `ticket`, moved `result` bytes, or it failed.
    #[inline(always)]
    pub(in crate::driver) fn moved(
        &self,
        ticket: Option<&Ticket>,
        fd: BorrowedFd<'_>,
        half: Half,
        result: impl TryInto<u32>,
    ) {
        // Ordering: `Relaxed`: one operation of a direction moves its bytes at one time.
        let left = self.0.load(Ordering::Relaxed);
        let left = left.saturating_sub(result.try_into().unwrap_or(0));
        self.0.store(left, Ordering::Relaxed);
        if left == 0 {
            self.look(ticket, fd, half);
        }
    }

    #[cold]
    #[inline(never)]
    fn look(&self, ticket: Option<&Ticket>, fd: BorrowedFd<'_>, half: Half) {
        let buffers = ticket.and_then(Ticket::buffers);
        self.0.store(
            buffers.map_or(u32::MAX, |mut buffers| buffers.look(fd, half)),
            Ordering::Relaxed,
        );
    }
}
