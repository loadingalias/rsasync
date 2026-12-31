//! The tickets of the connections of a runtime. Linux takes the memory of a socket also above the memory
//! limit of the control group, and then it kills the process. So an accept waits until its connection
//! has a ticket: a descriptor, and in such a group the memory of a full socket.

use alloc::boxed::Box;
use core::alloc::AllocError;
use core::num::{NonZeroU32, NonZeroU64};
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
#[cfg(linux_kernel)]
use std::sync::Mutex;

#[cfg(linux_kernel)]
use self::buffers::Buffers;
#[cfg(linux_kernel)]
pub(super) use self::buffers::{Left, prepare};
#[cfg(linux_kernel)]
use super::borrow;
use super::{Config, Handle, Reason};
use crate::capacity::{Acquirer, Budget, Permit};
use crate::memory::try_box;

#[cfg(linux_kernel)]
mod buffers;

/// The bytes of a ticket: the most that Linux takes for a connection whose buffers have their first size.
/// With both full, Linux 6.1 and 7.0 take 144 KiB, and 4 KiB for the state of the socket.
const TICKET: u64 = 160 << 10;

/// The tickets of the connections of a runtime.
#[derive(Debug, Clone)]
pub(crate) struct Tickets {
    /// The tickets of the connections that the listeners accept.
    accepts: Budget,
    /// The memory of the other connections and of larger buffers. It keeps [`NO_LIMIT`] when the system bounds
    /// the memory of its sockets.
    #[cfg(linux_kernel)]
    rest: Budget,
}

/// The bound of a budget with no limit.
#[cfg(linux_kernel)]
const NO_LIMIT: u64 = (1 << 61) - 1;

impl Tickets {
    /// Tickets with no limit. The drivers get them before the start knows the limits of the system.
    pub(crate) fn new() -> Result<Self, AllocError> {
        Ok(Self {
            accepts: Budget::try_new(NonZeroU64::MAX)?,
            #[cfg(linux_kernel)]
            rest: Budget::try_new(NonZeroU64::MAX)?,
        })
    }

    /// Limits the tickets, before the first connection, for a runtime of `workers` workers with a driver of
    /// `config` each. The listeners can use three quarters of the resource slots and of the descriptors, and
    /// `connections` or three quarters of the `memory`. The other connections and larger buffers get the rest of
    /// it, a quarter or more. Gives the most connections that the listeners accept at one time.
    pub(crate) fn limit(
        &self,
        config: &Config,
        workers: u32,
        connections: Option<NonZeroU32>,
        memory: Option<u64>,
    ) -> u64 {
        let limit = |budget: &Budget, bytes: u64| {
            let bytes = NonZeroU64::new(bytes.max(TICKET)).unwrap_or(NonZeroU64::MIN);
            budget.lower(bytes).expect("no connection has a ticket yet");
        };
        let slots = u64::from(config.resources) * u64::from(workers.max(1));
        let most = match (connections, memory) {
            (Some(connections), _) => u64::from(connections.get()),
            (None, Some(memory)) => memory / 4 * 3 / TICKET,
            (None, None) => u64::MAX,
        };
        let accepts = most.min(slots.min(descriptors(slots)) * 3 / 4) * TICKET;
        limit(&self.accepts, accepts);
        #[cfg(linux_kernel)]
        if let Some(memory) = memory {
            limit(&self.rest, memory.saturating_sub(accepts).max(memory / 4));
        }
        self.accepts.bound() / TICKET
    }

    /// The memory of the other connections, or `None` when the system bounds the memory of its sockets.
    #[cfg(linux_kernel)]
    fn rest(&self) -> Option<&Budget> {
        (self.rest.bound() < NO_LIMIT).then_some(&self.rest)
    }

    /// The first send buffer of a connection, when the tickets pay for it.
    pub(super) fn first_send(&self) -> Option<u32> {
        cfg_select! {
            linux_kernel => self.rest().map(|_| buffers::FIRST[super::Half::Write as usize]),
            _ => None,
        }
    }

    /// The place of the accepts of one driver in the order of all drivers.
    pub(super) fn line(&self) -> Result<Pin<Box<Acquirer>>, AllocError> {
        try_box(self.accepts.acquirer()).map(Box::into_pin)
    }

    /// A ticket for an accept that waits in `line`. While there is none, `waker` waits for the end of a
    /// connection.
    pub(super) fn poll_accept(&self, line: Pin<&mut Acquirer>, waker: &Waker) -> Poll<Ticket> {
        let memory = line.poll_acquire(&mut Context::from_waker(waker), TICKET);
        memory.map(|memory| Ticket {
            _memory: memory.expect("the accepts have one ticket or more"),
            #[cfg(linux_kernel)]
            buffers: self.rest().and_then(Buffers::new),
        })
    }

    /// A ticket for a connection that this process starts or adopts. It never waits, because a wait can
    /// stop a proxy whose accepted connections need it. `None` when the system bounds the memory of its
    /// sockets.
    pub(super) fn own(&self) -> Result<Option<Ticket>, Reason> {
        cfg_select! {
            linux_kernel => {
                let Some(rest) = self.rest() else {
                    return Ok(None);
                };
                let memory = rest.reserve(TICKET).or_else(|_| self.accepts.reserve(TICKET));
                Ok(Some(Ticket {
                    _memory: memory.map_err(|_| Reason::Budget)?,
                    buffers: Buffers::new(rest),
                }))
            }
            _ => Ok(None),
        }
    }
}

/// The ticket of a connection, or the memory of another movable resource. Its drop gives both back.
#[derive(Debug)]
pub(crate) struct Ticket {
    _memory: Permit,
    /// The sizes of its buffers, when the tickets pay for them.
    #[cfg(linux_kernel)]
    buffers: Option<Box<Mutex<Buffers>>>,
}

impl Ticket {
    /// Gives the buffers of the new connection `fd` their first size, one time, when `ticket` pays for them.
    pub(super) fn fit(ticket: Option<&Self>, fd: Option<&Handle>) {
        #[cfg(linux_kernel)]
        if let (Some(ticket), Some(fd)) = (ticket, fd) {
            ticket.shrink(borrow(fd));
        }
        #[cfg(not(linux_kernel))]
        let _ = (ticket, fd);
    }
}

impl From<Permit> for Ticket {
    fn from(memory: Permit) -> Self {
        Self {
            _memory: memory,
            #[cfg(linux_kernel)]
            buffers: None,
        }
    }
}

/// The descriptors that this process can have open, after it asked for `wanted`: the usual limit of a
/// Linux login is 1,024.
pub(crate) fn descriptors(wanted: u64) -> u64 {
    cfg_select! {
        unix => {
            let mut limit = Limit { current: 0, max: 0 };
            // SAFETY: `limit` is one `rlimit`, which each call reads or writes.
            #[expect(unsafe_code, reason = "the C library reads and writes the limit")]
            unsafe {
                if getrlimit(RLIMIT_NOFILE, &raw mut limit) != 0 {
                    return u64::MAX;
                }
                // macOS refuses more than `kern.maxfilesperproc`, also below the hard limit.
                let mut current = wanted.min(limit.max);
                while current > limit.current {
                    if setrlimit(RLIMIT_NOFILE, &Limit { current, ..limit }) == 0 {
                        return current;
                    }
                    current /= 2;
                }
            }
            limit.current
        }
        _ => {
            let _ = wanted;
            u64::MAX
        }
    }
}

/// `struct rlimit` of the 64-bit targets.
#[cfg(unix)]
#[derive(Clone, Copy)]
#[repr(C)]
pub(crate) struct Limit {
    pub(crate) current: u64,
    pub(crate) max: u64,
}

/// `RLIMIT_NOFILE`: of `include/uapi/asm-generic/resource.h` on Linux, and of `sys/resource.h` of the macOS
/// 27.2 SDK, where 7 is `RLIMIT_NPROC`.
#[cfg(unix)]
pub(crate) const RLIMIT_NOFILE: core::ffi::c_int = if cfg!(linux_kernel) { 7 } else { 8 };

#[cfg(unix)]
#[expect(unsafe_code, reason = "the C library of each target gives these functions")]
unsafe extern "C" {
    /// `int getrlimit(int resource, struct rlimit *rlim)`.
    pub(crate) fn getrlimit(resource: core::ffi::c_int, limit: *mut Limit) -> core::ffi::c_int;
    /// `int setrlimit(int resource, const struct rlimit *rlim)`.
    pub(crate) fn setrlimit(resource: core::ffi::c_int, limit: *const Limit) -> core::ffi::c_int;
}
