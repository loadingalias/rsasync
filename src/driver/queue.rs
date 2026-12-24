//! The submission and completion queues of a driver: the io_uring ring, or the epoll poller, on
//! Linux, the kqueue poller on macOS, and the completion port on Windows. The pollers and the port
//! take the entries of a ring and post the completions that a ring posts for them.

use std::io;
#[cfg(unix)]
use std::os::fd::BorrowedFd;
#[cfg(all(local_io, unix))]
use std::os::fd::OwnedFd;

#[cfg(target_os = "windows")]
use super::iocp::{self, Port, Token};
#[cfg(unix)]
use super::poller::{self, Poller, Token};
#[cfg(linux_kernel)]
use crate::uring::Ring;
use crate::uring::{BufferRing, Cqe, Sqe};

/// The queues of the backend of a driver.
#[derive(Debug)]
pub(crate) enum Queue {
    #[cfg(linux_kernel)]
    Ring(Ring),
    #[cfg(unix)]
    Poller(Poller),
    #[cfg(target_os = "windows")]
    Port(Port),
}

/// The ready completions of a backend, in order.
pub(crate) enum Completions<'a> {
    #[cfg(linux_kernel)]
    Ring(crate::uring::Completions<'a>),
    #[cfg(unix)]
    Poller(poller::Completions<'a>),
    #[cfg(target_os = "windows")]
    Port(iocp::Completions<'a>),
}

#[cfg(linux_kernel)]
impl Completions<'_> {
    /// Gives `f` the user data of each of the next `count` ready completions of a ring at most,
    /// with no take. The other backends give none: no completion of theirs names a record.
    pub(crate) fn ahead(&self, count: u32, f: impl FnMut(u64)) {
        if let Self::Ring(completions) = self {
            completions.ahead(count, f);
        }
    }
}

impl Iterator for Completions<'_> {
    type Item = Cqe;

    fn next(&mut self) -> Option<Cqe> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(completions) => completions.next(),
            #[cfg(unix)]
            Self::Poller(completions) => completions.next(),
            #[cfg(target_os = "windows")]
            Self::Port(completions) => completions.next(),
        }
    }
}

impl Queue {
    /// Copies `entry` to the submission queue. `token` gives its resource, which only a poller and a
    /// port need.
    ///
    /// # Safety
    ///
    /// The contract of [`Ring::push`].
    #[expect(unsafe_code, reason = "the backend uses the memory that the entry names")]
    #[inline(always)]
    pub(crate) unsafe fn push(&mut self, entry: Sqe, token: impl FnOnce() -> Option<Token>) -> Result<(), ()> {
        match self {
            // SAFETY: the caller's contract.
            #[cfg(linux_kernel)]
            Self::Ring(ring) => unsafe { ring.push(entry) }.map_err(drop),
            // The call takes a copy, so the entry for a ring stays in registers.
            #[cfg(unix)]
            Self::Poller(poller) => poller.push(&{ entry }, token()).map_err(drop),
            #[cfg(target_os = "windows")]
            Self::Port(port) => port.push(entry, token()).map_err(drop),
        }
    }

    /// Takes the pushed entries, and returns when `wait` completions are ready, or for the poller
    /// also when a wake came. Gives the number of entries that the backend took.
    pub(crate) fn submit(&mut self, wait: u32) -> io::Result<u32> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.submit(wait),
            #[cfg(unix)]
            Self::Poller(poller) => poller.submit(wait),
            #[cfg(target_os = "windows")]
            Self::Port(port) => port.submit(wait),
        }
    }

    /// Submits as [`Queue::submit`] does, and waits at most until `until`. The end of the time is
    /// no error. Each backend reads the time that is left at each entry of its wait, so a wait that
    /// ends early and starts again does not start the time again.
    #[inline]
    pub(crate) fn submit_until(&mut self, wait: u32, until: crate::clock::Until) -> io::Result<u32> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.submit_until(wait, until),
            #[cfg(unix)]
            Self::Poller(poller) => poller.submit_until(wait, until),
            #[cfg(target_os = "windows")]
            Self::Port(port) => port.submit_until(wait, until),
        }
    }

    /// Whether a submit has work with no entry to submit. The poller and the port always look for
    /// events.
    pub(crate) fn needs_enter(&self) -> bool {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.needs_enter(),
            #[cfg(unix)]
            Self::Poller(_) => true,
            #[cfg(target_os = "windows")]
            Self::Port(_) => true,
        }
    }

    /// Whether work remains for the next turn with no entry to submit: deferred work of the
    /// kernel, or events that the last wait of the poller or the port did not take. The turn took
    /// `_completed` completions and cleared the wake descriptor.
    pub(crate) fn more(&mut self, _completed: u32) -> bool {
        match self {
            // The kernel adds deferred work before it sets the flag. When the owner runs the work
            // between the two, the flag stays with no work, and no entry clears it. So after a turn
            // with no completion, the kernel must answer: a wait with no time runs all the work, or
            // gives a completion. Work that comes later signals the wake descriptor.
            #[cfg(linux_kernel)]
            Self::Ring(ring) => {
                ring.needs_enter()
                    && (_completed > 0
                        || ring.submit_timeout(1, core::time::Duration::ZERO).is_err()
                        || ring.ready_len() > 0)
            }
            #[cfg(unix)]
            Self::Poller(poller) => poller.more(),
            #[cfg(target_os = "windows")]
            Self::Port(port) => port.more(),
        }
    }

    pub(crate) fn entries(&self) -> u32 {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.entries(),
            #[cfg(unix)]
            Self::Poller(poller) => poller.entries(),
            #[cfg(target_os = "windows")]
            Self::Port(port) => port.entries(),
        }
    }

    pub(crate) fn room(&self) -> u32 {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.room(),
            #[cfg(unix)]
            Self::Poller(poller) => poller.room(),
            #[cfg(target_os = "windows")]
            Self::Port(port) => port.room(),
        }
    }

    pub(crate) fn unsubmitted(&self) -> u32 {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.unsubmitted(),
            #[cfg(unix)]
            Self::Poller(poller) => poller.unsubmitted(),
            #[cfg(target_os = "windows")]
            Self::Port(port) => port.unsubmitted(),
        }
    }

    pub(crate) fn ready(&self) -> bool {
        self.ready_len() > 0
    }

    /// The number of ready completions.
    #[inline]
    pub(crate) fn ready_len(&self) -> u32 {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.ready_len(),
            #[cfg(unix)]
            Self::Poller(poller) => poller.ready_len(),
            #[cfg(target_os = "windows")]
            Self::Port(port) => port.ready_len(),
        }
    }

    pub(crate) fn completions(&mut self) -> Completions<'_> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => Completions::Ring(ring.completions()),
            #[cfg(unix)]
            Self::Poller(poller) => Completions::Poller(poller.completions()),
            #[cfg(target_os = "windows")]
            Self::Port(port) => Completions::Port(port.completions()),
        }
    }

    /// The descriptor that a host reactor waits for: the wake descriptor of a ring, which the
    /// kernel signals, or the epoll descriptor.
    #[cfg(linux_kernel)]
    pub(crate) fn readable<'a>(&'a self, wake: BorrowedFd<'a>) -> BorrowedFd<'a> {
        match self {
            Self::Ring(_) => wake,
            Self::Poller(poller) => poller.fd(),
        }
    }

    /// The descriptor that a host reactor waits for: the kqueue.
    #[cfg(target_vendor = "apple")]
    pub(crate) fn readable(&self) -> BorrowedFd<'_> {
        let Self::Poller(poller) = self;
        poller.fd()
    }

    /// The number of the descriptor of the backend, which is readable while it holds an event or a
    /// completion of the kernel: the ring, or the epoll descriptor.
    #[cfg(all(movable_io, linux_kernel))]
    pub(crate) fn number(&self) -> std::os::fd::RawFd {
        match self {
            Self::Ring(ring) => ring.fd(),
            Self::Poller(poller) => std::os::fd::AsRawFd::as_raw_fd(&poller.fd()),
        }
    }

    /// Whether the backend is an io_uring ring.
    #[cfg(local_io)]
    pub(crate) const fn is_ring(&self) -> bool {
        cfg_select! {
            linux_kernel => matches!(self, Self::Ring(_)),
            _ => false,
        }
    }

    /// A new descriptor of the backend, the target of the wake messages of local tasks. A message
    /// to the descriptor of a poller fails, and the home is then woken by its wake descriptor.
    #[cfg(all(local_io, unix))]
    pub(crate) fn duplicate(&self) -> io::Result<OwnedFd> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => ring.duplicate(),
            Self::Poller(poller) => poller.fd().try_clone_to_owned(),
        }
    }

    /// Registers a buffer ring of `entries` entries as the buffer group `group`.
    pub(crate) fn provide(&mut self, entries: u16, group: u16) -> io::Result<BufferRing> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => BufferRing::register(ring, entries, group),
            #[cfg(unix)]
            Self::Poller(poller) => {
                let buffers = BufferRing::unregistered(entries, group)?;
                poller.provide_group(buffers.base(), entries);
                Ok(buffers)
            }
            #[cfg(target_os = "windows")]
            Self::Port(port) => {
                let buffers = BufferRing::unregistered(entries, group)?;
                port.provide_group(buffers.base(), entries);
                Ok(buffers)
            }
        }
    }

    /// Ends the buffer ring of [`Queue::provide`] and frees its memory. A failure leaves the ring
    /// registered, and its memory leaks.
    pub(crate) fn release(&mut self, buffers: BufferRing) -> io::Result<()> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(ring) => buffers.unregister(ring),
            #[cfg(unix)]
            Self::Poller(poller) => {
                poller.release_group();
                buffers.free();
                Ok(())
            }
            #[cfg(target_os = "windows")]
            Self::Port(port) => {
                port.release_group();
                buffers.free();
                Ok(())
            }
        }
    }

    /// The ring, for a call that changes none of its queues, such as a registration.
    #[cfg(linux_kernel)]
    pub(crate) const fn as_ring(&self) -> Option<&Ring> {
        match self {
            Self::Ring(ring) => Some(ring),
            Self::Poller(_) => None,
        }
    }

    /// Whether the wake descriptor needs its clear: a poller only after it saw the wake.
    #[cfg(unix)]
    pub(crate) fn take_woken(&mut self) -> bool {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(_) => true,
            Self::Poller(poller) => poller.take_woken(),
        }
    }

    /// The ring, for the parts of the driver and the tests that only io_uring has.
    #[cfg(linux_kernel)]
    pub(crate) fn ring(&mut self) -> Option<&mut Ring> {
        match self {
            Self::Ring(ring) => Some(ring),
            Self::Poller(_) => None,
        }
    }

    /// The port.
    #[cfg(target_os = "windows")]
    pub(crate) fn port(&mut self) -> &mut Port {
        let Self::Port(port) = self;
        port
    }

    /// The poller.
    #[cfg(unix)]
    pub(crate) fn poller(&mut self) -> Option<&mut Poller> {
        match self {
            #[cfg(linux_kernel)]
            Self::Ring(_) => None,
            Self::Poller(poller) => Some(poller),
        }
    }
}
