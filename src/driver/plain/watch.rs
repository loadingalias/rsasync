//! The readiness registrations of movable streams at their home (R429). The first receive of a
//! stream that waits for readiness registers the reads of the stream at the driver of its worker:
//! one multishot poll ([`Sqe::poll_reads`]) for the life of the stream. The driver keeps each
//! registration in a table of its own, which [`Config::resources`](super::super::Config::resources)
//! bounds, so a registration takes no operation slot. The table holds the one reference of the
//! registration to the descriptor of the stream until the terminal completion of its poll, so no
//! completion names a freed descriptor. The descriptor counts the registration, so the close of
//! the stream waits for that end.
//!
//! A close or a drop of the stream ends the registration: on the thread of its home at once, and
//! else through the request list of the table, which needs no memory, and a wake of the home. A
//! completion that finds the completion queue full ends the poll with its events and no cancel,
//! and the home arms the poll again after its harvest.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::alloc::AllocError;
use std::io;

use super::PlainFd;
use crate::driver::{Driver, MAX_RESOURCES, Shared, push_now};
use crate::memory::items;
use crate::sync::Arc;
use crate::table::{CONTROL, Cause, OpId, Request};
use crate::uring::{Sqe, reads_ended};

/// The tag of the user data of a completion of a registration: a control completion with bit 60,
/// with the slot of the registration in bits 32 to 59 and its generation in bits 0 to 31. A record
/// has bit 61, and the other control completions have neither bit.
const WATCH: u64 = CONTROL | 1 << 60;

/// The bits of the user data that tell a registration from the other completions.
const WATCH_MASK: u64 = 0b1111 << 60;

/// The user data of the result of the cancel of a registration. The harvest ignores it: the
/// terminal completion of the poll ends the registration.
const WATCH_CANCEL: u64 = CONTROL | 3;

/// No slot: the end of the free list.
const NIL: u32 = u32::MAX;

/// The readiness registrations of one driver.
pub(in crate::driver) struct Watches {
    slots: Box<[Slot]>,
    /// The first free slot, or [`NIL`].
    free: u32,
    /// The registrations whose poll a full completion queue ended, which the home arms again. At
    /// the end of each turn, each entry names a registration in [`State::Again`], so the list holds
    /// at most one entry for each slot, and its capacity holds them.
    again: Vec<OpId>,
    /// The registrations whose cancel is in the kernel: a completion still comes for each one.
    removing: u32,
}

struct Slot {
    generation: u32,
    next_free: u32,
    /// The hold of the registration on the descriptor of its stream, while the slot is in use.
    fd: Option<PlainFd>,
    state: State,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Free,
    /// The poll is in the kernel.
    Armed,
    /// A full completion queue ended the poll, and the home arms it again.
    Again,
    /// The cancel of the poll is in the kernel, and the terminal completion of the poll ends the
    /// registration.
    Removing,
}

impl Watches {
    /// A table of `slots` registrations, with the request list `removals` of its home. It allocates
    /// here, one time.
    pub(in crate::driver) fn new(slots: u32) -> Result<Self, AllocError> {
        let mut again = Vec::new();
        again.try_reserve_exact(slots as usize).map_err(|_| AllocError)?;
        Ok(Self {
            slots: items(slots, |index| Slot {
                generation: 0,
                next_free: if index + 1 < slots { index + 1 } else { NIL },
                fd: None,
                state: State::Free,
            })?,
            free: if slots > 0 { 0 } else { NIL },
            again,
            removing: 0,
        })
    }

    /// Whether the cancel of a registration is in the kernel, so that a completion can still come.
    /// A registration whose poll runs is no work: the teardown cancels it.
    pub(in crate::driver) const fn busy(&self) -> bool {
        self.removing > 0
    }

    /// Whether a full completion queue ended a poll that still needs its registration.
    pub(in crate::driver) const fn needs_arm(&self) -> bool {
        !self.again.is_empty()
    }

    /// The slot of the registration `id` while it is in use.
    fn live(&mut self, id: OpId) -> Option<&mut Slot> {
        self.slots
            .get_mut(id.index() as usize)
            .filter(|slot| slot.generation == id.generation() && slot.state != State::Free)
    }

    /// Ends the registration in slot `index`: it drops its hold of the descriptor, which ends the
    /// wait of a close after the last hold, and the slot is free for the next registration.
    fn release(&mut self, index: u32) {
        let Some(slot) = self.slots.get_mut(index as usize) else {
            return;
        };
        if let Some(fd) = slot.fd.take() {
            fd.end_operation();
        }
        slot.state = State::Free;
        slot.generation = slot.generation.wrapping_add(1);
        slot.next_free = self.free;
        self.free = index;
    }

    /// Takes the completion of a registration, with its `result` and whether its poll stays armed
    /// (`more`): it marks the reads of the stream, and a terminal completion ends the poll. Gives
    /// `false` for the user data of another completion.
    pub(in crate::driver) fn complete(&mut self, user_data: u64, result: i32, more: bool) -> bool {
        if user_data & WATCH_MASK != WATCH {
            return false;
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the generation is the low 32 bits of the user data, and the slot fits in 28 bits"
        )]
        let id = OpId::new((user_data >> 32) as u32 & (MAX_RESOURCES - 1), user_data as u32);
        let Some(slot) = self.live(id) else {
            return true;
        };
        if let Some(fd) = &slot.fd {
            fd.mark_readable(reads_ended(result));
        }
        if more {
            return true;
        }
        let state = slot.state;
        match state {
            // The kernel ended a poll that it could not post: its result holds the events. An
            // error with no removal comes only at the exit of the thread or the ring that armed it.
            State::Armed if result >= 0 => {
                slot.state = State::Again;
                assert!(
                    self.again.len() < self.again.capacity(),
                    "each registration waits at most one time to be armed again"
                );
                self.again.push(id);
            }
            State::Armed => self.release(id.index()),
            State::Removing => {
                self.removing -= 1;
                self.release(id.index());
            }
            State::Again | State::Free => {}
        }
        true
    }
}

/// The user data of the completions of the poll of registration `id`.
fn user_data(id: OpId) -> u64 {
    WATCH | u64::from(id.index()) << 32 | u64::from(id.generation())
}

/// Pushes the poll of the reads of `fd` for registration `id`, and submits once when the queue is
/// full.
#[expect(unsafe_code, reason = "a poll names no memory")]
fn arm(driver: &mut Driver, id: OpId, fd: i32) -> io::Result<()> {
    // SAFETY: a poll names no memory, and the registration holds the descriptor until the
    // terminal completion of the poll.
    unsafe { push_now(&mut driver.queue, &Sqe::poll_reads(fd, user_data(id))) }
}

/// Pushes the cancel of the poll of registration `id`, and submits once when the queue is full.
#[expect(unsafe_code, reason = "a cancel names no memory")]
fn cancel(driver: &mut Driver, id: OpId) -> io::Result<()> {
    // SAFETY: a cancel names no memory.
    unsafe { push_now(&mut driver.queue, &Sqe::cancel(user_data(id), WATCH_CANCEL)) }
}

/// Asks for the removal of registration `id` at the home of `shared`, from another thread.
fn post_removal(shared: &Shared, id: OpId) {
    shared.watches.post(id, Request::Cancel(Cause::Close));
    shared.wake();
}

impl Driver {
    /// Registers the readiness of the reads of the stream `fd` at this driver. Gives `None` when
    /// the table or the submission queue has no room: the receive then starts an operation.
    pub(in crate::driver) fn watch(&mut self, fd: &PlainFd) -> Option<Watched> {
        let index = self.watches.free;
        let slot = self.watches.slots.get_mut(index as usize)?;
        let id = OpId::new(index, slot.generation);
        arm(self, id, fd.number()).ok()?;
        let slot = self.watches.slots.get_mut(index as usize)?;
        self.watches.free = slot.next_free;
        slot.fd = Some(PlainFd::clone(fd));
        slot.state = State::Armed;
        fd.start_operation();
        Some(Watched(Some((Arc::clone(&self.shared), id))))
    }

    /// Ends registration `id`: the home cancels its poll, and the terminal completion of the poll
    /// ends it. A registration that waits to be armed again ends at once.
    fn unwatch(&mut self, id: OpId) {
        let Some(state) = self.watches.live(id).map(|slot| slot.state) else {
            return;
        };
        match state {
            State::Again => self.watches.release(id.index()),
            State::Armed => {
                if cancel(self, id).is_ok() {
                    if let Some(slot) = self.watches.live(id) {
                        slot.state = State::Removing;
                    }
                    self.watches.removing += 1;
                } else {
                    // The queue stays full: the next turn takes the removal again.
                    self.shared.watches.post(id, Request::Cancel(Cause::Close));
                }
            }
            State::Removing | State::Free => {}
        }
    }

    /// Applies the removals that other threads asked for.
    pub(in crate::driver) fn take_removals(&mut self) {
        if self.shared.watches.is_empty() {
            return;
        }
        let removals = self.shared.watches.clone();
        removals.take(|id, request| {
            if matches!(request, Request::Cancel(_)) {
                self.unwatch(id);
            }
        });
    }

    /// Arms again each poll that a full completion queue ended, while the queue has room. An entry
    /// of a registration that ended meanwhile leaves the list.
    pub(in crate::driver) fn arm_again(&mut self) {
        let mut index = 0;
        let mut room = true;
        while let Some(&id) = self.watches.again.get(index) {
            let fd = match self.watches.live(id) {
                Some(slot) if slot.state == State::Again => slot.fd.as_ref().map(|fd| fd.number()),
                _ => None,
            };
            let Some(fd) = fd else {
                self.watches.again.swap_remove(index);
                continue;
            };
            if room && arm(self, id, fd).is_ok() {
                if let Some(slot) = self.watches.live(id) {
                    slot.state = State::Armed;
                }
                self.watches.again.swap_remove(index);
            } else {
                room = false;
                index += 1;
            }
        }
    }

    /// Ends each registration at the teardown: it cancels each poll that runs, whose terminal
    /// completion the teardown waits for, and ends each one that waits to be armed again.
    pub(in crate::driver) fn end_watches(&mut self) -> io::Result<()> {
        self.watches.again.clear();
        for index in 0..u32::try_from(self.watches.slots.len()).unwrap_or(u32::MAX) {
            let Some((generation, state)) = self
                .watches
                .slots
                .get(index as usize)
                .map(|slot| (slot.generation, slot.state))
            else {
                break;
            };
            let id = OpId::new(index, generation);
            match state {
                State::Armed => {
                    cancel(self, id)?;
                    if let Some(slot) = self.watches.live(id) {
                        slot.state = State::Removing;
                    }
                    self.watches.removing += 1;
                }
                State::Again => self.watches.release(index),
                State::Removing | State::Free => {}
            }
        }
        Ok(())
    }
}

/// The readiness registration of the reads of a movable stream at its home, which the stream owns:
/// the shared part of the home and the identity of the registration. A close ends it with the
/// driver of its thread, and a drop ends it too.
#[derive(Debug, Default)]
pub(crate) struct Watched(Option<(Arc<Shared>, OpId)>);

impl Watched {
    /// Whether the stream has a registration.
    pub(in crate::driver) const fn is_some(&self) -> bool {
        self.0.is_some()
    }

    /// Ends the registration with `driver`, the driver of this thread: at once when it is the
    /// home, and else through the removal list of the home.
    pub(in crate::driver) fn end(&mut self, driver: &mut Driver) {
        if let Some((shared, id)) = self.0.take() {
            if Arc::ptr_eq(&shared, &driver.shared) {
                driver.unwatch(id);
            } else {
                post_removal(&shared, id);
            }
        }
    }
}

impl Drop for Watched {
    fn drop(&mut self) {
        let Some(registration) = self.0.take() else {
            return;
        };
        // On the thread of the home, outside a turn, the driver ends it now, with no wake.
        #[cfg(all(local_io, any(target_arch = "x86_64", target_arch = "aarch64")))]
        let registration = match crate::task::with_driver(registration, |driver, (shared, id)| {
            if Arc::ptr_eq(&shared, &driver.shared) {
                driver.unwatch(id);
                None
            } else {
                Some((shared, id))
            }
        }) {
            Ok(None) => return,
            Ok(Some(registration)) | Err(registration) => registration,
        };
        post_removal(&registration.0, registration.1);
    }
}
