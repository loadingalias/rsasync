//! The operation table of one home driver.
//!
//! Each accepted operation has a slot from before its submission to its terminal event. The slot
//! holds the resources of the operation, `T`, by value: the buffer that the kernel uses, its
//! charge, and any other memory that the submission names. The table returns or drops them exactly
//! once, and never before their terminal event. Thus a dropped or forgotten consumer frees nothing
//! that the kernel still uses, and no destructor of a future has to run.
//!
//! - Identity: an [`OpId`] is a slot and the generation of the slot. A slot gets the next
//!   generation when it frees, so an identity that outlives its operation is stale, and the table
//!   ignores it.
//! - Debt and the terminal event: [`Table::begin`] records the resources and the [`Shape`] of an
//!   operation before the backend submits it. The shape gives the event that releases the
//!   resources, by the terminal-event table of the design.
//! - Interest apart from ownership: when the consumer ends its interest, the operation and its
//!   resources stay. At the terminal event, the table gives them back to the driver, which applies
//!   the abandoned rule.
//! - Requests from other threads: [`Requests::post`] records a cancel or the end of interest in the
//!   one request entry of the slot, with no allocation, and the home takes them with
//!   [`Table::take_requests`]. A cancel result changes nothing: the operation waits for its own
//!   terminal event.
//!
//! The backends give each completion to [`Table::complete`] as a backend-neutral [`Event`]. A test
//! gives the same transitions its own events, in any order, and any cancel result.
//!
//! A slot holds `T` inline, in a slice that the table allocates once, so `T` keeps its address
//! while the operation runs. The table of a driver holds a caller's buffer in `T` as a
//! [`Backing`](crate::buffer::Backing) or a [`Lease`](crate::buffer::Lease), with no allocation.

#[cfg(all(test, loom))]
mod explore;
#[cfg(test)]
pub(crate) mod tests;

use alloc::boxed::Box;
use core::alloc::AllocError;
use core::mem::{self, ManuallyDrop};

use crate::memory::items;
use crate::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use crate::sync::{Arc, try_arc};

/// The largest number of slots: a slot index has 30 bits of the user data.
pub(crate) const MAX_SLOTS: u32 = 1 << 30;

/// The user data of a cancel result: this tag and the user data of the target.
const CANCEL_RESULT: u64 = 1 << 63;

/// The user data of another completion of the driver, for example a wake message.
pub(crate) const CONTROL: u64 = 0b11 << 62;

/// No slot: the end of a list.
const NIL: u32 = u32::MAX;

/// The request bits of a request entry. The upper 32 bits hold the generation of the target.
const CANCEL: u64 = 1 << 0;
const END_INTEREST: u64 = 1 << 1;
const CLOSE: u64 = 1 << 2;
/// The entry is in the list of the home.
const QUEUED: u64 = 1 << 31;

/// The identity of an operation: its slot and the generation of the slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OpId {
    index: u32,
    generation: u32,
}

impl OpId {
    /// The user data of the submission. Bits 62 and 63 are clear.
    pub(crate) fn user_data(self) -> u64 {
        u64::from(self.index) << 32 | u64::from(self.generation)
    }

    /// The slot of the operation.
    pub(crate) fn index(self) -> u32 {
        self.index
    }

    /// The generation of the slot that the operation has.
    pub(crate) fn generation(self) -> u32 {
        self.generation
    }

    /// The identity of slot `index` at `generation` in another table of a home that posts its
    /// requests in a [`Requests`]: the readiness registrations of a driver (R429).
    #[cfg(all(feature = "movable", linux_kernel))]
    pub(crate) const fn new(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }

    /// The operation that `user_data` names, or `None` for the user data of a cancel result or of
    /// another completion of the driver.
    pub(crate) fn from_user_data(user_data: u64) -> Option<Self> {
        (user_data & CONTROL == 0).then(|| Self::from_bits(user_data))
    }

    /// The user data of a cancel of this operation, so that its result reaches
    /// [`Table::complete`] as a cancel result.
    pub(crate) fn cancel_user_data(self) -> u64 {
        CANCEL_RESULT | self.user_data()
    }

    /// The target of the cancel result of `user_data`, or `None` for other user data.
    pub(crate) fn from_cancel_user_data(user_data: u64) -> Option<Self> {
        (user_data & CONTROL == CANCEL_RESULT).then(|| Self::from_bits(user_data))
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "the generation is the low 32 bits of the user data, and the index fits in 30 bits"
    )]
    fn from_bits(bits: u64) -> Self {
        Self {
            index: (bits >> 32) as u32 & (MAX_SLOTS - 1),
            generation: bits as u32,
        }
    }
}

/// The completions that an operation posts, by the terminal-event table of the design.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Shape {
    /// One completion, which is terminal.
    Single,
    /// Items while each completion has `more`; the completion without it is terminal.
    Multishot,
    /// A send result is final for its direction, even when it promises a release notice.
    #[cfg(linux_kernel)]
    ZeroCopy,
    /// The reserved slot for a buffer release has no kernel cancellation target.
    #[cfg(linux_kernel)]
    Notice,
}

/// A completion, in the terms of every backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Event {
    pub(crate) result: i32,
    /// The operation posts more completions (`IORING_CQE_F_MORE`).
    pub(crate) more: bool,
}

/// What [`Table::complete`] did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome<T> {
    /// The identity names no live operation, for example after its slot was reused. Nothing
    /// changed.
    Stale,
    /// The result of a cancel. It is not a terminal event, so nothing changed: the target waits
    /// for its own terminal event.
    CancelResult,
    /// A completion of the driver that names no operation. The driver handles it.
    Control(u64),
    /// A nonterminal item of a multishot operation.
    Item(i32),
    /// The operation ended, and its consumer can claim the result: the driver wakes the consumer.
    Ready,
    /// The operation ended with no consumer. The driver applies the abandoned rule.
    Abandoned(Ended<T>),
    /// The terminal-event table has no row for this event in this state, so nothing changed. The
    /// driver reports it.
    Unclassified,
}

/// The result of an ended operation, and its resources.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Ended<T> {
    pub(crate) result: i32,
    pub(crate) resources: T,
}

/// The table has no free slot. The caller keeps its resources.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Full<T>(pub(crate) T);

/// What asks the home to cancel an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cause {
    /// The consumer, which stays and takes the result with its exact progress. On IOCP the backend
    /// does not cancel a send of a stream socket that runs in the kernel, because `CancelIoEx`
    /// aborts the connection: the send ends at its packet with its exact count.
    Consumer,
    /// The close or the drop of the resource, which stops the operation at once. On IOCP this
    /// aborts the connection of a send of a stream socket that runs in the kernel.
    Close,
}

impl Cause {
    const fn bit(self) -> u64 {
        match self {
            Self::Consumer => CANCEL,
            Self::Close => CLOSE,
        }
    }
}

/// A request that another thread posts to the home of an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Request {
    /// Ask the backend to cancel the operation, for `Cause`. Its consumer stays.
    Cancel(Cause),
    /// The consumer ends its interest. The operation and its resources stay until the terminal
    /// event.
    EndInterest,
}

/// What [`Table::take_requests`] gives to the driver.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Taken<T> {
    /// Submit a cancel of the operation for `Cause`, with [`OpId::cancel_user_data`].
    Cancel(OpId, Cause),
    /// The consumer ended its interest after the operation ended.
    Abandoned(OpId, Ended<T>),
}

enum State<T> {
    Free,
    /// The caller took the result. Keep the kernel identity until its notice arrives.
    #[cfg(linux_kernel)]
    Reserved,
    Live {
        shape: Shape,
        resources: T,
        interest: bool,
    },
    /// The operation ended, and its result waits for the consumer.
    Done {
        resources: T,
        result: i32,
    },
}

struct Slot<T> {
    generation: u32,
    /// The next free slot, or the release slot while a send waits for its notice.
    next_free: u32,
    state: State<T>,
}

impl<T> Slot<T> {
    fn runs(&self) -> bool {
        #[cfg(linux_kernel)]
        if self.is_release() {
            return false;
        }
        matches!(self.state, State::Live { .. })
    }

    #[cfg(linux_kernel)]
    fn is_release(&self) -> bool {
        matches!(
            self.state,
            State::Live {
                shape: Shape::Notice,
                ..
            }
        )
    }
}

/// The operation table of one home driver. It stays on that thread.
pub(crate) struct Table<T> {
    slots: Box<[Slot<T>]>,
    free: u32,
    /// The slots that are not free.
    used: u32,
    requests: Requests,
}

impl<T> Table<T> {
    /// A table of `slots` operations. It allocates here, one time, or refuses when the allocator
    /// refuses.
    ///
    /// # Panics
    ///
    /// If `slots` is above [`MAX_SLOTS`].
    pub(crate) fn new(slots: u32) -> Result<Self, AllocError> {
        assert!(slots <= MAX_SLOTS, "an operation table has at most 2^30 slots");
        Ok(Self {
            slots: items(slots, |index| Slot {
                generation: 0,
                next_free: if index + 1 < slots { index + 1 } else { NIL },
                state: State::Free,
            })?,
            free: if slots > 0 { 0 } else { NIL },
            used: 0,
            requests: Requests::new(slots)?,
        })
    }

    /// The handle that posts requests to this table from any thread.
    pub(crate) fn requests(&self) -> Requests {
        self.requests.clone()
    }

    /// Records an operation before its submission: its resources and its shape. Its consumer has
    /// interest. Refuses with the resources when no slot is free.
    pub(crate) fn begin(&mut self, resources: T, shape: Shape) -> Result<OpId, Full<T>> {
        let index = self.free;
        let Some(slot) = self.slots.get_mut(index as usize) else {
            return Err(Full(resources));
        };
        self.free = slot.next_free;
        self.used += 1;
        #[cfg(linux_kernel)]
        {
            slot.next_free = NIL;
        }
        slot.state = State::Live {
            shape,
            resources,
            interest: true,
        };
        Ok(OpId {
            index,
            generation: slot.generation,
        })
    }

    /// Takes back the resources of an operation that the backend refused to submit, so that no
    /// completion of it can come.
    pub(crate) fn withdraw(&mut self, id: OpId) -> Option<T> {
        let slot = self.live(id)?;
        match mem::replace(&mut slot.state, State::Free) {
            State::Live { resources, .. } => {
                self.free_slot(id.index);
                Some(resources)
            }
            state => {
                slot.state = state;
                None
            }
        }
    }

    /// Link the result to its reserved release slot only when the kernel promised a notice.
    #[cfg(linux_kernel)]
    pub(crate) fn arm_notice(&mut self, send: OpId, loan: OpId) {
        let slot = self.live(send).expect("a send owns its slot before completion");
        assert!(matches!(
            slot.state,
            State::Live {
                shape: Shape::ZeroCopy,
                ..
            }
        ));
        slot.next_free = loan.index;
    }

    /// Applies one completion of the backend, by the user data of its submission.
    pub(crate) fn complete(&mut self, user_data: u64, event: Event) -> Outcome<T> {
        match user_data & CONTROL {
            0 => {}
            CANCEL_RESULT => return Outcome::CancelResult,
            _ => return Outcome::Control(user_data),
        }
        let id = OpId::from_bits(user_data);
        let Some(slot) = self.live(id) else {
            return Outcome::Stale;
        };
        let result = event.result;
        if event.more {
            match slot.state {
                State::Live {
                    shape: Shape::Multishot,
                    ..
                } => return Outcome::Item(result),
                #[cfg(linux_kernel)]
                State::Live {
                    shape: Shape::ZeroCopy, ..
                } if slot.next_free != NIL => {}
                _ => return Outcome::Unclassified,
            }
        }
        match mem::replace(&mut slot.state, State::Free) {
            State::Live {
                resources,
                interest: true,
                ..
            } => {
                slot.state = State::Done { resources, result };
                Outcome::Ready
            }
            State::Live { resources, .. } => {
                self.free_slot(id.index);
                Outcome::Abandoned(Ended { result, resources })
            }
            state => {
                slot.state = state;
                Outcome::Unclassified
            }
        }
    }

    /// A driver that drops with a live release slot must leave the registered pages with the ring.
    #[cfg(linux_kernel)]
    pub(crate) fn has_releases(&self) -> bool {
        self.slots.iter().any(Slot::is_release)
    }

    /// The release slots that wait for their notices, each with its resources.
    #[cfg(linux_kernel)]
    pub(crate) fn releases(&self) -> impl Iterator<Item = (OpId, &T)> {
        self.slots
            .iter()
            .zip(0..)
            .filter_map(|(slot, index)| match &slot.state {
                State::Live {
                    shape: Shape::Notice,
                    resources,
                    ..
                } => Some((
                    OpId {
                        index,
                        generation: slot.generation,
                    },
                    resources,
                )),
                _ => None,
            })
    }

    /// Controlled delivery can hold the notice after the caller took the send result.
    #[cfg(linux_kernel)]
    pub(crate) fn awaits_notice(&self, send: OpId) -> bool {
        self.slots.get(send.index as usize).is_some_and(|slot| {
            slot.generation == send.generation
                && slot.next_free != NIL
                && matches!(slot.state, State::Done { .. } | State::Reserved)
        })
    }

    /// A notice can precede or follow the claim of its send result. Retire the identity
    /// only after both events. A stale or duplicate notice has no release slot.
    #[cfg(linux_kernel)]
    pub(crate) fn take_notice(&mut self, send: OpId) -> Option<OpId> {
        if !self.awaits_notice(send) {
            return None;
        }
        let slot = self.live(send)?;
        let index = mem::replace(&mut slot.next_free, NIL);
        if matches!(slot.state, State::Reserved) {
            slot.state = State::Free;
            self.free_slot(send.index);
        }
        let loan = self.release(index);
        // Another slot here would give its payload to the release of this send.
        assert!(loan.is_some(), "a notice names its live release slot");
        loan
    }

    /// The identity of the release slot at `index`, which stays live from its reservation to its
    /// release.
    #[cfg(linux_kernel)]
    pub(crate) fn release(&self, index: u32) -> Option<OpId> {
        let slot = self.slots.get(index as usize).filter(|slot| slot.is_release())?;
        Some(OpId {
            index,
            generation: slot.generation,
        })
    }

    /// Gives the result of an ended operation to its consumer, one time. `None` while the
    /// operation runs.
    pub(crate) fn claim(&mut self, id: OpId) -> Option<Ended<T>> {
        let slot = self.live(id)?;
        match mem::replace(&mut slot.state, State::Free) {
            State::Done { resources, result } => {
                self.free_slot(id.index);
                Some(Ended { result, resources })
            }
            state => {
                slot.state = state;
                None
            }
        }
    }

    /// Ends the interest of the consumer. A running operation keeps its resources until its
    /// terminal event. Gives the result of an ended operation, for the abandoned rule.
    pub(crate) fn end_interest(&mut self, id: OpId) -> Option<Ended<T>> {
        if let Some(Slot {
            state: State::Live { interest, .. },
            ..
        }) = self.live(id)
        {
            *interest = false;
            return None;
        }
        self.claim(id)
    }

    /// Takes the requests that other threads posted, and applies each one that names a live
    /// operation. An end of interest applies first. A cancel of a running operation goes to `on`
    /// for the backend.
    pub(crate) fn take_requests(&mut self, mut on: impl FnMut(Taken<T>)) {
        let requests = self.requests.clone();
        requests.take(|id, request| match request {
            Request::EndInterest => {
                if let Some(ended) = self.end_interest(id) {
                    on(Taken::Abandoned(id, ended));
                }
            }
            Request::Cancel(cause) => {
                if self.runs(id) {
                    on(Taken::Cancel(id, cause));
                }
            }
        });
    }

    /// The resources of the operation `id` while its slot holds them, or `None` for a stale
    /// identity.
    pub(crate) fn resources(&self, id: OpId) -> Option<&T> {
        let slot = self
            .slots
            .get(id.index as usize)
            .filter(|slot| slot.generation == id.generation)?;
        match &slot.state {
            State::Live { resources, .. } | State::Done { resources, .. } => Some(resources),
            #[cfg(linux_kernel)]
            State::Reserved => None,
            State::Free => None,
        }
    }

    /// The resources of the operation `id`, to change, while its slot holds them.
    #[cfg(all(feature = "local", any(linux_kernel, target_os = "macos", target_os = "windows")))]
    pub(crate) fn resources_mut(&mut self, id: OpId) -> Option<&mut T> {
        match &mut self.live(id)?.state {
            State::Live { resources, .. } | State::Done { resources, .. } => Some(resources),
            #[cfg(linux_kernel)]
            State::Reserved => None,
            State::Free => None,
        }
    }

    /// Whether the operation can still give a result. A release notice has no cancel target.
    pub(crate) fn runs(&self, id: OpId) -> bool {
        self.slots
            .get(id.index as usize)
            .is_some_and(|slot| slot.generation == id.generation && slot.runs())
    }

    /// Whether the consumer of the running operation `id` has interest in its result.
    pub(crate) fn interest(&self, id: OpId) -> bool {
        self.slots.get(id.index as usize).is_some_and(|slot| {
            slot.generation == id.generation && matches!(slot.state, State::Live { interest: true, .. })
        })
    }

    /// Operations still waiting for a result, excluding buffer releases.
    pub(crate) fn running(&self) -> impl Iterator<Item = OpId> {
        self.slots.iter().zip(0..).filter_map(|(slot, index)| {
            slot.runs().then_some(OpId {
                index,
                generation: slot.generation,
            })
        })
    }

    /// Whether an event can still come: an operation runs.
    pub(crate) fn busy(&self) -> bool {
        self.slots.iter().any(|slot| matches!(slot.state, State::Live { .. }))
    }

    /// The slot of a live operation, or `None` for a stale identity.
    fn live(&mut self, id: OpId) -> Option<&mut Slot<T>> {
        self.slots
            .get_mut(id.index as usize)
            .filter(|slot| slot.generation == id.generation && !matches!(slot.state, State::Free))
    }

    /// Frees a slot that `live` gave and that holds `State::Free`. On Linux, a send that waits for
    /// its notice stays reserved instead: `begin` clears `next_free`, and only `arm_notice` sets it.
    fn free_slot(&mut self, index: u32) {
        if let Some(slot) = self.slots.get_mut(index as usize) {
            #[cfg(linux_kernel)]
            if slot.next_free != NIL {
                slot.state = State::Reserved;
                return;
            }
            slot.generation = slot.generation.wrapping_add(1);
            slot.next_free = self.free;
            self.free = index;
            self.used -= 1;
        }
    }

    /// Whether more than half of the slots are free. A send that the driver selects on its own
    /// starts only then, so that it leaves slots for the operations of the caller.
    #[cfg(linux_kernel)]
    pub(crate) fn mostly_free(&self) -> bool {
        (self.used as usize) < self.slots.len() / 2
    }
}

impl<T> Drop for Table<T> {
    /// The kernel can still use the resources of a running operation, so they leak. The other
    /// resources drop.
    fn drop(&mut self) {
        for slot in &mut self.slots {
            if let State::Live { .. } = slot.state {
                let _leaked = ManuallyDrop::new(mem::replace(&mut slot.state, State::Free));
            }
        }
    }
}

/// The request entry of one slot.
struct Entry {
    /// `generation << 32 | QUEUED | requests`, or 0 when the entry is empty.
    word: AtomicU64,
    /// The next entry in the list of the home.
    next: AtomicU32,
}

struct Shared {
    entries: Box<[Entry]>,
    /// The list of the entries that hold requests, linked by `next`.
    head: AtomicU32,
}

/// Posts requests to the home of a table, from any thread. It never allocates or blocks.
#[derive(Clone)]
pub(crate) struct Requests(Arc<Shared>);

impl Requests {
    /// A list for the slots `0..slots` of a table. It allocates here, one time, or refuses when
    /// the allocator refuses.
    pub(crate) fn new(slots: u32) -> Result<Self, AllocError> {
        let entries = items(slots, |_| Entry {
            word: AtomicU64::new(0),
            next: AtomicU32::new(NIL),
        })?;
        Ok(Self(try_arc(Shared {
            entries,
            head: AtomicU32::new(NIL),
        })?))
    }

    /// Takes each entry that holds requests, at the home, and gives `on` the identity that it
    /// names with each of its requests: an end of interest first, then the cancel of the consumer,
    /// then the cancel of a close. The home checks that the identity is still live.
    pub(crate) fn take(&self, mut on: impl FnMut(OpId, Request)) {
        // Acquire: each poster wrote the `next` of its entry before its release of the head.
        let mut index = self.0.head.swap(NIL, Ordering::Acquire);
        while let Some(entry) = self.0.entries.get(index as usize) {
            // Read before the take of the word: after it, a poster can link the entry again.
            let next = entry.next.load(Ordering::Relaxed);
            // AcqRel: a poster that sees the entry empty after this swap links it again, and the
            // read of `next` above happens before that link.
            let word = entry.word.swap(0, Ordering::AcqRel);
            let id = OpId::from_bits(u64::from(index) << 32 | word >> 32);
            if word & END_INTEREST != 0 {
                on(id, Request::EndInterest);
            }
            if word & CANCEL != 0 {
                on(id, Request::Cancel(Cause::Consumer));
            }
            if word & CLOSE != 0 {
                on(id, Request::Cancel(Cause::Close));
            }
            index = next;
        }
    }

    /// Whether no request waits for the home.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.head.load(Ordering::Acquire) == NIL
    }

    /// Publish the final cancellation and the end of interest in one update of the same generation.
    pub(crate) fn end_interest(&self, id: OpId, cancel: Option<Cause>) {
        self.post_bits(id, END_INTEREST | cancel.map_or(0, Cause::bit));
    }

    pub(crate) fn post(&self, id: OpId, request: Request) {
        self.post_bits(
            id,
            match request {
                Request::Cancel(cause) => cause.bit(),
                Request::EndInterest => END_INTEREST,
            },
        );
    }

    /// Combine requests for the same operation. Ignore a request for an older generation.
    fn post_bits(&self, id: OpId, bits: u64) {
        let Some(entry) = self.0.entries.get(id.index as usize) else {
            return;
        };
        let own = u64::from(id.generation) << 32 | QUEUED;
        let mut word = entry.word.load(Ordering::Relaxed);
        loop {
            let held = (word >> 32) as u32;
            let new = if word == 0 {
                own | bits
            } else if held == id.generation {
                word | bits
            } else if held.wrapping_sub(id.generation).cast_signed() > 0 {
                // The entry holds a newer operation of the slot: this request is stale.
                return;
            } else {
                // The entry holds a stale request. It is in the list already.
                own | bits
            };
            // AcqRel: see `Table::take_requests`.
            match entry
                .word
                .compare_exchange_weak(word, new, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(now) => word = now,
            }
        }
        if word == 0 {
            self.link(id.index, entry);
        }
    }

    /// Adds the entry of `index` to the list of the home.
    fn link(&self, index: u32, entry: &Entry) {
        let mut head = self.0.head.load(Ordering::Relaxed);
        loop {
            entry.next.store(head, Ordering::Relaxed);
            // Release: the home reads `next` after its acquire of the head.
            match self
                .0
                .head
                .compare_exchange_weak(head, index, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(now) => head = now,
            }
        }
    }
}
