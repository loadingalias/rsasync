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
//!   one request entry of the slot, with no allocation. The home takes them with [`Requests::take`], and
//!   [`Table::apply`] checks each one. A cancel result changes nothing: the operation waits for its own
//!   terminal event.
//!
//! The backends give each completion to [`Table::complete`] as a backend-neutral [`Event`]. A test
//! gives the same transitions its own events, in any order, and any cancel result.
//!
//! A slot holds `T` inline, in memory that the table allocates once, so `T` keeps its address
//! while the operation runs. The table makes a slot and its request entry at the first use, so a large
//! limit costs no memory before the operations need it.

#[cfg(all(test, loom))]
mod explore;
#[cfg(test)]
pub(crate) mod tests;

use core::alloc::AllocError;
use core::fmt;
use core::mem::{self, ManuallyDrop};
use core::num::NonZeroU64;

use crate::memory::{Groups, List, Space, SpaceError};
use crate::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use crate::sync::{Arc, try_arc};

/// The largest number of slots: a slot index has 30 bits of the user data.
pub(crate) const MAX_SLOTS: u32 = 1 << 30;

/// The user data of a cancel result: this tag and the user data of the target.
const CANCEL_RESULT: u64 = 1 << 63;

/// The user data of another completion of the driver, for example of its wake descriptor.
pub(crate) const CONTROL: u64 = 0b11 << 62;

/// No slot: the end of a list.
const NIL: u32 = u32::MAX;

/// The request bits of a request entry. The upper 32 bits hold the generation of the target.
const CANCEL: u64 = 1 << 0;
const END_INTEREST: u64 = 1 << 1;
const CLOSE: u64 = 1 << 2;
/// The entry is in the list of the home.
const QUEUED: u64 = 1 << 31;

/// The identity of an operation: its slot above the generation of the slot, in one word, with each
/// bit of [`CONTROL`] set. So it is never 0, and an `Option` of it is one word too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OpId(NonZeroU64);

impl OpId {
    pub(crate) fn new(index: u32, generation: u32) -> Self {
        Self::of(u64::from(index) << 32 | u64::from(generation))
    }

    /// The operation of `user_data`, whose bits 62 and 63 can have each value.
    fn of(user_data: u64) -> Self {
        const MARK: NonZeroU64 = NonZeroU64::new(CONTROL).unwrap();
        Self(MARK | user_data)
    }

    /// The user data of the submission. Bits 62 and 63 are clear.
    pub(crate) fn user_data(self) -> u64 {
        self.0.get() & !CONTROL
    }

    /// The slot of the operation.
    pub(crate) fn index(self) -> u32 {
        (self.user_data() >> 32) as u32
    }

    /// The generation of the slot that the operation has.
    #[expect(clippy::cast_possible_truncation, reason = "the generation is the low 32 bits")]
    pub(crate) fn generation(self) -> u32 {
        self.0.get() as u32
    }

    /// The operation that `user_data` names, or `None` for the user data of a cancel result or of
    /// another completion of the driver.
    pub(crate) fn from_user_data(user_data: u64) -> Option<Self> {
        (user_data & CONTROL == 0).then(|| Self::of(user_data))
    }

    /// The user data of a cancel of this operation, so that its result reaches
    /// [`Table::complete`] as a cancel result.
    pub(crate) fn cancel_user_data(self) -> u64 {
        CANCEL_RESULT | self.user_data()
    }

    /// The target of the cancel result of `user_data`, or `None` for other user data.
    pub(crate) fn from_cancel_user_data(user_data: u64) -> Option<Self> {
        (user_data & CONTROL == CANCEL_RESULT).then(|| Self::of(user_data))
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
    /// The reserved slot for a buffer release has no kernel cancellation target. It is also the
    /// identity in the kernel of a zero-copy send of a movable send queue, for its result and its
    /// notice.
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

/// What asks the home to cancel an operation.
// A full word: the future of an operation then has no byte of padding, and each half of a wide load
// that moves the future reads one store.
#[repr(u64)]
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

/// What [`Table::apply`] gives to the driver.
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
    /// An operation, whose resources keep their place until the claim of its result.
    Held {
        resources: T,
        phase: Phase,
    },
}

impl<T> State<T> {
    fn into_resources(self) -> Option<T> {
        match self {
            Self::Held { resources, .. } => Some(resources),
            _ => None,
        }
    }
}

/// How far the operation of a slot is.
#[derive(Clone, Copy)]
enum Phase {
    Live {
        shape: Shape,
        interest: bool,
    },
    /// The operation ended, and its result waits for the consumer.
    Done(i32),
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
        self.shape().is_some()
    }

    /// The shape of the operation while it is live.
    fn shape(&self) -> Option<Shape> {
        match self.state {
            State::Held {
                phase: Phase::Live { shape, .. },
                ..
            } => Some(shape),
            _ => None,
        }
    }

    #[cfg(linux_kernel)]
    fn is_release(&self) -> bool {
        self.shape() == Some(Shape::Notice)
    }

    /// The resources of the operation of the slot.
    fn resources(&self) -> Option<&T> {
        match &self.state {
            State::Held { resources, .. } => Some(resources),
            _ => None,
        }
    }
}

/// The operation table of one home driver. It stays on that thread.
pub(crate) struct Table<T> {
    /// The slots that operations used, with room for `limit`.
    slots: List<Slot<T>>,
    limit: u32,
    /// The slot that freed last.
    free: u32,
    /// The slots that are not free.
    used: u32,
    requests: Requests,
}

impl<T> Table<T> {
    /// A table of `slots` operations in `space`. The budget or the allocator can refuse it.
    ///
    /// # Panics
    ///
    /// If `slots` is above [`MAX_SLOTS`].
    pub(crate) fn new(slots: u32, space: &mut Space) -> Result<Self, SpaceError> {
        assert!(slots <= MAX_SLOTS, "an operation table has at most 2^30 slots");
        Ok(Self {
            slots: space.room(slots as usize)?,
            limit: slots,
            free: NIL,
            used: 0,
            requests: Requests::new(slots)?,
        })
    }

    /// The handle that posts requests to this table from any thread.
    pub(crate) fn requests(&self) -> Requests {
        self.requests.clone()
    }

    /// The most slots.
    pub(crate) const fn limit(&self) -> u32 {
        self.limit
    }

    /// Whether no slot is free.
    pub(crate) const fn is_full(&self) -> bool {
        self.used == self.limit
    }

    /// The slot that the next [`begin`](Self::begin) takes, or `None` when no slot is free.
    #[cfg(any(movable_io, all(local_io, unix)))]
    pub(crate) const fn next(&self) -> Option<u32> {
        if self.is_full() {
            None
        } else if self.free == NIL {
            Some(self.used)
        } else {
            Some(self.free)
        }
    }

    /// Records an operation before its submission: its resources and its shape. Its consumer has
    /// interest. Refuses when no slot is free.
    #[inline(always)]
    pub(crate) fn begin(&mut self, resources: T, shape: Shape) -> Option<OpId> {
        if self.free == NIL {
            self.make()?;
        }
        let index = self.free;
        let slot = self.slots.get_mut(index as usize)?;
        self.free = slot.next_free;
        self.used += 1;
        #[cfg(linux_kernel)]
        {
            slot.next_free = NIL;
        }
        slot.state = State::Held {
            resources,
            phase: Phase::Live { shape, interest: true },
        };
        Some(OpId::new(index, slot.generation))
    }

    /// Makes the next slot and its request entry. `None` when no slot is left, or when the allocator
    /// refuses.
    #[cold]
    fn make(&mut self) -> Option<()> {
        if self.is_full() {
            return None;
        }
        self.requests.reach(self.used)?;
        self.free = self.used;
        self.slots.push(Slot {
            generation: 0,
            next_free: NIL,
            state: State::Free,
        });
        Some(())
    }

    /// Takes back the resources of an operation that the backend refused to submit, so that no
    /// completion of it can come.
    pub(crate) fn withdraw(&mut self, id: OpId) -> Option<T> {
        self.live(id)?.shape()?;
        self.free_slot(id.index())
    }

    /// Link the result to its reserved release slot only when the kernel promised a notice.
    #[cfg(linux_kernel)]
    pub(crate) fn arm_notice(&mut self, send: OpId, loan: OpId) {
        let slot = self.live(send).expect("a send owns its slot before completion");
        assert_eq!(slot.shape(), Some(Shape::ZeroCopy));
        slot.next_free = loan.index();
    }

    /// Applies one completion of the backend, by the user data of its submission.
    #[inline]
    pub(crate) fn complete(&mut self, user_data: u64, event: Event) -> Outcome<T> {
        match user_data & CONTROL {
            0 => {}
            CANCEL_RESULT => return Outcome::CancelResult,
            _ => return Outcome::Control(user_data),
        }
        let id = OpId::of(user_data);
        let Some(slot) = self.live(id) else {
            return Outcome::Stale;
        };
        let result = event.result;
        #[cfg(linux_kernel)]
        let armed = slot.next_free != NIL;
        let State::Held { phase, .. } = &mut slot.state else {
            return Outcome::Unclassified;
        };
        let Phase::Live { shape, interest } = *phase else {
            return Outcome::Unclassified;
        };
        if event.more {
            match shape {
                Shape::Multishot => return Outcome::Item(result),
                #[cfg(linux_kernel)]
                Shape::ZeroCopy if armed => {}
                _ => return Outcome::Unclassified,
            }
        }
        if interest {
            *phase = Phase::Done(result);
            return Outcome::Ready;
        }
        self.free_slot(id.index()).map_or(Outcome::Unclassified, |resources| {
            Outcome::Abandoned(Ended { result, resources })
        })
    }

    /// A driver that drops with a live release slot must leave the registered pages with the ring.
    #[cfg(linux_kernel)]
    pub(crate) fn has_releases(&self) -> bool {
        self.releases().next().is_some()
    }

    /// The release slots that wait for their notices, each with its resources.
    #[cfg(linux_kernel)]
    pub(crate) fn releases(&self) -> impl Iterator<Item = (OpId, &T)> {
        self.occupied()
            .filter(|(_, slot)| slot.is_release())
            .filter_map(|(id, slot)| Some((id, slot.resources()?)))
    }

    /// Controlled delivery can hold the notice after the caller took the send result.
    #[cfg(linux_kernel)]
    pub(crate) fn awaits_notice(&self, send: OpId) -> bool {
        self.slots.get(send.index() as usize).is_some_and(|slot| {
            slot.generation == send.generation()
                && slot.next_free != NIL
                && matches!(
                    slot.state,
                    State::Reserved
                        | State::Held {
                            phase: Phase::Done(_),
                            ..
                        }
                )
        })
    }

    /// A notice can precede or follow the claim of its send result. Retire the identity
    /// only after both events. A stale or duplicate notice has no release slot.
    #[cfg(linux_kernel)]
    pub(crate) fn take_notice(&mut self, send: OpId) -> Option<OpId> {
        if self.releases_at(send) {
            return Some(send);
        }
        if !self.awaits_notice(send) {
            return None;
        }
        let slot = self.live(send)?;
        let index = mem::replace(&mut slot.next_free, NIL);
        if matches!(slot.state, State::Reserved) {
            self.free_slot(send.index());
        }
        let loan = self.release(index);
        // Another slot here would give its payload to the release of this send.
        assert!(loan.is_some(), "a notice names its live release slot");
        loan
    }

    /// Whether `id` names a live release slot.
    #[cfg(linux_kernel)]
    pub(crate) fn releases_at(&self, id: OpId) -> bool {
        self.release(id.index()) == Some(id)
    }

    /// The identity of the release slot at `index`, which stays live from its reservation to its
    /// release.
    #[cfg(linux_kernel)]
    pub(crate) fn release(&self, index: u32) -> Option<OpId> {
        let slot = self.slots.get(index as usize).filter(|slot| slot.is_release())?;
        Some(OpId::new(index, slot.generation))
    }

    /// Gives the result of an ended operation to its consumer, one time. `None` while the
    /// operation runs.
    pub(crate) fn claim(&mut self, id: OpId) -> Option<Ended<T>> {
        let State::Held {
            phase: Phase::Done(result),
            ..
        } = self.live(id)?.state
        else {
            return None;
        };
        let resources = self.free_slot(id.index())?;
        Some(Ended { result, resources })
    }

    /// Ends the interest of the consumer. A running operation keeps its resources until its
    /// terminal event. Gives the result of an ended operation, for the abandoned rule.
    pub(crate) fn end_interest(&mut self, id: OpId) -> Option<Ended<T>> {
        if let Some(Slot {
            state: State::Held {
                phase: Phase::Live { interest, .. },
                ..
            },
            ..
        }) = self.live(id)
        {
            *interest = false;
            return None;
        }
        self.claim(id)
    }

    /// Applies `request`, which [`Requests::take`] gave for the operation `id`. Gives what the driver
    /// has to do, or `None` when the operation ended before it, or keeps its resources to its end.
    pub(crate) fn apply(&mut self, id: OpId, request: Request) -> Option<Taken<T>> {
        match request {
            Request::EndInterest => self.end_interest(id).map(|ended| Taken::Abandoned(id, ended)),
            Request::Cancel(cause) => {
                let live = self.runs(id);
                // The close of a movable stream names the last release slot of its send queue.
                #[cfg(linux_kernel)]
                let live = live || self.releases_at(id);
                live.then_some(Taken::Cancel(id, cause))
            }
        }
    }

    /// The resources of the operation `id` while its slot holds them, or `None` for a stale
    /// identity.
    pub(crate) fn resources(&self, id: OpId) -> Option<&T> {
        self.slots
            .get(id.index() as usize)
            .filter(|slot| slot.generation == id.generation())?
            .resources()
    }

    /// Whether the operation can still give a result. A release notice has no cancel target.
    pub(crate) fn runs(&self, id: OpId) -> bool {
        self.slots
            .get(id.index() as usize)
            .is_some_and(|slot| slot.generation == id.generation() && slot.runs())
    }

    /// Whether the consumer of the running operation `id` has interest in its result.
    pub(crate) fn interest(&self, id: OpId) -> bool {
        self.slots.get(id.index() as usize).is_some_and(|slot| {
            slot.generation == id.generation()
                && matches!(
                    slot.state,
                    State::Held {
                        phase: Phase::Live { interest: true, .. },
                        ..
                    }
                )
        })
    }

    /// Count occupied slots after the filter. Free slots can precede the last operation.
    fn occupied(&self) -> impl Iterator<Item = (OpId, &Slot<T>)> {
        self.slots
            .iter()
            .zip(0..)
            .filter(|(slot, _)| !matches!(slot.state, State::Free))
            .take(self.used as usize)
            .map(|(slot, index)| (OpId::new(index, slot.generation), slot))
    }

    /// Include completed results that still have a consumer and slots that wait for a notice.
    pub(crate) fn entries(&self) -> impl Iterator<Item = u32> {
        self.occupied().map(|(id, _)| id.index())
    }

    /// Operations still waiting for a result, excluding buffer releases.
    pub(crate) fn running(&self) -> impl Iterator<Item = OpId> {
        self.occupied().filter_map(|(id, slot)| slot.runs().then_some(id))
    }

    /// Whether an event can still come: an operation runs.
    pub(crate) fn busy(&self) -> bool {
        self.occupied().any(|(_, slot)| slot.shape().is_some())
    }

    /// The slot of a live operation, or `None` for a stale identity.
    fn live(&mut self, id: OpId) -> Option<&mut Slot<T>> {
        self.slots
            .get_mut(id.index() as usize)
            .filter(|slot| slot.generation == id.generation() && !matches!(slot.state, State::Free))
    }

    /// Frees a slot that `live` gave, and gives its resources. On Linux, a send that waits for its
    /// notice stays reserved instead: `begin` clears `next_free`, and only `arm_notice` sets it.
    fn free_slot(&mut self, index: u32) -> Option<T> {
        let slot = self.slots.get_mut(index as usize)?;
        #[cfg(linux_kernel)]
        if slot.next_free != NIL {
            return mem::replace(&mut slot.state, State::Reserved).into_resources();
        }
        slot.generation = slot.generation.wrapping_add(1);
        slot.next_free = self.free;
        self.free = index;
        self.used -= 1;
        mem::replace(&mut slot.state, State::Free).into_resources()
    }

    /// Whether more than half of the slots are free. A send that the driver selects on its own
    /// starts only then, so that it leaves slots for the operations of the caller.
    #[cfg(linux_kernel)]
    pub(crate) const fn mostly_free(&self) -> bool {
        self.used < self.limit / 2
    }
}

impl<T> Drop for Table<T> {
    /// The kernel can still use the resources of a running operation, so they leak. The other
    /// resources drop.
    fn drop(&mut self) {
        for slot in &mut self.slots {
            if slot.shape().is_some() {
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
    entries: Groups<Entry>,
    /// The list of the entries that hold requests, linked by `next`.
    head: AtomicU32,
}

/// Posts requests to the home of a table, from any thread. It never allocates or blocks.
#[derive(Clone)]
pub(crate) struct Requests(Arc<Shared>);

impl fmt::Debug for Requests {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Requests").finish_non_exhaustive()
    }
}

impl Requests {
    /// A list for the slots `0..slots` of a table, or a refusal of the allocator.
    pub(crate) fn new(slots: u32) -> Result<Self, AllocError> {
        Ok(Self(try_arc(Shared {
            entries: Groups::new(slots)?,
            head: AtomicU32::new(NIL),
        })?))
    }

    /// Makes the entry of the slot `index` before the slot has an operation, so that no post
    /// allocates. `None` when the allocator refuses.
    pub(crate) fn reach(&self, index: u32) -> Option<()> {
        let entry = |_| Entry {
            word: AtomicU64::new(0),
            next: AtomicU32::new(NIL),
        };
        self.0.entries.reach(index, entry).map(|_| ())
    }

    /// Takes each entry that holds requests, at the home, and gives `on` the identity that it
    /// names with each of its requests: an end of interest first, then the cancel of the consumer,
    /// then the cancel of a close. The home checks that the identity is still live.
    pub(crate) fn take(&self, mut on: impl FnMut(OpId, Request)) {
        self.take_bits(|id, bits| {
            if bits & END_INTEREST != 0 {
                on(id, Request::EndInterest);
            }
            if bits & CANCEL != 0 {
                on(id, Request::Cancel(Cause::Consumer));
            }
            if bits & CLOSE != 0 {
                on(id, Request::Cancel(Cause::Close));
            }
        });
    }

    /// Takes each entry that holds requests, and gives `on` its identity and its bits
    /// ([`Requests::post_bits`]).
    pub(crate) fn take_bits(&self, mut on: impl FnMut(OpId, u64)) {
        // Acquire: each poster wrote the `next` of its entry before its release of the head.
        let mut index = self.0.head.swap(NIL, Ordering::Acquire);
        while let Some(entry) = self.0.entries.get(index) {
            // Read before the take of the word: after it, a poster can link the entry again.
            let next = entry.next.load(Ordering::Relaxed);
            // AcqRel: a poster that sees the entry empty after this swap links it again, and the
            // read of `next` above happens before that link.
            let word = entry.word.swap(0, Ordering::AcqRel);
            on(OpId::of(u64::from(index) << 32 | word >> 32), word);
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

    /// Combine requests for the same operation. Ignore a request for an older generation. `bits` is
    /// below [`QUEUED`].
    pub(crate) fn post_bits(&self, id: OpId, bits: u64) {
        let Some(entry) = self.0.entries.get(id.index()) else {
            return;
        };
        let own = u64::from(id.generation()) << 32 | QUEUED;
        // AcqRel: see `Requests::take_bits`.
        let posted = entry.word.try_update(Ordering::AcqRel, Ordering::Relaxed, |word| {
            let held = (word >> 32) as u32;
            if word == 0 {
                Some(own | bits)
            } else if held == id.generation() {
                Some(word | bits)
            } else {
                // A newer operation of the slot makes this request stale. An older one left a stale
                // request, which is in the list already.
                let newer = held.wrapping_sub(id.generation()).cast_signed() > 0;
                (!newer).then_some(own | bits)
            }
        });
        if posted == Ok(0) {
            self.link(id.index(), entry);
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
