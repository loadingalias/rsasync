//! The values of a bounded channel, between its senders and its receivers.
//!
//! # Words
//!
//! Each side has one word: `tail` for the sends, and `head` for the receives. A word has the position of the next
//! operation of its side, above a mark. While the words have no mark, an operation takes its position with one
//! exchange of its word, and it needs no lock. The holder of the lock of the channel marks both words
//! ([`Ring::hold`]). From then on, only the holder of the lock changes them. An exchange also reads the mark, so the
//! holder of the lock knows each operation that came before the mark, and each later one sees the mark.
//!
//! An operation with no lock can miss a change of the other side. So it can find no value or no room while there is one,
//! and only the holder of the lock knows it for sure.
//!
//! A position is a lap above the index of a slot. So no operation divides, and a ring has any number of slots.
//!
//! # Slots
//!
//! A slot has a turn: twice the lap whose send can write it, and one more while it holds that value. The send of a
//! position waits until the turn names its lap, and the receive waits until the turn tells that the value is there.
//! So one thread at a time uses the value of a slot, and the turn orders the two.
//!
//! A send also finds its room in a turn: the value `capacity` positions before its own left its slot. The word of the
//! receives has the same answer, but it changes for each value. With two threads on x86-64, a send that read it took three
//! times the time.

use alloc::boxed::Box;
use core::alloc::{AllocError, Layout};
use core::mem::MaybeUninit;

use crate::memory::items;
use crate::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use crate::sync::{UnsafeCell, pause};

/// The mark of a word: only the holder of the lock changes it.
const HELD: u64 = 1;
/// The distance of two positions in a word.
const ONE: u64 = HELD << 1;
/// The units of the poll budget that a send spends more when it finds less than a quarter of the ring free. So a task that
/// sends faster than the receivers take yields its worker before the ring is full, which costs less than a wait and a wake.
const NEARLY_FULL: u32 = 31;

/// Words that many threads change, on cache lines of their own, also on targets with lines of 128 bytes.
#[repr(align(128))]
struct Line<T>(T);

struct Slot<T> {
    turn: AtomicU32,
    value: UnsafeCell<MaybeUninit<T>>,
}

/// Why an operation with no lock did nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Miss {
    /// The words have their mark, so the operation has to take the lock.
    Held,
    /// The operation found no room for a send, or no value for a receive.
    Wait,
}

/// The slot of a position, its turn for the send, and the word of the next position.
struct Position<'a, T> {
    slot: &'a Slot<T>,
    turn: u32,
    next: u64,
}

pub(super) struct Ring<T> {
    slots: Box<[Slot<T>]>,
    /// The bits of a word below its lap: their mask, and their number.
    below: u64,
    lap: u32,
    /// The most values that the ring takes with no lock.
    capacity: u32,
    /// A look reads this flag with the dimensions of the ring. Beside the lock, it shared a line that each wait writes.
    closed: AtomicBool,
    /// The word of the sends, and the position from which on a send looks for its room.
    tail: Line<(AtomicU64, AtomicU64)>,
    head: Line<AtomicU64>,
}

#[expect(unsafe_code, reason = "the turn of a slot gives its value to one thread at a time")]
// SAFETY: a value moves from the thread of its send to the thread of its receive, which `T: Send` permits. No two
// threads use the value of a slot at the same time.
unsafe impl<T: Send> Sync for Ring<T> {}

impl<T> Ring<T> {
    /// The bytes of `slots` slots.
    pub(super) fn size(slots: u32) -> Option<usize> {
        Layout::array::<Slot<T>>(usize::try_from(slots).ok()?)
            .ok()
            .map(|layout| layout.size())
    }

    /// A ring of `slots` slots, of which a send with no lock fills at most `capacity`.
    pub(super) fn new(capacity: u32, slots: u32) -> Result<Self, AllocError> {
        let lap = ONE.trailing_zeros() + (slots - 1).bit_width();
        Ok(Self {
            slots: items(slots, |_| Slot {
                turn: AtomicU32::new(0),
                value: UnsafeCell::new(MaybeUninit::uninit()),
            })?,
            below: (1 << lap) - 1,
            lap,
            capacity,
            closed: AtomicBool::new(false),
            tail: Line((AtomicU64::new(0), AtomicU64::new(0))),
            head: Line(AtomicU64::new(0)),
        })
    }

    pub(super) const fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Refuses new sends. The caller holds the lock, so both words of the ring have their mark.
    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::Relaxed);
    }

    pub(super) fn closed(&self) -> bool {
        // Ordering: the lock orders each decision. Outside it, a close only ends a spin or a series of looks.
        self.closed.load(Ordering::Relaxed)
    }

    /// The index of the slot of the position of `word`.
    const fn index(&self, word: u64) -> u64 {
        (word & self.below) / ONE
    }

    /// The position of `word`.
    #[inline]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "an index is less than the number of slots, and a turn is compared only with a near one"
    )]
    fn position(&self, word: u64) -> Position<'_, T> {
        Position {
            slot: &self.slots[self.index(word) as usize],
            turn: ((word >> self.lap) as u32) << 1,
            next: self.after(word, 1),
        }
    }

    /// `word`, `count` positions later: at most one lap. The mark stays.
    const fn after(&self, word: u64, count: u32) -> u64 {
        let (slots, count) = (self.slots.len() as u64, count as u64);
        let later = word + count * ONE;
        if self.index(word) + count < slots {
            later
        } else {
            later + self.below + 1 - slots * ONE
        }
    }

    /// Whether the ring has no value. A hint.
    pub(super) fn is_empty(&self) -> bool {
        (self.tail.0.0.load(Ordering::Relaxed) ^ self.head.0.load(Ordering::Relaxed)) & !HELD == 0
    }

    /// Whether the ring has `count` values or more. A hint.
    pub(super) fn has(&self, count: u32) -> bool {
        let head = self.head.0.load(Ordering::Relaxed) & !HELD;
        self.tail.0.0.load(Ordering::Relaxed) >= self.after(head, count)
    }

    /// Whether the next receive finds its value. A hint.
    #[cfg(feature = "std")]
    pub(super) fn is_ready(&self) -> bool {
        let next = self.position(self.head.0.load(Ordering::Relaxed));
        next.slot.turn.load(Ordering::Relaxed) == next.turn | 1
    }

    /// Whether a send finds no room. A hint.
    pub(super) fn is_full(&self) -> bool {
        !self.left(self.tail.0.0.load(Ordering::Relaxed), self.capacity)
    }

    /// Whether the value `count` positions before the one of `word` left its slot.
    #[expect(clippy::cast_possible_truncation, reason = "a ring has at most `u32::MAX` slots")]
    fn left(&self, word: u64, count: u32) -> bool {
        // This later position has the same slot.
        let next = self.position(self.after(word, self.slots.len() as u32 - count));
        next.slot.turn.load(Ordering::Relaxed) == next.turn
    }

    /// Sends the value, if the words have no mark and the ring has room.
    #[inline]
    pub(super) fn send(&self, value: &mut Option<T>) -> Result<(), Miss> {
        let Line((tail, room)) = &self.tail;
        let mut round = 0;
        loop {
            // Ordering: `Relaxed`, as each access of a word: the exchange checks it, and the turn orders the value.
            let word = tail.load(Ordering::Relaxed);
            if word & HELD != 0 {
                return Err(Miss::Held);
            }
            let mut nearly_full = false;
            if word >= room.load(Ordering::Relaxed) {
                nearly_full = !self.left(word, self.capacity - self.capacity / 4);
                if !nearly_full {
                    // The next eighth has room too, so its sends do not look.
                    room.store(self.after(word, self.capacity / 8), Ordering::Relaxed);
                } else if !self.left(word, self.capacity) {
                    return Err(Miss::Wait);
                }
            }
            let position = self.position(word);
            // A future that ran to its end holds no value, and it takes no position.
            if value.is_none() || position.take(tail, word) {
                if nearly_full {
                    crate::coop::spend(NEARLY_FULL);
                }
                if let Some(value) = value.take() {
                    position.write(value);
                }
                return Ok(());
            }
            pause(round.min(2));
            round += 1;
        }
    }

    /// Takes the next value, if the words have no mark.
    #[inline]
    pub(super) fn receive(&self) -> Result<T, Miss> {
        let (mut round, mut last) = (0, 0);
        loop {
            let word = self.head.0.load(Ordering::Relaxed);
            if word & HELD != 0 {
                return Err(Miss::Held);
            }
            let position = self.position(word);
            // The exchange comes after the value: a receive that waits for the value of its position would hold back
            // each later one.
            if position.slot.turn.load(Ordering::Relaxed) == position.turn | 1 {
                if position.take(&self.head.0, word) {
                    return Ok(position.read());
                }
            } else if self.tail.0.0.load(Ordering::Relaxed) & !HELD == word {
                return Err(Miss::Wait);
            }
            // Another receive took the value, or its send still writes it. While the head stays, the system can have
            // stopped the thread of that send, so the pauses then grow to a sleep.
            if word != last {
                round = round.min(2);
            }
            pause(round);
            (round, last) = (round + 1, word);
        }
    }

    /// Marks the words: from now on, only the holder of the lock changes them. Gives the number of values, also those
    /// that a send still writes. Only the holder of the lock calls it.
    #[expect(clippy::cast_possible_truncation, reason = "the ring has at most `u32::MAX` slots")]
    pub(super) fn hold(&self) -> u32 {
        // An addition sets the mark, which no word has now. It is one instruction, also on x86-64.
        let tail = self.tail.0.0.fetch_add(HELD, Ordering::Relaxed);
        let head = self.head.0.fetch_add(HELD, Ordering::Relaxed);
        let laps = (tail >> self.lap) - (head >> self.lap);
        (laps * self.slots.len() as u64 + self.index(tail) - self.index(head)) as u32
    }

    /// Ends the marks. Only the holder of the lock calls it, after [`Ring::hold`].
    pub(super) fn free(&self) {
        for word in [&self.tail.0.0, &self.head.0] {
            word.store(word.load(Ordering::Relaxed) & !HELD, Ordering::Relaxed);
        }
    }

    /// Adds `value`. Only the holder of the lock calls it, after [`Ring::hold`], while a slot is free.
    pub(super) fn push(&self, value: T) {
        let tail = &self.tail.0.0;
        let position = self.position(tail.load(Ordering::Relaxed));
        tail.store(position.next, Ordering::Relaxed);
        position.write(value);
    }

    /// Takes the next value. Only the holder of the lock calls it, after [`Ring::hold`], while the ring has a value.
    pub(super) fn take(&self) -> T {
        let head = &self.head.0;
        let position = self.position(head.load(Ordering::Relaxed));
        head.store(position.next, Ordering::Relaxed);
        position.read()
    }
}

impl<T> Position<'_, T> {
    /// Takes the position from `side`, if the word of it is still `word`.
    #[inline]
    fn take(&self, side: &AtomicU64, word: u64) -> bool {
        side.compare_exchange_weak(word, self.next, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }

    /// Writes the value of the send that took the position.
    #[inline]
    #[expect(unsafe_code, reason = "the send holds the slot from its turn on")]
    fn write(self, value: T) {
        self.wait(self.turn);
        // SAFETY: the turn gives the slot to the send of this position, and no other send has it.
        self.slot.value.with_mut(|place| unsafe { (*place).write(value) });
        // Ordering: `Release` gives the value to the receive.
        self.slot.turn.store(self.turn | 1, Ordering::Release);
    }

    /// Moves out the value of the receive that took the position.
    #[inline]
    #[expect(unsafe_code, reason = "the receive holds the slot from its turn on")]
    fn read(self) -> T {
        self.wait(self.turn | 1);
        // SAFETY: the slot holds the value of this position, and no other receive has it.
        let value = self.slot.value.with_mut(|place| unsafe { (*place).assume_init_read() });
        // Ordering: `Release` gives the slot to the send of the next lap.
        self.slot.turn.store(self.turn.wrapping_add(2), Ordering::Release);
        value
    }

    /// Waits for `turn` of the slot: the other side ends its use of it.
    #[inline]
    fn wait(&self, turn: u32) {
        let mut round = 0;
        // Ordering: `Acquire` reads the release of the other side.
        while self.slot.turn.load(Ordering::Acquire) != turn {
            pause(round);
            round += 1;
        }
    }
}

#[cfg(all(test, loom))]
mod explore;
