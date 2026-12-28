//! The memory of a task in one allocation: its outcome, its charge, and its future.
//!
//! The owner of the task and the join handle share the cell. The owner polls the future, drops it in its place,
//! and writes the outcome. The join handle takes the outcome. The state word of the outcome
//! ([`oneshot::Shared`]) gives each part to one of them at a time, and the one that ends last frees the
//! cell with its charge. So a thread that spawns a task and joins it allocates and frees on its own.

use alloc::boxed::Box;
use core::future::Future;
use core::mem::{ManuallyDrop, MaybeUninit};
use core::panic::AssertUnwindSafe;
use core::pin::Pin;
use core::ptr::{self, NonNull};
use core::task::{Context, Poll};
use std::panic::catch_unwind;

use super::owner::{End, contain};
use super::table::{Owner, Slot, SlotRef};
use super::{JoinError, Outcome, Target};
use crate::capacity::Permit;
use crate::channel::{Closed, oneshot};

/// The part of a cell that names no future, at the start of the cell: the part of the join handle.
#[repr(C)]
struct Head<T> {
    outcome: oneshot::Shared<Outcome<T>>,
    table: &'static Table,
    /// The slot of the task, which lives until the task ends, and its generation there.
    slot: NonNull<()>,
    generation: u64,
}

#[repr(C)]
pub(super) struct Cell<F: Future> {
    head: Head<F::Output>,
    /// The future, pinned in the cell. The owner drops it one time, at the end of the task. No reference names
    /// the whole cell, because the join handle uses the head at the same time.
    future: ManuallyDrop<F>,
}

/// The task of a cell for its owner, which does not know the type of the future.
#[derive(Clone, Copy)]
pub(super) struct Entry {
    cell: NonNull<()>,
    table: &'static Table,
}

/// The functions of a cell for one type of the future, and one type of the owner.
struct Table {
    poll: unsafe fn(NonNull<()>, &mut Context<'_>) -> Poll<()>,
    end: unsafe fn(NonNull<()>, End),
    show: unsafe fn(NonNull<()>),
    free: unsafe fn(NonNull<()>),
    /// The size of the cell is a constant here, so a prefetch is one instruction for each line and no loop.
    prefetch: fn(NonNull<()>),
    target: unsafe fn(NonNull<()>, u64) -> Target,
}

#[expect(
    unsafe_code,
    reason = "the holder of the slot of a task has its future and the sender of its outcome"
)]
impl Entry {
    /// Polls the future. When it gives its output, drops the future, and writes the outcome.
    ///
    /// # Safety
    ///
    /// The caller holds the slot of the task, and no call gave `Ready` or ended the task.
    pub(super) unsafe fn poll(self, cx: &mut Context<'_>) -> Poll<()> {
        // SAFETY: the contract of the caller, and `table` is for the type of the cell.
        unsafe { (self.table.poll)(self.cell, cx) }
    }

    /// Ends the task with no output: drops the future, and writes the outcome.
    ///
    /// # Safety
    ///
    /// As for [`poll`](Self::poll).
    pub(super) unsafe fn end(self, end: End) {
        // SAFETY: as in `poll`.
        unsafe { (self.table.end)(self.cell, end) };
    }

    /// Shows the outcome to the join handle, or drops it when the handle is gone.
    ///
    /// # Safety
    ///
    /// The task ended, and this is the last use of the entry.
    pub(super) unsafe fn show(self) {
        // SAFETY: as in `poll`.
        unsafe { (self.table.show)(self.cell) };
    }

    /// Asks the CPU to load the cell, which a poll reads next.
    pub(super) fn prefetch(self) {
        (self.table.prefetch)(self.cell);
    }
}

impl<F: Future + 'static> Cell<F> {
    /// Writes the cell of the task of `generation` in `slot` into `memory`. `charge` pays for the cell. The
    /// future goes to its place with one move: each more use of it by value is one more copy in the frame
    /// of a debug build.
    #[expect(
        unsafe_code,
        reason = "each field of the cell gets its value one time, before the cell is a value"
    )]
    pub(super) fn write<O: Owner>(
        memory: Box<MaybeUninit<Self>>,
        future: F,
        slot: &Slot<O>,
        generation: u64,
        charge: Permit,
    ) -> (Entry, Join<F::Output>) {
        let table = const {
            &Table {
                poll: poll::<F>,
                end: end::<F>,
                show: show::<F>,
                free: free::<F>,
                prefetch: |cell| crate::prefetch::lines(cell.as_ptr(), size_of::<Self>()),
                target: target::<O>,
            }
        };
        let cell = NonNull::from(Box::leak(memory)).cast::<Self>();
        let head = Head {
            outcome: oneshot::Shared::new(charge, true),
            table,
            slot: NonNull::from(slot).cast(),
            generation,
        };
        // SAFETY: `cell` is the memory of one cell, which nothing else uses. Each write names one field and
        // reads nothing, and both fields then hold a value.
        unsafe {
            Self::future(cell).write(future);
            (&raw mut (*cell.as_ptr()).head).write(head);
        }
        let entry = Entry {
            cell: cell.cast(),
            table,
        };
        (entry, Join(cell.cast()))
    }

    /// Gives back the future of a task that no poll saw, and frees the cell.
    ///
    /// # Safety
    ///
    /// `join` is from [`write`](Self::write) of this type, and nothing uses the entry of the task again.
    #[cfg(any(all(test, loom), movable_io))]
    #[expect(unsafe_code, reason = "the caller has the only access to the cell")]
    pub(super) unsafe fn undo(join: Join<F::Output>) -> F {
        let cell = ManuallyDrop::new(join).0.cast::<Self>();
        // SAFETY: the caller has the cell alone, and the future moves out one time. The cell drops no future.
        unsafe {
            let future = Self::future(cell).read();
            free::<F>(cell.cast());
            future
        }
    }

    /// The place of the future in the memory of `cell`.
    #[expect(unsafe_code, reason = "the place of a field needs no value")]
    const fn future(cell: NonNull<Self>) -> *mut F {
        // SAFETY: `cell` is the memory of a cell, and the place reads nothing.
        unsafe { (&raw mut (*cell.as_ptr()).future).cast() }
    }

    /// Drops the future in its place, and gives the payload of a panic of that drop.
    ///
    /// # Safety
    ///
    /// The caller holds the slot of the task, and the future did not drop.
    #[expect(unsafe_code, reason = "the caller has the only access to the future")]
    unsafe fn drop_future(cell: NonNull<Self>) -> Result<(), Box<dyn core::any::Any + Send>> {
        // SAFETY: the contract of the caller.
        catch_unwind(AssertUnwindSafe(|| unsafe { ptr::drop_in_place(Self::future(cell)) }))
    }
}

/// [`Entry::poll`] for a future of `F`.
///
/// # Safety
///
/// As for `Entry::poll`, and `cell` is a `Cell<F>`.
#[expect(unsafe_code, reason = "the caller has the only access to the future")]
unsafe fn poll<F: Future + 'static>(cell: NonNull<()>, cx: &mut Context<'_>) -> Poll<()> {
    let cell = cell.cast::<Cell<F>>();
    // SAFETY: the sender of the outcome did not end, so the cell lives. The caller has the only access to the
    // future, which did not drop. It stays in its place in the cell until it drops there.
    let future = unsafe { Pin::new_unchecked(&mut *Cell::future(cell)) };
    future.poll(cx).map(|output| {
        // SAFETY: as above. A panic of the drop of the future makes the task panicked, and its output drops.
        let outcome = unsafe { Cell::drop_future(cell) }.map_err(JoinError::panicked);
        let outcome = match outcome {
            Ok(()) => Ok(output),
            Err(error) => {
                contain(|| drop(output));
                Err(error)
            }
        };
        // SAFETY: the sender did not end, and the slot of the outcome is empty.
        unsafe { cell.cast::<Head<F::Output>>().as_ref().outcome.write(outcome) };
    })
}

/// [`Entry::end`] for a future of `F`.
///
/// # Safety
///
/// As for `Entry::end`, and `cell` is a `Cell<F>`.
#[expect(unsafe_code, reason = "the caller has the only access to the future")]
unsafe fn end<F: Future + 'static>(cell: NonNull<()>, end: End) {
    // SAFETY: as in `poll`.
    let outcome = end.outcome(unsafe { Cell::<F>::drop_future(cell.cast()) });
    // SAFETY: as in `poll`.
    unsafe { cell.cast::<Head<F::Output>>().as_ref().outcome.write(Err(outcome)) };
}

/// [`Entry::show`] for a future of `F`.
///
/// # Safety
///
/// As for `Entry::show`, and `cell` is a `Cell<F>`.
#[expect(unsafe_code, reason = "the end that comes last has the cell alone")]
unsafe fn show<F: Future + 'static>(cell: NonNull<()>) {
    let head = cell.cast::<Head<F::Output>>();
    // SAFETY: the sender did not end, so the cell lives, and the outcome is in its slot.
    if unsafe { head.as_ref().outcome.end(true) } {
        // SAFETY: the join handle is gone, so this is the only access.
        let outcome = unsafe { head.as_ref().outcome.rest() };
        // SAFETY: as above, and no access follows.
        unsafe { free::<F>(cell) };
        // A panic of the drop of an output that no join takes ends here.
        contain(|| drop(outcome));
    }
}

/// Frees `cell`, and ends its charge.
///
/// # Safety
///
/// `cell` is a `Cell<F>`, whose future is gone and whose outcome is taken, and no access follows.
#[expect(unsafe_code, reason = "the caller makes the last access")]
unsafe fn free<F: Future>(cell: NonNull<()>) {
    // SAFETY: the cell is from the box of `Cell::write`.
    drop(unsafe { Box::from_raw(cell.cast::<Cell<F>>().as_ptr()) });
}

/// The cancel handle of the task of `generation` in `slot`.
///
/// # Safety
///
/// `slot` is a `Slot<O>`, which lives.
#[expect(unsafe_code, reason = "the caller keeps the slot")]
unsafe fn target<O: Owner>(slot: NonNull<()>, generation: u64) -> Target {
    // SAFETY: the contract of the caller.
    O::target(SlotRef::new(unsafe { slot.cast::<Slot<O>>().as_ref() }), generation)
}

/// The part of a join handle in the cell of its task: the receiver of the outcome.
pub(super) struct Join<T>(NonNull<Head<T>>);

impl<T> Join<T> {
    #[expect(unsafe_code, reason = "a join handle keeps the cell")]
    fn head(&self) -> &Head<T> {
        // SAFETY: the owner frees the cell only after the drop of this value.
        unsafe { self.0.as_ref() }
    }

    /// The outcome of the task, or [`Closed`] when it was taken.
    pub(super) fn poll(&self, cx: &Context<'_>) -> Poll<Result<Outcome<T>, Closed>> {
        self.head().outcome.poll_recv(cx)
    }

    /// Waits on this thread for the outcome.
    pub(super) fn wait(&self) -> Result<Outcome<T>, Closed> {
        self.head().outcome.recv_blocking()
    }

    /// The cancel handle of the task, or `None` when the task ended.
    #[expect(unsafe_code, reason = "a task that did not end keeps its slot")]
    pub(super) fn target(&self) -> Option<Target> {
        let head = self.head();
        head.outcome.hold().then(|| {
            // SAFETY: the hold keeps the task from its end, and the owner ends each task before its slots go.
            let target = unsafe { (head.table.target)(head.slot, head.generation) };
            head.outcome.release();
            target
        })
    }
}

impl<T> Drop for Join<T> {
    #[expect(unsafe_code, reason = "the end that comes last has the cell alone")]
    fn drop(&mut self) {
        let head = self.head();
        // SAFETY: the receiver ends here one time.
        if unsafe { head.outcome.leave() } {
            let (outcome, table) = (head.outcome.rest(), head.table);
            // SAFETY: the owner made its last access, the future is gone, and the outcome is taken.
            unsafe { (table.free)(self.0.cast()) };
            // The drop of an output can panic, so it comes last.
            drop(outcome);
        }
    }
}

#[expect(
    unsafe_code,
    reason = "the state word of the outcome gives each part to one thread at a time"
)]
// SAFETY: the handle gives the output to its thread, and it uses no other part of the task.
unsafe impl<T: Send> Send for Join<T> {}

#[expect(unsafe_code, reason = "a shared handle gives no access to the output")]
// SAFETY: as for `Send`.
unsafe impl<T: Send> Sync for Join<T> {}
