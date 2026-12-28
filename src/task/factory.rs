//! The spawn of a factory on a local owner from another thread.
//!
//! The task of a factory calls it at its first poll, on the thread of the owner, and then polls the future that it
//! made. So the future can be `!Send`, and a cancel before the first poll drops the factory uncalled. The spawn takes a
//! free slot of the owner on its own thread, and the next harvest of the owner starts the task ([`slot`](super::slot)).

use core::future::Future;
use core::mem;
use core::pin::Pin;
use core::task::{Context, Poll};

use super::cell::Cell;
use super::slot::{self, NEW, Shared, WOKEN};
use super::table::Taker;
use super::{JoinHandle, Reason, SpawnRefused};
use crate::capacity::Budget;
use crate::memory::try_uninit;
use crate::sync::Arc;

/// The future of a task that a factory makes.
enum Made<Fa, F> {
    Factory(Fa),
    Future(F),
    /// The factory panicked.
    Lost,
}

impl<Fa: FnOnce() -> F, F: Future> Future for Made<Fa, F> {
    type Output = F::Output;

    #[expect(unsafe_code, reason = "the future is pinned with this one")]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        // SAFETY: only the factory moves out, and it is not pinned. The future stays in its place until it drops there.
        let this = unsafe { self.get_unchecked_mut() };
        if matches!(this, Self::Factory(_))
            && let Self::Factory(factory) = mem::replace(this, Self::Lost)
        {
            *this = Self::Future(factory());
        }
        match this {
            // SAFETY: as above.
            Self::Future(future) => unsafe { Pin::new_unchecked(future) }.poll(cx),
            Self::Factory(_) | Self::Lost => Poll::Pending,
        }
    }
}

/// The other threads, in the stocks of the table of a local owner.
const AWAY: Taker = Taker::Other(0);

/// The way of other threads to a local owner.
pub(crate) struct Route {
    shared: Arc<Shared>,
    budget: Budget,
}

impl Route {
    pub(super) fn new(shared: &Arc<Shared>, budget: &Budget) -> Self {
        Self {
            shared: Arc::clone(shared),
            budget: budget.clone(),
        }
    }

    /// The budget that charges each spawn on the owner: the budget of its runtime.
    #[cfg(unix)]
    pub(crate) const fn budget(&self) -> &Budget {
        &self.budget
    }

    /// Spawns the future that `factory` makes on the owner.
    ///
    /// # Errors
    ///
    /// [`SpawnRefused`] with the factory and the [`Reason`]: `Budget`, `Allocation`, `NoSlot` when each slot has a
    /// task, or `Closed`. A refusal keeps no charge and no slot.
    pub(crate) fn spawn<Fa, F>(&self, factory: Fa) -> Result<JoinHandle<F::Output>, SpawnRefused<Fa>>
    where
        Fa: FnOnce() -> F + Send + 'static,
        F: Future<Output: Send> + 'static,
    {
        let table = &self.shared.table;
        // The slot comes last: only a close gives it back, so no waiting spawn of the owner misses a free slot.
        let reserved = (!table.is_closed())
            .ok_or(Reason::Closed)
            .and_then(|()| {
                self.budget
                    .reserve(size_of::<Cell<Made<Fa, F>>>() as u64)
                    .map_err(Reason::Budget)
            })
            .and_then(|charge| Ok((charge, try_uninit().map_err(|_| Reason::Allocation)?)))
            .and_then(|(charge, memory)| Ok((charge, memory, table.take(&self.shared, AWAY)?)));
        let (charge, memory, slot) = match reserved {
            Ok(reserved) => reserved,
            Err(reason) => return SpawnRefused::err(reason, factory),
        };
        if table.is_late() {
            table.give(slot, AWAY);
            // The owner can wait for this end.
            self.shared.wake_root();
            return SpawnRefused::err(Reason::Closed, factory);
        }
        let generation = slot::generation(&slot.word);
        let (task, join) = Cell::write(memory, Made::Factory(factory), slot, generation, charge);
        #[expect(unsafe_code, reason = "the spawn holds the free slot that it took")]
        // SAFETY: the slot was free, and this spawn took it.
        unsafe {
            slot.put(task);
        }
        hook!(spawn(crate::hook::TaskId {
            home: table.number,
            slot: slot.index,
            generation
        }));
        self.shared.request(slot, NEW | WOKEN, |_| true);
        Ok(JoinHandle(Some(join)))
    }

    /// Closes the owner to other threads, and wakes its root, which then ends ([`RingOwner::until_closed`]).
    ///
    /// [`RingOwner::until_closed`]: super::RingOwner::until_closed
    pub(crate) fn close(&self) {
        self.shared.table.close();
        self.shared.wake_root();
    }
}
