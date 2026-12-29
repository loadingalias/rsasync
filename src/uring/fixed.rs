//! The pools of file buffers that the kernel pins, each at its place in the buffer table of one ring.
//! Linux accepts each subrange of a registered iovec.

use core::alloc::Layout;
use core::mem::DropGuard;
use core::num::NonZeroU32;
use core::ptr::{self, NonNull};
use core::task::Waker;
use std::io;
use std::os::fd::RawFd;

use super::{Mapping, Region, Ring, Sqe, register, sys};
use crate::buffer::{self, LocalPool, PoolError};
use crate::capacity::{Budget, Permit};
use crate::sync::{Arc, arc_size, try_arc};

/// The places of the buffer table of a ring.
pub(crate) const POOLS_MAX: u8 = 8;

/// The memory of a pool: one shared anonymous mapping, which direct I/O can use during a fork.
#[derive(Debug)]
pub(crate) struct Pages {
    mapping: Mapping,
    _charge: Permit,
}

/// The share of a pool in its pages.
struct Arena {
    pages: Arc<Pages>,
    /// Wakes the driver after the drop of `pages`, so [`Ring::unpin_dropped`] finds no other owner.
    _wake: DropGuard<Waker, fn(Waker)>,
}

#[expect(unsafe_code, reason = "one pool divides the mapping into disjoint slots")]
// SAFETY: the pool has the only access to the bytes. The ring pins them and issues I/O only
// through a loan or lease of the pool. Each owner keeps the mapping and its charge alive.
unsafe impl buffer::Arena for Arena {
    fn memory(&self) -> NonNull<[u8]> {
        self.pages.mapping.memory()
    }
}

impl Ring {
    /// Makes a pool and pins its pages, when the table has a free place and the kernel takes them.
    /// The last slot wakes `waker`, for [`unpin_dropped`](Self::unpin_dropped).
    #[expect(unsafe_code, reason = "getpagesize reads no caller memory")]
    pub(crate) fn file_pool(
        &mut self,
        budget: &Budget,
        slots: NonZeroU32,
        slot: Layout,
        waker: Waker,
    ) -> Result<LocalPool, PoolError> {
        // SAFETY: getpagesize has no arguments or preconditions.
        let page = usize::try_from(unsafe { sys::getpagesize() }).map_err(|_| PoolError::Layout)?;
        if slot.size() == 0 || slot.align() > page {
            return LocalPool::new(budget, slots, slot);
        }
        let len = slot
            .pad_to_align()
            .repeat(slots.get() as usize)
            .and_then(|(layout, _)| layout.align_to(page))
            .map_err(|_| PoolError::Layout)?
            .pad_to_align()
            .size();
        let size = len.checked_add(arc_size::<Pages>()).ok_or(PoolError::Layout)?;
        // An earlier pool with no slot left gives its units and its place to this one.
        self.unpin_dropped();
        let charge = budget.reserve(size as u64).map_err(PoolError::Budget)?;
        let mapping = Mapping::anonymous(len).map_err(|_| PoolError::Allocation)?;
        let pages = try_arc(Pages {
            mapping,
            _charge: charge,
        })
        .map_err(|_| PoolError::Allocation)?;
        let arena = Arena {
            pages: Arc::clone(&pages),
            _wake: DropGuard::new(waker, Waker::wake),
        };
        let pool = LocalPool::with_arena(budget, slots, slot, arena)?;
        if self.pools.is_empty()
            && self.pools.try_reserve_exact(POOLS_MAX.into()).is_ok()
            && self
                .register_table(sys::IORING_REGISTER_BUFFERS2, POOLS_MAX.into())
                .is_ok()
        {
            self.pools.resize(POOLS_MAX.into(), None);
        }
        let fd = self.fd();
        if let Some((place, free)) = (0..).zip(&mut self.pools).find(|(_, pages)| pages.is_none())
            && update_buffer(fd, place, pages.mapping.memory().as_ptr()).is_ok()
        {
            *free = Some(pages);
        }
        Ok(pool)
    }

    /// Unpins each pool that has no slot left. After a refusal, the pool waits for the next call.
    pub(crate) fn unpin_dropped(&mut self) {
        let fd = self.fd();
        for (place, pages) in (0..).zip(&mut self.pools) {
            drop(pages.take_if(|pages| {
                // Only the ring clones the pointer, so a count of 1 is final.
                Arc::strong_count(pages) == 1
                    && update_buffer(fd, place, ptr::slice_from_raw_parts_mut(ptr::null_mut(), 0)).is_ok()
            }));
        }
    }

    /// Unpins each pool. A slot in use stays usable for ordinary I/O.
    #[expect(unsafe_code, reason = "the kernel reads no argument")]
    pub(crate) fn unpin_all(&mut self) -> io::Result<()> {
        if !self.pools.is_empty() {
            // SAFETY: no argument. A refusal keeps the table and the charges.
            unsafe { register(self.fd(), sys::IORING_UNREGISTER_BUFFERS, ptr::null_mut(), 0) }?;
            self.pools.clear();
        }
        Ok(())
    }

    /// The bytes of the pinned pools.
    pub(crate) fn pinned_bytes(&self) -> usize {
        let pools = self.pools.iter().flatten();
        pools.map(|pages| pages.mapping.memory().len()).sum()
    }

    /// The place of the pinned pool that holds the `len` bytes at the address `start`.
    #[inline]
    pub(crate) fn pinned(&self, start: u64, len: u64) -> Option<u8> {
        (0..).zip(&self.pools).find_map(|(place, pages)| {
            let memory = pages.as_ref()?.mapping.memory();
            // The offset of an address before the pool is larger than each pool.
            let offset = start.wrapping_sub(memory.addr().get() as u64);
            let left = (memory.len() as u64).checked_sub(offset)?;
            (len != 0 && len <= left).then_some(place)
        })
    }
}

/// Puts `memory` at `place` of the buffer table of the ring `ring`. Empty memory clears the place.
#[expect(unsafe_code, reason = "the kernel reads the update and the region that it names")]
fn update_buffer(ring: RawFd, place: u8, memory: *mut [u8]) -> io::Result<()> {
    let region = Region {
        iov_base: memory.cast(),
        iov_len: memory.len(),
    };
    let mut update = sys::RsrcUpdate2 {
        offset: place.into(),
        data: (&raw const region) as u64,
        nr: 1,
        ..sys::RsrcUpdate2::default()
    };
    let size = u32::try_from(size_of::<sys::RsrcUpdate2>()).unwrap_or(u32::MAX);
    // SAFETY: `update` is one `io_uring_rsrc_update2`, and its `data` names one iovec, `region`. Both are
    // valid for reads during the call, and the call takes the size of `update` as `nr_args`. The caller
    // keeps `memory` mapped until it clears the place or ends the table.
    unsafe {
        register(
            ring,
            sys::IORING_REGISTER_BUFFERS_UPDATE,
            (&raw mut update).cast(),
            size,
        )
    }
    .map(drop)
}

impl Sqe {
    /// Names the pinned pool of the buffer, in the entry of a read or a write of one buffer.
    #[inline]
    pub(crate) fn file_buffer(self, ring: &Ring) -> Self {
        let opcode = match self.opcode {
            sys::IORING_OP_READ => sys::IORING_OP_READ_FIXED,
            sys::IORING_OP_WRITE => sys::IORING_OP_WRITE_FIXED,
            _ => return self,
        };
        match ring.pinned(self.addr, self.len.into()) {
            Some(place) => Self {
                opcode,
                buf_index: place.into(),
                ..self
            },
            None => self,
        }
    }
}
