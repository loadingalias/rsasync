//! One file pool per ring. Linux accepts each subrange of a registered iovec.

use core::alloc::Layout;
use core::num::NonZeroU32;
use core::ops::Range;
use core::ptr::{self, NonNull};
use std::io;

use super::{Mapping, Region, Ring, Sqe, register, sys};
use crate::buffer::{self, Pool, PoolError};
use crate::capacity::{Budget, Permit};
use crate::sync::{Arc, arc_size, try_arc};

/// A file pool before [registration](crate::driver::Driver::register_file_pool).
/// Use [`into_plain`](Self::into_plain) to use the same memory without registration.
#[derive(Debug)]
pub struct FilePool {
    pool: Pool,
    pages: Arc<Pages>,
}

#[derive(Debug)]
pub(crate) struct Pages {
    mapping: Mapping,
    _charge: Permit,
}

struct Arena(Arc<Pages>);

#[expect(unsafe_code, reason = "one pool divides the mapping into disjoint slots")]
// SAFETY: the pool has the only access to the bytes. The ring pins them and issues I/O only
// through a loan or lease of the pool. Each owner keeps the mapping and its charge alive.
unsafe impl buffer::Arena for Arena {
    fn memory(&self) -> NonNull<[u8]> {
        self.0.mapping.memory()
    }
}

impl FilePool {
    /// Allocates the slots in one shared anonymous mapping. Direct I/O can use it during a fork.
    /// Charges whole pages, the shared owner and the pool metadata before each allocation.
    ///
    /// # Errors
    ///
    /// As for [`Pool::new`]. The slot alignment cannot exceed the page size.
    #[expect(unsafe_code, reason = "getpagesize reads no caller memory")]
    pub fn new(budget: &Budget, slots: NonZeroU32, slot: Layout) -> Result<Self, PoolError> {
        // SAFETY: getpagesize has no arguments or preconditions.
        let page = usize::try_from(unsafe { sys::getpagesize() }).map_err(|_| PoolError::Layout)?;
        if slot.size() == 0 || slot.align() > page {
            return Err(PoolError::Layout);
        }
        let len = slot
            .pad_to_align()
            .repeat(slots.get() as usize)
            .and_then(|(layout, _)| layout.align_to(page))
            .map_err(|_| PoolError::Layout)?
            .pad_to_align()
            .size();
        let size = len.checked_add(arc_size::<Pages>()).ok_or(PoolError::Layout)?;
        let charge = budget.reserve(size as u64).map_err(PoolError::Budget)?;
        let mapping = Mapping::anonymous(len).map_err(|_| PoolError::Allocation)?;
        let pages = try_arc(Pages {
            mapping,
            _charge: charge,
        })
        .map_err(|_| PoolError::Allocation)?;
        let pool = Pool::with_arena(budget, slots, slot, Arena(Arc::clone(&pages)))?;
        Ok(Self { pool, pages })
    }

    /// The whole pages, in bytes, that registration pins on success.
    #[must_use]
    pub fn mapped_bytes(&self) -> usize {
        self.pages.mapping.memory().len()
    }

    /// Gives the pool without pinning its pages.
    #[must_use]
    pub fn into_plain(self) -> Pool {
        self.pool
    }
}

impl Ring {
    pub(crate) fn file_region(&self) -> Option<Range<u64>> {
        let memory = self.fixed.as_ref()?.mapping.memory();
        let start = memory.addr().get() as u64;
        Some(start..start.checked_add(memory.len() as u64)?)
    }

    /// Whether the `len` bytes at the address `start` are in the registered pool.
    pub(crate) fn registered(&self, start: u64, len: u64) -> bool {
        covers(self.file_region(), start, len)
    }

    #[expect(unsafe_code, reason = "the ring retains the registered mapping")]
    pub(crate) fn register_pool(&mut self, pool: FilePool) -> Result<Pool, FilePool> {
        let memory = pool.pages.mapping.memory();
        let mut region = Region {
            iov_base: memory.as_ptr().cast(),
            iov_len: memory.len(),
        };
        // SAFETY: the kernel copies one iovec during the call. The ring keeps the pages on success.
        let result = unsafe {
            register(
                self.fd(),
                sys::IORING_REGISTER_BUFFERS,
                ptr::from_mut(&mut region).cast(),
                1,
            )
        };
        if result.is_err() {
            return Err(pool);
        }
        self.fixed = Some(pool.pages);
        Ok(pool.pool)
    }

    #[expect(unsafe_code, reason = "the kernel reads no argument")]
    pub(crate) fn unregister_pool(&mut self) -> io::Result<()> {
        if self.fixed.is_none() {
            return Ok(());
        }
        // SAFETY: no argument. A refusal keeps both the registration and its charge.
        unsafe { register(self.fd(), sys::IORING_UNREGISTER_BUFFERS, ptr::null_mut(), 0) }?;
        self.fixed = None;
        Ok(())
    }
}

fn covers(region: Option<Range<u64>>, start: u64, len: u64) -> bool {
    len != 0
        && region.is_some_and(|region| {
            start >= region.start && region.end.checked_sub(start).is_some_and(|left| len <= left)
        })
}

impl Sqe {
    /// The single registered iovec has index zero. Keep the flags, file and offset of the entry.
    pub(crate) fn file_buffer(mut self, region: Option<Range<u64>>) -> Self {
        if covers(region, self.addr, u64::from(self.len)) {
            self.opcode = match self.opcode {
                sys::IORING_OP_READ => sys::IORING_OP_READ_FIXED,
                sys::IORING_OP_WRITE => sys::IORING_OP_WRITE_FIXED,
                other => other,
            };
        }
        self
    }
}
