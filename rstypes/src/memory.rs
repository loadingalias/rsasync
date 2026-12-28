//! Allocations that can refuse: a [`Box`], and the counted pointers [`Arc`] and [`Rc`]. Stable Rust
//! gives no such constructor. rsasync shares this module, which is not for users.
//!
//! The counted pointers are those of `alloc` with no weak count. So each allocation is 8 bytes
//! smaller, and its last drop makes one atomic change less.

use alloc::alloc::{Global, handle_alloc_error};
use alloc::boxed::Box;
use core::alloc::{AllocError, Allocator as _, Layout};
use core::cell::Cell;
use core::fmt;
use core::mem::{ManuallyDrop, MaybeUninit, offset_of};
use core::ops::Deref;
use core::ptr::{self, NonNull};
use core::task::{RawWaker, RawWakerVTable, Waker};

use crate::sync::atomic::{AtomicU64, Ordering, fence};

/// Memory for one `T`, with no value yet: a refusal comes before the value moves.
///
/// # Errors
///
/// `AllocError` when the allocator refuses.
#[inline]
#[expect(unsafe_code, reason = "the memory is new, and has the layout of `T`")]
pub fn try_uninit<T>() -> Result<Box<MaybeUninit<T>>, AllocError> {
    let memory = Global.allocate(Layout::new::<T>())?;
    // SAFETY: the global allocator gave the memory for the layout of `T`, and nothing else uses it.
    Ok(unsafe { Box::from_non_null(memory.cast()) })
}

/// `value` in its own allocation. A refusal drops it.
///
/// # Errors
///
/// `AllocError` when the allocator refuses.
#[inline]
pub fn try_box<T>(value: T) -> Result<Box<T>, AllocError> {
    try_uninit().map(|memory| Box::write(memory, value))
}

/// The number of the pointers to one allocation. It has 64 bits, so it cannot overflow: one clone each
/// nanosecond takes 584 years.
pub trait Count {
    /// The count of a new allocation: one.
    fn one() -> Self;
    /// Adds one.
    fn add(&self);
    /// Takes one away, and gives whether it was the last one. Each use of the value then happens before the return.
    fn take(&self) -> bool;
    /// The count now.
    fn now(&self) -> u64;
}

impl Count for AtomicU64 {
    fn one() -> Self {
        Self::new(1)
    }

    #[inline]
    fn add(&self) {
        // Ordering: `Relaxed`: the pointer that a clone borrows keeps the value.
        self.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    fn take(&self) -> bool {
        // Ordering: `Release` orders each use through this pointer before the free. The fence of the last
        // pointer reads each such release.
        let last = self.fetch_sub(1, Ordering::Release) == 1;
        if last {
            fence(Ordering::Acquire);
        }
        last
    }

    #[inline]
    fn now(&self) -> u64 {
        self.load(Ordering::Relaxed)
    }
}

impl Count for Cell<u64> {
    fn one() -> Self {
        Self::new(1)
    }

    #[inline]
    fn add(&self) {
        self.set(self.get() + 1);
    }

    #[inline]
    fn take(&self) -> bool {
        self.set(self.get() - 1);
        self.get() == 0
    }

    #[inline]
    fn now(&self) -> u64 {
        self.get()
    }
}

/// The allocation of a [`Counted`] pointer.
#[derive(Debug)]
pub struct Inner<T: ?Sized, C> {
    count: C,
    value: T,
}

/// A pointer to a shared value, which the last pointer drops: an [`Arc`] or an [`Rc`].
pub struct Counted<T: ?Sized, C: Count>(NonNull<Inner<T, C>>);

/// `alloc::sync::Arc` with no weak count, and with a constructor that can refuse.
pub type Arc<T> = Counted<T, AtomicU64>;

/// `alloc::rc::Rc` with no weak count, and with a constructor that can refuse.
pub type Rc<T> = Counted<T, Cell<u64>>;

/// The allocation of an [`Arc`] with no value yet, from [`try_uninit`] and for [`Counted::write`].
pub type ArcMemory<T> = Box<MaybeUninit<Inner<T, AtomicU64>>>;

impl<T, C: Count> Counted<T, C> {
    /// The layout of the allocation: the count and the value.
    pub const LAYOUT: Layout = Layout::new::<Inner<T, C>>();

    /// `value` in its own allocation. A refusal drops it.
    ///
    /// # Errors
    ///
    /// `AllocError` when the allocator refuses.
    #[inline]
    pub fn try_new(value: T) -> Result<Self, AllocError> {
        Ok(Self::write(try_uninit()?, value))
    }

    /// As [`try_new`](Self::try_new), but a refusal of the allocator ends the process.
    #[inline]
    pub fn new(value: T) -> Self {
        Self::try_new(value).unwrap_or_else(|AllocError| handle_alloc_error(Self::LAYOUT))
    }

    /// The first pointer to `value`, which moves into `memory`.
    #[inline]
    pub fn write(memory: Box<MaybeUninit<Inner<T, C>>>, value: T) -> Self {
        let count = C::one();
        Self(Box::into_non_null(Box::write(memory, Inner { count, value })))
    }

    /// The address of the value.
    #[inline]
    #[expect(unsafe_code, reason = "the pointer names a live allocation")]
    pub const fn as_ptr(this: &Self) -> *const T {
        // SAFETY: the allocation lives while `this` does, and the address of a field needs no reference.
        unsafe { &raw const (*this.0.as_ptr()).value }
    }

    /// The address of the value, which keeps this count until [`from_raw`](Self::from_raw).
    #[inline]
    pub fn into_raw(this: Self) -> *const T {
        Self::as_ptr(&ManuallyDrop::new(this))
    }

    /// The pointer that [`into_raw`](Self::into_raw) gave as `value`.
    ///
    /// # Safety
    ///
    /// `value` is from `into_raw` of this type, and only this call takes its count back.
    #[inline]
    #[expect(unsafe_code, reason = "the caller gives a pointer of `into_raw` back")]
    pub const unsafe fn from_raw(value: *const T) -> Self {
        // SAFETY: `value` is a field of an `Inner`, and its pointer is valid for the whole allocation.
        let inner = unsafe { value.byte_sub(offset_of!(Inner<T, C>, value)) };
        // SAFETY: as above, so it is not null.
        Self(unsafe { NonNull::new_unchecked(inner.cast_mut().cast()) })
    }

    /// The same pointer with the type `U` of the value, for example a trait object. On stable Rust, only a
    /// raw pointer and the pointers of `alloc` change so, and `coerce` is a closure that gives its argument
    /// back.
    ///
    /// # Safety
    ///
    /// `coerce` gives its argument back.
    #[expect(unsafe_code, reason = "the caller gives the pointer back")]
    pub unsafe fn coerce<U: ?Sized>(
        this: Self,
        coerce: impl FnOnce(NonNull<Inner<T, C>>) -> NonNull<Inner<U, C>>,
    ) -> Counted<U, C> {
        Counted(coerce(ManuallyDrop::new(this).0))
    }
}

impl<T: ?Sized, C: Count> Counted<T, C> {
    #[inline]
    #[expect(unsafe_code, reason = "the count keeps the allocation")]
    const fn inner(&self) -> &Inner<T, C> {
        // SAFETY: this pointer holds one count, so the allocation lives, and nothing borrows it mutably.
        unsafe { self.0.as_ref() }
    }

    /// Whether both pointers name one allocation.
    #[inline]
    pub fn ptr_eq(this: &Self, other: &Self) -> bool {
        ptr::addr_eq(this.0.as_ptr(), other.0.as_ptr())
    }

    /// The number of the pointers now. Another thread can change the number of an [`Arc`].
    #[inline]
    pub fn strong_count(this: &Self) -> u64 {
        this.inner().count.now()
    }
}

impl<T: ?Sized, C: Count> Clone for Counted<T, C> {
    #[inline]
    fn clone(&self) -> Self {
        self.inner().count.add();
        Self(self.0)
    }
}

impl<T: ?Sized, C: Count> Drop for Counted<T, C> {
    #[inline]
    #[expect(unsafe_code, reason = "the last pointer frees the allocation")]
    fn drop(&mut self) {
        if self.inner().count.take() {
            // SAFETY: this was the last pointer, and nothing uses the allocation after it.
            unsafe { free(self.0) }
        }
    }
}

/// Drops the value of `inner`, and frees it. It is out of line, so a drop that is not the last keeps no stack
/// frame.
///
/// # Safety
///
/// `inner` is from a `Box`, and the caller has the only access to it, for the last time.
#[inline(never)]
#[expect(unsafe_code, reason = "the caller owns the allocation")]
unsafe fn free<T: ?Sized>(inner: NonNull<T>) {
    // SAFETY: the contract of the caller.
    drop(unsafe { Box::from_non_null(inner) });
}

impl<T: ?Sized, C: Count> Deref for Counted<T, C> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        &self.inner().value
    }
}

impl<T: ?Sized + fmt::Debug, C: Count> fmt::Debug for Counted<T, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner().value.fmt(f)
    }
}

#[expect(unsafe_code, reason = "the count is atomic")]
// SAFETY: each thread with a pointer can use the value and drop it, so `T` is `Sync` and `Send`.
unsafe impl<T: ?Sized + Send + Sync> Send for Arc<T> {}

#[expect(unsafe_code, reason = "the count is atomic")]
// SAFETY: as for `Send`, because a shared pointer gives a clone.
unsafe impl<T: ?Sized + Send + Sync> Sync for Arc<T> {}

/// What a wake of the [`Waker`] of an [`Arc`] does. `alloc::task::Wake` is only for the `Arc` of `alloc`.
pub trait Wake: Send + Sync + 'static {
    /// Wakes the task.
    fn wake(&self);
}

impl<T: Wake> From<Arc<T>> for Waker {
    /// A waker that holds the count of `target`, so it allocates nothing.
    #[expect(unsafe_code, reason = "the data of each waker is an `Arc` from `into_raw`")]
    fn from(target: Arc<T>) -> Self {
        /// The pointer of the waker with `data`, whose count only the end of the waker drops.
        fn lent<T>(data: *const ()) -> ManuallyDrop<Arc<T>> {
            // SAFETY: only the table calls this, with the data of a live waker, which is from `into_raw`.
            ManuallyDrop::new(unsafe { Arc::from_raw(data.cast()) })
        }

        fn raw<T: Wake>(target: Arc<T>) -> RawWaker {
            RawWaker::new(
                Arc::into_raw(target).cast(),
                &RawWakerVTable::new(
                    |data| raw(Arc::<T>::clone(&lent(data))),
                    |data| ManuallyDrop::into_inner(lent::<T>(data)).wake(),
                    |data| lent::<T>(data).wake(),
                    |data| drop(ManuallyDrop::into_inner(lent::<T>(data))),
                ),
            )
        }

        // SAFETY: `T` is `Send` and `Sync`, so each function of the table can run on each thread, and each waker
        // holds one count.
        unsafe { Self::from_raw(raw(target)) }
    }
}

#[cfg(all(test, loom))]
mod explore;
#[cfg(all(test, not(loom)))]
mod tests;
