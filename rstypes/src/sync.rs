//! The memory-model substitution point. Each atomic and shared cell of this crate comes from this module, so
//! one algorithm runs in each form.
//!
//! - Native: the `core` atomics, and a `core::cell::UnsafeCell` with the access API of loom. On a target
//!   with one thread, such as `wasm32v1-none`, the atomic operations compile to plain memory operations.
//! - Verification: with `--cfg loom`, the unit tests use the loom model of each item. Loom runs
//!   each test in many thread orders, and gives some loads an older value that the memory model
//!   permits. `cargo xtask explore` runs these tests.

#[cfg(not(all(test, loom)))]
use alloc::boxed::Box;
use core::alloc::AllocError;
#[cfg(all(test, loom))]
use core::alloc::Layout;
use core::ptr::NonNull;

#[cfg(all(test, loom))]
pub(crate) use loom::cell::UnsafeCell;
#[cfg(not(all(test, loom)))]
pub(crate) use {core::sync::atomic, native::UnsafeCell};

#[cfg(not(all(test, loom)))]
mod native {
    /// `core::cell::UnsafeCell` with the access API of the loom form. Each access is a closure,
    /// so the loom form knows when the access starts and ends.
    pub(crate) struct UnsafeCell<T>(core::cell::UnsafeCell<T>);

    impl<T> UnsafeCell<T> {
        pub(crate) const fn new(value: T) -> Self {
            Self(core::cell::UnsafeCell::new(value))
        }

        /// Calls `f` with a pointer to the value, for exclusive access while `f` runs.
        pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
            f(self.0.get())
        }
    }
}

/// The atomics of loom, each with a condition variable that every access notifies first.
///
/// Loom runs two accesses in the other order only when it sees that they race. It compares an access
/// only with the last access to the same atomic. So when thread A loads, and thread B loads and then
/// exchanges, loom misses the race of the exchange with the load of A. The notifications race with each
/// other, so loom runs each order. No thread waits for one, so they order no data.
#[cfg(all(test, loom))]
pub(crate) mod atomic {
    pub(crate) use loom::sync::atomic::{Ordering, fence};
    use loom::sync::{Condvar, atomic};

    pub(crate) type AtomicU8 = Raced<atomic::AtomicU8>;
    pub(crate) type AtomicU32 = Raced<atomic::AtomicU32>;
    pub(crate) type AtomicU64 = Raced<atomic::AtomicU64>;
    pub(crate) type AtomicUsize = Raced<atomic::AtomicUsize>;

    #[derive(Debug)]
    pub struct Raced<A> {
        value: A,
        accesses: Condvar,
    }

    impl<A> Raced<A> {
        pub(crate) fn new<V>(value: V) -> Self
        where
            A: From<V>,
        {
            Self {
                value: A::from(value),
                accesses: Condvar::new(),
            }
        }
    }

    impl AtomicU64 {
        pub(crate) fn into_inner(self) -> u64 {
            self.value.into_inner()
        }
    }

    impl<A> core::ops::Deref for Raced<A> {
        type Target = A;

        fn deref(&self) -> &A {
            self.accesses.notify_one();
            &self.value
        }
    }
}

/// Moves `value` into its own allocation, which [`unbox`] frees. A refusal of the allocator gives
/// `AllocError`.
#[cfg(not(all(test, loom)))]
pub(crate) fn try_box<T>(value: T) -> Result<NonNull<T>, AllocError> {
    crate::memory::try_box(value).map(Box::into_non_null)
}

/// Moves the value out of the allocation of [`try_box`], and frees the allocation.
///
/// # Safety
///
/// `value` comes from `try_box`, and the caller has the only access to it, for the last time.
#[cfg(not(all(test, loom)))]
#[expect(unsafe_code, reason = "the caller owns the allocation of `try_box`")]
pub(crate) unsafe fn unbox<T>(value: NonNull<T>) -> T {
    // SAFETY: `try_box` made the allocation from a `Box`, and the caller owns it.
    *unsafe { Box::from_non_null(value) }
}

/// See the native form. Loom tracks the allocation: a model fails when nothing frees it, or when two
/// uses free it.
#[cfg(all(test, loom))]
#[expect(unsafe_code, reason = "loom tracks only the allocations of its own calls")]
pub(crate) fn try_box<T>(value: T) -> Result<NonNull<T>, AllocError> {
    // SAFETY: the values of this crate have a size.
    let memory = unsafe { loom::alloc::alloc(Layout::new::<T>()) };
    let memory = NonNull::new(memory.cast::<T>()).ok_or(AllocError)?;
    // SAFETY: the new allocation has the layout of `T`.
    unsafe { memory.write(value) };
    Ok(memory)
}

/// See the native form.
#[cfg(all(test, loom))]
#[expect(unsafe_code, reason = "the caller owns the allocation of `try_box`")]
pub(crate) unsafe fn unbox<T>(value: NonNull<T>) -> T {
    // SAFETY: the caller owns the allocation of `try_box`, which holds a value.
    let moved = unsafe { value.read() };
    // SAFETY: as above, and no value is left in the allocation. The bytes name no object of loom, so
    // a model panics when it uses the allocation later.
    unsafe {
        value.write_bytes(u8::MAX, 1);
        loom::alloc::dealloc(value.as_ptr().cast(), Layout::new::<T>());
    }
    moved
}

/// Loads `word` for an exchange that follows.
///
/// AArch64 first asks for the cache line for a write. A load alone gives a shared copy, and the exchange then
/// asks for the line again. When another thread changes the word in between, the exchange fails. The baseline
/// of x86-64 has no such hint.
#[inline]
#[cfg_attr(
    all(target_arch = "aarch64", not(any(all(test, loom), miri))),
    expect(unsafe_code, reason = "a prefetch is only a hint")
)]
pub(crate) fn load_to_exchange(word: &atomic::AtomicU64) -> u64 {
    #[cfg(all(target_arch = "aarch64", not(any(all(test, loom), miri))))]
    // SAFETY: the instruction changes no memory, no register and no flag, and it cannot fault.
    unsafe {
        core::arch::asm!("prfm pstl1keep, [{}]", in(reg) word.as_ptr(), options(nostack, preserves_flags));
    }
    // Ordering: `Relaxed`: the exchange checks the value.
    word.load(atomic::Ordering::Relaxed)
}

/// The longest spin of [`back_off`]: 5 us on AArch64, where a hint takes 10 ns. On x86-64 a hint takes 9 to
/// 45 ns, so the spin takes 0.6 to 3 us.
const HINTS_MAX: u32 = if cfg!(target_arch = "x86_64") { 64 } else { 512 };

/// Spins after try `round` of an exchange that failed, because another thread changed the word.
///
/// A retry at once only takes the cache line from the threads that make progress. The first spin is one
/// hint, for two threads that collide one time. Each later one is eight times as long, up to
/// `HINTS_MAX`, so the threads of a storm take turns of many exchanges.
#[cold]
pub(crate) fn back_off(round: u32) {
    // Loom runs the retry at once too.
    if cfg!(not(all(test, loom))) {
        for _ in 0..8_u32.saturating_pow(round).min(HINTS_MAX) {
            core::hint::spin_loop();
        }
    }
}

/// Waits for a holder of a lock that takes a few instructions, in turn `round` of the loop that waits.
///
/// After some turns, the system probably stopped the thread of the holder. A sleep then gives that
/// thread a core, also when the thread that waits has a higher priority. A build without `std` only
/// spins.
#[cold]
pub fn pause(round: u32) {
    cfg_select! {
        all(test, loom) => {
            let _ = round;
            loom::hint::spin_loop();
        }
        feature = "std" => {
            // Each look takes the cache line from the holder. But a sleep stops the other tasks of a worker too, so a task
            // that works for longer with a value looks more often. With 5 looks, 8 such receivers took 1.25 times the time.
            let (looks, spin) = match crate::coop::pace() {
                crate::coop::Pace::Looks { .. } | crate::coop::Pace::Long { .. } => (10, round.min(2)),
                _ => (5, round),
            };
            if round < looks {
                back_off(spin);
            } else {
                std::thread::sleep(core::time::Duration::from_micros(50));
            }
        }
        _ => back_off(round),
    }
}

/// The identity of the current thread: not zero, and no two live threads have the same one. A
/// thread that starts after another thread ended can have the identity of that thread.
///
/// On Linux and Android on AArch64 and x86_64, it is the thread pointer, one read of a register. Elsewhere it
/// is the address of a value of the thread, which can be a call.
#[cfg(any(feature = "std", all(test, loom)))]
pub(crate) fn thread() -> usize {
    cfg_select! {
        all(test, loom) => {
            loom::thread_local! {
                static THREAD: u8 = 0;
            }
            THREAD.with(|thread| core::ptr::from_ref(thread).addr())
        }
        all(
            any(target_os = "linux", target_os = "android"),
            any(target_arch = "aarch64", target_arch = "x86_64")
        ) => thread_pointer(),
        _ => {
            std::thread_local! {
                static THREAD: u8 = const { 0 };
            }
            THREAD.with(|thread| core::ptr::from_ref(thread).addr())
        }
    }
}

/// The thread pointer of the current thread: the address of its thread control block, which the
/// C library of Linux and Bionic of Android keep in `TPIDR_EL0` on AArch64 and at `fs:0` on x86_64.
#[cfg(all(
    feature = "std",
    not(all(test, loom)),
    any(target_os = "linux", target_os = "android"),
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[expect(unsafe_code, reason = "the read of the thread pointer has no effect")]
fn thread_pointer() -> usize {
    let pointer: usize;
    // SAFETY: the instruction reads the thread pointer, which each thread of the kernel has, and changes
    // no memory, no stack, and no flag.
    unsafe {
        cfg_select! {
            target_arch = "aarch64" => {
                core::arch::asm!("mrs {}, tpidr_el0", out(reg) pointer, options(pure, nomem, nostack, preserves_flags));
            }
            _ => {
                core::arch::asm!("mov {}, qword ptr fs:[0]", out(reg) pointer, options(pure, readonly, nostack, preserves_flags));
            }
        }
    }
    pointer
}
