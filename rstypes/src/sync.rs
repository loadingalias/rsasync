//! The memory-model substitution point. Each atomic and reference count of this crate comes from
//! this module, so one algorithm runs in each form. The exceptions are the two
//! `Arc`s of a trait object, which the loom `Arc` cannot hold: the owner of `Lease::from_owner`,
//! and the release listener of a `Budget`.
//!
//! - Native, with or without `std`: the `core` atomics, `alloc::sync::Arc`, and a
//!   `core::cell::UnsafeCell` with the access API of loom. On a target with
//!   one thread, such as `wasm32v1-none`, the atomic operations compile to plain memory operations.
//! - Verification: with `--cfg loom`, the unit tests use the loom model of each item. Loom runs
//!   each test in many thread orders, and gives some loads an older value that the memory model
//!   permits. `cargo xtask explore` runs these tests.

#[cfg(all(test, loom))]
pub(crate) use loom::{
    cell::UnsafeCell,
    sync::{Arc, atomic},
};
#[cfg(not(all(test, loom)))]
pub(crate) use {alloc::sync::Arc, core::sync::atomic, native::UnsafeCell};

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

/// `Arc::try_new` in each form: a refusal of the allocator gives `AllocError`. The loom `Arc` has no
/// fallible form, so its allocation never fails.
#[cfg(not(all(test, loom)))]
pub(crate) fn try_arc<T>(value: T) -> Result<Arc<T>, core::alloc::AllocError> {
    Arc::try_new(value)
}

/// See the native form.
#[cfg(all(test, loom))]
pub(crate) fn try_arc<T>(value: T) -> Result<Arc<T>, core::alloc::AllocError> {
    Ok(Arc::new(value))
}

/// The layout of the allocation of a native `Arc<T>`: its two counts, and then `T` at its
/// alignment. Evaluate it in a `const` block: a `T` too large for an allocation then fails the
/// build.
#[expect(
    clippy::panic,
    reason = "each caller evaluates it in a `const` block, so a panic is a build error, never a run-time one"
)]
pub(crate) const fn arc_layout<T>() -> core::alloc::Layout {
    match core::alloc::Layout::new::<[usize; 2]>().extend(core::alloc::Layout::new::<T>()) {
        Ok((inner, _)) => inner.pad_to_align(),
        Err(_) => panic!("the type is too large for the allocation of an `Arc`"),
    }
}

/// The size of the allocation of a native `Arc<T>`: its two counts, and then `T` at its
/// alignment. A charge of a shared state counts it. A layout too large for an allocation gives
/// `usize::MAX`, so the charge is too large for each budget.
pub(crate) const fn arc_size<T>() -> usize {
    match core::alloc::Layout::new::<[usize; 2]>().extend(core::alloc::Layout::new::<T>()) {
        Ok((inner, _)) => inner.pad_to_align().size(),
        Err(_) => usize::MAX,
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
