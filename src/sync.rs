//! The memory-model substitution point. Each atomic, reference count, shared cell, lock, spin
//! hint, thread park, and thread-local value of this crate comes from this module, so one
//! algorithm runs in each form. Two exceptions are hardware atomics in each form: the words of an
//! io_uring ring, which the kernel also reads and writes, and the statics of the signal handler
//! (`driver::signal`), which a signal changes between any two instructions. The verification form cannot deliver a signal, and its
//! atomics cannot be `const` in a static. The registrations of that handler share one
//! `std::sync::Mutex`, which the handler never takes. The value of a once-cell is in a
//! `std::sync::OnceLock`, and its event orders each write of it.
//!
//! - Native: the `core` atomics, the `Arc` of `rstypes`, a `core::cell::UnsafeCell`, `core::hint`, the
//!   lock of this module, and, with the `std` feature, `std::thread` for parking.
//! - Without `std`: the same items with no thread. Thus a wait in this build is asynchronous. A thread
//!   that waits for the lock then only spins, so this build is for targets on which nothing preempts
//!   the holder, such as single-threaded WebAssembly. On a target with one thread, such as
//!   `wasm32v1-none`, the atomic operations compile to plain memory operations, and nothing spins.
//! - Verification: with `--cfg loom`, the unit tests use the loom model of each item. Loom runs
//!   each test in many thread orders, gives some loads an older value that the memory model
//!   permits, and finds data races on the cells. Its spin hint lets another thread run.
//!   `cargo xtask explore` runs these tests.

use core::task::Poll;
#[cfg(feature = "std")]
use core::task::Waker;
#[cfg(feature = "std")]
use core::time::Duration;

#[cfg(all(test, loom, feature = "std"))]
pub(crate) use loom::thread;
#[cfg(all(test, loom))]
pub(crate) use loom::{cell::UnsafeCell, hint, sync::Arc};
#[cfg(all(not(all(test, loom)), feature = "std"))]
pub(crate) use std::thread;
#[cfg(not(all(test, loom)))]
pub(crate) use {
    core::hint,
    core::sync::atomic,
    native::{Guard, Mutex, UnsafeCell},
    rstypes::{memory::Arc, pause},
};

#[cfg(all(test, loom, feature = "driver"))]
pub(crate) use loom::cell::MutPtr;
#[cfg(all(not(all(test, loom)), feature = "driver"))]
pub(crate) use native::MutPtr;

/// The atomics of loom, each with a condition variable that every access notifies first, so that loom sees
/// each race. The `sync` module of `rstypes` gives the reason.
#[cfg(all(test, loom))]
pub(crate) mod atomic {
    pub(crate) use loom::sync::atomic::{Ordering, fence};
    use loom::sync::{Condvar, atomic};

    pub(crate) type AtomicBool = Raced<atomic::AtomicBool>;
    pub(crate) type AtomicU8 = Raced<atomic::AtomicU8>;
    pub(crate) type AtomicU16 = Raced<atomic::AtomicU16>;
    pub(crate) type AtomicU32 = Raced<atomic::AtomicU32>;
    pub(crate) type AtomicU64 = Raced<atomic::AtomicU64>;
    pub(crate) type AtomicUsize = Raced<atomic::AtomicUsize>;
    pub(crate) type AtomicI32 = Raced<atomic::AtomicI32>;
    pub(crate) type AtomicPtr<T> = Raced<atomic::AtomicPtr<T>>;

    #[derive(Debug)]
    pub(crate) struct Raced<A> {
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

    impl<A: Default> Default for Raced<A> {
        fn default() -> Self {
            Self::new(A::default())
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

/// The waker of the current thread: a wake unparks it. Each thread makes it one time. `None` when the allocator
/// refuses it.
#[cfg(feature = "std")]
pub(crate) fn thread_waker() -> Option<Waker> {
    struct Unpark(thread::Thread);

    impl crate::memory::Wake for Unpark {
        fn wake(&self) {
            unpark(&self.0);
        }
    }

    let new = || {
        let waker = crate::memory::Arc::try_new(Unpark(thread::current()));
        waker.map(Waker::from).ok()
    };
    cfg_select! {
        all(test, loom) => new(),
        _ => {
            std::thread_local! {
                static WAKER: core::cell::Cell<Option<Waker>> = const { core::cell::Cell::new(None) };
            }
            let kept = WAKER.try_with(|kept| {
                let waker = kept.take().or_else(new);
                kept.set(waker.clone());
                waker
            });
            // The destructor of another thread-local value can wait after the end of this one.
            kept.unwrap_or_else(|_| new())
        }
    }
}

/// Parks this thread until a wake of its `waker`. With no waker, no wake comes, so the park is short.
#[cfg(feature = "std")]
pub(crate) fn park_for(waker: Option<&Waker>) {
    park(waker.is_none().then_some(Duration::from_millis(1)));
}

/// How long a wait looks before it parks, in microseconds: about the time of a park and its wake. So a short wait makes
/// no call of the system.
pub(crate) const PARK_US: u64 = 5;

/// Runs `look` until it is ready, for about `MICROS` microseconds at most. It looks one time in a model and with no
/// `std`, which have no clock, and in a replay, where no other thread runs.
pub(crate) fn spin<const MICROS: u64, R>(mut look: impl FnMut() -> Poll<R>) -> Poll<R> {
    #[cfg(all(feature = "std", not(all(test, loom))))]
    if !replaying() {
        /// 80 to 360 ns. More looks take the cache lines from the thread that the wait is for, and fewer looks
        /// see its change later.
        const HINTS: u32 = 8;
        let mut start = None;
        loop {
            let result = look();
            if result.is_ready()
                || start.get_or_insert_with(std::time::Instant::now).elapsed() > Duration::from_micros(MICROS)
            {
                return result;
            }
            for _ in 0..HINTS {
                hint::spin_loop();
            }
        }
    }
    look()
}

/// Parks this thread until an [`unpark`], or for `timeout` at most. A model has no timed park.
#[cfg(feature = "std")]
pub(crate) fn park(timeout: Option<Duration>) {
    #[cfg(replay_io)]
    if crate::replay::park(timeout) {
        return;
    }
    match timeout {
        #[cfg(not(all(test, loom)))]
        Some(timeout) => thread::park_timeout(timeout),
        _ => thread::park(),
    }
}

/// Ends the [`park`] of `thread`, or its next one.
#[cfg(feature = "std")]
pub(crate) fn unpark(thread: &thread::Thread) {
    #[cfg(replay_io)]
    if crate::replay::unpark(thread) {
        return;
    }
    thread.unpark();
}

/// Starts a thread, which is a part of the replay of this one.
#[cfg(feature = "std")]
pub(crate) fn spawn<T: Send + 'static>(
    builder: thread::Builder,
    body: impl FnOnce() -> T + Send + 'static,
) -> std::io::Result<thread::JoinHandle<T>> {
    cfg_select! {
        replay_io => crate::replay::spawn(builder, body),
        _ => builder.spawn(body),
    }
}

/// Waits for the end of `thread`.
#[cfg(feature = "std")]
pub(crate) fn join<T>(thread: thread::JoinHandle<T>) -> std::thread::Result<T> {
    #[cfg(replay_io)]
    crate::replay::ended(thread.thread());
    thread.join()
}

/// Waits for the value of `cell`.
#[cfg(local_io)]
pub(crate) fn wait<T>(cell: &std::sync::OnceLock<T>) -> &T {
    #[cfg(replay_io)]
    crate::replay::until(|| cell.get().is_some());
    cell.wait()
}

cfg_select! {
    replay_io => {
        /// Whether this thread is a part of a replay.
        #[inline]
        pub(crate) fn replaying() -> bool {
            crate::replay::now().is_some()
        }
    }
    _ => {
        /// See the form of a replay.
        #[cfg(feature = "std")]
        pub(crate) const fn replaying() -> bool {
            false
        }
    }
}

/// `thread_local!` for values with a constant start. The native form reads each value with no check
/// of its state. The loom form of `thread_local!` takes no `const` block.
#[cfg(feature = "local")]
macro_rules! const_local {
    ($($(#[$attribute:meta])* static $name:ident: $type:ty = $start:expr;)+) => {
        #[cfg(not(all(test, loom)))]
        std::thread_local! { $($(#[$attribute])* static $name: $type = const { $start };)+ }
        #[cfg(all(test, loom))]
        loom::thread_local! { $($(#[$attribute])* static $name: $type = $start;)+ }
    };
}
#[cfg(feature = "local")]
pub(crate) use const_local;

/// Makes a function `const`, but not in the form of loom, whose lock has no `const` start.
macro_rules! const_fn {
    ($(#[$attribute:meta])* $visibility:vis fn $($rest:tt)*) => {
        #[cfg(not(all(test, loom)))]
        $(#[$attribute])* $visibility const fn $($rest)*
        #[cfg(all(test, loom))]
        $(#[$attribute])* $visibility fn $($rest)*
    };
}
pub(crate) use const_fn;

/// `Arc::try_new` in each form. The loom `Arc` has no fallible form, so its allocation never fails.
#[cfg(not(all(test, loom)))]
pub(crate) fn try_arc<T>(value: T) -> Result<Arc<T>, core::alloc::AllocError> {
    Arc::try_new(value)
}

/// See the native form.
#[cfg(all(test, loom))]
pub(crate) fn try_arc<T>(value: T) -> Result<Arc<T>, core::alloc::AllocError> {
    Ok(Arc::new(value))
}

/// The size of the allocation of a native `Arc<T>`, or of an `Rc<T>`. A charge of a shared state counts it.
pub(crate) const fn arc_size<T>() -> usize {
    rstypes::memory::Arc::<T>::LAYOUT.size()
}

#[cfg(not(all(test, loom)))]
mod native {
    use core::sync::atomic::{AtomicBool, Ordering};

    /// `core::cell::UnsafeCell` with the access API of the loom form. Each access is a closure or a
    /// guard, so the loom form knows when the access starts and ends.
    pub(crate) struct UnsafeCell<T: ?Sized>(core::cell::UnsafeCell<T>);

    impl<T: ?Sized> UnsafeCell<T> {
        pub(crate) fn new(value: T) -> Self
        where
            T: Sized,
        {
            Self(core::cell::UnsafeCell::new(value))
        }

        /// Calls `f` with a pointer to the value, for shared access while `f` runs.
        pub(crate) fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
            f(self.0.get())
        }

        /// Calls `f` with a pointer to the value, for exclusive access while `f` runs.
        pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
            f(self.0.get())
        }

        /// A pointer to the value, for exclusive access until the pointer drops.
        #[cfg(feature = "driver")]
        #[expect(clippy::missing_const_for_fn, reason = "the loom form is not `const`")]
        pub(crate) fn get_mut(&self) -> MutPtr<T> {
            MutPtr(self.0.get())
        }
    }

    /// The pointer of [`UnsafeCell::get_mut`].
    #[cfg(feature = "driver")]
    pub(crate) struct MutPtr<T: ?Sized>(*mut T);

    #[cfg(feature = "driver")]
    impl<T: ?Sized> MutPtr<T> {
        /// The value.
        ///
        /// # Safety
        ///
        /// No other access to the value runs while the reference lives, and the cell outlives it.
        #[expect(
            unsafe_code,
            clippy::mut_from_ref,
            reason = "the form of loom, which stands for a raw pointer"
        )]
        pub(crate) const unsafe fn deref(&self) -> &mut T {
            // SAFETY: the caller's contract.
            unsafe { &mut *self.0 }
        }
    }

    /// A lock for short changes of shared state. Its users hold it for a few instructions, and run no
    /// waker, no drop of a permit, and no other foreign code under it.
    ///
    /// One exchange takes it and one store frees it. A thread that finds it taken looks again after a
    /// longer and longer spin, and then sleeps for a short time between two looks
    /// ([`rstypes::pause`]). So a holder that the system stopped gets a core, and no thread needs a call
    /// of the system to free the lock.
    #[derive(Debug)]
    pub(crate) struct Mutex<T> {
        taken: AtomicBool,
        value: core::cell::UnsafeCell<T>,
    }

    impl<T> Mutex<T> {
        pub(crate) const fn new(value: T) -> Self {
            Self {
                taken: AtomicBool::new(false),
                value: core::cell::UnsafeCell::new(value),
            }
        }

        #[inline]
        pub(crate) fn lock(&self) -> Guard<'_, T> {
            let mut round = 0;
            // Ordering: `Acquire` reads the `Release` of the last holder, so its changes happen before
            // each access of this one.
            while self.taken.swap(true, Ordering::Acquire) {
                // Look with loads, which leave the cache line with the holder.
                while {
                    rstypes::pause(round);
                    round += 1;
                    self.taken.load(Ordering::Relaxed)
                } {}
            }
            Guard(self)
        }
    }

    #[expect(unsafe_code, reason = "the lock gives the value to one holder at a time")]
    // SAFETY: the lock moves the value between threads, so `T` is `Send`, and only its holder gets
    // access to it.
    unsafe impl<T: Send> Sync for Mutex<T> {}

    /// The holder of a [`Mutex`]. Its drop frees the lock.
    pub(crate) struct Guard<'a, T>(&'a Mutex<T>);

    impl<T> core::ops::Deref for Guard<'_, T> {
        type Target = T;

        #[expect(unsafe_code, reason = "the guard holds the lock")]
        #[inline]
        fn deref(&self) -> &T {
            // SAFETY: the guard holds the lock, so no other access to the value runs.
            unsafe { &*self.0.value.get() }
        }
    }

    impl<T> core::ops::DerefMut for Guard<'_, T> {
        #[expect(unsafe_code, reason = "the guard holds the lock")]
        #[inline]
        fn deref_mut(&mut self) -> &mut T {
            // SAFETY: the guard holds the lock, and the `&mut` guard gives the only access.
            unsafe { &mut *self.0.value.get() }
        }
    }

    impl<T> Drop for Guard<'_, T> {
        #[inline]
        fn drop(&mut self) {
            // Ordering: `Release` gives the changes of this holder to the next one.
            self.0.taken.store(false, Ordering::Release);
        }
    }
}

/// Lets the other threads run, in place of each spin and each sleep.
#[cfg(all(test, loom))]
pub(crate) fn pause(_round: u32) {
    hint::spin_loop();
}

/// The lock of [`native`], with the lock of loom.
#[cfg(all(test, loom))]
#[derive(Debug)]
pub(crate) struct Mutex<T>(loom::sync::Mutex<T>);

#[cfg(all(test, loom))]
pub(crate) type Guard<'a, T> = loom::sync::MutexGuard<'a, T>;

#[cfg(all(test, loom))]
impl<T> Mutex<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(loom::sync::Mutex::new(value))
    }

    pub(crate) fn lock(&self) -> Guard<'_, T> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}
