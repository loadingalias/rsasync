//! The memory-model substitution point. Each atomic, reference count, shared cell, lock, spin
//! hint, thread park, and thread-local value of this crate comes from this module, so one
//! algorithm runs in each form. Two exceptions are hardware atomics in each form: the words of an
//! io_uring ring, which the kernel also reads and writes, and the statics of the signal handler
//! (`driver::signal`), which a signal changes between any two instructions. The verification form cannot deliver a signal, and its
//! atomics cannot be `const` in a static. The registrations of that handler share one
//! `std::sync::Mutex`, which the handler never takes. The value of a once-cell is in a
//! `std::sync::OnceLock`, and its event orders each write of it.
//!
//! - Native: the `core` atomics, `alloc::sync::Arc`, a `core::cell::UnsafeCell`, `core::hint`, the
//!   lock of this module, and, with the `std` feature, `std::thread` for parking.
//! - Without `std`: the same items with no thread. Thus a wait in this build is asynchronous. A thread
//!   that waits for the lock then only spins, so this build is for targets on which nothing preempts
//!   the holder, such as single-threaded WebAssembly. On a target with one thread, such as
//!   `wasm32v1-none`, the atomic operations compile to plain memory operations, and nothing spins.
//! - Verification: with `--cfg loom`, the unit tests use the loom model of each item. Loom runs
//!   each test in many thread orders, gives some loads an older value that the memory model
//!   permits, and finds data races on the cells. Its spin hint lets another thread run.
//!   `cargo xtask explore` runs these tests.

#[cfg(feature = "std")]
use core::task::Poll;
#[cfg(feature = "std")]
use core::time::Duration;
#[cfg(feature = "std")]
use std::time::Instant;

#[cfg(all(test, loom, feature = "std"))]
pub(crate) use loom::thread;
#[cfg(all(test, loom))]
pub(crate) use loom::{cell::UnsafeCell, hint, sync::Arc};
#[cfg(all(not(all(test, loom)), feature = "std"))]
pub(crate) use std::thread;
#[cfg(not(all(test, loom)))]
pub(crate) use {
    alloc::sync::Arc,
    core::hint,
    core::sync::atomic,
    native::{Guard, Mutex, UnsafeCell},
    rstypes::pause,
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

    impl<A> core::ops::Deref for Raced<A> {
        type Target = A;

        fn deref(&self) -> &A {
            self.accesses.notify_one();
            &self.value
        }
    }
}

/// The waker of the current thread: a wake unparks it. It is the handle of the thread, so it allocates
/// nothing.
#[cfg(all(not(all(test, loom)), feature = "std"))]
#[expect(
    unsafe_code,
    reason = "the data of each waker is a handle of the thread, which it owns"
)]
pub(crate) fn thread_waker() -> core::task::Waker {
    use core::mem::ManuallyDrop;
    use core::task::{RawWaker, RawWakerVTable, Waker};
    use thread::Thread;

    /// The handle of the waker with `data`, which only the end of the waker drops.
    fn handle(data: *const ()) -> ManuallyDrop<Thread> {
        // SAFETY: only the table calls this, with the data of a waker, which is from `into_raw`.
        ManuallyDrop::new(unsafe { Thread::from_raw(data) })
    }

    static VTABLE: RawWakerVTable = RawWakerVTable::new(
        |data| RawWaker::new(Thread::clone(&handle(data)).into_raw(), &VTABLE),
        |data| unpark(&ManuallyDrop::into_inner(handle(data))),
        |data| unpark(&handle(data)),
        |data| drop(ManuallyDrop::into_inner(handle(data))),
    );
    // SAFETY: each function of the table is safe on each thread, and each waker drops its handle once.
    unsafe { Waker::new(thread::current().into_raw(), &VTABLE) }
}

/// Runs `look` until it is ready, for at most about the time that a park and its wake take. So a short
/// wait makes no call of the system. It looks one time in a model, which has no clock, and in a replay, where
/// no other thread runs.
#[cfg(feature = "std")]
pub(crate) fn spin<R>(mut look: impl FnMut() -> Poll<R>) -> Poll<R> {
    const LONGEST: Duration = Duration::from_micros(5);
    /// 80 to 360 ns. More looks take the cache lines from the thread that the wait is for, and fewer looks
    /// see its change later (R806).
    const HINTS: u32 = 8;
    let once = cfg!(all(test, loom)) || replaying();
    let mut start = None;
    loop {
        let result = look();
        if result.is_ready() || once || start.get_or_insert_with(Instant::now).elapsed() > LONGEST {
            return result;
        }
        for _ in 0..HINTS {
            hint::spin_loop();
        }
    }
}

/// See the native form. The handle of a loom thread has no raw form.
#[cfg(all(test, loom, feature = "std"))]
pub(crate) fn thread_waker() -> core::task::Waker {
    struct Unpark(thread::Thread);

    impl alloc::task::Wake for Unpark {
        fn wake(self: alloc::sync::Arc<Self>) {
            unpark(&self.0);
        }
    }

    alloc::sync::Arc::new(Unpark(thread::current())).into()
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

/// The size of the allocation of a native `Arc<T>`, or of an `Rc<T>`: its two counts, and then `T`
/// at its alignment. A charge of a shared state counts it. A layout too large for an allocation gives
/// `usize::MAX`, so the charge is too large for each budget.
pub(crate) const fn arc_size<T>() -> usize {
    match core::alloc::Layout::new::<[usize; 2]>().extend(core::alloc::Layout::new::<T>()) {
        Ok((inner, _)) => inner.pad_to_align().size(),
        Err(_) => usize::MAX,
    }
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
