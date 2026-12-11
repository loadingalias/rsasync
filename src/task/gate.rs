//! The use of a value by its owner thread, and its harvest by another thread while the owner does
//! not use it: the driver of a movable worker, which a parked worker turns while that worker runs
//! a long poll (R537).
//!
//! The owner pays no read-modify-write and no fence of the CPU for a use on Linux. Only the owner
//! writes the use word: it stores an odd word, makes a light barrier, and loads the claim. A
//! harvester takes the claim, makes a heavy barrier, and loads the word. The heavy barrier is
//! `membarrier` with `MEMBARRIER_CMD_PRIVATE_EXPEDITED`: each thread of the process that runs
//! makes a full barrier of its CPU, and a thread that does not run made one at its last switch.
//! So the two barriers order the two stores before the two loads, as two full barriers do: the
//! harvester sees the odd word, or the owner sees the claim. An owner that sees the claim waits
//! until the harvest ends. On macOS, which has no such call, each side makes a `SeqCst` fence.
//!
//! The release of the claim and the store of the even word at the end of a use publish the
//! changes of the value to the next holder, which loads them with `Acquire`.

use core::mem::DropGuard;
use core::sync::atomic::Ordering;

use crate::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64};
use crate::sync::hint;

/// A value of one owner thread, which another thread can harvest.
pub(super) struct Gate<T> {
    /// Odd while the owner uses the value. The count of its uses, two for each one. Only the
    /// owner writes it.
    word: AtomicU64,
    /// A harvester holds the value.
    claim: AtomicBool,
    /// The value, or null when the owner did not publish it or ended it.
    value: AtomicPtr<T>,
}

impl<T> Gate<T> {
    pub(super) fn new() -> Self {
        Self {
            word: AtomicU64::new(0),
            claim: AtomicBool::new(false),
            value: AtomicPtr::new(core::ptr::null_mut()),
        }
    }

    /// The owner gives the harvests `value`, which stays valid until it publishes null. Before the
    /// end of the value, it publishes null and then makes one use, which waits for a harvest that
    /// runs.
    pub(super) fn publish(&self, value: *mut T) {
        // Ordering: `Release`: a harvester that loads the pointer reads the value that it names.
        self.value.store(value, Ordering::Release);
    }

    /// The owner starts a use: no harvest holds the value until [`Gate::leave`]. Gives the word
    /// of the use.
    #[inline(always)]
    pub(super) fn enter(&self) -> u64 {
        // Ordering: `Relaxed`: only this thread writes the word, and the barrier orders the store.
        let word = self.word.load(Ordering::Relaxed) | 1;
        self.word.store(word, Ordering::Relaxed);
        light_barrier();
        // Ordering: `Acquire` reads the changes of the harvest that released the claim. A harvest
        // turns the value once, so this wait is that bounded turn.
        while self.claim.load(Ordering::Acquire) {
            hint::spin_loop();
        }
        word
    }

    /// The owner ends the use of `word`.
    #[inline(always)]
    pub(super) fn leave(&self, word: u64) {
        // Ordering: `Release` publishes the changes of the use to the next harvest.
        self.word.store(word.wrapping_add(1), Ordering::Release);
    }

    /// The word of the uses, for a look that tells whether the owner used the value since the
    /// last look: odd while it uses the value.
    pub(super) fn word(&self) -> u64 {
        // Ordering: `Relaxed`: a hint. The harvest checks the word again after its barrier.
        self.word.load(Ordering::Relaxed)
    }

    /// Another thread runs `f` on the value, if the owner published it, does not use it, and no
    /// other harvest holds it. Gives `None` and changes nothing otherwise.
    pub(super) fn harvest<R>(&self, f: impl FnOnce(&mut T) -> R) -> Option<R> {
        // Ordering: `Acquire` reads the changes of the last harvest. The barrier below orders the
        // claim before the load of the word.
        if self.claim.swap(true, Ordering::Acquire) {
            return None;
        }
        // Ordering: `Release` publishes the changes of `f` to the next use of the owner. The claim
        // ends also when `f` panics, so no owner waits for a harvest that ended.
        let _release = DropGuard::new(&self.claim, |claim| claim.store(false, Ordering::Release));
        // A barrier that does not run orders nothing, so no harvest runs then.
        let ordered = heavy_barrier();
        // Ordering: `Acquire` reads the changes of the last use, which the even word released.
        let word = self.word.load(Ordering::Acquire);
        let value = self.value.load(Ordering::Acquire);
        (ordered && word & 1 == 0 && !value.is_null()).then(|| {
            #[expect(unsafe_code, reason = "the claim excludes each use of the owner")]
            // SAFETY: the owner published the value, and it stays valid until the owner publishes
            // null and makes a use, which waits for this claim. The owner saw no claim and used
            // the value before the barrier, or it sees the claim and waits: so this thread is the
            // one accessor of the value until it releases the claim.
            f(unsafe { &mut *value })
        })
    }
}

/// The barrier of the owner: on Linux, the heavy barrier of the harvester makes the full barrier.
#[inline(always)]
fn light_barrier() {
    cfg_select! {
        all(target_os = "linux", not(all(test, loom))) => core::sync::atomic::compiler_fence(Ordering::SeqCst),
        _ => crate::sync::atomic::fence(Ordering::SeqCst),
    }
}

/// Makes the slow, one-time part of the heavy barrier, before a harvest needs it: on Linux, the
/// registration of the process for `membarrier`.
pub(super) fn prepare() {
    #[cfg(all(target_os = "linux", not(all(test, loom))))]
    let _registered = membarrier::register();
}

/// The barrier of the harvester. Gives `false` when it did not run.
fn heavy_barrier() -> bool {
    cfg_select! {
        all(target_os = "linux", not(all(test, loom))) => membarrier::expedited(),
        _ => {
            crate::sync::atomic::fence(Ordering::SeqCst);
            true
        }
    }
}

/// The heavy barrier of Linux, from `include/uapi/linux/membarrier.h` of Linux 7.0.
#[cfg(all(target_os = "linux", not(all(test, loom))))]
mod membarrier {
    use core::ffi::{c_int, c_long, c_uint};
    use std::sync::OnceLock;

    /// `__NR_membarrier`.
    const SYS_MEMBARRIER: c_long = cfg_select! {
        target_arch = "x86_64" => 324,
        _ => 283,
    };
    /// `MEMBARRIER_CMD_PRIVATE_EXPEDITED`.
    const PRIVATE_EXPEDITED: c_int = 1 << 3;
    /// `MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED`.
    const REGISTER_PRIVATE_EXPEDITED: c_int = 1 << 4;

    #[expect(unsafe_code, reason = "the C library of each Linux target gives this function")]
    unsafe extern "C" {
        /// `long syscall(long number, ...)`. It returns -1 and sets `errno` on failure.
        fn syscall(number: c_long, ...) -> c_long;
    }

    #[expect(unsafe_code, reason = "the call takes three integers and no pointer")]
    fn call(command: c_int) -> bool {
        let flags: c_uint = 0;
        // SAFETY: `membarrier(int cmd, unsigned int flags, int cpu_id)` reads no memory of the
        // caller.
        unsafe { syscall(SYS_MEMBARRIER, command, flags, 0) == 0 }
    }

    /// Registers the process for the barrier, one time. Gives `false` when the kernel refused the
    /// registration, for example a kernel before Linux 4.14, or a filter of system calls. For a
    /// process with more than one thread, the kernel waits for a grace period of RCU, several
    /// milliseconds, so the pool makes it at its creation, and no harvest does ([`super::prepare`]).
    pub(super) fn register() -> bool {
        static REGISTERED: OnceLock<bool> = OnceLock::new();
        *REGISTERED.get_or_init(|| call(REGISTER_PRIVATE_EXPEDITED))
    }

    /// The barrier on each CPU that runs a thread of the process.
    pub(super) fn expedited() -> bool {
        register() && call(PRIVATE_EXPEDITED)
    }
}

#[cfg(all(test, loom))]
mod explore;
