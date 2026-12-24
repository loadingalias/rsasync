# Unstable features

rsasync and `rstypes` build with a dated nightly Rust toolchain, which `rust-toolchain.toml` pins.
This page lists each unstable Rust feature that their public API, a default feature, or an
example of the workspace uses, and the reason for it.

## Rule

A change that enables an unstable feature adds its entry to this list in the same change. The
entry gives the feature name, the crate, the public item or default feature that uses it, and the
reason. A change that removes the last use of a feature removes its entry.

## Features in use

| Feature | Crate | Uses | Reason |
| --- | --- | --- | --- |
| `allocator_ext` | `rstypes`, `rsasync` | `Arc::try_new`, `Arc::try_new_uninit`, `Box::try_new`, and `Box::try_new_uninit`, in `Pool::new`, `Pool::new_in`, `Budget::try_new`, the channel constructors, `LocalOwner::new`, each spawn, and the blocking service (default features) | A refusal of the allocator returns a typed refusal: `Allocation`. A spawn and a submission give their future, factory, or job back. Stable Rust has no fallible constructor of an `Arc` or a `Box`, so each of these calls would abort the process |
| `hint_prefetch` | `rstypes` on AArch64 | Each charge and each release of a `Budget` | `prefetch_write` asks for the cache line for a write, so the load and the exchange take the line one time. The stable form is inline assembly, which is unsafe |
| `thread_raw` | `rsasync` with `std` | The blocking endpoints of each channel, and the join of a task that blocks (default features) | `Thread::into_raw` and `Thread::from_raw` make a waker from the handle of a thread, with no allocation. The stable form needs one `Arc` for each wait |
| `linux_pidfd` | `rsasync` on Linux | Child spawn and adoption in the driver | `ChildExt::into_pidfd` takes the existing process descriptor without a second open. This works even at the open file limit. |
| `future_join` | the `standard_futures` and `process_supervision` examples | `core::future::join!` in the task of each example | The examples show that a standard combinator runs on the runtime, and the standard library gives `join!` only on nightly |
| `windows_process_extensions_async_pipes` | `rsasync` on Windows | `Driver::spawn` and `local::Child::spawn` (default features) | The parent end of each piped standard stream must be open for overlapped I/O, so that a receive or a send waits on the port with no thread. The standard library makes such ends today, and its documentation allows synchronous ends later; `async_pipes(true)` keeps them overlapped |
| `windows_process_extensions_raw_attribute` | `rsasync` on Windows | `Driver::spawn` and `local::Child::spawn` with `Tree::New` (default features) | The child joins its Job Object when the system creates it (`PROC_THREAD_ATTRIBUTE_JOB_LIST`), so no grandchild that it starts at once escapes the tree. `CREATE_SUSPENDED` would replace the creation flags of the caller, because `Command` gives no reader of them |
| `setgroups` | `rsasync` tests on macOS | `CommandExt::groups` in the two-user IPC tests | The first group sets the effective group. An empty group list would give the child group 0. |
