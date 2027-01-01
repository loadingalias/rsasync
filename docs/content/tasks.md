# Tasks

Choose where the task runs when you spawn it. A local task can keep an `Rc` across a wait.
A movable task can resume on an idle worker. Its pending I/O stays with the driver that started it.

The default features include `local` and `movable`. Enabling `local` also enables `driver` and `std`.
A [local owner](#run-tasks-on-a-local-owner) can run tasks on one thread without a driver.
The [runtime](runtime.md) gives each worker and each `block_on` call a driver, timers and a generator.
Use `task::generator` for a task's own generator.

## Where a task runs

A local task stays on its worker even if its future implements `Send`.

| Spawn | Where the task runs | The future | The output |
| --- | --- | --- | --- |
| `spawn_local(future)` | The owner of this thread, for the life of the task | Any, also `!Send` | Any |
| `handle.spawn_on(worker, factory)` | Local worker `worker`, for the life of the task. The `Send` factory makes the future there | Any, also `!Send` | `Send` |
| `spawn_movable(future)`, `handle.spawn_movable(future)` | Each movable worker can poll it, one at a time. An idle worker can steal it | `Send` | `Send` |
| `spawn_movable_spread(future)` | As `spawn_movable`. On a movable worker, a parked worker makes the first poll ([where a spawned task starts](scheduling.md#where-a-spawned-task-starts)) | `Send` | `Send` |

A successful spawn returns a [`JoinHandle`](#join-and-cancel).
A [refusal](#a-spawn-that-has-no-capacity) returns the future or factory.
See [movable work](runtime.md#spawn-movable-work) for pool admission and scheduling.

## Run tasks on a local owner

1. Make a `LocalOwner` with `LocalOwner::new(&budget, slots)`. `slots` is the number of tasks that
   can be live at one time, from 1 to 2^16. The owner charges its tables to the `Budget` (see
   [Capacity](capacity.md)), and it charges each task at its spawn. The memory of the tables comes as the
   tasks use it.
2. Call `owner.block_on(root)`. The calling thread is the owner while the call runs: it polls the
   root future and the tasks, and it parks when no task is ready.
3. In the root future or in a task, call `spawn_local(future)`. It gives a `JoinHandle`.
4. When the root future gives its output, `block_on` cancels each task that is still live. It
   returns after each of them ended.

After you drop the owner, a waker of the root alone keeps only the wake signal and its charge.
The size of that charge is independent of the slot count.
A waker or a cancel handle of a spawned task can still keep the shared task table and its charge.

The owner stays on the thread that made it. `LocalOwner::new` gives a `task::Error`: `Zero` for zero
slots, `TooLarge` for more than 2^16, `Budget` with the `Exhausted` value of the budget, or
`Allocation`.

## A spawn that has no capacity

A spawn claims a free slot and charges the memory of the task before it allocates. When it cannot,
it allocates nothing, and `SpawnRefused` gives the future back with its reason. The spawn then
allocates the memory of the task before the future moves. When the allocator refuses, the spawn
frees what it allocated, gives the slot and the charge back, and gives the future back with
`Allocation`:

| `Reason` | Cause | What to do |
| --- | --- | --- |
| `NoSlot` | Each slot of the owner holds a live task | Join or cancel a task, or use `spawn_local_waiting` |
| `Budget(Exhausted)` | The budget has fewer free units than the task | Free units, or spawn a smaller future |
| `Allocation` | The allocator did not give the memory of the task | Spawn again when memory is free, or run the future in place |
| `Closed` | `block_on` is at its end and cancels its tasks, or it failed and drops them | Do the work in the root future, or before the end |
| `NoOwner` | No `block_on` runs on this thread | Spawn from the root future or from a task |
| `NoWorker` | `Handle::spawn_on` names no worker of the runtime | Use an index below `handle.workers()` |

`SpawnRefused::into_inner` gives the future back, so the caller can run it in place, keep it, or
drop it. The refusal of a `Send` future is `Send` and `Sync`, also when the future is not `Sync`. So
`?` turns it into a `Box<dyn Error + Send + Sync>`.

`spawn_local_waiting(future)` gives a `WaitSpawn`, a future that waits for a free slot, and then
spawns. The waiting spawns get the free slots first in, first out. It does not wait for budget units: for each
other reason, it gives the same `SpawnRefused`.

This example fills the one slot of an owner, and gets the refusal of a second spawn:

```rust
use core::num::NonZeroU64;

use rsasync::capacity::Budget;
use rsasync::task::{LocalOwner, Reason, spawn_local};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
    let mut owner = LocalOwner::new(&budget, 1)?;

    let sum = owner.block_on(async {
        let task = spawn_local(async { 2 + 2 }).expect("the owner has a free slot");
        // The one slot is in use: the refusal gives the future back, with its reason.
        let refused = spawn_local(async { 3 }).unwrap_err();
        assert_eq!(refused.reason(), Reason::NoSlot);
        let _future = refused.into_inner();
        task.await
    });
    assert_eq!(sum?, 4);
    Ok(())
}
```

## The stack that a spawn and block_on need

A spawn and `block_on` take their future by value, so the size of the future counts on the stack
of the thread that calls them. In a debug build, the compiler keeps each use of a value by value
as one more copy in a frame. rsasync keeps these copies few, in each build profile:

| Call | Copies of the future on the stack, below the caller |
| --- | --- |
| `runtime.block_on(root)` | 1. The owner polls `root` in the place where the call put it, with no copy of its own |
| `owner.block_on(root)` of a `LocalOwner` | 2 |
| `spawn_movable(future)`, `spawn_movable_spread(future)`, `handle.spawn_movable(future)` | At most 4, until the future is in its task |
| `spawn_local(future)` | At most 5, until the future is in its task |

No frame of rsasync holds more than two copies of the future and 16 KiB. The caller holds the
future, and the result of the call, which can give the future back: these are two more copies in
a debug build. The stack that the runtime needs for its own work does not grow with the future.

So a thread with the usual 2 MiB of stack spawns a future of 100 KiB in a debug build. For a
future above about 200 KiB, spawn `Box::pin(future)`: the spawn then moves one pointer.

To read the size of a future, use `core::mem::size_of_val(&future)` before the spawn.

## Join and cancel

A `JoinHandle` is a future of `Result<T, JoinError>`, so `task.await?` gives the output of the task:

- `join_blocking()` waits on the calling thread: use it on another thread, never on the thread of
  the owner, which then cannot poll the task.
- A drop of the join handle does not cancel the task. The task runs on, and the owner drops its
  output.
- The future drops when the task ends. Its output stays in the memory of the task, charged to the budget,
  until the handle gives it or drops. So a handle that you keep keeps that memory. For a large future
  whose handle you keep, spawn `Box::pin(future)`: its memory is then free at the end of the task.
- The handle gives the output only after the owner freed the slot of the task, and it frees the memory and the
  charge before it returns. So a spawn after a join finds all of them free, also on an owner with one task
  slot.
- A join handle can move to another thread if the output can.

`task::select(left, right)` waits for the first of two futures and drops the other one. With
`task::sleep(limit)?` on the right, it is the time limit of the left future. [Write a TCP service](service.md)
uses it for both a time limit and a stop.

`task.cancel()` requests the cancel of the task. `JoinHandle::cancel_handle` gives a `CancelHandle`,
which can cancel the task from each thread. The owner drops the future at a poll boundary, never
during a poll: at the start of the next poll, or after the poll that runs now. A cancel after the
task ended does nothing.

| `JoinError` | When |
| --- | --- |
| `Cancelled` | A cancel was requested, or `block_on` ended: the owner dropped the future at a poll boundary |
| `Panicked(panic)` | A poll of the future, or the drop of the future, panicked: the owner dropped the future. `Panic::into_payload` gives the payload |
| `OwnerFailed` | The owner dropped the future with no output, because `block_on` ended with a panic or its driver failed |

When the root future panics, each live task ends with `OwnerFailed`, and the panic continues out of
`block_on`. The owner can then run `block_on` again.

## Panics

The owner contains each panic of the state of a task: a poll of its future, and the drop of its
future or of an output that no join takes. That task ends with `Panicked`, and the other tasks
continue. A panic in the drop of one task does not stop the drop of the others, also after a panic
of the root, and each charge returns to the budget.

- The owner drops each panic payload that no join takes. If that drop panics, the owner drops the
  new payload in the same way. If that drop panics too, its payload leaks: one allocation.
- A panic of the root future, or of a waker that the owner calls, ends `block_on` with that panic.
  Each live task then ends with `OwnerFailed`.
- With `panic = "abort"`, each panic ends the process, and no task ends with `Panicked`.

The destructor of a task can use the owner again: it can spawn, wake, and cancel. At the end of
`block_on`, and after a panic of the root, a spawn gives `Reason::Closed` and its future back.
[Errors](errors.md) gives each error of a task and its recovery.

## Turns and the poll budget

The owner polls its tasks in bounded turns, and each poll of a task has a budget of runtime leaves:
the futures of rsasync that wait for the runtime, such as a channel receive. A task that loops on
leaves that are always ready yields its thread at the budget, so the other tasks run.
[Scheduling](scheduling.md) gives the turn, the budget and its measured default, and what the owner
cannot stop.

To limit work across several polls, compare [the wait count of the root](runtime.md#run-the-calling-thread-with-block_on)
within one call to `block_on`.

## Wakes

The waker of a task works from each thread. A wake on another thread schedules the task on its
owner, and unparks the owner thread if it parks. A wake after the task ended does nothing, also when
a later task uses the same slot.
