# Child processes on the driver

`rsasync::driver::Driver` can start a child or take ownership of a child that you started.
It uses io_uring or epoll on Linux, kqueue on macOS and a completion port on Windows x86_64 and ARM64.
This page covers the wait for exit, signals, process trees and the end policy.
[Drive the I/O driver yourself](driver-only.md) tells how to start, turn, and end the driver.

On Linux, the driver holds a process descriptor (pidfd) for each child. macOS has no process
descriptor, so there the driver holds the process ID, which names the child only while the driver
holds it unreaped. On Windows, the driver holds the process handle of each child, and the close of
that handle is the reap. The driver reaps each child exactly once and reports the status once. It installs no `SIGCHLD` handler, and it never waits for a child that it
does not own, so it shares a process with other libraries that start children. No thread waits for
a child.

## Spawn a child

`Driver::spawn(command, options)` takes a `std::process::Command`. The spawn runs as one job of the
[blocking service](blocking-service.md) that `Driver::use_blocking` gives, because process creation
blocks and its cost grows with the memory of the parent. The future gives the `Child`, or the error
of the spawn, for example `NotFound` for a program that does not exist.

On Linux, Apple silicon and Windows x64, a spawn wakes the last worker to start waiting, if still idle.
Another free worker can take the job. Do not depend on a specific worker for consecutive commands.

`ChildOptions::new()` has no process tree (`Tree::Alone`) and `End::Keep`. `.tree(Tree::New)` makes
the child lead a new process tree, `.tree(Tree::Made)` on Linux and macOS takes a tree that your own
hook made (see [Process tree](#process-tree)), and `.end(End::Kill)` sets the end policy. On Windows,
`.creation_flags(flags)` gives the flags of `CreateProcessW`, for example `CREATE_NO_WINDOW`.

A spawn refuses, gives the command back in its `Refused`, and changes nothing:

| `Refused::reason()` | Cause |
| --- | --- |
| `Reason::Children` | Each child slot of the driver is in use (`Config::children`) |
| `Reason::Blocking` | The driver has no blocking service, or the service refused the job, for example because each job slot is in use |
| `Reason::Resources` | Fewer than three resource slots are free for the pipe ends of the child |
| `Reason::Unsupported` | On Linux, the kernel gives no process descriptor, for example under a seccomp filter |
| `Reason::Operations`, `Reason::Queue` | The driver has no room for the operations |

On Linux, the first spawn checks that the kernel can open a pidfd. A full descriptor table can also cause `Reason::Unsupported`.
Free a descriptor before you submit the returned command again. The driver remembers only a successful check.

With `Tree::Made`, the driver checks that the child leads its process group after the exec. If it
does not, the driver kills and reaps the child, and the future gives `EINVAL` (`InvalidInput`).

Dropping the spawn future leaves the job running. A drop on another thread wakes the driver.
When the driver discards the result, it closes the unclaimed pipe ends and applies the end policy.
A kept child can then read the end of its input.
If you take the `Child`, [close its pipe ends](#standard-streams) yourself.

This example runs `echo`, receives its output, and waits for its exit.
It runs on Linux and macOS: on Windows, `echo` is a command of `cmd.exe`, not a
program.

```rust
use std::process::{Command, Stdio};

use rsasync::blocking::{self, Service};
use rsasync::buffer::{Backing, Buffer as _};
use rsasync::capacity::Budget;
use rsasync::driver::{ChildOptions, Config, Driver};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let budget = Budget::new(core::num::NonZeroU64::new(4 << 20).unwrap());
    let service = Service::new(&budget, blocking::Config::new().threads(1).stack(256 << 10))?;
    let mut driver = Driver::new(Config::new())?;
    driver.use_blocking(service.submitter());

    let mut command = Command::new("echo");
    command.arg("hello").stdout(Stdio::piped());
    let spawn = driver.spawn(command, ChildOptions::new())?;
    let mut child = driver.block_on(spawn)???;

    let mut stdout = child.stdout.take().expect("the command pipes its output")?;
    let receive = driver.recv(&mut stdout, Backing::from(Vec::with_capacity(64)))?;
    let (received, buffer) = driver.block_on(receive)??;
    assert_eq!((received?, buffer.bytes()), (6, &b"hello\n"[..]));
    let status = driver.block_on(child.wait())??;
    assert!(status?.success());

    let close = driver.close_reader(stdout)?;
    driver.block_on(close)??;
    driver.teardown()?;
    service.teardown();
    Ok(())
}
```

## Adopt a child

If you start the child yourself, give the `std::process::Child` to `Driver::adopt_child(child, options)`.
The driver takes the piped standard streams as pipe ends.
On Linux, it opens a pidfd. If that fails, for example at the file limit, the refusal returns the child
with all its pipes.
On Unix, the [pipe backend](pipes.md#backends) determines the mode of each end.
The driver sets `O_NONBLOCK` for readiness polling and clears it for direct io_uring reads and writes.
On Windows, the driver checks that each pipe handle is open for overlapped I/O, as the standard library opens it.
It closes another handle. That [stream](#standard-streams) reports `Reason::Unsupported`.
Use `Tree::Alone` or, on Linux and macOS, `Tree::Made` if your hook made the child lead a group.

An adoption refuses, gives the `std::process::Child` back, and changes nothing:

| `Refused::reason()` | Cause |
| --- | --- |
| `Reason::Children` | Each child slot of the driver is in use |
| `Reason::Exited` | The child ended. The `std::process::Child` has its status: call its `wait` |
| `Reason::NoGroup` | `Tree::Made`, and the child does not lead its process group |
| `Reason::Resources` | The driver has no resource slot for a pipe end of the child |
| `Reason::Unsupported` | `Tree::New`, which a child that runs cannot get, or on Linux, the kernel gave no process descriptor |
| `Reason::Operations`, `Reason::Queue` | The driver has no room for the operation |

Give the driver only a child that nothing reaped. The standard library keeps the status that its
own `wait` or `try_wait` took, and the driver refuses such a child with `Reason::Exited`.

## Adopt a process descriptor

On Linux, a caller with its own spawn path gives the process descriptor (pidfd) of the child to
`Driver::adopt_pidfd(process, options)`. An example is `clone3` with `CLONE_PIDFD`, and with
`CLONE_INTO_CGROUP` to start the child in a control group. No `std::process::Child` exists then.
The caller keeps its spawn, its control group, and its hook. The driver reaps the child, reports
its exit, and signals it through the descriptor, as for a child that it spawned.

1. Start the child, and keep its process descriptor, an `OwnedFd`.
2. With `Tree::Made`, wait until the hook of the child ran, for example until its exec.
3. Call `driver.adopt_pidfd(process, options)`. It gives a `Child` with no standard streams.
4. Give each pipe end of the child to `Driver::adopt_reader` or `Driver::adopt_writer`.

The driver first checks that the descriptor names an unreaped child of this process.
It uses `waitid` with `WNOWAIT` to leave the status available.
The driver gets the process ID directly from the descriptor with `PIDFD_GET_INFO`.
If the kernel cannot supply it, the driver reads `/proc/self/fdinfo/<descriptor>`.
An exited child that still has a status can join the driver. Its wait returns that status at once.

A refusal returns the open descriptor. The caller still owns the child.

| `Refused::reason()` | Cause |
| --- | --- |
| `Reason::NotChild` | The descriptor names no unreaped child of this process: the descriptor of another process, such as the parent, of a child that something reaped, or a descriptor that is no process descriptor |
| `Reason::NoGroup` | `Tree::Made`, and the child does not lead its process group |
| `Reason::Unsupported` | `Tree::New`, no kernel support for process descriptors, or neither lookup can supply the ID |
| `Reason::Children` | Each child slot of the driver is in use |
| `Reason::Operations`, `Reason::Queue` | The driver has no room for the operation |

macOS has no process descriptor. There, adopt a `std::process::Child`.

On Windows, a caller with its own spawn path gives the process handle of the child to
`Driver::adopt_process(process, job, end)`. An example is `CreateProcessW` with `CREATE_SUSPENDED`,
for a child that joins your Job Object before it runs. The driver reports the exit through the wait
completion packet of the port, kills the child through the handle, and closes the handle at the
reap.

1. Start the child, and keep its process handle, an `OwnedHandle`. The handle needs `SYNCHRONIZE`,
   `PROCESS_QUERY_LIMITED_INFORMATION`, and `PROCESS_TERMINATE`. For a `std::process::Child`, take its
   piped streams, and then call `OwnedHandle::from(child)`.
2. For a tree, give the Job Object that holds the child as `job`. Its handle needs
   `JOB_OBJECT_QUERY` and `JOB_OBJECT_TERMINATE`. To keep a handle of the job, give a duplicate
   (`OwnedHandle::try_clone`).
3. Call `driver.adopt_process(process, job, end)`. It gives a `Child` with no standard streams.
4. Give each pipe end of the child to `Driver::adopt_reader` or `Driver::adopt_writer`.

The handle of a child that ended passes: its wait gives the exit code at once. An adoption refuses,
gives both handles back open, and changes nothing:

| `Refused::reason()` | Cause |
| --- | --- |
| `Reason::Access` | `process` names no process or lacks one of its three access rights, or `job` lacks one of its two |
| `Reason::NoJob` | `job` does not hold the child |
| `Reason::Children` | Each child slot of the driver is in use |
| `Reason::Operations`, `Reason::Queue` | The driver has no room for the operation |

## Wait for the exit

`Child::wait()` gives a future of the exit status, a `std::process::ExitStatus`. The exit is an
operation of the driver from the spawn or the adoption on, and it ends when the driver reaps the
child:

| Backend | `report().route(Call::WaitChild)` | The exit operation |
| --- | --- | --- |
| io_uring on Linux 6.7 and later | `Route::Ring` | `IORING_OP_WAITID` on the process descriptor, which reaps the child and writes the status |
| io_uring on Linux 6.1 to 6.6 | `Route::Poll` | A poll of the process descriptor on the ring. When the descriptor is readable, the driver reaps the child with one nonblocking `waitid` |
| [epoll](epoll.md) | `Route::Poll` | epoll waits for the process descriptor to become readable, then the driver reaps the child with one nonblocking `waitid` |
| [kqueue](kqueue.md), on macOS | `Route::Poll` | `EVFILT_PROC` with `NOTE_EXIT` tells the driver to check the status with nonblocking `waitid`. If the child already exited, the driver checks immediately. An early event starts the timer below only if the status is unavailable. |
| [IOCP](iocp.md) and IoRing, on Windows | `Route::Port` | A wait completion packet associates the process handle with the port, and the port takes one packet at the exit. Then the driver takes the exit code (`GetExitCodeProcess`) and closes the handle. A system that refuses the association ends the wait with its error |

- A child that ended before the operation started gives its status at once.
- A drop of the wait future ends nothing: the next wait gives the status. A wait after the status
  gives the same status again at once.
- A drop of the `Child` ends the interest only. The driver still reaps the child when it ends, so
  no zombie remains.
- The wait gives `ECHILD` when something else in the process took the status first. This occurs
  when the process sets the disposition of `SIGCHLD` to `SIG_IGN`, because the kernel then reaps
  each child at its end.
- A poll can find no status yet on Linux and macOS. On a `Route::Poll` backend of Linux, this occurs when another
  process traces the child, for example under `strace -f`: its descriptor is readable after its
  end, and the tracer gets the status first. On macOS, the exit event can come before the status:
  on macOS 27.2.1, in 16 % to 56 % of the exits, in four runs of 2000.
- After such a poll, the driver waits 100 µs, and the wait doubles at each poll that finds no
  status, up to 10 ms. Then it polls once each 10 ms until the status comes, the kernel gives
  `ECHILD`, or teardown. So a waiting child costs at most one poll each 10 ms, and the child slots
  bound the waiting children. No thread waits and nothing spins. On Linux, one timer of the
  driver (a `timerfd`) ends each wait. On macOS, a one-shot kqueue timer ends it, and the status
  came 1 ms after the exit event on average and 12 ms after it at most (measured).

## Standard streams

Each child has three `driver::ChildPipe<T>` fields. The input holds a `PipeWriter`. Each output holds a `PipeReader`.
The same rules apply to driver, local and movable children.

| Field value | Meaning |
| --- | --- |
| `None` | The command did not pipe this stream, or you already took it |
| `Some(Ok(pipe))` | You can use the pipe |
| `Some(Err(failure))` | The runtime closed this end. Call `failure.reason()` for the cause |

A pipe failure can occur after the child starts. Keep the child and handle its other streams.
Wait for its status or end it according to your policy. A second launch can repeat work.

For an optional output, use `child.stdout.take().transpose()?`.
For a required output, use `child.stdout.take().ok_or("missing stdout")??`.
Handle the error before you leave the scope if you need the child's status.

Write the input while you drain both outputs. This prevents a full pipe from stopping the child.
On the [driver](pipes.md), close each successful end. A dropped driver pipe holds its descriptor until teardown.
Local and movable ends close on drop.

## Signals and kill

No call reaches a process ID that the system gave to another process. On Linux, each call goes
through the process descriptor, and on Windows through the process handle. On macOS, the driver signals the process ID only while it holds the
child unreaped, and it first looks, with no reap, that no other waiter of the process took the
status: a `SIGCHLD` disposition of `SIG_IGN`, or a wait for any child in another library, can take
it. A `Signal` is the type of [signal streams](signals.md), for example
`Signal::TERMINATE`, or `Signal::from_raw(number)`:

| Call | Effect |
| --- | --- |
| `Driver::signal_child(&child, signal)` | Sends `signal` to the child (Linux and macOS) |
| `Driver::kill_child(&child)` | Sends `SIGKILL` to the child. On Windows, ends it with `TerminateProcess`, and its exit code is 1 |
| `Driver::signal_tree(&child, signal)` | Sends `signal` to each process of the tree of the child (Linux and macOS) |
| `Driver::kill_tree(&child)` | Sends `SIGKILL` to each process of the tree of the child. On Windows, ends its Job Object with `TerminateJobObject`, and the exit code of each process is 1 |

Windows has no signals of a child, so there only the kills exist. A kill of a child that ended and
that the driver has not reaped changes nothing and succeeds, as a signal of a zombie does on Unix.

A signal ends no wait: the wait ends when the child ends, and it then gives the status, for example
the signal that ended the child. Each call gives `SignalChildError::Reaped` after the reap,
`SignalChildError::OtherDriver` for a child of another driver, `SignalChildError::NoTree` for a
tree call on a child with no tree, and `SignalChildError::System` when the system refuses the
signal.

## Process tree

On Linux and macOS, a process tree is the process group that the child leads, and the group ID is
the process ID of the child. Its descendants join the group unless they leave it. The tree calls and
`End::Kill` signal the group. On Windows, a process tree is a Job Object: see
[A tree on Windows](#a-tree-on-windows). `ChildOptions::tree` selects it:

| `Tree` | At a spawn | At an adoption |
| --- | --- | --- |
| `Tree::Alone` (the default) | No tree: the calls signal the child alone | The same |
| `Tree::New` | The child leads a new process group (`setpgid(0, 0)`) | Refused with `Reason::Unsupported`: a child that runs cannot get a new group |
| `Tree::Made` | Your hook made the child lead a group, for example with `setsid` in `CommandExt::pre_exec`. The driver checks it after the exec | The driver checks that the child leads its group (`getpgid(pid) == pid`), or refuses with `Reason::NoGroup` |

With `Tree::Made`, your hook can make the child lead a session, which `Tree::New` cannot give: a
child of `Tree::New` already leads a group, and `setsid` then fails.

- The driver signals the group only while it holds the child unreaped. After the reap, the group
  ID can name another group, so a tree call refuses with `SignalChildError::Reaped`. A descendant
  that runs after the end of the child is then outside the reach of the driver.
- A descendant that leaves the group, for example with `setsid` or `setpgid`, is outside the tree.
- Containers and control groups stay with the caller.

### A tree on Windows

With `Tree::New`, the spawn makes a new Job Object. The child starts suspended and joins the job before
its first instruction. So a grandchild that the child starts at once is in the tree too. Each process
that a process of the job starts joins the job, unless the job lets it leave. `Driver::kill_tree` and
`End::Kill` end the job. A child that cannot join the job does not run, and the future of the spawn
gives the error of the system. An adoption refuses `Tree::New` with `Reason::Unsupported`.

The suspended start replaces the creation flags of your `Command`. Give them to
`ChildOptions::creation_flags(flags)`.

`Tree::Made` is for Linux and macOS. On Windows, give your own Job Object to
`Driver::adopt_process`: `Driver::kill_tree` and `End::Kill` then end that job. The driver changes
no limit of your job. It closes its handle of the job when it reaps the child, and at teardown. A
job with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` ends when its last handle closes, so keep a duplicate
when its other processes must run on.

## End policy and teardown

The end policy is stated at the spawn or the adoption:

| `End` | `Driver::close_child(child)` or a drop of the `Child` | `Driver::teardown()` |
| --- | --- | --- |
| `End::Keep` (the default) | The child runs on, and the driver reaps it when it ends | The child runs on. `Teardown::kept()` counts it |
| `End::Kill` | The driver kills the child, or each process of its tree, and then reaps it | The same, and teardown waits for the reap |

`Driver::close_child` applies the policy at once. A drop applies it at the next turn.
A different driver refuses the close with `Reason::Resource`. It returns the `Child` with each
pipe end that the child still holds. Close or drop the child on its own driver.

After teardown on Unix, nothing reaps a kept child. When the child exits, it stays a zombie until
this process ends. On Windows, teardown closes the handle of a kept child, and the system frees
the child at its end.

## Capacity

- Each child holds a child slot until the driver reaps it (`Config::children`, default 64).
  A failed spawn returns its slot. A signal for a reaped child cannot reach a later child that uses the same slot.
- Each child holds an operation slot until its status is taken or the `Child` drops.
- While its job runs, a spawn also holds an operation slot, a job slot of the blocking service, and
  three resource slots, one for each standard stream. The driver reserves them before the job
  starts, because `Command` does not tell which streams it pipes, and a child that the driver cannot
  give to its caller must not run. The resource slots that the child does not use come back when the
  job ends.

## Use child processes from a task

A task of a [runtime](runtime.md) owner uses `rsasync::local::Child`. Each call takes no
driver argument, and it has the meaning of its driver call. A spawn runs on the [blocking service of
the runtime](runtime.md#the-blocking-service), so a runtime with `blocking(None)` refuses it with
`Reason::Blocking` and gives the command back.

| Local call | Driver call |
| --- | --- |
| `Child::spawn(command, options)` | `Driver::spawn` |
| `Child::adopt(child, options)` | `Driver::adopt_child` |
| `Child::adopt_pidfd(process, options)` (Linux) | `Driver::adopt_pidfd` |
| `Child::adopt_process(process, job, end)` (Windows) | `Driver::adopt_process` |
| `child.wait()` | `Child::wait` |
| `child.signal(signal)` (Linux and macOS), `kill()` | `Driver::signal_child`, `kill_child` |
| `child.signal_tree(signal)` (Linux and macOS), `kill_tree()` | `Driver::signal_tree`, `kill_tree` |
| `child.close()` | `Driver::close_child` |

The fields `stdin`, `stdout`, and `stderr` are the local [pipe ends](pipes.md#use-pipes-from-a-task)
of the piped standard streams. A `Child` is not `Send`. A signal or a kill on a thread with no
driver, or on another owner, gives `SignalChildError::OtherDriver`. The end policy applies at
`close`, at the drop of the `Child`, and at the end of its home: a child with `End::Kill` dies, and
the driver reaps it. A `wait` can run on any thread.

The `process_supervision` example ([Run the examples](runtime.md#run-the-examples)) writes the
input of two children while their outputs drain. Then it stops each one with `SIGTERM`, and with a
kill at a deadline when the child ignores `SIGTERM`.

## Use child processes from a movable task

A movable task uses `rsasync::movable::Child`, on Linux, macOS, and Windows. The type is `Send`,
so a child moves with its task
to each worker that polls it. The calls have the names and the outputs of the local calls:
`Child::spawn(command, options)`, `Child::adopt(child, options)`,
`Child::adopt_pidfd(process, options)` (Linux), `Child::adopt_process(process, job, end)`
(Windows), `wait()`, `kill()`, `kill_tree()`, and `close()`, and on Linux and macOS
`signal(signal)` and `signal_tree(signal)`.

The home of a child is the driver of the worker that spawns or adopts it, for the life of the
child. That driver keeps the child slot, observes the exit, and reaps the child once. When the task
moves:

- `wait()` polls on any worker, and a turn of the home wakes it.
- A signal or a kill runs at once on the worker of the call, also while the worker of the home runs
  a task that does not yield. It gives its outcome at once, as the local call does. The home reaps
  the child under one lock with each signal, so a signal never reaches a reused process ID or
  group.
- The fields `stdin`, `stdout`, and `stderr` are movable
  [pipe ends](pipes.md#use-pipes-from-a-movable-task), which move with the task.
- `close()` and a drop of the `Child` apply the end policy at the home: a child with `End::Kill`
  dies, and the home reaps it.

A movable child waits for its exit with a poll and one nonblocking `waitid` at its home, also on
io_uring with `Route::Ring` for `Call::WaitChild`. `IORING_OP_WAITID` reaps in the kernel, under no
lock that a signal on another worker can take. The cost is one system call for each exit.

A movable child uses no driver resource slots for its pipes. The runtime charges each end to its budget.
After launch, a failed charge reports `Reason::Budget` or `Reason::Allocation` on that stream.
The spawn still gives you the child and its other streams. An adoption reserves the memory
first, and a refusal gives the child back with `Reason::Budget` or `Reason::Allocation`.
