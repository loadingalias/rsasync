# Runtime

Use `rsasync::runtime` to run a future on the calling thread or start worker threads.
A local task stays on one worker and can hold `!Send` state, such as an `Rc`.
The [movable pool](mixed-mode.md) distributes `Send` tasks across workers.

The default features include `local` and `movable`. To omit the pool, disable the defaults and enable only `local`.
Enable [`hook`](hook.md) separately for runtime events.

Linux uses io_uring or [epoll](epoll.md) when the kernel refuses io_uring.
macOS uses [kqueue](kqueue.md). Windows uses [IOCP](iocp.md) and can use an I/O ring for files.
Check [platform support](platform-support.md) before deployment. Inspect the [capability report](capability-report.md) at startup.

## Start a runtime

1. Call `Runtime::builder()`, and change the settings that you need.
2. Call `build()`. It gives a `Runtime`, or a `StartError` that tells what failed.
3. Read `runtime.report()` to see what each worker found and applied.
4. Call `runtime.handle()` to get a `Handle`, which spawns on the workers.
5. Call [`runtime.shutdown()`](#stop-a-runtime) to join the workers and inspect the report.

```rust
use rsasync::runtime::{Placement, Runtime, Selection, WorkerId};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Runtime::builder()
        .local_workers(4)
        .placement(Placement::Domain, Selection::Permissive)
        .build()?;
    for (index, worker) in runtime.report().workers().iter().enumerate() {
        println!(
            "worker {index}: {:?} on {:?}",
            worker.placement().applied(),
            worker.driver().backend()
        );
    }

    let mut handle = runtime.handle()?;
    let task = handle.spawn_on(WorkerId::new(1), || async { 2 + 2 })?;
    assert_eq!(task.join_blocking()?, 4);
    let report = runtime.shutdown();
    assert!(!report.expired());
    Ok(())
}
```

Each setting has a default:

| Setting | Default | Meaning |
| --- | --- | --- |
| `local_workers(n)` | 0 | The local workers. With no worker, the runtime gives only `block_on` |
| `movable_workers(n)` | 0 | The movable workers, which poll the tasks of one pool. See [Spawn movable work](#spawn-movable-work). The local and the movable workers together are at most `MAX_WORKERS` (4096). Two or more also start the [pool monitor](#the-pool-monitor) |
| `task_slots(n)` | 4096 (`DEFAULT_TASK_SLOTS`) | The task slots of each owner: each worker, and each call of `block_on`. From 1 to 2^16. The pool has this number of slots for each movable worker |
| `budget(budget)` | A quarter of the [memory limit](#stay-below-the-memory-limit) of the container, or half of the memory of the machine. 1 GiB (`DEFAULT_BUDGET`) where the system gives none | The [budget](capacity.md) that each owner charges its tables, its timers, and each task to |
| `connections(n)` | 1,228 for each GiB of the memory limit of the container, and at most 3,072 for each worker | The most connections that the listeners accept at one time. See [Limit the connections](#limit-the-connections) |
| `socket_memory(bytes)` | A quarter of the memory limit of the container, or no bound | The [memory of the connections](#stay-below-the-memory-limit) in the kernel |
| `driver(config)` | `Config::new()` | The limits and the requirements of the driver of each owner |
| `timers(capacity, resolution)` | 4096 timers (`DEFAULT_TIMERS`), 1 ms (`DEFAULT_TIMER_RESOLUTION`) | The [timers](timers.md) of each owner, on the native clock that pauses while the system is suspended |
| `placement(placement, selection)` | `Domain`, `Permissive` | Where the workers run. See [Placement](#placement) |
| `seed(seed)` or `generator(generator)` | A seed from the operating system | The generator of the runtime. See [Random values](#random-values) |
| `handles(n)` | 64 (`DEFAULT_HANDLES`) | The handles that can exist at one time |
| `blocking(config)` | `Some(blocking::Config::new())`: at most 4 threads, which start when jobs come, 64 jobs, 2 MiB of stack each | The blocking service of the runtime, or `None` for no service. See [The blocking service](#the-blocking-service) |
| `compute(config)` | `None` | The compute service of the runtime, for CPU work that cannot yield. The plan counts its threads. See [The compute service](blocking-service.md#the-compute-service) |
| `grace_period(duration)` | 5 s (`DEFAULT_GRACE`) | The grace period of `shutdown()`. See [Stop a runtime](#stop-a-runtime) |
| `oversubscription(choice)` | `Oversubscription::Refuse` | Whether the workers and the compute threads together can outnumber the CPUs of the process. See [Share CPUs](#share-cpus) |
| `receive_buffers(buffers)` | `Some(DEFAULT_RECEIVE_BUFFERS)`: 128 slots of 4096 bytes, 512 KiB | The provided buffers of the driver of each worker and each `block_on`, which `recv_selected` takes when its bytes come. The budget charges them, and it [pays for further ones](driver-only.md#receive-with-no-buffer-while-you-wait) when each one is in use. `None` gives no buffers, and `recv_selected` then refuses with `Reason::Buffers`. A pool that the budget refuses fails the start with `WorkerError::Buffers` |

### Prepare for many open files on Linux

Linux can pause a thread that opens a file while the kernel grows a shared descriptor table.
If you expect many simultaneous opens, call `prepare_descriptors` before you start any threads.
Count files, sockets, pipes and process descriptors across the whole process. Include both ends of a connection if you own both.

```rust
fn main() {
    #[cfg(target_os = "linux")]
    if let Err(error) = rsasync::driver::prepare_descriptors(core::num::NonZeroU32::new(2048).unwrap()) {
        eprintln!("the table grows on demand: {error}");
    }
}
```

The call closes both temporary descriptors. It reserves no file and leaves the file limit unchanged.
Linux can round the table up and keep its memory after shutdown. Use the default growth on demand for small loads.
The call fails above the open file limit, which is often 1,024 (`ulimit -n`). Raise the limit, or continue with growth on demand.

## How a start works

`build()` does these steps, in this order:

1. It validates the settings, and it reads the CPU set of the process and the
   [facts of the host](#read-the-facts-of-the-host) that the placement uses.
2. It resolves the placement of each worker. A strict placement that falls back refuses here.
3. It reads the seed from the kernel with `getrandom(2)`, unless `seed` or `generator` gives one.
4. It makes the blocking service, unless `blocking(None)` turns it off, and starts the threads of
   its `blocking::Config::started`, none by default. A failure gives `Cause::Blocking` with the
   `blocking::Error`.
5. With movable workers, it makes the movable pool. With two or more, it also starts the thread of
   the [pool monitor](#the-pool-monitor). A failure gives `Cause::Pool` or `Cause::Monitor`.
6. It starts the workers at the same time, each with its driver, its task tables, and its timers. A worker
   with CPUs of its own binds its thread, then makes them on that thread.
7. It reads the CPU and memory limits of the cgroup, before the workers when you set `connections`. It raises
   the soft limit of open files for its resource slots. When the plan fits these limits, the workers begin to
   serve.

The budget reserves the space for each worker's driver tables, even with no active operations.
Drivers can share a memory region. The last table to drop in a region releases all its charges.
If an existing budget is too small, reduce `Config::operations`, `Config::resources` or the worker count.
Increase the budget only if the [memory limit](#stay-below-the-memory-limit) permits it.

## A failed start

When a worker fails or the plan does not fit the limits, the start stops and joins each worker that started.
Then `build()` gives a `StartError`. No thread of the failed start remains, and nothing of it can be used again.

- `cause()` gives the failure that ended the start. If more than one worker fails, it gives the
  failure of the lowest index.
- `cleanup()` gives one `Cleanup` for each worker whose thread started, a failed one too. Each
  has its `worker()` and its `outcome()`.

For example, the hard descriptor limit (`ulimit -H -n`) of a process leaves room for the drivers of two of
its four workers. The tests of the runtime check this case on Linux and macOS:

| Part | Value |
| --- | --- |
| `cause()` | `Cause::Worker { index, error: WorkerError::Driver(_) }`, with the `io::Error` of `EMFILE` as its source. Any worker can get too few descriptors |
| `cleanup()` | `Outcome::Joined` for each worker that started, also for the one that failed |

```rust
use rsasync::runtime::{Cause, Outcome, Runtime};

fn main() {
    match Runtime::builder().local_workers(4).build() {
        Ok(runtime) => drop(runtime),
        Err(failure) => {
            if let Cause::Worker { index, error } = failure.cause() {
                eprintln!("worker {index} did not start: {error}");
            }
            for cleanup in failure.cleanup() {
                if !matches!(cleanup.outcome(), Outcome::Joined) {
                    eprintln!("worker {}: {:?}", cleanup.worker().index(), cleanup.outcome());
                }
            }
        }
    }
}
```

| `Cause` | When | Recovery |
| --- | --- | --- |
| `Plan(PlanError)` | The task slots are not from 1 to 2^16 (`TaskSlots`), the workers are more than `MAX_WORKERS` (`TooManyWorkers`), a strict placement falls back, the workers and compute threads outnumber the CPUs, the budget and the socket memory are above the memory limit (`BudgetAboveMemory`), or the process cannot have the connections (`TooManyConnections`) | Correct the setting. See [Placement](#placement), [Share CPUs](#share-cpus), [Stay below the memory limit](#stay-below-the-memory-limit) and [Limit the connections](#limit-the-connections) |
| `Seed(io::Error)` | The kernel gave no seed | Give a seed with `seed`, or start again |
| `Allocation` | The allocator did not give the memory of the start: the default budget, the facts of the host, the plans, or the tables of the workers | Start fewer workers, or start again when memory is free |
| `Pool(task::Error)` | The budget (`Error::Budget`) or the allocator (`Error::Allocation`) refused the tables of the movable pool | Give a larger budget, or fewer movable workers or task slots |
| `Budget(Exhausted)` | The services and the workers take more than the default budget of this system | Give fewer slots or workers, or a budget of your own |
| `Monitor(io::Error)` | The system did not start the thread of the [pool monitor](#the-pool-monitor) | Raise the thread limit of the process, or start again |
| `Blocking(blocking::Error)` | The blocking service did not start: a limit of its `Config` is 0 or too large, the budget refused it, or the system did not start a thread of `Config::started` | Correct the `Config`, give a larger budget, or start fewer threads |
| `Compute(blocking::Error)` | The compute service did not start, for the same reasons | As for `Blocking` |
| `Clock(clock::Unsupported)` | The target has no native clock that pauses while the system is suspended, which measures the grace period | Use a target of [Native clock of each target](clocks.md#native-clock-of-each-target) |
| `Worker { index, error }` | Worker `index` did not start | See `WorkerError` below |

| `WorkerError` | When | Recovery |
| --- | --- | --- |
| `Thread(io::Error)` | The system did not start the thread | Raise the thread limit of the process, or start fewer workers |
| `Placement(io::Error)` | The system refused a strict placement | Use a CPU of the CPU set of the process, or `Selection::Permissive` |
| `Driver(driver::Error::Budget(Exhausted))` | The budget refused a driver table | Reduce operation or resource slots, or increase the budget |
| `Driver(driver::Error)` | Another driver error, for example at the descriptor limit | Check the cause. For a descriptor limit, raise `ulimit -H -n` or give smaller driver limits |
| `Owner(task::Error)` | The task tables of the worker do not fit in the budget | Give a larger budget or fewer task slots |
| `Channel(channel::Error)` | The channel of the worker's ready report does not fit in the budget | Increase the budget |
| `Timers(timer::Error)` | The timers of the worker did not start | Give a valid timer capacity and resolution |
| `Buffers(buffer::PoolError)` | The pool of the provided buffers of the worker does not fit in the budget, or the allocator refused it | Give a larger budget, or fewer or smaller buffers with `receive_buffers` |
| `Ended` | The thread of the worker ended with no report: it panicked | Report a defect |

`Outcome::Failed(io::Error)` in a cleanup means that the teardown of the driver of that worker
failed. The kernel can then still own buffers of that driver, and they leak.

## Run the calling thread with block_on

`runtime.block_on(root)` makes the calling thread a local owner for the call:

- The thread polls `root` and the tasks that `root` spawns with `spawn_local`. They can hold
  `!Send` state.
- The owner makes its driver at the first operation that needs one, so a root that only waits,
  for example on a channel, starts no driver.
  If the budget refuses a driver table at first use, `block_on` returns `BlockOnError::Start(driver::Error::Budget(_))`.
- When `root` gives its output, `block_on` cancels each task that is still on the owner, and it
  waits until each one ended. Then it cancels each operation that its driver homes, drives the
  driver until each one reaches its terminal event, and closes each resource that remains. Then it
  returns.

`block_on` polls `root` in the place where the call put it, with no copy, also in a debug build:
see [the stack that a spawn and block_on need](tasks.md#the-stack-that-a-spawn-and-block_on-need).
The value of `root` drops at the return of the call, after the teardown of the owner. An `async`
block drops what it holds when it gives its output, before that teardown.

Use `task::root_waits()` to limit the inline work between waits. Save the count with the budget of the call.
Reset the budget when the count changes. The root and its local tasks share the count, which starts at zero.
A wait counts even if a wake makes it return immediately. A yield or a pending poll alone leaves the count unchanged.
Workers and code outside the call get `None`.

No buffer of an operation of the call is in the kernel after `block_on` returns. Work that must
outlive the root belongs on a worker. Each call gets its own owner, with its own task slots,
timers, driver, and generator. A waker of the call that you keep after the return holds no
descriptor of that driver, and a wake through it does nothing.

The tasks of an owner reach its driver only through types that own their resources, so no task
can replace the driver that the owner waits in. These are the types of `rsasync::local`:

- [TCP from a task](tcp.md#use-tcp-from-a-task) and [UDP from a task](udp.md#use-udp-from-a-task)
- [Files from a task](files.md#use-files-from-a-task)
- [IPC streams from a task](ipc-streams.md#use-ipc-streams-from-a-task)
- [Pipes from a task](pipes.md#use-pipes-from-a-task)
- [Child processes from a task](processes.md#use-child-processes-from-a-task)
- [Signals from a task](signals.md#use-signals-from-a-task)

`block_on` gives a `BlockOnError` when the owner gets no task tables (`Owner`) or no timers
(`Timers`), when its driver does not start (`Start`), or when its driver fails (`Driver`).
The first two come before the first poll of `root`. To run the root later, pin it, and give
`root.as_mut()`. A driver failure during the call ends each live task with
`JoinError::OwnerFailed`. A driver that does not start at the first operation fails the owner in the
same way: that operation refuses with `Reason::NoDriver`, and `block_on` gives `Start` with the
`driver::Error` of the start, also when `root` ended. For example, the limit of open files gives
`Error::System` with `EMFILE`. A failure of the final teardown drops the output of `root`.

## Spawn on a worker

`handle.spawn_on(worker, factory)` sends `factory` to the worker, which calls it there. The future
of the factory can thus hold `!Send` state. The factory itself and the output of the future are
`Send`, because they cross threads. The spawn gives the same `JoinHandle` and the same outcomes as
`spawn_local` (see [Tasks](tasks.md)).

The spawn takes the charge, the memory, and a free slot of the task on the calling thread. The memory
holds the factory, and then its future in the same place. So the worker starts the task with no wait and
no allocation, and an accepted spawn cannot fail later for lack of capacity or memory. A refusal keeps
nothing, and `SpawnRefused::into_inner` gives the factory back:

| `Reason` | Cause | What to do |
| --- | --- | --- |
| `NoWorker` | The runtime has no worker with this index | Use an index below `handle.workers()` |
| `NoSlot` | Each slot of the worker has a task | Join or cancel a task of the worker, or spawn on another worker |
| `Budget(Exhausted)` | The budget has fewer free units than the larger one of the factory and its future | Free units, or spawn a smaller future |
| `Allocation` | The allocator did not give the memory of the task | Spawn again when memory is free |
| `Closed` | The worker stopped | Spawn before the drop of the runtime |

The worker calls the factory at the first poll of the task. A cancel that came before drops the factory
uncalled, and a later one drops the future at the end of a poll. The task then ends with
`JoinError::Cancelled`, as does a factory that waits when its worker stops. A factory that panics ends the task
with `JoinError::Panicked`. When its worker failed, a factory that waits ends with `JoinError::OwnerFailed`.

A `Handle` can move to another thread or to a worker task.
All handles share the routes to the local workers.
Neither `runtime.handle()` nor `handle.try_clone()` allocates memory.
Both return `HandleError::TooMany` at the limit, even with no local worker.
Drop a handle to release one place.

## Spawn movable work

`movable_workers(n)` starts `n` movable workers after the local workers, so their `WorkerId`s follow
those of the local workers. Each one has its own driver, timers, and generator, as a local worker
has. Together they poll the tasks of one pool:

- In a task on a worker, or in the root of `block_on`, call `task::spawn_movable(future)` or
  `task::spawn_movable_spread(future)`. From any thread, call `handle.spawn_movable(future)`. The
  future and its output are `Send`.
- `spawn_movable` on a movable worker starts the task on that worker. `spawn_movable_spread` on a
  movable worker starts it on a parked worker when one is parked: use it for the task of each
  connection of an accept loop ([where a spawned task starts](scheduling.md#where-a-spawned-task-starts)).
  A spawn on another thread starts on an idle movable worker, or with none on the next worker in turn.
- A wake on a movable worker queues the task on that worker. A wake on another thread queues it on
  the worker that polled it last, its location, and wakes that worker if it waits.
- An idle movable worker searches its cache domain first, then the other domains. It takes the older half of another worker's run queue, rounded down.
  So the newest task stays with that worker, which polls it next while its memory is in the cache of that core.
  When that worker leaves its one queued task there for one to three microseconds, the idle worker takes that task too.
  If it finds no task there, it can take up to 128 tasks from that worker's remote-ready list.
  It polls the oldest task and queues the others in order. Other workers can take the rest of the list.
  Only one worker polls a task at one time.

The spawn reserves a slot of the pool and the charge of the task before it accepts the future, and
the pool has `task_slots` slots for each movable worker. The task then needs no more capacity. A
refusal keeps no reservation, and `SpawnRefused::into_inner` gives the future back:

| `Reason` | Cause | What to do |
| --- | --- | --- |
| `NoPool` | This thread runs no runtime with movable workers, or the runtime of the handle has none | Build the runtime with `movable_workers(n)`, and spawn on its threads or with its handle |
| `NoSlot` | Each slot of the pool is reserved | Join or cancel a movable task, or give more `task_slots` |
| `Budget(Exhausted)` | The budget has fewer free units than the task | Free units, or spawn a smaller future |
| `Allocation` | The allocator did not give the memory of the task | Spawn again when memory is free |
| `Closed` | The runtime stops | Spawn before `shutdown()` or the drop of the runtime |

A movable task has the same `JoinHandle`, `CancelHandle`, and outcomes as a local task (see
[Tasks](tasks.md#join-and-cancel)). A cancel from any thread drops the future at a poll boundary.
`spawn_local` in a movable task spawns a local task on the worker that polls the movable task.

A movable task does its I/O with the types of `rsasync::movable`, which are `Send` and move with
the task: see [TCP](tcp.md#use-tcp-from-a-movable-task), [UDP](udp.md#use-udp-from-a-movable-task),
[IPC streams](ipc-streams.md#use-ipc-streams-from-a-movable-task),
[pipes](pipes.md#use-pipes-from-a-movable-task), [files](files.md#use-files-from-a-movable-task),
[child processes](processes.md#use-child-processes-from-a-movable-task), and
[signals](signals.md#use-signals-from-a-task) from a movable task. The types of `rsasync::local` are not `Send`, so a movable task cannot keep
one across an `await`.

### Run a series of short batches

The root of `Runtime::block_on` runs on the calling thread. When the root joins each batch of
movable tasks, a worker may need to wake the caller after each batch. This can happen even if
one call to `block_on` runs the entire loop.

If the loop and its result are `Send + 'static`, run the loop in one movable task.

1. In the root, call `task::spawn_movable` for the loop. Allow one extra task slot for it.
2. Inside the loop, use `task::spawn_movable` for each job. Join the jobs before the next batch.
3. In the root, await the handle of the loop once. Check the [join result](tasks.md#join-and-cancel).

Keep state that must stay on the calling thread in the root. If each batch needs that state,
keep the loop there too.

### The pool monitor

A runtime with two or more movable workers runs one more thread, the monitor of the pool. Its name
is `rsasync-monitor`. When a long poll holds a worker for a millisecond while a task waits there, the
monitor wakes a parked worker, which takes the task. So a ready task, or a due timer, waits at most about 2 ms
for a worker that a long poll holds. See
[A task that waits for a busy worker](scheduling.md#a-task-that-waits-for-a-busy-worker).

- In an idle pool, the monitor uses no CPU. On Linux, it also sleeps in a pool with little work, for example a server
  with 1,000 requests each second, and it has one `timerfd`.
- `runtime.report().monitor()` is `true` when the runtime runs the monitor. A pool of one movable
  worker has no monitor, because no other worker can take its tasks.
- The monitor runs unpinned. The CPU check of the plan does not count it, because it uses only a
  small part of one CPU. See [Share CPUs](#share-cpus).
- The monitor starts before the movable workers. The end of the runtime joins it after them, and a
  failed start leaves no monitor.

## Bind one socket on each worker

On Linux and macOS, `handle.tcp_group(address, options, serve)` binds one TCP listener on each local worker, in one
reuse-port group at `address`, and `handle.udp_group` binds one UDP socket on each worker in the
same way. The kernel spreads the connections, or the datagrams by their addresses, between the
members, so each connection stays on one worker. On each worker, the group runs the future that
`serve` makes with the `WorkerId` and the resource. Windows has no reuse-port group, so it has no
`tcp_group` and no `udp_group`: there one acceptor gives each connection to a worker (see
[Give a connection to another worker](tcp.md#give-a-connection-to-another-worker)). The group:

1. Binds on worker 0 first, so a port 0 gives one port to each member. `Group::local_addr` gives
   that address.
2. Binds the same address on each other worker, one at a time.
3. Starts `serve` on each worker only after each member bound.

```rust,no_run
use rsasync::buffer::Lease;
use rsasync::driver::TcpOptions;
use rsasync::local::TcpListener;
use rsasync::runtime::{Runtime, WorkerId};

async fn serve(worker: WorkerId, mut listener: TcpListener) {
    while let Ok(accept) = listener.accept() {
        let Ok(Ok((mut stream, _peer))) = accept.await else {
            return;
        };
        if let Ok(send) = stream.send(Lease::from(format!("worker {}\n", worker.index()).into_bytes())) {
            drop(send.await);
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Runtime::builder().local_workers(4).build()?;
    let mut handle = runtime.handle()?;
    let address = "127.0.0.1:0".parse()?;
    // The root owns the handle, so `?` can give its error.
    let group = runtime.block_on(async move { handle.tcp_group(address, TcpOptions::default(), serve).await })??;
    println!("listening on {}", group.local_addr());
    Ok(())
}
```

The future gives `GroupError` with its cause when a member does not start. The state of the start
can refuse: no room in the budget for the start signals (`Budget`), no memory for the lists of the
group (`Allocation`), or no channel in the budget (`Channel`). A worker can refuse, and the error
then names it: no slot on the worker (`Spawn`), a refused bind (`Refused`), a failed bind (`Bind`),
or a stopped worker (`Ended`).

When the future gives the error, each member that bound has closed its socket, so the address is
free again. A drop of the future before its end cancels each member, and each one closes its socket
on its worker soon after. `Group::into_tasks` gives the task of each member, in the order of its
worker.

On Linux, another process of the same effective user ID, in the same network namespace, can bind a
socket into the reuse-port group of a member and receive part of its connections or datagrams (see
[socket(7)](https://man7.org/linux/man-pages/man7/socket.7.html)). Run a group under a user that no
untrusted process shares.

### Keep each connection on the CPU of its packets

On Linux, a TCP group whose workers are pinned (`Placement::Dedicated` or `Exact`) steers its
connections: each worker accepts the connections whose packets arrive on its CPU. One CPU then does
the network work and the tasks of a connection. With one network queue for each worker, an echo
served [6% and 12% more requests](scheduling.md#cpu-time-of-a-local-request) than Tokio on two hosts.

The group steers only while each worker gets its share of the connections. Else the kernel spreads
them, so no worker starves. The group follows a change, such as an interrupt that moves.

To use it on a host that the process owns, as root:

1. Give the network one queue for each worker: `ethtool -L <interface> combined <workers>`.
2. Stop `irqbalance`, which moves the interrupts.
3. Write the CPU of each worker to `/proc/irq/<interrupt>/smp_affinity_list` of its queue.
   `/proc/interrupts` gives the interrupts.
4. Select these CPUs with `Placement::Exact(cpus)`.

Linux 6.2, 6.1.2, and 5.15.86 are the first releases that steer. An earlier kernel spreads the
connections.

## Placement

`Placement` selects where the workers run. The physics of the choice: a worker that runs far from
its memory or its cache pays on each cache miss, for as long as it stays there. A worker that
moves to another core of the same cache domain pays only a short refill of its small caches. A
worker that is pinned to one core cannot leave that core when it is busy.

| `Placement` | What each worker gets | Use it when |
| --- | --- | --- |
| `Domain` (default) | The CPUs that share one last-level cache. The workers spread over the domains in proportion to their physical cores, and the kernel chooses the core in the domain. On a host with one domain, no binding | The process shares the host, or you do not know |
| `Dedicated` | One CPU: one CPU of each physical core first, and the SMT siblings last, spread over the NUMA nodes and then over the cache domains of each node. In each round of siblings, the CPUs of the network interrupts come last | The process owns the host, or a CPU set, for example on dedicated hardware or with exclusive CPUs |
| `Exact(cpus)` | CPU `cpus[i]` for worker `i` | You plan the CPUs yourself, for example with `isolcpus` |
| `Unpinned` | No binding | The kernel places each thread |

A wrong pin on a shared host gives a tail latency with no bound, and two processes can pin onto the
same CPUs. A missing pin on a dedicated host costs only the cache warmth of one core and the
alignment with the interrupts of a network device. So the default does not pin. On a host that the
process owns, select `Dedicated` one time, in the configuration of that deployment.

`Dedicated` gives each worker its own physical core while a core has no worker. Two workers on one
core share its execution units, so both of them slow down. An interrupt CPU is a CPU where an
interrupt of a network device fires. On an interrupt CPU, the interrupts and the network work that
they start take time from the worker, so under load that worker reaches its limit first. So the
interrupt CPUs come last in each round of siblings. Each round gives the CPUs of the cores with no
interrupt CPU first, then the other CPUs that are not interrupt CPUs, and then the interrupt CPUs.

For example, a host has two cores, and the interrupts fire on both CPUs of core 0. Two workers then
get one CPU of each core, and the worker on core 0 gets an interrupt CPU. To keep each worker off
the interrupt CPUs, start at most as many workers as the cores with no interrupt CPU, or name the
CPUs in `Exact`. [`Host::read`](#read-the-facts-of-the-host) gives the cores and the interrupt CPUs.

The plan reads the interrupt CPUs one time, at the start: the effective affinity
(`/proc/irq/<n>/effective_affinity_list`) of each interrupt of the PCI device of each interface in
`/sys/class/net`. A host that shows no such interrupt, for example a container with its own network
namespace, gives no interrupt CPUs, and `Dedicated` uses each CPU in its usual order.

`Selection::Permissive` runs each worker whose placement falls back unpinned, and its report gives
the `Fallback`. `Selection::Strict` refuses a plan that falls back with
`PlanError::Refused { worker, fallback }`, before a worker starts. A worker whose binding the
system refuses then fails its start with `WorkerError::Placement`.

| `Fallback` | When |
| --- | --- |
| `OneDomain` | `Domain` on a host with one cache domain: it binds nothing |
| `NoTopology` | The host gave no CPU set, or no cache or node facts |
| `NotAllowed(cpu)` | `Exact` names a CPU that is not in the CPU set of the process, or the CPU of the kernel thread of [polled I/O](files.md#polled-io) |
| `Refused(code)` | The system refused the binding, with this error code |

`Dedicated` and `Exact` refuse with `PlanError::TooFewCpus` when there are fewer CPUs than workers.
`Exact` refuses with `DuplicateCpu` or `NoSuchCpu` for a CPU that it names two times, or that is
not below `MAX_CPUS` (4096).

### Placement on macOS and Windows

macOS has no CPU set of a thread and no CPU binding. On Windows, the runtime does not read or set
the processor group affinity of a thread. So on both, the kernel places each worker thread. The
host facts give only `online()`, the online CPUs. Each other fact is `None` or `Quota::Unknown`.

| `Placement` | With `Selection::Permissive` | With `Selection::Strict` |
| --- | --- | --- |
| `Domain`, `Dedicated` | The worker runs unpinned, with `Fallback::NoTopology` | `build()` refuses with `PlanError::Refused`, before a worker starts |
| `Exact(cpus)` | The worker runs unpinned, with `Fallback::Refused(45)` (`ENOTSUP`) on macOS and `Fallback::Refused(50)` (`ERROR_NOT_SUPPORTED`) on Windows | The start fails with `WorkerError::Placement`, whose error is `ENOTSUP` or `ERROR_NOT_SUPPORTED` |
| `Unpinned` | No binding | No binding |

### Share CPUs

One plan places the local and the movable workers together. A worker that waits for its CPU adds
that wait to the latency of each of its tasks, so a sharing of CPUs is always your choice:

- A plan whose workers and compute threads outnumber the CPUs that the process can use refuses
  with `PlanError::Oversubscribed { threads, cpus }`, before a worker starts. The CPUs are the CPUs
  of the CPU set of the process, and at most the CPU quota of its cgroup, rounded up. The plan does
  not count the [pool monitor](#the-pool-monitor) or the threads of the blocking service.
- `oversubscription(Oversubscription::Allow)` starts such a plan. The kernel then divides the time
  of the CPUs among the workers.
- On Linux 6.12 or later, each worker asks for time slices of 100 µs, so it waits less for a shared CPU. With a local
  and a movable worker on each of 4 CPUs, the p99.9 of a local echo fell from 3.3 to 1.3 ms on x64, and from 3.0 to
  1.2 ms on ARM64, for the same CPU time. A thread or a child process that a worker starts gets the slice of the host.
- The kernel thread of `FileWait::PolledOn` ([polled I/O](files.md#polled-io)) counts as one more thread. No placement
  binds a worker to its CPU, which `runtime.report().polled_cpu()` gives.
- A host that gives no CPU set, such as macOS or Windows, gives no count, so no plan refuses there.

`runtime.report().workers()[i].mode()` gives `Mode::Local` or `Mode::Movable`, and `shared()`
gives the CPUs of worker `i` that another worker of the runtime can also run on. It is empty when
no other worker runs there. An unpinned worker can run on each CPU of the process, so two unpinned
workers share each CPU. Two workers of one cache domain share the CPUs of that domain. A shared CPU
is a fact of the plan, not of the load: the workers then compete only when both are busy.

### Stay below the memory limit

Linux kills a process that needs more memory than its container has. So the runtime plans each part of that memory
that it can bound:

| Setting | Default share | What it holds | At its end |
| --- | --- | --- | --- |
| `budget` | A quarter | Tasks, driver tables, timers, buffers, and what your code [charges](capacity.md) | A spawn or an operation refuses with its reason. A task can [wait for free units](capacity.md#wait-for-free-units) |
| `socket_memory` | A quarter, or what the budget leaves | The buffers of the TCP connections in the kernel: 160 KiB for a full connection | An accept waits until a connection closes. A connect refuses with `Reason::Budget` |

The other half is for the heap of your application, the stacks and the rest of the kernel memory. No limit counts it.

- `memory_limit()` gives the smallest of the physical memory and each `memory.max` and `memory.high` on the
  cgroup v2 path of the process. macOS and Windows give `None`.
- With no container limit, the default budget is half of the physical memory. Linux then bounds the memory of all
  TCP sockets itself (`net.ipv4.tcp_mem`).
- `build()` refuses a budget and a socket memory that together are above the limit, with
  `PlanError::BudgetAboveMemory { budget, sockets, memory }`. It reads the limit one time.

```rust
use core::num::NonZeroU64;

use rsasync::capacity::Budget;
use rsasync::runtime::{Runtime, memory_limit};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // A service with much state, in a container or on a machine of 4 GiB.
    let limit = memory_limit().unwrap_or(4 << 30);
    let budget = Budget::new(NonZeroU64::new(limit / 2).ok_or("the limit is 0")?);
    // Give a clone to each library and cache, so all charges come from one total.
    let runtime = Runtime::builder().budget(budget.clone()).build()?;
    drop(runtime.shutdown());
    Ok(())
}
```

### Limit the connections

A runtime accepts only the connections that it can serve. The next clients wait in the backlog of the system until a
connection closes. `runtime.report().connections()` gives the limit:

- In a container, the default is the number of full connections that three quarters of the socket memory hold: 307 in
  256 MiB, and 1,228 in 1 GiB.
- With no container limit, the default is 3,072 for each worker, and at most three quarters of the open files that the
  process can have (`ulimit -H -n`).
- `connections(n)` sets it. The start then gives the workers the slots and the timers for that number, or it refuses
  with `PlanError::TooManyConnections`.

| Your service | Setting |
| --- | --- |
| Many idle connections, such as WebSockets | A larger number, such as `connections(10_000)`. An idle connection takes 4 KiB in the kernel. If more of them are full than the memory holds, Linux can kill the process. With [buffers of 4 KiB](tcp.md#socket-options) on the listener, a full one takes 56 KiB, not 160 KiB |
| Large transfers over a long network | A smaller number. The socket memory that the accepted connections do not need pays for larger buffers |

- A connection that one worker accepts and [gives to another](tcp.md#give-a-connection-to-another-worker) keeps its
  place.
- Close a connection that is silent for too long, as the [first service](service.md) does. At the limit, no other
  client gets a connection, also not a health probe.
- In a container, a connection starts with a receive buffer of 40 KiB and a send buffer of 16 KiB. A buffer that
  limits its stream grows while the socket memory pays for it. A size that you set on the
  [listener](tcp.md#socket-options) stays.
- The socket memory does not count UDP sockets, pipes, and the IPC connections that the process starts.

### Read the placement report

`runtime.report().workers()[i]` is the `WorkerReport` of worker `i`. Its `placement()` is a `Placed`, with
three parts:

- `request()`: what the worker asked for.
- `resolved()`: the CPUs that the plan selected, or `None` for no binding.
- `applied()`: the CPUs that the thread runs on, as the system reports them after the binding, or
  `None` if the worker runs unpinned. `fallback()` then says why.

Each set of CPUs is a `CpuSet`: `iter()` gives its CPU numbers, and `contains(cpu)` checks one.

`node()` gives the NUMA node of the CPUs of the binding, if they share one. Each worker makes its
tables and its driver after its binding, so their memory is on that node.

### Read the facts of the host

`Host::read()` gives the facts for the choice of a placement: `online()`, `allowed()`, `isolated()`,
`cores()`, `domains()`, `nodes()`, `quota()`, and `network_interrupts()`, the CPUs where an
interrupt of a network device fires. `quota()` is `Quota::Millis(n)` when the cgroup limits the
process to `n` thousandths of a CPU, and `Quota::None` when it sets no limit. A fact that the host did not
give is `None`, or `Quota::Unknown`, which is not the same as no limit. More CPUs than cores means SMT.
`host.shows_dedication()` is true when the operator gave the process fewer CPUs than are online and
no cgroup limits its CPU time, as in a Kubernetes pod with exclusive CPUs, or under `taskset`.
`Dedicated` then pins one worker to each CPU of that set. Several processes that share one
restricted set also show this, and only the operator can tell them apart.

## Random values

The runtime uses `ChaCha20Rng` from rscrypto 0.16. Import it from `rsasync::runtime` to use the same
type as the runtime. If you pass a generator between crates, use the same rscrypto version and source in both.
Each owner derives its own generator from the runtime generator. Worker `i` takes the child `worker\0\0` with
index `i`, and call `n` of `block_on` takes the child `block_on` with index `n`.

`task::generator(label)` gives a new generator that the caller owns: a child of the generator of
the owner of the thread, with `label` and the next index of that owner. So:

- No two calls share a stream, also two calls with one label.
- No task can read, predict, or replace the generator of its owner, or the generator of another
  task.
- With `seed(seed)`, two runtimes give each call the same generator again when the calls of each
  owner come in the same order. Use it to replay a run, and keep a production seed secret.
- Without a supplied seed, the runtime reads one from the operating system at each start.
  It uses `getrandom(2)` on Linux, `getentropy(2)` on macOS and `ProcessPrng` on Windows.

Derive the generators of the connections or other children of a task from its own generator with
`ChaCha20Rng::child`. `generator` refuses with `GeneratorError::NoOwner` on a thread with no
owner, and with `NoGenerator` on a `LocalOwner`, which has no generator.

```rust
use rsasync::runtime::{Runtime, WorkerId};
use rsasync::task::generator;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Runtime::builder().local_workers(2).seed([7; 32]).build()?;
    let mut handle = runtime.handle()?;
    let task = handle.spawn_on(WorkerId::new(1), || async {
        generator(b"example\0").map(|mut generator| generator.next_u64())
    })?;
    // The same seed gives the first generator of worker 1 this value in each run.
    println!("{}", task.join_blocking()??);
    Ok(())
}
```

## The blocking service

A runtime owns one bounded [blocking service](blocking-service.md), which each driver of the
runtime uses: each worker, and the driver of each `block_on`. A spawn of a child runs on it, and
so does each file call that the backend has no operation for (`Route::BlockingService`). On epoll,
for example in a container that refuses io_uring, that is each file call. On Linux and macOS, a
[file that a stream sends](tcp.md#send-a-file) also goes in its jobs. The budget of the runtime
charges the service, and `runtime.report()` does not list it. Its threads start when jobs come, as
on [Threads and memory](blocking-service.md#threads-and-memory), so a runtime that blocks on no
call starts no thread for it.

- `handle.blocking()` gives the `blocking::Submitter` of the service for your own blocking work,
  such as a name lookup. A full service gives the job back with the reason.
- `blocking(None)` starts no service. Those calls then refuse with `Reason::Blocking`, and
  `handle.blocking()` gives `None`.

CPU work that cannot yield goes to the [compute service](blocking-service.md#the-compute-service)
(`compute(config)`), whose threads the plan counts with the workers.

## Run the examples

The examples print the same results on Linux and macOS.
`standard_futures`, `movable_only`, `mixed_mode`, and `tokio_port` also run on Windows.
Each example but `tokio_port` ends by itself, and reports its shutdown with no live debt.
The three local examples run one task on worker 0.

- `cargo run --locked -p local_only` keeps task state in an `Rc` across file, TCP, UDP and IPC waits.
  It shows partial progress, buffer reuse after success and failure, a dropped receive and resource cleanup.
  After the task ends, the example removes its private directory, including the [IPC lock file](ipc-streams.md#the-lock-of-the-path).
- `cargo run --locked -p standard_futures` combines its I/O with
  `rsasync::task::join` and `rsasync::task::select`. Its join borrows data on the stack of the
  task, and its select abandons a receive. It shows partial progress, and the reuse of a lease
  after a failure.
- `cargo run --locked -p movable_only` and `cargo run --locked -p mixed_mode` run movable workers, and a local
  worker with them in the second one: see [Run the examples](mixed-mode.md#run-the-examples) of
  the mixed-mode page.
- `cargo run --locked -p tokio_port` is a server that runs until Ctrl-C: see
  [Port a Tokio application](tokio-port.md#run-the-example).
- `cargo run --locked -p process_supervision` supervises two children with piped standard streams. It
  needs `sh`, `tee`, `sleep`, and `kill` on the host. The steps are:
  1. Register a stream of `SIGINT` with `Escalation::After(1)`, so a second interrupt ends a stuck
     process.
  2. Spawn each child with `ChildOptions::new().tree(Tree::New).end(End::Kill)`. The child leads its own
     process group, so a Ctrl-C at the terminal reaches only the supervisor.
  3. Write 256 KiB to each child while both of its outputs drain, in one join. That is 4 times the
     capacity of a Linux pipe, so there a write before the reads would wait forever.
  4. Send `SIGINT` to the example itself with `kill -s INT`, as Ctrl-C does.
  5. On the interrupt, send `SIGTERM` to the tree of each child. Kill the tree of a child that
     still runs after 1 s. One child obeys `SIGTERM`, and one child ignores it.

The expected output of `local_only`:

<!-- The same text as `EXPECTED` of `examples/local_only/src/main.rs`. Edit both. -->
```text
file: wrote 11 bytes and made them durable
file: an exact read of 16 bytes stopped at the end of the file after 11 bytes: "hello world"
file: the same buffer then read 5 bytes: "world"
file: closed and removed the file
tcp: the receive gave 8 of the 11 sent bytes: "hello wo"
tcp: the same buffer then received the rest: "rld"
tcp: after a dropped receive, the next receive gave "late"
tcp: closed both streams and the listener
udp: a receive into 4 bytes gave "ping", truncated: true
udp: the same buffer then received "pong", truncated: false
udp: closed both sockets
ipc: the server received "hello" from a peer of this user: true
ipc: closed both streams and the listener
state: one Rc kept the 13 notes of the task on worker 0
shutdown: 0 tasks cancelled, 0 operations of debt, grace period expired: false
```

The expected output of `standard_futures`:

<!-- The same text as `EXPECTED` of `examples/standard_futures/src/main.rs`. Edit both. -->
```text
join: a send and a receive ran together, and the receive gave "hello", as the stack data of the task says
partial: a receive into 4 bytes gave "hell"
partial: the same buffer then received the rest: "o"
select: the timer came first, and the receive with no data dropped
select: the next receive on the same stream gave "after"
failure: a send after the half-close gave BrokenPipe and its lease back
failure: the same lease then sent "again" on a new stream
shutdown: 0 tasks cancelled, 0 operations of debt, grace period expired: false
```

The expected output of `process_supervision`:

<!-- The same text as `EXPECTED` of `examples/process_supervision/src/main.rs`. Edit both. -->
```text
interrupt: the stream of SIGINT is ready, and a second SIGINT ends the process
io: the child that obeys SIGTERM took 262144 bytes while its stdout and stderr drained
io: its stdout gave 262144 bytes and its stderr gave 262144 bytes, each the same as the input: true
io: the child that ignores SIGTERM took 262144 bytes while its stdout and stderr drained
io: its stdout gave 262144 bytes and its stderr gave 262144 bytes, each the same as the input: true
interrupt: kill -s INT sent SIGINT to this process, and the stream reported it
stop: the child that obeys SIGTERM ended by signal 15 before the deadline of 1s
stop: the child that ignores SIGTERM ran on to the deadline of 1s, and the kill ended it by signal 9
shutdown: 0 tasks cancelled, 0 operations of debt, 0 children run on, grace period expired: false
```

In its shutdown line, "children run on" is `worker.kept()`.

## Stop a runtime

Call `runtime.shutdown()` to stop both modes and get one `Shutdown` report.
**No worker exits while any runtime task remains.** A poll that never returns prevents shutdown.
To finish application work gracefully, signal and join those tasks before you call `shutdown()`.

1. The runtime refuses new tasks with `Reason::Closed` and returns the future or factory.
2. A factory that its worker did not call yet ends with `JoinError::Cancelled` and never runs.
3. It requests cancellation in both modes. Workers drop cancelled futures at a poll boundary.
4. Each worker continues to drive I/O while another worker still needs it.
   All workers share one deadline on the [runtime clock](clocks.md#the-clock-of-the-runtime).
   The grace period starts at the shutdown request.
5. At the deadline, workers close remaining resources, cancel outstanding operations and kill children with `End::Kill`.
   Each worker waits for terminal release of its operations. A deadline cannot release a buffer while the kernel can use it.
6. The runtime joins the workers, stops the compute and blocking services and joins the [pool monitor](#the-pool-monitor).

| Report | Meaning |
| --- | --- |
| `report.expired()` | The grace period ended while an operation of a worker still ran |
| `report.movable_cancelled()` | The movable tasks that the shutdown cancelled |
| `report.compute()` | The compute service result, or `None` if the runtime had no compute service |
| `report.blocking()` | What the teardown of the blocking service did, or `None` with no service |
| `worker.outcome()` | How the thread of the worker ended: `Joined`, `Failed`, or `Panicked` |
| `worker.cancelled()` | Local tasks that shutdown cancelled, including queued factories that never ran |
| `worker.debt()` | The operations that still ran at the end of the grace period. Each one ended before the shutdown returned |
| `worker.detached()`, `worker.resets()` | On Linux, the closes of streams that returned with a pending [zero-copy release](tcp.md#close-with-a-pending-release), and the resets that ended such a wait. For a movable stream, the worker of its last zero-copy send counts them |
| `worker.sent()` | The bytes that dropped sends had sent when the shutdown closed their resources, counted from the start of the shutdown: of the resources of the tasks of the worker, and of each movable resource whose send started on the worker. A count that a send or a half-close already gave you with [`WriteFailed`](tcp.md#a-failed-write-direction) is not in it. With `Failed` or `Panicked`, 0 |
| `worker.kept()` | The children with `End::Keep` that still ran at teardown. On Unix, the driver no longer reaps them. On Windows, the driver closed its process handles. See [End policy](processes.md#end-policy-and-teardown). |

`report.workers()` gives one entry for each worker, in the order of their indexes.

Dropping the runtime uses zero grace and gives no report. The same task and operation waits apply.
The services discard queued jobs and wait for running jobs to return. A job that never returns prevents cleanup.
