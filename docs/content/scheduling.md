# Scheduling

A local owner runs its tasks in turns (see [Tasks](tasks.md)). This page tells you what one turn
does, how the poll budget keeps one busy task from the others, and what the owner cannot stop.

## The turn of an owner

`block_on` runs turns until the root future gives its output. Each turn does a bounded amount of
work, and then the next turn starts:

1. The owner polls the root future if a wake came for it.
2. It takes the tasks that other threads woke. The list holds at most one entry for each task slot.
3. It polls each task that was ready when the turn started, once, in the order of their wakes. A
   task that a poll wakes again waits for the next turn.
4. If the owner has a timer storage (see [Timers](timers.md#timers-of-a-task)), it fires at most 64
   due timers. When more are due, they fire in the turns that follow, and the owner does not wait.
5. When a task is ready or more timers are due, it turns its driver with no wait: one bounded turn,
   as `Driver::turn` does. On io_uring, the turn submits the pushed entries, and it enters the
   kernel when the kernel holds deferred work for the ring (the task-run flag). Thus a receive
   whose data came completes while other tasks keep the owner busy. On epoll, kqueue, and IOCP, an
   owner with ready tasks looks at its events at most each 10 µs.
6. When nothing is ready, the owner waits in one call of its driver. The call first does the work
   that the polls left, such as a close, and it does not wait if that work makes a task ready. The
   wait submits the pushed entries in its one entry of the kernel, so an owner that waits after each
   turn enters the kernel once for each turn. A wake, a completion, or a request of another thread
   ends the wait. With a waiting timer, the wait ends at the latest at the start of the tick of that
   timer, and the wake delay of the operating system comes on top of it. The call then takes the
   completions, and the next turn polls their tasks. An owner with no driver parks its thread.

A turn never waits until a batch is full. A burst of data, or a close of the peer, completes its
operation in the turn that takes its completion. Only the wait of a local owner on io_uring can
delay a completion, as the next section says.

## The wait of a local owner on io_uring

A sleep and its wake cost CPU time, on the thread of the owner and on the thread that wakes it. So
an owner with nothing ready measures the CPU time of its thread for each completion, and it uses the
wait that costs the least. There is no setting:

| Wait | What the owner does | Where it can cost the least |
| --- | --- | --- |
| Sleep, the default | Sleeps until the next completion | Most loads |
| Look | Looks at the completion queue for at most 2 µs, and then sleeps | One or two connections whose next request comes at once |
| Gather, on Linux 6.12 or later | Sleeps for 5 µs, even when completions come, and takes them together. When none came, sleeps until the next one | A burst of datagrams |
| Gather with 16 or more running file operations | Sleeps until an eighth of them ended, at most 8, or for 2 µs for each, at most 128 µs | 32 or more reads of a fast drive at one time |

- A gather delays a completion or a wake by at most its time. The owner starts to gather only when
  this saves at least a ninth of its CPU time for a gather of three or more completions, and else a
  quarter.
- The longer gather applies only after 1,024 completions in a row that ended file operations. So a
  scan delays at most one request or wake of the same owner in 1,024 completions by more than 5 µs.
- An idle owner uses no CPU time. A timer that is due within the time of a gather gives a plain sleep.
- A movable worker and an owner on another backend always sleep. An owner also sleeps while
  [the limit of a file wait](driver-only.md#wake-latency-of-a-wait) applies.

The best wait depends on the load and on the host. The table compares the same code with only the
sleep (first) and with this rule (second), for one owner on two EC2 hosts with Linux 7.0 and the
client on the same host. Each number is the mean of 4 to 9 runs:

| Load | Measure | c8i.4xlarge, x86_64 | c8g.4xlarge, ARM64 |
| --- | --- | --- | --- |
| UDP, bursts of 32 datagrams at half of the capacity | CPU time for each datagram | 1,557 → 1,536 ns | 1,902 → 1,480 ns |
| The same bursts | p99 of the latency | 81 → 80 µs | 124 → 93 µs |
| TCP, two connections with one request of 64 bytes at a time | Round trips each second | 181,000 → 224,000 | 231,000 → 229,000 |
| TCP, 1,000 connections, 100,000 requests each second | CPU time for each request | 6.44 → 6.42 µs | 6.05 → 5.92 µs |

The next table gives the CPU time and the p99 of each random 4 KiB direct read of a local NVMe drive, on two EC2 hosts
with Linux 7.0. Each number is the mean of 3 runs. At a depth of 16 or less, the owner sleeps:

| Reads at one time | i7ie.2xlarge, x86_64 | c8gd.4xlarge, ARM64 |
| --- | --- | --- |
| 32 | 3.92 → 3.37 µs, p99 326 → 340 µs | 2.42 → 1.92 µs, p99 179 → 181 µs |
| 64 | 3.73 → 2.30 µs, p99 623 → 664 µs | 2.02 → 1.59 µs, p99 303 → 307 µs |

## The turn of a movable worker

A movable worker of a [runtime](runtime.md#spawn-movable-work) is a local owner whose root future
runs the movable pool. In each poll of that root, the worker polls at most 256 movable tasks, one
full queue. It polls its tasks in the order in which they became ready, also those that another
thread spawned or woke on it. So tasks that are always ready hold back no other task. When the
worker has no ready task, it steals. Each task poll has a [poll budget](#poll-budget). When
the worker polled 256 tasks, its owner runs steps 2 to 5 above, and the pool runs again. When the
worker found no task, it waits as step 6 says, until a wake, a spawn, or another worker ends the
wait. Only a worker that waits is idle. A worker that runs a local task is not idle, so a wake of
the pool goes to a worker that waits, and that worker can steal the movable tasks of the busy one.

On Linux and macOS, the movable workers share one queue of the readiness events of their sockets. One worker
reads it at a time. A worker that runs tasks looks there when it turns its driver. A worker with no
task reads it before it steals. While few workers run, one that wakes for a task takes that task first. A
worker that goes idle waits at the queue when no other one does. So an event wakes one worker, and each
worker can take it. One look takes the events of about 60 µs of work, by the mean time of the polls of its
worker, and at most 64. The others stay for the next worker that looks.

A wake of another worker costs CPU time. So a worker wakes an idle one only for work that waits long
enough:

- The tasks behind its next one hold more than 10 µs of work, by the same mean time. While two workers run,
  the limit is 30 µs, and with more it is 60 µs, because each of them can come for the tasks with no wake.
- For 50 µs, at least two tasks waited behind each measured poll. One waiting task can be enough when
  the running task does at least 0.5 µs of work between operations. A system call alone does not count.
  If the task that woke it did less than 0.5 µs of measured work, two tasks must still wait.
- Its look took as many events as it can, so more can wait. While another worker is idle, that is two or more:
  one event alone wakes no other worker. The next event then waits for the end of that poll, at most about 2 ms.
- It stole a task, and no worker reads the queue. This wake needs a mean poll of 10 µs or more for each worker
  that runs. With shorter polls or more workers, one of them soon looks there with no wake.
- A task that no worker polled yet is behind its next one. The mean time tells nothing of such a task, so
  a worker makes this wake at most one time in 50 µs.

When two tasks exchange values on different workers, each operation can move cache lines between CPUs.
The pool samples the work between operations on an rsasync MPMC channel.

| Measured work | What the pool does |
| --- | --- |
| Both tasks below 0.5 µs | The pool tries to keep the pair on one worker. Other pairs can run on idle workers. |
| The longer task from 0.5 µs to below 4 µs | A receive can look again in the next poll before it waits. With at most eight slots, a send can look again in the same poll. |
| Receiver at or above 4 µs | When few values remain, the receiver takes at most one per poll. Other receivers can take the next values. |

An idle worker can also steal a new task or one that calls the system.
A channel from another crate can wake a task without reporting work between operations.
The worker still uses its mean poll time to estimate the work behind its next task.
If only one task waits, that estimate alone cannot trigger the 50 µs wake.
A loop over ready values can keep the worker until [the poll ends](#what-the-owner-cannot-stop).

A worker that parks at the same time can miss the wake. The first worker then runs the tasks, or the
monitor moves them within its bound. So a load of few short tasks runs on fewer workers than the pool has.
That saves wakes, and the load can take longer.

## CPU time of a movable request

Over a network, the movable TCP echo uses less CPU for each request than the multi-thread runtime of Tokio 1.54.1.
Each cell gives the movable echo, then Tokio, as the median of 12 windows of 4 s:

| Host | Connections | Requests/s | CPU (µs) | p99 (µs) | p99.9 (µs) |
| --- | ---: | ---: | ---: | ---: | ---: |
| c8g.4xlarge (ARM64) | 1,000 | 100,000 | 9.36, 12.40 | 343, 347 | 433, 435 |
| c8g.4xlarge (ARM64) | 10,000 | 450,000 | 8.94, 10.58 | 240, 267 | 637, 4,637 |
| c8i.4xlarge (x64) | 1,000 | 100,000 | 14.45, 17.73 | 402, 422 | 524, 559 |
| c8i.4xlarge (x64) | 10,000 | 450,000 | 10.54, 11.61 | 266, 382 | 1,737, 4,915 |

Each server had 16 workers, one for each CPU of its host, and one task for each connection.
A client on another host sent requests of 1,024 bytes at a fixed rate and got each reply.
The CPU time is that of the whole host with its interrupts. Each host ran io_uring on Linux 7.0.0-1021-aws.
Hosts of one type differ. On three c8i.4xlarge hosts, Tokio used 1.09 to 1.17 times the CPU of the movable echo at
450,000 requests/s.

The gain comes from fewer wakes, so a longer handler makes it smaller. With a handler of 50 or 200 µs, both use the
same CPU. With 4 workers over loopback and a handler of 50 µs at 20,000 requests/s, the median is 75 µs and the p99
128 µs, against 74 and 133 µs with Tokio 1.55.0. With 50 µs at 50,000 requests/s over a network, the median, the p99
and the p99.9 are within 3% of Tokio. Tokio is faster at one load on 4 workers: with 15 µs at 100,000 requests/s, the
median is 39 µs, against 35 µs.

On Linux 6.12 or later, each worker asks for [time slices of 100 µs](runtime.md#share-cpus). The kernel can wake a
worker on the CPU of another one. With the default slice of 2.8 ms, the p99.9 of the network load with 50 µs was up to
2.2 ms.

## CPU time of a local request

With each worker on the CPU of one network queue, the local TCP echo serves more requests than single-threaded
Tokio 1.54.1 runtimes, one for each CPU. Each cell gives the local echo, then Tokio, as the median of 3 windows of 4 s:

| Host | Requests/s at saturation | Cycles at 250,000 requests/s | p99 at 250,000 requests/s (µs) |
| --- | ---: | ---: | ---: |
| c8g.4xlarge (ARM64) | 328,917, 309,040 | 17,136, 18,432 | 324, 324 |
| c8i.4xlarge (x64) | 446,062, 397,754 | 19,532, 21,852 | 233, 342 |

Each server had two workers and 1,000 connections, with requests of 1,024 bytes over a network. The cycles are those
of both CPUs for each request, with their interrupts. The echo receives with
[`recv_selected`](driver-only.md#one-multishot-receive-for-each-stream).

The lead comes from the [steering of the listener group](runtime.md#keep-each-connection-on-the-cpu-of-its-packets).
A Tokio server that sets `SO_INCOMING_CPU` on its listeners gains as much. With the queues that the host starts with,
the group does not steer. Eight workers then used 0.98 and 0.99 times the CPU of Tokio at 450,000 requests/s.

## Where a spawned task starts

Each operation of a movable task runs at the driver of the worker that starts it, until the
operation ends. So the worker that polls a task first also takes the completions of its first
operations. A spawn on a movable worker selects that worker:

| Call | The first poll |
| --- | --- |
| `task::spawn_movable(future)` | On this worker, after its current poll, or on an idle worker that takes it first |
| `task::spawn_movable_spread(future)` | On a parked worker, which the spawn wakes at once. With no parked worker, on this worker |

A spawn on another thread starts its task on a movable worker that looks for work. With no such
worker, it wakes the first parked one, and else the next worker in turn gets the task.

Use `spawn_movable_spread` for a task that keeps operations for a long time, such as the task of
each connection of an accept loop. With `spawn_movable`, each connection of the loop starts at the
driver of the loop while the other workers are parked. That driver then holds the operations of
each connection in its bounded table (`Config::operations`). Use `spawn_movable` for a short task
that this worker can poll next, such as the handler of one request. A spread costs a system call that
wakes another worker, and the task moves to another core.

No other worker takes the task from the worker that the spread selected, until that worker
runs. This matters in an accept loop: after its spawn, the worker of the loop is idle, and
it would otherwise take the task back before the parked worker wakes.

## A task that waits for a busy worker

A movable task that becomes ready on a worker goes to the queue of that worker, which polls it
next. When that worker holds its thread in a long poll, the task does not wait for that poll while
another worker of the pool is parked. A pool of two or more movable workers has one more thread,
the [monitor](runtime.md#the-pool-monitor). It finds a worker that held its thread for a millisecond while
a task waits there, and it wakes a parked worker at once. That worker
takes the older half of the queue, and at least its head task. So a ready task waits at most about
2 ms for a busy worker, plus the wake delay of the operating system. An idle worker that looks for work
leaves the one ready task of another worker there for one to three microseconds, because its memory is
near that worker. When the task still waits then, the idle worker takes it.

The monitor uses less than 0.5% of one CPU:

- While two or more workers run, or while work starts more than about 2,000 times each second, it looks at the
  workers 1,000 times each second. That takes 2 to 5 ms of CPU.
- With less work, as in a server with 1,000 requests each second, it sleeps on Linux. The worker that runs then sets a
  timer of the kernel before its first task, and it stops the timer before it parks. That takes about 1 µs of CPU.
  On macOS and Windows, the monitor looks as with two workers.
- In an idle pool, it uses no CPU.

These numbers come from AWS hosts with 16 vCPUs of Neoverse V2 and Granite Rapids, and Linux 7.0. A pool of
one movable worker has no monitor, because no other worker can take its tasks.

A completion of an operation of the pool does not wait for its whole home poll either, and neither
does a [timer](timers.md#timers-of-a-task). The monitor also looks at the driver of each worker. When a
worker that is not parked did not turn its driver for a whole millisecond, the monitor wants that
driver harvested, and it wakes a parked worker for it. The first other worker that turns its own driver
or parks takes the completions of the busy driver and fires the due timers of the busy worker. Each
one then wakes its task on that worker. When more of them are ready than one turn takes, the next
worker that turns its driver takes the rest. Until the busy worker turns its driver, the monitor wants
it again each millisecond. So while another worker is free, a due timer waits at most about 2 ms for a
busy worker.

On an AWS host with 16 Neoverse-V2 vCPUs and Linux 7.0, a movable echo server with 4 workers at
100,000 requests each second held its worker for 10 ms before 1% of its responses. Its latency at
p99 was 5.2 ms, against 10.9 ms with no harvest, and 9.5 ms for the same server on Tokio's
work-stealing runtime. At p999 it was 10.2 ms, against 18.6 ms and 10.4 ms. With one worker held,
the other three ran at about 90%, so the tasks that a harvest moves also wait in their queues.
Under these stalls, the harvest added about 8% to the user instructions of the runtime for each
request. With no stall, the CPU of each request was 2% to 3% above a pool with no harvest.

- The busy worker and the harvester never use one driver at one time. For each use of its driver,
  a worker pays two stores and one load, with no read-modify-write and no fence on Linux. The
  harvester pays a `membarrier` call for each harvest. On macOS and Windows, each side makes a
  fence. On Windows, the harvester takes the packets of the port of the busy worker.
- On Linux, a harvest needs the `membarrier` call (Linux 4.14 or later), which a filter of system
  calls can refuse. With no such call, no harvest runs, and completions and timers wait for their busy home.
- On Linux, the runtime registers the process for `membarrier` when it builds its pool, so no
  harvest waits for the registration. In a process that already runs other threads, the kernel
  then waits for a grace period of RCU, a few milliseconds, one time for each process. A process
  with no other thread when the runtime builds its pool pays no such wait. With the registration
  done, a completion at a held worker reached its task within 2.3 ms in each of 600 runs (p50
  1.6 ms) on an AWS EC2 c8i.2xlarge (8 vCPUs, Intel Xeon 6) with Linux 7.0.
- The ring of a movable worker has no single issuer and no deferred task work, so the kernel posts
  a completion while its worker runs. The ring of a local worker keeps both.
- A local worker keeps the thread-per-core rule: only it takes the completions of its driver, and
  a long poll of one of its tasks delays its other tasks, their completions and their timers.

Keep each poll short: give CPU work that cannot yield to the
[compute service](blocking-service.md#the-compute-service), and a blocking call to the
[blocking service](blocking-service.md).

## Poll budget

Each poll of a task, and of the root future, has a budget of runtime leaves. A runtime leaf is a
future of rsasync that waits for the runtime:

- an I/O call, such as a receive, a send, or the wait for a child process, also when it ends at once;
- a send or a receive of a channel, also the one-shot receive of a job of the blocking service;
- a wait for a permit of `rsasync::capacity`;
- a timer of `rsasync::timer`.

Each leaf that becomes ready in the poll spends one unit. A send that finds less than a quarter of an MPMC
channel free spends 32, so its task yields before the channel is full. A leaf that gives `Pending` spends
nothing. When no unit is left, the next leaf wakes its task and gives `Pending` one time, with no
change of its state. The owner then polls the other ready tasks before that task, and the next
poll has a full budget again. Thus a task that loops on operations that are always ready, for
example a receive from a channel that always has values, yields its thread.

The budget is `rsasync::task::DEFAULT_POLL_BUDGET`, 128 leaves. `LocalOwner::set_poll_budget`
sets another value for the later polls of the owner. A movable task with long operations gets fewer
leaves: as many as fit in about 10 µs, by its measured polls, and at least 4.

## What the owner cannot stop

The owner cannot preempt a poll. The budget is not a guarantee of fairness:

- Code that uses no runtime leaf runs until its poll returns. A loop that computes, or that waits
  on a future of another library, keeps the thread until it gives `Pending` or ends.
- A blocking call blocks the owner and each of its local tasks. A ready movable task goes to a
  parked worker within about 2 ms ([a task that waits for a busy worker](#a-task-that-waits-for-a-busy-worker)).
  Run blocking host work on the bounded blocking service (see [Blocking service](blocking-service.md)).

A long computation that must share the thread calls `rsasync::task::yield_now().await` between its steps.

## The measured value

The default comes from a measurement, `benches/poll_budget.rs`, on two EC2 hosts with Ubuntu 26.04
(`7.0.0-1016-aws`): c8i.4xlarge (x86_64) and c8g.4xlarge (aarch64), on 2026-11-15. For each budget,
one task loops on a send and a receive of one SPSC channel, both always ready. The measurement
gives two values:

- The cost of each operation of the loop, alone on the owner: a smaller budget yields more often.
- The delay from a send on another thread, every 100 µs, to the poll of the task that receives it,
  while the loop runs: a larger budget keeps the thread longer.

| Budget | x86_64 ns per operation | x86_64 delay p50 / p99 (µs) | aarch64 ns per operation | aarch64 delay p50 / p99 (µs) |
| --- | --- | --- | --- | --- |
| 16 | 11.97 | 0.6 / 0.8 | 15.85 | 0.7 / 0.9 |
| 32 | 11.24 | 0.6 / 0.9 | 14.78 | 0.8 / 1.1 |
| 64 | 10.86 | 0.8 / 1.3 | 14.19 | 1.0 / 3.6 |
| 128 | 10.65 | 1.2 / 1.9 | 13.89 | 1.4 / 2.5 |
| 256 | 10.56 | 1.8 / 3.3 | 13.75 | 2.4 / 4.4 |
| 512 | 10.52 | 3.3 / 6.1 | 13.67 | 4.2 / 8.1 |
| 1024 | 10.49 | 5.7 / 12.2 | 13.64 | 8.0 / 15.4 |
| No limit | 10.47 | none: the receiver never runs | 13.64 | none: the receiver never runs |

The rule selects the smallest budget whose cost is within 2% of no limit. On both hosts that is
128: 1.7% above no limit on x86_64 and 1.8% on aarch64, with a p99 delay of 1.9 µs and 2.5 µs. A
budget of 64 costs 3.7% and 4.0%. A leaf that does more work for each poll than this channel makes
the yield a smaller part of its cost. To run the measurement on your host, run
`cargo bench --locked -p rsasync --bench poll_budget` from the repository root on a quiet host.
