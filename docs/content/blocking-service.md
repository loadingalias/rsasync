# Run blocking work on the blocking service

Some host calls block their thread, for example a name lookup through the system resolver or a
host trust check that reads the system trust store. Run such a call on the blocking service, so
that no task or driver thread waits for it. The service has a bound of threads, which start when
jobs come, and a bound of jobs. Its submission is public, so the application and each library can share one
service. The type is `rsasync::blocking::Service`.

The service needs the `std` feature (on by default) and a target where `std` starts threads. It
needs no scheduler and no driver, so an application on another runtime can take it with
`default-features = false, features = ["std"]`, and its build has no driver. The driver uses it too, for a file call that the kernel has no
ring operation for, for each file call on [epoll](epoll.md) and [kqueue](kqueue.md), for each
file call with no overlapped form on [IOCP](iocp.md#files), and for each file call that the I/O
ring does not have on [IoRing](iocp.md#ioring-files): see
[Length and space](files.md#length-and-space). On Linux and macOS, a
[file that a stream sends](tcp.md#send-a-file) goes in its jobs too.

## Blocking work or CPU work

Select the service by what the job waits for:

| The job | Service | Why |
| --- | --- | --- |
| Waits for the host: a name lookup, a host trust check, a blocking system call | The blocking service | Its threads sleep in the call, so they cost little CPU. The plan does not count them, and a runtime makes one by default |
| Uses the CPU and cannot yield: a hash of a large file, a compression, a parse of a large document | The [compute service](#the-compute-service) of a runtime | Its threads run on the CPUs of the workers, so the plan counts them. You admit it explicitly |
| Uses the CPU and can yield | A task | A movable task moves to an idle worker, and a local task yields at its checkpoints |

Neither service is a second runtime: each one runs only the jobs that you submit, and no job runs
a task. No job is cancelled, because no closure can be made to stop: a long job holds its thread
until it returns.

## Start a service and submit a job

`Service::new` makes the service. A thread starts when a job finds no idle thread, so a process
that submits no job starts no thread. `Service::submitter` gives a `Submitter`, which each library
can clone and keep. `Submitter::submit` never waits: it admits the job and gives its `Waiter`, or
it refuses and gives the job back. `Service::teardown` joins each thread.

By default, each thread has the Rust name `rsasync-blocking`.
To keep the name that your trace uses, call `Service::named(&budget, config, "file-worker")`.
This name also applies to threads that start later. The operating system can shorten it in its tools.

```rust
use core::num::NonZeroU64;
use std::net::ToSocketAddrs as _;

use rsasync::blocking::{Config, Service};
use rsasync::capacity::Budget;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let budget = Budget::new(NonZeroU64::new(4 << 20).unwrap());
    // 2 threads of 256 KiB of stack each, and at most 8 jobs at one time.
    let service = Service::new(&budget, Config::new().threads(2).jobs(8).stack(256 << 10))?;
    let submitter = service.submitter();

    // A name lookup blocks in the system resolver, so it runs on the service.
    let mut lookup = submitter.submit(|| "localhost:443".to_socket_addrs().map(Iterator::count))?;
    let addresses = lookup.wait_blocking()??;
    assert!(addresses > 0);

    // The teardown joins each thread.
    let report = service.teardown();
    assert_eq!((report.running(), report.dropped()), (0, 0));
    Ok(())
}
```

`Config` holds the limits:

| Setting | Default | Limits | Meaning |
| --- | --- | --- | --- |
| `Config::threads` | 4 | 1 to 65 535 | The most threads. A thread that starts stays until the service ends |
| `Config::started` | 0 | 0 to `threads` | The threads that `new` starts at once. Each other thread starts when a job finds no idle thread. Start them all when the failure of a start must show in `new`, or when the first jobs must not wait for a start |
| `Config::jobs` | 64 | 1 to 2^27 | The jobs that the service admits at one time, in its queue and on its threads together |
| `Config::stack` | 2 MiB | Not 0 | The bytes of stack of each thread |

`Service::new` and `Service::named` can return these errors. An error keeps no charge, and no thread of the service remains.

| Error | Cause |
| --- | --- |
| `Error::Config` | A limit is 0 or too large, or `started` is above `threads` |
| `Error::Name` | The name supplied to `Service::named` contains a zero byte |
| `Error::Budget` | The budget has fewer free units than the service, its queue, and its stacks |
| `Error::Allocation` | The allocator did not give the memory of the service or of its queue |
| `Error::Thread` | The system did not start a thread of `Config::started`. The service joins the threads that started before it returns |

## Submit a job from a library

Each closure `FnOnce() -> R` that is `Send + 'static` is a job. A library can also make its own job
type with the `Job` trait. A refusal then gives back the input of the job, for example the host
of a lookup or a command that the library must keep:

```rust
use std::io;
use std::net::{SocketAddr, ToSocketAddrs as _};

use rsasync::blocking::{Job, Submitter};

/// A name lookup of a networking library. A refusal gives its host back.
struct Resolve {
    host: String,
    port: u16,
}

impl Job for Resolve {
    type Output = io::Result<Vec<SocketAddr>>;

    fn run(self) -> Self::Output {
        Ok((self.host.as_str(), self.port).to_socket_addrs()?.collect())
    }
}

/// Resolves `host` on the service of `submitter`, and waits on this thread for the addresses.
fn resolve(
    submitter: &Submitter,
    host: String,
    port: u16,
) -> Result<Vec<SocketAddr>, Box<dyn core::error::Error>> {
    match submitter.submit(Resolve { host, port }) {
        Ok(mut lookup) => Ok(lookup.wait_blocking()??),
        // The refusal gives the lookup back, so the error can name its host.
        Err(refused) => {
            let reason = refused.reason();
            Err(format!("{}: {reason}", refused.into_inner().host).into())
        }
    }
}
```

A submission refuses with `Refused`, which holds the job and its `Reason`. A refusal keeps no
charge:

| Reason | Cause | What to do |
| --- | --- | --- |
| `Reason::Full` | Each job slot is occupied | Try again after a job returns, or report the overload |
| `Reason::Budget` | The budget has fewer free units than the job and its result | Free memory in the budget, or report the overload |
| `Reason::Allocation` | The allocator did not give the memory of the job or of its result | Try again when memory is free, or report the overload |
| `Reason::Ended` | The service stopped | Do not submit again. No later submission can succeed |
| `Reason::Thread(kind)` | No thread of the service lives, and the system did not start one: `kind` is its error, for example `WouldBlock` at a limit of threads | Try again later, or start a thread in `new` with `Config::started`, so that the failure shows there |

## Wait for the result

A `Waiter` gives the result of its job in two forms. `Waiter::wait` gives a future, so a scheduler,
another executor, or your own loop can poll it. A drop of that future keeps the result for a later
wait. `Waiter::wait_blocking` waits on the current thread. Both give `Result<R, Failed>`:

| Result | Cause |
| --- | --- |
| `Ok(output)` | The job returned `output` |
| `Err(Failed::Ended)` | The service stopped before the job ran, so the job dropped. A wait after the waiter took the result also gives it |
| `Err(Failed::Panicked)` | The job panicked. The panic hook reported the panic, and the thread dropped its payload and runs the next job. With `panic = "abort"`, a panic ends the process instead |

On Linux and macOS, `Waiter::wait_blocking_until(deadline, clock)` waits on the current thread
until the result or an absolute deadline of a `NativeClock`. One kernel timer ends the wait, with no
thread: `timerfd` on Linux, and `kqueue` on macOS. With `Suspend::Advances`, the time of a suspend
counts, so the wait ends at the first run of the thread after a resume past the deadline. A signal
does not move the deadline. It gives `Result<R, WaitError>`: `Failed(failed)` as above, `Expired`
when the deadline came first, `Foreign` with no wait for a deadline of another clock domain, and
`Timer(kind)` with no wait when the system gave no timer. After `Expired`, the job runs on, and a
later wait takes its result.

## Drop a waiter

No job is cancelled, because a running closure cannot be made to stop. A drop of the waiter ends
only your interest in the result. The job runs until it returns, and it holds its job slot until
then. Its result then drops on the thread of the service, still under the charge of the job. A
panic in that drop does not end the thread. Thus a job that never returns holds its slot for the
life of the service, and each such job leaves one job slot less for other jobs.

## Stop the service

`Service::teardown` stops the admission of jobs and joins each thread:

- Each later submission gives `Reason::Ended`.
- A thread drops each job of the queue that it takes after the stop, and the waiter of that job
  gives `Failed::Ended`. A submission that races the stop can admit its job and then drop it in the
  same way.
- A job that runs when the teardown starts runs until it returns, and the teardown waits for it.
  So a job that never returns stops the teardown.

The `Teardown` report gives three counts:

| Count | Meaning |
| --- | --- |
| `Teardown::running()` | The jobs that ran when the teardown started. The teardown waited until each one returned |
| `Teardown::dropped()` | The jobs of the queue that did not run |
| `Teardown::started()` | The threads that started in the life of the service. The teardown joined each one |

Only the teardown joins the threads. A drop of the service also stops it and drops the jobs of the
queue, but it does not wait: each thread ends after its running job returns.

## Threads and memory

The service starts the threads of `Config::started` in `Service::new`. It starts each other
thread when a job finds no idle thread, up to `Config::threads`. A job whose waiter has its result
leaves its thread idle, so the next job takes that thread. A thread that starts stays until the
service ends.

With no live thread, a submission whose thread the system does not start refuses with
`Reason::Thread`. While a thread lives, a start that fails only delays the job: a live thread takes
it after its job.

The service charges its memory to the `Budget` of `new` before it allocates (see
[Capacity](capacity.md)). It charges each stack in `new`, also of a thread that starts later, so a
start never needs more of the budget:

| Charge | Units | Ends |
| --- | --- | --- |
| The service and its queue | Their size in memory | When the service, each submitter, and each thread are gone |
| The stack of each thread | `Config::stack` | When that thread ends, also after a drop of the service with no teardown. The stop of the service ends the charge of each thread that did not start |
| Each job | The size of the job in memory | When the job returns |
| The result of each job | The size of the result in memory | When the job ended and the waiter dropped |

The budget does not count what a job allocates, the stack that it uses, or a rounding of the stack
size by the platform. Keep headroom in the budget for them, or charge them in your own code.

`Service::threads`, `Service::jobs`, and `Service::stack` give the limits of a running service, so
that a host can put its threads and its stack memory in its plan.

## The compute service

A runtime starts a compute service only when you give `Builder::compute(config)`. It is the
same bounded service with its own threads (`rsasync-compute`), and the runtime places it in its
plan:

- The plan counts its threads with the local and the movable workers. A plan whose workers and
  compute threads outnumber the CPUs of the process refuses with `PlanError::Oversubscribed`,
  unless `oversubscription(Oversubscription::Allow)` allows it (see
  [Share CPUs](runtime.md#share-cpus)).
- `runtime.report().compute_threads()` gives its most threads. Each one runs unpinned on the CPUs of
  the process, so `shared()` of each worker gives each CPU of that worker.
- `handle.compute()` gives its `Submitter`. A full service gives the job back with
  `Reason::Full`. A task waits for the result with `waiter.wait().await`, so its worker runs other
  tasks meanwhile.
- `runtime.shutdown()` cancels the tasks and joins the workers first. Then it ends the compute
  service, and it waits for each job that runs. `Shutdown::compute()` gives the teardown: the jobs
  that ran (`running()`) and the queued jobs that did not run (`dropped()`), whose waiters give
  `Failed::Ended`.

```rust
use rsasync::blocking::Config;
use rsasync::runtime::Runtime;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Runtime::builder()
        .local_workers(2)
        .compute(Config::new().threads(2).jobs(16))
        .build()?;
    let handle = runtime.handle()?;
    let compute = handle.compute().expect("the runtime has a compute service");
    let mut sum = compute.submit(|| (0..1_000_000_u64).sum::<u64>())?;
    assert_eq!(sum.wait_blocking()?, 499_999_500_000);
    let report = runtime.shutdown();
    assert_eq!(report.compute().map(|teardown| teardown.dropped()), Some(0));
    Ok(())
}
```
