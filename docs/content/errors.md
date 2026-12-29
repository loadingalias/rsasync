# Errors

Each fallible operation of rsasync gives a small typed error. This page names each public error and
its recovery.

## Rules for each error

- Match the type and its variant. The `Display` text and the Rust type path are not stable
  identities, so do not match them.
- The name tells what you get. A `Refused` gives your value back with the `Reason`. `SpawnRefused`,
  `driver::Refused`, `blocking::Refused` and `xdp::Refused` are one type, `rsasync::Refused`: `reason`
  gives the cause, and `into_inner` gives your value back. A `Reason` tells why a call was refused. Each other error is
  an `Error`, or has the name of its call or of its state, such as `JoinError` and `Closed`.
- A refusal keeps no new runtime charge.
  `TrySendError` and `SendError` hold the value of a send.
  On refusal, `Lease::from_owner` drops the owner and `Pool::with_arena` drops the arena.
- `?` turns the refusal of a `Send` value into a `Box<dyn Error + Send + Sync>`. A refused close gives
  only its `Reason`, and the resource closes as at its drop.
- `Error::source` gives the cause of an error that has one: `capacity::Exhausted` for a budget
  refusal, and the `io::Error` for a failure of the system.
- No allocation of runtime state aborts the process. Each operation that allocates a table, queue,
  slot, shared state, task, registration, or handle that rsasync keeps can refuse, and a refusal of
  the allocator is one of its refusals: `Allocation`, or `io::ErrorKind::OutOfMemory` for a driver.
  The start of a runtime refuses each of its allocations with `Cause::Allocation`, also those of
  its report.
- Some caller values can abort on allocation failure. These include `Budget::new`, `InjectedClock::new`,
  `Lease::from` on a heap backing and the first split of a heap backing.
  Batch containers, paths and returned reports or lists can also abort.
  Use `Budget::try_new` to receive `AllocError` if the budget allocation fails.
  The standard library can abort when it starts a runtime or blocking thread.
  On macOS it can also abort on the first lock of a `std::sync::Mutex`.
- A refusal of `rsasync::task` and its text need no allocation, so a report completes when the
  allocator refuses each request.
- The `Debug` form of each error of `rsasync::task`, `rsasync::channel`, and `rsasync::blocking`,
  and of `driver::Refused`, shows no output, value, job, or panic message.

## Buffers

The errors of `rsasync::buffer` (see [Buffer ownership](buffer-ownership.md)).

| Error | When | Recovery |
| --- | --- | --- |
| `AllocError` | [`Lease::from_owner`](buffer-ownership.md#lease-the-bytes-of-a-different-owner) could not allocate the reference count and dropped the owner | Keep an independent owner before the call if you need the bytes after refusal |
| `PoolError::Layout` | The slot size is 0, or the memory of the pool is too large for its allocations | Give a slot size above 0, or fewer slots |
| `PoolError::Budget(Exhausted)` | The budget cannot charge the slots, their entries, and the shared state of the pool | Give a larger budget, or fewer or smaller slots |
| `PoolError::Allocation` | The allocator did not give the memory of the pool | Give fewer or smaller slots, or make the pool when memory is free |
| `PoolEmpty` | No slot of the pool is free | Acquire again after the last backing, lease, or view of a slot drops |

## Tasks

The errors of `rsasync::task` (see [Tasks](tasks.md)).

| Error | When | Recovery |
| --- | --- | --- |
| `task::Error::Zero` | `LocalOwner::new` got 0 slots | Give at least 1 slot |
| `task::Error::TooLarge` | More than 2^16 slots | Give fewer slots |
| `task::Error::Budget(Exhausted)` | The budget cannot charge the tables of the owner | Give a larger budget or fewer slots |
| `task::Error::Allocation` | The allocator did not give the memory of the owner | Give fewer slots, or make the owner when memory is free |
| `SpawnRefused` with `Reason::NoSlot` | Each slot of the owner holds a live task | Join or cancel a task, or use `spawn_local_waiting` |
| `SpawnRefused` with `Reason::Budget(Exhausted)` | The budget has fewer free units than the task | Free units, or spawn a smaller future |
| `SpawnRefused` with `Reason::Allocation` | The allocator did not give the memory of the task | Spawn again when memory is free, or run the future in place |
| `SpawnRefused` with `Reason::Closed` | `block_on` is at its end and cancels its tasks, or it failed and drops them | Do the work in the root future, or before the end |
| `SpawnRefused` with `Reason::NoOwner` | No `block_on` runs on this thread | Spawn from the root future or from a task |
| `SpawnRefused` with `Reason::NoWorker` | `Handle::spawn_on` names no worker of the runtime | Use an index below `handle.workers()` |
| `SpawnRefused` with `Reason::NoPool` | The runtime of this thread or of the handle has no movable worker | Build it with `movable_workers(n)` |
| `GeneratorError` | `generator` found no owner, or an owner with no generator | See [Runtime](runtime.md#random-values) |
| `JoinError::Panicked(Panic)` | A poll of the future, or its drop, panicked | `Panic::into_payload` gives the payload. The other tasks continue |
| `JoinError::Cancelled` | A cancel was requested, or `block_on` ended before the task | Spawn the work again if you need its output |
| `JoinError::OwnerFailed` | `block_on` ended with a panic, or its driver failed, before the task ended | Spawn the work again. The owner can run `block_on` again |

## Runtime

The errors of `rsasync::runtime`, on Linux (see [Runtime](runtime.md)).

| Error | When | Recovery |
| --- | --- | --- |
| `StartError` | `Builder::build` failed. `cause()` gives a `Cause`, and `cleanup()` the `Outcome` of each worker that started. `Cause::Blocking` says that the blocking service did not start | See [A failed start](runtime.md#a-failed-start) |
| `PlanError` | A setting is invalid, a strict placement falls back, or the plan needs more CPUs or memory than the process has | See [Placement](runtime.md#placement), [Share CPUs](runtime.md#share-cpus) and [Stay below the memory limit](runtime.md#stay-below-the-memory-limit) |
| `BlockOnError` | `Runtime::block_on` got no task tables (`Owner`) or timers (`Timers`), and polled no root. Or its driver did not start (`Start`, with the `driver::Error`) or failed (`Driver`) | See [Run the calling thread with block_on](runtime.md#run-the-calling-thread-with-block_on) |
| `GroupError` | `Handle::tcp_group` or `Handle::udp_group` started no group: `Budget`, `Allocation`, or `Channel` for the state of the start, or `Spawn`, `Refused`, `Bind`, or `Ended` with the worker | See [Bind one socket on each worker](runtime.md#bind-one-socket-on-each-worker). Each member that bound closed |
| `HandleError::TooMany` | `Builder::handles` handles exist | Drop a handle, or give a larger limit |

## Channels

The errors of `rsasync::channel` (see [Channels](channels.md)).

| Error | When | Recovery |
| --- | --- | --- |
| `channel::Error::Zero` | The capacity is 0 | Give a capacity of at least 1 |
| `channel::Error::TooLarge` | The capacity is too large for the topology or for one allocation | Give a smaller capacity |
| `channel::Error::Budget(Exhausted)` | The budget cannot charge the slots | Give a larger budget or a smaller capacity |
| `channel::Error::Allocation` | The allocator did not give the memory | Give a smaller capacity, or make the channel when memory is free |
| `TrySendError::Full(value)` | No slot is free, or a reservation has no slot left | Send the value later, or use the waiting send |
| `TrySendError::Closed(value)`, `SendError(value)` | The channel is closed | Terminal: keep or drop the value, and stop the sends |
| `TryRecvError::Empty` | No value is ready | Receive later, or use the waiting receive |
| `TryRecvError::Closed`, `Closed` | The channel is closed, and no value is left | Terminal: stop the receives |
| `Aborted` | The receiver aborted an SPSC channel before the publication of a reservation | Terminal: the channel dropped the values of the reservation |
| `ReserveError::Full` | Fewer slots are free than the reservation asks for | Reserve later |
| `ReserveError::Closed` | The channel is closed | Terminal: stop the reservations |
| `ReserveError::TooLarge` | The reservation asks for more slots than the capacity | Reserve at most the capacity |

## Blocking service

The errors of `rsasync::blocking` (see [Blocking service](blocking-service.md)).

| Error | When | Recovery |
| --- | --- | --- |
| `Error::Config` | A limit of `Config` is 0 or too large | Give each limit a value in its range |
| `Error::Budget(Exhausted)` | The budget cannot charge the service, its queue, and its stacks | Give a larger budget, or fewer threads, jobs, or stack bytes |
| `Error::Allocation` | The allocator did not give the memory of the service or of its queue | Give fewer jobs, or start the service when memory is free |
| `Error::Thread(io::Error)` | The system did not start a thread | Read the `io::Error`, and give fewer threads or a smaller stack |
| `Refused` with `Reason::Full` | Each job slot is in use | Take the job back, and submit it after a job returns |
| `Refused` with `Reason::Budget(Exhausted)` | The budget cannot charge the job and its result | Submit it after a charge returns |
| `Refused` with `Reason::Allocation` | The allocator did not give the memory of the job or of its result | Take the job back, and submit it when memory is free |
| `Refused` with `Reason::Ended` | The service stopped | Terminal: run the job in another place |
| `Failed::Ended` | The service stopped before the job ran, and the job dropped | Run the work again in another place |
| `Failed::Panicked` | The job panicked. The panic hook reported it | Correct the job. The service continues with the next job |

## Timers and clocks

The errors of `rsasync::timer`, `rsasync::clock`, and `rsasync::time` (see [Timers](timers.md),
[Clocks](clocks.md), and [Physical time](physical-time.md)).

| Error | When | Recovery |
| --- | --- | --- |
| `timer::Error::Resolution` | The resolution is 0, or longer than `u64::MAX` nanoseconds | Give a resolution in that range |
| `timer::Error::Capacity` | The memory of the capacity is larger than the address space | Give a smaller capacity |
| `timer::Error::Budget(Exhausted)` | The budget has less free capacity than `Timers::memory` | Give a larger budget or a smaller capacity |
| `timer::Error::Allocation` | The allocator did not give the memory of the timers | Give a smaller capacity, or make the storage when memory is free |
| `timer::Reason::Full` | Each place of the storage holds a timer | Insert after a timer expires or is cancelled |
| `timer::Reason::Range` | The deadline is after `Timers::latest` | Give an earlier deadline, or a storage with a longer range |
| `timer::Reason::Closed` | The storage is closed | Terminal: stop the inserts |
| `timer::Reason::Domain` | The deadline is on another clock domain than the storage | Give a deadline on the domain of the storage |
| `timer::Closed` | The storage closed before the timer expired | Terminal: the timer does not fire |
| `clock::Unsupported` | The target has no native clock for the domain, or no raw clock (`RawClock::new` on a target other than Linux) | Use a domain that the target has, or inject a clock |
| `time::TimeError::DomainMismatch` | The values are on different clock domains | Compare values of one domain |
| `time::TimeError::Overflow` | The result is out of the range of its type | Give values with a result in range |
| `time::TimeError::UnknownBound` | The operation needs an uncertainty bound, and the bound is unknown | Use a source that gives a bound |

## Driver

The errors of `rsasync::driver`, on Linux (see [Driver-only use](driver-only.md)). An operation
that the kernel ran and that failed gives the `io::Error` of the kernel.

| Error | When | Recovery |
| --- | --- | --- |
| `Error::Refused(io::Error)` | The kernel or its policy refuses io_uring (`EPERM` or `ENOSYS`), and `Config::backend` requires `Backend::IoUring`. On Windows, the IoRing probe refuses the ring, and `Config::backend` requires `Backend::IoRing`: the error is the `HRESULT` of the step that refused it ([IoRing files](iocp.md#ioring-files)). `Config::backend` requires a backend that the target does not have: on Linux one other than `Backend::IoUring` and `Backend::Epoll`, on macOS one other than `Backend::Kqueue`, and on Windows one other than `Backend::IoRing` and `Backend::Iocp`. The error then has the kind `Unsupported` | Allow io_uring for the process, for example in the seccomp profile of the container or in `kernel.io_uring_disabled`, or remove the requirement: the driver then runs [epoll](epoll.md). On Windows, remove the requirement of `Backend::IoRing`: the driver then runs its files on the port. Require a backend of the target, or no backend |
| `Error::Config` | A limit of `Config` is 0 or above what the kernel takes | Give each limit a value in its range |
| `io::Error` of the kind `InvalidInput` from `Driver::wait_until` | The deadline is not an instant of the domain of the clock that you gave. The driver did not wait | Make the deadline from `clock.now()` of the same `NativeClock` (see [Wait until a deadline](driver-only.md#wait-until-a-deadline)) |
| `Error::System(io::Error)` | Another failure of the system. The kind `OutOfMemory` means that the allocator did not give the tables of the driver | Read the `io::Error`. For `OutOfMemory`, give smaller limits, or start the driver when memory is free |
| `Error::Unsupported(Features)` | The kernel has no feature of these, which `Config::require` required | Run on a kernel with each feature, or remove the requirement and use the route that `Driver::report` gives |
| `io::Error` of the kind `Unsupported` from `Driver::sync` or a durable write, on macOS | The file system has no `F_FULLFSYNC`, or for `SyncMode::Ordered` and `WriteMode::Ordered` no `F_BARRIERFSYNC`. The driver made no weaker sync | Keep the file on a file system that has the call, such as APFS, or select the other level when its guarantee is enough |
| `Refused` with `Reason::Operations` | Each operation slot is in use | Turn the driver until an operation ends, then submit again. A `close` of `rsasync::local` or `rsasync::movable` that gives it closes the resource as at its drop, which needs no slot, and gives no report |
| `Refused` with `Reason::Queue` | The submission queue is full | Turn the driver, then submit again |
| `Refused` with `Reason::Resources` | Each resource slot is in use | Close a resource, then try again, or give the driver more with `Config::resources` |
| `Refused` with `Reason::Resource` | The descriptor or the child is not one that this driver owns | Do not use it with this driver: it closed, or another driver owns it. `Driver::close_child` gives the `Child` back |
| `Refused` with `Reason::NoDriver` | A call of `rsasync::local` or `rsasync::movable` with no driver that it can use: no runtime owner, a `task::LocalOwner`, a driver of `block_on` that did not start, or a call in a destructor that a turn of the driver runs | Make the call in a task or the root of a `Runtime`. A drop needs no call: it closes the resource. For a failed start, read the `BlockOnError` |
| `Refused` with `Reason::Buffers` | The driver has no provided buffers | Call `Driver::provide`. For a local type, give the runtime `receive_buffers(...)` |
| `Refused` with `Reason::NotPipe`, `Reason::Direction` | The descriptor is not a pipe, or its direction is wrong | Give a pipe end with the direction of the adoption |
| `Refused` with `Reason::NotTcp` | `Driver::adopt_stream` got a descriptor that is not a connected TCP socket | Give a connected TCP socket. The refusal gives the descriptor back, open |
| `Refused` with `Reason::Busy` | `Driver::release_stream` or `local::TcpStream::detach` got a stream with an operation that runs or waits, with a state that a later operation takes, or with a pending [zero-copy release](tcp.md#request-a-zero-copy-send). A send or a half-close of a stream whose send queue holds bytes, and an admission while another send runs or waits, also give it | Release a stream before its first operation, for example at once after the accept, or close it. For a send queue, wait with `poll_settled` for its last offset first (see [Send in order through a queue](tcp.md#send-in-order-through-a-queue)) |
| `Refused` with `Reason::Full` | The send queue of the stream has no room for the region, the file range, or the [record](kernel-tls.md#use-kernel-tls-on-a-stream) | Wait with `poll_room`, with a length of 0 for a file range. Then admit it again |
| `Refused` with `Reason::Failed` | The write direction of the stream failed, so its send queue admits nothing | Read the error and the bytes that went with `Driver::accepted`, then close the stream. A [file range](tcp.md#send-a-file) can also cause the error |
| `io::Error` with the code `ENODATA` from `Driver::accepted` or a wait for the send queue | A file ended before the [range](tcp.md#send-a-file) that the stream sends | Close the stream, because the peer waits for the missing bytes. Take the length of the range from the file, and do not truncate the file while a stream sends it |
| `io::Error` of the kind `Unsupported` from `Driver::file_range`, `local::File::range`, or `movable::File::range` | The file has `Cache::Direct`, whose transfers cannot start at each byte | Open the file with `Cache::Buffered` for the range |
| `Refused` with `Reason::Unsupported` | The operation does not apply to this resource or backend. An [epoll zero-copy send](epoll.md#zero-copy-sends) needs a known send counter and `SO_ZEROCOPY`. A [record with its content type](kernel-tls.md#use-kernel-tls-on-a-stream) needs the send keys in the kernel. | Use an available operation. For a refused zero-copy send, recover the payload with `into_inner()` and use an ordinary send. |
| `Refused` with `Reason::Alignment` | A direct-I/O buffer, length, or offset is not aligned | Align each one to the `Alignment` of the file |
| `Refused` with `Reason::Register` | epoll did not take the descriptor, for example at the limit of `fs.epoll.max_user_watches`. On macOS, [kqueue](kqueue.md) refused the registration. On Windows, the association of a socket with the [port](iocp.md) failed, for example for a socket that another port holds, or the end of that association at `Driver::release_stream` failed | The refusal gives the descriptor back, open, or the stream at a release. Close other resources, or raise the limit. On Windows, give a socket that no other runtime uses |
| `Refused` with `Reason::Blocking` | The operation needs the blocking service, and it has none or it refused | Give a service with `Driver::use_blocking`, or keep the service of the runtime (`Builder::blocking`). `Driver::report` gives the route of each call |
| `Refused` with `Reason::Allocation` | The allocator did not give the memory of the operation, such as its job on the blocking service | Try again when memory is free |
| `Refused` with `Reason::Budget` | The budget refused the memory of a movable operation, the state that its direction keeps after a dropped operation, or the memory of a send queue (`set_send_limits`, and the first `admit_file` or `admit_record` of a stream). On Linux, also when the runtime has no [socket memory](runtime.md#stay-below-the-memory-limit) for a connect or an adoption | Try again when the budget has room, or give the runtime a larger budget, or smaller `SendLimits`. For a connect, close a connection, or raise `socket_memory`. A drop of the resource needs no memory. On Linux, the refusal resets streams that closed with a pending [zero-copy release](tcp.md#close-with-a-pending-release) |
| `Refused` with `Reason::NotChild` | `Driver::adopt_pidfd` got a descriptor that names no unreaped child of this process: the descriptor of another process, of a reaped child, or no process descriptor | Give the process descriptor of a child of this process that nothing reaped. The refusal gives the descriptor back, open |
| `Refused` with `Reason::NoGroup` | `Tree::Made`, and the child does not lead its process group | Make the child lead a group in its hook (`setsid` or `setpgid`), and adopt it after the hook ran. The refusal gives the child back |
| `Refused` with `Reason::Access` | `Driver::adopt_process` got a handle that names no process or lacks `SYNCHRONIZE`, `PROCESS_QUERY_LIMITED_INFORMATION`, or `PROCESS_TERMINATE`, or a Job Object handle that lacks `JOB_OBJECT_QUERY` or `JOB_OBJECT_TERMINATE` | Open or duplicate the handle with that access. The refusal gives both handles back, open |
| `Refused` with `Reason::NoJob` | `Driver::adopt_process` got a Job Object that does not hold the child | Put the child in the job before it runs, for example while it is suspended. The refusal gives both handles back, open |
| `Ended` | The driver ended before the operation gave its result | Keep the driver driven until each future takes its result |
| `ControlError` | A call of the `Control` of a driver under controlled delivery changed nothing: `OtherDriver`, `NoCompletion`, `Full`, `NoCode`, or `NoRegistration` | See [Control calls](controlled-delivery.md#control-calls) |
| `SignalError::Fault`, `Uncatchable`, `Invalid` | No stream can take the signal | Use another signal |
| `SignalError::Full` | Each of the 64 streams of the process is in use | Close a stream, then try again |
| `SignalError::Escalation` | An `Escalation::After` on a signal whose default action does not end the process | Register the signal with `Escalation::Never` |
| `SignalError::Allocation` | The allocator did not give the memory of the stream | Register the stream when memory is free |
| `SignalError::NoDriver` | `rsasync::local::signal` found no driver on its thread | Register the stream in a task or the root of a `Runtime` |
| `SignalChildError::Reaped` | The driver reaped the child, so no process has its identity for the driver | Take the status with `Child::wait` |
| `SignalChildError::OtherDriver` | Another driver spawned or adopted the child | Signal the child through that driver |
| `SignalChildError::NoTree` | A tree call on a child with no process tree (`Tree::Alone`) | Spawn with `ChildOptions::tree(Tree::New)`, give a tree that your hook made with `Tree::Made`, or signal the child alone |
| `SignalChildError::System(io::Error)` | The system refused the signal, for example a number that is not a signal | Read the `io::Error` |
| `Incomplete` | An exact read ended before the end of its buffer | Continue at the offset of the read plus `Incomplete::read` |
| `WriteFailed` | A `send_all` failed after some bytes, or a send whose future dropped failed. So the framing of the stream is unknown | Close the stream. The `io::Error` has the kind of the kernel error. `WriteFailed::of` finds it there, and `WriteFailed::sent` gives the `SendCount` (see [A failed write direction](tcp.md#a-failed-write-direction)) |

## I/O trait adapters

The traits of [`rsasync::adapter`](io-traits.md) give each error as an `io::Error`. `io::Error::get_ref` gives the inner error, and `downcast_ref` its type.

| Error | When | Recovery |
| --- | --- | --- |
| The kind `OutOfMemory` with a `buffer::PoolError` | The budget or the allocator refused a buffer of the adapter. No byte is lost | Call again when the budget has room, or give the runtime a larger budget |
| The kind `Other` with a `driver::Refused<()>` | The driver refused an operation | Read `Refused::reason`, and see [its row](#driver) |
| The kind `Other` with a `driver::Ended` | The driver ended before a file operation gave its result | Keep the runtime until each adapter drops |
| The kind `WriteZero` | The file took no byte of a write | Read the offset with `FileAdapter::into_inner` |
| Another error | The system refused the operation. For a staged write, the error comes from the next write, flush, or close | See [Close a TCP adapter](io-traits.md#close-a-tcp-adapter) and [Read and write a file](io-traits.md#read-and-write-a-file) |

## Capacity

The errors of `rsasync::capacity` (see [Capacity](capacity.md)).

| Error | When | Recovery |
| --- | --- | --- |
| `Exhausted` | The budget has fewer free units than the request | Request again after a release, wait with `Budget::acquire`, or give a larger budget |
| `NotCharged { refunded, charged }` | A refund is larger than the units that the credit charged | Correct the refund: it is a defect of the caller |
| `AllocError` from `Budget::try_new` | The allocator did not give the memory of the budget | Make the budget when memory is free |
| `AboveBound` | A wait asks for more units than the bound of the budget | Ask for at most the bound: no release can make such a wait end |
