# Drive the I/O driver yourself

Use `rsasync::driver::Driver` to run completion I/O from your own event loop.
You own the loop and decide when to submit, wait and stop.

See [TCP](tcp.md), [UDP](udp.md), [IPC streams](ipc-streams.md), [pipes](pipes.md), [files](files.md),
[child processes](processes.md) and [signals](signals.md) for the operations on each resource.

The `driver` feature is on by default and enables `std`. The driver runs on Linux and Windows on
x86_64 and aarch64, and on macOS on aarch64. Linux uses io_uring or [epoll](epoll.md) if the
kernel refuses io_uring. macOS uses [kqueue](kqueue.md). Windows uses an
[I/O completion port](iocp.md) for sockets, named pipes, child processes and console events.
For TCP and UDP with a dedicated pool, see [Registered I/O](iocp.md#registered-io).
Where available, an [I/O ring](iocp.md#ioring-files) handles file reads, writes and syncs.
The [Intel macOS](platform-support.md#macos) and [iOS](platform-support.md#ios) builds link the kqueue driver.
Neither target has run evidence.

The driver needs no `local` feature and starts no helper thread.
Before Linux 6.9, a change of the length of a file runs on your
[blocking service](blocking-service.md), on epoll and kqueue each file call does, on IOCP each
file call with no overlapped form does, and on IoRing each file call that the ring does not have
does. `Driver::report` gives the features of the kernel and the
route of each such call before the first operation: see the [capability report](capability-report.md)
and [Length and space](files.md#length-and-space).

## Run the example

The program in `examples/driver_only` of the repository uses only the public API of the driver. Its
loop polls a future again only after the future woke its waker. It prints one line for each of
these outcomes:

- The capability report: 0 helper threads, and the route of `set_file_len`. The program gives the
  driver a [blocking service](blocking-service.md). The driver uses it only for a call whose route is
  `Route::BlockingService`.
- File, TCP, and UDP I/O on owned buffers. Each operation takes its buffer, and its future gives the
  buffer back, also after a failure.
- A receive gives its completion to the waker of its latest poll, not to an earlier waker.
- Partial progress: an exact read that ends at the end of the file, a TCP receive into a buffer that
  is smaller than the data, and a datagram that a small buffer truncates. The same buffer then takes
  the next bytes.
- `Operation::cancel` on a waiting receive: the future gives `ECANCELED` and the buffer, and the next
  receive uses that buffer.
- A dropped receive and a dropped accept. A drop ends the interest, and the driver keeps the buffer
  until the kernel ends the operation. The next receive gets the bytes.
- On Linux, a close while a [zero-copy send waits for its release](tcp.md#close-with-a-pending-release).
  The close returns, the loop waits at most until `Turn::deadline()`, and the turn after the drain
  limit resets the connection. The release then gives the payload back.
- Close of each resource. Then teardown cancels 0 operations, because no operation of the driver
  still runs.

The manifest enables the driver without the scheduler.

```toml
[target.'cfg(all(any(target_os = "linux", target_os = "macos", target_os = "ios"), any(target_arch = "x86_64", target_arch = "aarch64")))'.dependencies]
rsasync = { path = "../..", default-features = false, features = ["driver"] }
```

On Linux or macOS, run the example from the root of the repository.

```sh
cargo run --locked -p driver_only
```

On Linux 7.0, it prints this text:

<!-- The same text as `EXPECTED` in examples/driver_only/src/main.rs. Edit both. -->
```text
report: 0 helper threads; set_file_len route: Ring
file: wrote 11 bytes and made them durable
file: an exact read of 16 bytes stopped at the end of the file after 11 bytes: "hello world"
file: set the length to 5, and the length is 5
file: the same buffer then read 5 bytes: "hello"
file: closed and removed the file
tcp: the receive woke its current waiter 1 time and its earlier waiter 0 times
tcp: the receive gave 8 of the 11 sent bytes: "hello wo"
tcp: the same buffer then received the rest: "rld"
tcp: the cancelled receive gave ECANCELED and its buffer back
tcp: the same buffer then received "again"
tcp: after a dropped receive, the next receive gave "late"
tcp: closed the listener after a dropped accept
tcp: closed both streams; Closed::sent() gives [Settled, Settled]
tcp: a zero-copy send sent 4096 bytes, and the close returned before its release; a drain limit waits: true
tcp: after the drain limit, the release gave the 4096 bytes back
udp: a receive into 4 bytes gave "ping", truncated: true
udp: the same buffer then received "pong", truncated: false
udp: after a dropped receive, the next receive gave "late"
udp: closed both sockets
driver: teardown cancelled 0 operations and kept 0 children
driver: teardown counted 1 close with a pending release and 1 reset
blocking service: teardown found 0 running jobs and dropped 0 jobs
```

On macOS and before Linux 6.9, the first line ends with `set_file_len route: BlockingService`.
The blocking service changes the length of the file. macOS does not print the two lines of the
zero-copy send and the line of the count of teardown. The other lines stay the same.
On Linux and macOS, `cargo xtask test` runs the steps and checks the output.

On Linux and macOS, `cargo tree --locked -p driver_only -e features` shows `rsasync feature "driver"` and
`rsasync feature "std"`, and no `local` feature. On Linux, macOS, and
Windows, `cargo tree -p rsasync --no-default-features --features driver -e normal` shows only `rstypes` and
`rssocket`.
A build of the whole workspace unifies the features of its packages, so the build with no scheduler
is the build of the package alone: `cargo build --locked -p driver_only` or `cargo run --locked -p driver_only`.
`cargo xtask check` lints that build alone, for the host or for its `--target`.

## The contract

The driver is the home of each operation that it accepts, from the submission to the terminal
event of the operation. Only the terminal event releases the buffer and the charge of the
operation. You keep the driver driven until that event, also after you drop or forget the future of
the operation. The future can move to another thread; the driver stays on the thread that created
it.

For a zero-copy send on [UDP](udp.md#request-a-zero-copy-send) or [TCP](tcp.md#request-a-zero-copy-send), a send result frees the write direction.
A promised release notice keeps the payload and its charge with the driver until that notice arrives.

Each resource and each child belongs to the driver that made it, also after it moves to another
thread. Use it only with that driver. Another driver refuses it and changes nothing: an operation
and `Driver::close_child` give `Refused` with `Reason::Resource` and the value, before each other
refusal, a call that gives an `io::Result` gives an error of the kind `NotFound`, and a signal of a
child gives `SignalChildError::OtherDriver`.

| Call | What it does |
| --- | --- |
| `Driver::new(Config)` | Starts the driver and allocates its bounded memory one time. When the allocator refuses, it gives `Error::System` of the kind `OutOfMemory`. If the kernel or its policy refuses io_uring, for example in a container with the default seccomp profile, it runs [epoll](epoll.md), or it gives `Error::Refused` when `Config::backend` requires io_uring |
| `Driver::report()` | What the driver found and applied when it started: the [capability report](capability-report.md) |
| `Driver::turn()` | One bounded turn that never blocks. It takes the requests of other threads, submits, enters the kernel only when there is work for it, and takes up to `Config::completions_per_turn` completions from the ring. It gives the completion of each operation to its future. The bound and `Turn::completed()` also count the completions of the driver itself, such as cancel results |
| `Driver::turn_before_wait()` | Takes ready completions and leaves submissions for the next wait. If work remains, call `turn()` to submit before you run it |
| `Turn::more()` | Work remains. Turn again before you wait |
| `Turn::deadline()` | On Linux, the earliest drain limit for [TCP](tcp.md#close-with-a-pending-release) or [UDP](udp.md#close), or `None`. Wait at most until that instant, then turn again |
| `Driver::wait()` | Blocks in the kernel until a completion is ready, or a request or a wake from another thread comes. A handled signal also ends the wait, with no completion. The kernel runs its deferred work during the wait. By default, a pending file operation on io_uring limits each kernel entry to 250 µs. See [Wake latency of a wait](#wake-latency-of-a-wait) |
| `Driver::wait_until(deadline, clock)` | Blocks as `wait()` does, but at most until `deadline`, an instant of the `NativeClock` `clock`. See [Wait until a deadline](#wait-until-a-deadline) |
| The wake descriptor (`AsFd` of the driver) | Becomes readable when work comes: a completion, deferred work of the kernel, or a request or a wake from another thread. On io_uring, the first `as_fd()` registers it. Some kernels signal deferred work only one time; see [Drive it from another reactor](#drive-it-from-another-reactor) |
| `Driver::wake_handle()` | A `WakeHandle` that any thread can use to make the wake descriptor readable and to end a wait. A turn takes a wake that came before it |
| `Driver::teardown()` | Cancels each running operation, drives until each terminal event, closes each resource, and reports the cancelled operations |

## Drive it from your own loop

Turn while work remains, and wait when no work remains:

<!-- The same text as the doctest of `rsasync::driver`. Edit both. -->
```rust
use rsasync::driver::{Config, Driver};

let mut driver = Driver::new(Config::new())?;
// Submit operations here, and keep their futures.
loop {
    let turn = driver.turn()?;
    if !turn.more() {
        driver.wait()?;
    }
    // Stop when your work is done.
}
```

A turn stops at its bound. If more completions are ready, `Turn::more()` gives `true`, and the next
turn gives them. So a turn always returns soon, and your loop can do other work between turns.

A loop that only waits in the driver pays nothing for the wake descriptor. On io_uring, the driver
registers that descriptor only when you ask for it with `as_fd()`. Without it, the kernel signals
no descriptor at a completion, and no turn reads one.

A wake of another thread, and a handled signal, write that one descriptor. So a wake reaches a
host reactor at once, and it ends a wait. Select one way to wait for a driver. A loop that uses
`as_fd()` and also calls `wait()` still works, but the kernel then signals the descriptor at each
completion, so a wait can end one time more with no new work.

### Wait until a deadline

A loop with timers waits for its I/O and for its next timer in one call. `Driver::wait_until` ends
at a completion, at a request or a wake from another thread, at a handled signal, or when the
deadline passed. The kernel ends the wait, so the driver starts no timer thread.

```rust
use core::time::Duration;

use rsasync::clock::NativeClock;
use rsasync::driver::{Config, Driver};
use rsasync::time::{Deadline, Suspend};

let clock = NativeClock::new(Suspend::Pauses)?;
let mut driver = Driver::new(Config::new())?;
loop {
    let turn = driver.turn()?;
    // 1. Poll the futures of your operations.
    // 2. Take the work that other threads gave to this loop.
    // 3. Run each timer that is due, and find the deadline of the next one.
    let next_timer = Deadline::at(clock.now().checked_add(Duration::from_millis(250))?);
    if !turn.more() {
        driver.wait_until(next_timer, clock)?;
    }
    // Stop when your work is done.
}
```

| Case | What `wait_until` does |
| --- | --- |
| No work before the deadline | It returns when the deadline passed |
| The deadline passed before the call | It takes the pushed entries and returns, with no block |
| A completion comes first | It returns then. The next turn gives the completion to its future |
| Another thread calls `WakeHandle::wake` | It returns then, also when the wake came before the wait and after the last turn |
| A handled signal comes | It returns then. Call it again with the same deadline: the time does not start again |
| The deadline is not an instant of the domain of `clock` | It gives an error of the kind `InvalidInput`, and it does not wait |

Rules for the loop:

- Read the clock after each return. The wait can end before the deadline with no work for you.
- Take the work of other threads after the turn and before the wait. A turn takes each wake that
  came before it. A wake that comes after the turn ends the wait.

The timed wait has the same form on io_uring, epoll, kqueue, and IOCP. Each backend sets one kernel
timer in nanoseconds, so a wait with no work ends at its deadline, never before it. The clock of
the deadline counts the time: with `Suspend::Advances`, a suspend during the wait counts, except
where the table gives a limit.

| Backend | Timer of the wait | Limit |
| --- | --- | --- |
| io_uring, Linux 6.12 and later | An absolute timeout on the clock of the deadline: `CLOCK_MONOTONIC`, or `CLOCK_BOOTTIME` for `Suspend::Advances` (`IORING_ENTER_ABS_TIMER` with `IORING_REGISTER_CLOCK`). The capability report gives `Feature::AbsoluteTimer` | None |
| io_uring, earlier kernels | The time that is left, on `CLOCK_MONOTONIC` | With `Suspend::Advances`, a suspend during the wait ends the wait late by the time of the suspend |
| epoll | A `timerfd` on `CLOCK_MONOTONIC`, or `CLOCK_BOOTTIME` for `Suspend::Advances`. The driver keeps the timer armed across wakes for the same clock and deadline | None |
| kqueue | An absolute `EVFILT_TIMER` on `mach_absolute_time`, or `mach_continuous_time` for `Suspend::Advances`, with `NOTE_CRITICAL`, so macOS adds no coalescing delay | None |
| IOCP and IoRing | A high-resolution waitable timer, set to the time that is left. Its wait completion packet ends the wait of the port, so the wait does not end at the tick of the system timer (15.6 ms by default). This timer counts no time in a low-power state, so for `Suspend::Advances` a second timer at the system time of the deadline ends the wait at a resume after the deadline. A timer that ends before the deadline, for example at a change of the civil time, sets both timers again | None |

### Wake latency of a wait

While a thread waits, the kernel can put its CPU in a deep idle state. A deep state takes longer
to wake: C6 of an Intel Xeon server takes 190 µs. The kernel selects the state from its estimate
of the sleep, and the next timer of the CPU limits that estimate. So a wait that ends at a device
completion can end later than the device.

On io_uring, `FileWait::Bounded` is the default. While a file operation runs, the driver sets a
250 µs limit on each kernel wait. The timer limits the idle states that the kernel selects.
If the timer expires first, the driver waits again. It keeps the original deadline.
An idle driver or a driver with only socket operations sets no file timer.

On Linux, use `Config::new().file_wait(FileWait::Host)` if the host limits wake latency on every
CPU that runs the driver. This also works on CPUs without deep idle states.
The driver omits the file timer and keeps the caller's deadline.
It never changes the power settings. Without a host limit, a deep idle state can delay a completion.

A host administrator can limit wake latency for both file and network operations.
Record the current limit before you change it. These commands exclude idle states with a wake latency above 1 µs on CPU 1.

```sh
limit=/sys/devices/system/cpu/cpu1/power/pm_qos_resume_latency_us
previous=$(cat "$limit")
echo 1 | sudo tee "$limit"
```

The CPU can then use more power while idle. Restore the limit with `echo "$previous" | sudo tee "$limit"` when the application stops.

On an i7ie.2xlarge VM, a loop pinned to CPU 1 used 3.72 µs of CPU per read with `FileWait::Host`.
The previous loop with the 250 µs timer used 6.93 µs. fio 3.43 with a registered file and buffers used 3.42 µs.
The 99.9th percentile fell from 96.60 to 95.06 µs. All three runs used the same 1 µs host limit.
The loop submitted each read in the wait and reused its buffer after completion.
These figures apply to random 4 KiB direct reads at depth one on local NVMe, XFS and Linux 7.0.0-1021-aws.

To inspect the idle states and their wake latencies in microseconds, run this command.

```sh
cd /sys/devices/system/cpu/cpu1/cpuidle && grep . state*/name state*/latency
```

## Drive it from another reactor

On Linux and macOS, register the wake descriptor (`driver.as_fd()`) for readability with the
reactor of your host, for example epoll, kqueue, or the reactor of another runtime. When it reports the descriptor readable,
turn the driver, and turn it again while `Turn::more()` gives `true`. The turn clears the
descriptor, so the reactor reports it again only for new work.

On io_uring, the first `as_fd()` registers the descriptor with the ring. The descriptor is readable
then, one time, so that your first turn takes the work that came before the registration. If the
registration fails, the next `Driver::turn` gives its error. Ask for the descriptor only when a
reactor waits for it: a loop that waits in `Driver::wait` or `Driver::wait_until` does not need it.

The descriptor becomes readable for each completion and for each deferred work of the kernel, on
each supported kernel, so a reactor that waits only for it misses no operation.

One kernel defect needs a workaround in the driver. A Linux kernel with the io_uring change
`cd305ee3633a` ("defer eventfd signaling when queued from a wakeup handler") and not
`04fe9aeb4f3c` ("reset deferred signal state") signals the descriptor for deferred work only one
time in each registration, for example Ubuntu 26.04 with `7.0.0-1016-aws`. The first `as_fd()`
of a process on io_uring finds such a kernel with a probe of two deferred signals, which takes up
to about 2 s. Each later driver of the process uses that result and makes no probe. The workaround goes when the
supported kernels have `04fe9aeb4f3c`.

On such a kernel, the driver registers the descriptor again in each turn that takes a wake: two
system calls in that turn. The driver also does this when a signal of the probe comes late, for
example when a busy kernel delays it. A late signal does not prove that the kernel has no defect.
A kernel with no defect that signals in time makes no extra system call.
`driver.report().rearms_wake()` gives `true` when the driver registers again (see the
[capability report](capability-report.md)).

## Accept, receive, and send on TCP

The driver owns each socket that it makes. `Driver::bind` binds a nonblocking socket and listens on
it, and `Driver::connect` connects one. `Driver::accept` gives the future of a connection: a
`TcpStream` and the address of its peer.
Each operation gives an `Operation` future. You poll it, and you turn the driver until it is ready.
This helper does both:

<!-- The same text as the doctest of `rsasync::driver::Operation`. Edit both. -->
```rust
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use rsasync::driver::Driver;

/// Polls `future` while the driver turns, until it gives its output.
fn run<F: Future>(driver: &mut Driver, future: F) -> std::io::Result<F::Output> {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return Ok(output);
        }
        if !driver.turn()?.more() {
            if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return Ok(output);
            }
            driver.wait()?;
        }
    }
}
```

A receive takes an owned buffer by value, and the kernel writes into its capacity after its
initialized bytes. The future gives the buffer back with the received bytes initialized, also
after a failure. A send takes a lease, and the kernel reads its bytes. The future gives the lease
back. Neither operation copies the bytes:

<!-- The same text as the doctest of `rsasync::driver::TcpStream`. Edit both. -->
```rust
use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::driver::{Config, Driver, TcpOptions};

let mut driver = Driver::new(Config::new())?;
let bind = driver.bind("127.0.0.1:8080".parse()?, TcpOptions::default())?;
let mut listener = run(&mut driver, bind)???;
let accept = driver.accept(&mut listener)?;
let (mut stream, peer) = run(&mut driver, accept)???;

let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(4096)))?;
let (received, request) = run(&mut driver, receive)??;
let count = received?;
assert_eq!(request.bytes().len(), count);

let send = driver.send(&mut stream, Lease::from(b"HTTP/1.1 200 OK\r\n\r\n".to_vec()))?;
let (sent, _response) = run(&mut driver, send)??;
sent?;
let close = driver.close(stream)?;
run(&mut driver, close)??;
```

The outer `Result` of each future is `Err(Ended)` only if the driver ended before the operation
gave its result. A poll of a future after it gave its output panics, as for the futures of the
standard library. A refused operation, for example when each operation slot is in use, gives its
`Reason` and the buffer or lease back.

Each future borrows the direction of its stream (`&mut`), so each direction runs one operation at
a time. `TcpStream::split` gives a read half and a write half, so that a receive and a send can run
at one time. A dropped or forgotten future loses no byte and no connection: [TCP on the
driver](tcp.md#dropped-forgotten-and-cancelled-operations) gives the rules.

### Receive with no buffer while you wait

`Driver::provide` gives the slots of an `rsasync::buffer::Pool` to the kernel. Then
`Driver::recv_selected` waits with no buffer, and the kernel takes a free slot only when the data
comes. The future gives that slot as an exclusive `Backing` with the received bytes, so you can
change them in place, for example to decrypt them. `Lease::from` then freezes them at the same
address, with no allocation. When the backing, or the last lease or view of the slot, drops, on any
thread, the slot goes back to the pool, and the next turn gives it to the kernel again:

<!-- The same text as the doctest of `rsasync::driver::Driver::provide`. Edit both. -->
```rust
use core::alloc::Layout;
use core::num::{NonZeroU32, NonZeroU64};

use rsasync::buffer::LocalPool;
use rsasync::capacity::Budget;

// The pool charges its memory to a budget: 64 slots of 4096 bytes.
let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
let slot = Layout::from_size_align(4096, 4096)?;
driver.provide(LocalPool::new(&budget, NonZeroU32::new(64).unwrap(), slot)?)?;
let receive = driver.recv_selected(&mut stream)?;
let request = run(&mut driver, receive)???;
```

If no slot is free when the kernel tries the receive, the receive waits until a slot comes back,
also from another thread, and then receives. The data stays in the socket until then. The return of
the slot wakes the driver, also in a wait, so the receive needs no new data and no call. Each
receive that waits takes the next free slot in the order of their waits. A cancel and a close end
the wait as they end each receive: the cancel gives `ECANCELED`, and the data stays in the socket for
the next receive. The pool pays for this wake only while a receive waits.

The kernel takes the slots of its ring in order. So the driver gives the kernel at most four turns
of completions of free slots (four times `Config::completions_per_turn`), and at least 256, and
keeps the other free slots. Each slot then comes back to the kernel while its memory is still in
the cache. A pool of more than 256 slots can therefore find the ring empty while it has a free slot. The
receive then waits only until the next turn gives the kernel more slots, and each empty ring
doubles the slots that the kernel gets, up to the whole pool. A pool of 256 slots or fewer is
always in the ring.

### One multishot receive for each stream

An io_uring driver keeps one multishot receive in the read direction of each TCP stream. This is
the default, `Config::receives(Shot::Multi)`. The first `recv_selected` arms it with one
submission. Then the kernel fills a slot each time that bytes come, and the receive stays armed.
The driver gives each filled slot to the receive that waits, or keeps it for the next receive, in
order. So a receive in steady state submits nothing. The multishot receive holds no operation slot
of `Config::operations`. `Report::receives()` gives the form in use.
It is `Shot::Single` on epoll, kqueue, and IOCP, which submit one receive for each call, and on
io_uring with `Config::receives(Shot::Single)`.

- A receive that drops loses no byte: the next receive gets the slots that the multishot receive
  filled after the drop, with no submission.
- A direction keeps at most `KEPT_BUFFERS` (4) filled slots while no receive waits. Then it ends
  its multishot receive, and the kernel keeps the later bytes in the socket. The slots that the
  kernel filled before the end still come. The next receive that finds no kept slot arms it
  again. So one slow stream holds only a few slots of the pool.
- When the pool has no free slot, the multishot receive ends. A receive that waits then waits for
  a slot that comes back, and the driver arms the multishot receive again then.
- `Driver::recv` into your buffer ends the multishot receive of its stream. It copies the kept
  slots first, counted in `Driver::copied()`, and then it receives into your buffer with no copy.
  The next `recv_selected` arms the multishot receive again.
- A close and a teardown cancel the multishot receive, and they end after its last completion.
  The slots that the stream keeps go back to the pool at the close.
- A pipe uses one submission per read. [UDP](udp.md#select-a-buffer-on-arrival) has a separate receive mode.

`Shot::Multi` is the default, because the measurement on the thread-per-core TCP cell selected
it. On two EC2 c8g.4xlarge with Linux 7.0 (2026-11-25), an echo server with four workers served
450,000 requests of 1 KiB each second on 10,000 connections. With the multishot receive, a request
used 6.6% less CPU than with one submission for each receive, and it had one submission in place
of two. The p99 was 275 µs against 14 ms, because no worker was at its CPU limit.

`Driver::close` and `Driver::close_listener` each return an operation. On io_uring, a multishot
receive can stay active after you take the last buffer. The stream close cancels that receive.
Drive the close to completion before joining a peer that waits for the end of the stream.
See [Close](tcp.md#close).

### Use incremental stream buffers

Whole slots remain the default. On Linux with native io_uring delivery and `Feature::IncrementalBufferRings`,
you can give stream sockets a separate pool. Each selected receive submits once (`Shot::Single`).
Try this option when short arrivals keep too many large slots in use.
At the same request rate, compare CPU per reply, both pool charges, resident memory and tail latency.
A packed slot can touch more memory pages than a slot that receives only one short message.

In a Linux 7.0 loopback test, 1,024 streams used 64 KiB slots.
Each stream kept 16 bytes of every 32nd 64-byte reply until 32 more replies arrived.
The table compares whole-slot multishot receives with incremental receives at the same pool budget.
Memory is the mean loaded proportional set size of the server. Latency runs from the scheduled send through the full reply.

| Host | Requests/s | Memory in MiB (whole → incremental) | p99 in µs (whole → incremental) |
| --- | ---: | ---: | ---: |
| ARM64 c8g.xlarge | 158,301 | 96.77 → 33.01 | 67.5 → 120.7 |
| x64 c8i.4xlarge | 184,403 | 16.53 → 30.49 | 78.9 → 116.3 |

Incremental receives used more CPU per reply on both hosts. Keep whole slots if the extra work exceeds your limits.

1. Prepare two [local pools](buffer-ownership.md). Charge both to your budget.
2. Call `driver.provide_with_regions(whole, streams)` before the first selected receive. This replaces `driver.provide(whole)`.
   The first pool supplies whole slots for datagrams and pipes. The second supplies stream regions.
   On an unsupported driver, `provide_with_regions` returns `Unsupported` and drops both pools.
   To keep the default there, check the probe and delivery mode before allocating the second pool.
3. Check that `driver.report().incremental_streams()` returns `true`.
4. Call `recv_selected` as usual. You can modify each returned region in place and then call `Lease::from` to share it.

Linux can fill the rest of the same slot from another stream. A receive can be shorter than the configured slot.
Read the initialized length. Keep reading until the application record is complete or the stream ends.
The driver returns the slot only after Linux releases it and the last backing, lease or view drops.
A 16-byte view can keep a 64 KiB slot in use. Release retained views before waiting on an exhausted pool.
For example, a parser that keeps the last view until the next read can prevent that read from starting.
If a view must outlive the read, reserve enough slots for the retained data and the next receive.
An empty stream pool still lets datagrams and pipes use the whole slots.

For a runtime, pass `ReceiveBuffers::new(slots, slot).with_stream_regions(stream_slots, stream_slot)` to
`Builder::receive_buffers` inside `Some`. Each eligible local worker and the driver of `block_on` charge both pools.
Movable workers, controlled delivery and backends without the feature use only the original pool.
Check each worker's [report](capability-report.md).

## Limits that you set

`Config` sets each limit before the driver starts:

| Setting | Default | Meaning |
| --- | --- | --- |
| `submissions` | 64 | Entries of the submission queue. The kernel rounds up to a power of two |
| `operations` | 256 | Operations that can run at one time. A submission beyond them is refused with the reason, and its resources come back. The driver allocates one slot for each when it starts. On a 64-bit target, the state of an operation in its slot takes at most 576 bytes, not counting its buffers |
| `resources` | 256 | Descriptors that the driver can own at one time: at most 2^29 |
| `children` | 64 | Child processes that the driver can own at one time. Each child also holds an operation slot until its status is taken or its handle drops. 0 refuses each spawn |
| `completions_per_turn` | 64 | The most completions that one turn gives to their futures |
| `delivery` | `Delivery::Native` | How the driver gives each completion to its operation. Under `Delivery::Controlled`, `Driver::control()` lets a test hold, fail, or repeat a completion: see [Test your code under controlled completions](controlled-delivery.md) |
| `files` | `Files::Plain` | The descriptor that each operation of a resource names. See [Registered files](#registered-files) |
| `receives` | `Shot::Multi` | How a receive of a stream into a selected slot runs. See [One multishot receive for each stream](#one-multishot-receive-for-each-stream) |

A limit of 0, other than `children`, gives `Error::Config`, and so does a `resources` limit above
2^29.

## Registered files

With `Config::files(Files::Registered)`, an io_uring driver registers a file table at its start,
with one place for each resource slot. A registered operation uses that place instead of acquiring
a file reference for each call. Close empties the place before it closes the descriptor.

- Sockets and pipes use their places for receive, send, accept and half-close.
- Local files use their places for reads, writes, vectored I/O, sync, allocation, hole punching and
  truncation on the ring. Directory sync can also use its place.
- Path operations keep the ordinary descriptor. This includes `statx` with an empty path, which
  reads a file's length. Blocking jobs and movable files always use ordinary descriptors.

A close closes its file at once only when the kernel frees the file of an emptied place at once.
Linux 6.1 frees it up to one second later. A kernel that frees the files of emptied places in
their order frees each one only after each earlier operation of the table ends, so one idle
receive keeps each closed socket open. At its start, the driver probes the release itself: it
empties one place while an operation runs on another place. Where the probe fails, the driver
names the plain descriptors. The probe passed on Linux 7.0 and failed on Linux 6.1.

- `Report::files()` gives the table in use. It is `Files::Plain` on epoll, when the kernel refuses
  the table, and when the probe fails.
- A resource whose registration fails keeps its plain descriptor, and its operations run on it, with
  no refusal. Under controlled delivery, `Control::fail_next_registration()` makes that failure.

`Files::Plain` is the default, because the measurement on the thread-per-core TCP cell found no
gain from the table. On two EC2 c8g.4xlarge with Linux 7.0 (2026-11-25), an echo server with four
workers served 450,000 requests of 1 KiB each second on 10,000 connections. With the table, the
CPU of a request was 0.7% lower with one form of the receive and 0.7% higher with the other. Two
runs of one server differ by up to 0.9%.

Use [registered file buffers](files.md#registered-file-buffers) independently of the file table.
Each io_uring driver can pin one pool for reads and writes. Ordinary buffers remain the default.

## End the driver

Call `Driver::teardown()`. It cancels each operation that still runs, by its own identity, and it
waits until the kernel ends each one, so it releases no buffer that the kernel can still use. Then
it closes each resource. `Teardown::cancelled()` gives the number of cancelled operations. On Linux,
teardown waits for no peer: it resets each stream that still waits for a
[zero-copy release](tcp.md#close-with-a-pending-release), and `Teardown::detached()` and
`Teardown::resets()` count them. A future
that did not take its result before teardown then ends with no result. Teardown also applies the end
policy of each child process: it kills a child with `End::Kill` and waits for its reap, and it
leaves a child with `End::Keep` running. `Teardown::kept()` counts those children (see
[Child processes on the driver](processes.md#end-policy-and-teardown)).

If you drop the driver without teardown, its futures end with no result, and the driver keeps the
buffers of the operations that still run: it leaks them, because the kernel can still use them.
