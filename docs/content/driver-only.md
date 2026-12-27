# Run I/O in your own event loop

Use `rsasync::driver::Driver` to submit operations and wait for completions.
The `driver` feature enables `std` without requiring `local` or `movable`. The driver starts no helper threads.

See [TCP](tcp.md), [UDP](udp.md), [IPC streams](ipc-streams.md), [pipes](pipes.md), [files](files.md),
[child processes](processes.md) and [signals](signals.md) for the operations on each resource.

Check [platform support](platform-support.md#native-operations) and read the [capability report](capability-report.md) before the first operation.
Supply a [blocking service](blocking-service.md) for any call that uses `Route::BlockingService`.
Examples include file operations on epoll and kqueue, [length changes](files.md#length-and-space) on Linux before 6.9,
and a [file that a stream sends](tcp.md#send-a-file).
See [Windows file routes](iocp.md#files) for IOCP and IoRing.

## Run the example

On Linux or macOS, run the [example](../../examples/driver_only/src/journey.rs) from the repository root.

```sh
cargo run --locked -p driver_only
```

Check for zero helper threads and zero cancelled operations at teardown.
This run used io_uring on Linux 7.0 with a [pending zero-copy release at close](tcp.md#close-with-a-pending-release).

<!-- Keep this output and the test in examples/driver_only/src/main.rs together. -->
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

Use the driver's [probed features](capability-report.md#read-the-report) to interpret the output. Linux can report zero-copy support on io_uring or epoll.

- When the blocking service changes the file length, the first line ends with `set_file_len route: BlockingService`.
- On Linux without `ZeroCopySend`, `tcp: this kernel has no zero-copy send` replaces both drain limit lines.
  Expect `driver: teardown counted 0 close with a pending release and 0 reset`.
- On macOS, the example omits the two zero-copy lines and the pending release count.

The [manifest](../../examples/driver_only/Cargo.toml) disables default features and enables only `driver`.
Build this package separately because a workspace build combines features across packages.
Check with `cargo tree --locked -p driver_only -e features`. Expect `driver` and `std` without `local` or `movable`.

## Choose it for control, not for speed

The [tasks of a runtime](runtime.md) use the same driver, and most of their rounds cost less than those of a simple loop
on your own driver. Each cell gives the time of one round on one CPU: the loop, then a local task, then a movable task.

| Round of 4 KiB | c8i.xlarge, x86_64 (µs) | c8g.xlarge, ARM64 (µs) |
| --- | --- | --- |
| A TCP send and its receive | 4.16, 4.01, 3.50 | 5.12, 5.02, 4.24 |
| A datagram and its receive | 2.81, 2.62, 2.14 | 3.57, 3.37, 2.59 |
| A read of a file in the page cache | 0.58, 0.49, 0.63 | 0.85, 0.72, 0.95 |

Each number is the mean of 12 runs over loopback, with io_uring on Linux 7.0. The loop is that of
[Drive it from your own loop](#drive-it-from-your-own-loop), with one operation at a time. A movable task pays more for a
cached file read, because its worker lets another worker take the completion.

## The contract

Keep the driver on the thread that created it. The future can move to another thread.
Keep driving each accepted operation until its terminal event, even if you drop or forget its future.
Only that event releases the buffer and its charge.

For a zero-copy send on [UDP](udp.md#request-a-zero-copy-send) or [TCP](tcp.md#request-a-zero-copy-send), a send result frees the write direction.
A promised release notice keeps the payload and its charge with the driver until that notice arrives.

Use each resource or child with the driver that created it, even after a move to another thread.
Another driver checks ownership first and leaves the resource unchanged.

- Operations and `Driver::close_child` return `Reason::Resource`. Recover the original value with `Refused::into_inner`.
- Calls that return `io::Result` give `NotFound`. A child signal gives `SignalChildError::OtherDriver`.

| Call | What it does |
| --- | --- |
| `Driver::new(Config)` | Starts the driver. Its tables take memory for a slot at its first use, and keep it. When the allocator refuses, it gives `Error::System` of the kind `OutOfMemory`. If the kernel or its policy refuses io_uring, for example in a container with the default seccomp profile, it runs [epoll](epoll.md), or it gives `Error::Refused` when `Config::backend` requires io_uring |
| `Driver::report()` | What the driver found and applied when it started: the [capability report](capability-report.md) |
| `Driver::turn()` | One bounded turn that never blocks. It takes the requests of other threads, submits, enters the kernel only when there is work for it, and takes up to `Config::completions_per_turn` completions from the ring. It gives the completion of each operation to its future. The bound and `Turn::completed()` also count the completions of the driver itself, such as cancel results |
| `Driver::turn_before_wait()` | Takes ready completions and leaves submissions for the next wait. If work remains, call `turn()` to submit before you run it |
| `Turn::more()` | Work remains. Turn again before you wait |
| `Turn::deadline()` | On Linux, the earliest drain limit for [TCP](tcp.md#close-with-a-pending-release) or [UDP](udp.md#close), or `None`. Wait at most until that instant, then turn again |
| `Driver::wait()` | Blocks in the kernel until a completion is ready, or a request or a wake from another thread comes. A handled signal also ends the wait, with no completion. The kernel runs its deferred work during the wait. On io_uring, the driver uses [the wait that costs the least CPU time](scheduling.md#the-wait-of-a-local-owner-on-io_uring), which can delay a completion or a wake. By default, a pending file operation on io_uring can limit each kernel entry to 250 µs. See [Wake latency of a wait](#wake-latency-of-a-wait) |
| `Driver::wait_until(deadline, clock)` | Blocks as `wait()` does, but at most until `deadline`, an instant of the `NativeClock` `clock`. See [Wait until a deadline](#wait-until-a-deadline) |
| The wake descriptor (`AsFd` of the driver) | Becomes readable when work comes: a completion, deferred work of the kernel, or a request or a wake from another thread. On io_uring, the first `as_fd()` registers it. Some kernels signal deferred work only one time; see [Drive it from another reactor](#drive-it-from-another-reactor) |
| `Driver::block_on(future)` | Drives the driver until `future` gives its output, with one kernel entry for each wait. It applies the drain limits, and a wake of the future from another thread ends its wait |
| `Driver::readable(&mut readiness)`, `Driver::writable(&mut readiness)` | Waits for the readiness of a [descriptor of another crate](io-traits.md#wait-for-a-descriptor-of-another-crate) |
| `Driver::wake_handle()` | A `WakeHandle` that any thread can use to make the wake descriptor readable and to end a wait. A turn takes a wake that came before it |
| `Driver::teardown()` | Cancels each running operation, drives until each terminal event, closes each resource, and reports the cancelled operations |

## Drive it from your own loop

Call `turn()` after you submit work and before you wait.
For example, the first turn after a spawn registers the driver for the reply from the blocking service.
One wake can cover several replies. Check all your pending results after the turn.
If `more()` returns `true`, turn again before you wait.

```rust,no_run
use rsasync::driver::{Config, Driver};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut driver = Driver::new(Config::new())?;
    // Submit operations here, and keep their futures.
    loop {
        let turn = driver.turn()?;
        // Poll your futures here, and stop when your work is done.
        if !turn.more() {
            driver.wait()?;
        }
    }
}
```

Poll after the turn and before the wait. The turn can end your last operation, and then nothing ends
the wait. For a [send queue](tcp.md#send-in-order-through-a-queue), read the progress there, because
its sends have no future.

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

```rust,no_run
use core::time::Duration;

use rsasync::clock::NativeClock;
use rsasync::driver::{Config, Driver};
use rsasync::time::{Deadline, Suspend};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let clock = NativeClock::new(Suspend::Pauses)?;
    let mut driver = Driver::new(Config::new())?;
    loop {
        let turn = driver.turn()?;
        // 1. Poll the futures of your operations.
        // 2. Take the work that other threads gave to this loop.
        // 3. Run each timer that is due, and find the deadline of the next one.
        // 4. Stop when your work is done.
        let next_timer = Deadline::at(clock.now().checked_add(Duration::from_millis(250))?);
        if !turn.more() {
            driver.wait_until(next_timer, clock)?;
        }
    }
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

On io_uring, `FileWait::Bounded` is the default. While a file operation runs, the driver can set a
250 µs limit on each kernel wait. The timer limits the idle states that the kernel selects.
If the timer expires first, the driver waits again. It keeps the original deadline.

The timer costs CPU time, so the driver sets it only while two of its last eight sleeps took more
than 40 µs. The kernel predicts shorter sleeps correctly. The driver sets no file timer when it is
idle, when it has only socket operations, or when the host reports no idle state with a target
residency above 250 µs.

On Linux, use `Config::new().file_wait(FileWait::Host)` if the host limits wake latency on every
CPU that runs the driver. The driver omits the file timer and keeps the caller's deadline.
It never changes the power settings. Without a host limit, a deep idle state can delay a completion.
On an i7ie.2xlarge VM with no host limit, random 4 KiB direct reads at a depth of 2 had a p99 of
97 µs with the default and 416 µs with `FileWait::Host`. The default did 1.8 times the reads.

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

To remove the wake of direct reads and writes, use [polled I/O](files.md#polled-io).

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
Each operation gives an `Operation` future. In your own loop, you poll it after each turn. `Driver::block_on` is the loop
of a program that waits for one future at a time, such as a tool. The future can also wait for another thread.

A receive takes an owned buffer by value, and the kernel writes into its capacity after its
initialized bytes. The future gives the buffer back with the received bytes initialized, also
after a failure. A send takes a lease, and the kernel reads its bytes. The future gives the lease
back. Neither operation copies the bytes:

```rust,no_run
use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::driver::{Config, Driver, TcpOptions};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut driver = Driver::new(Config::new())?;
    let bind = driver.bind("127.0.0.1:8080".parse()?, TcpOptions::default())?;
    let mut listener = driver.block_on(bind)???;
    let accept = driver.accept(&mut listener)?;
    let (mut stream, _peer) = driver.block_on(accept)???;

    let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(4096)))?;
    let (received, request) = driver.block_on(receive)??;
    let count = received?;
    assert_eq!(request.bytes().len(), count);

    let send = driver.send(&mut stream, Lease::from(b"HTTP/1.1 200 OK\r\n\r\n".to_vec()))?;
    let (sent, _response) = driver.block_on(send)??;
    sent?;
    let close = driver.close(stream)?;
    driver.block_on(close)??;
    Ok(())
}
```

`block_on` gives an `io::Error` only if the driver fails. The outer `Result` of each future is `Err(Ended)` only if the
driver ended before the operation gave its result. A poll of a future after it gave its output panics, as for the futures of the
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

```rust
use core::alloc::Layout;
use core::num::{NonZeroU32, NonZeroU64};

use rsasync::buffer::{Lease, LocalPool};
use rsasync::capacity::Budget;
use rsasync::driver::{Driver, TcpStream};

fn request(driver: &mut Driver, stream: &mut TcpStream) -> Result<Lease, Box<dyn std::error::Error>> {
    // The pool charges its memory to a budget: 64 slots of 4096 bytes.
    let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
    let slot = Layout::from_size_align(4096, 4096)?;
    driver.provide(LocalPool::new(&budget, NonZeroU32::new(64).unwrap(), slot)?)?;
    let receive = driver.recv_selected(stream)?;
    Ok(Lease::from(driver.block_on(receive)???))
}
```

When each slot is in use, the budget of the pool pays for further buffers of the size of a slot. The
last view of such a buffer gives its memory and its charge back. The receives that wait for bytes share
one of them. So the slots set the speed, and the budget sets the limit: code that keeps its buffers,
such as a long poll, does not stop the other connections.

If the budget has no room, the receive waits until a slot or enough units come back, also from another
thread. The data stays in the socket until then. The return wakes the driver, also in a wait, so the
receive needs no new data and no call. The receives that wait go on in the order of their waits. A
cancel and a close end the wait as they end each receive: the cancel gives `ECANCELED`, and the data
stays in the socket for the next receive. A pool in your own memory
([`new_in` and `with_arena`](buffer-ownership.md#receive-into-pool-slots)) has only its slots, so there
a receive waits for a slot.

The kernel takes the slots of its ring in order, so it uses each slot that the ring holds. The driver
therefore gives the kernel only as many free slots as receives come at one time. The ring starts with
one slot. A receive that finds the ring empty waits until the next turn, and from then on the ring holds
one slot more for it, up to the number of slots. After 4,096 receives in which half of the ring stayed
unused, the ring holds half as many. So the memory of a slot comes back to the kernel while it is still in
the cache, and a large pool uses more memory only after many receives came at one time.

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
- When the ring has no buffer, the multishot receive ends. The driver arms it again for a receive that
  waits, when the ring has a buffer.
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
A 16-byte view can keep a 64 KiB slot in use, and the budget then pays for the next one.
Give the budget room for the views that you keep.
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
| `operations` | Twice the resources, and 64 more | Operations that can run at one time. A submission beyond them is refused with the reason, and its resources come back. On a 64-bit target, the state of an operation in its slot takes at most 576 bytes, not counting its buffers |
| `resources` | 4096 | Descriptors that the driver can own at one time: at most 2^28. An accept waits while none is free |
| `children` | 64 | Child processes that the driver can own at one time. Each child also holds an operation slot until its status is taken or its handle drops. 0 refuses each spawn |
| `completions_per_turn` | 64 | The most completions that one turn gives to their futures |
| `delivery` | `Delivery::Native` | How the driver gives each completion to its operation. Under `Delivery::Controlled`, `Driver::control()` lets a test hold, fail, or repeat a completion: see [Test your code under controlled completions](controlled-delivery.md) |
| `files` | `Files::Plain` | The descriptor that each operation of a resource names. See [Registered files](#registered-files) |
| `receives` | `Shot::Multi` | How a receive of a stream into a selected slot runs. See [One multishot receive for each stream](#one-multishot-receive-for-each-stream) |

A limit of 0, other than `children`, gives `Error::Config`, and so does a `resources` limit above
2^28.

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
it closes each resource. The bytes that wait in a
[send queue](tcp.md#send-in-order-through-a-queue) do not go. `Teardown::cancelled()` gives the
number of cancelled operations. On Linux, teardown waits for no peer: it resets each stream that
still waits for a [zero-copy release](tcp.md#close-with-a-pending-release), and
`Teardown::detached()` and `Teardown::resets()` count them. A future
that did not take its result before teardown then ends with no result. Teardown also applies the end
policy of each child process: it kills a child with `End::Kill` and waits for its reap, and it
leaves a child with `End::Keep` running. `Teardown::kept()` counts those children (see
[Child processes on the driver](processes.md#end-policy-and-teardown)).

If you drop the driver without teardown, its futures end with no result, and the driver keeps the
buffers of the operations that still run: it leaks them, because the kernel can still use them.
