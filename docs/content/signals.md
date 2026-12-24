# Signal streams

A signal stream reports that a Unix signal arrived, for example `SIGTERM` from a service manager or
`SIGINT` from Ctrl-C, or on Windows a console control event, for example Ctrl-C or Ctrl-Break. Its
home is an I/O driver that you own and turn (see [Drive the I/O driver yourself](driver-only.md)).
The type is `rsasync::driver::SignalStream`. rsasync is in development, and its alpha releases are
on crates.io. Signal streams need the `driver` feature, which is on by default.
They run on Linux and Windows on x86_64 and aarch64, and on macOS on aarch64.
Linux uses io_uring or epoll, macOS uses kqueue and Windows uses a completion port.

`Signal::INTERRUPT` is Ctrl-C on each system: `SIGINT` on Linux and macOS, and `CTRL_C_EVENT` on
Windows. So a program that stops on an interrupt has one code path.

rsasync never connects a signal to the end of your program by itself. Your code receives the
signal and starts its own shutdown.

## Receive a signal

`Driver::signal(signal, escalation)` gives a stream of `signal`, whose home is that driver.
`SignalStream::recv()` gives a `Recv` future. Its output is `Ok(())` when the signal arrived since the last report, and
`Err(Ended)` when the driver dropped. `SignalStream::poll_recv(cx)` is the same step for a caller
that polls by hand.

This loop drives a driver until an interrupt arrives, and then starts the shutdown of the program:

<!-- The same text as the doctest of `rsasync::driver::SignalStream`. Edit both. -->
```rust
use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};

use rsasync::driver::{Config, Driver, Escalation, Signal};

let mut driver = Driver::new(Config::new())?;
let mut interrupt = driver.signal(Signal::INTERRUPT, Escalation::Never)?;
let mut cx = Context::from_waker(Waker::noop());
loop {
    let more = driver.turn()?.more();
    if let Poll::Ready(result) = pin!(interrupt.recv()).poll(&mut cx) {
        result?;
        break;
    }
    if !more {
        driver.wait()?;
    }
}
// Start the shutdown of your program here. For the driver, `teardown` ends each operation.
drop(interrupt);
let report = driver.teardown()?;
```

An application with an executor starts its own shutdown at the same point, where the stream reports
the interrupt.

## One report for many signals

A stream reports that its signal arrived, not how many times. Several signals before one poll give
one report. Each stream of a signal reports it, also streams on different drivers: the signal
wakes the home of each one.

## Escalation for a stuck program

`Escalation::At(n)` states that from the `n`-th signal after the registration on, the handler
restores the default action of the signal and raises the signal again. With `Escalation::At(2)` on
`SIGINT`, the first Ctrl-C reaches the stream, so your program can start a clean shutdown. A second
Ctrl-C ends the program by the default action, also when the shutdown is stuck and nothing polls the
stream.

On Windows, from the stated delivery on, the handler declines the event, so the default handler of
the system ends the process with the exit code `STATUS_CONTROL_C_EXIT` (`0xC000013A`).

- When streams of one signal state different escalations, the lowest one applies.
- An escalation on a signal whose default action does not end the process, such as `SIGWINCH`,
  refuses with `SignalError::Escalation`.

## The handler and the disposition

The first stream of a signal installs a handler for that signal. When the last stream of the signal
closes, the disposition that the first stream replaced returns, for example the default action or a
handler of another library. While a stream lives, its handler replaces the earlier one and does not
call it. rsasync changes the disposition of no other signal.

The handler does only async-signal-safe work: it counts the signal, writes the wake descriptor of
the home of each of its streams, and at a stated escalation restores the default action and raises
the signal again. It takes no lock, allocates nothing, and keeps `errno` of the code that it interrupts.
The handler uses `SA_RESTART`, so a system call that it interrupts restarts where the kernel allows
it. The write of the handler ends a `Driver::wait()` of the home, as [Backends](#backends) tells.

On Windows, one console control handler (`SetConsoleCtrlHandler`) takes each event of the process.
The first stream of any event installs it, and the last stream that closes removes it. The system
runs it on a new thread. It reports only an event that a stream registered, and it declines each
other event, so the next handler of the process takes it: by default, the handler of the system,
which ends the process. After `Signal::CLOSE`, `Signal::LOGOFF`, or `Signal::SHUTDOWN`, the system
ends the process when the handler returns, or after its own limit (5 s for a close, by default). So
the handler reports the event and does not return: your program has that limit for its shutdown.

## Backends

The handler writes the one descriptor that a `WakeHandle` writes, with `write`, which POSIX lists
as async-signal-safe:

| Backend | The wake descriptor of a home |
| --- | --- |
| io_uring | The wake `eventfd`, which the ring polls during a wait and which a host reactor reads |
| [epoll](epoll.md) | The wake `eventfd`, which epoll watches |
| [kqueue](kqueue.md), on macOS | The write end of the wake pipe, whose read end kqueue watches. A pipe, because `kevent` is not async-signal-safe |
| [IOCP](iocp.md) and IoRing, on Windows | The port of the home: the console control handler posts a wake packet to it (`PostQueuedCompletionStatus`) |

Each turn of the home compares the count of each signal after it clears its wake descriptor. So a
signal that comes during a turn gives its report at that turn or wakes the next wait.

## Refusals

`Driver::signal` refuses with a `SignalError` and changes nothing:

| Refusal | Cause |
| --- | --- |
| `SignalError::Fault` | `SIGSEGV`, `SIGBUS`, `SIGFPE`, `SIGILL`, `SIGTRAP`, and `SIGSYS`, and `SIGEMT` on macOS, report a fault of the thread that caused it. A stream cannot handle that fault |
| `SignalError::Uncatchable` | No handler can take `SIGKILL` or `SIGSTOP` |
| `SignalError::Invalid` | The number is not a signal of 1 to 64 on Linux or of 1 to 31 on macOS, or the C library keeps the signal for itself, such as 32 on Linux. On Windows, the number is not a console control event (0, 1, 2, 5, or 6), or the system refused the handler |
| `SignalError::Full` | The process has 64 signal streams, of all signals and drivers |
| `SignalError::Escalation` | The registration states `Escalation::At`, and the default action of the signal does not end the process: `SIGCHLD`, `SIGCONT`, `SIGURG`, and `SIGWINCH`, the stop signals `SIGTSTP`, `SIGTTIN`, and `SIGTTOU`, and `SIGIO` and `SIGINFO` on macOS |
| `SignalError::Allocation` | The allocator did not give the memory of the stream |

On Linux and macOS, `Signal` has the constants `INTERRUPT`, `TERMINATE`, `HANGUP`, `QUIT`, `USER1`,
`USER2`, `PIPE`, `ALARM`, `CHILD`, and `WINDOW_CHANGE`. Some numbers differ between the systems, so each
constant has the number of the target: `Signal::USER1` is 10 on Linux and 30 on macOS. `Signal::from_raw(number)`
gives each other signal, such as a real-time signal on Linux, and `signal.as_raw()` gives the number.
On Windows, the constants are the console control events:

| Constant | Event | Who gets it |
| --- | --- | --- |
| `Signal::INTERRUPT` | `CTRL_C_EVENT` (0) | Each process of the console, unless it started in a new process group |
| `Signal::BREAK` | `CTRL_BREAK_EVENT` (1) | Each process of the console, or of the process group that `GenerateConsoleCtrlEvent` names |
| `Signal::CLOSE` | `CTRL_CLOSE_EVENT` (2) | Each process of the console when the user closes it |
| `Signal::LOGOFF` | `CTRL_LOGOFF_EVENT` (5) | Only a service |
| `Signal::SHUTDOWN` | `CTRL_SHUTDOWN_EVENT` (6) | Only a service |

## Use signals from a task

A task of a [runtime](runtime.md) owner calls `rsasync::local::signal(signal, escalation)`.
It registers a stream, as `Driver::signal` does, whose home is the driver of the owner of the
thread, and it gives the same `SignalStream`. A turn of that driver wakes the stream, so the
stream can move to another thread. On a thread with no driver, the call gives
`SignalError::NoDriver`.

A movable task calls `rsasync::movable::signal(signal, escalation)`, on Linux, macOS, and Windows.
The home of the stream is the
driver of the worker that makes the call, for the life of the stream. The stream moves with its
task, and a poll on any worker reads whether the signal arrived. The wake of a task that waits
comes at a turn of the home. So while the worker of the home runs a task that does not yield, that
wake waits.

The `process_supervision` example ([Run the examples](runtime.md#run-the-examples)) stops its
children when a stream of a task reports `SIGINT`.
