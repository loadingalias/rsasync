# Clocks

`rsasync::clock` gives the instants of a clock domain. `NativeClock` reads the monotonic clock of
the operating system. `RawClock` reads the oscillator of the system, which no time daemon slews.
`InjectedClock` moves only when its owner advances it, so a test controls the time. For the civil
time with an uncertainty bound, see [Physical time](physical-time.md).

## Select a clock domain

A clock domain states whether system suspend advances it (see [Shared types](shared-types.md#time)).
Select the domain by what a deadline must measure:

| Domain | The time while the system is suspended | Use it for |
| --- | --- | --- |
| `Suspend::Advances` | Counts | A deadline that the world sets, for example a lease or a protocol timeout |
| `Suspend::Pauses` | Does not count | The time that the program runs, for example a retry interval |

An instant of one domain does not compare with an instant of the other domain.

Select the clock by what you measure:

| Clock | Domain | Use it for |
| --- | --- | --- |
| `NativeClock` | `Suspend::Advances` or `Suspend::Pauses`, identifier `clock::NATIVE` | Deadlines, timers, and timed waits. The runtime and the driver use it |
| `RawClock` | `Suspend::Pauses`, identifier `clock::RAW` | An elapsed time that needs a small bound of its rate error, on Linux (see [Read the raw clock](#read-the-raw-clock)) |
| `InjectedClock` | Each domain that you give | Tests that control the time |

## Read the native clock

`NativeClock::new(suspend)` gives the native clock of the domain with `suspend`, or `Unsupported`
when the target has no native clock for that domain. It needs the `std` feature, which is on by
default and needs no driver.

- `NativeClock::now()` gives the current instant. Each read is one read of the clock of the operating
  system. An instant is never before an instant that an earlier read gave, on any thread.
- `NativeClock::resolution()` gives the resolution that the operating system reports for the clock.
- `NativeClock::domain()` gives the domain. The two native domains have the identifier
  `clock::NATIVE`, which is `u32::MAX`, and they differ by their `Suspend` value.

```rust
use rsasync::clock::NativeClock;
use rsasync::time::Suspend;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let clock = NativeClock::new(Suspend::Pauses)?;
    let start = clock.now();
    let end = clock.now();
    assert!(end.compare(start)?.is_ge());
    assert!(!clock.resolution().is_zero());
    Ok(())
}
```

An instant is the nanoseconds since the origin of the clock, for example the start of the system. A
count above `u64::MAX` nanoseconds, about 584 years, stays at the last instant of the domain.

## Read the raw clock

On Linux, a time daemon changes the rate of `CLOCK_MONOTONIC` and `CLOCK_BOOTTIME`, the native
clocks. The kernel permits a frequency change of up to 500 parts per million (ppm), and chrony slews
by up to 83,333 ppm by default. So an elapsed time on a native clock has no small bound of its rate
error. `CLOCK_MONOTONIC_RAW` runs at the rate of the oscillator of the system, which no time daemon
changes.

`RawClock::new()` gives that clock, on the domain with the identifier `clock::RAW`, which is
`u32::MAX - 1`, and `Suspend::Pauses`. It needs the `std` feature. It has `now()`, `resolution()`,
and `domain()`, as `NativeClock` has, and `mark()`.

```rust
use rsasync::clock::{RAW, RawClock};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // `Unsupported` on a target other than Linux.
    if let Ok(clock) = RawClock::new() {
        let start = clock.now();
        assert_eq!(start.domain().id(), RAW);
        assert!(clock.now().compare(start)?.is_ge());
    }
    Ok(())
}
```

Use it in one of two ways:

- With a rate bound that a qualification of your host type gives, bound the elapsed time yourself:
  the raw elapsed time, plus or minus that time multiplied by the rate bound. Take the two instants
  with `mark()`, which also bounds a suspend (see
  [Bound a suspend between two marks](#bound-a-suspend-between-two-marks)).
- With a publisher of [measured physical time](physical-time.md#measure-an-elapsed-time),
  `MeasuredClock::elapsed` gives the elapsed time between two marks with a measured bound. The
  instant of a mark (`Mark::instant()`) is on the raw domain.

The raw clock stops while the system is suspended. An elapsed time across a suspend on it is
shorter than the real time, and `now()` does not show the suspend. `MeasuredClock::elapsed` finds
a suspend at the next sample and gives `Elapsed::Unknown`. `mark()` bounds it at once, with no
model.

### Bound a suspend between two marks

`clock.mark()` gives a `RawMark`: the raw instant (`instant()`), and a low and a high bound of the
time by which `CLOCK_BOOTTIME` is ahead of `CLOCK_MONOTONIC`. That offset grows only by the time of
each suspend. `earlier.elapsed(later)`, in either order, gives a `RawElapsed`:

- `raw`: the elapsed time of the raw clock.
- `suspended_max`: the longest time for which the system can have been suspended between the raw
  reads of the two marks. With no suspend, it is the time of three clock reads, about 0.1 µs. A
  suspend during the reads of a mark counts in full.

A lease check takes the longest real time: `raw`, plus `raw` multiplied by your rate bound, plus
`suspended_max`.

```rust
use core::time::Duration;

use rsasync::clock::RawClock;

fn main() {
    // `Unsupported` on a target other than Linux.
    if let Ok(clock) = RawClock::new() {
        let start = clock.mark();
        let elapsed = start.elapsed(clock.mark());
        // The longest real time, with a rate bound of 10^-3 from a qualification of the host.
        let longest = elapsed.raw + elapsed.raw / 1_000 + elapsed.suspended_max;
        // A lease of 10 s still holds.
        assert!(longest < Duration::from_secs(10));
    }
}
```

A mark makes four reads, each with no system call: `CLOCK_BOOTTIME`, `CLOCK_MONOTONIC`, the raw
clock, and `CLOCK_BOOTTIME` again. `now()` makes one. The two reads of `CLOCK_BOOTTIME` are on each
side of the raw read, so a suspend during a mark cannot escape its bounds.

The kernel measures the time of a suspend with a clock that runs during it. Where that clock is
the real-time clock of the hardware, it counts whole seconds, so a suspend shorter than 1 s can
add nothing to the offset.

The timers and the driver do not take a `RawClock`: the kernel measures their waits on the native
clocks. On a target other than Linux, `RawClock::new()` gives `Unsupported`, and the native clocks
are already free of time adjustments (see the next section).

## Native clock of each target

| Target | `Suspend::Advances` | `Suspend::Pauses` | Resolution |
| --- | --- | --- | --- |
| Linux on [each supported processor](platform-support.md#native-operations) | `CLOCK_BOOTTIME` | `CLOCK_MONOTONIC` | `clock_getres` of the clock |
| macOS and [iOS (build only)](platform-support.md#ios) | `CLOCK_MONOTONIC_RAW` | `CLOCK_UPTIME_RAW` | `clock_getres` of the clock |
| Windows 10 and later, x86_64 and aarch64 | `QueryInterruptTimePrecise` | `QueryUnbiasedInterruptTimePrecise` | 100 ns, the unit of the count |
| Each other target | None | None | `NativeClock::new` gives `Unsupported` |

- Linux: `CLOCK_BOOTTIME` and `CLOCK_MONOTONIC` are the clocks of the kernel timers. A time daemon
  changes their rate, but they never step. For an elapsed time with a small rate bound, use
  `RawClock`.
- macOS: `CLOCK_UPTIME_RAW` is the clock of `mach_absolute_time`, and `CLOCK_MONOTONIC_RAW` adds the
  time of sleep. No frequency or time adjustment changes them.
- Windows: the interrupt time counts sleep and hibernation, and the unbiased interrupt time does
  not. Neither users nor the Windows time service adjust them.

## The clock of the runtime

The runtime and its driver read the time only through `NativeClock` on `Suspend::Pauses`. This
clock measures the [timers](timers.md) of each owner, the grace period of `Runtime::shutdown`, the
timed waits of a worker, and the waits between the exit polls of a child. So the time while the
system is suspended does not count toward these deadlines.

## Inject the time in a test

`InjectedClock::new(start)` gives a clock at `start`, on the domain of `start`. Its time moves only
when `InjectedClock::advance(by)` moves it. Each clone shares the same time, so a test can give
clones to other threads. An advance past the last instant of the domain gives `TimeError::Overflow`,
and the clock does not move. The injected clock works without `std`, also on WebAssembly.

```rust
use core::time::Duration;

use rsasync::clock::InjectedClock;
use rsasync::time::{ClockDomain, Instant, Suspend};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let clock = InjectedClock::new(Instant::new(ClockDomain::new(1, Suspend::Pauses), 0));
    let start = clock.now();
    assert_eq!(clock.now(), start);
    let later = clock.advance(Duration::from_millis(5))?;
    assert_eq!(later.duration_since(start)?, Duration::from_millis(5));
    Ok(())
}
```

Give an injected clock an identifier other than `clock::NATIVE`. A timer storage takes the instants
of any clock: see [Timers](timers.md).

## Evidence

The test `clock::tests::each_native_clock_is_monotonic_across_threads_and_reports_its_resolution`
reads each native clock on four threads, 250,000 times on each thread. Each read must be at or after
the latest read that another thread published before it.

| Target | Host | Result |
| --- | --- | --- |
| Linux, x86_64, glibc | EC2 c8i.4xlarge, Ubuntu 26.04, Linux 7.0.0-1016-aws | Both clocks pass. `clock_getres` reports 1 ns for each clock |
| Linux, aarch64, glibc | EC2 c8g.4xlarge, Ubuntu 26.04, Linux 7.0.0-1016-aws | Both clocks pass. `clock_getres` reports 1 ns for each clock |
| macOS, aarch64 | Apple M1 Pro, Darwin 27.2.0 | Both clocks pass. `clock_getres` reports 42 ns for each clock |
| Windows, x86_64 | EC2 c8i.2xlarge, Windows Server 2025 | Both clocks pass. The unit of each count is 100 ns |
| Windows, aarch64 | CI runner, Windows 11 | Both clocks pass. The unit of each count is 100 ns |

### Raw marks

The cost of a mark, against one read of `CLOCK_MONOTONIC_RAW`, on Ubuntu 26.04 with Linux
7.0.0-1018-aws (`cargo bench --bench measured_read`, the median of 7 samples of 10⁷ reads):

| Host | One raw read | `RawClock::now` | `RawClock::mark` |
| --- | --- | --- | --- |
| EC2 i7i.xlarge, x86_64 | 21.9 ns | 25.4 ns | 92.6 ns |
| EC2 i8g.xlarge, aarch64 | 31.8 ns | 34.0 ns | 136.3 ns |

The AWS kernel can only hibernate: `/sys/power/state` gives `disk`. On an EC2 c8i.4xlarge that
EC2 launched with hibernation configured, the probe took two marks 5 s apart, and then two marks
across a hibernation of the instance (`aws ec2 stop-instances --hibernate`, then a start):

| Case | Raw elapsed | `suspended_max` | Growth of the suspend offset |
| --- | --- | --- | --- |
| A sleep of 5 s | 5.000074 s | 269 ns | 0 |
| A hibernation | 24.163085 s | 123.832375 s | 123.832374 s |

The offset was 0 before the hibernation, because the instance had never been suspended, and the
kernel gave 123.832374 s after it. `suspended_max` holds it, with 742 ns for the reads of the
marks.
