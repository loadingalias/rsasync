# Physical time

`rsasync::clock::PhysicalClock` reads the civil time of the system as a `Reading`: an estimate, an
uncertainty bound or "unknown", and the source of the bound. Use it where a decision needs the time
of the world, for example the expiry of a certificate or a token, and needs to know how wrong the
time can be.

On a Linux host with a PTP hardware clock or an NTP server that you trust,
`rsasync::clock::MeasuredClock` gives a bound that it measures, which is much smaller than the bound
of the kernel. See [Measured physical time](#measured-physical-time).

A reading gives no distributed order, database visibility, or authorization. A deadline uses a
monotonic clock of [Clocks](clocks.md), not a reading.

## Read the physical time

`PhysicalClock::new()` gives the physical-time source of the system, or `Unsupported` when the
target has none. It needs the `std` feature, which is on by default. An application on another runtime,
for example on Tokio, takes it with `default-features = false, features = ["std"]`: that build
depends only on `rstypes`, so it has no driver, no scheduler, no datagram crate, and no rscrypto.
`PhysicalClock::read()` gives a `Reading`:

- `Reading::estimate()` is the time since the Unix epoch, 1970-01-01 00:00:00 UTC, with no leap
  seconds.
- `Reading::bound()` is the uncertainty bound, or `None` when the bound is unknown. The true time is
  between the estimate minus the bound and the estimate plus the bound.
- `Reading::source()` is `ReadingSource::SystemClock` for the bound of the system, and
  `ReadingSource::Caller` for a bound that you supply.

A check that needs a bound uses `Reading::earliest()` or `Reading::latest()`. Each one refuses an
unknown bound with `TimeError::UnknownBound`, so the check cannot pass on a guess.

```rust
use core::time::Duration;

use rsasync::clock::PhysicalClock;
use rsasync::time::TimeError;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let expiry = Duration::from_secs(1_900_000_000);
    let reading = PhysicalClock::new()?.read();
    match reading.latest() {
        Ok(latest) if latest < expiry => { /* valid at each time that the reading permits */ }
        Ok(_) => { /* expired, or too close to the expiry for the bound */ }
        Err(TimeError::UnknownBound) => { /* refuse, or get a bound from another source */ }
        Err(_) => { /* the bound is too large for a `Duration` */ }
    }
    Ok(())
}
```

## Bound of each target

| Target | Estimate | Bound of the system |
| --- | --- | --- |
| Linux, x86_64 and aarch64, glibc and musl | `adjtimex` | The maximum error of the kernel while the clock is synchronized. Else unknown |
| macOS | `std::time::SystemTime` | Unknown |
| Windows, x86_64 and aarch64 | `std::time::SystemTime` | Unknown |
| Each other target | None: `PhysicalClock::new` gives `Unsupported` | |

- Linux: one `adjtimex` call gives the time and the maximum error together, and each user can make
  it. A time daemon such as chrony sets the maximum error. When the kernel reports the clock as not
  synchronized, the bound is unknown: the kernel then keeps a maximum error of 16 s, which is not a
  bound. When the kernel gives the time in microseconds, the bound adds 1 µs for the truncation.
  When the call fails, for example in a sandbox that refuses it, the reading has the time of
  `std::time::SystemTime` and an unknown bound.
- The bound covers the error that the time daemon knows. A time service that smears a leap second
  differs from UTC by up to 0.5 s near the leap second, and that difference is not in the bound.
- An estimate before the Unix epoch shows a wrong clock. The reading then has an estimate of 0 and an
  unknown bound, also with a bound that you supply.

## Supply a bound

When you know the error of the clock from another source, for example your own time service, give it
with `PhysicalClock::with_bound(bound)`. Each reading of that clock has your bound and
`ReadingSource::Caller`, on each target. Your bound replaces the bound of the system.

```rust
use core::time::Duration;

use rsasync::clock::PhysicalClock;
use rsasync::time::ReadingSource;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let reading = PhysicalClock::new()?.with_bound(Duration::from_millis(20)).read();
    assert_eq!(reading.bound(), Some(Duration::from_millis(20)));
    assert_eq!(reading.source(), ReadingSource::Caller);
    Ok(())
}
```

## Measured physical time

The bound of the kernel grows by 500 µs each second between two updates of the time daemon,
because the kernel assumes the worst oscillator. A measured reading uses only measured terms and
the values that you give. A `Publisher` reads a reference, a PTP hardware clock or an NTP server,
and publishes a model of it in a model file. Each `MeasuredClock` maps that file and reads it with
no system call.

| Target | Measured physical time |
| --- | --- |
| Linux, x86_64 and aarch64, kernel 6.12 or later, with a PTP clock whose driver reads it between two reads of the raw clock | Yes. The ENA PTP clock of EC2 is the qualified device |
| Linux, x86_64 and aarch64, with an NTP server that you trust | Yes, with `Publisher::ntp` (see [Publish the model of an NTP server](#publish-the-model-of-an-ntp-server)). Run on EC2 with the Amazon Time Sync Service (see [NTP server](#ntp-server)) |
| Each other target or kernel | `OpenError::Unsupported`. Use `PhysicalClock` |

### How the bound is measured

1. The publisher reads the PTP clock between two reads of `CLOCK_MONOTONIC_RAW`, the oscillator of
   the host, which no time daemon slews or steps. The clock took its time inside that bracket, so
   half the bracket bounds the error of the read. It keeps the narrowest bracket of each call. For
   an NTP server, the bracket is the round trip of the request, less the time that the server held
   it. The exchange spins on its reply for the first 1 ms, so the wake of its thread is not in the
   bracket.
2. The samples measure the rate of the oscillator against the PTP clock. The estimate is the last
   sample, advanced by the raw time since then at that rate.
3. The bound relative to the PTP clock is half the published interval of the sample (step 4), plus
   its age times two rates: the rate bound ρ, and the uncertainty of the measured rate. ρ bounds the
   change of the rate of the oscillator within the kept samples, 16 s with the default budget. You
   give its floor. The publisher compares the rate of the older half of its samples with the newer
   half, and it raises ρ when that change passes a quarter of ρ.
4. Each sample checks the prediction of the sample before it. When the check passes, the publisher
   publishes the intersection of the bracket and that prediction, so one slow NTP reply does not
   widen the readings. The check and the rate use the brackets alone. A miss makes the readings
   unknown until a check passes again, and the publisher reports it as `Check::Missed`. A refused
   read of the device gives no sample, so the model ages: its bound grows with the age of the newest
   sample, and the readings become unknown at the age limit.
5. The bound against UTC adds the error of the reference against UTC. For a PTP clock, you give
   it. Without it, `Reading::bound()` is `None`, and `Reading::relative_bound()` keeps the measured
   bound. An NTP server gives it with each reply: half its root delay, plus its root dispersion.

### Publish the model

Prerequisites:

- The ENA driver turns its PTP clock off by default. Turn it on one time, as root, with the PCI
  address of the ENA device: `devlink dev param set pci/<address> name enable_phc value true cmode
  driverinit`, then `devlink dev reload pci/<address>`. The clock then is `/dev/ptp0`.
- The publisher needs read permission of the device. By default, only root has it.
- Put the model file on a local file system, such as `/run`. Its file lock works only there.

```rust,no_run
use core::time::Duration;
use std::path::Path;
use std::thread;

use rsasync::clock::{Check, OpenError, Publisher, PublisherSettings};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The floor of ρ, in parts per 10^9, from a qualification of the host type: 3_000 on
    // i7i.xlarge and on i8g.xlarge (see Evidence).
    let settings = PublisherSettings::new(3_000);
    let mut publisher = loop {
        match Publisher::ptp(Path::new("/dev/ptp0"), Path::new("/run/rsasync/ptp0"), settings) {
            Ok(publisher) => break publisher,
            // Another process publishes this file. Its lock ends with that process.
            Err(OpenError::Published) => thread::sleep(Duration::from_millis(100)),
            Err(error) => return Err(error.into()),
        }
    };
    loop {
        thread::sleep(publisher.next_sample());
        match publisher.sample() {
            Ok(Check::Missed) => { /* alert: the readings are unknown until a check passes */ }
            Ok(_) => {}
            Err(_) => { /* no sample: the model ages, so sample again at the next time */ }
        }
    }
}
```

The publisher starts no thread. Drive it from a thread or a task. One process for each host
publishes a model file. A second process that tries gets `OpenError::Published`, and it can take the
file when the first process ends.

`Publisher::state()` gives a `PublisherState`, the rate terms of the model in parts per 10^9: `rate_bound_ppb`, ρ in
use; `rate_change_ppb`, the largest change of the rate that the samples show, less its
uncertainty; `rate_change_uncertainty_ppb`, the smallest change that they can show; and
`rate_uncertainty_ppb`, the uncertainty of the measured rate. Send an alert when `rate_bound_ppb`
is above your floor: the oscillator of the host changes its rate more than your qualification
permits.

| `PublisherSettings` | Default | Meaning |
| --- | --- | --- |
| `new(rate_floor_ppb)` | No default | The floor of ρ, in parts per 10^9 |
| `reference_error(error)` | Unknown | The error of the PTP clock against UTC |
| `reference_ahead_of_utc(ahead)` | 0 | The time that the clock is ahead of UTC, for example 37 s on TAI |
| `reads(per_call, per_second)` | 5, 40 | The reads of the device in each sample, from 1 to 25, and in each second. Keep the reads of the time daemon and of each other reader of the device below the limit of the device. The ENA clock refuses reads above 125 each second |
| `age_limit(limit)` | 1 s | The age of the newest sample beyond which a reading is unknown |

### Publish the model of an NTP server

Use an NTP server that you trust, on the host or in its data center, for example when the host has
no PTP clock. NTP has no authentication here: the server sets each bound against UTC. A request has
a random transmit time, the nonce, and a reply counts only when it gives that nonce back. So a host
that does not see the request cannot forge a reply. A host that sees it can.

Prerequisites:

- A server of your provider for its hosts. On EC2, the Amazon Time Sync Service is
  `169.254.169.123:123`. For another provider, use the server that it documents for its hosts.
- Each exchange waits at most 100 ms for its reply, and it spins for the first 1 ms of that wait.
  Call `sample()` from a thread or the blocking service, not from a local worker.
- The `ntp` feature, which is on by default. It gives `Publisher::ntp`, `PublisherSettings::ntp`,
  and `ChaCha20Rng`, and it builds rscrypto. An application on another runtime takes
  `default-features = false, features = ["ntp"]`, which has no driver. A `MeasuredClock` that reads
  the model file needs only `std`.
- A generator for the nonces: `rsasync::clock::ChaCha20Rng`, on Linux and macOS. It is the
  generator of rscrypto, the only source of random values of the family. In a task of the runtime,
  take one from `rsasync::task::generator`.

```rust,no_run
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::thread;

use rsasync::clock::{ChaCha20Rng, Publisher, PublisherSettings, SampleError};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let generator = ChaCha20Rng::try_generate_with(|seed| File::open("/dev/urandom")?.read_exact(seed))?;
    // The floor of ρ, as for a PTP clock. `ntp` gives 1 exchange each second and an age limit of 4 s.
    let settings = PublisherSettings::ntp(3_000);
    let server = "169.254.169.123:123".parse()?;
    let mut publisher = Publisher::ntp(server, Path::new("/run/rsasync/ntp"), settings, generator)?;
    loop {
        thread::sleep(publisher.next_sample());
        match publisher.sample() {
            Ok(_) => {}
            Err(SampleError::Kiss(code)) if &code != b"RATE" => break, // the server refuses this client
            Err(_) => { /* no sample: the model ages, so sample again at the next time */ }
        }
    }
    Ok(())
}
```

`PublisherSettings::ntp(rate_floor_ppb)` has the defaults of a server near the host: 1 exchange in
each sample, 1 exchange each second, and an age limit of 4 s. `reads(per_call, per_second)` sets
the exchanges: a sample keeps the narrowest of its 1 to 8 exchanges. Keep the rate below the limit
of the server. `reference_error` and `reference_ahead_of_utc` give `OpenError::Settings`, because
each reply gives the error, and the time of NTP is UTC.

A reply gives a sample only when it passes each check: the nonce as its origin time, mode 4,
version 4, a leap indicator other than 3, a stratum from 1 to 15, a root distance of at most 1 s,
and receive and transmit times that are not zero and fit in the round trip. The kernel drops a reply
from another address or port. Each time of the server takes the NTP era nearest to the civil clock
of the host, so the exchange works after 2036-02-07. A kiss-o'-death reply doubles the interval of
the samples, up to 1024 s, for the life of the publisher.

### Read and confirm

```rust,no_run
use std::path::Path;

use rsasync::clock::{Confirmation, MeasuredClock};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The model files in their order, and the user ID of their trusted writer: root.
    let clock = MeasuredClock::open(&[Path::new("/run/rsasync/ptp0")], 0)?;
    let (reading, mark) = clock.read();
    println!("now: {reading:?}");
    // Later, after the next sample of the publisher:
    match clock.confirm(mark) {
        Confirmation::Confirmed(confirmed) => println!("store this evidence: {confirmed:?}"),
        Confirmation::Pending(wait) => println!("ask again after {wait:?}"),
        Confirmation::Unknown | Confirmation::Expired => println!("the time at the mark is not confirmed"),
    }
    Ok(())
}
```

`MeasuredClock::read` gives the first reading of its model files that has a bound, with the source
of its model, `ReadingSource::PtpClock` or `ReadingSource::NtpServer`. Without one, for example when the publisher stopped for longer than its
age limit, it gives the reading of `PhysicalClock`. Use the immediate reading for a decision that
needs the time now.

A confirmed reading waits for the next sample, about 125 ms with the default budget. Its bound is
the intersection of the prediction forward from the sample before the mark and the prediction back
from the sample after it, so it is never wider than the immediate bound. It exists only when the
sample after the mark passed its check, so a fault that the check finds makes it unknown, not
wrong. Use it for a time that you store as evidence. A mark is valid on its host until the kept
samples move past it, 128 samples. After that, it gives `Confirmation::Expired`.

### Measure an elapsed time

`MeasuredClock::elapsed(first, second)` gives the time of the reference that passed between two
marks of this host, in either order. Its bound comes from the samples of the publisher, so you need
no rate bound of your own. Use it, for example, to move a time interval forward by the local
elapsed time. A check that cannot wait for the next sample, such as a lease check, uses
[`RawClock::mark`](clocks.md#bound-a-suspend-between-two-marks) with a rate bound of its own.

```rust,no_run
use std::path::Path;

use rsasync::clock::{Elapsed, MeasuredClock};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let clock = MeasuredClock::open(&[Path::new("/run/rsasync/ptp0")], 0)?;
    let (_, start) = clock.read();
    // Later, and after the next sample of the publisher:
    let (_, end) = clock.read();
    match clock.elapsed(start, end) {
        Elapsed::Bounded { elapsed, bound } => println!("{elapsed:?} ± {bound:?}"),
        Elapsed::Pending(wait) => println!("ask again after {wait:?}"),
        Elapsed::Unknown | Elapsed::Expired => println!("the elapsed time is not known"),
    }
    Ok(())
}
```

| Result | When |
| --- | --- |
| `Elapsed::Bounded { elapsed, bound }` | A sample after the later mark passed its check, and each sample between the marks passed its check, in one model |
| `Elapsed::Pending(wait)` | No sample after the later mark yet. Ask again after `wait`, the interval of the samples |
| `Elapsed::Unknown` | A sample between the marks missed its check, for example after a suspend, the two estimates below do not overlap, or no model reaches both marks |
| `Elapsed::Expired` | The kept samples no longer reach back to the earlier mark, 128 samples, about 16 s with the default budget |

Two estimates give the elapsed time, and the result is their intersection:

- The raw time of each interval between two samples, at the rate that the samples measure. Its
  bound is that time multiplied by ρ and the uncertainty of the rate. Over 1 s with a ρ of 1 ppm,
  this is about 1 µs.
- The difference of the confirmed readings at the two marks. Its bound is the sum of their bounds,
  1.2 to 1.6 µs at the median confirmed bounds of [Evidence](#evidence), and it
  does not grow with the time between the marks.

Each estimate holds while the raw clock runs within ρ. When the two do not overlap, that assumption
failed between the marks, for example because the rate changed by more than ρ. The result is then
`Elapsed::Unknown`, not a wrong time.

The marks are instants of `CLOCK_MONOTONIC_RAW`, so a time daemon does not move the result.
`Mark::instant()` gives the instant of a mark on the raw domain (see
[Read the raw clock](clocks.md#read-the-raw-clock)).

### Errors

| Error | Cause | Recovery |
| --- | --- | --- |
| `OpenError::Unsupported` | The target, the kernel, or the driver cannot read the clock in the raw clock | Use `PhysicalClock` |
| `OpenError::Published` | Another process publishes the model file | Read it with a `MeasuredClock`, or try again later |
| `OpenError::Settings` | A setting is out of its range, or the number of model files is not from 1 to 4 | Correct the setting |
| `OpenError::Device(kind)` | The device does not open or read, for example with no permission | Grant the permission, or correct the path |
| `OpenError::Socket(kind)` | The UDP socket of an NTP server does not open or connect | Correct the address of the server |
| `OpenError::File(kind)` | The model file does not open, grow, or map | Correct the path or its permission |
| `OpenError::Layout` | The model file is shorter than its layout: no publisher wrote it yet | Start the publisher, then open again |
| `OpenError::Untrusted` | Another user owns the model file, or its group or other users can write it | Give the file to its writer with the mode `0644`, and give that writer's user ID |
| `SampleError::Early(wait)` | The read budget does not permit a sample yet | Sample after `wait`, the value of `next_sample()` |
| `SampleError::Refused(kind)` | The device refused the read, for example above its read limit | Report an alert, and sample again at the next time. The readings keep a sound bound until the age limit |
| `SampleError::Invalid` | The device gave a time before the Unix epoch, or a bracket that runs back | Sample again, and check the device |
| `SampleError::Timeout` | The NTP server sent no valid reply within 100 ms | Sample again at the next time. Report an alert when it repeats |
| `SampleError::Kiss(code)` | The NTP server sent a kiss-o'-death reply, for example `RATE`. The interval of the samples doubled | After `RATE`, sample at the next time. After `DENY` or `RSTR`, stop the publisher: the server refuses this client |
| `SampleError::Reply(error)` | The reply failed a check. `ReplyError` names it: `Short`, `Origin`, `Mode`, `Version`, `Unsynchronized`, `Stratum`, `RootDistance`, or `Time` | Sample again. Report an alert when it repeats: the server is not synchronized, or something answers for it |

### Limits

- A system suspend stops the raw clock, so an immediate reading can be wrong until the next
  sample. The check of that sample misses, so a confirmed reading and an elapsed time cannot be
  wrong for this reason.
  The check finds a stop that is larger than its allowance: the two half brackets, plus the rate
  bound and the uncertainty of the rate over the interval, about 2 µs on EC2. A smaller step of the
  raw clock is outside the bound of both readings.
- The model file names the boot of the kernel. A reader takes no bound from the model of another
  boot, because the raw clock restarts at each boot.
- The in-tree ENA driver does not publish the error of its clock against UTC. Without your value,
  each bound is relative to the PTP clock.
- A step of the PTP clock, for example at a leap second, misses a check. A clock that smears a leap
  second differs from UTC by up to 0.5 s near the leap second, and that difference is not in the
  bound.
- Each process that can write the model file can forge each bound. Keep the file writable only by
  its writer.
- An NTP server sets each bound against UTC, and the exchange has no authentication (no NTS). A
  host on the path to the server can forge a reply. Use a server on the host or in its data center,
  and own its leap-second policy: a server that smears a leap second differs from UTC by up to 0.5 s
  near it.

## Steps of the civil clock

A correction or a step of the civil clock changes the next reading. It never changes an instant of a
`NativeClock` or of a measured reading, so it never moves a deadline, a timer, or a measured
estimate. A set of the civil clock on Linux also
clears the synchronized state of the kernel, so the readings have an unknown bound until the time
daemon synchronizes the clock again.

## Evidence

On EC2 c8i.4xlarge, Ubuntu 26.04, Linux 7.0.0-1016-aws, x86_64, with chrony synchronized to the
Amazon Time Sync Service:

- A reading had a bound of 5.712 ms and `ReadingSource::SystemClock`.
- The test `a_step_of_the_civil_clock_moves_no_monotonic_timer`, which needs `CAP_SYS_TIME`, stepped
  the civil clock forward by 60 s. The next reading had an unknown bound. A timer on the
  `Suspend::Pauses` native clock fired at its deadline, 1 s after its insert, and not before. The
  test then stepped the civil clock back.

On EC2 c8g.4xlarge, Ubuntu 26.04, Linux 7.0.0-1016-aws, aarch64, with chrony synchronized to the
same service, a reading had a bound of 1.111 ms and `ReadingSource::SystemClock`.

On macOS, a reading has an unknown bound. No Windows run has occurred yet.

### Measured physical time

On EC2 i7i.xlarge (x86_64) and i8g.xlarge (aarch64, Graviton4), Ubuntu 26.04, Linux
7.0.0-1018-aws, the ENA PTP clock was on, and chrony used it as its preferred source. In 30
minutes on each host, one publisher at the default budget served 8 reader processes. A separate
checker read the PTP clock with its own code twice each second and compared each reading with it.

| Measure | i7i.xlarge | i8g.xlarge |
| --- | --- | --- |
| Readings that missed the PTP clock: immediate, confirmed | 0 of 3,340, 0 of 3,330 | 0 of 3,340, 0 of 3,330 |
| Bound relative to the PTP clock, p50 and p99 | 864 ns, 925 ns | 693 ns, 1,317 ns |
| Confirmed bound, p50 and p99 | 805 ns, 847 ns | 599 ns, 690 ns |
| chrony's terms (offset, root dispersion, half the root delay), p50 | 6.3 µs | 6.4 µs |
| The bound of the kernel, p50 | 6 µs | 506 µs |
| `MeasuredClock::read`, and one read of `CLOCK_MONOTONIC_RAW` | 42.1 ns, 21.5 ns | 59.2 ns, 31.7 ns |
| Largest ρ in use, with a floor of 1 ppm | 1 ppm | 2.6 ppm |
| Largest measured change of the rate in 16 s | Below 0.4 ppm, the smallest that it can show | At least 0.65 ppm |

- The bound of the kernel is chrony's value plus 0 or 500 µs, by the time of the read in its
  second, so its p50 depends on that time.
- The device counters showed about 131,000 reads of the PTP clock by all of its readers, chrony
  too, with none expired, skipped, or failed. `strace` counted 74 system calls on i7i.xlarge, and
  76 on i8g.xlarge, in a run of about 1.4 × 10^8 reads, so a read makes no system call.
- A step of `CLOCK_REALTIME` by +60 s changed no reading. A stop of the publisher grew the bound by
  ρ plus the uncertainty of the rate each second, and the readings came from `PhysicalClock` after
  the age limit of 1 s. A second process took the model file when the first one ended, and its
  readings had a bound again 0.5 s later.
- The oscillator of i8g.xlarge changed its rate by more than a quarter of the 1 ppm floor, so the
  publisher raised ρ. On i7i.xlarge, 1 ppm held in this run, but not in one later run (see
  [Elapsed time](#elapsed-time)). The qualified floor of both host types is 3 ppm.
- The relative bound has no error of the PTP clock against UTC, because the in-tree ENA driver does
  not publish it.

### Elapsed time

On the same host types, chrony was stopped, and one publisher used the floor of 1 ppm on
i7i.xlarge and 3 ppm on i8g.xlarge. For 270 s, a checker read the PTP clock twice each second. It
compared the elapsed time from each mark to the marks 0.5 s, 2 s, and 10 s before it with the PTP
clock. From 60 s to 120 s, the frequency of the kernel was 500 ppm higher, as a time daemon can set
it.

| Measure | i7i.xlarge | i8g.xlarge |
| --- | --- | --- |
| Rate of `CLOCK_MONOTONIC` against the PTP clock: before, during, after | 0.15, 499.81, −0.42 ppm | 0.05, 489.77, 0.00 ppm |
| Rate of the raw clock against the PTP clock: before, during, after | 5.25, 4.91, 4.68 ppm | −10.22, −10.23, −10.26 ppm |
| Elapsed times that missed the PTP clock: 0.5 s, 2 s, 10 s | 0 of 535, 0 of 529, 0 of 516 | 0 of 535, 0 of 532, 0 of 516 |
| Elapsed bound p50: 0.5 s, 2 s, 10 s | 557 ns, 1,625 ns, 1,635 ns | 1,056 ns, 1,316 ns, 1,323 ns |
| Elapsed bound p99: 0.5 s, 2 s, 10 s | 2,036 ns, 2,030 ns, 1,999 ns | 1,217 ns, 1,472 ns, 1,468 ns |
| Unknown elapsed times | 3 at 2 s | None |

- The change of the frequency moved `CLOCK_MONOTONIC` by about 500 ppm. It did not move the raw
  clock.
- On i7i.xlarge, in the first minute, the rate of the raw clock changed by 1.5 ppm, above the
  floor of 1 ppm, and the publisher raised ρ to 6.2 ppm. The two estimates of three elapsed times
  did not overlap, so they were unknown. No result was wrong.
- The cause of that change is not known. In a later run on each host type, AES kept each CPU busy
  for 3 minutes, and then the host was idle for 6 minutes. The largest change of the rate was below
  0.4 ppm on i7i.xlarge and 0.67 ppm on i8g.xlarge. So 3 ppm, the floor of both host types, is
  about twice the largest change of all runs.
- A build that used `CLOCK_MONOTONIC` in place of the raw clock failed: its publisher missed a
  check at each change of the frequency, and two of its readings missed the PTP clock.

### NTP server

On the same host types, chrony kept the Amazon Time Sync Service as its source. For 30 minutes,
one publisher sampled `169.254.169.123` at the defaults of `PublisherSettings::ntp`, with a floor
of 1 ppm on i7i.xlarge and 3 ppm on i8g.xlarge. Twice each second, a checker compared each bound
against UTC with the PTP clock. The PTP clock is the instrument here, and its own error against UTC
is not in the check.

| Measure | i7i.xlarge | i8g.xlarge |
| --- | --- | --- |
| Readings that missed the PTP clock: immediate, confirmed | 0 of 3,599, 0 of 3,595 | 0 of 3,600, 0 of 3,596 |
| Bound against UTC: p50, p99, maximum | 131 µs, 228 µs, 1,689 µs | 108 µs, 129 µs, 959 µs |
| Confirmed bound against UTC: p50, p99, maximum | 123 µs, 199 µs, 233 µs | 106 µs, 126 µs, 141 µs |
| chrony's terms: p50, p99, maximum | 105 µs, 232 µs, 296 µs | 103 µs, 154 µs, 181 µs |
| The bound of the kernel, p50 | 4.6 ms | 4.1 ms |
| Exchanges with no reply in 100 ms | 16 of 1,798 | 19 of 1,798 |
| Elapsed bound p50: 0.5 s, 2 s, 10 s | 1.5 µs, 6.3 µs, 35 µs | 2.1 µs, 8.5 µs, 42 µs |

- The bound is within chrony's terms at p99. At the median, it is 26 µs wider on i7i.xlarge and
  5 µs wider on i8g.xlarge. chrony measures the round trip with timestamps of the kernel. The
  exchange measures it on the raw clock in the process, so its system calls are a possible cause.
- Two parts of the exchange keep the bound narrow. Before them, the p99 bound was 1,478 µs and
  770 µs. The spin keeps the wake of the thread out of the bracket: C6 of i7i.xlarge has an exit
  latency of 190 µs. The published intersection keeps one slow reply from widening the readings.
- The service answered about one request in three at 4 requests each second, so keep the default
  rate of 1 exchange each second.
