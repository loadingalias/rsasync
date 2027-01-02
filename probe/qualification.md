# Measurement plans for the runtime

Freeze this file, the baseline snapshot and both source revisions before the first observation.
A group below defines a separate comparison for each workload, target, mode and reference.
R801 owns the method. The task of each group owns its benchmark and its results.

## Common method

1. Use the safe application API. Match payloads, results, admission limits, durability, cancellation and completion boundaries.
   Count only verified completed work. Keep failed operations, their latency and their causes separately.
2. Report quiet bare metal and a cloud VM separately. Use the same machine for both implementations of each paired comparison.
   Build the Tokio reference outside the repository. Compare against the fixed public records separately.
   An unknown or different CPU class, OS, kernel class, workload or measurement method makes a public comparison directional.
   Retain it with the mismatch. Never use it to decide a gate.
3. For each setting use 12 independent trials with fresh processes. Alternate the order of paired runs, six pairs each way.
   Do not inspect interim verdicts. Use every trial. Stop on invalid data and retain the failed run.
   Do not replace an observation. A new revision starts a new series.
4. Divide candidate throughput by reference throughput. For time, work and memory divide the reference by the candidate.
   For a public number, hold the reference constant. For a measured reference use one ratio per pair.
   Take the natural log of each positive ratio. Compute the mean and sample standard deviation of these 12 values.
   Exponentiate the mean plus and minus 2.201 times the standard error for a two-sided 95% Student interval.
   Test an exact zero floor directly. Never divide by zero.
5. Require the lower bound to reach 0.95 for p99 and p999 latency and 0.97 for other metrics.
   For a named win require 1.10 for throughput per core or CPU efficiency and 1.25 for tail latency or memory.
   Each other metric must pass its no-loss threshold. An upper bound below the threshold means a loss.
   A crossing interval is inconclusive. Preserve both outcomes with their cause and owner.
6. For each request require at most the user plus kernel instructions of work-stealing Tokio.
   Use software counters for task time. On VMs count instructions on the isolated server CPUs, never per thread.
   Include each kernel polling core in the CPU denominator. Report the counters, scope and running time.
7. For open-loop work, schedule independently of completion. Count from the scheduled time through the entire reply.
   Verify generator headroom with a separate offer at 1.25 times the planned rate. Keep send lag and completions for both.
   Stop if replies are missing, send lag grows across the window or the generator saturates.
   Fix the load from a separate calibration before comparison. Use the lower sustainable rate of the pair.
8. Measure the warmed and loaded process tree with Linux PSS, macOS physical footprint or Windows private working set.
   Record bytes after drain, OS threads and kernel socket bytes separately. Compare resident deltas with the same method.
   For rsasync subtract the change in charged bytes from the resident delta. Divide by the units below.
   Use the arithmetic mean plus 2.201 standard errors as the upper 95% endpoint over the 12 observations.
   A memory result fails if that endpoint exceeds its declared headroom. A charge alone cannot show physical release.

The following headroom limits cover allocation overhead, caller storage and touched stack pages outside the charge.
They are prospective limits for these plans. Report the difference in every group.

## R802 — Local TCP

Use 1 KiB requests and replies at 1,000 and 10,000 connections. Measure saturation per core and p99 and p999 at 70%.
Require both named wins. Use a separate generator, a 10 s warmup and a 60 s window.
Limit server cores before the NIC limits the result. Compare Tokio on the same host.
Use the counters of each host between warmup and drain. Reject a window if either network allowance counter rises.
Require a reply to every scheduled request, including during calibration. Stop if a case has no valid window.
Inspect server idle time separately before attributing the limit to the runtime.
RT-T1 and T3 use HTTP on Threadripper. RT-T2 uses closed-loop Xeon or Graviton4.
All three differ from this shape. Report the RT-T4 NIC and kernel floors separately.
Allow 4 KiB per connection after worker warmup.

For the standalone local and movable Tokio servers, set `PROBE_TOKIO` to the frozen comparison revision.
The default is `evidence/R820-close` (Tokio 1.55.0). The pair launcher prints the commit and builds with its lock file.
It checks that both servers use the same handler. Standalone profiling requires `perf` on the server before the run.
The mixed timing launcher rejects `PROBE_PROFILE`.

## R803 — Mixed mode

One local worker serves an echo while seven movable workers get bursts of work. Compare one rsasync runtime with one
Tokio runtime for both, and with Tokio, Monoio or Compio for the echo next to a Tokio runtime for the bursts.
The commit `PROBE_RIVALS` holds these servers:

```sh
export PROBE_TARGET=aws-pair-arm64 PROBE_RIVALS=evidence/R803-path-plan PROBE_WINDOW=10
export PROBE_CASES="$(for bursts in none cpu io both; do
  for server in mixed tokio-one tokio-split monoio-tokio compio-tokio; do echo "$server:1000:60000:$bursts"; done
done | paste -sd' ' -)"
DEV_MACHINE_AWS_PLACEMENT_GROUP=<cluster group> \
  ~/dev-machines/dev-machine run rsasync $PROBE_TARGET --ephemeral --execute --local bash probe/run-pair.sh
```

1. Each server gets CPUs 0 to 7. The echo and the one queue of the network use CPU 0, and the bursts use the others.
2. A burst starts every 200 ms and has a fixed amount of work. A window counts only when each burst ended before the next.
   Require 50 completed bursts in 10 s for each active load. Require zero for `none`.
   Count completions from the sample start up to, but excluding, its end. Use the server monotonic clock for both boundaries.
   Keep each burst ID, scheduled start, actual start, last send, last read, completion and received byte count.
   Each I/O burst transfers 200 blocks of 128 KiB on each of 32 streams. A combined burst transfers 100 blocks per stream.
   Check each byte against the sent pattern. Join each sender and each reader through EOF.
   Reject a wrong length, a missing ID or a completion 200 ms or more after its scheduled start.
   Keep the earlier byte-count trials separate from the trials that check the content of each burst.
3. Send 60,000 requests of 1 KiB each second on 1,000 connections, in windows of 10 s with slices of 20 ms.
4. The three loads with bursts decide: 1.25 for p99.9 and 1.10 for the CPU of the host. Report `none` separately.
   All servers do the same work in the bursts, so also report the CPU above that of `none`.
5. RT-M2 uses Broadwell and memcached. RT-M3 measures a hazard of the kernel. Neither decides this comparison.

### Separate the echo, memory and CPU costs

Keep the original 20 cells and their results. Use a separate series for the combined load.
Use the same one-queue network setup and CPU grant on each server. Enable `--bytes 1024` to verify the identity of every reply.
The 20 ms slices also give `after_offer_ns` for the whole window.
The client removes each request's own send lag before it computes this distribution.
It includes both network directions, both kernels, the server and the client after the pacer wait.
Only latency from the scheduled instant decides the comparison.

Use separate processes for timing, memory, instructions, system calls and traces.
Keep both host records on failure. Stop the series at its first invalid observation. Never replace a window.
Enabling CPU counters on x64 VMs took up to 78 ms inside a 10 s sample.
The counters can cover 99% of the sample while the delay changes p99.9.
Keep the original paired results and flag the affected series. Never discard individual slow windows.

1. Use [window.py](window.py) on both hosts for timing. Use [mixed.py](mixed.py) on the server for costs.
   Use the same builds, offers, burst checks, traffic and order for each series.
   Pass `memory`, `instructions` or `syscalls` as the mode of `mixed.py`. Use `None` for the events of a memory check.
   End each sample on the sample clock. Keep the server alive until the client verifies the last reply.
   Send `done` and a newline to the recorder only after the client succeeds. Close its input on failure.
   Use `--record-mixed` for rsasync. The server uses its network listener and reports the charge for each byte on standard input.
   Require 1,000 connections, 15 client workers, one second of warmup and 500 slices in 10 seconds.
   Check both halves of the generator with [record.py](record.py). Keep every failure. Do not replace a window.
2. Measure PSS, thread count, socket queues and runtime charge after a warm echo, during traffic and after drain.
   Schedule the loaded reading 10 ms into the burst at the middle of the window.
   Take the other two readings between bursts. Require zero established sockets at both readings.
   For each connection report the loaded PSS change, the charge change and the signed difference with its upper 95% endpoint.
   Use the PSS change alone for the rival ratio. Report nonpositive changes separately. They give no log ratio.
   R803 has no separate limit for uncharged bytes. Keep the 0.97 memory threshold.
3. Count user and kernel instructions on CPUs 0 to 7. Require both counts on every CPU for at least 99% of the window.
   Divide their sum by verified requests in the sample. Require 1.00 against work-stealing Tokio.
   Count system calls in separate diagnostic windows. Keep application copies separate from kernel copies.
4. Use `--workers 8 --movable 8 --shared` for the shared placement.
   This selects `Placement::Domain` and `Oversubscription::Allow` within the same eight CPUs.
   Compare two Tokio runtimes on all eight CPUs and on splits of one plus seven and two plus six.
   Use the same burst schedule and completion checks for all configurations.
5. For the rate experiment, test 60,000, 120,000 and 180,000 requests/s at a fixed p99.9 limit of 1 ms.
   Check the generator separately at 125% of each offer. Keep each rate and host group separate.
   Report the highest tested rate that meets the limit in every window through that rate.
   A miss at the first rate gives no lower bound. A pass at the last gives no upper bound.
   Calibration and rates without 12 pairs are diagnostic. They cannot establish a win or replace an equal-work comparison.

## R804 — Random reads

Read 4 KiB at depths 1, 32 and 128 with identical direct I/O, file size and seeded offsets.
Measure IOPS per core, CPU per read, p99 and the gap to fio on the same device.
Require a throughput win. Require a p99 win at depths 1 to 4 on x64, and a p99 loss of at most 5% elsewhere.
From depth 32 the device sets the tail of each runtime. Use CPU efficiency in place of throughput on a device-limited run.
Use E2 NVMe and a separate core ceiling on null_blk or NVMe metal.
RT-F1 uses EPYC 9575F storage. RT-F2 gives device ratings. RT-F3 through F6 differ in device, application or method.
Use Tokio on the same host. Compare IOCP and IoRing at each depth on one Windows host.
Allow 4 KiB per outstanding read beyond charged buffers.

## R805 — Task scheduling

Use RT-S1 for local and remote spawn, busy and idle targets, yield, ping-pong and chained spawn.
Include 12,800 remote spawns with 1, 2, 4, 8, 16, 32 and 64 producers. Measure time and CPU per completed operation.
Also measure a burst of tasks of 1 ms, from another thread and from a task, and a task behind a poll of 5 ms.
Compare local and movable modes separately with the corresponding Tokio scheduler.
For movable TCP, give both servers the request size of the client.
Charge the handler for each complete request, even when TCP splits or combines requests.
Use 1,024 bytes by default, `PROBE_BYTES` for a fixed size or 16 bytes for `PROBE_BURST`.
An older run that charged each read cannot decide a comparison with this handler.
RT-S2 and S5 lack host details. RT-S3 uses 144 Grace workers and S4 uses Windows on Ryzen.
Treat these as directional on Linux E7 and its VM. Allow 256 bytes per live task.

## R806 — Channels

Match RT-C1 for bounded SPSC, MPSC and MPMC, including creation, spawn and join.
Use 10,000 native words at capacity 1 and one million at capacity 100. Separate async and blocking endpoints.
Measure rate and latency. Match senders and receivers. Measure one-shot delivery against the RT-C5 cross-core transfer.
Compare Tokio, Kanal and Crossfire, and for the one-shot also Asyncband. Report unsupported topologies separately.
Compare the permits of a budget with the semaphores of Tokio and Asyncband.
RT-C1 through C4 use mobile Intel, Neoverse N1, hybrid Intel or Ryzen. None matches E7.
Keep RT-C6 separate. Its Ryzen 9950X run uses batches of 32 and 1 KiB messages from 40 producers.
It measures amortized cost. It cannot decide single-message latency.
Allow 128 bytes per occupied slot or one-shot pair.

## R807 — Portable TCP

Use the R802 open-loop shape and no-loss thresholds. Also measure a single connection on loopback.
Test Linux epoll, Windows IOCP and macOS kqueue against Tokio. Include smol on macOS.
RT-B1 uses Ryzen loopback. RT-B2 and T1 use HTTP. Record these differences.
Measure RT-B3 on Windows with one completion cycle and RT-B4 on macOS with one kevent and read/write cycle.
Keep both native floors separate from application throughput. Allow 4 KiB per connection.

## R810 — Timers

Use RT-K1 for 50,000 descending registrations one microsecond apart and 50,000 simultaneous expirations.
Cancel 99,000 of 100,000 timers from 1, 8 and 32 producers. Record operation cost and delivery lateness.
Compare synchronized and spread deadlines at equal resolution against Tokio.
RT-K1 uses Ryzen 9950X3D on Linux 7.1.5. RT-K2 lacks a CPU model. Both are directional on E7.
Allow 128 bytes per live timer.

## R811 — Lifecycle

Test both worker modes. Use RT-I4 for 60 s with no timers. Require zero unsolicited wakes.
Measure CPU, parks and memory between N and N+1 workers. RT-I1 through I3 describe different workloads or hosts.
Use RT-L1 thread and ring setup, RT-L2 one cancel through release and RT-L3 one abort through release times the count.
Compare Tokio startup, shutdown with outstanding I/O and cancellation of 100,000 and one million parked tasks.
Use 1, 8 and 32 producers. At fixed live operation counts of 1 and 64 compare 256 and 65,536 slots.
Measure drain and teardown separately. Allow 256 KiB per added worker and 256 bytes per parked task.

## R812 — Build commands

Use a single root, two blocking threads and one compute thread. Compare Tokio with the same admission limits.
Measure Linux 6.1 and 7.0 on x64 and ARM64 with io_uring and epoll.
Measure macOS ARM64 with kqueue and Windows x64 with IOCP.
Keep the earlier Windows ARM64 measurements separate. Use only the standard GitHub CI runner for native Windows ARM64 tests.
No matching public record exists. Measure the same command on the calling thread and one backend event cycle as floors.
Hold capacity constant for 1, 64 and 1,024 children. Drain both pipes. Retain each buffer until terminal completion.
Measure spawn, exit to resume, CPU per child, threads, other child polls and memory after drain.
Require equal thread counts for one and 1,024 waiting children and zero unrelated wait polls at each exit.
After the capacity charge, allow the supervisor 4 KiB per child, and at least 64 KiB in total. Report child processes separately.
Use the change since warmup from step 8 for this check.
Also report the loaded footprint minus the full loaded charge per child, with the same upper bound.
This difference can be negative when reserved pages remain untouched.
It can also hide new growth, so it does not determine the result.
The first launch touches up to four pages of 16 KiB on macOS, also with no supervisor. This cost does not grow with the count.

Include the 8 MiB root thread in the start time.
The median of 201 empty starts must be at most 500 µs.
Use the median of 15 means of 2,000 yields and the median of 2,001 empty compute jobs. Each limit is 20 µs.
For 2,001 job returns, sort wake times and use index 1,980 from zero. Require at most 50 µs.
A 200 ms job permits at most two root polls. Report each missed bound.
Compare actual builds and tests separately with 1, 5 and 30 clients under one machine budget.

### Compare one test client

Use two release binaries of Subrosa from the same revision with the same features and compiler settings.
Change only the operation under study in a disposable source tree. Record both source revisions and the diff.
Keep CPU placement, worker limits and the toolchain file the same. On Linux or macOS, run both loads.

```sh
python3 -I probe/sr.py "$BASELINE" "$CANDIDATE" "$TOOLCHAIN" --jobs 16 --micros 0
python3 -I probe/sr.py "$BASELINE" "$CANDIDATE" "$TOOLCHAIN" --jobs 16 --micros 2000
```

`TOOLCHAIN` names the project's `rust-toolchain.toml`. Each command uses a new store for each observation.
The probe prepares 4,096 tests with `--no-run`, repeats preparation, runs each case and checks reuse.
It reverses the order for the second pair. A separate trace checks the inventory process and each case for cleanup.
A failure or a 240-second timeout stops the comparison. Use `--cases 8 --jobs 2` to check the procedure.

The JSON reports time to command exit and to the first and last case records in nanoseconds.
CPU time and maximum resident size come from `wait4`. This reports a high-water mark in bytes for an individual process.
Use the untraced pairs for timing and memory. Run each load in a fresh Python process.
Measure the process tree and the admission service separately. Keep preparation in the cost of a new store.
These pairs can locate a cost. They cannot qualify a runtime or replace the multi-client comparison.

### Check the build probe

Use a clean checkout on an idle host. Use `kqueue` on macOS, `uring` or `epoll` on Linux and `iocp` on Windows.
Use a new file for each observation. Run these commands for one short check on macOS.

```sh
cargo build --locked --release -p probe
python3 -I probe/build.py target/costs.json kqueue costs
python3 -I probe/build.py target/children.json kqueue children 2
python3 -I probe/build.py target/floor.json kqueue floor 2
```

The cost check starts services on demand. A yield wakes the root and gives control to the owner once.
The child check reserves 1,024 child slots, 3,072 resources, 3,072 tasks and 3,080 operations at every count.
It starts both blocking threads and the compute thread before the warm sample. Neither path needs selected receive buffers.
The supervisor first spawns, releases and reaps one child. It then holds each measured child at a read of its input.
Each child writes a marker to each output. The supervisor polls each exit wait in its own local task.
It closes one input at a time and verifies both outputs through EOF and the exit status before the next release.
An unrelated poll, a missing result or a charge that remains after drain invalidates the check.

The observer takes three samples. It records the supervisor CPU time over the full interval and reports the children separately.
On Windows the recorder reads the [private working set](https://learn.microsoft.com/en-us/windows/win32/api/psapi/ns-psapi-process_memory_counters_ex2).
It checks each thread's process ID and records its [description](https://learn.microsoft.com/en-us/windows/win32/api/processthreadsapi/nf-processthreadsapi-getthreaddescription) by thread ID.
Count unnamed threads too. Compare the service names with the direct process at the same child count.
Use [process cycles](https://learn.microsoft.com/en-us/windows/win32/api/realtimeapiset/nf-realtimeapiset-queryprocesscycletime) for supervisor CPU on Windows. A short job can finish within one tick of the CPU clock.
Keep the raw CPU times. Never convert cycles to time. Use CPU time on Linux and macOS.
Require the selected counter to advance during both launch and collection. Reject a decrease in either counter.
The floor uses the same command on the calling thread. It times a driver wake, wait and turn for each child.
`exit_upper_ns` starts just before the last child write and ends when the root resumes from the joined wait.
It includes the final write and process teardown. A kernel exit timestamp is still necessary for the exit latency ratio.
Two children can expose an unrelated poll. This short check gives no interval or verdict for the planned counts.

### Check idle memory after repeated drains

Use one warm process to distinguish the first increase in resident memory from growth across batches.
Keep this diagnostic outside the paired series. Use a quiet host and the release build above.

```sh
python3 -I probe/build.py target/drains.json epoll children 1024 --drains 4
```

Use `kqueue` on macOS. The recorder accepts two to eight batches without tracing.
The same root starts one warmup child before the first batch. All batches share one driver, capacity plan and 120-second deadline.
Each batch has its own warm, loaded and drained samples. The recorder checks both pipes and every exit as usual.
It rejects changes in thread count, available thread identities or the charge at corresponding samples.

Read `idle_delta_bytes` in each entry of `batches`. It gives resident bytes after that drain minus the **first** warm reading.
Keep negative values. Report the first increase and each later change. A stable charge alone cannot establish physical release.
These batches share a process. Use fresh processes for the memory check.

### Compare a complete set of child records

Keep one directory per host and backend. Use the same release binary and OS boot for every pair.
The recorder stores the boot ID on Linux and macOS. On Windows it uses the system start event.
Keep the five runtime costs and all diagnostics outside the directory.

1. For each of 1, 64 and 1,024 children, collect 12 pairs of `children` and `floor` without tracing.
2. Collect 12 separate pairs per count with `--trace exits` on both sides.
3. Alternate the order within each series. Keep all 144 JSON files, including any failure.
4. Stop collection on invalid data. Keep the cause and give no verdict for an incomplete series.
5. After collection, run the following command with the record directory as its argument.

```sh
python3 -I probe/compare-build.py target/child-records
```

The command reads the records in each series by start time. It starts no processes under test.
It checks the result against the original probe output.
At each phase it checks the process list and both memory totals against the OS readings.
A conflict invalidates the comparison. Keep the original record and report the conflict.
Each process contributes its arithmetic mean per child. The [common method](#common-method) gives the interval on the 12 paired ratios.
The report gives mean times in nanoseconds. Windows CPU uses `candidate_cycles` and `floor_cycles` per child.
Divide the floor by the candidate within each pair. The same 0.97 lower bound applies to CPU on every platform.
Use the untraced pairs for spawn, supervisor CPU, thread counts and the memory check.
Use the exit pairs for kernel exit to resume against one driver event cycle. Exclude the final write from this interval.
Check the thread and memory results separately. A passing ratio alone cannot qualify a backend.

### Locate the Linux exit event

Use `--trace exits` for the fork and exit events.
The recorder starts [perf](https://man7.org/linux/man-pages/man1/perf-record.1.html) after warmup and waits for its acknowledgement.
Use a dedicated host. The exit recorder uses per-CPU events with [kernel filters](https://docs.kernel.org/trace/events.html#event-filtering).
Filter forks by the thread IDs of the warm supervisor. Filter exits by the executable name `probe`.
Check every event against the supervisor and child IDs. Reject foreign events or a change of filter.
Use `CLOCK_MONOTONIC` for both perf and the probe. Match each fork and exit to one child in release order.
Reject a missing or duplicate event, a lost record or an exit outside the final write and root resume.
Report `exit_to_resume_ns` separately from `exit_upper_ns`.

The kernel emits `sched_process_exit` before it notifies the parent.
[Linux 6.1](https://github.com/torvalds/linux/blob/v6.1/kernel/exit.c#L758-L790) emits it after `exit_mm`.
[Linux 7.0](https://github.com/torvalds/linux/blob/v7.0/kernel/exit.c#L894-L933) emits it before `exit_mm`.
The interval can include kernel cleanup. Keep kernel versions separate. Do not report the event as the first instant a wait can succeed.

### Recover the macOS exit timestamp

Use `--trace exits` with `kqueue children` and `kqueue floor` in separate observations.
Keep the CPU and memory measurements from the runs without this option.
The supervisor reads its cumulative child time once after each wait and both drains.
This read follows the root resume or the direct event cycle. It precedes the release of the next child.

[XNU saves the exit tick](https://github.com/apple-oss-distributions/xnu/blob/main/bsd/kern/kern_exit.c#L1892-L1909) in `ri_proc_exit_abstime` during exit.
It [adds the child's lifetime and its descendants' lifetimes](https://github.com/apple-oss-distributions/xnu/blob/main/bsd/kern/kern_resource.c#L1773-L1787) to the parent's `ri_child_elapsed_abstime`.
Each probe child has no descendants. Only one child can exit between samples.
Add the increase in the counter to that child's start tick. Convert the sum once to nanoseconds with the Mach timebase.
The probe uses [the same clock](https://github.com/apple-oss-distributions/Libc/blob/main/gen/clock_gettime.c#L98-L126) through `CLOCK_UPTIME_RAW`.

Match each process ID and start time to the loaded sample. Require the final counter to match the drained sample.
Reject an exit outside the interval from the final child timestamp to root resume.
Report `exit_to_resume_ns` separately. It includes the kernel work after the exit tick, before status becomes available.
Run `python3 -I probe/test_record.py` on the target to check the timestamp against an exited child before reap.

### Read the Windows exit time

Use `--trace exits` with `iocp children` and `iocp floor` on the same boot.
The observer keeps a [process handle](https://learn.microsoft.com/en-us/windows/win32/procthread/process-handles-and-identifiers) for each child from the loaded sample through drain.
After the supervisor collects each status, the observer checks that each handle signals termination.
It reads the process ID, creation time and exit time with [GetProcessId](https://learn.microsoft.com/en-us/windows/win32/api/processthreadsapi/nf-processthreadsapi-getprocessid) and [GetProcessTimes](https://learn.microsoft.com/en-us/windows/win32/api/processthreadsapi/nf-processthreadsapi-getprocesstimes).

Match each process ID and creation time to the loaded sample. Convert the UTC file times to nanoseconds since the Unix epoch.
The child and root use [precise UTC](https://learn.microsoft.com/en-us/windows/win32/api/sysinfoapi/nf-sysinfoapi-getsystemtimepreciseasfiletime) through Rust `SystemTime`.
Reject an exit outside its release window or out of order. A clock adjustment can invalidate a run.
Only the exit comparison uses these records. Keep the normal spawn, CPU and memory observations free of observer handles at release.

## R816 — Overload in a container

Run each service in a new control group with 256 MiB of memory and no swap, on two CPUs, with the default budget.
A client outside of the group offers 10,000 requests/s on 100 connections, first alone and then beside each load.

| Load | Peers | What each peer does |
| --- | ---: | --- |
| `connections` | 50,000 | Sends 64 bytes every 5 s |
| `unread` | 2,000 | Sends requests of 64 KiB and reads no reply |
| `trickle` | 20,000 | Sends 1 byte each second |
| `state` | 5,000 | Asks for a task that holds 64 KiB for 100 ms |

A kill is the verdict, so one trial for each cell is enough. The kernel must kill no rsasync service.
The client must get at least 90% of the replies that it gets alone, beside each load and after it.
After each load, the charge returns to its first value. The group uses at most 144 MiB: the budget and the socket memory,
each a quarter of the limit, and 16 MiB for the program.
Then repeat all loads for one hour, with silent peers, a child process for each request, and a new connection for each request.
A leak grows with the number of connections and not with the time, and the last load opens most of them.
The memory at idle can grow by at most 4 MiB in the hour, as the upper bound of its 95% interval.

```sh
cargo build --locked --release -p probe
sudo python3 -I probe/overload.py ~/overload target/release/probe
sudo python3 -I probe/overload.py ~/overload target/release/probe --hours 1
```

`--limit` raises the limits of the service, and `--buffers` sets the size of its socket buffers.
The services of the rivals are outside of this repository. `--rivals` takes their binary.

## R615 — UDP receive modes

Use a quiet Linux host with io_uring and perf. Reserve separate physical cores for the recorder, each generator and each worker.
Set the host receive buffer limit to at least 4 MiB. Each socket requests 4 MiB.
A login to the host changes the p99.9, so let no tool log in during the series. Use a new output path for each setting.

```sh
cargo build --locked --release -p probe
python3 -I probe/udp.py verify target/release/probe
python3 -u -I probe/udp.py "$revision" target/udp.json
```

1. Verify the five single and batch paths on macOS or Linux. Linux also checks multishot and coalesced receives.
   For the Mac check, build with the same command and run only the verify command.
2. Use one local worker and 128 slots. Compare multishot with linked batches of 16.
   Each slot holds 65,536 payload bytes. Multishot needs another 192 bytes.
   Send bursts of 32 segments of 1,200 bytes with segmentation and receive offload on loopback.
3. Run a separate pilot on each path at 8,192 bursts per second per worker.
   Use one pilot p99 interval per burst to estimate the sustainable rate. Round down to whole bursts per second.
   Verify that rate for a full window on each path. This calibration gives no saturation claim.
4. Schedule 90% of the lower verified rate. Check both paths at 125% of that offer, rounded up.
   Count RECVMSG submissions at the scheduled offer in separate runs, outside the 12 timing pairs.
   One more run per path samples user and kernel instructions by function on the receiver CPU. It counts nothing else.
5. Use five seconds of warmup and 30 seconds of scheduled work for each process.
   Use seed 615 before the pairs. Use seeds 616 through 627 for the pairs. Reverse the order each time.
   Count latency from the scheduled burst to verification of the received payload and metadata.
   Count each segment once. A missing segment, a late generator or a different backend invalidates the run.
6. Count task time and instructions through socket close, including warmup. Divide by all verified segments.
   Record proportional set size and budget charges before bind, at mid-window and after close.
   Record kernel queue bytes separately. Keep signed memory changes when a ratio has no logarithm.
   Apply the [common method](#common-method). One setting cannot qualify a new default.

Use `--modes multi single`, `--modes single caller` or `--modes movable-selected movable-caller` for the other pairs.
The mode `multi-batch` gives batches of up to 16 datagrams from one multishot receive.
Use `--stall MICROS:EVERY` for movable worker stalls, with the interval in segments.
Use `--burst 1` or `--burst 32` for separate datagrams. Set both payload sizes with `--payload` in bytes.
Use `--slots` for both slot counts and `--equal-memory` to match total slot bytes across paths.
Keep each setting, worker count, load and architecture separate.

## R603 — Zero-copy send on a network path

Use one quiet E6 pair in one cluster placement group. Node 1 sends and node 2 runs the sink.
The sender is one local io_uring worker on CPU 2 with one stream or one UDP socket and 64 pages of 64 KiB.
A page goes again only after each release of its earlier sends. The sink counts the bytes of each stream.
The security group must let node 1 reach TCP and UDP port 7603 of node 2. The standard group has no inbound rule.
Each host stops at its lease limit. Set the limit to the stop time of the campaign.

```sh
DEV_MACHINE_AWS_PLACEMENT_GROUP=<cluster group> DEV_MACHINE_MAX_LEASE_MINUTES=90 \
  ~/dev-machines/dev-machine run rsasync aws-pair-arm64 --ephemeral --execute --local \
  bash probe/run-send.sh | tee send.jsonl
python3 -I probe/send.py send.jsonl
```

1. Compare a copy send with a zero-copy send from ordinary pages (`plain`) and from the registered pool (`registered`).
   Use TCP payloads of 4,096, 8,192, 16,384, 24,576, 32,768 and 65,536 bytes, and UDP datagrams of 1,200, 4,096 and 8,192 bytes.
   Use one segmented UDP send of 61,200 bytes in segments of 1,200 bytes. It has the `plain` mode only.
2. Use 12 trials for each setting. Run each mode one time in each trial, in each of the six orders two times.
   Use 1 s of warm-up and a window of 5 s. Divide the busy time of all sender CPUs by the bytes of the window.
3. Reject a setting when the sink counted other bytes, the device sent fewer packets or reported a drop, or a release had no notice.
   A setting with a copied send is no evidence for a zero-copy send.
4. A mode wins when the lower bound of its cost ratio reaches 1.10 and that of its throughput ratio reaches 0.97.
   The default threshold is the smallest measured size from which each larger measured size is a win.
5. The runner first runs each setting one time for 1 s. A closed port or a mode that fails stops it before the first trial.
   The `preflight` lines are no evidence.
6. The copy flag of a TCP release proves no copy, because the kernel links notifications. The runner counts the calls of
   `skb_copy_ubufs` with a kernel probe in one run of 1 s of each zero-copy TCP setting. Those `proof` lines decide the
   verdict `copied` for TCP. One send to the loopback address is the positive control, and it must count calls.
7. A gathered setting (`--regions`) sends 4, 8 or 16 regions of 4,096 bytes in one kernel send, as a send queue does.
   Use `PROBE_TARGET=aws-pair-x64` for the x64 pair. An empty `PROBE_TCP_BYTES`, `PROBE_UDP_BYTES`, `PROBE_GSO_BYTES` or `PROBE_GATHER` omits those settings.

Check the report with twelve synthetic trials before a campaign. `probe sink` and `probe send --mode copy` also run on macOS.

## Recorder check

Use one quiet Linux ARM64 VM with four CPUs, perf, iproute2 and the pinned Rust tools.
Build the revision that the recorder names. Keep the record path unique.

```sh
cargo build --locked --release -p probe
python3 -I probe/record.py "$revision" target/recorder.json
```

Use a loopback epoll server on one CPU and the open-loop client on another.
Warm the server with a complete request. Offer 10,000 and 12,500 requests per second over 64 connections for four seconds each.
Require every scheduled reply and at least 95% of each offered rate.
Reject a send lag p99 above 1 ms in either half.
Reject a second half above twice the first if it also exceeds 100 µs.
The ten-second counters include connect, one memory sample during traffic, drain and idle time.
The socket bytes cover queued data on the server endpoints. The copy count covers application payload copies on the server.
This check cannot establish saturation, compare implementations or pass a release gate.
