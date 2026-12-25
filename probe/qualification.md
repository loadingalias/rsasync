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
RT-T1 and T3 use HTTP on Threadripper. RT-T2 uses closed-loop Xeon or Graviton4.
All three differ from this shape. Report the RT-T4 NIC and kernel floors separately.
Allow 4 KiB per connection after worker warmup.

## R803 — Mixed mode

Measure a local 1 KiB TCP path and a separate 4 KiB direct-read path.
Use RT-M1 with 120 s per phase and 20 ms slices. Measure alone, with CPU work, with I/O and with both.
Alternate 100 ms of CPU work and 100 ms idle. Use 128 KiB sequential reads at depth 32 for storage interference.
Match completed background bytes and compute work, foreground rate and CPU limits across implementations.
Compare total CPU and foreground p999 against Tokio alone and split, Compio plus Tokio and Monoio plus Tokio under equal load.
Require both named wins. Report the change from each foreground-only run separately.
RT-M2 uses Broadwell and memcached. RT-M3 measures a kernel hazard. Neither decides this comparison.
Allow 4 KiB per connection or outstanding read. Report worker cost separately.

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
Compare local and movable modes separately with the corresponding Tokio scheduler.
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
Allow 4 KiB per child in the supervisor after the fixed capacity charge. Report child processes separately.

Preserve the method in Subrosa `174cf0e`. Include the 8 MiB root thread in the start time.
The median of 201 empty starts must be at most 500 µs.
Use the median of 15 means of 2,000 yields and the median of 2,001 empty compute jobs. Each limit is 20 µs.
For 2,001 job returns, sort wake times and use index 1,980 from zero. Require at most 50 µs.
A 200 ms job permits at most two root polls. Report each missed bound.
Compare actual builds and tests separately with 1, 5 and 30 clients under one machine budget.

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
These batches share a process. Use fresh processes for the 4 KiB check.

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
Each process contributes its arithmetic mean per child. The [common method](#common-method) gives the interval on the 12 paired ratios.
The report gives mean times in nanoseconds. Windows CPU uses `candidate_cycles` and `floor_cycles` per child.
Divide the floor by the candidate within each pair. The same 0.97 lower bound applies to CPU on every platform.
Use the untraced pairs for spawn, supervisor CPU, thread counts and the 4 KiB memory check.
Use the exit pairs for kernel exit to resume against one driver event cycle. Exclude the final write from this interval.
Check the thread and memory results separately. A passing ratio alone cannot qualify a backend.

### Locate supervisor CPU on Linux

Use one idle Linux ARM64 host with epoll and the release build above.
Check that `sudo -n perf` can read the scheduler and system call tracepoints.
Record each path once without tracing. Reverse the order for the profiles.

```sh
python3 -I probe/build.py target/children.json epoll children 16
python3 -I probe/build.py target/floor.json epoll floor 16
python3 -I probe/build.py target/floor-profile.json epoll floor 16 --trace profile
python3 -I probe/build.py target/children-profile.json epoll children 16 --trace profile
```

Use the untraced process CPU totals for the cost of launch and collection.
Launch ends with all children waiting for input. Collection ends after the last wait and both drains.
Each interval includes one acknowledgement and the next report from the supervisor.
The process clock excludes the observer and child processes.
Keep each thread's change in `schedstat` and the difference from the process total. The reads are separate.

Use the profiles to identify the operations in each interval. Tracing and clock reads add work.
Do not use these times in the comparison. Each stage includes all supervisor threads that ran during it.
For example, a blocking worker can start the command during submission. The readers can run during the wait.

| Stage | rsasync | Direct |
| --- | --- | --- |
| `prepare` | Prepare the command | Same |
| `submit`, `spawn` | Submit the job, then await the registered child | Spawn on the root |
| `markers`, `settle` | Read both markers, start three tasks per child, then yield once per batch | Read both markers |
| `observer` | Send the loaded report and read the reply | Same |
| `input` | Close stdin | Same |
| `wait`, `finish` | Join the wait, then join both readers, verify and yield | Drain both outputs, wait and verify |
| `event` | — | Wake, wait and turn the driver |

Keep the CPU outside these stages separately. Count supervisor system calls, wakes and switches by thread and interval.
Keep the raw events to distinguish a wake of a service thread from a wake of a child.

### Separate command CPU from service CPU

Use these three diagnostic observations on one idle Linux ARM64 host. Keep perf recording off.

```sh
python3 -I probe/build.py target/direct-cpu.json epoll floor 16 --trace cpu
python3 -I probe/build.py target/service-cpu.json epoll service 16 --trace cpu
python3 -I probe/build.py target/children-cpu.json epoll children 16 --trace cpu
```

The direct and service controls use the same command, pipe checks, release order and event cycle.
Only the service control submits the command to two blocking workers. The root waits for the reply with `wait_blocking`.
Each control reads `CLOCK_THREAD_CPUTIME_ID` around `Command::spawn` on the thread that runs it.
Keep these readings inside the process CPU total. Subtract their sum once from the combined submit and spawn stages.
The remainder includes clock reads and the work outside the command. The worker can start before submission returns.
Check that the worker CPU covers all command readings. Keep the service control separate from the direct floor.

Full supervision uses the normal async reply, process descriptor, exit watch and pipe registrations.
Its process clock gives stage totals. It has no clock inside the production job.
Compare whole launch intervals as well as stages. Keep each result out of the qualification ratios.

### Does a second blocking worker change launch CPU?

Use one idle Linux ARM64 host, epoll and one release binary. Run 12 pairs of fresh supervisors without perf.
Use 64 serial launches per supervisor and 64 job slots in both services. Stop at the first failure. Keep every record.

```bash
set -eu
mkdir target/service-pairs
for pair in {1..12}; do
    order=(1 2)
    if (( pair % 2 == 0 )); then order=(2 1); fi
    for workers in "${order[@]}"; do
        python3 -I probe/build.py "target/service-pairs/$pair-$workers.json" epoll service 64 --trace cpu --workers "$workers"
    done
done
```

Only `service` accepts `--workers`. It defaults to two. Both services launch and reap two children before the warm sample.
The first two entries of `launch_workers` identify these launches. Each worker must run a warmup command.
Worker numbers follow first use. The job reads its thread identity after the command clock stops and before it returns the reply.
The recorder excludes warmup from `launches_per_worker` and `worker_changes`. A change means that consecutive launches ran on different threads.

Use launch CPU per child as the primary measure. Divide the two-worker mean by the one-worker mean within each pair.
Use the [common method](#common-method) for the 95% interval after all 12 pairs. A value above one means that two workers used more CPU.
Report command CPU, the remaining worker CPU and the root CPU separately. Keep any gap between the thread and process clocks.
`spawn_outside_command_ns` covers submission and return on both threads. It overlaps `worker_outside_command_ns`. Do not add them.
This diagnostic changes the worker count. It cannot isolate the cost of switching threads or decide the two-worker qualification.

### Does launch CPU stay higher after two jobs overlap?

Use the same host and sampling rules as the warm worker diagnostic. Start workers on demand with two threads at most and 64 job slots.
Keep one process, root, driver and service for two batches of 64 serial launches. Drain the first batch before starting the next.

```bash
set -eu
mkdir target/service-transition
for pair in {1..12}; do
    order=(serial overlap)
    if (( pair % 2 == 0 )); then order=(overlap serial); fi
    for jobs in "${order[@]}"; do
        python3 -I probe/build.py "target/service-transition/$pair-$jobs.json" epoll service 64 --trace cpu --transition "$jobs"
    done
done
```

Each batch starts with two unmeasured commands. The first batch runs both jobs in sequence on one worker.
Between batches the first job gives the child to the root and waits up to five seconds for release.
The root checks both pipe markers and keeps both children alive until the second command returns.

- With `serial`, release the first job and take its reply before submitting the second job.
- With `overlap`, wait for the second job and both pipe markers before releasing the first job.

The jobs overlap in the second case. The two calls to `Command::spawn` run in sequence in both cases.
Drain both children before the second warm sample. Exclude the transition and thread startup from both launch intervals.
Require one worker before the transition, two after overlap and one after the serial control.
Keep the original thread identities. Reject a failed job, a timeout or a worker that missed warmup.
The recorder stores the first batch under `before` and the second at the top level.

Use launch CPU per child as the primary measure. Divide the second mean by the first for each supervisor.
For each pair, divide the overlap ratio by the serial ratio. This accounts for the effect of repeating a batch.
Use the [common method](#common-method) for the 95% interval after all 12 pairs. Keep every record. Stop at the first failure.
An interval above one shows higher CPU after overlap on this host. Report command, other worker and root CPU separately.
Report worker changes, collection CPU and elapsed spawn time. Keep this service diagnostic outside the full supervision comparison.

### Does alternating between two live workers cost more than reuse?

Run 12 fresh supervisors on one quiet Linux ARM64 host with epoll and no perf.
Give each supervisor two identical blocking services with one warm worker and 32 job slots each.
Keep the same root, driver, workers, queues and budget across four batches. Release and reap all children after each batch.
The two queues let the probe choose a worker with the public API. Production uses a shared queue.

```bash
set -eu
mkdir target/assignment
for trial in {1..12}; do
    first=reuse
    if (( trial % 2 == 0 )); then first=alternate; fi
    python3 -I probe/build.py "target/assignment/$trial.json" epoll service 64 --trace cpu --assignment "$first"
done
```

Run two unmeasured commands before every batch, first on worker 0 and then on worker 1.
Each cell below gives the first two measured workers. Repeat that pair for all 64 serial launches.

| First assignment | Batch 1 | Batch 2 | Batch 3 | Batch 4 |
| --- | --- | --- | --- | --- |
| `reuse` | 0, 0 | 0, 1 | 1, 0 | 1, 1 |
| `alternate` | 0, 1 | 0, 0 | 1, 1 | 1, 0 |

Check the full sequence and the same four supervisor threads. Each worker runs 64 measured commands under each policy.
Read `sched_getcpu` immediately before and after the thread CPU clock interval for each command.
Keep both CPU numbers in `command_cpus`. Include both calls in the launch total. Reject a CPU outside the allowed set.
Equal readings do not rule out a move away and back. Report boundary changes separately from worker changes.

Use launch CPU per child as the primary measure. Within each supervisor, pool both batches of each policy.
Divide the alternation mean by the reuse mean. Use all 12 ratios with the [common method](#common-method) for the 95% interval.
An interval above one indicates higher CPU with alternation in this control. Stop on invalid data. Use no interim result.
Report CPU inside the command, other worker CPU, root CPU, collection CPU and elapsed spawn time separately.
Keep all launches, including descriptor growth. This control cannot decide a production change or replace full supervision evidence.

### Locate the Linux exit event

Use `--trace exits` for fork and exit events alone. The profile includes both events.
The recorder starts [perf](https://man7.org/linux/man-pages/man1/perf-record.1.html) after warmup and waits for its acknowledgement.
Use a dedicated host. The exit recorder uses per-CPU events with [kernel filters](https://docs.kernel.org/trace/events.html#event-filtering).
Filter forks by the thread IDs of the warm supervisor. Filter exits by the executable name `probe`.
Check every event against the supervisor and child IDs. Reject foreign events or a change of filter.
Keep the per-process profile for system call attribution separate. It attaches events to the supervisor and its descendants.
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

## R615 — UDP receive modes

Use a quiet Linux host with io_uring and perf. Reserve separate physical cores for the recorder, each generator and each worker.
Set the host receive buffer limit to at least 4 MiB on the ephemeral host. Each socket requests 4 MiB.
For one worker, preview the host from a clean detached worktree with Bash 5.

```sh
bash probe/run-udp-keepalive.sh --qualify aws-linux-x64
```

After approval, append `--execute` before any comparison options. Use `aws-linux-arm64-bench` for ARM64.
The launcher runs the UDP tests and the comparison below. It uses one SSH session for idle updates during measurement.
The recorder checks the session after each observation and both shutdown timers before and after the series.
Keep the original shared-core results separate. Stop expansion on a loss or an invalid observation.

For a direct run without the host manager, use a new output path for each setting.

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
   Count RECVMSG submissions at the scheduled offer in separate runs. Keep tracing off for the 12 timing pairs.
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

### Diagnose UDP latency at a fixed offer

Use the same Linux setup and release build. Use a verified offer from a completed comparison.
For example, the first x64 comparison used 24,079 bursts per second.

```sh
mkdir -p benchmark_results
python3 -u -I probe/udp.py "$revision" benchmark_results/udp-latency.json --trace-rate 24079
```

1. Use one worker and one complete burst per receive. Choose `--burst gro` (default) or `--burst 1`.
   Each observation can trace up to two million measured bursts, including the 125% headroom check.
2. Check headroom on each path. Run multishot, linked batches, linked batches and multishot at the fixed rate.
   Keep all six observations separate from [qualification](#common-method). A trace changes the work and memory cost.
3. Keep the JSON and each numbered pair of `.send` and `.receive` files together.
   Each file stores little-endian 64-bit monotonic timestamps in nanoseconds, in verified burst order after warmup.
   Each burst has two send timestamps and one verification timestamp. A split burst or a missing timestamp invalidates the trace.
4. Read `latency.mean_ns` for the full window and `latency.tail_mean_ns` for the bursts at the p99.9 rank and above.
   `before_send` measures the delay from the scheduled time to the send call.
   `inside_send` ends when the call returns or verification finishes, whichever comes first.
   `after_send` measures the remaining time to verification. It includes any queue, worker and verification time after return.
   The sender and receiver can run at the same time. These intervals cannot identify which thread caused an overlap.

### Match UDP verification gaps to the receiver

Use the [fixed offer](#diagnose-udp-latency-at-a-fixed-offer) with one local worker and at least three physical cores.
Linux must allow `sudo -n perf` and the scheduler and io_uring tracepoints.
Use `--trace-receiver separate` to keep the worker, sender and recorder on separate cores.
Keep all six observations outside [qualification](#common-method).

```sh
mkdir -p benchmark_results
python3 -u -I probe/udp.py "$revision" benchmark_results/udp-switches.json --trace-rate 24079 --trace-receiver separate
```

1. Check both modes at 125% of the offer. Trace both modes at the fixed offer in both orders.
   The recorder waits up to ten seconds for [perf to enable events](https://man7.org/linux/man-pages/man1/perf-record.1.html).
   Check that `kernel_enabled_ns` precedes `bound.start_ns` in every trace.
   Save the numbered `.events` files with the sender and receiver timestamps.
   Each line gives the thread ID, CPU, monotonic time in seconds with nine decimal places and event name.
2. Record every [switch](https://github.com/torvalds/linux/blob/v7.0/include/trace/events/sched.h) on the worker CPU. Keep wake events from all CPUs.
   Use the names and IDs in the switch record. The event header can give `-1` at thread exit.
   The next switch must start with that incoming thread ID. Stop on a broken sequence or a different switch CPU.
   Compare `decoded_counts` from `.events` with `perf_stats` from [perf report](https://man7.org/linux/man-pages/man1/perf-report.1.html).
   Require agreement with `binary_counts` from the independent [record reader](https://github.com/torvalds/linux/blob/v7.0/tools/perf/Documentation/perf.data-file-format.txt).
   Keep repeated lines. A count difference invalidates the trace.
3. Count one [completion](https://github.com/torvalds/linux/blob/v7.0/include/trace/events/io_uring.h) per verified burst, including warmup.
   Filter by worker and result size. Multishot includes the 192 reserved bytes.
   Check the independent kernel count in `counts.io_uring:io_uring_complete`. It uses the same filter with `perf stat`.
   Keep the numbered `.cqe` file in recording order. Each little-endian record holds monotonic nanoseconds and `user_data` (64 bits each).
   The signed result and unsigned completion flags follow (32 bits each). The file excludes ring and request addresses.
   Require each timestamp to match the corresponding completion in `.events`.
   Match measured completions in order between send entry and verification. Stop on missing, extra, lost or mistimed events.
4. Read `latency.gaps` for intervals longer than 500 µs between successive verifications.
   Split each interval at the next burst's completion. A completion before the interval leaves zero time before completion.
   Separate gaps where the send returned by the next scheduled offer.
5. Read `latency.tail_after_send_ns` for total time after send return in the slowest bursts.
   Each burst counts its own wait. Several bursts can wait through the same gap.
6. Check each gap's `runnable_by_thread_ns` and the slowest bursts' `latency.tail_runnable_by_thread_ns`.
   Each sum must equal the corresponding `runnable` time before and after completion combined.
   Each key gives the thread ID and name at switch out. Thread ID zero identifies the idle thread.

The recorder clips each scheduler interval to the time under study.
An overlap shows which thread the guest scheduled. Interrupts or host pauses can take time within that interval.

| Field | Worker state |
| --- | --- |
| `scheduled` | The guest scheduler has the worker on CPU. Interrupts and host pauses can take time here. |
| `before_waking` | The worker left the CPU and the wake request has yet to start. |
| `waking` | The worker is off CPU between `sched_waking` and `sched_wakeup`. |
| `runnable` | The worker can run and waits for the switch back to it. |
| `off_without_wake` | The worker left the CPU and returned without a wake event. |

To compare recorder placement, use `--trace-receiver` without a value and a new output path.
This adds two headroom checks per mode and four controls without kernel tracing, for 14 observations.
The worker and sender keep their cores. Multishot shares the sender core with the recorder first. Linked batches use the separate core first.
Compare `latency.peak_send` with the memory sample interval from `sample_start_ns` through `sample_end_ns`.

### Isolate the UDP recorder

An older [perf recorder](https://github.com/torvalds/linux/commit/022c64992af554cfd8c564bff86100fb5ed98678) can write the end of one batch again.
Both readers then report the same extra samples. Use a numbered source before comparing SSH sessions.

1. Use a clean detached worktree. Inspect the plan with `bash probe/run-udp-keepalive.sh --isolate`.
2. Get approval for one ephemeral `aws-linux-x64` host, standard setup and the recorder build.
   Both launch modes use Ubuntu perf and install `linux-tools-aws` if necessary.
   They use `build-essential`, `bison`, `flex`, `pkg-config`, `libelf-dev`, `libtraceevent-dev` and `zlib1g-dev`.
   The guest checks the [perf 7.0.0 archive](https://cdn.kernel.org/pub/linux/kernel/tools/perf/v7.0.0/sha256sums.asc) and builds a temporary recorder with the upstream fix.
   This build omits the hardware event tables. It records kernel tracepoints. Ubuntu perf counts hardware events and reads the recordings.
   For a manual receiver trace, select the corrected recorder with `--perf-record /absolute/path/to/perf`.
3. Run `bash probe/run-udp-keepalive.sh --isolate --execute`. Keep the normal host manager updates.
   On a separate core, the probe verifies 1,048,576 consecutive `lseek` results per recorder.
4. Inspect `benchmark_results/recorder.json`, `recorder-build` and both pairs of `.seeks` and `.events` files.
   Each `.seeks` record holds unsigned monotonic nanoseconds and a signed return value in file order (little-endian, 64 bits each).
   A repeated offset must have its original timestamp. A missing result or a reader count difference invalidates the check.
   Require zero repeats with the corrected recorder. Report whether the system recorder reproduced the fault.
5. Check collection and teardown. Confirm removal with `~/dev-machines/dev-machine status auto aws-linux-x64`.

### Compare SSH keepalives during UDP receives

Use one approved ephemeral `aws-linux-x64` host and the [receiver procedure](#match-udp-verification-gaps-to-the-receiver).
Keep all 12 observations outside qualification. The launcher needs Bash 5 and the local host manager.

1. Start in a clean detached worktree. Run `bash probe/run-udp-keepalive.sh` to inspect the host plan.
2. After [isolation](#isolate-the-udp-recorder), get separate approval for the host, standard setup and the same recorder build.
   Run `bash probe/run-udp-keepalive.sh --execute`. The manager retains its idle timer, lease and teardown.
   Each local update request permits one guest write. The guest exits on closed input or after 45 seconds without a request.
3. Check both receive modes at 30,099 bursts/s with each method. Read the fixed-rate traces at 24,079 bursts/s separately.
   Fresh sessions bracket the persistent session. Each method runs multishot then linked batches, then the reverse order.
   The worker, sender and recorder keep separate cores.
4. Check `benchmark_results/updates` against `udp.json`. Each line gives the method, shell PID, request index and wall times before and after the command.
   Subtract `realtime_offset_ns` after conversion to nanoseconds. The recorder rejects clock offset changes of 1 ms or more.
   Require one complete update per window. A persistent session must start before measurement and keep the same PID.
   Check `logins` for SSH session times and process IDs on the guest monotonic clock.
5. Count bursts due from 500 ms before each update start until 500 ms after it.
   Report exposure, bursts at or above 84.480 µs, latency percentiles and runnable waits by thread. Retain all bursts.
6. Check the collection and teardown results. Confirm removal with `~/dev-machines/dev-machine status auto aws-linux-x64`.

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

## R627 — Stream buffer calibration

Use one quiet four-CPU Linux ARM64 host with native io_uring and incremental buffer rings.
Build the exact revision. Keep the output path unique.

```sh
cargo build --locked --release -p probe
python3 -I probe/streams.py "$revision" target/streams.json
```

Reserve CPU 0 for control, CPU 1 for the local server and CPUs 2 and 3 for the generator.
Use 1,024 TCP connections and 1,536 slots of 64 KiB including one whole slot in incremental mode.
Verify each 64-byte and 4 KiB reply by worker, connection, scheduled instant and contents.
Each echo sends the selected lease through completion. The next receive starts after the send.
The server makes no application payload copy. The kernel can still copy bytes.

1. Test whole single, incremental single and whole multishot receives. Require the active mode.
   Split the last 16 bytes of reply 32 across receives. Hold those bytes until reply 64.
   Repeat on each stream every 32 replies. Check that close releases the views.
2. Count ownership separately with `--audit`. Track each aligned slot through its last application reference.
   Count a return when all regions have reached the caller and all those references end.
   This counts slots eligible for reuse. It excludes empty receives and the time to refill the kernel ring.
   Record the remaining suffix separately. Count receive submissions and completions with `ENOBUFS` on server threads.
   Count instructions on the server CPU. Include connect, 4 seconds at 20,000 requests per second, one loaded sample and drain.
3. Disable the audit and counters. Release each reply immediately. Use fresh processes and seed 627.
   Offer 56,000 requests per second and check 125% headroom at 70,000. Check 80,000 separately.
   Use 5 seconds of warmup and 30 seconds of traffic. Apply the [recorder checks](#recorder-check) to every offer.
   Stop at the first invalid observation. Preserve it. These offers cannot establish saturation or choose a default.

Use `python3 -I probe/streams.py target/debug/probe` for the whole-slot ownership check on macOS or Linux.
Use `python3 -I probe/test_record.py target/debug/probe` to check the client against missing, partial, corrupt and replayed replies.

### Capacity and paired trials

Use a quiet Linux host with four separate cores. Use a unique file for each size and retention policy.
The recorder chooses the first hardware thread of each core for control, the server and two client workers.
Keep the other hardware threads idle. Use the calibration build command above.

```sh
python3 -u -I probe/streams.py "$revision" target/retained-64.json 64 retain
```

1. Select `64` or `4096` and `immediate` or `retain`. Keep the same slot count, ownership checks and separate diagnostics.
2. Measure capacity with `--rate saturate`. Keep one request outstanding per stream. Send the next request after the full verified reply.
   Require all replies through EOF and at least 95% of one server CPU over the traffic duration.
   Record a null offer. Use only the independent numeric schedule for latency.
3. For each whole-slot mode, take 70% of the lower capacity in requests per second. Round down to an integer.
   Check the generator at 125% of that offer, rounded up, on each affected mode. Stop on an invalid observation.
4. Follow the [common method](#common-method) at saturation and at each numeric offer.
   Use fresh processes, five seconds of warmup and a 30-second window.
   Use seed 627 for calibration and 628 through 639 for trials. Reverse the mode order each round.
   Share an incremental observation across references only at the same setting and offer.
5. Count server task time and instructions on its CPU over connect, traffic, one loaded sample and drain.
   Divide by all verified replies in that interval. Use window completions for throughput.
   Take the loaded memory sample halfway through the window. Keep each raw counter and the socket queues.

To compare pool sizes, append the numeric offer of the matching single-receive comparison.
Keep the request size, retention policy and architecture. Use a new output file.
Measure the peak number of live slots in a separate four-second audit with the full pool.
Use the smallest power-of-two ring that covers this peak. Add one whole slot to this count.
Compare this pool with the full incremental pool. Check headroom again on the same host before the 12 pairs.
The peak describes this trace. Retaining a view for longer can exhaust the smaller pool.

Read a complete file with `python3 -I probe/compare-streams.py < target/retained-64.json`.
The candidate uses incremental slots or, for pool sizing, the smaller incremental pool.
The PSS ratios use changes from the warm sample. The upper endpoints give uncharged bytes per connection.
If any PSS change is zero or negative, keep the signed changes. The log ratio is undefined.
Mark that metric inconclusive. It cannot pass the no-loss check. Keep every pair for the other metrics.
Keep the output with its input. A metric win alone cannot qualify a default change.

## R706 — Safe API against the driver

Compare the safe API with direct use of the driver on one quiet io_uring host. `probe facade` runs one operation of the
examples in each round: a TCP send and its receive, a datagram and its receive, or a read of a file in the page cache.
The reference `direct` is a loop that drives its own driver. The candidate `local` is a root of `block_on`, and the
candidate `movable` is a task of one movable worker. Each path has the same payload, buffers, checks and CPU.

```sh
cargo build --release --locked -p probe && TMPDIR=$PWD/target python3 -I probe/facade.py > facade.jsonl
```

`TMPDIR` puts the file on a disk file system. io_uring runs a read of tmpfs on another thread of the kernel.

1. Count the kernel entries of a round. A candidate must have no more than `direct`.
2. Count the user instructions of a round at 4 KiB and at 32 KiB. A copy adds at least 896 instructions, and a path
   that adds more than 448 has one. On x86-64, a setting of glibc keeps its copies out of `rep movsb`, which is one instruction.
3. Compare the time of a round at 4 KiB in 12 trials with fresh processes. Use each of the six orders two times.
   Require the lower bound of 0.97 of the common method.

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
