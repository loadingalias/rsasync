"""Collect one build-root observation with the R801 recorder. No comparison runs here."""

import argparse
from contextlib import ExitStack, contextmanager
import ctypes as c
import json
import os
from pathlib import Path
import re
import runpy
import select
import subprocess
import sys
import tempfile
import threading
import time

common = runpy.run_path(str(Path(__file__).with_name("record.py")))
require = common["require"]
output = common["output"]


def mac(pid, parent):
    lib = c.CDLL(None)
    # sys/resource.h, rusage_info_v1. The UUID occupies two words before the Mach tick counts.
    usage = (c.c_uint64 * 18)()
    require(lib.proc_pid_rusage(pid, 1, usage) == 0, f"cannot read usage for {pid}")
    require(usage[10] and not usage[11], f"expected live process {pid}")
    sample = dict(pid=pid, footprint_bytes=usage[9], start_ticks=usage[10], child_elapsed_ticks=usage[17])
    if parent:
        # sys/proc_info.h, PROC_PIDTASKINFO. Six 64-bit fields precede the twelve integers.
        task = (c.c_uint64 * 12)()
        require(lib.proc_pidinfo(pid, 4, c.c_uint64(0), task, c.sizeof(task)) == c.sizeof(task),
                "cannot read the thread count")
        scale = (c.c_uint32 * 2)()
        require(lib.mach_timebase_info(scale) == 0 and all(scale), "no Mach timebase")
        sample.update(threads=(c.c_int32 * 24).from_buffer(task)[21], timebase=list(scale),
                      cpu_ns=(usage[2] + usage[3]) * scale[0] // scale[1])
    return sample


def linux(pid, parent):
    root = Path("/proc") / str(pid)
    sample = dict(pss_bytes=common["linux_pss"](root))
    if parent:
        clock = c.c_int()
        require(c.CDLL(None).clock_getcpuclockid(pid, c.byref(clock)) == 0, "no process CPU clock")
        tasks = sorted(task.name for task in (root / "task").iterdir())
        sample.update(threads=len(tasks), tasks=tasks, cpu_ns=time.clock_gettime_ns(clock.value))
    return sample


@contextmanager
def windows_process(pid):
    kernel = c.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.restype = c.c_void_p
    # SYNCHRONIZE, PROCESS_QUERY_INFORMATION and PROCESS_VM_READ.
    handle = c.c_void_p(kernel.OpenProcess(0x100410, False, pid))
    require(handle.value, f"cannot open process {pid}")
    try:
        yield kernel, handle
    finally:
        kernel.CloseHandle(handle)


def windows_times(kernel, handle):
    start, end, system, user = (c.c_uint64() for _ in range(4))
    require(kernel.GetProcessTimes(handle, c.byref(start), c.byref(end), c.byref(system), c.byref(user)),
            "cannot read process times")
    return start.value, end.value, (system.value + user.value) * 100


def windows_threads(kernel, pid):
    ids = output("powershell.exe", "-NoProfile", "-Command", f"(Get-Process -Id {pid}).Threads.Id")
    kernel.OpenThread.restype = kernel.LocalFree.restype = c.c_void_p
    names = {}
    for tid in ids.splitlines():
        # THREAD_QUERY_LIMITED_INFORMATION. A thread can exit after enumeration.
        thread = c.c_void_p(kernel.OpenThread(0x0800, False, int(tid)))
        require(thread.value, f"cannot open thread {tid}")
        try:
            require(kernel.GetProcessIdOfThread(thread) == pid and tid not in names, f"invalid thread {tid}")
            name = c.c_wchar_p()
            require(kernel.GetThreadDescription(thread, c.byref(name)) >= 0, f"cannot read thread name {tid}")
            try:
                names[tid] = name.value or ""
            finally:
                kernel.LocalFree(name)
        finally:
            kernel.CloseHandle(thread)
    return names


def windows(pid, parent):
    with windows_process(pid) as (kernel, handle):
        # PROCESS_MEMORY_COUNTERS_EX2 on 64-bit Windows. Reject an OS that returns only EX.
        counters = (c.c_uint64 * 12)()
        counters[0] = c.sizeof(counters)
        require(kernel.K32GetProcessMemoryInfo(handle, counters, c.sizeof(counters)) and counters[10],
                "no private working set")
        start, _, cpu = windows_times(kernel, handle)
        sample = dict(pid=pid, start_ticks=start, private_working_set_bytes=counters[10])
        if parent:
            cycles = c.c_uint64()
            require(kernel.QueryProcessCycleTime(handle, c.byref(cycles)), "cannot read supervisor cycles")
            threads = windows_threads(kernel, pid)
            sample.update(threads=len(threads), thread_names=threads, cpu_ns=cpu, cpu_cycles=cycles.value)
        return sample


def snapshot(pid, pids):
    read = {"darwin": mac, "linux": linux, "win32": windows}[sys.platform]
    supervisor = read(pid, True)
    children = [read(child, False) for child in pids]
    key = {"darwin": "footprint_bytes", "linux": "pss_bytes", "win32": "private_working_set_bytes"}[sys.platform]
    require(supervisor["threads"] > 0 and all(item[key] > 0 for item in [supervisor, *children]),
            "missing thread or memory measurement")
    return dict(supervisor=supervisor, children=children, resident_bytes=supervisor[key],
                tree_bytes=supervisor[key] + sum(child[key] for child in children))


def cpu_counter(data):
    return "cpu_cycles" if data.get("os") == "Windows" else "cpu_ns"


def supervisor_cpu(data, count):
    warm, loaded, drained = (data[phase]["supervisor"] for phase in ("warm", "loaded", "drained"))
    key = cpu_counter(data)
    for sample in (warm, loaded, drained):
        require(type(sample.get(key)) is int and sample[key] >= 0, f"missing or invalid {key}")
    for phase, start, end in (("launch", warm, loaded), ("collection", loaded, drained)):
        cpu = end[key] - start[key]
        require(cpu > 0, f"no measurable {phase} {key}")
        data[phase] = {key: cpu, f"{key}_per_child": cpu / count}
        if key == "cpu_cycles":
            require(end["cpu_ns"] >= start["cpu_ns"] >= 0, "Windows CPU time went backwards")
        require(start.get("tasks") == end.get("tasks"), f"supervisor thread change during {phase}")
    data[f"supervisor_{key}_per_child"] = (drained[key] - warm[key]) / count


def validate(data, mode, count):
    warm, loaded, drained = (data[phase] for phase in ("warm", "loaded", "drained"))
    result = data["result"]
    for key in ("spawn_ns", "exit_upper_ns" if mode == "children" else "event_ns"):
        require(len(result[key]) == count and all(type(x) is int and x > 0 for x in result[key]),
                f"incomplete {key}")
    supervisor_cpu(data, count)
    if mode == "children":
        resumes = result["resume_ns"]
        require(len(resumes) == count and all(type(ns) is int and ns > 0 for ns in resumes)
                and all(a < b for a, b in zip(resumes, resumes[1:])), "invalid root resume times")
        require(result["other_polls"] == [0] * count, "one exit polled another child")
        require(loaded["charged_bytes"] > warm["charged_bytes"] > 0, "missing charge")
        require(drained["charged_bytes"] == warm["charged_bytes"], "a charge remained after drain")
        loaded_gap = loaded["resident_bytes"] - loaded["charged_bytes"]
        warm_gap = warm["resident_bytes"] - warm["charged_bytes"]
        data["uncharged_bytes_per_child"] = (loaded_gap - warm_gap) / count
        data["loaded_gap_bytes_per_child"] = loaded_gap / count


def exit_filters(tids):
    """Only the warm supervisor threads fork. Each child runs the same probe executable."""
    return [" || ".join(f"common_pid == {tid}" for tid in sorted(map(int, tids))), 'comm == "probe"']


@contextmanager
def linux_trace(data):
    """Attach after warmup. Keep the root stopped until perf acknowledges the clocked events."""
    events = ["sched:sched_process_fork", "sched:sched_process_exit"]
    trace = data["trace"] = dict(mode="exits", events=events, clock="mono")
    with tempfile.TemporaryDirectory() as directory:
        control, ack, path = (Path(directory) / name for name in ("control", "ack", "perf.data"))
        os.mkfifo(control)
        os.mkfifo(ack)
        # Keep per-task perf events out of the children's fork and exit paths.
        tasks = Path("/proc") / str(data["supervisor_pid"]) / "task"
        trace["filters"] = exit_filters(task.name for task in tasks.iterdir())
        args = ["sudo", "-n", "perf", "record", "--clockid", trace["clock"], "--delay=-1",
                f"--control=fifo:{control},{ack}", "-o", str(path), "--all-cpus"]
        for event, expression in zip(events, trace["filters"], strict=True):
            args.extend(["-e", event, "--filter", expression])
        with control.open("r+b", buffering=0) as send, ack.open("r+b", buffering=0) as reply, \
                common["process"](*args, stderr=-1, text=True) as perf:
            send.write(b"enable\n")
            try:
                require(select.select([reply], [], [], 10)[0] and reply.readline(16) == b"ack\n",
                        "perf did not enable the trace")
                yield
            finally:
                send.write(b"stop\n")
                trace["log"] = perf.communicate(timeout=10)[1]
            require(perf.returncode == 0, trace["log"])
        trace["samples"] = output("sudo", "-n", "perf", "script", "--ns", "--show-lost-events",
                                  "-F", "pid,tid,time,event,trace", "-i", str(path))
        require("LOST" not in trace["samples"] and "lost" not in trace["log"].lower(), "lost perf events")


def kernel_exits(data):
    """Match a single-threaded child's fork and exit before using a kernel timestamp."""
    trace = data["trace"]
    require(trace["clock"] == "mono", "incompatible exit clock")
    parent = data["supervisor_pid"]
    workers = data["warm"]["supervisor"]["tasks"]
    require(trace.get("filters") == exit_filters(workers), "wrong exit filters for the warm supervisor")
    warm, loaded, drained = (data[phase]["monotonic_ns"] for phase in ("warm", "loaded", "drained"))
    pids = data["loaded"]["pids"]
    forks, exits = {}, {}
    for line in trace["samples"].splitlines():
        match = re.fullmatch(r"\s*(\d+)/(\d+)\s+(\d+)\.(\d{9}):\s+(\S+):\s+(.*)", line)
        require(match, f"invalid perf sample {line!r}")
        pid, tid, seconds, nanos, event, fields = match.groups()
        ns = int(seconds) * 1_000_000_000 + int(nanos)
        if event == "sched:sched_process_fork":
            child = re.search(r"\bchild_pid=(\d+)\b", fields)
            require(int(pid) == parent and tid in workers and child and re.search(rf"\bpid={tid}\b", fields)
                    and warm <= ns <= loaded,
                    "foreign or mistimed child fork")
            child = int(child[1])
            require(child not in forks, "duplicate child fork")
            forks[child] = ns
        elif event == "sched:sched_process_exit":
            require(pid == tid and re.search(rf"\bcomm=probe pid={pid}\b", fields) and loaded <= ns <= drained,
                    "foreign or mistimed child exit")
            require(int(pid) not in exits, "duplicate child exit")
            exits[int(pid)] = ns
        else:
            raise ValueError(f"unexpected exit trace event {event}")
    require(list(forks) == list(exits) == pids, "missing or out-of-order child identity")
    trace["fork_ns"] = list(forks.values())
    trace["exit_ns"] = list(exits.values())
    exit_latency(data)


def mac_exits(data):
    """Only one leaf child can exit between consecutive reads of the supervisor's cumulative counter."""
    warm, loaded, drained = (data[phase] for phase in ("warm", "loaded", "drained"))
    first, parent, last = (row["supervisor"] for row in (warm, loaded, drained))
    require(first["timebase"] == parent["timebase"] == last["timebase"], "inconsistent Mach timebase")
    numer, denom = parent["timebase"]
    previous = parent["child_elapsed_ticks"]
    require(previous == first["child_elapsed_ticks"], "unexpected child exit during launch")
    samples = data["result"]["reaps"]
    exits = []
    preceding = loaded["monotonic_ns"]
    for pid, child, (reaped, total) in zip(loaded["pids"], loaded["children"], samples, strict=True):
        require(pid == child["pid"] == reaped and not child["child_elapsed_ticks"], "unexpected child identity or work")
        start = child["start_ticks"]
        require(warm["monotonic_ns"] <= start * numer // denom <= loaded["monotonic_ns"], "mistimed child start")
        require(total > previous, "missing child lifetime")
        # Reconstruct the absolute tick before conversion. Rounding each part can lose a nanosecond.
        exit_ns = (start + total - previous) * numer // denom
        require(preceding < exit_ns < drained["monotonic_ns"], "unordered or mistimed child exit")
        exits.append(exit_ns)
        preceding = exit_ns
        previous = total
    require(previous == last["child_elapsed_ticks"], "unaccounted child lifetime")
    data["trace"] = dict(mode="exits", clock="CLOCK_UPTIME_RAW", source="ri_proc_exit_abstime", exit_ns=exits)
    exit_latency(data)


def windows_exits(data):
    """The observer holds a handle to each live child until its exit time is final."""
    trace = data["trace"]
    require(trace["clock"] == "FILETIME" and trace["source"] == "GetProcessTimes", "wrong Windows exit clock")
    warm, loaded, drained = (data[phase] for phase in ("warm", "loaded", "drained"))
    previous = loaded["utc_ns"]
    exits = []
    # FILETIME counts 100 ns ticks since 1601. The probe uses the Unix epoch.
    epoch = 116_444_736_000_000_000
    for pid, child, (actual, start, end) in zip(loaded["pids"], loaded["children"], trace["times"], strict=True):
        require(pid == child["pid"] == actual and start == child["start_ticks"], "wrong Windows child identity")
        require(warm["utc_ns"] <= (start - epoch) * 100 <= loaded["utc_ns"], "mistimed Windows child start")
        exit_ns = (end - epoch) * 100
        require(previous < exit_ns <= drained["utc_ns"], "unordered or mistimed Windows exit")
        exits.append(exit_ns)
        previous = exit_ns
    trace["exit_ns"] = exits
    exit_latency(data, "utc_ns")


def exit_latency(data, clock="monotonic_ns"):
    trace = data["trace"]
    loaded, drained = (data[phase][clock] for phase in ("loaded", "drained"))
    result = data["result"]
    if "resume_ns" in result:
        previous = loaded
        latency = []
        for exit_ns, resume, upper in zip(trace["exit_ns"], result["resume_ns"], result["exit_upper_ns"], strict=True):
            require(previous <= resume - upper <= exit_ns <= resume <= drained, "exit outside the child's window")
            latency.append(resume - exit_ns)
            previous = resume
        trace["exit_to_resume_ns"] = latency


def check_drain(first, batch):
    """Compare all idle samples with the original warm process, even after a large first allocation."""
    for phase in ("warm", "loaded", "drained"):
        row = batch[phase]
        require(row["charged_bytes"] == first[phase]["charged_bytes"], "charge changed between batches")
        initial, current = first["warm"]["supervisor"], row["supervisor"]
        require(initial["threads"] == current["threads"], "thread count changed during repeated drains")
        if "tasks" in initial:
            require(initial["tasks"] == current["tasks"], "supervisor thread replaced between batches")
        if "thread_names" in initial:
            require(initial["thread_names"] == current["thread_names"], "supervisor thread replaced between batches")
    batch["idle_delta_bytes"] = batch["drained"]["tree_bytes"] - first["warm"]["tree_bytes"]


def collect(data, probe, mode, backend, count, trace, drains):
    args = [probe, "build", mode, backend]
    data.update(command=args, backend=backend, reference="174cf0e")
    # Identical hardware descriptions can come from different instances.
    if sys.platform == "linux":
        data["boot_id"] = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    elif sys.platform == "darwin":
        data["boot_id"] = output("sysctl", "-n", "kern.bootsessionuuid")
    elif sys.platform == "win32":
        data["boot_id"] = output("powershell.exe", "-NoProfile", "-Command",
                                 "(Get-WinEvent -FilterHashtable @{LogName='System';"
                                 "ProviderName='Microsoft-Windows-Kernel-General';Id=12} -MaxEvents 1)"
                                 ".TimeCreated.ToFileTimeUtc()")
        require(data["boot_id"].isdigit(), "missing Windows boot event")
    if mode == "costs":
        run = subprocess.run(args, capture_output=True, text=True, timeout=90, check=False)
        data.update(status=run.returncode, stderr=run.stderr, stdout=run.stdout)
        data["result"] = json.loads(run.stdout)
        require(run.returncode == 0, run.stderr or "no cost verdict")
        return
    args.append(str(count))
    if drains:
        args.append(str(drains))
    env = os.environ.copy()
    env.pop("PROBE_BUILD_EXITS", None)
    perf = trace and sys.platform == "linux"
    mac_trace = trace and sys.platform == "darwin"
    win_trace = trace and sys.platform == "win32"
    if mac_trace:
        env["PROBE_BUILD_EXITS"] = "1"
    with common["process"](*args, stdin=-1, stdout=-1, stderr=-1, env=env) as proc, ExitStack() as monitors:
        data["supervisor_pid"] = proc.pid
        # A blocking read of a pipe needs a deadline on Windows as well as on Unix.
        watchdog = threading.Timer(150, proc.kill)
        watchdog.start()

        def samples(batch):
            for phase in ("warm", "loaded", "drained"):
                line = proc.stdout.readline(16384)
                if not line:
                    data.update(status=proc.wait(timeout=5), stderr=proc.stderr.read().decode())
                    raise ValueError(f"missing {phase} sample: {data['stderr']}")
                row = batch[phase] = json.loads(line)
                require(row["phase"] == phase, "sample out of order")
                pids = row["pids"]
                expected = count if phase == "loaded" else 0
                require(len(pids) == len(set(pids)) == expected and proc.pid not in pids,
                        "missing or duplicate child")
                if perf and phase == "warm":
                    monitors.enter_context(linux_trace(data))
                row.update(snapshot(proc.pid, pids))
                if sys.platform == "linux":
                    row["monotonic_ns"] = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
                elif mac_trace:
                    row["monotonic_ns"] = time.clock_gettime_ns(time.CLOCK_UPTIME_RAW)
                elif win_trace:
                    if phase == "loaded":
                        handles = [monitors.enter_context(windows_process(pid)) for pid in pids]
                    elif phase == "drained":
                        times = []
                        for kernel, handle in handles:
                            require(kernel.WaitForSingleObject(handle, 0) == 0, "Windows child still running")
                            start, end, _ = windows_times(kernel, handle)
                            times.append([kernel.GetProcessId(handle), start, end])
                        data["trace"] = dict(mode="exits", clock="FILETIME", source="GetProcessTimes", times=times)
                    row["utc_ns"] = time.time_ns()
                if perf and phase == "drained":
                    monitors.close()
                proc.stdin.write(b"+")
                proc.stdin.flush()

        try:
            if drains:
                batches = data["batches"] = []
                for _ in range(drains):
                    batch = dict(os=data["os"])
                    batches.append(batch)
                    samples(batch)
                    # One bounded line holds the times of up to 1,024 children.
                    batch["result"] = json.loads(proc.stdout.readline(256 * 1024))
                    validate(batch, mode, count)
                    check_drain(batches[0], batch)
            else:
                samples(data)
            out, err = proc.communicate(timeout=10)
            data.update(status=proc.returncode, stderr=err.decode(), stdout=out.decode())
            require(proc.returncode == 0, data["stderr"] or "supervisor failed")
            if drains:
                require(not out, "unexpected output after the last batch")
                return
            data["result"] = json.loads(out)
        finally:
            watchdog.cancel()
    validate(data, mode, count)
    if mac_trace:
        mac_exits(data)
    else:
        require(not data["result"]["reaps"], "unexpected child lifetime samples")
    if win_trace:
        windows_exits(data)
    if perf:
        kernel_exits(data)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("backend", choices=["kqueue", "iocp", "uring", "epoll"])
    parser.add_argument("mode", choices=["costs", "children", "floor"])
    parser.add_argument("count", nargs="?", type=int)
    parser.add_argument("--drains", type=int, choices=range(2, 9),
                        help="measure idle memory after each child batch in one supervisor")
    parser.add_argument("--trace", choices=["exits"], help="record the kernel exit of each child")
    args = parser.parse_args()
    if (args.mode == "costs") != (args.count is None) or args.count is not None and not 1 <= args.count <= 1024:
        parser.error("children and floor need a count in 1..=1024. Omit it for costs")
    if args.drains and (args.mode != "children" or args.trace):
        parser.error("--drains requires children without tracing")
    if args.trace and args.mode == "costs":
        parser.error("--trace requires children or floor")
    os.environ["LC_ALL"] = "C"
    revision = output("git", "rev-parse", "HEAD")
    require(not output("git", "status", "--porcelain"), "record a clean revision")
    probe = "target/release/probe" + (".exe" if os.name == "nt" else "")
    with common["record"](args.path, revision, "R812", args.mode) as record:
        record["executable"] = output("git", "hash-object", probe)
        collect(record, probe, args.mode, args.backend, args.count, args.trace, args.drains)
