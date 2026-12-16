"""Collect one build-root observation with the R801 recorder. No comparison runs here."""

import argparse
import ctypes as c
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import threading
import time

common = runpy.run_path(str(Path(__file__).with_name("record.py")))
require = common["require"]
output = common["output"]


def mac(pid, parent):
    lib = c.CDLL(None)
    # sys/resource.h, rusage_info_v0. The UUID occupies two words before the Mach tick counts.
    usage = (c.c_uint64 * 12)()
    require(lib.proc_pid_rusage(pid, 0, usage) == 0, f"cannot read usage for {pid}")
    sample = dict(footprint_bytes=usage[9])
    if parent:
        # sys/proc_info.h, PROC_PIDTASKINFO. Six 64-bit fields precede the twelve integers.
        task = (c.c_uint64 * 12)()
        require(lib.proc_pidinfo(pid, 4, c.c_uint64(0), task, c.sizeof(task)) == c.sizeof(task),
                "cannot read the thread count")
        scale = (c.c_uint32 * 2)()
        require(lib.mach_timebase_info(scale) == 0, "no Mach timebase")
        sample.update(threads=(c.c_int32 * 24).from_buffer(task)[21],
                      cpu_ns=(usage[2] + usage[3]) * scale[0] // scale[1])
    return sample


def linux(pid, parent):
    root = Path("/proc") / str(pid)
    sample = dict(pss_bytes=common["linux_pss"](root))
    if parent:
        clock = c.c_int()
        require(c.CDLL(None).clock_getcpuclockid(pid, c.byref(clock)) == 0, "no process CPU clock")
        sample.update(threads=len(list((root / "task").iterdir())),
                      cpu_ns=time.clock_gettime_ns(clock.value))
    return sample


def windows(pid, parent):
    # PROCESS_MEMORY_COUNTERS_EX2 on 64-bit Windows. Reject an OS that returns only EX.
    kernel = c.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.restype = c.c_void_p
    handle = c.c_void_p(kernel.OpenProcess(0x410, False, pid))
    require(handle.value, f"cannot open process {pid}")
    try:
        counters = (c.c_uint64 * 12)()
        counters[0] = c.sizeof(counters)
        require(kernel.K32GetProcessMemoryInfo(handle, counters, c.sizeof(counters)) and counters[10],
                "no private working set")
        sample = dict(private_working_set_bytes=counters[10])
        if parent:
            start, end, system, user = (c.c_uint64() for _ in range(4))
            require(kernel.GetProcessTimes(handle, c.byref(start), c.byref(end), c.byref(system),
                                           c.byref(user)), "no process CPU time")
            ids = output("powershell.exe", "-NoProfile", "-Command", f"(Get-Process -Id {pid}).Threads.Id")
            threads = [int(value) for value in ids.splitlines()]
            sample.update(threads=len(threads), thread_ids=threads, cpu_ns=(system.value + user.value) * 100)
        return sample
    finally:
        kernel.CloseHandle(handle)


def snapshot(pid, pids):
    read = {"darwin": mac, "linux": linux, "win32": windows}[sys.platform]
    supervisor = read(pid, True)
    children = [read(child, False) for child in pids]
    key = {"darwin": "footprint_bytes", "linux": "pss_bytes", "win32": "private_working_set_bytes"}[sys.platform]
    require(supervisor["threads"] > 0 and all(item[key] > 0 for item in [supervisor, *children]),
            "missing thread or memory measurement")
    return dict(supervisor=supervisor, children=children, resident_bytes=supervisor[key],
                tree_bytes=supervisor[key] + sum(child[key] for child in children))


def validate(data, mode, count):
    warm, loaded, drained = (data[phase] for phase in ("warm", "loaded", "drained"))
    result = data["result"]
    for key in ("spawn_ns", "event_ns" if mode == "floor" else "exit_upper_ns"):
        require(len(result[key]) == count and all(type(x) is int and x > 0 for x in result[key]),
                f"incomplete {key}")
    cpu = drained["supervisor"]["cpu_ns"] - warm["supervisor"]["cpu_ns"]
    require(cpu > 0, "no measurable CPU time")
    data["supervisor_cpu_ns_per_child"] = cpu / count
    if mode == "children":
        require(result["other_polls"] == [0] * count, "one exit polled another child")
        require(loaded["charged_bytes"] > warm["charged_bytes"] > 0, "missing charge")
        require(drained["charged_bytes"] == warm["charged_bytes"], "a charge remained after drain")
        delta = loaded["resident_bytes"] - warm["resident_bytes"]
        charge = loaded["charged_bytes"] - warm["charged_bytes"]
        data["uncharged_bytes_per_child"] = (delta - charge) / count


def collect(data, probe, mode, backend, count):
    args = [probe, "build", mode, backend]
    data.update(command=args, backend=backend, reference="174cf0e")
    if mode == "costs":
        run = subprocess.run(args, capture_output=True, text=True, timeout=90, check=False)
        data.update(status=run.returncode, stderr=run.stderr, stdout=run.stdout)
        data["result"] = json.loads(run.stdout)
        require(run.returncode == 0, run.stderr or "no cost verdict")
        return
    args.append(str(count))
    with common["process"](*args, stdin=-1, stdout=-1, stderr=-1) as proc:
        # A blocking read of a pipe needs a deadline on Windows as well as on Unix.
        watchdog = threading.Timer(150, proc.kill)
        watchdog.start()
        try:
            for phase in ("warm", "loaded", "drained"):
                line = proc.stdout.readline(16384)
                if not line:
                    data.update(status=proc.wait(timeout=5), stderr=proc.stderr.read().decode())
                    raise ValueError(f"missing {phase} sample: {data['stderr']}")
                row = data[phase] = json.loads(line)
                require(row["phase"] == phase, "sample out of order")
                pids = row["pids"]
                expected = count if phase == "loaded" else 0
                require(len(pids) == len(set(pids)) == expected and proc.pid not in pids,
                        "missing or duplicate child")
                row.update(snapshot(proc.pid, pids))
                proc.stdin.write(b"+")
                proc.stdin.flush()
            out, err = proc.communicate(timeout=10)
            data.update(status=proc.returncode, stderr=err.decode(), stdout=out.decode())
            data["result"] = json.loads(out)
            require(proc.returncode == 0, data["stderr"] or "supervisor failed")
        finally:
            watchdog.cancel()
    validate(data, mode, count)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("backend", choices=["kqueue", "iocp", "uring", "epoll"])
    parser.add_argument("mode", choices=["costs", "children", "floor"])
    parser.add_argument("count", nargs="?", type=int)
    args = parser.parse_args()
    if (args.mode == "costs") != (args.count is None) or args.count is not None and not 1 <= args.count <= 1024:
        parser.error("only children and floor take a count in 1..=1024")
    os.environ["LC_ALL"] = "C"
    revision = output("git", "rev-parse", "HEAD")
    require(not output("git", "status", "--porcelain"), "record a clean revision")
    probe = "target/release/probe" + (".exe" if os.name == "nt" else "")
    with common["record"](args.path, revision, "R812", args.mode) as record:
        record["executable"] = output("git", "hash-object", probe)
        collect(record, probe, args.mode, args.backend, args.count)
