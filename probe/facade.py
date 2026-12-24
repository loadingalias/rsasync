#!/usr/bin/env python3
"""Compare the safe API with direct use of the driver on one Linux host (the R706 plan of
`probe/qualification.md`).

usage: cargo build --release --locked -p probe && python3 -I probe/facade.py > facade.jsonl

Each process runs one operation of `probe facade` on one path and on one CPU. The first runs count the kernel entries
and the user instructions of one round under `perf stat`, at two payload sizes. Then each of the 12 trials runs the
paths one time, in each order of the paths two times. A trial gives one ratio for each safe path: the time of `direct`
divided by the time of the safe path. The exit status is 1 when a safe path has more entries, a copy, or a loss.
"""

import json
import math
import os
import subprocess
import sys
from itertools import permutations
from pathlib import Path
from statistics import fmean, stdev

PROBE = Path(__file__).resolve().parent.parent / "target/release/probe"
PATHS = ("direct", "local", "movable")
OPERATIONS = ("tcp", "udp", "file")
SMALL, LARGE = 4096, 32768
ROUNDS = 100_000
CPU = 2
# glibc copies large regions with one instruction on x86-64. Then the count of the instructions would show no copy.
COUNT = ("sudo", "env", "GLIBC_TUNABLES=glibc.cpu.x86_rep_movsb_threshold=1073741824")
COUNT += ("perf", "stat", "-x,", "-e", "raw_syscalls:sys_enter,instructions:u", "--")
# A copy needs one load and one store for each 64 bytes at most, so this is half of the smallest copy.
COPY = (LARGE - SMALL) / 64
# The two-sided 95% Student quantile for 11 degrees of freedom: 12 trials.
STUDENT = 2.201
NO_LOSS = 0.97


def run(path, operation, size, count, before=()):
    plan = ("--path", path, "--op", operation, "--bytes", str(size), "--count", str(count))
    command = (*before, "taskset", "-c", str(CPU), str(PROBE), "facade", *plan)
    return subprocess.run(command, check=True, capture_output=True, text=True, timeout=120)


def events(path, operation, size):
    """The kernel entries and the user instructions of one round: the difference of two runs, which leaves out the start
    and the end of a process. A run adds a tenth of its rounds to warm up."""
    few, many = (
        [float(line.split(",")[0]) for line in run(path, operation, size, count, COUNT).stderr.splitlines()]
        for count in (10_000, 60_000)
    )
    return [round((after - before) / 55_000, 2) for before, after in zip(few, many, strict=True)]


def interval(ratios):
    """The geometric mean of `ratios` and its 95% interval."""
    logs = [math.log(ratio) for ratio in ratios]
    mean, error = fmean(logs), stdev(logs) / math.sqrt(len(logs))
    return [round(math.exp(value), 4) for value in (mean, mean - STUDENT * error, mean + STUDENT * error)]


def main():
    failed = False
    host = os.uname()
    print(json.dumps({"kernel": host.release, "machine": host.machine, "cpu": CPU, "bytes": SMALL, "rounds": ROUNDS}))
    for operation in OPERATIONS:
        entries, copied = {}, {}
        for path in PATHS:
            (entries[path], small), (_, large) = (events(path, operation, size) for size in (SMALL, LARGE))
            copied[path] = round(large - small, 2)
        times = {path: [] for path in PATHS}
        for order in [*permutations(PATHS)] * 2:
            for path in order:
                times[path].append(json.loads(run(path, operation, SMALL, ROUNDS).stdout)["ns"])
        ratios = {
            path: interval([direct / safe for direct, safe in zip(times["direct"], times[path], strict=True)])
            for path in PATHS[1:]
        }
        failed |= any(count > entries["direct"] + 0.01 for count in entries.values())
        failed |= any(growth > COPY for growth in copied.values())
        failed |= any(low < NO_LOSS for _, low, _ in ratios.values())
        row = {"operation": operation, "entries": entries, "growth": copied, "ns": times, "ratio": ratios}
        print(json.dumps(row), flush=True)
    return failed


if __name__ == "__main__":
    sys.exit(main())
