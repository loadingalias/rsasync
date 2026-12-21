#!/usr/bin/env python3
"""Compare the runs of `probe/run-send.sh` by the common method of `probe/qualification.md`.

Each trial of a setting gives one ratio for each zero-copy mode against the copy send of the same
trial: the busy host time for each byte (copy / candidate), and the throughput (candidate / copy).
A ratio above one favors the zero-copy mode. The interval is the two-sided 95% Student interval
of the mean of the natural logs. An invalid run stops the report of its setting.

The copy flag of a TCP release proves no copy, because the kernel links notifications. A `proof`
line gives the calls of the copy function of the kernel in one run of a TCP setting, and those
calls decide the verdict `copied` there. Only earlier io_uring campaigns can omit the proof.
"""

import json
import math
import sys
from collections import defaultdict
from statistics import fmean, stdev

# The two-sided 95% Student quantile for 11 degrees of freedom: 12 trials.
STUDENT = 2.201
TRIALS = 12
NO_LOSS = 0.97
WIN = 1.10


def invalid(run):
    """The reason that `run` does not count, or None."""
    record = run["record"]
    if min(record["sends"], record["sent"], record["busy_ticks"], record["elapsed_ns"]) <= 0:
        return "no data or no time in the window"
    if run["tx_errors"] or run["tx_dropped"]:
        return "the device reported errors or drops"
    if record["protocol"] == "tcp":
        if run["received"] != record["total"]:
            return "the sink counted other bytes than the sender"
    else:
        segment = record["segment"] or record["bytes"]
        packets = (record["total"] // record["bytes"]) * math.ceil(record["bytes"] / segment)
        if run["tx_packets"] < packets:
            return "the device sent fewer packets than the sender"
    if record["mode"] != "copy" and record["unreported"]:
        return "a release had no notice"
    return None


def interval(ratios):
    """The geometric mean of `ratios` and its 95% interval."""
    logs = [math.log(ratio) for ratio in ratios]
    mean, error = fmean(logs), stdev(logs) / math.sqrt(len(logs))
    return tuple(math.exp(value) for value in (mean, mean - STUDENT * error, mean + STUDENT * error))


def verdict(low, high):
    if low >= WIN:
        return "win"
    if low >= NO_LOSS:
        return "no loss"
    return "loss" if high < NO_LOSS else "inconclusive"


def cost(record):
    """The busy clock ticks of the host for each byte of the window."""
    return record["busy_ticks"] / record["sent"]


def rate(record):
    return record["sent"] / record["elapsed_ns"]


def report(lines):
    settings = defaultdict(lambda: defaultdict(dict))
    proofs = {}
    control = False
    backend = None
    for line in lines:
        if not line.startswith(("proof ", "{")):
            continue
        run = json.loads(line.removeprefix("proof "))
        record = run["record"]
        # Older records came only from io_uring.
        current = record.get("backend", "IoUring")
        if backend is not None and current != backend:
            raise ValueError("compare only one backend per campaign")
        backend = current
        if line.startswith("proof "):
            # The run to the loopback address is the positive control.
            if run["target"].startswith("127."):
                control = run["copies"] > 0
            else:
                key = (record["bytes"], record["regions"], record.get("queue", 0), record["mode"])
                if key in proofs:
                    raise ValueError("duplicate copy proof")
                proofs[key] = run["copies"]
            continue
        # A run of an earlier revision has no count of regions and no queue: each of its sends
        # had one region and its own call.
        setting = (record["protocol"], record["bytes"], record["segment"], record.get("regions", 1), record.get("queue", 0))
        trial = settings[setting][run["trial"]]
        if record["mode"] in trial:
            raise ValueError("duplicate run in one trial")
        trial[record["mode"]] = run
    if not settings:
        raise ValueError("no measured runs")
    print(f"Sender backend: {backend}\n")
    print("| Protocol | Bytes | Segment | Regions | Queue | Mode | Copy flags | Kernel copies | CPU for each byte | Throughput | Verdict |")
    print("| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- | --- | --- |")
    for (protocol, size, segment, regions, queue), trials in sorted(settings.items()):
        runs = [run for modes in trials.values() for run in modes.values()]
        reasons = sorted({reason for reason in map(invalid, runs) if reason})
        modes = sorted({mode for trial in trials.values() for mode in trial} - {"copy"})
        complete = modes and set(trials) == set(range(TRIALS)) and all(
            set(trial) == {"copy", *modes} for trial in trials.values()
        )
        if backend == "Epoll":
            if modes != ["plain"]:
                reasons.append("epoll requires a plain send against a copy send")
            if protocol == "tcp" and (not control or (size, regions, queue, "plain") not in proofs):
                reasons.append("missing TCP copy proof or failed loopback control")
        if reasons or not complete:
            print(f"| {protocol} | {size} | {segment} | {regions} | {queue} | all | | | | | invalid: {'; '.join(reasons) or 'missing runs'} |")
            continue
        for mode in modes:
            pairs = [(trial["copy"]["record"], trial[mode]["record"]) for trial in trials.values()]
            work = interval([cost(copy) / cost(candidate) for copy, candidate in pairs])
            speed = interval([rate(candidate) / rate(copy) for copy, candidate in pairs])
            flags = sum(candidate["copied"] for _, candidate in pairs)
            copies = proofs.get((size, regions, queue, mode)) if protocol == "tcp" else None
            # A send that the kernel copied is no evidence for a zero-copy send.
            copied = flags if copies is None else copies
            result = "copied" if copied else f"{verdict(work[1], work[2])}; throughput {verdict(speed[1], speed[2])}"
            cells = [f"{value[0]:.3f} ({value[1]:.3f} to {value[2]:.3f})" for value in (work, speed)]
            print(f"| {protocol} | {size} | {segment} | {regions} | {queue} | {mode} | {flags} | {'' if copies is None else copies} | {cells[0]} | {cells[1]} | {result} |")


if __name__ == "__main__":
    with open(sys.argv[1], encoding="utf-8") as source:
        report(source)
