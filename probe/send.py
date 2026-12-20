#!/usr/bin/env python3
"""Compare the runs of `probe/run-send.sh` by the common method of `probe/qualification.md`.

Each trial of a setting gives one ratio for each zero-copy mode against the copy send of the same
trial: the busy host time for each byte (copy / candidate), and the throughput (candidate / copy).
A ratio above one favors the zero-copy mode. The interval is the two-sided 95% Student interval
of the mean of the natural logs. An invalid run stops the report of its setting.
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
    if record["sends"] == 0 or record["busy_ticks"] == 0:
        return "no send or no busy time in the window"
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
    for line in lines:
        if not line.startswith("{"):
            continue
        run = json.loads(line)
        record = run["record"]
        setting = (record["protocol"], record["bytes"], record["segment"])
        settings[setting][run["trial"]][record["mode"]] = run
    print("| Protocol | Bytes | Segment | Mode | Copied sends | CPU for each byte | Throughput | Verdict |")
    print("| --- | ---: | ---: | --- | ---: | --- | --- | --- |")
    for (protocol, size, segment), trials in sorted(settings.items()):
        runs = [run for modes in trials.values() for run in modes.values()]
        reasons = sorted({reason for reason in map(invalid, runs) if reason})
        modes = sorted({mode for trial in trials.values() for mode in trial} - {"copy"})
        complete = len(trials) == TRIALS and all(set(trial) == {"copy", *modes} for trial in trials.values())
        if reasons or not complete:
            print(f"| {protocol} | {size} | {segment} | all | | | | invalid: {'; '.join(reasons) or 'missing runs'} |")
            continue
        for mode in modes:
            pairs = [(trial["copy"]["record"], trial[mode]["record"]) for trial in trials.values()]
            work = interval([cost(copy) / cost(candidate) for copy, candidate in pairs])
            speed = interval([rate(candidate) / rate(copy) for copy, candidate in pairs])
            copied = sum(candidate["copied"] for _, candidate in pairs)
            # A send that the kernel copied is no evidence for a zero-copy send.
            result = "copied" if copied else f"{verdict(work[1], work[2])}; throughput {verdict(speed[1], speed[2])}"
            cells = [f"{value[0]:.3f} ({value[1]:.3f} to {value[2]:.3f})" for value in (work, speed)]
            print(f"| {protocol} | {size} | {segment} | {mode} | {copied} | {cells[0]} | {cells[1]} | {result} |")


if __name__ == "__main__":
    with open(sys.argv[1], encoding="utf-8") as source:
        report(source)
