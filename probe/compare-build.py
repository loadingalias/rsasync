"""Compare a complete set of R812 child records from one host and backend. This command starts no probe."""

import argparse
from datetime import datetime
import json
import math
from pathlib import Path
import runpy
from statistics import fmean, stdev

build = runpy.run_path(str(Path(__file__).with_name("build.py")))
require = build["require"]
COUNTS = (1, 64, 1024)
PAIRS = 12
BACKENDS = {("Linux", "epoll"): "Epoll", ("Linux", "uring"): "IoUring",
            ("Darwin", "kqueue"): "Kqueue", ("Windows", "iocp"): "Iocp"}


def margin(values):
    return 2.201 * stdev(values) / math.sqrt(PAIRS)


def ratio(pairs, key):
    # Each fresh process contributes one mean. Children in that process share the same supervisor.
    logs = [math.log(floor[key] / candidate[key]) for candidate, floor in pairs]
    center, radius = fmean(logs), margin(logs)
    low, high = math.exp(center - radius), math.exp(center + radius)
    outcome = "pass" if low >= 0.97 else "loss" if high < 0.97 else "inconclusive"
    unit = key.rsplit("_", 1)[1]
    result = dict(r=math.exp(center), low=low, high=high, outcome=outcome)
    result[f"candidate_{unit}"] = fmean(a[key] for a, _ in pairs)
    result[f"floor_{unit}"] = fmean(b[key] for _, b in pairs)
    return result


def paired(rows):
    require(len(rows) == 2 * PAIRS, "need exactly twelve pairs per setting")
    rows.sort(key=lambda row: row["started"])
    first = rows[0]["mode"]
    pairs = []
    for i in range(0, len(rows), 2):
        a, b = rows[i:i + 2]
        require(a["mode"] == first and {a["mode"], b["mode"]} == {"children", "floor"},
                "expected alternating candidate and floor pairs")
        first = b["mode"]
        pairs.append((a, b) if a["mode"] == "children" else (b, a))
    return pairs


def check_samples(data, count):
    key = {"Darwin": "footprint_bytes", "Linux": "pss_bytes", "Windows": "private_working_set_bytes"}[data["os"]]
    for phase, expected in (("warm", 0), ("loaded", count), ("drained", 0)):
        sample = data[phase]
        parent, children, pids = sample["supervisor"], sample["children"], sample["pids"]
        require(sample["phase"] == phase and len(set(pids)) == len(pids) == len(children) == expected
                and data["supervisor_pid"] not in pids, f"invalid {phase} process list")
        if data["os"] != "Linux":
            require(parent["pid"] == data["supervisor_pid"] and [child["pid"] for child in children] == pids,
                    f"wrong {phase} process identities")
        require(type(parent["threads"]) is int and parent["threads"] > 0, f"missing {phase} thread count")
        require(all(type(row[key]) is int and row[key] > 0 for row in [parent, *children])
                and sample["resident_bytes"] == parent[key]
                and sample["tree_bytes"] == parent[key] + sum(child[key] for child in children),
                f"inconsistent {phase} memory readings")


def observation(data, count):
    mode = data["workload"]
    require(data["command"][1:] == ["build", mode, data["backend"], str(count)], "wrong build command")
    require(not data["result"]["cpu_ns"], "CPU diagnostics cannot enter a comparison")
    backend = BACKENDS.get((data["os"], data["backend"]))
    require(backend, "no kernel exit recorder for this platform and backend")
    if mode == "floor":
        require(data["result"]["backend"] == backend, "wrong driver for the event floor")
    require(json.loads(data["stdout"]) == data["result"], "result differs from probe output")
    check_samples(data, count)
    loaded = data["loaded"]
    build["validate"](data, mode, count)
    row = dict(started=datetime.fromisoformat(data["started"]), mode=mode, threads=loaded["supervisor"]["threads"])
    result = data["result"]
    if "trace" in data:
        trace = data["trace"]
        require(trace["mode"] == "exits", "only exit recording can measure exit latency")
        if data["os"] == "Linux":
            require(trace["events"] == ["sched:sched_process_fork", "sched:sched_process_exit"] and
                    "lost" not in trace["log"].lower() and "LOST" not in trace["samples"], "invalid exit trace")
            build["kernel_exits"](data)
        elif data["os"] == "Windows":
            build["windows_exits"](data)
        else:
            build["mac_exits"](data)
        samples = data["trace"]["exit_to_resume_ns"] if mode == "children" else result["event_ns"]
        require(all(ns > 0 for ns in samples), "exit below clock resolution")
        row["exit_ns"] = fmean(samples)
    else:
        require(not result["reaps"], "unexpected exit accounting")
        row["spawn_ns"] = fmean(result["spawn_ns"])
        key = build["cpu_counter"](data)
        row[key] = data[f"supervisor_{key}_per_child"]
        if mode == "children":
            row["uncharged"] = data["uncharged_bytes_per_child"]
    return row


def compare(records):
    groups = {(count, traced): [] for count in COUNTS for traced in (False, True)}
    identity = None
    starts = set()
    for data in records:
        name = data.get("filename", "observation")
        require(data.get("status") == 0 and data.get("errors") == [], f"{name} is incomplete or reports a failure")
        require(data["plan"] == "R812" and data["reference"] == "174cf0e" and
                data["workload"] in ("children", "floor"), "expected R812 child records")
        current = {key: data[key] for key in ("revision", "executable", "os", "kernel", "arch", "boot_id",
                                              "cpus", "backend", "features", "rustc")}
        require(current["boot_id"] and (identity is None or identity == current),
                f"{name} has mixed sources, hosts or backends")
        identity = current
        count = int(data["command"][-1])
        require(count in COUNTS, "unexpected child count")
        try:
            row = observation(data, count)
        except (KeyError, IndexError, TypeError, ValueError) as error:
            raise ValueError(f"{name} failed validation: {error}") from error
        require(row["started"] not in starts, "duplicate observation")
        starts.add(row["started"])
        group = groups[count, "trace" in data]
        require(len(group) < 2 * PAIRS, "extra observation")
        group.append(row)

    pairs = {}
    for (count, traced), rows in groups.items():
        try:
            pairs[count, traced] = paired(rows)
        except ValueError as error:
            kind = "exit recording" if traced else "without tracing"
            raise ValueError(f"{count} children, {kind}: {error}") from error
    cells = {}
    for count in COUNTS:
        plain = pairs[count, False]
        exits = pairs[count, True]
        memory = [candidate["uncharged"] for candidate, _ in plain]
        upper = fmean(memory) + margin(memory)
        cells[count] = dict(spawn=ratio(plain, "spawn_ns"), cpu=ratio(plain, build["cpu_counter"](identity)),
                            exit_to_resume=ratio(exits, "exit_ns"), uncharged_upper_bytes_per_child=upper,
                            memory_pass=upper <= 4096,
                            threads=[candidate["threads"] for candidate, _ in plain])
    threads = cells[1]["threads"] + cells[1024]["threads"]
    return dict(profile=identity, cells=cells, equal_threads=len(set(threads)) == 1)


def records(directory):
    for file in directory.glob("*.json"):
        try:
            data = json.loads(file.read_text())
        except ValueError as error:
            raise ValueError(f"{file.name}: {error}") from error
        require(isinstance(data, dict), f"{file.name} has no observation")
        data["filename"] = file.name
        yield data


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    try:
        result = compare(records(args.directory))
        print(json.dumps(result, allow_nan=False, indent=2))
    except (KeyError, IndexError, TypeError, ValueError, OSError) as error:
        parser.error(f"invalid R812 evidence: {error}")
