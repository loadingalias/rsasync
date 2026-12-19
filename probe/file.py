"""Compare pinned and plain file pools on one quiet Linux host."""

import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile

rec = runpy.run_path(str(Path(__file__).with_name("record.py")))
require = rec["require"]
BLOCK = 4096
SIZE = 512 << 20
READS = 16_384
EVENTS = ("instructions:u", "instructions:k")


def observe(data, path, files, depth, pair, pool):
    # Keep perf on the recorder core. Drop its privileges before starting the probe.
    cpu = str(data["worker"])
    command = ["sudo", "-n", "perf", "stat", "-x", ";", "-C", cpu, "-e", ",".join(EVENTS),
               "--", "setpriv", "--reuid", str(os.getuid()), "--regid", str(os.getgid()), "--clear-groups",
               "taskset", "-c", cpu, "target/release/probe", "file", "--path", str(path), "--op", "read",
               "--block", str(BLOCK), "--size", str(SIZE), "--count", str(READS), "--seed", str(612 + pair),
               "--drive", "turn", "--depth", str(depth), "--files", files, "--pool", pool]
    row = dict(files=files, depth=depth, pair=pair, pool=pool, command=command)
    data["runs"].append(row)
    result = subprocess.run(command, capture_output=True, text=True, timeout=60)
    row.update(exit=result.returncode, stderr=result.stderr, stdout=result.stdout)
    require(result.returncode == 0, result.stderr)
    row["counts"] = rec["counters"](result.stderr, EVENTS)
    row["result"] = r = json.loads(result.stdout)
    require(r["op"] == "read" and r["block"] == BLOCK and r["drive"] == "turn" and r["depth"] == depth
            and r["count"] == READS and r["files"] == files.capitalize(), "wrong file workload")
    page = data["page_bytes"]
    mapped = (depth * BLOCK + page - 1) // page * page
    require(r["mapped_bytes"] == mapped <= r["charged_bytes"] and
            r["pinned_bytes"] == (mapped if pool == "registered" else 0), "wrong pool or charge")
    require(0 <= r["registration_ns"] <= r["setup_ns"] and
            (r["registration_ns"] > 0) == (pool == "registered"), "wrong registration time")
    require(r["latency_ns"]["p999"] >= r["latency_ns"]["p99"] > 0 and min(r["pss_kib"]) > 0
            and min(r[k] for k in ("elapsed_ns", "cpu_ns", "setup_ns", "teardown_ns")) > 0,
            "missing file measurements")


def series(data, path):
    data.update(device=rec["output"]("findmnt", "-n", "-o", "SOURCE,FSTYPE,OPTIONS", "-T", "."),
                disks=rec["output"]("lsblk", "-o", "NAME,MODEL,SIZE,TYPE"), page_bytes=os.sysconf("SC_PAGE_SIZE"),
                boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip(), runs=[])
    cores = {}
    for cpu in data["cpus"]:
        siblings = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list").read_text().strip()
        cores.setdefault(siblings, cpu)
    require(len(cores) >= 2, "reserve a separate recorder core")
    data.update(thread_siblings=cores, recorder=min(cores.values()), worker=max(cores.values()), polling_cores=0)
    os.sched_setaffinity(0, {data["recorder"]})
    with path.open("xb", buffering=1 << 20) as fixture:
        for offset in range(0, SIZE, BLOCK):
            fixture.write(offset.to_bytes(8, "little") * (BLOCK // 8))
        fixture.flush()
        os.fsync(fixture.fileno())
    rec["quiet"](data)
    for files in ("plain", "registered"):
        for depth in (1, 32, 128):
            for pair in range(12):
                order = ("registered", "plain") if pair % 2 == 0 else ("plain", "registered")
                for pool in order:
                    observe(data, path, files, depth, pair, pool)
            print(files, depth, "completed 12 pairs", flush=True)


if __name__ == "__main__":
    _, revision, output = sys.argv
    os.environ["LC_ALL"] = "C"
    with rec["record"](Path(output), revision, "R612", "4 KiB direct reads") as record:
        with tempfile.TemporaryDirectory(dir=".") as scratch:
            series(record, Path(scratch) / "offsets")
