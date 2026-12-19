"""Isolate perf record from UDP and SSH with one numbered system call per event."""

from array import array
from contextlib import ExitStack
import mmap
import os
from pathlib import Path
import re
import runpy
import struct
import subprocess
import sys
import tempfile

udp = runpy.run_path(str(Path(__file__).with_name("udp.py")))
require = udp["require"]
output = udp["rec"]["output"]
EVENT = "syscalls:sys_exit_lseek"
SEEKS = 1 << 20


def check_seeks(row, records, decoded):
    """A replay can span several records. Check the original time of every repeated offset."""
    unique = array("Q", [0])
    times = array("Q")
    for ns, offset in struct.iter_unpack("<Qq", records):
        times.append(ns)
        if offset == len(unique):
            require(ns > unique[-1], "unordered seek timestamps")
            unique.append(ns)
        else:
            require(0 < offset < len(unique) and unique[offset] == ns, "missing or reordered seek")
            row.setdefault("first_replay", dict(offset=offset, ns=ns))
    require(len(unique) == row["source"] + 1, "incomplete seek recording")
    row["replayed"] = len(times) - row["source"]
    require(times == decoded or (row["replayed"] and sorted(times) == list(decoded)),
            "seek samples changed during decoding")
    reported = re.findall(r"SAMPLE events:\s+(\d+)", row["perf_stats"])
    require(reported and all(int(n) == len(times) for n in reported), "wrong perf report count")


def capture(row, prefix):
    filters = ["-e", EVENT, "--filter", f"common_pid == {os.getpid()}"]
    with ExitStack() as stack:
        fd = stack.enter_context(tempfile.TemporaryFile()).fileno()
        monitor, send, path = udp["start_recording"](stack, row, filters, 128)
        for offset in range(1, SEEKS + 1):
            require(os.lseek(fd, offset, os.SEEK_SET) == offset, "wrong seek result")
        row["source"] = SEEKS
        send.write(b"stop\n")
        row["kernel_log"] = log = monitor.communicate(timeout=10)[1]
        require(monitor.returncode == 0 and "lost" not in log.lower(), log)

        with path.open("rb") as file, mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as data, \
                open(prefix + ".seeks", "xb") as out:
            for _, ns, start, size in udp["perf_samples"](data):
                require(size >= 24, "short seek result")
                offset, = struct.unpack_from("<q", data, start + 16)
                out.write(struct.pack("<Qq", ns, offset))
        row["binary"] = Path(prefix + ".seeks").stat().st_size // 16
        row["perf_stats"] = output("perf", "report", "--stdio", "--stats", "-i", str(path))
        with open(prefix + ".events", "x+") as events:
            subprocess.run(["perf", "script", "--ns", "--show-lost-events", "-F", "trace:time,event",
                            "-i", str(path)], stdout=events, check=True, timeout=60)
            events.seek(0)
            decoded = array("Q", (int(line.split()[0].rstrip(":").replace(".", "")) for line in events))
        row["decoded"] = len(decoded)
    check_seeks(row, Path(prefix + ".seeks").read_bytes(), decoded)
    print(prefix, row["source"], row["binary"], row["decoded"], row["replayed"], flush=True)


def main(revision, fixed):
    os.environ["LC_ALL"] = "C"
    layout = output("sudo", "-n", "cat", "/sys/kernel/tracing/events/syscalls/sys_exit_lseek/format")
    require(re.search(r" ret;\s*offset:16;\s*size:8;", layout), "unknown seek layout")
    with udp["rec"]["record"](Path("benchmark_results/recorder.json"), revision, "R633", "perf record") as data:
        data["thread_siblings"] = cores = udp["physical_cores"](data["cpus"])
        available = list(cores.values())
        require(len(available) >= 2, "seek source needs a separate core")
        data["source_cpu"] = available[-1]
        os.sched_setaffinity(0, {available[-1]})
        for name, perf in (("system", "perf"), ("fixed", fixed)):
            data[name] = row = dict(perf_record=perf, version=output(perf, "version"), recorder_cpu=available[0])
            capture(row, "benchmark_results/" + name)
        require(not data["fixed"]["replayed"], "corrected perf repeated a seek")


if __name__ == "__main__":
    main(*sys.argv[1:])
