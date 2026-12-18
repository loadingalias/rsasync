"""Record one observation. Keep the raw counters even when a check fails."""

from contextlib import contextmanager
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import platform
import re
import select
import socket
from statistics import fmean, stdev
import subprocess
import sys
import time


def output(*args):
    return subprocess.check_output(args, text=True, timeout=15).strip()


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def quiet(data):
    """Wait at most 90 seconds for less than 1% of one CPU busy over five seconds."""
    def work():
        fields = [int(v) for v in Path("/proc/stat").read_text().splitlines()[0].split()[1:9]]
        return sum(fields[:3] + fields[5:])
    data["idle_busy_seconds"] = []
    for _ in range(18):
        before = work()
        time.sleep(5)
        busy = (work() - before) / os.sysconf("SC_CLK_TCK")
        data["idle_busy_seconds"].append(busy)
        if busy < 0.05:
            return
    raise ValueError("host did not become quiet")


def margin(values):
    require(len(values) == 12, "expected twelve observations")
    return 2.201 * stdev(values) / math.sqrt(12)


def interval(ratios, threshold):
    """Give each pair one vote. Larger ratios favor the candidate."""
    require(all(math.isfinite(r) and r > 0 for r in ratios), "expected positive finite ratios")
    logs = [math.log(r) for r in ratios]
    radius = margin(logs)
    center = fmean(logs)
    low, high = math.exp(center - radius), math.exp(center + radius)
    outcome = "pass" if low >= threshold else "loss" if high < threshold else "inconclusive"
    return dict(r=math.exp(center), low=low, high=high, outcome=outcome)


@contextmanager
def record(path, revision, plan, workload):
    """One immutable record per invocation. A failure retains all completed steps."""
    with path.open("x", encoding="utf-8") as stream:
        data = dict(plan=plan, revision=revision, workload=workload, errors=[],
                    started=datetime.now(timezone.utc).isoformat())
        start = time.monotonic()
        try:
            require(re.fullmatch("[0-9a-f]{40}", revision), "expected the full source revision")
            data.update(os=platform.system(), kernel=platform.release(), arch=platform.machine(),
                        rustc=output("rustc", "-vV"), os_version=platform.version(),
                        features=output("cargo", "tree", "--locked", "-p", "probe", "-e", "normal,features"))
            if sys.platform == "linux":
                data.update(hardware=output("lscpu"), perf=output("perf", "--version"),
                            cpus=sorted(os.sched_getaffinity(0)))
            elif sys.platform == "darwin":
                data.update(hardware=output("sysctl", "machdep.cpu.brand_string", "hw.memsize"),
                            system=output("sw_vers"), cpus=os.cpu_count())
            else:
                data.update(hardware=platform.processor(), cpus=os.cpu_count())
            yield data
        except BaseException as error:
            data["errors"].append(str(error) or type(error).__name__)
            raise
        finally:
            data["elapsed_s"] = time.monotonic() - start
            json.dump(data, stream, allow_nan=False, indent=2)
            stream.write("\n")


@contextmanager
def process(*args, **kwargs):
    child = subprocess.Popen(args, **kwargs)
    try:
        yield child
    finally:
        if child.poll() is None:
            child.kill()
        child.wait(timeout=12)


def line(server):
    require(select.select([server.stdout], [], [], 5)[0], "server output timed out")
    reply = server.stdout.readline(8192)
    require(reply.endswith(b"\n"), "server closed or sent an incomplete line")
    return reply.decode().strip()


def linux_pss(root):
    pss = re.search(r"^Pss:\s+(\d+) kB$", (root / "smaps_rollup").read_text(), re.M)
    require(pss, f"no PSS at {root}")
    return int(pss[1]) * 1024


def snapshot(server, port):
    """One server process. Count socket allocations, never the configured buffer limits."""
    root = Path("/proc") / str(server.pid)
    resident = linux_pss(root)
    sockets = output("ss", "-Hntm", "state", "established", "sport", "=", f":{port}")
    samples = re.findall(r"skmem:\(([^)]*)\)", sockets)
    # r and w count the receive and send queues. Do not add the overlapping transmit counter.
    queued = sum(int(n) for s in samples for n in re.findall(r"(?:^|,)[rw](\d+)", s))
    server.stdin.write(b"?")
    return dict(pss_bytes=resident, charged_bytes=int(line(server)),
                threads=len(list((root / "task").iterdir())), connected=len(samples),
                socket_queue_bytes=queued)


def counters(raw, events, *, allow_zero=()):
    """Refuse an unavailable, duplicated or multiplexed counter."""
    counts = {}
    for line in raw.splitlines():
        fields = [field.strip() for field in line.split(";")]
        if len(fields) < 3 or fields[2] not in events:
            continue
        name = fields[2]
        value = float(fields[0])
        require(name not in counts and math.isfinite(value) and (value > 0 or value == 0 and name in allow_zero),
                f"bad counter {name}")
        require(len(fields) >= 5 and float(fields[4]) >= 99, f"short counter time for {name}")
        counts[name] = value
    require(counts.keys() == set(events), f"missing counters {set(events) - counts.keys()}")
    return counts


def check_load(reply, rate):
    count = reply["requests"]
    require(count > 0 and reply["scheduled"] == count, "a scheduled reply is missing")
    require(reply["offered"] == rate and reply["achieved"] >= rate * 0.95, "insufficient throughput")
    early, late = reply["lag_p99_ns_by_half"]
    require(max(early, late) <= 1_000_000, "p99 send lag exceeded 1 ms")
    require(late <= max(100_000, 2 * early), "the generator fell behind in the second half")


def trial(data, probe, connection, cpus):
    server, port = connection
    rate = data["rate"]
    client = ["taskset", "-c", str(cpus[1]), probe, "client", "--target", f"127.0.0.1:{port}",
              "--connections", "64", "--workers", "1", "--rate", str(rate), "--window", "4",
              "--warmup", "0", "--slice", "20", "--seed", "1"]
    data["client"] = client
    data["warm"] = snapshot(server, port)
    # The envelope includes connect, the active sample, replies through EOF and drain.
    # Keep hardware events on the server CPU. Task events follow only server threads.
    software = ("task-clock", "raw_syscalls:sys_enter")
    hardware = ("instructions:u", "instructions:k")

    def perf(events, scope, target):
        return process("sudo", "-n", "perf", "stat", "-x", ";", "-e", ",".join(events),
                       scope, str(target), "--", "sleep", "10", stderr=subprocess.PIPE, text=True)

    with perf(software, "-p", server.pid) as task, perf(hardware, "-C", cpus[0]) as cpu:
        time.sleep(0.5)
        with process(*client, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as generator:
            time.sleep(5)  # Three seconds for connects, then half of the four-second window.
            data["active"] = snapshot(server, port)
            stdout, stderr = generator.communicate(timeout=5)
            data.update(exit=generator.returncode, stderr=stderr, stdout=stdout)
        data["drained"] = snapshot(server, port)
        covered = task.poll() is None and cpu.poll() is None
        for name, monitor in [("task", task), ("cpu", cpu)]:
            data[name] = monitor.communicate(timeout=5)[1]
            require(monitor.returncode == 0, data[name])
        require(covered, "the counter window ended before drain")
    require(data["exit"] == 0, "client failed")
    require(data["warm"]["connected"] == data["drained"]["connected"] == 0, "connections did not drain")
    require(data["active"]["connected"] == 64, "missing active socket measurements")
    reply = json.loads(stdout)
    data["result"] = reply
    check_load(reply, rate)
    totals = counters(data["task"], software) | counters(data["cpu"], hardware)
    data["per_request"] = {name: count / reply["requests"] for name, count in totals.items()}
    data["per_request"]["task_ms"] = data["per_request"].pop("task-clock")
    data["delta_per_connection"] = {
        key: (data["active"][key] - data["warm"][key]) / 64
        for key in ("pss_bytes", "charged_bytes", "socket_queue_bytes")
    }


def dry_run(data, probe):
    cpus = data["cpus"]
    require(len(cpus) >= 3, "need distinct server, generator and control CPUs")
    os.sched_setaffinity(0, set(cpus[2:]))
    args = ["taskset", "-c", str(cpus[0]), probe, "server", "--workers", "1", "--port", "0",
            "--completions", "64", "--backend", "epoll", "--receives", "pool", "--record"]
    data.update(server=args, trials=[], polling_cores=0, application_payload_copies=0,
                copy_evidence="echo passes the receive lease to send_all. Kernel copies are outside this count.")
    with process(*args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0) as server:
        data["startup"] = [line(server) for _ in range(3)]
        require("Epoll" in data["startup"][1], "the requested backend did not start")
        address = data["startup"][2].removeprefix("listening on ")
        host, port = address.rsplit(":", 1)
        require(host == "127.0.0.1", "expected a loopback listener")
        with socket.create_connection((host, int(port)), timeout=3) as warmup:
            payload = bytes(range(256)) * 4
            warmup.sendall(payload)
            warmup.shutdown(socket.SHUT_WR)
            with warmup.makefile("rb") as reader:
                require(reader.read(1025) == payload, "incorrect warmup reply")
        for rate in (10_000, 12_500):
            sample = dict(rate=rate)
            data["trials"].append(sample)
            trial(sample, probe, (server, port), cpus)
        server.stdin.close()
        require(server.wait(timeout=5) == 0, "server shutdown failed")
    data["headroom_offer"] = 1.25


if __name__ == "__main__":
    os.environ["LC_ALL"] = "C"
    with record(Path(sys.argv[2]), sys.argv[1], "R801 dry run", "1 KiB local TCP echo") as result:
        dry_run(result, "target/release/probe")
