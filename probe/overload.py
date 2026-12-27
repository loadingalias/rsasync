"""Puts more load on a service than its container has memory for (R816).

Run it as root on a Linux host with cgroup v2 and four CPUs:

    python3 -I probe/overload.py <evidence directory> <probe> [--limit N] [--buffers BYTES] [--epoll] [--only SERVICE,...]
    python3 -I probe/overload.py <evidence directory> <probe> --hours 1

Each service runs in a new control group with 256 MiB of memory and no swap, on CPUs 0 and 1. A client on CPU 2
offers 10,000 requests/s on 100 connections, first alone and then beside each load. The load runs on CPU 3, outside
the group. Loopback has the MTU of Ethernet, so the buffers of a connection grow as on a network. Each cell gives
one line of JSON: whether the kernel killed the service, the replies/s before, beside and after the load, the largest
memory of the group by its parts, and the memory and the charge before and after the load.

With `--hours`, one service of each mode takes all loads in turn, and each cycle ends with the replies/s of the client
and the memory at idle. The result is the slope of that memory with its 95% interval.
"""
import argparse
import json
import math
import os
import pathlib
import resource
import select
import statistics
import subprocess
import threading
import time

LIMIT = 256 << 20
PARTS = ("anon", "sock", "kernel", "file")
# The peers of each load. Each count needs more memory than the group has, or as much as its peers can take.
LOADS = {"connections": 50_000, "unread": 2_000, "trickle": 20_000, "state": 5_000}
SOAK = LOADS | {"silent": 5_000, "child": 8, "churn": 64}
CLIENT = "--connections 100 --rate 10000 --bytes 64 --workers 1 --seed 1".split()


class Service:
    """One service in its own control group."""

    def __init__(self, command, port, cpus=(0, 1), rival=False):
        self.port = port
        self.rival = rival
        self.group = pathlib.Path(f"/sys/fs/cgroup/overload-{os.getpid()}-{port}")
        self.group.mkdir()
        (self.group / "memory.max").write_text(str(LIMIT))
        (self.group / "memory.swap.max").write_text("0")

        def enter():
            (self.group / "cgroup.procs").write_text("0")
            os.sched_setaffinity(0, cpus)

        self.process = subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1, preexec_fn=enter
        )
        assert self.process.stdout.readline().strip() == "listening", command
        self.peak = {}
        self.watching = True
        self.watch = threading.Thread(target=self.sample, daemon=True)
        self.watch.start()

    def memory(self):
        stat = dict(line.split() for line in (self.group / "memory.stat").read_text().splitlines())
        parts = {part: int(stat[part]) for part in PARTS}
        return parts | {"current": int((self.group / "memory.current").read_text())}

    def sample(self):
        while self.watching:
            now = self.memory()
            if now["current"] > self.peak.get("current", 0):
                self.peak = now
            time.sleep(0.05)

    def facts(self):
        """The charge and the refusals of the probe. A rival gives none."""
        if self.rival:
            return {}
        try:
            self.process.stdin.write("\n")
            if not select.select([self.process.stdout], [], [], 5)[0]:
                return {"error": "no facts after 5 s"}
            return json.loads(self.process.stdout.readline() or "{}")
        except BrokenPipeError:
            return {}

    def stop(self):
        """Ends the service, and gives its last line, its status, and the largest memory of the group and its events."""
        self.watching = False
        self.watch.join()
        if self.rival:
            self.process.kill()
        try:
            last = self.process.communicate(timeout=20)[0]
        except subprocess.TimeoutExpired:
            self.process.kill()
            last = "no end after 20 s"
            self.process.communicate()
        events = dict(line.split() for line in (self.group / "memory.events").read_text().splitlines())
        largest = int((self.group / "memory.peak").read_text())
        time.sleep(0.2)
        self.group.rmdir()
        return {
            "last": last.strip(),
            "status": self.process.returncode,
            "largest": largest,
            "limit_hits": int(events["max"]),
            "oom_kill": int(events["oom_kill"]),
        }


def pinned(cpu, *command):
    """Starts a program outside the group on one CPU."""
    return subprocess.Popen(
        [str(part) for part in command],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        preexec_fn=lambda: os.sched_setaffinity(0, {cpu}),
    )


def client(probe, port, warmup, window):
    return pinned(2, probe, "client", "--target", f"127.0.0.1:{port}", *CLIENT, "--warmup", warmup, "--window", window)


def replies(probe, port, warmup, window):
    return parsed(client(probe, port, warmup, window)).get("achieved", 0)


def load(probe, port, name, seconds, cpu=3):
    peers = SOAK[name]
    target = f"127.0.0.1:{port}"
    command = ("overload", "--target", target, "--load", name, "--connections", peers, "--seconds", seconds)
    return pinned(cpu, probe, *command)


def parsed(process):
    """The line of JSON of a program that ended, or its error."""
    text = process.communicate()[0].strip()
    try:
        return json.loads(text.splitlines()[-1])
    except (ValueError, IndexError):
        return {"error": text[-300:]}


def cells(options, services):
    port = 7000
    for name, command in services.items():
        base = None
        for load_name in LOADS:
            port += 1
            service = Service([*command, "--port", str(port)], port, rival=name.startswith("rival-"))
            if base is None:
                base = replies(options.probe, port, 1, 5)
            time.sleep(0.5)
            before = service.memory() | service.facts()
            # The client connects for 3 seconds. Its connections are there before the load.
            good = client(options.probe, port, 7, 10)
            time.sleep(2)
            peers = parsed(load(options.probe, port, load_name, 18))
            good = parsed(good)
            # These requests also use up the receive buffers that the load left in the ring.
            again = replies(options.probe, port, 1, 1)
            after = {} if service.process.poll() is not None else service.memory() | service.facts()
            end = service.stop()
            beside = good.get("achieved", 0)
            yield {
                "service": name,
                "load": load_name,
                "killed": end["oom_kill"],
                "replies": {"before": base, "beside": beside, "after": again},
                "share": round(beside / base, 3) if base else None,
                "p99_us": good.get("latency_ns", {}).get("p99", 0) // 1000,
                "error": good.get("error"),
                "peak_mib": {part: round(size / (1 << 20), 1) for part, size in service.peak.items()},
                "before": before,
                "after": after,
                "peers": peers,
                "end": end,
            }


def soak(options, services):
    """Runs all loads on one service of each mode for some hours, or until one ends. Gives one line for each cycle."""
    running = {}
    for place, (name, command) in enumerate(services.items()):
        running[name] = Service([*command, "--port", str(7000 + place)], 7000 + place, {place})
    started = time.monotonic()
    idle = {name: [] for name in running}
    lives = True
    while lives and time.monotonic() - started < options.hours * 3600:
        for load_name in SOAK:
            each = [
                load(options.probe, service.port, load_name, 15, 2 + place)
                for place, service in enumerate(running.values())
            ]
            peers = [parsed(process) for process in each]
            time.sleep(1)
        # The longest wait of the service is 10 s, so each connection of the loads ended.
        time.sleep(12)
        hours = (time.monotonic() - started) / 3600
        for name, service in running.items():
            again = replies(options.probe, service.port, 1, 1)
            memory = service.memory()
            used = sum(memory[part] for part in ("anon", "sock", "kernel"))
            idle[name].append((hours, used / (1 << 20)))
            cycle = {"service": name, "hours": hours, "idle_mib": used / (1 << 20), "replies": again, "peers": peers}
            yield cycle | memory | service.facts()
        lives = all(service.process.poll() is None for service in running.values())
    for name, service in running.items():
        # The first tenth of the time warms the caches of the allocator and the kernel.
        points = [(hours, used) for hours, used in idle[name] if hours > options.hours / 10]
        slope, margin = fit(points) if len(points) > 2 else (None, None)
        yield {"service": name, "slope_mib_per_hour": slope, "margin95": margin, "end": service.stop()}


def fit(points):
    """The slope of a least-squares line, and the half of its 95% interval."""
    hours, used = zip(*points)
    line = statistics.linear_regression(hours, used)
    spread = sum((hour - statistics.fmean(hours)) ** 2 for hour in hours)
    rest = sum((y - line.slope * x - line.intercept) ** 2 for x, y in points)
    return line.slope, 1.98 * math.sqrt(rest / (len(points) - 2) / spread)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("evidence", type=pathlib.Path)
    parser.add_argument("probe")
    parser.add_argument("--rivals")
    parser.add_argument("--limit")
    parser.add_argument("--buffers")
    parser.add_argument("--epoll", action="store_true")
    parser.add_argument("--only")
    parser.add_argument("--hours", type=float)
    options = parser.parse_args()
    options.evidence.mkdir(parents=True, exist_ok=True)
    resource.setrlimit(resource.RLIMIT_NOFILE, (400_000, 400_000))
    subprocess.run(["ip", "link", "set", "lo", "mtu", "1500"], check=True)
    # Both ends of each connection use the TCP memory of this one host: 4 GiB of it.
    pathlib.Path("/proc/sys/net/ipv4/tcp_mem").write_text("1048576 1048576 1048576")

    workers = 1 if options.hours else 2
    services = {
        mode: [options.probe, "service", "--mode", mode, "--workers", str(workers)]
        + (["--limit", options.limit] if options.limit else [])
        + (["--buffers", options.buffers] if options.buffers else [])
        + (["--epoll"] if options.epoll else [])
        for mode in ("local", "movable")
    }
    if options.rivals:
        for rival in ("tokio", "tokio-limit", "monoio", "compio", "kimojio", "smol"):
            services[f"rival-{rival}"] = [options.rivals, rival]
    if options.only:
        services = {name: services[name] for name in options.only.split(",")}

    run = soak if options.hours else cells
    with (options.evidence / f"{run.__name__}.jsonl").open("a", buffering=1) as record:
        for line in run(options, services):
            text = json.dumps(line)
            record.write(text + "\n")
            print(text, flush=True)


main()
