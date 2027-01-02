"""Observe one Linux server on CPUs 0–7. The controller runs the client on the second host."""

import json
import os
from pathlib import Path
import re
import runpy
import select
import socket
import subprocess
import sys
import time

rec = runpy.run_path(str(Path(__file__).with_name("record.py")))
win = runpy.run_path(str(Path(__file__).with_name("window.py")))
require = rec["require"]
LOG = Path("server.log")
SECONDS = 10
PORT = 7000
CPUS = "0-7"
EVENTS = ("instructions:u", "instructions:k")


def acknowledge(pipe, phase):
    # perf writes the terminating zero in the same message as the newline.
    require(select.select([pipe], [], [], 5)[0] and pipe.read(5) == b"ack\n\0",
            "perf did not acknowledge " + phase)


def idle_sample(server, ours, work):
    """Read between bursts. Reject a sample that overlaps work after a late completion."""
    if work != "none":
        rows = win["bursts"](LOG.read_text().splitlines())
        require(rows, "no completed burst before the memory sample")
        due = rows[-1]["due_ns"]
        delay = due + 170_000_000 - time.monotonic_ns()
        time.sleep((delay % win["PERIOD_NS"]) / 1e9)
    result = snapshot(server, ours)
    if work != "none":
        last = win["bursts"](LOG.read_text().splitlines())[-1]
        require(last["end_ns"] <= result["at_ns"] and result["end_ns"] < last["due_ns"] + win["PERIOD_NS"],
                "a burst overlapped the idle memory sample")
    return result


def snapshot(server, ours):
    """Measure the server process. Keep kernel queues and runtime charges separate."""
    root = Path("/proc") / str(server.pid)
    tasks = list((root / "task").iterdir())
    require(not any((task / "children").read_text().strip() for task in tasks), "server started a child")
    data = dict(at_ns=time.monotonic_ns(), pss_bytes=rec["linux_pss"](root), threads=len(tasks))
    if ours:
        with LOG.open() as log:
            log.seek(0, 2)
            server.stdin.write(b"?")
            for _ in range(100):
                line = log.readline()
                if line.endswith("\n") and line.strip().isdigit():
                    data["charged_bytes"] = int(line)
                    break
                time.sleep(0.001)
            else:
                raise ValueError("missing charge")
    # ss prints one socket per line with -O. Include both endpoints of every internal TCP stream.
    sockets = rec["output"]("ss", "-HntmOp", "state", "established")
    owned = [line for line in sockets.splitlines() if f"pid={server.pid}," in line]
    data["connected"] = sum(line.split()[2].endswith(f":{PORT}") for line in owned)
    data["socket_count"] = len(owned)
    queues = [re.search(r"skmem:\(r(\d+),rb\d+,t\d+,tb\d+,f\d+,w(\d+)", line) for line in owned]
    require(all(queues), "missing socket queue bytes")
    data["socket_queue_bytes"] = sum(int(v) for match in queues for v in match.groups())
    data["end_ns"] = time.monotonic_ns()
    return data


def observe(row, command, client_check, work, ours, events):
    """Keep the control processes off the server CPUs. Do not restart a failed window."""
    os.sched_setaffinity(0, set(os.sched_getaffinity(0)) - set(range(8)))
    row["command"] = ["taskset", "-c", CPUS, *command]
    pipes = dict(stdin=subprocess.PIPE, bufsize=0)
    with LOG.open("wb") as output, \
         rec["process"](*row["command"], stdout=output, stderr=subprocess.STDOUT, **pipes) as server:
        def loaded():
            row["loaded"] = snapshot(server, ours)

        def monitor(phase):
            perf.stdin.write((phase + "\n").encode())
            acknowledge(perf.stdout, phase)
            row[phase + "_ns"] = time.monotonic_ns()

        try:
            for _ in range(100):
                if server.poll() is not None or "listening on" in LOG.read_text():
                    break
                time.sleep(0.05)
            require(server.poll() is None and "listening on" in LOG.read_text(), "listener failed")
            with socket.create_connection(("127.0.0.1", PORT), timeout=3) as warmup:
                request = bytes(range(256)) * 4
                warmup.sendall(request)
                warmup.shutdown(socket.SHUT_WR)
                with warmup.makefile("rb") as reader:
                    require(reader.read(1025) == request, "wrong warmup echo")
            time.sleep(0.5)
            if events is None:
                row["warm"] = idle_sample(server, ours, work)
            start = win["mixed_start"](SECONDS, 1, work, client_check)
            if events is None:
                print(start, flush=True)
                row.update(win["sample"](start, SECONDS, str(server.pid), loaded=loaded))
            else:
                # perf stat acknowledges stop but waits for its timer. End it after disable and before drain.
                timeout_ms = round((start + SECONDS + 0.25 - time.time()) * 1000)
                row["counter_command"] = ["sudo", "-n", "perf", "stat", "-A", "-x", ";", "-C", CPUS,
                                          "-e", ",".join(events), "-D", "-1", "--control", "fd:0,1",
                                          "--timeout", str(timeout_ms)]
                with rec["process"](*row["counter_command"], stdout=-1, stderr=-1, **pipes) as perf:
                    print(start, flush=True)
                    row.update(win["sample"](start, SECONDS, str(server.pid), monitor=monitor))
                    row["counters"] = perf.communicate(timeout=3)[1].decode()
                    require(perf.returncode == 0, "perf failed")
            require(select.select([sys.stdin], [], [], 8)[0] and sys.stdin.readline(8) == "done\n",
                    "client did not confirm drain")
            if events is None:
                row["drained"] = idle_sample(server, ours, work)
            require(server.poll() is None, "server stopped before drain")
        finally:
            row["log"] = LOG.read_text()


def check_traffic(row, rate):
    """Timing, counters and memory all require the same completed work."""
    require(not row.get("error"), row.get("error"))
    win["check"](row, SECONDS, 0)
    rec["check_load"](row, rate)
    require(row["connections"] == 1000 and row["workers"] == 15 and row["bytes"] == 1024, "wrong traffic")
    require(row["slices"]["count"] == 500 and row["slices"]["ms"] == 20, "wrong slice count")
    require(row["verified"] >= row["requests"] and 0 < row["after_offer_ns"]["p999"] <= row["latency_ns"]["p999"],
            "missing offer or verification")


def check(row, rate, events=EVENTS):
    check_traffic(row, rate)
    logged = win["bursts"](row["log"].splitlines())
    require(win["completed"](row) == win["completed"](dict(row, bursts=logged)),
            "burst records differ from the server log")
    if events is None:
        require(not row.keys() & {"counter_command", "enable_ns", "disable_ns", "counters"}, "unexpected counters")
        require(row["warm"]["end_ns"] < row["start_ns"] < row["loaded"]["at_ns"]
                < row["loaded"]["end_ns"] < row["end_ns"] < row["drained"]["at_ns"], "wrong measurement order")
        for phase, count in (("warm", 0), ("loaded", 1000), ("drained", 0)):
            sample = row[phase]
            require(sample["connected"] == count, "wrong echo socket count at " + phase)
            require(sample["socket_count"] >= count and (count or not sample["socket_count"]),
                    "unexpected sockets at " + phase)
            require(sample["pss_bytes"] > 0 and sample["threads"] > 0 and sample["socket_queue_bytes"] >= 0,
                    "invalid memory sample")
            if row["server"].startswith("mixed"):
                require(sample["charged_bytes"] > 0, "missing runtime charge")
        return
    require(not row.keys() & {"warm", "loaded", "drained"}, "unexpected memory sample")
    require(row["start_ns"] <= row["enable_ns"] < row["end_ns"] <= row["disable_ns"], "wrong counter order")
    command = row["counter_command"]
    require("-C" in command and command[command.index("-C") + 1] == CPUS and "-p" not in command,
            "wrong counter scope")
    # An aggregate can hide a missing CPU or an event that did not run for the full window.
    totals = dict.fromkeys(events, 0)
    for cpu in range(8):
        readings = [line.partition(";")[2] for line in row["counters"].splitlines()
                    if line.partition(";")[0].strip() == f"CPU{cpu}"]
        for event, value in rec["counters"]("\n".join(readings), events).items():
            totals[event] += value
        for line in readings:
            fields = line.split(";")
            if len(fields) >= 4 and fields[2].strip() in events:
                require(float(fields[3]) >= 0.99 * SECONDS * 1e9, "short counter window")
    return totals


if __name__ == "__main__":
    if sys.argv[1] == "check":
        check_traffic(json.load(sys.stdin), int(sys.argv[2]))
        sys.exit(0)
    client_check, work, kind, mode, *command = sys.argv[1:]
    data = {}
    try:
        events = {"instructions": EVENTS, "syscalls": ("raw_syscalls:sys_enter",), "memory": None}[mode]
        observe(data, command, int(client_check), work, kind.startswith("mixed"), events)
    except (Exception, SystemExit) as error:
        data["error"] = str(error) or type(error).__name__
        raise
    finally:
        print(json.dumps(data), flush=True)
