"""Run one UDP comparison on loopback. Keep diagnostics separate from timing trials."""

import argparse
from array import array
from bisect import bisect_right
from collections import Counter
from contextlib import ExitStack
from heapq import nlargest
import json
import os
from pathlib import Path
import re
import runpy
import select
from statistics import fmean
import struct
import subprocess
import sys
import tempfile
import time

rec = runpy.run_path(str(Path(__file__).with_name("record.py")))
require, line, process = (rec[name] for name in ("require", "line", "process"))
PROBE = "target/release/probe"
SUBMIT = "io_uring:io_uring_submit_req"
HARDWARE = ("instructions:u", "instructions:k")
COMPLETE = "io_uring:io_uring_complete"
SWITCH = "sched:sched_switch"
SWITCH_COMPACT = re.compile(r"(.+):(\d+) \[-?\d+\] \S+ ==> (.+):(\d+) \[-?\d+\]")
SWITCH_FIELDS = re.compile(r"prev_comm=(.+?) prev_pid=(\d+) prev_prio=-?\d+ prev_state=\S+"
                           r" ==> next_comm=(.+?) next_pid=(\d+) next_prio=-?\d+")
WAKING = "sched:sched_waking"
WAKEUP = "sched:sched_wakeup"
GAP_NS = 500_000


def snapshot(server, ports, charged):
    root = Path("/proc") / str(server.pid)
    lines = (root / "net/udp").read_text().splitlines()[1:]
    sockets = [s.split() for s in lines if int(s.split()[1].split(":")[1], 16) in ports]
    require(len(sockets) == len(ports), "missing or shared UDP port")
    return dict(pss_bytes=rec["linux_pss"](root), charged_bytes=charged,
                threads=len(list((root / "task").iterdir())),
                socket_bytes=sum(int(n, 16) for s in sockets for n in s[4].split(":")),
                drops=sum(int(s[-1]) for s in sockets))


def check(row, workers, measured):
    """Reject lost work, split metadata, accidental fallback and a late generator."""
    result = row["result"]
    counts = result["completions"]
    size = 1 if row["burst"] == "1" else 32
    per_second = row["rate"] * size
    scheduled = per_second * (row["window"] + row["warmup"])
    require(len(row["senders"]) == workers and all(s["sent"] == scheduled for s in row["senders"]),
            "incomplete offer")
    require(len(counts) == 32 and all(n >= 0 for n in counts)
            and sum(i * n for i, n in enumerate(counts, 1)) == result["verified"] == scheduled * workers,
            "missing or extra segments")
    require(result["measured"] == per_second * row["window"] * workers, "wrong measured count")
    require((sum(counts[1:]) > 0) == (row["burst"] == "gro"), "wrong GRO delivery")
    require(row["ready"]["shot"] == ("Multi" if row["mode"] == "multi" else "Single"), "wrong receive mode")
    require(result["p999"] >= result["p99"] > 0, "missing receive latency")
    require(result["charged_bytes"] == row["ready"]["charged_bytes"], "UDP charge remained after close")
    if row.get("stall"):
        interval = int(row["stall"].split(":")[1])
        require(result["stalls"] == workers * (scheduled // interval) > 0, "wrong stall count")
    if measured:
        require(row["ready"]["backend"] == "IoUring", "expected io_uring")
        require(not row["active"]["drops"], "kernel dropped a packet")
        for sender in row["senders"]:
            rec["check_load"](dict(requests=sender["sent"], scheduled=scheduled, offered=per_second,
                                   achieved=per_second / (1 + result["drain_ns"] / (row["window"] * 1e9)),
                                   lag_p99_ns_by_half=sender["lag_p99_ns_by_half"]), per_second)


def receiver_command(row, server, cpu, path):
    """The local worker owns one socket and posts its own deferred completions."""
    tasks = Path(f"/proc/{server.pid}/task")
    workers = [int(p.name) for p in tasks.iterdir() if (p / "comm").read_text().strip() == "rsasync-local-0"]
    require(len(workers) == 1 and os.sched_getaffinity(workers[0]) == {cpu}, "expected one pinned UDP worker")
    row["worker_tid"] = tid = workers[0]
    row["worker_cpu"] = cpu
    size = 1200 * (32 if row["burst"] == "gro" else 1) + (192 if row["mode"] == "multi" else 0)
    # The waker can run on any CPU. Exclude failed links, cancellation and control entries.
    return ["sudo", "-n", "taskset", "-c", str(row["recorder_cpu"]), "perf", "record",
            "--clockid", "mono", "-a", "--no-buildid", "-m", "1024", "-o", str(path),
            "-e", SWITCH, "--filter", f"CPU == {cpu}",
            "-e", WAKING, "--filter", f"pid == {tid}", "-e", WAKEUP, "--filter", f"pid == {tid}",
            "-e", COMPLETE, "--filter", f"common_pid == {tid} && res == {size}"]


def receiver_events(samples, tid, cpu):
    """Read filtered perf samples in monotonic order. A wake can race a switch out."""
    completions = array("Q")
    off = []
    occupants = []
    last = waking = ready = out = 0
    running = None
    location = f"[{cpu:03d}]"
    for sample in samples:
        fields = sample.split(maxsplit=4)
        if len(fields) < 4 or "PERF_RECORD_LOST" in sample:
            raise ValueError(f"lost or malformed perf sample: {sample!r}")
        actor, source, stamp, name = fields[:4]
        seconds, nanos = stamp.removesuffix(":").split(".")
        ns = int(seconds) * 1_000_000_000 + int(nanos)
        require(len(nanos) == 9 and ns >= last, "invalid perf timestamp")
        last = ns
        event = name.removesuffix(":")
        if event == SWITCH:
            require(source == location, "switch outside UDP worker CPU")
            details = fields[4].rstrip() if len(fields) == 5 else ""
            switch = SWITCH_COMPACT.fullmatch(details) or SWITCH_FIELDS.fullmatch(details)
            # At thread exit perf can report -1 in the header. The switch still names both threads.
            require(switch and actor in ("-1", switch[2]), "invalid UDP switch record")
            previous, incoming = int(switch[2]), int(switch[4])
            if previous == incoming or (running is not None and previous != running):
                raise ValueError(f"broken UDP CPU switch at {ns} ns, running {running}, saw {previous} to {incoming}")
            running = incoming
            if previous == tid:
                out = ns
            elif ready:
                # The outgoing thread held the CPU from the preceding switch through this one.
                occupants.append((ns, f"{previous}:{switch[1]}"))
            if running == tid and out:
                require(not waking or ready, "missing UDP wakeup")
                off.append((ns, out, max(out, waking), ready, occupants))
                occupants = []
                out = waking = ready = 0
        elif event == WAKING:
            require(not waking, "duplicate UDP wake request")
            waking = ns
        elif event == WAKEUP:
            require(waking and not ready, "unmatched UDP wakeup")
            if out:
                ready = ns
            else:
                waking = 0
        elif event == COMPLETE:
            require(source == location and int(actor) == running == tid, "completion outside UDP worker")
            completions.append(ns)
        else:
            raise ValueError(f"unexpected perf event {name}")
    require(any(period[3] for period in off), "no UDP wakeup intervals")
    return completions, off, out


def worker_time(off, start, end, by_thread):
    """Intersect disjoint switch intervals with one part of a burst or verification gap."""
    total = Counter(scheduled=end - start, before_waking=0, waking=0, runnable=0, off_without_wake=0)
    index = bisect_right(off, start, key=lambda period: period[0])
    while index < len(off):
        resume, out, request, ready, occupants = off[index]
        if out >= end:
            break
        left, right = max(start, out), min(end, resume)
        total["scheduled"] -= right - left
        if ready:
            total["before_waking"] += max(0, min(right, request) - left)
            total["waking"] += max(0, min(right, ready) - max(left, request))
            cursor = max(left, ready)
            total["runnable"] += max(0, right - cursor)
            for until, thread in occupants:
                if cursor >= right:
                    break
                if until > cursor:
                    by_thread[thread] += min(right, until) - cursor
                    cursor = until
            require(cursor >= right, "incomplete UDP runnable interval")
        else:
            total["off_without_wake"] += right - left
        index += 1
    return total


def latency_parts(row, sends, receives, samples=None):
    """Match each send to its verified burst. Verification can finish before the send returns."""
    rate = row["rate"]
    count = rate * row["window"]
    require(len(sends) == 16 * count and len(receives) == 8 * count, "incomplete UDP trace")
    start = row["bound"]["start_ns"] + row["warmup"] * 1_000_000_000
    totals = [0, 0, 0]
    gaps = []
    peak = {}
    warm = rate * row["warmup"]
    if samples is not None:
        completed, off, last_out = receiver_events(samples, row["worker_tid"], row["worker_cpu"])
        require(len(completed) == warm + count, "wrong UDP completion count")
        require(completed[0] >= row["bound"]["start_ns"], "completion before UDP start")
        require(not last_out or last_out >= struct.unpack_from("<Q", receives, -8)[0],
                "missing final UDP worker switch")

    def bursts():
        previous_return = previous_end = period = 0
        times = zip(struct.iter_unpack("<QQ", sends), struct.iter_unpack("<Q", receives), strict=True)
        for index, ((begin, returned), (end,)) in enumerate(times):
            due = start + index * 1_000_000_000 // rate
            require(max(previous_return, due) <= begin <= returned and max(previous_end, begin) <= end,
                    "inconsistent UDP timestamps")
            if samples is not None:
                completion = completed[warm + index]
                require(begin <= completion <= end, "UDP completion outside send and verification")
                while period < len(off) and off[period][0] <= end:
                    period += 1
                require(period == len(off) or end <= off[period][1], "verification while UDP worker was off CPU")
            if index and end - previous_end > GAP_NS:
                gap = dict(index=index, previous_ns=previous_end, returned_ns=returned, verified_ns=end,
                           sent_by_next_offer=returned <= start + (index + 1) * 1_000_000_000 // rate)
                if samples is not None:
                    cut = max(previous_end, completion)
                    threads = Counter()
                    gap.update(completion_ns=completion, before_ns=worker_time(off, previous_end, cut, threads),
                               after_ns=worker_time(off, cut, end, threads), runnable_by_thread_ns=threads)
                gaps.append(gap)
            previous_return, previous_end = returned, end
            if not peak or returned - due > peak["lag_ns"]:
                peak.update(due_ns=due, begin_ns=begin, returned_ns=returned, lag_ns=returned - due)
            split = min(returned, end)
            parts = begin - due, split - begin, end - split
            for i, ns in enumerate(parts):
                totals[i] += ns
            yield end - due, index, parts, end < returned
        require(peak["lag_ns"] == row["senders"][0]["lag_max_ns"], "UDP trace disagrees with send lag")

    # Include the nearest-rank p99.9 burst and all higher ranks.
    tail = nlargest(1 + count // 1000, bursts())
    exact = tail[-1][0]
    require(exact <= row["result"]["p999"] <= exact + exact // 128, "UDP trace disagrees with p99.9")
    names = ("before_send", "inside_send", "after_send")
    result = dict(bursts=count, p999_ns=exact, tail_bursts=len(tail), gaps=gaps, peak_send=peak,
                  mean_ns={name: total / count for name, total in zip(names, totals, strict=True)},
                  tail_mean_ns={name: fmean(t[2][i] for t in tail) for i, name in enumerate(names)},
                  tail_verified_before_return=sum(t[3] for t in tail))
    if samples is not None:
        before, after, threads = Counter(), Counter(), Counter()
        for _, index, parts, _ in tail:
            end, = struct.unpack_from("<Q", receives, 8 * index)
            left = end - parts[2]
            cut = max(left, completed[warm + index])
            before.update(worker_time(off, left, cut, threads))
            after.update(worker_time(off, cut, end, threads))
        result.update(completions=len(completed), switches_off=len(off), tail_runnable_by_thread_ns=threads,
                      tail_after_send_ns=dict(before_completion=before, after_completion=after))
    return result


def observe(row, probe=PROBE, cpus=None):
    """Start the counters before the first receive. Stop the workers after the drain sample."""
    args = [item for k in ("burst", "warmup", "window", "seed", "rate") for item in ("--" + k, str(row[k]))]
    workers = len(cpus[0]) if cpus else 1
    def start(command, mask):
        if "trace" in row:
            command += ["--trace", row["trace"] + "." + command[2]]
        if mask:
            command = ["taskset", "-c", ",".join(map(str, mask)), *command]
        row.setdefault("commands", []).append(command)
        proc = stack.enter_context(process(*command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                           stderr=subprocess.PIPE, bufsize=0))
        children.append(proc)
        return proc

    children = []
    monitors = {}
    duration = row["warmup"] + row["window"]
    with ExitStack() as stack:
        def errors():
            row["errors"] = [child.stderr.read().decode() for child in children]
            for name, monitor in monitors.items():
                if name + "_log" not in row:
                    row[name + "_log"] = monitor.stderr.read()
                    monitor.stderr.close()
            for child in children:
                child.stdin.close()
                child.stdout.close()
                child.stderr.close()
        stack.callback(errors)
        senders = [start([probe, "udp", "send", *args], [cpus[1][i]] if cpus else None) for i in range(workers)]
        peers = ",".join(line(child) for child in senders)
        extra = ["--stall", row["stall"]] if row.get("stall") else []
        server = start([probe, "udp", "receive", *args, "--peers", peers, "--mode", row["mode"],
                        "--slots", str(row["slots"]), "--slot-bytes", str(row["slot_bytes"]), *extra],
                       cpus[0] if cpus else None)
        row["ready"] = json.loads(line(server))
        if cpus:
            row["warm"] = snapshot(server, [], row["ready"]["charged_bytes"])
            events = ("task-clock", SUBMIT) if row["stage"] == "diagnostic" else ("task-clock",)
            perf = ["sudo", "-n", "perf", "stat", "-x", ";"]
            row["task"] = perf + ["-p", str(server.pid), "-e", "task-clock"]
            if SUBMIT in events:
                row["task"] += ["-e", SUBMIT, "--filter", "opcode == 10"]
            row["cpu"] = perf + ["-C", ",".join(map(str, cpus[0])), "-e", ",".join(HARDWARE)]
            if row.get("recorder") == "receiver":
                directory = Path(stack.enter_context(tempfile.TemporaryDirectory()))
                path, control, ack = (directory / name for name in ("perf.data", "control", "ack"))
                os.mkfifo(control)
                os.mkfifo(ack)
                send = stack.enter_context(control.open("r+b", buffering=0))
                reply = stack.enter_context(ack.open("r+b", buffering=0))
                row["kernel"] = receiver_command(row, server, cpus[0][0], path) + [
                    "--delay=-1", f"--control=fifo:{control},{ack}"]
                monitors["kernel"] = stack.enter_context(process(*row["kernel"], stderr=subprocess.PIPE, text=True))
                send.write(b"enable\n")
                require(select.select([reply], [], [], 10)[0] and reply.readline(16) == b"ack\n",
                        "perf did not enable the UDP trace")
                row["kernel_enabled_ns"] = time.monotonic_ns()
            for key in ("task", "cpu"):
                monitors[key] = stack.enter_context(process(*row[key], "--", "sleep", str(duration + 4),
                                                            stderr=subprocess.PIPE, text=True))
            time.sleep(0.5)
            require(all(m.poll() is None for m in monitors.values()), "perf exited before UDP startup")
        server.stdin.write(b"!")
        row["bound"] = bound = json.loads(line(server))
        for sender, port in zip(senders, bound["ports"], strict=True):
            sender.stdin.write(struct.pack("<HQ", port, bound["start_ns"]))
        if cpus:
            time.sleep(1 + row["warmup"] + row["window"] / 2)
            if "trace" in row:
                row["sample_start_ns"] = time.monotonic_ns()
        server.stdin.write(b"?")
        active = int(line(server))
        if cpus:
            row["active"] = snapshot(server, bound["ports"], active)
            if "trace" in row:
                row["sample_end_ns"] = time.monotonic_ns()
        row["senders"] = []
        for child in senders:
            require(child.wait(timeout=duration + 4) == 0, "UDP generator failed")
            row["senders"].append(json.loads(line(child)))
        row["result"] = json.loads(line(server))
        if cpus:
            row["drained"] = snapshot(server, [], row["result"]["charged_bytes"])
            require(all(m.poll() is None for m in monitors.values()), "perf stopped before drain")
            if "kernel" in monitors:
                send.write(b"stop\n")
            row["counts"] = {}
            for name, m in monitors.items():
                row[name + "_log"] = raw = m.communicate(timeout=10)[1]
                require(m.returncode == 0, raw)
                if name != "kernel":
                    row["counts"].update(rec["counters"](raw, events if name == "task" else HARDWARE))
        server.stdin.write(b".")
        row["exit"] = server.wait(timeout=5)
        require(row["exit"] == 0, "UDP shutdown failed")
        check(row, workers, cpus is not None)
        samples = None
        if "kernel" in monitors:
            row["decode"] = ["sudo", "-n", "perf", "script", "--ns", "--show-lost-events",
                             "-F", "trace:tid,cpu,time,event,trace", "-i", str(path)]
            samples = stack.enter_context(open(row["trace"] + ".events", "x+", encoding="utf-8"))
            with tempfile.TemporaryFile(mode="w+", encoding="utf-8") as raw:
                parsed = subprocess.run(row["decode"], stdout=raw, stderr=subprocess.PIPE, text=True, timeout=90)
                raw.seek(0)
                # Keep switch names and IDs. Omit the kernel addresses in completion payloads.
                for sample in raw:
                    fields = sample.split(maxsplit=4)
                    if len(fields) == 5 and fields[3] != SWITCH + ":":
                        sample = " ".join(fields[:4]) + "\n"
                    samples.write(sample)
            row["decode_log"] = parsed.stderr
            require(parsed.returncode == 0, parsed.stderr)
            require("lost" not in (row["kernel_log"] + parsed.stderr).lower(), "lost UDP perf events")
            # Count the binary records before checking the time-ordered text.
            row["perf_stats"] = rec["output"]("sudo", "-n", "perf", "report", "--stdio", "--stats", "-i", str(path))
            samples.seek(0)
        if "trace" in row:
            row["latency"] = latency_parts(row, Path(row["trace"] + ".send").read_bytes(),
                                          Path(row["trace"] + ".receive").read_bytes(), samples)


def verify(probe):
    """Exercise the real receive paths without collecting performance evidence."""
    modes = ["batch", "single", "caller", "movable-selected", "movable-caller"]
    if sys.platform == "linux":
        modes.append("multi")
    for mode in modes:
        burst = "gro" if sys.platform == "linux" else "32"
        row = dict(mode=mode, burst=burst, slots=128, slot_bytes=65728, warmup=0, window=1, seed=615, rate=16)
        if mode.startswith("movable"):
            row["stall"] = "50:128"
        try:
            observe(row, probe)
        except Exception:
            print(row, file=sys.stderr)
            raise
        print(mode, row["ready"]["backend"], row["result"]["verified"], "segments verified", flush=True)


def metrics(row):
    require("trace" not in row, "a UDP latency trace cannot qualify a receive mode")
    sample, counters = row["result"], row["counts"]
    total = sample["verified"]
    # Both perf counters cover the warmup, all measured packets and socket close.
    cpu_ms = counters["task-clock"]
    active, warm, drained = (row[key] for key in ("active", "warm", "drained"))
    return dict(bytes_per_core_s=1200 * total * 1000 / cpu_ms, cpu_ns=cpu_ms * 1e6 / total,
                instructions=sum(counters[k] for k in HARDWARE) / total,
                p99=sample["p99"], p999=sample["p999"], charged=active["charged_bytes"],
                pss=active["pss_bytes"] - warm["pss_bytes"], socket=active["socket_bytes"],
                drained=drained["pss_bytes"] - warm["pss_bytes"])


def compare(pairs):
    """Each pair contains candidate then reference, regardless of launch order."""
    require(len(pairs) == 12, "expected all twelve UDP pairs")
    cells = {}
    for key in pairs[0][0]:
        a, b = zip(*[(candidate[key], reference[key]) for candidate, reference in pairs])
        cell = cells[key] = dict(candidate=fmean(a), reference=fmean(b))
        if min(a + b) <= 0:
            require(key in ("pss", "drained", "socket"), f"nonpositive {key}")
            # Preserve signed changes. An empty queue on both sides has no additional cost.
            cell.update(outcome="pass" if key == "socket" and not any(a + b) else "inconclusive")
            continue
        ratios = [x / y if key == "bytes_per_core_s" else y / x for x, y in zip(a, b)]
        cell.update(rec["interval"](ratios, 0.95 if key in ("p99", "p999") else 0.97))
    win = any(cells[k]["low"] >= 1.10 for k in ("bytes_per_core_s", "cpu_ns"))
    return dict(metrics=cells, qualifies=win and all(v["outcome"] == "pass" for v in cells.values()))


def idle_updates(text, offset):
    """Map the guest shell's microsecond timestamps to the schedule clock."""
    updates = []
    sessions = set()
    for line in text.splitlines():
        mode, pid, index, begin, end = line.split()
        start, stop = (int(t.replace(".", "")) * 1000 - offset for t in (begin, end))
        require(0 < start <= stop and mode in ("fresh", "persistent", "close"), "invalid idle update")
        previous = updates[-1] if updates else None
        if previous:
            require(29_000_000_000 <= start - previous["end_ns"] <= 40_000_000_000, "missed idle update")
        if previous and previous["mode"] == "persistent":
            require(mode != "fresh" and pid == previous["pid"] and int(index) == previous["index"] + 1,
                    "persistent SSH session changed")
        else:
            require(mode != "close" and pid not in sessions and index == "0", "expected a new SSH session")
            sessions.add(pid)
        updates.append(dict(mode=mode, pid=pid, index=int(index), start_ns=start, end_ns=stop))
    return updates


def keepalive_series(data, run, directory):
    """Bracket one persistent session with fresh logins in opposite receive orders."""
    log = directory / "updates"
    marker = directory / "persistent"
    rate = data["trace_rate"]

    def read_updates():
        before = time.monotonic_ns()
        offset = time.time_ns() - before
        require(time.monotonic_ns() - before < 1_000_000, "slow clock sample")
        base = data.setdefault("realtime_offset_ns", offset)
        require(abs(offset - base) < 1_000_000, "guest clock changed")
        return idle_updates(log.read_text(), base) if log.exists() else []

    def timers():
        for name in ("idle-shutdown.timer", "max-lease-shutdown.timer"):
            require(rec["output"]("systemctl", "is-active", name) == "active", f"inactive {name}")
        data.setdefault("active_timers_ns", []).append(time.monotonic_ns())

    def trace(mode, side, pair=None):
        # Prepare the probe between updates. Leave room on both sides of the next write.
        deadline = time.monotonic() + 75
        while time.monotonic() < deadline:
            updates = read_updates()
            if updates and updates[-1]["mode"] == mode:
                age = (time.monotonic_ns() - updates[-1]["end_ns"]) / 1e9
                if 0 <= age <= 17:
                    time.sleep(max(0, 8 - age))
                    break
            time.sleep(0.5)
        else:
            raise ValueError(f"no timely {mode} update")
        stage = "headroom" if pair is None else "trace"
        row = run(stage, side, (5 * rate + 3) // 4 if pair is None else rate, pair, "receiver")
        row["keepalive"] = mode
        data["updates"] = read_updates()
        start = row["bound"]["start_ns"] + row["warmup"] * 10**9
        end = start + row["window"] * 10**9
        hits = [u for u in data["updates"] if start <= u["start_ns"] < end]
        require(len(hits) == 1 and hits[0]["mode"] == mode and hits[0]["end_ns"] <= end
                and (mode == "fresh" or hits[0]["index"] > 0), "wrong SSH update in measurement window")
        row["update"] = hits[0]
        print(mode, stage, row["mode"], hits[0], flush=True)

    for mode in ("fresh", "persistent"):
        timers()
        if mode == "persistent":
            marker.touch(exist_ok=False)
        for side in (0, 1):
            trace(mode, side)
        for side in (0, 1):
            trace(mode, side, 0)
    for mode in ("persistent", "fresh"):
        if mode == "fresh":
            marker.unlink()
        for side in (1, 0):
            trace(mode, side, 1)
        timers()


def series(data, args):
    """Run one load, burst, worker count and pair of pool plans on a single boot."""
    cores = {}
    for cpu in data["cpus"]:
        siblings = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list").read_text().strip()
        cores.setdefault(siblings, cpu)
    n = args.workers
    require(len(cores) >= 2 * n, "each UDP worker and generator needs a separate core")
    available = list(cores.values())
    server, generator = available[-n:], available[-2*n:-n]
    control = available[0]
    if args.trace_receiver:
        require(control not in generator, "receiver tracing needs three physical cores")
        data["thread_siblings"] = cores
    os.sched_setaffinity(0, {control})
    data.update(server_cpus=server, generator_cpus=generator, control_cpu=control, polling_cores=0,
                boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                rmem_max=Path("/proc/sys/net/core/rmem_max").read_text().strip(),
                load=args.load, runs=[])
    plans = []
    for mode, size, slots in zip(args.modes, args.payload, args.slots, strict=True):
        stride = size + (192 if mode == "multi" else 0)
        plans.append(dict(mode=mode, slot_bytes=stride, slots=slots, stall=args.stall, burst=args.burst))
    require(plans[0] != plans[1], "identical UDP paths")
    if args.equal_memory:
        budget = max(p["slot_bytes"] * p["slots"] for p in plans)
        for p in plans:
            require(budget % (64 * p["slots"]) == 0, "no equal aligned slot size")
            p["slot_bytes"] = budget // p["slots"]
        require(plans[0] != plans[1], "equal memory erased the comparison")
    data["plans"] = plans
    rec["quiet"](data)

    def run(stage, side, rate, pair=None, recorder=None):
        row = dict(plans[side], stage=stage, side=side, rate=rate, pair=pair,
                   warmup=5, window=30, seed=615 if pair is None else 616 + pair)
        if args.trace_rate is not None:
            row["trace"] = f"{args.output}.{len(data['runs'])}"
        if recorder:
            cpu = generator[0] if recorder == "shared" else control
            os.sched_setaffinity(0, {cpu})
            row.update(recorder=recorder, recorder_cpu=cpu)
        data["runs"].append(row)
        observe(row, cpus=(server, generator))
        return row

    if args.trace_rate is not None:
        data["trace_rate"] = args.trace_rate
        if args.trace_receiver == "keepalive":
            return keepalive_series(data, run, args.output.parent)
        variants = {None: (None,), "separate": ("receiver",),
                    "controls": ("shared", "separate", "receiver")}[args.trace_receiver]
        for recorder in variants:
            for side in range(2):
                run("headroom", side, (5 * args.trace_rate + 3) // 4, recorder=recorder)
                print("checked headroom", plans[side]["mode"], recorder or "trace", flush=True)
        if args.trace_receiver == "controls":
            for side, recorder in ((0, "shared"), (0, "separate"), (1, "separate"), (1, "shared")):
                run("control", side, args.trace_rate, 0, recorder)
                print("checked recorder", plans[side]["mode"], recorder, flush=True)
        for index, side in enumerate((0, 1, 1, 0)):
            run("trace", side, args.trace_rate, index // 2, variants[-1])
            print("traced", plans[side]["mode"], flush=True)
        return

    # Allow one pilot p99 per burst. Confirm that rate independently on each path.
    rates = []
    for side in range(2):
        pilot = run("pilot", side, 8192)
        rate = 1_000_000_000 // pilot["result"]["p99"]
        require(2 <= rate <= 2_000_000, "pilot rate out of range")
        rates.append(run("calibration", side, rate)["rate"])
        print("calibrated", plans[side]["mode"], rate, "bursts/s per worker", flush=True)
    offer = min(rates) * args.load // 100
    for side in range(2):
        run("headroom", side, (5 * offer + 3) // 4)
        diag = run("diagnostic", side, offer)
        diag["submissions_per_segment"] = diag["counts"][SUBMIT] / diag["result"]["verified"]
    print("checked headroom and counters at", offer, "bursts/s per worker", flush=True)
    pairs = []
    for pair in range(12):
        order = (0, 1) if pair % 2 == 0 else (1, 0)
        rows = {side: run("trial", side, offer, pair) for side in order}
        pairs.append((metrics(rows[0]), metrics(rows[1])))
        print("completed pair", pair + 1, flush=True)
    data["comparison"] = compare(pairs)
    print(json.dumps(data["comparison"]), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("revision")
    parser.add_argument("output", type=Path)
    parser.add_argument("--modes", nargs=2, default=("multi", "batch"),
                        choices=("multi", "batch", "single", "caller", "movable-selected", "movable-caller"))
    parser.add_argument("--payload", type=int, nargs=2, choices=(4096, 65536), default=(65536, 65536))
    parser.add_argument("--slots", type=int, nargs=2, default=(128, 128))
    parser.add_argument("--equal-memory", action="store_true")
    parser.add_argument("--workers", type=int, choices=(1, 8), default=1)
    parser.add_argument("--burst", choices=("1", "32", "gro"), default="gro")
    load = parser.add_mutually_exclusive_group()
    load.add_argument("--load", type=int, choices=(50, 90))
    load.add_argument("--trace-rate", type=int, metavar="BURSTS_PER_SECOND",
                      help="diagnose one fixed offer with matched sender and receiver timestamps")
    parser.add_argument("--trace-receiver", nargs="?", choices=("controls", "separate", "keepalive"), const="controls",
                        help="trace receiver switches and completions. The keepalive run needs run-udp-keepalive.sh")
    parser.add_argument("--stall", help="movable hold in microseconds and segment interval, MICROS:EVERY")
    args = parser.parse_args()
    if args.trace_receiver:
        require(args.trace_rate is not None and not any(m.startswith("movable") for m in args.modes),
                "use --trace-receiver with --trace-rate and local sockets")
    if args.trace_rate is None:
        args.load = args.load or 90
    else:
        require(args.workers == 1 and args.burst != "32", "trace one worker with --burst 1 or gro")
        require(1 <= args.trace_rate and (5 * args.trace_rate + 3) // 4 * 30 <= 2_000_000,
                "trace at most 2000000 measured bursts including the headroom check")
    require(sys.platform == "linux", "UDP comparisons need Linux io_uring")
    require(args.burst != "gro" or min(args.payload) == 65536, "GRO needs 64 KiB payload slots")
    require(args.slots[0] == args.slots[1] or args.equal_memory, "match slot counts or pool bytes")
    os.environ["LC_ALL"] = "C"
    with rec["record"](args.output, args.revision, "R615", "UDP receive") as data:
        series(data, args)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "verify":
        verify(sys.argv[2])
    else:
        main()
