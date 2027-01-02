"""Sample a TCP window on each Linux host. Check the joined record on the controller."""

import json
import os
import re
import subprocess
import sys
import time

PERIOD_NS = 200_000_000
BURST_FIELDS = ("id", "due_ns", "start_ns", "sent_ns", "read_ns", "end_ns", "bytes")


def completed(window):
    """Count completions on the server clock, independent of when a log write becomes visible."""
    return [b for b in window["bursts"] if window["start_ns"] <= b["end_ns"] < window["end_ns"]]


def check(window, seconds, connect_burst):
    if window["requests"] <= 0 or window["requests"] != window["scheduled"] or window["achieved"] <= 0:
        raise ValueError("missing replies or no throughput")
    if window["held_back"] or window["client_held_back"]:
        raise ValueError("the network throttled a host")
    if max(window["processes"], window["client_processes"]) > 8:
        raise ValueError("too many new processes")
    if not connect_burst and window["lag_ns"]["p99"] >= 1_000_000:
        raise ValueError("the client sent requests late")
    work = window["work"]
    if work not in ("cpu", "io", "both"):
        if window["bursts"]:
            raise ValueError("unexpected burst in the foreground control")
        return
    bursts = completed(window)
    if len(bursts) != 5 * seconds:
        raise ValueError(f"wrong burst count: {len(bursts)}")
    expected = {"cpu": 0, "io": 200, "both": 100}[work] * 32 * 131072
    for i, b in enumerate(bursts):
        if b["id"] != bursts[0]["id"] + i or b["due_ns"] != bursts[0]["due_ns"] + i * PERIOD_NS:
            raise ValueError("missing or duplicate burst")
        start, end = b["start_ns"], b["end_ns"]
        if not b["due_ns"] <= start <= end < b["due_ns"] + PERIOD_NS:
            raise ValueError(f"burst {b['id']} missed its deadline")
        if b["bytes"] != expected:
            raise ValueError(f"burst {b['id']} received {b['bytes']} bytes, expected {expected}")
        for field in ("sent_ns", "read_ns"):
            if not (start <= b[field] <= end if expected else b[field] == 0):
                raise ValueError(f"burst {b['id']} has an invalid {field}")


def until(at):
    delay = at - time.time()
    if delay < 0:
        sys.exit('the instant passed before the login')
    time.sleep(delay)


def held_back(interface):
    """The packets that passed an allowance of the instance type, which its network queued or dropped."""
    lines = subprocess.run(['ethtool', '-S', interface], capture_output=True, text=True, check=True).stdout.splitlines()
    counters = [int(line.split()[1]) for line in lines if 'allowance_exceeded' in line]
    if not counters:
        sys.exit(f'{interface} has no network allowance counters')
    return sum(counters)


def snapshot(tick):
    now, rows = time.time(), {line.split()[0]: line.split()[1:] for line in open('/proc/stat')}
    idle = {name: (int(row[3]) + int(row[4])) / tick for name, row in rows.items() if name.startswith('cpu')}
    return now, idle, int(rows['processes'][0])


def server(process, tick):
    """The CPU seconds of the server and its context switches."""
    used = open(f'/proc/{process}/stat').read().rsplit(')', 1)[1].split()
    tasks = [open(f'/proc/{process}/task/{task}/status').read() for task in os.listdir(f'/proc/{process}/task')]
    switches = sum(int(line.split()[1]) for task in tasks for line in task.splitlines() if 'ctxt_switches' in line)
    return (int(used[11]) + int(used[12])) / tick, switches


def bursts(lines):
    """Keep the records on both sides of the sample for a check of the boundaries."""
    return [dict(zip(BURST_FIELDS, map(int, line.split()[1:]), strict=True))
            for line in lines if line.startswith("burst ")]


def mixed_start(seconds, warmup, work, client_check):
    """Keep both guest activity checks outside the window. Give each load the same burst phase."""
    with open("/var/lib/idle-shutdown/last-active") as f:
        checks = (int(f.read()), client_check)
    phase = None
    if work != "none":
        for _ in range(20):
            with open("server.log") as log:
                rows = bursts(log)
            if rows:
                phase = rows[0]["due_ns"] + time.time_ns() - time.monotonic_ns()
                break
            time.sleep(0.05)
        else:
            sys.exit("no first burst")
    start = time.time() + 4 + warmup
    for check_at in sorted(checks):
        # Each guest check records whole seconds and waits at least 30 s before the next login.
        if start < check_at + 34 and start + seconds + 0.2 > check_at + 29:
            start = check_at + 34
    if phase is not None:
        start += (phase - round(start * 1e9)) % PERIOD_NS / 1e9
    return start


def sample(instant, seconds, first, *command, monitor=None, loaded=None):
    """Start a client `first` seconds early, or sample the server with process ID `first`."""
    tick = os.sysconf('SC_CLK_TCK')
    interface = next(line.split()[0] for line in open('/proc/net/route') if line.split()[1] == '00000000')
    if command:
        until(instant - float(first))
        client = subprocess.Popen(command, stdout=subprocess.PIPE, text=True)
    until(instant)
    start = time.monotonic_ns()
    if monitor:
        monitor("enable")
    held = held_back(interface)
    work = None if command else server(first, tick)
    now, idle, processes = snapshot(tick)
    if loaded:
        until(instant + seconds / 2 + 0.010)
        loaded()
    until(instant + seconds)
    end = time.monotonic_ns()
    later, idle_later, processes_later = snapshot(tick)
    if monitor:
        monitor("disable")
    idled = {name: idle_later[name] - idle[name] for name in idle}
    counts = {'processes': processes_later - processes}
    if not command:
        used, switches = (after - before for after, before in zip(server(first, tick), work))
    counts['held_back'] = held_back(interface) - held
    if command:
        output = client.communicate()[0]
        if client.returncode:
            sys.exit(client.returncode)
        counts = {'client_' + name: value for name, value in counts.items()} | json.loads(output)
    else:
        with open("server.log") as log:
            counts.update(start_ns=start, end_ns=end, bursts=bursts(log))
        cpus = [f'cpu{cpu}' for cpu in os.sched_getaffinity(int(first))]
        counts |= {'host_cpu_s': round((later - now) * os.cpu_count() - idled['cpu'], 3), 'server_cpu_s': round(used, 2),
                   'server_idle': round(sum(idled[cpu] for cpu in cpus) / len(cpus) / (later - now), 3),
                   'switches': switches,
                   'pss_kib': int(re.search(r'Pss: +(\d+)', open(f'/proc/{first}/smaps_rollup').read())[1]),
                   'tcp_pages': int(re.search(r'TCP:.* mem (\d+)', open('/proc/net/sockstat').read())[1])}
    return counts


if __name__ == "__main__":
    if sys.argv[1] == "start":
        print(mixed_start(int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], int(sys.argv[5])))
    elif sys.argv[1] == "check":
        try:
            check(json.load(sys.stdin), int(sys.argv[2]), int(sys.argv[3]))
        except ValueError as error:
            sys.exit(str(error))
    else:
        print(json.dumps(sample(float(sys.argv[1]), int(sys.argv[2]), *sys.argv[3:])))
