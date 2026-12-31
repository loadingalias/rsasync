"""Sample a TCP window on each Linux host. Check the joined record on the controller."""

import json
import os
import re
import subprocess
import sys
import time


def check(window, seconds, connect_burst):
    if window["requests"] <= 0 or window["requests"] != window["scheduled"] or window["achieved"] <= 0:
        raise ValueError("missing replies or no throughput")
    if window["held_back"] or window["client_held_back"]:
        raise ValueError("the network throttled a host")
    if max(window["processes"], window["client_processes"]) > 8:
        raise ValueError("too many new processes")
    if not connect_burst and window["lag_ns"]["p99"] >= 1_000_000:
        raise ValueError("the client sent requests late")
    bursts = window["burst_ms"]
    expected = 5 * seconds if window["work"] in ("cpu", "io", "both") else 0
    if len(bursts) != expected or any(not 0 <= duration < 200 for duration in bursts):
        raise ValueError("wrong burst count or a burst missed its deadline")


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


def bursts():
    """The milliseconds of each burst so far."""
    return [int(time) for time in re.findall(r'burst: (\d+) ms', open('server.log').read())]


def sample(instant, seconds, first, *command):
    """Start a client `first` seconds early, or sample the server with process ID `first`."""
    tick = os.sysconf('SC_CLK_TCK')
    interface = next(line.split()[0] for line in open('/proc/net/route') if line.split()[1] == '00000000')
    if command:
        until(instant - float(first))
        client = subprocess.Popen(command, stdout=subprocess.PIPE, text=True)
    until(instant)
    held = held_back(interface)
    work = None if command else server(first, tick)
    burst = None if command else len(bursts())
    now, idle, processes = snapshot(tick)
    until(instant + seconds)
    later, idle_later, processes_later = snapshot(tick)
    idled = {name: idle_later[name] - idle[name] for name in idle}
    counts = {'processes': processes_later - processes}
    if not command:
        counts['burst_ms'] = bursts()[burst:]
        used, switches = (after - before for after, before in zip(server(first, tick), work))
    counts['held_back'] = held_back(interface) - held
    if command:
        output = client.communicate()[0]
        if client.returncode:
            sys.exit(client.returncode)
        counts = {'client_' + name: value for name, value in counts.items()} | json.loads(output)
    else:
        cpus = [f'cpu{cpu}' for cpu in os.sched_getaffinity(int(first))]
        counts |= {'host_cpu_s': round((later - now) * os.cpu_count() - idled['cpu'], 3), 'server_cpu_s': round(used, 2),
                   'server_idle': round(sum(idled[cpu] for cpu in cpus) / len(cpus) / (later - now), 3),
                   'switches': switches,
                   'pss_kib': int(re.search(r'Pss: +(\d+)', open(f'/proc/{first}/smaps_rollup').read())[1]),
                   'tcp_pages': int(re.search(r'TCP:.* mem (\d+)', open('/proc/net/sockstat').read())[1])}
    return counts


if __name__ == "__main__":
    if sys.argv[1] == "check":
        try:
            check(json.load(sys.stdin), int(sys.argv[2]), int(sys.argv[3]))
        except ValueError as error:
            sys.exit(str(error))
    else:
        print(json.dumps(sample(float(sys.argv[1]), int(sys.argv[2]), *sys.argv[3:])))
