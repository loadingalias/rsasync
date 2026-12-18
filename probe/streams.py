"""Verify selected stream buffers and calibrate offers. No paired verdict comes from this file."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import runpy
import socket
import subprocess
import sys
import time

rec = runpy.run_path(str(Path(__file__).with_name("record.py")))
line, require, process = (rec[name] for name in ("line", "require", "process"))
CONNECTIONS = 1024
SLOTS = 1536
SLOT = 65536
PROBE = "target/release/probe"


@contextmanager
def serve(row, mode, size, retain, audit, cpu=None):
    args = [] if cpu is None else ["taskset", "-c", str(cpu)]
    args += [PROBE, "server", "--workers", "1", "--port", "0", "--completions", "64",
             "--receives", mode, "--stream-slots", str(SLOTS), "--record"]
    if cpu is not None:
        args += ["--backend", "io_uring"]
    if retain:
        args += ["--retain", str(size)]
    if audit:
        args.append("--audit")
    row.update(server=args, mode=mode, size=size, retain=retain, audit=audit)
    with process(*args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0) as server:
        row["startup"] = [line(server) for _ in range(3)]
        report = row["startup"][1]
        shot = "Multi" if mode == "multi" else "Single"
        require(f"receives {shot}" in report and report.endswith(f"regions {str(mode == 'regions').lower()}"),
                f"wrong receive mode: {report}")
        require(cpu is None or "IoUring" in report, "expected io_uring")
        host, port = row["startup"][2].removeprefix("listening on ").rsplit(":", 1)
        require(host == "127.0.0.1", "expected a loopback listener")
        yield server, int(port)
        server.stdin.close()
        require(server.wait(timeout=5) == 0, "server shutdown failed")


def slots(server):
    server.stdin.write(b"!")
    return json.loads(line(server))


def verify(row, mode, size, cpu=None):
    """Split the first held view across receives. Complete two more periods in one offer."""
    with serve(row, mode, size, True, True, cpu) as (server, port):
        with socket.create_connection(("127.0.0.1", port), timeout=5) as peer, peer.makefile("rb") as reader:
            data = b"".join(bytes([i]) * size for i in range(97))
            start = 0
            for end in (32 * size - 8, 32 * size, 33 * size, 96 * size, len(data)):
                peer.sendall(data[start:end])
                require(reader.read(end - start) == data[start:end], "split echo differs")
                if end == 33 * size:
                    row["held"] = slots(server)
                    held = row["held"]
                    require(held["views"] == 1 and held["retained"] == (1 if mode == "regions" else 2),
                            f"split view lost a slot: {held}")
                start = end
            peer.shutdown(socket.SHUT_WR)
            require(not reader.read(1), "extra echo bytes")
        row["drained"] = end = slots(server)
        require(end["views"] == 3 and end["retained"] == 0 and end["bytes"] == len(data), f"bad drain: {end}")
        check_slots(end, mode)
        print("ownership", mode, size, row["held"]["retained"], end, flush=True)


def check_slots(end, mode):
    if mode == "regions":
        count, partial = divmod(end["bytes"], SLOT)
        require(end["suffixes"] > 0 and end["returns"] == count and end["live"] == int(partial != 0),
                f"incremental slots did not drain: {end}")
    else:
        require(end["suffixes"] == end["live"] == 0 and end["returns"] == end["regions"],
                f"whole slots did not drain: {end}")


def client(row, port, rate, cpus, warmup, window):
    args = ["taskset", "-c", ",".join(map(str, cpus)), PROBE, "client", "--target", f"127.0.0.1:{port}",
            "--workers", str(len(cpus)), "--connections", str(CONNECTIONS), "--rate", str(rate),
            "--warmup", str(warmup), "--window", str(window), "--seed", "627", "--bytes", str(row["size"])]
    row.update(client=args, rate=rate)
    return process(*args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def finish(row, generator, timeout):
    stdout, stderr = generator.communicate(timeout=timeout)
    row.update(exit=generator.returncode, stdout=stdout, stderr=stderr)
    require(generator.returncode == 0, f"client failed: {stderr}")
    row["result"] = result = json.loads(stdout)
    require(result["bytes"] == row["size"] and result["connections"] == CONNECTIONS, "wrong workload")
    rec["check_load"](result, row["rate"])


def diagnostics(row, mode, size, cpus):
    """Count actual kernel receives and waits. Include connect, one memory sample and drain."""
    submit, wait = "io_uring:io_uring_submit_req", "io_uring:io_uring_complete"
    hardware = ("instructions:u", "instructions:k")
    with serve(row, mode, size, True, True, cpus[0]) as (server, port):
        snapshot = rec["snapshot"]
        row["warm"] = snapshot(server, port)
        perf = ["sudo", "-n", "perf", "stat", "-x", ";"]
        row["task"] = perf + ["-p", str(server.pid), "-e", "task-clock",
                              "-e", submit, "--filter", "opcode == 27", "-e", wait, "--filter", "res == -105"]
        row["cpu"] = perf + ["-C", str(cpus[0]), "-e", ",".join(hardware)]
        def stat(command):
            return process(*command, "--", "sleep", "10", stderr=subprocess.PIPE, text=True)
        with stat(row["task"]) as task, stat(row["cpu"]) as cpu:
            time.sleep(0.5)
            with client(row, port, 20000, cpus[1:], 0, 4) as generator:
                time.sleep(5)
                row["active"] = snapshot(server, port)
                row["active_slots"] = slots(server)
                finish(row, generator, 6)
            row["drained"] = snapshot(server, port)
            row["end_slots"] = end = slots(server)
            covered = task.poll() is None and cpu.poll() is None
            for name, monitor in [("task_log", task), ("cpu_log", cpu)]:
                row[name] = monitor.communicate(timeout=6)[1]
            require(task.returncode == cpu.returncode == 0, row["task_log"] + row["cpu_log"])
            require(covered, "perf stopped before drain")
        row["counts"] = rec["counters"](row["task_log"], ("task-clock", submit, wait), allow_zero=[wait])
        row["counts"].update(rec["counters"](row["cpu_log"], hardware))
        require(row["warm"]["connected"] == row["drained"]["connected"] == 0, "sockets did not drain")
        require(row["active"]["connected"] == CONNECTIONS, "missing active sockets")
        require(end["bytes"] == row["result"]["verified"] * size, "server and client byte counts differ")
        require(end["views"] > 0 and end["retained"] == 0, "missing or retained views at drain")
        check_slots(end, mode)
        print("diagnostic", mode, size, row["counts"], end, flush=True)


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


def calibrate(data):
    cpus = data["cpus"]
    require(len(cpus) == 4, "expected one control, one server and two generator CPUs")
    os.sched_setaffinity(0, {cpus[0]})
    cpus = cpus[1:]
    data.update(server_cpu=cpus[0], generator_cpus=cpus[1:], slots=SLOTS, slot_bytes=SLOT,
                polling_cores=0, application_payload_copies=0, headroom_offer=1.25,
                copy_evidence="send_all takes the lease from recv_selected. The kernel still copies the bytes.")
    modes = ("single", "regions", "multi")
    def row(stage):
        item = dict(stage=stage)
        data.setdefault("runs", []).append(item)
        return item
    for size in (64, 4096):
        for mode in modes:
            verify(row("ownership"), mode, size, cpus[0])
    quiet(data)
    for size in (64, 4096):
        for mode in modes:
            diagnostics(row("diagnostics"), mode, size, cpus)
    # These bounded offers check the generator. They never establish saturation or a winner.
    for size in (64, 4096):
        for rate in (56000, 70000, 80000):
            for mode in ("single", "regions"):
                sample = row("headroom" if rate == 70000 else "offer")
                with serve(sample, mode, size, False, False, cpus[0]) as (server, port):
                    with client(sample, port, rate, cpus[1:], 5, 30) as generator:
                        finish(sample, generator, 45)
                print("checked", mode, size, rate, sample["result"]["verified"], flush=True)


if __name__ == "__main__":
    os.environ["LC_ALL"] = "C"
    if len(sys.argv) == 2:
        PROBE = sys.argv[1]
        for request in (64, 4096):
            verify({}, "single", request)
    else:
        with rec["record"](Path(sys.argv[2]), sys.argv[1], "R627 calibration", "TCP stream slots") as samples:
            calibrate(samples)
