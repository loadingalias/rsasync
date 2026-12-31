"""Compare two sr binaries in disposable projects and stores. See qualification.md, R812."""

import argparse
import json
import os
from pathlib import Path
import runpy
import shutil
import signal
import subprocess
import sys
import tempfile
import time

common = runpy.run_path(str(Path(__file__).with_name("record.py")))
require = common["require"]


def project(root, toolchain, count, micros):
    name = f"many{micros}"
    (root / "src").mkdir()
    shutil.copyfile(toolchain, root / "rust-toolchain.toml")
    package = f'name = "{name}"\nversion = "0.1.0"\n'
    (root / "Cargo.toml").write_text(f'[package]\n{package}edition = "2024"\n')
    (root / "Cargo.lock").write_text(f"version = 4\n\n[[package]]\n{package}")
    cases = [f"t{i}" for i in range(1, count + 1)]
    body = ("#[cfg(test)] mod tests { fn work() { let t = std::time::Instant::now(); "
            f"while t.elapsed().as_micros() < {micros} {{}} }}\n")
    tests = "".join(f"#[test] fn {case}() {{ work() }}\n" for case in cases)
    (root / "src/lib.rs").write_text(body + tests + "}\n")
    return name, {f"tests::{case}" for case in cases}


def check(rows, expected, reuse):
    require([r["compiled"] for r in rows if r["type"] == "build"] == [0], "expected one build with no compilation")
    cases = [r for r in rows if r["type"] == "case"]
    count = len(expected)
    require(len(cases) == count and {r["name"] for r in cases} == expected, "wrong test inventory")
    for case in cases:
        require(case["outcome"] == "passed" and (case["reused"] is not None) == reuse, f"bad result {case}")
        require(reuse or case["status"] == "exit 0", f"bad exit {case}")
    totals = [(r["passed"], r["executed"], r["reused"]) for r in rows if r["type"] == "tests"]
    executed = 0 if reuse else count
    require(totals == [(count, executed, count - executed)], f"bad test totals {totals}")


def cleanup(trace, name, count):
    events = trace if isinstance(trace, list) else trace["traceEvents"]
    processes = [e for e in events if e.get("cat") == "process" and "dur" in e]
    # One process lists the cases before the first case starts.
    require(sum(e["name"].startswith(name + "-") for e in processes) == count + 1, "incomplete process trace")
    for event in processes:
        args = event["args"]
        require(args["cleaned"] is True and args["status"] == "Exited(0)", f"bad process end {event['name']}")


def measure(command, root, env):
    """Reap once. A cumulative high-water mark would charge later runs for earlier ones."""
    lines = []
    start = time.monotonic_ns()
    signal.alarm(240)
    with common["process"](*command, cwd=root, env=env, stdout=subprocess.PIPE) as child:
        with child.stdout:
            for line in child.stdout:
                lines.append((time.monotonic_ns() - start, line))
        _, status, usage = os.wait4(child.pid, 0)
        child.returncode = os.waitstatus_to_exitcode(status)
        elapsed = time.monotonic_ns() - start
    signal.alarm(0)
    require(child.returncode == 0, f"sr exited with {child.returncode}: {lines[-3:]}")
    report = dict(elapsed_ns=elapsed, cpu_ns=round((usage.ru_utime + usage.ru_stime) * 1e9),
                  max_rss_bytes=usage.ru_maxrss * (1024 if sys.platform == "linux" else 1))
    return report, lines


def run(binary, root, jobs, expected, admission, trace):
    with tempfile.TemporaryDirectory(dir=root.parent) as scratch:
        store = Path(scratch) / "store"
        env = dict(os.environ, SUBROSA_ADMISSION=str(admission), RUSTUP_AUTO_INSTALL="0")
        env.pop("CARGO_TARGET_DIR", None)
        cmd = [binary, "--format", "json", "--set", f"store={store}", "test", "--locked", "-j", str(jobs)]
        report = {}
        for stage in ("prepare", "warm"):
            report[stage], _ = measure(cmd + ["--no-run"], root, env)
        for stage in (["trace"] if trace else ["execute", "reuse"]):
            args = ["--trace", trace] if trace else []
            result, lines = measure(cmd + ["--seed", "11", *args], root, env)
            records = [(ns, json.loads(line)) for ns, line in lines]
            check([row for _, row in records], expected, stage == "reuse")
            cases = [ns for ns, row in records if row["type"] == "case"]
            report[stage] = dict(result, first_ns=cases[0], last_ns=cases[-1])
        return report


def timeout(*_):
    raise TimeoutError("sr did not finish in 240 seconds")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("toolchain", type=Path)
    parser.add_argument("--cases", type=int, default=4096)
    parser.add_argument("--jobs", type=int, default=16)
    parser.add_argument("--micros", type=int, choices=(0, 2000), default=0)
    args = parser.parse_args()
    require(sys.platform in ("darwin", "linux"), "this comparison needs macOS or Linux")
    require(1 <= args.cases <= 4096 and 1 <= args.jobs <= 4096, "cases and jobs must be in 1..4096")
    signal.signal(signal.SIGALRM, timeout)
    # The admission service on macOS needs a short Unix socket path.
    with tempfile.TemporaryDirectory() as scratch, tempfile.TemporaryDirectory(dir="/tmp") as sockets:
        root = Path(scratch) / "project"
        root.mkdir()
        name, expected = project(root, args.toolchain, args.cases, args.micros)
        binaries = ("baseline", "candidate")
        traces = {side: Path(scratch) / f"{side}.json" for side in binaries}
        results = []
        for index, order in enumerate((binaries, binaries[::-1], binaries)):
            for side in order:
                binary = getattr(args, side).resolve(strict=True)
                trace = traces[side] if index == 2 else None
                sample = run(binary, root, args.jobs, expected, Path(sockets) / side, trace)
                results.append(dict(side=side, binary=str(binary), **sample))
        # A large trace can raise the next child's peak RSS before exec. Read both after the last command.
        for trace in traces.values():
            cleanup(json.loads(trace.read_bytes()), name, len(expected))
        print(json.dumps(dict(cases=args.cases, jobs=args.jobs, work_us=args.micros, results=results)))


if __name__ == "__main__":
    main()
