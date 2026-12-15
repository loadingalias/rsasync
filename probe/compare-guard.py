"""The numbers of `probe/run-guard.sh`: the user instructions and cycles of each request in each
window, against the windows of the tree `base` (and of `baseA` for a tree of the aligned layout).
Each window also gives the kernel instructions, the context switches, and the system calls
(`raw_syscalls:sys_enter`) of each request when `GUARD_EVENTS` counts them.
`probe/run-guard.sh` links each tree with its hot functions first, so the verdict compares code, not
where the link put it.

The work of a request is its user instructions: one session gives them within 1% between windows,
and a restart of one binary does not change them. Its cycles change by up to 17% between windows
of one binary, so the guard gives the bootstrap 95% interval of the ratio of their means.

Verdict, for each cell: the mean user instructions of the candidate are at most 1% above those of
`base`, and the interval of the cycles does not lie wholly above 1.

For each candidate, it also gives the interval of the task clock of a request, which counts the
kernel time of the server too, and of the p99 latency of the client (R519).

The cycles of one binary differ by up to 23% between two hosts of one type, so the windows of two
sessions do not mix. With more than one evidence directory, each ratio is the mean of the ratios of
the sessions, and the bootstrap draws the windows of each session from that session.

A Windows session (`probe/run-windows.ps1`) has no user counters: it gives the intervals of the task
clock, of its user part, of the cycles of the server process (user and kernel), and of the p99,
with no verdict.

Usage: python3 -I probe/compare-guard.py <evidence directory>...
"""
import json
import pathlib
import random
import statistics
import sys

cells = {}
for session, directory in enumerate(sys.argv[1:]):
    evidence = pathlib.Path(directory)
    for perf in sorted(evidence.glob('c*-w*-*.perf.csv'), key=lambda p: (p.name.split('-w')[0], int(p.name.split('-w')[1].split('-')[0]))):
        name = perf.name.removesuffix('.perf.csv')
        cell, window, tree = name.rsplit('-', 2)
        client = (evidence / f'{name}.client.json').read_text().strip().splitlines()
        achieved = json.loads(client[-1])['achieved']
        values = {}
        for line in perf.read_text().splitlines():
            parts = line.split(',')
            if len(parts) > 2 and parts[0].replace('.', '', 1).isdigit():
                values[parts[2]] = float(parts[0])
        requests = achieved * 8
        per = {name: value / requests for name, value in values.items()}
        per['p99'] = json.loads(client[-1])['latency_ns']['p99']
        cells.setdefault(cell, []).append((session, window, tree, per))


def ratio(pairs):
    """The mean, over the sessions, of the ratio of the mean of the candidate to that of `base`."""
    return statistics.fmean(statistics.fmean(cand) / statistics.fmean(base) for base, cand in pairs)


def interval(pairs, rounds=20000):
    rng = random.Random(1)
    ratios = sorted(
        ratio([(rng.choices(base, k=len(base)), rng.choices(cand, k=len(cand))) for base, cand in pairs])
        for _ in range(rounds)
    )
    return ratios[int(0.025 * rounds)], ratios[int(0.975 * rounds) - 1]


verdict = True
judged = False
for cell, windows in cells.items():
    print(f'== {cell}')
    for session, window, tree, per in windows:
        other = ' '.join(f'{name}={value:.2f}' for name, value in sorted(per.items()) if any(part in name for part in ('refill', 'mis_pred', 'stall', 'walk', 'cycles', 'user-time', 'instructions:k', 'context-switches', 'sys_enter')))
        work = f"instructions:u={per['instructions:u']:8.1f} " if 'instructions:u' in per else ''
        print(f"s{session} {window:>3} {tree:5} {work}task-clock={per['task-clock'] * 1e3:.2f}us p99={per['p99'] / 1e3:.0f}us {other}")
    trees = {}
    for session, _, tree, per in windows:
        trees.setdefault(tree, {}).setdefault(session, []).append(per)
    references = {name: trees.pop(name) for name in ('base', 'baseA') if name in trees}
    for name, cand in trees.items():
        # A tree of the aligned layout (`...A`) has the aligned tree before as its reference.
        base = references['baseA' if name.endswith('A') and 'baseA' in references else 'base']
        sessions = sorted(cand)
        if 'instructions:u' not in cand[sessions[0]][0]:
            for metric in ('task-clock', 'user-time', 'cycles', 'p99'):
                if metric not in cand[sessions[0]][0]:
                    continue
                pairs = [([p[metric] for p in base[s]], [p[metric] for p in cand[s]]) for s in sessions]
                low, high = interval(pairs)
                print(f'{name}: {metric} {ratio(pairs):.4f} of base, 95% interval {low:.4f} to {high:.4f}')
            continue
        work = ratio([([p['instructions:u'] for p in base[s]], [p['instructions:u'] for p in cand[s]]) for s in sessions])
        cycles = [([p['cycles:u'] for p in base[s]], [p['cycles:u'] for p in cand[s]]) for s in sessions]
        low, high = interval(cycles)
        passed = work <= 1.01 and low <= 1.0
        verdict &= passed
        judged = True
        means = '; '.join(
            f's{s} base {statistics.fmean(b):.1f} (sd {statistics.stdev(b):.1f}), {name} {statistics.fmean(c):.1f} (sd {statistics.stdev(c):.1f})'
            for s, (b, c) in zip(sessions, cycles)
        )
        print(
            f'{name}: instructions {work:.4f} of base; cycles {ratio(cycles):.4f} of base, 95% interval {low:.4f} to {high:.4f}; '
            f'{means}: {"pass" if passed else "FAIL"}'
        )
        for metric in ('task-clock', 'p99'):
            pairs = [([p[metric] for p in base[s]], [p[metric] for p in cand[s]]) for s in sessions]
            low, high = interval(pairs)
            print(f'{name}: {metric} {ratio(pairs):.4f} of base, 95% interval {low:.4f} to {high:.4f}')
if judged:
    print('verdict:', 'pass' if verdict else 'fail')
