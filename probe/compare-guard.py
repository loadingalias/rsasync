"""The numbers of `probe/run-guard.sh`: the user instructions and cycles of each request in each
window, against the windows of the tree `base` (and of `baseA` for a tree of the aligned layout).
Each window also gives the kernel instructions, the context switches, and the system calls
(`raw_syscalls:sys_enter`) of each request when `GUARD_EVENTS` counts them.
`probe/run-guard.sh` links each tree with its hot functions first. Their order alone still moves the
user cycles of one tree by 3% to 4% (R643), so a smaller loss of cycles can come from the link.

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

For R428 run python3 -I probe/compare-guard.py --r428 <one host directory>.
Use the trees movable and tokio. The task time of each host has a limit. The p99 of the movable echo has none
here, because `probe/run-pair.sh` judges it over a network (R432).
For R429 use --r429 and the order local movable tokio tokio movable local twice.
Each comparison then has eight windows in the same order and shares the four Tokio windows.
"""
import json
import pathlib
import random
import statistics
import sys

directories = sys.argv[1:]
modes = {'--r428': ['movable'], '--r429': ['local', 'movable']}.get(directories[0]) if directories else None
if modes:
    directories = directories[1:]
if not directories or modes and len(directories) != 1:
    sys.exit(__doc__)

cells = {}
for session, directory in enumerate(directories):
    evidence = pathlib.Path(directory)
    files = list(evidence.glob('c*-w*-*.perf.csv'))
    if not files or (evidence / 'skipped.txt').exists():
        sys.exit(f'{directory} has missing windows')
    if modes or (evidence / 'plan.txt').is_file():
        plan = (evidence / 'plan.txt').read_text().splitlines()
        if (not (evidence / 'complete.txt').is_file() or len(plan) != 4
                or len(files) != len(plan[0].split()) * len(plan[1].split())):
            sys.exit(f'{directory} is incomplete')
    if modes:
        order = ' '.join((modes + ['tokio', 'tokio'] + modes[::-1]) * 2)
        if plan != ['1000:100000:4 10000:100000:4', order, 'stat', '10']:
            sys.exit('expected both loads, four workers and eight ordered windows per comparison')
        expected = {f'c{n}-r100000-w{i}-{tree}.perf.csv' for n in (1000, 10000)
                    for i, tree in enumerate(order.split(), 1)}
        if {p.name for p in files} != expected:
            sys.exit('missing or unexpected counter window')
    for perf in sorted(files, key=lambda p: (p.name.split('-w')[0], int(p.name.split('-w')[1].split('-')[0]))):
        name = perf.name.removesuffix('.perf.csv')
        cell, window, tree = name.rsplit('-', 2)
        client = (evidence / f'{name}.client.json').read_text().strip().splitlines()
        reply = json.loads(client[-1])
        achieved = reply['achieved']
        if modes:
            if (reply['connections'] != int(cell[1:].split('-')[0]) or reply['offered'] != 100000
                    or reply['scheduled'] != reply['requests'] or reply['requests'] <= 0):
                sys.exit(f'{name} has a different load or missing replies')
            # The Poisson schedule varies. Compare replies inside the window with its actual
            # schedule. Allow one millisecond at the boundary and rounding to whole requests/s.
            seconds = int(plan[3])
            if (abs(achieved - reply['offered']) > reply['offered'] * 0.05
                    or abs(achieved * seconds - reply['scheduled']) > reply['offered'] / 1000 + seconds / 2
                    or reply['lag_ns']['p99'] > 1_000_000):
                sys.exit(f'{name} cannot establish steady load, achieved {achieved}, lag {reply["lag_ns"]}')
        values = {}
        for line in perf.read_text().splitlines():
            parts = line.split(',')
            if len(parts) > 2 and parts[0].replace('.', '', 1).isdigit():
                if modes and parts[2] in ('task-clock', 'instructions:u', 'instructions:k') and (
                        parts[2] in values or len(parts) < 5 or not 99 <= float(parts[4]) <= 100
                        or parts[2] == 'task-clock' and parts[1] != 'msec'):
                    sys.exit(f'{name} has an invalid counter for {parts[2]}')
                values[parts[2]] = float(parts[0])
        requests = achieved * 8
        per = {name: value / requests for name, value in values.items()}
        per['p99'] = reply['latency_ns']['p99']
        if modes and (per.get('task-clock', 0) <= 0 or per['p99'] <= 0):
            sys.exit(f'{name} lacks task time or p99')
        if modes and 'local' in modes:
            if min(per.get('instructions:u', 0), per.get('instructions:k', 0)) <= 0:
                sys.exit(f'{name} lacks user or kernel instructions')
            per['total'] = per['instructions:u'] + per['instructions:k']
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
    if modes:
        for mode in modes:
            if 'local' in modes:
                ours, rival = (statistics.fmean(p['total'] for p in trees[tree][0]) for tree in (mode, 'tokio'))
                print(f'{mode} / Tokio instructions total {ours:.1f} / {rival:.1f}, {"pass" if ours <= rival else "loss"}')
                verdict &= ours <= rival
            for metric, floor in (('task-clock', 0.97), ('p99', 0.95 if mode == 'local' else 0)):
                pairs = [tuple([p[metric] for p in trees[tree][0]] for tree in (mode, 'tokio'))]
                low, high = interval(pairs)
                result = 'no limit' if not floor else 'pass' if low >= floor else 'loss' if high < floor else 'inconclusive'
                print(f'Tokio / {mode} {metric} {ratio(pairs):.4f}, 95% interval {low:.4f} to {high:.4f}, {result}')
                verdict &= low >= floor
        continue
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
if modes:
    sys.exit(0 if verdict else 1)
if judged:
    print('verdict:', 'pass' if verdict else 'fail')
    sys.exit(0 if verdict else 1)
