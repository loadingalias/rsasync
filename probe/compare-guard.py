"""The numbers of `probe/run-guard.sh`: the user instructions and cycles of each request in each
window, against the windows of the tree `base` (and of `baseA` for a tree of the aligned layout).

The work of a request is its user instructions: one session gives them within 1% between windows,
and a restart of one binary does not change them. Its cycles change by up to 17% between windows
of one binary, so the guard gives the bootstrap 95% interval of the ratio of their means.

Verdict, for each cell: the mean user instructions of the candidate are at most 1% above those of
`base`, and the interval of the cycles does not lie wholly above 1.

Usage: python3 -I probe/compare-guard.py <evidence directory>
"""
import json
import pathlib
import random
import statistics
import sys

evidence = pathlib.Path(sys.argv[1])
cells = {}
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
    cells.setdefault(cell, []).append((window, tree, per))


def interval(base, cand, rounds=20000):
    rng = random.Random(1)
    ratios = sorted(
        statistics.fmean(rng.choices(cand, k=len(cand))) / statistics.fmean(rng.choices(base, k=len(base)))
        for _ in range(rounds)
    )
    return ratios[int(0.025 * rounds)], ratios[int(0.975 * rounds) - 1]


verdict = True
for cell, windows in cells.items():
    print(f'== {cell}')
    for window, tree, per in windows:
        other = ' '.join(f'{name}={value:.2f}' for name, value in sorted(per.items()) if any(part in name for part in ('refill', 'mis_pred', 'stall', 'walk')))
        print(f"{window:>3} {tree:5} cycles:u={per['cycles:u']:8.1f} instructions:u={per['instructions:u']:8.1f} {other}")
    trees = {}
    for _, tree, per in windows:
        trees.setdefault(tree, []).append(per)
    references = {name: trees.pop(name) for name in ('base', 'baseA') if name in trees}
    for name, cand in trees.items():
        # A tree of the aligned layout (`...A`) has the aligned tree before as its reference.
        base = references['baseA' if name.endswith('A') and 'baseA' in references else 'base']
        work = statistics.fmean(p['instructions:u'] for p in cand) / statistics.fmean(p['instructions:u'] for p in base)
        base_cycles = [p['cycles:u'] for p in base]
        cand_cycles = [p['cycles:u'] for p in cand]
        time = statistics.fmean(cand_cycles) / statistics.fmean(base_cycles)
        low, high = interval(base_cycles, cand_cycles)
        passed = work <= 1.01 and low <= 1.0
        verdict &= passed
        print(
            f'{name}: instructions {work:.4f} of base; cycles {time:.4f} of base, 95% interval {low:.4f} to {high:.4f}; '
            f'base cycles {statistics.fmean(base_cycles):.1f} (sd {statistics.stdev(base_cycles):.1f}), '
            f'{name} {statistics.fmean(cand_cycles):.1f} (sd {statistics.stdev(cand_cycles):.1f}): {"pass" if passed else "FAIL"}'
        )
print('verdict:', 'pass' if verdict else 'fail')
