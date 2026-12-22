"""The user-mode cost of the probe server for each request, from the two runs of
`probe/run-callgrind.sh`.

The batching of a run changes the turns of the loop for each request, and each turn costs
instructions, so two runs of one tree can differ by more than a change does. A turn that waits enters
the kernel one time, so the calls of `syscall` count the turns. Callgrind on ARM64 also counts some
jumps and returns of a large function as calls, so its other counts can be too high. To compare two trees,
run each at three rates, for example 1,000, 2,500, and 5,000 requests each second, and give the three
result directories of one tree to `--fit`: it fits the instructions of a request to its turns, and
gives the instructions of a request at the turns that you name. It fits each function the same way,
and lists the functions by their instructions for each turn, with their instructions for each request.

A run with `DUMP_INSTR=yes` also gives the code lines of 64 bytes and the code pages of 4 KiB that a
request runs: an instruction counts when it runs at least 0.05 times for each request.

Usage: python3 -I probe/callgrind.py <result directory> [rows] [inclusive]
       python3 -I probe/callgrind.py --fit <turns> <result directory>...
"""
import json
import pathlib
import re
import statistics
import sys


def load(out, kind, window):
    events, table, total = [], {}, None
    for line in (out / f'{kind}.{window}.txt').read_text().splitlines():
        if line.startswith('Events shown:'):
            events = line.split(':', 1)[1].split()
        numbers, rest = [], line
        while True:
            column = re.match(r'^\s*(\d[\d,]*) \([^)]*\)', rest)
            if not column:
                break
            numbers.append(int(column.group(1).replace(',', '')))
            rest = rest[column.end():]
        if not numbers:
            continue
        name = rest.strip()
        if name == 'PROGRAM TOTALS':
            total = numbers
        elif ':' in name:
            name = re.sub(r' \[[^\]]*\]$', '', name.split(':', 1)[1])
            name = re.sub(r"'\d+$", '', name)
            old = table.get(name)
            table[name] = [a + b for a, b in zip(old, numbers)] if old else numbers
    return events, table, total


def requests(out, window):
    # Each connection sends at the offered rate also during the warm-up of 2 s.
    result = json.loads((out / f'client.{window}.json').read_text().strip().splitlines()[-1])
    return result['requests'], result['achieved']


def calls(out, window):
    """The number of calls of each function: the sum of the counts of its callers. A jump inside a
    function shows the function as its own caller, and it does not count."""
    counts, callers = {}, []
    for line in (out / f'callers.{window}.txt').read_text().splitlines():
        caller = re.search(r" < \S*?:(.*?)(?:'\d+)? \(([\d,]+)x\)", line)
        if caller:
            callers.append((caller.group(1), int(caller.group(2).replace(',', ''))))
            continue
        callee = re.search(r"\*\s+\S*?:(.*?)(?:'\d+)?(?: \[[^\]]*\])?$", line)
        if callee:
            name = callee.group(1)
            counts[name] = counts.get(name, 0) + sum(count for caller, count in callers if caller != name)
        callers = []
    return counts


def instructions(path):
    """The runs of each instruction address in a Callgrind output, or `None` with no addresses."""
    counts, position, columns, call = {}, 0, 0, False
    for line in path.read_text(errors='replace').splitlines():
        if line.startswith('positions:'):
            if 'instr' not in line:
                return None
            columns = len(line.split()) - 1
        if not line or not (line[0].isdigit() or line[0] in '+-*'):
            call = call or line.startswith('calls=')
            continue
        parts = line.split()
        if parts[0][0] in '+-':
            position += int(parts[0], 0)
        elif parts[0] != '*':
            position = int(parts[0], 0)
        # The line after `calls=` gives the cost of the call, not of this instruction.
        if call:
            call = False
        elif len(parts) > columns:
            counts[position] = counts.get(position, 0) + int(parts[columns])
    return counts if columns else None


def report(out, rows, kind):
    """Prints the cost of a request of one result directory, and gives its instructions and turns."""
    events, short, short_total = load(out, kind, 3)
    _, long, long_total = load(out, kind, 9)
    (short_requests, _), (long_requests, achieved) = requests(out, 3), requests(out, 9)
    delta = long_requests - short_requests
    print(f'{out.name}: {delta} requests between the runs, achieved {achieved}/s, events {events}')
    per = [(b - a) / delta for a, b in zip(short_total, long_total)]
    print('each request: ' + ', '.join(f'{name} {value:.1f}' for name, value in zip(events, per)))
    if (out / 'cg.9.out').is_file() and (long_code := instructions(out / 'cg.9.out')):
        short_code = instructions(out / 'cg.3.out') or {}
        hot = [address for address, runs in long_code.items() if (runs - short_code.get(address, 0)) / delta >= 0.05]
        print(f'code: {len({a >> 6 for a in hot})} lines of 64 bytes, {len({a >> 12 for a in hot})} pages of 4 KiB')
    table = []
    for name, numbers in long.items():
        before = short.get(name, [0] * len(numbers))
        table.append(([(b - a) / delta for a, b in zip(before, numbers)], name))
    table.sort(key=lambda item: -item[0][0])
    for values, name in table[:rows]:
        short_name = re.sub(r'::<.*', '', name)[:86]
        print(' '.join(f'{value:9.1f}' for value in values) + '  ' + short_name)
    turns = None
    if (out / 'callers.9.txt').is_file() and kind == 'self':
        short_calls, long_calls = calls(out, 3), calls(out, 9)
        wanted = ('syscall', 'memcpy', 'clock_gettime', '::fire_timers', 'Driver>::turn', 'Local>::turn',
                  'Driver>::harvest', 'Driver>::take_requests', 'Driver>::start', 'Driver>::send', 'Driver>::recv',
                  'Driver>::forgo', 'Requests>::post', 'TaskRef as alloc::task::Wake>::wake', '__aarch64_')
        if rows:
            print('calls for each request:')
        atomics = 0.0
        for name in sorted(long_calls):
            each = (long_calls[name] - short_calls.get(name, 0)) / delta
            if name.startswith('__aarch64_'):
                atomics += each
            if name == 'syscall':
                turns = each
            if rows and any(part in name for part in wanted) and each >= 0.05:
                print(f'{each:9.2f}  ' + re.sub(r'::<.*', '', name)[:90])
        if rows:
            print(f'{atomics:9.2f}  all atomic helpers')
    return per[0], turns, {name: values[0] for values, name in table}


def fit(turns, costs):
    """The least-squares line of `costs` over `turns`: the cost with no turn, and the cost of each turn."""
    mean_turns, mean_cost = statistics.fmean(turns), statistics.fmean(costs)
    slope = sum((t - mean_turns) * (c - mean_cost) for t, c in zip(turns, costs)) / sum(
        (t - mean_turns) ** 2 for t in turns
    )
    return mean_cost - slope * mean_turns, slope


if sys.argv[1] == '--fit':
    at = float(sys.argv[2])
    points = [report(pathlib.Path(directory), 0, 'self') for directory in sys.argv[3:]]
    turns = [point[1] for point in points]
    fixed, slope = fit(turns, [point[0] for point in points])
    print(f'fit: {fixed:.1f} + {slope:.1f} for each turn; '
          f'at {at} turns, {fixed + slope * at:.1f} instructions for each request')
    names = set().union(*(point[2] for point in points))
    lines = [(*fit(turns, [point[2].get(name, 0.0) for point in points]), name) for name in names]
    print('   request      turn  function (self)')
    for fixed, slope, name in sorted(lines, key=lambda line: -line[1])[:40]:
        print(f'{fixed:10.1f}{slope:10.1f}  ' + re.sub(r'::<.*', '', name)[:90])
else:
    report(pathlib.Path(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 40,
           'inclusive' if len(sys.argv) > 3 else 'self')
