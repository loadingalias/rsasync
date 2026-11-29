"""The user-mode cost of the probe server for each request, from the two runs of
`probe/run-callgrind.sh`.

Usage: python3 -I probe/callgrind.py <result directory> [rows] [inclusive]
"""
import json
import pathlib
import re
import sys

out = pathlib.Path(sys.argv[1])
rows = int(sys.argv[2]) if len(sys.argv) > 2 else 40
kind = 'inclusive' if len(sys.argv) > 3 else 'self'


def load(window):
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


def requests(window):
    # Each connection sends at the offered rate also during the warm-up of 2 s.
    result = json.loads((out / f'client.{window}.json').read_text().strip().splitlines()[-1])
    return result['requests'], result['achieved']


events, short, short_total = load(3)
_, long, long_total = load(9)
(short_requests, _), (long_requests, achieved) = requests(3), requests(9)
delta = long_requests - short_requests
print(f'{out.name}: {delta} requests between the runs, achieved {achieved}/s, events {events}')
per = [(b - a) / delta for a, b in zip(short_total, long_total)]
print('each request: ' + ', '.join(f'{name} {value:.1f}' for name, value in zip(events, per)))
table = []
for name, numbers in long.items():
    before = short.get(name, [0] * len(numbers))
    table.append(([(b - a) / delta for a, b in zip(before, numbers)], name))
table.sort(key=lambda item: -item[0][0])
for values, name in table[:rows]:
    short_name = re.sub(r'::<.*', '', name)[:86]
    print(' '.join(f'{value:9.1f}' for value in values) + '  ' + short_name)


def calls(window):
    """The number of calls of each function: the sum of the counts of its callers."""
    counts, pending = {}, 0
    for line in (out / f'callers.{window}.txt').read_text().splitlines():
        caller = re.search(r' < .*\(([\d,]+)x\) \[', line)
        if caller:
            pending += int(caller.group(1).replace(',', ''))
            continue
        callee = re.search(r'\*\s+\S*?:(.*?) \[[^\]]*\]$', line)
        if callee:
            name = re.sub(r"'\d+$", '', callee.group(1))
            counts[name] = counts.get(name, 0) + pending
        pending = 0
    return counts


if (out / 'callers.9.txt').is_file() and kind == 'self':
    short_calls, long_calls = calls(3), calls(9)
    wanted = ('syscall', 'memcpy', 'clock_gettime', '::fire_timers', 'Driver>::turn', 'Local>::turn', 'Driver>::harvest',
              'Driver>::take_requests', 'Driver>::start', 'Driver>::send', 'Driver>::recv', 'Driver>::forgo',
              'Requests>::post', 'TaskRef as alloc::task::Wake>::wake', '__aarch64_')
    print('calls for each request:')
    atomics = 0.0
    for name in sorted(long_calls):
        each = (long_calls[name] - short_calls.get(name, 0)) / delta
        if name.startswith('__aarch64_'):
            atomics += each
        if any(part in name for part in wanted) and each >= 0.05:
            print(f'{each:9.2f}  ' + re.sub(r'::<.*', '', name)[:90])
    print(f'{atomics:9.2f}  all atomic helpers')
