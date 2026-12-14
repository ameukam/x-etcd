# Copyright The Kubernetes Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Cross-check two complete, sequential LIST sessions without running servers."""

import argparse
from datetime import datetime
import json
from math import sqrt
from pathlib import Path
import re
from statistics import median
import subprocess
import sys

from analyze_ab import PILOT_ETCD, require


def values(path):
    workload, = json.loads(path.read_text())['workloads']
    ordered = sorted(workload['samples_ms'])
    require(len(ordered) == 1000, f'{path.name}: incomplete sample')
    return {'p99_ms': ordered[989], 'p95_ms': ordered[949], 'p50_ms': ordered[499],
            'ops_sec': len(ordered) / workload['sec']}


def session(root, number):
    # Private and redacted build records differ only in paths and the omission
    # of non-VCS lines. The launch plan and client responses are verbatim.
    builds = (root / 'build-info.txt').read_text()
    revisions = re.findall(r'\bvcs.revision=([0-9a-f]{40})$', builds, re.M)
    require(len(revisions) == 2 and revisions[0] == revisions[1] and
            re.findall(r'\bvcs.modified=(\w+)$', builds, re.M) == ['false', 'false'],
            'expected a clean matching server and client')
    hashes = [line.split('  ', 1) for line in (root / 'binaries.sha256').read_text().splitlines()]
    require([Path(path).name for _, path in hashes] == ['etcd', 'x-etcd', 'x-etcd-ab'] and
            hashes[0][0] == PILOT_ETCD and all(re.fullmatch('[a-f0-9]{64}', h) for h, _ in hashes),
            'incorrect binary manifest')
    status = (root / 'status.txt').read_text().splitlines()
    require(len(status) == 2 and status[0].startswith('started=') and status[1].startswith('exit=0 finished='),
            f'session {number}: incomplete or failed')
    begin, end = [datetime.fromisoformat(s.rsplit('=', 1)[1]) for s in status]
    order = [line.split() for line in (root / 'order.txt').read_text().splitlines()]
    times = [begin, *(datetime.fromisoformat(t) for t, _ in order), end]
    require(times == sorted(times) and begin < end, 'invalid session chronology')
    names = [f'{name}-n{i}' for _, name in order for i in (1, 2, 3)]
    telemetry = (root / 'telemetry.txt').read_text().splitlines()
    require([row.split()[0] for row in telemetry] == names, 'missing or misordered member telemetry')
    for row in telemetry:
        fields = dict(item.split('=') for item in row.split()[1:])
        require(fields['leader'] in ('0', '1') and int(fields['changes']) >= 0 and
                int(fields['rss_kib']) > 0 and int(fields['disk_kib']) > 0, 'invalid member telemetry')

    actual = subprocess.check_output([sys.executable, '-B', str(Path(__file__).with_name('analyze_ab.py')), str(root)])
    require(actual == (root / 'summary.txt').read_bytes(), 'session summary differs from replay')
    rows = [json.loads(line.removeprefix('REPEAT ')) for line in actual.decode().splitlines()]
    require(len(rows) == 2, 'expected two complete blocks')
    for block, row in enumerate(rows):
        first = ['etcd', 'xetcd'] if block == 0 else ['xetcd', 'etcd']
        cpu = 4 if number == block + 1 else 1
        require((row['session'], row['server_procs'], row['first']) == (number, cpu, first),
                f'session {number}: incorrect crossover')
        for offset in range(2):
            r = 2 * block + offset + 1
            upstream, candidate = [values(root / f'{name}-r{r}.json') for name in ('etcd', 'xetcd')]
            for metric, value in upstream.items():
                require(candidate[metric] / value == row['ratios'][metric][offset],
                        f'session {number} round {r}: {metric} differs from raw data')
        for metric, ratios in row['ratios'].items():
            require(sqrt(ratios[0] * ratios[1]) == row['blocks'][metric], 'incorrect block ratio')
    return (revisions[0], [h for h, _ in hashes]), begin, end, rows


def compare(base):
    build1, _, end, a = session(base / 'list-repeat-v1-s1', 1)
    build2, begin, _, b = session(base / 'list-repeat-v1-s2', 2)
    require(build1 == build2 and end <= begin, 'different builds or overlapping sessions')
    lines = [f'Protocol source: `{build1[0]}`.', '',
             '| Server procs | Metric | Session 1 | Session 2 | E first | X first | Pair range | Direction |',
             '|---:|---|---:|---:|---:|---:|---|---|']
    for cpu, runs in [(4, (a[0], b[1])), (1, (a[1], b[0]))]:
        for metric in ('p99_ms', 'p95_ms', 'p50_ms', 'ops_sec'):
            pairs = [dict(zip(row['first'], row['ratios'][metric], strict=True)) for row in runs]
            all_ratios = [r for pair in pairs for r in pair.values()]
            numbers = [r['blocks'][metric] for r in runs]
            numbers.extend(median(pair[key] for pair in pairs) for key in ('etcd', 'xetcd'))
            direction = 'lower' if max(numbers) < 1 else 'higher' if min(numbers) > 1 else 'inconclusive'
            cells = [str(cpu), metric, *(f'{x:.6f}' for x in numbers),
                     f'{min(all_ratios):.6f}–{max(all_ratios):.6f}', direction]
            lines.append('| ' + ' | '.join(cells) + ' |')
    changes = [r['blocks']['p99_ms'] / s['blocks']['p99_ms'] for r, s in [(a[1], a[0]), (b[0], b[1])]]
    lines.extend(['', f'P99 ratio at 1 divided by the ratio at 4: `{changes[0]:.6f}` and `{changes[1]:.6f}`.'])
    return '\n'.join(lines)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('base', type=Path)
    args = parser.parse_args()
    try:
        print(compare(args.base))
    except (OSError, ValueError, KeyError, TypeError, ArithmeticError, subprocess.CalledProcessError) as error:
        parser.error(f'rejected crossover: {error}')
