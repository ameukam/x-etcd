#!/usr/bin/env python3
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

"""Check research tables and optionally run their local TLC and Go probes."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
from statistics import median
import subprocess
import sys

import recovery

ROOT = Path(__file__).resolve().parents[1]
WORKLOADS = {'W1', 'W2', 'W3a', 'W3b', 'W4', 'W5a', 'W5b', 'W6a', 'W6b'}
INVARIANTS = {f'I{i}' for i in range(1, 9)}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def rows(path):
    source = re.sub(r'^```[^\n]*\n.*?^```\s*$', '', path.read_text(), flags=re.M | re.S)
    for link in re.findall(r'\]\(([^ )]+)\)', source):
        if link.startswith(('https://', 'http://')):
            continue
        target = (path.parent / link.split('#')[0]).resolve()
        require(target.is_relative_to(ROOT) and target.exists(), f'{path.name}: broken link {link}')
    return [[c.strip() for c in line[1:-1].split('|')]
            for line in source.splitlines() if line.startswith('|') and line.endswith('|')]


def interval(number):
    """Possible unrounded values, e.g. 85k stands for 84,500 to 85,500."""
    match = re.fullmatch(r'([0-9]+(?:\.[0-9]+)?)([kM]?)', number.replace(',', ''))
    require(match, f'invalid number: {number}')
    text, unit = match.groups()
    scale = {'': 1, 'k': 1000, 'M': 1000000}[unit]
    value = float(text)
    require(value > 0, f'nonpositive measurement: {text}')
    half = 0.5 * 10 ** -len(text.partition('.')[2])
    return (value - half) * scale, (value + half) * scale


def overlaps(a, b):
    return max(a[0], b[0]) <= min(a[1], b[1])


def rate(cell, count):
    match = re.fullmatch(r'`([\d.,]+)/s`(?: \(`\[(.*?)\]`\))?', cell)
    require(match, f'malformed throughput: {cell}')
    reported = interval(match[1])
    runs = [interval(n.strip()) for n in match[2].split(',')] if match[2] else []
    require(len(runs) == count, f'unexpected sample count: {cell}')
    if runs:
        bounds = tuple(median(values) for values in zip(*runs))
        require(overlaps(reported, bounds), f'median inconsistent with displayed rounds: {cell}')
    return reported


def p99(cell):
    match = re.fullmatch(r'`([\d.]+) / ([\d.]+) ms`', cell)
    require(match, f'malformed quantiles: {cell}')
    require(interval(match[1])[0] <= interval(match[2])[1], f'p50 exceeds p99: {cell}')
    return interval(match[2])


def check_ratio(numerator, denominator, displayed, label):
    possible = numerator[0] / denominator[1], numerator[1] / denominator[0]
    require(overlaps(possible, interval(displayed)), f'{label}: incompatible ratio {displayed}')


def check_tables(journal):
    tables = []
    for row in journal:
        if row[0].startswith('Workload ('):
            tables.append(set())
        elif re.match(r'^W\d', row[0]):
            name = row[0].split()[0]
            require(tables and len(row) == 6 and name not in tables[-1], f'duplicate or malformed {name}')
            tables[-1].add(name)
            count = 3 if len(tables) <= 3 else 0
            ratios = re.findall(r'`([\d.]+)×`', row[5])
            require(len(ratios) == (3 if count else 2), f'{name}: missing ratio')
            label = f'table {len(tables)}, {name}'
            check_ratio(rate(row[3], count), rate(row[1], count), ratios[0], label + ' throughput')
            check_ratio(p99(row[2]), p99(row[4]), ratios[-1], label + ' p99')
    require(tables == [WORKLOADS] * 4, 'expected all nine workloads in each of four historical tables')


def check_list_pilot():
    capture = ROOT / 'benchmarking/data/list-pilot-v1'
    manifest = (capture / 'sha256').read_bytes()
    # Freeze this observation set. A different experiment needs a new profile,
    # not a replacement of individual rounds or changes to the original data.
    require(sha256(manifest).hexdigest() == '387e3666faab76f02778abd6b904eb0d4677877a96cd187259e42271dee6a891',
            'isolated LIST pilot manifest changed')
    for line in manifest.decode().splitlines():
        digest, name = line.split('  ')
        require(sha256((capture / name).read_bytes()).hexdigest() == digest,
                f'isolated LIST pilot checksum mismatch: {name}')
    replay = subprocess.check_output([sys.executable, '-B', str(ROOT / 'benchmarking/analyze_ab.py'), str(capture)])
    require(replay == (capture / 'summary.txt').read_bytes(), 'isolated LIST summary differs from replay')
    article = (ROOT / 'docs/research.md').read_text()
    for metric in ('p99_ms', 'ops_sec'):
        match = re.search(rf'^W4 +{metric} paired_median=([0-9.]+) ', replay.decode(), re.M)
        require(match and f'`{metric}` paired median `{match[1]}`' in article,
                f'isolated LIST {metric} differs from reported result')
    print('Replayed all four isolated LIST pairs and checked the reported medians.', flush=True)


def required_tests():
    recovery.check_profiles()
    check_list_pilot()
    for page in ('README.md', 'CONTRIBUTING.md', 'docs/architecture.md', 'docs/model/README.md'):
        rows(ROOT / page)
    journal = rows(ROOT / 'docs/journal.md')
    claims = [row[0].strip('*') for row in journal if row[0].startswith('**I')]
    require(len(claims) == 8 and set(claims) == INVARIANTS, 'expected unique journal claims I1–I8')
    check_tables(journal)
    covered, tests = set(), set()
    for row in rows(ROOT / 'docs/research.md'):
        if not re.fullmatch('[ICM][0-9]+', row[0]):
            continue
        require(len(row) == 4 and row[3] and row[0] not in covered, f'incomplete or duplicate {row[0]}')
        covered.add(row[0])
        require(row[1] in {'mvcc', 'server', 'internal/api/etcdserverpb', 'cmd/x-etcd-ab'}, f'unknown package: {row[1]}')
        for name in row[2].split(', '):
            require(re.fullmatch(r'`Test\w+`', name), f'{row[0]}: invalid probe {name}')
            tests.add((row[1], name.strip('`')))
    require(covered == INVARIANTS | {'C1', 'C2', 'C3', 'C4', 'M4', 'M5', 'M6'},
            'incomplete research evidence matrix')
    print(f'Checked I1–I8, 36 historical rows and {len(tests)} required test names.', flush=True)
    return tests


def run_tests(tests, output):
    names = '|'.join(sorted({name for _, name in tests}))
    packages = sorted({'./' + package for package, _ in tests})
    command = ['go', 'test', '-race', '-json', '-count=1', '-mod=readonly', '-run', f'^({names})$', *packages]
    print(' '.join(command), flush=True)
    with output.open('x') as stream:
        subprocess.run(command, cwd=ROOT, stdout=stream, check=True)
    passed = set()
    with output.open() as stream:
        for line in stream:
            event = json.loads(line)
            if event['Action'] == 'pass' and 'Test' in event:
                passed.add((event['Package'].removeprefix('github.com/ameukam/x-etcd/'), event['Test']))
    require(not tests - passed, f'missing or skipped tests: {sorted(tests - passed)}')
    print(f'All {len(tests)} required local tests passed under -race.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', type=Path, metavar='NEW_JSONL_FILE', help='execute the evidence matrix')
    args = parser.parse_args()
    try:
        probes = required_tests()
        if args.run:
            recovery.replay(args.run.parent)
            run_tests(probes, args.run)
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        sys.exit(f'Research validation failed: {error}')
