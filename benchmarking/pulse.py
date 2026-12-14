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

"""Replay mirrored CAS pulses. Preserve misses and errors in their scheduled bins."""

import argparse
import csv
import json
from itertools import groupby
from pathlib import Path
import sys

from analyze_ab import require
from headroom import leader_row, table
from pressure import DATASET

PLAN = [f'{cell}-r{i}' for i, block in enumerate(('ABDC', 'CDBA'), 1) for cell in block]
RATES = [500] * 2 + [6500] * 20 + [500] * 5


def stats(slots):
    good = sorted(v for v in slots if v > 0)
    n = len(good)
    return (n, slots.count(0), slots.count(-1), good[n - 1 - n // 100] if n else None, good[-1] if n else None)


def bins(slots, rates, elapsed):
    require(isinstance(slots, list) and len(slots) == sum(rates), 'incomplete schedule')
    offset = 0
    for sec, rate in enumerate(rates):
        samples = slots[offset:offset + rate]
        for i, value in enumerate(samples):
            require(type(value) is int and -1 <= value <= elapsed - sec * 1_000_000 - (i * 1_000_000 // rate),
                    'invalid outcome or response beyond drain')
        yield stats(samples)
        offset += rate


def recovery(seconds):
    clean = [not (w[1] or w[2] or r[1] or r[2]) for w, r in seconds]
    return next((t for t, (a, b) in enumerate(zip(clean, clean[1:])) if a and b), 'not observed')


def stalls(seconds):
    misses = [w[1] for w, _ in seconds]
    worst = max(misses)
    if not worst:
        return '—', '—', 0
    longest = max(sum(1 for _ in run) for active, run in groupby(misses, bool) if active)
    return next(i for i, n in enumerate(misses) if n), f'{misses.index(worst)} ({worst})', longest


def ms(us):
    return '—' if us is None else f'{us / 1000:.3f}'


def cell_report(cell, label):
    require(cell['label'] == label and cell['audited_keys'] == 1024, 'wrong cell or missing final audit')
    writers = 32 if label[0] in 'AC' else 256
    rate = 0 if label[0] in 'AB' else 10
    require(cell['config'] == dict(profile='pulse-v1', dataset_sha256=DATASET, gomaxprocs=4, initial_keys=0,
                                   lease_keys=1024, lease_value_bytes=256, list_keys=128, pod_value_bytes=2048,
                                   seed_batch=64, seeded_keys=1152, writers=writers, list_rate=rate,
                                   write_connections=8), 'incorrect pulse treatment')
    elapsed = cell['elapsed_us']
    require(type(elapsed) is int and elapsed >= 27_000_000, 'missing scheduled time')
    # Normal server metrics, without the headroom timing overlay.
    persistence = leader_row(dict(cell, stage='normal'), {'sec': elapsed / 1e6})
    w, r = cell['writes_us'], cell['lists_us']
    seconds = list(zip(bins(w, RATES, elapsed), bins(r, [rate]*27, elapsed), strict=True))
    cas, reads = stats(w[1000:131000]), stats(r[2*rate:22*rate])
    peak = [label, writers, rate, *cas[:3], *reads[:3], *map(ms, cas[3:]), *map(ms, reads[3:]),
            'yes' if cas[0] == 130000 and reads[0] == 20*rate else 'no']
    edges = [label, *stalls(seconds[2:22]), sum(w[1] for w, _ in seconds[:2]), sum(w[1] for w, _ in seconds[22:]),
             recovery(seconds[22:]), r.count(0), w.count(-1), r.count(-1), ms(elapsed - 27_000_000), persistence[4]]
    return peak, edges, seconds


def analyze(root, timeline=None):
    def lines(name):
        return (root / name).read_text().splitlines()

    require(lines('plan.txt') == ['pulse-v1', *(n.replace('-r', ' ') for n in PLAN)] and
            [s.split()[1] for s in lines('order.txt')] == PLAN, 'incorrect acquisition order')
    require({p.stem for p in root.glob('*.json')} == set(PLAN) and lines('status.txt')[-1].startswith('exit=0 '),
            'incomplete pulse acquisition')
    env = lines('environment.txt')
    require(env[:2] == ['PULSE=1 offered=500/6500/500', 'GOMAXPROCS=4 GOMEMLIMIT=default'], 'wrong environment')
    peaks, edges, contrasts, missed = [], [], [], {}
    if timeline:
        timeline.writerow(['label', 'second', 'phase', *(f'{p}_{s}' for p in ('cas', 'list')
                            for s in ('success', 'missed', 'errors', 'p99_us', 'max_us'))])
    for label in PLAN:
        cell = json.loads((root / (label + '.json')).read_text())
        peak, edge, seconds = cell_report(cell, label)
        peaks.append(peak)
        edges.append(edge)
        missed[label] = peak[4]
        if timeline:
            for i, (w, r) in enumerate(seconds):
                timeline.writerow([label, i, 'low' if i < 2 else 'high' if i < 22 else 'recovery', *w, *r])
    for block in (1, 2):
        a, b, c, d = (missed[f'{k}-r{block}'] for k in 'ABCD')
        contrasts.append([block, b-a, d-c, c-a, d-b])
    direction = 'yes' if all(b < 0 and d < 0 for _, b, d, _, _ in contrasts) else 'no'
    return '\n\n'.join((table(['Cell', 'Writers', 'LIST/s', 'CAS OK', 'Miss', 'Err', 'LIST OK', 'Miss', 'Err',
                       'CAS p99', 'Max', 'LIST p99', 'Max', 'Lossless'], peaks),
                       table(['Cell', 'First', 'Worst (misses)', 'Run', 'Low miss', 'Down miss', 'Recovery',
                              'LIST miss', 'CAS err', 'LIST err', 'Drain ms', 'Failed proposals'], edges),
                       table(['Block', 'B−A', 'D−C', 'C−A', 'D−B'], contrasts),
                       f'Strictly fewer CAS misses at 256 writers in all four comparisons: **{direction}**.'))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    parser.add_argument('--seconds', action='store_true', help='emit the per-second CSV instead of summary tables')
    args = parser.parse_args()
    summary = analyze(args.capture, csv.writer(sys.stdout, lineterminator='\n') if args.seconds else None)
    if not args.seconds:
        print(summary)
