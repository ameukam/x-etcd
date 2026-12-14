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

"""Replay the four mechanism contrasts from the complete arena-v1 archive."""

import argparse
import gzip
from hashlib import file_digest
import json
from pathlib import Path

from analyze_ab import require
from arena.run import BACKENDS, schedule
from arena_report import check_row, ranks
from headroom import table

# Pin call order: marginal quantiles alone cannot detect re-paired samples.
RAW_SHA256 = '0cc4ffb83284e8f11425eca4b9d2da1114a0497b396acc59b1a4f3b0e1aa11fc'
SIZES = (256, 2048, 20480, 102400)
# Intersection of complete ordinary treatments at both high widths.
WIDTHS = (256, 512)
RATES = (1000, 3250, 6500, 12000)


def renewals(e, x):
    return dict(e=ranks(e)['p50'], x=ranks(x)['p50'], margin=min(x)-max(e),
                warm_ratio=ranks(x[1:])['p50']/ranks(e[1:])['p50'])


def delivery(slots, rate, elapsed):
    arrival, lag, rpc = zip(*slots, strict=True)
    require(min(arrival) > 0, 'cannot decompose a missing or failed slot')
    # gridWorker floors scheduled offsets in ns, then rounds each duration
    # up to whole µs. Sort by completion, not dispatch or offer order. A
    # reconstructed gap >= 4001 µs exceeds 4 ms even allowing for rounding.
    ends = sorted(i*1_000_000_000//rate + a*1000 for i, a in enumerate(arrival))
    gaps = sum(ends[i] - ends[i-1] >= 4_001_000 for i in range(1, len(ends)))
    n = len(slots)
    r = ranks(rpc)
    total = sum(rpc)
    return dict(arrival=ranks(arrival)['p99'], dispatch=max(lag), rpc=r['p99'], median=r['p50'],
                lag_mean=sum(lag)/n, rpc_mean=total/n, busy=total/elapsed, gaps=gaps)


def growth(servers, leader):
    increases = {}
    base = 0
    for s in servers:
        start = s['before']['peak_rss_kib']
        end = s['after']['peak_rss_kib']
        require(end >= start > 0 and s['endpoint'] not in increases, 'invalid or duplicate high water mark')
        base += start
        increases[s['endpoint']] = end - start
    require(len(increases) == 3 and leader in increases, 'missing voter or leader')
    primary = increases.pop(leader)
    return base, primary, sum(increases.values())


def watch(txn, events):
    def slowest(values):
        return [i+1 for i in sorted(range(len(values)), key=values.__getitem__, reverse=True)[:3]]

    skew = [w-t for t, w in zip(txn, events, strict=True)]
    return dict(early=sum(d < 0 for d in skew), skew50=ranks(skew)['p50'],
                abs99=ranks(map(abs, skew))['p99'], t_slow=slowest(txn), w_slow=slowest(events))


def spacing(txn, events, slow):
    # Approximate start-to-start spacing using just the serial work we
    # observed. Validation, generation and loop overhead are unobserved.
    positions = sorted(i-1 for i in slow)
    return [sum(max(txn[i], events[i]) for i in range(a, b))
            for a, b in zip(positions, positions[1:])]


def boundary_updates(size, seeds):
    # Per-write serialized KV, revision and applied marker, before Pebble
    # overhead. Only use this uncompressed approximation for the size probe.
    require(size in SIZES and seeds in (16, 17), 'not an arena size treatment')
    record = 18 + 41 + len('/arena/size/00') + size + len('x/rev') + 8 + len('r/applied') + 8
    capacity = 256 << 10
    written = 0
    updates = []
    while written < seeds + 128:
        written += capacity // record
        if seeds <= written < seeds + 128:
            updates.append(written + 1 - seeds)
        capacity = min(capacity * 2, 16 << 20)
    return updates


def load(root):
    raw = root / 'results.jsonl.gz'
    with raw.open('rb') as f:
        require(file_digest(f, 'sha256').hexdigest() == RAW_SHA256, 'not the complete arena-v1 archive')
    hz = json.loads((root / 'environment.json').read_text())['ticks_per_second']
    sizes, wal, rss = {}, {}, {}
    with gzip.open(raw, 'rb') as f:
        for i, (line, planned) in enumerate(zip(f, schedule(), strict=True)):
            case, width, rate = (planned[k] for k in ('case', 'width', 'rate'))
            if case not in ('sizes', 'delay') and not (case == 'pressure' and width in WIDTHS and rate in RATES):
                continue
            row = json.loads(line)
            require(all(row[k] == v for k, v in planned.items()) and check_row(row, i, hz),
                    f'cell {i+1}: unexpected treatment or incomplete work')
            arm = row['backend'], row['block']
            r = row['result']
            if case == 'sizes':
                sizes[row['size'], *arm] = r['samples_us']
            if case == 'pressure':
                rss[width, rate, *arm] = growth(row['resources']['servers'], row['clients'][1]['leader'])
            if (width, rate) == (256, 6500):
                wal[case, *arm] = delivery(r['slots_us'], rate, r['elapsed_us'])
    return sizes, wal, rss


def report(sizes, wal, rss):
    e, x = BACKENDS
    labels = {e: 'E', x: 'X'}
    leases, calls, positions = [], [], []
    for size in SIZES:
        for block in (1, 2):
            label = f'{size} B{block}'
            a = renewals(sizes[size, e, block]['lease'], sizes[size, x, block]['lease'])
            leases.append([label, a['e'], a['x'], a['margin'], f"{a['warm_ratio']:.2f}"])
            for backend in BACKENDS:
                sample = sizes[size, backend, block]
                t = ranks(sample['txn'])
                w = watch(sample['txn'], sample['watch'])
                arm = f'{label} {labels[backend]}'
                calls.append([arm, t['p50'], t['p95'], t['p99'], ranks(sample['watch'])['p99'],
                              w['early'], w['skew50'], w['abs99']])
                if size >= 20480:
                    predicted = boundary_updates(size, 16)
                    both = set(w['t_slow']) & set(w['w_slow'])
                    spans = spacing(sample['txn'], sample['watch'], w['t_slow'][:len(predicted)])
                    columns = (w['t_slow'], w['w_slow'], predicted, boundary_updates(size, 17))
                    positions.append([arm, *[', '.join(map(str, col)) for col in columns],
                                      len(both.intersection(predicted)), ', '.join(map(str, spans))])
    print('### Native renewal (µs except ratio)\n')
    print(table(['Prior bytes, block', 'E p50', 'X p50', 'min X − max E', 'p50 X/E after first'], leases))

    stages, changes = [], []
    for block in (1, 2):
        for case in ('pressure', 'delay'):
            for backend in BACKENDS:
                m = wal[case, backend, block]
                stages.append([f'{case} B{block} {labels[backend]}', m['arrival'], m['dispatch'], m['median'], m['rpc'],
                               f"{m['lag_mean']:.1f}", f"{m['rpc_mean']:.1f}", f"{m['busy']:.1f}", m['gaps']])
        for key in ('arrival', 'rpc'):
            normal, delayed = [[wal[case, b, block][key] for b in BACKENDS] for case in ('pressure', 'delay')]
            de, dx = (d-n for n, d in zip(normal, delayed, strict=True))
            changes.append([f'{key} B{block}', normal[1]-normal[0], delayed[1]-delayed[0], de, dx, dx-de])
    print('\n### CAS at 256 writers and 6,500/s (µs except occupancy and gap count)\n')
    print(table(['Cell', 'A99', 'max D', 'R50', 'R99', 'mean D', 'mean R', 'In RPC', 'Gaps >4 ms'], stages))
    print('\n' + table(['p99', 'Normal X−E', 'Delayed X−E', 'Δ E', 'Δ X', 'Δ X−Δ E'], changes))

    costs = []
    for width in WIDTHS:
        for rate in RATES:
            for block in (1, 2):
                a, b = (rss[width, rate, k, block] for k in BACKENDS)
                gaps = [j-i for i, j in zip(a, b, strict=True)]
                values = [sum(a[1:]), sum(b[1:]), *gaps, sum(gaps)]
                costs.append([f'{width} @ {rate} B{block}', *[f'{v/1024:.2f}' for v in values]])
    print('\n### High water marks (MiB)\n')
    print(table(['Writers @ rate', 'E rise', 'X rise', 'Base X−E', 'Leader rise X−E', 'Followers rise X−E',
                 'Final X−E'], costs))
    print('\n### Same-update Txn and Watch receipts (µs except count)\n')
    print(table(['Bytes, block, build', 'T50', 'T95', 'T99', 'W99', 'W < T', 'Median W−T', 'Abs skew p99'], calls))
    print('\n### Slowest updates and Pebble boundary candidates (one-based)\n')
    print(table(['Bytes, block, build', 'Txn top 3', 'Watch top 3', '16 seeds', '17 seeds', 'Hits (16)',
                 'Spans µs'], positions))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    report(*load(parser.parse_args().capture))
