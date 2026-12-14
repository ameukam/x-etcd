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

"""Reconstruct the registered renewal sweep without dropping overloaded cells."""

import argparse
import json
import math
from pathlib import Path

from analyze_ab import BACKENDS, PILOT_ETCD, require

RATES = (1000, 3250, 6500, 9000)
DATASET = 'eaadce98138be6cd8384f17b43a4aee5e4825276f95f558ab21df0a74ec7fef7'


def check_samples(w, window):
    n = w['ops']
    require(all(type(w[k]) is int and w[k] >= 0 for k in ('ops', 'errors', 'attempts', 'overload'))
            and w['attempts'] == n + w['errors'], 'unaccounted attempt')
    require(w['window_sec'] == window and math.isfinite(w['sec']) and w['sec'] >= window
            and math.isclose(w['ops_sec'], n / w['sec'], rel_tol=1e-12), 'incorrect drain or rate')
    samples = w.get('samples_ms', [])
    require(len(samples) == n and all(math.isfinite(x) and x > 0 and (not i or samples[i-1] <= x)
                                      for i, x in enumerate(samples)), 'missing or unordered samples')
    for p in (50, 95, 99):
        rank = samples[(n * p - 1) // 100] if n else 0
        require(rank == w[f'p{p}_ms'], f'inconsistent p{p}')


def keeps_up(w, reads, rate, window=10):
    check_samples(w, window)
    check_samples(reads, window)
    require(w['sec'] == reads['sec'] and reads['overload'] == 0, 'incorrect shared window')
    require(w['attempts'] + w['overload'] == w['offered'] == window * rate, 'lost arrival slots')
    return (w['ops'] == w['offered'] and reads['ops'] > 0 and not reads['errors']
            and w['ops_sec'] >= 0.99 * rate)


def check_cell(cell, label, rate, members):
    require(cell['label'] == label and cell['config'] == dict(
        profile='lease-pressure-v1', dataset_sha256=DATASET, gomaxprocs=4, initial_keys=0,
        lease_keys=1024, lease_value_bytes=256, list_keys=128, pod_value_bytes=2048,
        percentile='nearest_rank', sample_order='ascending', seed_batch=64, seeded_keys=1152,
        w5_list_workers=2, w5_window_sec=10, w5_write_rate=rate, w5_write_workers=32,
        write_connections=8), f'{label}: unexpected experiment')
    endpoints = cell['endpoints']
    require(len(endpoints) == len(set(endpoints)) == 3 and cell['leader'] != cell['follower']
            and cell['follower'] in endpoints and cell['leader'] in endpoints, f'{label}: endpoints')
    for i, endpoint in enumerate(endpoints):
        name, *fields = members[i].split()
        m = dict(pair.split('=') for pair in fields)
        require(name == f'{label}-n{i+1}' and m['changes'] == '1'
                and int(m['leader']) == (endpoint == cell['leader'])
                and all(0 < float(m[k]) < math.inf for k in ('disk_kib', 'rss_kib', 'fsync_count', 'fsync_avg_ms')),
                f'{name}: inconsistent leadership or telemetry')
    w, reads = cell['workloads']
    require((w['ops_unit'], w['latency']) == ('completed_cas', 'scheduled_arrival_to_response')
            and (reads['ops_unit'], reads['latency']) == ('completed_list', 'request_to_response'),
            f'{label}: latency origins')
    passed = keeps_up(w, reads, rate)
    require(cell['valid'] is (w['ops'] == w['offered'] and reads['ops'] > 0 and not reads['errors']),
            f'{label}: completeness flag')
    return passed


def analyze(root):
    def lines(name):
        return (root / name).read_text().splitlines()

    order = [(b, i, rate) for i, rate in enumerate(RATES, 1) for b in (BACKENDS if i % 2 else BACKENDS[::-1])]
    labels = [f'{b}-r{i}' for b, i, _ in order]
    require(lines('plan.txt') == ['lease-pressure-v1 1000 3250 6500 9000', *[f'{b} {i}' for b, i, _ in order]]
            and [line.split()[1] for line in lines('order.txt')] == labels, 'plan or acquisition order')
    require({p.stem for p in root.glob('*-r*.json')} == set(labels), 'incomplete or additional cells')
    env = lines('environment.txt')
    require('PRESSURE=1 ROUNDS=4 rates=1000 3250 6500 9000' in env and 'GOMAXPROCS=4 GOMEMLIMIT=default' in env
            and f'etcd_sha256={PILOT_ETCD}' in env, 'environment or comparator')
    members = lines('telemetry.txt')
    require(len(members) == 24 and lines('status.txt')[-1].startswith('exit=0 '), 'partial acquisition')
    outcomes = {b: {} for b in BACKENDS}
    report = ['| Cell | Offered/s | Scheduled | Missed | CAS OK | CAS/s | LIST OK | Errors CAS/LIST | Drain incl. (s) | CAS p99 (ms) | LIST p99 (ms) | Keeps up |',
              '|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|']
    for j, (b, i, rate) in enumerate(order):
        label = labels[j]
        cell = json.loads((root / f'{label}.json').read_text())
        passed = check_cell(cell, label, rate, members[3*j:3*j+3])
        outcomes[b][rate] = passed
        w, r = cell['workloads']
        row = [label, rate, w['offered'], w['overload'], w['ops'], f"{w['ops_sec']:.2f}", r['ops'],
               f"{w['errors']}/{r['errors']}", f"{w['sec']:.4f}",
               *[f"{v['p99_ms']:.3f}" if v['ops'] else '—' for v in (w, r)], 'yes' if passed else 'no']
        report.append('| ' + ' | '.join(map(str, row)) + ' |')
    for b, cells in outcomes.items():
        highest = max((rate for rate, ok in cells.items() if ok), default='none')
        first = min((rate for rate, ok in cells.items() if not ok), default='none')
        report.append(f'\n{b}: highest tested pass: {highest}; first tested failure: {first}/s.' if first != 'none'
                      else f'\n{b}: highest tested pass: {highest}/s; no tested failure.')
    return '\n'.join(report)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    print(analyze(parser.parse_args().capture))
