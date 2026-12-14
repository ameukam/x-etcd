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

"""Reconstruct all headroom treatments, including incomplete service."""

import argparse
import json
import math
from pathlib import Path

from analyze_ab import require
from pressure import DATASET, keeps_up

RATE = 6500
PLAN = ('scheduler-32', 'scheduler-256', 'memory-256', 'memory-32', 'normal-32', 'normal-256',
        'probe-256', 'probe-32', 'delay-32', 'delay-256', 'long-256')
LEADER = 'etcd_server_is_leader'
CHANGES = 'etcd_server_leader_changes_seen_total'
FAILED = 'etcd_server_proposals_failed_total'
SAVE = 'etcd_disk_wal_fsync_duration_seconds_'
BASE = {LEADER, CHANGES, FAILED, SAVE + 'count', SAVE + 'sum'}
EXTRA = {'headroom_' + field for field in ('sync_calls', 'sync_ns', 'delay_ns', 'proposals', 'requests',
                                          'applies', 'operations', 'apply_ns', 'writer_ns', 'stage_ns', 'publish_ns')}


def deltas(before, after, leader, stage):
    fields = BASE if stage == 'normal' else BASE | EXTRA
    for sample in (before, after):
        require(sample.keys() == fields and all(math.isfinite(x) and x >= 0 for x in sample.values()),
                'missing or invalid counter')
        require(sample[LEADER] == leader, 'inconsistent elected leader')
    diff = {k: after[k] - before[k] for k in fields}
    require(min(diff.values()) >= 0 and not diff[CHANGES], 'counter reset or leadership change')
    if stage != 'normal':
        calls = diff['headroom_sync_calls']
        delay = diff['headroom_delay_ns']
        # A follower scrape can straddle one sync in progress at either boundary.
        require(calls > 0 and (delay >= (calls - 1) * 4_000_000 and delay > 0 if stage == 'delay' else delay == 0),
                'WAL intervention not confirmed')
    return diff


def leader_row(cell, writes):
    eps = cell['endpoints']
    require(len(eps) == len(set(eps)) == len(cell['before']) == len(cell['after']) == 3
            and cell['leader'] != cell['follower'] and cell['follower'] in eps and cell['leader'] in eps,
            'missing member or incorrect leader')
    changes = [deltas(a, b, ep == cell['leader'], cell['stage'])
               for ep, a, b in zip(eps, cell['before'], cell['after'], strict=True)]
    d = changes[eps.index(cell['leader'])]
    count, elapsed = d[SAVE + 'count'], d[SAVE + 'sum']
    require(count > 0 and elapsed > 0, 'missing synchronous persistence')
    row = [cell['label'], count, f'{1000*elapsed/count:.3f}', f"{100*elapsed/writes['sec']:.1f}", d[FAILED]]
    if cell['stage'] == 'normal':
        return row + ['—'] * 7
    p = {k.removeprefix('headroom_'): d[k] for k in EXTRA}
    require(p['sync_calls'] == count and p['proposals'] > 0 and p['applies'] > 0
            and p['requests'] >= p['proposals'] and p['operations'] >= p['applies'], 'invalid leader batches')
    if not writes['errors']:
        require(p['requests'] == p['operations'] == writes['ops'], 'leader counts disagree with drained RPCs')
    require(p['sync_ns'] + p['delay_ns'] <= elapsed * 1e9 + 1 and
            p['writer_ns'] + p['stage_ns'] + p['publish_ns'] <= p['apply_ns'], 'nested clocks disagree')
    return row + [f"{p['sync_ns']/count/1e6:.3f}", f"{p['delay_ns']/count/1e6:.3f}",
                  f"{p['requests']/p['proposals']:.2f}", f"{p['operations']/p['applies']:.2f}",
                  f"{p['apply_ns']/p['applies']/1e3:.2f}", f"{p['writer_ns']/p['applies']/1e3:.2f}",
                  '/'.join(f"{p[key]/p['applies']/1e3:.2f}" for key in ('stage_ns', 'publish_ns'))]


def rpc(cell, writers):
    stage = cell['stage']
    window = 30 if stage == 'long' else 10
    require(cell['config'] == dict(profile='headroom-v1', dataset_sha256=DATASET, gomaxprocs=4, initial_keys=0,
                                   lease_keys=1024, lease_value_bytes=256, list_keys=128, pod_value_bytes=2048,
                                   percentile='nearest_rank', sample_order='ascending', seed_batch=64, seeded_keys=1152,
                                   w5_list_workers=2, w5_window_sec=window, w5_write_rate=RATE,
                                   w5_write_workers=writers, write_connections=8), 'wrong RPC treatment')
    w, r = cell['workloads']
    require((w['ops_unit'], w['latency']) == ('completed_cas', 'scheduled_arrival_to_response')
            and (r['ops_unit'], r['latency']) == ('completed_list', 'request_to_response'), 'latency origins')
    passed = keeps_up(w, r, RATE, window)
    require(cell['valid'] is (w['ops'] == w['offered'] and r['ops'] > 0 and not r['errors']), 'incorrect validity')
    row = [cell['label'], w['offered'], w['overload'], w['ops'], r['ops'], f"{w['errors']}/{r['errors']}",
           f"{w['sec']:.3f}", f"{w['ops_sec']:.2f}", *[f"{v['p99_ms']:.3f}" if v['ops'] else '—' for v in (w, r)],
           'yes' if passed else 'no']
    return row, w


def table(header, rows):
    def line(cells):
        require(len(cells) == len(header), 'incomplete output')
        return '| ' + ' | '.join(map(str, cells)) + ' |'
    return '\n'.join([line(header), '|---|' + '---:|' * (len(header)-1), *map(line, rows)])


def analyze(root):
    def lines(name):
        return (root / name).read_text().splitlines()

    require(lines('plan.txt') == ['headroom-v1', *[s.replace('-', ' ') for s in PLAN]]
            and tuple(line.split()[1] for line in lines('order.txt')) == PLAN, 'incorrect acquisition order')
    require({p.stem for p in root.glob('*.json')} == set(PLAN) and lines('status.txt')[-1].startswith('exit=0 '),
            'incomplete acquisition')
    env = lines('environment.txt')
    require('HEADROOM=1 offered=6500' in env and 'GOMAXPROCS=4 GOMEMLIMIT=default' in env, 'environment')
    scheduling, results, metrics, contrasts = [], [], [], []
    observed = {}
    for label in PLAN:
        stage, width = label.split('-')
        cell = json.loads((root / (label + '.json')).read_text())
        require((cell['label'], cell['stage']) == (label, stage), 'wrong cell')
        if stage == 'scheduler':
            require(cell['writers'] == int(width) and cell['dispatched'] + cell['missed'] == cell['offered'] == 65000
                    and min(cell['dispatched'], cell['missed']) >= 0 and 'workloads' not in cell, 'scheduler accounting')
            scheduling.append([width, cell['offered'], cell['dispatched'], cell['missed'],
                               f"{cell['max_start_lag_ms']:.3f}", 'yes' if not cell['missed'] else 'no'])
            continue
        row, w = rpc(cell, int(width))
        results.append(row)
        observed[label] = w['ops_sec'], w['overload']
        if stage == 'memory':
            require(cell['endpoints'] == [cell['leader']], 'not a single memory server')
        else:
            metrics.append(leader_row(cell, w))
    for stage in ('memory', 'normal', 'probe', 'delay'):
        low, high = (observed[stage + '-' + n] for n in ('32', '256'))
        contrasts.append([stage, high[1] - low[1], f'{high[0]-low[0]:+.2f}'])
    shifts = []
    for width in ('32', '256'):
        normal, probe, delay = (observed[s + '-' + width][0] for s in ('normal', 'probe', 'delay'))
        observer = probe / normal - 1 if normal else None
        response = delay / probe - 1 if probe else None
        shifts.append([width, f'{observer:+.2%}' if normal else '—',
                       ('yes' if abs(observer) > 0.1 else 'no') if normal else '—',
                       f'{response:+.2%}' if probe else '—', 'yes' if probe and delay <= 0.9*probe else 'no'])
    return '\n\n'.join((table(['Writers', 'Slots', 'Dispatched', 'Missed', 'Max start lag (ms)', 'All dispatched'], scheduling),
        table(['RPC cell', 'Slots', 'Missed', 'CAS', 'LIST', 'Errors CAS/LIST', 'Elapsed (s)', 'CAS/s',
               'CAS p99 (ms)', 'LIST p99 (ms)', 'Pass'], results),
        table(['Leader', 'Saves', 'Save ms', 'Save %', 'Failed proposals', 'Sync ms', 'Delay ms', 'Req/prop',
               'Ops/apply', 'Apply µs', 'Writer µs', 'Index µs stage/publish'], metrics),
        table(['256 minus 32', 'Δ misses', 'Δ CAS/s'], contrasts),
        table(['Writers', 'Probe vs normal', 'Material', 'Delay vs probe', 'Drop ≥10%'], shifts)))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    print(analyze(parser.parse_args().capture))
