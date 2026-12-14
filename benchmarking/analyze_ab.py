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

"""Recompute the counterbalanced loopback summary from a private run directory."""

import argparse
import json
import math
import re
from pathlib import Path
from statistics import median

BACKENDS = ('etcd', 'xetcd')
STUDY_ROUNDS = 12
STUDY_ETCD_FIRST = (1, 4, 5, 8, 9, 12)
STUDY_DATASET = 'a9c8379b95f8df60914020688d9b317083b8137619965d388355b9828a6e1ef2'
PHASES = ('W1', 'W2', 'W3a', 'W3b', 'W4', 'W5a', 'W5b', 'W6a', 'W6b')


def require(ok, message):
    if not ok:
        raise ValueError(message)


def read_plan(root):
    header, *plan = (root / 'plan.txt').read_text().splitlines()
    study = header == 'list-paired-v1'
    if study:
        rounds, smoke, samples, rate = STUDY_ROUNDS, 0, 1000, None
        env = (root / 'environment.txt').read_text().splitlines()
        require([line for line in env if line.startswith('ROUNDS=')] ==
                ['ROUNDS=12 SMOKE=0 W4_SAMPLES=1000 W5_WRITE_RATE=0'] and
                [line.split()[0] for line in env if line.startswith('GOMAXPROCS=')] == ['GOMAXPROCS=4'],
                'incorrect paired LIST environment')
    elif header == 'list-pilot-v1':
        rounds, smoke, samples, rate = 4, 0, 1000, None
        require('GOMAXPROCS=4 ' in (root / 'environment.txt').read_text(), 'incorrect pilot CPU setting')
    else:
        rounds, smoke, samples, rate = map(int, header.split())
        require(1 <= rounds <= 30 and smoke in (0, 1) and 1 <= rate <= 1_000_000 and
                samples >= (1 if smoke else 1000), 'invalid workload parameters')
    require(rounds % 2 == 0 or (smoke and rounds == 1), 'unbalanced round count')
    etcd_first = STUDY_ETCD_FIRST if study else range(1, rounds + 1, 2)
    expected = [(backend, r) for r in range(1, rounds + 1)
                for backend in (BACKENDS if r in etcd_first else BACKENDS[::-1])]
    require(plan == [f'{b} {r}' for b, r in expected], 'schedule differs from prescribed backend order')
    observed = [line.split()[1:] for line in (root / 'order.txt').read_text().splitlines()]
    require(observed == [[f'{b}-r{r}'] for b, r in expected], 'actual order differs from plan')
    return rounds, bool(smoke), samples, rate


def check_list(w, count):
    samples = w['samples_ms']
    require(len(samples) == w['ops'] == count, 'missing idle LIST observations')
    require(all(math.isfinite(x) and x > 0 for x in samples), 'invalid idle LIST sample')
    ordered = sorted(samples)
    for p in (50, 95, 99):
        require(w[f'p{p}_ms'] == ordered[(count * p - 1) // 100], f'inconsistent idle LIST p{p}')


def check_workload(phase, w, config):
    require(w['errors'] == w['overload'] == 0 and type(w['ops']) is int and w['ops'] > 0,
            'no completions, errors or overload')
    require(all(math.isfinite(w[k]) and w[k] > 0 for k in ('sec', 'ops_sec', 'p50_ms', 'p95_ms', 'p99_ms'))
            and w['p50_ms'] <= w['p95_ms'] <= w['p99_ms'], 'invalid duration or quantiles')
    require(math.isclose(w['ops_sec'], w['ops'] / w['sec'], rel_tol=1e-12), 'inconsistent rate')
    if not phase.startswith('W6'):
        require(w['attempts'] == w['ops'], 'missing requests')
    if phase == 'W4':
        check_list(w, config['w4_samples'])
    if phase in ('W5a', 'W5b'):
        require(w['window_sec'] == config['w5_window_sec'] and w['sec'] >= w['window_sec'],
                'mixed run missed its observation window')
        if phase == 'W5a':
            require(w['offered'] == w['ops'] == config['w5_write_rate'] * w['window_sec'],
                    'unmatched offered CAS load')
    if phase.startswith('W6'):
        watch = w['watch']
        puts, streams = config[phase.lower() + '_puts'], config[phase.lower() + '_watchers']
        require(watch['expected_deliveries'] == w['ops'] == puts * streams and watch['puts'] == puts,
                'watch delivery count differs from plan')
        require(len(watch['streams']) == streams and not watch['fence_error'] and not watch['timed_out']
                and watch['put_errors'] == watch['incomplete_streams'] == 0, 'incomplete watch workload')
        for j, s in enumerate(watch['streams']):
            require(s['connection'] == j % config['w6_connections'] and s['unique'] == puts and
                    s['fenced'] and s['invalid'] == s['duplicates'] == 0, f'incomplete watch stream {j}')


def paired_ratios(upstream, candidate):
    return [x / a for a, x in zip(upstream, candidate, strict=True)]


def study_blocks(runs, metric):
    ratios = paired_ratios(*([row[0][metric] for row in runs[b]] for b in BACKENDS))
    blocks = [math.sqrt(ratios[i] * ratios[i + 1]) for i in range(0, STUDY_ROUNDS, 2)]
    require(all(math.isfinite(x) and x > 0 for x in blocks), f'invalid {metric} block ratio')
    ordered = sorted(blocks)
    # With six blocks, dropping any one leaves either the third or fourth as median.
    middle = ordered[2:4]
    return dict(ratios=ratios, blocks=blocks, median=median(middle),
                interval=[ordered[0], ordered[-1]], leave_one_out=middle,
                etcd_first=median(x for r, x in enumerate(ratios, 1) if r in STUDY_ETCD_FIRST),
                xetcd_first=median(x for r, x in enumerate(ratios, 1) if r not in STUDY_ETCD_FIRST))


def report_study(runs):
    primary = study_blocks(runs, 'p99_ms')
    secondary = study_blocks(runs, 'ops_sec')
    low, high = primary['interval']
    if max(high, primary['etcd_first'], primary['xetcd_first']) < 1:
        direction = 'xetcd_lower'
    elif min(low, primary['etcd_first'], primary['xetcd_first']) > 1:
        direction = 'xetcd_higher'
    else:
        direction = 'inconclusive'
    print('Isolated LIST list-paired-v1: 12 paired rounds, six two-round blocks. Ratios: xetcd/etcd.')
    print('Block min/max: exact 96.875% sign interval for the median under continuous iid blocks.')
    for metric, result in [('p99_ms', primary), ('ops_sec', secondary)]:
        print('BLOCKS', metric, json.dumps(result, separators=(',', ':'), allow_nan=False))
    print('PRIMARY p99_ms', direction)


def analyze(root):
    rounds, smoke, samples, rate = read_plan(root)
    isolated = rate is None
    study = isolated and rounds == STUDY_ROUNDS
    phases = ('W4',) if isolated else PHASES
    runs = {b: [] for b in BACKENDS}
    config = signature = None
    for i in range(1, rounds + 1):
        for backend in BACKENDS:
            label = f'{backend}-r{i}'
            run = json.loads((root / f'{label}.json').read_text())
            require(run['valid'] is True and run['label'] == label and run['leader'] and run['follower']
                    and run['leader'] != run['follower'], f'{label}: invalid cluster or run')
            c = run['config']
            require(c['smoke'] is smoke and c['w4_samples'] == samples and c.get('w5_write_rate') == rate
                    and c['percentile'] == 'nearest_rank' and (config is None or c == config),
                    f'{label}: unmatched configuration')
            config = c
            ws = run['workloads']
            sig = [(w['name'], w['ops_unit'], w['latency']) for w in ws]
            if study:
                require(c['value_bytes'] == 128054 and c['dataset_sha256'] == STUDY_DATASET,
                        f'{label}: dataset differs from original LIST pilot')
            if isolated:
                require(c['profile'] == 'list-pilot-v1' and c['warmup'] == c['list_keys'] == 64
                        and c['value_bytes'] > 0 and re.fullmatch('[a-f0-9]{64}', c['dataset_sha256'])
                        and sig == [('W4_IsolatedList', 'completed_list', 'request_to_response')],
                        f'{label}: incorrect isolated LIST workload')
            require(tuple(w['name'].split('_')[0] for w in ws) == phases and
                    (signature is None or sig == signature), f'{label}: unmatched phase, unit or timing')
            signature = sig
            for phase, w in zip(phases, ws, strict=True):
                try:
                    check_workload(phase, w, config)
                except ValueError as exc:
                    raise ValueError(f'{label} {phase}: {exc}') from exc
            runs[backend].append(ws)

    # Do not print a partial comparison if a later pair is incomplete.
    if study:
        report_study(runs)
        return
    if isolated:
        print(f"Isolated LIST pilot only: {config['value_bytes']} value bytes, dataset {config['dataset_sha256']}")
    else:
        print('SMOKE ONLY' if smoke else 'Descriptive only; no causal inference.')
    print(f'{rounds} paired rounds. First: etcd in odd rounds, xetcd in even rounds.')
    print('Within-round nearest rank. Ratios: xetcd/etcd; higher rate and lower p99 are better.')
    for j, phase in enumerate(phases):
        for backend, rows in runs.items():
            ws = [row[j] for row in rows]
            w = ws[0]
            counts = ' '.join(f'{key}={[row[key] for row in ws]}' for key in
                              ('offered', 'attempts', 'ops', 'errors', 'overload') if key in w)
            print(f"{phase:3} {backend:5} median {median(row['ops_sec'] for row in ws):.3f} {w['ops_unit']}/s "
                  f"{w['latency']} p50={median(row['p50_ms'] for row in ws):.3f}ms "
                  f"p99={median(row['p99_ms'] for row in ws):.3f}ms {counts}")
        for metric in ('ops_sec', 'p99_ms'):
            ratios = paired_ratios(*([row[j][metric] for row in runs[b]] for b in BACKENDS))
            strata = ' '.join(f'{b}_first={median(ratios[k::2]):.6f}'
                              for k, b in enumerate(BACKENDS) if k < rounds)
            print(f'{phase:3} {metric} paired_median={median(ratios):.6f} {strata} ratios={ratios}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('results', type=Path)
    args = parser.parse_args()
    try:
        analyze(args.results)
    except (OSError, ValueError, KeyError, TypeError, ArithmeticError) as error:
        parser.error(f'rejected comparison: {error}')
