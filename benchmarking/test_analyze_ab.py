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

import io
import json
import subprocess
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory

from analyze_ab import analyze, check_list, check_workload, paired_ratios, read_plan


STUDY_ENV = ('ROUNDS=12 SMOKE=0 W4_SAMPLES=1000 W5_WRITE_RATE=0\n'
             'GOMAXPROCS=4 GOMEMLIMIT=default\n')


def write_study_plan(root, first='exxeexxeexxe'):
    rows = []
    for r, start in enumerate(first, 1):
        for backend in (('etcd', 'xetcd') if start == 'e' else ('xetcd', 'etcd')):
            rows.append(f'{backend} {r}')
    (root / 'plan.txt').write_text('list-paired-v1\n' + '\n'.join(rows) + '\n')
    (root / 'order.txt').write_text(''.join(f"2026-01-01T00:00:00Z {row.replace(' ', '-r')}\n"
                                            for row in rows))
    (root / 'environment.txt').write_text(STUDY_ENV)


def write_study_trials(root, p99, **overrides):
    write_study_plan(root)
    config = dict(profile='list-pilot-v1', smoke=False, w4_samples=1000, warmup=64, list_keys=64,
                  percentile='nearest_rank', value_bytes=128054,
                  dataset_sha256='a9c8379b95f8df60914020688d9b317083b8137619965d388355b9828a6e1ef2')
    config.update(overrides)
    for r, latency in enumerate(p99, 1):
        for backend, ms, sec in [('etcd', 64, 1), ('xetcd', latency, 3)]:
            label = f'{backend}-r{r}'
            w = dict(name='W4_IsolatedList', ops_unit='completed_list', latency='request_to_response',
                     ops=1000, attempts=1000, errors=0, overload=0, sec=sec, ops_sec=1000 / sec,
                     p50_ms=ms, p95_ms=ms, p99_ms=ms, samples_ms=[ms] * 1000)
            run = dict(label=label, valid=True, leader='a', follower='b', config=config, workloads=[w])
            (root / f'{label}.json').write_text(json.dumps(run))


class ListStudy(unittest.TestCase):
    def test_summary_pairs_adjacent_rounds_and_stratifies_by_actual_start(self):
        with TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()) as out:
            root = Path(tmp)
            latencies = [9, 1, 1, 36, 49, 1, 1, 16, 4, 1, 1, 25]
            write_study_trials(root, latencies)
            analyze(root)
        lines = [line.split(' ', 2) for line in out.getvalue().splitlines() if line.startswith('BLOCKS ')]
        self.assertEqual([metric for _, metric, _ in lines], ['p99_ms', 'ops_sec'])
        self.assertEqual(json.loads(lines[0][2]), dict(
            ratios=[v / 64 for v in latencies], blocks=[v / 64 for v in [3, 6, 7, 4, 2, 5]],
            median=4.5 / 64, interval=[2 / 64, 7 / 64], leave_one_out=[4 / 64, 5 / 64],
            etcd_first=20.5 / 64, xetcd_first=1 / 64))
        self.assertEqual(json.loads(lines[1][2]), dict(
            ratios=[1 / 3] * 12, blocks=[1 / 3] * 6, median=1 / 3, interval=[1 / 3, 1 / 3],
            leave_one_out=[1 / 3, 1 / 3], etcd_first=1 / 3, xetcd_first=1 / 3))
        self.assertIn('PRIMARY p99_ms xetcd_lower', out.getvalue())

    def test_direction_requires_strict_agreement_of_interval_and_both_strata(self):
        for latencies, direction in [
                ([128] * 12, 'xetcd_higher'), ([64, 64] + [32] * 10, 'inconclusive'),
                ([32, 32] + [128] * 10, 'inconclusive'),
                ([128, 16, 16, 128] * 3, 'inconclusive'),
                ([256, 32, 32, 256] * 3, 'inconclusive')]:
            with self.subTest(latencies=latencies), TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()) as out:
                root = Path(tmp)
                write_study_trials(root, latencies)
                analyze(root)
                self.assertIn(f'PRIMARY p99_ms {direction}', out.getvalue())

    def test_consistent_but_wrong_inputs_and_bad_last_trial_never_yield_summary(self):
        with TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()) as out:
            root = Path(tmp)
            for changes in [dict(dataset_sha256='f' * 64), dict(value_bytes=128055),
                            dict(profile='list-paired-v1'), dict(warmup=63), dict(list_keys=65)]:
                write_study_trials(root, [32] * 12, **changes)
                with self.subTest(changes=changes), self.assertRaises(ValueError):
                    analyze(root)
            write_study_trials(root, [32] * 12)
            path = root / 'xetcd-r12.json'
            trial = json.loads(path.read_text())
            trial['workloads'][0]['samples_ms'].pop()
            path.write_text(json.dumps(trial))
            with self.assertRaises(ValueError):
                analyze(root)
            self.assertEqual(out.getvalue(), '')

    def test_six_blocks_must_reverse_start_order_even_when_plan_and_log_agree(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_study_plan(root)
            self.assertEqual(read_plan(root), (12, False, 1000, None))
            order = (root / 'order.txt').read_text().splitlines()
            for observed in [order[:-1], order + order[:2], order[:6] + order[7:5:-1] + order[8:]]:
                (root / 'order.txt').write_text('\n'.join(observed))
                with self.assertRaises(ValueError):
                    read_plan(root)
            for first in ['ex' * 6, 'xeex' * 3, 'exxe' * 2]:
                write_study_plan(root, first)
                with self.assertRaises(ValueError):
                    read_plan(root)
            write_study_plan(root)
            for env in [STUDY_ENV.replace('=4 ', '=40 '), STUDY_ENV.replace('SMOKE=0', 'SMOKE=1')]:
                (root / 'environment.txt').write_text(env)
                with self.assertRaises(ValueError):
                    read_plan(root)

    def test_runner_rejects_study_overrides_before_binary_lookup(self):
        runner = Path(__file__).with_name('run_ab_etcd.sh')
        env = dict(LIST_STUDY='1', ETCD_BIN='/dev/null')
        for key, value in [('LIST_STUDY', '2'), ('LIST_STUDY', ''), ('LIST_PILOT', '1'),
                           ('SMOKE', '1'), ('ROUNDS', '12'), ('W4_SAMPLES', '1000'),
                           ('W5_WRITE_RATE', '32'), ('ROUNDS', ''), ('GOMAXPROCS', '8')]:
            with self.subTest(key=key, value=value):
                p = subprocess.run(['bash', str(runner)], env=env | {key: value}, capture_output=True)
                self.assertEqual(p.returncode, 2, p.stderr)


class PairedEvidence(unittest.TestCase):
    def test_rounds_stay_paired_when_order_reverses(self):
        # Ratio of medians would be 11/9; the two paired ratios are 3 and 1.
        self.assertEqual(paired_ratios([1, 8], [3, 8]), [3, 1])
        with self.assertRaises(ValueError):
            paired_ratios([1, 8], [3])

    def test_order_must_match_complete_plan(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            plan = '2 1 3 32\netcd 1\nxetcd 1\nxetcd 2\netcd 2\n'
            (root / 'plan.txt').write_text(plan)
            labels = ['etcd-r1', 'xetcd-r1', 'xetcd-r2', 'etcd-r2']
            for observed in [labels, labels[:-2], labels + labels, labels[:2] + labels[-1:1:-1]]:
                (root / 'order.txt').write_text(''.join(f'2026-01-01T00:00:00Z {label}\n' for label in observed))
                if observed == labels:
                    self.assertEqual(read_plan(root), (2, True, 3, 32))
                else:
                    with self.assertRaises(ValueError):
                        read_plan(root)
            # Even a matching log cannot turn fixed order into a balanced plan.
            (root / 'plan.txt').write_text(plan.replace('xetcd 2\netcd 2', 'etcd 2\nxetcd 2'))
            with self.assertRaises(ValueError):
                read_plan(root)

    def test_isolated_pilot_requires_four_pairs_and_fixed_cpu_setting(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            schedule = ['etcd 1', 'xetcd 1', 'xetcd 2', 'etcd 2', 'etcd 3', 'xetcd 3', 'xetcd 4', 'etcd 4']
            (root / 'plan.txt').write_text('list-pilot-v1\n' + '\n'.join(schedule))
            (root / 'order.txt').write_text(''.join(f"2026-01-01T00:00:00Z {row.replace(' ', '-r')}\n"
                                                    for row in schedule))
            (root / 'environment.txt').write_text('GOMAXPROCS=40 GOMEMLIMIT=default\n')
            with self.assertRaises(ValueError):
                read_plan(root)
            (root / 'environment.txt').write_text('GOMAXPROCS=4 GOMEMLIMIT=default\n')
            self.assertEqual(read_plan(root), (4, False, 1000, None))
            (root / 'plan.txt').write_text('list-pilot-v1\n' + '\n'.join(schedule[:4]))
            with self.assertRaises(ValueError):
                read_plan(root)

    def test_mixed_load_requires_the_entire_schedule(self):
        config = dict(w5_write_rate=32, w5_window_sec=1)
        w = dict(ops=32, attempts=32, offered=32, errors=0, overload=0, sec=2, window_sec=1,
                 ops_sec=16, p50_ms=4, p95_ms=10, p99_ms=12)
        check_workload('W5a', w, config)
        for changes in [dict(ops_sec=32), dict(offered=31), dict(overload=1), dict(window_sec=2),
                        dict(ops=31, attempts=31, offered=31, ops_sec=15.5)]:
            with self.assertRaises(ValueError):
                check_workload('W5a', w | changes, config)

    def test_idle_list_recomputes_order_statistics(self):
        w = dict(ops=4, samples_ms=[10, 4, 1, 3], p50_ms=3, p95_ms=10, p99_ms=10)
        check_list(w, 4)
        for changes in [dict(p50_ms=3.5), dict(p99_ms=9), dict(samples_ms=[1, 3, 10]),
                        dict(samples_ms=[1, 3, float('nan'), 10]), dict(samples_ms=[-1, 3, 4, 10])]:
            with self.assertRaises(ValueError):
                check_list(w | changes, 4)
