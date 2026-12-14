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

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from analyze_ab import check_list, check_workload, paired_ratios, read_plan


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
