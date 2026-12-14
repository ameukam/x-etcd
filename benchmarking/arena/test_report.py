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

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from arena_report import check_stream, contrast, delivered, measurements, ranks


class Matching(unittest.TestCase):
    def test_require_both_paths_and_drain_not_nominal_window(self):
        complete = dict(offered=32500, ok=32500, list_offered=50, list_ok=50, audited=1024, elapsed_us=5050505)
        self.assertTrue(delivered(complete, 6500))
        for change in (dict(elapsed_us=5050506), dict(audited=0), dict(list_ok=49), dict(ok=32499)):
            self.assertFalse(delivered(complete | change, 6500))

    def test_missing_one_block_invalidates_all_ratios(self):
        rows = [dict(qualified=True, us=x) for x in (100, 25, 50, 50)]
        actual = contrast(rows, lambda r: r['us'])
        self.assertEqual(actual[2:], ['0.500', '2.000', '1.000', 'mixed/tied'])
        rows[1]['qualified'] = False
        self.assertIsNone(contrast(rows, lambda r: r['us']))

    def test_nearest_rank_on_small_and_large_samples(self):
        self.assertEqual(ranks(range(1, 51))['p99'], 50)
        self.assertEqual(ranks(range(1, 101))['p99'], 99)
        self.assertEqual(ranks(range(1, 129))['p99'], 127)

    def test_reject_shifted_miss_even_if_totals_match(self):
        sent = dict(offered=1, ok=1, errors=0, missed=0, p99_us=10)
        missing = dict(offered=1, ok=0, errors=0, missed=1, p99_us=0)
        slots = [[0, 0, 0]] + [[10, 4, 7]]*4
        r = dict(list_slots_us=slots, list_ok=4, list_errors=0, list_missed=1, list_offered=5,
                 list_seconds=[missing, sent, sent, sent, sent], list_us=ranks([10]*4), elapsed_us=5000000)
        check_stream(r, 'list_', 1)
        slots.reverse()
        with self.assertRaisesRegex(ValueError, 'bin mismatch'):
            check_stream(r, 'list_', 1)
        slots.reverse()
        slots[1] = [10, 4, 9]
        with self.assertRaisesRegex(ValueError, 'decomposition'):
            check_stream(r, 'list_', 1)

    def test_amplification_uses_acknowledged_values_not_replicas(self):
        row = dict(resources=dict(cpu_s=1, peak_rss_kib=8192, write_bytes=4096), result=dict(bytes=512))
        self.assertEqual(measurements(row)['write_per_value'], 8)
        row['result']['bytes'] = 0
        self.assertIsNone(measurements(row)['write_per_value'])
