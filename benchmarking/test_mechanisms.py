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

from mechanisms import boundary_updates, delivery, growth, load, renewals, spacing, watch


class Mechanisms(unittest.TestCase):
    def test_equal_marginals_can_hide_reversed_receipt_order(self):
        txn = [100, 400, 200, 300]
        same = watch(txn, txn)
        reverse = watch(txn, [400, 100, 300, 200])
        self.assertEqual(same['abs99'], 0)
        self.assertEqual(reverse['abs99'], 300)
        self.assertEqual(reverse['early'], 2)
        self.assertEqual(reverse['skew50'], -100)
        self.assertEqual(reverse['t_slow'], [2, 4, 3])
        self.assertEqual(reverse['w_slow'], [1, 3, 4])
        with self.assertRaises(ValueError):
            watch(txn, txn[:-1])

    def test_spacing_orders_by_start_and_waits_for_both_receipts(self):
        txn = [100, 400, 200, 300]
        events = [110, 150, 300, 900]
        self.assertEqual(spacing(txn, events, [2, 4, 1]), [110, 700])

    def test_preseed_moves_storage_boundary_not_update_numbers(self):
        self.assertEqual(boundary_updates(20480, 16), [22, 72])
        self.assertEqual(boundary_updates(102400, 17), [1, 21, 61])
        self.assertEqual(boundary_updates(256, 16), [])

    def test_warm_sensitivity_removes_first_not_largest(self):
        metrics = renewals([1, 2, 300, 4], [3, 20, 10, 500])
        self.assertEqual(metrics['margin'], -297)
        self.assertEqual(metrics['warm_ratio'], 5)

    def test_dispatch_is_not_an_additive_quantile(self):
        # The slowest dispatch is not the slowest arrival or RPC. The
        # second call finishes first, despite the 1 ms scheduled spacing.
        slots = [[9000, 100, 8900], [3000, 2500, 501], [12000, 50, 11950]]
        m = delivery(slots, 1000, 20000)
        self.assertEqual((m['arrival'], m['rpc'], m['dispatch']), (12000, 11950, 2500))
        self.assertEqual(m['gaps'], 2)
        self.assertAlmostEqual(m['busy'], 21351 / 20000)
        with self.assertRaises(ValueError):
            delivery(slots + [[0, 0, 0]], 1000, 20000)

    def test_gaps_at_the_rounding_boundary_are_not_certified(self):
        slots = [[10, 0, 10], [3010, 0, 3010], [6011, 0, 6011]]
        self.assertEqual(delivery(slots, 1000, 10000)['gaps'], 1)

    def test_growth_uses_per_member_increments_and_observed_leader(self):
        def member(ep, a, b):
            return dict(endpoint=ep, before=dict(peak_rss_kib=a), after=dict(peak_rss_kib=b))
        voters = [member('a', 100, 120), member('b', 500, 503), member('c', 200, 210)]
        self.assertEqual(growth(voters, 'b'), (800, 3, 30))
        with self.assertRaises(ValueError):
            growth(voters, 'd')
        voters[0]['before']['peak_rss_kib'] = 122
        with self.assertRaises(ValueError):
            growth(voters, 'b')

    def test_reject_unpinned_archive_before_decoding_samples(self):
        with TemporaryDirectory() as root:
            path = Path(root)
            (path / 'results.jsonl.gz').write_bytes(b'other acquisition')
            with self.assertRaisesRegex(ValueError, 'arena-v1'):
                load(path)
