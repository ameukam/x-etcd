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

from copy import deepcopy
import gzip
import json
from pathlib import Path
import unittest

from arena_report import contrast, delivered
from zonal_report import top_two, validate


class ZonalReplay(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        root = Path(__file__).parent/'data/zonal-v1'
        cls.hz = json.loads((root/'environment.json').read_bytes())['driver']['ticks_per_second']
        cls.examples = {}
        # Decode only the small fault, lease and API rows.
        with gzip.open(root/'results.jsonl.gz', 'rt') as raw:
            for line in raw:
                if not any(f'"case":"{case}"' in line for case in ('quorum', 'renew', 'api')):
                    continue
                row = json.loads(line)
                if not row['error']:
                    cls.examples[row['case']] = row
                if len(cls.examples) == 3:
                    break

    def test_partial_sustained_service_invalidates_whole_contrast(self):
        full = dict(offered=390000, ok=390000, list_offered=600, list_ok=600, audited=1024, elapsed_us=60606060)
        self.assertTrue(delivered(full, 6500, 60))
        for field in ('ok', 'list_ok', 'audited', 'elapsed_us'):
            changed = dict(full)
            changed[field] += 1 if field == 'elapsed_us' else -1
            group = [{'qualified': delivered(row, 6500, 60)} for row in (full, changed, full, full)]
            self.assertIsNone(contrast(group, lambda row: self.fail('compared unequal service')))

    def test_missing_persistence_or_watch_step_invalidates_api_result(self):
        for step in ('restart', 'resume'):
            row = deepcopy(self.examples['api'])
            row['api']['steps'].remove(step)
            with self.assertRaisesRegex(ValueError, 'incomplete API'):
                validate(row, self.hz)

    def test_tied_txns_use_first_index_not_last(self):
        self.assertEqual(top_two([42, 4, 51, 42, 42]), [3, 1])

    def test_minority_cannot_acknowledge(self):
        row = deepcopy(self.examples['quorum'])
        row['clients'][2]['result']['code'] = 'OK'
        with self.assertRaisesRegex(ValueError, 'minority response'):
            validate(row, self.hz)

    def test_paused_leader_is_not_a_minority_write_probe(self):
        row = deepcopy(self.examples['quorum'])
        row['actions'][1][1][row['clients'][1]['leader']] = {}
        with self.assertRaisesRegex(ValueError, 'fault target'):
            validate(row, self.hz)

    def test_lost_canary_or_two_writes_at_one_revision(self):
        for index, key in [(4, 'before'), (5, 'uncertain')]:
            row = deepcopy(self.examples['quorum'])
            row['clients'][index]['result'][key] = row['clients'][3]['result']['revision']
            with self.assertRaisesRegex(ValueError, 'canary history|same revision'):
                validate(row, self.hz)

    def test_index_comparison_requires_same_leader_and_term(self):
        row = deepcopy(self.examples['renew'])
        row['clients'][-1]['term'] += 1
        with self.assertRaisesRegex(ValueError, 'term or leader'):
            validate(row, self.hz)
        row = deepcopy(self.examples['renew'])
        row['clients'][1]['result']['indexes'][2] = 0
        with self.assertRaisesRegex(ValueError, 'renewal interval'):
            validate(row, self.hz)
