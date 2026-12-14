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

from collections import Counter
import unittest
from unittest.mock import patch

from apiserver import watch_change
from zones import BACKENDS, VOTERS, command, schedule


class Zonal(unittest.TestCase):
    def test_reverse_order_without_pooling_api_or_shift(self):
        plan = schedule()
        first = plan[:30]
        self.assertEqual(plan[30:60], [dict(c, block=2) for c in reversed(first)])
        self.assertEqual([(c['case'], c['backend']) for c in plan[60:]], [('api', b) for b in BACKENDS])
        for b in BACKENDS:
            self.assertEqual(Counter(c['case'] for c in first if c['backend'] == b),
                             dict(pressure=2, sustain=1, delay=1, sizes=4, shift=2, renew=1,
                                  leader=1, slow=1, quorum=1, restart=1))
        for n in range(0, 30, 2):
            left, right = first[n:n+2]
            self.assertEqual(left['backend'], BACKENDS[(n//2) % 2])
            self.assertEqual(dict(left, backend=BACKENDS[1-(n//2) % 2]), right)

    def test_only_own_client_and_peer_endpoints(self):
        for cell in schedule():
            for i, ip in enumerate(VOTERS):
                args = command(cell, i)
                self.assertEqual(args[0].endswith('-delay'), cell['case'] == 'delay')
                for name, port in [('client', '2379'), ('peer', '2380')]:
                    bound, = (a for a in args if a.startswith('--listen-'+name+'-urls='))
                    self.assertEqual(bound.split('=')[1].removeprefix('http://'), ip+':'+port)
                cluster, = (a for a in args if a.startswith('--initial-cluster='))
                self.assertEqual([p.rsplit('=', 1)[1].removeprefix('http://') for p in cluster.split(',')],
                                 [v+':2380' for v in VOTERS])

    def test_watch_resume_rejects_replayed_event(self):
        def cm(rv):
            return dict(metadata=dict(uid='same', resourceVersion=rv), data={'value': rv})
        with patch('apiserver.request', return_value=dict(type='MODIFIED', object=cm('15'))) as respond:
            watch_change(None, 'foo', cm('13'), cm('15'))
            self.assertIn('resourceVersion=13', respond.call_args.args[1])
            with self.assertRaisesRegex(ValueError, 'ordering'):
                watch_change(None, 'foo', cm('15'), cm('17'))
