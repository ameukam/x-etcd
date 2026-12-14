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

from run import parse_proc, schedule, totals


class Schedule(unittest.TestCase):
    def test_reverse_individual_cells_including_backend_order(self):
        plan = schedule()
        first = plan[:66]
        self.assertEqual([cell['block'] for cell in first], [1] * 66)
        self.assertEqual(plan[66:], [dict(cell, block=2) for cell in reversed(first)])

        treatments = [('pressure', width, rate, 0) for width in (32, 64, 128, 256, 512)
                      for rate in (1000, 3250, 6500, 9000, 12000)]
        treatments.extend(('sizes', 0, 0, size) for size in (256, 2048, 20480, 102400))
        treatments.append(('delay', 256, 6500, 0))
        treatments.extend((case, 0, 0, 0) for case in ('leader', 'slow', 'restart'))
        for i, treatment in enumerate(treatments):
            pair = first[2*i:2*i+2]
            self.assertEqual([cell['backend'] for cell in pair],
                             ['x-etcd', 'etcd'] if i % 2 else ['etcd', 'x-etcd'])
            for cell in pair:
                self.assertEqual((cell['case'], cell['width'], cell['rate'], cell['size']), treatment)


class Resources(unittest.TestCase):
    def test_cpu_ignores_child_ticks_and_parentheses_in_comm(self):
        stat = '42 (a ) busy worker) S 1 2 3 4 5 6 7 8 9 10 101 17 200 300 400'
        io = 'wchar: 8192\nwrite_bytes: 4096\ncancelled_write_bytes: 1024\n'
        status = 'Name:\tx-etcd\nVmHWM:\t 456 kB\nVmRSS:\t 123 kB\n'
        self.assertEqual(parse_proc(stat, io, status),
                         dict(cpu_ticks=118, write_bytes=4096, peak_rss_kib=456))
        with self.assertRaises(ValueError):
            parse_proc(stat, 'cancelled_write_bytes: 1024\n', status)
        with self.assertRaises(ValueError):
            parse_proc(stat, io, 'VmRSS: 123 kB\n')

    def test_include_restart_work_without_subtracting_or_double_counting_peaks(self):
        old = dict(cpu_ticks=150, write_bytes=500, peak_rss_kib=100)
        end = dict(cpu_ticks=350, write_bytes=1200, peak_rss_kib=110)
        new = dict(cpu_ticks=75, write_bytes=700, peak_rss_kib=80)
        servers = [dict(endpoint='a', pid=1, before=old, after=end),
                   dict(endpoint='b', pid=2, before=old, after=end),
                   dict(endpoint='a', pid=3, before=None, after=new)]
        self.assertEqual(totals(servers, 100), dict(cpu_s=4.75, write_bytes=2100, peak_rss_kib=220))
        self.assertEqual(servers[0]['write_bytes'], 700)
        self.assertEqual(servers[2]['cpu_s'], 0.75)
        with self.assertRaises(ValueError):
            totals([dict(endpoint='a', pid=1, before=end, after=old)], 100)
