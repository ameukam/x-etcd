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
from pressure import keeps_up
from headroom import BASE, CHANGES, EXTRA, LEADER, SAVE, deltas, leader_row
from pulse import bins, recovery, stalls, stats


STUDY_ENV = ('ROUNDS=12 SMOKE=0 W4_SAMPLES=1000 W5_WRITE_RATE=0\n'
             'GOMAXPROCS=4 GOMEMLIMIT=default\n')


class Pulse(unittest.TestCase):
    def test_arrival_bins_include_delayed_responses_and_censor_only_failures(self):
        # The first response arrives in the next second. The last can finish during drain.
        self.assertEqual(list(bins([1_050_000, 0, -1, 200_000], [2, 2], 2_000_000)),
                         [(1, 1, 0, 1_050_000, 1_050_000), (1, 0, 1, 200_000, 200_000)])
        self.assertEqual(stats([0, -1] + list(range(1, 101))), (100, 1, 1, 99, 100))
        self.assertEqual(stats([-1, 0]), (0, 1, 1, None, None))
        for bad in ([1], [1, -2], [1, 500_001], [1, True]):
            with self.assertRaises(ValueError):
                list(bins(bad, [2], 1_000_000))

    def test_stalls_and_two_clean_seconds_require_both_paths(self):
        ok, gap, error = stats([43]), stats([0]), stats([-1])
        seq = [(ok, ok), (gap, ok), (gap, ok), (ok, error), (ok, ok)]
        self.assertEqual(stalls(seq), (1, '1 (1)', 2))
        self.assertEqual(recovery(seq), 'not observed')
        self.assertEqual(recovery(seq + [(ok, ok)]), 4)
        self.assertEqual(recovery([(ok, stats([]))] * 2), 0)


class Headroom(unittest.TestCase):
    def test_reject_dropped_batch_and_overlapping_clock_charges(self):
        path = Path(__file__).parent / 'data/headroom-v1/probe-32.json'
        cell = json.loads(path.read_text())
        leader = cell['endpoints'].index(cell['leader'])
        w = cell['workloads'][0]
        counters = cell['after'][leader]
        counters['headroom_operations'] -= 1
        with self.assertRaisesRegex(ValueError, 'drained RPCs'):
            leader_row(cell, w)
        counters['headroom_operations'] += 1
        counters['headroom_publish_ns'] += counters['headroom_apply_ns']
        with self.assertRaisesRegex(ValueError, 'nested clocks'):
            leader_row(cell, w)

    def test_require_injected_delay_on_every_voter(self):
        before = dict.fromkeys(BASE | EXTRA, 0)
        after = before | {'headroom_sync_calls': 20, 'headroom_delay_ns': 80_000_000}
        self.assertEqual(deltas(before, after, False, 'delay')['headroom_sync_calls'], 20)
        with self.assertRaisesRegex(ValueError, 'intervention'):
            deltas(before, after, False, 'probe')
        with self.assertRaisesRegex(ValueError, 'intervention'):
            deltas(before, after | {'headroom_delay_ns': 4_000_000}, False, 'delay')

    def test_same_leader_does_not_exclude_a_term_change_or_reset(self):
        before = dict.fromkeys(BASE, 0) | {CHANGES: 1, LEADER: 1, SAVE+'count': 10}
        for change in ({CHANGES: 3}, {SAVE+'count': 9}):
            with self.assertRaisesRegex(ValueError, 'reset or leadership'):
                deltas(before, before | change, True, 'normal')

    def test_reject_confounded_treatments(self):
        runner = Path(__file__).with_name('run_ab_etcd.sh')
        for profile, conflict in (('HEADROOM', 'PULSE'), ('PULSE', 'HEADROOM')):
            for key in (conflict, 'SMOKE', 'PRESSURE', 'LIST_STUDY', 'LIST_REPEAT', 'W5_WRITE_RATE', 'ROUNDS', 'GOMAXPROCS'):
                result = subprocess.run(['bash', str(runner)], env={profile: '1', key: '1'}, capture_output=True)
                self.assertEqual(result.returncode, 2, f'{profile}, {key}')


class RenewalPressure(unittest.TestCase):
    def setUp(self):
        observation = dict(window_sec=10, sec=10, attempts=100, ops=100, ops_sec=10,
                           errors=0, overload=0, samples_ms=list(range(1, 101)),
                           p50_ms=50, p95_ms=95, p99_ms=99)
        self.writes = dict(observation, offered=100)
        self.reads = observation

    def test_long_cell_cannot_reuse_ten_second_denominators(self):
        with self.assertRaisesRegex(ValueError, 'drain'):
            keeps_up(self.writes, self.reads, 10, 30)
        for stream in (self.writes, self.reads):
            stream.update(sec=30, window_sec=30, ops_sec=100/30)
        with self.assertRaisesRegex(ValueError, 'arrival'):
            keeps_up(self.writes, self.reads, 10, 30)

    def test_one_miss_fails_even_at_99_percent(self):
        self.writes.update(ops=99, attempts=99, overload=1, ops_sec=9.9, samples_ms=list(range(1, 100)))
        self.assertFalse(keeps_up(self.writes, self.reads, 10))
        self.writes['overload'] = 0
        with self.assertRaisesRegex(ValueError, 'lost arrival'):
            keeps_up(self.writes, self.reads, 10)

    def test_drain_can_fail_complete_work(self):
        for elapsed, expected in [(10.1, True), (10.11, False)]:
            for stream in (self.writes, self.reads):
                stream.update(sec=elapsed, ops_sec=100 / elapsed)
            self.assertEqual(keeps_up(self.writes, self.reads, 10), expected)

    def test_list_failure_or_empty_stream_precludes_a_pass(self):
        self.reads.update(attempts=101, errors=1)
        self.assertFalse(keeps_up(self.writes, self.reads, 10))
        self.reads.update(attempts=0, ops=0, ops_sec=0, errors=0, samples_ms=[], p50_ms=0, p95_ms=0, p99_ms=0)
        self.assertFalse(keeps_up(self.writes, self.reads, 10))

    def test_reject_tail_substitution(self):
        self.writes['p99_ms'] = self.writes['p95_ms']
        with self.assertRaisesRegex(ValueError, 'p99'):
            keeps_up(self.writes, self.reads, 10)


def write_study_plan(root, first='exxeexxeexxe'):
    rows = []
    for r, start in enumerate(first, 1):
        for backend in (('etcd', 'xetcd') if start == 'e' else ('xetcd', 'etcd')):
            rows.append(f'{backend} {r}')
    (root / 'plan.txt').write_text('list-paired-v1\n' + '\n'.join(rows) + '\n')
    (root / 'order.txt').write_text(''.join(f"2026-01-01T00:00:00Z {row.replace(' ', '-r')}\n"
                                            for row in rows))
    (root / 'environment.txt').write_text(STUDY_ENV)


def write_repeat_plan(root, session):
    labels = ['etcd-r1', 'xetcd-r1', 'xetcd-r2', 'etcd-r2',
              'xetcd-r3', 'etcd-r3', 'etcd-r4', 'xetcd-r4']
    cpus = [4, 4, 1, 1] if session == 1 else [1, 1, 4, 4]
    (root / 'plan.txt').write_text(f'list-repeat-v1-s{session}\n' +
                                   ''.join(label.replace('-r', ' ') + '\n' for label in labels))
    (root / 'order.txt').write_text(''.join(f'2026-01-01T00:00:00Z {label}\n' for label in labels))
    (root / 'server-cpu.txt').write_text(''.join(f'{label}-n{n} {cpus[i // 2]}\n'
                                                 for i, label in enumerate(labels) for n in (1, 2, 3)))
    (root / 'environment.txt').write_text(
        'ROUNDS=4 SMOKE=0 W4_SAMPLES=1000 W5_WRITE_RATE=0\nGOMAXPROCS=4 GOMEMLIMIT=default\n'
        'etcd_sha256=2b7b9b8377f6983657311216dce89dfa1d58e530c647060c3b28ec986a44d08e\n')


def write_study_trials(root, p99, *, session=None, **overrides):
    if session:
        write_repeat_plan(root, session)
    else:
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
            if session:
                base = (22000 if session == 1 else 26000) + 1000 * r + (500 if backend == 'xetcd' else 0)
                endpoints = [f'127.0.0.1:{base + offset}' for offset in (179, 279, 379)]
                run.update(leader=endpoints[0], follower=endpoints[1], endpoints=endpoints)
                if backend == 'xetcd':
                    w.update(p50_ms=ms / 4, p95_ms=ms / 2,
                             samples_ms=[ms] * 50 + [ms / 2] * 450 + [ms / 4] * 500)
            (root / f'{label}.json').write_text(json.dumps(run))


class ListRepeat(unittest.TestCase):
    def test_session_blocks_keep_pair_order_treatment_and_all_four_metrics(self):
        for session, cpus in [(1, [4, 1]), (2, [1, 4])]:
            with self.subTest(session=session), TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()) as out:
                root = Path(tmp)
                write_study_trials(root, [9, 1, 4, 16], session=session)
                analyze(root)
                lines = out.getvalue().splitlines()
                self.assertEqual(len(lines), 2)
                self.assertTrue(all(line.startswith('REPEAT {') and line.count(' ') == 1 for line in lines))
                rows = [json.loads(line.removeprefix('REPEAT ')) for line in lines]
                for i, (a, b, gm, first) in enumerate([(9, 1, 3, ['etcd', 'xetcd']),
                                                       (4, 16, 8, ['xetcd', 'etcd'])]):
                    self.assertEqual(rows[i], dict(
                        session=session, server_procs=cpus[i], first=first,
                        ratios=dict(p50_ms=[a / 256, b / 256], p95_ms=[a / 128, b / 128],
                                    p99_ms=[a / 64, b / 64], ops_sec=[1 / 3, 1 / 3]),
                        blocks=dict(p50_ms=gm / 256, p95_ms=gm / 128, p99_ms=gm / 64, ops_sec=1 / 3)))


    def test_schedule_is_checked_independently_of_order_and_member_logs(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_repeat_plan(root, 1)
            for name in ('order.txt', 'server-cpu.txt', 'plan.txt'):
                path = root / name
                lines = path.read_text().splitlines()
                size = 3 if name == 'server-cpu.txt' else 1
                lines[-2 * size:] = lines[-size:] + lines[-2 * size:-size]
                path.write_text('\n'.join(lines) + '\n')
                with self.subTest(swapped=name), self.assertRaises(ValueError):
                    read_plan(root)

    def test_exact_member_labels_cpus_and_client_environment_required(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_repeat_plan(root, 2)
            env = root / 'environment.txt'
            original = env.read_text()
            for bad in [original.replace('=4 GOMEM', '=40 GOMEM'), original.replace('default', '1GiB'),
                        original.replace('SMOKE=0', 'SMOKE=1'), original.replace('2b7b', 'dead'),
                        original + 'GOMAXPROCS=1\n']:
                env.write_text(bad)
                with self.subTest(env=bad), self.assertRaises(ValueError):
                    read_plan(root)
            env.write_text(original)
            cpu = root / 'server-cpu.txt'
            launches = cpu.read_text().splitlines()
            for bad in [launches[:-1], launches + launches[:1], launches[::-1],
                        launches[:-1] + ['xetcd-r4-n3 1'], launches[:-1] + ['xetcd-r4-n2 4']]:
                cpu.write_text('\n'.join(bad) + '\n')
                with self.subTest(last=bad[-1]), self.assertRaises(ValueError):
                    read_plan(root)
            cpu.unlink()
            with self.assertRaises(FileNotFoundError):
                read_plan(root)

    def test_bad_last_trial_or_consistently_wrong_dataset_rejects_both_blocks(self):
        with TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()) as out:
            root = Path(tmp)
            for changes in [dict(dataset_sha256='0' * 64), dict(value_bytes=1), dict(w4_samples=999)]:
                write_study_trials(root, [16] * 4, session=1, **changes)
                with self.subTest(changes=changes), self.assertRaises(ValueError):
                    analyze(root)
            write_study_trials(root, [16] * 4, session=1)
            path = root / 'xetcd-r4.json'
            original = path.read_text()
            for field in ('samples_ms', 'p50_ms', 'p95_ms', 'p99_ms', 'ops_sec', 'endpoints'):
                run = json.loads(original)
                w = run['workloads'][0]
                if field == 'samples_ms':
                    del w[field]
                elif field == 'endpoints':
                    run[field][2] = '127.0.0.1:23379'
                else:
                    w[field] += 1
                path.write_text(json.dumps(run))
                with self.subTest(field=field), self.assertRaises(ValueError):
                    analyze(root)
            self.assertEqual(out.getvalue(), '')

    def test_runner_rejects_overrides_before_binary_lookup(self):
        runner = Path(__file__).with_name('run_ab_etcd.sh')
        for session in ('1', '2'):
            env = dict(LIST_REPEAT=session, ETCD_BIN='/dev/null')
            for key, value in [('LIST_REPEAT', '3'), ('LIST_REPEAT', ''), ('LIST_REPEAT', '01'),
                               ('LIST_STUDY', '1'), ('LIST_PILOT', '1'), ('SMOKE', '1'), ('ROUNDS', '4'),
                               ('W4_SAMPLES', '1000'), ('W5_WRITE_RATE', '0'), ('ROUNDS', ''),
                               ('GOMAXPROCS', '1'), ('GOMAXPROCS', ''), ('GOMEMLIMIT', '1GiB')]:
                with self.subTest(session=session, key=key, value=value):
                    p = subprocess.run(['bash', str(runner)], env=env | {key: value}, capture_output=True)
                    self.assertEqual(p.returncode, 2, p.stderr)

    def test_runner_retains_plan_and_stops_before_executing_unpinned_comparator(self):
        runner = Path(__file__).with_name('run_ab_etcd.sh').resolve()
        for session in (1, 2):
            with self.subTest(session=session), TemporaryDirectory() as tmp:
                root = Path(tmp)
                write_repeat_plan(root, session)
                wrong = root / 'wrong'
                wrong.write_text('#!/bin/sh\nexit 74\n')
                wrong.chmod(0o700)
                results = root / 'rejected'
                env = dict(LIST_REPEAT=str(session), TMPDIR=tmp, RESULTS_DIR=str(results), ETCD_BIN=str(wrong))
                if session == 2:
                    env['GOMAXPROCS'] = '4'
                p = subprocess.run(['bash', str(runner)], cwd=runner.parent.parent, env=env, capture_output=True)
                self.assertEqual(p.returncode, 2, p.stderr)
                self.assertIn(b'comparator differs', p.stderr)
                self.assertEqual((results / 'plan.txt').read_text(), (root / 'plan.txt').read_text())
                self.assertIn('exit=2', (results / 'status.txt').read_text())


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
            self.assertEqual(read_plan(root), (12, False, 1000, None, None))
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
                    self.assertEqual(read_plan(root), (2, True, 3, 32, None))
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
            self.assertEqual(read_plan(root), (4, False, 1000, None, None))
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
