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

"""Reconstruct the S3NS comparison without running either server."""

import argparse
import csv
import gzip
from hashlib import sha256
import io
import json
from math import sqrt
from pathlib import Path
import sys

from analyze_ab import require
from arena.run import BACKENDS, commands, schedule, totals
from headroom import table

CALLS = {'range': 128, 'list': 64, 'txn': 128, 'watch': 128, 'lease': 32}
GRID = ('pressure', 'delay')


def ranks(values):
    ordered = sorted(values)
    n = len(ordered)
    return {'n': n, **{name: ordered[(p*n+99)//100-1] if n else 0
                      for name, p in [('p50', 50), ('p95', 95), ('p99', 99), ('max', 100)]}}


def outcomes(slots):
    return dict(offered=len(slots), ok=sum(a > 0 for a, _, _ in slots),
                missed=sum(a == 0 for a, _, _ in slots), errors=sum(a == -1 for a, _, _ in slots))


def check_stream(r, prefix, rate, seconds=5):
    slots = r[prefix+'slots_us']
    require(len(slots) == seconds * rate, 'missing offered slots')
    for i, (arrival, lag, rpc) in enumerate(slots):
        if arrival <= 0:
            require(arrival in (-1, 0) and lag == rpc == 0, 'bad failure marker')
            continue
        # All durations round up independently to microseconds.
        require(0 <= lag <= 10000 and rpc > 0 and 0 <= lag+rpc-arrival <= 1,
                'invalid dispatch time or round-trip decomposition')
        require(arrival <= r['elapsed_us'] - i*1000000//rate, 'completion after drain')
    for key, n in outcomes(slots).items():
        require(r[prefix+key] == n, f'{prefix}{key} does not match slots')
    require(len(r[prefix+'seconds']) == seconds, 'wrong number of seconds')
    for i, second in enumerate(r[prefix+'seconds']):
        part = slots[i*rate:(i+1)*rate]
        p99 = ranks(a for a, _, _ in part if a > 0)['p99']
        require(second == dict(outcomes(part), p99_us=p99), 'scheduled bin mismatch')
    for i, metric in enumerate(['list'] if prefix else ['arrival', 'dispatch', 'rpc']):
        require(r[metric+'_us'] == ranks(s[i] for s in slots if s[0] > 0), f'incorrect {metric} quantiles')


def delivered(r, rate, seconds=5):
    return (r['ok'] == r['offered'] == seconds*rate and r['list_ok'] == r['list_offered'] == 10*seconds
            and r['audited'] == 1024 and r['ok']*100_000_000 >= 99*rate*r['elapsed_us'])


def check_fault(row):
    r = row['result']
    ready, seed, recovered, verify, check = row['clients']
    case = row['case']
    all_eps = list(row['commands'])
    targets = {'leader': [seed['leader']], 'slow': [seed['follower']], 'restart': all_eps}[case]
    require(r['targets'] == targets and seed['leader'] != seed['follower'], 'wrong fault target')
    survivors = [ep for ep in all_eps if ep not in targets] if case != 'restart' else all_eps
    for client, mode, eps in [(ready, 'ready', all_eps), (seed, 'seed', all_eps), (recovered, 'ready', survivors),
                              (verify, 'verify', survivors), (check, 'check', survivors if case == 'leader' else all_eps)]:
        require(client['command'] == ['./arena', mode, ','.join(eps)] and client['leader'] in eps,
                'wrong fault command or surviving quorum')
    before, after = r['before'], r['after']
    require(0 < before < after and r['bytes'] == 512 and r['correct'] is True
            and 0 < r['ready_us'] <= r['recovery_us'] <= row['window_us']
            and seed['result']['revision'] == seed['result']['before'] == r['seed_revision'] == before
            and verify['result']['revision'] == r['revision'] == after, 'invalid canary history')
    for client in (verify, check):
        require((client['result']['before'], client['result']['after']) == (before, after), 'lost canary')
    if case == 'slow':
        require(r['paused_us'] >= 2000000 and r['catchup_us'] > 0, 'missing suspension or resumption')


def check_row(row, index, hz):
    case, r, stats = row['case'], row['result'], row['resources']
    expected = commands(row, 15000 + index*9)
    require(row['commands'] == expected and row['elapsed_us'] > 0, 'unexpected cluster command or timing')
    if case in GRID and 'slots_us' in r:
        require(r['elapsed_us'] >= 5000000, 'truncated window')
        check_stream(r, '', row['rate'])
        check_stream(r, 'list_', 10)
        require(r['bytes'] == 524288 + 256*r['ok'], 'wrong acknowledged byte count')
    if case == 'sizes' and 'samples_us' in r:
        for op, count in CALLS.items():
            samples = r['samples_us'][op]
            require(len(samples) <= count and all(t > 0 for t in samples)
                    and ranks(samples) == r[op+'_us'], f'wrong {op} sample count or summary')
    if row['error']:
        return False
    require(row['elapsed_us'] >= row['window_us'] > 0 and all(c['exit'] == 0 and not c.get('error')
            for c in row['clients']), 'unreported client failure')
    servers = stats['servers']
    require([s['endpoint'] for s in servers] == list(expected) * (2 if case == 'restart' else 1)
            and all((s['before'] is None) == (i >= 3) for i, s in enumerate(servers)), 'missing member samples')
    recomputed = [s.copy() for s in servers]
    require(totals(recomputed, hz) == {k: stats[k] for k in ('cpu_s', 'write_bytes', 'peak_rss_kib')}
            and servers == recomputed and stats['peak_rss_kib'] > 0, 'server accounting mismatch')
    if case not in (*GRID, 'sizes'):
        check_fault(row)
        return True
    pre, work, post = row['clients']
    args = ['sizes', str(row['size'])] if case == 'sizes' else ['pressure', str(row['width']), str(row['rate'])]
    for client, argv in [(pre, ['ready']), (work, args), (post, ['ready'])]:
        require(client['command'] == ['./arena', argv[0], ','.join(expected), *argv[1:]]
                and client['leader'] == pre['leader'] and pre['leader'] in expected
                and client['term'] == pre['term'] > 0, 'invalid leader, term or workload')
    if case == 'sizes':
        require(all(len(r['samples_us'][op]) == count for op, count in CALLS.items())
                and r['bytes'] == row['size'] * 144 and r['compact_us'] > 0, 'incomplete size treatment')
        return True
    require('slots_us' in r and r['audited'] == 1024 and not r['errors'] and not r['list_errors']
            and r['elapsed_us'] <= row['window_us'], 'missing audit or invalid timing')
    if case == 'delay':
        require(row['delay_markers'] == dict.fromkeys(expected, True), 'missing delay marker')
    return delivered(r, row['rate'])


def check_interruption(root, env):
    # This prefix has no reverse block. Check it independently and never
    # pass it to the paired estimator, even for complete first-block pairs.
    interrupted = root / 'interrupted'
    first = json.loads((interrupted / 'environment.json').read_text())
    require(first['attempted'] == 54 and first['failed'] == 0 and first['finished'] <= env['started']
            and first['error'] == 'BrokenPipeError: Broken pipe' and first['sha256'] == env['sha256']
            and (interrupted / 'exit-code').read_text().strip() == 'unavailable'
            and (interrupted / 'plan.json').read_bytes() == (root / 'plan.json').read_bytes(),
            'broken-pipe record or treatment changed')
    note = Path(__file__).resolve().parents[1] / 'docs/arena-transport.md'
    text = note.read_text()
    for name in ('environment.json', 'driver.log', 'plan.json'):
        require(sha256((interrupted / name).read_bytes()).hexdigest() in text, f'interrupted {name} changed')
    digest = sha256()
    with gzip.open(interrupted / 'results.jsonl.gz', 'rb') as raw:
        for i, (line, planned) in enumerate(zip(raw, schedule()[:54], strict=True)):
            digest.update(line)
            row = json.loads(line)
            require(all(row[k] == v for k, v in planned.items()) and not row['error'], 'incorrect prefix')
            check_row(row, i, first['ticks_per_second'])
    require(digest.hexdigest() in text, 'interrupted observations changed')


def load(root):
    env = json.loads((root / 'environment.json').read_text())
    plan = json.loads((root / 'plan.json').read_text())
    require(plan == schedule() and env['attempted'] == len(plan) and not env['error'], 'incomplete acquisition')
    check_interruption(root, env)
    require(env['machine'] == 'x86_64' and env['cpu_count'] == env['available_cpus'] == 16
            and env['child_env'] == {'GOMAXPROCS': '4'}, 'incorrect guest or runtime')
    hashes = {name: digest for digest, name in (line.split() for line in (root / 'binaries.sha256').read_text().splitlines())}
    require(hashes == env['sha256'] and hashes.keys() == {'arena', 'etcd', 'x-etcd', 'etcd-delay', 'x-etcd-delay', 'run.py'}
            and len(set(hashes.values())) == 6 and sha256(Path(__file__).with_name('arena').joinpath('run.py').read_bytes()).hexdigest()
            == hashes['run.py'], 'binary or runner digest mismatch')
    rows = []
    previous = env['started']
    with gzip.open(root/'results.jsonl.gz', 'rt') as raw:
        for i, (line, planned) in enumerate(zip(raw, plan, strict=True)):
            row = json.loads(line)
            require(all(row[k] == v for k, v in planned.items()) and previous <= row['started'] <= row['finished'],
                    f'cell {i+1}: out of order')
            previous = row['finished']
            row['qualified'] = check_row(row, i, env['ticks_per_second'])
            for prefix in ('', 'list_'):
                row['result'].pop(prefix+'slots_us', None)
            rows.append(row)
    failed = sum(bool(r['error']) for r in rows)
    require(previous <= env['finished'] and failed == env['failed']
            and int((root/'exit-code').read_text()) == int(bool(failed)), 'incorrect exit status or failure total')
    return rows


def measurements(row):
    r, stats = row['result'], row['resources']
    count, writes = r.get('bytes'), stats['write_bytes']
    return {
        'cpu_s': stats['cpu_s'], 'peak_mib': stats['peak_rss_kib']/1024 if stats['peak_rss_kib'] else None,
        'write_bytes': writes, 'value_bytes': count,
        'write_per_value': writes/count if writes is not None and count else None,
    }


def cells(rows):
    data = io.StringIO()
    writer = None
    for i, row in enumerate(rows):
        r = row['result']
        fields = dict(index=i+1, **{k: row[k] for k in ('block', 'backend', 'case', 'width', 'rate', 'size',
                                                       'qualified', 'error')})
        fields.update({k: r.get(k) for k in ('elapsed_us', 'offered', 'ok', 'missed', 'errors', 'list_offered',
                                             'list_ok', 'list_missed', 'list_errors', 'audited', 'compact_us',
                                             'ready_us', 'recovery_us', 'paused_us', 'catchup_us')})
        if row['case'] in GRID and r.get('elapsed_us'):
            fields.update(cas_s=round(r['ok']*1e6/r['elapsed_us'], 3))
        else:
            fields.update(cas_s=None)
        for metric in ('arrival', 'dispatch', 'rpc', *CALLS):
            fields[metric+'_p99_us'] = r.get(metric+'_us', {}).get('p99')
        fields.update(measurements(row))
        if writer is None:
            writer = csv.DictWriter(data, fieldnames=fields.keys(), lineterminator='\n')
            writer.writeheader()
        writer.writerow(fields)
    return data.getvalue()


def pair(values):
    return ' / '.join(map(str, values))


def contrast(quartet, extract):
    # Ordered E1, E2, X1, X2. Do not calculate a ratio for partial service.
    require(len(quartet) == 4, 'incomplete mirrored pair')
    if not all(row['qualified'] for row in quartet):
        return None
    e1, e2, x1, x2 = map(extract, quartet)
    require(min(e1, e2, x1, x2) > 0, 'nonpositive ratio input')
    a, b = x1/e1, x2/e2
    direction = 'lower' if max(a, b) < 1 else 'higher' if min(a, b) > 1 else 'mixed/tied'
    return [pair((e1, e2)), pair((x1, x2)), f'{a:.3f}', f'{b:.3f}', f'{sqrt(a*b):.3f}', direction]


def outcome(row):
    if row['error']:
        return 'error'
    if row['qualified']:
        return 'pass'
    r = row['result']
    return f"{r['missed']}+{r['list_missed']}" + (' D' if 100*5000000 < 99*r['elapsed_us'] else '')


def report(rows):
    grouped = {}
    for row in rows:
        key = row['case'], row['width'], row['rate'], row['size']
        grouped.setdefault(key, {})[row['backend'], row['block']] = row
    grid, tails, sizes, compactions, faults, costs = [], [], [], [], [], []
    primary = {b: [] for b in BACKENDS}
    for (case, width, rate, size), arms in grouped.items():
        quartet = [arms[b, block] for b in BACKENDS for block in (1, 2)]
        if case in GRID:
            label = f'{width} @ {rate}' + (' + delay' if case == 'delay' else '')
            grid.append([label, *map(outcome, quartet)])
            if case == 'pressure' and rate == 6500:
                for backend in BACKENDS:
                    if all(arms[backend, b]['qualified'] for b in (1, 2)):
                        primary[backend].append(width)
            result = contrast(quartet, lambda row: row['result']['arrival_us']['p99'])
            if result:
                tails.append([label, *result])
        elif case == 'sizes':
            label = f'{size} B'
            for op in CALLS:
                result = contrast(quartet, lambda row: row['result'][op+'_us']['p99'])
                if result:
                    sizes.append([f'{size} {op}', *result])
            compactions.append([size, *[r['result'].get('compact_us') or '—' for r in quartet],
                                'yes' if all(r['qualified'] for r in quartet) else 'no'])
        else:
            for backend in BACKENDS:
                durations = []
                for block in (1, 2):
                    row = arms[backend, block]
                    r = row['result']
                    durations.extend([r['recovery_us'] if row['qualified'] else 'failed', r.get('catchup_us', '—')])
                faults.append([case, backend, *durations])
            continue
        if all(r['qualified'] for r in quartet) and case != 'delay':
            m = [measurements(row) for row in quartet]
            values = []
            for name in ('cpu_s', 'peak_mib', 'write_per_value'):
                for offset in (0, 2):
                    values.append(pair(f'{v[name]:.2f}' for v in m[offset:offset+2]))
            costs.append([label, *values])

    print(f"Attempted {len(rows)} cells; {sum(bool(r['error']) for r in rows)} recorded errors. "
          f"At 6,500/s, widths meeting both blocks: etcd {primary['etcd'] or 'none'}; "
          f"x-etcd {primary['x-etcd'] or 'none'}.")
    print('\n### Scheduled slots\n')
    print('Each column is a block. `pass` requires complete delivery, audit and the rate floor. '
          'Otherwise: missed CAS + missed LIST slots; D marks drain above the time budget. '
          'An error excludes the treatment from matched comparisons.\n')
    print(table(['Writers @ CAS/s', 'etcd 1', 'etcd 2', 'x-etcd 1', 'x-etcd 2'], grid))
    for title, labels, values in [('Matched CAS arrival p99', 'Writers @ CAS/s', tails),
                                  ('Fixed-work p99', 'Bytes and operation', sizes)]:
        print(f'\n### {title}\n')
        if values:
            print(table([labels, 'etcd µs', 'x-etcd µs', 'X/E 1', 'X/E 2', 'Geomean', 'X relative to E'], values))
        else:
            print('No matched comparison.')
    print('\n### Individual logical compactions (µs)\n')
    print(table(['Bytes', 'etcd 1', 'etcd 2', 'x-etcd 1', 'x-etcd 2', 'All checks passed'], compactions))
    print('\n### Fault to verification and resume to check (µs)\n')
    print(table(['Case', 'Backend', 'Verify 1', 'Resume 1', 'Verify 2', 'Resume 2'], faults))
    print('\n### Resources at matched work only\n')
    if costs:
        print(table(['Treatment', 'E CPU s', 'X CPU s', 'E peak MiB', 'X peak MiB', 'E write/value', 'X write/value'], costs))
    else:
        print('No matched comparison.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    parser.add_argument('--csv', action='store_true', help='all cells in execution order')
    args = parser.parse_args()
    trials = load(args.capture)
    detail = cells(trials)
    if args.csv:
        sys.stdout.write(detail)
    else:
        require((args.capture / 'cells.csv').read_bytes() == detail.encode(), 'per-cell report differs')
        report(trials)
