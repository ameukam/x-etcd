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

"""Replay the three-zone comparison without starting guests or servers."""

import argparse
import gzip
from hashlib import sha256
import json
from pathlib import Path
import sys

from analyze_ab import require
from arena_report import CALLS, check_stream, contrast, delivered, pair, ranks
from headroom import table

# The acquisition scripts are also standalone files in the guest bundle.
ARENA = Path(__file__).with_name('arena')
sys.path.insert(0, str(ARENA))
import apiserver
import zones

EPS = zones.ENDPOINTS
GRID = ('pressure', 'sustain', 'delay')
API_DIGEST = 'b87e5a91107cf994bfa38c6c1b28eb39f01fc040734ec9942c22738bc8b8f34b'


def client(trace, mode, *args, eps=EPS):
    require(trace['command'] == ['./arena', 'zonal', mode, ','.join(eps), *map(str, args)]
            and trace['elapsed_us'] > 0 and trace['exit'] == 0 and not trace.get('error'), 'wrong client invocation')
    if mode != 'minority':
        require(trace['leader'] in eps and trace['term'] > 0 and trace['follower'] in eps
                and trace['leader'] != trace['follower'], 'invalid live set')
    return trace['result']


def fault(row, actions):
    case, times = row['case'], row['fault']
    seed, *middle = row['clients'][1:]
    before = client(seed, 'seed')
    leader = seed['leader']
    followers = [e for e in EPS if e != leader]
    targets = {'leader': [leader], 'restart': EPS, 'slow': followers[:1], 'quorum': followers}[case]
    live = EPS if case in ('restart', 'quorum') else [e for e in EPS if e not in targets]
    event = 'kill' if case in ('leader', 'restart') else 'pause'
    expected = [[event, dict.fromkeys(targets, {})]]
    if case == 'restart':
        expected.append(row['actions'][0])
    if event == 'pause':
        expected.append(['resume', dict.fromkeys(targets, {})])
    require(actions == expected, 'incorrect fault target or restart')
    if case == 'slow':
        require(times['paused_us'] >= 2_000_000, 'short suspension')
    if case == 'quorum':
        minority, verify, check, resolve = middle
        code = client(minority, 'minority', eps=[leader])['code']
        require(code in ('DeadlineExceeded', 'Unavailable') and
                minority['elapsed_us'] <= times['resumed_us'] < times['verify_us'], 'minority response or timing')
        uncertain = client(resolve, 'resolve')['uncertain']
        require(uncertain == 0 or uncertain > before['revision'], 'invalid ambiguous revision')
    else:
        verify, check = middle
    ack = client(verify, 'verify', eps=live)
    observed = client(check, 'check', eps=live if case == 'leader' else EPS)
    require(0 < before['revision'] == before['before'] == observed['before'] == ack['before']
            < ack['revision'] == ack['after'] == observed['after'] and before['bytes'] == ack['bytes'] == 256
            and observed['bytes'] == 0 and times['verify_us'] >= verify['elapsed_us'], 'canary history changed')
    if case == 'quorum':
        require(uncertain != ack['revision'], 'same revision for distinct operations')


def resources(actions, hz):
    (op1, first), (op2, last) = actions
    require(op1 == op2 == 'sample' and set(first) == set(last) == set(EPS), 'missing voter samples')
    for ep in EPS:
        for field in ('cpu_ticks', 'write_bytes', 'peak_rss_kib'):
            require(last[ep][field] >= first[ep][field] >= 0, 'counter reversal')
        require(last[ep]['peak_rss_kib'] > 0, 'missing high-water mark')

    def delta(field):
        return sum(last[e][field] - first[e][field] for e in EPS)

    return [f"{delta('cpu_ticks')/hz:.2f}", f"{delta('write_bytes')/2**20:.1f}",
            *(f'{sum(last[e][key] for e in EPS)/1024:.1f}' for key in ('peak_rss_kib', 'anon_kib', 'file_kib'))]


def validate(row, hz):
    case, arg = row['case'], row['arg']
    start, *actions, stop = row['actions']
    require(start == ['start', {ep: dict(command=zones.command(row, i)) for i, ep in enumerate(EPS)}],
            'incorrect treatment or member')
    if row['error']:
        return False
    marker = {'delay': True} if case == 'delay' else {}
    require(stop == ['stop', dict.fromkeys(EPS, marker)], 'unexpected exit or missing marker')
    require(set(row['connect_us']) == set(zones.VOTERS) and min(row['connect_us'].values()) > 0,
            'missing TCP observations')
    first, *rest = row['clients']
    client(first, 'ready')
    if case in zones.FAULTS:
        fault(row, actions)
        return True
    if case == 'api':
        require(not actions and not rest and row['api'] == dict(version='v1.37.2', steps=apiserver.STEPS),
                'incomplete API server history')
        return True
    work, final = rest
    client(final, 'ready')
    require(len({(c['term'], c['leader']) for c in row['clients']}) == 1, 'term or leader changed')
    row['usage'] = resources(actions, hz)
    if case in GRID:
        seconds = 60 if case == 'sustain' else 5
        r = client(work, 'sustain') if seconds == 60 else client(work, 'pressure', arg, 6500)
        check_stream(r, '', 6500, seconds)
        check_stream(r, 'list_', 10, seconds)
        require(r['audited'] == 1024 and r['bytes'] == 524288 + r['ok']*256
                and not (r['errors'] or r['list_errors']) and seconds*1_000_000 <= r['elapsed_us'] <= work['elapsed_us'],
                'wrong audit, work, errors or duration')
        return delivered(r, 6500, seconds)
    if case == 'renew':
        r = client(work, case)
        a, b, c = r['indexes']
        samples = r['samples_us']
        require(0 < a <= b <= c and len(samples) == 32 and min(samples) > 0 and
                sum(samples)-31 <= r['active_us'] <= work['elapsed_us'], 'incomplete renewal interval')
    else:
        r = client(work, case, arg)
        require(case in ('sizes', 'shift') and r['bytes'] == arg*(144 + (case == 'shift'))
                and r['compact_us'] > 0, 'wrong fixed work')
        for name, count in CALLS.items():
            samples = r['samples_us'][name]
            require(len(samples) == count and min(samples) > 0 and r[name+'_us'] == ranks(samples),
                    f'wrong {name} series')
    return True


def load(root):
    def read(name):
        return json.loads((root/name).read_bytes())

    env = read('environment.json')
    plan = read('plan.json')
    require(plan == zones.schedule() and len(plan) == env['attempted'] == 62, 'incomplete schedule')
    hashes = {name: digest for digest, name in (line.split() for line in (root/'binaries.sha256').read_text().splitlines())}
    require(hashes.pop('kube-apiserver') == env['api_sha256'] == API_DIGEST, 'API server version mismatch')
    require(set(hashes) == {'x-etcd', 'etcd', 'x-etcd-delay', 'etcd-delay', 'arena', 'run.py', 'apiserver.py', 'zones.py'}
            and len(set(hashes.values())) == 8, 'incomplete build')
    for name in ('run.py', 'apiserver.py', 'zones.py'):
        require(sha256((ARENA/name).read_bytes()).hexdigest() == hashes[name], 'acquisition script changed')
    hz = env['driver']['ticks_per_second']
    for n, (ep, zone, platform) in enumerate(zip([*EPS, 'driver'], 'abca', read('platform.json'), strict=True), 2):
        guest = env[ep]
        require(platform['guest'] == n and platform['zone'] == 'u-france-east1-'+zone
                and platform['machine'] == 'c4-standard-4' and platform['size_gb'] == 40
                and platform['disk'] == 'hyperdisk-balanced' and platform['external_ips'] == 0
                and platform['iops'] == 3240 and platform['throughput'] == 200 and guest['sha256'] == hashes
                and guest['cpu_count'] == guest['available_cpus'] == 4 and guest['machine'] == 'x86_64'
                and guest['ticks_per_second'] == hz > 0 and guest['child_env'] == {'GOMAXPROCS': '4'}, 'guest mismatch')
    rows = []
    previous = env['started']
    with gzip.open(root/'results.jsonl.gz', 'rt') as raw:
        for i, (line, planned) in enumerate(zip(raw, plan, strict=True), 1):
            row = json.loads(line)
            require(all(row[k] == v for k, v in planned.items()) and previous <= row['started'] <= row['finished'],
                    f'wrong cell {i} or order')
            previous = row['finished']
            row['qualified'] = validate(row, hz)
            for call in row['clients']:
                for key in ('slots_us', 'list_slots_us'):
                    call.get('result', {}).pop(key, None)
            rows.append(row)
    failures = sum(bool(r['error']) for r in rows)
    require(failures == env['failed'] and previous <= env['finished'] and
            read('exits.json') == [0, 0, 0, int(bool(failures))], 'inconsistent acquisition status')
    return rows


def top_two(samples):
    return sorted(range(1, len(samples)+1), key=lambda i: -samples[i-1])[:2]


def result(row):
    return row['clients'][1]['result']


def render(rows):
    grids, ratios, size, renew, faults, api, errors, usage = [], [], [], [], [], [], [], []
    misses = []
    for index, row in enumerate(rows, 1):
        case, arg, calls = row['case'], row['arg'], row['clients']
        build = 'E' if row['backend'] == 'etcd' else 'X'
        name = f"{case} {arg} " if arg else case+' '
        cell = name+f"B{row['block']} {build}"
        if row['error']:
            errors.append([index, cell, row['error'].replace('|', '/').replace('\n', ' ')])
        if case == 'api':
            data = row.get('api', {})
            api.append([build, data.get('version', '—'), ', '.join(data.get('steps', [])) or '—',
                        'pass' if row['qualified'] else 'fail'])
        if row['error'] or case == 'api':
            continue
        zone = 'abc'[EPS.index(calls[0]['leader'])]
        r = result(row)
        if case in GRID:
            grids.append([cell, zone, r['ok'], r['missed'], r['list_ok'], r['list_missed'], r['elapsed_us'],
                          'yes' if row['qualified'] else 'no'])
            usage.append([cell, *row['usage']])
            for key in ('seconds', 'list_seconds'):
                for offset, second in enumerate(r[key]):
                    if second['missed']:
                        misses.append([cell, 'CAS' if key == 'seconds' else 'LIST', offset, second['missed']])
        elif case in ('sizes', 'shift'):
            size.append([cell, zone, *(r[op+'_us']['p99'] for op in CALLS), r['compact_us'],
                         pair(top_two(r['samples_us']['txn']))])
        elif case == 'renew':
            a, b, c = r['indexes']
            renew.append([cell, zone, r['active_us'], ranks(r['samples_us'])['p50'], b-a, c-b, (b-a)-(c-b)])
        else:
            trace = {c['command'][2]: c['result'] for c in calls}
            times = row['fault']
            faults.append([cell, 'abc'[EPS.index(calls[1]['leader'])], times['verify_us'], times.get('paused_us', '—'),
                           trace['seed']['before'], trace['check']['after'], trace.get('minority', {}).get('code', '—'),
                           trace.get('resolve', {}).get('uncertain', '—')])
    for case, arg in [('sustain', 256), ('pressure', 256), ('pressure', 512), ('delay', 256)]:
        group = [r for backend in zones.BACKENDS for r in rows
                 if (r['case'], r['arg'], r['backend']) == (case, arg, backend)]
        for metric in ('arrival', 'rpc', 'list'):
            outcome = contrast(group, lambda row: result(row)[metric+'_us']['p99'])
            ratios.append([f'{case} {arg} {metric}', *(outcome or ['—']*5+['withheld'])])
    connect = []
    for zone, ip in zip('abc', zones.VOTERS):
        q = ranks(row['connect_us'][ip] for row in rows if ip in row.get('connect_us', {}))
        connect.append([zone, q['n'], q['p50'], q['p99']])
    sections = []
    if errors:
        sections.append(table(['Index', 'Cell', 'Failure'], errors))
    if misses:
        sections.append(table(['Incomplete delivery', 'Stream', 'Second (zero-based)', 'Missed'], misses))
    sections.extend([
        table(['Scheduled', 'Leader', 'CAS ok', 'Miss', 'LIST ok', 'Miss', 'Drain µs', 'Qualifies'], grids),
        table(['p99 µs', 'E B1 / B2', 'X B1 / B2', 'X/E B1', 'B2', 'Geo.', 'X'], ratios),
        table(['Scheduled', 'CPU s', 'Written MiB', 'HWM MiB', 'Anon MiB', 'File MiB'], usage),
        table(['TCP zone', 'n', 'p50 µs', 'p99 µs'], connect),
        table(['Fixed work µs', 'Leader', 'Range99', 'LIST99', 'Txn99', 'Watch99', 'Renew99', 'Compact', 'Txn top 2'], size),
        table(['Renewal', 'Leader', 'Active µs', 'p50 µs', 'Active Δ', 'Idle Δ', 'Excess'], renew),
        table(['Fault', 'Leader', 'Verify µs', 'Pause µs', 'Pre RV', 'Post RV', 'Minority', 'Uncertain RV'], faults),
        table(['API', 'Version', 'Completed steps', 'Result'], api),
    ])
    return '\n\n'.join(sections)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    print(render(load(parser.parse_args().capture)))
