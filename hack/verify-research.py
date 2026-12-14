#!/usr/bin/env python3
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

"""Check research tables and optionally run their local TLC and Go probes."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
from statistics import correlation, median
import subprocess
import sys

import recovery

ROOT = Path(__file__).resolve().parents[1]
WORKLOADS = {'W1', 'W2', 'W3a', 'W3b', 'W4', 'W5a', 'W5b', 'W6a', 'W6b'}
INVARIANTS = {f'I{i}' for i in range(1, 9)}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def rows(path):
    source = re.sub(r'^```[^\n]*\n.*?^```\s*$', '', path.read_text(), flags=re.M | re.S)
    for link in re.findall(r'\]\(([^ )]+)\)', source):
        if link.startswith(('https://', 'http://')):
            continue
        target = (path.parent / link.split('#')[0]).resolve()
        require(target.is_relative_to(ROOT) and target.exists(), f'{path.name}: broken link {link}')
    return [[c.strip() for c in line[1:-1].split('|')]
            for line in source.splitlines() if line.startswith('|') and line.endswith('|')]


def interval(number):
    """Possible unrounded values, e.g. 85k stands for 84,500 to 85,500."""
    match = re.fullmatch(r'([0-9]+(?:\.[0-9]+)?)([kM]?)', number.replace(',', ''))
    require(match, f'invalid number: {number}')
    text, unit = match.groups()
    scale = {'': 1, 'k': 1000, 'M': 1000000}[unit]
    value = float(text)
    require(value > 0, f'nonpositive measurement: {text}')
    half = 0.5 * 10 ** -len(text.partition('.')[2])
    return (value - half) * scale, (value + half) * scale


def overlaps(a, b):
    return max(a[0], b[0]) <= min(a[1], b[1])


def rate(cell, count):
    match = re.fullmatch(r'`([\d.,]+)/s`(?: \(`\[(.*?)\]`\))?', cell)
    require(match, f'malformed throughput: {cell}')
    reported = interval(match[1])
    runs = [interval(n.strip()) for n in match[2].split(',')] if match[2] else []
    require(len(runs) == count, f'unexpected sample count: {cell}')
    if runs:
        bounds = tuple(median(values) for values in zip(*runs))
        require(overlaps(reported, bounds), f'median inconsistent with displayed rounds: {cell}')
    return reported


def p99(cell):
    match = re.fullmatch(r'`([\d.]+) / ([\d.]+) ms`', cell)
    require(match, f'malformed quantiles: {cell}')
    require(interval(match[1])[0] <= interval(match[2])[1], f'p50 exceeds p99: {cell}')
    return interval(match[2])


def check_ratio(numerator, denominator, displayed, label):
    possible = numerator[0] / denominator[1], numerator[1] / denominator[0]
    require(overlaps(possible, interval(displayed)), f'{label}: incompatible ratio {displayed}')


def check_tables(journal):
    tables = []
    for row in journal:
        if row[0].startswith('Workload ('):
            tables.append(set())
        elif re.match(r'^W\d', row[0]):
            name = row[0].split()[0]
            require(tables and len(row) == 6 and name not in tables[-1], f'duplicate or malformed {name}')
            tables[-1].add(name)
            count = 3 if len(tables) <= 3 else 0
            ratios = re.findall(r'`([\d.]+)×`', row[5])
            require(len(ratios) == (3 if count else 2), f'{name}: missing ratio')
            label = f'table {len(tables)}, {name}'
            check_ratio(rate(row[3], count), rate(row[1], count), ratios[0], label + ' throughput')
            check_ratio(p99(row[2]), p99(row[4]), ratios[-1], label + ' p99')
    require(tables == [WORKLOADS] * 4, 'expected all nine workloads in each of four historical tables')


def frozen_capture(profile, checksum):
    capture = ROOT / 'benchmarking/data' / profile
    manifest = (capture / 'sha256').read_bytes()
    # A new experiment needs its own profile, not a replacement of individual rounds.
    require(sha256(manifest).hexdigest() == checksum, f'{profile}: manifest changed')
    for line in manifest.decode().splitlines():
        digest, name = line.split('  ')
        require(sha256((capture / name).read_bytes()).hexdigest() == digest,
                f'{profile}: checksum mismatch: {name}')
    return capture


def check_list_pilot():
    capture = frozen_capture('list-pilot-v1', '387e3666faab76f02778abd6b904eb0d4677877a96cd187259e42271dee6a891')
    replay = subprocess.check_output([sys.executable, '-B', str(ROOT / 'benchmarking/analyze_ab.py'), str(capture)])
    require(replay == (capture / 'summary.txt').read_bytes(), 'isolated LIST summary differs from replay')
    article = (ROOT / 'docs/research.md').read_text()
    for metric in ('p99_ms', 'ops_sec'):
        match = re.search(rf'^W4 +{metric} paired_median=([0-9.]+) ', replay.decode(), re.M)
        require(match and f'`{metric}` paired median `{match[1]}`' in article,
                f'isolated LIST {metric} differs from reported result')
    print('Replayed all four isolated LIST pairs and checked the reported medians.', flush=True)


def check_list_study(question):
    study = question['study']
    require(study['capture'] == 'benchmarking/data/list-paired-v1', 'incorrect paired capture')
    capture = frozen_capture('list-paired-v1', study['manifest_sha256'])
    page = ROOT / question['protocol']
    article = page.read_text()
    report = rows(page)
    env = (capture / 'environment.txt').read_text().splitlines()
    require(f"source={study['source']}" in env and study['source'] in article and
            'candidate_and_client_vcs_modified=false' in env and
            'etcd_sha256=2b7b9b8377f6983657311216dce89dfa1d58e530c647060c3b28ec986a44d08e' in env,
            'unexpected paired build provenance')
    require((capture / 'status.txt').read_text().splitlines()[-1].startswith('exit=0 '),
            'unsuccessful paired study')
    replay = subprocess.check_output([sys.executable, '-B', str(ROOT / 'benchmarking/analyze_ab.py'), str(capture)])
    require(replay == (capture / 'summary.txt').read_bytes(), 'paired summary differs from replay')
    lines = replay.decode().splitlines()
    require(study['primary'] == 'p99_ms' and lines[-1] == f"PRIMARY p99_ms {study['decision']}" and
            f"Primary decision: `{study['decision']}`" in article, 'incorrect p99 decision')

    def span(values, digits=6):
        return f'{min(values):.{digits}f}–{max(values):.{digits}f}'

    def check_row(expected):
        require([row for row in report if row[0] == expected[0]] == [expected],
                f'paired study: expected {expected}')

    for metric in ('p99_ms', 'ops_sec'):
        prefix = f'BLOCKS {metric} '
        result, = [json.loads(line[len(prefix):]) for line in lines if line.startswith(prefix)]
        check_row([metric, f"{result['median']:.6f}", span(result['interval']), span(result['leave_one_out']),
                   f"{result['etcd_first']:.6f}", f"{result['xetcd_first']:.6f}"])

    telemetry = (capture / 'telemetry.txt').read_text().splitlines()
    order = [line.split()[1] for line in (capture / 'order.txt').read_text().splitlines()]
    expected = [f'{label}-n{i}' for label in order for i in (1, 2, 3)]
    require([line.split()[0] for line in telemetry] == expected, 'missing or misordered member telemetry')
    members = {line.split()[0]: dict(part.split('=') for part in line.split()[1:]) for line in telemetry}
    for backend in ('etcd', 'xetcd'):
        durations, tails, rates, lag, rss, disk = [], [], [], [], [], []
        for i in range(1, 13):
            label = f'{backend}-r{i}'
            workload, = json.loads((capture / f'{label}.json').read_text())['workloads']
            samples = workload['samples_ms']
            durations.append(workload['sec'])
            tails.append(workload['p99_ms'])
            rates.append(workload['ops_sec'])
            lag.append(correlation(samples[:-1], samples[1:]))
            cluster = [members[f'{label}-n{j}'] for j in (1, 2, 3)]
            require(all(m['changes'] == '1' for m in cluster) and
                    sorted(m['leader'] for m in cluster) == ['0', '0', '1'], f'{label}: leadership report differs')
            rss.append(sum(int(m['rss_kib']) for m in cluster))
            disk.append(sum(int(m['disk_kib']) for m in cluster))
        check_row([backend, f'{median(tails):.3f}', f'{median(rates):.3f}',
                   span(durations, 3), span(lag, 3), f'{median(rss):g}', f'{median(disk):g}'])
    print('Replayed 12 paired LIST rounds, six block contrasts and 72 member observations.', flush=True)


def check_crossover(question):
    challenge = question['crossover']
    page = ROOT / question['challenge']
    rows(page)
    names = {'list-repeat-v1-s1', 'list-repeat-v1-s2'}
    require(challenge['manifests'].keys() == names and names <= set(question['data']),
            'crossover requires both session manifests')
    for profile, checksum in challenge['manifests'].items():
        frozen_capture(profile, checksum)
    args = ['-B', 'benchmarking/repeat.py', 'benchmarking/data']
    require(challenge['replay'] == 'python3 ' + ' '.join(args), 'incorrect crossover replay command')
    report = subprocess.check_output([sys.executable, *args], cwd=ROOT, text=True)
    require(report.startswith(f"Protocol source: `{challenge['source']}`.") and report in page.read_text(),
            'crossover revision, contrasts or direction differ from replay')
    print('Reconstructed both LIST sessions, server treatments and eight crossover contrasts.', flush=True)


def check_lease_elections():
    capture = frozen_capture('lease-election-v1', '86791735e82ce0d8cb7d87902aafe5e42f506df38b0489bd64e59b138b57a6e7')
    article = (ROOT / 'docs/research.md').read_text()
    # This capture contains only successful RPCs. Reject deviations rather
    # than dropping observations or silently treating failed calls as votes.
    report = re.compile(r'member=(\d+) header=&\{ClusterId:102 MemberId:\1 Revision:\d+ RaftTerm:(\d+)\} '
                        r'leader=(\d+) term=\2 index=\d+ applied=\d+ learner=false errors=\[\] err=<nil>')
    calls = 0
    for run in range(1, 4):
        lines = (capture / f'{run}.txt').read_text().splitlines()
        result = [str(run)]
        stopped = after = 0
        for phase in ('initial', 'reelection'):
            live = {1, 2, 3} - {stopped}
            for number, line in enumerate(lines, 1):
                prefix = f'phase={phase} stopped={stopped} after_term={after} round={number} elapsed='
                require(line.startswith(prefix), f'run {run}: missing {phase} round {number}')
                elapsed, status = line[len(prefix):].split(' status=')
                votes = {int(member): (int(term), int(leader)) for member, term, leader in report.findall(status)}
                require(votes.keys() == live, f'run {run}: incomplete observation: {line}')
                calls += len(votes)
                term = max(t for t, _ in votes.values())
                leaders = [leader for t, leader in votes.values() if t == term and leader]
                if term <= after or len(leaders) < 2 or len(set(leaders)) != 1:
                    continue
                leader = leaders[0]
                if votes.get(leader) != (term, leader):
                    continue
                decision = f'phase={phase} quorum leader={leader} term={term} elapsed={elapsed}'
                require(lines[number:number+1] == [decision], f'run {run}: expected {decision}')
                result.extend([f'{leader}/{term}', elapsed])
                stopped, after = leader, term
                lines = lines[number+1:]
                break
            else:
                raise ValueError(f'run {run}: no {phase} agreement')
        require('| ' + ' | '.join(result) + ' |' in article, f'run {run}: election table changed')
    require(f'All {calls} live Status calls' in article, 'election observation count differs')
    print(f'Replayed three lease elections and failovers ({calls} Status calls).', flush=True)


def check_pressure(study, restart):
    require(study['protocol'] == restart['protocol'] and study['capture'] == 'benchmarking/data/lease-pressure-v1'
            and study['replay'] == f"python3 -B benchmarking/pressure.py {study['capture']}", 'renewal protocol')
    capture = frozen_capture('lease-pressure-v1', study['manifest_sha256'])
    page = ROOT / study['protocol']
    article = page.read_text()
    env = (capture / 'environment.txt').read_text().splitlines()
    require(study['source'] in article and study['manifest_sha256'] in article
            and [line for line in env if line.startswith('vcs.')] ==
            [f"vcs.revision={study['source']}", 'vcs.modified=false'] * 2, 'renewal provenance')
    replay = subprocess.check_output([sys.executable, '-B', str(ROOT / 'benchmarking/pressure.py'), str(capture)])
    require(replay.decode().strip() in article, 'renewal schedule or reported decision differs')
    for backend in ('etcd', 'xetcd'):
        for prefix in ('', 'after-'):
            adapter_results(capture / f'{prefix}{backend}.jsonl')
    report = rows(page)
    for name in ADAPTER_CASES:
        require([name, 'pass', 'pass', 'pass', 'pass'] in report, f'{name}: missing paired compatibility result')
    original = (capture / 'original.txt').read_text()
    require(original.count('final-read at revision 2: invalid Range') == 3 and original.count('live read:') == 2,
            'missing original failures')
    trial = (capture / 'restart.tsv').read_text().splitlines()
    require(len(trial) == 6, 'restart observation count')
    for i, seed in enumerate(restart['restartSeeds']):
        label = f'TestRaftRestartHistory/seed-{seed}'
        first, second = trial[i*2:i*2+2]
        require(f'FAIL: {label}' in original and first.startswith(label + '\t') and second.startswith(label + '\t'),
                f'{seed}: missing before or after result')
        values = re.findall(r'=(\d+|cut-[01])', first + second)
        require(len(values) == 8 and values[0] == str(seed) and values in report, f'{seed}: restart table differs')
    print('Replayed eight mixed cells, four adapter runs and three before/after restart records.', flush=True)


def check_renewal(name, study):
    script = f'benchmarking/{name}.py'
    require(study['protocol'] == f'docs/{name}.md' and study['capture'] == f'benchmarking/data/{name}-v1'
            and study['replay'] == f"python3 -B {script} {study['capture']}", f'{name} protocol')
    capture = frozen_capture(f'{name}-v1', study['manifest_sha256'])
    page = (ROOT / study['protocol']).read_text()
    env = (capture / 'environment.txt').read_text().splitlines()
    manifests = {'binaries.sha256': {'x-etcd', 'x-etcd-ab'}}
    if name == 'headroom':
        manifests['binaries.sha256'].add('probe')
        manifests['overlay.sha256'] = {'./http.go', './raft.go', './raft_wal.go', './store.go'}
    require(all(study[k] in page for k in ('registered', 'source', 'manifest_sha256')) and
            [line for line in env if line.startswith('vcs.')] ==
            [f"vcs.revision={study['source']}", 'vcs.modified=false'] * len(manifests['binaries.sha256']),
            f'{name} build provenance')
    for file, names in manifests.items():
        entries = [line.split() for line in (capture / file).read_text().splitlines()]
        require(len(entries) == len(names) and {n for _, n in entries} == names and
                all(re.fullmatch('[a-f0-9]{64}', digest) for digest, _ in entries), f'{file}: incomplete provenance')
    command = [sys.executable, '-B', str(ROOT / script), str(capture)]
    require(subprocess.check_output(command).decode().strip() in page, f'{name} observations or decisions differ')
    if name == 'pulse':
        require(subprocess.check_output([*command, '--seconds']) == (capture / 'seconds.csv').read_bytes(),
                'pulse per-second outcomes differ')
        print('Replayed eight mirrored pulses, 216 scheduled bins and four paired concurrency contrasts.', flush=True)
    else:
        print('Replayed both scheduler controls, nine RPC cells and seven sets of voter deltas.', flush=True)


def check_arena(study):
    script = 'benchmarking/arena_report.py'
    require(study['protocol'] == 'docs/arena.md' and study['capture'] == 'benchmarking/data/arena-v1'
            and study['replay'] == f"python3 -B {script} {study['capture']}", 'S3NS protocol')
    capture = frozen_capture('arena-v1', study['manifest_sha256'])
    page = ROOT / study['protocol']
    rows(page)
    article = page.read_text()
    build = (capture / 'build-info.txt').read_text()
    require(all(study[k] in article for k in ('registered', 'source', 'manifest_sha256'))
            and build.count('vcs.revision=' + study['source']) == build.count('vcs.modified=false') == 3
            and build.count(': go1.27.5\n') == build.count('GOOS=linux') == build.count('GOARCH=amd64')
            == build.count('CGO_ENABLED=0') == 5
            and build.count('mod\tgo.etcd.io/etcd/server/v3\tv3.7.3') == 2, 'S3NS build provenance')
    replay = subprocess.check_output([sys.executable, '-B', str(ROOT / script), str(capture)])
    require(replay.decode().strip() in article, 'S3NS matched-work results differ')
    print('Replayed both S3NS blocks, including all scheduled slots, operation samples, faults and costs.', flush=True)


def check_zonal(study):
    script = 'benchmarking/zonal_report.py'
    require(study['protocol'] == 'docs/zonal.md' and study['capture'] == 'benchmarking/data/zonal-v1'
            and study['replay'] == f"python3 -B {script} {study['capture']}", 'three-zone protocol')
    capture = frozen_capture('zonal-v1', study['manifest_sha256'])
    article = (ROOT / study['protocol']).read_bytes()
    build = (capture / 'build-info.txt').read_text()
    require(all(study[k].encode() in article for k in ('registered', 'workload', 'source', 'manifest_sha256'))
            and build.count('vcs.revision=' + study['source']) == build.count('vcs.modified=false') == 3
            and build.count(': go1.27.5\n') == build.count('GOOS=linux') == build.count('GOARCH=amd64')
            == build.count('CGO_ENABLED=0') == 5
            and build.count('mod\tgo.etcd.io/etcd/server/v3\tv3.7.3') == 2, 'three-zone provenance')
    replay = subprocess.check_output([sys.executable, '-B', str(ROOT / script), str(capture)])
    require(b'<!-- replay:start -->\n' + replay + b'<!-- replay:end -->' in article, 'three-zone results differ')
    print('Replayed both three-zone blocks, faults and API server histories.', flush=True)


def check_registry(claims):
    registry = json.loads((ROOT / 'docs/claims.json').read_text())
    text = (ROOT / 'docs/research.md').read_text().split('## Questions and evidence\n')[1].split('\n## ')[0]
    questions = {f'Q{n}': q for n, q in re.findall(r'^(\d+)\. (.+)$', text, re.M)}
    require(registry['format'] == 1 and set(registry['questions']) == set(questions),
            'question registry differs from research protocol')
    linked, profiles, datasets = set(), set(), set()
    restart = registry['questions']['Q2']
    require(restart['restartSeeds'] == [17, 41, 97] and restart['protocol'] == 'docs/pressure.md',
            'unexpected restart experiment')
    rows(ROOT / restart['protocol'])
    require(registry['questions']['Q3']['protocol'] == 'docs/list-paired.md', 'missing LIST protocol')
    check_list_study(registry['questions']['Q3'])
    require(registry['questions']['Q3']['challenge'] == 'docs/robustness.md', 'missing crossover protocol')
    check_crossover(registry['questions']['Q3'])
    check_pressure(registry['questions']['Q3']['pressure'], restart)
    check_arena(registry['questions']['Q3']['arena'])
    check_zonal(registry['questions']['Q3']['zonal'])
    storage = restart['storage']
    require(storage['protocol'] == 'docs/compatibility.md' and storage['capture'] == 'benchmarking/data/storage-v1',
            'changed adapter protocol')
    contract = frozen_capture('storage-v1', storage['manifest_sha256'])
    inventory = storage_inventory(contract)
    report = rows(ROOT / storage['protocol'])
    require(len(report) == 23 and {row[0].strip('`') for row in report[2:]} == set(inventory)
            and all(row[2:] == ['pass', '**fail**' if row[0] == '`ClientLease`' else 'pass', 'pass']
                    for row in report[2:]), 'adapter matrix differs')
    for page in ('model/Membership.md', 'storage-bounds.md', 'mechanisms.md', 'arena-transport.md', 'zonal.md'):
        rows(ROOT / 'docs' / page)
    replay = subprocess.check_output([sys.executable, '-B', str(ROOT/'benchmarking/mechanisms.py'),
                                      str(ROOT/'benchmarking/data/arena-v1')])
    article = (ROOT/'docs/mechanisms.md').read_bytes()
    require(b'<!-- replay:start -->\n' + replay + b'<!-- replay:end -->' in article, 'mechanism evidence differs')
    for name in ('headroom', 'pulse'):
        check_renewal(name, registry['questions']['Q3'][name])
    for name, question in registry['questions'].items():
        require(question['limit'] and question['evidence'], f'{name}: missing evidence or limit')
        require(name == 'Q3' or (question['models'] and question['contrast']), f'{name}: missing comparison')
        question['question'] = questions[name]
        linked.update(question['evidence'])
        datasets.update(question.get('data', []))
        references, controls = set(question['models']), set(question['contrast'])
        require(references <= recovery.REFERENCES.keys() and
                controls <= recovery.PROFILES.keys() - recovery.REFERENCES.keys(),
                f'{name}: invalid reference or negative control')
        modules = {recovery.PROFILES[ref][0] for ref in references}
        require(all(recovery.PROFILES[c][0] in modules for c in controls), f'{name}: control lacks reference')
        profiles.update(references | controls)
    require(linked == claims.keys() and profiles == recovery.PROFILES.keys(), 'incomplete claim or profile links')
    require(datasets == {'lease-election-v1', 'list-pilot-v1', 'list-paired-v1',
                         'list-repeat-v1-s1', 'list-repeat-v1-s2', 'lease-pressure-v1', 'headroom-v1', 'pulse-v1',
                         'arena-v1', 'storage-v1', 'zonal-v1'},
            'incorrect frozen datasets')
    registry['claims'] = claims
    return registry


def required_tests():
    recovery.check_profiles()
    check_list_pilot()
    check_lease_elections()
    for page in ('README.md', 'CONTRIBUTING.md', 'docs/architecture.md',
                 'docs/model/README.md', 'docs/model/Election.md', 'docs/model/Replay.md', 'docs/headroom.md',
                 'docs/pulse.md'):
        rows(ROOT / page)
    journal = rows(ROOT / 'docs/journal.md')
    claims = [row[0].strip('*') for row in journal if row[0].startswith('**I')]
    require(len(claims) == 8 and set(claims) == INVARIANTS, 'expected unique journal claims I1–I8')
    check_tables(journal)
    evidence, tests = {}, set()
    for row in rows(ROOT / 'docs/research.md'):
        if not re.fullmatch('[ICM][0-9]+', row[0]):
            continue
        require(len(row) == 4 and row[3] and row[0] not in evidence, f'incomplete or duplicate {row[0]}')
        evidence[row[0]] = dict(package=row[1], tests=[], limit=row[3])
        require(row[1] in {'mvcc', 'server', 'internal/api/etcdserverpb', 'cmd/x-etcd-ab'}, f'unknown package: {row[1]}')
        for name in row[2].split(', '):
            require(re.fullmatch(r'`Test\w+`', name), f'{row[0]}: invalid probe {name}')
            evidence[row[0]]['tests'].append(name.strip('`'))
            tests.add((row[1], name.strip('`')))
    require(evidence.keys() == INVARIANTS | {f'C{i}' for i in range(1, 14)} | {f'M{i}' for i in range(4, 11)},
            'incomplete research evidence matrix')
    print(f'Checked I1–I8, 36 historical rows and {len(tests)} required test names.', flush=True)
    return tests, check_registry(evidence)


def run_tests(tests, output):
    names = '|'.join(sorted({name for _, name in tests}))
    packages = sorted({'./' + package for package, _ in tests})
    command = ['go', 'test', '-race', '-json', '-count=1', '-mod=readonly', '-run', f'^({names})$', *packages]
    print(' '.join(command), flush=True)
    with output.open('x') as stream:
        subprocess.run(command, cwd=ROOT, stdout=stream, check=True)
    collect_traces(output, tests)
    print(f'All {len(tests)} required local tests passed under -race.')
    return command


def collect_traces(output, tests):
    passed, events, cuts = set(), None, {}
    with output.open() as stream:
        for line in stream:
            event = json.loads(line)
            if 'Test' not in event:
                continue
            package = event['Package'].removeprefix('github.com/ameukam/x-etcd/')
            test = event['Test']
            if event['Action'] == 'pass':
                passed.add((package, test))
            if package != 'server' or event['Action'] != 'output':
                continue
            line = event['Output']
            if test == 'TestRaftSplitSchedule' and 'ELECTION_TRACE ' in line:
                require(events is None, 'duplicate election trace')
                events = json.loads(line.split('ELECTION_TRACE ', 1)[1])
            if test.startswith('TestRaftCrashWindows/') and 'RECOVERY_CUT ' in line:
                cut = test.split('/', 1)[1]
                require(cut not in cuts, f'duplicate recovery cut {cut}')
                cuts[cut] = json.loads(line.split('RECOVERY_CUT ', 1)[1])
    snapshots = {'local/before', 'local/torn', 'local/complete', 'incoming/header', 'incoming/body',
                 'incoming/last-byte', 'incoming/complete', 'append/torn', 'append/complete'}
    required = tests | {('server', f'TestRaftSnapshotCuts/{name}') for name in snapshots}
    required.update(('server', f'TestRaftCrashWindows/{name}') for name in cuts)
    required.update(('server', f'TestRaftRestartHistory/seed-{seed}') for seed in (17, 41, 97))
    required.update(('mvcc', f'TestApplyBatchInsertThenCompare/match={value}') for value in ('true', 'false'))
    required.update(('server', f'TestRevokedLeaseAttachment/members={n}') for n in (1, 3))
    required.update(('server', f'TestArenaMechanismPebbleRotation/bytes-{size}-seeds-{seeds}')
                    for size in (256, 20480, 102400) for seeds in ((16,) if size == 256 else (16, 17)))
    require(not required - passed, f'missing or skipped tests: {sorted(required - passed)}')
    recovery.observations(output.parent, events, cuts)


ADAPTER_CASES = {
    'RunTestGuaranteedUpdate', 'RunTestGuaranteedUpdateWithTTL',
    'RunTestGuaranteedUpdateChecksStoredData', 'RunTestGuaranteedUpdateWithConflict',
    'RunTestGuaranteedUpdateWithSuggestionAndConflict', 'ClientRevisionConflict',
}


def adapter_results(path):
    suite = 'TestUpstreamGuaranteedUpdateSuite'
    passed = []
    with path.open() as stream:
        for line in stream:
            event = json.loads(line)
            name = event.get('Test', '')
            require(event['Action'] not in ('skip', 'fail'), f'{path.name}: {name} did not pass')
            if event['Action'] == 'pass' and name.startswith(suite + '/') and name.count('/') == 1:
                passed.append(name.split('/')[1])
    require(sorted(passed) == sorted(ADAPTER_CASES), f'{path.name}: incomplete storage contract')
    return passed


def storage_inventory(capture, output=None):
    suite = 'TestUpstreamStorageSuite'
    header, *entries = (capture/'inventory.tsv').read_text().splitlines()
    require(header == 'name\tupstream\tbefore\tcorrected', 'invalid adapter inventory')
    cases = []
    for line in entries:
        name, control, before, corrected = line.split('\t')
        changed = name in (suite, suite+'/ClientLease')
        require((name == suite or name.startswith(suite+'/')) and control == corrected == 'pass'
                and before == ('fail' if changed else 'pass'), f'unexpected result: {name}')
        cases.append(name)
    direct = [name.split('/')[1] for name in cases if name.count('/') == 1]
    require(len(cases) == len(set(cases)) == 120 and len(direct) == 21 and suite in cases and 'ClientLease' in direct,
            'incomplete storage adapter inventory')
    if output:
        with output.open() as stream:
            observed = [e['Test'] for e in map(json.loads, stream) if e['Action'] == 'pass'
                        and e.get('Test', '').split('/')[0] == suite]
        require(sorted(observed) == sorted(cases), 'nested storage contract changed')
    return direct


def run_adapter(directory):
    command = ['go', 'test', '-mod=readonly', '-json', '-count=1',
               '-run', '^TestUpstream(GuaranteedUpdate|Storage)Suite$', '.']
    output = directory / 'kubernetes.jsonl'
    # Always build this snapshot. An inherited binary may contain different code.
    env = os.environ.copy()
    env.pop('XETCD_BIN', None)
    with output.open('x') as stream:
        subprocess.run(command, cwd=ROOT / 'tools/k8s-conformance', env=env, stdout=stream, check=True)
    passed = adapter_results(output) + storage_inventory(ROOT/'benchmarking/data/storage-v1', output)
    return dict(command=command, module='tools/k8s-conformance', log=output.name, passed=passed)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', type=Path, metavar='NEW_JSONL_FILE', help='execute the evidence matrix')
    args = parser.parse_args()
    try:
        probes, registry = required_tests()
        if args.run:
            registry['command'] = run_tests(probes, args.run)
            registry['adapter'] = run_adapter(args.run.parent)
            registry['tests'] = args.run.name
            registry['observations'] = 'Observations.tla'
            registry['witnesses'] = 'counterexamples.json'
            registry['experiments'] = recovery.replay(args.run.parent)
            with (args.run.parent / 'manifest.json').open('x') as stream:
                json.dump(registry, stream, indent=2)
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        sys.exit(f'Research validation failed: {error}')
