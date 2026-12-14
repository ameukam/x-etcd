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

"""Replay x-etcd's bounded models with the pinned local TLC."""

from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

MODEL = Path(__file__).resolve().parents[1] / 'docs/model'
JAR_SHA256 = '936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88'
RECOVERY = 'Durable Atomic Ordered Correlated Visible'
ELECTION = 'OneVote ElectionSafe'
MEMBERSHIP = 'Serialized Quorate Overlap Consistent Visible'
# Module, behavior specification, injected fault, invariants, temporal property.
# Replay checks finite prefixes, not progress under arbitrary continuations.
REFERENCES = {'Recovery': 'README.md', 'Held': 'README.md', 'ElectionSafety': 'Election.md',
              'ElectionProgress': 'Election.md', 'Replay': 'Replay.md',
              'MembershipSafety': 'Membership.md', 'MembershipProgress': 'Membership.md'}
PROFILES = {
    'Recovery': ('Recovery', 'Spec', 'None', RECOVERY, 'Converges'),
    'Held': ('Recovery', 'NoWitness', 'None', RECOVERY, 'CompletesOrHolds'),
    'EarlyCommit': ('Recovery', 'Spec', 'EarlyCommit', 'Durable', ''),
    'EarlyTrim': ('Recovery', 'Spec', 'EarlyTrim', 'Durable', ''),
    'Reuse': ('Recovery', 'Spec', 'Reuse', 'Correlated', ''),
    'SplitMarker': ('Recovery', 'Spec', 'SplitMarker', 'Atomic', ''),
    'BlindCAS': ('Recovery', 'Spec', 'BlindCAS', 'Ordered', ''),
    'StaleValue': ('Recovery', 'Spec', 'StaleValue', 'Visible', ''),
    'MissingWitness': ('Recovery', 'NoWitness', 'None', '', 'Converges'),
    'ElectionSafety': ('Election', 'Safety', 'None', ELECTION, 'TermMonotone'),
    'ElectionProgress': ('Election', 'Progress', 'None', ELECTION, 'Converges'),
    'ElectionLostVote': ('Election', 'Safety', 'LostVote', 'ElectionSafe', ''),
    'ElectionSplit': ('Election', 'WeakProgress', 'None', '', 'Converges'),
    'ElectionDeadline': ('Election', 'Progress', 'None', 'ByDeadline', ''),
    'ElectionStatus': ('Election', 'Progress', 'None', 'SingleReport', ''),
    'Replay': ('Replay', 'Spec', 'None', 'ElectionMatch RecoveryMatch', ''),
    'NoGrant': ('Replay', 'Spec', 'NoGrant', 'ElectionMatch', ''),
    'LostPut': ('Replay', 'Spec', 'LostPut', 'RecoveryMatch', ''),
    'MembershipSafety': ('Membership', 'Safety', 'None', MEMBERSHIP, ''),
    'MembershipProgress': ('Membership', 'Progress', 'None', MEMBERSHIP, 'Completes'),
    'MembershipSkip': ('Membership', 'Safety', 'Skip', 'Overlap', ''),
    'MembershipMinority': ('Membership', 'Safety', 'Minority', 'Quorate', ''),
    'MembershipForget': ('Membership', 'Safety', 'Forget', 'Serialized', ''),
    'MembershipEarly': ('Membership', 'Safety', 'Early', 'Visible', ''),
    'MembershipIsolated': ('Membership', 'NoHeal', 'None', '', 'Completes'),
    'MembershipAbandon': ('Membership', 'NoProbe', 'None', '', 'Completes'),
}
# Ordered subsequences, not exact schedules. In particular, both temporal
# controls fail Completes, but must exhibit different causes of the stall.
MEMBERSHIP_WITNESSES = {
    'MembershipSkip': ('Commit', 'Apply'),
    'MembershipMinority': ('Replicate', 'Commit'),
    'MembershipForget': ('Submit', 'Crash', 'Restart', 'Submit'),
    'MembershipEarly': ('Apply', 'Reply'),
    'MembershipIsolated': ('Partition', 'Stuttering'),
    'MembershipAbandon': ('Store', 'Lose', 'Stuttering'),
}


def check_membership_witness(name, text):
    steps = iter(re.findall(r'^State \d+: <?(\w+)', text, re.M))
    for action in MEMBERSHIP_WITNESSES[name]:
        if action not in steps:
            raise ValueError(f'{name}: missing or out-of-order {action} in counterexample')


def check_profiles():
    # Fairness can change without changing the state graph. Check the actual
    # specification and all selected predicates, not just TLC's return code.
    if {p.stem for p in MODEL.glob('*.cfg')} != set(PROFILES):
        raise ValueError('model configurations and expected outcomes differ')
    if {p.stem for p in MODEL.glob('*.tla')} != {p[0] for p in PROFILES.values()}:
        raise ValueError('model modules and configured modules differ')
    for name, (_, spec, fault, invariants, temporal) in PROFILES.items():
        expected = [f'SPECIFICATION {spec}', f'CONSTANT Fault = "{fault}"']
        if invariants:
            keyword = 'INVARIANTS' if ' ' in invariants else 'INVARIANT'
            expected.append(f'{keyword} {invariants}')
        if temporal:
            expected.append(f'PROPERTY {temporal}')
        if (MODEL / f'{name}.cfg').read_text().split() != ' '.join(expected).split():
            raise ValueError(f'{name}: unexpected specification, fault or checks')


def trace_literal(value):
    """Emit only data constructors. Never interpret a test log as TLA+ source."""
    if isinstance(value, dict) and all(re.fullmatch(r'[a-z]+', key) for key in value):
        return '[' + ', '.join(f'{key} |-> {trace_literal(v)}' for key, v in value.items()) + ']'
    if isinstance(value, list):
        return '<<' + ', '.join(trace_literal(v) for v in value) + '>>'
    if isinstance(value, bool):
        return 'TRUE' if value else 'FALSE'
    if type(value) is int and 0 <= value <= 2**31 - 1:
        return str(value)
    if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9_]+', value):
        return f'"{value}"'
    raise ValueError(f'unsupported observation: {value!r}')


def observations(output, events, cuts):
    expected = {'before_sync', 'synced', 'replicated', 'committed', 'saved',
                'staged', 'published', 'acknowledged', 'durable'}
    if set(cuts) != expected or any(v['cut'] != k for k, v in cuts.items()):
        raise ValueError('incomplete or misattributed recovery windows')
    if not isinstance(events, list) or events.count('Retry') != 2 or events[-1] != 'Announce':
        raise ValueError('expected two split rounds followed by announcement')
    report = (MODEL / 'Replay.md').read_text()
    for cut, record in cuts.items():
        images = ' | '.join(str(record[stage]['through']) for stage in ('live', 'disk', 'local', 'final'))
        witness = 'yes' if record['witness'] else 'no'
        if f'| {cut} | {images} | {witness} |' not in report:
            raise ValueError(f'{cut}: observed cut differs from replay report')
    with (output / 'Observations.tla').open('x') as source:
        print('---- MODULE Observations ----', file=source)
        print('Events ==', trace_literal(events), file=source)
        print('Cuts ==', trace_literal(list(cuts.values())), file=source)
        print('====', file=source)


def run_model(jar, output, work, name):
    module = PROFILES[name][0]
    with (output / f'{name}.log').open('x') as log:
        return subprocess.run([
            'java', '-XX:+UseParallelGC', '-Xmx512m', f'-DTLA-Library={output.resolve()}',
            '-cp', str(jar), 'tlc2.TLC', '-workers', '1', '-fp', '0', '-seed', '1',
            '-metadir', str(Path(work) / name), '-config', f'{name}.cfg', f'{module}.tla',
        ], cwd=MODEL, stdout=log, stderr=subprocess.STDOUT, check=False).returncode


def replay(output):
    jar = Path(os.environ.get('TLA_JAR', '')).resolve()
    if not jar.is_file() or sha256(jar.read_bytes()).hexdigest() != JAR_SHA256:
        raise ValueError('set TLA_JAR to the pinned TLC v1.7.4 jar; see CONTRIBUTING.md')
    with tempfile.TemporaryDirectory() as work, (output / 'model.tsv').open('x') as table:
        print('configuration\texit\toutcome\tgenerated\tdistinct\tdepth', file=table)
        results, counterexamples = {}, {}
        for name, (module, spec, fault, invariants, temporal) in PROFILES.items():
            path = output / f'{name}.log'
            code = run_model(jar, output, work, name)
            text = path.read_text()
            results[name] = dict(module=module, specification=spec, fault=fault, log=path.name,
                                 exit=code, invariants=invariants.split(), temporal=temporal or None)
            counts = ['-', '-', '-']
            outcome = temporal or invariants
            if name in REFERENCES:
                success = 'Model checking completed. No error has been found.'
                graph = re.search(r'^(\d+) states generated, (\d+) distinct states found, 0 states left on queue\.', text, re.M)
                depth = re.search(r'The depth of the complete state graph search is (\d+)\.', text)
                if code or success not in text or not graph or not depth:
                    raise ValueError(f'{name}: incomplete reference graph; inspect {path}')
                counts = [*graph.groups(), depth[1]]
                row = f'| {name} | ' + ' | '.join(counts) + ' |'
                report = REFERENCES[name]
                if row not in (MODEL / report).read_text():
                    raise ValueError(f'{name}: graph differs from reported results: {row}')
            else:
                expected = (12, f'Error: Invariant {outcome} is violated.') if invariants else (
                    13, 'Error: Temporal properties were violated.')
                if code != expected[0] or expected[1] not in text or 'State 1:' not in text:
                    raise ValueError(f'{name}: missing expected {outcome} counterexample; inspect {path}')
                if module == 'Membership':
                    check_membership_witness(name, text)
                counterexamples[name] = dict(property=outcome, exit=code, log=path.name,
                                             states=len(re.findall(r'^State \d+: <', text, re.M)),
                                             sha256=sha256(text.encode()).hexdigest())
            print(name, code, outcome, *counts, sep='\t', file=table, flush=True)
    with (output / 'counterexamples.json').open('x') as stream:
        json.dump(counterexamples, stream, indent=2)
    print(f'TLC: {len(REFERENCES)} completed reference checks, {len(counterexamples)} expected violations.')
    return results
