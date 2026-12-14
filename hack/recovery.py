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

"""Replay x-etcd's recovery and election projections with the pinned local TLC."""

from hashlib import sha256
import os
from pathlib import Path
import re
import subprocess
import tempfile

MODEL = Path(__file__).resolve().parents[1] / 'docs/model'
JAR_SHA256 = '936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88'
RECOVERY = 'Durable Atomic Ordered Correlated Visible'
ELECTION = 'OneVote ElectionSafe'
# Module, behavior specification, injected fault, invariants, temporal property.
# References check both safety and progress; controls isolate a single failure.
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
}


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


def replay(output):
    jar = Path(os.environ.get('TLA_JAR', '')).resolve()
    if not jar.is_file() or sha256(jar.read_bytes()).hexdigest() != JAR_SHA256:
        raise ValueError('set TLA_JAR to the pinned TLC v1.7.4 jar; see CONTRIBUTING.md')
    with tempfile.TemporaryDirectory() as work, (output / 'model.tsv').open('x') as table:
        print('configuration\texit\toutcome\tgenerated\tdistinct\tdepth', file=table)
        references = 0
        for name, (module, _, _, invariants, temporal) in PROFILES.items():
            path = output / f'{name}.log'
            with path.open('x') as log:
                code = subprocess.run([
                    'java', '-XX:+UseParallelGC', '-Xmx512m', '-cp', str(jar), 'tlc2.TLC',
                    '-workers', '1', '-fp', '0', '-seed', '1', '-metadir', str(Path(work) / name),
                    '-config', f'{name}.cfg', f'{module}.tla',
                ], cwd=MODEL, stdout=log, stderr=subprocess.STDOUT, check=False).returncode
            text = path.read_text()
            counts = ['-', '-', '-']
            outcome = temporal or invariants
            if temporal and invariants:
                references += 1
                success = 'Model checking completed. No error has been found.'
                graph = re.search(r'^(\d+) states generated, (\d+) distinct states found, 0 states left on queue\.', text, re.M)
                depth = re.search(r'The depth of the complete state graph search is (\d+)\.', text)
                if code or success not in text or not graph or not depth:
                    raise ValueError(f'{name}: incomplete reference graph; inspect {path}')
                counts = [*graph.groups(), depth[1]]
                row = f'| {name} | ' + ' | '.join(counts) + ' |'
                report = 'README.md' if module == 'Recovery' else 'Election.md'
                if row not in (MODEL / report).read_text():
                    raise ValueError(f'{name}: graph differs from reported results: {row}')
            else:
                expected = (12, f'Error: Invariant {outcome} is violated.') if invariants else (
                    13, 'Error: Temporal properties were violated.')
                if code != expected[0] or expected[1] not in text or 'State 1:' not in text:
                    raise ValueError(f'{name}: missing expected {outcome} counterexample; inspect {path}')
            print(name, code, outcome, *counts, sep='\t', file=table, flush=True)
    print(f'TLC: {references} completed reference checks, {len(PROFILES)-references} expected violations.')
