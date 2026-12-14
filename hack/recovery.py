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

"""Replay the x-etcd recovery model with the pinned, local TLC binary."""

from hashlib import sha256
import os
from pathlib import Path
import re
import subprocess
import tempfile

MODEL = Path(__file__).resolve().parents[1] / 'docs/model'
JAR_SHA256 = '936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88'
REFERENCES = {'Recovery': 'Converges', 'Held': 'CompletesOrHolds'}
FAULTS = {'EarlyCommit': 'Durable', 'EarlyTrim': 'Durable', 'Reuse': 'Correlated',
          'SplitMarker': 'Atomic', 'BlindCAS': 'Ordered', 'StaleValue': 'Visible'}
PROFILES = [*REFERENCES, *FAULTS, 'MissingWitness']


def check_profiles():
    # Fairness can change without changing the state graph. Check the actual
    # specification and all selected predicates, not just TLC's return code.
    if {p.stem for p in MODEL.glob('*.cfg')} != set(PROFILES):
        raise ValueError('recovery configurations and expected outcomes differ')
    for name in PROFILES:
        spec = 'NoWitness' if name in ('Held', 'MissingWitness') else 'Spec'
        fault = name if name in FAULTS else 'None'
        expected = [f'SPECIFICATION {spec}', f'CONSTANT Fault = "{fault}"']
        if name in REFERENCES:
            expected += ['INVARIANTS Durable Atomic Ordered Correlated Visible',
                         f'PROPERTY {REFERENCES[name]}']
        elif name in FAULTS:
            expected.append(f'INVARIANT {FAULTS[name]}')
        else:
            expected.append('PROPERTY Converges')
        if (MODEL / f'{name}.cfg').read_text().split() != ' '.join(expected).split():
            raise ValueError(f'{name}: unexpected specification, fault or checks')


def replay(output):
    jar = Path(os.environ.get('TLA_JAR', '')).resolve()
    if not jar.is_file() or sha256(jar.read_bytes()).hexdigest() != JAR_SHA256:
        raise ValueError('set TLA_JAR to the pinned TLC v1.7.4 jar; see CONTRIBUTING.md')
    with tempfile.TemporaryDirectory() as work, (output / 'model.tsv').open('x') as table:
        print('configuration\texit\toutcome\tgenerated\tdistinct\tdepth', file=table)
        for name in PROFILES:
            path = output / f'{name}.log'
            with path.open('x') as log:
                code = subprocess.run([
                    'java', '-XX:+UseParallelGC', '-Xmx512m', '-cp', str(jar), 'tlc2.TLC',
                    '-workers', '1', '-fp', '0', '-seed', '1', '-metadir', str(Path(work) / name),
                    '-config', f'{name}.cfg', 'Recovery.tla',
                ], cwd=MODEL, stdout=log, stderr=subprocess.STDOUT, check=False).returncode
            text = path.read_text()
            counts = ['-', '-', '-']
            if name in REFERENCES:
                success = 'Model checking completed. No error has been found.'
                graph = re.search(r'^(\d+) states generated, (\d+) distinct states found, 0 states left on queue\.', text, re.M)
                depth = re.search(r'The depth of the complete state graph search is (\d+)\.', text)
                if code or success not in text or not graph or not depth:
                    raise ValueError(f'{name}: incomplete reference graph; inspect {path}')
                counts = [*graph.groups(), depth[1]]
                row = f'| {name} | ' + ' | '.join(counts) + ' |'
                if row not in (MODEL / 'README.md').read_text():
                    raise ValueError(f'{name}: graph differs from reported results: {row}')
                outcome = REFERENCES[name]
            else:
                outcome = FAULTS.get(name, 'Converges')
                expected = (12, f'Error: Invariant {outcome} is violated.') if name in FAULTS else (
                    13, 'Error: Temporal properties were violated.')
                if code != expected[0] or expected[1] not in text or 'State 1:' not in text:
                    raise ValueError(f'{name}: missing expected {outcome} counterexample; inspect {path}')
            print(name, code, outcome, *counts, sep='\t', file=table, flush=True)
    print(f'TLC: {len(REFERENCES)} completed reference checks, {len(PROFILES)-len(REFERENCES)} expected violations.')
