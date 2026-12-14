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

"""One fixed, synthetic crossover. Run only on the four isolated research guests."""

from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time

import apiserver
from run import BACKENDS, ENV, FLAGS, dump, elapsed, environment, field, snapshot, utc

DRIVER = '10.219.97.5'
VOTERS = ['10.219.97.'+str(i) for i in (2, 3, 4)]
ENDPOINTS = [ip+':2379' for ip in VOTERS]
PORT = 9444
FAULTS = ('leader', 'slow', 'quorum', 'restart')


def schedule():
    pairs = [('pressure', 256), ('pressure', 512), ('sustain', 256), ('delay', 256)]
    pairs.extend(('sizes', n) for n in (256, 2048, 20480, 102400))
    pairs.extend((case, 0) for case in ('renew', *FAULTS))
    pairs.extend([('shift', 20480), ('shift', 102400)])
    first = [dict(block=1, case=case, arg=arg, backend=backend)
             for i, (case, arg) in enumerate(pairs) for backend in BACKENDS[::1 if i%2 == 0 else -1]]
    return first + [dict(cell, block=2) for cell in reversed(first)] + [
        dict(block=3, case='api', arg=0, backend=b) for b in BACKENDS]


def command(cell, i):
    upstream = cell['backend'] == 'etcd'
    peers = ','.join(f'n{j+1}=http://{ip}:2380' if upstream else f'{j+1}=n{j+1}={ip}:2380'
                     for j, ip in enumerate(VOTERS))
    ep, peer = ENDPOINTS[i], VOTERS[i]+':2380'
    binary = cell['backend'] + ('-delay' if cell['case'] == 'delay' else '')
    args = [binary, f'--name=n{i+1}', '--data-dir=data', '--initial-cluster='+peers, *FLAGS]
    if upstream:
        args += ['--listen-client-urls=http://'+ep, '--advertise-client-urls=http://'+ep,
                 '--listen-peer-urls=http://'+peer, '--initial-advertise-peer-urls=http://'+peer,
                 '--initial-cluster-state=new', '--snapshot-count=10000', '--log-level=error']
    else:
        args += [f'--member-id={i+1}', '--cluster-id=999', '--backend=pebble', '--insecure-peer',
                 '--listen-client-urls='+ep, '--listen-peer-urls='+peer, '--listen-metrics-urls=127.0.0.1:2381']
    return args


def sample(pid):
    os.sync()
    status = Path(f'/proc/{pid}/status').read_text()
    return dict(snapshot(pid), anon_kib=field(status, 'RssAnon'), file_kib=field(status, 'RssFile'))


def guest():
    details = environment()
    for name in ('zones.py', 'apiserver.py'):
        details['sha256'][name] = hashlib.sha256(Path(name).read_bytes()).hexdigest()
    details.pop('resources')  # The single-host measurement boundaries are not used here.
    return details


def serve(ip):
    # Dedicated unpeered VPC: only the fixed driver /32 can reach this port.
    # One connection, no command interpreter, file paths or PIDs from the peer.
    me = VOTERS.index(ip)
    with socket.socket() as sock:
        sock.settimeout(900)
        sock.bind((ip, PORT))
        sock.listen(1)
        conn, (source, _) = sock.accept()
    with conn, conn.makefile('rb') as stream:
        if source != DRIVER:
            raise PermissionError('foreign controller')
        conn.settimeout(360)
        conn.sendall(dump(guest()).encode())
        for index, cell in enumerate(schedule()):
            args = command(cell, me)
            with tempfile.TemporaryDirectory() as work, tempfile.TemporaryFile() as logs:
                proc = None
                paused = False
                started = False
                try:
                    while True:
                        message = stream.readline(128)
                        if not message:
                            return
                        number, op = json.loads(message)
                        if number != index:
                            raise ValueError('out-of-order control')
                        reply = {}
                        if proc is not None and proc.poll() is not None and op != 'stop':
                            raise RuntimeError(f'unexpected server exit {proc.returncode}')
                        if op == 'start' and proc is None and (not started or cell['case'] == 'restart'):
                            proc = subprocess.Popen(args, executable=Path.cwd()/args[0], cwd=work, env=ENV,
                                                    stdin=subprocess.DEVNULL, stdout=logs, stderr=subprocess.STDOUT)
                            started = True
                            reply = dict(command=args)
                        elif op == 'sample' and proc:
                            reply = sample(proc.pid)
                        elif op == 'kill' and proc and cell['case'] in ('leader', 'restart'):
                            proc.kill()
                            if proc.wait(10) != -signal.SIGKILL:
                                raise RuntimeError('kill not observed')
                            proc = None
                        elif op == 'pause' and proc and cell['case'] in ('slow', 'quorum') and not paused:
                            proc.send_signal(signal.SIGSTOP)
                            until = time.monotonic()+2
                            while not any(s.startswith('State:\tT') for s in Path(f'/proc/{proc.pid}/status').read_text().splitlines()):
                                if time.monotonic() > until:
                                    raise TimeoutError('pause not observed')
                                time.sleep(.001)
                            paused = True
                        elif op == 'resume' and paused:
                            proc.send_signal(signal.SIGCONT)
                            paused = False
                        elif op == 'stop':
                            if proc:
                                if paused:
                                    proc.send_signal(signal.SIGCONT)
                                if proc.poll() is not None:
                                    reply['unexpected_exit'] = proc.returncode
                                else:
                                    proc.terminate()
                                    try:
                                        code = proc.wait(20)
                                    except subprocess.TimeoutExpired:
                                        proc.kill()
                                        code = proc.wait()
                                    if code not in (0, -signal.SIGTERM):
                                        reply['unexpected_exit'] = code
                            if cell['case'] == 'delay':
                                logs.seek(0)
                                reply['delay'] = any(b'arena: delayed WAL sync' in line for line in logs)
                            if 'unexpected_exit' in reply:
                                logs.seek(max(0, logs.seek(0, 2)-2048))
                                print(logs.read().decode(errors='replace'), flush=True)
                        else:
                            raise ValueError('unsafe control transition')
                        conn.sendall(dump(reply).encode())
                        if op == 'stop':
                            break
                finally:
                    if proc and proc.poll() is None:
                        proc.kill()
                        proc.wait()


def connect(stack, info):
    peers = {}
    until = time.monotonic()+600
    for ep, ip in zip(ENDPOINTS, VOTERS):
        while True:
            try:
                conn = socket.create_connection((ip, PORT), timeout=5, source_address=(DRIVER, 0))
                break
            except (ConnectionRefusedError, TimeoutError):
                if time.monotonic() >= until:
                    raise TimeoutError('voter setup timeout')
                time.sleep(1)
        stack.enter_context(conn)
        conn.settimeout(60)
        stream = stack.enter_context(conn.makefile('rb'))
        peers[ep] = conn, stream
        info[ep] = json.loads(stream.readline(65536))
        if info[ep]['sha256'] != info['driver']['sha256']:
            raise ValueError('guest digest mismatch')
    return peers


class Cell:
    def __init__(self, peers, number, row):
        self.peers = peers
        self.number = number
        self.row = row

    def control(self, op, targets=ENDPOINTS):
        for ep in targets:
            self.peers[ep][0].sendall(dump([self.number, op]).encode())
        answers = {ep: json.loads(self.peers[ep][1].readline(65536)) for ep in targets}
        self.row['actions'].append([op, answers])
        return answers

    def client(self, mode, *args, eps=ENDPOINTS):
        command = ['./arena', 'zonal', mode, ','.join(eps), *map(str, args)]
        start = time.monotonic_ns()
        p = subprocess.run(command, env=ENV, capture_output=True, timeout=160)
        trace = dict(command=command, elapsed_us=elapsed(start), exit=p.returncode)
        self.row['clients'].append(trace)
        if not p.stdout:
            print(p.stderr[-1024:], flush=True)
            raise ValueError(f'{mode} no response: {p.returncode}')
        trace.update(json.loads(p.stdout))
        if p.returncode or trace.get('error'):
            raise ValueError(f"{mode}: {trace.get('error', p.returncode)}")
        return trace

    def fault(self, case):
        r = self.row['fault'] = {}
        seed = self.client('seed')
        leader = seed['leader']
        followers = [e for e in ENDPOINTS if e != leader]
        targets = {'leader': [leader], 'restart': ENDPOINTS, 'slow': followers[:1], 'quorum': followers}[case]
        live = ENDPOINTS if case in ('restart', 'quorum') else [ep for ep in ENDPOINTS if ep not in targets]
        start = time.monotonic_ns()
        if case in ('leader', 'restart'):
            self.control('kill', targets)
            if case == 'restart':
                self.control('start')
        else:
            self.control('pause', targets)
            stopped = time.monotonic_ns()
            if case == 'quorum':
                self.client('minority', eps=[leader])
                self.control('resume', targets)
                r['resumed_us'] = elapsed(start)
        ack = self.client('verify', eps=live)['result']
        r['verify_us'] = elapsed(start)
        if case == 'slow':
            time.sleep(max(0, 2 - elapsed(stopped)/1e6))
            r['paused_us'] = elapsed(stopped)
            self.control('resume', targets)
        check = self.client('check', eps=live if case == 'leader' else ENDPOINTS)['result']
        if not (seed['result']['revision'] == ack['before'] == check['before'] < check['after'] == ack['after'] == ack['revision']):
            raise ValueError('changed acknowledged revision')
        if case == 'quorum':
            self.client('resolve')

    def run(self):
        case, arg = self.row['case'], self.row['arg']
        self.control('start')
        before = self.client('ready')
        connects = self.row['connect_us'] = {}
        for ip in VOTERS:
            start = time.monotonic_ns()
            with socket.create_connection((ip, 2379), 2):
                connects[ip] = elapsed(start)
        if case in FAULTS:
            self.fault(case)
        elif case == 'api':
            self.row['api'] = {}
            apiserver.exercise(ENDPOINTS, self.row['api'])
        else:
            self.control('sample')
            if case in ('delay', 'pressure'):
                work = self.client('pressure', arg, 6500)
            elif case in ('sizes', 'shift'):
                work = self.client(case, arg)
            else:
                work = self.client(case)
            self.control('sample')
            after = self.client('ready')
            if len({(c['leader'], c['term']) for c in (before, work, after)}) != 1:
                raise ValueError('unstable leader or term')


def acquire(out):
    out.mkdir()
    plan = schedule()
    (out/'plan.json').write_text(dump(plan))
    info = dict(driver=guest(), started=utc(), attempted=0, failed=0)
    with Path('kube-apiserver').open('rb') as f:
        info['api_sha256'] = hashlib.file_digest(f, 'sha256').hexdigest()
    with ExitStack() as stack, (out/'results.jsonl').open('x') as raw:
        peers = connect(stack, info)
        (out/'environment.json').write_text(dump(info))
        for n, treatment in enumerate(plan):
            row = dict(treatment, started=utc(), clients=[], actions=[], error='')
            cell = Cell(peers, n, row)
            print(n, row['started'], treatment, flush=True)
            try:
                cell.run()
            except (RuntimeError, ValueError, KeyError, OSError, subprocess.SubprocessError) as e:
                row['error'] = f'{type(e).__name__}: {e}'[:500]
            finally:
                try:
                    stopped = cell.control('stop')
                    if any('unexpected_exit' in s or not s.get('delay', True) for s in stopped.values()):
                        row['error'] += ' invalid stop or missing WAL marker'
                except (ValueError, OSError) as exc:
                    row['error'] += f' control lost: {exc}'
                    raise
                finally:
                    row['finished'] = utc()
                    raw.write(dump(row))
                    raw.flush()
                    info['attempted'] += 1
                    if row['error']:
                        print('FAILED', row['error'], flush=True)
                        info['failed'] += 1
                    info['finished'] = utc()
                    (out/'environment.json').write_text(dump(info))
    return int(bool(info['failed']))


if __name__ == '__main__':
    if sys.argv[1] == DRIVER:
        sys.exit(acquire(Path(sys.argv[2])))
    serve(sys.argv[1])
