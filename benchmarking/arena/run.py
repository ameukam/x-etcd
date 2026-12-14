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

"""Run the fixed arena plan on a disposable Linux VM, next to the five binaries."""

import argparse
import errno
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import socket
import subprocess
import sys
import tempfile
import time


ENV = {'GOMAXPROCS': '4'}
BACKENDS = ('etcd', 'x-etcd')
FLAGS = ['--heartbeat-interval=100', '--election-timeout=1000', '--quota-backend-bytes=8589934592']


def schedule():
    pairs = [('pressure', width, rate, 0) for width in (32, 64, 128, 256, 512)
             for rate in (1000, 3250, 6500, 9000, 12000)]
    pairs.extend(('sizes', 0, 0, size) for size in (256, 2048, 20480, 102400))
    pairs.extend([('delay', 256, 6500, 0), ('leader', 0, 0, 0), ('slow', 0, 0, 0), ('restart', 0, 0, 0)])
    first = [dict(block=1, case=case, width=width, rate=rate, size=size, backend=backend)
             for i, (case, width, rate, size) in enumerate(pairs)
             for backend in (BACKENDS if i % 2 == 0 else reversed(BACKENDS))]
    return first + [dict(cell, block=2) for cell in reversed(first)]


def field(text, name):
    for line in text.splitlines():
        if line.startswith(name + ':'):
            return int(line.split()[1])
    raise ValueError(f'missing {name}')


def parse_proc(stat, io, status):
    # The comm (field 2) can itself contain spaces and closing parentheses.
    fields = stat.rsplit(')', 1)[1].split()
    return dict(cpu_ticks=int(fields[11]) + int(fields[12]),  # utime + stime
                write_bytes=field(io, 'write_bytes'), peak_rss_kib=field(status, 'VmHWM'))


def snapshot(pid):
    root = Path('/proc') / str(pid)
    return parse_proc(*((root / name).read_text() for name in ('stat', 'io', 'status')))


def totals(servers, hz):
    ticks = writes = 0
    peaks = {}
    for server in servers:
        # A restarted child has no pre-existing CPU or I/O to subtract.
        before = server['before'] or dict(cpu_ticks=0, write_bytes=0)
        after = server['after']
        cpu = after['cpu_ticks'] - before['cpu_ticks']
        written = after['write_bytes'] - before['write_bytes']
        if cpu < 0 or written < 0:
            raise ValueError('server counter moved backwards')
        server.update(cpu_s=cpu / hz, write_bytes=written)
        ticks += cpu
        writes += written
        ep = server['endpoint']
        peaks[ep] = max(peaks.get(ep, 0), after['peak_rss_kib'])
    return dict(cpu_s=ticks / hz, write_bytes=writes, peak_rss_kib=sum(peaks.values()))


def commands(cell, base):
    upstream = cell['backend'] == 'etcd'
    binary = './' + cell['backend'] + ('-delay' if cell['case'] == 'delay' else '')
    ports = {i: base + 3 * (i - 1) for i in (1, 2, 3)}
    peers = {i: f'127.0.0.1:{port+1}' for i, port in ports.items()}
    cluster = ','.join(f'n{i}=http://{ep}' if upstream else f'{i}=n{i}={ep}' for i, ep in peers.items())
    members = {}
    for i, port in ports.items():
        ep, peer = f'127.0.0.1:{port}', peers[i]
        args = [binary, f'--name=n{i}', f'--data-dir=n{i}', f'--initial-cluster={cluster}', *FLAGS]
        if upstream:
            args.extend([f'--listen-client-urls=http://{ep}', f'--advertise-client-urls=http://{ep}',
                         f'--listen-peer-urls=http://{peer}', f'--initial-advertise-peer-urls=http://{peer}',
                         '--initial-cluster-state=new', '--snapshot-count=10000', '--log-level=error'])
        else:
            args.extend([f'--member-id={i}', '--cluster-id=999', '--backend=pebble', '--insecure-peer',
                         f'--listen-client-urls={ep}', f'--listen-peer-urls={peer}',
                         f'--listen-metrics-urls=127.0.0.1:{port+2}'])
        members[ep] = args
    return members


def utc():
    return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())


def elapsed(start):
    return (time.monotonic_ns() - start + 999) // 1000


def tail(log, root):
    log.seek(max(0, log.seek(0, os.SEEK_END) - 2048))
    text = log.read().decode(errors='replace')
    return text.replace(str(root.absolute()), '<data>').replace(str(Path.cwd()), '<work>')


def failure(row, error):
    text = error.strerror if isinstance(error, OSError) else str(error)
    message = f'{type(error).__name__}: {text}' if isinstance(error, BaseException) else text
    row['error'] = (row['error'] + '; ' if row['error'] else '') + message[:2048]


class Cluster:
    def __init__(self, root, row, base):
        self.root = root
        self.row = row
        self.base = base
        self.live = {}
        self.logs = {}
        self.servers = row['resources']['servers']
        row['commands'] = commands(row, base)

    def start(self, restart=False):
        # Distinct unprivileged ports for each cell. Never probe an existing
        # service with the benchmark client or attempt to terminate it.
        for port in range(self.base, self.base + 9):
            with socket.socket() as sock:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                sock.bind(('127.0.0.1', port))
        for ep, args in self.row['commands'].items():
            log = self.root / (ep + '.log')
            with log.open('ab') as stream:
                self.logs[ep] = log
                self.live[ep] = subprocess.Popen(args, executable=Path.cwd() / args[0], cwd=self.root,
                                                 env=ENV, stdin=subprocess.DEVNULL, stdout=stream,
                                                 stderr=subprocess.STDOUT)
            if restart:
                self.servers.append(dict(endpoint=ep, pid=self.live[ep].pid, before=None))

    def alive(self):
        for ep, proc in self.live.items():
            if proc.poll() is not None:
                raise RuntimeError(f'{ep} exited unexpectedly ({proc.returncode})')

    def stop(self):
        for ep, proc in self.live.items():
            if proc.poll() is not None:
                failure(self.row, f'{ep} already exited ({proc.returncode})')
            else:
                proc.terminate()
        deadline = time.monotonic() + 10
        for ep, proc in self.live.items():
            try:
                code = proc.wait(timeout=max(0, deadline - time.monotonic()))
                if code not in (0, -signal.SIGTERM):
                    failure(self.row, f'{ep} abnormal shutdown ({code})')
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                failure(self.row, f'{ep} shutdown timeout')
        if self.row['error']:
            self.row['server_stderr'] = {}
            for ep, path in self.logs.items():
                with path.open('rb') as stream:
                    self.row['server_stderr'][ep] = tail(stream, self.root)

    def client(self, mode, *args, omit=None):
        self.alive()
        endpoints = [ep for ep in self.live if ep != omit]
        cmd = ['./arena', mode, ','.join(endpoints), *map(str, args)]
        trace = dict(command=cmd)
        self.row['clients'].append(trace)
        timeout = 120 if mode in ('pressure', 'sizes') else 40
        with tempfile.TemporaryFile(dir=self.root) as stderr:
            start = time.monotonic_ns()
            try:
                run = subprocess.run(cmd, env=ENV, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                     stderr=stderr, timeout=timeout)
            except subprocess.TimeoutExpired as exc:
                trace.update(timeout_s=timeout, stdout=(exc.stdout or b'')[-2048:].decode(errors='replace'))
                raise RuntimeError(f'{mode} timed out after {timeout}s') from exc
            finally:
                trace['elapsed_us'] = elapsed(start)
                if snippet := tail(stderr, self.root):
                    trace['stderr'] = snippet
        trace['exit'] = run.returncode
        try:
            reply = json.loads(run.stdout)
        except ValueError:
            trace['stdout'] = run.stdout[-2048:].decode(errors='replace')
            raise RuntimeError(f'{mode} invalid response (exit {run.returncode})') from None
        trace.update(reply)
        if mode in ('pressure', 'sizes'):
            self.row['result'] = trace.pop('result', None) or {}
        if run.returncode or reply.get('error'):
            raise RuntimeError(f"{mode} exit {run.returncode}: {reply.get('error', '')}")
        if reply.get('leader') not in endpoints or not reply.get('term'):
            raise RuntimeError(f'{mode} invalid leader or term')
        self.alive()
        return reply

    def close_samples(self, targets):
        incomplete = False
        for server in self.servers:
            if server['endpoint'] in targets and 'after' not in server:
                try:
                    server['after'] = snapshot(server['pid'])
                except (OSError, ValueError) as exc:
                    server['error'] = str(exc)
                    incomplete = True
        if incomplete:
            raise RuntimeError('incomplete server measurements')

    def crash(self, targets):
        self.close_samples(targets)
        self.alive()
        start = time.monotonic_ns()
        for ep in targets:
            self.live[ep].kill()
        for ep in targets:
            if self.live[ep].wait(timeout=5) != -signal.SIGKILL:
                raise RuntimeError(f'{ep} did not exit via SIGKILL')
            del self.live[ep]
        return start

    def fault(self, case):
        result = self.row['result']
        result['correct'] = False
        seed = self.client('seed')
        canary = seed['result']
        if canary['bytes'] != 256 or canary['revision'] <= 0:
            raise ValueError('invalid canary acknowledgement')
        result.update(seed_revision=canary['revision'], bytes=canary['bytes'])
        paused = None
        if case == 'slow':
            paused = seed['follower']
            if paused == seed['leader']:
                raise ValueError('cannot pause the leader')
            proc = self.live[paused]
            result['targets'] = [paused]
        else:
            targets = list(self.live) if case == 'restart' else [seed['leader']]
            result['targets'] = targets
            start = self.crash(targets)
            if case == 'restart':
                self.start(restart=True)
        try:
            if paused:
                start = time.monotonic_ns()
                proc.send_signal(signal.SIGSTOP)
                status = Path(f'/proc/{proc.pid}/status')
                while not any(line.startswith('State:\tT') for line in status.read_text().splitlines()):
                    if elapsed(start) > 2_000_000:
                        raise RuntimeError('follower did not stop')
                    time.sleep(0.001)
                stopped = time.monotonic_ns()
            self.client('ready', omit=paused)
            result['ready_us'] = elapsed(start)
            ack = self.client('verify', omit=paused)['result']
            result['recovery_us'] = elapsed(start)
            if (ack['bytes'] != 256 or ack['revision'] <= canary['revision']
                    or ack['before'] != canary['revision'] or ack['after'] != ack['revision']):
                raise ValueError('invalid second acknowledgement or canary revision')
            result.update(ack)
            result['bytes'] += canary['bytes']
            if paused:
                time.sleep(max(0, 2 - (time.monotonic_ns() - stopped) / 1e9))
                result['paused_us'] = elapsed(stopped)
        finally:
            if paused:
                resumed = time.monotonic_ns()
                proc.send_signal(signal.SIGCONT)
        check = self.client('check')['result']
        if paused:
            result['catchup_us'] = elapsed(resumed)
        if (check['before'], check['after']) != (ack['before'], ack['after']):
            raise ValueError('canary revisions changed during recovery')
        result['correct'] = True

    def measure(self, hz):
        row = self.row
        before = self.client('ready')
        os.sync()
        for ep, proc in self.live.items():
            self.servers.append(dict(endpoint=ep, pid=proc.pid, before=snapshot(proc.pid)))
        case = row['case']
        performance = case in ('sizes', 'pressure', 'delay')
        start = time.monotonic_ns()
        try:
            if not performance:
                self.fault(case)
            elif case == 'sizes':
                work = self.client('sizes', row['size'])
            else:
                work = self.client('pressure', row['width'], row['rate'])
        finally:
            row['window_us'] = elapsed(start)
            os.sync()
            try:
                self.close_samples(self.live)
                row['resources'].update(totals(self.servers, hz))
            except (ValueError, RuntimeError) as exc:
                failure(row, exc)
            if case == 'delay':
                markers = row['delay_markers'] = {}
                for ep, log in self.logs.items():
                    with log.open('rb') as stream:
                        markers[ep] = any(b'arena: delayed WAL sync' in line for line in stream)
                if not all(markers.values()):
                    failure(row, 'missing delayed WAL sync on a voter')
            if performance:
                try:
                    after = self.client('ready')
                    if (before['leader'], before['term']) != (after['leader'], after['term']):
                        failure(row, 'leader or term changed across workload')
                except (RuntimeError, ValueError) as exc:
                    failure(row, exc)
        if performance:
            if (before['leader'], before['term']) != (work['leader'], work['term']):
                failure(row, 'workload targeted a different leader or term')
            if type(row['result'].get('bytes')) is not int or row['result']['bytes'] <= 0:
                failure(row, 'invalid acknowledged payload bytes')


def environment():
    if sys.platform != 'linux':
        raise RuntimeError('requires a dedicated Linux guest')
    snapshot(os.getpid())  # Require all /proc fields before launching any server.
    hashes = {}
    for name in ('arena', 'etcd', 'x-etcd', 'etcd-delay', 'x-etcd-delay', 'run.py'):
        path = Path(name)
        if not path.is_file() or (name != 'run.py' and not os.access(path, os.X_OK)):
            raise RuntimeError(f'missing or unusable {name}')
        with path.open('rb') as binary:
            hashes[name] = hashlib.file_digest(binary, 'sha256').hexdigest()
    return dict(kernel=os.uname().release, machine=os.uname().machine, python=sys.version.split()[0],
                cpu_count=os.cpu_count(), available_cpus=len(os.sched_getaffinity(0)),
                mem_kib=field(Path('/proc/meminfo').read_text(), 'MemTotal'),
                ticks_per_second=os.sysconf('SC_CLK_TCK'), sha256=hashes, child_env=ENV,
                resources={
                    'scope': 'Servers only, after ready through client exit including seed and audit. '
                             'sync before both samples, outside window_us. Excludes shutdown.',
                    'cpu_s': '/proc/PID/stat utime + stime delta in seconds',
                    'write_bytes': '/proc/PID/io write_bytes delta, including server logging; not device bytes',
                    'peak_rss_kib': 'Sum of member lifetime VmHWMs, not concurrent RSS; max across restarts per member',
                    'faults': 'Sample just before SIGKILL without forcing sync. Excludes last sample-to-kill gap. '
                              'Count restarted processes from zero, including startup; not comparable to steady state.',
                    'recovery_us': 'Fault signal through successful verify including ready and process startup',
                    'catchup_us': 'SIGCONT through check of both keys against all three members',
                })


def run_cell(row, parent, index, hz):
    with tempfile.TemporaryDirectory(dir=parent, prefix='.arena-') as root:
        cluster = Cluster(Path(root), row, 15000 + index * 9)
        try:
            cluster.start()
            cluster.measure(hz)
        except (RuntimeError, ValueError, KeyError, subprocess.TimeoutExpired) as exc:
            failure(row, exc)
        except OSError as exc:
            failure(row, exc)
            lost_child = exc.errno == errno.ENOENT and str(exc.filename).startswith('/proc/')
            if not lost_child and exc.errno not in (errno.ESRCH, errno.EADDRINUSE):
                raise
        except KeyboardInterrupt:
            failure(row, 'interrupted')
            raise
        finally:
            cluster.stop()


def dump(data):
    return json.dumps(data, separators=(',', ':')) + '\n'


def acquire(out):
    out.mkdir(mode=0o700)  # Never reuse, truncate or remove an existing result directory.
    plan = schedule()
    (out / 'plan.json').write_text(dump(plan))
    info = dict(started=utc(), attempted=0, failed=0, error='')
    env_path = out / 'environment.json'
    try:
        info.update(environment())
        env_path.write_text(dump(info))
        with (out / 'results.jsonl').open('x') as stream:
            for index, cell in enumerate(plan):
                label = (f"{index+1}/{len(plan)} block={cell['block']} {cell['backend']} {cell['case']} "
                         f"width={cell['width']} rate={cell['rate']} size={cell['size']}")
                print(f'{utc()} {label}', flush=True)
                row = dict(cell, started=utc(), clients=[], result={}, error='',
                           resources=dict(cpu_s=None, peak_rss_kib=None, write_bytes=None, servers=[]))
                start = time.monotonic_ns()
                try:
                    run_cell(row, out.parent, index, info['ticks_per_second'])
                except (KeyboardInterrupt, OSError) as exc:
                    if not row['error']:
                        failure(row, exc)
                    raise
                finally:
                    row.update(finished=utc(), elapsed_us=elapsed(start))
                    stream.write(dump(row))
                    stream.flush()
                    info['attempted'] += 1
                    if row['error']:
                        info['failed'] += 1
                        print(f"{label} FAILED: {row['error'][:240]}", flush=True)
        return int(info['failed'] != 0)
    except (KeyboardInterrupt, OSError, RuntimeError, ValueError) as exc:
        failure(info, exc)
        print(f"Stopped: {info['error']}", file=sys.stderr, flush=True)
        return 2
    finally:
        info['finished'] = utc()
        env_path.write_text(dump(info))
        print(f"{info['finished']} attempted={info['attempted']} failed={info['failed']}", flush=True)


def interrupt(signum, frame):
    raise KeyboardInterrupt


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('out', type=Path, help='new private results directory')
    args = parser.parse_args()
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGHUP, interrupt)
    sys.exit(acquire(args.out))
