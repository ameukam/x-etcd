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

"""Exercise real Kubernetes REST storage with disposable loopback PKI."""

from contextlib import contextmanager
from http.client import HTTPSConnection
import json
from pathlib import Path
import ssl
import subprocess
import tempfile
import time
from urllib.parse import urlencode

BASE = '/api/v1/namespaces/default/configmaps'
LEASES = '/apis/coordination.k8s.io/v1/namespaces/default/leases'
STEPS = ['ready', 'create', 'page', 'conflict', 'watch', 'resume', 'lease', 'restart', 'delete']


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def certificates(root):
    def run(*args):
        subprocess.run(['/usr/bin/openssl', *args], cwd=root, check=True, timeout=10,
                       stdin=subprocess.DEVNULL, capture_output=True)
    run('req', '-new', '-nodes', '-x509', '-days', '1', '-newkey', 'rsa:2048', '-subj', '/CN=arena-ca',
        '-keyout', 'ca.key', '-out', 'ca.crt', '-addext', 'basicConstraints=critical,CA:TRUE')
    for i, (name, subject, usage) in enumerate([
            ('server', '/CN=kube-apiserver', 'serverAuth\nsubjectAltName=IP:127.0.0.1,DNS:localhost'),
            ('client', '/CN=arena/O=system:masters', 'clientAuth')], 1):
        (root/'ext').write_text('basicConstraints=CA:FALSE\nextendedKeyUsage='+usage+'\n')
        run('req', '-new', '-nodes', '-newkey', 'rsa:2048', '-subj', subject, '-keyout', name+'.key',
            '-out', name+'.csr')
        run('x509', '-req', '-in', name+'.csr', '-CA', 'ca.crt', '-CAkey', 'ca.key', '-set_serial', str(i),
            '-days', '1', '-extfile', 'ext', '-out', name+'.crt')
    run('genrsa', '-out', 'sa.key', '2048')
    run('rsa', '-in', 'sa.key', '-pubout', '-out', 'sa.pub')
    context = ssl.create_default_context(cafile=str(root/'ca.crt'))
    context.load_cert_chain(root/'client.crt', root/'client.key')
    return context


def request(context, path, method='GET', obj=None, expected=200, watch=False):
    conn = HTTPSConnection('127.0.0.1', 6443, timeout=15, context=context)
    try:
        data = json.dumps(obj).encode() if obj is not None else None
        conn.request(method, path, body=data, headers={'Content-Type': 'application/json'})
        reply = conn.getresponse()
        require(reply.status == expected, f'{method} {path.split("?")[0]}: {reply.status}, expected {expected}')
        if watch:
            line = reply.readline(1024*1024)
            require(line, 'watch ended without an event')
            return json.loads(line)
        return json.load(reply)
    finally:
        conn.close()


@contextmanager
def running(root, context, endpoints, result):
    cmd = [str(Path('kube-apiserver').resolve()), '--etcd-servers='+','.join('http://'+ep for ep in endpoints),
           '--bind-address=127.0.0.1', '--advertise-address=10.219.97.5', '--secure-port=6443',
           '--service-cluster-ip-range=10.96.0.0/16', '--authorization-mode=RBAC', '--watch-cache=true',
           '--client-ca-file=ca.crt', '--tls-cert-file=server.crt', '--tls-private-key-file=server.key',
           '--service-account-key-file=sa.pub', '--service-account-signing-key-file=sa.key',
           '--service-account-issuer=https://kubernetes.default.svc', '--cert-dir=.', '--v=0']
    with (root/'startup.log').open('wb') as log:
        proc = subprocess.Popen(cmd, cwd=root, stdout=log, stderr=subprocess.STDOUT,
                                env={'GOMAXPROCS': '4', 'PATH': '/usr/bin:/bin'}, stdin=subprocess.DEVNULL)
        try:
            until = time.monotonic()+80
            while time.monotonic() < until:
                if proc.poll() is not None:
                    raise RuntimeError(f'apiserver exited {proc.returncode}')
                conn = HTTPSConnection('127.0.0.1', 6443, timeout=3, context=context)
                try:
                    conn.request('GET', '/readyz')
                    if conn.getresponse().status == 200:
                        break
                except (ConnectionRefusedError, TimeoutError, ConnectionResetError):
                    pass
                finally:
                    conn.close()
                time.sleep(.2)
            else:
                raise TimeoutError('apiserver not ready')
            version = request(context, '/version')['gitVersion']
            require(version == 'v1.37.2', 'unexpected Kubernetes version')
            result['version'] = version
            yield
        except Exception:
            # Keep diagnostics in the private guest log, never in the published evidence.
            print((root/'startup.log').read_text(errors='replace')[-3500:], flush=True)
            raise
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(25)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise RuntimeError('apiserver shutdown timed out')


def watch_change(ctx, name, previous, current):
    query = urlencode(dict(watch='true', fieldSelector='metadata.name='+name, timeoutSeconds=10,
                           resourceVersion=previous['metadata']['resourceVersion']))
    event = request(ctx, BASE+'?'+query, watch=True)
    require(event['type'] == 'MODIFIED' and event['object']['metadata']['uid'] == current['metadata']['uid']
            and event['object']['metadata']['resourceVersion'] == current['metadata']['resourceVersion']
            and event['object']['data'] == current['data'], 'wrong watch object or ordering')


def exercise(endpoints, result):
    steps = result['steps'] = []
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        ctx = certificates(root)
        with running(root, ctx, endpoints, result):
            steps.append('ready')
            records = {}
            for name in ('arena-a', 'arena-b'):
                cm = dict(apiVersion='v1', kind='ConfigMap', metadata=dict(name=name, labels={'study': 'arena'}),
                          data={'value': name})
                saved = request(ctx, BASE, 'POST', cm, 201)
                require(saved['metadata']['uid'] and saved['data'] == cm['data'], 'invalid create')
                records[name] = saved
            steps.append('create')
            first = request(ctx, BASE+'?limit=1&labelSelector=study%3Darena')
            query = urlencode({'limit': 1, 'labelSelector': 'study=arena', 'continue': first['metadata']['continue']})
            second = request(ctx, BASE+'?'+query)
            require(len(first['items']) == len(second['items']) == 1 and not second['metadata'].get('continue')
                    and first['metadata']['resourceVersion'] == second['metadata']['resourceVersion']
                    and {v['metadata']['uid'] for v in first['items']+second['items']}
                    == {v['metadata']['uid'] for v in records.values()}, 'inconsistent paginated list')
            steps.append('page')
            name = 'arena-a'
            path = BASE+'/'+name
            old = records[name]
            current = request(ctx, path, 'PUT', dict(old, data={'value': 'one'}))
            conflict = request(ctx, path, 'PUT', dict(old, data={'value': 'stale'}), 409)
            require(conflict['reason'] == 'Conflict', 'wrong conflict')
            steps.append('conflict')
            watch_change(ctx, name, old, current)
            steps.append('watch')
            latest = request(ctx, path, 'PUT', dict(current, data={'value': 'two'}))
            watch_change(ctx, name, current, latest)
            steps.append('resume')
            lease = request(ctx, LEASES, 'POST', dict(kind='Lease', apiVersion='coordination.k8s.io/v1',
                            metadata=dict(name='arena'), spec=dict(holderIdentity='one', leaseDurationSeconds=60)), 201)
            updated = request(ctx, LEASES+'/arena', 'PUT', dict(lease, spec=dict(lease['spec'], holderIdentity='two')))
            require(updated['spec']['holderIdentity'] == 'two' and updated['metadata']['uid'] == lease['metadata']['uid']
                    and updated['metadata']['resourceVersion'] != lease['metadata']['resourceVersion'], 'invalid Lease')
            steps.append('lease')
        with running(root, ctx, endpoints, result):
            found = request(ctx, path)
            require(found['data'] == {'value': 'two'} and found['metadata']['uid'] == old['metadata']['uid']
                    and found['metadata']['resourceVersion'] == latest['metadata']['resourceVersion']
                    and request(ctx, LEASES+'/arena')['spec']['holderIdentity'] == 'two', 'lost after restart')
            steps.append('restart')
            for path in (path, BASE+'/arena-b', LEASES+'/arena'):
                request(ctx, path, 'DELETE')
                require(request(ctx, path, expected=404)['reason'] == 'NotFound', 'deleted object still visible')
            steps.append('delete')
