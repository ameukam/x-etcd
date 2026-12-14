#!/bin/sh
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

set -eu
umask 077
mkdir "${1:?new directory outside the checkout}"
out=$(cd "$1" && pwd)
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
# Module-cache subdirectories retain read-only modes in the private copy.
trap 'chmod -R u+w "$work"; rm -rf "$work"' EXIT
export GOWORK=off GOPROXY=off GONOPROXY=none GOSUMDB=off GOTOOLCHAIN=local GOFLAGS='' GOENV=off
export GOOS=linux GOARCH=amd64 CGO_ENABLED=0
module=go.etcd.io/etcd/server/v3
src="$(go env GOMODCACHE)/$module@v3.7.3"
# Go forbids overlays on the module cache. Use a private copy only for
# the delay arm; never change the normal build or the shared cache.
cp -R "$src" "$work/upstream"
python3 - "$work" <<'PY'
import json
from pathlib import Path
import sys

work = Path(sys.argv[1])
for name, path, original, call in [
    ('x', Path('server/raft_wal.go').resolve(), 'return syncWALFile(w.curFile)', 'syncWALFile(w.curFile)'),
    ('e', work / 'upstream/storage/wal/wal.go', 'err := fileutil.Fdatasync(w.tail().File)', 'fileutil.Fdatasync(w.tail().File)'),
]:
    source = path.read_text()
    if source.count(original) != 1:
        raise ValueError(f'expected one sync point in {path.name}')
    if name == 'x':
        source = source.replace('"sync"', '"sync"; "time"')
    replacement = 'err := ' + call + '; if err == nil {time.Sleep(4*time.Millisecond); arenaMarker.Do(func(){println("arena: delayed WAL sync")})}'
    if name == 'x':
        replacement += '; return err'
    target = work / (name + '.go')
    target.write_text(source.replace(original, replacement) + '\nvar arenaMarker sync.Once\n')
    (work / (name + '.json')).write_text(json.dumps({'Replace': {str(path): str(target)}}))
PY
build() {
    artifact=$1
    shift
    go build -trimpath -ldflags='-s -w' -o "$out/$artifact" "$@"
}
build arena -mod=readonly ./benchmarking/arena
build x-etcd -mod=readonly ./cmd/x-etcd
build x-etcd-delay -mod=readonly -overlay="$work/x.json" ./cmd/x-etcd
(
    cd "$work"
    mkdir comparator
    cd comparator
    go mod init local/comparator
    go mod edit -require="$module@v3.7.3" -require=google.golang.org/grpc@v1.84.0 \
        -require=google.golang.org/genproto/googleapis/api@v0.0.0-20260921155816-b14227669459 \
        -require=google.golang.org/genproto/googleapis/rpc@v0.0.0-20260921155816-b14227669459
    build etcd -mod=mod "$module"
    # Go embeds the replacement path in build information even with -trimpath.
    go mod edit -replace="$module=../upstream"
    build etcd-delay -mod=mod -overlay="$work/e.json" "$module"
)
cp benchmarking/arena/run.py "$out/"
(
    cd "$out"
    shasum -a 256 arena etcd x-etcd etcd-delay x-etcd-delay run.py >sha256
    go version -m arena etcd x-etcd etcd-delay x-etcd-delay >build-info.txt
    COPYFILE_DISABLE=1 tar -czf arena.tar.gz arena etcd x-etcd etcd-delay x-etcd-delay run.py sha256
)
