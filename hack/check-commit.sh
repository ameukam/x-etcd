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
case $# in
    0) tree=$(git write-tree) ;;
    1) tree=$(git rev-parse --verify --end-of-options "$1^{tree}") ;;
    *) echo 'Usage: check-commit.sh [trusted-revision]' >&2; exit 2 ;;
esac
state=$(git rev-parse --absolute-git-dir)/research
if [ -d "$state/native/rocksdb" ]; then
    export CGO_CFLAGS="-I$state/native/rocksdb/include ${CGO_CFLAGS:-}"
    export CGO_LDFLAGS="-L$state/native/rocksdb/lib ${CGO_LDFLAGS:-}"
fi
if [ -x "$state/cff/bin/cffconvert" ]; then
    export PATH="$state/cff/bin:$PATH"
fi
if [ -x "$state/java/bin/java" ]; then
    export PATH="$state/java/bin:$PATH"
fi
export TLA_JAR="${TLA_JAR:-$state/tla2tools.jar}"
export PYTHONDONTWRITEBYTECODE=1
if ! command -v cffconvert >/dev/null; then
    echo 'Install cffconvert for citation validation; see CONTRIBUTING.md.' >&2
    exit 1
fi
# Do not inherit a workspace, build filter, private proxy exception or test wrapper.
export GOWORK=off GOTOOLCHAIN=local GOPROXY=off GONOPROXY=none GOFLAGS='' GOENV=off

# Read the selected tree, never the developer's unstaged files. Use a private
# index so partial commits and alternate Git indexes need no stash or reset.
snapshot=$(mktemp -d)
trap 'rm -rf "$snapshot"' EXIT
(
    export GIT_INDEX_FILE="$snapshot/index"
    git read-tree "$tree"
    git checkout-index --all --ignore-skip-worktree-bits --prefix="$snapshot/source/"
)
mkdir -p "$state/runs" "$state/passed"
run=$(mktemp -d "$state/runs/$tree.XXXXXXXX")
printf 'Validating research tree %s; local evidence: %s\n' "$tree" "$run" >&2
(
    cd "$snapshot/source"
    cffconvert --validate -i CITATION.cff
    shellcheck hack/check-commit.sh .githooks/pre-*
    if [ -f benchmarking/analyze_ab.py ]; then
        python3 -B -m unittest discover -s benchmarking -p test_analyze_ab.py -v >"$run/analysis-tests.txt" 2>&1 || {
            cat "$run/analysis-tests.txt" >&2
            exit 1
        }
    fi
    if [ -f hack/recovery.py ]; then
        shellcheck benchmarking/run_ab_etcd.sh
        if [ -f benchmarking/arena/run.py ]; then
            shellcheck benchmarking/arena/build.sh
            # A requested revision may predate either replay module.
            if [ -f benchmarking/mechanisms.py ]; then
                python3 -B -m unittest discover -s benchmarking -p test_mechanisms.py -v >"$run/mechanism-tests.txt" 2>&1 || {
                    cat "$run/mechanism-tests.txt" >&2
                    exit 1
                }
            fi
            if [ -f benchmarking/zonal_report.py ]; then
                python3 -B -m unittest discover -s benchmarking -p test_zonal_report.py -v >"$run/zonal-tests.txt" 2>&1 || {
                    cat "$run/zonal-tests.txt" >&2
                    exit 1
                }
            fi
            python3 -B -m unittest discover -s benchmarking/arena -p 'test_*.py' -v >"$run/arena-tests.txt" 2>&1 || {
                cat "$run/arena-tests.txt" >&2
                exit 1
            }
            go test -mod=readonly -race -count=1 -v ./benchmarking/arena >"$run/arena-go.txt" || {
                cat "$run/arena-go.txt" >&2
                exit 1
            }
            shasum -a 256 benchmarking/arena/*.go benchmarking/arena/*.py benchmarking/arena/*.sh >>"$run/inputs.txt"
        fi
        if [ -f benchmarking/probes/main.go ]; then
            overlay=$(go run ./benchmarking/probes "$snapshot/overlay")
            HEADROOM_DELAY=0 go test -mod=readonly -count=1 -overlay="$overlay" \
                -run '^Test(P0HTTPProbesAndMetrics|Raft3NodeClusterMembershipReplication|ApplyBatchInsertThenCompare)$' \
                ./server ./mvcc >"$run/probes.txt" || { cat "$run/probes.txt" >&2; exit 1; }
            (cd "$snapshot/overlay" && shasum -a 256 ./*.go) >"$run/overlay.sha256"
            if [ -f benchmarking/probes/testdata/watch_handoff_test.go ]; then
                go test -mod=readonly -race -v -count=1 -overlay="$snapshot/overlay/watch.json" \
                    -run '^TestWatchCreationHandoff$' ./server >"$run/watch-cuts.txt" || {
                    cat "$run/watch-cuts.txt" >&2
                    exit 1
                }
                for cut in scanned publishing; do
                    grep -Fq -- "--- PASS: TestWatchCreationHandoff/$cut " "$run/watch-cuts.txt"
                done
                shasum -a 256 benchmarking/probes/testdata/*.go >>"$run/inputs.txt"
            fi
            shasum -a 256 benchmarking/probes/*.go >>"$run/inputs.txt"
        fi
        java -version >"$run/java.txt" 2>&1
        shasum -a 256 "$TLA_JAR" docs/model/*.cfg docs/model/*.tla >>"$run/inputs.txt"
        if [ -f docs/claims.json ]; then
            shasum -a 256 go.mod go.sum hack/*.py docs/claims.json docs/*.md \
                docs/model/*.md server/*.go benchmarking/*.py benchmarking/run_ab_etcd.sh \
                cmd/x-etcd-ab/*.go mvcc/*.go tools/k8s-conformance/*.go tools/k8s-conformance/go.* \
                benchmarking/data/*/sha256 >>"$run/inputs.txt"
        fi
    fi
    {
        printf 'tree=%s\n' "$tree"
        date -u '+start=%Y-%m-%dT%H:%M:%SZ'
        go version
        go env GOOS GOARCH CGO_ENABLED
        python3 --version
        cffconvert --version
    } >"$run/environment.txt"
    python3 hack/verify-research.py --run "$run/tests.jsonl" || {
        if [ -f "$run/tests.jsonl" ]; then
            tail -15 "$run/tests.jsonl" >&2
        fi
        exit 1
    }
    if [ -f "$run/inputs.txt" ]; then
        shasum -a 256 -c "$run/inputs.txt" >/dev/null
    fi
    cd "$run"
    date -u '+end=%Y-%m-%dT%H:%M:%SZ' >>environment.txt
    shasum -a 256 ./* >sha256
    shasum -a 256 -c sha256
)
if [ "$#" -eq 0 ] && [ "$(git write-tree)" != "$tree" ]; then
    echo 'Index changed during validation; retry the commit.' >&2
    exit 1
fi
# Publish the receipt only after the entire evidence bundle has passed.
printf '%s\n' "${run##*/}" >"$run/receipt"
mv "$run/receipt" "$state/passed/$tree"
