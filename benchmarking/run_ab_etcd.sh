#!/usr/bin/env bash
# Disposable loopback clusters. Run from the repository root, e.g.:
# RESULTS_DIR="$PWD/new-results" ROUNDS=3 W4_SAMPLES=2000 W5_WRITE_RATE=1000 ./benchmarking/run_ab_etcd.sh
# SMOKE=1 ROUNDS=1 W5_WRITE_RATE=32 ./benchmarking/run_ab_etcd.sh  # not research data
set -euo pipefail
umask 077

ROUNDS=${ROUNDS:-3}
SMOKE=${SMOKE:-0}
W5_WRITE_RATE=${W5_WRITE_RATE:-1000}
if [[ $SMOKE == 1 ]]; then
  W4_SAMPLES=${W4_SAMPLES:-3}
else
  W4_SAMPLES=${W4_SAMPLES:-2000}
fi
if [[ ! $ROUNDS =~ ^[1-9][0-9]?$ || $ROUNDS -gt 30 || ! $SMOKE =~ ^[01]$ ||
      ! $W5_WRITE_RATE =~ ^[1-9][0-9]{0,6}$ || $W5_WRITE_RATE -gt 1000000 ||
      ! $W4_SAMPLES =~ ^[1-9][0-9]*$ || ($SMOKE == 0 && $W4_SAMPLES -lt 1000) ]]; then
  echo 'error: ROUNDS=1..30 SMOKE=0|1 W5_WRITE_RATE=1..1000000 W4_SAMPLES>=1000 (>=1 for smoke)' >&2
  exit 2
fi
ETCD_BIN=$(command -v "${ETCD_BIN:-etcd}" || true)
if [[ ! -x $ETCD_BIN || ! -f $ETCD_BIN ]]; then
  echo 'error: upstream etcd binary not found (set ETCD_BIN=/path/to/etcd)' >&2
  exit 1
fi

# Never reuse, truncate, or clean up a caller's directory. Keep failed runs too.
if [[ -n ${RESULTS_DIR:-} ]]; then
  [[ $RESULTS_DIR == /* ]] || RESULTS_DIR="$PWD/$RESULTS_DIR"
  mkdir -m 700 "$RESULTS_DIR"
else
  RESULTS_DIR=$(mktemp -d "${TMPDIR:-/tmp}/xetcd-results-XXXXXX")
fi
echo "Private results: $RESULTS_DIR" >&2
ROOT=$(mktemp -d "${TMPDIR:-/tmp}/xetcd-ab-XXXXXX")
XETCD_BIN="$ROOT/x-etcd"
AB_BIN="$ROOT/x-etcd-ab"
PIDS=()

stop_procs() {
  local p
  for p in "${PIDS[@]:-}"; do
    if [[ -n $p ]]; then kill "$p" 2>/dev/null || true; fi
  done
  wait 2>/dev/null || true
  PIDS=()
}

cleanup() {
  local rc=$?
  stop_procs
  rm -rf -- "$ROOT"
  printf 'exit=%d finished=%s\n' "$rc" "$(date -u +%FT%TZ)" >>"$RESULTS_DIR/status.txt"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

record_command() {
  printf '%q ' "$@" >>"$RESULTS_DIR/commands.txt"
  printf '\n' >>"$RESULTS_DIR/commands.txt"
}

scrape_summary() {
  local label=$1 url=$2 dir=$3 pid=$4 rss_kb du_kb
  local raw="$RESULTS_DIR/$label.prom"
  rss_kb=$(ps -o rss= -p "$pid" | tr -d ' ') || return 1
  du_kb=$(du -sk "$dir" | awk '{print $1}') || return 1
  curl --noproxy '*' --max-time 10 -fsS "$url" >"$raw" || return 1
  [[ -s $raw && -n $rss_kb && -n $du_kb ]] || return 1
  awk -v lbl="$label" -v rss="$rss_kb" -v du="$du_kb" '
    /^etcd_server_leader_changes_seen_total / {lc=$2}
    /^etcd_disk_wal_fsync_duration_seconds_sum / {ws=$2}
    /^etcd_disk_wal_fsync_duration_seconds_count / {wc=$2}
    /^etcd_server_is_leader / {il=$2}
    END {
      if (il=="" || lc=="" || ws=="" || wc=="") exit 1
      avg=(wc>0)?(ws/wc*1000):"NA"
      printf "%s leader=%s changes=%s rss_kib=%s disk_kib=%s fsync_count=%s fsync_avg_ms=%s\n", lbl, il, lc, rss, du, wc, avg
    }
  ' "$raw" | tee -a "$RESULTS_DIR/telemetry.txt"
}

printf 'started=%s\n' "$(date -u +%FT%TZ)" >"$RESULTS_DIR/status.txt"
cp "$0" "$RESULTS_DIR/runner.sh"
{
  printf 'ROUNDS=%s SMOKE=%s W4_SAMPLES=%s W5_WRITE_RATE=%s\n' "$ROUNDS" "$SMOKE" "$W4_SAMPLES" "$W5_WRITE_RATE"
  printf 'GOMAXPROCS=%s GOMEMLIMIT=%s\n' "${GOMAXPROCS:-default}" "${GOMEMLIMIT:-default}"
  echo 'Order: upstream then x-etcd within each round; no randomized order or excluded warmup.'
  uname -srm
  go version
  go env GOOS GOARCH CGO_ENABLED
  python3 --version
  ulimit -a
  df -P "$ROOT"
  if [[ $(uname -s) == Darwin ]]; then
    sysctl hw.ncpu hw.memsize
    mount | awk -v device="$(df -P "$ROOT" | awk 'NR==2 {print $1}')" '$1==device'
  elif [[ -r /proc/meminfo ]]; then
    getconf _NPROCESSORS_ONLN
    grep '^MemTotal:' /proc/meminfo
    stat -f -c 'data filesystem: %T' "$ROOT"
    for file in /sys/fs/cgroup/{cpu,memory}.max; do
      if [[ -r $file ]]; then printf '%s: %s\n' "$file" "$(<"$file")"; fi
    done
  fi
  "$ETCD_BIN" --version
} >"$RESULTS_DIR/environment.txt" 2>&1

for bin in x-etcd x-etcd-ab; do
  build=(go build -o "$ROOT/$bin" "./cmd/$bin")
  record_command "${build[@]}"
  "${build[@]}" >>"$RESULTS_DIR/build.log" 2>&1
done
shasum -a 256 "$ETCD_BIN" "$XETCD_BIN" "$AB_BIN" >"$RESULTS_DIR/binaries.sha256"
go version -m "$ETCD_BIN" "$XETCD_BIN" "$AB_BIN" >"$RESULTS_DIR/build-info.txt"

run_cluster() {
  local backend=$1 base=$3 label="$1-r$2"
  local cluster='' endpoints='' i cp pp mp data rc=0
  local -a server client metrics
  printf '%s %s\n' "$(date -u +%FT%TZ)" "$label" | tee -a "$RESULTS_DIR/order.txt"
  # Refuse to target a pre-existing listener if a local cluster is already up.
  python3 - "$base" "$backend" <<'PY'
import socket, sys
base = int(sys.argv[1])
for node in (1, 2, 3):
    for offset in ((79, 80) if sys.argv[2] == 'etcd' else (79, 80, 81)):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', base + node * 100 + offset))
PY
  for i in 1 2 3; do
    cp=$((base + i*100 + 79)); pp=$((cp+1))
    endpoints+="${endpoints:+,}127.0.0.1:$cp"
    if [[ $backend == etcd ]]; then
      cluster+="${cluster:+,}n$i=http://127.0.0.1:$pp"
    else
      cluster+="${cluster:+,}$i=n$i=127.0.0.1:$pp"
    fi
  done
  for i in 1 2 3; do
    cp=$((base + i*100 + 79)); pp=$((cp+1)); mp=$((cp+2))
    data="$ROOT/$label-n$i"
    mkdir "$data"
    if [[ $backend == etcd ]]; then
      server=("$ETCD_BIN" --name="n$i" --data-dir="$data"
        --listen-client-urls="http://127.0.0.1:$cp" --advertise-client-urls="http://127.0.0.1:$cp"
        --listen-peer-urls="http://127.0.0.1:$pp" --initial-advertise-peer-urls="http://127.0.0.1:$pp"
        --initial-cluster="$cluster" --initial-cluster-state=new --snapshot-count=10000 --log-level=error)
      mp=$cp
    else
      server=("$XETCD_BIN" --name="n$i" --member-id="$i" --cluster-id=999 --backend=pebble --data-dir="$data"
        --listen-client-urls="127.0.0.1:$cp" --listen-peer-urls="127.0.0.1:$pp" --listen-metrics-urls="127.0.0.1:$mp"
        --initial-cluster="$cluster" --insecure-peer)
    fi
    server+=(--heartbeat-interval=100 --election-timeout=1000 --quota-backend-bytes=8589934592)
    metrics[i]="http://127.0.0.1:$mp/metrics"
    record_command "${server[@]}"
    "${server[@]}" >"$RESULTS_DIR/$label-n$i.log" 2>&1 &
    PIDS+=($!)
  done
  client=("$AB_BIN" --label="$label" --endpoints="$endpoints" --w4-samples="$W4_SAMPLES" --w5-write-rate="$W5_WRITE_RATE")
  if [[ $SMOKE == 1 ]]; then client+=(--smoke); fi
  record_command "${client[@]}"
  "${client[@]}" >"$RESULTS_DIR/$label.json" 2>"$RESULTS_DIR/$label.log" || rc=$?
  for i in 1 2 3; do
    scrape_summary "$label-n$i" "${metrics[$i]}" "$ROOT/$label-n$i" "${PIDS[$((i-1))]}" || rc=1
  done
  stop_procs
  if ((rc)); then
    echo "Rejected $label: client or telemetry failed; inspect $RESULTS_DIR" >&2
    return "$rc"
  fi
}

for ((r=1; r<=ROUNDS; r++)); do
  run_cluster etcd "$r" "$((30000 + r*1000))"
  run_cluster xetcd "$r" "$((35000 + r*1000))"
done

python3 - "$RESULTS_DIR" "$ROUNDS" "$SMOKE" "$W4_SAMPLES" "$W5_WRITE_RATE" <<'PY' | tee "$RESULTS_DIR/summary.txt"
import json, math, sys
from pathlib import Path
from statistics import median

root = Path(sys.argv[1])
rounds, smoke, samples, rate = map(int, sys.argv[2:])
phases = ['W1', 'W2', 'W3a', 'W3b', 'W4', 'W5a', 'W5b', 'W6a', 'W6b']
runs = {'etcd': [], 'xetcd': []}
config = None
for backend, rows in runs.items():
    for i in range(1, rounds + 1):
        label = f'{backend}-r{i}'
        run = json.loads((root / f'{label}.json').read_text())
        def require(condition):
            if not condition:
                raise SystemExit(f'Rejected incomplete or unmatched run: {label}')
        require(run['valid'] is True and run['label'] == label and run['leader'] and run['follower'])
        c = run['config']
        require(c['smoke'] == bool(smoke) and c['w4_samples'] == samples and c['w5_write_rate'] == rate)
        require(config is None or c == config)
        config = c
        ws = run['workloads']
        require([w['name'].split('_')[0] for w in ws] == phases)
        for phase, w in zip(phases, ws):
            require(w['errors'] == w['overload'] == 0 and w['ops'] > 0)
            require(all(math.isfinite(w[k]) and w[k] > 0 for k in ('sec', 'ops_sec', 'p50_ms', 'p99_ms')))
            if not phase.startswith('W6'):
                require(w['attempts'] == w['ops'])
            if phase == 'W4':
                require(len(w['samples_ms']) == w['ops'] == samples)
            if phase == 'W5a':
                require(w['offered'] == w['ops'] == rate * c['w5_window_sec'])
            if phase.startswith('W6'):
                watch = w['watch']
                puts, streams = c[phase.lower() + '_puts'], c[phase.lower() + '_watchers']
                require(watch['expected_deliveries'] == w['ops'] == puts * streams)
                require(len(watch['streams']) == streams and not watch['fence_error'] and not watch['timed_out'] and watch['put_errors'] == 0)
                for j, s in enumerate(watch['streams']):
                    require(s['connection'] == j % c['w6_connections'] and s['unique'] == puts)
                    require(s['fenced'] and s['invalid'] == s['duplicates'] == 0)
        rows.append(ws)

print('SMOKE ONLY' if smoke else 'Descriptive only: fixed upstream-first order; no causal inference.')
print(f'Medians of {rounds} rounds; nearest-rank within rounds, not pooled. Counts are per round.')
for index, phase in enumerate(phases):
    for backend, rows in runs.items():
        ws = [row[index] for row in rows]
        w = ws[0]
        def med(key):
            return median(row[key] for row in ws)
        counts = ' '.join(f'{key}={[row[key] for row in ws]}' for key in ('offered', 'attempts', 'ops', 'errors', 'overload') if key in w)
        print(f"{phase:3} {backend:5} {med('ops_sec'):.1f} {w['ops_unit']}/s {w['latency']} p50={med('p50_ms'):.3f}ms p99={med('p99_ms'):.3f}ms {counts}")
PY
