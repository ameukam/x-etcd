#!/usr/bin/env bash
# Disposable loopback clusters. Run from the repository root, e.g.:
# RESULTS_DIR="$PWD/new-results" ROUNDS=4 W4_SAMPLES=2000 W5_WRITE_RATE=1000 ./benchmarking/run_ab_etcd.sh
# SMOKE=1 ROUNDS=2 W5_WRITE_RATE=32 ./benchmarking/run_ab_etcd.sh  # not research data
# PRESSURE=1 RESULTS_DIR="$PWD/pressure-results" ./benchmarking/run_ab_etcd.sh
# HEADROOM=1 RESULTS_DIR="$PWD/headroom-results" ./benchmarking/run_ab_etcd.sh
# PULSE=1 RESULTS_DIR="$PWD/pulse-results" ./benchmarking/run_ab_etcd.sh
set -euo pipefail
umask 077

LIST_PILOT=${LIST_PILOT-0}
LIST_STUDY=${LIST_STUDY-0}
LIST_REPEAT=${LIST_REPEAT-0}
SMOKE=${SMOKE-0}
PRESSURE=${PRESSURE-0}
HEADROOM=${HEADROOM-0}
PULSE=${PULSE-0}
if [[ ! $LIST_PILOT =~ ^[01]$ || ! $LIST_STUDY =~ ^[01]$ || ! $SMOKE =~ ^[01]$ || ! $LIST_REPEAT =~ ^[012]$ ||
      ! $PRESSURE =~ ^[01]$ || ! $HEADROOM =~ ^[01]$ || ! $PULSE =~ ^[01]$ ]] ||
   ((LIST_PILOT + LIST_STUDY + SMOKE + PRESSURE + HEADROOM + PULSE + (LIST_REPEAT != 0) > 1)); then
  echo 'error: LIST_PILOT=0|1, LIST_STUDY=0|1, LIST_REPEAT=0|1|2, PRESSURE=0|1, HEADROOM=0|1, PULSE=0|1 and SMOKE=0|1 are mutually exclusive' >&2
  exit 2
fi
list_profile=''
local_only=$((HEADROOM + PULSE))
renewals=$((PRESSURE + local_only))
if ((renewals)); then
  if [[ -n ${ROUNDS+x} || -n ${W4_SAMPLES+x} || -n ${W5_WRITE_RATE+x} || ${GOMAXPROCS-4} != 4 || -n ${GOMEMLIMIT:-} ]]; then
    echo 'error: renewal studies require GOMAXPROCS=4, default GOMEMLIMIT and no workload overrides' >&2
    exit 2
  fi
  export GOMAXPROCS=4 GOPROXY=off GONOPROXY=none GOTOOLCHAIN=local GOWORK=off
  pressure_rates=(1000 3250 6500 9000)
  ROUNDS=${#pressure_rates[@]}
elif [[ $LIST_PILOT == 1 || $LIST_STUDY == 1 || $LIST_REPEAT != 0 ]]; then
  if [[ -n ${ROUNDS+x} || -n ${W4_SAMPLES+x} || -n ${W5_WRITE_RATE+x} ]]; then
    echo 'error: fixed LIST profiles do not allow workload overrides' >&2
    exit 2
  fi
  if [[ ($LIST_STUDY == 1 || $LIST_REPEAT != 0) && ${GOMAXPROCS-4} != 4 ]]; then
    echo 'error: LIST_STUDY and LIST_REPEAT require GOMAXPROCS=4' >&2
    exit 2
  fi
  ROUNDS=4
  if [[ $LIST_REPEAT != 0 ]]; then
    if [[ -n ${GOMEMLIMIT:-} ]]; then
      echo 'error: LIST_REPEAT requires the default GOMEMLIMIT' >&2
      exit 2
    fi
    list_profile="list-repeat-v1-s$LIST_REPEAT"
    if [[ $LIST_REPEAT == 1 ]]; then server_cpu=(4 4 1 1); else server_cpu=(1 1 4 4); fi
  elif [[ $LIST_STUDY == 1 ]]; then
    list_profile=list-paired-v1
    ROUNDS=12
  else
    list_profile=list-pilot-v1
  fi
  export GOMAXPROCS=4
  W4_SAMPLES=1000
  W5_WRITE_RATE=0
elif [[ $SMOKE == 1 ]]; then
  ROUNDS=${ROUNDS:-2}
  W4_SAMPLES=${W4_SAMPLES:-3}
  W5_WRITE_RATE=${W5_WRITE_RATE:-32}
else
  ROUNDS=${ROUNDS:-4}
  W4_SAMPLES=${W4_SAMPLES:-2000}
  W5_WRITE_RATE=${W5_WRITE_RATE:-1000}
fi
if ((!renewals)) && { [[ ! $ROUNDS =~ ^[1-9][0-9]?$ || $ROUNDS -gt 30 ||
      (-z $list_profile && ! $W5_WRITE_RATE =~ ^[1-9][0-9]{0,6}$) || $W5_WRITE_RATE -gt 1000000 ||
      ! $W4_SAMPLES =~ ^[1-9][0-9]*$ || ($SMOKE == 0 && $W4_SAMPLES -lt 1000) ]] ||
   ((ROUNDS % 2 && !(SMOKE && ROUNDS == 1))); }; then
  echo 'error: ROUNDS must be even (2..30; 1 allowed for smoke), SMOKE=0|1 W5_WRITE_RATE=1..1000000 W4_SAMPLES>=1000 (>=1 for smoke)' >&2
  exit 2
fi
if ((!local_only)); then
  ETCD_BIN=$(command -v "${ETCD_BIN:-etcd}" || true)
  if [[ ! -x $ETCD_BIN || ! -f $ETCD_BIN ]]; then
    echo 'error: upstream etcd binary not found (set ETCD_BIN=/path/to/etcd)' >&2
    exit 1
  fi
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
  # The manifest covers the completed attempt, including the final status.
  (cd "$RESULTS_DIR" && shasum -a 256 ./* >sha256)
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
if ((!renewals)); then cp benchmarking/analyze_ab.py "$RESULTS_DIR/"; fi
# Record the complete schedule before building or starting any cluster.
plan() {
  if ((PULSE)); then
    printf '%s\n' pulse-v1 'A 1' 'B 1' 'D 1' 'C 1' 'C 2' 'D 2' 'B 2' 'A 2'
    return
  fi
  if [[ $HEADROOM == 1 ]]; then
    printf '%s\n' headroom-v1 'scheduler 32' 'scheduler 256' 'memory 256' 'memory 32' \
      'normal 32' 'normal 256' 'probe 256' 'probe 32' 'delay 32' 'delay 256' 'long 256'
    return
  fi
  if [[ $PRESSURE == 1 ]]; then
    echo "lease-pressure-v1 ${pressure_rates[*]}"
  elif [[ -n $list_profile ]]; then
    echo "$list_profile"
  else
    printf '%s %s %s %s\n' "$ROUNDS" "$SMOKE" "$W4_SAMPLES" "$W5_WRITE_RATE"
  fi
  for ((r=1; r<=ROUNDS; r++)); do
    # Paired and repeat profiles reverse the starting backends in even blocks.
    if ((r % 2 != (LIST_STUDY || LIST_REPEAT) * ((r - 1) / 2 % 2))); then
      printf 'etcd %d\nxetcd %d\n' "$r" "$r"
    else
      printf 'xetcd %d\netcd %d\n' "$r" "$r"
    fi
  done
}
plan >"$RESULTS_DIR/plan.txt"
if [[ $LIST_REPEAT != 0 || $PRESSURE == 1 ]]; then
  # Pin before even invoking the comparator for --version.
  digest=$(shasum -a 256 <"$ETCD_BIN")
  etcd_sha256=${digest%% *}
  if [[ $etcd_sha256 != 2b7b9b8377f6983657311216dce89dfa1d58e530c647060c3b28ec986a44d08e ]]; then
    echo "error: comparator differs from LIST pilot: $etcd_sha256" | tee -a "$RESULTS_DIR/status.txt" >&2
    exit 2
  fi
fi
{
  if ((PULSE)); then
    echo 'PULSE=1 offered=500/6500/500'
  elif [[ $HEADROOM == 1 ]]; then
    echo 'HEADROOM=1 offered=6500'
  elif [[ $PRESSURE == 1 ]]; then
    echo "PRESSURE=1 ROUNDS=$ROUNDS rates=${pressure_rates[*]}"
    echo "etcd_sha256=$etcd_sha256"
  else
    printf 'ROUNDS=%s SMOKE=%s W4_SAMPLES=%s W5_WRITE_RATE=%s\n' "$ROUNDS" "$SMOKE" "$W4_SAMPLES" "$W5_WRITE_RATE"
  fi
  printf 'GOMAXPROCS=%s GOMEMLIMIT=%s\n' "${GOMAXPROCS:-default}" "${GOMEMLIMIT:-default}"
  if [[ $LIST_REPEAT != 0 ]]; then
    echo "etcd_sha256=$etcd_sha256"
    echo "First backend: etcd xetcd xetcd etcd; server GOMAXPROCS by round: ${server_cpu[*]}"
  elif [[ $HEADROOM == 1 ]]; then
    echo 'Fixed calibration, concurrency and WAL intervention order.'
  elif ((PULSE)); then
    echo 'Two reversed concurrency blocks with fixed LIST arrival rates.'
  elif [[ $LIST_STUDY == 1 ]]; then
    echo 'Six blocks of two pairs; starting backend order reverses in even blocks.'
  else
    echo 'Alternating backend order; fixed workload order.'
  fi
  if [[ -n $list_profile ]]; then
    echo "$list_profile: 64 keys, 64 unmeasured warmup requests, 1000 measured requests."
  fi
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
  if ((!local_only)); then "$ETCD_BIN" --version; fi
} >"$RESULTS_DIR/environment.txt" 2>&1

for bin in x-etcd x-etcd-ab; do
  build=(go build -o "$ROOT/$bin" "./cmd/$bin")
  record_command "${build[@]}"
  "${build[@]}" >>"$RESULTS_DIR/build.log" 2>&1
done
if [[ $HEADROOM == 1 ]]; then
  overlay=$(go run ./benchmarking/probes "$ROOT/overlay")
  build=(go build -overlay="$overlay" -o "$ROOT/probe" ./cmd/x-etcd)
  record_command "${build[@]}"
  "${build[@]}" >>"$RESULTS_DIR/build.log" 2>&1
  (cd "$ROOT/overlay" && shasum -a 256 ./*.go) >"$RESULTS_DIR/overlay.sha256"
  binaries=("$ROOT/probe" "$XETCD_BIN" "$AB_BIN")
elif ((PULSE)); then
  binaries=("$XETCD_BIN" "$AB_BIN")
else
  binaries=("$ETCD_BIN" "$XETCD_BIN" "$AB_BIN")
fi
shasum -a 256 "${binaries[@]}" >"$RESULTS_DIR/binaries.sha256"
go version -m "${binaries[@]}" >"$RESULTS_DIR/build-info.txt"

run_cluster() {
  local backend=$1 base=$3 label="$1-r$2"
  local cluster='' endpoints='' i cp pp mp data rc=0
  local -a server client metrics
  local stage='' members=3 executable=$XETCD_BIN
  if [[ $HEADROOM == 1 ]]; then
    stage=$1
    label="$stage-$2"
    case "$stage" in
      memory) members=1 ;;
      probe|delay|long) executable="$ROOT/probe" ;;
    esac
  fi
  printf '%s %s\n' "$(date -u +%FT%TZ)" "$label" | tee -a "$RESULTS_DIR/order.txt"
  if [[ $stage == scheduler ]]; then
    client=("$AB_BIN" --label="$label" --headroom=scheduler --writers="$2")
    record_command "${client[@]}"
    "${client[@]}" >"$RESULTS_DIR/$label.json" 2>"$RESULTS_DIR/$label.log"
    return
  fi
  # Refuse to target a pre-existing listener if a local cluster is already up.
  python3 - "$base" "$backend" "$members" <<'PY'
import socket, sys
base = int(sys.argv[1])
for node in range(1, int(sys.argv[3])+1):
    for offset in ((79, 80) if sys.argv[2] == 'etcd' else (79, 80, 81)):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', base + node * 100 + offset))
PY
  for ((i=1; i<=members; i++)); do
    cp=$((base + i*100 + 79)); pp=$((cp+1))
    endpoints+="${endpoints:+,}127.0.0.1:$cp"
    if [[ $backend == etcd ]]; then
      cluster+="${cluster:+,}n$i=http://127.0.0.1:$pp"
    else
      cluster+="${cluster:+,}$i=n$i=127.0.0.1:$pp"
    fi
  done
  for ((i=1; i<=members; i++)); do
    cp=$((base + i*100 + 79)); pp=$((cp+1)); mp=$((cp+2))
    data="$ROOT/$label-n$i"
    mkdir "$data"
    if [[ $backend == etcd ]]; then
      server=("$ETCD_BIN" --name="n$i" --data-dir="$data"
        --listen-client-urls="http://127.0.0.1:$cp" --advertise-client-urls="http://127.0.0.1:$cp"
        --listen-peer-urls="http://127.0.0.1:$pp" --initial-advertise-peer-urls="http://127.0.0.1:$pp"
        --initial-cluster="$cluster" --initial-cluster-state=new --snapshot-count=10000 --log-level=error)
      mp=$cp
    elif [[ $stage == memory ]]; then
      server=("$executable" --backend=memory --data-dir="$data" --listen-client-urls="127.0.0.1:$cp"
        --listen-metrics-urls="127.0.0.1:$mp")
    else
      server=("$executable" --name="n$i" --member-id="$i" --cluster-id=999 --backend=pebble --data-dir="$data"
        --listen-client-urls="127.0.0.1:$cp" --listen-peer-urls="127.0.0.1:$pp" --listen-metrics-urls="127.0.0.1:$mp"
        --initial-cluster="$cluster" --insecure-peer)
    fi
    server+=(--heartbeat-interval=100 --election-timeout=1000 --quota-backend-bytes=8589934592)
    metrics[i]="http://127.0.0.1:$mp/metrics"
    if [[ $HEADROOM == 1 ]]; then
      if [[ $stage == delay ]]; then
        server=(env HEADROOM_DELAY=1 "${server[@]}")
      else
        server=(env HEADROOM_DELAY=0 "${server[@]}")
      fi
    elif [[ $LIST_REPEAT != 0 ]]; then
      server=(env "GOMAXPROCS=${server_cpu[$2-1]}" "${server[@]}")
    fi
    record_command "${server[@]}"
    "${server[@]}" >"$RESULTS_DIR/$label-n$i.log" 2>&1 &
    PIDS+=($!)
    if [[ $LIST_REPEAT != 0 ]]; then
      printf '%s %s\n' "$label-n$i" "${server[1]#GOMAXPROCS=}" >>"$RESULTS_DIR/server-cpu.txt"
    fi
  done
  client=("$AB_BIN" --label="$label" --endpoints="$endpoints")
  if [[ $HEADROOM == 1 ]]; then
    client+=(--headroom="$stage" --writers="$2")
  elif ((PULSE)); then
    client+=(--pulse="$1")
  elif [[ $PRESSURE == 1 ]]; then
    client+=(--pressure-rate="${pressure_rates[$2-1]}")
  elif [[ -n $list_profile ]]; then
    client+=(--list-pilot)
  else
    client+=(--w4-samples="$W4_SAMPLES" --w5-write-rate="$W5_WRITE_RATE")
    if [[ $SMOKE == 1 ]]; then client+=(--smoke); fi
  fi
  record_command "${client[@]}"
  "${client[@]}" >"$RESULTS_DIR/$label.json" 2>"$RESULTS_DIR/$label.log" || rc=$?
  for ((i=1; i<=members; i++)); do
    scrape_summary "$label-n$i" "${metrics[$i]}" "$ROOT/$label-n$i" "${PIDS[$((i-1))]}" || rc=1
  done
  stop_procs
  if ((rc)); then
    echo "Rejected $label: client or telemetry failed; inspect $RESULTS_DIR" >&2
    return "$rc"
  fi
}

{
  read -r _ <&3
  cell=0
  while read -r backend r <&3; do
    if ((local_only)); then
      cell=$((cell + 1))
      run_cluster "$backend" "$r" "$((38000 + cell*500))"
      continue
    fi
    if [[ $LIST_STUDY == 1 || $LIST_REPEAT != 0 ]]; then
      # Separate 500-port slots per backend; node offsets range from 179 to 381.
      base=10000
      if [[ $LIST_REPEAT != 0 ]]; then base=$((22000 + 4000*(LIST_REPEAT-1))); fi
      if [[ $backend == xetcd ]]; then base=$((base + 500)); fi
    elif [[ $backend == etcd ]]; then
      base=30000
    else
      base=35000
    fi
    run_cluster "$backend" "$r" "$((base + r*1000))"
  done
} 3<"$RESULTS_DIR/plan.txt"

if ((!renewals)); then
  python3 -B benchmarking/analyze_ab.py "$RESULTS_DIR" | tee "$RESULTS_DIR/summary.txt"
fi
