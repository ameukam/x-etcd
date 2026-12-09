#!/usr/bin/env bash
# Reproducible alternating n-round 3-node HA Raft A/B benchmark: upstream etcd vs x-etcd (pebble + raftWAL).
# Usage: ROUNDS=3 ETCD_BIN=etcd ./benchmarking/run_ab_etcd.sh
set -euo pipefail

ROUNDS="${ROUNDS:-3}"
ETCD_BIN="${ETCD_BIN:-$(command -v etcd)}"
if [ -z "${ETCD_BIN}" ] || [ ! -x "${ETCD_BIN}" ]; then
  echo "error: upstream etcd binary not found (set ETCD_BIN=/path/to/etcd)" >&2
  exit 1
fi

ROOT="$(mktemp -d "${TMPDIR:-/tmp}/xetcd-ab-XXXXXX")"
XETCD_BIN="${ROOT}/x-etcd"
AB_BIN="${ROOT}/x-etcd-ab"
PIDS=()

cleanup() {
  for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "${ROOT}"
}
trap cleanup EXIT

stop_procs() {
  for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  PIDS=()
  sleep 1
}

scrape_summary() {
  local label="$1" url="$2" dir="$3" pid="$4"
  local rss_kb du_kb
  rss_kb=$(ps -o rss= -p "$pid" 2>/dev/null | tr -d ' '); rss_kb=${rss_kb:-0}
  du_kb=$(du -sk "$dir" 2>/dev/null | awk '{print $1}'); du_kb=${du_kb:-0}
  curl -fsS "$url" 2>/dev/null | awk -v lbl="$label" -v rss="$rss_kb" -v du="$du_kb" '
    /^etcd_server_leader_changes_seen_total / {lc=$2}
    /^etcd_disk_wal_fsync_duration_seconds_sum / {ws=$2}
    /^etcd_disk_wal_fsync_duration_seconds_count / {wc=$2}
    /^etcd_server_is_leader / {il=$2}
    END { avg=(wc>0)?(ws/wc*1000):0; printf "  TELEM %-14s lead=%s lc=%s rss=%.1fMB disk=%.1fMB fsync=%.0f(%.2fms)\n", lbl, il, lc, rss/1024, du/1024, wc, avg }
  '
}

echo "Building x-etcd and x-etcd-ab..."
go build -o "${XETCD_BIN}" ./cmd/x-etcd
go build -o "${AB_BIN}" ./cmd/x-etcd-ab
"${ETCD_BIN}" --version | head -n 4

for r in $(seq 1 "${ROUNDS}"); do
  base_e=$((30000 + r*1000))
  base_x=$((35000 + r*1000))

  echo "=== Round ${r}: upstream etcd (3-node HA Raft) ==="
  EC="n1=http://127.0.0.1:$((base_e+180)),n2=http://127.0.0.1:$((base_e+280)),n3=http://127.0.0.1:$((base_e+380))"
  for i in 1 2 3; do
    cp=$((base_e + i*100 + 79)); pp=$((base_e + i*100 + 80)); mkdir -p "${ROOT}/e-${r}-${i}"
    "${ETCD_BIN}" \
      --name="n${i}" --data-dir="${ROOT}/e-${r}-${i}" \
      --listen-client-urls="http://127.0.0.1:${cp}" --advertise-client-urls="http://127.0.0.1:${cp}" \
      --listen-peer-urls="http://127.0.0.1:${pp}" --initial-advertise-peer-urls="http://127.0.0.1:${pp}" \
      --initial-cluster="${EC}" --initial-cluster-state=new \
      --heartbeat-interval=100 --election-timeout=1000 --snapshot-count=10000 \
      --quota-backend-bytes=8589934592 --log-level=error >"${ROOT}/e-${r}-${i}.log" 2>&1 &
    PIDS+=($!)
  done
  "${AB_BIN}" --label="etcd-r${r}" --endpoints="127.0.0.1:$((base_e+179)),127.0.0.1:$((base_e+279)),127.0.0.1:$((base_e+379))" >"${ROOT}/etcd-r${r}.json"
  for i in 1 2 3; do
    scrape_summary "etcd-r${r}-n${i}" "http://127.0.0.1:$((base_e + i*100 + 79))/metrics" "${ROOT}/e-${r}-${i}" "${PIDS[$((i-1))]}"
  done
  stop_procs

  echo "=== Round ${r}: x-etcd pebble+raftWAL (3-node HA Raft) ==="
  XC="1=n1=127.0.0.1:$((base_x+180)),2=n2=127.0.0.1:$((base_x+280)),3=n3=127.0.0.1:$((base_x+380))"
  for i in 1 2 3; do
    cp=$((base_x + i*100 + 79)); pp=$((base_x + i*100 + 80)); mp=$((base_x + i*100 + 81)); mkdir -p "${ROOT}/x-${r}-${i}"
    "${XETCD_BIN}" \
      --name="n${i}" --member-id="${i}" --cluster-id=999 --backend=pebble --data-dir="${ROOT}/x-${r}-${i}" \
      --listen-client-urls="127.0.0.1:${cp}" --listen-peer-urls="127.0.0.1:${pp}" --listen-metrics-urls="127.0.0.1:${mp}" \
      --initial-cluster="${XC}" --insecure-peer \
      --heartbeat-interval=100 --election-timeout=1000 --quota-backend-bytes=8589934592 >"${ROOT}/x-${r}-${i}.log" 2>&1 &
    PIDS+=($!)
  done
  "${AB_BIN}" --label="xetcd-r${r}" --endpoints="127.0.0.1:$((base_x+179)),127.0.0.1:$((base_x+279)),127.0.0.1:$((base_x+379))" >"${ROOT}/xetcd-r${r}.json"
  for i in 1 2 3; do
    scrape_summary "xetcd-r${r}-n${i}" "http://127.0.0.1:$((base_x + i*100 + 81))/metrics" "${ROOT}/x-${r}-${i}" "${PIDS[$((i-1))]}"
  done
  stop_procs
done

python3 - "${ROOT}" "${ROUNDS}" <<'PY'
import json, os, sys, statistics
root, rounds = sys.argv[1], int(sys.argv[2])
er = [json.load(open(os.path.join(root, f"etcd-r{r}.json"))) for r in range(1, rounds + 1)]
xr = [json.load(open(os.path.join(root, f"xetcd-r{r}.json"))) for r in range(1, rounds + 1)]
names = [w["name"] for w in er[0]["workloads"]]
print(f"\n=== 3-NODE HA RAFT MEDIAN OF n={rounds} ALTERNATING RUNS (upstream etcd vs x-etcd) ===")
for name in names:
    ew = [next(w for w in d["workloads"] if w["name"] == name) for d in er]
    xw = [next(w for w in d["workloads"] if w["name"] == name) for d in xr]
    e_ops = statistics.median(w["ops_sec"] for w in ew)
    x_ops = statistics.median(w["ops_sec"] for w in xw)
    mean_r = statistics.mean(xw[i]["ops_sec"] / ew[i]["ops_sec"] for i in range(rounds) if ew[i]["ops_sec"] > 0)
    e_p50 = statistics.median(w["p50_ms"] for w in ew)
    x_p50 = statistics.median(w["p50_ms"] for w in xw)
    e_p99 = statistics.median(w["p99_ms"] for w in ew)
    x_p99 = statistics.median(w["p99_ms"] for w in xw)
    e_err = sum(w["errors"] for w in ew)
    x_err = sum(w["errors"] for w in xw)
    print(f"{name:28s} | etcd: {e_ops:9.1f}/s p50={e_p50:5.2f} p99={e_p99:6.2f}ms err={e_err} (runs={[round(w['ops_sec'],1) for w in ew]})")
    print(f"{'':28s} | xetc: {x_ops:9.1f}/s p50={x_p50:5.2f} p99={x_p99:6.2f}ms err={x_err} (runs={[round(w['ops_sec'],1) for w in xw]}) | med={x_ops/e_ops:.2f}x meanR={mean_r:.2f}x p99={e_p99/x_p99 if x_p99 else 0:.2f}x")
PY
