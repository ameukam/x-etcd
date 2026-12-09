#!/usr/bin/env bash
set -euo pipefail

BACKEND="${1:?usage: cutover_xetcd.sh <gcs|spanner> <main_arg> <events_arg> [skip_migrate]}"
MAIN_ARG="${2:?missing main arg (gcs prefix or spanner db)}"
EVENTS_ARG="${3:?missing events arg (gcs prefix or spanner db)}"
SKIP_MIGRATE="${4:-0}"
BUCKET="${GCS_BUCKET:?set GCS_BUCKET to the GCS bucket holding bin/ and optional gcs data}"

echo "=== [1/6] Downloading x-etcd and x-etcd-migrate from gs://${BUCKET}/bin ==="
TOKEN=$(curl -fsS -H "Metadata-Flavor: Google" \
  "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token" \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])')

if [ ! -x /usr/local/bin/x-etcd ]; then
  curl -fsS -H "Authorization: Bearer ${TOKEN}" \
    "https://storage.googleapis.com/storage/v1/b/${BUCKET}/o/bin%2Fx-etcd-linux-amd64?alt=media" \
    -o /usr/local/bin/x-etcd
  chmod +x /usr/local/bin/x-etcd
fi
if [ ! -x /usr/local/bin/x-etcd-migrate ]; then
  curl -fsS -H "Authorization: Bearer ${TOKEN}" \
    "https://storage.googleapis.com/storage/v1/b/${BUCKET}/o/bin%2Fx-etcd-migrate-linux-amd64?alt=media" \
    -o /usr/local/bin/x-etcd-migrate
  chmod +x /usr/local/bin/x-etcd-migrate
fi

if [ "$BACKEND" = "gcs" ]; then
  MAIN_FLAGS="--backend=gcs --gcs-bucket=${BUCKET} --gcs-prefix=${MAIN_ARG}"
  EVENTS_FLAGS="--backend=gcs --gcs-bucket=${BUCKET} --gcs-prefix=${EVENTS_ARG}"
elif [ "$BACKEND" = "spanner" ]; then
  MAIN_FLAGS="--backend=spanner --spanner-database=${MAIN_ARG}"
  EVENTS_FLAGS="--backend=spanner --spanner-database=${EVENTS_ARG}"
else
  echo "unsupported backend: $BACKEND" >&2
  exit 1
fi

COMMON_FLAGS="--quota-backend-bytes=8589934592 --max-request-bytes=16777216 --auto-compaction-mode=periodic --auto-compaction-retention=5m --auto-compaction-min-revisions=1000"

echo "=== [2/6] Installing and starting x-etcd-main (:14001, metrics :12381) and x-etcd-events (:14002, metrics :12382) ==="
systemctl stop x-etcd-main.service x-etcd-events.service 2>/dev/null || true

cat >/etc/systemd/system/x-etcd-main.service <<EOF
[Unit]
Description=x-etcd main (${BACKEND})
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/local/bin/x-etcd --name=main --listen-client-urls=127.0.0.1:14001 --listen-metrics-urls=127.0.0.1:12381 ${MAIN_FLAGS} ${COMMON_FLAGS}
Restart=always
RestartSec=2
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
EOF

cat >/etc/systemd/system/x-etcd-events.service <<EOF
[Unit]
Description=x-etcd events (${BACKEND})
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/local/bin/x-etcd --name=events --listen-client-urls=127.0.0.1:14002 --listen-metrics-urls=127.0.0.1:12382 ${EVENTS_FLAGS} ${COMMON_FLAGS}
Restart=always
RestartSec=2
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable --now x-etcd-main.service x-etcd-events.service

for port in 12381 12382; do
  ok=0
  for i in $(seq 1 30); do
    if curl -fsS "http://127.0.0.1:${port}/readyz" >/dev/null 2>&1; then
      ok=1
      break
    fi
    sleep 1
  done
  if [ "$ok" -ne 1 ]; then
    echo "x-etcd on metrics port ${port} failed to become ready" >&2
    journalctl -u x-etcd-main -u x-etcd-events -n 30 --no-pager >&2 || true
    exit 1
  fi
done
echo "x-etcd-main (:14001) and x-etcd-events (:14002) READY!"

if [ "$SKIP_MIGRATE" != "1" ]; then
  echo "=== [3/6] Migrating live bootstrap KVs from etcd-manager (:4001) -> x-etcd (:14001, ${BACKEND}) ==="
  /usr/local/bin/x-etcd-migrate \
    --src=https://127.0.0.1:4001 \
    --src-ca=/srv/kubernetes/kube-apiserver/etcd-ca.crt \
    --src-cert=/srv/kubernetes/kube-apiserver/etcd-client.crt \
    --src-key=/srv/kubernetes/kube-apiserver/etcd-client.key \
    --dst=127.0.0.1:14001
fi

echo "=== [4/6] Switching kube-apiserver.manifest to loopback x-etcd (:14001 / :14002) ==="
mkdir -p /root/etcd-manager-backup
cp -n /etc/kubernetes/manifests/kube-apiserver.manifest /root/etcd-manager-backup/kube-apiserver.manifest.orig
python3 - <<'PY'
p = "/etc/kubernetes/manifests/kube-apiserver.manifest"
with open(p, "r") as f:
    txt = f.read()
txt = txt.replace("https://127.0.0.1:4001", "http://127.0.0.1:14001")
txt = txt.replace("https://127.0.0.1:4002", "http://127.0.0.1:14002")
lines = []
for line in txt.splitlines(True):
    if any(flag in line for flag in ("--etcd-cafile=", "--etcd-certfile=", "--etcd-keyfile=")):
        continue
    lines.append(line)
with open(p, "w") as f:
    f.writelines(lines)
PY

echo "=== [5/6] Stopping protokube and upstream etcd-manager static pods ==="
systemctl stop protokube.service 2>/dev/null || true
for f in /etc/kubernetes/manifests/etcd-manager-main.manifest /etc/kubernetes/manifests/etcd-manager-events.manifest; do
  if [ -f "$f" ]; then
    mv "$f" /root/etcd-manager-backup/
  fi
done

echo "=== [6/6] Waiting for kube-apiserver /readyz on localhost ==="
for i in $(seq 1 60); do
  if curl -kfsS https://127.0.0.1:443/readyz >/dev/null 2>&1; then
    echo "kube-apiserver READY on x-etcd (${BACKEND})!"
    curl -fsS http://127.0.0.1:12381/metrics | head -n 12
    exit 0
  fi
  sleep 2
done
echo "ERROR: kube-apiserver did not become ready" >&2
journalctl -u x-etcd-main -n 30 --no-pager >&2 || true
exit 1
