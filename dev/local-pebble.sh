#!/usr/bin/env bash
set -euo pipefail

DATA_DIR="${DATA_DIR:-/tmp/x-etcd-dev-data}"
mkdir -p "$DATA_DIR"

exec go run ./cmd/x-etcd \
  --name=dev \
  --listen-client-urls=127.0.0.1:2379 \
  --listen-metrics-urls=127.0.0.1:2381 \
  --backend=pebble \
  --data-dir="$DATA_DIR" \
  --quota-backend-bytes=8589934592 \
  --auto-compaction-mode=periodic \
  --auto-compaction-retention=5m \
  --auto-compaction-min-revisions=1000
