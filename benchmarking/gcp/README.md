# 3-AZ 5,000-KWOK-Node Kubernetes Benchmark Harness

Reproduces the 5-phase 5,000-KWOK-node `kube-apiserver v1.37.2` + `kwok v0.8.0` run recorded in `docs/journal.md` §4.5.

## Preconditions

VM provisioning and cluster launch are intentionally kept out of this repo (no project/VPC/subnet IDs). Provision 3 Linux VMs across 3 zones (tested on GCP `3 × n4-standard-16`, `hyperdisk-balanced` 100 GB, Ubuntu 24.04) and start two 3-AZ `x-etcd` Raft clusters before running the scripts on VM 1:

- **Main cluster**: client `:14001`, peer `:14011`, metrics `:14021` (`--heartbeat-interval=100 --election-timeout=1000 --quota-backend-bytes=34359738368`).
- **Leases cluster**: client `:14003`, peer `:14013`, metrics `:14023` (same Raft/quota flags).

## Execution (on VM 1)

Use SSH keepalive (`-o ServerAliveInterval=30 -o ServerAliveCountMax=20 -o TCPKeepAlive=yes`) for long runs:

```bash
sudo bash boot_k8s_kwok.sh
# Optional 1-node/1-pod KWOK readiness probe before running 5k scale:
# kubectl --kubeconfig=/etc/xetcd-k8s/admin.kubeconfig wait --for=condition=Ready pod/kwok-probe-pod --timeout=20s
PYTHONUNBUFFERED=1 python3 run_gke_5phase_5k.py
```

After completion, scrape `http://127.0.0.1:14021/metrics` and `http://127.0.0.1:14023/metrics` on all 3 VMs for `etcd_server_leader_changes_seen_total` and `etcd_disk_wal_fsync_duration_seconds_{sum,count}`.
