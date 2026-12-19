# Deploying a kOps 1.37 Cluster on `x-etcd`

kOps 1.37 supports custom etcd OCI images via `spec.etcdClusters[*].version` and `spec.etcdClusters[*].image`. `etcd-manager` extracts `/usr/local/bin/etcd`, `/usr/local/bin/etcdutl`, and `/usr/local/bin/etcdctl` from that image and launches `etcd` with `ETCD_*` environment variables, full client + peer mTLS, dynamic 1-to-3 node expansion (`ETCD_INITIAL_CLUSTER_STATE=existing`), and `/version` probing on the client URL.

## 1. Build and Push the Multi-Arch OCI Image

```bash
docker buildx build --platform linux/amd64,linux/arm64 \
  -f deploy/Dockerfile.kops \
  --build-arg XETCD_VERSION=3.7.4 \
  -t ghcr.io/<your-org>/x-etcd:v3.7.4 \
  --push .
```

## 2. Create a kOps 1.37 Cluster

```bash
kops create cluster \
  --name=cluster.example.com \
  --state=s3://your-kops-state-store \
  --zones=us-central1-a,us-central1-b,us-central1-c \
  --control-plane-count=3 \
  --set 'spec.etcdClusters[*].version=3.7.4' \
  --set 'spec.etcdClusters[*].image=ghcr.io/<your-org>/x-etcd:v3.7.4' \
  --yes
```

For large clusters, kOps also supports a dedicated `leases` shard under `spec.etcdClusters` with the same `version` and `image` fields.

## Compatibility Notes

- **Supported by `x-etcd` for `etcd-manager`**:
  - Standard `ETCD_*` env vars (`ETCD_NAME`, `ETCD_DATA_DIR`, `ETCD_LISTEN_CLIENT_URLS`, `ETCD_LISTEN_PEER_URLS`, `ETCD_ADVERTISE_CLIENT_URLS`, `ETCD_INITIAL_ADVERTISE_PEER_URLS`, `ETCD_LISTEN_METRICS_URLS`, `ETCD_INITIAL_CLUSTER`, `ETCD_INITIAL_CLUSTER_STATE`, `ETCD_INITIAL_CLUSTER_TOKEN`, `ETCD_CERT_FILE`/`KEY_FILE`/`TRUSTED_CA_FILE`, `ETCD_PEER_*`, `ETCD_QUOTA_BACKEND_BYTES`, `ETCD_HEARTBEAT_INTERVAL`, `ETCD_ELECTION_TIMEOUT`, etc.) and `--force-new-cluster`.
  - HTTP `/version`, `/health`, `/livez`, `/readyz`, and `/metrics` muxed on `--listen-client-urls` (TCP and `unix://`/`unixs://`, plaintext and mTLS) alongside native gRPC.
  - Dynamic 1-to-3 node bootstrap (`MemberAdd` + `ETCD_INITIAL_CLUSTER_STATE=existing` peer join + self-publish of `Name`/`ClientURLs`) and member replacement after disk loss.
  - Periodic `etcd-manager` backups (`Maintenance.Snapshot`) and `x-etcdutl snapshot restore` (`--force-new-cluster` on `unixs://`).
- **kOps 1.37 caveats**:
  - Custom `image` must be set at initial `kops create cluster` time (kOps does not allow switching an existing cluster's `image` in-place).
  - kOps 1.37 documentation notes that automated backup restore of clusters using a custom `image` is unsupported by kOps when bundled upstream binaries are required; `x-etcdutl` is included in the image for manual or `etcd-manager` restore flows targeting `x-etcd` snapshots.
