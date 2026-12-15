# x-etcd

`x-etcd` is a research key-value store that implements selected etcd v3 contracts for Kubernetes. Its design targets 65,000 nodes and 20–100 KB objects. Neither full compatibility nor that scale has been demonstrated.

## Highlights

- **etcd v3 Wire Compatibility**: In-tree VTProtobuf API and P2C EWMA client (`internal/api/`, `internal/client/`) supporting KV, Watch, Lease, Auth, Cluster, Maintenance, `RangeStream`, `DistinctLeaseExpiryRevs`, adaptive Snappy compression, and KEP-4578 feature gates.
- **Decoupled Consensus & Dedicated WAL (`server/raft.go`, `server/raft_wal.go`)**: `go.etcd.io/raft/v3` with non-blocking `applyQueue` + dedicated `applyLoop`, persist-aware group commit, priority peer heartbeats, lazy on-demand MVCC snapshots, and a 16 MiB preallocated CRC32C-framed Raft WAL (`walRecReady`, `walRecSnapshot` vs `walRecCompact`, contiguous-prefix GC, `verifyAllZeroTail`).
- **MVCC (`mvcc/store.go`)**: Revisioned B-tree with staged writes and pooled `RangeResponse.MarshalChunked`. Reads can overlap ordinary write I/O. [Advancing compaction](docs/storage-bounds.md) excludes readers until the delete batch succeeds or fails.
- **Pluggable Storage Backends (`storage/`)**: Local LSM engines (`pebble`, `badger`, `rocksdb`) with Raft-mode `NoSyncBatcher` + sync-before-compact durability, plus cloud-native `spanner` and conditional-append `gcs` backends.

## Quick Start

```bash
# Build server and benchmark tools
go build ./cmd/x-etcd
go build ./cmd/x-etcd-ab

# Run a local single-node instance (Pebble)
./x-etcd --backend=pebble --data-dir=/tmp/x-etcd-data --listen-client-urls=127.0.0.1:2379

# Run race-free tests and 33-linter static analysis
go test -race -count=1 ./internal/api/... ./storage/... ./mvcc/... ./cmd/... ./server/...
golangci-lint run ./...
```

## Research baseline and local checks

[Continue the research](continue.md) from a fresh clone: replay the archived evidence and prepare the Phase 14 proposal.

The 65,000-node figure is a design target, not a demonstrated scale limit. `v0.1.1-research` revises the original `v0.1.0-research` snapshot. Subsequent work separates [recovery](docs/model/README.md) from [election safety, progress and observation](docs/model/Election.md). These bounded models check protocols, not the Go implementation. See the [research protocol](docs/research.md) for the limits of the local tests and historical comparisons. Use [CITATION.cff](CITATION.cff) to cite the software.

Follow [Contributing](CONTRIBUTING.md) to enable the staged-tree research gate, replay a trusted revision and inspect its evidence. These checks are local and separate from CI.

The [trace experiment](docs/model/Replay.md) checks observed Raft actions and recovery checkpoints against the models. The [claim registry](docs/claims.json) links the questions to required tests, controls and inference limits.

The [blocked LIST comparison](docs/list-paired.md) reports paired tail latency, completion rate and memory tradeoffs on fresh three-member loopback clusters. The [crossover](docs/robustness.md) changes server parallelism and exchanges trial order. [Replay both sessions](docs/robustness.md#offline-artifact-check) without starting a server.

The [restart and pressure protocol](docs/pressure.md) separates Kubernetes storage compatibility, process recovery and the 6,500 writes/s hypothesis.

The [single-guest S3NS comparison](docs/arena.md) and its [mechanism analysis](docs/mechanisms.md) precede a separate [three-zone comparison](docs/zonal.md) with process faults and a real kube-apiserver. The [membership model](docs/model/Membership.md), [storage cuts](docs/storage-bounds.md) and [Kubernetes storage suite](docs/compatibility.md) describe distinct guarantees. Use homogeneous fresh clusters: the lease fix changes how invalid commands apply, not how existing logs are migrated.

- **[Research & Engineering Journal (`docs/journal.md`)](docs/journal.md)**: Proposed crash-durability invariants (`I1`–`I8`), chronological engineering log, historical 3-node HA Raft A/B results vs upstream `etcd v3.7.4`, verification matrix, threats to validity, and open research questions.
- **[Architecture Overview (`docs/architecture.md`)](docs/architecture.md)**: Subsystem summary and repository layout.
- **[Isolated LIST pilot](docs/research.md#fixed-isolated-list-pilot-list-pilot-v1)**: a fixed dataset and one seed transaction per cluster, with raw sample replay and both backend orders.
- **Run a new 3-node HA Raft comparison** (requires upstream `etcd` in `PATH`; not a replay of unarchived historical data):

```bash
ROUNDS=4 ETCD_BIN="$(command -v etcd)" ./benchmarking/run_ab_etcd.sh
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
