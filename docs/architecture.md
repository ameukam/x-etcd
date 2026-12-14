# x-etcd Architecture & Observed Baselines

`x-etcd` targets large Kubernetes clusters with pluggable storage backends (`pebble`, `badger`, `rocksdb`, `gcs`, `spanner`, `memory`) and in-tree API/client packages (`internal/api/`, `internal/client/`). The [compatibility checks](compatibility.md) cover selected etcd v3 operations, not the entire interface.

## Core Architecture
- **MVCC (`mvcc/store.go`)**: Revisioned B-tree (`treeIndex`) with leader-follower group commit (`execWrite`), Raft batch apply (`ApplyBatch`) and `limit > 0`-gated `liveSnapshot` caching for paginated `LIST`/`RangeStream` reads. Readers can overlap ordinary write I/O. [Compaction](storage-bounds.md) holds the read exclusion lock across deletion so a failed batch cannot hide readable revisions.
- **Consensus (`server/raft.go`)**: `go.etcd.io/raft/v3` (`100 ms` heartbeat / `1000 ms` election defaults) with decoupled `runLoop` and `applyLoop` (non-blocking `applyQueue` + `proposeLoop` backpressure), persist-aware group commit, Snappy Raft batch compression (`0x03`), priority peer transport (`prioCh` for heartbeats/votes/readindex), coalesced `ReadIndex` waves, lazy on-demand MVCC snapshots (`raftStorage` returning `ErrSnapshotTemporarilyUnavailable`), and peer mTLS.
- **Dedicated Raft WAL (`server/raft_wal.go`)**: Append-only, preallocated 16 MiB segmented WAL (`<data-dir|wal-dir>/raft-wal`) using atomic outer CRC32C-framed `walRecReady` records (`f.Truncate` + `WriteAt`), distinct `walRecSnapshot` (full log reset) vs `walRecCompact` (prefix trim), contiguous-prefix segment GC, and startup zero-tail integrity verification (`verifyAllZeroTail`).
- **Wire Codec (`internal/api/wire/`, `internal/api/etcdserverpb/`)**: Zero-reflection VTProtobuf codec with single-pass `1 MiB` pooled `ChunkedWireMessage` (`(*RangeResponse).MarshalChunked`) to avoid monolithic `> 1 MiB` heap allocations during large `LIST` responses.
- **Storage Backends (`storage/`)**:
  - `pebble` / `badger` / `rocksdb`: Sync local LSM engines; `pebble` and `rocksdb` implement `NoSyncBatcher` (`BatchNoSync`) so Raft-mode MVCC apply avoids redundant fsyncs while preserving crash durability via synced Raft WAL replay and sync-before-compact ordering.
  - `spanner`: Cloud Spanner KV backend with server-side compaction.
  - `gcs`: Append-only conditional `.seg` WAL (`If(DoesNotExist)`) with 64-worker parallel `recover()` and automatic background `.ckpt` checkpointing (`--gcs-auto-checkpoint-segs=1000`).
- **Kubernetes v1.37+ Features**: `RangeStream`, `DistinctLeaseExpiryRevs`, `AdaptiveCompression` (Snappy), `CorruptCheck` (CRC32C), persistent `NOSPACE`/`CORRUPT` alarms (`m/alarms`), and KEP-4578 feature gates.

## Repository Layout
- `cmd/x-etcd`, `cmd/x-etcd-bench`, `cmd/x-etcd-ab`: Server binary, 65k-node parity/performance harness, and reproducible W1–W6b etcd A/B workload client.
- `mvcc/`, `server/`, `storage/`, `internal/`: Core packages.
- `deploy/`: Systemd unit (`x-etcd.service`) and kOps cutover script (`cutover_xetcd.sh`).
- `benchmarking/`: Reproducible 3-node A/B runner (`run_ab_etcd.sh`), 100 KB Pod benchmark (`bench_100kb_list.py`), and ClusterLoader2 overrides.
- `hack/`: Local verification scripts (`verify-lint.sh`, `verify-test.sh`).
- `dev/`: Local dev runner (`local-pebble.sh`).
- `tools/`: Pinned dev/security tool installer (`install-dev-tools.sh`).

## Research & Engineering Journal
- [Journal](journal.md): chronological engineering log, proposed durability invariants, historical comparisons with `etcd v3.7.4`, and open questions.
- [Research protocol](research.md): local evidence for each invariant, experimental limits and publication requirements.
