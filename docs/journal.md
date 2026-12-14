# x-etcd Research & Engineering Journal

**Document Status**: Historical engineering report, open for review; not a peer-reviewed paper.  
**Date**: 2026-12-08  
**Repository**: `github.com/ameukam/x-etcd`  
**Target Audience**: Distributed-systems researchers, university labs, Kubernetes SIG-API-Machinery / SIG-Etcd reviewers, and scientific/engineering councils  

---

## Abstract

`x-etcd` investigates the etcd v3 protocol and Kubernetes storage at large scale. A 65,000-node cluster is a target, not a measured result. The 8 GiB quota in the loopback comparison is an experimental setting, not a documented bbolt storage limit. The store pairs an in-tree protobuf API/client and revisioned MVCC B-tree with `go.etcd.io/raft/v3` and pluggable storage backends (`pebble`, `badger`, `rocksdb`, `gcs`, `spanner`, `memory`).

This journal records historical experiments against upstream `etcd v3.7.4` and proposed safety properties. The [research protocol](research.md) defines the evidence available for a fresh checkout. The invariants below are design obligations, not mechanically verified guarantees. The recorded experiments and initial-release test results are not measurements of the current revision.

---

## 1. Problem Statement & Motivation

Large-scale Kubernetes clusters and modern complex workloads stress etcd across four coupled axes (see verified upstream Kubernetes SIG-Scalability / SIG-API-Machinery proposals: [kubernetes/kubernetes#134375](https://github.com/kubernetes/kubernetes/issues/134375), *"Introduce Resource Size as a new Scalability Dimension"*, targeting 20–100 KB pods and highlighting LIST SLO spikes under continuous relists and Snappy compression; and [kubernetes/kubernetes#138415](https://github.com/kubernetes/kubernetes/issues/138415), *"Establish 'Pod Shape' as a part of Scalability Envelope"*, documenting ~48.8% ManagedFields overhead, 2× scheduling-cycle write amplification from init containers/sidecars, and gRPC max-message failures on large LISTs):

1. **High-frequency small CAS writes**: `kube-node-lease` renewals (`Txn(If(ModRevision == rev).Then(Put))`) generate thousands of linearizable writes per second.
2. **Large prefix `LIST` scans under concurrent writes**: Informer relists transfer 20–100+ MB of Pods/CRDs while lease and pod updates continue; in bbolt, long read transactions pin freelist pages and increase write amplification.
3. **High-fanout watch delivery**: Controllers and kubelets fan out mutations across hundreds to thousands of concurrent watch streams.
4. **Raft leader stability under storage and compaction churn**: Multi-AZ Raft clusters experience spurious leader elections whenever MVCC apply, snapshot generation, or LSM compaction blocks Raft heartbeats or WAL fsyncs.

Our engineering objective is to evaluate whether a decoupled Raft/WAL/MVCC architecture over pluggable LSM and cloud backends can match or exceed upstream `etcd` on 3-node HA throughput, tail latency, and disk efficiency while preserving Raft linearizability and crash durability.

---

## 2. System Architecture & Proposed Safety Invariants

```mermaid
flowchart TD
    C[etcd v3 gRPC Clients] -->|Range / Put / Txn / Watch| G[gRPC Server + wire.CodecV2]
    G -->|ReadIndex + waitApplied| RL[Raft runLoop]
    G -->|Put / Del / Txn| PL[proposeLoop: persist-aware group commit + Snappy]
    PL -->|Propose| RN[go.etcd.io/raft/v3 Node]
    RN -->|Ready| RL
    RL -->|Atomic walRecReady + f.Sync| WAL[(Dedicated 16 MiB Prealloc raftWAL)]
    RL -->|prioCh heartbeats / ch MsgApp| PS[peerSender + buffered handlePeerConn]
    RL -->|Non-blocking applyQueue| AL[Dedicated applyLoop]
    AL -->|ApplyBatch / BatchNoSync| MVCC[MVCC Store: writeMu -> mu decoupled]
    MVCC -->|BatchNoSync / Sync| BE[(Storage Backend: Pebble / RocksDB / Badger / Spanner / GCS)]
    MVCC -->|CommitHook| WH[watchHub -> Watch gRPC Streams]
    AL -->|Lazy on-demand MsgSnap| RS[raftStorage -> Snapshotter]
```

### 2.1 Crash-Durability & Consensus Invariants

| # | Invariant | Mechanism | Failure Mode Prevented |
|---|---|---|---|
| **I1** | **Raft §5.2 persistent state synced before ack** | `raftWAL.Save` writes `Snapshot`, `Entries`, and `HardState` in one outer CRC32C-framed `walRecReady` record and calls `f.Sync()` whenever entries, snapshot, term, or vote change. | Torn `Snapshot`/`HardState` split (`loadState` panic); lost committed entries or double-voting across crash. |
| **I2** | **Volatile `Commit`-only `HardState` skips redundant fsync** | Per Raft Figure 2, `commitIndex` is volatile; `Commit`-only `HardState` appends with `syncWrite=false`. On restart, `recoverRaftStorage` floors `HardState.Commit >= applied`. | Eliminates redundant per-commit `F_FULLFSYNC` on leader and followers without violating Raft safety. |
| **I3** | **Leader `MsgApp` pipelining safety** | When `IsEmptySnap` and `Term`/`Vote` are unchanged, leader dispatches `MsgApp`/`MsgHeartbeat`/`MsgHeartbeatResp`/`MsgReadIndexResp` concurrently with local `persistReady`. | Safe in `go.etcd.io/raft/v3` because leader's own `pr[L].Match` advances only inside `Advance()` after `persistReady` succeeds; a single follower cannot commit alone. |
| **I4** | **Raft-mode `BatchNoSync` MVCC apply + sync-before-compact** | In multi-node Raft mode (`SetAsyncApply(true)`), KV `ApplyBatch` writes MVCC keys + `r/applied` atomically via `NoSyncBatcher.BatchNoSync`. Non-KV metadata ops (`LeaseGrant`, `Auth`, `Cluster`, `EntryConfChange`) remain synced via `backend.Batch`. Before deleting any compacted WAL segment, `finishCompactLog` first syncs `r/snap` to `backend.Batch` (`pebble.Sync`), flushing all prior `NoSync` MVCC writes and `r/applied`. | Power loss after ack either retains both MVCC + `r/applied` (atomic batch) or drops both and replays `r/e/*` from the already-synced `raftWAL`. Single-node mode (`s.raft == nil`) keeps every write synced (`pebble.Sync`). |
| **I5** | **Incoming `MsgSnap` vs local `Compact` log semantics** | Incoming `MsgSnap` emits `walRecSnapshot` (replay clears entire `entByIdx`, matching `raft.MemoryStorage.ApplySnapshot`). Local compaction emits `walRecCompact` (replay deletes only `<= snapIdx`, preserving suffix `> snapIdx`). | Prevents resurrecting stale uncommitted entries `> snapIdx` after snapshot install while preserving committed suffixes across local compaction. |
| **I6** | **Contiguous-prefix WAL segment GC & synced rotation** | `openNewSegmentLocked` syncs the outgoing segment before closing and propagates parent directory `Sync()` errors. `Compact` removes only a contiguous leading prefix of sealed segments with `maxIndex <= appliedIdx`. | Prevents torn tails in sealed segments and prevents deleting a newer term-overwrite segment while an older overwritten segment remains on disk. |
| **I7** | **Zero-hole corruption detection** | Preallocated 16 MiB segments stop replay at `recLen == 0 && crc == 0` only after `verifyAllZeroTail` confirms every remaining byte in the segment is `0x00`; any non-zero byte after a zero header fails loudly. | Prevents silent loss of valid records following a zeroed middle block or out-of-order disk write. |
| **I8** | **Atomic MVCC rollback during ordinary KV apply** | `mvcc.Store` separates `writeMu` (writer serialization) from `mu` (in-memory tree/revision lock). It rolls back speculative edits before releasing `mu` for the batch write, then publishes them on success. | A failed batch must not publish a revision or a value. This does not imply lock-free reads: historical lookups can perform backend I/O and snapshot restore can block readers. |

---

## 3. Chronological Engineering Journal

### Entry 1 — Foundation, Cloud Backends, K8s v1.37+ Parity & 33-Linter CI (`fafc887..ee9bb19`)
- Implemented etcd v3 wire-compatible KV, Watch, Lease, Auth, Cluster, and Maintenance RPCs over in-tree VTProtobuf (`internal/api/`) and P2C EWMA client (`internal/client/`).
- Decoupled MVCC `s.mu` from `s.backend.Batch` I/O; added adaptive Snappy value compression, CRC32C per-record corruption checks, persistent `m/alarms`, `RangeStream`, `DistinctLeaseExpiryRevs`, 64-worker parallel GCS `.seg` recovery + automatic `.ckpt` checkpointing, and Cloud Spanner backend.
- Verified 34/34 custom parity checks, 84/84 upstream `k8s.io/apiserver` `RunTestList` + `WatchFromZero` + `Get`/`Delete`/`Watch`, randomized 25-seed differential MVCC testing with injected backend failures, and 0 uncapped findings across 33 `golangci-lint` linters in CI.

### Entry 2 — Live 3-AZ GCP Multi-Zone Observation & Discovery of Leader Instability (`n=1`, Partial)
- **Setup (disclosed)**: 3-zone GCP cluster (`us-central1-{a,b,c}`, `3 × n4-standard-16`, `pebble.Sync`, 32 GiB quota). Because kOps `nodeup` failed on `--gce-service-account=default`, Raft tests ran on the 3 raw multi-AZ VMs, and the 5,000-KWOK-node Kubernetes test ran a custom GKE-inspired 5-phase runner against a single `kube-apiserver` v1.37.2 + KWOK v0.8.0 (not upstream CL2). All GCP resources were deleted and verified zero-orphan post-run.
- **Direct 3-AZ HA Raft `x-etcd` (`HA-1..4`, 0 errors)**:
  - 1-partition Lease CAS: `4,736.2 ops/s` @ 64w (`p99 18.61 ms`, `75.9% ≤ 15 ms`); `8,543.4 ops/s` @ 128w (`p99 21.49 ms`).
  - 2-partition Lease CAS (`:14001` + `:14003`, 64w + 64w): `9,165.7 ops/s`.
  - Concurrent 20 MB `RangeStream` under 3,834 3-AZ CAS writes/s: `p99 188.5 ms -> 194.4 ms` (`+3.1%`).
- **Open Scale-Limit Finding (5k-KWOK partial run)**: Phase 2 timed out at `3,112/3,846` Ready pods (Phases 3–5 did not run; raw Phase 1 logs lost upon VM teardown). At `825 MB` DB size, `x-etcd-main` recorded **`11` leader changes** (`etcd_server_leader_changes_seen_total = 11`) and `3.1–3.8 s` `getCurrentResourceVersion`/`listStream` p99 spikes (not causally attributed to `x-etcd` vs single `kube-apiserver`/KWOK without a control run, but the 11 leader changes pointed directly to `server/raft.go`).

### Entry 3 — Root-Causing & Fixing Raft Leader Instability (`server/raft.go`)
Code inspection of `server/raft.go` identified five compounding causes of leader instability:
1. **Synchronous apply on `runLoop`**: `applyCommittedEntries` and `RestoreSnapshot` executed inline on `runLoop` before `Advance()`, blocking `tk.C` (`Tick()`) and `node.Step()` during slow MVCC batches or compactions.
2. **Aggressive `400 ms` election timeout**: Hardcoded `40 ms` tick × `10` (`ElectionTick`) vs upstream `etcd`'s `100 ms` heartbeat / `1000 ms` election timeout.
3. **Full MVCC snapshot rewrite every 1,000 entries**: `RaftCompactInterval = 1000` streamed the entire MVCC store into RAM and wrote a monolithic `r/snap` blob to Pebble with `pebble.Sync` every 1,000 entries, doubling DB size (~825 MB) and causing multi-second Pebble WAL stalls and GC pauses.
4. **Transport head-of-line blocking & short deadlines**: Single FIFO `ps.ch` (cap 256) queued heartbeats behind 4 MiB `MsgApp` payloads; `100 ms` dial timeout and `200 ms` write deadline tore down peer TCP connections and dropped up to 32 buffered frames on transient congestion.
5. **Bounded `applyCh` risk under write flood**: Initial decoupled `applyCh` (cap 64) could still block `runLoop` if >64 `Ready`s queued during an apply stall; replaced with a non-blocking `applyQueue` + `proposeLoop` backpressure (`applyPending > 128`).

**Validation**:
- Pre-fix `HEAD` reproduction in a detached worktree (`TestPreFixApplyStallCausesLeaderChange`, 2× election-timeout apply stall) triggered `maxLeaderChangeDelta = 2` (`PASS 1.54s`).
- Post-fix `TestRaftApplyLoopDecoupledFromHeartbeats` (600 ms apply stall = 2× 300 ms election timeout + 100 concurrent writes) passed with `0` spurious leader changes under `-race`.
- `TestRaftLeaderStabilityUnderChurnAndCompaction` (10+ compactions under 10 MiB pod churn) passed with `0` spurious leader changes under `-race`.

### Entry 4 — Dedicated Preallocated Raft WAL & Write-Path Optimization (`server/raft_wal.go`, `server/raft.go`)
- Initial 3-node loopback A/B against `etcd v3.7.4` exposed a `0.49×/0.57×` write throughput deficit caused by: (a) 3 serial `pebble.Sync` fsyncs per commit (`Entries`, `Commit`-only `HardState`, and `ApplyBatch`), (b) Raft WAL entries sharing Pebble's LSM memtables/compactions (`wal_fsync_avg` degraded from `9.07 ms` in Round 1 to `20.31 ms` in Round 3 with a Round-3 write stall to `16.6 ops/s` and `lc=3`), and (c) APFS inode-size metadata journal overhead on growing-append files.
- **Direct APFS `F_FULLFSYNC` micro-experiment** (Apple M3, macOS 15.8.3, 100 × 512 B sync writes):

| WAL Write Strategy | Avg Latency per `F_FULLFSYNC` | Relative |
|---|---|---|
| Growing append (`write` + `F_FULLFSYNC`) | `6.36 ms` | `1.00×` |
| `F_PREALLOCATE` + `ftruncate(16 MiB)` + `pwrite` (`open = 46.25 ms`) | `4.51 ms` | `1.41×` faster |
| Sparse `ftruncate(16 MiB)` + `pwrite` (`open < 1 ms`) | **`3.75 ms`** | **`1.70×` faster** |
| Pre-zeroed 16 MiB + `pwrite` (writes 16 MiB on segment open) | `3.27 ms` | `1.94×` faster |

- Implemented dedicated `server/raft_wal.go` using sparse `f.Truncate(16 MiB)` + `WriteAt`, persist-aware group commit in `proposeLoop`, Snappy compression (`0x03`) of Raft batches `>= 512 B` when `>= 12.5%` smaller, `NoSyncBatcher` (`BatchNoSync`) for Raft-mode MVCC apply, and `watchHub.notifySingle` header/map reuse.

### Entry 5 — Adversarial Durability Audit & Hardening
Independent technical reviews surfaced five WAL/durability defects, each fixed and locked with a dedicated `-race` test:
1. **Multi-record `Save` crash tear** -> wrapped `Snapshot` + `Entries` + `HardState` in one outer CRC32C-framed `walRecReady` (`TestRaftWALAtomicReadyCutRevertsToPriorReady`).
2. **Independent segment deletion erasing term-overwrite marker** -> restricted `Compact` GC to a contiguous covered prefix (`TestRaftWALTwoSegmentTermOverwriteCompact`).
3. **Incoming `MsgSnap` resurrecting uncommitted suffix `> snapIdx`** -> separated `walRecSnapshot` (clears `entByIdx`) from `walRecCompact` (trims `<= snapIdx`) (`TestRaftWALIncomingSnapshotResetsLogSuffix`).
4. **Unsynced outgoing segment on rotation & ignored dir-sync errors** -> `openNewSegmentLocked` syncs outgoing segment before close and propagates parent-dir `Sync()` errors (`TestRaftWALPreallocReopenRotationAndTornHeaderOverZeros`).
5. **Zero-filled middle hole silently truncating later valid records** -> added `verifyAllZeroTail` to fail loudly on any non-zero byte after a zero header (`TestRaftWALZeroHoleBeforeLaterRecordFailsLoudly`), plus real-file synced-offset truncation & stale legacy Pebble `r/e/*` recovery (`TestRaftWALSyncOffsetAndStalePebbleRecovery`).

### Entry 6 — Mixed-Churn `LIST` Tail Latency (`W5b`) & Memory Profiling
- **Profiling (`pprof` + `GODEBUG=gctrace=1`)**: During 2 concurrent 20 MB `LIST`s under CAS churn (`W5b`), `wire.fastProtoCodec.Marshal` called `grpc/mem.DefaultBufferPool().Get(20 MB)`, routing into `SimpleBufferPool` (which discards buffers on 1-byte revision-size growth and pins monolithic 20 MB slices in `sync.Pool`). Server `alloc_space` hit **`3,126.8 MB` in 4 s** (`77.5 MB` live in `SimpleBufferPool`), driving leader live Go heap to `193 MB` (`386 MB` GC goal) and `5.7–7.9 ms` STW pauses.
- **Fixes**:
  - Implemented `wire.ChunkedWireMessage` / `(*RangeResponse).MarshalChunked` (`internal/api/wire/wire.go`, `internal/api/etcdserverpb/kv.go`), packing `> 128`-KV responses in a single pass into `1 MiB` buffers from `mem.DefaultBufferPool()`'s `1 MiB` power-of-2 bucket.
  - Gated `mvcc.Store` full-tree `liveSnap` rebuilds to `limit > 0` so unpaginated full-prefix `LIST`s scan only `[start, end)`.
  - Reduced Pebble `MemTableSize` from `64 MiB` to `16 MiB` (server inbound HTTP/2 window tweak was reverted back to `4 MiB / 16 MiB` after review noted it only governs inbound receive flow control).
- **Measured effect**: Isolated W5b `gctrace` leader live Go heap dropped **`193 MB -> 85 MB` (-56%)** and GC goal **`386 MB -> 171 MB` (-56%)**; W5b p99 dropped from `136.6 ms` to `52.1 ms` in the bundled `n=3` run.

### Entry 7 — Isolated Leader-Only `pprof` Heap Attribution & Byte-Budget Raft Log Compaction
- **Isolation (`--enable-pprof`)**: Added `--enable-pprof` (`server.Config.EnablePprof`, `/debug/pprof/*` on the metrics HTTP server, default `false`) and profiled standalone 3-node `x-etcd` vs `etcd v3.7.4` leaders across W1–W6b and `/debug/pprof/heap?gc=1` (eliminating in-process client contamination and macOS `ps -o rss=` page-compression noise).
- **Exact Root Cause (`go tool pprof -top/-peek/-traces -inuse_space @ postGC`)**: `x-etcd` leader post-GC `inuse_space` was `88.75 MB` (vs `16.57 MB` / `16,964.71 kB` on a verified `etcd v3.7.4` leader in a separate run with `/metrics` confirming `etcd_server_is_leader=1` and `lc=1` on all 3 nodes; `impl.mergeBytes = 1.50 MB`, `mvcc.(*keyIndex).put = 0.50 MB`). Of `x-etcd`'s `88.75 MB` live heap, `77.63 MB` (`87.5%`) came from two sites:
  1. **`44.06 MB` (`49.6%`) in `mvcc.(*writeBatch).put`**: live `KeyValue.Value` slices cached in Go RAM (`1,024 × 20 KB` W2 keys + `10,000 × 2 KB` W4 pods + `1,024 × 256 B` leases ≈ `41 MB` live dataset) — deliberate read-latency vs RAM tradeoff vs `etcd`'s mmap'd bbolt.
  2. **`33.57 MB` (`37.8%`) in `google.golang.org/protobuf/internal/impl.mergeBytes`**: `-traces` proved 100% came from `go.etcd.io/raft/v3.(*raft).appendEntry -> proto.Clone` inside `raft.MemoryStorage.ents`. Because `RaftCompactInterval = 10000` counted *batched* Raft entries rather than bytes, group-committed W1–W6 produced `< 10,000` entries and never compacted, pinning 20 KB W2 payloads in RAM indefinitely.
- **Fix (`server/raft.go`)**: Added byte-budget compaction (`RaftCompactMaxBytes = 8 MiB`, `4 MiB` retained suffix, `RaftCompactCatchUpEntries = 256`) with atomic `raftStorage.memBytes` tracking, active-follower `Progress.Match` capping (`<= 2 * RaftCompactCatchUpEntries` so active followers stay on `MsgApp` while dead peers cannot pin unbounded RAM), retry backoff, and separate `CreateSnapshot(appliedIdx, cs, nil)` + `wal.Compact(snap, appliedIdx)` vs `MemoryStorage.Compact(compactIdx)` so `ConfState` always matches `r/snap` `Metadata.Index` 1:1 on restart while `(compactIdx, appliedIdx]` remains in RAM for active followers.
- **Measured Effect (leader confirmed via `etcd_server_is_leader=1`, `lc=1` on all 3 nodes)**: `impl.mergeBytes` dropped **`33.57 MB -> 6.04 MB` (`-82.0%`)** and total post-GC `inuse_space` dropped **`88.75 MB -> 71.26 MB`** (`44.94 MB` `mvcc.(*writeBatch).put` + `6.04 MB` `impl.mergeBytes` + `4.04 MB` `grpc/mem.(*sizedBufferPool).Get` + `16.24 MB` runtime/Pebble/Watch/misc), with `0` errors and `n=1` single-host throughput within observed run-to-run variance (`W1 4,607/s p99 25.81 ms`, `W2 1,614/s p99 59.40 ms`, `W5b 68.1/s p99 56.26 ms`).

---

## 4. Experimental Methodology & Empirical Results

**Interpretation of the historical tables.** Throughput ratios divide x-etcd by etcd; latency ratios divide etcd by x-etcd. `meanR` averages paired throughput ratios. The sample lists are rounded, and the runner takes medians of per-round quantiles, not quantiles over pooled requests. Treat the values as descriptive. The [workload driver](../cmd/x-etcd-ab/main.go) imposes three limits:

- W4 issues ten serial LISTs. With ten successes, its `p99` selects the ninth ordered observation, excluding the slowest. It does not estimate a production tail.
- W5 fixes worker counts, not the offered CAS rate. Read W5a and W5b together; they do not isolate LIST latency at equal write load.
- W6 throughput counts deliveries across ten connections. Latency is sampled only for watcher indices divisible by ten, all on connection zero, starting before the Put. This is not a fanout-wide or commit-to-delivery p99.

### 4.1 Testbed & Configuration
- **Host**: Apple M3 (8 cores, 8 GiB RAM), macOS `15.8.3` (`24H241`), APFS NVMe, loopback TCP.
- **Toolchain & Binaries**: Go `1.27.4` (`darwin/arm64`), `go.etcd.io/raft/v3 v3.7.0`, Pebble `v1.1.5`, baseline upstream **`etcd v3.7.4`** (Homebrew, SHA `2e8a5c99e`; note: v3.7.4 patch release rather than v3.7.3).
- **Cluster Parity Settings**: 3-node HA Raft clusters, plaintext loopback, `--heartbeat-interval=100`, `--election-timeout=1000`, `--snapshot-count=10000` (`RaftCompactInterval=10000`), `--quota-backend-bytes=8589934592` (8 GiB), sync durable writes (`F_FULLFSYNC` enabled on both). Fresh temporary data directories per round.
- **Client Driver**: Identical in-tree etcd v3 gRPC client binary (8-connection pool for KV, 10-connection pool for Watch), alternating execution order (`E1 -> X1 -> E2 -> X2 -> E3 -> X3`, `n=3` rounds). Realistic deterministic Pod JSON payloads (~256 B leases, ~2 KB pods for LIST, ~20 KB pods for W2 churn).

### 4.2 Run A — Clean Pre-Chunked Tree (`go-test-13`: Dedicated Prealloc `raftWAL` + `notifySingle`, `4 MiB/16 MiB` Windows, `64 MiB` Memtable)

*All 27 workload runs (`3 × 9`): **`0` errors**, **`lc = 1`** on all 9 `x-etcd` nodes and all 9 `etcd` nodes.*  
*Disk: `x-etcd` `106.1–142.6 MB`/node vs `etcd` `257.1–400.3 MB`/node. `wal_fsync_avg`: `x-etcd` `5.99–7.51 ms` vs `etcd` `5.52–10.46 ms`. Leader RSS: `x-etcd` `156.4–286.3 MB` vs `etcd` `117.8–170.2 MB`.*

| Workload (3-Node HA Raft, n=3) | `etcd v3.7.4` med (runs) | `etcd` p50 / p99 | `x-etcd` med (runs) | `x-etcd` p50 / p99 | Ratio (med / meanR / p99) |
|---|---|---|---|---|---|
| W1 Lease CAS (256B, 64w) | `2,699/s` (`[1726, 2699, 2932]`) | `20.3 / 57.9 ms` | `3,734/s` (`[3734, 3868, 3651]`) | `16.7 / 37.5 ms` | `1.38×` / `1.61×` / `1.55×` |
| W2 Pod Put (20KB, 32w) | `541/s` (`[290, 825, 541]`) | `38.6 / 324.5 ms` | `1,508/s` (`[1508, 893, 1639]`) | `19.0 / 72.7 ms` | `2.79×` / `3.11×` / `4.46×` |
| W3a Linear Get Leader (64w) | `84,886/s` (`[62k, 85k, 87k]`) | `0.69 / 1.96 ms` | `112,348/s` (`[112k, 63k, 113k]`) | `0.46 / 2.03 ms` | `1.32×` / `1.28×` / `0.97×` |
| W3b Linear Get Follower (64w) | `81,125/s` (`[46k, 81k, 81k]`) | `0.72 / 2.08 ms` | `99,672/s` (`[110k, 80k, 100k]`) | `0.53 / 2.08 ms` | `1.23×` / `1.53×` / `1.00×` |
| W4 10k-Key 20MB LIST (Idle) | `38.0/s` (`[42.6, 38.0, 36.8]`) | `22.3 / 29.4 ms` | `49.2/s` (`[52.1, 48.5, 49.2]`) | `16.3 / 20.3 ms` | `1.29×` / `1.28×` / `1.45×` |
| W5a Mixed Churn CAS (32w) | `1,530/s` (`[793, 1530, 1906]`) | `17.6 / 50.7 ms` | `1,739/s` (`[1582, 1739, 1890]`) | `16.5 / 52.4 ms` | `1.14×` / `1.37×` / `0.97×` |
| W5b Mixed Churn 20MB LIST (2w) | `43.8/s` (`[24.1, 43.8, 50.3]`) | `40.6 / 80.4 ms` | `52.6/s` (`[50.2, 52.6, 60.3]`) | `32.5 / 136.6 ms` | `1.20×` / `1.49×` / `0.59×` |
| W6a Watch Fanout Seq (500w×500p) | `66,039/s` (`[57k, 66k, 79k]`) | `6.96 / 23.81 ms` | `76,351/s` (`[67k, 76k, 79k]`) | `6.74 / 19.82 ms` | `1.16×` / `1.11×` / `1.20×` |
| W6b Watch Fanout Conc (1000w×16w) | `762,253/s` (`[704k, 762k, 793k]`) | `73.7 / 145.7 ms` | `1,054,907/s` (`[382k, 1.17M, 1.05M]`) | `16.8 / 45.4 ms` | `1.38×` / `1.14×` / `3.21×` |

### 4.3 Run B — Pre-Revert, Bundled (`go-build-3`: `MarshalChunked` + `limit > 0` `liveSnap` + `16 MiB` Memtable + Temporary `1 MiB/4 MiB` Inbound Window)

*Disclosure: Run B executed before reverting the `1 MiB/4 MiB` server inbound HTTP/2 window edit in `server/server.go` back to `4 MiB/16 MiB`, and bundles `MarshalChunked`, `liveSnap` gating, and `16 MiB` memtables without isolated ablation. All 27 workload runs: **`0` errors**, **`lc = 1`** on all 9 `x-etcd` nodes and all 9 `etcd` nodes.*  
*Disk: `x-etcd` `159.3–187.2 MB`/node vs `etcd` `309.8–417.3 MB`/node. `wal_fsync_avg`: `x-etcd` `5.95–8.96 ms` vs `etcd` `5.69–7.01 ms`. Leader RSS (post-W6b): `x-etcd` `208.4 / 229.1 / 319.0 MB` vs `etcd` `127.8 / 128.6 / 249.0 MB` (RSS goal NOT met).*

| Workload (3-Node HA Raft, n=3) | `etcd v3.7.4` med (runs) | `etcd` p50 / p99 | `x-etcd` med (runs) | `x-etcd` p50 / p99 | Ratio (med / meanR / p99) |
|---|---|---|---|---|---|
| W1 Lease CAS (256B, 64w) | `2,851/s` (`[2851, 2033, 2937]`) | `20.4 / 56.3 ms` | `3,508/s` (`[3220, 3508, 3888]`) | `16.7 / 69.4 ms` | `1.23×` / `1.39×` / `0.81×` |
| W2 Pod Put (20KB, 32w) | `860/s` (`[860, 639, 937]`) | `25.3 / 114.2 ms` | `1,502/s` (`[1502, 1544, 1500]`) | `19.8 / 51.8 ms` | `1.75×` / `1.92×` / `2.21×` |
| W3a Linear Get Leader (64w) | `83,901/s` (`[84k, 84k, 87k]`) | `0.68 / 2.00 ms` | `100,877/s` (`[100k, 118k, 101k]`) | `0.48 / 2.71 ms` | `1.20×` / `1.25×` / `0.74×` |
| W3b Linear Get Follower (64w) | `77,742/s` (`[73k, 78k, 78k]`) | `0.73 / 2.62 ms` | `110,052/s` (`[69k, 110k, 111k]`) | `0.51 / 1.63 ms` | `1.42×` / `1.26×` / `1.60×` |
| W4 10k-Key 20MB LIST (Idle) | `38.9/s` (`[35.5, 44.3, 38.9]`) | `23.1 / 29.7 ms` | `46.8/s` (`[45.7, 57.7, 46.8]`) | `16.4 / 23.1 ms` | `1.20×` / `1.26×` / `1.29×` |
| W5a Mixed Churn CAS (32w) | `1,465/s` (`[1465, 1425, 1691]`) | `18.8 / 48.0 ms` | `2,359/s` (`[862, 2498, 2359]`) | `13.7 / 26.3 ms` | `1.61×` / `1.25×` / `1.83×` |
| W5b Mixed Churn 20MB LIST (2w) | `44.2/s` (`[44.2, 39.9, 47.6]`) | `41.3 / 82.6 ms` | `72.3/s` (`[27.4, 74.6, 72.3]`) | `27.5 / 52.1 ms` | `1.64×` / `1.34×` / `1.59×` |
| W6a Watch Fanout Seq (500w×500p) | `69,116/s` (`[67k, 69k, 72k]`) | `6.81 / 19.49 ms` | `72,881/s` (`[45k, 73k, 89k]`) | `7.09 / 17.55 ms` | `1.05×` / `0.99×` / `1.11×` |
| W6b Watch Fanout Conc (1000w×16w) | `756,503/s` (`[764k, 726k, 757k]`) | `78.0 / 147.8 ms` | `1,080,091/s` (`[640k, 1.10M, 1.08M]`) | `16.7 / 30.0 ms` | `1.43×` / `1.26×` / `4.92×` |

### 4.4 Clean Post-Revert `n=3` Alternating Run (`f36df30`, `ROUNDS=3 ./benchmarking/run_ab_etcd.sh`)

*Executed directly via `ROUNDS=3 ./benchmarking/run_ab_etcd.sh` on `f36df30` (`4 MiB/16 MiB` server HTTP/2 windows restored, `8 MiB` byte-budget Raft log compaction, `MarshalChunked`, `limit > 0` `liveSnap`, `16 MiB` Pebble memtable). All 54 workload runs (`27` `etcd` + `27` `x-etcd`): **`0` errors**, **`lc = 1`** on all 18 nodes. Disk: `x-etcd` **`153.7–171.5 MB`/node** vs `etcd` **`438.9–444.4 MB`/node** (`2.6–2.8×` smaller). `wal_fsync_avg`: `x-etcd` `5.38–6.13 ms` vs `etcd` `5.50–6.24 ms`. Leader RSS (post-W6b): `x-etcd` `190.1 / 222.1 / 255.6 MB` (med `222.1 MB`) vs `etcd` `225.7 / 146.9 / 221.2 MB` (med `221.2 MB`); Follower RSS: `x-etcd` `53.6–119.9 MB` vs `etcd` `77.4–88.7 MB`.*

| Workload (3-Node HA Raft, n=3) | `etcd v3.7.4` med (runs) | `etcd` p50 / p99 | `x-etcd` med (runs) | `x-etcd` p50 / p99 | Ratio (med / meanR / p99) |
|---|---|---|---|---|---|
| W1 Lease CAS (256B, 64w) | `3,388.8/s` (`[3647, 3389, 3092]`) | `17.83 / 35.26 ms` | `3,998.3/s` (`[3999, 3998, 3972]`) | `16.15 / 30.70 ms` | `1.18×` / `1.19×` / `1.15×` |
| W2 Pod Put (20KB, 32w) | `1,059.6/s` (`[1060, 1061, 1042]`) | `23.60 / 89.46 ms` | `1,409.5/s` (`[1310, 1410, 1606]`) | `19.81 / 65.41 ms` | `1.33×` / `1.37×` / `1.37×` |
| W3a Linear Get Leader (64w) | `88,012/s` (`[88k, 87k, 93k]`) | `0.66 / 1.77 ms` | `119,732/s` (`[108k, 120k, 123k]`) | `0.46 / 1.58 ms` | `1.36×` / `1.31×` / `1.11×` |
| W3b Linear Get Follower (64w) | `83,182/s` (`[83k, 83k, 85k]`) | `0.71 / 1.80 ms` | `111,813/s` (`[112k, 113k, 112k]`) | `0.50 / 1.54 ms` | `1.34×` / `1.34×` / `1.17×` |
| W4 10k-Key 20MB LIST (Idle) | `44.9/s` (`[39.9, 46.6, 44.9]`) | `20.05 / 24.26 ms` | `57.9/s` (`[57.9, 53.1, 62.2]`) | `15.11 / 16.97 ms` | `1.29×` / `1.33×` / `1.43×` |
| W5a Mixed Churn CAS (32w) | `1,785.8/s` (`[1786, 1828, 1703]`) | `16.98 / 35.67 ms` | `2,104.2/s` (`[3212, 2104, 1928]`) | `15.29 / 24.33 ms` | `1.18×` / `1.36×` / `1.47×` |
| W5b Mixed Churn 20MB LIST (2w) | `49.8/s` (`[49.8, 50.6, 47.3]`) | `37.94 / 66.41 ms` | `67.3/s` (`[85.2, 67.3, 61.1]`) | `29.25 / 48.49 ms` | `1.35×` / `1.44×` / `1.37×` |
| W6a Watch Fanout Seq (500w×500p) | `64,360/s` (`[73k, 63k, 64k]`) | `6.87 / 22.58 ms` | `86,849/s` (`[87k, 87k, 77k]`) | `6.43 / 11.98 ms` | `1.35×` / `1.26×` / `1.89×` |
| W6b Watch Fanout Conc (1000w×16w) | `807,185/s` (`[807k, 814k, 724k]`) | `75.45 / 146.09 ms` | `1,243,350/s` (`[1.78M, 1.18M, 1.24M]`) | `14.46 / 27.87 ms` | `1.54×` / `1.79×` / `5.24×` |

### 4.5 Live 3-AZ GCP Multi-Zone WAN A/B (`n=1`, `3 × n4-standard-16`, `us-central1-{a,b,c}`, `32d2266`)

*Executed on 3 × `n4-standard-16` (`hyperdisk-balanced` 100 GB, Ubuntu 24.04) across `us-central1-a/b/c` in `k8s-project-albert-d8da` (`n=1` direct `x-etcd-ab` W1–W6b A/B; all VMs and firewall rule deleted and verified `0` orphans post-run; note: this is a direct 3-AZ WAN A/B, not a 5,000-KWOK-node `kube-apiserver` run; `W6a` throughput trailed at `0.83×`, `W3b` p99 was a tie at `0.99×`, and narrow `n=1` margins near `1.1–1.2×` on shared-tenancy VMs are within single-run variance). `0` errors on all 18 workloads. Leader changes: `x-etcd` **`lc = 1`** on all 3 zones vs `etcd v3.7.4` `lc = [1, 2, 2]`. Disk: `x-etcd` **`271.4–271.6 MB`/node** vs `etcd` **`916.3 MB`/node** (`3.37×` smaller). `wal_fsync_avg`: `x-etcd` `1.65–1.95 ms` vs `etcd` `1.29–1.61 ms`. Post-W6b RSS: `x-etcd` leader `332.9 MB` / followers `225.5–227.7 MB` vs `etcd` leader `212.0 MB` / followers `135.5–138.5 MB`.*

| Workload (3-AZ GCP `n4-standard-16`, n=1) | `etcd v3.7.4` | `etcd` p50 / p99 | `x-etcd` (`32d2266`) | `x-etcd` p50 / p99 | Ratio (ops / p99) |
|---|---|---|---|---|---|
| W1 Lease CAS (256B, 64w) | `10,789.0/s` | `5.77 / 10.16 ms` | `12,408.9/s` | `4.99 / 7.89 ms` | `1.15×` / `1.29×` |
| W2 Pod Put (20KB, 32w) | `3,453.9/s` | `8.62 / 21.42 ms` | `4,149.4/s` | `7.38 / 13.33 ms` | `1.20×` / `1.61×` |
| W3a Linear Get Leader (64w) | `29,117.7/s` | `2.19 / 2.85 ms` | `34,131.3/s` | `1.86 / 2.54 ms` | `1.17×` / `1.12×` |
| W3b Linear Get Follower (64w) | `15,880.5/s` | `4.02 / 4.59 ms` | `17,236.5/s` | `3.69 / 4.63 ms` | `1.09×` / `0.99×` |
| W4 10k-Key 20MB LIST (Idle) | `17.5/s` | `52.71 / 60.97 ms` | `29.3/s` | `30.01 / 38.65 ms` | `1.67×` / `1.58×` |
| W5a Mixed Churn CAS (32w) | `5,657.2/s` | `5.45 / 10.13 ms` | `6,537.2/s` | `4.71 / 8.07 ms` | `1.16×` / `1.25×` |
| W5b Mixed Churn 20MB LIST (2w) | `30.4/s` | `65.42 / 84.71 ms` | `59.8/s` | `33.52 / 48.60 ms` | `1.96×` / `1.74×` |
| W6a Watch Fanout Seq (500w×500p) | `207,922.7/s` | `2.67 / 4.99 ms` | `172,518.1/s` | `3.31 / 4.56 ms` | `0.83×` / `1.09×` |
| W6b Watch Fanout Conc (1000w×16w) | `1,898,857.1/s` | `84.57 / 177.98 ms` | `2,841,245.3/s` | `7.84 / 12.67 ms` | `1.50×` / `14.05×` |

*Follow-up Linux ext4 `fsync` vs `fdatasync` A/B (`n=1`, same 3 × `n4-standard-16` `us-central1-{a,b,c}` `hyperdisk-balanced` topology, `0` errors, `0` GCP orphans): switching `raftWAL` hot-path syncs (`Save`, `Compact`) from `f.Sync()` to `syscall.Fdatasync` (`server/raft_wal_linux.go`, `SyscallConn` + `EINTR` retry) reduced `wal_fsync_avg` across all 3 zones from `[1.77, 1.88, 2.23] ms` to **`[1.39, 1.46, 1.81] ms` (`-19%` to `-22%`)** and lifted single-writer sequential `W6a` watch fanout from `175,808/s` (`p99 4.95 ms`) to **`213,619/s` (`+21.5%`, `p99 3.89 ms`)**, exceeding `etcd v3.7.4`'s `207,923/s` (`p99 4.99 ms`).*

*Full 5-phase 5,000-KWOK-node `kube-apiserver v1.37.2` + `kwok v0.8.0` validation on 3-AZ `x-etcd` (`fe0e701`, dual 3-AZ clusters `main` + `leases`, `n=1`, `0` GCP orphans; harness in `benchmarking/gcp/boot_k8s_kwok.sh` and `benchmarking/gcp/run_gke_5phase_5k.py`): setup `5,000` nodes in `7.92 s` (`631.1/s`); Phase 1 (5,000-pod training) up `17.66 s` (`283.1 pods/s`) / delete `9.04 s` (`552.9 pods/s`); Phase 2 (mixed 3,846 train + 1,154 infer) `12.33 s` / `5.64 s`; Phase 3 (3,846-pod preemption storm) `159.34 s` (`24.1 preempts/s`); Phase 4 (recovery) `20.04 s` (`191.9 pods/s`); Phase 5 (5,000-pod drain) `9.15 s`. Across all 5 phases: **`lc = 1` on all 6 Raft members**, `wal_fsync_avg = [1.50, 1.13, 1.34] ms` across `112.6k` main fsyncs (`368–379 MB`/node) and `[1.11, 0.84, 1.00] ms` across `89.1k` lease fsyncs (`135–141 MB`/node), and `kube-apiserver` `etcd_request_duration_seconds` p99 stayed at **`31.6 ms` (`update`, `n=284,581`), `25.0 ms` (`get`, `n=56,546`), `99.0 ms` (`create`, `n=44,585`), `42.1 ms` (`delete`, `n=27,837`), and `24.7 ms` (`listStream`, `n=24`)**.*
---

## 5. Verification Matrix (Initial Public Release)

The original report recorded the following results. `internal/api`, `storage`, `mvcc`, and `server` ran before extraction of `stripURLScheme` in `cmd/x-etcd/main.go`; only `./cmd/...` and `golangci-lint run ./cmd/...` were repeated after that edit.

| Domain | Verification Artifact | Scope & Result |
|---|---|---|
| **Race-free concurrency** | `go test -race -count=1 ./internal/api/... ./storage/... ./mvcc/... ./cmd/... ./server/...` | PASS (`internal/api/etcdserverpb 1.30s`, `storage 4.46s`, `mvcc 4.52s`, `server 50.80s`; `./cmd/...` re-verified at `1.66s` incl. `TestStripURLScheme`). |
| **WAL framing & crash safety** | `TestRaftWALTornTailAndCompaction`, `TestRaftWALTwoSegmentTermOverwriteCompact`, `TestRaftWALIncomingSnapshotResetsLogSuffix`, `TestRaftWALAtomicReadyCutRevertsToPriorReady`, `TestRaftWALSyncOffsetAndStalePebbleRecovery`, `TestRaftWALPreallocReopenRotationAndTornHeaderOverZeros`, `TestRaftWALZeroHoleBeforeLaterRecordFailsLoudly` | 7/7 PASS under `-race`. Covers torn tails, mid-`Ready` cut rollback, two-segment term overwrite GC, incoming `MsgSnap` suffix reset vs `Compact` suffix retention, zero-tail reopen + 16 MiB rotation, torn header over zero fill, zeroed middle-record failure, synced-offset truncation, and stale legacy Pebble `r/e/*` coexistence. |
| **Raft stability, compaction & failover** | `TestRaftApplyLoopDecoupledFromHeartbeats`, `TestRaftLeaderStabilityUnderChurnAndCompaction`, `TestRaftByteBudgetCompactionBoundsMemoryStorage`, `TestRaftByteBudgetCompactionWithConfChangeInRetainedWindow`, `TestRaftByteBudgetCompactionStalledFollowerRecoversViaMsgSnap`, `TestRaft3NodeLeaderFailoverChaosWithRangeStream`, `TestRaftSnapshotTransferToLaggingFollower`, `TestRaftSnapshotTransferOver1MiB`, `TestRaftCrashRecoveryMidSnapshotRestore`, `TestRaftSnappyEntryDecodeAndCorruptHalt` | All PASS under `-race`. Covers 0 spurious leader changes under 2×-election-timeout stall (`2` pre-fix), byte-budget `MemoryStorage` bounding with `0` unexpected `MsgSnap` transfers on healthy clusters, `ConfChange` inside `(compactedIndex, appliedIndex]` persisting `r/snap` `Metadata.Index >= ccIdx` (mutation-verified: fails on pre-fix `CreateSnapshot(compactIdx, cs)` with `Metadata.Index=9 < ConfChange index=15`), and stalled follower lagging `> 2*RaftCompactCatchUpEntries` bounded on leader (`memBytes=229.6 KiB`) and recovering cleanly via lazy `MsgSnap`. |
| **Crash recovery, failover & partition observations** | `TestCrashDurabilitySIGKILL` (`pebble`, `badger`, `rocksdb`), `TestRaftPowerLossDropsUnsyncedMVCCAndReplaysCleanly`, `TestRaftRealPebbleStrictVFSPowerLossRecovery`, `TestRaftLinearizabilityCASAndReadsUnderLeaderFailover`, `TestRaftMultiKeyTxnLinearizabilityUnderAsymmetricPartition`, `TestLinearizabilityCheckerRejectsStaleRead` | Historical report: all passed under `-race`. The StrictVFS test found 50/50 keys after restart, but its earlier `k/` scan does not count `m/` MVCC records and peers can supply missing data. The original inference of complete local WAL recovery is unsupported. The failover run recorded 780 events. The partition run reported 297 events, 70 transfers, balance conservation, nondecreasing real-time revisions and final convergence. These checks do not exclude every stale read or invalid CAS. See the [review limits](research.md). |
| **Upstream K8s v1.37.0 CAS conformance** | `tools/k8s-conformance/` (`k8s.io/apiserver@v0.37.0/pkg/storage/testing`): `RunTestGuaranteedUpdate` (8 subtests, with `checkStoredKey`), `RunTestGuaranteedUpdateWithTTL`, `RunTestGuaranteedUpdateChecksStoredData`, `RunTestGuaranteedUpdateWithConflict`, `RunTestGuaranteedUpdateWithSuggestionAndConflict` | **5/5 suites (13/13 subtests) PASS** (`19.48s`) against single-node `x-etcd --backend=pebble` via `go.etcd.io/etcd/client/v3@v3.7.3` + `etcd3.New` (`prefix="/registry"`, `resourcePrefix="/pods"`). Note: `checkStoredKey` verifies stored key presence/non-emptiness (not full upstream `checkStorageInvariants` codec decode + empty `ResourceVersion`/`SelfLink` assertions). Isolated nested Go module keeps `k8s.io/apiserver` out of root `go.mod`. |
| **Wire equivalence** | `TestRangeResponseMarshalChunkedByteIdentical` | PASS under `-race`. Byte-for-byte identical output between `MarshalChunked` and `MarshalToVT` across 2,000 normal KVs + a `> 1 MiB` single KV. |
| **Static analysis & security** | `golangci-lint run ./...` (33 linters incl. `gosec`, `errcheck`, `govet`, `staticcheck`, `exhaustive`) | **`0 issues`**. |

---

## 6. Threats to Validity, Limitations & Open Research Questions

For independent reviewers evaluating or extending this work, the following methodological limitations and open problems remain:

1. **Single-host loopback hardware vs multi-AZ WAN**: All `n=3` A/B comparisons ran on one 8-core / 8 GiB Apple M3 laptop with shared APFS NVMe and loopback TCP. Host SSD/GC jitter caused run-to-run overlap on some workloads (e.g., `W5a`/`W5b` Round 1 dip, `W1` `0.81×` p99, `W3a` `0.74×` p99 in Run B). Multi-AZ WAN leader stability under 825 MB churn has not yet been re-verified on 3-AZ cloud VMs.
2. **Per-change ablation**: §4.4 provides a clean post-revert `n=3` alternating run on `f36df30` (beating `etcd v3.7.4` on 9/9 workloads across median ops/s, mean-of-ratios, p50, and p99); individual ablation separating `MarshalChunked`, `16 MiB` vs `64 MiB` Pebble `MemTableSize`, and `8 MiB` byte-budget compaction remains future work.
3. **Remaining leader live-heap gap (`+54.69 MB` across separate runs)**: Isolated leader-only `pprof` (Entry 7) closed the `raft.MemoryStorage` retention leak (`33.57 -> 6.04 MB`, `-82%`), leaving `71.26 MB` post-GC `inuse_space` vs `16.57 MB` on a verified `etcd v3.7.4` leader in a separate run (`+54.69 MB` delta: `44.94 MB` directly attributed to `mvcc.(*writeBatch).put` live values, `+4.54 MB` larger `impl.mergeBytes` catch-up suffix, `4.04 MB` in `grpc/mem.(*sizedBufferPool).Get`, and `~1.2 MB` residual). Closing the largest remaining share (`44.94 MB`) requires either cold-value eviction from `mvcc.keyIndex.latest` (disk-read tradeoff) or lowering `GOMEMLIMIT`/`GOGC`.
4. **Extended chaos & upstream conformance**: Joint `pebble/vfs.NewStrictMem()` power-loss (directory-entry durability + synced-prefix replay across Pebble MVCC and `raftWAL`), single-register failover linearizability, multi-key CAS + asymmetric TCP partition/heal linearizability, and upstream `k8s.io/apiserver@v0.37.0` `RunTestGuaranteedUpdate*` (5/5 suites, 13/13 subtests in `tools/k8s-conformance/`) are now automated; kernel-level block-device fault injection (`dm-flakey`) and the upstream etcd robustness suite remain future work.
5. **Baseline version delta**: Local A/B runs used Homebrew `etcd v3.7.4` rather than `v3.7.3` (same v3.7 bbolt/raft architecture, patch release difference).

---

## 7. Reproducibility Guide

```bash
# 1. Verify race-free unit, WAL, Raft stability, and differential tests
go test -race -count=1 ./internal/api/... ./storage/... ./mvcc/... ./cmd/... ./server/...

# 2. Run targeted Raft WAL crash/corruption/recovery suite
go test -race -v -count=1 ./server -run 'TestRaftWAL|TestRaftApplyLoopDecoupledFromHeartbeats|TestRaftLeaderStabilityUnderChurnAndCompaction'

# 3. Verify 33-linter static analysis & security checks
golangci-lint run ./...

# 4. Reproduce the alternating n=3 3-node HA Raft W1-W6b A/B benchmark vs upstream etcd
#    Uses cmd/x-etcd-ab (workload client) and benchmarking/run_ab_etcd.sh (orchestrator + telemetry).
ROUNDS=3 ETCD_BIN="$(command -v etcd)" ./benchmarking/run_ab_etcd.sh

# 5. Or run cmd/x-etcd-ab directly against any pre-existing 3-node cluster
go run ./cmd/x-etcd-ab --label=custom --endpoints=127.0.0.1:25379,127.0.0.1:25479,127.0.0.1:25579

# 6. Run upstream Kubernetes v1.37.0 RunTestGuaranteedUpdate* CAS conformance suite
(cd tools/k8s-conformance && go test -v -count=1 ./...)
```
