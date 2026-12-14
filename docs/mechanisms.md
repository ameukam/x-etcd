# What changed on the slow paths in arena-v1?

**The large-write tails line up with specific writes, not just large messages.** At 20 KiB the two slowest x-etcd transactions were updates 22 and 72 in both blocks. At 100 KiB the three slowest were 2, 22 and 62, in different orders. The Watch receipts identify the same updates. These are also the predicted boundaries for switching Pebble logs. The archived run did not trace those switches. The distinction between a prediction and a measured cause matters for all four findings below.

This is a **post hoc** investigation of [the complete S3NS acquisition](arena.md), not another performance trial. E denotes the dependency-adjusted upstream v3.7.3 build, X the x-etcd/Pebble build, B1 and B2 the mirrored blocks. The acquisition source was `7bcff0ec0679a57e4ece88c132e683b81b6a1c1a`. The local source links identify paths; use that revision for the historical implementation. The comparator references below are to the v3.7.3 source, not a current release. Neither the interrupted prefix nor a subsequent experiment contributes any sample.

## Native renewal: a different write path

The fastest X `KeepAliveOnce` exceeded the slowest E call by **at least 1,117 µs in each of the eight matched pairs**. Even excluding each series' first call as a sensitivity check, the median ratios are 17.30–19.15. This is not just the maximum of 32 calls or a single cold start. Each [client call](../internal/client/watch_lease.go) opens its own stream, sends one lease ID, closes the send direction and receives the result. Omitting the first call does **not** eliminate per-stream costs. The four sizes label the preceding work, not the renewal payload. These are serial renewals of a fresh 60-second lease at the sampled leader, not the concurrent 256-byte CAS surrogate.

* On X, [LeaseKeepAlive → renewRaft](../server/lease.go) queues IDs, up to 512 per group. Serial calls on this otherwise idle lease workload cannot coalesce with one another. [propose](../server/raft.go) sends `raftOpLeaseRenew` directly to Raft, bypassing the KV proposal batcher, then waits for application. `applyEntry` calls `renewBatch` with `r/applied`. It refreshes the heap in memory **and calls the ordinary backend Batch for the applied marker** before replying. This is not a new on-disk expiry record per renewal. On [Pebble](../storage/pebble.go), Batch requests Sync. In contrast, replicated KV [ApplyBatch → commitBatch](../mvcc/store.go) can use BatchNoSync under [Raft-mode startup](../server/server.go). A renewal therefore has both the Raft proposal path and a synchronous backend request. These are code obligations, not counts of physical flushes.
* On E, [LeaseRenew](https://github.com/etcd-io/etcd/blob/v3.7.3/server/etcdserver/v3_server.go) checks leadership, applied state as needed and authorization. The active leader can [avoid a fresh read barrier](https://github.com/etcd-io/etcd/blob/v3.7.3/server/etcdserver/server.go). The primary [lessor.Renew](https://github.com/etcd-io/etcd/blob/v3.7.3/server/lease/lessor.go) refreshes expiry and updates the notifier without a routine per-renewal proposal. Clearing a previously checkpointed remaining TTL is an exception. This does not imply that election, grant, expiry or revoke are local-only.

**Discriminator.** Bracket the isolated renewal loop with applied-index observations on a stable leader, compare with an idle control and exclude grant/revoke. Expect one applied entry per isolated X renewal versus no such sequence on E. Background proposals and asynchronous index publication need accounting. Index movement cannot separate quorum wait from the applied-marker write. Trace those two intervals and stream setup separately before assigning a cost to either. No lease semantics or failover guarantee follows from this latency contrast.

## Delayed WAL: the reversal survives removal of dispatch lag

At 256 writers and 6,500/s, both paths qualified in every normal and delayed cell. For each of 32,500 [scheduled calls](../benchmarking/arena/grid.go), let A be scheduled-to-response, D scheduled-to-dispatch and R dispatch-to-response, including client work. Independent rounding gives `D + R − A` of 0 or 1 µs. **Do not add p99s.** The ordinary X−E R99 gaps are −8,108 and −4,578 µs; delayed gaps are +6,826 and +6,189 µs. Even the smaller absolute gap exceeds the largest D in any of these cells. Since `R ≤ A ≤ R + max D` pointwise, scheduling lag alone cannot change either ordering. The reversal also appears at R50. Δ is delayed minus ordinary within build and block; Δ X−Δ E is a contrast of those changes, not a randomized treatment estimate.

`In RPC` is summed R divided by drain-inclusive workload time, the time-average number of these calls between dispatch and response, not server queue depth. Sort completions reconstructed as `floor(slot × 10⁹ / rate) + 1,000 × A` ns, starting at slot zero. Count adjacent gaps of at least 4,001 µs, certifying more than 4 ms even after rounding. Both delayed builds have hundreds of these gaps. X has higher occupancy in both delayed blocks, but not consistently more long gaps. A response burst is not an observed Raft batch. Neither a fixed 4 ms added to every request nor more frequent pauses alone accounts for the pattern.

The [build overlay](../benchmarking/arena/build.sh) sleeps **after** successful synchronization on each voter. X instruments [raftWAL.Save](../server/raft_wal.go) when `syncWrite` is true. E instruments [WAL.sync](https://github.com/etcd-io/etcd/blob/v3.7.3/server/storage/wal/wal.go), used by `Save` according to `MustSync` and also by other paths such as segment cuts. A marker per process establishes execution, not exposure per request. The delayed E binary has the [documented rebuild limitation](arena.md#acquisition-and-replay).

Both leaders can send appends before their local save. The simple explanation “only X serializes leader and follower fsync” misses that overlap. Two other mechanisms can interact:

1. X [proposeLoop](../server/raft.go) can collect KV proposals during an ongoing persistence interval until completion, a cap or a 15 ms timer. A longer save changes when a group can enter Raft and how many requests share it. A delay is not a per-proposal charge.
2. X `runLoop` finishes `persistReady` before enqueueing committed entries. E [hands off committed work before saving](https://github.com/etcd-io/etcd/blob/v3.7.3/server/etcdserver/raft.go); on the ordinary non-snapshot path [applyAll](https://github.com/etcd-io/etcd/blob/v3.7.3/server/etcdserver/server.go) applies entries before waiting for the persistence notification. A Ready containing previously committed work and new entries can expose that work to another save on X while E can overlap it. Commit-only HardState updates need not add a sync.

**Discriminator.** Count mixed Ready batches and trace arrival at the proposal queue, submission, save start/end, committed handoff, apply and response by request/index. A widening pre-submission interval supports grouping delay; an extra save before handoff on mixed Ready supports the second mechanism. Compare per-voter real sync and injected sleep separately. The [earlier instrumented study](headroom.md) illustrates that real sync and batch sizes can change under injection; its counters are not measurements of these cells. The archive cannot separate these alternatives, device scheduling on the shared disk, client work inside R or noise. It does not measure a durability difference.

## Peak RSS: the gap grows on followers too

For each process subtract the [pre-work VmHWM from the post-work VmHWM](../benchmarking/arena/run.py), not from current RSS. Sum across the three voters. Before display rounding, the final X−E gap equals the baseline gap plus the differences in the leader and two followers' rises. Assign roles by the observed workload leader, not endpoint position. Include the four ordinary rates qualifying on both builds in both blocks at **both** 256 and 512 writers. The 9,000/s hole at 256 excludes that rate from this width comparison; see the [full grid](arena.md#scheduled-slots).

At 6,500/s baseline differences are 5.88–8.99 MiB versus 63.62–64.76 MiB at the end. The two followers contribute 30.85–37.52 MiB of the gap through additional rise. At 12,000/s that contribution is 72.36–87.06 MiB; at 1,000/s it is slightly negative. A fixed startup premium or just leader-side request queues cannot explain this. The effect tracks more writes at a fixed width; rate and cumulative work are confounded by the five-second window.

Both implementations maintain revision histories: [X keyIndex.put](../mvcc/store.go) and [E keyIndex.put](https://github.com/etcd-io/etcd/blob/v3.7.3/server/storage/mvcc/key_index.go). X also holds latest values. The grid updates the **same 1,024 keys** without requesting MVCC compaction. Scale check: even charging X alone for one 16-byte revision per update on each of three voters at 60,000 updates gives only 2.75 MiB. One extra copy of every 256-byte update payload on each voter is 43.95 MiB, still below the 122–140 MiB final gap. These are logical byte counts, not upper bounds on allocations. They exclude capacity slack, objects, old backing arrays, transient copies and retained pages.

X stages and replays writes in `ApplyBatch`; [Pebble](../storage/pebble.go) can grow successive memtables to 16 MiB each, while [Raft](../server/raft.go) separately retains entries with byte- and index-triggered compaction. E [writes version records](https://github.com/etcd-io/etcd/blob/v3.7.3/server/storage/mvcc/kvstore_txn.go) through a [buffered, mapped bbolt backend](https://github.com/etcd-io/etcd/blob/v3.7.3/server/storage/backend/backend.go). None of these sizes is a process RSS limit.

**Discriminator.** Hold the update count fixed while varying rate, and separately hold rate fixed while extending duration. Sample current anonymous/file RSS, live and reserved Go memory, memtable sizes and retained Raft bytes by role through quiescence. A high water mark cannot fall after reclamation. This archive has neither simultaneous peaks nor heap profiles and cannot identify a leak, plateau or allocator.

## Large Txn/Watch: shared spikes, small but nonzero receipt skew

The [size client](../benchmarking/arena/sizes.go) measures both T (Txn return) and W (independently timestamped Watch receipt) from the **same transaction start**. It waits for both before progressing. Pair by update index, not by sorted rank. `W < T` counts earlier receipts; median W−T and p99 of absolute W−T are calculated *after* pairing. They are client receipt skews, not measured notification or replication times. At 20 KiB on X, median skew is −1/+3 µs and absolute p99 at most 129 µs; both tails pick the same two operations. At 100 KiB the median gap grows to 85–89 µs versus 30 µs on E, consistent with a separate delivery cost, yet the top three still coincide. X is not consistently slower at 100 KiB. Watch transport alone is a poor explanation for the shared multi-millisecond spikes.

X `ApplyBatch` commits, republishes and invokes the Watch hook before [waking the Txn waiter](../server/raft.go). E's [watchable write End](https://github.com/etcd-io/etcd/blob/v3.7.3/server/storage/mvcc/watchable_store_txn.go) also notifies in the write path. Both receipts can reflect the same upstream stall. Extra encoding, attempted compression and Watch delivery remain possible costs, but a constant per-byte penalty does not predict the repeatable slow ordinals within a fixed size.

### A specific storage prediction

[Pebble v1.1.5 starts at 256 KiB](https://github.com/cockroachdb/pebble/blob/v1.1.5/open.go). When [prepare cannot reserve the next batch](https://github.com/cockroachdb/pebble/blob/v1.1.5/mem_table.go), [makeRoomForWrite](https://github.com/cockroachdb/pebble/blob/v1.1.5/db.go) rotates the Pebble WAL and memtable. `rotateWAL` closes the old log, creates or recycles a file and syncs the directory. `newMemTable` doubles the target up to the configured cap. This is **not the separate Raft WAL** used by the delay overlay. NoSync on ordinary KV batches does not bypass this rotation work.

For one successful write per batch, approximate bytes by the uncompressed value plus **103**: an 18-byte revision key, 41 bytes of framing and CRC, 14-byte application key, `x/rev` and `r/applied` with 8-byte values. Ignore Pebble overhead and small bootstrap records. For each successive capacity take the integer number of such writes that fit. The next write crosses the boundary. At 20 KiB this gives 12, 25 and 50 writes in the first three tables: `12 + 25 + 1 − 16 = 22`, then 72. At 100 KiB the capacities hold 2, 5, 10, 20 and 40 writes: updates 2, 22 and 62. These estimates are specific to the large, changing payloads. Do not extrapolate the approximation to small or compressible records.

The [untimed storage control](../server/arena_mechanism_test.go) exercises the real MVCC ApplyBatch and Pebble implementation over an in-memory filesystem, including revision compares and an applied marker. It checks which updates change the newest `.log` file. It requires the predicted ordinals, no switch on the 256-byte control, and a one-update displacement when an extra incompressible value precedes the same 16 seeds and 128 updates. It does not exercise elections, RPC, Watch delivery, startup metadata or physical disk service. The 17-seed column is a **prediction**, not an arena-v1 treatment.

The last table counts 16-seed candidates present in **both** top-three lists. All ten candidate occurrences across the four large X cells hit; none do on E, which does not use Pebble. To check a competing time-based explanation, order the slowest two Txns at 20 KiB or three at 100 KiB chronologically. Between successive positions a and b sum `max(Tᵢ,Wᵢ)` from a through b−1. These spans omit payload generation, validation and loop overhead; they are not wall-clock intervals. On E all six are about 103–106 ms. Its [backend timer](https://github.com/etcd-io/etcd/blob/v3.7.3/server/storage/backend/backend.go) defaults to 100 ms and resets after checking and committing pending work under [batch locks](https://github.com/etcd-io/etcd/blob/v3.7.3/server/storage/backend/batch_tx.go). X spans vary from 60 to 127 ms despite stable ordinals. This suggests testing a timer on E against a byte threshold on X, not attributing E's spikes to a timer without a trace.

**Discriminator.** Shift the initial bytes without changing the timed calls. X peaks should move with the predicted log transitions, not stay at the same Txn numbers. Contrast with E and record actual switch and commit events. The alignment was discovered after examining these samples; it is not an independent prediction test, and the two builds' calls are not synchronized. Two mirrored blocks on one host do not support significance or a general capacity claim.

## Replay

From the repository root with Python 3.11 or later:

```sh
python3 -B benchmarking/mechanisms.py benchmarking/data/arena-v1
python3 -B -m unittest discover -s benchmarking -p test_mechanisms.py -v
```

The [replay](../benchmarking/mechanisms.py) pins the complete compressed JSONL digest from the [manifest](../benchmarking/data/arena-v1/sha256), walks the frozen schedule and requires each selected cell to pass the [arena checks](../benchmarking/arena_report.py). It computes nearest ranks within cells. B1 and B2 are paired separately, never pooled. Compare stdout byte for byte with the text between the replay comments below, including its final newline. The [negative controls](../benchmarking/test_mechanisms.py) cover re-pairing with unchanged marginals, missing slots, rounding, reversed completion order, incorrect leader assignment and archive substitution. For the separate storage control, with the [local Go dependencies](../CONTRIBUTING.md) already available:

```sh
GOWORK=off GOPROXY=off GONOPROXY=none GOTOOLCHAIN=local GOENV=off go test -race -count=1 -run '^TestArenaMechanismPebbleRotation$' -v ./server
```

<!-- replay:start -->
### Native renewal (µs except ratio)

| Prior bytes, block | E p50 | X p50 | min X − max E | p50 X/E after first |
|---|---:|---:|---:|---:|
| 256 B1 | 81 | 1550 | 1133 | 19.14 |
| 256 B2 | 81 | 1551 | 1247 | 19.15 |
| 2048 B1 | 84 | 1502 | 1180 | 17.88 |
| 2048 B2 | 86 | 1488 | 1117 | 17.30 |
| 20480 B1 | 81 | 1528 | 1236 | 18.86 |
| 20480 B2 | 87 | 1556 | 1260 | 17.89 |
| 102400 B1 | 88 | 1557 | 1304 | 17.69 |
| 102400 B2 | 87 | 1562 | 1270 | 17.95 |

### CAS at 256 writers and 6,500/s (µs except occupancy and gap count)

| Cell | A99 | max D | R50 | R99 | mean D | mean R | In RPC | Gaps >4 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| pressure B1 E | 14392 | 1841 | 5867 | 13915 | 423.6 | 6226.5 | 40.4 | 66 |
| pressure B1 X | 6349 | 1683 | 2055 | 5807 | 419.2 | 2250.7 | 14.6 | 10 |
| delay B1 E | 20985 | 1614 | 15005 | 20472 | 459.7 | 15183.3 | 98.4 | 868 |
| delay B1 X | 27841 | 1361 | 23237 | 27298 | 492.0 | 22595.3 | 146.4 | 911 |
| pressure B2 E | 14026 | 1522 | 5908 | 13727 | 425.0 | 6252.3 | 40.6 | 63 |
| pressure B2 X | 9706 | 1620 | 2056 | 9149 | 417.5 | 2381.3 | 15.5 | 23 |
| delay B2 E | 21335 | 1744 | 14978 | 20846 | 459.6 | 15125.0 | 98.1 | 862 |
| delay B2 X | 27540 | 1312 | 21551 | 27035 | 490.5 | 19697.9 | 127.8 | 853 |

| p99 | Normal X−E | Delayed X−E | Δ E | Δ X | Δ X−Δ E |
|---|---:|---:|---:|---:|---:|
| arrival B1 | -8043 | 6856 | 6593 | 21492 | 14899 |
| rpc B1 | -8108 | 6826 | 6557 | 21491 | 14934 |
| arrival B2 | -4320 | 6205 | 7309 | 17834 | 10525 |
| rpc B2 | -4578 | 6189 | 7119 | 17886 | 10767 |

### High water marks (MiB)

| Writers @ rate | E rise | X rise | Base X−E | Leader rise X−E | Followers rise X−E | Final X−E |
|---|---:|---:|---:|---:|---:|---:|
| 256 @ 1000 B1 | 53.91 | 58.45 | 11.54 | 5.46 | -0.93 | 16.07 |
| 256 @ 1000 B2 | 55.28 | 64.16 | 6.25 | 9.68 | -0.79 | 15.13 |
| 256 @ 3250 B1 | 69.20 | 87.55 | 0.93 | 9.27 | 9.08 | 19.29 |
| 256 @ 3250 B2 | 70.76 | 91.00 | 7.14 | 7.82 | 12.42 | 27.38 |
| 256 @ 6500 B1 | 84.34 | 141.80 | 6.88 | 19.94 | 37.52 | 64.34 |
| 256 @ 6500 B2 | 84.92 | 139.55 | 8.99 | 23.79 | 30.85 | 63.62 |
| 256 @ 12000 B1 | 115.73 | 234.61 | 5.31 | 37.00 | 81.88 | 124.19 |
| 256 @ 12000 B2 | 113.04 | 247.84 | 4.72 | 47.74 | 87.06 | 139.52 |
| 512 @ 1000 B1 | 58.95 | 58.20 | 8.23 | 3.02 | -3.77 | 7.49 |
| 512 @ 1000 B2 | 59.09 | 63.40 | 7.29 | 7.05 | -2.74 | 11.59 |
| 512 @ 3250 B1 | 66.77 | 88.01 | 2.91 | 10.90 | 10.34 | 24.15 |
| 512 @ 3250 B2 | 70.43 | 90.76 | 7.69 | 10.49 | 9.84 | 28.02 |
| 512 @ 6500 B1 | 80.77 | 138.56 | 5.88 | 20.50 | 37.30 | 63.67 |
| 512 @ 6500 B2 | 83.96 | 141.27 | 7.45 | 21.81 | 35.50 | 64.76 |
| 512 @ 12000 B1 | 116.86 | 233.05 | 6.21 | 41.47 | 74.72 | 122.41 |
| 512 @ 12000 B2 | 117.48 | 230.83 | 13.00 | 40.98 | 72.36 | 126.34 |

### Same-update Txn and Watch receipts (µs except count)

| Bytes, block, build | T50 | T95 | T99 | W99 | W < T | Median W−T | Abs skew p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 256 B1 E | 692 | 2397 | 3031 | 2665 | 101 | -6 | 84 |
| 256 B1 X | 591 | 1884 | 2218 | 2189 | 113 | -5 | 32 |
| 256 B2 E | 676 | 2038 | 2704 | 2700 | 113 | -5 | 100 |
| 256 B2 X | 613 | 1751 | 2452 | 2464 | 113 | -5 | 28 |
| 2048 B1 E | 1301 | 2439 | 3393 | 3389 | 96 | -5 | 34 |
| 2048 B1 X | 1383 | 2361 | 2707 | 2701 | 102 | -4 | 33 |
| 2048 B2 E | 1318 | 2424 | 3743 | 3750 | 103 | -5 | 66 |
| 2048 B2 X | 1378 | 2478 | 2568 | 2544 | 108 | -6 | 29 |
| 20480 B1 E | 2083 | 2615 | 4853 | 4851 | 62 | 0 | 44 |
| 20480 B1 X | 2152 | 2901 | 5261 | 5256 | 64 | -1 | 129 |
| 20480 B2 E | 2101 | 2859 | 5079 | 5174 | 64 | -1 | 95 |
| 20480 B2 X | 2165 | 2638 | 6374 | 6320 | 51 | 3 | 65 |
| 102400 B1 E | 2726 | 3514 | 9329 | 9358 | 24 | 30 | 165 |
| 102400 B1 X | 2885 | 3740 | 8043 | 8128 | 3 | 89 | 335 |
| 102400 B2 E | 2739 | 3434 | 7859 | 7919 | 14 | 30 | 208 |
| 102400 B2 X | 2822 | 3466 | 8929 | 9029 | 1 | 85 | 284 |

### Slowest updates and Pebble boundary candidates (one-based)

| Bytes, block, build | Txn top 3 | Watch top 3 | 16 seeds | 17 seeds | Hits (16) | Spans µs |
|---|---:|---:|---:|---:|---:|---:|
| 20480 B1 E | 88, 40, 18 | 88, 40, 18 | 22, 72 | 21, 71 | 0 | 103916 |
| 20480 B1 X | 72, 22, 58 | 72, 22, 58 | 22, 72 | 21, 71 | 2 | 114969 |
| 20480 B2 E | 41, 86, 10 | 41, 86, 10 | 22, 72 | 21, 71 | 0 | 104769 |
| 20480 B2 X | 72, 22, 64 | 72, 22, 64 | 22, 72 | 21, 71 | 2 | 110822 |
| 102400 B1 E | 30, 65, 101 | 30, 65, 101 | 2, 22, 62 | 1, 21, 61 | 0 | 104676, 105398 |
| 102400 B1 X | 22, 62, 2 | 22, 62, 2 | 2, 22, 62 | 1, 21, 61 | 3 | 69371, 127476 |
| 102400 B2 E | 66, 31, 103 | 66, 31, 103 | 2, 22, 62 | 1, 21, 61 | 0 | 103213, 105814 |
| 102400 B2 X | 62, 22, 2 | 62, 22, 2 | 2, 22, 62 | 1, 21, 61 | 3 | 60213, 119649 |
<!-- replay:end -->

An OpenAI coding assistant performed the exploratory analysis and drafted this interpretation. Independent reproduction and review remain outstanding.
