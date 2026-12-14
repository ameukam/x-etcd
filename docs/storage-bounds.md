# Storage bounds at four checkpoints

Can a follower reclaim space without losing an acknowledged value, exposing a rejected compaction or serving an old image as a linearizable read? Run these checks from the repository root with the [local gate prerequisites](../CONTRIBUTING.md):

```sh
go test -mod=readonly -race -count=1 -v ./server \
  -run '^TestRaft(StorageBounds|FailedCheckpointRecovery|SnapshotCuts|CrashWindows|WALSyncOffsetAndStalePebbleRecovery|WALAtomicReadyCutRevertsToPriorReady|WALIncomingSnapshotResetsLogSuffix|WALTwoSegmentTermOverwriteCompact)$'
go test -mod=readonly -race -count=1 -v ./mvcc \
  -run '^TestMVCC(FailedCompactVisibility|CompactBatchErrorNoTreeMutation|CompactConcurrentHistoricalReadNoMissingKey|CompactBackendEquivalence|WatchCommitOrderAndCompactNoDeadlock|ReadNeverSeesUncommittedBatch|ApplyBatchDecoupledSafety|DifferentialRandomOpsWithBatchFailures)$'
```

Require each named test to pass. Retain the output, including failed attempts. The [server checks](../server/raft_storage_bounds_test.go) control the order of proposal, persistence, application and recovery. Voter 3's committed appends are inputs to a real Raft follower, **not** evidence that a quorum committed them. The tests use server methods and their replies, not gRPC, peer sockets, election timers or the background apply queue. [CrashWindows](../server/raft_crash_windows_recovery_test.go) separately drives two voters across nine reply and durability boundaries. [SnapshotCuts](../server/raft_snapshot_cuts_test.go) checks nine WAL prefixes, including an incoming snapshot that supersedes a divergent suffix.

## What the resource check rejects

`TestRaftStorageBounds` starts after the three membership entries and an empty entry at index 4. It uses real files and Pebble. It writes one cold key once and overwrites one hot key, using deterministic 8 KiB values. Each Put has its own entry. The waves are 8, 5, 5 and 5 writes. Interval compaction is off, the payload trigger is 64 KiB and the preferred catch-up window is two entries. The test joins compaction after each apply. A trigger is **not** a peak memory cap.

- At each byte-triggered checkpoint, require one WAL rotation. Three framed Put commands fit the 32 KiB half-budget; four do not. Count their bytes independently from the retained entries and compare with the memory counter. This measures entry data, not heap allocations, RSS or queued work.
- Read every retained hot revision before pruning. Then compact MVCC through `head - 2`, preserving the revision at that boundary. Require exactly four records: the cold anchor and three hot versions. Check values, creation and modification revisions, version numbers and applied markers. Reject a successful Range or history scan one revision below the floor.
- After this Compact, require one Raft WAL file, no larger than one preallocated segment (16 MiB here). Its used prefix must be smaller than one Put value: only the checkpoint and a Compact command remain. Logical length is not allocated blocks.
- After explicit Pebble flush and disk compaction, require active SST and Pebble WAL bytes below the first wave's **uncompressed user payload** (65,536 bytes). The final compressed snapshot must also beat this baseline. This tests reclamation for this input, not a backend quota. Report Pebble's total separately: obsolete files, recycled WAL space and cleanup scheduling can make it larger than the live set.

Example observation, Go 1.27.5 darwin/arm64 with `-race`, in bytes. Use the inequalities above, not exact equality with these observations, on a new run.

| Head revision | Raft checkpoint | Retained payload | Used Raft WAL | Active Pebble | Total Pebble |
|---:|---:|---:|---:|---:|---:|
| 9 | 12 | 24,696 | 108 | 34,146 | 102,450 |
| 14 | 18 | 24,696 | 108 | 34,040 | 170,257 |
| 19 | 24 | 24,696 | 108 | 34,042 | 170,414 |
| 24 | 30 | 24,696 | 108 | 34,040 | 170,556 |

The lazy snapshot was 33,120 bytes at index 31. Reopen the source and verify the exact Compact entry after checkpoint 30. Install the snapshot on another follower, check the same history, append one more acknowledged Put and reopen it. The restored suffix must contain that command and only that command. These are isolated reopens, not repairs from peers.

## Failure controls

**Failed checkpoint.** `TestRaftFailedCheckpointRecovery` uses Pebble and a separate Raft WAL on a strict in-memory filesystem. Sync a checkpoint at index 4. Acknowledge three Puts whose entries and commits were persisted together. Reject the next checkpoint's backend batch before it reaches Pebble. Neither the checkpoint nor the WAL sequence may advance. Ignore close-time syncs and reset the filesystem to synced state. Require zero workload records and marker 4, but the original three WAL commands and commit 7. A default Range must request ReadIndex rather than returning that empty image; withhold the response and cancel the request. Replay must restore all three writes and marker 7. Checkpoint successfully, repeat the cut and require the same data with no pending suffix. This models loss of unsynced writes, not a real power cut or an ambiguous I/O error after persistence.

**Failed MVCC deletion.** [TestMVCCFailedCompactVisibility](../mvcc/storage_bounds_test.go) writes versions at revisions 2 and 3. Pause Compact(3) inside a rejecting backend batch. If a reader can enter, Range(2) must still return the old value. If blocked, it must see that value after the failure. Only a subsequent successful Compact may make the revision unavailable.

For the negative control, run this test alone in a disposable pre-fix checkout with the new test file and the original `mvcc/store.go` (SHA-256 `025f2fe956bae51c8961ce2431894c406e683a88faf28a9489d60666cf7da945`). It reported `etcdserver: mvcc: required revision has been compacted` during the rejected batch, then allowed revision 2 again. Compaction now publishes its floor only after success and excludes readers while deleting records the old index may still reference. **Even latest reads can wait during an advancing Compact.** No read latency bound follows from this fix or these tests.
