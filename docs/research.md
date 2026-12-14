# x-etcd research protocol

`v0.1.0-research` identifies a software snapshot for review. It does not certify durability, full etcd equivalence, a 65,000-node deployment, peer review or independent reproduction. The [journal](journal.md) contains historical reports. The tests below exercise this revision. A success in one category cannot validate the other.

## Questions and evidence

1. Can an acknowledged mutation disappear after loss of unsynced writes or log compaction? Compare acknowledged values and revisions with replayed state. One missing acknowledged mutation refutes recovery for that execution.
2. Can a reader see a failed batch or stale acknowledged state? Exercise delayed batches, rollback, failover and asymmetric partitions. A stale-read control must demonstrate that the checker can reject a bad history. Passing sampled histories is not a proof of linearizability.
3. What is the cost of separating Raft persistence, apply and MVCC reads? Measure service rate, tail latency, memory, disk, errors and elections together. An increase in throughput accompanied by more failed requests or fewer delivered events is not an improvement at equal service quality.

## Local evidence matrix

These are executable probes for the [journal's proposed invariants](journal.md), not proofs. Each row names the exact Go package and top-level tests required by the [local gate](../hack/check-commit.sh). The last column names a limit or an additional experiment. A missing, skipped or failing probe cannot count as a pass.

| Claim | Go package | Required local tests | Limit or falsifier |
|---|---|---|---|
| I1 | server | `TestRaftWALAtomicReadyCutRevertsToPriorReady`, `TestRaftWALTornTailAndCompaction` | A framed cut must not expose a partial Ready. Separately test response ordering relative to actual device sync. |
| I2 | server | `TestRaftWALSyncOffsetAndStalePebbleRecovery` | Exercise loss of a commit-only tail; not exhaustive over persisted applied-index and commit combinations. |
| I3 | server | `TestRaftLinearizabilityCASAndReadsUnderLeaderFailover` | Indirect evidence only. A dedicated cut between a follower acknowledgement and the leader's own persistence is still needed. |
| I4 | server | `TestRaftPowerLossDropsUnsyncedMVCCAndReplaysCleanly`, `TestRaftRealPebbleStrictVFSPowerLossRecovery`, `TestApplyBatchedEntryNoPrematureAppliedIndex` | Emulated sync boundaries, not physical power loss or a certification of every storage engine. |
| I5 | server | `TestRaftWALIncomingSnapshotResetsLogSuffix`, `TestRaftCrashRecoveryMidSnapshotRestore` | Check suffix replacement and restore interruption separately from local compaction. |
| I6 | server | `TestRaftWALTwoSegmentTermOverwriteCompact`, `TestRaftWALPreallocReopenRotationAndTornHeaderOverZeros` | Segment ordering and reopen, not all filesystem failure modes. |
| I7 | server | `TestRaftWALZeroHoleBeforeLaterRecordFailsLoudly` | A zeroed record followed by nonzero bytes must not be accepted as clean EOF. |
| I8 | mvcc | `TestMVCCReadNeverSeesUncommittedBatch`, `TestMVCCBatchErrorRollbackNoLeak`, `TestMVCCApplyBatchDecoupledSafety`, `TestMVCCDifferentialRandomOpsWithBatchFailures` | Check visibility and rollback; do not infer wait-free reads or a latency bound. |
| C1 | server | `TestLinearizabilityCheckerRejectsStaleRead`, `TestRaftMultiKeyTxnLinearizabilityUnderAsymmetricPartition` | Checker sensitivity and one partition schedule, not all histories. |
| C2 | internal/api/etcdserverpb | `TestRangeResponseMarshalChunkedByteIdentical` | Matching bytes for selected messages do not establish full wire conformance. |

Use [the setup and commands](../CONTRIBUTING.md) to check a trusted revision. A second team should start from a clean checkout, record the full commit ID and environment, retain its own outputs and explain discrepancies. Report the reviewer, date, independence, conflicts, failed attempts, affected claim and disposition privately. Reproduction requires independent work, not a local rerun or an automated review.

## Questions for a correctness review

These findings are from static inspection. They are not reproduced production failures.

- **Request identity across restart.** In [the Raft implementation](../server/raft.go), `propose` combines a member ID with an in-memory sequence. Application looks up a pending request by that ID. Test whether a committed but unapplied old Put can satisfy a new waiter after the sequence restarts: pause replay, submit the first new Put, withhold its replication, then resume replay. A successful response for an absent new key would falsify the acknowledgement contract.
- **Origin of recovered state.** The [StrictVFS test](../server/raft_linearizability_test.go) checks the wrong pre-replay prefix and allows peer recovery. Measure `m/` records and `r/applied` before and after the cut. Replay to a known durable commit boundary without peer entry or snapshot transfer. Controls that retain the MVCC batch or remove a required local WAL entry must fail the corresponding checks.
- **Transaction history.** The multi-key test checks conservation, revision order and convergence. A read of the old balances with the new header revision can pass those predicates. Record operands, results, errors and intervals; check a sequential specification including failed compares and ambiguous outcomes. Reject two successful CAS operations against the same prior revision.

### Partition experiment correction

The first local gate run on the review candidate passed 18 of 19 probes. The asymmetric-partition test did not observe a new leader after 1.2 seconds with member 2 partitioned. This does not distinguish delayed election from a liveness defect. The old test sampled once and could also accept a change to no leader. Inbound loss does not immediately suppress the leader's outgoing heartbeats. Quorum checks and randomized follower elections can outlast that sample.

The revised [partition test](../server/raft_linearizability_test.go) checks the initial leader, keeps the inbound fault and workload active, and requires both survivors to identify the same new leader before healing. The five-second observation budget bounds the experiment, not the service. Report the observed interval, including timeouts. Do not pool results with the old fixed-duration experiment or discard the initial failure.

## Reading the experiments

Sections 4.2–4.4 of the journal describe three different builds, each with three paired rounds on **one host**. Section 4.5 describes one cross-zone comparison. The observations are not interchangeable. The local validator checks nine workload rows per table, the printed medians against rounded run lists, and the reported throughput and p99 ratios against the displayed precision. It checks consistency, **not** measurement authenticity. It does not recover the raw samples, verify historical binaries or infer the cause of a speedup. The paired mean is a different statistic from the ratio of medians. Never average those two figures.

For new comparisons, predeclare the workload, client concurrency, object sizes, warmup, sample period, minimum successful operations, error policy and stopping rule. Use a disposable loopback testbed. Record both binary digests, toolchains, exact source revisions, CPU and memory limits, filesystem, sync policy, compression, configuration, workload order and seed. The [existing runner](../benchmarking/run_ab_etcd.sh) always runs upstream first within a round. This does not control order effects. Counterbalance order in a separate experiment before making causal claims.

Retain raw client JSON for both systems, per-member logs, telemetry, run order and the transformation into each table. The existing runner removes its temporary directory at exit: its console summary alone is **not** an archival dataset. Arrange capture before starting a publication run. Count successful client operations separately from attempts, watch deliveries separately from writes, errors and censored requests in separate columns, and distinguish per-round quantiles from pooled quantiles. Report the paired distribution, unfavorable workloads and missing data. Do not treat operations within a round as independent repetitions. Neither a single WAN run nor a KWOK workload estimates a production scale limit.

## Publication decision

The software is [Apache-2.0](../LICENSE); use [CITATION.cff](../CITATION.cff) for software credit. Confirm human contributions, author consent, conflicts, funding, third-party rights, dataset permissions and the manuscript license separately. Remove identifiers, private infrastructure details and local paths from materials for anonymous review as permitted by the venue. Keep the unredacted evidence private. Obtain approval before uploading anything. A public project name, commit history and ORCID can identify the authors.

**AI provenance for this baseline:** an OpenAI coding assistant drafted the citation and contribution materials, research protocol, validation scripts and editorial qualifications, revised the partition experiment, ran local checks and assisted with technical critique. This does not establish how the original implementation or historical results were produced. Verify and disclose that history separately. Human authors must verify the sources, methods, results and argument and write the submission themselves.

Before submission select a venue, track, year and stage, and record the policy check date. Verify the current rules rather than assuming a common template:

- [IEEE](https://conferences.ieeeauthorcenter.ieee.org/author-ethics/guidelines-and-policies/submission-policies/): check reuse, concurrent submission, generated content disclosures and the permitted manuscript version.
- [ACM](https://www.acm.org/publications/policies/new-acm-policy-on-authorship): document human responsibility and substantive tool use in the methods. Follow the [artifact criteria](https://www.acm.org/publications/policies/artifact-review-and-badging-current); a checkout is not a badge.
- [USENIX](https://www.usenix.org/conferences/submissions-policy): apply the specific call's anonymity and AI rules. For example, [OSDI '27](https://www.usenix.org/conference/osdi27/call-for-papers) has restrictions on generated prose and disclosure requirements for coding agents. Do not submit these notes as a paper.
- [arXiv](https://info.arxiv.org/help/submit/index.html): use the appropriate named-author preprint, source package and distribution license. Check [moderation](https://info.arxiv.org/help/moderation/index.html) and any venue restrictions before posting. A preprint is not peer review.

Keep the review tag immutable. Resolve findings in a new revision. Archive only an approved, redacted artifact with checksums, raw evidence, analysis code and a persistent reference. No archival deposit, independent evaluation or submission is claimed here.
