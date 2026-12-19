# x-etcd research protocol

`v0.1.1-research` is a correction to `v0.1.0-research`, not a new performance study. It does not certify durability, full etcd equivalence, a 65,000-node deployment, peer review or independent reproduction. The [journal](journal.md) contains historical reports. The tests below exercise the working revision. The [recovery model](model/README.md) has two references and seven negative controls. The subsequent [election study](model/Election.md) adds two references and four negative controls. A success in one category cannot validate another.

[Trace replay](model/Replay.md) adds one finite compatibility check with two rejection controls. The [machine-readable registry](claims.json) associates the questions below with their evidence rows, model profiles and limits. It distinguishes live observations from controlled deliveries and selected recovery images.
## Questions and evidence

1. Can an acknowledged mutation disappear after loss of unsynced writes or log compaction? Compare acknowledged values and revisions with replayed state. One missing acknowledged mutation refutes recovery for that execution.
2. Can a reader see a failed batch or stale acknowledged state? Exercise delayed batches, rollback, failover and asymmetric partitions. A stale-read control must demonstrate that the checker can reject a bad history. Passing sampled histories is not a proof of linearizability.
3. What is the cost of separating Raft persistence, apply and MVCC reads? Measure service rate, tail latency, memory, disk, errors and elections together. An increase in throughput accompanied by more failed requests or fewer delivered events is not an improvement at equal service quality.
4. What distinguishes a delayed election from a conflicting leader or a lagging observer? Which voter set can admit a change while messages are delayed? Separate durable voting, eventual agreement, observations within five seconds, actual lease operations and membership admission.

[The S3NS crossover](arena.md) extends Q3 on a separate Linux guest. It compares both implementations at fixed arrival schedules and excludes incomplete delivery from latency and cost comparisons. Do not pool it with the development-host measurements.

[The three-zone crossover](zonal.md) tests fixed-load delivery (Q3), process recovery (Q1), API behavior and ambiguous writes (Q2), and quorum loss (Q4). It uses a different revision, topology and machine allocation. Do not attribute differences between studies to network latency alone. The preregistered primary endpoint is complete service, not the latency of the subset that returned.

## Local evidence matrix

These are executable probes for the [journal's proposed invariants](journal.md), not proofs. Each row names the exact Go package and top-level tests required by the [local gate](../hack/check-commit.sh). The last column names a limit or an additional experiment. A missing, skipped or failing probe cannot count as a pass.

| Claim | Go package | Required local tests | Limit or falsifier |
|---|---|---|---|
| I1 | server | `TestRaftWALAtomicReadyCutRevertsToPriorReady`, `TestRaftWALTornTailAndCompaction` | A framed cut must not expose a partial Ready. Separately test response ordering relative to actual device sync. |
| I2 | server | `TestRaftWALSyncOffsetAndStalePebbleRecovery` | Exercise loss of a commit-only tail; not exhaustive over persisted applied-index and commit combinations. |
| I3 | server | `TestRaftLinearizabilityCASAndReadsUnderLeaderFailover`, `TestRaftStopExcludesLaterLinearizableReads` | Indirect evidence only. A dedicated cut between a follower acknowledgement and the leader's own persistence is still needed. |
| I4 | server | `TestRaftPowerLossDropsUnsyncedMVCCAndReplaysCleanly`, `TestRaftRealPebbleStrictVFSPowerLossRecovery`, `TestApplyBatchedEntryNoPrematureAppliedIndex` | Emulated sync boundaries, not physical power loss or a certification of every storage engine. |
| I5 | server | `TestRaftWALIncomingSnapshotResetsLogSuffix`, `TestRaftCrashRecoveryMidSnapshotRestore` | Check suffix replacement and restore interruption separately from local compaction. |
| I6 | server | `TestRaftWALTwoSegmentTermOverwriteCompact`, `TestRaftWALPreallocReopenRotationAndTornHeaderOverZeros` | Segment ordering and reopen, not all filesystem failure modes. |
| I7 | server | `TestRaftWALZeroHoleBeforeLaterRecordFailsLoudly` | A zeroed record followed by nonzero bytes must not be accepted as clean EOF. |
| I8 | mvcc | `TestMVCCReadNeverSeesUncommittedBatch`, `TestMVCCBatchErrorRollbackNoLeak`, `TestMVCCApplyBatchDecoupledSafety`, `TestMVCCDifferentialRandomOpsWithBatchFailures`, `TestApplyBatchInsertThenCompare` | Check visibility, rollback and agreement between published and reopened state; do not infer wait-free reads or a latency bound. |
| C1 | server | `TestLinearizabilityCheckerRejectsStaleRead`, `TestLinearizabilityCheckerCASOutcomes`, `TestLinearizabilityCheckerAmbiguousWrites`, `TestRaftMultiKeyTxnLinearizabilityUnderAsymmetricPartition` | Checker sensitivity and one partition schedule, not all histories. |
| C2 | internal/api/etcdserverpb | `TestRangeResponseMarshalChunkedByteIdentical` | Matching bytes for selected messages do not establish full wire conformance. |
| C3 | server | `TestRaftReplayDoesNotCompleteNewRequest`, `TestRaftCommandReplayCompatibility`, `TestRaftSnappyEntryDecodeAndCorruptHalt`, `TestRaft3NodeFullRestartPersistence` | Old replay must not resolve a new caller. Exercise old command formats separately from restart. |
| C4 | server | `TestRaft3NodeClusterMembershipReplication`, `TestRaft3NodeFollowerKeepAliveAndAuthFailover`, `TestRaft3NodeLeaseReplicationAndFailover` | Membership, JSON commands and leases must still round-trip. Not a mixed-version upgrade certification. |
| C5 | server | `TestLeaseElectionRequiresLiveQuorum`, `TestLeaseElectionObservationWindow`, `TestRaft3NodeLeaseReplicationAndFailover` | Reject conflicting, outdated, cross-round and late observations. Separate initial agreement from agreement after stopping the leader. Compare with [the election controls](model/Election.md), not a wall-clock liveness guarantee. |
| C6 | server | `TestRaftCrashWindows` | Nine follower cuts, one Put. [Replay](model/Replay.md) compares data, marker, revision, response and witness. No physical power-loss claim. |
| C7 | server | `TestRaftSnapshotCuts` | Nine file prefixes covering local compaction, incoming snapshot and a later append. Not a refinement of the fixed-prefix recovery model. |
| C8 | server | `TestRaftSplitSchedule` | Two controlled split rounds and one winning round against Raft v3.7.0. No wall-clock or production transport inference. |
| C9 | server | `TestRaftRestartHistory` | [Three seeded process cuts](pressure.md) during a competing CAS, published winner, recovered prefix and two inconsistent recovery controls. Not a multi-member power failure. |
| C10 | server | `TestRaftStorageBounds`, `TestRaftFailedCheckpointRecovery` | [Four checkpoints, failed batch and independent reopens](storage-bounds.md). Retained payload is not peak heap or disk use. |
| C11 | mvcc | `TestMVCCFailedCompactVisibility`, `TestMVCCCompactBatchErrorNoTreeMutation`, `TestMVCCCompactConcurrentHistoricalReadNoMissingKey`, `TestMVCCCompactBackendEquivalence`, `TestMVCCWatchCommitOrderAndCompactNoDeadlock` | A rejected compaction must not advertise a new history floor. Blocking during delete is allowed. |
| C12 | server | `TestRevokedLeaseAttachment`, `TestP0WatchNonBlockingUnsyncedFragmentAndProgress`, `TestP0WatchUnsyncedConcurrentWritesNoDuplicateOrLoss`, `TestP1SharedLeaseExpiryDistinctRevsWatchResume`, `TestWatchConcurrentWriterCoalescing`, `TestGracefulStopWithActiveWatchAndLeaseStream`, `TestServerEtcdV3EndToEnd` | [Client and storage controls](compatibility.md), replicated rollback and watch recovery. The gate separately forces both watch creation cuts. No mixed-version claim. |
| C13 | server | `TestMembershipAdmissionFence` | [Membership STPA and model](model/Membership.md): count old voters, reject overlapping changes and require the enlarged majority. Not dispatcher refinement. |
| M10 | server | `TestArenaMechanismPebbleRotation` | [Post hoc analysis](mechanisms.md) and extra-seed displacement. An observed rotation ordinal is not a measured cost. |
| M4 | cmd/x-etcd-ab | `TestListNearestRankAndRawOrder`, `TestListPilotRejectsChangedSnapshot` | Reject changed data or metadata as well as invalid samples. Not an uncertainty estimate. |
| M5 | cmd/x-etcd-ab | `TestFixedArrivalsAccountForOverload`, `TestFixedArrivalsNonDivisibleRate` | Scheduled CAS load, not a guarantee of matching completed load. |
| M6 | cmd/x-etcd-ab | `TestWatchAllConnectionsAndUniqueDeliveries`, `TestWatchRejectsDuplicatesGapsAndBadEvents`, `TestWatchTimeoutAndEarlyClose` | Require delivery on each subscription. Check duplicates, gaps, cancellation and early stream closure. |
| M7 | cmd/x-etcd-ab | `TestPressureSeedRejectsWrongRevision`, `TestPressureOverloadDrain` | [Renewal surrogate](pressure.md): reject stale seed revisions, retain misses and include drain in the rate. Not an end-to-end Kubernetes load test. |
| M8 | cmd/x-etcd-ab | `TestHeadroomSchedulerSlots`, `TestHeadroomPlan`, `TestHeadroomTelemetry`, `TestHeadroomStableLeader` | [Headroom controls](headroom.md): distinguish dispatch opportunities from RPCs, require the prescribed width and reject missing counters or leadership changes. No exclusive bottleneck attribution. |
| M9 | cmd/x-etcd-ab | `TestPulsePlan`, `TestPulseBoundaries`, `TestPulseLateResponses`, `TestPulseStripeAcrossDownshift`, `TestPulseAudit` | [Pulse experiment](pulse.md): account for arrivals across rate changes, retain drain responses and check acknowledged lease versions. A clean bin need not meet any latency objective. |

Use [the setup and commands](../CONTRIBUTING.md) to check a trusted revision. A second team should start from a clean checkout, record the full commit ID and environment, retain its own outputs and explain discrepancies. Report the reviewer, date, independence, conflicts, failed attempts, affected claim and disposition privately. Reproduction requires independent work, not a local rerun or an automated review.

## Corrections and remaining assumptions

**Request identity.** Previously the first proposal after a restart could reuse a member-local sequence. The [replay regression](../server/raft_frame_test.go) intercepts two first proposals at the Raft transport boundary. It cancels the first caller and commits the old Put while the second caller waits. The new response must identify its own key's modification revision. This forces the dangerous ordering rather than relying on a restart race.

Negative control: in a disposable export of `845a07f880a9a975275121d7ba3dff807a0713de`, append only `TestRaftReplayDoesNotCompleteNewRequest` to `server/raft_frame_test.go`, changing its fixture's pending map key from `requestID` to the old `uint64`. Run `go test -race -count=1 -run '^TestRaftReplayDoesNotCompleteNewRequest$' ./server`. The original returned the old revision for the new Put. This is a reproduced waiter-correlation defect at the transport boundary, not a measured frequency in a live cluster.

[Proposal and ReadIndex tokens](../server/raft.go) now use independent nonzero 128-bit random values. Configuration changes carry the token in their JSON context, not the membership ID. Protobuf commands retain the binary envelope, set the legacy numeric waiter ID to zero and prefix an unknown length-delimited field inside the private payload. JSON commands use the supported JSON envelope. Legacy records without tokens still apply but cannot complete a current waiter. This relies on trusted peers, a working cryptographic RNG, negligible collision probability and old decoders skipping unknown fields. It is not deterministic global uniqueness, authentication, client deduplication or an assurance for mixed-version clusters. Test rolling upgrades independently. The public etcd API did not change.

**Origin of recovered state.** The previous `k/` scan missed MVCC records and peers could supply missing state. The [StrictVFS experiment](../server/raft_linearizability_test.go) now establishes a synced bootstrap checkpoint, saves that WAL prefix, applies 50 acknowledged writes, checks `m/` and `r/applied`, and explicitly syncs the commit record. It discards unsynced writes with close-time syncs disabled. Both peers remain stopped. Before either restart the raw backend must have zero workload records and its original marker. A copy with only the bootstrap WAL must lack the commit and the data. The full local WAL must restore every value and the final applied marker. The pre-cut probe detects retained data; a run in which Pebble already persisted the batch cannot demonstrate this cut. The extra sync is a test condition, **not** evidence that every commit-only update survives an ordinary crash.

**Transaction histories.** Both [live experiments](../server/raft_linearizability_test.go) check a closed workload from a known seed. A successful CAS must compare the exact prior modification revisions and advance the revision once. Reads and failed comparisons observe the state at their response revision. The checker validates values, the transfer rule, real-time precedence of non-overlapping operations and survivor convergence. An errored write can be omitted or account for one missing revision after invocation, including after its timeout. A stale value with a fresh header or two successful writes against the same prior version refute this model. It does not cover arbitrary transactions, outside writers or all fault schedules.

### Partition experiment correction

The first local gate run on the review candidate passed 18 of 19 probes. The asymmetric-partition test did not observe a new leader after 1.2 seconds with member 2 partitioned. This does not distinguish delayed election from a liveness defect. The old test sampled once and could also accept a change to no leader. Inbound loss does not immediately suppress the leader's outgoing heartbeats. Quorum checks and randomized follower elections can outlast that sample.

The revised [partition test](../server/raft_linearizability_test.go) checks the initial leader, keeps the inbound fault and workload active, and requires both survivors to identify the same new leader before healing. The five-second observation budget bounds the experiment, not the service. Report the observed interval, including timeouts. Do not pool results with the old fixed-duration experiment or discard the initial failure.

### Lease failover observation: `lease-election-v1`

**Question.** Does a fresh three-member cluster report a consistent leader before and after the first leader is stopped? The [earlier five-second failure](#local-list-observations) came from the lease probe, not the asymmetric partition test. Its helper accepted one report, discarded RPC errors and used the same failure message for both phases. Neither the old message nor total test duration identifies the phase. Preserve that failure. Changing the observer changes what constitutes success, so never pool those runs with this series.

**Fixed protocol.** The [plan](../benchmarking/data/lease-election-v1/plan.txt) specifies three sequential race-enabled invocations on Darwin arm64, Go 1.27.5. It records both test-file hashes. The underlying server is from `0d4f2893142d751c19fe6f4c32c78b0f5a62f5f0`. Each invocation starts a fresh, three-voter loopback cluster with Pebble. Retain all attempts. A missing test, race or failed invocation invalidates the run; no replacement. From the repository root with the [local toolchain](../CONTRIBUTING.md), run this command three times for a **new** series, retaining each complete log:

```sh
GOWORK=off GOPROXY=off GONOPROXY=none GOTOOLCHAIN=local go test -race -v -count=1 \
  -run '^(TestLeaseElectionRequiresLiveQuorum|TestLeaseElectionObservationWindow|TestRaft3NodeLeaseReplicationAndFailover)$' ./server
```

1. The [observer](../server/raft_lease_election_test.go) polls all live endpoints concurrently on a 100 ms ticker. Bound each call by 500 ms and by the remaining five-second phase budget. Record every round, including errors. Count neither a reply from the wrong cluster or member nor a learner, inconsistent header, zero term, RPC or server error. Never combine observations from different rounds.
2. At the highest valid observed term require a live member naming itself and another voter naming it, without a conflicting nonzero leader in that term. Grant a 30-second lease and put a key through this member. Close its client and stop that server. Start a **new** five-second window only after stop returns. Require a higher term and agreement by both survivors. Check positive remaining TTL and the attached key, revoke and confirm key absence. Check cluster, member and term in each operation's response. This tests the lease path separately from leader reporting.
3. Elapsed time runs from the start of each observation window through completion of the first qualifying round. It includes client and sampling delay and excludes cluster setup and stopping the leader. It does not measure exact election time, write downtime or uninterrupted leadership. [Status](../server/cluster_maint.go) samples server fields separately. Concurrent calls do not produce an atomic snapshot.

| Run | Initial leader/term | Observed after | New leader/term | Observed after stop |
|---|---|---|---|---|
| 1 | 2/2 | 1.102083875s | 3/3 | 1.002946375s |
| 2 | 3/2 | 1.101382083s | 1/5 | 4.3024745s |
| 3 | 2/2 | 1.20211225s | 3/3 | 1.402145959s |

All three runs passed. All 251 live Status calls returned without an RPC error. In [run 2](../benchmarking/data/lease-election-v1/2.txt) both survivors still named stopped member 3 at 1.503098s. They reported no leader in term 3 at 1.605813542s and term 4 at 3.102977125s, then member 1 in term 5. This shows delayed observed agreement even with successful Status RPCs. These are three runs, not 251 independent elections. There is no failure-rate estimate or evidence that the earlier failure is fixed.

The [bounded model](model/Election.md) permits repeated split votes and late agreement under eventual delivery opportunities. The live observations do not expose ballots. They cannot distinguish split votes from transport delay, scheduling or another cause. The stronger experiment would record pre-votes, durable votes, message delivery and ticks alongside these observations with an explicit perturbation control. Do not assign a cause from matching term counts alone.

**Replay, not recollection.** The [frozen subset](../benchmarking/data/lease-election-v1/) contains every live round and decision, the lease test result, plan and invocation exits. It omits paths, unrelated log lines and synthetic control output. `python3 -B hack/verify-research.py` verifies the checksums, reconstructs the first qualifying round of each phase from endpoint reports and compares it with this table. It cannot authenticate the original execution. Later commit checks run a fresh probe without changing the series.

## Reading the experiments

Sections 4.2–4.4 of the journal describe three different builds, each with three paired rounds on **one host**. Section 4.5 describes one cross-zone comparison. The observations are not interchangeable. The local validator checks nine workload rows per table, the printed medians against rounded run lists, and the reported throughput and p99 ratios against the displayed precision. It checks consistency, **not** measurement authenticity. It does not recover the raw samples, verify historical binaries or infer the cause of a speedup. The paired mean is a different statistic from the ratio of medians. Never average those two figures.

For new comparisons, predeclare the workload, client concurrency, object sizes, warmup, sample period, minimum successful operations, error policy and stopping rule. Use an isolated, disposable loopback testbed: the plaintext ports are not private from other local processes. Record binary digests, toolchains, exact source revisions, CPU and memory limits, filesystem, sync policy, compression, configuration, workload order and seed.

### Paired loopback protocol

The [runner](../benchmarking/run_ab_etcd.sh) records `plan.txt` before starting any cluster. Its first row gives round count, smoke flag, W4 sample count and W5 offered rate for the full suite, or the name of the fixed pilot below. Each remaining row gives the backend and round. A round runs both backends sequentially on fresh three-member clusters. Upstream starts odd rounds and x-etcd starts even rounds. The default is four rounds; use an even number from 2 to 30. One round is allowed only for a smoke check. The workload sequence within a cluster stays fixed. The full suite discards no warmup. Stop on the first invalid run and retain it. Do not select successful rounds from several attempts.

Treat one round, not one operation, as the unit of comparison. The [analyzer](../benchmarking/analyze_ab.py) reports every within-round x-etcd/upstream ratio, the median of those ratios and the medians by starting backend. A rate ratio above one favors x-etcd; a p99 ratio below one favors x-etcd. These are not ratios of separately computed medians. A shift between order groups warrants investigation, not attribution. Deterministic alternation balances position but cannot eliminate drift, cache carryover, client saturation, host sharing or dependence across rounds. Four rounds are not a sample-size justification or a basis for a population confidence interval.

The revised [driver](../cmd/x-etcd-ab/) and runner change three estimands. Do not pool new and historical measurements:

- **W4:** default 2,000 serial LISTs, minimum 1,000 outside smoke mode. Retain `samples_ms` in acquisition order. Use nearest rank `ceil(p × n / 100)` within each round. At 2,000 observations only 20 ranks lie above p99. Check serial dependence and repeat independent rounds before estimating uncertainty.
- **W5:** offer the same fixed CAS schedule to each backend (default 1,000/s for eight seconds). Separate offered arrivals, attempts, completions, errors, start lag and missed slots. Include scheduling delay in CAS latency and drain time in the LIST denominator. Reject overload and errors rather than silently comparing different loads. This does not control every dimension of interference.
- **W6:** measure unique deliveries on every subscription across the connections, including a terminal fence on each. Report unique deliveries/s separately from time between starting a Put and receiving its event. Reject gaps, duplicates, invalid events and incomplete streams. This is not a server-only propagation delay.

Set `RESULTS_DIR` to a new private directory on persistent local storage. The runner retains client JSON, logs, metrics, commands, binary hashes, analyzer, planned and observed order, including failed attempts. It deletes temporary binaries and member data. Only W4 retains all latency samples. The other quantiles are producer summaries, not independently recomputable from per-operation timings. Neither a single WAN run nor a KWOK workload estimates a production scale limit.

For a plumbing check only, run `SMOKE=1 ROUNDS=2 W4_SAMPLES=1000 W5_WRITE_RATE=32 ETCD_BIN=/path/to/etcd ./benchmarking/run_ab_etcd.sh`. This uses 100 LIST keys and shortened windows. It checks both orders but is ineligible for performance claims even with 1,000 observations.

From the matching trusted checkout, replay a completed capture without launching any cluster. Use the same Python version as the capture. A missing run, reordered pair, inconsistent rate or altered W4 quantile must fail. Checksums detect accidental changes; they do not prove authenticity. Inspect `status.txt` for `exit=0` and review the logs for confounders. Replay on the same host is not independent reproduction.

```sh
set -eo pipefail
(cd "$RESULTS_DIR" && shasum -a 256 -c sha256)
python3 -B benchmarking/analyze_ab.py "$RESULTS_DIR" | cmp - "$RESULTS_DIR/summary.txt"
```

Local smoke provenance: the upstream server was built from cached `go.etcd.io/etcd/server/v3` v3.7.3 in a separate module with gRPC v1.84.0 and `genproto/googleapis/{api,rpc}` v0.0.0-20260921155816-b14227669459. The original dependency versions were not all cached. This is neither the historical v3.7.4 binary nor a release-binary comparison.

### LIST robustness: `list-repeat-v1`

[Two fresh sessions](robustness.md) exchange server parallelism and first-backend order. This challenges the paired result without aggregating observations across protocols.

### Paired LIST follow-up: `list-paired-v1`

[The blocked crossover protocol](list-paired.md) tests whether the pilot's p99 direction persists across six new order-balanced blocks. It uses a different schedule and estimator. Do not pool the studies.

### Fixed isolated LIST pilot: `list-pilot-v1`

**Question.** How does client-observed p99 for an idle linearizable prefix read differ between these two builds on one loopback host when application write history is fixed? A timed write phase would let a faster backend create more prior versions. The [pilot](../cmd/x-etcd-ab/list_pilot.go) skips all other phases. Do not pool it with W4 in the full suite or the historical measurements.

**Before collecting data:** use the cached comparator versions above and the same in-tree client on both sides. Fix `GOMAXPROCS=4` for each process. Run exactly four sequential pairs in the prescribed alternating order. Use a new private directory and no workload overrides:

```bash
export RESULTS_DIR="$PWD/../list-pilot-v1"
GOMAXPROCS=4 LIST_PILOT=1 ETCD_BIN="$(command -v etcd)" ./benchmarking/run_ab_etcd.sh
```

1. On each fresh three-member cluster, connect to the endpoint initially identified as leader. Seed 64 keys in one transaction conditional on all being absent. Use the existing synthetic Pod generator with seeds 50000–50063 and a target of 2048 bytes. Compare actual total value bytes and SHA-256 of the ordered length-prefixed key/value pairs across all eight runs.
2. Issue 64 unmeasured warmup requests, then exactly 1,000 sequential prefix reads on the same connection. No intentional writes during reads. The latency clock wraps only the client's `Get` call; the secondary completion-rate clock includes client validation and request setup.
3. Require the exact seed header (cluster, member, term and revision), count, key order, values, version, create and modification revisions and lease on every read including warmup. Reject pagination, errors, incomplete runs, unmatched datasets or deviating order. Keep failed attempts. Do not replace pairs, stop early for favorable results or drop outliers. An unchanged header is an observation, not proof of uninterrupted leadership.
4. Primary outcome: the median of the four within-pair x-etcd/upstream p99 ratios. Each p99 is rank 990 of 1,000 ascending samples. Report all four ratios, both order strata and the secondary completion-rate ratios. Replay the raw samples with the commands above. There are four pairs, not 8,000 independent trials. No hypothesis test, population confidence interval, production recommendation or general speedup claim follows from this pilot.

This protocol controls application write history, not host scheduling, client overhead, compression, implementation-specific storage behavior or background work. It measures the complete client/server path, not Kubernetes API latency or the causal effect of a specific optimization.

### Local LIST observations

The protocol and client were frozen at `561bd733eb3bf6089254f226ff1b756be3a2557d` before collection. Both Go binaries from that checkout reported `vcs.modified=false`. The first validation attempt for that tree failed in `TestRaft3NodeLeaseReplicationAndFailover` with `no leader elected` at its five-second observation limit. The log does not distinguish initial election from re-election. One unchanged gate rerun passed before collection. This unexplained failure remains relevant to reliability; neither run is a pilot observation.

One attempt completed all four pairs on a Darwin arm64 host. Each response carried 128,054 value bytes. All 8,000 measured LISTs passed the snapshot check. The `p99_ms` paired median `0.751817` compares x-etcd with upstream. All four ratios were below one. The secondary `ops_sec` paired median `1.223697` includes the cost of checking each response. The [full summary](../benchmarking/data/list-pilot-v1/summary.txt) gives individual ratios and strata by starting backend.

Only ten observations per run rank above p99. Each measurement window lasted less than half a second. Scheduling and cache effects may dominate windows this short. These observations do not establish an effect at larger sizes or under write load.

The [replay subset](../benchmarking/data/list-pilot-v1/) contains the original client JSON, plan, order, summary, checksums and [selected build and environment fields](../benchmarking/data/list-pilot-v1/environment.txt). It excludes private paths, raw server logs and host-specific telemetry. Check the subset without running a cluster:

```bash
set -eo pipefail
capture=benchmarking/data/list-pilot-v1
(cd "$capture" && shasum -a 256 -c sha256)
python3 -B benchmarking/analyze_ab.py "$capture" | cmp - "$capture/summary.txt"
```

The gate checks the frozen manifest, replays the samples and checks the reported medians. It cannot reconstruct the original server executions or certify the measurements independently.

## Publication decision

The subsequent mechanism analysis, S3NS experiments, membership projection, storage repairs and compatibility checks also used an OpenAI coding assistant for implementation, evaluation and writing. Human verification and independent reproduction remain outstanding.

The software is [Apache-2.0](../LICENSE); use [CITATION.cff](../CITATION.cff) for software credit. Confirm human contributions, author consent, conflicts, funding, third-party rights, dataset permissions and the manuscript license separately. Remove identifiers, private infrastructure details and local paths from materials for anonymous review as permitted by the venue. Keep the unredacted evidence private. Obtain approval before uploading anything. A public project name, commit history and ORCID can identify the authors.

**AI provenance for these revisions:** an OpenAI coding assistant drafted the citation and contribution materials, research protocol, validation scripts and editorial qualifications, revised the partition experiment, ran local checks and assisted with technical critique. It also wrote the recovery and election models, trace replay, request-correlation changes, transaction, election, snapshot and recovery probes, and measurement revisions. It designed, ran and interpreted the blocked LIST comparison. This does not establish how the original implementation or historical results were produced. Verify and disclose that history separately. Human authors must verify the sources, methods, results and argument and write the submission themselves.

Before submission select a venue, track, year and stage, and record the policy check date. Verify the current rules rather than assuming a common template:

- [IEEE](https://conferences.ieeeauthorcenter.ieee.org/author-ethics/guidelines-and-policies/submission-policies/): check reuse, concurrent submission, generated content disclosures and the permitted manuscript version.
- [ACM](https://www.acm.org/publications/policies/new-acm-policy-on-authorship): document human responsibility and substantive tool use in the methods. Follow the [artifact criteria](https://www.acm.org/publications/policies/artifact-review-and-badging-current); a checkout is not a badge.
- [USENIX](https://www.usenix.org/conferences/submissions-policy): apply the specific call's anonymity and AI rules. For example, [OSDI '27](https://www.usenix.org/conference/osdi27/call-for-papers) has restrictions on generated prose and disclosure requirements for coding agents. Do not submit these notes as a paper.
- [arXiv](https://info.arxiv.org/help/submit/index.html): use the appropriate named-author preprint, source package and distribution license. Check [moderation](https://info.arxiv.org/help/moderation/index.html) and any venue restrictions before posting. A preprint is not peer review.

Keep the review tag immutable. Resolve findings in a new revision. Archive only an approved, redacted artifact with checksums, raw evidence, analysis code and a persistent reference. No archival deposit, independent evaluation or submission is claimed here.
