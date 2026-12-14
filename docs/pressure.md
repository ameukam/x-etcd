# Restart histories and renewal pressure

## Protocol fixed before collection

Local preregistration, not a public timestamp. Extend [Q1–Q3](research.md#questions-and-evidence) with three separate experiments. No changes to the store or selection based on observed performance. Record the acquisition revision before interpreting data. Run offline on loopback, with the [existing adjusted upstream v3.7.3 build](list-paired.md#repeat-locally), not an official release binary. No shared data directories across treatments. Keep unsuccessful attempts and invalid runs separate from results.

### Compatibility (Q2)

Exercise the five `RunTestGuaranteedUpdate*` cases already selected by the [nested module](../tools/k8s-conformance/cas_test.go) on both candidate and comparator through the real Kubernetes v0.37.0 storage adapter. Include an independent check with the upstream v3.7.3 client of a conflicting modification-revision transaction, failure-branch read, and a read at a historical revision after an update. Use fresh single-member servers. Report each case on each implementation; a missing case or skip is not a pass. Comparator failure invalidates the corresponding comparison; a candidate-only mismatch refutes agreement. This is a contract subset, not kube-apiserver conformance.

### Restart history (Q1, Q2)

Use seeds 17, 41 and 97 in that order. Each trial has two competing writers, a reader, a process kill after an acknowledged mutation, a reopen on the same local storage and a final read. Randomize operation choices or cut position, not the set of reported seeds. Record invocation and return order. Check for a serial witness respecting real-time precedence, compared modification revisions, returned values and header revisions with the [transaction history checker](../server/raft_txn_history_test.go). A write with unknown outcome may be absent or linearize after the error. Acknowledged writes are mandatory. Reject an inconsistent recovery observation in each history as a sensitivity control. Any lost acknowledgement, impossible history or accepted negative control fails the sample. This is a process crash, not loss of the filesystem page cache or a proof over all schedules.

### Mixed load (Q3)

One ascending sweep on the same Darwin arm64 host as the LIST comparison, no other planned benchmark concurrently. Eight fresh three-voter clusters, one per cell. Set GOMAXPROCS to 4 per process. For rates 1,000, 3,250, 6,500 and 9,000 per second respectively start upstream, candidate, upstream, candidate first. For each rate run both servers sequentially. Start from the elected leader. Use 32 scheduled writers rotating over 1,024 seeded, disjointly assigned surrogate Lease keys with modification-revision CAS. Run two continuous prefix LIST clients against 128 synthetic Pod values of about 2 KiB each. Offer arrivals for 10 seconds per cell, independent of responses. No warmup subtraction. Count arrivals too late for their worker slot as misses, not a later burst. Drain outstanding calls. Preserve all summaries, including overload. On acquisition or setup failure stop, report the partial run and do not replace cells.

Primary decision: a cell **keeps up** only with zero missed slots, zero errors on either path, a nonempty LIST stream, every offered CAS successful and drain-inclusive completions/s at least 99% of offered rate. Report every cell, highest passing rate and first failure per implementation, including holes; do not interpolate or infer saturation beyond the grid. Report successful CAS p99 from scheduled arrival and successful LIST p99 from dispatch, both nearest rank. Do not rank equal-load latency when either cell fails. Report loss as counts with the full scheduled denominator. Check telemetry, durations, binary identity, plan, order and arithmetic before interpretation. One pair per rate cannot isolate order, warm-cache or load-generator effects.

At one renewal per ten seconds, 65,000 nodes imply an average 6,500 renewals/s. This only tests the aggregate rate: no kubelet, API server, 65,000 distinct records, random jitter, webhook load or inter-zone traffic. A miss can originate in the client or host. A short continuous window cannot establish long-term stability, a production bound or an advantage across hosts.

## Contrary result and change of baseline

Protocol `00c807660853d55304594008118ab3ae4e16cd50`. All three initial restart histories failed: the final linearizable Range returned no key at revision 2. In an instrumented seed-17 replay the child published revision 8 before SIGKILL. The reopened voter advanced from applied index 1 to 16. The backend then contained records 2 through 8 and `x/rev=8` while the live index reported revision 2. This was an observable loss of acknowledged state, **not** evidence that the WAL lacked the writes.

Minimal example: insert an absent key and compare its modification revision in one apply batch. During staging the compare caches a pointer to the new index entry. Rollback removes that entry before I/O. On publication the first Put could reuse the detached pointer instead of reinserting the key. Even a failed comparison can populate the hint. Invalidating it on rollback made all three histories pass in a one-variable overlay. The [minimal regression](../mvcc/store_test.go) checks the result, live view and reopened view for both compare outcomes. The [process experiment](../server/raft_restart_history_test.go) retains the original assertion.

To reproduce the defect, use these tests with the original `mvcc/store.go` (SHA-256 `8b15d2fd76c42116eebc9660a084b48cf9cb63e4f330bdab01f90ae75acb13d2`) in a disposable copy. The direct batch case does not require a crash. A crash only exposes this path when replay groups the insert with the comparison. Never depend on a particular scheduling outcome or on unsynced Pebble writes being lost.

The compatibility probe initially passed on both backends despite this defect. It does not exercise that replay boundary. **Baseline amendment before timed collection:** retain those failures, commit the correction separately, repeat compatibility, then measure only the corrected store. No before/after speedup can be inferred.

## Evidence and reproduction

Correction: `3f2d3690dec8c2db3a249b061cd320409c626521`. Acquisition revision: `41d44ccf44b8f6917c991378388786f9c621b403`. Both client and candidate report this clean revision in the timed run. The [capture](../benchmarking/data/lease-pressure-v1) preserves all eight original JSON files with successful latency samples sorted by value, order, status, plan, member telemetry, binary digests by basename and selected environment fields. The [manifest](../benchmarking/data/lease-pressure-v1/sha256) SHA-256 is `6b5efccd413eeb521b8dd505dcd791c1ec372330a7ae78e55e813cb2b9487a2e`. The private launcher manifest, including local paths and logs, had SHA-256 `45775c149bdee02f912b3efdd0174f69a996eb66ec19bfa009c87f0e207ffab1`. Its digest identifies that run but cannot independently authenticate it.

The compatibility runs used the harness in the working tree before the timed acquisition commit. Only the store correction changed between adapter treatments. The JSONL extracts retain case names and dispositions, not local addresses or process logs. `original.txt` retains the failed read assertions (pointers redacted) and both deterministic controls. `restart.tsv` retains the corrected acquisition gate's trial summaries, not the invocation history. Each replay records a fresh logical order in memory and checks it. The cut is seeded, the winner is not.

From the repository root with the documented native dependencies, cached Go modules and `ETCD_BIN` set to the absolute path of the [adjusted comparator](list-paired.md#repeat-locally):

```sh
(cd benchmarking/data/lease-pressure-v1 && shasum -a 256 -c sha256)
python3 -B benchmarking/pressure.py benchmarking/data/lease-pressure-v1
go test -race -count=1 -v -run '^Test(ApplyBatchInsertThenCompare|RaftRestartHistory)$' ./mvcc ./server
(cd tools/k8s-conformance && unset XETCD_BIN &&
  go test -mod=readonly -count=1 -v -run '^TestUpstreamGuaranteedUpdateSuite$' . -args -etcd-control="$ETCD_BIN" &&
  go test -mod=readonly -count=1 -v -run '^TestUpstreamGuaranteedUpdateSuite$' .)
```

For a **new** sweep use a clean acquisition checkout, no other timed work, and a fresh path outside the checkout: `PRESSURE=1 GOMAXPROCS=4 RESULTS_DIR="$out" ./benchmarking/run_ab_etcd.sh`. Use the analyzer in the evidence revision on that directory. Do not mix repeats with the frozen cells. The commit gate replays the observations and runs the corrected adapter and restart tests; it does not time the workload or rebuild the comparator.

## Client and recovery observations

| Case | Upstream before | x-etcd before | Upstream after | x-etcd after |
|---|---|---|---|---|
| RunTestGuaranteedUpdate | pass | pass | pass | pass |
| RunTestGuaranteedUpdateWithTTL | pass | pass | pass | pass |
| RunTestGuaranteedUpdateChecksStoredData | pass | pass | pass | pass |
| RunTestGuaranteedUpdateWithConflict | pass | pass | pass | pass |
| RunTestGuaranteedUpdateWithSuggestionAndConflict | pass | pass | pass | pass |
| ClientRevisionConflict | pass | pass | pass | pass |

The crash child uses one actual Raft voter, its file WAL and async Pebble apply, not the ordinary single-server bypass. The parent records call/return intervals across SIGKILL. It kills the child at publication before the response, not at a random filesystem instruction. Completed counts exclude the seed and recovery read. Each completed round includes one successful CAS, one failed comparison and three reads. Three more reads precede the interrupted pair. Both CAS responses were lost; the child's publication witness fixes which value must survive. The checker rejected rollback and an invented value in each corrected history.

| Seed | Complete rounds | Completed calls | Ambiguous | Recovered revision | Published winner | MVCC records | Applied index |
|---:|---:|---:|---:|---:|---|---:|---:|
| 17 | 5 | 28 | 2 | 8 | cut-0 | 7 | 16 |
| 41 | 3 | 18 | 2 | 6 | cut-0 | 5 | 12 |
| 97 | 6 | 33 | 2 | 9 | cut-1 | 8 | 18 |

These three sampled histories admit a serial explanation respecting real time. They do not prove linearizability across elections, power loss or arbitrary schedules.

## Scheduled renewal results

Darwin 25.6.0 arm64, ten logical CPUs, 24 GiB, Go 1.27.5. Eight writer connections, two independent LIST connections, constant 256-byte replacement values, 2,048-byte padded synthetic Pod values. Both server treatments used the same [driver](../cmd/x-etcd-ab/pressure.go) and [arrival policy](../cmd/x-etcd-ab/mixed.go). Inspection found three member samples per cell, one reported leader matching the starting endpoint and a leader-change count of one per member. These end samples are not a continuous trace.

| Cell | Offered/s | Scheduled | Missed | CAS OK | CAS/s | LIST OK | Errors CAS/LIST | Drain incl. (s) | CAS p99 (ms) | LIST p99 (ms) | Keeps up |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| etcd-r1 | 1000 | 10000 | 79 | 9921 | 990.40 | 404 | 0/0 | 10.0172 | 62.607 | 80.375 | no |
| xetcd-r1 | 1000 | 10000 | 53 | 9947 | 993.15 | 451 | 0/0 | 10.0156 | 58.775 | 65.430 | no |
| xetcd-r2 | 3250 | 32500 | 19766 | 12734 | 1271.65 | 459 | 0/0 | 10.0138 | 50.884 | 70.587 | no |
| etcd-r2 | 3250 | 32500 | 21509 | 10991 | 1097.09 | 470 | 0/0 | 10.0183 | 60.418 | 84.804 | no |
| etcd-r3 | 6500 | 65000 | 54819 | 10181 | 1016.29 | 430 | 0/0 | 10.0178 | 58.482 | 80.430 | no |
| xetcd-r3 | 6500 | 65000 | 51982 | 13018 | 1299.59 | 462 | 0/0 | 10.0170 | 46.993 | 62.943 | no |
| xetcd-r4 | 9000 | 90000 | 75576 | 14424 | 1440.21 | 511 | 0/0 | 10.0152 | 43.942 | 66.027 | no |
| etcd-r4 | 9000 | 90000 | 78196 | 11804 | 1178.66 | 490 | 0/0 | 10.0148 | 52.529 | 77.943 | no |

etcd: highest tested pass: none; first tested failure: 1000/s.

xetcd: highest tested pass: none; first tested failure: 1000/s.

**Reject the 6,500/s target for this setup.** Every cell missed slots. The `valid=false` flags record overload, not a setup failure. At 1,000/s both realized rates meet the 99% condition but both miss the zero-loss condition. At 6,500/s a worker receives a slot every 4.92 ms and can have only one call outstanding. With 32 writers the mean occupied time per call must be at most about 4.92 ms in steady state just to sustain the target. A miss means no RPC was sent. It is not a rejected write, lost acknowledgement or measured service time. The p99s describe completions only; lower tails at higher loss can reflect selection. Do not rank the servers or infer a saturation point. A separate preregistered concurrency and client-headroom experiment is needed to distinguish generator, storage and host limits.
