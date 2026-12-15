# x-etcd research state

**Phases 9–13 are complete. Phase 14 has not started.** The next task is a proposal, not a benchmark. Start with [continue.md](continue.md). A full clone of this repository contains the code, models and frozen observations; no transfer archive is required.

## Open correctness issue

During validation of the handoff, `TestRaftLinearizabilityCASAndReadsUnderLeaderFailover` reported a Go data race between `Server.Range` and `Server.Stop`. The history checker accepted the recorded operations. That does not rule out a race. A subsequent gate passed without a server change. **The race remains unresolved.** Investigate before collecting new measurements.

After setting up the local toolchain, run the focused check from the repository root:

```sh
go test -mod=readonly -race -count=1 -run '^TestRaftLinearizabilityCASAndReadsUnderLeaderFailover$' ./server
```

Keep any race report. A passing run alone is not evidence of a fix.

## Evidence at the phase 13 checkpoint

`0d71e562` is the checkpoint, not a required checkout. The S3NS acquisition used `a82dd2f3`, **before** the watch repair in `0a97e7ed`. Do not attribute those measurements to the repaired build.

| Phase | Result and limit |
|---|---|
| 9 — [Mechanisms](docs/mechanisms.md) | The single-guest analysis was exploratory. The later three-zone experiment reproduced the predicted shift in slow transactions at 20 KiB, but not consistently at 100 KiB. |
| 10 — [Three-zone comparison](docs/zonal.md) | All 62 cells finished. x-etcd met both 60-second schedules. Upstream etcd missed 911 dispatch deadlines in one block, not 911 RPCs. No paired sustained latency comparison is valid. In five-second windows x-etcd had lower CAS p99 normally and higher CAS p99 with injected WAL delay. All four timed-out minority writes appeared after recovery. The temporary infrastructure was removed. |
| 11 — [Membership](docs/model/Membership.md) | Bounded TLA+ checks cover a serialized controller, not the full Go implementation. Across the models, seven reference profiles passed and 19 negative controls produced the expected counterexamples. |
| 12 — [Storage](docs/storage-bounds.md) | A failed compaction no longer temporarily hides readable history. Advancing compaction can block readers. The tested recovery cuts do not prove power-loss safety. |
| 13 — [Kubernetes compatibility](docs/compatibility.md) | Corrected revoked-lease writes and two watch creation races. Both stores passed nine steps through kube-apiserver v1.37.2 on S3NS. Only local checks covered the later watch repair. |

The 65,000-node target, full etcd or Kubernetes conformance, mixed-version safety and independent reproduction remain unverified. These are research artifacts, not a peer-reviewed publication.

## New workstation

1. **Replay only:** from the repository root with Python 3.12, run `python3 -B hack/verify-research.py`. This checks the recorded evidence without launching servers or running TLC. On failure, keep the first error. Do not edit frozen captures to make the check pass.
2. **Before committing:** follow [the local research gate setup](CONTRIBUTING.md#local-research-gate). The checkpoint used Go 1.27.5, cgo with RocksDB, Python 3.12, `cffconvert`, `shasum`, ShellCheck, Java and the pinned TLC jar. Cache both Go modules with `go mod download` and `(cd tools/k8s-conformance && go mod download)` during setup. Review the hooks before enabling them.
3. **Validate locally:** run `./hack/check-commit.sh HEAD` on a trusted checkout. Git does not transfer hook configuration or local receipts. The push hook requires a passing receipt for each outgoing tree. Never bypass it or copy receipts between machines.

At `0d71e562`, the gate passed 69 required race-enabled Go tests, both watch handoff schedules, 27 adapter cases, 53 Python tests, seven arena Go tests and all 26 TLC profiles with their expected outcomes. These historical counts do not certify a new checkout. See the [claim registry](docs/claims.json) for the evidence and limits behind each question.
