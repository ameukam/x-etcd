# Continue x-etcd — Phase 14 proposal

Work from the root of `github.com/ameukam/x-etcd`. A full GitHub clone is enough. No transfer archive, previous conversation or cloud credentials are needed.

See [STATE.md](STATE.md) for phase results, the unresolved shutdown race and workstation setup.

## Checkpoint

Phases 9–13 ended at `0d71e562`. This is a historical checkpoint, not a required checkout. Do not reset the branch. The three-zone S3NS experiment used `a82dd2f3`, **before** the [watch registration fix](docs/compatibility.md#watch-creation-counterexample) in `0a97e7ed`. The fix passed local checks, not a repeat cloud trial.

**Open correctness issue:** the handoff gate reported a data race between `Server.Range` and `Server.Stop` in `TestRaftLinearizabilityCASAndReadsUnderLeaderFailover`. The history checker accepted the operations, but the race detector failed the run. A later pass does not resolve it. **Status 2026-12-15:** attributed to `wg.Add` after `wg.Wait` in `raftNode.linearizableRead` and fixed with `readStopped` under `readBatchMu`; regression test `TestRaftStopExcludesLaterLinearizableReads` (20 of 20 race reports before, 0 of 20 after, `-race`). Loops of the failover test: 3 of 400 processes with the fix failed with unexplained timeouts, 0 of 200 on the parent, no race report in any; see [STATE.md](STATE.md).

## Next task — propose one experiment, then stop

1. Read the opening paragraph of [CONTRIBUTING.md](CONTRIBUTING.md) and the protocol and results at the top of [docs/zonal.md](docs/zonal.md).
2. With Python 3.12, run `python3 -B hack/verify-research.py`. On failure, stop and report the first error. This replays frozen evidence offline. It does not run Go tests, TLC or a new benchmark.
3. Return a short proposal in chat for sustained scalability and resource saturation. First describe how to repeat the control on the repaired build: 6,500 conditional writes/s plus 10 LISTs/s for 60 seconds. Then vary **one** factor. Specify the paired builds, independent repeats, duration, resource limits, stop conditions, missed slots, RPC errors and final key audit. Ask for review before implementation or collection.

## Guardrails

Upstream missed 911 scheduled writes in one block. Keep all attempts and withhold latency comparisons when delivery differs. A timed-out write may commit. The 65,000-node target remains unverified.

Do not change frozen data, run timed tests locally, provision cloud resources, push or publish as part of this task. Previous cloud approval does not carry over. Before any later commit, follow the [local research gate](CONTRIBUTING.md#local-research-gate); a new clone does not inherit hooks or validation receipts.
