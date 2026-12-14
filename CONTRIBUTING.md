# Contributing to x-etcd

Describe the observable failure or research question first. For durability and concurrency changes, name the affected [invariant](docs/journal.md), the failure sequence, and what the client observed before and after recovery. Include a regression test that fails on the previous behavior. For measurement changes, define the workload, denominator, control, stop condition and rejection criterion before collecting data. Do not mix changes to the store and the benchmark in one comparison.

## Local research gate

Review the hooks before enabling them. Use a full clone with Git, a Go toolchain matching `go.mod`, cgo with RocksDB headers and libraries, ShellCheck, `shasum`, and Python 3.12. The following one-time setup uses `uv` and may download dependencies. Run from the repository root:

```sh
go mod download
cff="$(git rev-parse --absolute-git-dir)/research/cff"
uv venv --python 3.12 "$cff"
uv pip install --python "$cff/bin/python" 'cffconvert==2.0.0' 'setuptools<81'
```

Alternatively put `cffconvert` on `PATH`. Use a system RocksDB installation, or put its `include` and `lib` under `research/native/rocksdb` in the same Git directory with its dynamic dependencies resolved.

For `v0.1.1-research` install a Java runtime on `PATH` or under `research/java` in the Git directory. Supply the official [TLA+ tools v1.7.4 jar](https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar) at `research/tla2tools.jar` there or set `TLA_JAR` to its absolute path. The validator requires SHA-256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`. Nothing is downloaded by the gate.

If you already have hooks, integrate the checks instead of overriding them. Otherwise enable the local hooks once:

```sh
git config --local core.hooksPath .githooks
```

- `python3 -B hack/verify-research.py` checks the working documents, model configurations, [isolated LIST pilot](docs/research.md#local-list-observations), [blocked LIST comparison](docs/list-paired.md#recheck-without-launching-servers) and [lease election observations](docs/research.md#lease-failover-observation-lease-election-v1) without executing TLC or Go tests or issuing a receipt. Never substitute a new run for a frozen observation.
- For a working-tree run, set `TLA_JAR`, put `java` on `PATH`, provide the native include and library paths for cgo and run `GOPROXY=off GONOPROXY=none GOTOOLCHAIN=local GOWORK=off python3 -B hack/verify-research.py --run "$(mktemp -d)/tests.jsonl"`. Use a fresh directory each time. This does not issue a receipt.
- `./hack/check-commit.sh` checks the exact staged tree. Commit, automatic merge and `git am` hooks run this gate. It validates CFF, checks links and the journal tables, runs the [selected race-enabled tests](docs/research.md), and requires an actual pass for every listed test. Toolchain and module downloads are disabled during the run. Only execute trusted snapshots. The hooks are not a sandbox.
- `./hack/check-commit.sh REVISION` validates an already reviewed revision. The push hook requires local passing receipts for every outgoing tree after the [pre-gate history](https://github.com/ameukam/x-etcd/commit/16a5bb57eb310d150ee339970e7667410432d317), including intermediate commits. It never runs historical code. Identical trees share a receipt. A local hook is bypassable, not an attestation from a reviewer.

The gate prints the private evidence directory under the Git directory. Inspect `tests.jsonl`, `environment.txt`, `java.txt`, `inputs.txt`, `model.tsv` and each TLC log. Require all seven reference checks and nineteen negative controls across [recovery](docs/model/README.md), [elections](docs/model/Election.md), [membership](docs/model/Membership.md) and [implementation traces](docs/model/Replay.md). Check the traces, not just the counts: `ElectionProgress` and `ElectionSplit` have identical state graphs but different fairness assumptions. Verify `sha256` from that directory with `shasum -a 256 -c sha256`. Keep failed attempts. Never submit unredacted logs, credentials or cloud resource identifiers. If a deliberately changed expectation fails, explain the discrepancy and update the test and research record together.

The [question registry](docs/claims.json) references every evidence row, TLC profile and frozen dataset. The gate rejects unmapped profiles, a control without its reference module, missing subtests in either cut experiment, or absent trace data. Each successful run retains `manifest.json` (questions, scope, commands, test selectors, model inputs and outcomes), `Observations.tla` (normalized data from that run) and `counterexamples.json` (violated predicate, exit, reported state count and digest of each private witness log). The Git tree in `environment.txt` identifies the full input snapshot. `inputs.txt` records selected additional file digests, not every dependency. A failed gate preserves its partial diagnostics but issues no passing receipt.

The gate exercises the [paired comparison analyzer](benchmarking/analyze_ab.py) with `python3 -B -m unittest discover -s benchmarking -p test_analyze_ab.py -v`. Inspect `analysis-tests.txt` for the order, partial-run, sample, and matched-load controls. This does not start a benchmark.

The [headroom protocol](docs/headroom.md) uses a separate instrumented server build. The gate generates the overlay in a temporary directory, exercises replication, metrics and batch replay with injection disabled, and records `probes.txt` and `overlay.sha256`. Never install this diagnostic binary.

The [mirrored pulse study](docs/pulse.md) uses the normal binary. Each gate replays the archived arrival outcomes, checks the reported tables and reconstructs the per-second CSV. Use a new directory outside the checkout for an independent timed run. Do not mix cells from different attempts.

Cache the nested module dependencies as well (`cd tools/k8s-conformance && go mod download` during setup only). Each gate builds the staged candidate and checks the six original contracts plus the [21 storage and client cases](docs/compatibility.md) and their nested inventory in `kubernetes.jsonl`. It also requires both [batch rollback controls and three process restart trials](docs/pressure.md) on Unix. The gate does not run the upstream comparator or timed benchmarks. No cloud environment is required.

The gate supplements, not replaces, the existing Go presubmits. Run `./hack/verify-test.sh` for the wider local suite and `./hack/verify-lint.sh` in a clean checkout for full linting; the latter runs `go mod tidy`.

## Review and rights

Report the commit, tool versions, exact commands, evidence location, known limitations and negative results. Follow the [research protocol](docs/research.md) for independent review and disclosure. Preserve relevant notices and submit only material you can contribute under [Apache-2.0](LICENSE). Obtain consent before adding citation credit. A contribution or a Git identity alone does not establish scientific authorship. Never move a frozen review tag to hide a correction.
