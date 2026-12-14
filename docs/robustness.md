# Sensitivity of the paired LIST result

The [first comparison](list-paired.md) found lower p99 under one host configuration. Its short windows, declining block ratios and positive adjacent correlations make a constant effect questionable. A plausible alternative is that the two implementations respond differently to Go scheduling, or that running either backend first changes the result. A repeated experiment can challenge the observed direction without identifying its cause.

## Fixed design

Freeze the acquisition code, cross-check and decision below in a local revision before collecting. No external preregistration. Use the same offline comparator hash, host, Go toolchain, storage, data and [client checks](list-paired.md#design-fixed-before-collection). Keep the client at `GOMAXPROCS=4`. Change the **server processes only**. Go parallelism is a runtime setting, not a physical core allocation or a quota. Do not mix the original observations into the new estimator.

Run two separate invocations in order, not concurrently. Each uses four pairs with fresh clusters. Each block contains two pairs, one per starting backend. E means upstream first, X means x-etcd first. There are 16,000 measured LISTs in the planned study, not 16,000 independent repetitions.

| Session | Block | Server GOMAXPROCS | Pair order |
|---|---:|---:|---|
| 1 | 1 | 4 | E X |
| 1 | 2 | 1 | X E |
| 2 | 1 | 1 | E X |
| 2 | 2 | 4 | X E |

Stop on the first invalid session. No replacement, dropping extremes or expanding after inspecting the direction. Retain the failure; do not score a partial crossover. Require each prescribed workload and order, all responses valid, complete per-member treatment records and telemetry, clean matching source and binary hashes, equal CPU settings for the two servers within each pair, exact comparator, successful sessions in chronological order. Retain the original client output and acquisition order. Server settings are launch instructions, not measurements of CPU consumption.

## Criteria fixed before collection

Use nearest-rank p99 within each cluster, x-etcd/upstream within a pair and the geometric mean of the two ratios within each block. Compute **separately for each server setting**. Report the two block ratios, the two medians by starting backend (arithmetic midpoint of two ratios) and the minimum and maximum pair ratio. The four summaries used for direction are the two block ratios and two order medians.

1. **Repeatability:** the lower-p99 direction survives at 4 only if all four summaries are strictly below 1. All above 1 is higher. Any other pattern is inconclusive, including a tie. A single opposing pair defeats a stronger every-pair claim, even when the summaries agree.
2. **Resource sensitivity:** repeat the same rule at 1. A lower result at both settings is needed to extend the direction to this grid. For each session divide the block p99 ratio at 1 by the ratio at 4. Values above 1 in both sessions indicate relative deterioration under restricted parallelism, below 1 in both indicate improvement, otherwise direction varies or ties. Reversing order cannot rule out carryover or time effects.
3. **Alternative endpoints:** apply the same descriptive summaries to p50, p95 and validated completions per second. These are checks on whether the observed contrast is confined to the tail. They cannot rescue the primary decision. A higher ratio favors x-etcd only for rate. Require each session's analyzer and a separate calculation from acquisition-order samples and elapsed time to agree before interpretation.

Two blocks per setting cannot support a useful population interval. Present both and the full pair range. The settings exchange early and late position across sessions but not all histories. Shared host, libraries, scheduler, filesystem and measurement code rule out a claim of independent replication. This tests the same isolated workload, not writes, watches or the Kubernetes API.

## Collect on a trusted isolated host

Follow the [comparator recipe](list-paired.md#repeat-locally) through its digest check. Export `ETCD_BIN` as the absolute path of that comparator and configure the native include/linker paths for x-etcd. Use the frozen protocol checkout, cached dependencies, no other workload or overrides, and a fresh persistent directory. The private logs identify the machine; do not redistribute them.

```bash
set -euo pipefail
export GOWORK=off GOENV=off GOTOOLCHAIN=local GOPROXY=off GONOPROXY=none GOSUMDB=off GOFLAGS=''
work=$(mktemp -d)
for session in 1 2; do
  export RESULTS_DIR="$work/list-repeat-v1-s$session"
  LIST_REPEAT="$session" GOMAXPROCS=4 ./benchmarking/run_ab_etcd.sh
  (cd "$RESULTS_DIR" && shasum -a 256 -c sha256)
done
python3 -B benchmarking/repeat.py "$work"
```

Keep the two original manifests, the actual protocol revision and build metadata. For offline replay retain only client responses, plans, order, treatment records, telemetry, status, summaries and selected nonidentifying environment fields. Record the private manifest digests without copying personal paths. Check the [replay procedure](../CONTRIBUTING.md) before drawing conclusions.

## Observed crossover

Protocol source: `e0f325f6bbbdd92a8b29ebc1300fadb903b95cea`.

| Server procs | Metric | Session 1 | Session 2 | E first | X first | Pair range | Direction |
|---:|---|---:|---:|---:|---:|---|---|
| 4 | p99_ms | 0.718847 | 0.805171 | 0.759064 | 0.764995 | 0.711284–0.806845 | lower |
| 4 | p95_ms | 0.801590 | 0.836832 | 0.825671 | 0.812815 | 0.798670–0.846822 | lower |
| 4 | p50_ms | 0.892151 | 0.895157 | 0.889434 | 0.897913 | 0.883848–0.900533 | lower |
| 4 | ops_sec | 1.137160 | 1.147920 | 1.135694 | 1.149689 | 1.123916–1.172436 | higher |
| 1 | p99_ms | 0.677755 | 0.692295 | 0.682316 | 0.688292 | 0.655860–0.708771 | lower |
| 1 | p95_ms | 0.669409 | 0.670311 | 0.665285 | 0.674577 | 0.657257–0.683624 | lower |
| 1 | p50_ms | 0.838356 | 0.837666 | 0.837427 | 0.838614 | 0.833724–0.843013 | lower |
| 1 | ops_sec | 1.252525 | 1.232405 | 1.246582 | 1.238393 | 1.230115–1.263050 | higher |

P99 ratio at 1 divided by the ratio at 4: `0.942837` and `0.859812`.

Both sessions completed on their first attempt using the same candidate, comparator and client binaries. The first ended and the second started in the same recorded second. All 16,000 measured LISTs passed validation. No evidence of reversal by order or CPU setting appeared in these eight pairs. The lower ratios also extended to the two secondary latency ranks. All 48 final member samples reported one leader change. The upstream logs again included `ETCD_BIN` warnings and closed-listener diagnostics. This is a result for the specified client and compiled builds, not a release-binary comparison.

**Competing explanation.** Relative improvement when restricting server parallelism need not mean lower absolute x-etcd latency. At 1, every upstream p99 exceeded every upstream p99 at 4. The candidate's absolute ranges overlapped. Compare the original JSON before interpreting the ratio of ratios. With these few blocks and no independent host, do not recommend a runtime setting, claim causality or extrapolate to production.

## Offline artifact check

Use Python 3.12 or newer with its standard library and `shasum`. From the evidence revision, copy only the acquisition records and analyzers to a clean directory. This is a replay, not a new experiment. No Go installation, credentials, cluster, process launcher for servers or network connection is needed.

```bash
set -euo pipefail
out=$(mktemp -d)
cp benchmarking/{analyze_ab,repeat}.py "$out/"
cp -R benchmarking/data/list-repeat-v1-s{1,2} "$out/"
(cd "$out/list-repeat-v1-s1" && shasum -a 256 -c sha256)
(cd "$out/list-repeat-v1-s2" && shasum -a 256 -c sha256)
python3 -B "$out/repeat.py" "$out"
```

Compare the emitted protocol revision, eight rows and two sensitivity ratios with the section above. The [first](../benchmarking/data/list-repeat-v1-s1/) and [second](../benchmarking/data/list-repeat-v1-s2/) sessions have separate manifests. `binaries.sha256` records build identities, not binaries shipped with this subset. The build info retains revision and dirty flags only. The gate checks every sample file, reconstructs the summary and rejects a different conclusion. The checksums do not authenticate the experimenter or certify absence of confounders.

**Review boundary.** An OpenAI coding assistant designed the crossover, implemented the checks, ran the sessions and drafted this interpretation. No independent reviewer has approved the work. Ask a separate team to replay the subset, inspect the actual treatment and run their own counterbalanced experiment on a second machine. Report their environment, successes and failures, not just agreement with the direction. Follow the [publication requirements](research.md) before sharing any package.
