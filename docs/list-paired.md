# Does the idle LIST tail result persist across run orders?

`list-paired-v1` is a new, local Q3 comparison. The [four-pair pilot](research.md#local-list-observations) motivated a directional prediction: the candidate has a lower client-observed p99 than the cached upstream comparator. No pilot measurements enter this analysis. The protocol is fixed in a local commit before collection, not registered with an independent party.

## Design fixed before collection

Use one Darwin arm64 host, local APFS, three fresh members per server build, loopback and no cloud service. Set `GOMAXPROCS=4` per process; no intentional CPU pinning, memory limit override or parallel benchmarks. Keep the runner's 100 ms heartbeat, 1,000 ms election timeout, 8 GiB quota, Pebble for x-etcd and each implementation's default synchronization and compression. Do not equate different backend internals. Retain the actual toolchain, hardware, flags, binary hashes and per-member telemetry. If the comparator hash differs from the pilot, stop before collecting.

Use the [same client](../cmd/x-etcd-ab/list_pilot.go) and initial-leader endpoint on both sides. One conditional transaction seeds 64 absent synthetic Pod keys with seeds 50000–50063. Require 128,054 value bytes and ordered dataset SHA-256 `a9c8379b95f8df60914020688d9b317083b8137619965d388355b9828a6e1ef2`. No background application writes. Check every response including the 64 warmups against the seed header, count, order, bytes and key metadata. Then retain exactly 1,000 serial request-to-response latencies per cluster. No discarded observations other than the fixed warmup. Keep the client profile `list-pilot-v1`; the **plan** identifies the new experiment.

One attempt, six consecutive blocks, two fresh pairs per block. Odd blocks use upstream first in the first pair and x-etcd first in the second. Even blocks reverse that order. Thus upstream starts rounds 1, 4, 5, 8, 9 and 12. Record the schedule before building. Stop on failure; retain partial data privately, report the failure and do not replace pairs or combine attempts. Require a clean build of the frozen sources, successful run and telemetry, complete order, equal workload, all 24,000 measured LISTs valid and no errors or overload. A failed study needs a separate protocol decision, not a silent rerun.

## Estimator and decision

* Primary: within-cluster p99 is observation 990 in ascending order. Divide x-etcd p99 by upstream p99 **within each pair**. For a block, take the geometric mean of its two ratios to cancel a constant multiplicative first-position effect. Report the median of the six block values, all six values, all twelve pair ratios and both starting-order stratum medians. An even median is the arithmetic mean of the middle two values.
* Report the block range and range of six leave-one-block-out medians. Under **independent, identically distributed continuous** block values, the chance that all six fall on the same side of the population median is `2 × (1/2)^6`. The sample minimum and maximum then give a two-sided 96.875% sign interval for that median. Six is the smallest count giving at least 95% by this construction. This is a resolution choice, not a power calculation. Alternation and a shared host do not establish independence; without those assumptions report the range only as sensitivity. No per-request confidence interval.
* Call the observed direction lower only if **every block** and both order medians are strictly below 1. Call it higher only if all are strictly above 1. Otherwise report inconclusive, including ties. An inconclusive result does not imply equivalence. The secondary completion-rate ratio includes client validation and setup; it cannot rescue a failed primary prediction.
* Diagnostic only: report the range of Pearson correlations of adjacent latencies within each cluster, and inspect leader-change counters and final per-cluster sums of process RSS and directory allocation. No retrospective exclusions. Those snapshots are not peak consumption, isolated write amplification or equivalent accounting by both engines.

## Repeat locally

Use an isolated test host. The runner binds plaintext loopback sockets. Start from the exact trusted protocol commit with the [local build prerequisites](../CONTRIBUTING.md) and an already populated Go module cache. The comparator is built outside the project, without changing either module graph. This is a source comparison against the same dependency-adjusted v3.7.3 as the pilot, **not** release v3.7.4. The digest below pins this host's Go 1.27.5 darwin/arm64 build. Different binaries require a separately identified replication.

```bash
set -euo pipefail
export GOWORK=off GOENV=off GOTOOLCHAIN=local GOPROXY=off GONOPROXY=none GOSUMDB=off GOFLAGS=''
work=$(mktemp -d)
mkdir "$work/comparator"
(
  cd "$work/comparator"
  go mod init local/comparator
  go mod edit -require=go.etcd.io/etcd/server/v3@v3.7.3 \
    -require=google.golang.org/grpc@v1.84.0 \
    -require=google.golang.org/genproto/googleapis/api@v0.0.0-20260921155816-b14227669459 \
    -require=google.golang.org/genproto/googleapis/rpc@v0.0.0-20260921155816-b14227669459
  go build -mod=mod -o etcd go.etcd.io/etcd/server/v3
  echo '2b7b9b8377f6983657311216dce89dfa1d58e530c647060c3b28ec986a44d08e  etcd' | shasum -a 256 -c -
)
# Set native include and linker paths here if needed; do not change the comparator.
export RESULTS_DIR="$work/run" ETCD_BIN="$work/comparator/etcd"
LIST_STUDY=1 GOMAXPROCS=4 ./benchmarking/run_ab_etcd.sh
(cd "$RESULTS_DIR" && shasum -a 256 -c sha256)
python3 -B benchmarking/analyze_ab.py "$RESULTS_DIR" | cmp - "$RESULTS_DIR/summary.txt"
```

Keep the original private directory on persistent storage. Share only inspected client JSON, plan, observed order, status, telemetry, summary, checksums and selected environment fields. The [analyzer](../benchmarking/analyze_ab.py) must reproduce the published summary before interpretation. This is not a test of sustained load, Kubernetes latency, linearizability, a causal optimization, independent replication or cross-host performance.
