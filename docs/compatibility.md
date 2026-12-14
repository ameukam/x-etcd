# Which Kubernetes storage operations agree with upstream etcd?

The [storage suite](../tools/k8s-conformance/storage_test.go) checks the direct `k8s.io/apiserver` v0.37.0 `etcd3` adapter against a real server process. It also checks two histories directly with the official `go.etcd.io/etcd/client/v3` v3.7.3 client. The first comparison found a revoked-lease write that x-etcd accepted and upstream rejected. After correction, both passed the same 21 cases. This is a local correctness comparison, **not** Kubernetes conformance, a throughput measurement or a test of the API server's watch cache.

## Contract and results

Each direct child of `TestUpstreamStorageSuite` starts a fresh single-member process and data directory on plaintext loopback. The candidate uses Pebble. The control is the [dependency-adjusted upstream v3.7.3](list-paired.md#repeat-locally), not a release binary. The local runs used Go 1.27.5 on Darwin arm64 and comparator SHA-256 `2b7b9b8377f6983657311216dce89dfa1d58e530c647060c3b28ec986a44d08e`. The adapter uses the example Pod codec, a prefix transformer and the default feature gates. The compactor watches the marker key without scheduling periodic compaction. Tests that compact explicitly use the Kubernetes marker transaction and wait for the observed revision.

The first 18 names are functions in Kubernetes `pkg/storage/testing`. The last three are independent checks. A pass requires the suite, every named case and all its subtests to pass without skips. A missing case or control failure prevents a comparison. The earlier [five GuaranteedUpdate cases and client conflict](pressure.md#client-and-recovery-observations) and their frozen results are separate.

| Direct child | What distinguishes a pass | Upstream | x-etcd before | x-etcd corrected |
|---|---|---|---|---|
| `RunTestCreate` | Absent key, assigned resource version (RV), nonempty stored bytes; reject supplied RV | pass | pass | pass |
| `RunTestCreateWithKeyExist` | Duplicate create fails | pass | pass | pass |
| `RunTestCreateWithTTL` | Watch observes TTL deletion | pass | pass | pass |
| `RunTestGet` | Missing, current and too-high RV cases | pass | pass | pass |
| `RunTestConditionalDelete` | Matching and mismatched UID | pass | pass | pass |
| `RunTestPreconditionalDeleteWithOnlySuggestionPass` | Stale suggestion cannot delete the replacement | pass | pass | pass |
| `RunTestDeleteWithConflict` | Update during validation forces revalidation and returns the newer object | pass | pass | pass |
| `RunTestList` | Filters, exact and minimum RV, counts, invalid and expired tokens | pass | pass | pass |
| `RunTestListPaging` | An intervening insert cannot enter the old snapshot | pass | pass | pass |
| `RunTestListContinuation` | Same snapshot with and without a new limit | pass | pass | pass |
| `RunTestListContinuationWithFilter` | Select across a nonmatching item without losing a match | pass | pass | pass |
| `RunTestListInconsistentContinuation` | Reject compacted token; resume with the returned replacement | pass | pass | pass |
| `RunTestListResourceVersionMatch` | Exact and NotOlderThan reads as new writes arrive | pass | pass | pass |
| `RunTestCompactRevision` | Observed floor advances and old exact LIST fails | pass | pass | pass |
| `RunTestWatchFromZero` | Initial state before and after compaction, error on stale resume | pass | pass | pass |
| `RunTestWatchFromNonZero` | Update after the supplied RV, not an initial add | pass | pass | pass |
| `RunTestWatchDeleteEventObjectHaveLatestRV` | Deleted object carries the deletion RV | pass | pass | pass |
| `RunWatchSemanticInitialEventsExtended` | Namespace-scoped objects, then an annotated bookmark at global RV | pass | pass | pass |
| `WatchProgressResume` | Explicit progress after an unrelated write; stop, delete and recreate, resume in order from bookmark | pass | pass | pass |
| `ClientRevisionHistory` | Read old value and deletion boundary, reject future and compacted reads, cancel a compacted watch, check recreated key metadata | pass | pass | pass |
| `ClientLease` | Grant, attach, inspect keys, keep alive, revoke, reject reuse and preserve unleased neighbor | pass | **fail** | pass |

Each invocation included 98 nested subtests: two create, eight get, two conditional delete and 86 list. The successful runs had identical test-name inventories and no skips. The upstream watch-from-zero test accepts either expiration or an internal error for one boundary case. Both servers produced the `PrevKv=nil` diagnostic for that case; this does **not** establish consistent HTTP 410 behavior. The separate client cancellation check starts strictly below the compaction floor and requires the precise compacted error and revision. The explicit progress check is not a test of periodic notifications or automatic reconnection after a transport failure.

[The normalized outcome matrix](../benchmarking/data/storage-v1/inventory.tsv) retains all 120 test names and their outcomes, including the suite parent. Its columns exclude timestamps, local paths and logs. Every research gate checks the full passing inventory on the staged candidate without replacing the historical comparison.

## Counterexample and scope of correction

With no other application writers, grant a lease, attach a key, write an unleased neighbor, inspect the attached keys, renew once and revoke. A new Put with the revoked ID must return `ErrLeaseNotFound`. Before correction x-etcd returned success. The [server regression](../server/lease_attach_test.go) also found that a nested Put in a selected transaction branch could use the revoked ID. In both the single-member and three-voter runs, the two invalid requests succeeded, four keys were visible instead of one, and the still-live lease pointed to `/extra` instead of `/seed`.

Lease membership is now checked for executed writes, not for unselected transaction branches. Revocation cannot take a snapshot of attached keys partway through a standalone write. The regression requires both errors, the original revision, only the original key at version one and unchanged live lease membership on each member. It passed after correction. The test does not model every expiry or recovery interleaving. This changes state-machine behavior for invalid commands: use homogeneous fresh clusters for this comparison. Do not infer mixed-version replay safety or repair of preexisting invalid data.

## Watch creation counterexample

A later staged-tree gate failed `WatchProgressResume`: the first result channel closed instead of returning the added object at revision 3. This failure occurred **after** the passing inventory above, on the same watch implementation used for the [three-zone acquisition](zonal.md). The gate retained the failed run and issued no receipt. Its log alone does not identify a unique interleaving.

The [controlled schedules](../benchmarking/probes/testdata/watch_handoff_test.go) reproduced two defects. On one real gRPC stream, create a witness watch and pause registration of a second watch with matching history at revision 2. Commit revision 3 and require its delivery to the witness before resuming the second registration.

- **After the scan, before the old registration:** no revision 3 before the five-second deadline.
- **Before queueing Created, after the old registration:** revision 3 arrived **before** Created.

Both schedules require Created, revision 2, revision 3 and then the live suffix, exactly once per watch.

The [official client's stream loop](https://github.com/etcd-io/etcd/blob/v3.7.3/client/v3/watch.go) assigns a watch ID on Created and can cancel an unexpected ID. The second schedule therefore provides a mechanism for premature closure. The first is a separate lost-event window. Neither schedule measures their frequency.

[Watch registration](../server/watch.go) now subscribes before the snapshot but withholds live and progress delivery. It queues Created and history first, then checks the store revision under the dispatcher lock. If the store moved, the existing catch-up path scans the missing suffix. A future requested revision also bounds live delivery from below. No stream send holds the dispatcher lock. These controls do not establish total ordering between different watches, arbitrary progress-request timing or behavior across every compaction and reconnect.

For the negative control use the acquisition revision with the current overlay generator and test only. The [generator](../benchmarking/probes/main.go) requires unique insertion points. Run from the repository root with a new directory; the watch overlay is separate from the headroom instrumentation.

```sh
out=$(mktemp -d)
go run ./benchmarking/probes "$out/overlay" &&
go test -mod=readonly -race -v -count=1 -overlay="$out/overlay/watch.json" -run '^TestWatchCreationHandoff$' ./server
```

The gate requires both schedules and the uninstrumented adapter inventory. The cloud observations and normalized inventory remain historical: **the watch correction was not in the cloud build**.

## Repeat locally

From the repository root, use the [local build prerequisites](../CONTRIBUTING.md), cache both Go modules and set `ETCD_BIN` to the absolute path of the trusted comparator. Keep the two JSON streams separate. Use a new private directory per attempt and retain failures.

```sh
export GOWORK=off GOPROXY=off GONOPROXY=none GOTOOLCHAIN=local GOENV=off GOFLAGS=''
out=$(mktemp -d)
(
  cd tools/k8s-conformance || exit 1
  unset XETCD_BIN
  go test -mod=readonly -count=1 -json -run '^TestUpstreamStorageSuite$' . \
    -args -etcd-control="${ETCD_BIN:?set ETCD_BIN}" >"$out/comparator.jsonl" &&
  go test -mod=readonly -count=1 -json -run '^TestUpstreamStorageSuite$' . >"$out/candidate.jsonl"
) &&
go test -mod=readonly -race -count=1 -v -run '^TestRevokedLeaseAttachment$' ./server
```

Compare the `Test` fields on `pass` events, not elapsed times or process exit alone. Require each direct child above once, the nested cases, and no `skip` or `fail` events. For the server regression require `members=1` and `members=3`. The loopback adapter tests make no claim about multi-zone deployment, production lease load, other Kubernetes versions or the full etcd API.
