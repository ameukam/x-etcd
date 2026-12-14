# Does wider dispatch help consistently, and when do missed slots stop?

## Local protocol before collection

Q3 extension to the [headroom experiment](headroom.md). No externally timestamped registration or machine-scale claim. Use one Darwin arm64 host, `GOMAXPROCS=4` per process, no concurrent planned benchmark, build or TLC run. Use the normal x-etcd binary only. Keep the eight writer connections, key space, payloads, fresh three-voter Pebble clusters and initial seed validation from headroom. No warmup subtraction. Each cell has one elected leader, checked before and after the mixed interval. Do not rank implementations.

**Order.** One series of two reversed blocks of four cells. A = 32 writers, no LIST. B = 256 writers, no LIST. C = 32 writers, 10 LIST/s. D = 256 writers, 10 LIST/s. Run A B D C then C D B A. Reverse both writer contrasts and order of LIST conditions. Each treatment occupies complementary positions. There is only one host and two observations per treatment, not independent samples or full carryover balance. Use a fresh cluster per cell, never pool trials from different attempts. Stop on setup, acquisition, integrity or telemetry failure and report the partial run. Do not replace unfavorable cells. Keep errors and overload.

**Pulse.** Schedule CAS slots at 500/s for 2 s, 6,500/s for 20 s, then 500/s for 5 s. One monotonic origin, no interphase pause, no reset of worker ownership or data. Stripe absolute slot indices across writers and 1,024 lease-shaped keys, one outstanding call per writer. Do not dispatch a slot at or beyond the next scheduled slot for that writer or the end of the run. Retain the final drain. One separate fixed-rate reader in C and D, one outstanding request, same 128-Pod prefix, 270 scheduled slots (0 in A/B). Apply the same deadline policy. This is a fixed offered stream, not a guarantee of matching completed LIST loads.

**Trace and decision rule.** Retain ordered outcomes by scheduled slot on each path. Separate calls completed, failed and never sent. Record successful arrival-to-response latencies; document units and rounding. Report each second's counts, nearest-rank p99 and maximum successful latency. For the plateau report the first and worst second with misses (earliest on ties), longest consecutive sequence of seconds with misses, and successful latency tails. Attribute slots to their scheduled second, not their completion time. A clean second has all scheduled calls successful on both paths. Recovery is the start of the first pair of consecutive clean seconds after the downshift, in seconds since the downshift; report not observed if none. This is scheduled-slot recovery, not a latency SLO. At the end, verify the acknowledged key versions/revisions and values against the store. A mismatch invalidates the run.

**Primary contrast:** compare plateau missed CAS counts, 256 minus 32, within each block and reader setting. Require strictly fewer misses in all four contrasts to call the direction consistent. Ties do not count. Report corresponding fixed-reader minus no-reader contrasts and losses on both paths, no significance test. Only a plateau with every scheduled call successful qualifies as lossless; do not extend that to continuous production service. A single stall or startup artifact may dominate. Preserve the earlier negative results.

## Result

**Wider dispatch consistently reduced misses, but did not reliably serve the offered load.** At 32 writers every plateau second had unsent slots. At 256 writers four of 80 plateau seconds had misses. Only B-r1 completed every scheduled slot. The 478 misses at the higher width included 427 in one second of D-r2. These are **unsent arrivals**, not writes rejected or lost by the store. No issued call returned an error.

The fixed reader completed every scheduled LIST. At 256 writers both runs with the reader had more CAS misses than their no-reader counterparts; at 32 the direction reversed. Two reversed blocks cannot attribute a stall to LISTs. In D-r2 at second 10 from origin (plateau offset 8), successful CAS p99 reached 128.594 ms and LIST maximum reached 97.679 ms. The two paths shared the host, client process and leader. Their delays coincided; the data do not isolate why.

All eight downshifts qualified at offset zero: the first two scheduled seconds after the rate change were clean. In fact all 20,000 recovery CAS slots and 200 recovery reads succeeded. The maximum recovery CAS latency was 75.946 ms. A zero offset means **the first qualifying interval began at the boundary**, not instantaneous completion. We neither reset the queues nor reissued missed slots.

### Recomputed tables

First table: the 20-second plateau only. Each cell has 130,000 CAS slots. Readers have either zero or 200 slots. Latency columns are milliseconds for successes only; `—` means no successful samples. Second table: first and worst plateau offsets and longest run in seconds; low and down columns count unsent writes before and after the plateau. Recovery is an offset in seconds. LIST misses, errors, drain beyond 27 s and leader failed-proposal deltas cover the whole cell. Final table: differences in plateau CAS misses. Negative means fewer missed slots in the first named cell.

| Cell | Writers | LIST/s | CAS OK | Miss | Err | LIST OK | Miss | Err | CAS p99 | Max | LIST p99 | Max | Lossless |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A-r1 | 32 | 0 | 25874 | 104126 | 0 | 0 | 0 | 0 | 43.390 | 54.297 | — | — | no |
| B-r1 | 256 | 0 | 130000 | 0 | 0 | 0 | 0 | 0 | 29.830 | 69.664 | — | — | yes |
| D-r1 | 256 | 10 | 129980 | 20 | 0 | 200 | 0 | 0 | 56.235 | 81.392 | 37.210 | 47.612 | no |
| C-r1 | 32 | 10 | 28610 | 101390 | 0 | 200 | 0 | 0 | 46.276 | 57.203 | 40.837 | 42.897 | no |
| C-r2 | 32 | 10 | 29323 | 100677 | 0 | 200 | 0 | 0 | 41.670 | 57.059 | 37.542 | 46.810 | no |
| D-r2 | 256 | 10 | 129573 | 427 | 0 | 200 | 0 | 0 | 54.249 | 137.589 | 45.278 | 97.679 | no |
| B-r2 | 256 | 0 | 129969 | 31 | 0 | 0 | 0 | 0 | 57.950 | 87.099 | — | — | no |
| A-r2 | 32 | 0 | 28084 | 101916 | 0 | 0 | 0 | 0 | 44.112 | 60.044 | — | — | no |

| Cell | First | Worst (misses) | Run | Low miss | Down miss | Recovery | LIST miss | CAS err | LIST err | Drain ms | Failed proposals |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A-r1 | 0 | 8 (5362) | 20 | 0 | 0 | 0 | 0 | 0 | 0 | 16.417 | 0 |
| B-r1 | — | — | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 10.532 | 0 |
| D-r1 | 19 | 19 (20) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 18.031 | 0 |
| C-r1 | 0 | 17 (5360) | 20 | 0 | 0 | 0 | 0 | 0 | 0 | 11.975 | 0 |
| C-r2 | 0 | 12 (5262) | 20 | 0 | 0 | 0 | 0 | 0 | 0 | 12.228 | 0 |
| D-r2 | 8 | 8 (427) | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 15.617 | 0 |
| B-r2 | 6 | 6 (30) | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 6.985 | 0 |
| A-r2 | 0 | 13 (5429) | 20 | 0 | 0 | 0 | 0 | 0 | 0 | 11.170 | 0 |

| Block | B−A | D−C | C−A | D−B |
|---|---:|---:|---:|---:|
| 1 | -104126 | -101370 | -2736 | 20 |
| 2 | -101885 | -100250 | -1239 | 396 |

Strictly fewer CAS misses at 256 writers in all four comparisons: **yes**.

## Reproduction and limits

Registered in `4dcd5ee53f04f2abbe7735a010dec38d4e8d10e4`. The [driver](../cmd/x-etcd-ab/pulse.go) and [launcher](../benchmarking/run_ab_etcd.sh) ran once from clean revision `4a2d0cbb53fd51f596d6f6254382174ad4c82742` on Darwin 25.6.0 arm64, ten logical CPUs, 24 GiB, Go 1.27.5. The [capture](../benchmarking/data/pulse-v1) preserves eight unmodified JSON records, run order, plan, status, voter summaries, selected environment fields and binary digests by basename. Public manifest SHA-256 `213cee361d7ecfa7d67a3bfd6d99dd1220af7a1ffb8aea6965cf5e4ae5affdfe`; private launcher manifest `624d7ac5527114233373f1fa33831d0388fa05bdc3a0ed9cf62ac939c7748f23` also covers local paths and logs. These are integrity checks, not independent attestations.

```sh
data=benchmarking/data/pulse-v1
(cd "$data" && shasum -a 256 -c sha256)
python3 -B benchmarking/pulse.py "$data"
python3 -B benchmarking/pulse.py "$data" --seconds | cmp - "$data/seconds.csv"
```

`writes_us` and `lists_us` preserve scheduled order. Positive values are elapsed microseconds rounded up from scheduled arrival through successful response; zero means unsent, −1 means attempted but unsuccessful. `elapsed_us` includes final drain. The [216 one-second rows](../benchmarking/data/pulse-v1/seconds.csv) start at second zero. Percentile rank is `ceil(0.99 × successes)`. Never interpret success-only percentiles without their missing denominators. A slow call can consume several later opportunities on its stripe. At 6,500/s the interval between a writer's slots changes from 4.92 to 39.38 ms. A wider driver changes both permissible lateness and in-flight work, not just CPU parallelism. Boundary slots can still be dispatched after the rate changes. This is not a fixed request deadline experiment.

For an independent acquisition use the [local toolchain](../CONTRIBUTING.md) and a clean source revision. Do not run builds or TLC alongside the timed intervals:

```sh
out=$(mktemp -d)/run
PULSE=1 RESULTS_DIR="$out" ./benchmarking/run_ab_etcd.sh &&
  (cd "$out" && shasum -a 256 -c sha256) &&
  python3 -B benchmarking/pulse.py "$out"
```

Inspect the full private directory even if the runner fails. All eight final linearizable prefix reads matched the seeded creation revisions and values, last acknowledged modification revisions, and per-key version counts reconstructed from successful slots. The public records retain the audit count, not the database, so offline replay cannot redo those reads. Startup, replication and storage share one machine. This is neither a durability experiment nor qualification of a 65,000-node Kubernetes cluster. The next comparison should separate the dispatch deadline from the outstanding-call limit and measure queue delay separately from RPC duration.
