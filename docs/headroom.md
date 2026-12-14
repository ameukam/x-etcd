# What limits the renewal driver?

Registered in `83a60868162ad0f7a5749ba3542237d9e0dc9a12`. For an independent acquisition, use the [local toolchain](../CONTRIBUTING.md) and a new path outside a clean checkout: `HEADROOM=1 RESULTS_DIR="$out" ./benchmarking/run_ab_etcd.sh`. This profile needs no upstream binary. It binds only loopback addresses. Keep the entire private directory, including failed attempts. Inspect `status.txt`, `build-info.txt`, `commands.txt`, `plan.txt`, `order.txt` and per-member logs. Verify `shasum -a 256 -c sha256` inside the directory before analysis.

## Protocol before collection

Local preregistration for Q3, not an external timestamp. The [first sweep](pressure.md) conflated scheduled arrivals with RPCs offered to the store. A reviewer should be able to reconstruct every denominator, including slots never sent. Study only the corrected x-etcd and its own driver. Do not rank implementations.

**Fixed load.** Use the same Darwin arm64 host, `GOMAXPROCS=4` per process, 6,500 scheduled CAS/s, 1,024 seeded disjoint keys, eight write connections and two closed-loop prefix readers over 128 synthetic 2 KiB Pods as before. Each worker can have one request outstanding. Compare 32 writers (4.92 ms between slots per writer) and 256 (39.38 ms). Keep the same seed check, deadlines, loss accounting and drain. No other planned timed work or model checking during acquisition. Do not tune the production server.

**Order.** One local series. Each row below runs left to right with a fresh process and, where applicable, fresh storage per cell. All are 10 s except the final 30 s. No warmup subtraction. Stop and retain the partial series on setup, process, seed, or telemetry acquisition failure. Keep overload, errors and negative results. Never replace a slow cell.

| Stage | Writers, in order | Purpose |
|---|---|---|
| Scheduler only | 32, 256 | Exercise the arrival loop with an immediate callback, no RPC or LIST. Count dispatch opportunities, never transactions. |
| One memory server | 256, 32 | Same RPC, CAS and LIST path without Raft or durable storage. Not a client-only or zero-cost service. |
| Three Pebble voters, normal build | 32, 256 | Concurrency comparison with no new server probes. |
| Three voters, diagnostic build | 256, 32 | Quantify observer sensitivity and inspect replication and apply. |
| Three voters, diagnostic build plus delay | 32, 256 | Add 4 ms requested sleep to each synchronous WAL save at every voter after the actual file sync. Never remove sync. |
| Three voters, diagnostic build | 256 | Thirty-second persistence check without injected delay. |

**Measurements.** Keep nearest-rank p99s (CAS from scheduled time; LIST from dispatch), completions, missed slots, errors, elapsed including drain and observed rates. For each replicated run bracket the mixed interval after seeding and after drain with metrics scrapes. Require a consistent elected leader. Use leader counter deltas for synchronous WAL save count and elapsed time (not syscall latency). In diagnostic builds additionally measure time inside the file-sync call, injected delay separately, proposal requests per batch, operations per apply batch, apply elapsed time and time acquiring the MVCC writer and index locks at staging and publication. Use a disposable build overlay, not a production feature. Timers include scheduling and acquisition overhead. Nested intervals are not additive. Preserve provenance and diagnostics for all cells.

**Decisions.** Keep the [zero-miss, zero-error, nonempty LIST and 99% drain-inclusive rate rule](pressure.md) for all RPC runs. Scheduler headroom means zero missed slots; a miss here refutes perfect dispatch even without a service. A memory pass demonstrates reachability through this client under that treatment only. Report change in misses and realized rate on widening; a gain is sensitivity, not proof of saturation. Report observer shift versus normal at each width. Treat changes greater than 10% in absolute relative completion rate as material instrumentation effects. Compare delay with the same-width undelayed diagnostic run. A rate decrease of at least 10% at both widths with confirmed artificial delay supports local WAL-path sensitivity. Do not infer the exclusive bottleneck from utilization, a single delay intervention, or unmatched completed loads. No confidence interval, production feasibility estimate, real Lease behavior or independent replication claim.

## Instrumentation boundaries

The [overlay generator](../benchmarking/probes/main.go) requires unique insertion points and writes only to a new directory. `go build -overlay` builds a separate binary used for probe, delay and long. `HEADROOM_DELAY=1` is set only on the three delay voters. There is no delay switch in the normal build. Record the overlay hashes as well as binary digests; a clean source revision alone does not identify a build with an overlay.

* The existing `etcd_disk_wal_fsync_duration_seconds` timer in [Raft](../server/raft.go) wraps the entire synchronous `Save`, including serialization, lock acquisition, I/O, sync and any injected delay. The new timer wraps only the call to `syncWALFile` in [Save](../server/raft_wal.go). Neither measures hardware latency in isolation. Metadata and rotation syncs elsewhere are not separate samples.
* The proposal counter counts invocations of `node.Propose` from the KV batching loop. Its numerator is input requests, not persisted entries or successful transactions. The apply counter counts calls to [ApplyBatch](../mvcc/store.go) and the number of KV operations presented to them. These are different batching boundaries.
* Acquisition time measures elapsed time across the writer mutex, the first exclusive index lock, and the publication reacquisition separately. It includes the uncontended acquisition and timer costs. It is not reader wait, a CPU measurement or total lock hold time.
* Metrics are read sequentially, not atomically across voters. Analyze deltas on the leader and retain follower observations. Ratio of accumulated duration to client elapsed time describes relative activity, not the fraction of a request's critical path.

## Observation and decision

**The replicated workload was sensitive to writer concurrency. The WAL intervention did not meet the prespecified effect threshold.** Both widths dispatched every slot without RPCs and completed every CAS on a single memory server. In the normal replicated build, increasing the number of writers cut missed slots from 51,754 to 273. Both still failed the zero-miss rule. This is not a measured server ceiling.

The short 256-writer diagnostic run passed. Its normal-build counterpart and the longer diagnostic run did not. The 30-second check completed 194,688 of 195,000 scheduled writes. The other 312 were never sent; none of the issued calls returned an error. A rate above 99% does not rescue a failed slot criterion. The sorted samples cannot locate the misses in time or distinguish isolated delays from a stall.

### Reconstruction

Acquired once from clean revision `4d290a30d37928cc1d7936aaa81926afb082a62f` on Darwin 25.6.0 arm64, ten logical CPUs, 24 GiB, Go 1.27.5. The [capture](../benchmarking/data/headroom-v1) includes all eleven unmodified JSON records, member summaries, acquisition order, plan, status, selected environment fields, binary digests by basename and the four overlaid source digests. The [public manifest](../benchmarking/data/headroom-v1/sha256) SHA-256 is `24f4e1aea1f866cea0085e14183e521b135d039176380472d0af6b65f444924d`. The private launcher manifest SHA-256 was `c9929b98c5e0c00a44d04ddca46a31914019bf16493e029af577d181afc40059`; it includes logs and private paths not distributed here. Neither digest authenticates who performed the work.

```sh
(cd benchmarking/data/headroom-v1 && shasum -a 256 -c sha256)
python3 -B benchmarking/headroom.py benchmarking/data/headroom-v1
```

The [analyzer](../benchmarking/headroom.py) verifies the order, workload, sorted samples, denominators, leadership and counter deltas. The gate compares its output with the tables below. All latency percentiles describe **successful calls only**. CAS starts at the scheduled slot; LIST starts at dispatch. `Save %` is accumulated synchronous `Save` time divided by the drain-inclusive client interval. Time columns in the leader table are means per call or batch. Dashes mean no probe, not zero. Neither throughput ratios nor graph sizes are confidence intervals.

| Writers | Slots | Dispatched | Missed | Max start lag (ms) | All dispatched |
|---|---:|---:|---:|---:|---:|
| 32 | 65000 | 65000 | 0 | 1.801 | yes |
| 256 | 65000 | 65000 | 0 | 0.630 | yes |

| RPC cell | Slots | Missed | CAS | LIST | Errors CAS/LIST | Elapsed (s) | CAS/s | CAS p99 (ms) | LIST p99 (ms) | Pass |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| memory-256 | 65000 | 0 | 65000 | 31312 | 0/0 | 10.000 | 6499.68 | 2.107 | 1.098 | yes |
| memory-32 | 65000 | 0 | 65000 | 32028 | 0/0 | 10.000 | 6499.76 | 2.028 | 1.085 | yes |
| normal-32 | 65000 | 51754 | 13246 | 464 | 0/0 | 10.011 | 1323.13 | 43.917 | 65.994 | no |
| normal-256 | 65000 | 273 | 64727 | 426 | 0/0 | 10.020 | 6460.04 | 70.303 | 80.146 | no |
| probe-256 | 65000 | 0 | 65000 | 761 | 0/0 | 10.015 | 6490.30 | 40.183 | 57.002 | yes |
| probe-32 | 65000 | 52302 | 12698 | 488 | 0/0 | 10.013 | 1268.10 | 45.264 | 65.046 | no |
| delay-32 | 65000 | 52485 | 12515 | 423 | 0/0 | 10.021 | 1248.92 | 42.415 | 70.573 | no |
| delay-256 | 65000 | 19 | 64981 | 465 | 0/0 | 10.017 | 6487.17 | 52.463 | 69.953 | no |
| long-256 | 195000 | 312 | 194688 | 1474 | 0/0 | 30.006 | 6488.40 | 61.927 | 74.809 | no |

| Leader | Saves | Save ms | Save % | Failed proposals | Sync ms | Delay ms | Req/prop | Ops/apply | Apply µs | Writer µs | Index µs stage/publish |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| normal-32 | 1191 | 8.085 | 96.2 | 0 | — | — | — | — | — | — | — |
| normal-256 | 1156 | 8.515 | 98.2 | 0 | — | — | — | — | — | — | — |
| probe-256 | 2231 | 4.440 | 98.9 | 0 | 4.417 | 0.000 | 28.84 | 31.18 | 137.51 | 0.06 | 5.61/6.54 |
| probe-32 | 1120 | 8.471 | 94.8 | 0 | 8.444 | 0.000 | 11.33 | 11.80 | 156.29 | 0.15 | 8.16/12.16 |
| delay-32 | 1083 | 8.945 | 96.7 | 0 | 4.606 | 4.310 | 11.56 | 11.71 | 113.44 | 0.19 | 4.20/3.72 |
| delay-256 | 1605 | 6.218 | 99.6 | 0 | 2.146 | 4.031 | 40.41 | 40.66 | 105.19 | 0.04 | 0.73/1.81 |
| long-256 | 4290 | 6.932 | 99.1 | 0 | 6.895 | 0.000 | 45.21 | 48.75 | 208.26 | 0.07 | 8.17/4.72 |

| 256 minus 32 | Δ misses | Δ CAS/s |
|---|---:|---:|
| memory | 0 | -0.08 |
| normal | -51481 | +5136.91 |
| probe | -52302 | +5222.20 |
| delay | -52466 | +5238.25 |

| Writers | Probe vs normal | Material | Delay vs probe | Drop ≥10% |
|---|---:|---:|---:|---:|
| 32 | -4.16% | no | -1.51% | no |
| 256 | +0.47% | no | -0.05% | no |

### Interpretation and limits

* **Dispatch:** the arrival loop and loopback RPC path each demonstrated the target in isolation from replication. The memory treatment also changes durability, backend and response time. Neither control removes possible client/host interference during the replicated experiments.
* **WAL:** every delay voter recorded an average injected interval between 4.03 and 4.32 ms per sync. Neither width met the prespecified throughput-drop threshold. Actual sync time was lower in the delayed runs; the 256-writer proposal batches were larger as well. The high `Save %` is consistent with busy persistence but does not identify a sole cause. Offered rate also caps the response at high concurrency. The null result is not evidence that sync can be removed or weakened.
* **Apply:** the long run recorded 3,994 apply batches, 832 ms in apply and about 52 ms total acquiring the three locks. These aggregate waits do not explain seconds of serial blocking in that voter. They cannot exclude individual long stalls, unmeasured reader contention or pressure elsewhere.
* **Observer:** the rate shift stayed below the materiality threshold, but the normal and diagnostic 256-writer runs differed in tail latency, number of LISTs and pass/fail outcome. They cannot be treated as interchangeable. One series with fixed order cannot separate instrumentation, host drift, batching and backend effects.

Do not claim 65,000-node readiness. A further local study should counterbalance repetitions, measure slot occupancy and stalls over time, and control the service rate of the LIST stream before considering a storage change. Preserve all durability and replay controls.

An OpenAI coding assistant designed the protocol and diagnostics and assisted with execution and interpretation. Independent human reproduction and scientific review remain outstanding.
