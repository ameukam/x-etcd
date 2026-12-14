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

An OpenAI coding assistant designed the protocol and diagnostics and assisted with execution and interpretation. Independent human reproduction and scientific review remain outstanding.
