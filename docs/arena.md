# S3NS: matched load before comparing latency

**On one S3NS guest, x-etcd had lower CAS arrival p99 in both blocks at all 15 of 25 ordinary settings where both systems delivered every slot and passed the rate and audit checks.** This does not imply more capacity. At 6,500/s each build met the criterion at three of five widths, but not the same three. The 4 ms WAL delay reversed the latency result. Native lease renewal was substantially slower on x-etcd. See [results](#results) and the [complete per-cell record](../benchmarking/data/arena-v1/cells.csv).

## Protocol before collection

Extend [Q3](research.md#questions-and-evidence) on one dedicated Linux x86-64 VM in S3NS u-france-east1-a, at most 16 vCPUs and 200 GiB. Three voters and one client on that host, private loopback, one fresh data directory per member per cell. `GOMAXPROCS=4` per process. Use a single Hyperdisk Balanced filesystem, synthetic data only. Do not mix results across machine types. No measurements on the development machine. This is a local versioned protocol, not an external timestamp.

Use the dependency-adjusted upstream v3.7.3 [source build](list-paired.md#repeat-locally) and current x-etcd with Pebble. Cross-compile both and the common client with Go 1.27.5, Linux amd64, `CGO_ENABLED=0`. Record checksums and effective settings. Use 100 ms heartbeats, 1,000 ms elections and 8 GiB quota. No tuning after observing results. The comparator is not an official release binary. The observations concern these builds, not the latest release or all of Kubernetes.

**Order.** Two reversed blocks. In the first, visit each width (32, 64, 128, 256, 512), then each scheduled rate (1,000, 3,250, 6,500, 9,000, 12,000 per second) within width. Next visit each value size (256 B, 2 KiB, 20 KiB, 100 KiB) and finally each fault (WAL delay, leader loss, slow follower, restart). At each of the 33 treatments run both backends sequentially, starting upstream in odd pairs and x-etcd in even pairs. Reverse all 66 individual cells for block two. Preserve the plan before starting. Never substitute cells, drop errors, or join different runs. Record setup failures and any changes before a new acquisition. Retain the partial run on timeout. A transport/host failure is not a backend observation.

**Renewal grid.** Five seconds, no discarded samples. Offer 256-byte modification-revision CAS over 1,024 seeded keys with eight client connections and disjoint writer stripes. One outstanding request per writer. Keep the dispatch deadline at 10 ms after the scheduled instant for every width; never replay overdue slots. Include drain, record unsent slots and failures separately. Offer ten prefix LISTs/s independently over 128 synthetic 2 KiB values. Audit the final state. Report nearest-rank successful arrival-to-response, dispatch lag and RPC latency separately; the p99s do not add. No kubelet or API server. This measures a Lease-object update surrogate, not native lease TTL renewal.

Primary endpoint: for each width at 6,500/s, did each backend meet **all** slots on both paths in **both** blocks? Require zero errors, no leader change, successful final audit and drain-inclusive rate at least 99% of offered. Report every hole in the full grid; no interpolation. Compare CAS arrival p99 only if both backends qualify in both blocks at that width and rate. Report the two paired ratios (candidate/upstream), using their geometric mean to balance starting position. Call the direction consistent only if both strictly agree. If no pair qualifies, report no matched latency comparison. Use the same rule for successful workload comparisons below, with the fixed operation counts in place of the arrival test.

**Value size.** In each new cluster seed 16 keys and perform 128 point Range calls, 64 complete prefix LISTs, 128 serial conditional updates observed through one Watch, 32 native `KeepAliveOnce` calls on a 60-second lease and one logical compaction through the penultimate update. Verify responses, ordered events, current reads and rejection of older history. Measure Watch from transaction start through event receipt. Report individual compaction durations, not a tail estimate from one sample. These operations share a history; the size experiment is separate from the rate sweep.

**Faults.** For the delay case add a 4 ms sleep to real WAL synchronization on all three voters in separate diagnostic builds. Repeat the 256-writer, 6,500/s treatment. The two WAL implementations have different sync boundaries; do not infer a device latency. For the other cases first acknowledge a canary, then kill the leader and use the surviving quorum, suspend a follower for at least two seconds while using the other two, or kill and restart all three on their own state. Check the original value and a new acknowledged write; check the resumed member. Report outcomes and elapsed times, not an availability distribution. Never issue faults to existing processes or the OS.

**Resources.** Use server process CPU, sum of per-process peak resident sizes, and kernel-attributed write bytes across the operation window. Divide aggregate writes by acknowledged application value bytes including seeding once, not once per replica. This is a process I/O amplification proxy, not device wear or an engine-only statistic. Do not compare resource cost at unequal delivered work. Separate fault timing from ordinary resource observations.

**Limits.** One shared guest, one disk and loopback eliminate neither hypervisor noise nor coupling. Two pairs do not establish significance, independent replication, long-run stability, inter-zone tolerance or 65,000-node readiness. Archive sanitized results, software identities, failures and decision logic. Verify the research snapshot before timing and replay the evidence on subsequent commits. Delete the temporary VM, disk, private transfer objects and dedicated identity after retrieving evidence or on abandonment; retain no cloud access keys.

## Acquisition and replay

The [interrupted acquisition](arena-transport.md) at `3b505e99dc741bc42e0ca802752c1f1be37e71f2` reported a broken progress pipe after 54 records. The [first-attempt files](../benchmarking/data/arena-v1/interrupted/) are retained and checked against the hashes recorded before restarting. No missing exit code was inferred. The second acquisition used a new directory and file-backed progress on the same VM after reboot. The two attempts share no observations in the estimates below.

Protocol `f1dbf365ed1234920f86d4892a48c6c0c83b543a`, acquisition source `7bcff0ec0679a57e4ece88c132e683b81b6a1c1a`. Both passed the offline research gate before measurement. On the cross-build host, cleanup of a read-only private copy of the upstream module failed **after** packaging. The files were removed manually. The packaged binary hashes, clean source revisions and guest checksums identify the acquisition. An offline rebuild reproduced the normal upstream binary but **not** the delayed upstream binary: its Go build metadata includes the temporary module path, redacted in the published build record. The current build script makes cleanup writable and uses a relative replacement path. It does not change the delay injection. Rebuilding with it will not reproduce that original diagnostic binary hash.

The private S3NS `c4-standard-16` ran Debian 12 on 16 vCPUs. The single 100 GB Hyperdisk Balanced boot disk had 3,600 provisioned IOPS and a provisioned throughput setting of 290 MiB/s. All processes ran as an unprivileged user on that disk. No separate devices, CPU pinning, external endpoints or background cluster traffic were configured for this experiment. [Platform](../benchmarking/data/arena-v1/platform.json), [guest environment](../benchmarking/data/arena-v1/environment.json) and [Go module/build settings](../benchmarking/data/arena-v1/build-info.txt) exclude resource identifiers, local paths and credentials.

Run from the repository root with Python 3.11 or later. These commands do **not** launch a cluster:

```sh
capture=benchmarking/data/arena-v1
(cd "$capture" && shasum -a 256 -c sha256)
python3 -B benchmarking/arena_report.py "$capture"
```

The [per-cell CSV](../benchmarking/data/arena-v1/cells.csv) includes unsuccessful cells, actual CAS/s, dispatch/RPC/arrival p99, LIST p99, attributed writes, value bytes and resource measurements. The [compressed JSONL](../benchmarking/data/arena-v1/results.jsonl.gz) retains commands, status observations, server counters, per-call samples and every scheduled slot in execution order. Each slot contains `[arrival, dispatch, rpc]` in rounded-up µs, with arrival `0` for an unsent slot or `-1` for an unsuccessful call. An operation's p99 is conditional on success; a fast p99 with missing slots does not imply higher capacity. The 50-sample LIST and 32-sample native lease p99s are maxima.

For an independent acquisition, use the frozen source, Go 1.27.5, an offline module cache populated with both dependency sets from the [upstream build](list-paired.md#repeat-locally), and a clean checkout. Use the current [build script](../benchmarking/arena/build.sh) with its cleanup correction, or grant the temporary upstream copy owner write access before cleanup. Pass it a new output directory outside the checkout. Transfer its `arena.tar.gz` privately to an otherwise idle matching guest. Verify the archive digest before extracting and `sha256sum -c sha256` after extracting. In the extracted directory, run `python3 -u run.py /path/to/new/output` as an unprivileged user. Use an on-disk, writable parent with capacity for three data directories and make the binaries executable. Capture exit status, plan, environment, results, binary digests and platform separately under a new dataset name. Do not overwrite or extend this dataset.

### What the measurements include

- The common client uses the x-etcd client library on both sides. A width sets the outstanding-request ceiling, not a population of nodes. The offered CAS payload repeats; the size experiment uses a deterministic changing payload. Neither is serialized Kubernetes traffic.
- The first timed slot has no warmup exemption. The grid wall clock includes drain and worker completion, not the subsequent audit. A block qualifies only when both CAS and LIST keep every slot and the rate floor holds. Status checks sample the same leader and term at entry, work dispatch and exit; these are not continuous observation.
- Costs include seed, workload, audit and server activity until the measurement boundary, with guest sync before snapshots. Peak MiB is the sum of each voter’s lifetime high water mark, not simultaneous RSS. Write/value is the ratio of Linux process `write_bytes` to acknowledged **value** bytes. Log writes, batching, filesystem and backend policies can all affect it. No single subsystem is isolated.
- Recovery starts just before signaling and includes client process startup, waiting for agreement, reading the first canary, writing the second and validating it through every live endpoint. Resume measures time from continuing the follower through reads via all endpoints, not an independent applied-index measurement. A process kill is not a power failure. The slow-follower test is a pause, not network delay.
- E means upstream and X means x-etcd. `a / b` shows blocks 1 and 2, not a division. X/E is a ratio within the same block. Classification uses unrounded ratios. Do not pool calls as independent trials.

## Results

The complete acquisition ran from 16:55:28 to 17:16:42 UTC on 2026-12-14. SHA-256 of the [dataset manifest](../benchmarking/data/arena-v1/sha256): `24d246c3eeb622937adcb11f2ff15e7f497e9ef3ad11b94d12c8b54a01b1c8f3`. The final archive matched the digest emitted by the guest. The observer lost a serial connection during acquisition and reconnected; the file-backed driver continued. There was no third acquisition.

- **Delivery:** At 6,500/s, neither build qualified at 32 writers. Only x-etcd qualified at 64; only upstream qualified at 128. Upstream missed 11 and 99 CAS slots at 64. X missed 295 at 128 in block 1 and none in block 2. At 256 and 512 both qualified. A 9,000/s hole at 256 on X despite passing at 12,000/s argues against treating these short runs as a monotone capacity curve. The misses were offers never sent, not failed responses.
- **Cost at matched load:** At 6,500/s and 256 or 512 writers, X used 4.60–4.66 server CPU seconds versus 5.54–5.59, and wrote 105.8–106.0 MB versus 117.1–117.4 MB across three voters. X also had a larger sum of RSS peaks: 257–260 MiB versus 193–195 MiB. Cost is not uniformly lower. These are endpoint ranges across the four observations per build, not confidence intervals.
- **Durability path:** At 256 writers and 6,500/s the CAS p99 ratio changed from 0.553 normally to 1.309 with the diagnostic WAL delay. Both delivered all slots in both treatments. The delay is per successful instrumented sync, not per proposal. This reversal warrants measuring the sync paths independently; it does not identify a bottleneck or a durability difference.
- **Operation mix:** Serial Txn and Watch favored X for 256 B and 2 KiB, upstream for 20 KiB, and neither consistently for 100 KiB. Large LISTs favored X. Native lease renewal maxima were 13–29 times upstream by paired geometric mean. The lease has no size-dependent payload: the labels describe the preceding workload. This result cannot be inferred from, or substituted for, the CAS grid.
- **Faults:** All twelve process-fault cells verified both canaries. Leader-loss verification took 1.22–1.32 s on X and 1.52–4.93 s upstream. All-member restart verification took about 1.11–1.12 s on X and 1.02 s upstream. There are only two observations per case and build.
- **Noise:** [Guest service timestamps](../benchmarking/data/arena-v1/guest-maintenance.txt) overlap whole-cell intervals 8–12 (filesystem trim), 26 (daily package service) and 96 (temporary-file cleanup). Cell 26 is the 128-writer X miss at 6,500/s. These are coarse cell boundaries, not evidence of causation. All cells remain included. The two matched widths at 6,500/s did not overlap those service intervals.

Attempted 132 cells; 0 recorded errors. At 6,500/s, widths meeting both blocks: etcd [128, 256, 512]; x-etcd [64, 256, 512].

### Scheduled slots

Each column is a block. `pass` requires complete delivery, audit and the rate floor. Otherwise: missed CAS + missed LIST slots; D marks drain above the time budget. An error excludes the treatment from matched comparisons.

| Writers @ CAS/s | etcd 1 | etcd 2 | x-etcd 1 | x-etcd 2 |
|---|---:|---:|---:|---:|
| 32 @ 1000 | pass | pass | pass | pass |
| 32 @ 3250 | pass | pass | pass | pass |
| 32 @ 6500 | 3046+0 | 2775+0 | 3+0 | 3+0 |
| 32 @ 9000 | 13730+0 | 13978+0 | 180+0 | 229+0 |
| 32 @ 12000 | 28542+0 | 28682+0 | 1027+0 | 1141+0 |
| 64 @ 1000 | pass | pass | pass | pass |
| 64 @ 3250 | pass | pass | pass | pass |
| 64 @ 6500 | 11+0 | 99+0 | pass | pass |
| 64 @ 9000 | 377+0 | 887+0 | 74+0 | 79+0 |
| 64 @ 12000 | 9660+0 | 9064+0 | 319+0 | 628+0 |
| 128 @ 1000 | pass | pass | pass | pass |
| 128 @ 3250 | pass | pass | pass | pass |
| 128 @ 6500 | pass | pass | 295+0 | pass |
| 128 @ 9000 | pass | 87+0 | 46+0 | 34+0 |
| 128 @ 12000 | 200+0 | 139+0 | 184+0 | 164+0 |
| 256 @ 1000 | pass | pass | pass | pass |
| 256 @ 3250 | pass | pass | pass | pass |
| 256 @ 6500 | pass | pass | pass | pass |
| 256 @ 9000 | pass | pass | pass | 2+0 |
| 256 @ 12000 | pass | pass | pass | pass |
| 512 @ 1000 | pass | pass | pass | pass |
| 512 @ 3250 | pass | pass | pass | pass |
| 512 @ 6500 | pass | pass | pass | pass |
| 512 @ 9000 | pass | pass | pass | pass |
| 512 @ 12000 | pass | pass | pass | pass |
| 256 @ 6500 + delay | pass | pass | pass | pass |

### Matched CAS arrival p99

| Writers @ CAS/s | etcd µs | x-etcd µs | X/E 1 | X/E 2 | Geomean | X relative to E |
|---|---:|---:|---:|---:|---:|---:|
| 32 @ 1000 | 5394 / 4522 | 2745 / 2877 | 0.509 | 0.636 | 0.569 | lower |
| 32 @ 3250 | 11874 / 10859 | 5827 / 6153 | 0.491 | 0.567 | 0.527 | lower |
| 64 @ 1000 | 4955 / 5170 | 2818 / 2846 | 0.569 | 0.550 | 0.560 | lower |
| 64 @ 3250 | 11046 / 12288 | 7113 / 6289 | 0.644 | 0.512 | 0.574 | lower |
| 128 @ 1000 | 5012 / 4942 | 2877 / 2734 | 0.574 | 0.553 | 0.564 | lower |
| 128 @ 3250 | 12266 / 13733 | 6418 / 6697 | 0.523 | 0.488 | 0.505 | lower |
| 256 @ 1000 | 4747 / 4965 | 2847 / 2834 | 0.600 | 0.571 | 0.585 | lower |
| 256 @ 3250 | 11884 / 11797 | 5548 / 5621 | 0.467 | 0.476 | 0.472 | lower |
| 256 @ 6500 | 14392 / 14026 | 6349 / 9706 | 0.441 | 0.692 | 0.553 | lower |
| 256 @ 12000 | 15227 / 17986 | 12171 / 12985 | 0.799 | 0.722 | 0.760 | lower |
| 512 @ 1000 | 4813 / 5246 | 2902 / 2851 | 0.603 | 0.543 | 0.572 | lower |
| 512 @ 3250 | 11926 / 12922 | 6073 / 6447 | 0.509 | 0.499 | 0.504 | lower |
| 512 @ 6500 | 14170 / 14686 | 7433 / 6503 | 0.525 | 0.443 | 0.482 | lower |
| 512 @ 9000 | 14299 / 15886 | 13225 / 12209 | 0.925 | 0.769 | 0.843 | lower |
| 512 @ 12000 | 16013 / 16116 | 10812 / 10671 | 0.675 | 0.662 | 0.669 | lower |
| 256 @ 6500 + delay | 20985 / 21335 | 27841 / 27540 | 1.327 | 1.291 | 1.309 | higher |

### Fixed-work p99

| Bytes and operation | etcd µs | x-etcd µs | X/E 1 | X/E 2 | Geomean | X relative to E |
|---|---:|---:|---:|---:|---:|---:|
| 256 range | 374 / 527 | 523 / 361 | 1.398 | 0.685 | 0.979 | mixed/tied |
| 256 list | 565 / 598 | 601 / 509 | 1.064 | 0.851 | 0.952 | mixed/tied |
| 256 txn | 3031 / 2704 | 2218 / 2452 | 0.732 | 0.907 | 0.815 | lower |
| 256 watch | 2665 / 2700 | 2189 / 2464 | 0.821 | 0.913 | 0.866 | lower |
| 256 lease | 194 / 164 | 2776 / 3001 | 14.309 | 18.299 | 16.182 | higher |
| 2048 range | 369 / 383 | 337 / 513 | 0.913 | 1.339 | 1.106 | mixed/tied |
| 2048 list | 735 / 634 | 958 / 855 | 1.303 | 1.349 | 1.326 | higher |
| 2048 txn | 3393 / 3743 | 2707 / 2568 | 0.798 | 0.686 | 0.740 | lower |
| 2048 watch | 3389 / 3750 | 2701 / 2544 | 0.797 | 0.678 | 0.735 | lower |
| 2048 lease | 195 / 163 | 2539 / 2118 | 13.021 | 12.994 | 13.007 | higher |
| 20480 range | 581 / 572 | 560 / 541 | 0.964 | 0.946 | 0.955 | lower |
| 20480 list | 3744 / 3201 | 1041 / 1073 | 0.278 | 0.335 | 0.305 | lower |
| 20480 txn | 4853 / 5079 | 5261 / 6374 | 1.084 | 1.255 | 1.166 | higher |
| 20480 watch | 4851 / 5174 | 5256 / 6320 | 1.083 | 1.221 | 1.150 | higher |
| 20480 lease | 168 / 153 | 2599 / 2894 | 15.470 | 18.915 | 17.106 | higher |
| 102400 range | 693 / 689 | 755 / 756 | 1.089 | 1.097 | 1.093 | higher |
| 102400 list | 5621 / 7069 | 2468 / 2374 | 0.439 | 0.336 | 0.384 | lower |
| 102400 txn | 9329 / 7859 | 8043 / 8929 | 0.862 | 1.136 | 0.990 | mixed/tied |
| 102400 watch | 9358 / 7919 | 8128 / 9029 | 0.869 | 1.140 | 0.995 | mixed/tied |
| 102400 lease | 159 / 149 | 4181 / 4764 | 26.296 | 31.973 | 28.996 | higher |

### Individual logical compactions (µs)

| Bytes | etcd 1 | etcd 2 | x-etcd 1 | x-etcd 2 | All checks passed |
|---|---:|---:|---:|---:|---:|
| 256 | 1370 | 1357 | 626 | 568 | yes |
| 2048 | 1331 | 1174 | 595 | 547 | yes |
| 20480 | 2192 | 1352 | 552 | 563 | yes |
| 102400 | 1314 | 1282 | 610 | 591 | yes |

### Fault to verification and resume to check (µs)

| Case | Backend | Verify 1 | Resume 1 | Verify 2 | Resume 2 |
|---|---:|---:|---:|---:|---:|
| leader | etcd | 1518581 | — | 4932346 | — |
| leader | x-etcd | 1317967 | — | 1215571 | — |
| slow | etcd | 11338 | 7179 | 10819 | 6361 |
| slow | x-etcd | 9841 | 6595 | 9644 | 6159 |
| restart | etcd | 1016776 | — | 1016331 | — |
| restart | x-etcd | 1114957 | — | 1116252 | — |

### Resources at matched work only

| Treatment | E CPU s | X CPU s | E peak MiB | X peak MiB | E write/value | X write/value |
|---|---:|---:|---:|---:|---:|---:|
| 32 @ 1000 | 4.15 / 4.12 | 3.45 / 3.43 | 164.22 / 166.07 | 179.76 / 179.37 | 44.07 / 44.09 | 40.67 / 40.55 |
| 32 @ 3250 | 3.85 / 3.95 | 3.75 / 3.66 | 176.30 / 174.11 | 207.61 / 203.77 | 18.45 / 18.60 | 19.26 / 19.24 |
| 64 @ 1000 | 4.09 / 4.11 | 3.45 / 3.45 | 169.45 / 165.53 | 179.54 / 177.95 | 43.97 / 43.97 | 40.54 / 40.92 |
| 64 @ 3250 | 3.93 / 3.92 | 3.68 / 3.69 | 175.70 / 174.22 | 202.57 / 205.17 | 18.47 / 18.47 | 19.21 / 19.16 |
| 128 @ 1000 | 4.21 / 4.17 | 3.45 / 3.47 | 168.06 / 167.69 | 176.32 / 178.56 | 44.15 / 44.14 | 40.55 / 40.76 |
| 128 @ 3250 | 3.94 / 3.93 | 3.74 / 3.69 | 184.48 / 176.26 | 206.91 / 205.76 | 18.46 / 18.47 | 19.26 / 19.17 |
| 256 @ 1000 | 4.18 / 4.15 | 3.45 / 3.48 | 163.16 / 166.47 | 179.22 / 181.60 | 44.08 / 44.07 | 40.63 / 40.72 |
| 256 @ 3250 | 3.92 / 3.94 | 3.75 / 3.73 | 178.28 / 179.57 | 197.56 / 206.96 | 18.64 / 18.56 | 19.26 / 19.22 |
| 256 @ 6500 | 5.59 / 5.54 | 4.63 / 4.66 | 193.60 / 194.38 | 257.94 / 258.00 | 13.24 / 13.26 | 11.98 / 11.97 |
| 256 @ 12000 | 9.23 / 9.14 | 5.86 / 5.85 | 223.00 / 224.27 | 347.18 / 363.79 | 11.61 / 11.64 | 8.66 / 8.64 |
| 512 @ 1000 | 4.12 / 4.14 | 3.45 / 3.46 | 168.17 / 169.69 | 175.66 / 181.29 | 43.94 / 43.89 | 40.58 / 40.67 |
| 512 @ 3250 | 3.92 / 3.94 | 3.72 / 3.69 | 179.27 / 179.20 | 203.43 / 207.22 | 18.62 / 18.41 | 19.21 / 19.19 |
| 512 @ 6500 | 5.59 / 5.58 | 4.63 / 4.60 | 193.32 / 195.45 | 257.00 / 260.21 | 13.27 / 13.24 | 11.96 / 11.98 |
| 512 @ 9000 | 6.90 / 6.75 | 5.39 / 5.36 | 211.21 / 212.55 | 295.03 / 281.43 | 12.26 / 12.06 | 10.19 / 10.22 |
| 512 @ 12000 | 9.25 / 9.42 | 5.96 / 5.93 | 227.57 / 223.93 | 349.98 / 350.27 | 11.64 / 11.65 | 8.63 / 8.65 |
| 256 B | 0.22 / 0.20 | 0.18 / 0.17 | 122.12 / 123.22 | 120.59 / 123.00 | 62.78 / 62.78 | 80.56 / 80.33 |
| 2048 B | 0.23 / 0.23 | 0.22 / 0.21 | 132.58 / 129.86 | 132.94 / 130.68 | 16.35 / 16.31 | 15.33 / 15.35 |
| 20480 B | 0.32 / 0.36 | 0.31 / 0.31 | 154.00 / 157.72 | 162.14 / 158.57 | 7.36 / 7.36 | 6.95 / 6.95 |
| 102400 B | 0.58 / 0.61 | 0.59 / 0.60 | 256.70 / 269.41 | 301.16 / 307.27 | 6.62 / 6.62 | 6.19 / 6.19 |
