# S3NS three-zone crossover

## Protocol before collection

Question: does the [single-guest](arena.md) comparison persist with an independent disk and guest per voter? Do not pool the studies. Use one fresh private VPC with no peering or external addresses, three Debian 12 `c4-standard-4` voters (zones a, b and c of `u-france-east1`), a separate identical client in a, 40 GB Hyperdisk Balanced per guest, four Go processors per process. Isolate synthetic traffic to the four guests. Compare the same dependency-adjusted upstream v3.7.3 build to x-etcd Pebble. Vary neither flags nor workloads in response to results. Measure client-to-voter TCP connect time; do not treat it as one-way latency or normalize away leader placement.

Each treatment uses a new data directory per voter. Start upstream first in odd treatment pairs and x-etcd first in even pairs. Reverse all individual cells for block two. The ordered treatments are: 256 and 512 writers at 6,500/s for five seconds each; 256 writers at 6,500/s for 60 seconds; 256 writers for five seconds with 4 ms added after each successful instrumented WAL sync; the four [fixed-work sizes](arena.md) in ascending order; an isolated native lease diagnostic; leader loss; one paused follower; loss of quorum; full process restart. Finish with a separate real kube-apiserver compatibility cell per backend, upstream first. Keep every attempted cell and setup failure. Never replace one cell or join different runs. A transport interruption requires a separate complete acquisition or an incomplete verdict. This is a local registration, not a third-party timestamp.

**Primary:** did each backend meet all 390,000 scheduled conditional writes and 600 LIST slots in each 60-second block? Reuse the 10 ms dispatch deadline, the 1,024-key audit, the 99% drain-inclusive rate floor and the no-error, stable leader/term and complete-delivery criteria. No warmup exclusions. A missed slot is neither an RPC nor free throughput. Compare nearest-rank scheduled-to-response p99 only when both backends qualify in both blocks. Report X/E ratios separately and their geometric mean. Require both unrounded ratios on the same side of one for a directional claim. The five-second cells are separate secondary contrasts. The delay changes synchronization behavior; it does not emulate a physical disk. Check all three diagnostic markers. Record voter CPU, high-water RSS, anonymous and file RSS, and attributed write bytes separately from client work. Compare costs only for matched service.

**Mechanisms:** retain ordered call samples for Range, LIST, Txn, Watch and KeepAliveOnce at each size and logical compaction duration. In otherwise idle clusters, compare the leader's applied-index delta during 32 serial lease renewals to an equal-duration idle interval. Check stable term and lease ID/TTL. An excess of 32 versus zero would support a replicated-renewal explanation, not identify all sources of latency. Resource snapshots cannot isolate allocator retention. Treat fixed-work calls within a cluster as dependent observations.

**Additional displacement control, specified before collection:** append four cells per block after the process faults, 20 KiB then 100 KiB, both backends in the same alternating order. Before the standard size workload put one extra same-size key outside the LIST prefix. The prior single-host X trace had its top two Txn durations at updates 22 and 72 (20 KiB), or 22 and 62 (100 KiB). If cumulative writes drive those maxima, predict 21 and 71, or 21 and 61. Report the two slowest one-based positions for each ordinary and shifted cell, breaking ties by earlier index. Require both predictions to repeat in both blocks at a size for strong support. Do not rank-match after inspection or fold this diagnostic into the ordinary ratios.

**Faults:** verify a pre-fault canary, then SIGKILL the elected leader, suspend one follower for at least two seconds, suspend both followers for a bounded minority write, or SIGKILL and restart all members with their old directories. Never signal unrelated processes. Reject an acknowledged minority write. After resumption allow the ambiguous write to be absent or present exactly once with the attempted value. Require the original revision, a new acknowledged write and consistent reads via every live endpoint. Record failures and times through verification, not availability estimates.

**Compatibility:** run the checksum-pinned Kubernetes v1.37.2 API server on client loopback with ephemeral PKI and the watch cache enabled. Check readiness, create, pagination, resource-version conflict, ordered watch/resume, Lease update, persistence across API server restart and deletion. Match object identities and values, not just HTTP status. No installed cluster, kubeconfig or application data. This tests selected contracts, not controller behavior, a conformance certification or scale.

Record the exact plan before dispatch. Preserve raw evidence, hashes and replay code. Distinguish workload, setup and transport failures. No exclusions for maintenance, no independent-replicate inference from two orders, no 65,000-node claim. Bound the four guests to a combined 16 vCPUs and 160 GB, under three hours. Remove the isolated network, guests, disks, transfer objects and temporary identity after acquisition.

The displacement value follows the same noncompressible generator family as the seeded keys, with independent ChaCha8 seed `[32]byte{1}` and tag 255. Only the two largest sizes get this treatment. Read active and idle Raft indexes on the same leader without other client writes. All API checks run **after** both timed blocks. Record the production revision including any correctness fixes separately from the workload change. No performance optimizations are part of acquisition.

## Results, 2026-12-14

**X met the 60-second delivery criterion twice; E met it once. There is no paired sustained latency result.** X completed 390,000 conditional writes and 600 LISTs in each order. E completed all LISTs but missed 911 scheduled writes in the first block, all in `[21, 22)` seconds. This was a dispatch miss, not 911 rejected writes. E completed 389,089 writes in that block, still above the drain-rate floor. Each audit covered 1,024 keys and no dispatched operation reported an error. Applying the full criterion changes the conclusion relative to using mean throughput alone. One episode on one allocation cannot establish a capacity ceiling or attribute the missed deadlines to a server, disk or client.

All 62 planned cells finished, including the incomplete-delivery cell. Driver start and finish were 19:56:13 and 20:07:57 UTC. No replacements, retries of cells or exclusions. The [capture](../benchmarking/data/zonal-v1/sha256) manifest SHA-256 is `f4d9b0f67dbd231683cb6250a9fa26bd781afdb4b28199b2e63746b51e30e2bf`.

### What changed from the single guest?

- **Five-second windows:** X's scheduled CAS p99 was lower in both orders at each width. With the 4 ms WAL treatment at width 256 it was higher in both orders. The reversal also holds from dispatch to response (RPC). This repeats the direction of the [earlier observation](mechanisms.md), not a measurement of a specific queue or a recommendation to weaken persistence. LIST at width 512 had opposite directions across orders.
- **Memory:** every five-second X cell had a larger sum of voter high-water marks than its E counterpart. At 60 seconds the ordering reversed. Even in the fully delivered second block, X had about 322 MiB of anonymous RSS against 162 MiB on E at the end, but only 92 MiB of file RSS against 491 MiB. This rules out a fixed ranking by total RSS in these samples. It does not show a leak, a plateau or how reclaimable those pages were.
- **Native lease:** the excess applied-index changes were 32 on X and zero on E in both orders. All four idle increments were zero. This supports an extra replicated step per serial renewal on X. It does not partition the latency between consensus, durable writes and stream overhead. These are native etcd leases, not Kubernetes Lease object updates.
- **Displacement:** at 20 KiB the two slowest X updates moved from {22,72} to {21,71} in both blocks. E showed neither pattern. At 100 KiB only the first X block met the prediction. The second showed {2,62} then {1,21}. **The registered 100 KiB criterion failed.** The extra candidate in the [exploratory rotation analysis](mechanisms.md) cannot replace a registered position. No log switch was traced on the guests.
- **Across implementations:** the 20 KiB ordinary X Txn p99 exceeded E in both blocks; at 100 KiB the comparison changed sign. Orders share guests and volumes. Leader zones differed between treatments and the driver was always in a. Version, topology and CPU allocation also differ from the previous study. No random assignment, confidence interval, population effect, long-run independence or 65,000-node inference follows.

### Recovery and Kubernetes

All 16 fault histories preserved the pre-fault canary and acknowledged a later write. In **all four quorum losses**, the minority call returned `DeadlineExceeded`. After resumption the value was present at revision 3 with version 1, between acknowledged revisions 2 and 4. A timeout was not an abort. The driver did not issue another Put on that key. Leader loss on X took as much as 3.16 seconds through verification. Four observations of a fault, split between implementations, cannot establish an availability SLO.

Both fresh three-voter stores passed all nine steps through a real v1.37.2 kube-apiserver with its watch cache enabled. This includes two watch requests from successive resource versions, rejected stale writes, a changed Lease holder, and re-reading after restarting **the API server**. It did not restart the store during that sequence, disconnect a live watch stream, run a kubelet, or exercise an installed Kubernetes cluster. The [adapter comparison](compatibility.md) separately covers direct storage behavior and a corrected counterexample. Neither constitutes full Kubernetes or etcd conformance.

## Acquisition and independent replay

The protocol was committed locally at `58031947a5fb6d13d410909b3c3de66a6160cb60`. The workload and displacement addendum were frozen at `b171e3546dca8dba1342f89950aca89d27888dad`. This establishes repository order, **not** an external time-stamped registration. The clean acquisition tree was `a82dd2f3dc6c09a47072f32c854e3e77a1c2de94`, after fixing [compaction visibility](storage-bounds.md) and [revoked-lease admission](compatibility.md). All clusters were homogeneous and started fresh. This does not test a rolling upgrade. X means that x-etcd build, E the dependency-adjusted upstream v3.7.3 build, not a release binary.

From the repository root with Python 3.11 or later:

```sh
(cd benchmarking/data/zonal-v1 && shasum -a 256 -c sha256)
python3 -B benchmarking/zonal_report.py benchmarking/data/zonal-v1
python3 -B -m unittest discover -s benchmarking -p test_zonal_report.py -v
```

The [replayer](../benchmarking/zonal_report.py) uses the frozen [scheduler and member commands](../benchmarking/arena/zones.py), checks the guest and binary manifests and walks the compressed records **in order**. It checks every scheduled slot and one-second bin, recomputes nearest ranks, checks action targets and canary revisions, and requires complete API steps for a successful cell. A failed cell cannot qualify. It does not re-execute the requests or independently reconstruct the store from every object: value, lease and watch comparisons occur in the [client](../benchmarking/arena/main.go), [load](../benchmarking/arena/grid.go), [size](../benchmarking/arena/sizes.go), [quorum](../benchmarking/arena/zonal.go) and [API](../benchmarking/arena/apiserver.py) checks. Server logs, guest identities and private keys are not inputs to replay.

For **independent acquisition**, use an authorized, disposable isolated network. No production cluster, existing etcd or kubeconfig is needed. The guest protocol uses plaintext within the fixture; it is unsafe on a shared network. Keep the port, signal and source restrictions in the scheduler. Do not copy the deployment to a routable subnet.

1. At the acquisition revision, use the [same offline build prerequisites and comparator limitations](arena.md#acquisition-and-replay). Run `benchmarking/arena/build.sh` with an unused absolute directory. In that directory include the two extra Python files `zones.py` and `apiserver.py` from `benchmarking/arena/` and the [linux/amd64 kube-apiserver](https://dl.k8s.io/release/v1.37.2/bin/linux/amd64/kube-apiserver) with [published SHA-256](https://dl.k8s.io/release/v1.37.2/bin/linux/amd64/kube-apiserver.sha256) `b87e5a91107cf994bfa38c6c1b28eb39f01fc040734ec9942c22738bc8b8f34b`. Recompute the nine file hashes in `binaries.sha256`. Verify all nine on each guest. Rebuilding the delayed comparator can change its digest as described for the earlier study.
2. Use Debian 12 (`debian-12--tpc-20261208-2346`), gVNIC, 3,240 provisioned IOPS and 200 MiB/s per boot volume. These are configuration values, not achieved rates. Voters use `10.219.97.2` through `.4` in zones a, b and c respectively. Permit TCP 2380 between voters and TCP 2379 and 9444 only from `.5` to voters. `.5` is the driver in zone a. Verify no external addresses, peering or other members. Bound guest lifetime independently of the experiment. Only the driver starts kube-apiserver; use the guest's `/usr/bin/openssl` and temporary, non-exported client and server certificates.
3. From the directory of verified files, use an unprivileged user with a writable private `TMPDIR` on the boot disk. Launch `python3 -B -u zones.py "$ip" "$out"` once per guest, voters then driver within the 900 s accept window. Set `GOMAXPROCS=4`; use an unused output path and a regular log file per process. Keep exit codes. The driver's one control connection per member accepts only the fixed schedule. Each process restart reuses the cell's data directory. Each new cell discards it.
4. Save the driver's `plan.json`, `environment.json` and `results.jsonl` (compress the last with `gzip -n`), ordered guest exit codes, hashes, `build-info.txt` and the identifier-free platform description in a **new** capture. Preserve private diagnostics and incomplete attempts separately. Verify uploads before destroying the guests, volumes and transfer infrastructure. Neither a changed assignment nor an incomplete plan is a replication.

### Reading the endpoints

`Drain` is elapsed time from the first scheduled slot through the last completion, at least the nominal window. A miss means dispatch exceeded the deadline, not that an RPC failed. LIST is a separate 10/s stream. Leader labels are zones, not member IDs. TCP observations are one connect per reachable voter per cell from zone a. They are neither sustained link measurements nor adjustments for leader locality.

Member samples bracket the entire workload subprocess, including initialization, audit and seed traffic. Each guest calls `sync` before sampling. The load clock excludes these calls. CPU is summed process user plus system ticks divided by ticks per second. Written bytes are summed `/proc/PID/io` deltas, not physical write amplification. HWM sums lifetime high-water marks which need not coincide. Anonymous and file RSS are end samples, not peaks. Resource totals for unequal delivery describe the attempted load; they do not establish equal-service efficiency.

Txn top two are one-based indexes in descending time order. The Watch clock starts at the same instant as Txn, not when the transaction returns. Each size cell includes one logical Compact. Lease p99 has only 32 samples and therefore equals the maximum. The isolated renewal diagnostic reports applied-index increments during 32 calls and a subsequent nominally equal idle wait. It does not isolate a disk cost.

Fault time runs from issuing the control to verification, including client startup, leader observation, reads and a new confirmed write. For the slow follower, verification uses the two live members before resumption; `Pause` can exceed `Verify`. After healing, a new check reads through all endpoints except the killed leader in the leader-loss case. The minority attempt is never replayed by the driver. Its revision is zero for absence or positive for one observed version. These finite observations exclude neither other interleavings nor later failures. No disk or zone was destroyed as a fault injection.

## Reconstructed observations

<!-- replay:start -->
| Incomplete delivery | Stream | Second (zero-based) | Missed |
|---|---:|---:|---:|
| sustain 256 B1 E | CAS | 21 | 911 |

| Scheduled | Leader | CAS ok | Miss | LIST ok | Miss | Drain µs | Qualifies |
|---|---:|---:|---:|---:|---:|---:|---:|
| pressure 256 B1 E | b | 32500 | 0 | 50 | 0 | 5002698 | yes |
| pressure 256 B1 X | a | 32500 | 0 | 50 | 0 | 5001436 | yes |
| pressure 512 B1 X | c | 32500 | 0 | 50 | 0 | 5004049 | yes |
| pressure 512 B1 E | b | 32500 | 0 | 50 | 0 | 5003040 | yes |
| sustain 256 B1 E | c | 389089 | 911 | 600 | 0 | 60003170 | no |
| sustain 256 B1 X | b | 390000 | 0 | 600 | 0 | 60002917 | yes |
| delay 256 B1 X | b | 32500 | 0 | 50 | 0 | 5018359 | yes |
| delay 256 B1 E | c | 32500 | 0 | 50 | 0 | 5012423 | yes |
| delay 256 B2 E | a | 32500 | 0 | 50 | 0 | 5014591 | yes |
| delay 256 B2 X | a | 32500 | 0 | 50 | 0 | 5016365 | yes |
| sustain 256 B2 X | a | 390000 | 0 | 600 | 0 | 60002445 | yes |
| sustain 256 B2 E | b | 390000 | 0 | 600 | 0 | 60002791 | yes |
| pressure 512 B2 E | a | 32500 | 0 | 50 | 0 | 5002563 | yes |
| pressure 512 B2 X | a | 32500 | 0 | 50 | 0 | 5001196 | yes |
| pressure 256 B2 X | b | 32500 | 0 | 50 | 0 | 5002207 | yes |
| pressure 256 B2 E | b | 32500 | 0 | 50 | 0 | 5002701 | yes |

| p99 µs | E B1 / B2 | X B1 / B2 | X/E B1 | B2 | Geo. | X |
|---|---:|---:|---:|---:|---:|---:|
| sustain 256 arrival | — | — | — | — | — | withheld |
| sustain 256 rpc | — | — | — | — | — | withheld |
| sustain 256 list | — | — | — | — | — | withheld |
| pressure 256 arrival | 13531 / 5225 | 10160 / 4241 | 0.751 | 0.812 | 0.781 | lower |
| pressure 256 rpc | 13415 / 5143 | 9736 / 3810 | 0.726 | 0.741 | 0.733 | lower |
| pressure 256 list | 9431 / 10405 | 6533 / 9261 | 0.693 | 0.890 | 0.785 | lower |
| pressure 512 arrival | 5386 / 5458 | 4332 / 3545 | 0.804 | 0.650 | 0.723 | lower |
| pressure 512 rpc | 5258 / 5049 | 3845 / 3091 | 0.731 | 0.612 | 0.669 | lower |
| pressure 512 list | 10368 / 5608 | 9770 / 6352 | 0.942 | 1.133 | 1.033 | mixed/tied |
| delay 256 arrival | 23538 / 23130 | 30227 / 28337 | 1.284 | 1.225 | 1.254 | higher |
| delay 256 rpc | 23309 / 22825 | 29726 / 27902 | 1.275 | 1.222 | 1.249 | higher |
| delay 256 list | 21608 / 23334 | 25596 / 23567 | 1.185 | 1.010 | 1.094 | higher |

| Scheduled | CPU s | Written MiB | HWM MiB | Anon MiB | File MiB |
|---|---:|---:|---:|---:|---:|
| pressure 256 B1 E | 6.70 | 167.5 | 190.8 | 107.9 | 82.3 |
| pressure 256 B1 X | 5.85 | 139.8 | 261.4 | 170.9 | 90.5 |
| pressure 512 B1 X | 5.91 | 142.4 | 261.5 | 169.3 | 92.2 |
| pressure 512 B1 E | 7.01 | 181.3 | 190.4 | 110.1 | 80.3 |
| sustain 256 B1 E | 81.83 | 2053.4 | 658.1 | 161.2 | 496.9 |
| sustain 256 B1 X | 72.83 | 1842.0 | 468.6 | 322.1 | 93.5 |
| delay 256 B1 X | 2.55 | 51.2 | 257.7 | 165.3 | 92.4 |
| delay 256 B1 E | 4.80 | 94.0 | 195.7 | 109.3 | 86.4 |
| delay 256 B2 E | 4.79 | 93.9 | 195.3 | 108.4 | 86.9 |
| delay 256 B2 X | 2.43 | 51.2 | 252.5 | 160.1 | 92.3 |
| sustain 256 B2 X | 74.71 | 1895.9 | 467.3 | 321.7 | 91.8 |
| sustain 256 B2 E | 82.35 | 2111.6 | 652.8 | 161.9 | 490.9 |
| pressure 512 B2 E | 6.69 | 172.0 | 196.1 | 113.3 | 82.8 |
| pressure 512 B2 X | 6.36 | 154.1 | 261.8 | 171.5 | 90.3 |
| pressure 256 B2 X | 6.07 | 148.6 | 263.0 | 170.8 | 92.2 |
| pressure 256 B2 E | 6.97 | 181.0 | 199.5 | 111.8 | 87.7 |

| TCP zone | n | p50 µs | p99 µs |
|---|---:|---:|---:|
| a | 62 | 585 | 819 |
| b | 62 | 1127 | 1473 |
| c | 62 | 1363 | 1516 |

| Fixed work µs | Leader | Range99 | LIST99 | Txn99 | Watch99 | Renew99 | Compact | Txn top 2 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| sizes 256 B1 E | b | 2041 | 1856 | 4082 | 4080 | 809 | 2807 | 69 / 21 |
| sizes 256 B1 X | a | 1334 | 1256 | 2287 | 2283 | 3404 | 1216 | 18 / 62 |
| sizes 2048 B1 X | a | 1256 | 1242 | 2806 | 2822 | 3009 | 1332 | 99 / 119 |
| sizes 2048 B1 E | b | 1915 | 2744 | 3510 | 3508 | 834 | 2798 | 50 / 89 |
| sizes 20480 B1 E | b | 2740 | 3864 | 4669 | 4674 | 874 | 2741 | 124 / 25 |
| sizes 20480 B1 X | b | 2067 | 3959 | 6445 | 6484 | 3771 | 1848 | 72 / 22 |
| sizes 102400 B1 X | b | 2849 | 5417 | 8749 | 8989 | 6777 | 1745 | 22 / 62 |
| sizes 102400 B1 E | a | 1869 | 4526 | 8044 | 8117 | 217 | 2227 | 67 / 36 |
| shift 20480 B1 X | a | 1473 | 1650 | 5613 | 5629 | 2884 | 1258 | 71 / 21 |
| shift 20480 B1 E | a | 1934 | 2121 | 5880 | 5889 | 183 | 2363 | 47 / 89 |
| shift 102400 B1 E | c | 4131 | 9190 | 9180 | 9411 | 1072 | 3187 | 126 / 22 |
| shift 102400 B1 X | a | 2160 | 3442 | 9008 | 9130 | 5347 | 1276 | 61 / 21 |
| shift 102400 B2 X | a | 1796 | 2933 | 8814 | 9073 | 5452 | 1292 | 21 / 1 |
| shift 102400 B2 E | a | 2027 | 3352 | 7562 | 7610 | 228 | 2129 | 102 / 70 |
| shift 20480 B2 E | c | 3149 | 6822 | 5899 | 5915 | 1078 | 3292 | 59 / 89 |
| shift 20480 B2 X | c | 2532 | 4753 | 6840 | 6855 | 4312 | 2194 | 21 / 71 |
| sizes 102400 B2 E | a | 1877 | 3547 | 9010 | 9072 | 6364 | 3053 | 32 / 64 |
| sizes 102400 B2 X | b | 2157 | 5316 | 8286 | 8356 | 5729 | 1870 | 62 / 2 |
| sizes 20480 B2 X | b | 1902 | 3517 | 6538 | 6549 | 3476 | 1888 | 72 / 22 |
| sizes 20480 B2 E | c | 3097 | 6729 | 6190 | 6189 | 4527 | 3743 | 66 / 36 |
| sizes 2048 B2 E | a | 1662 | 1457 | 3473 | 3470 | 234 | 2426 | 78 / 26 |
| sizes 2048 B2 X | b | 2023 | 2272 | 3386 | 3384 | 3663 | 1863 | 99 / 58 |
| sizes 256 B2 X | b | 2034 | 1652 | 2954 | 2965 | 3830 | 2035 | 62 / 7 |
| sizes 256 B2 E | b | 1839 | 1830 | 3022 | 3014 | 2518 | 2730 | 69 / 5 |

| Renewal | Leader | Active µs | p50 µs | Active Δ | Idle Δ | Excess |
|---|---:|---:|---:|---:|---:|---:|
| renew B1 E | a | 16633 | 501 | 0 | 0 | 0 |
| renew B1 X | a | 95321 | 2869 | 32 | 0 | 32 |
| renew B2 X | a | 95474 | 2970 | 32 | 0 | 32 |
| renew B2 E | b | 33774 | 1053 | 0 | 0 | 0 |

| Fault | Leader | Verify µs | Pause µs | Pre RV | Post RV | Minority | Uncertain RV |
|---|---:|---:|---:|---:|---:|---:|---:|
| leader B1 X | b | 1450014 | — | 2 | 3 | — | — |
| leader B1 E | c | 1242451 | — | 2 | 3 | — | — |
| slow B1 E | a | 23189 | 2000069 | 2 | 3 | — | — |
| slow B1 X | a | 21952 | 2000076 | 2 | 3 | — | — |
| quorum B1 X | a | 782850 | — | 2 | 4 | DeadlineExceeded | 3 |
| quorum B1 E | c | 785340 | — | 2 | 4 | DeadlineExceeded | 3 |
| restart B1 E | a | 1135693 | — | 2 | 3 | — | — |
| restart B1 X | a | 1436713 | — | 2 | 3 | — | — |
| restart B2 X | b | 1135220 | — | 2 | 3 | — | — |
| restart B2 E | a | 1137871 | — | 2 | 3 | — | — |
| quorum B2 E | c | 787720 | — | 2 | 4 | DeadlineExceeded | 3 |
| quorum B2 X | c | 785199 | — | 2 | 4 | DeadlineExceeded | 3 |
| slow B2 X | a | 22044 | 2000069 | 2 | 3 | — | — |
| slow B2 E | a | 20855 | 2000080 | 2 | 3 | — | — |
| leader B2 E | c | 1442608 | — | 2 | 3 | — | — |
| leader B2 X | b | 3158469 | — | 2 | 3 | — | — |

| API | Version | Completed steps | Result |
|---|---:|---:|---:|
| E | v1.37.2 | ready, create, page, conflict, watch, resume, lease, restart, delete | pass |
| X | v1.37.2 | ready, create, page, conflict, watch, resume, lease, restart, delete | pass |
<!-- replay:end -->

An OpenAI coding assistant designed the acquisition, ran the experiment and drafted this analysis. Human review and independent reproduction remain outstanding.
