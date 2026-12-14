# What can one recovering member safely report?

[Recovery.tla](Recovery.tla) separates a durable log entry, knowledge that it committed, the published MVCC state, the durable checkpoint and the client that may receive its result. These are five different facts. Neither an entry alone nor an applied index detached from its data is a sufficient recovery witness.

## State and transitions

This is a finite projection, not a Raft specification. Assume a correct quorum assigns one immutable order. The three entries are `Put(10)`, `CAS(mod=1,20)` and `CAS(mod=1,30)` on one initially absent key. The third compare must fail. `Oracle` specifies the entire legal sequence independently of `Apply`: `(through,revision,value)` is `(0,0,0)`, `(1,1,10)`, `(2,2,20)`, `(3,2,20)`. There is no other writer. A failed compare consumes a log index but not a revision.

- `Init` starts with all prefix lengths zero, no pending waiter and no observations. `Issue` admits one caller at a time; the next caller may enter before replay finishes after a crash. `SyncLog` extends the local durable prefix. `Commit` imports a quorum decision after local persistence in this projection. An uncommitted proposal survives at a peer and eventually commits. Replacement, reordering and permanent loss of uncommitted proposals are outside this model.
- `Stage` requires an available next entry within the known committed prefix. `Publish` changes marker and data atomically, before `Reply` can resolve a matching invocation. Replay uses the same transition. `SyncBatch` checkpoints the published triple. `Trim` discards only covered entries. `SaveCommit` can lag the quorum. These actions can interleave with each other and the crash.
- `Crash` may occur once at any boundary; it loses volatile work and waiters, restores the durable triple and knows only the greater of its saved commit and checkpoint. `Witness` can restore knowledge from a quorum. It does not create missing entries. `Read` samples one arbitrary point after catch-up. Waiting until the committed index is visible is an assumption, not a verification of ReadIndex or election safety.
- `Done` means the finite workload has been applied and there is no waiter or work in progress. `Held` means the member lacks commit knowledge. The only explicit idle transitions are at these boundaries. TLC checks deadlock with its default setting. Under weak fairness of `Work`, finitely many local steps and at most one crash prevent a continuously enabled witness from starving. Under weak fairness of `Local` alone, the member may wait indefinitely. No retry deadlines or time bounds follow.

## Bounded results

Run the [local gate](../../CONTRIBUTING.md) to reproduce from this tree. TLC 1.7.4, OpenJDK 21, one worker, seed 1, fingerprint polynomial 0, no state constraint or symmetry reduction. Both searches exhausted their queues. Counts include the initial state. These are bounded checks subject to TLC's fingerprinting, not inductive proofs.

| Configuration | Generated | Distinct | Depth | Temporal result |
|---|---:|---:|---:|---|
| Recovery | 12007 | 3852 | 31 | Eventually always `Done` with progress of `Work` |
| Held | 12007 | 3852 | 31 | Eventually always `Done` or `Held` with only local progress |

Both check `Durable`, `Atomic`, `Ordered`, `Correlated` and `Visible`. The state graphs are identical because fairness changes which infinite behaviors are acceptable, not which states are reachable. The gate checks configurations, exit codes, named invariant failures, trace presence and reference graph counts. It retains `model.tsv`, nine recovery logs and six [election logs](Election.md) per tree. A negative control must violate the intended property, not merely exit unsuccessfully.

| Fault configuration | Counterexample from TLC | Go evidence or gap in [the matrix](../research.md) |
|---|---|---|
| EarlyCommit | `Issue → Commit` before local sync violates `Durable`. | I1 and I3 are partial. Quorum acknowledgement ordering remains to be instrumented. |
| EarlyTrim | `Publish → Trim` before the checkpoint violates `Durable`. | I4 and I6 exercise replay and prefix collection, not every cut. |
| SplitMarker | `SyncBatch` advances the marker without its value, violating `Atomic`. | I4 observes both before and after the cut. |
| Reuse | `Issue → SyncLog → Crash → Commit → Issue → Stage → Publish → Reply` returns entry 1 to caller 2, violating `Correlated`. | C3 replays a prior invocation while a new Put waits. |
| BlindCAS | The second comparison with revision 1 also succeeds, violating `Ordered` at the third publication. | C1 checks outcomes against the sequential state. |
| StaleValue | A read returns 10 at revision 2 instead of 20, violating `Visible`. | C1 distinguishes stale values from fresh headers. |
| MissingWitness | The member checkpoints through 2, commits 3, crashes before persisting that commit and stutters. `Converges` fails under local fairness alone. | I2 and I4 distinguish missing commit knowledge from a missing suffix. Do not infer standalone progress from a complete WAL. |

[Trace replay](Replay.md) adds one reference and two controls. It checks a follower Put at nine cuts and a separate election schedule against the corresponding abstract actions. These finite projections are not a proof of implementation refinement. This model assumes injective identities, correct peers, truthful sync, atomic publication and a fixed ordered prefix. The implementation uses random tokens, concrete encodings, multi-command batches and asynchronous I/O. Snapshot replacement, Byzantine faults, hardware write caches, multi-key transactions, repeated crashes and arbitrary client retries require other evidence. This artifact does not prove linearizability or end-to-end durability.
