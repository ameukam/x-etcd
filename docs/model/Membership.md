# When may a controller retire a voter?

A controller has two pending intents: promote learner 4, then retire voter 3. Suppose the first reply never arrives. A timeout does not say whether promotion took effect. [Membership.tla](Membership.tla) checks one policy: **keep the second intent fenced until the first is confirmed**, even across a controller restart. It also checks what must make progress for that fence to clear. This is a bounded policy experiment, not evidence that a production controller implements it.

## What the model represents

[Cluster RPCs](../../server/cluster_maint.go) use `ConfChangeAddNode` for promotion and `ConfChangeRemoveNode` for removal. [The Raft adapter](../../server/raft.go) proposes a legacy `raftpb.ConfChange` with one node and an invocation token in `Context`. For a successful committed change, `applyCommittedEntries` calls `ApplyConfChange`, applies the membership command with the applied marker, then routes a result to the matching waiter, if present. A canceled RPC can leave no waiter.

The [pinned library](../../go.mod) is [Raft v3.7.0](https://github.com/etcd-io/raft/blob/v3.7.0/doc.go). A simple change commits under the **previous** membership and takes effect at apply. [`Changer.Simple`](https://github.com/etcd-io/raft/blob/v3.7.0/confchange/confchange.go) rejects a voter-set difference larger than one. [Leader admission](https://github.com/etcd-io/raft/blob/v3.7.0/raft.go) can turn a conflicting proposal into an empty normal entry when a change is pending. Proposal submission is not confirmation. The model serializes *before* admission; it does not depend on that rejection path, assume concurrent RPCs queue successfully or model joint consensus.

| Intent ID | Action | Voters that decide | Required distinct voters | Voters after apply |
|---|---|---|---:|---|
| 1 | Promote 4 | 1, 2, 3 | 2 | 1, 2, 3, 4 |
| 2 | Remove 3 | 1, 2, 3, 4 | 3 | 1, 2, 4 |

- Both intents exist initially. Only one dispatcher acts. `Submit` abstracts admission of a single immutable proposal, not just an RPC send. The dispatcher has a durable plan cursor `sent` and externally confirmed prefix `visible`. Neither mechanism is supplied by the RPC interface. No other writer, overwrite, rejected proposal, ID reuse or repeated submission is modeled.
- Voter 1 remains leader; learner 4 starts caught up. `Replicate` records distinct durable prefix acknowledgements, including possible learner replies. `Commit` counts only current voters. `Partition` can suppress new round trips with any nonempty subset of 2, 3 and 4 once; a broken return path suffices. Previous evidence survives, but `Submit` clears it for the next entry. This is not a packet model, a leader election or a check of physical sync.
- `Apply` changes the electorate. `Store` publishes membership with its marker as one successful batch. `Reply` exposes a result; `Lose` drops it after storage, at most once per intent. The reported voter set is a projection of membership, not a byte-level RPC response. The integer ID denotes a unique intent and its log position in this plan, **not** a persisted RPC token in x-etcd.
- `Crash` can stop the controller once, orphaning a pending waiter. The server may continue while it is down. `Restart` restores the controller, not the waiter. `Probe` requires a fresh reachable majority of the applied electorate and matching stored progress. Its success means the controller established the intended effect, not that the lost RPC returned. This authoritative observation is an **assumption**: `MemberList` reads local metadata without such a barrier. The model neither implements that probe nor treats a stale list as proof.

## STPA: control, feedback and loss scenarios

The operator gives the dispatcher a replacement plan. The dispatcher controls admission to Raft; the leader receives replication evidence and issues committed changes to the applier. The applier controls the membership/marker batch and waiter notification. The dispatcher sees a reply or has to reconcile. The process models can disagree: submitted, committed, installed, stored and confirmed are different facts.

Losses are **L1** conflicting decisions or lost data, **L2** an operator acting on a false success, and **L3** indefinite loss of service or maintenance progress. Hazard **H1** is an unsupported decision or disjoint successive majorities (L1); **H2** an unresolved change overtaken by another (L1, L2); **H3** a result ahead of or inconsistent with durable state (L1, L2); **H4** no way to resolve an intent (L3). The constraints below are enforced by the named model actions or checked predicates. Environmental conditions are separate from controller obligations.

| Loop and unsafe action category | Causal scenario and hazard | Constraint and check | Negative control |
|---|---|---|---|
| Consensus: not provided | A cut blocks two of four voters. Removal never gets a deciding majority (H4). | SC1: hold rather than shrink the denominator. Require healing for `Completes`; `Quorate` still applies without it. | `MembershipIsolated` |
| Consensus: provided when unsafe | Learner 4 acknowledges promotion alongside 1. Counting both as voters would commit with only one old voter (H1). | SC2: `Commit` must use distinct voters in the pre-change set; `Quorate` checks the certificate against the plan. | `MembershipMinority` |
| Consensus: wrong order or timing | A dispatcher combines promotion and removal. Old majority {1,3} and final majority {2,4} can be disjoint (H1). | SC3: apply one change at a time. `Consistent` checks the voter delta and plan. `Overlap` tests whether any old majority's complement can win in the next electorate. | `MembershipSkip` |
| Consensus: stopped too soon | A restart clears the admission fence while the first request can still commit (H2). | SC4: retain the cursor and require confirmation before another `Submit`. `Serialized` bounds outstanding work and orders the server prefixes. | `MembershipForget` |
| Storage and feedback: not provided | A stored removal loses its reply. The dispatcher never asks for authoritative evidence (H4). | SC5: keep recovery enabled after restart or loss. `Probe` must resolve the pending intent under the progress assumptions below. | `MembershipAbandon` |
| Storage and feedback: provided when unsafe | An applied marker is advanced without the corresponding effect (H3). | SC6: pair data with marker. `Store` assumes atomicity; `Consistent` checks the stored plan. The separate [recovery model](README.md) tests `Atomic` on an MVCC checkpoint. | `SplitMarker` (recovery only) |
| Storage and feedback: wrong order or timing | A waiter receives success after `Apply` but before membership is stored (H3). | SC7: `Reply` must follow `Store`. `Visible` checks the exposed intent ID against stored progress and the actual reported voters against its expected result. | `MembershipEarly` |
| Storage and feedback: stopped too soon | Retention ends before a checkpoint covers a log prefix needed after restart (H3). | SC8: do not reclaim uncovered entries. `Durable` checks `Trim` against the checkpoint in the separate recovery model. | `EarlyTrim` (recovery only) |

For implementation comparisons, see [evidence rows](../research.md) C4 (membership replication), C3 (replay and request identity), I1/I4 (persistence cuts) and C6/C7 (recovery and snapshots). None verifies a durable dispatcher or the assumed probe. The recovery controls above are cross-references, not part of this membership run.

[The admission test](../../server/raft_membership_fence_test.go) uses four real `RawNode` instances and memory storage. It proposes promotion and removal without waiting between them. The learner alone cannot help the leader commit promotion. When communication resumes, only promotion takes effect. An explicit new removal proposal stalls on two of four votes and completes with three. This tests the library's overlapping-proposal behavior separately from the serialized controller policy. It does not assert a failed RPC is automatically retried.

## Checks and boundaries

`Safety` imposes no fairness. In particular a partition, stopped controller or ambiguous response can persist indefinitely. `Progress` adds weak fairness of `Work`, `Heal` and `Probe("lost")`: a continuously enabled action cannot be deferred forever. `Work` groups local steps, including restart and the orphaned-waiter probe. The two requests and single disturbances bound all non-idle work, so there is no infinite competing sequence within that group. This argument would not extend to an unbounded retry loop. `Completes` requires eventually permanent confirmation of both intents with target voters installed and stored. It gives no deadline.

`NoHeal` drops only healing fairness. `NoProbe` drops only lost-reply reconciliation fairness. Neither changes the transition graph. The reference checks keep TLC's deadlock detection on; explicit idle is permitted only at `Done`. Temporal stuttering can still expose a missing fairness assumption. The four safety controls instead change one policy decision apiece. A passing run requires both references to finish with empty queues, each safety mutation to violate its selected invariant (exit 12), and each weakened progress specification to violate `Completes` (exit 13). A tool failure or unrelated trace is not a control.

## Local TLC evidence

TLC 2.19 (revision `5a47802`, tools v1.7.4), Adoptium 21.0.13.1, one worker, seed 1, fingerprint polynomial 0. No symmetry reduction or state constraint. Both references checked `Serialized`, `Quorate`, `Overlap`, `Consistent` and `Visible`. Counts include the initial state, are subject to fingerprint collisions and do not measure time or probability of failure.

| Configuration | Generated | Distinct | Depth | Left on queue | Exit | Result |
|---|---:|---:|---:|---:|---:|---|
| MembershipSafety | 10805 | 3285 | 21 | 0 | 0 | No invariant violation |
| MembershipProgress | 10805 | 3285 | 21 | 0 | 0 | No invariant or `Completes` violation |

| Control | Exit | Observed witness |
|---|---:|---|
| MembershipSkip | 12 | First `Apply` jumps directly to the target. `Overlap` fails at state 6. |
| MembershipMinority | 12 | `Commit` accepts {1,4} for promotion. `Quorate` fails at state 5. |
| MembershipForget | 12 | `Submit`, `Crash`, `Restart`, `Submit` leave two unconfirmed intents. `Serialized` fails at state 5. |
| MembershipEarly | 12 | `Apply`, `Reply` expose intent 1 before `Store`. `Visible` fails at state 7. |
| MembershipIsolated | 13 | A crash and probe resolve promotion. The cut {2,4} leaves only {1,3} for removal. State 14 repeats without healing. |
| MembershipAbandon | 13 | After healing, removal is stored with voters {1,2,4}. `Lose` leaves only promotion confirmed. State 20 repeats without a probe. |

The [local gate](../../CONTRIBUTING.md) checks configurations, exits, reference graph counts and ordered action subsequences in the control traces via [the model runner](../../hack/recovery.py). For a membership-only replay, use its pinned `TLA_JAR` and `java` on `PATH` from the repository root. Inspect the printed directory even on failure. Keep the logs private.

```sh
python3 -B - <<'PY'
import hashlib, os, sys, tempfile
from pathlib import Path
sys.path.insert(0, 'hack')
import recovery
jar = Path(os.environ['TLA_JAR']).resolve()
if hashlib.sha256(jar.read_bytes()).hexdigest() != recovery.JAR_SHA256:
    raise SystemExit('wrong TLC jar')
recovery.check_profiles()
out = Path(tempfile.mkdtemp(prefix='membership.'))
print(out)
with tempfile.TemporaryDirectory() as work:
    for name, profile in recovery.PROFILES.items():
        if profile[0] == 'Membership':
            print(name, recovery.run_model(jar, out, work, name))
PY
```

Compare the exits and traces with the tables, not only the number of visited states. This projection does not cover simultaneous independent dispatchers, server crashes, re-election, arbitrary membership orders, partial storage failures, request retries by other clients or snapshot installation. Quorum intersection alone does not establish log safety. There is no refinement proof, linearizability result or production availability claim here.
