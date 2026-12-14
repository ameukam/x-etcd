# What does an election observation establish?

A timeout without an observed leader is not a permanent failure to elect. A leader ID at one member is not agreement at both survivors. [Election.tla](Election.tla) tests those distinctions separately from the live lease experiment. It cannot identify the phase or cause of a historical timeout.

## Experiment declared before replay

Run each of the six configurations once on the same module. Require both reference searches to exhaust their queues without error, including deadlock checks. Require the exact invariant (exit 12) or the only selected temporal property (exit 13) and a trace for each control. Reject any other result. Keep failed attempts. There is no sampling of election frequencies or service times.

| Configuration | Expected outcome | Question |
|---|---|---|
| ElectionSafety | 0: `OneVote`, `ElectionSafe`, `TermMonotone` | Can a voter back two contenders, two contenders win the same term, or a local term decrease? |
| ElectionProgress | 0: `OneVote`, `ElectionSafe`, `Converges` | Does a surviving majority eventually agree under the delivery assumption below? |
| ElectionLostVote | 12: `ElectionSafe` | Can clearing just a restarted member's vote produce two winners in one term? |
| ElectionSplit | 13: `Converges` | Can repeated split votes defeat progress with only weak fairness of work? |
| ElectionDeadline | 12: `ByDeadline` | Can even the fair system spend more than 50 nominal ticks without a winner? |
| ElectionStatus | 12: `SingleReport` | Can a nonzero report precede agreement? |

## Mapping and limits

The three-member [lease probe](../../server/server_test.go) uses the [server defaults](../../server/raft.go): a 100 ms ticker, heartbeat every tick and `ElectionTick = max(floor(1000 ms / 100 ms), 3) = 10`. `PreVote` and `CheckQuorum` are enabled. The [pinned Raft dependency](../../go.mod) (v3.7.0, `raft.go`, `resetRandomizedElectionTimeout`) draws a timeout in 10–19 ticks. The five-second observation budget corresponds to 50 nominal ticks, not a guarantee of 50 calls to `Tick` or 50 chances to elect. Client polling and RPC deadlines do not drive this model.

**Voting safety.** Three fixed voters have equally eligible logs. Members 1 and 2 can campaign. `Campaign` advances a local term and casts a self-vote. `Grant` can supersede an older campaign but cannot change a vote in the same term. A ballot stands for a reply made available after persisting term and vote, as required by the server's `persistReady` and send ordering. `Elect` needs both a self-vote and a distinct peer's reply in that term. It does not test whether another candidate already won. Histories of ballots and winners survive loss of a member's volatile state. Majority intersection makes the common voter decisive.

`Safety` explores two terms above a common baseline, allowing a new campaign without modeling the preceding delay, pre-vote or loss of leader contact. One arbitrary voter can crash once, drop its campaign and local report, and restart. The reference keeps term and vote. `LostVote` forgets only the vote, not replies already sent. No fairness is required. Explicit idle is allowed at the two-term cutoff with nobody down. This projection does not constrain leader duration or prove the implementation's persistence ordering.

**Progress.** Member 3 stays unavailable. The two survivors start aligned without a leader or active lease. Neither crashes. They can time out together at either endpoint of the timeout range. Each `PreVote` obtains the other's preliminary approval before any real campaign; both approvals may arrive first. A real vote request may reach the peer before it campaigns, or both may vote for themselves. After a split, `Retry` represents a fresh round with no messages in flight. Both have advanced equally, so it renames the new base term to zero and discards the old round's history. `TermMonotone` is checked only on the separate absolute-term graph. The elapsed counter survives retries, saturating at 51 (meaning **more than** 50). Other steps cost zero ticks. This restricts schedules, not probabilities.

`WeakProgress` requires a work step if work stays enabled. This rules out simply idling before agreement, not repeated collisions. `Progress` also requires strong fairness of `Deliver`: if there are infinitely many opportunities to grant an actual vote, they cannot all lose to a competing self-vote. This is a scheduling assumption, not a property of randomized timers or reliable links. After a grant, the other member cannot campaign in that round. `Elect` records a local leader, then `Announce` propagates it. No subsequent disruption is allowed. `Converges` requires eventually permanent matching reports in the winning term. Only agreement permits explicit idle. A finite run of splits can still precede success; no fixed deadline follows from fairness.

There is no implementation refinement proof. In particular the model omits log freshness differences, asymmetric links, delayed old messages, quorum checks on an incumbent, member changes, storage faults other than the one mutation, and client operations. It tests neither ReadIndex nor successful lease replication. Matching reports are not a linearizability certificate. A counterexample to a stronger claim here is not a diagnosis of a Go execution.

## Local results

One local replay with the [pinned tools v1.7.4 jar](../../CONTRIBUTING.md) (TLC 2.19, revision `5a47802`) and Temurin 21.0.13.1+2 produced the following results. No symmetry reduction or state constraint was applied. Counts include the initial state and are subject to TLC fingerprint collisions. Depth is TLC's search depth, not elapsed ticks. The temporal failure reports depth in `Progress(32)` before the final cycle check. The three invariant failures stop early; their counts describe only the search up to the violation.

| Configuration | Generated | Distinct | Depth | Left on queue | Exit | Result |
|---|---:|---:|---:|---:|---:|---|
| ElectionSafety | 4653 | 1977 | 11 | 0 | 0 | `OneVote`, `ElectionSafe`, `TermMonotone` held |
| ElectionProgress | 351 | 265 | 32 | 0 | 0 | `OneVote`, `ElectionSafe`, `Converges` held |
| ElectionLostVote | 3792 | 1911 | 9 | 655 | 12 | `ElectionSafe` violated |
| ElectionSplit | 351 | 265 | 32 | 0 | 13 | `Converges` violated |
| ElectionDeadline | 140 | 114 | 14 | 10 | 12 | `ByDeadline` violated |
| ElectionStatus | 24 | 22 | 6 | 7 | 12 | `SingleReport` violated |

- **Lost vote:** voter 3 grants member 1 a vote in term 1, crashes, and restarts without that vote. Member 1 wins using the earlier reply. Member 2 campaigns in term 1, obtains another vote from 3, and also wins. Both majorities count a distinct peer.
- **Repeated split:** after two split rounds, states 14–19 loop. Both pre-votes succeed, both candidates vote for themselves and `Retry` leads to another timeout. No grant stays enabled continuously. The same reachable graph passes with strong fairness of delivery; the allowed infinite paths differ.
- **Deadline:** two split rounds consume 19 ticks apiece. A third 19-tick timeout crosses the budget (57 nominal ticks, stored as 51) before anyone wins. An invariant violation gives a finite prefix. It admits a fair continuation: one pre-vote, a campaign, a timely grant, election and announcement, then agreement forever. This example does not need stalled clocks or a missing quorum.
- **Status:** member 1 wins with votes from 1 and 2, but before announcement their local leader IDs are 1 and 0. This refutes agreement from one report, not the existence of the winner. Even matching observations collected by sequential RPCs need not describe the same instant.

## Replay

From the repository root with the local Java runtime and jar installed under the Git directory, run the following in a fresh shell. The checksum check rejects a different jar before executing Java. Keep the private logs and compare the exits, predicates, traces and counts with the table. No Go server is needed.

```sh
set -eu
research="$(git rev-parse --absolute-git-dir)/research"
jar="$research/tla2tools.jar"
printf '%s  %s\n' 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88 "$jar" | shasum -a 256 -c -
cd docs/model
work=$(mktemp -d "${TMPDIR:-/tmp}/election.XXXXXXXX")
echo "$work"
for profile in ElectionSafety ElectionProgress ElectionLostVote ElectionSplit ElectionDeadline ElectionStatus; do
  code=0
  "$research/java/bin/java" -XX:+UseParallelGC -Xmx512m -cp "$jar" tlc2.TLC \
    -workers 1 -fp 0 -seed 1 -metadir "$work/$profile" \
    -config "$profile.cfg" Election.tla >"$work/$profile.log" 2>&1 || code=$?
  echo "$profile $code"
done
```
