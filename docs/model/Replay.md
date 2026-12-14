# Do observed executions fit the models?

A model can pass while an implementation violates its assumptions. The [local gate](../../CONTRIBUTING.md) first runs the Go probes, then derives a private `Observations.tla` from that run's JSON test stream. [Replay](Replay.tla) instantiates the original [Election](Election.tla) and [Recovery](Recovery.tla) actions. It checks a **finite projection** of the observations, not the implementation's entire behavior. The following interventions and rejection criteria are in the test sources and TLC configurations. The checks are exploratory, not independent preregistration.

## Controlled delivery (C8)

[The schedule](../../server/raft_split_schedule_test.go) drives pinned Raft v3.7.0 `RawNode`s 1 and 2, starting from term 1 with three voters. Member 3 is silent. Persist each Ready to memory storage before delivering its messages. Start both survivors before releasing messages in each of two rounds; start only member 2 in the third. Observe actual pre-vote approvals, stored self-votes, mutual rejections, the eventual peer grant and local leader reports. The first two rounds ended in split votes. Member 2 won the third, at absolute term 4. Stop at follower recognition, before replication of the new entry.

Normalize after each split as in [the progress model](Election.md). Each explicit campaign round permits either abstract timeout; elapsed ticks are **not** measurements. The observed sequence must enable the corresponding action at every position and end in `Agreement`. The election projection checks ballot and winner uniqueness within each relative term. The Go probe separately checks absolute term and ballot consistency. It does not test the x-etcd transport or persistent voting on disk. A matching sequence cannot identify the cause of the historical five-second timeout.

## Follower interruption (C6)

[The crash probe](../../server/raft_crash_windows_recovery_test.go) routes one follower-originated Put through two real Raft voters. It drives Ready persistence, messages and the x-etcd proposer and apply paths by hand. A designated cut unwinds that execution and drops unsynced state on the existing test backend. It does not kill a live process, reorder device writes or exercise the production run loop. An acknowledgement here is a successful proposer response, not a received network reply.

Subtract index 2 (genesis and election no-op) and revision 1 (empty store). Image `0` means `(applied,revision,value)=(0,0,0)` and `1` means `(1,1,10)`. `synced` measures the surviving follower suffix. `committed` records when the leader **knows** it has committed. `replicated` stops with a response ready but not delivered; it is not evidence that the entry could be rolled back. `saved` and `durable` explicitly flush the backend, testing two distinguishable cut images.

| Cut | Live before cut | Durable image | After isolated replay | After allowed recovery | Independent heartbeat needed in this run |
|---|---:|---:|---:|---:|---|
| before_sync | 0 | 0 | 0 | 0 | no |
| synced | 0 | 0 | 0 | 0 | no |
| replicated | 0 | 0 | 0 | 0 | no |
| committed | 0 | 0 | 0 | 1 | yes |
| saved | 0 | 0 | 1 | 1 | no |
| staged | 0 | 0 | 0 | 1 | yes |
| published | 1 | 0 | 0 | 1 | yes |
| acknowledged | 1 | 0 | 0 | 1 | yes |
| durable | 1 | 1 | 1 | 1 | no |

The first three executions stop without an observed leader commit. They do not predict the eventual fate of an unacknowledged write. In the next six the final image includes exactly one mutation. Four require a surviving leader's heartbeat under this schedule. In particular, a durable log entry did not by itself permit replay after acknowledgement. No control here tests a follower response arriving before **leader** persistence (I3).

The cut name selects a path, not its expected values. Check phase, response identity at the single-command abstraction, synchronized, committed and saved prefixes, live and durable images before `Crash`, recovered knowledge and image after it, isolated replay, the need for `Witness`, and the final image. The Go producer checks the actual key, value, revision, version, response and marker. The abstraction does not cover token collisions, unrelated writers, compaction, arbitrary retries or all schedules. The two cuts before delivery of the replication response have the same synchronized abstract prefix. The model omits that network distinction.

## Snapshot and file prefixes (C7)

[The separate file experiment](../../server/raft_snapshot_cuts_test.go) uses Pebble, the actual WAL, a full snapshot produced on a source member and a follower paused before applying its incoming snapshot. Cut a closed segment to a selected prefix, then reopen without starting peers. This tests deterministic file images, **not** the probability that a given image is produced by a physical failure. Offsets come from the writer, not assumed record lengths.

* Before, within and just after local compaction, and with an incomplete incoming header, body or final byte: retain the base value at index 4, revision 2 and the original uncommitted suffix 5–7.
* Complete incoming snapshot, with or without a torn later append: replace the old suffix and restore the replacement value at index 5, revision 3.
* Complete append: retain the exact new suffix 6–7 and commit through 6 only. After applying 6, the next restart must report the replayed value at index 6, revision 4 without applying 7. Check the second restart in all three cases with a complete incoming snapshot.

All nine prefixes matched. An initial test oracle conflated first key version 1 with first store mutation revision 2 and failed before recovery. The corrected test checks **both** counters separately. No production changes were made. This experiment is not projected into `Recovery`, which assumes an immutable prefix and cannot represent suffix replacement. A full snapshot/crash refinement, hardware write-cache behavior and every possible byte offset remain open.

## TLC observations and rejection controls

| Configuration | Generated | Distinct | Depth | Result |
|---|---:|---:|---:|---|
| Replay | 179 | 163 | 19 | `ElectionMatch` and `RecoveryMatch`, exit 0, queue exhausted |

TLC started from ten distinct initial states: one schedule and nine independent cuts. A position must enable its prescribed next action until its terminal checkpoint. Only a terminal position has an explicit idle transition. Timeout choices branch but cannot consume a message. The search makes no fairness or eventual-service claim. Both controls use the same measured input and select a single invariant:

* [NoGrant](NoGrant.cfg) omits voter 1's grant to member 2 while retaining the observed election. `ElectionMatch` failed (12): `Elect` needs a second ballot.
* [LostPut](LostPut.cfg) substitutes an empty final observation only after the acknowledged cut. `RecoveryMatch` failed (12): the committed Put had replayed after the witness.

Use the [commit gate](../../CONTRIBUTING.md) to reproduce with fresh observations. For a trace-only replay of a trusted run, first verify its `sha256` and model inputs. Set `RUN` to the absolute evidence directory, `TLA_JAR` to the pinned jar and put its Java runtime on `PATH`. From `docs/model` run:

```sh
java -XX:+UseParallelGC -Xmx512m -DTLA-Library="$RUN" -cp "$TLA_JAR" tlc2.TLC \
  -workers 1 -fp 0 -seed 1 -metadir "$(mktemp -d)/states" -config Replay.cfg Replay.tla
```

Substitute each negative configuration and require the **named** exit-12 violation. Trace replay checks compatibility with recorded observations. It cannot independently establish provenance or rule out unobserved implementation states.
