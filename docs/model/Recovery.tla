------------------------------ MODULE Recovery ------------------------------
(*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*)
EXTENDS Naturals
CONSTANT Fault
VARIABLE x

\* Fixed Raft order, with up to one crash. A seed Put, a successful CAS
\* and a second CAS using the same stale predicate. Entries are immutable.
Last == 3
Initial == [through |-> 0, rev |-> 0, val |-> 0]
Init == x = [issued |-> 0, synced |-> 0, committed |-> 0, known |-> 0,
             saved |-> 0, trimmed |-> 0, disk |-> Initial, live |-> Initial,
             phase |-> "idle", crashed |-> FALSE, waiter |-> 0,
             caller |-> 0, result |-> 0, observed |-> FALSE, badRead |-> FALSE]

\* Independent sequential oracle. The failed compare advances only the
\* applied Raft index, not the value or MVCC revision.
Oracle(i) == IF i = 3 THEN [through |-> 3, rev |-> 2, val |-> 20]
             ELSE [through |-> i, rev |-> i, val |-> 10*i]

Issue == /\ x.issued < Last /\ x.waiter = 0 /\ x.issued = x.committed
         /\ x' = [x EXCEPT !.issued = @ + 1, !.waiter = x.issued + 1]
\* At most one proposal is outstanding before quorum commitment. A peer
\* retains the proposed entry if this member crashes during replication.
SyncLog == /\ x.synced < x.issued
           /\ x' = [x EXCEPT !.synced = x.issued]
Commit == /\ x.committed < x.issued /\ x.known = x.committed
          /\ x.synced = x.issued \/ Fault = "EarlyCommit"
          /\ x' = [x EXCEPT !.committed = x.issued, !.known = x.issued]
SaveCommit == /\ x.saved < x.known /\ x.known <= x.synced
              /\ x' = [x EXCEPT !.saved = x.known]
Witness == /\ x.known < x.committed
           /\ x' = [x EXCEPT !.known = x.committed]

Stage == /\ x.phase = "idle" /\ x.live.through < x.known
         /\ x.live.through >= x.trimmed
         /\ x' = [x EXCEPT !.phase = "batch"]
Apply(i) == IF i = 1 \/ x.live.rev = 1 \/ Fault = "BlindCAS"
            THEN [through |-> i, rev |-> x.live.rev + 1, val |-> 10*i]
            ELSE [x.live EXCEPT !.through = i]
Publish == /\ x.phase = "batch"
           /\ x' = [x EXCEPT !.live = Apply(x.live.through + 1), !.phase = "reply"]
\* Identity is injective in the reference model. With reuse, an old
\* first command can resolve a new first waiter on the same member.
Reply == LET i == x.live.through
             matches == x.waiter = i \/ (Fault = "Reuse" /\ x.crashed /\ i = 1 /\ x.waiter = 2)
         IN /\ x.phase = "reply"
            /\ x' = [x EXCEPT !.phase = "idle",
                       !.caller = IF matches THEN x.waiter ELSE @,
                       !.result = IF matches THEN i ELSE @,
                       !.waiter = IF matches THEN 0 ELSE @]

SyncBatch == /\ x.disk.through < x.live.through
             /\ x' = [x EXCEPT !.disk = IF Fault = "SplitMarker"
                       THEN [x.disk EXCEPT !.through = x.live.through] ELSE x.live]
Trim == /\ x.trimmed < x.live.through
        /\ x.disk.through = x.live.through \/ Fault = "EarlyTrim"
        /\ x' = [x EXCEPT !.trimmed = x.live.through]
Crash == /\ ~x.crashed
         /\ x' = [x EXCEPT !.crashed = TRUE, !.live = x.disk,
                    !.phase = "idle", !.waiter = 0,
                    !.known = IF x.saved >= x.disk.through THEN x.saved ELSE x.disk.through]

\* One nondeterministically placed observation suffices to witness a bad
\* response. A linearizable read must reach the quorum revision first.
Read == /\ ~x.observed /\ x.live.through = x.committed
        /\ LET value == IF Fault = "StaleValue" /\ x.live.rev = 2 THEN 10 ELSE x.live.val
           IN x' = [x EXCEPT !.observed = TRUE, !.badRead = value # Oracle(x.committed).val]

Local == Issue \/ SyncLog \/ Commit \/ SaveCommit \/ Stage \/ Publish \/ Reply
         \/ SyncBatch \/ Trim \/ Read \/ Crash
Work == Local \/ Witness
Done == x.live.through = Last /\ x.phase = "idle" /\ x.waiter = 0
Held == x.known < x.committed
Next == Work \/ ((Done \/ Held) /\ UNCHANGED x)
Spec == Init /\ [][Next]_x /\ WF_x(Work)
NoWitness == Init /\ [][Next]_x /\ WF_x(Local)

Durable == x.committed <= x.synced /\ x.trimmed <= x.disk.through
Atomic == x.disk = Oracle(x.disk.through)
Ordered == x.live = Oracle(x.live.through) /\ x.live.through <= x.known /\ x.known <= x.committed
Correlated == x.caller = x.result
Visible == ~x.badRead
Converges == <>[]Done
CompletesOrHolds == <>[](Done \/ Held)
=============================================================================
