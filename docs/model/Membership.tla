---------------------------- MODULE Membership ----------------------------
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
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLE x

\* Two outstanding intents, one dispatcher. Voter 1 remains the leader.
\* Promote a caught-up learner, then retire voter 3. No joint change.
Members == 1..4
Old == {1,2,3}
Target == {1,2,4}
Plan(i) == CASE i = 0 -> Old [] i = 1 -> Members [] i = 2 -> Target
Majority(voters, replies) == 2 * Cardinality(voters \cap replies) > Cardinality(voters)
Reachable == Members \ x.cut
Initial == [id |-> 0, voters |-> Old]
Init == x = [sent |-> 0, acks |-> {}, committed |-> 0, applied |-> 0,
             prior |-> Old, voters |-> Old, stored |-> Initial, visible |-> Initial,
             controller |-> "up", reply |-> "idle", split |-> FALSE, cut |-> {}]

\* The controller retains its plan cursor and externally confirmed prefix.
\* A restart loses the RPC, not the admitted request or its Raft evidence.
Submit == /\ x.controller # "down" /\ x.sent < 2
          /\ x.sent = x.visible.id \/ (Fault = "Forget" /\ x.reply = "orphan")
          /\ x' = [x EXCEPT !.sent = @ + 1, !.acks = {}, !.reply = "pending"]
Crash == /\ x.controller = "up"
         /\ x' = [x EXCEPT !.controller = "down",
                    !.reply = IF @ = "pending" THEN "orphan" ELSE @]
Restart == /\ x.controller = "down"
           /\ x' = [x EXCEPT !.controller = "back"]

\* Suppress a nonempty set of round trips once. Already durable replies
\* still count for this entry; no reply carries over into the next one.
Partition == /\ ~x.split
             /\ \E blocked \in (SUBSET (Members \ {1})) \ {{}} :
                   x' = [x EXCEPT !.split = TRUE, !.cut = blocked]
Heal == /\ x.cut # {} /\ x' = [x EXCEPT !.cut = {}]
Replicate == /\ x.committed < x.sent
             /\ \E i \in Reachable \ x.acks : x' = [x EXCEPT !.acks = @ \cup {i}]
Commit == /\ x.committed < x.sent
          /\ IF Fault = "Minority" THEN 2 * Cardinality(x.acks) > Cardinality(x.voters)
             ELSE Majority(x.voters, x.acks)
          /\ x' = [x EXCEPT !.committed = x.sent]

\* ApplyConfChange changes the electorate. The membership/marker batch and
\* publication to a waiting caller are separate, ordered steps.
Apply == /\ x.applied < x.committed
         /\ x' = [x EXCEPT !.applied = x.committed, !.prior = x.voters,
                    !.voters = CASE Fault = "Skip" -> Target
                                 [] OTHER -> IF x.committed = 1 THEN @ \cup {4} ELSE @ \ {3}]
Store == /\ x.stored.id < x.applied
         /\ x' = [x EXCEPT !.stored = [id |-> x.applied, voters |-> x.voters]]
Confirm == x' = [x EXCEPT !.visible = [id |-> x.sent, voters |-> x.stored.voters],
                           !.reply = "idle"]
Reply == /\ x.reply = "pending"
         /\ x.stored.id = x.sent \/ (Fault = "Early" /\ x.applied = x.sent)
         /\ Confirm
Lose == /\ x.reply = "pending" /\ x.stored.id = x.sent
        /\ x' = [x EXCEPT !.reply = "lost"]
\* Fresh quorum evidence plus the matching durable effect resolves the
\* controller's intent, not the lost RPC. A local list alone cannot do this.
Probe(reason) == /\ x.controller # "down" /\ x.reply = reason
                 /\ Majority(x.voters, Reachable) /\ x.stored.id = x.sent
                 /\ Confirm

Done == x.visible.id = 2 /\ x.stored.voters = Target /\ x.voters = Target
Work == Submit \/ Crash \/ Restart \/ Partition \/ Replicate \/ Commit \/ Apply
        \/ Store \/ Reply \/ Lose \/ Probe("orphan")
Next == Work \/ Heal \/ Probe("lost") \/ (Done /\ UNCHANGED x)
Safety == Init /\ [][Next]_x
NoHeal == Safety /\ WF_x(Work) /\ WF_x(Probe("lost"))
NoProbe == Safety /\ WF_x(Work) /\ WF_x(Heal)
Progress == NoHeal /\ WF_x(Heal)
Completes == <>[]Done

Serialized == /\ x.sent <= x.visible.id + 1 /\ x.committed <= x.sent
              /\ x.applied <= x.committed /\ x.stored.id <= x.applied
Quorate == (x.sent > 0 /\ x.committed = x.sent) => Majority(Plan(x.sent - 1), x.acks)
\* If any previous majority's complement can win now, disjoint decisions
\* are possible. Check all such subsets, not only the actual acknowledgers.
Overlap == \A q \in SUBSET x.prior : Majority(x.prior, q) => ~Majority(x.voters, x.voters \ q)
Consistent == /\ x.voters = Plan(x.applied) /\ x.stored.voters = Plan(x.stored.id)
              /\ Cardinality((x.prior \ x.voters) \cup (x.voters \ x.prior)) <= 1
Visible == x.visible.id <= x.stored.id /\ x.visible.voters = Plan(x.visible.id)
=============================================================================
