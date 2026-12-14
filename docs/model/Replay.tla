------------------------------- MODULE Replay -------------------------------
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
EXTENDS Naturals, Sequences, Observations
CONSTANT Fault
VARIABLES sample, pos, election, recovery
vars == <<sample, pos, election, recovery>>
E == INSTANCE Election WITH Fault <- "None", x <- election
R == INSTANCE Recovery WITH Fault <- "None", x <- recovery

\* Every observed case starts independently. Observations.tla contains
\* only the measured Events sequence and Cuts records from this Go run.
Init == /\ sample \in 0..Len(Cuts) /\ pos = 1
        /\ election = E!Blank /\ R!Init

\* Campaign() stands in for expiry, so let either abstract timeout elapse
\* before each round without consuming an event. Do not infer elapsed time.
ElectionAction(event) ==
    CASE event = "PreVote1" -> E!PreVote(1)
      [] event = "PreVote2" -> E!PreVote(2)
      [] event = "Campaign1" -> 1 \in election.approvals /\ E!Campaign(1,1)
      [] event = "Campaign2" -> 2 \in election.approvals /\ E!Campaign(2,1)
      [] event = "Grant12" -> IF Fault = "NoGrant" THEN UNCHANGED election ELSE E!Grant(1,2)
      [] event = "Grant21" -> E!Grant(2,1)
      [] event = "Elect1" -> E!Elect(1)
      [] event = "Elect2" -> E!Elect(2)
      [] event = "Retry" -> E!Retry
      [] event = "Announce" -> E!Announce
      [] OTHER -> FALSE
ElectionStep == /\ pos <= Len(Events)
                /\ IF election.ready
                   THEN ElectionAction(Events[pos]) /\ pos' = pos + 1
                   ELSE E!Timeout /\ UNCHANGED pos
                /\ UNCHANGED <<sample, recovery>>
ElectionMatch == sample = 0 =>
    /\ E!OneVote /\ E!ElectionSafe
    /\ IF pos > Len(Events) THEN E!Agreement ELSE ENABLED ElectionStep

\* Map physical cuts to an abstract path independently of the observed
\* values. Two distinct cuts abstract to the same synchronized prefix:
\* receiving the response, not constructing it, advances leader knowledge.
Sync == <<"Issue", "SyncLog">>
Commit == Append(Sync, "Commit")
Publish == Commit \o <<"Stage", "Publish">>
Apply == <<"Stage", "Publish", "Reply">>
Prefix(c) == CASE c = "before_sync" -> <<"Issue">>
               [] c \in {"synced", "replicated"} -> Sync
               [] c = "committed" -> Commit
               [] c = "saved" -> Append(Commit, "SaveCommit")
               [] c = "staged" -> Append(Commit, "Stage")
               [] c = "published" -> Publish
               [] c = "acknowledged" -> Append(Publish, "Reply")
               [] c = "durable" -> Publish \o <<"Reply", "SaveCommit", "SyncBatch">>
NeedsPeer(c) == c \in {"committed", "staged", "published", "acknowledged"}
Path(c) == Prefix(c) \o <<"Before", "Crash", "Reopen">>
           \o (IF c = "saved" THEN Apply ELSE <<>>)
           \o <<"Local">> \o (IF NeedsPeer(c) THEN <<"Witness">> \o Apply ELSE <<>>)
           \o <<"Final">>
Checkpoint(a, c) ==
    CASE a = "Before" -> /\ recovery.synced = c.synced /\ recovery.committed = c.committed
                          /\ recovery.saved = c.saved /\ recovery.phase = c.phase
                          /\ recovery.caller = c.ack /\ recovery.result = c.ack
                          /\ recovery.live = c.live /\ recovery.disk = c.disk
      [] a = "Reopen" -> recovery.live = c.disk /\ recovery.known = c.known
      [] a = "Local" -> recovery.live = c.local /\ NeedsPeer(c.cut) = c.witness
      [] a = "Final" -> recovery.live = (IF Fault = "LostPut" /\ c.cut = "acknowledged"
                                         THEN R!Initial ELSE c.final)
      [] OTHER -> TRUE
RecoveryAction(a) ==
    CASE a = "Issue" -> R!Issue
      [] a = "SyncLog" -> R!SyncLog
      [] a = "Commit" -> R!Commit
      [] a = "SaveCommit" -> R!SaveCommit
      [] a = "Stage" -> R!Stage
      [] a = "Publish" -> R!Publish
      [] a = "Reply" -> R!Reply
      [] a = "SyncBatch" -> R!SyncBatch
      [] a = "Crash" -> R!Crash
      [] a = "Witness" -> R!Witness
      [] a \in {"Before", "Reopen", "Local", "Final"} -> UNCHANGED recovery
      [] OTHER -> FALSE
RecoveryStep == LET path == Path(Cuts[sample].cut)
                IN /\ pos <= Len(path) /\ RecoveryAction(path[pos])
                   /\ pos' = pos + 1 /\ UNCHANGED <<sample, election>>
RecoveryMatch == sample # 0 =>
    /\ R!Durable /\ R!Atomic /\ R!Ordered /\ R!Correlated
    /\ LET c == Cuts[sample] path == Path(c.cut)
       IN pos <= Len(path) => Checkpoint(path[pos], c) /\ ENABLED RecoveryStep

Finished == IF sample = 0 THEN pos > Len(Events) ELSE pos > Len(Path(Cuts[sample].cut))
Next == IF Finished THEN UNCHANGED vars
        ELSE IF sample = 0 THEN ElectionStep ELSE RecoveryStep
Spec == Init /\ [][Next]_vars
=============================================================================
