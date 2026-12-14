------------------------------ MODULE Election ------------------------------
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

Members == 1..3
Contenders == 1..2
Terms == 1..2
Zeros == [i \in Members |-> 0]
Blank == [term |-> Zeros, vote |-> Zeros, active |-> {},
          ballots |-> {}, winners |-> {}, report |-> Zeros,
          down |-> 0, crashed |-> FALSE,
          elapsed |-> 0, ready |-> FALSE, approvals |-> {}]

\* A ballot records an irrevocable reply, not the current contents of disk.
\* A higher term supersedes the voter's own campaign. Equal log eligibility.
Cast(v, c, t) ==
    x' = [x EXCEPT !.term[v] = t, !.vote[v] = c,
            !.active = IF v = c THEN @ \cup {v} ELSE @ \ {v},
            !.ballots = @ \cup {<<t,v,c>>}, !.report[v] = 0]
Campaign(c, limit) == /\ c # x.down /\ x.term[c] < limit
                      /\ Cast(c, c, x.term[c] + 1)
Grant(v, c) == /\ v # c /\ v # x.down /\ c \in x.active
               /\ x.term[v] < x.term[c] \/ (x.term[v] = x.term[c] /\ x.vote[v] = 0)
               /\ Cast(v, c, x.term[c])

\* Count two distinct replies in the same term, independently of other wins.
Elect(c) ==
    LET t == x.term[c]
    IN /\ c \in x.active /\ <<t,c>> \notin x.winners
       /\ <<t,c,c>> \in x.ballots
       /\ \E v \in Members \ {c} : <<t,v,c>> \in x.ballots
       /\ x' = [x EXCEPT !.winners = @ \cup {<<t,c>>}, !.report[c] = c,
                         !.active = @ \ {c}]

OneVote == \A t \in Terms, v \in Members, a,b \in Contenders :
              (<<t,v,a>> \in x.ballots /\ <<t,v,b>> \in x.ballots) => a = b
ElectionSafe == \A t \in Terms, a,b \in Contenders :
                   (<<t,a>> \in x.winners /\ <<t,b>> \in x.winners) => a = b

\* Safety: two absolute terms, three voters, up to one crash and restart.
Crash(i) == /\ ~x.crashed
            /\ x' = [x EXCEPT !.crashed = TRUE, !.down = i,
                               !.active = @ \ {i}, !.report[i] = 0]
Restart == /\ x.down # 0
           /\ x' = [x EXCEPT !.down = 0,
                      !.vote[x.down] = IF Fault = "LostVote" THEN 0 ELSE @]
SafetyNext == \/ \E i \in Members : Crash(i)
              \/ Restart
              \/ \E c \in Contenders : Campaign(c, 2) \/ Elect(c)
                                      \/ (\E v \in Members : Grant(v, c))
              \/ /\ \A c \in Contenders : x.term[c] = 2
                 /\ x.down = 0 /\ UNCHANGED x
Safety == (x = Blank) /\ [][SafetyNext]_x
TermMonotone == [][\A i \in Members : x'.term[i] >= x.term[i]]_x

\* Progress: only the two contenders survive. Each round is relative to
\* a common base term. Charge only a shared timeout, in nominal 100 ms ticks.
ElectionTicks == 10
Budget == 50
Timeout == /\ ~x.ready
           /\ \E d \in {ElectionTicks, 2 * ElectionTicks - 1} :
                x' = [x EXCEPT !.ready = TRUE,
                       !.elapsed = IF @ + d > Budget THEN Budget + 1 ELSE @ + d]
\* Both can receive the other's pre-vote before either writes a real vote.
PreVote(c) == /\ x.ready /\ x.active = {} /\ x.winners = {}
              /\ c \notin x.approvals
              /\ x' = [x EXCEPT !.approvals = @ \cup {c}]
Deliver == \E v,c \in Contenders : Grant(v, c)
\* With two self-votes, neither can win. Forget the finished round, not
\* elapsed time. The next relative term 1 denotes a new absolute term.
Retry == /\ x.active = Contenders
         /\ x' = [Blank EXCEPT !.elapsed = x.elapsed]
Announce == \E c,v \in Contenders :
                /\ <<1,c>> \in x.winners /\ x.report[v] = 0
                /\ x' = [x EXCEPT !.report[v] = c]
Agreement == \E c \in Contenders :
                 /\ <<1,c>> \in x.winners
                 /\ \A v \in Contenders : x.term[v] = 1 /\ x.report[v] = c
Work == \/ Timeout \/ Deliver \/ Retry \/ Announce
        \/ \E c \in Contenders : PreVote(c) \/ Elect(c)
                                \/ (c \in x.approvals /\ Campaign(c, 1))
Next == Work \/ (Agreement /\ UNCHANGED x)
WeakProgress == (x = Blank) /\ [][Next]_x /\ WF_x(Work)
Progress == WeakProgress /\ SF_x(Deliver)
Converges == <>[]Agreement
ByDeadline == x.elapsed <= Budget \/ x.winners # {}
SingleReport == (\E v \in Contenders : x.report[v] # 0) => Agreement
=============================================================================
