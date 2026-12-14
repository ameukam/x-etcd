// Copyright The Kubernetes Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"encoding/json"
	"fmt"
	"testing"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// TestRaftSplitSchedule projects a finite RawNode run onto Election.tla Progress.
// With voter 3 silent, two simultaneous campaigns must split twice; then a
// lone campaign must win and announce. A changed vote within a term, a leader
// before two votes, a skipped term or divergent final reports falsifies the run.
// Campaign replaces timer expiry; this measures neither delay nor fairness.
func TestRaftSplitSchedule(t *testing.T) {
	const base = 1
	var nodes [3]*raft.RawNode // indexed by surviving member ID (1, 2)
	var stores [3]*raft.MemoryStorage
	for _, id := range []uint64{1, 2} {
		ms := raft.NewMemoryStorage()
		if err := ms.ApplySnapshot(&raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(base), Term: proto.Uint64(base),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
		}}); err != nil {
			t.Fatal(err)
		}
		if err := ms.SetHardState(&raftpb.HardState{Term: proto.Uint64(base), Commit: proto.Uint64(base)}); err != nil {
			t.Fatal(err)
		}
		rn, err := raft.NewRawNode(&raft.Config{
			ID: id, Storage: ms, Applied: base, ElectionTick: 10, HeartbeatTick: 1,
			PreVote: true, CheckQuorum: true, MaxSizePerMsg: 4 << 20,
			MaxInflightMsgs: 256, Logger: &discardRaftLogger{},
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes[id], stores[id] = rn, ms
	}

	var trace []string
	for round, starters := range [][]uint64{{1, 2}, {1, 2}, {2}} {
		term := uint64(base + round + 1)
		var queue []*raftpb.Message
		var approved, rejected [3]bool
		var elected uint64

		// FIFO holds both pre-vote responses until both requests have run.
		// MemoryStorage models the stable boundary, not disk crash durability.
		drain := func(id uint64) {
			t.Helper()
			rn, ms := nodes[id], stores[id]
			for rn.HasReady() {
				rd := rn.Ready()
				if rd.Snapshot != nil || len(rd.CommittedEntries) != 0 {
					t.Fatalf("unexpected application work during election on %d", id)
				}
				if err := ms.Append(rd.Entries); err != nil {
					t.Fatal(err)
				}
				if rd.HardState != nil {
					old, _, err := ms.InitialState()
					if err != nil {
						t.Fatal(err)
					}
					if rd.GetTerm() != term || (old.GetTerm() == term && old.GetVote() != 0 && rd.GetVote() != old.GetVote()) {
						t.Fatalf("node %d term %d: invalid transition %v -> %v", id, term, old, rd.HardState)
					}
					if err := ms.SetHardState(rd.HardState); err != nil {
						t.Fatal(err)
					}
				}
				for _, m := range rd.Messages {
					if m.GetTo() == 3 {
						continue
					}
					if m.GetFrom() != id || m.GetTo() != 3-id || m.GetTerm() != term {
						t.Fatalf("unexpected message from %d in term %d: %v", id, term, m)
					}
					// Observe approval at release: the sender can start its own
					// real campaign before this response reaches the peer.
					if m.GetType() == raftpb.MsgPreVoteResp {
						hs, _, err := ms.InitialState()
						if err != nil {
							t.Fatal(err)
						}
						if m.GetReject() || hs.GetTerm() != term-1 || approved[m.GetTo()] {
							t.Fatalf("expected one pre-vote without term change: %v, stored %v", m, hs)
						}
						approved[m.GetTo()] = true
						trace = append(trace, fmt.Sprintf("PreVote%d", m.GetTo()))
					}
					queue = append(queue, m)
				}
				rn.Advance(rd)
			}
		}

		for _, id := range starters {
			if err := nodes[id].Campaign(); err != nil {
				t.Fatal(err)
			}
			drain(id)
		}
		for len(queue) > 0 {
			m := queue[0]
			queue = queue[1:]
			from, to := m.GetFrom(), m.GetTo()
			hs, _, err := stores[from].InitialState()
			if err != nil {
				t.Fatal(err)
			}
			switch m.GetType() {
			case raftpb.MsgPreVote:
				if hs.GetTerm() != term-1 || nodes[from].BasicStatus().RaftState != raft.StatePreCandidate {
					t.Fatalf("premature campaign: %v, stored %v", m, hs)
				}
			case raftpb.MsgPreVoteResp:
				// Recorded at release above.
			case raftpb.MsgVote:
				if !approved[from] || hs.GetTerm() != term || hs.GetVote() != from || nodes[from].BasicStatus().RaftState != raft.StateCandidate {
					t.Fatalf("campaign without stable self-vote: %v, stored %v", m, hs)
				}
				trace = append(trace, fmt.Sprintf("Campaign%d", from))
			case raftpb.MsgVoteResp:
				if hs.GetTerm() != term || (hs.GetVote() == to) == m.GetReject() {
					t.Fatalf("reply inconsistent with stable vote: %v, stored %v", m, hs)
				}
				if m.GetReject() {
					rejected[from] = true
				} else {
					trace = append(trace, fmt.Sprintf("Grant%d%d", from, to))
				}
			case raftpb.MsgApp:
				if elected != from {
					t.Fatalf("announcement before election: %v", m)
				}
			default:
				t.Fatalf("unexpected election message: %v", m)
			}

			if err := nodes[to].Step(m); err != nil {
				t.Fatal(err)
			}
			drain(to)
			s := nodes[to].BasicStatus()
			if s.Lead == 0 {
				continue
			}
			if s.RaftState == raft.StateLeader {
				if elected != 0 || m.GetType() != raftpb.MsgVoteResp || m.GetReject() || s.Lead != to || s.GetTerm() != term || s.GetVote() != to {
					t.Fatalf("leader without distinct same-term quorum: %+v after %v", s, m)
				}
				elected = s.Lead
				trace = append(trace, fmt.Sprintf("Elect%d", elected))
			} else {
				if m.GetType() != raftpb.MsgApp || s.Lead != elected || s.RaftState != raft.StateFollower {
					t.Fatalf("unexpected leader report: %+v after %v", s, m)
				}
				trace = append(trace, "Announce")
				break // stop at Agreement, before replication acknowledgments
			}
		}

		for _, id := range []uint64{1, 2} {
			s := nodes[id].BasicStatus()
			if s.GetTerm() != term {
				t.Fatalf("node %d: expected term %d, got %+v", id, term, s)
			}
			if len(starters) == 2 {
				if !rejected[id] || s.GetVote() != id || s.Lead != 0 || s.RaftState != raft.StateCandidate {
					t.Fatalf("expected split, node %d: %+v, rejected=%v", id, s, rejected)
				}
			} else if elected != starters[0] || s.Lead != elected || s.GetVote() != elected {
				t.Fatalf("expected agreement on %d, node %d: %+v", starters[0], id, s)
			}
		}
		if rejected[1] && rejected[2] {
			trace = append(trace, "Retry")
		}
	}
	data, err := json.Marshal(trace)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("ELECTION_TRACE %s", data)
}
