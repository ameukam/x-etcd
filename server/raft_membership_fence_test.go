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
	"slices"
	"testing"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// TestMembershipAdmissionFence checks the pre-change majorities in the
// Membership model using the actual Raft library. MemoryStorage stands for
// durable acknowledgements. No wall clock, retries by the RPC layer or sockets.
func TestMembershipAdmissionFence(t *testing.T) {
	var nodes [5]*raft.RawNode
	var stores [5]*raft.MemoryStorage
	var applied [5][]uint64
	var queue []*pb.Message
	for id := uint64(1); id <= 4; id++ {
		ms := raft.NewMemoryStorage()
		if err := ms.ApplySnapshot(&pb.Snapshot{Metadata: &pb.SnapshotMetadata{
			Index: proto.Uint64(1), Term: proto.Uint64(1),
			ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}},
		}}); err != nil {
			t.Fatal(err)
		}
		if err := ms.SetHardState(&pb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(1)}); err != nil {
			t.Fatal(err)
		}
		rn, err := raft.NewRawNode(&raft.Config{ID: id, Storage: ms, Applied: 1, PreVote: true, CheckQuorum: true,
			ElectionTick: 10, HeartbeatTick: 1, MaxSizePerMsg: 4 << 20, MaxInflightMsgs: 256, Logger: &discardRaftLogger{}})
		if err != nil {
			t.Fatal(err)
		}
		nodes[id], stores[id] = rn, ms
	}
	drain := func(id uint64) {
		t.Helper()
		rn, ms := nodes[id], stores[id]
		for rn.HasReady() {
			rd := rn.Ready()
			if rd.Snapshot != nil {
				t.Fatal("unexpected snapshot")
			}
			if err := ms.Append(rd.Entries); err != nil {
				t.Fatal(err)
			}
			if rd.HardState != nil {
				if err := ms.SetHardState(rd.HardState); err != nil {
					t.Fatal(err)
				}
			}
			queue = append(queue, rd.Messages...)
			for _, entry := range rd.CommittedEntries {
				if entry.GetType() != pb.EntryConfChange {
					continue
				}
				var cc pb.ConfChange
				if err := proto.Unmarshal(entry.GetData(), &cc); err != nil {
					t.Fatal(err)
				}
				cs := rn.ApplyConfChange(&cc)
				applied[id] = append(applied[id], cc.GetNodeId())
				want := []uint64{1, 2, 3, 4}
				if cc.GetNodeId() == 3 {
					want = []uint64{1, 2, 4}
				}
				if !slices.Equal(cs.GetVoters(), want) || len(cs.GetLearners()) != 0 {
					t.Fatalf("member %d applied %v: wrong configuration %v", id, applied[id], cs)
				}
			}
			rn.Advance(rd)
		}
	}
	deliver := func(live ...uint64) {
		t.Helper()
		var held []*pb.Message
		for steps := 0; len(queue) > 0; steps++ {
			if steps >= 500 {
				t.Fatal("message schedule did not settle")
			}
			m := queue[0]
			queue = queue[1:]
			if !slices.Contains(live, m.GetTo()) || !slices.Contains(live, m.GetFrom()) {
				held = append(held, m)
				continue
			}
			if err := nodes[m.GetTo()].Step(m); err != nil {
				t.Fatal(err)
			}
			drain(m.GetTo())
		}
		queue = held
	}
	leader := nodes[1]
	if err := leader.Campaign(); err != nil {
		t.Fatal(err)
	}
	drain(1)
	deliver(1, 2, 3, 4)
	if leader.BasicStatus().RaftState != raft.StateLeader || leader.BasicStatus().Applied != 2 {
		t.Fatal("election did not establish the initial committed prefix")
	}
	promote := &pb.ConfChange{Type: pb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(4)}
	remove := &pb.ConfChange{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: proto.Uint64(3)}
	for _, change := range []*pb.ConfChange{promote, remove} {
		if err := leader.ProposeConfChange(change); err != nil {
			t.Fatal(err)
		}
	}
	drain(1)
	deliver(1, 4)
	if leader.BasicStatus().GetCommit() != 2 || nodes[4].BasicStatus().Applied != 2 {
		t.Fatal("learner counted as a deciding voter")
	}
	deliver(1, 2, 3, 4)
	if !slices.Equal(applied[1], []uint64{4}) || leader.BasicStatus().Applied != 4 {
		t.Fatalf("overlapping removal was not fenced: applied %v", applied[1])
	}
	if err := leader.ProposeConfChange(remove); err != nil {
		t.Fatal(err)
	}
	drain(1)
	deliver(1, 2)
	if leader.BasicStatus().GetCommit() != 4 {
		t.Fatal("two votes retired a member of a four-voter cluster")
	}
	deliver(1, 2, 4)
	for _, id := range []uint64{1, 2, 4} {
		if !slices.Equal(applied[id], []uint64{4, 3}) {
			t.Fatalf("member %d applied %v", id, applied[id])
		}
	}
}
