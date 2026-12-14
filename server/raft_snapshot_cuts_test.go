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
	"context"
	"math"
	"os"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/wire"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// TestRaftSnapshotCuts tests nine file prefixes, not device sync or quorum
// behavior. With Pebble checkpointed at 4, local compaction must keep 5..7.
// Only a complete incoming snapshot Ready may replace that suffix and restore
// 5. Only a complete subsequent append may supply 6..7, with just 6 committed.
// Reject a mixed prefix, changed command, wrong value/revision/marker, or
// duplicate application across restart. No peer can supply missing data.
func TestRaftSnapshotCuts(t *testing.T) {
	put := func(index, term uint64, value string) *raftpb.Entry {
		raw, err := wire.Marshal(&pb.PutRequest{Key: []byte("/cut"), Value: []byte(value)})
		if err != nil {
			t.Fatal(err)
		}
		return &raftpb.Entry{
			Index: proto.Uint64(index), Term: proto.Uint64(term), Type: raftpb.EntryNormal.Enum(),
			Data: encodeRaftCommand(requestID{byte(term), byte(index)}, raftOpPut, raw),
		}
	}
	base := put(4, 2, "base")
	old := []*raftpb.Entry{put(5, 2, "old5"), put(6, 2, "old6"), put(7, 2, "old7")}
	fresh := []*raftpb.Entry{put(6, 3, "replayed"), put(7, 3, "pending")}

	// Materialize the replacement with the same lazy snapshot path as MsgSnap.
	source := openSnapshotMember(t, t.TempDir(), 2)
	seedSnapshotMember(t, source.raft, 3, 5, []*raftpb.Entry{base, put(5, 3, "replacement")})
	source.raft.startFullSnapshotBuild()
	source.raft.wg.Wait()
	snap, err := source.raft.storage.Snapshot()
	if err != nil || len(snap.GetData()) == 0 || snap.GetMetadata().GetIndex() != 5 {
		t.Fatalf("build replacement: snapshot=%v err=%v", snap, err)
	}
	if err := source.Stop(); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name     string
		cut      func(local, incoming, end int64) int64
		applied  uint64
		commit   uint64
		retained []*raftpb.Entry
	}{
		{"local/before", func(_, _, _ int64) int64 { return 0 }, 4, 4, old},
		{"local/torn", func(l, _, _ int64) int64 { return l - 1 }, 4, 4, old},
		{"local/complete", func(l, _, _ int64) int64 { return l }, 4, 4, old},
		{"incoming/header", func(l, _, _ int64) int64 { return l + walHeaderBytes - 1 }, 4, 4, old},
		{"incoming/body", func(l, i, _ int64) int64 { return l + (i-l)/2 }, 4, 4, old},
		{"incoming/last-byte", func(_, i, _ int64) int64 { return i - 1 }, 4, 4, old},
		{"incoming/complete", func(_, i, _ int64) int64 { return i }, 5, 5, nil},
		{"append/torn", func(_, _, e int64) int64 { return e - 1 }, 5, 5, nil},
		{"append/complete", func(_, _, e int64) int64 { return e }, 5, 6, fresh},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			follower := openSnapshotMember(t, dir, 1)
			rn := follower.raft
			seedSnapshotMember(t, rn, 2, 4, []*raftpb.Entry{base, old[0], old[1], old[2]})
			// Compact rotates the WAL but cannot delete the first segment:
			// it also contains the uncommitted suffix beyond the checkpoint.
			rn.finishCompactLog(4, rn.confState, false)
			w := rn.wal
			local, seq := w.curSize, w.curSeq
			if rn.compactedIndex.Load() != 4 || len(w.segs) != 2 {
				t.Fatalf("local compaction: index=%d segments=%d", rn.compactedIndex.Load(), len(w.segs))
			}
			// Persist two real follower Readys without running the apply loop.
			rd := snapshotStep(t, rn, &raftpb.Message{Type: raftpb.MsgSnap.Enum(), Term: proto.Uint64(3), Snapshot: snap})
			if err := rn.storage.ApplySnapshot(&raftpb.Snapshot{Metadata: rd.Snapshot.GetMetadata()}); err != nil {
				t.Fatal(err)
			}
			rn.node.Advance()
			incoming := w.curSize
			snapshotStep(t, rn, &raftpb.Message{
				Type: raftpb.MsgApp.Enum(), Term: proto.Uint64(3), Index: proto.Uint64(5),
				LogTerm: proto.Uint64(3), Commit: proto.Uint64(6), Entries: fresh,
			})
			end := w.curSize
			if seq != w.curSeq || !(0 < local && local+walHeaderBytes < incoming && incoming < end) {
				t.Fatalf("unexpected segment layout: seq=%d..%d ends=%d,%d,%d", seq, w.curSeq, local, incoming, end)
			}
			checkSnapshotValue(t, follower, 4, "base", 1)
			if err := follower.Stop(); err != nil {
				t.Fatal(err)
			}
			cut := tc.cut(local, incoming, end)
			if err := os.Truncate(w.segPath(seq), cut); err != nil {
				t.Fatal(err)
			}

			recovered := openSnapshotMember(t, dir, 1)
			value, version, term := "base", int64(1), uint64(2)
			if tc.applied == 5 {
				value, version, term = "replacement", 2, 3
			}
			checkSnapshotValue(t, recovered, tc.applied, value, version)
			checkSnapshotLog(t, recovered, term, tc.applied, tc.commit, tc.retained)
			t.Logf("segment=%d ends(local,incoming,append)=%d,%d,%d cut=%d value=%s rev=%d applied=%d commit=%d retained=%d",
				seq, local, incoming, end, cut, value, version+1, tc.applied, tc.commit, len(tc.retained))
			if tc.commit > tc.applied {
				rd := snapshotReady(t, recovered.raft)
				if len(rd.CommittedEntries) != 1 || !proto.Equal(rd.CommittedEntries[0], fresh[0]) || !recovered.raft.applyCommittedEntries(rd.CommittedEntries) {
					t.Fatalf("unexpected replay: %v", rd.CommittedEntries)
				}
				checkSnapshotValue(t, recovered, 6, "replayed", 3)
			}
			if err := recovered.Stop(); err != nil {
				t.Fatal(err)
			}
			if tc.applied == 5 {
				// Recovery itself compacts the WAL. Check the resulting disk image.
				again := openSnapshotMember(t, dir, 1)
				if tc.commit == 6 {
					value, version = "replayed", 3
				}
				checkSnapshotValue(t, again, tc.commit, value, version)
				checkSnapshotLog(t, again, term, tc.applied, tc.commit, tc.retained)
				t.Logf("second restart value=%s rev=%d applied=%d retained=%d", value, version+1, tc.commit, len(tc.retained))
				if err := again.Stop(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func openSnapshotMember(t *testing.T, dir string, id uint64) *Server {
	t.Helper()
	s, err := New(Config{
		MemberID: id, PeerAddr: "127.0.0.1:0", Backend: DefaultBackendConfig(dir),
		InitialCluster: []Peer{{ID: 1}, {ID: 2}, {ID: 3}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s // Never Start: no ticker, transport, or background apply.
}

func snapshotReady(t *testing.T, rn *raftNode) raft.Ready {
	t.Helper()
	select {
	case rd := <-rn.node.Ready():
		return rd
	case <-time.After(5 * time.Second):
		t.Fatal("missing Ready")
		return raft.Ready{}
	}
}

func snapshotStep(t *testing.T, rn *raftNode, msg *raftpb.Message) raft.Ready {
	t.Helper()
	msg.From, msg.To = proto.Uint64(3), proto.Uint64(rn.id)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := rn.node.Step(ctx, msg); err != nil {
		t.Fatal(err)
	}
	rd := snapshotReady(t, rn)
	if err := rn.persistReady(rd); err != nil {
		t.Fatal(err)
	}
	return rd
}

func seedSnapshotMember(t *testing.T, rn *raftNode, term, commit uint64, entries []*raftpb.Entry) {
	t.Helper()
	bootstrap := snapshotReady(t, rn)
	if err := rn.persistReady(bootstrap); err != nil {
		t.Fatal(err)
	}
	apply := func(rd raft.Ready) {
		if err := rn.storage.Append(rd.Entries); err != nil {
			t.Fatal(err)
		}
		if !rn.applyCommittedEntries(rd.CommittedEntries) {
			t.Fatalf("apply failed: %v", rd.CommittedEntries)
		}
		rn.node.Advance()
	}
	apply(bootstrap)
	apply(snapshotStep(t, rn, &raftpb.Message{
		Type: raftpb.MsgApp.Enum(), Term: proto.Uint64(term), Index: proto.Uint64(3),
		LogTerm: proto.Uint64(1), Commit: proto.Uint64(commit), Entries: entries,
	}))
}

func checkSnapshotValue(t *testing.T, s *Server, applied uint64, value string, version int64) {
	t.Helper()
	// The empty store starts at revision 1. Every write is to this same key.
	revision := version + 1
	resp, rev, err := s.store.Range(&pb.RangeRequest{Key: []byte("/cut")})
	if err != nil || rev != revision || len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != value || resp.Kvs[0].ModRevision != revision || resp.Kvs[0].Version != version {
		t.Fatalf("range=%v rev=%d err=%v want /cut=%q at revision %d version %d", resp, rev, err, value, revision, version)
	}
	if marker, index := checkReplayState(t, s.backend, int(version)), s.raft.appliedIndex.Load(); marker != applied || index != applied {
		t.Fatalf("r/applied=%d appliedIndex=%d want %d", marker, index, applied)
	}
}

func checkSnapshotLog(t *testing.T, s *Server, term, snap, commit uint64, suffix []*raftpb.Entry) {
	t.Helper()
	st := s.raft.storage
	hs, _, err := st.InitialState()
	if err != nil || hs.GetTerm() != term || hs.GetCommit() != commit {
		t.Fatalf("HardState=%v err=%v want term=%d commit=%d", hs, err, term, commit)
	}
	first, err := st.FirstIndex()
	if err != nil || first != snap+1 {
		t.Fatalf("first=%d err=%v want %d", first, err, snap+1)
	}
	last, err := st.LastIndex()
	if err != nil || last != snap+uint64(len(suffix)) {
		t.Fatalf("last=%d err=%v want %d", last, err, snap+uint64(len(suffix)))
	}
	if len(suffix) > 0 {
		entries, err := st.Entries(first, last+1, math.MaxUint64)
		if err != nil || len(entries) != len(suffix) {
			t.Fatalf("entries=%v err=%v want %v", entries, err, suffix)
		}
		for i, e := range entries {
			if !proto.Equal(e, suffix[i]) {
				t.Fatalf("entry=%v want %v", e, suffix[i])
			}
		}
	}
}
