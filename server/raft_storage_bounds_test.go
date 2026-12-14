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
	"bytes"
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	"github.com/ameukam/x-etcd/storage"
	"github.com/cockroachdb/pebble/vfs"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const boundValueBytes = 8 << 10

func seedBoundFollower(t *testing.T, s *Server) {
	t.Helper()
	seedSnapshotMember(t, s.raft, 2, 4, []*raftpb.Entry{{
		Index: proto.Uint64(4), Term: proto.Uint64(2), Type: raftpb.EntryNormal.Enum(),
	}})
}

func boundPut(rev int64) *pb.PutRequest {
	key := "hot"
	if rev == 2 {
		key = "cold" // must survive even when its only write is below the floor
	}
	val := make([]byte, boundValueBytes)
	_, _ = rand.NewChaCha8([32]byte{byte(rev)}).Read(val)
	return &pb.PutRequest{Key: []byte(key), Value: val}
}

// Like TestRaftSnapshotCuts, use a real follower without a ticker or transport.
// Feed its forwarded proposal back as a committed append from voter 3. This
// tests the server reply path, not whether a real quorum would commit it.
func boundCommand(t *testing.T, s *Server, rev, compact int64) *raftpb.Entry {
	t.Helper()
	rn := s.raft
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type reply struct {
		header *pb.ResponseHeader
		err    error
	}
	done := make(chan reply, 1)
	go func() {
		var ack reply
		if compact != 0 {
			var res *pb.CompactionResponse
			res, ack.err = s.Compact(ctx, &pb.CompactionRequest{Revision: compact})
			if res != nil {
				ack.header = res.Header
			}
		} else {
			var res *pb.PutResponse
			res, ack.err = s.Put(ctx, boundPut(rev))
			if res != nil {
				ack.header = res.Header
			}
		}
		done <- ack
	}()
	if compact == 0 {
		// One proposal per entry, without proposeLoop's batching window.
		select {
		case req := <-rn.propCh:
			req.err <- rn.node.Propose(ctx, req.raw)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	forward := snapshotReady(t, rn)
	if len(forward.Messages) != 1 || forward.Messages[0].GetType() != raftpb.MsgProp || forward.Messages[0].GetTo() != 3 || len(forward.Messages[0].Entries) != 1 {
		t.Fatal("expected exactly one forwarded proposal to voter 3")
	}
	prev := rn.appliedIndex.Load()
	entry := &raftpb.Entry{Index: proto.Uint64(prev + 1), Term: proto.Uint64(2), Type: raftpb.EntryNormal.Enum(), Data: forward.Messages[0].Entries[0].Data}
	rn.node.Advance()
	rd := snapshotStep(t, rn, &raftpb.Message{
		Type: raftpb.MsgApp.Enum(), Term: proto.Uint64(2), Index: proto.Uint64(prev),
		LogTerm: proto.Uint64(2), Commit: entry.Index, Entries: []*raftpb.Entry{entry},
	})
	if len(rd.CommittedEntries) != 1 || !proto.Equal(rd.CommittedEntries[0], entry) {
		t.Fatalf("missing committed command at %d", prev+1)
	}
	if err := rn.storage.Append(rd.Entries); err != nil {
		t.Fatal(err)
	}
	if !rn.applyCommittedEntries(rd.CommittedEntries) {
		t.Fatalf("apply failed at index %d", prev+1)
	}
	rn.node.Advance()
	rn.wg.Wait() // join any compaction before the next append or measurement
	if ack := <-done; ack.err != nil || ack.header == nil || ack.header.Revision != rev {
		t.Fatalf("index %d: reply=%v err=%v want revision %d", prev+1, ack.header, ack.err, rev)
	}
	return entry
}

func checkBoundHistory(t *testing.T, s *Server, floor, rev int64, index uint64) {
	t.Helper()
	firstHot := max(floor, 3)
	records := 1 + (rev - firstHot + 1) // cold anchor plus every retained hot revision
	if marker := checkReplayState(t, s.backend, int(records)); marker != index || s.raft.appliedIndex.Load() != index {
		t.Fatalf("applied=%d marker=%d want %d", s.raft.appliedIndex.Load(), marker, index)
	}
	if got := s.store.CompactRev(); got != floor {
		t.Fatalf("compact revision=%d want %d", got, floor)
	}
	read := func(written, at int64) {
		t.Helper()
		want := boundPut(written)
		res, err := s.Range(t.Context(), &pb.RangeRequest{Key: want.Key, Revision: at, Serializable: true})
		if err != nil || res.Header.Revision != rev || len(res.Kvs) != 1 {
			t.Fatalf("%s at %d: expected one result at head %d, err=%v", want.Key, at, rev, err)
		}
		kv := res.Kvs[0]
		created := min(written, 3)
		if kv.CreateRevision != created || kv.ModRevision != written || kv.Version != written-created+1 || !bytes.Equal(kv.Value, want.Value) {
			t.Fatalf("%s at %d: wrong value or metadata: create=%d mod=%d version=%d", want.Key, at, kv.CreateRevision, kv.ModRevision, kv.Version)
		}
	}
	read(2, 0)
	read(rev, 0)
	for r := firstHot; r <= rev; r++ {
		read(r, r)
	}
	if floor > 0 {
		read(2, floor)
		key := []byte("hot")
		if res, _, err := s.store.Range(&pb.RangeRequest{Key: key, Revision: floor - 1}); !errors.Is(err, rpctypes.ErrCompacted) || res != nil {
			t.Fatalf("stale Range at %d: %v", floor-1, err)
		}
		if events, _, _, err := s.store.ScanHistory(floor-1, key, nil, false); !errors.Is(err, rpctypes.ErrCompacted) || len(events) != 0 {
			t.Fatalf("stale replay at %d: %v", floor-1, err)
		}
	}
}

func TestRaftStorageBounds(t *testing.T) {
	interval, budget, catchUp := RaftCompactInterval, RaftCompactMaxBytes, RaftCompactCatchUpEntries
	defer func() {
		RaftCompactInterval, RaftCompactMaxBytes, RaftCompactCatchUpEntries = interval, budget, catchUp
	}()
	RaftCompactInterval, RaftCompactMaxBytes, RaftCompactCatchUpEntries = 0, 8*boundValueBytes, 2
	dir := t.TempDir()
	s := openSnapshotMember(t, dir, 1)
	rn := s.raft
	seedBoundFollower(t, s)
	var last *raftpb.Entry
	var rev, floor int64 = 1, 0
	// Four full commands do not fit in the half-budget (envelope overhead).
	// Three remain, so five new writes cross the threshold again.
	for _, n := range []int{8, 5, 5, 5} {
		seq := rn.wal.curSeq
		for range n {
			rev++
			boundCommand(t, s, rev, 0)
		}
		checkpoint := rn.appliedIndex.Load()
		if rn.snapshotIndex.Load() != checkpoint || rn.wal.curSeq != seq+1 {
			t.Fatalf("index %d: snapshot=%d WAL sequence %d -> %d", checkpoint, rn.snapshotIndex.Load(), seq, rn.wal.curSeq)
		}
		first, err := rn.storage.FirstIndex()
		if err != nil || first != checkpoint-2 {
			t.Fatalf("first index=%d want %d, err=%v", first, checkpoint-2, err)
		}
		kept, err := rn.storage.Entries(first, checkpoint+1, math.MaxUint64)
		if err != nil {
			t.Fatal(err)
		}
		var payload int64
		for _, entry := range kept {
			payload += int64(len(entry.Data))
		}
		if len(kept) != 3 || payload > RaftCompactMaxBytes/2 || payload != rn.storage.memBytes.Load() {
			t.Fatalf("retained entries=%d payload=%d counter=%d", len(kept), payload, rn.storage.memBytes.Load())
		}
		checkBoundHistory(t, s, floor, rev, checkpoint)
		floor = rev - 2
		last = boundCommand(t, s, rev, floor)
		checkBoundHistory(t, s, floor, rev, last.GetIndex())
		// Inspect real files, not just the WAL's list of live segments.
		files, err := os.ReadDir(rn.wal.dir)
		if err != nil || len(files) != 1 {
			t.Fatalf("WAL files=%d want 1, err=%v", len(files), err)
		}
		info, err := os.Stat(rn.wal.segPath(seq + 1))
		// Metadata and the single Compact command must take less space
		// than a single Put value. Preallocation is accounted separately.
		if err != nil || info.Size() > walMaxSegmentBytes || rn.wal.curSize >= boundValueBytes {
			t.Fatalf("unexpected WAL segment: %v used=%d err=%v", info, rn.wal.curSize, err)
		}
		pebble := s.backend.(*storage.PebbleBackend)
		if err := pebble.CompactDisk(); err != nil {
			t.Fatal(err)
		}
		// The four live records must fit in less than the first wave's
		// raw user payload, including active LSM and Pebble WAL overhead.
		inUse := pebble.SizeInUse()
		if inUse >= 8*boundValueBytes {
			t.Fatalf("active Pebble bytes=%d after CompactDisk", inUse)
		}
		t.Logf("rev=%d checkpoint=%d retained_payload=%d wal_logical=%d wal_used=%d pebble_in_use=%d pebble_total=%d", rev, checkpoint, payload, info.Size(), rn.wal.curSize, inUse, pebble.Size())
	}
	rn.startFullSnapshotBuild()
	rn.wg.Wait()
	snap, err := rn.storage.Snapshot()
	if err != nil || snap.GetMetadata().GetIndex() != last.GetIndex() || len(snap.Data) == 0 || len(snap.Data) >= 8*boundValueBytes {
		t.Fatalf("snapshot index=%d bytes=%d err=%v", snap.GetMetadata().GetIndex(), len(snap.GetData()), err)
	}
	t.Logf("snapshot bytes=%d", len(snap.Data))
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	reopened := openSnapshotMember(t, dir, 1)
	defer reopened.Stop()
	checkSnapshotLog(t, reopened, 2, last.GetIndex()-1, last.GetIndex(), []*raftpb.Entry{last})
	checkBoundHistory(t, reopened, floor, rev, last.GetIndex())

	other := t.TempDir()
	peer := openSnapshotMember(t, other, 2)
	seedBoundFollower(t, peer)
	rd := snapshotStep(t, peer.raft, &raftpb.Message{Type: raftpb.MsgSnap.Enum(), Term: proto.Uint64(2), Snapshot: snap})
	if err := peer.raft.storage.ApplySnapshot(&raftpb.Snapshot{Metadata: rd.Snapshot.GetMetadata()}); err != nil {
		t.Fatal(err)
	}
	if !peer.raft.applySnapshot(rd.Snapshot) {
		t.Fatal("snapshot restore failed")
	}
	peer.raft.node.Advance()
	checkBoundHistory(t, peer, floor, rev, last.GetIndex())
	tail := boundCommand(t, peer, rev+1, 0)
	if err := peer.Stop(); err != nil {
		t.Fatal(err)
	}
	restored := openSnapshotMember(t, other, 2)
	defer restored.Stop()
	checkSnapshotLog(t, restored, 2, last.GetIndex(), last.GetIndex()+1, []*raftpb.Entry{tail})
	checkBoundHistory(t, restored, floor, rev+1, last.GetIndex()+1)
}

// A failed checkpoint must not prune the only synced copy of acknowledged
// writes. Lose all unsynced data before reopening, then cut again after a
// successful checkpoint to exercise recovery from each source in isolation.
func TestRaftFailedCheckpointRecovery(t *testing.T) {
	fs := vfs.NewStrictMem()
	open := func() *Server {
		t.Helper()
		s, err := New(Config{
			MemberID: 1, PeerAddr: "127.0.0.1:0", InitialCluster: []Peer{{ID: 1}, {ID: 2}, {ID: 3}},
			Backend: storage.Config{Type: "pebble", Dir: "/data", WALDir: "/wal", PebbleFS: fs},
		})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	cut := func(s *Server) {
		t.Helper()
		fs.SetIgnoreSyncs(true)
		if err := s.Stop(); err != nil {
			t.Fatal(err)
		}
		fs.ResetToSyncedState()
		fs.SetIgnoreSyncs(false)
	}

	s := open()
	rn := s.raft
	seedBoundFollower(t, s)
	rn.finishCompactLog(4, rn.confState, false)
	seq := rn.wal.curSeq
	var suffix []*raftpb.Entry
	for rev := int64(2); rev <= 4; rev++ {
		suffix = append(suffix, boundCommand(t, s, rev, 0))
	}
	checkBoundHistory(t, s, 0, 4, 7)
	fault := &failOnNthBatchBackend{Backend: s.backend, failAt: 1}
	s.backend = fault
	rn.finishCompactLog(7, rn.confState, false)
	s.backend = fault.Backend
	if fault.calls != 1 || rn.wal.curSeq != seq || rn.snapshotIndex.Load() != 4 || rn.compactedIndex.Load() != 4 {
		t.Fatalf("checkpoint fault: calls=%d WAL sequence=%d snapshot=%d compacted=%d", fault.calls, rn.wal.curSeq, rn.snapshotIndex.Load(), rn.compactedIndex.Load())
	}
	cut(s)

	reopened := open()
	checkSnapshotLog(t, reopened, 2, 4, 7, suffix)
	if marker := checkReplayState(t, reopened.backend, 0); marker != 4 || reopened.store.Rev() != 1 {
		t.Fatalf("unsynced data survived: applied=%d revision=%d", marker, reopened.store.Rev())
	}
	rn = reopened.raft
	replay := snapshotReady(t, rn)
	if len(replay.CommittedEntries) != len(suffix) {
		t.Fatalf("expected three commands to replay, got %d", len(replay.CommittedEntries))
	}
	// As in runLoop, Advance hands off to a separate apply path. Pause
	// that handoff and withhold the ReadIndex response at the transport.
	rn.node.Advance()
	snapshotStep(t, rn, &raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), Term: proto.Uint64(2), Commit: proto.Uint64(7)})
	rn.node.Advance()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := reopened.Range(ctx, &pb.RangeRequest{Key: []byte("cold")})
		done <- err
	}()
	read := snapshotReady(t, rn)
	if len(read.Messages) != 1 || read.Messages[0].GetType() != raftpb.MsgReadIndex || read.Messages[0].GetTo() != 3 {
		t.Fatalf("expected ReadIndex to leader, got %v", read.Messages)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("linearizable read without a witness returned %v", err)
	}
	rn.node.Advance()
	if !rn.applyCommittedEntries(replay.CommittedEntries) {
		t.Fatal("WAL replay failed")
	}
	checkBoundHistory(t, reopened, 0, 4, 7)
	rn.finishCompactLog(7, rn.confState, false)
	cut(reopened)

	durable := open()
	defer durable.Stop()
	checkSnapshotLog(t, durable, 2, 7, 7, nil)
	checkBoundHistory(t, durable, 0, 4, 7)
}
