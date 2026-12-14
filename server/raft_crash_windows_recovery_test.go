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
	"encoding/json"
	"errors"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/wire"
	"github.com/ameukam/x-etcd/mvcc"
	"github.com/ameukam/x-etcd/storage"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Contract: one follower-originated Put, two voters, one follower power cut.
// Recovery.tla predicts no isolated replay beyond saved commit or the durable
// marker, and exactly one mutation once commitment is known. A split marker,
// premature success, speculative replay, missing acknowledged value after a
// witness, or duplicate revision falsifies the corresponding checkpoint.
// We hand-drive real Ready/message boundaries, not runLoop, sockets, a process
// kill or a filesystem. Batch(nil) selects a flush on the test power-loss model.
func TestRaftCrashWindows(t *testing.T) {
	put := crashImage{Through: 1, Rev: 1, Val: 10}
	for _, want := range []crashCut{
		{Cut: "before_sync", Phase: "idle"},
		{Cut: "synced", Synced: 1, Phase: "idle"},
		{Cut: "replicated", Synced: 1, Phase: "idle"},
		{Cut: "committed", Synced: 1, Committed: 1, Phase: "idle", Witness: true, Final: put},
		{Cut: "saved", Synced: 1, Committed: 1, Saved: 1, Phase: "idle", Known: 1, Local: put, Final: put},
		{Cut: "staged", Synced: 1, Committed: 1, Phase: "batch", Witness: true, Final: put},
		{Cut: "published", Synced: 1, Committed: 1, Phase: "reply", Live: put, Witness: true, Final: put},
		{Cut: "acknowledged", Synced: 1, Committed: 1, Phase: "idle", Ack: 1, Live: put, Witness: true, Final: put},
		{Cut: "durable", Synced: 1, Committed: 1, Saved: 1, Phase: "idle", Ack: 1, Live: put, Disk: put, Known: 1, Local: put, Final: put},
	} {
		t.Run(want.Cut, func(t *testing.T) {
			got := observeCrashCut(t, want.Cut)
			data, err := json.Marshal(got)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("RECOVERY_CUT %s", data)
			if got != want {
				t.Fatalf("unexpected recovery cut: got %+v, want %+v", got, want)
			}
		})
	}
}

type crashImage struct {
	Through uint64 `json:"through"`
	Rev     int64  `json:"rev"`
	Val     int    `json:"val"`
}

type crashCut struct {
	Cut       string     `json:"cut"`
	Synced    uint64     `json:"synced"`
	Committed uint64     `json:"committed"`
	Saved     uint64     `json:"saved"`
	Phase     string     `json:"phase"`
	Ack       int64      `json:"ack"`
	Live      crashImage `json:"live"`
	Disk      crashImage `json:"disk"`
	Known     uint64     `json:"known"`
	Local     crashImage `json:"local"`
	Witness   bool       `json:"witness"`
	Final     crashImage `json:"final"`
}

// Observe the raw marker and record count as well as the MVCC read. Normalize
// away the genesis snapshot, election no-op and initial empty revision (1).
func readCrashImage(t *testing.T, st *mvcc.Store, base uint64) crashImage {
	t.Helper()
	res, rev, err := st.Range(&pb.RangeRequest{Key: []byte("k")})
	if err != nil {
		t.Fatal(err)
	}
	marker := checkReplayState(t, st.Backend(), len(res.Kvs))
	image := crashImage{Through: marker - base, Rev: rev - 1}
	if len(res.Kvs) != 0 {
		kv := res.Kvs[0]
		if len(res.Kvs) != 1 || string(kv.Key) != "k" || string(kv.Value) != "10" || kv.CreateRevision != 2 || kv.ModRevision != rev || kv.Version != 1 {
			t.Fatalf("unexpected Put at revision %d: %+v", rev, res.Kvs)
		}
		image.Val = 10
	}
	return image
}

type crashBackend struct {
	*powerLossBackend
	beforeBatch func()
}

func (b *crashBackend) BatchNoSync(ops []storage.WriteOp) error {
	if b.beforeBatch != nil {
		b.beforeBatch()
	}
	return b.powerLossBackend.BatchNoSync(ops)
}

type crashPeer struct {
	*raftNode
	raw *raft.RawNode
}

func openCrashPeer(t *testing.T, id uint64, be *crashBackend) crashPeer {
	t.Helper()
	st, err := mvcc.Open(be)
	if err != nil {
		t.Fatal(err)
	}
	st.SetAsyncApply(true)
	rn := &raftNode{id: id, server: &Server{backend: be, store: st}, pending: make(map[requestID]chan applyResult), propCh: make(chan propReq)}
	ms, _, applied, _, ok, err := recoverRaftStorage(be)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		// Bootstrap a known voting set; all later entries come from Raft.
		snap := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(1), Term: proto.Uint64(1), ConfState: &raftpb.ConfState{Voters: []uint64{1, 2}},
		}}
		hs := &raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(1)}
		if err := rn.persistReady(raft.Ready{Snapshot: snap, HardState: hs}); err != nil {
			t.Fatal(err)
		}
		if !rn.applySnapshot(snap) {
			t.Fatal("could not install genesis snapshot")
		}
		ms, _, applied, _, _, err = recoverRaftStorage(be)
		if err != nil {
			t.Fatal(err)
		}
	}
	rn.storage = &raftStorage{MemoryStorage: ms}
	rn.appliedIndex.Store(applied)
	hs, _, err := ms.InitialState()
	if err != nil {
		t.Fatal(err)
	}
	rn.savedTerm, rn.savedVote = hs.GetTerm(), hs.GetVote()
	raw, err := raft.NewRawNode(&raft.Config{
		ID: id, Storage: rn.storage, Applied: applied, ElectionTick: 10, HeartbeatTick: 1,
		MaxSizePerMsg: 4 << 20, MaxInflightMsgs: 256, PreVote: true, CheckQuorum: true, Logger: &discardRaftLogger{},
	})
	if err != nil {
		t.Fatal(err)
	}
	return crashPeer{rn, raw}
}

func (p crashPeer) advance(t *testing.T, rd raft.Ready) {
	t.Helper()
	if !raft.IsEmptyHardState(rd.HardState) {
		if err := p.storage.SetHardState(rd.HardState); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.storage.Append(rd.Entries); err != nil {
		t.Fatal(err)
	}
	if !p.applyCommittedEntries(rd.CommittedEntries) {
		t.Fatal("committed entry failed to apply")
	}
	p.raw.Advance(rd)
}

func (p crashPeer) deliver(t *testing.T, rd raft.Ready) {
	t.Helper()
	for _, msg := range rd.Messages {
		if msg.GetTo() != p.id {
			t.Fatalf("unexpected destination: %v", msg)
		}
		if err := p.raw.Step(msg); err != nil {
			t.Fatal(err)
		}
	}
}

// Process a single Ready, handing its messages to the other voter.
func (p crashPeer) send(t *testing.T, to crashPeer) {
	t.Helper()
	if !p.raw.HasReady() {
		t.Fatalf("no Ready on member %d", p.id)
	}
	rd := p.raw.Ready()
	if err := p.persistReady(rd); err != nil {
		t.Fatal(err)
	}
	p.advance(t, rd)
	to.deliver(t, rd)
}

func observeCrashCut(t *testing.T, cut string) crashCut {
	t.Helper()
	be := &crashBackend{powerLossBackend: newPowerLossBackend()}
	leader := openCrashPeer(t, 1, &crashBackend{powerLossBackend: newPowerLossBackend()})
	peer := openCrashPeer(t, 2, be)
	if err := leader.raw.Campaign(); err != nil {
		t.Fatal(err)
	}
	for i := 0; leader.raw.HasReady() || peer.raw.HasReady(); i++ {
		if i == 16 {
			t.Fatal("election did not settle")
		}
		if leader.raw.HasReady() {
			leader.send(t, peer)
		}
		if peer.raw.HasReady() {
			peer.send(t, leader)
		}
	}
	base := peer.appliedIndex.Load()
	if base != 2 || leader.raw.BasicStatus().Lead != leader.id || leader.appliedIndex.Load() != base {
		t.Fatal("expected both voters to have applied the election no-op")
	}
	if err := be.Batch(nil); err != nil {
		t.Fatal(err)
	}
	payload, err := wire.Marshal(&pb.PutRequest{Key: []byte("k"), Value: []byte("10")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan applyResult, 1)
	go func() {
		res, err := peer.propose(ctx, raftOpPut, payload)
		res.err = err
		done <- res
	}()
	var req propReq
	select {
	case req = <-peer.propCh:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	req.err <- peer.raw.Propose(req.raw)
	peer.send(t, leader) // forwarded proposal
	leader.send(t, peer) // append, before the follower's persistence
	got := crashCut{Cut: cut, Phase: "idle"}
	// Unwind the producer synchronously, including inside ApplyBatch. Never
	// resume that store or send a delayed reply after discarding the image.
	type interrupted struct{}
	stop := func(name string) {
		if cut == name {
			panic(interrupted{})
		}
	}
	func() {
		defer func() {
			if r := recover(); r != nil && r != (interrupted{}) {
				panic(r)
			}
		}()
		appendRD := peer.raw.Ready()
		if len(appendRD.Entries) != 1 || !bytes.Equal(appendRD.Entries[0].Data, req.raw) {
			t.Fatal("missing forwarded Put in follower Ready")
		}
		stop("before_sync")
		if err := peer.persistReady(appendRD); err != nil {
			t.Fatal(err)
		}
		stop("synced")
		peer.advance(t, appendRD)
		if len(appendRD.Messages) != 1 || appendRD.Messages[0].GetType() != raftpb.MsgAppResp || appendRD.Messages[0].GetIndex() != base+1 {
			t.Fatalf("expected replication response for Put: %v", appendRD.Messages)
		}
		stop("replicated") // quorum bytes, response not delivered to leader
		leader.deliver(t, appendRD)
		leader.send(t, peer)
		commitRD := peer.raw.Ready()
		if commitRD.HardState.GetCommit() != base+1 || len(commitRD.CommittedEntries) != 1 {
			t.Fatal("follower did not receive committed Put")
		}
		if err := peer.persistReady(commitRD); err != nil {
			t.Fatal(err)
		}
		stop("committed") // commit-only update, not necessarily durable
		if cut == "saved" {
			if err := be.Batch(nil); err != nil {
				t.Fatal(err)
			}
			stop("saved")
		}
		be.beforeBatch = func() { got.Phase = "batch"; stop("staged") }
		peer.server.store.SetCommitHook(func(_ int64, _ []mvcc.Event) { got.Phase = "reply"; stop("published") })
		peer.advance(t, commitRD)
		res := <-done
		if _, ok := res.resp.(*pb.PutResponse); !ok || res.err != nil || res.rev != 2 {
			t.Fatalf("unexpected Put response: %+v", res)
		}
		got.Phase, got.Ack = "idle", res.rev-1
		stop("acknowledged")
		if err := be.Batch(nil); err != nil {
			t.Fatal(err)
		}
		stop("durable")
		t.Fatal("cut not reached")
	}()
	if got.Ack == 0 {
		peer.mu.Lock()
		waiting := len(peer.pending)
		peer.mu.Unlock()
		cancel()
		if res := <-done; waiting != 1 || !errors.Is(res.err, context.Canceled) {
			t.Fatalf("premature resolution: waiting=%d response=%+v", waiting, res)
		}
	}
	got.Committed = leader.raw.BasicStatus().GetCommit() - base
	got.Live = readCrashImage(t, peer.server.store, base)
	be.beforeBatch = nil
	be.SimulatePowerLoss()
	var hs raftpb.HardState
	raw, ok, err := be.Get(keyRaftHardState)
	if err != nil || !ok {
		t.Fatalf("missing durable HardState: %v", err)
	}
	if err := proto.Unmarshal(raw, &hs); err != nil {
		t.Fatal(err)
	}
	got.Saved = hs.GetCommit() - base
	restarted := openCrashPeer(t, 2, be)
	got.Disk = readCrashImage(t, restarted.server.store, base)
	last, err := restarted.storage.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	got.Synced = last - base
	if last > base {
		ents, err := restarted.storage.Entries(base+1, last+1, 4<<20)
		if err != nil || len(ents) != 1 || !bytes.Equal(ents[0].Data, req.raw) {
			t.Fatalf("durable log does not contain original Put: %v, %v", ents, err)
		}
	}
	got.Known = restarted.raw.BasicStatus().GetCommit() - base
	if restarted.raw.HasReady() {
		rd := restarted.raw.Ready()
		if err := restarted.persistReady(rd); err != nil {
			t.Fatal(err)
		}
		restarted.advance(t, rd)
	}
	got.Local = readCrashImage(t, restarted.server.store, base)
	if got.Known < got.Committed {
		// A real heartbeat from the surviving leader, not a manufactured
		// HardState or direct application of the locally synced suffix.
		leader.raw.Tick()
		leader.send(t, restarted)
		restarted.send(t, leader)
		got.Witness = true
	}
	got.Final = readCrashImage(t, restarted.server.store, base)
	return got
}
