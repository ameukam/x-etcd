package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/wire"
	"github.com/ameukam/x-etcd/mvcc"
	"github.com/ameukam/x-etcd/storage"
	"github.com/golang/snappy"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestHandlePeerConnFrameLimits(t *testing.T) {
	// rn.node is intentionally nil: any frame that slips past validation panics on Step.
	rn := &raftNode{}

	runCase := func(name string, writeFn func(c net.Conn)) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			c1, c2 := net.Pipe()
			done := make(chan struct{})
			go func() {
				defer close(done)
				rn.handlePeerConn(c2)
			}()
			_ = c1.SetDeadline(time.Now().Add(2 * time.Second))
			writeFn(c1)
			// Expect connection drop (EOF/closed), never ack byte 1.
			var ack [1]byte
			n, err := c1.Read(ack[:])
			_ = c1.Close()
			if err == nil && n > 0 {
				t.Fatalf("%s: expected connection close without ack, got byte %d", name, ack[0])
			}
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatalf("%s: handlePeerConn did not exit", name)
			}
		})
	}

	writeU32 := func(c net.Conn, v uint32) {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], v)
		_, _ = c.Write(b[:])
	}

	runCase("oversized_single_frame", func(c net.Conn) {
		writeU32(c, maxSingleFrame+1)
	})

	runCase("zero_single_frame", func(c net.Conn) {
		writeU32(c, 0)
	})

	runCase("empty_chunked_frame", func(c net.Conn) {
		writeU32(c, chunkedFrameMagic)
		writeU32(c, 0)
	})

	runCase("oversized_chunk", func(c net.Conn) {
		writeU32(c, chunkedFrameMagic)
		writeU32(c, maxChunkSize+1)
	})

	origTotal := maxChunkedTotal
	maxChunkedTotal = 16
	runCase("oversized_chunked_total", func(c net.Conn) {
		writeU32(c, chunkedFrameMagic)
		writeU32(c, 10)
		_, _ = c.Write(make([]byte, 10))
		writeU32(c, 10) // 10+10 > 16 must reject before reading second chunk
	})
	maxChunkedTotal = origTotal
	runCase("invalid_protobuf_chunked_no_ack", func(c net.Conn) {
		writeU32(c, chunkedFrameMagic)
		bad := []byte{0xff, 0xff, 0xff, 0xff, 0xff}
		writeU32(c, uint32(len(bad)))
		_, _ = c.Write(bad)
		writeU32(c, 0)
	})
}

type failOnNthBatchBackend struct {
	storage.Backend
	calls  int
	failAt int
}

func (f *failOnNthBatchBackend) Batch(ops []storage.WriteOp) error {
	f.calls++
	if f.calls == f.failAt {
		return errors.New("injected crash before non-KV sub-command")
	}
	return f.Backend.Batch(ops)
}

// Probe the actual MVCC keyspace and applied marker with the same oracle
// before the power cut, on the raw cut image and after isolated replay.
func checkReplayState(t *testing.T, be storage.Backend, wantRecords int) uint64 {
	t.Helper()
	count := 0
	if err := be.Scan([]byte("m/"), []byte("m0"), 0, func(_, _ []byte) bool {
		count++
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if count != wantRecords {
		t.Fatalf("found %d persisted MVCC records, want %d", count, wantRecords)
	}
	raw, found, err := be.Get(keyRaftApplied)
	if err != nil || !found || len(raw) != 8 {
		t.Fatalf("read applied marker: found=%v data=%x err=%v", found, raw, err)
	}
	applied := binary.LittleEndian.Uint64(raw)
	t.Logf("MVCC records=%d r/applied=%d", count, applied)
	return applied
}

func TestRaftReplayDoesNotCompleteNewRequest(t *testing.T) {
	// Stop at the transport boundary. Both requests are the first request
	// on member 1, but only the second invocation is still waiting.
	newNode := func() *raftNode {
		be := storage.NewMemory()
		store, err := mvcc.Open(be)
		if err != nil {
			t.Fatal(err)
		}
		return &raftNode{
			id:      1,
			server:  &Server{backend: be, store: store},
			pending: make(map[requestID]chan applyResult),
			propCh:  make(chan propReq),
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	submit := func(ctx context.Context, rn *raftNode, key string) ([]byte, <-chan applyResult) {
		t.Helper()
		payload, err := wire.Marshal(&pb.PutRequest{Key: []byte(key), Value: []byte("value")})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan applyResult, 1)
		go func() {
			res, err := rn.propose(ctx, raftOpPut, payload)
			res.err = err
			done <- res
		}()
		select {
		case p := <-rn.propCh:
			p.err <- nil
			return p.raw, done
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return nil, nil
		}
	}

	before, stop := context.WithCancel(ctx)
	old, abandoned := submit(before, newNode(), "old")
	stop()
	if res := <-abandoned; !errors.Is(res.err, context.Canceled) {
		t.Fatalf("old caller: %v", res.err)
	}
	restarted := newNode()
	current, result := submit(ctx, restarted, "new")
	// First replay the old committed Put, then commit the new one. The
	// returned revision must name the new value, never the older result.
	for i, data := range [][]byte{old, current} {
		entry := &raftpb.Entry{Index: proto.Uint64(uint64(i + 1)), Type: raftpb.EntryNormal.Enum(), Data: data}
		if !restarted.applyCommittedEntries([]*raftpb.Entry{entry}) {
			t.Fatalf("could not apply entry %d", i+1)
		}
	}
	res := <-result
	got, _, err := restarted.server.store.Range(&pb.RangeRequest{Key: []byte("new")})
	if err != nil || len(got.Kvs) != 1 || res.err != nil {
		t.Fatalf("new Put: %v, stored value: %+v, read error: %v", res.err, got, err)
	}
	if res.rev != got.Kvs[0].ModRevision {
		t.Fatalf("new Put response revision %d does not identify its write at revision %d", res.rev, got.Kvs[0].ModRevision)
	}
}

func TestRaftCommandReplayCompatibility(t *testing.T) {
	payload, err := wire.Marshal(&pb.PutRequest{Key: []byte("k"), Value: []byte("v")})
	if err != nil {
		t.Fatal(err)
	}
	// The old decoder sees the v1 envelope and skips the token field.
	current := encodeRaftCommand(requestID{42}, raftOpPut, payload)
	var put pb.PutRequest
	if err := wire.Unmarshal(current[10:], &put); err != nil || string(put.Key) != "k" || string(put.Value) != "v" {
		t.Fatalf("old decoder did not recover the original Put: %v, %v", put, err)
	}
	legacy := append([]byte{1, 1, 0, 0, 1, 0, 0, 0, 0, 1}, payload...)
	for _, raw := range [][]byte{legacy, []byte(`{"id":42,"kind":1,"payload":"CgFrEgF2"}`)} {
		cmd, err := decodeRaftCommand(raw)
		if err != nil || cmd.Request != (requestID{}) || cmd.Kind != raftOpPut || !bytes.Equal(cmd.Payload, payload) {
			t.Fatalf("legacy command acquired a live token or changed payload: %+v, %v", cmd, err)
		}
	}
}

func TestApplyBatchedEntryNoPrematureAppliedIndex(t *testing.T) {
	// Build a mixed batch entry at index 7: [Put /a, LeaseGrant id=5, Put /b].
	// Inject a backend failure on the 2nd Batch call (LeaseGrant).
	// r/applied MUST NOT have been advanced to 7 during the 1st mid-entry KV flush!
	fb := &failOnNthBatchBackend{Backend: storage.NewMemory(), failAt: 2}
	st, err := mvcc.Open(fb)
	if err != nil {
		t.Fatalf("mvcc.Open: %v", err)
	}
	srv := &Server{backend: fb, store: st}
	lm, err := newLeaseManager(srv)
	if err != nil {
		t.Fatalf("newLeaseManager: %v", err)
	}
	srv.leases = lm
	rn := &raftNode{server: srv, pending: make(map[requestID]chan applyResult)}

	p1, _ := wire.Marshal(&pb.PutRequest{Key: []byte("/a"), Value: []byte("1")})
	lg, _ := wire.Marshal(&pb.LeaseGrantRequest{ID: 5, TTL: 30})
	p2, _ := wire.Marshal(&pb.PutRequest{Key: []byte("/b"), Value: []byte("2")})
	batchPayload := encodeRaftBatch([][]byte{
		encodeRaftCommand(requestID{1}, raftOpPut, p1),
		encodeRaftCommand(requestID{2}, raftOpLeaseGrant, lg),
		encodeRaftCommand(requestID{3}, raftOpPut, p2),
	})
	idx := uint64(7)
	ent := &raftpb.Entry{Index: &idx, Type: raftpb.EntryNormal.Enum(), Data: batchPayload}

	if ok := rn.applyCommittedEntries([]*raftpb.Entry{ent}); ok {
		t.Fatalf("expected applyCommittedEntries to halt on injected backend error")
	}
	if raw, found, err := fb.Get(keyRaftApplied); err != nil || found {
		t.Fatalf("r/applied was prematurely written mid-entry! found=%v raw=%x err=%v", found, raw, err)
	}
	if rn.appliedIndex.Load() != 0 {
		t.Fatalf("in-memory appliedIndex prematurely advanced to %d", rn.appliedIndex.Load())
	}
}

func freeLocalPeerAddr(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	l, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

// TestRaftApplyLoopDecoupledFromHeartbeats verifies that a 600ms stall inside MVCC apply
// (2x the 300ms election timeout) does NOT starve Raft heartbeats or trigger a leader change.
func TestRaftApplyLoopDecoupledFromHeartbeats(t *testing.T) {
	peers := make([]Peer, 3)
	for i := range 3 {
		peers[i] = Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("decouple-n%d", i+1),
			PeerAddr: freeLocalPeerAddr(t),
		}
	}
	cfgs := make([]Config, 3)
	for i := range 3 {
		cfgs[i] = Config{
			Name:                  peers[i].Name,
			ListenAddr:            "127.0.0.1:0",
			PeerAddr:              peers[i].PeerAddr,
			InitialCluster:        peers,
			ClusterID:             303,
			MemberID:              peers[i].ID,
			Backend:               storage.Config{Type: "memory"},
			RaftHeartbeatInterval: 30 * time.Millisecond,
			RaftElectionTimeout:   300 * time.Millisecond,
		}
	}
	nodes, err := StartCluster(cfgs)
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	defer func() {
		for _, n := range nodes {
			_ = n.Stop()
		}
	}()

	var leader *Server
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && leader == nil {
		for _, n := range nodes {
			if n.raft != nil && n.raft.leader.Load() == n.cfg.MemberID {
				leader = n
				break
			}
		}
		if leader == nil {
			time.Sleep(25 * time.Millisecond)
		}
	}
	if leader == nil {
		t.Fatalf("no leader elected")
	}
	leaderID := leader.cfg.MemberID
	beforeChanges := make([]uint64, len(nodes))
	for i, n := range nodes {
		beforeChanges[i] = n.RaftLeaderChanges()
	}

	// Inject a 600ms stall inside applyLoop on the leader — double the 300ms election timeout.
	var stalled atomic.Bool
	leader.store.SetWatchActiveFn(func() bool { return true })
	leader.store.SetCommitHook(func(rev int64, events []mvcc.Event) {
		for _, ev := range events {
			if ev.Kv != nil && string(ev.Kv.Key) == "/stall-trigger" && stalled.CompareAndSwap(false, true) {
				time.Sleep(600 * time.Millisecond)
			}
		}
		leader.watches.Notify(rev, events)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Trigger the 600ms stall AND simultaneously pump 100 concurrent writes so any bounded
	// applyCh (like the old cap-64 channel) would block runLoop if not non-blocking.
	errCh := make(chan error, 101)
	go func() {
		_, perr := leader.Put(ctx, &pb.PutRequest{Key: []byte("/stall-trigger"), Value: []byte("ok")})
		errCh <- perr
	}()
	time.Sleep(30 * time.Millisecond)
	for i := range 100 {
		go func(idx int) {
			_, perr := leader.Put(ctx, &pb.PutRequest{Key: fmt.Appendf(nil, "/flood/%03d", idx), Value: []byte("v")})
			errCh <- perr
		}(i)
	}
	for range 101 {
		if perr := <-errCh; perr != nil {
			t.Fatalf("Put during apply stall failed: %v", perr)
		}
	}
	if !stalled.Load() {
		t.Fatalf("expected commit hook stall to fire")
	}
	// Let two more heartbeat intervals pass to make sure no delayed election happens.
	time.Sleep(150 * time.Millisecond)
	for i, n := range nodes {
		if got := n.RaftLeaderChanges(); got != beforeChanges[i] {
			t.Fatalf("node %d experienced spurious leader change during 600ms apply stall + 100-write flood: before=%d after=%d", i+1, beforeChanges[i], got)
		}
		if cur := n.raft.leader.Load(); cur != leaderID {
			t.Fatalf("node %d leader changed from %d to %d during apply stall", i+1, leaderID, cur)
		}
	}
}

// TestRaftCrashRecoveryMidSnapshotRestore verifies recovery when a follower crashes after
// persistReady writes a full MsgSnap to r/snap before applyLoop finishes RestoreSnapshot.
func TestRaftCrashRecoveryMidSnapshotRestore(t *testing.T) {
	srcBe, err := storage.Open(storage.Config{Type: "pebble", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open src: %v", err)
	}
	srcStore, err := mvcc.Open(srcBe)
	if err != nil {
		t.Fatalf("mvcc src: %v", err)
	}
	if _, _, err := srcStore.Put(&pb.PutRequest{Key: []byte("/recovered/k1"), Value: []byte("v1")}); err != nil {
		t.Fatalf("put: %v", err)
	}
	var snapBuf bytes.Buffer
	if err := srcStore.SnapshotMVCC(&snapBuf); err != nil {
		t.Fatalf("SnapshotMVCC: %v", err)
	}
	_ = srcBe.Close()

	dstDir := t.TempDir()
	dstBe, err := storage.Open(storage.Config{Type: "pebble", Dir: dstDir})
	if err != nil {
		t.Fatalf("open dst: %v", err)
	}
	snapIdx := uint64(50)
	snapTerm := uint64(3)
	fullSnap := &raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(snapIdx),
			Term:      proto.Uint64(snapTerm),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
		},
		Data: snapBuf.Bytes(),
	}
	rawSnap, err := proto.Marshal(fullSnap)
	if err != nil {
		t.Fatalf("marshal snap: %v", err)
	}
	var appliedBuf [8]byte
	binary.LittleEndian.PutUint64(appliedBuf[:], 10) // crash before r/applied reached 50
	if err := dstBe.Batch([]storage.WriteOp{
		{Type: storage.OpPut, Key: keyRaftSnapshot, Value: rawSnap},
		{Type: storage.OpPut, Key: keyRaftApplied, Value: appliedBuf[:]},
	}); err != nil {
		t.Fatalf("seed crash state: %v", err)
	}
	_ = dstBe.Close()

	peerAddr := freeLocalPeerAddr(t)
	srv, err := New(Config{
		Name:       "crash-n1",
		ListenAddr: "127.0.0.1:0",
		PeerAddr:   peerAddr,
		InitialCluster: []Peer{
			{ID: 1, Name: "crash-n1", PeerAddr: peerAddr},
			{ID: 2, Name: "crash-n2", PeerAddr: freeLocalPeerAddr(t)},
			{ID: 3, Name: "crash-n3", PeerAddr: freeLocalPeerAddr(t)},
		},
		ClusterID: 304,
		MemberID:  1,
		Backend:   storage.Config{Type: "pebble", Dir: dstDir},
	})
	if err != nil {
		t.Fatalf("New recovery failed: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	rr, _, err := srv.store.Range(&pb.RangeRequest{Key: []byte("/recovered/k1"), Serializable: true})
	if err != nil || len(rr.Kvs) != 1 || string(rr.Kvs[0].Value) != "v1" {
		t.Fatalf("expected /recovered/k1=v1 after mid-snapshot crash recovery, got err=%v kvs=%+v", err, rr.Kvs)
	}
	if got := srv.raft.appliedIndex.Load(); got != snapIdx {
		t.Fatalf("appliedIndex=%d, want %d", got, snapIdx)
	}
	rawAfter, ok, err := srv.backend.Get(keyRaftSnapshot)
	if err != nil || !ok {
		t.Fatalf("r/snap missing after recovery: ok=%v err=%v", ok, err)
	}
	var metaAfter raftpb.Snapshot
	if err := proto.Unmarshal(rawAfter, &metaAfter); err != nil {
		t.Fatalf("unmarshal r/snap after recovery: %v", err)
	}
	if len(metaAfter.Data) != 0 {
		t.Fatalf("expected metadata-only r/snap after recovery, got %d data bytes", len(metaAfter.Data))
	}
}

// powerLossBackend wraps storage.MemoryBackend and tracks a separate durable snapshot
// updated ONLY on Batch (Sync), while BatchNoSync writes ONLY to volatile live state.
// SimulatePowerLoss discards all unsynced BatchNoSync writes, modeling hard power loss.
type powerLossBackend struct {
	mu          sync.Mutex
	live        map[string][]byte
	durable     map[string][]byte
	noSyncCalls atomic.Int64
	syncCalls   atomic.Int64
}

func newPowerLossBackend() *powerLossBackend {
	return &powerLossBackend{
		live:    make(map[string][]byte),
		durable: make(map[string][]byte),
	}
}

func (*powerLossBackend) Name() string { return "test-powerloss" }

func (p *powerLossBackend) Get(key []byte) ([]byte, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	v, ok := p.live[string(key)]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), v...), true, nil
}

func (p *powerLossBackend) applyOpsLocked(m map[string][]byte, ops []storage.WriteOp) {
	for _, op := range ops {
		if op.Type == storage.OpDelete {
			delete(m, string(op.Key))
		} else {
			m[string(op.Key)] = append([]byte(nil), op.Value...)
		}
	}
}

// Batch simulates an fsync'd WAL commit: flushes all prior volatile writes + ops into durable state.
func (p *powerLossBackend) Batch(ops []storage.WriteOp) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.applyOpsLocked(p.live, ops)
	p.durable = make(map[string][]byte, len(p.live))
	for k, v := range p.live {
		p.durable[k] = append([]byte(nil), v...)
	}
	p.syncCalls.Add(1)
	return nil
}

// BatchNoSync writes ONLY to volatile live state; lost on SimulatePowerLoss until a subsequent Batch.
func (p *powerLossBackend) BatchNoSync(ops []storage.WriteOp) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.applyOpsLocked(p.live, ops)
	p.noSyncCalls.Add(1)
	return nil
}

func (p *powerLossBackend) SimulatePowerLoss() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.live = make(map[string][]byte, len(p.durable))
	for k, v := range p.durable {
		p.live[k] = append([]byte(nil), v...)
	}
}

func (p *powerLossBackend) Scan(start, end []byte, limit int, fn func(key, val []byte) bool) error {
	p.mu.Lock()
	snap := make(map[string][]byte, len(p.live))
	maps.Copy(snap, p.live)
	p.mu.Unlock()
	// Collect and sort keys to match storage.Backend ordered Scan contract.
	keys := make([]string, 0, len(snap))
	for k := range snap {
		kb := []byte(k)
		if len(start) > 0 && bytes.Compare(kb, start) < 0 {
			continue
		}
		if len(end) > 0 && bytes.Compare(kb, end) >= 0 {
			continue
		}
		keys = append(keys, k)
	}
	// Insertion/sort via standard slice sort.
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	n := 0
	for _, k := range keys {
		if !fn([]byte(k), append([]byte(nil), snap[k]...)) {
			break
		}
		n++
		if limit > 0 && n >= limit {
			break
		}
	}
	return nil
}

func (*powerLossBackend) Snapshot(io.Writer) error { return nil }
func (p *powerLossBackend) Size() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return int64(len(p.live))
}
func (*powerLossBackend) Close() error { return nil }

var (
	powerLossRegMu sync.Mutex
	powerLossReg   = map[string]*powerLossBackend{}
)

func init() {
	storage.Register("test-powerloss", func(cfg storage.Config) (storage.Backend, error) {
		powerLossRegMu.Lock()
		defer powerLossRegMu.Unlock()
		be, ok := powerLossReg[cfg.Dir]
		if !ok {
			be = newPowerLossBackend()
			powerLossReg[cfg.Dir] = be
		}
		return be, nil
	})
}

// TestRaftPowerLossDropsUnsyncedMVCCAndReplaysCleanly simulates hard power loss right after
// acknowledged Put/Txn/Lease/Auth writes, discarding ALL unsynced BatchNoSync MVCC + r/applied
// + commit-only HardState writes, and verifies full cluster restart recovers every acked write
// cleanly from synced Raft WAL entries (r/e/*).
func TestRaftPowerLossDropsUnsyncedMVCCAndReplaysCleanly(t *testing.T) {
	peers := make([]Peer, 3)
	dirs := make([]string, 3)
	for i := range 3 {
		peers[i] = Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("pl-n%d", i+1),
			PeerAddr: freeLocalPeerAddr(t),
		}
		dirs[i] = fmt.Sprintf("%s-n%d", t.Name(), i+1)
	}
	defer func() {
		powerLossRegMu.Lock()
		for _, d := range dirs {
			delete(powerLossReg, d)
		}
		powerLossRegMu.Unlock()
	}()
	makeCfgs := func() []Config {
		cfgs := make([]Config, 3)
		for i := range 3 {
			cfgs[i] = Config{
				Name:                  peers[i].Name,
				ListenAddr:            "127.0.0.1:0",
				PeerAddr:              peers[i].PeerAddr,
				InitialCluster:        peers,
				ClusterID:             405,
				MemberID:              peers[i].ID,
				Backend:               storage.Config{Type: "test-powerloss", Dir: dirs[i]},
				RaftHeartbeatInterval: 30 * time.Millisecond,
				RaftElectionTimeout:   300 * time.Millisecond,
			}
		}
		return cfgs
	}

	nodes, err := StartCluster(makeCfgs())
	if err != nil {
		t.Fatalf("StartCluster 1: %v", err)
	}
	var leader *Server
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && leader == nil {
		for _, n := range nodes {
			if n.raft != nil && n.raft.leader.Load() == n.cfg.MemberID {
				leader = n
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if leader == nil {
		t.Fatalf("no leader elected")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lr, err := leader.LeaseGrant(ctx, &pb.LeaseGrantRequest{TTL: 60})
	if err != nil {
		t.Fatalf("LeaseGrant: %v", err)
	}
	if _, err := leader.UserAdd(ctx, &pb.AuthUserAddRequest{Name: "alice", Password: "secret"}); err != nil {
		t.Fatalf("UserAdd: %v", err)
	}
	if _, err := leader.Put(ctx, &pb.PutRequest{Key: []byte("/pl/leased"), Value: []byte("attached"), Lease: lr.ID}); err != nil {
		t.Fatalf("Put leased: %v", err)
	}
	// Final Put happens AFTER LeaseGrant/UserAdd so its MVCC + r/applied + Commit-only HardState
	// are ONLY in BatchNoSync volatile state when power loss hits!
	if _, err := leader.Put(ctx, &pb.PutRequest{Key: []byte("/pl/final"), Value: []byte("must-survive")}); err != nil {
		t.Fatalf("Put final: %v", err)
	}

	// Stop nodes and immediately drop all unsynced BatchNoSync writes on ALL 3 nodes simultaneously.
	for _, n := range nodes {
		_ = n.Stop()
	}
	powerLossRegMu.Lock()
	bes := []*powerLossBackend{powerLossReg[dirs[0]], powerLossReg[dirs[1]], powerLossReg[dirs[2]]}
	powerLossRegMu.Unlock()
	for i, be := range bes {
		if be.noSyncCalls.Load() == 0 {
			t.Fatalf("node %d never invoked BatchNoSync", i+1)
		}
		be.SimulatePowerLoss()
	}

	// Restart entire 3-node cluster from durable-only state and verify every acked write replays cleanly.
	nodes2, err := StartCluster(makeCfgs())
	if err != nil {
		t.Fatalf("StartCluster 2 after power loss: %v", err)
	}
	defer func() {
		for _, n := range nodes2 {
			_ = n.Stop()
		}
	}()
	var leader2 *Server
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && leader2 == nil {
		for _, n := range nodes2 {
			if n.raft != nil && n.raft.leader.Load() == n.cfg.MemberID {
				leader2 = n
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if leader2 == nil {
		t.Fatalf("no leader elected after power loss")
	}

	rr, err := leader2.Range(ctx, &pb.RangeRequest{Key: []byte("/pl/final")})
	if err != nil || len(rr.Kvs) != 1 || string(rr.Kvs[0].Value) != "must-survive" {
		t.Fatalf("acked write /pl/final lost after simulated power loss: err=%v kvs=%+v", err, rr)
	}
	rr2, err := leader2.Range(ctx, &pb.RangeRequest{Key: []byte("/pl/leased")})
	if err != nil || len(rr2.Kvs) != 1 || string(rr2.Kvs[0].Value) != "attached" || rr2.Kvs[0].Lease != lr.ID {
		t.Fatalf("acked leased key lost after simulated power loss: err=%v kvs=%+v", err, rr2)
	}
	ul, err := leader2.UserList(ctx, &pb.AuthUserListRequest{})
	if err != nil || len(ul.Users) != 1 || ul.Users[0] != "alice" {
		t.Fatalf("auth user lost/duplicated after power loss: err=%v users=%+v", err, ul)
	}
}

// TestRaftSnappyEntryDecodeAndCorruptHalt verifies raftCmdSnappyMagic (0x03) compressed
// Raft entries decode and apply identically, while corrupt Snappy payloads fail-stop apply.
func TestRaftSnappyEntryDecodeAndCorruptHalt(t *testing.T) {
	mem := storage.NewMemory()
	st, err := mvcc.Open(mem)
	if err != nil {
		t.Fatalf("mvcc.Open: %v", err)
	}
	srv := &Server{backend: mem, store: st}
	rn := &raftNode{server: srv, pending: make(map[requestID]chan applyResult)}

	p1, _ := wire.Marshal(&pb.PutRequest{Key: []byte("/snappy/k1"), Value: bytes.Repeat([]byte("a"), 1024)})
	p2, _ := wire.Marshal(&pb.PutRequest{Key: []byte("/snappy/k2"), Value: bytes.Repeat([]byte("b"), 1024)})
	rawBatch := encodeRaftBatch([][]byte{
		encodeRaftCommand(requestID{1}, raftOpPut, p1),
		encodeRaftCommand(requestID{2}, raftOpPut, p2),
	})
	comp := append([]byte{raftCmdSnappyMagic}, snappy.Encode(nil, rawBatch)...)

	idx1 := uint64(1)
	if ok := rn.applyCommittedEntries([]*raftpb.Entry{{Index: &idx1, Type: raftpb.EntryNormal.Enum(), Data: comp}}); !ok {
		t.Fatalf("expected valid Snappy Raft batch to apply cleanly")
	}
	rr, _, err := st.Range(&pb.RangeRequest{Key: []byte("/snappy/k2"), Serializable: true})
	if err != nil || len(rr.Kvs) != 1 || len(rr.Kvs[0].Value) != 1024 {
		t.Fatalf("expected /snappy/k2 after Snappy batch apply, got err=%v kvs=%+v", err, rr)
	}

	idx2 := uint64(2)
	corrupt := []byte{raftCmdSnappyMagic, 0xff, 0xff, 0xff, 0xff}
	if ok := rn.applyCommittedEntries([]*raftpb.Entry{{Index: &idx2, Type: raftpb.EntryNormal.Enum(), Data: corrupt}}); ok {
		t.Fatalf("expected corrupt Snappy Raft entry to halt applyCommittedEntries")
	}
}

// TestRaftWALTornTailAndCompaction verifies CRC32C framing, torn-tail truncation on crash,
// term-change log overwrite, and segment compaction preserving HardState + Snapshot metadata.
func TestRaftWALTornTailAndCompaction(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft-wal")
	w, rep, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("openRaftWAL 1: %v", err)
	}
	if rep.hasState {
		t.Fatalf("expected empty replay on fresh WAL")
	}

	e1 := &raftpb.Entry{Index: proto.Uint64(1), Term: proto.Uint64(1), Data: []byte("one")}
	e2Old := &raftpb.Entry{Index: proto.Uint64(2), Term: proto.Uint64(1), Data: []byte("old-two")}
	e3Old := &raftpb.Entry{Index: proto.Uint64(3), Term: proto.Uint64(1), Data: []byte("old-three")}
	hs1 := &raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(1), Commit: proto.Uint64(1)}
	if err := w.Save(nil, []*raftpb.Entry{e1, e2Old, e3Old}, hs1, true); err != nil {
		t.Fatalf("Save 1: %v", err)
	}
	// Overwrite index 2 at term 2 (must drop stale index 3 from term 1).
	e2New := &raftpb.Entry{Index: proto.Uint64(2), Term: proto.Uint64(2), Data: []byte("new-two")}
	hs2 := &raftpb.HardState{Term: proto.Uint64(2), Vote: proto.Uint64(2), Commit: proto.Uint64(2)}
	if err := w.Save(nil, []*raftpb.Entry{e2New}, hs2, true); err != nil {
		t.Fatalf("Save 2: %v", err)
	}
	seg1Path := w.segPath(w.curSeq)
	tailOff := w.curSize
	if err := w.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	// Write torn tail bytes right at the logical end of seg1 simulating a mid-write crash.
	f, err := os.OpenFile(seg1Path, os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open seg1 for torn tail: %v", err)
	}
	_, _ = f.WriteAt([]byte{0x99, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe}, tailOff)
	_ = f.Close()

	w2, rep2, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("openRaftWAL 2 after torn tail: %v", err)
	}
	if !rep2.hasState || len(rep2.entries) != 2 {
		t.Fatalf("expected 2 entries after term overwrite + torn tail, got hasState=%v len=%d", rep2.hasState, len(rep2.entries))
	}
	if string(rep2.entries[1].Data) != "new-two" || rep2.entries[1].GetTerm() != 2 {
		t.Fatalf("unexpected entry[1]: %+v", rep2.entries[1])
	}
	if rep2.hardState.GetTerm() != 2 || rep2.hardState.GetVote() != 2 {
		t.Fatalf("unexpected hardState: %+v", rep2.hardState)
	}

	// Compact through index 2: must rotate segment, delete seg1, and retain snapshot + HardState.
	snap := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index:     proto.Uint64(2),
		Term:      proto.Uint64(2),
		ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
	}}
	if err := w2.Compact(snap, 2); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if _, statErr := os.Stat(seg1Path); !os.IsNotExist(statErr) {
		t.Fatalf("expected old segment %s to be deleted after Compact, statErr=%v", seg1Path, statErr)
	}
	_ = w2.Close()

	w3, rep3, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("openRaftWAL 3 after Compact: %v", err)
	}
	defer w3.Close()
	if rep3.snapshot == nil || rep3.snapshot.Metadata.GetIndex() != 2 || rep3.hardState.GetTerm() != 2 || len(rep3.entries) != 0 {
		t.Fatalf("unexpected replay after Compact: snap=%+v hs=%+v ents=%d", rep3.snapshot, rep3.hardState, len(rep3.entries))
	}
}

// TestRaftWALTwoSegmentTermOverwriteCompact verifies that rotating segments after a
// higher-index old term, overwriting at a lower index in a newer segment, and compacting
// at the lower index never deletes the newer overwrite segment while retaining the older one.
func TestRaftWALTwoSegmentTermOverwriteCompact(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft-wal-2seg")
	w, _, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("openRaftWAL: %v", err)
	}
	hs1 := &raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(1), Commit: proto.Uint64(2)}
	var segAEnts []*raftpb.Entry
	for i := uint64(1); i <= 10; i++ {
		segAEnts = append(segAEnts, &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(1), Data: fmt.Appendf(nil, "t1-%d", i)})
	}
	if err := w.Save(nil, segAEnts, hs1, false); err != nil {
		t.Fatalf("Save segA (NoSync): %v", err)
	}
	// Force segment rotation (must sync outgoing segA before opening segB).
	w.mu.Lock()
	w.curSize = walMaxSegmentBytes
	w.mu.Unlock()

	hs2 := &raftpb.HardState{Term: proto.Uint64(2), Vote: proto.Uint64(2), Commit: proto.Uint64(2)}
	if err := w.Save(nil, []*raftpb.Entry{{Index: proto.Uint64(2), Term: proto.Uint64(2), Data: []byte("t2-2")}}, hs2, true); err != nil {
		t.Fatalf("Save segB overwrite: %v", err)
	}
	snap := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index:     proto.Uint64(2),
		Term:      proto.Uint64(2),
		ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
	}}
	if err := w.Compact(snap, 2); err != nil {
		t.Fatalf("Compact at 2: %v", err)
	}
	_ = w.Close()

	w2, rep, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("reopen after 2-seg compact: %v", err)
	}
	defer w2.Close()
	if len(rep.entries) != 0 {
		t.Fatalf("stale term-1 entries resurrected across segment compaction: got %d entries (first=%+v)", len(rep.entries), rep.entries[0])
	}
	if rep.snapshot == nil || rep.snapshot.Metadata.GetIndex() != 2 {
		t.Fatalf("expected snapshot at index 2, got %+v", rep.snapshot)
	}
}

// TestRaftWALIncomingSnapshotResetsLogSuffix verifies that an incoming MsgSnap (walRecSnapshot)
// discards stale uncommitted entries > snapIdx, whereas local Compact (walRecCompact) retains entries > snapIdx.
func TestRaftWALIncomingSnapshotResetsLogSuffix(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft-wal-snap-reset")
	w, _, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("openRaftWAL: %v", err)
	}
	// Write uncommitted entries 11..20 from an old term.
	var oldEnts []*raftpb.Entry
	for i := uint64(11); i <= 20; i++ {
		oldEnts = append(oldEnts, &raftpb.Entry{Index: proto.Uint64(i), Term: proto.Uint64(1), Data: fmt.Appendf(nil, "old-%d", i)})
	}
	if err := w.Save(nil, oldEnts, &raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(10)}, true); err != nil {
		t.Fatalf("Save old: %v", err)
	}
	// Incoming MsgSnap at index 15 (term 2) + new entry 16 (term 2).
	inSnap := &raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(15),
			Term:      proto.Uint64(2),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
		},
		Data: []byte("snap-payload"),
	}
	newEnt := &raftpb.Entry{Index: proto.Uint64(16), Term: proto.Uint64(2), Data: []byte("new-16")}
	if err := w.Save(inSnap, []*raftpb.Entry{newEnt}, &raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(15)}, true); err != nil {
		t.Fatalf("Save incoming snap: %v", err)
	}
	_ = w.Close()

	// Side 1: restart BEFORE Compact (mid-restore crash): must see only entry 16 (not old 17..20).
	w2, rep1, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("reopen 1: %v", err)
	}
	if rep1.snapshot == nil || rep1.snapshot.Metadata.GetIndex() != 15 || string(rep1.snapshot.Data) != "snap-payload" {
		t.Fatalf("unexpected snap 1: %+v", rep1.snapshot)
	}
	if len(rep1.entries) != 1 || rep1.entries[0].GetIndex() != 16 || string(rep1.entries[0].Data) != "new-16" {
		t.Fatalf("stale uncommitted 17..20 resurrected after incoming MsgSnap: %+v", rep1.entries)
	}

	// Side 2: Compact at 15 (after restore) + restart: must STILL retain new entry 16 and never resurrect 17..20.
	metaSnap := &raftpb.Snapshot{Metadata: proto.Clone(inSnap.Metadata).(*raftpb.SnapshotMetadata)}
	if err := w2.Compact(metaSnap, 15); err != nil {
		t.Fatalf("Compact at 15: %v", err)
	}
	_ = w2.Close()

	w3, rep2, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("reopen 2: %v", err)
	}
	defer w3.Close()
	if len(rep2.entries) != 1 || rep2.entries[0].GetIndex() != 16 || string(rep2.entries[0].Data) != "new-16" {
		t.Fatalf("expected only entry 16 after Compact at 15, got %+v", rep2.entries)
	}
}

// TestRaftWALAtomicReadyCutRevertsToPriorReady verifies that cutting a WAL segment mid-Ready
// (between MsgSnap and HardState) truncates the entire torn Ready back to the prior complete Ready.
func TestRaftWALAtomicReadyCutRevertsToPriorReady(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft-wal-cut-ready")
	w, _, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("openRaftWAL: %v", err)
	}
	priorHS := &raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(1), Commit: proto.Uint64(5)}
	if err := w.Save(nil, []*raftpb.Entry{{Index: proto.Uint64(5), Term: proto.Uint64(1), Data: []byte("prior")}}, priorHS, true); err != nil {
		t.Fatalf("Save prior: %v", err)
	}
	priorSize := w.curSize
	segPath := w.segPath(w.curSeq)

	// Write a second Ready containing BOTH MsgSnap (index 20) and HardState (commit 20).
	inSnap := &raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(20),
			Term:      proto.Uint64(2),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
		},
		Data: bytes.Repeat([]byte("S"), 4096),
	}
	nextHS := &raftpb.HardState{Term: proto.Uint64(2), Vote: proto.Uint64(2), Commit: proto.Uint64(20)}
	if err := w.Save(inSnap, nil, nextHS, true); err != nil {
		t.Fatalf("Save snap+hs: %v", err)
	}
	fullSize := w.curSize
	_ = w.Close()

	// Truncate right after the MsgSnap payload, cutting off the trailing HardState bytes!
	cutAt := fullSize - 10
	if cutAt <= priorSize {
		t.Fatalf("unexpected cut offset: prior=%d full=%d", priorSize, fullSize)
	}
	if err := os.Truncate(segPath, cutAt); err != nil {
		t.Fatalf("Truncate: %v", err)
	}

	w2, rep, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("reopen after mid-Ready cut: %v", err)
	}
	defer w2.Close()
	if rep.snapshot != nil {
		t.Fatalf("partial Ready leaked MsgSnap without its HardState: %+v", rep.snapshot.Metadata)
	}
	if rep.hardState == nil || rep.hardState.GetCommit() != 5 || rep.hardState.GetTerm() != 1 {
		t.Fatalf("expected rollback to prior Ready HardState(term=1,commit=5), got %+v", rep.hardState)
	}
	if len(rep.entries) != 1 || rep.entries[0].GetIndex() != 5 {
		t.Fatalf("expected prior entry 5 intact, got %+v", rep.entries)
	}
}

// TestRaftWALSyncOffsetAndStalePebbleRecovery verifies (a) real-file raftWAL entries persisted
// with syncWrite=true survive truncation to the last-synced offset (dropping any unsynced tail),
// and (b) newRaftNode on a real pebble Dir recovers a WAL snapshot + entries even when stale
// legacy r/e/* entries exist in Pebble.
func TestRaftWALSyncOffsetAndStalePebbleRecovery(t *testing.T) {
	// Part A: real-file truncation to last synced offset drops only unsynced tail.
	walDir := filepath.Join(t.TempDir(), "raft-wal")
	w, _, err := openRaftWAL(walDir)
	if err != nil {
		t.Fatalf("openRaftWAL: %v", err)
	}
	hs1 := &raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(1), Commit: proto.Uint64(2)}
	if err := w.Save(nil, []*raftpb.Entry{
		{Index: proto.Uint64(1), Term: proto.Uint64(1), Data: []byte("synced-1")},
		{Index: proto.Uint64(2), Term: proto.Uint64(1), Data: []byte("synced-2")},
	}, hs1, true); err != nil {
		t.Fatalf("Save synced: %v", err)
	}
	syncedOffset := w.curSize
	segPath := w.segPath(w.curSeq)

	// Unsynced commit-only HardState update (volatile) after last sync.
	hsUnsynced := &raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(1), Commit: proto.Uint64(99)}
	if err := w.Save(nil, nil, hsUnsynced, false); err != nil {
		t.Fatalf("Save unsynced: %v", err)
	}
	_ = w.Close()

	// Simulate power loss dropping everything after last f.Sync() offset.
	if err := os.Truncate(segPath, syncedOffset); err != nil {
		t.Fatalf("Truncate to syncedOffset: %v", err)
	}
	w2, rep, err := openRaftWAL(walDir)
	if err != nil {
		t.Fatalf("reopen after syncedOffset truncate: %v", err)
	}
	_ = w2.Close()
	if len(rep.entries) != 2 || string(rep.entries[1].Data) != "synced-2" {
		t.Fatalf("synced entries lost after truncate to syncedOffset: %+v", rep.entries)
	}
	if rep.hardState == nil || rep.hardState.GetCommit() != 2 {
		t.Fatalf("expected HardState commit=2 at syncedOffset, got %+v", rep.hardState)
	}

	// Part B: newRaftNode with real pebble Dir holding stale legacy r/e/* entries alongside
	// a newer raft-wal snapshot (index 30) + post-snapshot entry (index 31).
	srcBe, err := storage.Open(storage.Config{Type: "pebble", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open src pebble: %v", err)
	}
	srcStore, err := mvcc.Open(srcBe)
	if err != nil {
		t.Fatalf("mvcc src: %v", err)
	}
	if _, _, err := srcStore.Put(&pb.PutRequest{Key: []byte("/wal-snap/k1"), Value: []byte("from-wal-snap")}); err != nil {
		t.Fatalf("src Put: %v", err)
	}
	var snapBuf bytes.Buffer
	if err := srcStore.SnapshotMVCC(&snapBuf); err != nil {
		t.Fatalf("SnapshotMVCC: %v", err)
	}
	_ = srcBe.Close()

	nodeDir := t.TempDir()
	be, err := storage.Open(storage.Config{Type: "pebble", Dir: nodeDir})
	if err != nil {
		t.Fatalf("open node pebble: %v", err)
	}
	// Seed stale legacy r/e/* entries at indexes 1..25 and r/applied=10 in Pebble.
	var staleOps []storage.WriteOp
	for idx := uint64(1); idx <= 25; idx++ {
		rawEnt, _ := proto.Marshal(&raftpb.Entry{Index: proto.Uint64(idx), Term: proto.Uint64(1), Data: []byte("stale")})
		staleOps = append(staleOps, storage.WriteOp{Type: storage.OpPut, Key: raftEntryKey(idx), Value: rawEnt})
	}
	var appBuf [8]byte
	binary.LittleEndian.PutUint64(appBuf[:], 10)
	staleOps = append(staleOps, storage.WriteOp{Type: storage.OpPut, Key: keyRaftApplied, Value: appBuf[:]})
	if err := be.Batch(staleOps); err != nil {
		t.Fatalf("seed stale pebble: %v", err)
	}
	_ = be.Close()

	// Write newer snapshot (index 30) + entry 31 to <nodeDir>/raft-wal.
	nw, _, err := openRaftWAL(filepath.Join(nodeDir, "raft-wal"))
	if err != nil {
		t.Fatalf("open node raft-wal: %v", err)
	}
	walSnap := &raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(30),
			Term:      proto.Uint64(2),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2, 3}},
		},
		Data: snapBuf.Bytes(),
	}
	p31, _ := wire.Marshal(&pb.PutRequest{Key: []byte("/wal-snap/k2"), Value: []byte("post-snap-31")})
	ent31 := &raftpb.Entry{Index: proto.Uint64(31), Term: proto.Uint64(2), Type: raftpb.EntryNormal.Enum(), Data: encodeRaftCommand(requestID{31}, raftOpPut, p31)}
	hs31 := &raftpb.HardState{Term: proto.Uint64(2), Vote: proto.Uint64(1), Commit: proto.Uint64(31)}
	if err := nw.Save(walSnap, []*raftpb.Entry{ent31}, hs31, true); err != nil {
		t.Fatalf("nw.Save: %v", err)
	}
	_ = nw.Close()

	peerAddr := freeLocalPeerAddr(t)
	srv, err := New(Config{
		Name:       "wal-rec-n1",
		ListenAddr: "127.0.0.1:0",
		PeerAddr:   peerAddr,
		InitialCluster: []Peer{
			{ID: 1, Name: "wal-rec-n1", PeerAddr: peerAddr},
			{ID: 2, Name: "wal-rec-n2", PeerAddr: freeLocalPeerAddr(t)},
			{ID: 3, Name: "wal-rec-n3", PeerAddr: freeLocalPeerAddr(t)},
		},
		ClusterID: 406,
		MemberID:  1,
		Backend:   storage.Config{Type: "pebble", Dir: nodeDir},
	})
	if err != nil {
		t.Fatalf("New with raft-wal + stale pebble failed: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	rr, _, err := srv.store.Range(&pb.RangeRequest{Key: []byte("/wal-snap/k1"), Serializable: true})
	if err != nil || len(rr.Kvs) != 1 || string(rr.Kvs[0].Value) != "from-wal-snap" {
		t.Fatalf("expected /wal-snap/k1 restored from WAL snapshot, got err=%v kvs=%+v", err, rr)
	}
	if got := srv.raft.appliedIndex.Load(); got != 30 {
		t.Fatalf("appliedIndex=%d, want 30", got)
	}
	firstIdx, err := srv.raft.storage.FirstIndex()
	if err != nil || firstIdx != 31 {
		t.Fatalf("expected raft storage FirstIndex=31 (stale pebble r/e/* excluded), got %d err=%v", firstIdx, err)
	}
	lastIdx, err := srv.raft.storage.LastIndex()
	if err != nil || lastIdx != 31 {
		t.Fatalf("expected raft storage LastIndex=31 (WAL entry 31 preserved), got %d err=%v", lastIdx, err)
	}
}

// TestRaftWALPreallocReopenRotationAndTornHeaderOverZeros verifies:
// (a) reopening a preallocated segment stops cleanly at the zero-filled tail (recLen==0&&crc==0)
// and a subsequent Save crossing walMaxSegmentBytes rotates cleanly to a new segment;
// (b) a torn non-zero header written over zero-filled preallocated space is rejected and truncated.
func TestRaftWALPreallocReopenRotationAndTornHeaderOverZeros(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft-wal-prealloc")
	w, _, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("openRaftWAL 1: %v", err)
	}
	hs1 := &raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(1), Commit: proto.Uint64(1)}
	if err := w.Save(nil, []*raftpb.Entry{{Index: proto.Uint64(1), Term: proto.Uint64(1), Data: []byte("e1")}}, hs1, true); err != nil {
		t.Fatalf("Save 1: %v", err)
	}
	seq1 := w.curSeq
	_ = w.Close()

	// Reopen preallocated segment (st_size == 16MiB, zero-filled tail after e1).
	w2, rep, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("openRaftWAL 2: %v", err)
	}
	if len(rep.entries) != 1 || string(rep.entries[0].Data) != "e1" {
		t.Fatalf("unexpected replay after zero-tail reopen: %+v", rep.entries)
	}
	// Advance logical offset near 16MiB boundary so the next Save must rotate after reopen.
	w2.mu.Lock()
	w2.curSize = walMaxSegmentBytes - 16
	w2.mu.Unlock()
	hs2 := &raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(1), Commit: proto.Uint64(2)}
	if err := w2.Save(nil, []*raftpb.Entry{{Index: proto.Uint64(2), Term: proto.Uint64(1), Data: bytes.Repeat([]byte("r"), 64)}}, hs2, true); err != nil {
		t.Fatalf("Save across rotation: %v", err)
	}
	if w2.curSeq <= seq1 {
		t.Fatalf("expected rotation to new segment after reopen, curSeq=%d seq1=%d", w2.curSeq, seq1)
	}
	seg2Path := w2.segPath(w2.curSeq)
	seg2Off := w2.curSize
	_ = w2.Close()

	// Write a torn non-zero header (recLen=512, bad CRC=0x12345678) over the zero-filled preallocated tail.
	f, err := os.OpenFile(seg2Path, os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open seg2: %v", err)
	}
	var badHdr [walHeaderBytes]byte
	binary.LittleEndian.PutUint32(badHdr[0:4], 512)
	binary.LittleEndian.PutUint32(badHdr[4:8], 0x12345678)
	if _, err := f.WriteAt(badHdr[:], seg2Off); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt badHdr: %v", err)
	}
	_ = f.Close()

	w3, rep3, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("openRaftWAL 3 after torn header over zeros: %v", err)
	}
	defer w3.Close()
	if len(rep3.entries) != 2 || rep3.entries[1].GetIndex() != 2 {
		t.Fatalf("expected entries 1..2 intact after torn header over zeros, got %+v", rep3.entries)
	}
}

// TestRaftWALZeroHoleBeforeLaterRecordFailsLoudly verifies that zeroing out a middle record
// while leaving a later valid record intact fails loudly on reopen rather than silently dropping
// the later record at the zero header.
func TestRaftWALZeroHoleBeforeLaterRecordFailsLoudly(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft-wal-zero-hole")
	w, _, err := openRaftWAL(dir)
	if err != nil {
		t.Fatalf("openRaftWAL 1: %v", err)
	}
	hs1 := &raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(1), Commit: proto.Uint64(1)}
	if err := w.Save(nil, []*raftpb.Entry{{Index: proto.Uint64(1), Term: proto.Uint64(1), Data: []byte("rec-1")}}, hs1, true); err != nil {
		t.Fatalf("Save 1: %v", err)
	}
	off2Start := w.curSize
	hs2 := &raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(1), Commit: proto.Uint64(2)}
	if err := w.Save(nil, []*raftpb.Entry{{Index: proto.Uint64(2), Term: proto.Uint64(1), Data: []byte("rec-2")}}, hs2, true); err != nil {
		t.Fatalf("Save 2: %v", err)
	}
	off2End := w.curSize
	hs3 := &raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(1), Commit: proto.Uint64(3)}
	if err := w.Save(nil, []*raftpb.Entry{{Index: proto.Uint64(3), Term: proto.Uint64(1), Data: []byte("rec-3")}}, hs3, true); err != nil {
		t.Fatalf("Save 3: %v", err)
	}
	segPath := w.segPath(w.curSeq)
	_ = w.Close()

	// Zero out middle record #2 completely, leaving record #3 valid after the hole.
	f, err := os.OpenFile(segPath, os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open seg: %v", err)
	}
	if _, err := f.WriteAt(make([]byte, off2End-off2Start), off2Start); err != nil {
		_ = f.Close()
		t.Fatalf("zero rec-2: %v", err)
	}
	_ = f.Close()

	if w2, _, rerr := openRaftWAL(dir); rerr == nil {
		_ = w2.Close()
		t.Fatalf("expected openRaftWAL to fail loudly on zeroed middle record before valid record #3")
	}
}

func TestRaftByteBudgetCompactionBoundsMemoryStorage(t *testing.T) {
	origInterval := RaftCompactInterval
	origMaxBytes := RaftCompactMaxBytes
	origCatchUp := RaftCompactCatchUpEntries
	RaftCompactInterval = 100000 // ensure entry-count trigger cannot fire
	RaftCompactMaxBytes = 256 << 10
	RaftCompactCatchUpEntries = 8
	defer func() {
		RaftCompactInterval = origInterval
		RaftCompactMaxBytes = origMaxBytes
		RaftCompactCatchUpEntries = origCatchUp
	}()

	peers := make([]Peer, 3)
	for i := range 3 {
		peers[i] = Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("bytebudget-n%d", i+1),
			PeerAddr: freeLocalPeerAddr(t),
		}
	}
	cfgs := make([]Config, 3)
	for i := range 3 {
		cfgs[i] = Config{
			Name:                  peers[i].Name,
			ListenAddr:            "127.0.0.1:0",
			PeerAddr:              peers[i].PeerAddr,
			InitialCluster:        peers,
			ClusterID:             404,
			MemberID:              peers[i].ID,
			Backend:               storage.Config{Type: "pebble", Dir: t.TempDir()},
			RaftHeartbeatInterval: 40 * time.Millisecond,
			RaftElectionTimeout:   400 * time.Millisecond,
		}
	}
	srvs, err := StartCluster(cfgs)
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	defer func() {
		for _, s := range srvs {
			_ = s.Stop()
		}
	}()

	var leader *Server
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline) && leader == nil; {
		for _, s := range srvs {
			if s.raft != nil && s.raft.leader.Load() == s.cfg.MemberID {
				leader = s
				break
			}
		}
		if leader == nil {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if leader == nil {
		t.Fatalf("no leader elected")
	}
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		allSee := true
		for _, s := range srvs {
			if s.raft.leader.Load() != leader.cfg.MemberID {
				allSee = false
				break
			}
		}
		if allSee {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	beforeChanges := make([]uint64, len(srvs))
	for i, s := range srvs {
		beforeChanges[i] = s.RaftLeaderChanges()
	}

	// Write 40 sequential 32 KiB truly incompressible payloads (~1.28 MiB >> 256 KiB budget).
	payload := make([]byte, 32<<10)
	_, _ = rand.Read(payload)
	for i := range 40 {
		payload[0] = byte(i)
		payload[1] = byte(i >> 8)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if _, err := leader.Put(ctx, &pb.PutRequest{
			Key:   []byte(fmt.Sprintf("/byte-budget/k-%03d", i)),
			Value: append([]byte(nil), payload...),
		}); err != nil {
			cancel()
			t.Fatalf("Put %d: %v", i, err)
		}
		cancel()
	}
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if leader.raft.snapshotIndex.Load() > 0 && !leader.raft.compacting.Load() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	snapIdx := leader.raft.snapshotIndex.Load()
	if snapIdx == 0 {
		t.Fatalf("expected byte-budget compaction to fire (snapshotIndex=0, memBytes=%d)", leader.raft.storage.memBytes.Load())
	}
	memBytes := leader.raft.storage.memBytes.Load()
	if memBytes >= 512<<10 {
		t.Fatalf("expected raftStorage memBytes to stay bounded after compaction, got %d bytes", memBytes)
	}
	// Verify all 3 nodes stayed stable and serve the last key accurately.
	for i, s := range srvs {
		if lc := s.RaftLeaderChanges(); lc != beforeChanges[i] {
			t.Fatalf("node %d had spurious leader change during byte-budget compaction: before=%d after=%d", i+1, beforeChanges[i], lc)
		}
		if snaps := s.RaftSnapshotsApplied(); snaps != 0 {
			t.Fatalf("node %d received %d unexpected MsgSnap transfers during byte-budget compaction", i+1, snaps)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := s.Range(ctx, &pb.RangeRequest{Key: []byte("/byte-budget/k-039")})
		cancel()
		if err != nil || len(resp.Kvs) != 1 || len(resp.Kvs[0].Value) != 32<<10 {
			t.Fatalf("node %d Range k-039: err=%v kvs=%d", i+1, err, len(resp.Kvs))
		}
	}
}

// TestRaftByteBudgetCompactionWithConfChangeInRetainedWindow verifies that when a
// ConfChange occurs inside the retained (compactedIndex, appliedIndex] suffix during
// byte-budget compaction, the persisted snapshot carries the ConfState at appliedIdx
// and restarting from WAL+Pebble restores membership cleanly without replaying or diverging.
func TestRaftByteBudgetCompactionWithConfChangeInRetainedWindow(t *testing.T) {
	origInterval := RaftCompactInterval
	origMaxBytes := RaftCompactMaxBytes
	origCatchUp := RaftCompactCatchUpEntries
	RaftCompactInterval = 100000
	RaftCompactMaxBytes = 512 << 10
	RaftCompactCatchUpEntries = 12
	defer func() {
		RaftCompactInterval = origInterval
		RaftCompactMaxBytes = origMaxBytes
		RaftCompactCatchUpEntries = origCatchUp
	}()

	peers := make([]Peer, 3)
	for i := range 3 {
		peers[i] = Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("ccwin-n%d", i+1),
			PeerAddr: freeLocalPeerAddr(t),
		}
	}
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	cfgs := make([]Config, 3)
	for i := range 3 {
		cfgs[i] = Config{
			Name:                  peers[i].Name,
			ListenAddr:            "127.0.0.1:0",
			PeerAddr:              peers[i].PeerAddr,
			InitialCluster:        peers,
			ClusterID:             405,
			MemberID:              peers[i].ID,
			Backend:               storage.Config{Type: "pebble", Dir: dirs[i]},
			RaftHeartbeatInterval: 40 * time.Millisecond,
			RaftElectionTimeout:   400 * time.Millisecond,
		}
	}
	srvs, err := StartCluster(cfgs)
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	stopped := make([]bool, 3)
	defer func() {
		for i, s := range srvs {
			if !stopped[i] && s != nil {
				_ = s.Stop()
			}
		}
	}()

	leaderIdx := -1
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline) && leaderIdx < 0; {
		for i, s := range srvs {
			if s.raft != nil && s.raft.leader.Load() == s.cfg.MemberID {
				leaderIdx = i
				break
			}
		}
		if leaderIdx < 0 {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if leaderIdx < 0 {
		t.Fatalf("no leader elected")
	}
	leader := srvs[leaderIdx]

	payload := make([]byte, 32<<10)
	_, _ = rand.Read(payload)
	// Write 10 payloads (~320 KiB < 512 KiB) so no byte-budget compaction fires before MemberAdd.
	for i := range 10 {
		payload[0] = byte(i)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if _, err := leader.Put(ctx, &pb.PutRequest{
			Key:   []byte(fmt.Sprintf("/ccwin/k-%03d", i)),
			Value: append([]byte(nil), payload...),
		}); err != nil {
			cancel()
			t.Fatalf("Put %d: %v", i, err)
		}
		cancel()
	}
	ccCtx, ccCancel := context.WithTimeout(context.Background(), 5*time.Second)
	addResp, err := leader.MemberAdd(ccCtx, &pb.MemberAddRequest{
		PeerURLs:  []string{freeLocalPeerAddr(t)},
		IsLearner: true,
	})
	ccCancel()
	if err != nil {
		t.Fatalf("MemberAdd learner: %v", err)
	}
	learnerID := addResp.Member.ID
	ccIdx := leader.raft.appliedIndex.Load()
	// Write 8 more payloads (~256 KiB -> total ~576 KiB > 512 KiB) so compaction fires with
	// ccIdx strictly inside the retained (compIdx, snapIdx] suffix.
	for i := 10; i < 18; i++ {
		payload[0] = byte(i)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if _, err := leader.Put(ctx, &pb.PutRequest{
			Key:   []byte(fmt.Sprintf("/ccwin/k-%03d", i)),
			Value: append([]byte(nil), payload...),
		}); err != nil {
			cancel()
			t.Fatalf("Put %d: %v", i, err)
		}
		cancel()
	}

	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if leader.raft.compactedIndex.Load() > 0 && !leader.raft.compacting.Load() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	snapIdx := leader.raft.snapshotIndex.Load()
	compIdx := leader.raft.compactedIndex.Load()
	if compIdx == 0 || !(compIdx < ccIdx && ccIdx <= snapIdx) {
		t.Fatalf("expected ConfChange index %d strictly inside retained window (%d, %d]", ccIdx, compIdx, snapIdx)
	}

	// Directly inspect persisted r/snap: its Metadata.Index MUST be >= ccIdx (not compIdx < ccIdx)
	// so ConfState matches the snapshot index 1:1 on restart.
	rawSnap, ok, err := leader.backend.Get(keyRaftSnapshot)
	if err != nil || !ok {
		t.Fatalf("backend.Get(r/snap): ok=%v err=%v", ok, err)
	}
	var persistedSnap raftpb.Snapshot
	if err := proto.Unmarshal(rawSnap, &persistedSnap); err != nil {
		t.Fatalf("unmarshal r/snap: %v", err)
	}
	if persistedSnap.Metadata.GetIndex() < ccIdx {
		t.Fatalf("persisted r/snap Metadata.Index=%d < ConfChange index=%d (ConfState from future!)", persistedSnap.Metadata.GetIndex(), ccIdx)
	}
	snapHasLearner := false
	for _, lid := range persistedSnap.Metadata.GetConfState().GetLearners() {
		if lid == learnerID {
			snapHasLearner = true
			break
		}
	}
	if !snapHasLearner {
		t.Fatalf("persisted r/snap ConfState missing learner %d: %+v", learnerID, persistedSnap.Metadata.GetConfState())
	}
	_ = leader.Stop()
	stopped[leaderIdx] = true
	restarted, err := New(cfgs[leaderIdx])
	if err != nil {
		t.Fatalf("restart leader: %v", err)
	}
	defer restarted.Stop()

	foundLearner := false
	if restarted.raft.confState != nil {
		for _, lid := range restarted.raft.confState.Learners {
			if lid == learnerID {
				foundLearner = true
				break
			}
		}
	}
	if !foundLearner {
		t.Fatalf("restarted leader lost learner %d from ConfState: %+v", learnerID, restarted.raft.confState)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	resp, err := restarted.Range(ctx, &pb.RangeRequest{Key: []byte("/ccwin/k-017"), Serializable: true})
	cancel()
	if err != nil || len(resp.Kvs) != 1 || len(resp.Kvs[0].Value) != 32<<10 {
		t.Fatalf("restarted leader serializable Range k-025: err=%v kvs=%d", err, len(resp.Kvs))
	}
}

// TestRaftByteBudgetCompactionStalledFollowerRecoversViaMsgSnap verifies that a stalled
// follower lagging beyond 2*RaftCompactCatchUpEntries cannot pin leader MemoryStorage
// above RaftCompactMaxBytes, and recovers cleanly via lazy MsgSnap upon restart.
func TestRaftByteBudgetCompactionStalledFollowerRecoversViaMsgSnap(t *testing.T) {
	origInterval := RaftCompactInterval
	origMaxBytes := RaftCompactMaxBytes
	origCatchUp := RaftCompactCatchUpEntries
	RaftCompactInterval = 100000
	RaftCompactMaxBytes = 256 << 10
	RaftCompactCatchUpEntries = 8 // caps active follower lag at 16 entries
	defer func() {
		RaftCompactInterval = origInterval
		RaftCompactMaxBytes = origMaxBytes
		RaftCompactCatchUpEntries = origCatchUp
	}()

	peers := make([]Peer, 3)
	for i := range 3 {
		peers[i] = Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("stalled-n%d", i+1),
			PeerAddr: freeLocalPeerAddr(t),
		}
	}
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	cfgs := make([]Config, 3)
	for i := range 3 {
		cfgs[i] = Config{
			Name:                  peers[i].Name,
			ListenAddr:            "127.0.0.1:0",
			PeerAddr:              peers[i].PeerAddr,
			InitialCluster:        peers,
			ClusterID:             406,
			MemberID:              peers[i].ID,
			Backend:               storage.Config{Type: "pebble", Dir: dirs[i]},
			RaftHeartbeatInterval: 40 * time.Millisecond,
			RaftElectionTimeout:   400 * time.Millisecond,
		}
	}
	srvs, err := StartCluster(cfgs)
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	stopped := make([]bool, 3)
	defer func() {
		for i, s := range srvs {
			if !stopped[i] && s != nil {
				_ = s.Stop()
			}
		}
	}()

	leaderIdx := -1
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline) && leaderIdx < 0; {
		for i, s := range srvs {
			if s.raft != nil && s.raft.leader.Load() == s.cfg.MemberID {
				leaderIdx = i
				break
			}
		}
		if leaderIdx < 0 {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if leaderIdx < 0 {
		t.Fatalf("no leader elected")
	}
	leader := srvs[leaderIdx]
	followerIdx := (leaderIdx + 1) % 3

	// Stop one follower so its Progress.Match freezes while the 2-node quorum keeps writing.
	followerStoppedIdx := srvs[followerIdx].raft.appliedIndex.Load()
	_ = srvs[followerIdx].Stop()
	stopped[followerIdx] = true

	// Write 32 sequential 32 KiB incompressible payloads (~1 MiB >> 256 KiB and > 2*8=16 lag).
	payload := make([]byte, 32<<10)
	_, _ = rand.Read(payload)
	for i := range 32 {
		payload[0] = byte(i)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if _, err := leader.Put(ctx, &pb.PutRequest{
			Key:   []byte(fmt.Sprintf("/stalled/k-%03d", i)),
			Value: append([]byte(nil), payload...),
		}); err != nil {
			cancel()
			t.Fatalf("Put %d: %v", i, err)
		}
		cancel()
	}

	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if leader.raft.compactedIndex.Load() > followerStoppedIdx && !leader.raft.compacting.Load() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	compIdx := leader.raft.compactedIndex.Load()
	snapIdx := leader.raft.snapshotIndex.Load()
	memBytes := leader.raft.storage.memBytes.Load()
	t.Logf("followerStoppedIdx=%d compIdx=%d snapIdx=%d memBytes=%d", followerStoppedIdx, compIdx, snapIdx, memBytes)
	if compIdx <= followerStoppedIdx {
		t.Fatalf("expected leader byte-budget compaction past stalled follower idx %d (compIdx=%d, snapIdx=%d, memBytes=%d)", followerStoppedIdx, compIdx, snapIdx, memBytes)
	}
	if memBytes >= 512<<10 {
		t.Fatalf("stalled follower pinned leader raftStorage memBytes=%d (>= 512 KiB)", memBytes)
	}

	// Restart the stalled follower and verify it catches up via lazy MsgSnap with exact data.
	restarted, err := New(cfgs[followerIdx])
	if err != nil {
		t.Fatalf("restart follower: %v", err)
	}
	if err := restarted.Start(); err != nil {
		_ = restarted.Stop()
		t.Fatalf("start restarted follower: %v", err)
	}
	defer restarted.Stop()

	var caughtUp bool
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, rerr := restarted.Range(ctx, &pb.RangeRequest{Key: []byte("/stalled/k-031"), Serializable: true})
		cancel()
		if rerr == nil && len(resp.Kvs) == 1 && len(resp.Kvs[0].Value) == 32<<10 && restarted.RaftSnapshotsApplied() > 0 {
			caughtUp = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !caughtUp {
		t.Fatalf("restarted follower failed to catch up via MsgSnap to /stalled/k-031 (snaps=%d)", restarted.RaftSnapshotsApplied())
	}
}
