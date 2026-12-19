package server

import (
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/storage"
	"github.com/cockroachdb/pebble/vfs"
)

// Capture a known durable commit boundary, then recover with both peers down.
// An unsynced commit-only HardState may instead need a quorum after restart;
// that is a different experiment from testing local replay.
func TestRaftRealPebbleStrictVFSPowerLossRecovery(t *testing.T) {
	strictFS := vfs.NewStrictMem()

	peers := make([]Peer, 3)
	for i := range 3 {
		peers[i] = Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("strictvfs-n%d", i+1),
			PeerAddr: freeLocalPeerAddr(t),
		}
	}
	const walDir0 = "/pebble-n1-wal"
	cfgs := []Config{
		{
			Name:                  peers[0].Name,
			ListenAddr:            "127.0.0.1:0",
			PeerAddr:              peers[0].PeerAddr,
			InitialCluster:        peers,
			ClusterID:             501,
			MemberID:              peers[0].ID,
			Backend:               storage.Config{Type: "pebble", Dir: "/pebble-n1", WALDir: walDir0, PebbleFS: strictFS},
			RaftHeartbeatInterval: 40 * time.Millisecond,
			RaftElectionTimeout:   400 * time.Millisecond,
		},
		{
			Name:                  peers[1].Name,
			ListenAddr:            "127.0.0.1:0",
			PeerAddr:              peers[1].PeerAddr,
			InitialCluster:        peers,
			ClusterID:             501,
			MemberID:              peers[1].ID,
			Backend:               storage.Config{Type: "pebble", Dir: t.TempDir()},
			RaftHeartbeatInterval: 40 * time.Millisecond,
			RaftElectionTimeout:   400 * time.Millisecond,
		},
		{
			Name:                  peers[2].Name,
			ListenAddr:            "127.0.0.1:0",
			PeerAddr:              peers[2].PeerAddr,
			InitialCluster:        peers,
			ClusterID:             501,
			MemberID:              peers[2].ID,
			Backend:               storage.Config{Type: "pebble", Dir: t.TempDir()},
			RaftHeartbeatInterval: 40 * time.Millisecond,
			RaftElectionTimeout:   400 * time.Millisecond,
		},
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

	target := srvs[0]
	const prefix = "/strict-vfs/k-"
	barrier := func(key string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if _, err := target.Range(ctx, &pb.RangeRequest{Key: []byte(key)}); err != nil {
			t.Fatalf("member 1 read barrier: %v", err)
		}
	}
	barrier(prefix)
	// A synchronous Pebble write flushes the bootstrap applied index. Retain
	// a separate copy of the Raft prefix for the missing-suffix control.
	if err := target.backend.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: []byte("fixture/barrier"), Value: []byte("1")}}); err != nil {
		t.Fatal(err)
	}
	base := checkReplayState(t, target.backend, 0)
	withoutSuffix := vfs.NewMem()
	const raftDir = walDir0 + "/raft-wal"
	wal := target.raft.wal
	wal.mu.Lock()
	ok, err := vfs.Clone(strictFS, withoutSuffix, raftDir, raftDir)
	wal.mu.Unlock()
	if err != nil || !ok {
		t.Fatalf("save pre-workload WAL: found=%v err=%v", ok, err)
	}

	const numKeys = 50
	for i := range numKeys {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, perr := leader.Put(ctx, &pb.PutRequest{
			Key:   []byte(fmt.Sprintf("/strict-vfs/k-%03d", i)),
			Value: []byte(fmt.Sprintf("val-%03d", i)),
		})
		cancel()
		if perr != nil {
			t.Fatalf("Put %d: %v", i, perr)
		}
	}

	barrier(prefix + "049")
	// The same probe must see every record before the cut and none after it.
	last := checkReplayState(t, target.backend, numKeys)
	if last <= base {
		t.Fatalf("r/applied did not advance: %d -> %d", base, last)
	}
	wal.mu.Lock()
	commit := wal.lastHS.GetCommit()
	err = wal.curFile.Sync()
	wal.mu.Unlock()
	if err != nil || commit < last {
		t.Fatalf("need durable commit >= %d, got %d: %v", last, commit, err)
	}

	strictFS.SetIgnoreSyncs(true)
	for i, s := range srvs {
		if err := s.Stop(); err != nil {
			t.Fatalf("stop member %d: %v", i+1, err)
		}
		stopped[i] = true
	}
	strictFS.ResetToSyncedState()
	strictFS.SetIgnoreSyncs(false)
	if ok, err := vfs.Clone(strictFS, withoutSuffix, "/", "/", vfs.CloneSkip(func(path string) bool {
		return path == raftDir
	})); err != nil || !ok {
		t.Fatalf("clone cut without Raft suffix: found=%v err=%v", ok, err)
	}

	restart := func(t *testing.T, fs vfs.FS) *Server {
		t.Helper()
		cfg := cfgs[0]
		cfg.Backend.PebbleFS = fs
		raw, err := storage.Open(cfg.Backend)
		if err != nil {
			t.Fatal(err)
		}
		if applied := checkReplayState(t, raw, 0); applied != base {
			t.Fatalf("r/applied after cut = %d, want synced baseline %d", applied, base)
		}
		if err := raw.Close(); err != nil {
			t.Fatal(err)
		}
		s, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Stop(); err != nil {
				t.Error(err)
			}
		})
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		return s
	}
	t.Run("without-committed-suffix", func(t *testing.T) {
		s := restart(t, withoutSuffix)
		hs, _, err := s.raft.storage.InitialState()
		if err != nil || hs.GetCommit() >= last {
			t.Fatalf("expected a WAL ending before %d, got %v: %v", last, hs, err)
		}
		if applied := checkReplayState(t, s.backend, 0); applied != base {
			t.Fatalf("short WAL advanced applied index from %d to %d", base, applied)
		}
	})
	restarted := restart(t, strictFS)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := restarted.raft.waitApplied(ctx, last); err != nil {
		t.Fatalf("isolated replay to %d: %v", last, err)
	}
	if applied := checkReplayState(t, restarted.backend, numKeys); applied != last {
		t.Fatalf("isolated r/applied = %d, want %d", applied, last)
	}
	for i := range numKeys {
		want := fmt.Sprintf("val-%03d", i)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		r, rerr := restarted.Range(ctx, &pb.RangeRequest{Key: []byte(fmt.Sprintf("/strict-vfs/k-%03d", i)), Serializable: true})
		cancel()
		if rerr != nil {
			t.Fatalf("read recovered key %d: %v", i, rerr)
		}
		if len(r.Kvs) != 1 || string(r.Kvs[0].Value) != want {
			t.Fatalf("post-power-cut key %d: want %q, got %v", i, want, r.Kvs)
		}
	}
}

// Both workloads have just one source of mutations after seeding: a CAS
// replacing every key. Use the same recorder for writers, readers and final
// observations. A logical clock orders invocation/return across all clients
// without ties or imposing an order on overlapping calls.
type linHistory struct {
	linModel
	timeout time.Duration
	clock   atomic.Uint64
	seq     atomic.Int64
	mu      sync.Mutex
	events  []linEvent
}

func (h *linHistory) record(e linEvent) {
	h.mu.Lock()
	h.events = append(h.events, e)
	h.mu.Unlock()
}

func (h *linHistory) read(t *testing.T, srv *Server, kind string, timeout time.Duration) (linEvent, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	e := linEvent{kind: kind}
	var ranges [2]*pb.RangeResponse
	if len(h.keys) == 1 {
		req := &pb.RangeRequest{Key: []byte(h.keys[0])}
		e.start = h.clock.Add(1)
		ranges[0], e.err = srv.Range(ctx, req)
		e.end = h.clock.Add(1)
		if e.err == nil {
			e.rev = ranges[0].Header.Revision
		}
	} else {
		req := &pb.TxnRequest{Success: make([]*pb.RequestOp, len(h.keys))}
		for i, key := range h.keys {
			req.Success[i] = &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte(key)}}}
		}
		e.start = h.clock.Add(1)
		resp, err := srv.Txn(ctx, req)
		e.end = h.clock.Add(1)
		e.err = err
		if err == nil {
			if !resp.Succeeded || len(resp.Responses) != len(h.keys) {
				t.Errorf("malformed %s transaction: %v", kind, resp)
				return e, false
			}
			e.rev = resp.Header.Revision
			for i, op := range resp.Responses {
				ranges[i] = op.GetResponseRange()
			}
		}
	}
	if e.err == nil {
		for i, key := range h.keys {
			r := ranges[i]
			if r == nil || r.Header.Revision != e.rev || len(r.Kvs) != 1 || string(r.Kvs[0].Key) != key {
				t.Errorf("%s at revision %d: invalid Range for %q: %v", kind, e.rev, key, r)
				return e, false
			}
			e.mods[i] = r.Kvs[0].ModRevision
			e.values[i] = string(r.Kvs[0].Value)
		}
	}
	h.record(e)
	return e, e.err == nil
}

func (h *linHistory) cas(t *testing.T, srv *Server, read linEvent) {
	e := linEvent{kind: linCAS, mods: read.mods}
	if len(h.keys) == 1 {
		e.values[0] = fmt.Sprintf("v-%d", h.seq.Add(1))
	} else {
		a, errA := strconv.Atoi(read.values[0])
		b, errB := strconv.Atoi(read.values[1])
		if errA != nil || errB != nil || a+b != 200 {
			t.Errorf("torn balance read in writer: %v at revision %d", read.values, read.rev)
			return
		}
		delta := -1
		if a <= 10 {
			delta = 1
		}
		e.values = [2]string{strconv.Itoa(a + delta), strconv.Itoa(b - delta)}
	}
	req := &pb.TxnRequest{
		Compare: make([]*pb.Compare, len(h.keys)),
		Success: make([]*pb.RequestOp, len(h.keys)),
	}
	for i, key := range h.keys {
		req.Compare[i] = &pb.Compare{
			Target: pb.Compare_MOD, Result: pb.Compare_EQUAL, Key: []byte(key),
			TargetUnion: &pb.Compare_ModRevision{ModRevision: e.mods[i]},
		}
		req.Success[i] = &pb.RequestOp{Request: &pb.RequestOp_RequestPut{
			RequestPut: &pb.PutRequest{Key: []byte(key), Value: []byte(e.values[i])},
		}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), h.timeout)
	defer cancel()
	e.start = h.clock.Add(1)
	resp, err := srv.Txn(ctx, req)
	e.end = h.clock.Add(1)
	e.err = err
	if err == nil {
		e.rev = resp.Header.Revision
		e.succeeded = resp.Succeeded
		if (e.succeeded && len(resp.Responses) != len(h.keys)) || (!e.succeeded && len(resp.Responses) != 0) {
			t.Errorf("invalid CAS response: %v", resp)
		}
	}
	h.record(e)
}

// Rotate four read/CAS writers and two independent readers across all nodes.
func (h *linHistory) start(t *testing.T, srvs []*Server) func() {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	worker := func(offset int, kind string) {
		wg.Go(func() {
			for i := offset; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				srv := srvs[i%len(srvs)]
				read, ok := h.read(t, srv, kind, h.timeout)
				if kind == linWriterRead {
					if !ok {
						time.Sleep(15 * time.Millisecond)
						continue
					}
					h.cas(t, srv, read)
				}
			}
		})
	}
	for i := range 4 {
		worker(i, linWriterRead)
	}
	for i := range 2 {
		worker(i, linRead)
	}
	return func() {
		close(stop)
		wg.Wait()
	}
}

func (h *linHistory) finish(t *testing.T, seedRev int64, minWrites int, survivors ...*Server) {
	t.Helper()
	var reads, writerReads, writes, failed, ambiguous, readErrors int
	for i := range h.events {
		e := &h.events[i]
		switch {
		case e.kind == linCAS:
			switch {
			case e.err != nil:
				ambiguous++
			case e.succeeded:
				writes++
			default:
				failed++
			}
		case e.err != nil:
			readErrors++
		case e.kind == linWriterRead:
			writerReads++
		default:
			reads++
		}
	}
	t.Logf("reads=%d writer reads=%d read errors=%d CAS successes=%d compare failures=%d ambiguous CAS=%d",
		reads, writerReads, readErrors, writes, failed, ambiguous)
	// Preserve the original progress denominator: no writer-side reads,
	// failed comparisons, errors or final observations count towards it.
	if reads+writes < 20 || writes < minWrites || reads == 0 {
		t.Fatalf("too few completed ops: independent reads=%d successful writes=%d", reads, writes)
	}

	var first linEvent
	for i, srv := range survivors {
		got, ok := h.read(t, srv, linFinal, 5*time.Second)
		if !ok {
			t.Fatalf("final read on member %d failed: %v", srv.cfg.MemberID, got.err)
		}
		if i == 0 {
			first = got
		} else if got.rev != first.rev || got.mods != first.mods || got.values != first.values {
			t.Fatalf("final divergence: member %d has %+v vs member %d has %+v",
				survivors[0].cfg.MemberID, first, srv.cfg.MemberID, got)
		}
	}
	if err := h.check(seedRev, h.events); err != nil {
		t.Fatalf("non-linearizable history: %v", err)
	}
	t.Logf("checked %d operations; final revision=%d values=%q", len(h.events), first.rev, first.values)
}

// TestRaftLinearizabilityCASAndReadsUnderLeaderFailover runs concurrent Kubernetes-style
// CAS (Txn If ModRevision == r Then Put) writers and linearizable Range readers across
// leader and followers while killing the active leader mid-flight, then verifies strict
// real-time revision monotonicity and register value-to-revision linearizability.
func TestRaftLinearizabilityCASAndReadsUnderLeaderFailover(t *testing.T) {
	peers := make([]Peer, 3)
	for i := range 3 {
		peers[i] = Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("lin-n%d", i+1),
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
			ClusterID:             502,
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

	h := linHistory{linModel: linRegister, timeout: 1500 * time.Millisecond}
	seedCtx, seedCancel := context.WithTimeout(context.Background(), 5*time.Second)
	seedResp, err := srvs[leaderIdx].Put(seedCtx, &pb.PutRequest{Key: []byte(h.keys[0]), Value: []byte(h.seed[0])})
	seedCancel()
	if err != nil {
		t.Fatalf("seed Put: %v", err)
	}

	stop := h.start(t, srvs)
	// Run 600ms, kill the leader mid-flight, and continue 1.8s on the remaining 2-node quorum.
	time.Sleep(600 * time.Millisecond)
	_ = srvs[leaderIdx].Stop()
	stopped[leaderIdx] = true
	time.Sleep(1800 * time.Millisecond)
	stop()
	h.finish(t, seedResp.Header.Revision, 1, srvs[(leaderIdx+1)%3], srvs[(leaderIdx+2)%3])
}

// A read arriving after raftNode.stop must not start work tracked by the node's
// WaitGroup: Add from zero after stop's Wait is WaitGroup misuse. The race
// detector models that pair only when Wait had to block, so one token keeps
// the counter positive until stop is waiting. After stopCh closes the readers
// and the token holder only sleep: any later synchronization with the stopping
// goroutine would hide the report. Without -race only the errors are checked.
func TestRaftStopExcludesLaterLinearizableReads(t *testing.T) {
	s := restartHistoryVoter(t, t.TempDir(), nil)
	rn := s.raft
	req := &pb.RangeRequest{Key: []byte("/stop-read")}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	_, err := s.Range(ctx, req)
	cancel()
	if err != nil {
		t.Fatalf("linearizable read before stop: %v", err)
	}

	rn.wg.Add(1) // legal: the counter is already positive while the node runs
	go func() {
		<-rn.stopCh
		time.Sleep(100 * time.Millisecond) // stop has reached Wait
		rn.wg.Done()
	}()
	var readers sync.WaitGroup
	var succeeded atomic.Int64
	for range 8 {
		readers.Go(func() {
			<-rn.stopCh
			time.Sleep(400 * time.Millisecond) // Wait has returned
			for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); {
				if _, err := s.Range(context.Background(), req); err == nil {
					succeeded.Add(1)
				}
			}
		})
	}
	rn.stop()
	readers.Wait()
	if n := succeeded.Load(); n != 0 {
		t.Fatalf("%d linearizable reads succeeded on a stopped node", n)
	}
}

// tcpPartitionProxy forwards TCP connections to a target address and can blackhole
// all traffic on demand to simulate a live network partition without stopping the node.
type tcpPartitionProxy struct {
	lis       net.Listener
	target    string
	blackhole atomic.Bool
	mu        sync.Mutex
	conns     map[net.Conn]struct{}
	closed    bool
}

func newTCPPartitionProxy(t *testing.T, target string) *tcpPartitionProxy {
	t.Helper()
	var lc net.ListenConfig
	lis, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	p := &tcpPartitionProxy{
		lis:    lis,
		target: target,
		conns:  make(map[net.Conn]struct{}),
	}
	go p.serve()
	return p
}

func (p *tcpPartitionProxy) Addr() string { return p.lis.Addr().String() }

func (p *tcpPartitionProxy) SetBlackhole(on bool) {
	p.blackhole.Store(on)
	if on {
		p.mu.Lock()
		for c := range p.conns {
			_ = c.Close()
		}
		p.mu.Unlock()
	}
}

func (p *tcpPartitionProxy) Close() {
	p.mu.Lock()
	p.closed = true
	for c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
	_ = p.lis.Close()
}

func (p *tcpPartitionProxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.blackhole.Load() {
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *tcpPartitionProxy) untrack(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
}

func (p *tcpPartitionProxy) serve() {
	var d net.Dialer
	for {
		in, err := p.lis.Accept()
		if err != nil {
			return
		}
		if p.blackhole.Load() {
			_ = in.Close()
			continue
		}
		go func(src net.Conn) {
			defer src.Close()
			if !p.track(src) {
				return
			}
			defer p.untrack(src)
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			dst, derr := d.DialContext(ctx, "tcp", p.target)
			cancel()
			if derr != nil {
				return
			}
			defer dst.Close()
			if !p.track(dst) {
				return
			}
			defer p.untrack(dst)
			done := make(chan struct{})
			go func() {
				_, _ = io.Copy(dst, src)
				_ = dst.Close()
				close(done)
			}()
			_, _ = io.Copy(src, dst)
			<-done
		}(in)
	}
}

// TestRaftMultiKeyTxnLinearizabilityUnderAsymmetricPartition runs atomic 2-key CAS
// balance transfers (/bank/a + /bank/b == 200) and multi-key linearizable reads across
// all 3 nodes while blackholing the active leader's peer TCP proxy mid-flight (leaving
// the old leader process running to test CheckQuorum & stale-read rejection), then heals
// the partition and verifies conservation, real-time monotonicity, and 3-node convergence.
func TestRaftMultiKeyTxnLinearizabilityUnderAsymmetricPartition(t *testing.T) {
	realPeerAddrs := make([]string, 3)
	proxies := make([]*tcpPartitionProxy, 3)
	peers := make([]Peer, 3)
	for i := range 3 {
		realPeerAddrs[i] = freeLocalPeerAddr(t)
		proxies[i] = newTCPPartitionProxy(t, realPeerAddrs[i])
		peers[i] = Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("part-n%d", i+1),
			PeerAddr: proxies[i].Addr(),
		}
	}
	defer func() {
		for _, p := range proxies {
			p.Close()
		}
	}()
	cfgs := make([]Config, 3)
	for i := range 3 {
		cfgs[i] = Config{
			Name:                  peers[i].Name,
			ListenAddr:            "127.0.0.1:0",
			PeerAddr:              realPeerAddrs[i],
			InitialCluster:        peers,
			ClusterID:             503,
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

	h := linHistory{linModel: linBank, timeout: 800 * time.Millisecond}
	seedCtx, seedCancel := context.WithTimeout(context.Background(), 5*time.Second)
	seedResp, err := srvs[leaderIdx].Txn(seedCtx, &pb.TxnRequest{
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(h.keys[0]), Value: []byte(h.seed[0])}}},
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(h.keys[1]), Value: []byte(h.seed[1])}}},
		},
	})
	seedCancel()
	if err != nil || !seedResp.Succeeded {
		t.Fatalf("seed bank accounts: err=%v resp=%v", err, seedResp)
	}

	stop := h.start(t, srvs)
	// Keep the healthy and post-heal workload windows fixed. Only inbound
	// traffic to the old leader is cut, so its heartbeats can still arrive
	// until CheckQuorum steps it down. A change to leader 0 is not an election.
	time.Sleep(500 * time.Millisecond)
	oldLeaderID := srvs[leaderIdx].cfg.MemberID
	for _, s := range srvs {
		if id := s.raft.leader.Load(); id != oldLeaderID {
			stop()
			t.Fatalf("before partition member %d reports leader %d, want %d", s.cfg.MemberID, id, oldLeaderID)
		}
	}
	first, second := srvs[(leaderIdx+1)%3], srvs[(leaderIdx+2)%3]
	proxies[leaderIdx].SetBlackhole(true)
	start := time.Now()
	poll := time.NewTicker(cfgs[leaderIdx].RaftHeartbeatInterval)
	var firstLeader, secondLeader uint64
	var agreed bool
	for deadline := start.Add(5 * time.Second); time.Now().Before(deadline); {
		firstLeader = first.raft.leader.Load()
		secondLeader = second.raft.leader.Load()
		agreed = firstLeader == secondLeader && (firstLeader == first.cfg.MemberID || firstLeader == second.cfg.MemberID)
		if agreed {
			break
		}
		<-poll.C
	}
	elapsed := time.Since(start)
	poll.Stop()
	proxies[leaderIdx].SetBlackhole(false)
	if !agreed {
		stop()
		t.Fatalf("no quorum agreement while partitioning leader %d: members %d and %d reported %d and %d",
			oldLeaderID, first.cfg.MemberID, second.cfg.MemberID, firstLeader, secondLeader)
	}
	t.Logf("partitioned leader %d; survivors agreed on leader %d after %s", oldLeaderID, firstLeader, elapsed)
	time.Sleep(1000 * time.Millisecond)
	stop()
	h.finish(t, seedResp.Header.Revision, 5, srvs...)
}
