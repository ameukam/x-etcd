package server

import (
	"context"
	"fmt"
	"io"
	"net"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/storage"
	"github.com/cockroachdb/pebble/vfs"
)

// TestRaftRealPebbleStrictVFSPowerLossRecovery exercises BOTH real PebbleBackend and
// raftWAL running on the same pebble/vfs.NewStrictMem() in Raft mode (BatchNoSync MVCC
// apply + synced raftWAL). It simulates an instant hard power cut (ignoring Close syncs
// and calling ResetToSyncedState to drop all unsynced writes across BOTH Pebble and
// raftWAL), confirms unsynced Pebble MVCC keys are wiped (0/50), then restarts the node
// and verifies 100% of acknowledged writes recover cleanly from the strictFS raftWAL.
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

	// Wait for node 1 (backed by strictFS) to apply all 50 keys via BatchNoSync.
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		r, rerr := srvs[0].Range(ctx, &pb.RangeRequest{Key: []byte("/strict-vfs/k-049"), Serializable: true})
		cancel()
		if rerr == nil && len(r.Kvs) == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Simulate instant hard power cut on node 1: ignore any syncs during Stop() so Pebble
	// cannot flush on clean shutdown, then discard all unsynced writes in strictFS.
	strictFS.SetIgnoreSyncs(true)
	_ = srvs[0].Stop()
	stopped[0] = true
	strictFS.ResetToSyncedState()
	strictFS.SetIgnoreSyncs(false)

	// Prove the power cut actually wiped unsynced Pebble BatchNoSync state before WAL replay.
	rawBe, err := storage.Open(storage.Config{Type: "pebble", Dir: "/pebble-n1", WALDir: walDir0, PebbleFS: strictFS})
	if err != nil {
		t.Fatalf("open power-cut pebble directly: %v", err)
	}
	var preReplayCount int
	_ = rawBe.Scan([]byte("k/"), []byte("k0"), 0, func(_, _ []byte) bool {
		preReplayCount++
		return true
	})
	_ = rawBe.Close()
	if preReplayCount >= numKeys {
		t.Fatalf("expected strictFS.ResetToSyncedState to drop unsynced Pebble MVCC keys, but found %d >= %d", preReplayCount, numKeys)
	}
	t.Logf("power-cut Pebble retained %d/%d MVCC keys prior to raftWAL replay", preReplayCount, numKeys)

	// Restart node 1 with the power-cut strictFS + synced on-disk raftWAL.
	restarted, err := New(cfgs[0])
	if err != nil {
		t.Fatalf("restart node 1 after strict VFS power cut: %v", err)
	}
	if err := restarted.Start(); err != nil {
		_ = restarted.Stop()
		t.Fatalf("start restarted node 1: %v", err)
	}
	defer restarted.Stop()

	// Wait for node 1 to replay Raft WAL and verify 100% of all 50 acknowledged keys survived.
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		r, rerr := restarted.Range(ctx, &pb.RangeRequest{Key: []byte("/strict-vfs/k-049"), Serializable: true})
		cancel()
		if rerr == nil && len(r.Kvs) == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i := range numKeys {
		want := fmt.Sprintf("val-%03d", i)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		r, rerr := restarted.Range(ctx, &pb.RangeRequest{Key: []byte(fmt.Sprintf("/strict-vfs/k-%03d", i)), Serializable: true})
		cancel()
		if rerr != nil || len(r.Kvs) != 1 || string(r.Kvs[0].Value) != want {
			t.Fatalf("post-power-cut key %d mismatch: err=%v kvs=%d", i, rerr, len(r.Kvs))
		}
	}
}

type linEvent struct {
	kind   string // "cas" or "get"
	start  time.Time
	end    time.Time
	rev    int64
	modRev int64
	val    string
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

	const key = "/lin/register"
	seedCtx, seedCancel := context.WithTimeout(context.Background(), 5*time.Second)
	seedResp, err := srvs[leaderIdx].Put(seedCtx, &pb.PutRequest{Key: []byte(key), Value: []byte("v-0")})
	seedCancel()
	if err != nil {
		t.Fatalf("seed Put: %v", err)
	}

	var mu sync.Mutex
	var events []linEvent
	writeByRev := map[int64]string{seedResp.Header.Revision: "v-0"}
	attemptedAt := map[string]time.Time{"v-0": time.Now()}
	var seq atomic.Int64
	stopCh := make(chan struct{})

	var wg sync.WaitGroup
	// 4 concurrent CAS writers rotating across all 3 servers.
	for w := range 4 {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for idx := w; ; idx++ {
				select {
				case <-stopCh:
					return
				default:
				}
				srv := srvs[idx%3]
				ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
				gr, gerr := srv.Range(ctx, &pb.RangeRequest{Key: []byte(key)})
				cancel()
				if gerr != nil || len(gr.Kvs) != 1 {
					time.Sleep(15 * time.Millisecond)
					continue
				}
				curMod := gr.Kvs[0].ModRevision
				val := fmt.Sprintf("v-%d", seq.Add(1))
				t0 := time.Now()
				mu.Lock()
				attemptedAt[val] = t0
				mu.Unlock()
				tctx, tcancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
				tr, terr := srv.Txn(tctx, &pb.TxnRequest{
					Compare: []*pb.Compare{{
						Target:      pb.Compare_MOD,
						Result:      pb.Compare_EQUAL,
						Key:         []byte(key),
						TargetUnion: &pb.Compare_ModRevision{ModRevision: curMod},
					}},
					Success: []*pb.RequestOp{{
						Request: &pb.RequestOp_RequestPut{
							RequestPut: &pb.PutRequest{Key: []byte(key), Value: []byte(val)},
						},
					}},
				})
				tcancel()
				t1 := time.Now()
				if terr == nil && tr.Succeeded {
					mu.Lock()
					if prev, dup := writeByRev[tr.Header.Revision]; dup {
						t.Errorf("duplicate CAS write at revision %d: %q vs %q", tr.Header.Revision, prev, val)
					}
					writeByRev[tr.Header.Revision] = val
					events = append(events, linEvent{kind: "cas", start: t0, end: t1, rev: tr.Header.Revision, val: val})
					mu.Unlock()
				}
			}
		}(w)
	}

	// 2 concurrent linearizable readers across all 3 servers.
	for r := range 2 {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			for idx := r; ; idx++ {
				select {
				case <-stopCh:
					return
				default:
				}
				srv := srvs[idx%3]
				t0 := time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
				gr, gerr := srv.Range(ctx, &pb.RangeRequest{Key: []byte(key)})
				cancel()
				t1 := time.Now()
				if gerr == nil && len(gr.Kvs) == 1 {
					mu.Lock()
					events = append(events, linEvent{
						kind:   "get",
						start:  t0,
						end:    t1,
						rev:    gr.Header.Revision,
						modRev: gr.Kvs[0].ModRevision,
						val:    string(gr.Kvs[0].Value),
					})
					mu.Unlock()
				}
			}
		}(r)
	}

	// Run 600ms, kill the leader mid-flight, and continue 1.8s on the remaining 2-node quorum.
	time.Sleep(600 * time.Millisecond)
	_ = srvs[leaderIdx].Stop()
	stopped[leaderIdx] = true
	time.Sleep(1800 * time.Millisecond)
	close(stopCh)
	wg.Wait()

	if len(events) < 20 {
		t.Fatalf("too few completed linearizable events across failover: %d", len(events))
	}

	// 1. Strict real-time revision monotonicity: if A ended before B started, B.rev >= A.rev.
	for i := range events {
		for j := range events {
			if events[i].end.Before(events[j].start) && events[j].rev < events[i].rev {
				t.Fatalf("linearizability violation: %s(rev=%d) completed before %s(rev=%d) started",
					events[i].kind, events[i].rev, events[j].kind, events[j].rev)
			}
		}
	}

	// Reconcile any indeterminate CAS write (errored/timed-out during leader kill) that
	// committed on the quorum and was subsequently observed by a linearizable Get.
	for _, ev := range events {
		if ev.kind != "get" {
			continue
		}
		if existing, ok := writeByRev[ev.modRev]; ok {
			if existing != ev.val {
				t.Fatalf("conflicting values at ModRevision %d: %q vs %q", ev.modRev, existing, ev.val)
			}
			continue
		}
		propAt, proposed := attemptedAt[ev.val]
		if !proposed || propAt.After(ev.end) {
			t.Fatalf("Get at rev=%d (modRev=%d) observed unproposed/future value %q", ev.rev, ev.modRev, ev.val)
		}
		writeByRev[ev.modRev] = ev.val
	}

	// 2. Register value-to-revision consistency: every linearizable Get at rev R must
	// observe the exact value written at the highest write revision <= R.
	writeRevs := make([]int64, 0, len(writeByRev))
	for rev := range writeByRev {
		writeRevs = append(writeRevs, rev)
	}
	sort.Slice(writeRevs, func(i, j int) bool { return writeRevs[i] < writeRevs[j] })
	for _, ev := range events {
		if ev.kind != "get" {
			continue
		}
		idx := sort.Search(len(writeRevs), func(k int) bool { return writeRevs[k] > ev.rev }) - 1
		if idx < 0 {
			t.Fatalf("Get observed rev=%d before seed rev=%d", ev.rev, writeRevs[0])
		}
		want := writeByRev[writeRevs[idx]]
		if ev.val != want {
			t.Fatalf("Get at rev=%d observed value %q, want %q (from write rev=%d)", ev.rev, ev.val, want, writeRevs[idx])
		}
	}

	// 3. Final surviving quorum must hold at least the highest acknowledged CAS write.
	lastWriteRev := writeRevs[len(writeRevs)-1]
	wantFinal := writeByRev[lastWriteRev]
	survivor := srvs[(leaderIdx+1)%3]
	fctx, fcancel := context.WithTimeout(context.Background(), 5*time.Second)
	finalResp, ferr := survivor.Range(fctx, &pb.RangeRequest{Key: []byte(key)})
	fcancel()
	if ferr != nil || len(finalResp.Kvs) != 1 {
		t.Fatalf("final surviving quorum Range failed: err=%v resp=%v", ferr, finalResp)
	}
	finalVal := string(finalResp.Kvs[0].Value)
	finalMod := finalResp.Kvs[0].ModRevision
	if finalMod < lastWriteRev || (finalMod == lastWriteRev && finalVal != wantFinal) {
		t.Fatalf("final surviving quorum state regressed: modRev=%d val=%q, want >= rev=%d (%q)", finalMod, finalVal, lastWriteRev, wantFinal)
	}
	if finalMod > lastWriteRev {
		if _, ok := attemptedAt[finalVal]; !ok {
			t.Fatalf("final surviving quorum observed unproposed value %q at modRev=%d", finalVal, finalMod)
		}
	}
	t.Logf("linearizability verified: %d total events, %d CAS writes across live leader failover", len(events), len(writeByRev)-1)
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

func checkRealTimeMonotonicity(events []linEvent) error {
	for i := range events {
		for j := range events {
			if events[i].end.Before(events[j].start) && events[j].rev < events[i].rev {
				return fmt.Errorf("linearizability violation: %s(rev=%d) completed before %s(rev=%d) started",
					events[i].kind, events[i].rev, events[j].kind, events[j].rev)
			}
		}
	}
	return nil
}

// TestLinearizabilityCheckerRejectsStaleRead verifies the real-time monotonicity
// checker catches a synthetic stale read (negative test).
func TestLinearizabilityCheckerRejectsStaleRead(t *testing.T) {
	t.Parallel()
	t0 := time.Now()
	evs := []linEvent{
		{kind: "cas", start: t0, end: t0.Add(10 * time.Millisecond), rev: 5},
		{kind: "get", start: t0.Add(20 * time.Millisecond), end: t0.Add(30 * time.Millisecond), rev: 4},
	}
	if err := checkRealTimeMonotonicity(evs); err == nil {
		t.Fatalf("expected checkRealTimeMonotonicity to reject stale read rev=4 after rev=5")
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

	const keyA, keyB = "/bank/a", "/bank/b"
	const totalBalance = 200
	seedCtx, seedCancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err = srvs[leaderIdx].Txn(seedCtx, &pb.TxnRequest{
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(keyA), Value: []byte("100")}}},
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(keyB), Value: []byte("100")}}},
		},
	})
	seedCancel()
	if err != nil {
		t.Fatalf("seed bank accounts: %v", err)
	}

	var mu sync.Mutex
	var events []linEvent
	var transfers atomic.Int64
	stopCh := make(chan struct{})
	var wg sync.WaitGroup

	// 4 concurrent multi-key CAS transfer workers across all 3 servers.
	for w := range 4 {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for idx := w; ; idx++ {
				select {
				case <-stopCh:
					return
				default:
				}
				srv := srvs[idx%3]
				rctx, rcancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
				rr, rerr := srv.Txn(rctx, &pb.TxnRequest{
					Success: []*pb.RequestOp{
						{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte(keyA)}}},
						{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte(keyB)}}},
					},
				})
				rcancel()
				if rerr != nil || len(rr.Responses) != 2 {
					time.Sleep(15 * time.Millisecond)
					continue
				}
				kvsA := rr.Responses[0].GetResponseRange().Kvs
				kvsB := rr.Responses[1].GetResponseRange().Kvs
				if len(kvsA) != 1 || len(kvsB) != 1 {
					continue
				}
				a, errA := strconv.Atoi(string(kvsA[0].Value))
				b, errB := strconv.Atoi(string(kvsB[0].Value))
				if errA != nil || errB != nil || a+b != totalBalance {
					t.Errorf("torn balance read in writer: a=%d b=%d (sum=%d != %d)", a, b, a+b, totalBalance)
					return
				}
				nextA, nextB := a-1, b+1
				if a <= 10 {
					nextA, nextB = a+1, b-1
				}
				t0 := time.Now()
				tctx, tcancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
				tr, terr := srv.Txn(tctx, &pb.TxnRequest{
					Compare: []*pb.Compare{
						{Target: pb.Compare_MOD, Result: pb.Compare_EQUAL, Key: []byte(keyA), TargetUnion: &pb.Compare_ModRevision{ModRevision: kvsA[0].ModRevision}},
						{Target: pb.Compare_MOD, Result: pb.Compare_EQUAL, Key: []byte(keyB), TargetUnion: &pb.Compare_ModRevision{ModRevision: kvsB[0].ModRevision}},
					},
					Success: []*pb.RequestOp{
						{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(keyA), Value: []byte(strconv.Itoa(nextA))}}},
						{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(keyB), Value: []byte(strconv.Itoa(nextB))}}},
					},
				})
				tcancel()
				t1 := time.Now()
				if terr == nil && tr.Succeeded {
					transfers.Add(1)
					mu.Lock()
					events = append(events, linEvent{kind: "cas", start: t0, end: t1, rev: tr.Header.Revision})
					mu.Unlock()
				}
			}
		}(w)
	}

	// 2 concurrent linearizable multi-key readers across all 3 servers (including partitioned old leader).
	for r := range 2 {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			for idx := r; ; idx++ {
				select {
				case <-stopCh:
					return
				default:
				}
				srv := srvs[idx%3]
				t0 := time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
				rr, rerr := srv.Txn(ctx, &pb.TxnRequest{
					Success: []*pb.RequestOp{
						{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte(keyA)}}},
						{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte(keyB)}}},
					},
				})
				cancel()
				t1 := time.Now()
				if rerr != nil || len(rr.Responses) != 2 {
					continue
				}
				kvsA := rr.Responses[0].GetResponseRange().Kvs
				kvsB := rr.Responses[1].GetResponseRange().Kvs
				if len(kvsA) != 1 || len(kvsB) != 1 {
					continue
				}
				a, errA := strconv.Atoi(string(kvsA[0].Value))
				b, errB := strconv.Atoi(string(kvsB[0].Value))
				if errA != nil || errB != nil || a+b != totalBalance {
					t.Errorf("torn multi-key read at rev=%d: a=%d b=%d (sum=%d != %d)", rr.Header.Revision, a, b, a+b, totalBalance)
					return
				}
				mu.Lock()
				events = append(events, linEvent{kind: "get", start: t0, end: t1, rev: rr.Header.Revision})
				mu.Unlock()
			}
		}(r)
	}

	// Keep the healthy and post-heal workload windows fixed. Only inbound
	// traffic to the old leader is cut, so its heartbeats can still arrive
	// until CheckQuorum steps it down. A change to leader 0 is not an election.
	time.Sleep(500 * time.Millisecond)
	oldLeaderID := srvs[leaderIdx].cfg.MemberID
	for _, s := range srvs {
		if id := s.raft.leader.Load(); id != oldLeaderID {
			close(stopCh)
			wg.Wait()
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
		close(stopCh)
		wg.Wait()
		t.Fatalf("no quorum agreement while partitioning leader %d: members %d and %d reported %d and %d",
			oldLeaderID, first.cfg.MemberID, second.cfg.MemberID, firstLeader, secondLeader)
	}
	t.Logf("partitioned leader %d; survivors agreed on leader %d after %s", oldLeaderID, firstLeader, elapsed)
	time.Sleep(1000 * time.Millisecond)
	close(stopCh)
	wg.Wait()
	if transfers.Load() < 5 || len(events) < 20 {
		t.Fatalf("too few completed multi-key ops across partition+heal: transfers=%d events=%d", transfers.Load(), len(events))
	}
	if err := checkRealTimeMonotonicity(events); err != nil {
		t.Fatalf("%v", err)
	}

	// Verify all 3 nodes converge to the exact same final (a, b) with a+b == 200 after heal.
	var wantA, wantB string
	for i, s := range srvs {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		rr, rerr := s.Txn(ctx, &pb.TxnRequest{
			Success: []*pb.RequestOp{
				{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte(keyA)}}},
				{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte(keyB)}}},
			},
		})
		cancel()
		if rerr != nil || len(rr.Responses) != 2 {
			t.Fatalf("post-heal node %d Txn Range: err=%v", i+1, rerr)
		}
		gotA := string(rr.Responses[0].GetResponseRange().Kvs[0].Value)
		gotB := string(rr.Responses[1].GetResponseRange().Kvs[0].Value)
		a, _ := strconv.Atoi(gotA)
		b, _ := strconv.Atoi(gotB)
		if a+b != totalBalance {
			t.Fatalf("post-heal node %d balance broken: a=%d b=%d", i+1, a, b)
		}
		if i == 0 {
			wantA, wantB = gotA, gotB
		} else if gotA != wantA || gotB != wantB {
			t.Fatalf("post-heal divergence: node 1 has (%s,%s) vs node %d has (%s,%s)", wantA, wantB, i+1, gotA, gotB)
		}
	}
	t.Logf("partition: revision order, balance and convergence checked for %d events, %d transfers, final=(%s,%s)", len(events), transfers.Load(), wantA, wantB)
}
