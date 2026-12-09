package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
	"github.com/ameukam/x-etcd/mvcc"
	"github.com/ameukam/x-etcd/storage"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freeAddr: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func TestP1SharedLeaseExpiryDistinctRevsWatchResume(t *testing.T) {
	srv, err := New(Config{
		ListenAddr: "127.0.0.1:0",
		Backend:    storage.Config{Type: "pebble", Dir: t.TempDir()},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{srv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	lr, err := cli.Grant(ctx, 1)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	const nKeys = 5
	var lastPutRev int64
	for i := range nKeys {
		pr, err := cli.Put(ctx, fmt.Sprintf("/events/e-%d", i), "ev", clientv3.WithLease(lr.ID))
		if err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
		lastPutRev = pr.Header.Revision
	}

	wch := cli.Watch(ctx, "/events/", clientv3.WithPrefix(), clientv3.WithRev(lastPutRev+1))

	// Wait for lease TTL (1s) to expire automatically via min-heap expireLoop.
	var delRevs []int64
	var delKeys []string
	deadline := time.After(4 * time.Second)
	for len(delRevs) < nKeys {
		select {
		case resp := <-wch:
			for _, ev := range resp.Events {
				if ev.Type == mvccpb.DELETE {
					delRevs = append(delRevs, ev.Kv.ModRevision)
					delKeys = append(delKeys, string(ev.Kv.Key))
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for lease expiry deletes: got %d/%d", len(delRevs), nKeys)
		}
	}

	// Every expired key must have a strictly distinct monotonic revision (#110210).
	for i := 1; i < len(delRevs); i++ {
		if delRevs[i] <= delRevs[i-1] {
			t.Fatalf("shared lease expiry reused revision: %v", delRevs)
		}
	}

	// Simulate watcher disconnecting after 2nd delete and resuming at delRevs[1]+1:
	// MUST receive the remaining 3 deletes without skipping any (#110210).
	resumeCh := cli.Watch(ctx, "/events/", clientv3.WithPrefix(), clientv3.WithRev(delRevs[1]+1))
	var resumed []string
	rDeadline := time.After(2 * time.Second)
	for len(resumed) < nKeys-2 {
		select {
		case resp := <-resumeCh:
			for _, ev := range resp.Events {
				if ev.Type == mvccpb.DELETE {
					resumed = append(resumed, string(ev.Kv.Key))
				}
			}
		case <-rDeadline:
			t.Fatalf("resumed watch missed deletes after rev %d: got %v want %v", delRevs[1], resumed, delKeys[2:])
		}
	}
}

func TestP1LeaseMinHeapExpiryOrderAndRenew(t *testing.T) {
	srv, err := New(Config{
		ListenAddr: "127.0.0.1:0",
		Backend:    storage.Config{Type: "pebble", Dir: t.TempDir()},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{srv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Grant 50 long-TTL leases (30s) and 5 short-TTL leases (1s), renewing one of the short ones.
	for range 50 {
		if _, err := cli.Grant(ctx, 30); err != nil {
			t.Fatalf("Grant 30s: %v", err)
		}
	}
	var shortIDs []clientv3.LeaseID
	for i := range 5 {
		r, err := cli.Grant(ctx, 1)
		if err != nil {
			t.Fatalf("Grant 1s: %v", err)
		}
		shortIDs = append(shortIDs, r.ID)
		if _, err := cli.Put(ctx, fmt.Sprintf("/short/%d", i), "x", clientv3.WithLease(r.ID)); err != nil {
			t.Fatalf("Put short %d: %v", i, err)
		}
	}

	// Keep shortIDs[0] alive while letting shortIDs[1..4] expire.
	kaCtx, kaCancel := context.WithCancel(ctx)
	defer kaCancel()
	kaCh, err := cli.KeepAlive(kaCtx, shortIDs[0])
	if err != nil {
		t.Fatalf("KeepAlive: %v", err)
	}
	go func() {
		for range kaCh {
		}
	}()

	waitUntil(t, 4*time.Second, func() bool {
		resp, err := cli.Get(ctx, "/short/", clientv3.WithPrefix())
		return err == nil && len(resp.Kvs) == 1 && string(resp.Kvs[0].Key) == "/short/0"
	})

	// Verify heap invariant: len(expHeap) == len(leases) == 51 and every heapIdx matches its slot.
	assertHeapInvariant := func(want int) {
		t.Helper()
		srv.leases.mu.RLock()
		defer srv.leases.mu.RUnlock()
		if len(srv.leases.leases) != want || len(srv.leases.expHeap) != want {
			t.Fatalf("heap/map mismatch: leases=%d expHeap=%d want %d", len(srv.leases.leases), len(srv.leases.expHeap), want)
		}
		for i, r := range srv.leases.expHeap {
			if r.heapIdx != i {
				t.Fatalf("stale heapIdx at slot %d: lease=%d heapIdx=%d", i, r.ID, r.heapIdx)
			}
		}
	}
	assertHeapInvariant(51)

	// Simulate leader failover (resetExpiries) + reload, then renew and revoke;
	// stop KeepAlive and verify shortIDs[0] still expires cleanly without duplicate heap entries.
	kaCancel()
	srv.leases.resetExpiries()
	assertHeapInvariant(51)
	if _, err := srv.leases.renew(shortIDs[0], nil); err != nil {
		t.Fatalf("renew after resetExpiries: %v", err)
	}
	assertHeapInvariant(51)

	// Grant one extra 1s lease, call reload() (which runs recover()), revoke one 30s lease,
	// and verify both shortIDs[0] and the new lease expire while heap stays consistent.
	extra, err := cli.Grant(ctx, 1)
	if err != nil {
		t.Fatalf("Grant extra: %v", err)
	}
	if _, err := cli.Put(ctx, "/short/extra", "y", clientv3.WithLease(extra.ID)); err != nil {
		t.Fatalf("Put extra: %v", err)
	}
	if err := srv.leases.reload(); err != nil {
		t.Fatalf("reload: %v", err)
	}
	assertHeapInvariant(52)

	// Revoke one of the 30s leases after reload().
	var longID int64
	srv.leases.mu.RLock()
	for id, r := range srv.leases.leases {
		if r.TTL == 30 {
			longID = id
			break
		}
	}
	srv.leases.mu.RUnlock()
	if _, err := cli.Revoke(ctx, longID); err != nil {
		t.Fatalf("Revoke after reload: %v", err)
	}
	assertHeapInvariant(51)

	// Both 1s leases must expire cleanly.
	waitUntil(t, 4*time.Second, func() bool {
		resp, err := cli.Get(ctx, "/short/", clientv3.WithPrefix())
		return err == nil && len(resp.Kvs) == 0
	})
	assertHeapInvariant(49)
}

func TestP1LeaseRenewDuringExpireRace(t *testing.T) {
	srv, err := New(Config{
		ListenAddr: "127.0.0.1:0",
		Backend:    storage.Config{Type: "pebble", Dir: t.TempDir()},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{srv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Create two 10s leases; force both to appear due, renew lease2 concurrently
	// while expireDue runs, and assert lease2 + its key survive with heap invariant intact.
	l1, err := cli.Grant(ctx, 10)
	if err != nil {
		t.Fatalf("Grant l1: %v", err)
	}
	l2, err := cli.Grant(ctx, 10)
	if err != nil {
		t.Fatalf("Grant l2: %v", err)
	}
	if _, err := cli.Put(ctx, "/race-exp/k1", "v1", clientv3.WithLease(l1.ID)); err != nil {
		t.Fatalf("Put k1: %v", err)
	}
	if _, err := cli.Put(ctx, "/race-exp/k2", "v2", clientv3.WithLease(l2.ID)); err != nil {
		t.Fatalf("Put k2: %v", err)
	}

	// Hook onCommit so the moment l1's delete commits inside expireDue, l2 is renewed.
	// Attach a watcher so onCommit fires when l1's delete commits inside expireDue,
	// renewing l2 right between pop and l2's revoke.
	_ = cli.Watch(ctx, "/race-exp/", clientv3.WithPrefix())
	waitUntil(t, 2*time.Second, func() bool { return srv.watches.HasWatchers() })

	origHook := srv.watches.Notify
	var renewed atomic.Bool
	srv.store.SetCommitHook(func(rev int64, evs []mvcc.Event) {
		if renewed.CompareAndSwap(false, true) {
			_, _ = srv.leases.renew(l2.ID, nil)
		}
		origHook(rev, evs)
	})

	// Make l1 expire slightly before l2 so l1 is deterministically popped and revoked first.
	past := time.Now().Add(-time.Second)
	srv.leases.mu.Lock()
	r1Rec := srv.leases.leases[l1.ID]
	r2Rec := srv.leases.leases[l2.ID]
	r1Rec.expiry = past.Add(-time.Millisecond)
	r2Rec.expiry = past
	r1Rec.heapIdx = 0
	r2Rec.heapIdx = 1
	srv.leases.expHeap = leaseHeap{r1Rec, r2Rec}
	srv.leases.mu.Unlock()

	srv.leases.expireDue(time.Now())
	if !renewed.Load() {
		t.Fatalf("expected commit hook to fire and renew l2 mid-expireDue")
	}

	// l1 must be expired/deleted; l2 must survive because it was renewed before its revoke ran.
	r1, err := cli.Get(ctx, "/race-exp/k1")
	if err != nil || len(r1.Kvs) != 0 {
		t.Fatalf("expected k1 expired, got len=%d err=%v", len(r1.Kvs), err)
	}
	r2, err := cli.Get(ctx, "/race-exp/k2")
	if err != nil || len(r2.Kvs) != 1 {
		t.Fatalf("expected renewed lease l2 key k2 to survive, got len=%d err=%v", len(r2.Kvs), err)
	}
	srv.leases.mu.RLock()
	nLeases := len(srv.leases.leases)
	nHeap := len(srv.leases.expHeap)
	idx := -1
	if rec, ok := srv.leases.leases[l2.ID]; ok {
		idx = rec.heapIdx
	}
	srv.leases.mu.RUnlock()
	if nLeases != 1 || nHeap != 1 || idx != 0 {
		t.Fatalf("heap invariant broken after renew-during-expire: leases=%d heap=%d idx=%d", nLeases, nHeap, idx)
	}
}

func TestP1MaxRequestBytesAndRangeAdmission(t *testing.T) {
	srv, err := New(Config{
		ListenAddr:          "127.0.0.1:0",
		Backend:             storage.Config{Type: "pebble", Dir: t.TempDir()},
		MaxRequestBytes:     1024,
		MaxConcurrentRanges: 1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{srv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Oversized Put and Txn rejected with ErrRequestTooLarge.
	big := strings.Repeat("a", 2048)
	if _, err := cli.Put(ctx, "/big", big); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Fatalf("oversized Put expected ErrRequestTooLarge, got %v", err)
	}
	if _, err := cli.Txn(ctx).Then(clientv3.OpPut("/big", big)).Commit(); !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Fatalf("oversized Txn expected ErrRequestTooLarge, got %v", err)
	}
	// Normal Put succeeds.
	if _, err := cli.Put(ctx, "/ok", "hello"); err != nil {
		t.Fatalf("small Put failed: %v", err)
	}

	// Saturate MaxConcurrentRanges=1 -> both Range and RangeStream shed with ErrRequestTooManyRequests.
	srv.rangeSem <- struct{}{}
	if _, err := cli.Get(ctx, "/ok"); !errors.Is(err, rpctypes.ErrRequestTooManyRequests) {
		<-srv.rangeSem
		t.Fatalf("saturated Range expected ErrRequestTooManyRequests, got %v", err)
	}
	if _, err := cli.GetStream(ctx, "/ok"); !errors.Is(err, rpctypes.ErrRequestTooManyRequests) {
		<-srv.rangeSem
		t.Fatalf("saturated RangeStream expected ErrRequestTooManyRequests, got %v", err)
	}
	<-srv.rangeSem

	// After slot release, both succeed.
	if resp, err := cli.Get(ctx, "/ok"); err != nil || len(resp.Kvs) != 1 {
		t.Fatalf("Range after slot release: resp=%+v err=%v", resp, err)
	}
	if resp, err := cli.GetStream(ctx, "/ok"); err != nil || len(resp.Kvs) != 1 {
		t.Fatalf("RangeStream after slot release: resp=%+v err=%v", resp, err)
	}
}

func TestP1CorruptCheckSingleNodeAnd3NodeRaft(t *testing.T) {
	// 1. Single-node bitflip detection raises CORRUPT alarm and fails /readyz.
	srv, err := New(Config{
		ListenAddr:        "127.0.0.1:0",
		MetricsListenAddr: "127.0.0.1:0",
		Backend:           storage.Config{Type: "pebble", Dir: t.TempDir()},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{srv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pr, err := cli.Put(ctx, "/c/k", "clean-value")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := srv.CheckCorruption(ctx); err != nil {
		t.Fatalf("clean CheckCorruption failed: %v", err)
	}

	// Flip 1 bit in persisted MVCC record.
	var rk [18]byte
	rk[0], rk[1] = 'm', '/'
	binary.BigEndian.PutUint64(rk[2:10], uint64(pr.Header.Revision))
	raw, ok, err := srv.backend.Get(rk[:])
	if err != nil || !ok {
		t.Fatalf("backend Get: ok=%v err=%v", ok, err)
	}
	bad := append([]byte(nil), raw...)
	bad[len(bad)-5] ^= 0x80
	if err := srv.backend.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: rk[:], Value: bad}}); err != nil {
		t.Fatalf("inject bitflip: %v", err)
	}
	if err := srv.CheckCorruption(ctx); !errors.Is(err, mvcc.ErrCorrupt) {
		t.Fatalf("expected mvcc.ErrCorrupt, got %v", err)
	}
	if !srv.corruptAlarm.Load() {
		t.Fatalf("expected CORRUPT alarm active after CheckCorruption")
	}
	httpResp, err := http.Get("http://" + srv.MetricsAddr() + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz expected 503 after CORRUPT, got %d", httpResp.StatusCode)
	}

	// 2. 3-node Raft cross-peer HashKV corrupt check detects silent follower divergence.
	p1, p2, p3 := freeAddr(t), freeAddr(t), freeAddr(t)
	cluster := []Peer{
		{ID: 1, Name: "n1", PeerAddr: p1},
		{ID: 2, Name: "n2", PeerAddr: p2},
		{ID: 3, Name: "n3", PeerAddr: p3},
	}
	nodes, err := StartCluster([]Config{
		{Name: "n1", ListenAddr: "127.0.0.1:0", PeerAddr: p1, InitialCluster: cluster, ClusterID: 77, MemberID: 1, Backend: storage.Config{Type: "pebble", Dir: t.TempDir()}},
		{Name: "n2", ListenAddr: "127.0.0.1:0", PeerAddr: p2, InitialCluster: cluster, ClusterID: 77, MemberID: 2, Backend: storage.Config{Type: "pebble", Dir: t.TempDir()}},
		{Name: "n3", ListenAddr: "127.0.0.1:0", PeerAddr: p3, InitialCluster: cluster, ClusterID: 77, MemberID: 3, Backend: storage.Config{Type: "pebble", Dir: t.TempDir()}},
	})
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	defer func() {
		for _, n := range nodes {
			_ = n.Stop()
		}
	}()

	var leader, follower *Server
	waitUntil(t, 5*time.Second, func() bool {
		for _, n := range nodes {
			if n.leaderID() == n.cfg.MemberID {
				leader = n
			}
		}
		if leader == nil {
			return false
		}
		for _, n := range nodes {
			if n != leader {
				follower = n
				return true
			}
		}
		return false
	})

	c3, err := clientv3.New(clientv3.Config{Endpoints: []string{leader.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("c3: %v", err)
	}
	defer c3.Close()

	putResp, err := c3.Put(ctx, "/cluster/key", "consistent-value")
	if err != nil {
		t.Fatalf("cluster Put: %v", err)
	}
	waitUntil(t, 3*time.Second, func() bool {
		return follower.store.Rev() >= putResp.Header.Revision
	})

	// Clean 3-node cluster passes cross-peer HashKV check.
	if err := leader.CheckCorruption(ctx); err != nil {
		t.Fatalf("clean 3-node CheckCorruption failed: %v", err)
	}

	// Inject silent local divergence on follower (bypassing Raft) and assert leader catches it.
	if _, _, err := follower.store.Put(&pb.PutRequest{Key: []byte("/cluster/key"), Value: []byte("diverged-value")}); err != nil {
		t.Fatalf("follower local tamper: %v", err)
	}
	// Advance leader rev once more? No, query at leader's rev compares follower's state at leader's rev;
	// put a new key on leader so both share the new rev while differing on /cluster/key!
	put2, err := c3.Put(ctx, "/cluster/sync", "ok")
	if err != nil {
		t.Fatalf("cluster Put2: %v", err)
	}
	waitUntil(t, 3*time.Second, func() bool {
		return follower.store.Rev() >= put2.Header.Revision
	})
	if err := leader.CheckCorruption(ctx); err == nil {
		t.Fatalf("expected cross-peer CheckCorruption mismatch after follower divergence")
	}
	if !leader.corruptAlarm.Load() {
		t.Fatalf("expected leader CORRUPT alarm active after cross-peer mismatch")
	}
}
