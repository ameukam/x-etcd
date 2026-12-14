package server_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
	"github.com/ameukam/x-etcd/mvcc"
	"github.com/ameukam/x-etcd/server"
	"github.com/ameukam/x-etcd/storage"
)

func newTestClient(t *testing.T, addr string) *clientv3.Client {
	t.Helper()
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{addr},
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("clientv3.New: %v", err)
	}
	return cli
}

func freeTestPort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freeTestPort: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func TestServerEtcdV3EndToEnd(t *testing.T) {
	dir := t.TempDir()
	srv, err := server.New(server.Config{
		Name:       "test-1",
		ListenAddr: "127.0.0.1:0",
		Backend:    storage.Config{Type: "pebble", Dir: dir},
	})
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("server.Start: %v", err)
	}
	defer srv.Stop()

	cli := newTestClient(t, srv.Addr())
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	lr, err := cli.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	wch := cli.Watch(ctx, "/k8s/", clientv3.WithPrefix(), clientv3.WithCreatedNotify())
	if resp := <-wch; !resp.Created {
		t.Fatalf("watch not created")
	}

	tr, err := cli.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision("/k8s/node-1"), "=", 0)).
		Then(clientv3.OpPut("/k8s/node-1", "ready", clientv3.WithLease(lr.ID))).
		Commit()
	if err != nil || !tr.Succeeded {
		t.Fatalf("Txn failed: err=%v ok=%v", err, tr)
	}

	select {
	case resp := <-wch:
		if len(resp.Events) != 1 || string(resp.Events[0].Kv.Value) != "ready" {
			t.Fatalf("unexpected watch event: %+v", resp.Events)
		}
	case <-ctx.Done():
		t.Fatalf("timeout waiting for watch event")
	}

	if _, err := cli.Revoke(ctx, lr.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	gr, err := cli.Get(ctx, "/k8s/node-1")
	if err != nil || len(gr.Kvs) != 0 {
		t.Fatalf("key should be deleted after lease revoke: err=%v kvs=%+v", err, gr)
	}
}

func TestRegisteredBackendsPresent(t *testing.T) {
	want := []string{"badger", "gcs", "memory", "pebble", "rocksdb", "spanner"}
	for _, name := range want {
		if !storage.IsRegistered(name) {
			t.Errorf("required backend %q is not registered (have: %v)", name, storage.Registered())
		}
	}
}

// failingBackend wraps a Backend and fails Batch on demand to verify MVCC atomic rollback.
type failingBackend struct {
	storage.Backend
	failBatch bool
}

func (f *failingBackend) Batch(ops []storage.WriteOp) error {
	if f.failBatch {
		return errors.New("injected disk full")
	}
	return f.Backend.Batch(ops)
}

func TestMVCCRollbackOnBackendError(t *testing.T) {
	fb := &failingBackend{Backend: storage.NewMemory()}
	st, err := mvcc.Open(fb)
	if err != nil {
		t.Fatalf("mvcc.Open: %v", err)
	}
	if _, _, err := st.Put(&pb.PutRequest{Key: []byte("k1"), Value: []byte("v1")}); err != nil {
		t.Fatalf("initial Put: %v", err)
	}
	revBefore := st.Rev()

	// Inject I/O error on update + new key + delete.
	fb.failBatch = true
	if _, _, err := st.Put(&pb.PutRequest{Key: []byte("k1"), Value: []byte("corrupt")}); err == nil {
		t.Fatalf("expected injected error on update")
	}
	if _, _, err := st.Put(&pb.PutRequest{Key: []byte("k2"), Value: []byte("ghost")}); err == nil {
		t.Fatalf("expected injected error on insert")
	}
	if _, _, err := st.DeleteRange(&pb.DeleteRangeRequest{Key: []byte("k1")}); err == nil {
		t.Fatalf("expected injected error on delete")
	}
	fb.failBatch = false

	if st.Rev() != revBefore {
		t.Fatalf("revision mutated despite failed Batch: got %d want %d", st.Rev(), revBefore)
	}
	r1, _, err := st.Range(&pb.RangeRequest{Key: []byte("k1")})
	if err != nil || len(r1.Kvs) != 1 || string(r1.Kvs[0].Value) != "v1" {
		t.Fatalf("k1 corrupted after failed Batch: err=%v kvs=%+v", err, r1)
	}
	r2, _, err := st.Range(&pb.RangeRequest{Key: []byte("k2")})
	if err != nil || len(r2.Kvs) != 0 {
		t.Fatalf("ghost key k2 survived rollback: err=%v kvs=%+v", err, r2)
	}
}

func TestRaft3NodeFullRestartPersistence(t *testing.T) {
	root := t.TempDir()
	peers := make([]server.Peer, 3)
	for i := range 3 {
		peers[i] = server.Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("n%d", i+1),
			PeerAddr: freeTestPort(t),
		}
	}
	makeCfgs := func() []server.Config {
		cfgs := make([]server.Config, 3)
		for i := range 3 {
			dir := filepath.Join(root, fmt.Sprintf("node-%d", i+1))
			_ = os.MkdirAll(dir, 0o755)
			cfgs[i] = server.Config{
				Name:           peers[i].Name,
				ListenAddr:     "127.0.0.1:0",
				PeerAddr:       peers[i].PeerAddr,
				InitialCluster: peers,
				ClusterID:      99,
				MemberID:       peers[i].ID,
				Backend:        storage.Config{Type: "pebble", Dir: dir},
			}
		}
		return cfgs
	}

	waitLeader := func(nodes []*server.Server) int {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			for _, n := range nodes {
				cli := newTestClient(t, n.Addr())
				c, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				st, err := cli.Status(c, n.Addr())
				cancel()
				_ = cli.Close()
				if err == nil && st.Leader != 0 {
					for idx := range peers {
						if peers[idx].ID == st.Leader {
							return idx
						}
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("no leader elected within 5s")
		return -1
	}

	// Boot 1: write replicated key
	nodes1, err := server.StartCluster(makeCfgs())
	if err != nil {
		t.Fatalf("StartCluster 1: %v", err)
	}
	lIdx := waitLeader(nodes1)
	cli := newTestClient(t, nodes1[lIdx].Addr())
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	pr, err := cli.Put(c, "/raft/durable", "persisted-across-restart")
	if err != nil {
		cancel()
		_ = cli.Close()
		for _, n := range nodes1 {
			_ = n.Stop()
		}
		t.Fatalf("Put failed: %v", err)
	}
	// Deterministic application errors must not kill the Raft apply loop.
	if _, err := cli.Compact(c, pr.Header.Revision+1000); err == nil {
		cancel()
		_ = cli.Close()
		t.Fatalf("expected future-rev Compact error")
	}
	if _, err := cli.Put(c, "/raft/missing", "", clientv3.WithIgnoreValue()); err == nil {
		cancel()
		_ = cli.Close()
		t.Fatalf("expected missing-key IgnoreValue error")
	}
	// Subsequent valid write must still commit cleanly after app-level errors.
	pr2, err := cli.Put(c, "/raft/after-err", "still-alive")
	cancel()
	_ = cli.Close()
	if err != nil {
		for _, n := range nodes1 {
			_ = n.Stop()
		}
		t.Fatalf("Put after app error failed: %v", err)
	}
	for _, n := range nodes1 {
		_ = n.Stop()
	}

	// Boot 2: full-cluster restart on same Pebble dirs (recovers Raft HardState, log, appliedIndex, MVCC)
	nodes2, err := server.StartCluster(makeCfgs())
	if err != nil {
		t.Fatalf("StartCluster 2: %v", err)
	}
	defer func() {
		for _, n := range nodes2 {
			_ = n.Stop()
		}
	}()
	lIdx2 := waitLeader(nodes2)
	cli2 := newTestClient(t, nodes2[lIdx2].Addr())
	defer cli2.Close()
	c2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	gr, err := cli2.Get(c2, "/raft/durable")
	if err != nil || len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != "persisted-across-restart" {
		t.Fatalf("data missing after full 3-node Raft restart: err=%v kvs=%+v", err, gr)
	}
	kv := gr.Kvs[0]
	if kv.Version != 1 || kv.CreateRevision != pr.Header.Revision || kv.ModRevision != pr.Header.Revision {
		t.Fatalf("duplicate Raft replay detected: got ver=%d create=%d mod=%d, want ver=1 rev=%d",
			kv.Version, kv.CreateRevision, kv.ModRevision, pr.Header.Revision)
	}
	gr2, err := cli2.Get(c2, "/raft/after-err")
	if err != nil || len(gr2.Kvs) != 1 || string(gr2.Kvs[0].Value) != "still-alive" || gr2.Kvs[0].Version != 1 || gr2.Kvs[0].ModRevision != pr2.Header.Revision {
		t.Fatalf("post-error write mismatch after restart: err=%v kvs=%+v", err, gr2)
	}
}

// Helper subprocess entrypoint for TestCrashDurabilitySIGKILL.
func TestCrashHelperProcess(t *testing.T) {
	if os.Getenv("XETCD_CRASH_HELPER") != "1" {
		return
	}
	backend := os.Getenv("XETCD_CRASH_BACKEND")
	dir := os.Getenv("XETCD_CRASH_DIR")
	srv, err := server.New(server.Config{
		Name:       "crash-node",
		ListenAddr: "127.0.0.1:0",
		Backend:    storage.Config{Type: backend, Dir: dir},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "boot err: %v\n", err)
		os.Exit(2)
	}
	if err := srv.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "start err: %v\n", err)
		os.Exit(2)
	}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{srv.Addr()},
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	if _, err := cli.Put(ctx, "/crash/key", "survived-sigkill"); err != nil {
		cancel()
		fmt.Fprintf(os.Stderr, "put err: %v\n", err)
		os.Exit(2)
	}
	cancel()
	// Terminate immediately with SIGKILL (no Close(), no Flush()).
	p, _ := os.FindProcess(os.Getpid())
	_ = p.Kill()
}

func TestCrashDurabilitySIGKILL(t *testing.T) {
	for _, be := range []string{"pebble", "badger", "rocksdb"} {
		t.Run(be, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestCrashHelperProcess$")
			cmd.Env = append(os.Environ(),
				"XETCD_CRASH_HELPER=1",
				"XETCD_CRASH_BACKEND="+be,
				"XETCD_CRASH_DIR="+dir,
			)
			// Expect non-zero exit (SIGKILL).
			if err := cmd.Run(); err == nil {
				t.Fatalf("expected child process to die via SIGKILL")
			}

			// Reopen backend without prior Close() and verify acked write survived.
			srv, err := server.New(server.Config{
				Name:       "recover-node",
				ListenAddr: "127.0.0.1:0",
				Backend:    storage.Config{Type: be, Dir: dir},
			})
			if err != nil {
				t.Fatalf("reopen %s after SIGKILL failed: %v", be, err)
			}
			if err := srv.Start(); err != nil {
				_ = srv.Stop()
				t.Fatalf("start after SIGKILL: %v", err)
			}
			defer srv.Stop()

			cli := newTestClient(t, srv.Addr())
			defer cli.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			gr, err := cli.Get(ctx, "/crash/key")
			if err != nil || len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != "survived-sigkill" {
				t.Fatalf("%s lost acked write after SIGKILL: err=%v kvs=%+v", be, err, gr)
			}
		})
	}
}

func TestRaftSnapshotTransferToLaggingFollower(t *testing.T) {
	oldInterval := server.RaftCompactInterval
	server.RaftCompactInterval = 8
	defer func() { server.RaftCompactInterval = oldInterval }()

	root := t.TempDir()
	peers := make([]server.Peer, 3)
	for i := range 3 {
		peers[i] = server.Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("snap-n%d", i+1),
			PeerAddr: freeTestPort(t),
		}
	}
	makeCfg := func(i int) server.Config {
		dir := filepath.Join(root, fmt.Sprintf("node-%d", i+1))
		_ = os.MkdirAll(dir, 0o755)
		return server.Config{
			Name:           peers[i].Name,
			ListenAddr:     "127.0.0.1:0",
			PeerAddr:       peers[i].PeerAddr,
			InitialCluster: peers,
			ClusterID:      101,
			MemberID:       peers[i].ID,
			Backend:        storage.Config{Type: "pebble", Dir: dir},
		}
	}
	cfgs := []server.Config{makeCfg(0), makeCfg(1), makeCfg(2)}
	nodes, err := server.StartCluster(cfgs)
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Stop()
			}
		}
	}()

	findLeader := func() int {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			for _, n := range nodes {
				if n == nil {
					continue
				}
				cli := newTestClient(t, n.Addr())
				c, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				st, err := cli.Status(c, n.Addr())
				cancel()
				_ = cli.Close()
				if err == nil && st.Leader != 0 {
					for idx := range peers {
						if peers[idx].ID == st.Leader && nodes[idx] != nil {
							return idx
						}
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("no leader elected")
		return -1
	}

	lIdx := findLeader()
	lagIdx := (lIdx + 1) % 3

	// Stop one follower while leader compacts its Raft log over 15 writes.
	_ = nodes[lagIdx].Stop()
	nodes[lagIdx] = nil

	cli := newTestClient(t, nodes[lIdx].Addr())
	lc, lcancel := context.WithTimeout(context.Background(), 3*time.Second)
	lr, err := cli.Grant(lc, 60)
	lcancel()
	if err != nil {
		_ = cli.Close()
		t.Fatalf("Grant before compaction: %v", err)
	}
	for i := range 15 {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		var opts []clientv3.OpOption
		if i == 0 {
			opts = append(opts, clientv3.WithLease(lr.ID))
		}
		_, err := cli.Put(c, fmt.Sprintf("/snap/k%02d", i), fmt.Sprintf("v%02d", i), opts...)
		cancel()
		if err != nil {
			_ = cli.Close()
			t.Fatalf("Put %d failed: %v", i, err)
		}
	}
	_ = cli.Close()

	// Restart lagging follower: leader's compacted log forces MsgSnap + RestoreSnapshot.
	restarted, err := server.New(makeCfg(lagIdx))
	if err != nil {
		t.Fatalf("restart follower New: %v", err)
	}
	if err := restarted.Start(); err != nil {
		t.Fatalf("restart follower Start: %v", err)
	}
	nodes[lagIdx] = restarted

	fCli := newTestClient(t, restarted.Addr())
	defer fCli.Close()
	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	gr, err := fCli.Get(c, "/snap/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("lagging follower Get failed: %v", err)
	}
	if len(gr.Kvs) != 15 {
		t.Fatalf("lagging follower expected 15 keys after snapshot catch-up, got %d", len(gr.Kvs))
	}
	for i, kv := range gr.Kvs {
		wantK := fmt.Sprintf("/snap/k%02d", i)
		wantV := fmt.Sprintf("v%02d", i)
		if string(kv.Key) != wantK || string(kv.Value) != wantV {
			t.Fatalf("mismatch at %d: got %s=%s, want %s=%s", i, kv.Key, kv.Value, wantK, wantV)
		}
	}
	if got := restarted.RaftSnapshotsApplied(); got == 0 {
		t.Fatalf("expected lagging follower to apply >=1 Raft snapshot, got 0")
	}
	ttl, err := fCli.TimeToLive(c, lr.ID, clientv3.WithAttachedKeys())
	if err != nil || ttl.TTL <= 0 || len(ttl.Keys) != 1 || string(ttl.Keys[0]) != "/snap/k00" {
		t.Fatalf("lease missing on lagging follower after MsgSnap: err=%v ttl=%+v", err, ttl)
	}

	// Stop and restart the snapshot-restored follower again to verify clean recovery
	// across the snapshot boundary (no stale r/e/* replay errors).
	_ = fCli.Close()
	_ = restarted.Stop()
	nodes[lagIdx] = nil

	restarted2, err := server.New(makeCfg(lagIdx))
	if err != nil {
		t.Fatalf("second restart New: %v", err)
	}
	if err := restarted2.Start(); err != nil {
		t.Fatalf("second restart Start: %v", err)
	}
	nodes[lagIdx] = restarted2

	fCli2 := newTestClient(t, restarted2.Addr())
	defer fCli2.Close()
	c2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	gr2, err := fCli2.Get(c2, "/snap/", clientv3.WithPrefix())
	if err != nil || len(gr2.Kvs) != 15 {
		t.Fatalf("post-snapshot restart lost keys: err=%v len=%d", err, len(gr2.Kvs))
	}
}

func TestRaft3NodeLeaseReplicationAndFailover(t *testing.T) {
	root := t.TempDir()
	peers := make([]server.Peer, 3)
	for i := range 3 {
		peers[i] = server.Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("lease-n%d", i+1),
			PeerAddr: freeTestPort(t),
		}
	}
	cfgs := make([]server.Config, 3)
	for i := range 3 {
		dir := filepath.Join(root, fmt.Sprintf("node-%d", i+1))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("prepare member %d: %v", peers[i].ID, err)
		}
		cfgs[i] = server.Config{
			Name:           peers[i].Name,
			ListenAddr:     "127.0.0.1:0",
			PeerAddr:       peers[i].PeerAddr,
			InitialCluster: peers,
			ClusterID:      102,
			MemberID:       peers[i].ID,
			Backend:        storage.Config{Type: "pebble", Dir: dir},
		}
	}
	nodes, err := server.StartCluster(cfgs)
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	var clients [3]*clientv3.Client
	defer func() {
		for i, n := range nodes {
			if clients[i] != nil {
				if err := clients[i].Close(); err != nil {
					t.Errorf("close client %d: %v", peers[i].ID, err)
				}
			}
			if n != nil {
				if err := n.Stop(); err != nil {
					t.Errorf("stop member %d: %v", peers[i].ID, err)
				}
			}
		}
	}()

	var voters [3]leaseVoter
	for i, n := range nodes {
		addr := n.Addr()
		clients[i] = newTestClient(t, addr)
		voters[i] = leaseVoter{peers[i].ID, func(ctx context.Context) (*clientv3.StatusResponse, error) {
			return clients[i].Status(ctx, addr)
		}}
	}
	checkHeader := func(op string, h *pb.ResponseHeader, leader leaseElection) {
		t.Helper()
		want := &cfgs[leader.index]
		if h == nil || h.ClusterId != want.ClusterID || h.MemberId != want.MemberID || h.RaftTerm != leader.term {
			t.Fatalf("%s: header=%+v, want cluster=%d member=%d term=%d", op, h, want.ClusterID, want.MemberID, leader.term)
		}
	}

	initial, err := observeLeaseElection(t.Context(), t, cfgs[0].ClusterID, voters, nil)
	if err != nil {
		t.Fatal(err)
	}
	cli := clients[initial.index]
	c, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	lr, err := cli.Grant(c, 30)
	if err != nil || lr.Error != "" || lr.ID == 0 || lr.TTL != 30 {
		t.Fatalf("initial Grant: err=%v lease=%+v", err, lr)
	}
	checkHeader("initial Grant", lr.Header, initial)
	put, err := cli.Put(c, "/raft/leased-key", "alive", clientv3.WithLease(lr.ID))
	cancel()
	if err != nil {
		t.Fatalf("initial Put with lease: %v", err)
	}
	checkHeader("initial Put", put.Header, initial)

	// Stop the observed leader before starting the reelection budget.
	if err := cli.Close(); err != nil {
		t.Fatalf("close initial leader client: %v", err)
	}
	clients[initial.index] = nil
	err = nodes[initial.index].Stop()
	nodes[initial.index] = nil
	if err != nil {
		t.Fatalf("stop initial leader %d: %v", peers[initial.index].ID, err)
	}

	next, err := observeLeaseElection(t.Context(), t, cfgs[0].ClusterID, voters, &initial)
	if err != nil {
		t.Fatal(err)
	}
	nCli := clients[next.index]
	c2, cancel2 := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel2()

	ttl, err := nCli.TimeToLive(c2, lr.ID, clientv3.WithAttachedKeys())
	if err != nil || ttl.ID != lr.ID || ttl.TTL <= 0 || len(ttl.Keys) != 1 || string(ttl.Keys[0]) != "/raft/leased-key" {
		t.Fatalf("lease not replicated across failover: err=%v ttl=%+v", err, ttl)
	}
	checkHeader("reelection TimeToLive", ttl.Header, next)
	revoke, err := nCli.Revoke(c2, lr.ID)
	if err != nil {
		t.Fatalf("Revoke on new leader: %v", err)
	}
	checkHeader("reelection Revoke", revoke.Header, next)
	gr, err := nCli.Get(c2, "/raft/leased-key")
	if err != nil || len(gr.Kvs) != 0 {
		t.Fatalf("leased key not deleted after replicated revoke: err=%v kvs=%+v", err, gr)
	}
	checkHeader("reelection Get", gr.Header, next)
}

func TestRaft3NodeFollowerKeepAliveAndAuthFailover(t *testing.T) {
	root := t.TempDir()
	peers := make([]server.Peer, 3)
	for i := range 3 {
		peers[i] = server.Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("ka-n%d", i+1),
			PeerAddr: freeTestPort(t),
		}
	}
	cfgs := make([]server.Config, 3)
	for i := range 3 {
		dir := filepath.Join(root, fmt.Sprintf("node-%d", i+1))
		_ = os.MkdirAll(dir, 0o755)
		cfgs[i] = server.Config{
			Name:           peers[i].Name,
			ListenAddr:     "127.0.0.1:0",
			PeerAddr:       peers[i].PeerAddr,
			InitialCluster: peers,
			ClusterID:      103,
			MemberID:       peers[i].ID,
			Backend:        storage.Config{Type: "pebble", Dir: dir},
		}
	}
	nodes, err := server.StartCluster(cfgs)
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Stop()
			}
		}
	}()

	findLeader := func() int {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			for _, n := range nodes {
				if n == nil {
					continue
				}
				cli := newTestClient(t, n.Addr())
				c, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				st, err := cli.Status(c, n.Addr())
				cancel()
				_ = cli.Close()
				if err == nil && st.Leader != 0 {
					for idx := range peers {
						if peers[idx].ID == st.Leader && nodes[idx] != nil {
							return idx
						}
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("no leader elected")
		return -1
	}

	lIdx := findLeader()
	fIdx := (lIdx + 1) % 3

	// 1. Grant 1s-TTL lease on leader, keep alive ONLY through follower for 2.3s (>2x TTL).
	lCli := newTestClient(t, nodes[lIdx].Addr())
	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	lr, err := lCli.Grant(c, 1)
	if err != nil {
		cancel()
		_ = lCli.Close()
		t.Fatalf("Grant: %v", err)
	}
	if _, err := lCli.Put(c, "/ka/follower-alive", "yes", clientv3.WithLease(lr.ID)); err != nil {
		cancel()
		_ = lCli.Close()
		t.Fatalf("Put: %v", err)
	}

	fCli := newTestClient(t, nodes[fIdx].Addr())
	kaCtx, kaCancel := context.WithCancel(context.Background())
	kaCh, err := fCli.KeepAlive(kaCtx, lr.ID)
	if err != nil {
		kaCancel()
		cancel()
		_ = fCli.Close()
		_ = lCli.Close()
		t.Fatalf("follower KeepAlive: %v", err)
	}
	go func() {
		for range kaCh {
		}
	}()
	time.Sleep(2300 * time.Millisecond)
	gr, err := lCli.Get(c, "/ka/follower-alive")
	kaCancel()
	_ = fCli.Close()
	if err != nil || len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != "yes" {
		cancel()
		_ = lCli.Close()
		t.Fatalf("leader expired lease despite follower KeepAlive: err=%v kvs=%+v", err, gr)
	}

	// 2. Configure Auth/RBAC on leader, kill leader, verify enforcement on new leader.
	if _, err := lCli.UserAdd(c, "root", "rootpw"); err != nil {
		t.Fatalf("UserAdd root: %v", err)
	}
	if _, err := lCli.RoleAdd(c, "root"); err != nil {
		t.Fatalf("RoleAdd root: %v", err)
	}
	if _, err := lCli.UserGrantRole(c, "root", "root"); err != nil {
		t.Fatalf("UserGrantRole root: %v", err)
	}
	if _, err := lCli.UserAdd(c, "bob", "bobpw"); err != nil {
		t.Fatalf("UserAdd bob: %v", err)
	}
	if _, err := lCli.RoleAdd(c, "bobrole"); err != nil {
		t.Fatalf("RoleAdd bobrole: %v", err)
	}
	if _, err := lCli.RoleGrantPermission(c, "bobrole", "/bob/", "/bob0", clientv3.PermReadWrite); err != nil {
		t.Fatalf("RoleGrantPermission: %v", err)
	}
	if _, err := lCli.UserGrantRole(c, "bob", "bobrole"); err != nil {
		t.Fatalf("UserGrantRole bob: %v", err)
	}
	if _, err := lCli.AuthEnable(c); err != nil {
		t.Fatalf("AuthEnable: %v", err)
	}
	cancel()
	_ = lCli.Close()

	// Kill leader and verify RBAC enforcement on new leader.
	_ = nodes[lIdx].Stop()
	nodes[lIdx] = nil
	newLeaderIdx := findLeader()
	newAddr := nodes[newLeaderIdx].Addr()

	unauthCli := newTestClient(t, newAddr)
	defer unauthCli.Close()
	c2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	if _, err := unauthCli.Put(c2, "/bob/unauth", "nope"); err == nil {
		t.Fatalf("unauthenticated Put succeeded on new leader after failover")
	}

	// Verify forged 5-part root token with wrong HMAC secret is rejected.
	conn, err := grpc.NewClient(newAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()
	forgedSec := sha256.Sum256([]byte("x-etcd-cluster-103"))
	payload := fmt.Sprintf("%s.%d.%d.deadbeef", hex.EncodeToString([]byte("root")), 8, time.Now().Add(time.Hour).Unix())
	mac := hmac.New(sha256.New, forgedSec[:])
	_, _ = mac.Write([]byte(payload))
	forgedTok := payload + "." + hex.EncodeToString(mac.Sum(nil))
	forgedCtx := metadata.AppendToOutgoingContext(c2, "token", forgedTok)
	kvCli := pb.NewKVClient(conn)
	if _, err := kvCli.Put(forgedCtx, &pb.PutRequest{Key: []byte("/forged"), Value: []byte("pwn")}); err == nil {
		t.Fatalf("forged 5-part root token was accepted!")
	}
	bobCli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{newAddr},
		DialTimeout: 3 * time.Second,
		Username:    "bob",
		Password:    "bobpw",
	})
	if err != nil {
		t.Fatalf("bob client: %v", err)
	}
	defer bobCli.Close()
	if _, err := bobCli.Put(c2, "/bob/ok", "1"); err != nil {
		t.Fatalf("bob allowed Put failed on new leader: %v", err)
	}
	if _, err := bobCli.Put(c2, "/secret/denied", "1"); err == nil {
		t.Fatalf("bob denied Put succeeded on new leader")
	}
	// Changing bob's password must invalidate bob's old token immediately.
	authCli := pb.NewAuthClient(conn)
	authResp, err := authCli.Authenticate(c2, &pb.AuthenticateRequest{Name: "bob", Password: "bobpw"})
	if err != nil {
		t.Fatalf("bob Authenticate: %v", err)
	}
	oldBobCtx := metadata.AppendToOutgoingContext(c2, "token", authResp.Token)
	rootCli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{newAddr},
		DialTimeout: 3 * time.Second,
		Username:    "root",
		Password:    "rootpw",
	})
	if err != nil {
		t.Fatalf("root client: %v", err)
	}
	defer rootCli.Close()
	if _, err := rootCli.UserChangePassword(c2, "bob", "bobpw2"); err != nil {
		t.Fatalf("UserChangePassword: %v", err)
	}
	if _, err := kvCli.Put(oldBobCtx, &pb.PutRequest{Key: []byte("/bob/stale"), Value: []byte("no")}); err == nil {
		t.Fatalf("stale bob token was accepted after password change!")
	}
}

func TestRaft3NodeClusterMembershipReplication(t *testing.T) {
	root := t.TempDir()
	peers := make([]server.Peer, 3)
	for i := range 3 {
		peers[i] = server.Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("mem-n%d", i+1),
			PeerAddr: freeTestPort(t),
		}
	}
	cfgs := make([]server.Config, 3)
	for i := range 3 {
		dir := filepath.Join(root, fmt.Sprintf("node-%d", i+1))
		_ = os.MkdirAll(dir, 0o755)
		cfgs[i] = server.Config{
			Name:           peers[i].Name,
			ListenAddr:     "127.0.0.1:0",
			PeerAddr:       peers[i].PeerAddr,
			InitialCluster: peers,
			ClusterID:      104,
			MemberID:       peers[i].ID,
			Backend:        storage.Config{Type: "pebble", Dir: dir},
		}
	}
	nodes, err := server.StartCluster(cfgs)
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Stop()
			}
		}
	}()

	findLeader := func() int {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			for _, n := range nodes {
				if n == nil {
					continue
				}
				cli := newTestClient(t, n.Addr())
				c, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				st, err := cli.Status(c, n.Addr())
				cancel()
				_ = cli.Close()
				if err == nil && st.Leader != 0 {
					for idx := range peers {
						if peers[idx].ID == st.Leader && nodes[idx] != nil {
							return idx
						}
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("no leader elected")
		return -1
	}

	lIdx := findLeader()
	cli := newTestClient(t, nodes[lIdx].Addr())
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	add, err := cli.MemberAddAsLearner(c, []string{"http://127.0.0.1:24801"})
	if err != nil {
		cancel()
		_ = cli.Close()
		t.Fatalf("MemberAddAsLearner: %v", err)
	}
	if _, err := cli.MemberUpdate(c, add.Member.ID, []string{"http://127.0.0.1:24802"}); err != nil {
		cancel()
		_ = cli.Close()
		t.Fatalf("MemberUpdate: %v", err)
	}
	cancel()
	_ = cli.Close()

	// Kill leader and verify membership replicated to new leader.
	_ = nodes[lIdx].Stop()
	nodes[lIdx] = nil
	newLeaderIdx := findLeader()

	nCli := newTestClient(t, nodes[newLeaderIdx].Addr())
	defer nCli.Close()
	c2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	ml, err := nCli.MemberList(c2)
	if err != nil {
		t.Fatalf("MemberList on new leader: %v", err)
	}
	found := false
	for _, m := range ml.Members {
		if m.ID == add.Member.ID {
			if len(m.PeerURLs) != 1 || m.PeerURLs[0] != "http://127.0.0.1:24802" || !m.IsLearner {
				t.Fatalf("replicated member mismatch: %+v", m)
			}
			found = true
		}
	}
	if !found {
		t.Fatalf("added member %d missing on new leader after failover", add.Member.ID)
	}
	// Verify Raft ConfState Learners actually contains the added learner.
	learners := nodes[newLeaderIdx].RaftLearners()
	if len(learners) != 1 || learners[0] != add.Member.ID {
		t.Fatalf("expected Raft learner %d in RaftLearners(), got %v", add.Member.ID, learners)
	}
	// Remove learner AND remove stopped old leader voter; verify RaftVoters shrinks 3 -> 2.
	if _, err := nCli.MemberRemove(c2, add.Member.ID); err != nil {
		t.Fatalf("MemberRemove learner on new leader: %v", err)
	}
	if got := nodes[newLeaderIdx].RaftLearners(); len(got) != 0 {
		t.Fatalf("expected 0 RaftLearners after remove, got %v", got)
	}
	if _, err := nCli.MemberRemove(c2, peers[lIdx].ID); err != nil {
		t.Fatalf("MemberRemove stopped voter on new leader: %v", err)
	}
	if voters := nodes[newLeaderIdx].RaftVoters(); len(voters) != 2 {
		t.Fatalf("expected 2 RaftVoters after removing stopped voter, got %v", voters)
	}
}

func TestRaft3NodeConcurrentKeepAliveCoalescing(t *testing.T) {
	root := t.TempDir()
	peers := make([]server.Peer, 3)
	for i := range 3 {
		peers[i] = server.Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("co-n%d", i+1),
			PeerAddr: freeTestPort(t),
		}
	}
	cfgs := make([]server.Config, 3)
	for i := range 3 {
		dir := filepath.Join(root, fmt.Sprintf("node-%d", i+1))
		_ = os.MkdirAll(dir, 0o755)
		cfgs[i] = server.Config{
			Name:           peers[i].Name,
			ListenAddr:     "127.0.0.1:0",
			PeerAddr:       peers[i].PeerAddr,
			InitialCluster: peers,
			ClusterID:      105,
			MemberID:       peers[i].ID,
			Backend:        storage.Config{Type: "pebble", Dir: dir},
		}
	}
	nodes, err := server.StartCluster(cfgs)
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	defer func() {
		for _, n := range nodes {
			_ = n.Stop()
		}
	}()

	var leaderAddr string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && leaderAddr == "" {
		for _, n := range nodes {
			cli := newTestClient(t, n.Addr())
			c, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			st, err := cli.Status(c, n.Addr())
			cancel()
			_ = cli.Close()
			if err == nil && st.Leader != 0 {
				for idx := range peers {
					if peers[idx].ID == st.Leader {
						leaderAddr = nodes[idx].Addr()
					}
				}
				break
			}
		}
		if leaderAddr == "" {
			time.Sleep(100 * time.Millisecond)
		}
	}
	if leaderAddr == "" {
		t.Fatalf("no leader elected")
	}

	cli := newTestClient(t, leaderAddr)
	defer cli.Close()
	const numLeases = 16
	ids := make([]clientv3.LeaseID, numLeases)
	for i := range numLeases {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		lr, err := cli.Grant(c, 30)
		cancel()
		if err != nil {
			t.Fatalf("Grant %d: %v", i, err)
		}
		ids[i] = lr.ID
	}

	// Hammer renewRaft concurrently from 64 goroutines (4 rounds each = 256 renewals).
	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	for g := range 64 {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			lid := ids[g%numLeases]
			for range 4 {
				c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				resp, err := cli.KeepAliveOnce(c, lid)
				cancel()
				if err != nil {
					errCh <- fmt.Errorf("goroutine %d KeepAliveOnce: %w", g, err)
					return
				}
				if resp.TTL <= 0 {
					errCh <- fmt.Errorf("goroutine %d got TTL=%d", g, resp.TTL)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Cancel half of a concurrent burst immediately; verify subsequent renewals do not deadlock.
	var cancelWG sync.WaitGroup
	for g := range 16 {
		cancelWG.Add(1)
		go func(g int) {
			defer cancelWG.Done()
			c, cancel := context.WithTimeout(context.Background(), 2*time.Millisecond)
			if g%2 == 0 {
				cancel()
			} else {
				defer cancel()
			}
			_, _ = cli.KeepAliveOnce(c, ids[g%numLeases])
		}(g)
	}
	cancelWG.Wait()
	c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if resp, err := cli.KeepAliveOnce(c, ids[0]); err != nil || resp.TTL <= 0 {
		t.Fatalf("KeepAliveOnce deadlocked after client cancellations: err=%v resp=%+v", err, resp)
	}
}

func TestSnapshotMVCCPreservesRaftPrefix(t *testing.T) {
	srcBe := storage.NewMemory()
	src, err := mvcc.Open(srcBe)
	if err != nil {
		t.Fatalf("open src: %v", err)
	}
	if _, _, err := src.Put(&pb.PutRequest{Key: []byte("/k1"), Value: []byte("v1")}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	// Seed a peer-local r/ key in src that must NOT be exported.
	if err := srcBe.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: []byte("r/hs"), Value: []byte("src-hs")}}); err != nil {
		t.Fatalf("seed src r/hs: %v", err)
	}

	var snapBuf bytes.Buffer
	if err := src.SnapshotMVCC(&snapBuf); err != nil {
		t.Fatalf("SnapshotMVCC: %v", err)
	}

	dstBe := storage.NewMemory()
	if err := dstBe.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: []byte("r/hs"), Value: []byte("dst-hs")}}); err != nil {
		t.Fatalf("seed dst r/hs: %v", err)
	}
	dst, err := mvcc.Open(dstBe)
	if err != nil {
		t.Fatalf("open dst: %v", err)
	}
	if err := dst.RestoreSnapshot(&snapBuf, nil); err != nil {
		t.Fatalf("RestoreSnapshot: %v", err)
	}
	gr, _, err := dst.Range(&pb.RangeRequest{Key: []byte("/k1")})
	if err != nil || len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != "v1" {
		t.Fatalf("restored key mismatch: err=%v kvs=%+v", err, gr)
	}
	hs, ok, err := dstBe.Get([]byte("r/hs"))
	if err != nil || !ok || string(hs) != "dst-hs" {
		t.Fatalf("dst r/hs was clobbered by RestoreSnapshot: ok=%v val=%q err=%v", ok, hs, err)
	}
}

func makeSelfSignedMTLS(t *testing.T) *tls.Config {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "x-etcd-peer"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}},
		RootCAs:      pool,
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}
}

func TestRaft3NodePeerMTLS(t *testing.T) {
	mtlsCfg := makeSelfSignedMTLS(t)
	root := t.TempDir()
	peers := make([]server.Peer, 3)
	for i := range 3 {
		peers[i] = server.Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("tls-n%d", i+1),
			PeerAddr: freeTestPort(t),
		}
	}
	cfgs := make([]server.Config, 3)
	for i := range 3 {
		dir := filepath.Join(root, fmt.Sprintf("node-%d", i+1))
		_ = os.MkdirAll(dir, 0o755)
		cfgs[i] = server.Config{
			Name:           peers[i].Name,
			ListenAddr:     "127.0.0.1:0",
			PeerAddr:       peers[i].PeerAddr,
			InitialCluster: peers,
			ClusterID:      106,
			MemberID:       peers[i].ID,
			Backend:        storage.Config{Type: "pebble", Dir: dir},
			ClientTLS:      mtlsCfg,
			PeerTLS:        mtlsCfg,
		}
	}
	nodes, err := server.StartCluster(cfgs)
	if err != nil {
		t.Fatalf("StartCluster mTLS: %v", err)
	}
	defer func() {
		for _, n := range nodes {
			_ = n.Stop()
		}
	}()

	dialTLS := func(addr string) *clientv3.Client {
		cli, err := clientv3.New(clientv3.Config{
			Endpoints:   []string{addr},
			DialTimeout: 3 * time.Second,
			TLS:         mtlsCfg,
		})
		if err != nil {
			t.Fatalf("clientv3 TLS dial %s: %v", addr, err)
		}
		return cli
	}
	var leaderIdx int = -1
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && leaderIdx < 0 {
		for _, n := range nodes {
			cli := dialTLS(n.Addr())
			c, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			st, err := cli.Status(c, n.Addr())
			cancel()
			_ = cli.Close()
			if err == nil && st.Leader != 0 {
				for idx := range peers {
					if peers[idx].ID == st.Leader {
						leaderIdx = idx
					}
				}
				break
			}
		}
		if leaderIdx < 0 {
			time.Sleep(100 * time.Millisecond)
		}
	}
	if leaderIdx < 0 {
		t.Fatalf("no mTLS leader elected")
	}

	lCli := dialTLS(nodes[leaderIdx].Addr())
	defer lCli.Close()
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := lCli.Put(c, "/mtls/secret", "encrypted-raft"); err != nil {
		t.Fatalf("mTLS Put failed: %v", err)
	}

	fIdx := (leaderIdx + 1) % 3
	fCli := dialTLS(nodes[fIdx].Addr())
	defer fCli.Close()
	gr, err := fCli.Get(c, "/mtls/secret")
	if err != nil || len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != "encrypted-raft" {
		t.Fatalf("mTLS follower read failed: err=%v kvs=%+v", err, gr)
	}
	// Exercise read-only Txn fast path (ReadIndex + RLock, no WAL propose) on Raft follower.
	roResp, err := fCli.Txn(c).
		If(clientv3.Compare(clientv3.Value("/mtls/secret"), "=", "encrypted-raft")).
		Then(clientv3.OpGet("/mtls/secret")).
		Commit()
	if err != nil || !roResp.Succeeded || len(roResp.Responses) != 1 ||
		string(roResp.Responses[0].GetResponseRange().Kvs[0].Value) != "encrypted-raft" {
		t.Fatalf("mTLS follower read-only Txn failed: err=%v resp=%+v", err, roResp)
	}
	// Exercise zero-downtime MoveLeader leadership transfer over mTLS.
	if _, err := lCli.MoveLeader(c, peers[fIdx].ID); err != nil {
		t.Fatalf("MoveLeader to %d failed: %v", peers[fIdx].ID, err)
	}
	moveDeadline := time.Now().Add(3 * time.Second)
	moved := false
	for time.Now().Before(moveDeadline) {
		st, err := fCli.Status(c, nodes[fIdx].Addr())
		if err == nil && st.Leader == peers[fIdx].ID {
			moved = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !moved {
		t.Fatalf("MoveLeader did not transfer leadership to %d", peers[fIdx].ID)
	}
	// Negative check: untrusted CA client cert must be rejected by the mTLS peer listener.
	untrustedTLS := makeSelfSignedMTLS(t)
	untrustedTLS.RootCAs = mtlsCfg.RootCAs // trust server, present wrong client CA
	d := net.Dialer{Timeout: time.Second}
	if badConn, err := tls.DialWithDialer(&d, "tcp", peers[leaderIdx].PeerAddr, untrustedTLS); err == nil {
		// TLS 1.3 delivers client-cert alert on first read/write after handshake.
		_ = badConn.SetDeadline(time.Now().Add(500 * time.Millisecond))
		_, werr := badConn.Write([]byte{0, 0, 0, 1, 0})
		var buf [1]byte
		_, rerr := badConn.Read(buf[:])
		_ = badConn.Close()
		if werr == nil && rerr == nil {
			t.Fatalf("mTLS peer listener accepted untrusted client certificate!")
		}
	}
}

func TestRaftSnapshotTransferOver1MiB(t *testing.T) {
	origInterval := server.RaftCompactInterval
	server.RaftCompactInterval = 15
	defer func() { server.RaftCompactInterval = origInterval }()

	root := t.TempDir()
	peers := make([]server.Peer, 3)
	for i := range 3 {
		peers[i] = server.Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("bigsnap-n%d", i+1),
			PeerAddr: freeTestPort(t),
		}
	}
	cfgs := make([]server.Config, 3)
	for i := range 3 {
		dir := filepath.Join(root, fmt.Sprintf("node-%d", i+1))
		_ = os.MkdirAll(dir, 0o755)
		cfgs[i] = server.Config{
			Name:           peers[i].Name,
			ListenAddr:     "127.0.0.1:0",
			PeerAddr:       peers[i].PeerAddr,
			InitialCluster: peers,
			ClusterID:      107,
			MemberID:       peers[i].ID,
			Backend:        storage.Config{Type: "pebble", Dir: dir},
		}
	}
	nodes, err := server.StartCluster(cfgs)
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Stop()
			}
		}
	}()

	var leaderIdx int = -1
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && leaderIdx < 0 {
		for _, n := range nodes {
			cli := newTestClient(t, n.Addr())
			c, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			st, err := cli.Status(c, n.Addr())
			cancel()
			_ = cli.Close()
			if err == nil && st.Leader != 0 {
				for idx := range peers {
					if peers[idx].ID == st.Leader {
						leaderIdx = idx
					}
				}
				break
			}
		}
		if leaderIdx < 0 {
			time.Sleep(100 * time.Millisecond)
		}
	}
	if leaderIdx < 0 {
		t.Fatalf("no leader elected")
	}

	// Stop one follower so it lags behind compaction.
	lagIdx := (leaderIdx + 1) % 3
	_ = nodes[lagIdx].Stop()
	nodes[lagIdx] = nil

	// Write 24 x 64KiB incompressible random values (>1.5MiB even after gzip).
	lCli := newTestClient(t, nodes[leaderIdx].Addr())
	defer lCli.Close()
	wantLast := make([]byte, 64*1024)
	for i := range 24 {
		payload := make([]byte, 64*1024)
		_, _ = rand.Read(payload)
		if i == 23 {
			copy(wantLast, payload)
		}
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, err := lCli.Put(c, fmt.Sprintf("/bigsnap/k%02d", i), string(payload))
		cancel()
		if err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}

	// Wait briefly for background compaction to complete on leader, then restart lagging follower.
	time.Sleep(300 * time.Millisecond)
	restarted, err := server.New(cfgs[lagIdx])
	if err != nil {
		t.Fatalf("server.New restarted follower: %v", err)
	}
	if err := restarted.Start(); err != nil {
		t.Fatalf("restarted.Start: %v", err)
	}
	nodes[lagIdx] = restarted

	fCli := newTestClient(t, restarted.Addr())
	defer fCli.Close()
	catchupDeadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(catchupDeadline) {
		c, cancel := context.WithTimeout(context.Background(), time.Second)
		gr, err := fCli.Get(c, "/bigsnap/k23")
		cancel()
		if err == nil && len(gr.Kvs) == 1 && bytes.Equal(gr.Kvs[0].Value, wantLast) && restarted.RaftSnapshotsApplied() >= 1 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("lagging follower failed to catch up via >1MiB snapshot")
}

func TestWatchConcurrentWriterCoalescing(t *testing.T) {
	srv, err := server.New(server.Config{
		Name:       "watch-coalesce",
		ListenAddr: "127.0.0.1:0",
		ClusterID:  108,
		MemberID:   1,
		Backend:    storage.Config{Type: "pebble", Dir: t.TempDir()},
	})
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer srv.Stop()

	const (
		numWatchers = 4
		numWriters  = 8
		putsPerW    = 10
		totalEvents = numWriters * putsPerW
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	watchChs := make([]clientv3.WatchChan, numWatchers)
	watchClis := make([]*clientv3.Client, numWatchers)
	for i := range numWatchers {
		cli := newTestClient(t, srv.Addr())
		watchClis[i] = cli
		t.Cleanup(func() { _ = cli.Close() })
		opts := []clientv3.OpOption{clientv3.WithPrefix(), clientv3.WithCreatedNotify()}
		if i == 0 {
			opts = append(opts, clientv3.WithPrevKV())
		}
		watchChs[i] = cli.Watch(ctx, "/wcoal/", opts...)
		resp := <-watchChs[i]
		if !resp.Created {
			t.Fatalf("watcher %d not created", i)
		}
	}

	// Burst concurrent writes so watchHub.notifyCh queues and triggers notifyCoalesced.
	var wg sync.WaitGroup
	for w := range numWriters {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			cli := newTestClient(t, srv.Addr())
			defer cli.Close()
			for j := range putsPerW {
				if _, err := cli.Put(ctx, fmt.Sprintf("/wcoal/w%d/k%d", w, j), "v"); err != nil {
					t.Errorf("Put w=%d j=%d: %v", w, j, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	for i, ch := range watchChs {
		seen := 0
		var lastRev int64
		for seen < totalEvents {
			select {
			case resp := <-ch:
				for _, ev := range resp.Events {
					if ev.Kv.ModRevision <= lastRev {
						t.Fatalf("watcher %d out-of-order rev: got %d after %d", i, ev.Kv.ModRevision, lastRev)
					}
					if resp.Header.Revision < ev.Kv.ModRevision {
						t.Fatalf("watcher %d header rev %d < event mod rev %d", i, resp.Header.Revision, ev.Kv.ModRevision)
					}
					lastRev = ev.Kv.ModRevision
					seen++
				}
			case <-ctx.Done():
				t.Fatalf("watcher %d timed out: got %d/%d events", i, seen, totalEvents)
			}
		}
	}
}

func TestGracefulStopWithActiveWatchAndLeaseStream(t *testing.T) {
	srv, err := server.New(server.Config{
		Name:       "graceful-stop",
		ListenAddr: "127.0.0.1:0",
		ClusterID:  109,
		MemberID:   1,
		Backend:    storage.Config{Type: "pebble", Dir: t.TempDir()},
	})
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	cli := newTestClient(t, srv.Addr())
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wch := cli.Watch(ctx, "/gs/", clientv3.WithPrefix(), clientv3.WithCreatedNotify())
	if resp := <-wch; !resp.Created {
		t.Fatalf("watch not created")
	}
	lr, err := cli.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	kaCh, err := cli.KeepAlive(ctx, lr.ID)
	if err != nil {
		t.Fatalf("KeepAlive: %v", err)
	}
	<-kaCh

	start := time.Now()
	if err := srv.Stop(); err != nil {
		t.Fatalf("srv.Stop: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("srv.Stop took %v with active Watch+KeepAlive streams (expected <500ms, not 2s fallback)", elapsed)
	}
}

func TestRaft3NodeLeaderFailoverChaosWithRangeStream(t *testing.T) {
	oldInterval := server.RaftCompactInterval
	server.RaftCompactInterval = 8
	defer func() { server.RaftCompactInterval = oldInterval }()

	root := t.TempDir()
	peers := make([]server.Peer, 3)
	for i := range 3 {
		peers[i] = server.Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("chaos-n%d", i+1),
			PeerAddr: freeTestPort(t),
		}
	}
	makeCfg := func(i int) server.Config {
		dir := filepath.Join(root, fmt.Sprintf("node-%d", i+1))
		_ = os.MkdirAll(dir, 0o755)
		return server.Config{
			Name:           peers[i].Name,
			ListenAddr:     "127.0.0.1:0",
			PeerAddr:       peers[i].PeerAddr,
			InitialCluster: peers,
			ClusterID:      202,
			MemberID:       peers[i].ID,
			Backend:        storage.Config{Type: "pebble", Dir: dir},
		}
	}
	nodes, err := server.StartCluster([]server.Config{makeCfg(0), makeCfg(1), makeCfg(2)})
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	var nodesMu sync.Mutex
	defer func() {
		nodesMu.Lock()
		defer nodesMu.Unlock()
		for _, n := range nodes {
			if n != nil {
				_ = n.Stop()
			}
		}
	}()

	findLeader := func() int {
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			nodesMu.Lock()
			snap := append([]*server.Server(nil), nodes...)
			nodesMu.Unlock()
			for _, n := range snap {
				if n == nil {
					continue
				}
				cli := newTestClient(t, n.Addr())
				c, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				st, err := cli.Status(c, n.Addr())
				cancel()
				_ = cli.Close()
				if err == nil && st.Leader != 0 {
					for idx := range peers {
						if peers[idx].ID == st.Leader && snap[idx] != nil {
							return idx
						}
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("no leader elected within timeout")
		return -1
	}

	liveAddrs := func() []string {
		nodesMu.Lock()
		defer nodesMu.Unlock()
		var addrs []string
		for _, n := range nodes {
			if n != nil {
				addrs = append(addrs, n.Addr())
			}
		}
		return addrs
	}

	initialLeader := findLeader()

	var committed sync.Map // key -> value for every acknowledged Put
	var ackCount atomic.Int64
	var streamOK atomic.Int64
	stopCh := make(chan struct{})
	var wg sync.WaitGroup

	// 6 concurrent writers writing unique keys to whichever live node is up.
	for w := range 6 {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			seq := 0
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				addrs := liveAddrs()
				if len(addrs) == 0 {
					time.Sleep(20 * time.Millisecond)
					continue
				}
				addr := addrs[(wid+seq)%len(addrs)]
				cli, err := clientv3.New(clientv3.Config{Endpoints: []string{addr}, DialTimeout: time.Second})
				if err != nil {
					continue
				}
				k := fmt.Sprintf("/chaos/w%d/k%04d", wid, seq)
				v := fmt.Sprintf("val-%d-%d", wid, seq)
				c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, err = cli.Put(c, k, v)
				cancel()
				_ = cli.Close()
				if err == nil {
					committed.Store(k, v)
					ackCount.Add(1)
					seq++
				}
			}
		}(w)
	}

	// 3 concurrent RangeStream readers exercising decoupled ApplyBatch + CompactWithOp.
	for r := range 3 {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			i := 0
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				addrs := liveAddrs()
				if len(addrs) == 0 {
					time.Sleep(20 * time.Millisecond)
					continue
				}
				addr := addrs[(rid+i)%len(addrs)]
				i++
				cli, err := clientv3.New(clientv3.Config{Endpoints: []string{addr}, DialTimeout: time.Second})
				if err != nil {
					continue
				}
				c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, err = cli.GetStream(c, "/chaos/", clientv3.WithPrefix())
				cancel()
				_ = cli.Close()
				if err == nil {
					streamOK.Add(1)
				}
			}
		}(r)
	}

	// Let initial writes flow, then crash the leader mid-flight.
	time.Sleep(350 * time.Millisecond)
	nodesMu.Lock()
	crashed := nodes[initialLeader]
	nodes[initialLeader] = nil
	nodesMu.Unlock()
	_ = crashed.Stop()

	// Wait for new leader among the 2 surviving nodes, keep writing + compacting.
	newLeader := findLeader()
	if newLeader == initialLeader {
		t.Fatalf("new leader must differ from crashed leader %d", initialLeader)
	}
	// Write 12 guaranteed Puts to the new leader so RaftCompactInterval=8 always compacts past the stopped leader's log.
	nodesMu.Lock()
	nlAddrSeed := nodes[newLeader].Addr()
	nodesMu.Unlock()
	seedCli := newTestClient(t, nlAddrSeed)
	for i := range 12 {
		k := fmt.Sprintf("/chaos/postfail/k%02d", i)
		v := fmt.Sprintf("pf-%02d", i)
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if _, perr := seedCli.Put(c, k, v); perr != nil {
			cancel()
			_ = seedCli.Close()
			t.Fatalf("post-failover Put %d: %v", i, perr)
		}
		cancel()
		committed.Store(k, v)
		ackCount.Add(1)
	}
	_ = seedCli.Close()
	time.Sleep(250 * time.Millisecond)

	// Compact on new leader and assert CompactWithOp succeeds.
	nodesMu.Lock()
	nlAddr := nodes[newLeader].Addr()
	nodesMu.Unlock()
	lCli := newTestClient(t, nlAddr)
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	st, err := lCli.Status(c, nlAddr)
	if err != nil {
		cancel()
		_ = lCli.Close()
		t.Fatalf("new leader Status: %v", err)
	}
	if st.Header.Revision <= 5 {
		cancel()
		_ = lCli.Close()
		t.Fatalf("expected revision > 5 before Compact, got %d", st.Header.Revision)
	}
	if _, err := lCli.Compact(c, st.Header.Revision-2); err != nil {
		cancel()
		_ = lCli.Close()
		t.Fatalf("new leader Compact(%d): %v", st.Header.Revision-2, err)
	}
	cancel()
	_ = lCli.Close()

	// Restart the crashed former leader and let it catch up via Raft log/snapshot.
	restarted, err := server.New(makeCfg(initialLeader))
	if err != nil {
		t.Fatalf("restart crashed leader New: %v", err)
	}
	if err := restarted.Start(); err != nil {
		t.Fatalf("restart crashed leader Start: %v", err)
	}
	nodesMu.Lock()
	nodes[initialLeader] = restarted
	nodesMu.Unlock()

	time.Sleep(350 * time.Millisecond)
	close(stopCh)
	wg.Wait()

	if ackCount.Load() == 0 {
		t.Fatalf("expected >0 acknowledged writes during chaos test")
	}
	if streamOK.Load() == 0 {
		t.Fatalf("expected >0 successful RangeStream reads during chaos test")
	}

	// Poll all 3 nodes until converged and verify every acknowledged key + full per-key parity.
	var refMap map[string]string
	for idx := range 3 {
		nodesMu.Lock()
		addr := nodes[idx].Addr()
		nodesMu.Unlock()
		var got map[string]string
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			cli := newTestClient(t, addr)
			c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			resp, rerr := cli.GetStream(c, "/chaos/", clientv3.WithPrefix())
			cancel()
			_ = cli.Close()
			if rerr == nil {
				got = make(map[string]string, len(resp.Kvs))
				for _, kv := range resp.Kvs {
					got[string(kv.Key)] = string(kv.Value)
				}
				allPresent := true
				committed.Range(func(k, v any) bool {
					if gv, ok := got[k.(string)]; !ok || gv != v.(string) {
						allPresent = false
						return false
					}
					return true
				})
				if allPresent && (refMap == nil || len(got) == len(refMap)) {
					break
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		committed.Range(func(k, v any) bool {
			ks, vs := k.(string), v.(string)
			if gv, ok := got[ks]; !ok || gv != vs {
				t.Errorf("node %d missing/mismatched acknowledged key %s: got=%q (ok=%v) want=%q", idx, ks, gv, ok, vs)
			}
			return true
		})
		if refMap == nil {
			refMap = got
		} else {
			if len(got) != len(refMap) {
				t.Fatalf("node %d key count=%d != node 0 key count=%d", idx, len(got), len(refMap))
			}
			for k, v := range refMap {
				if gv, ok := got[k]; !ok || gv != v {
					t.Fatalf("node %d value mismatch for %s: got=%q want=%q", idx, k, gv, v)
				}
			}
		}
	}
	if snaps := restarted.RaftSnapshotsApplied(); snaps == 0 {
		t.Fatalf("expected restarted leader to catch up via Raft snapshot, got 0 snapshots applied")
	}
	t.Logf("3-node failover chaos PASS: ack_writes=%d stream_reads=%d converged_keys=%d snaps_applied=%d",
		ackCount.Load(), streamOK.Load(), len(refMap), restarted.RaftSnapshotsApplied())
}

func TestRaftLeaderStabilityUnderChurnAndCompaction(t *testing.T) {
	oldInterval := server.RaftCompactInterval
	server.RaftCompactInterval = 20
	defer func() { server.RaftCompactInterval = oldInterval }()

	root := t.TempDir()
	peers := make([]server.Peer, 3)
	for i := range 3 {
		peers[i] = server.Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("stab-n%d", i+1),
			PeerAddr: freeTestPort(t),
		}
	}
	cfgs := make([]server.Config, 3)
	for i := range 3 {
		dir := filepath.Join(root, fmt.Sprintf("node-%d", i+1))
		_ = os.MkdirAll(dir, 0o755)
		cfgs[i] = server.Config{
			Name:                  peers[i].Name,
			ListenAddr:            "127.0.0.1:0",
			PeerAddr:              peers[i].PeerAddr,
			InitialCluster:        peers,
			ClusterID:             305,
			MemberID:              peers[i].ID,
			Backend:               storage.Config{Type: "pebble", Dir: dir},
			RaftHeartbeatInterval: 40 * time.Millisecond,
			RaftElectionTimeout:   400 * time.Millisecond,
		}
	}
	nodes, err := server.StartCluster(cfgs)
	if err != nil {
		t.Fatalf("StartCluster: %v", err)
	}
	defer func() {
		for _, n := range nodes {
			_ = n.Stop()
		}
	}()

	leaderIdx := -1
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && leaderIdx < 0 {
		for i, n := range nodes {
			cli := newTestClient(t, n.Addr())
			c, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			st, serr := cli.Status(c, n.Addr())
			cancel()
			_ = cli.Close()
			if serr == nil && st.Leader == peers[i].ID {
				leaderIdx = i
				break
			}
		}
		if leaderIdx < 0 {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if leaderIdx < 0 {
		t.Fatalf("no leader elected")
	}
	// Wait until all 3 nodes have observed the initial leader election before measuring deltas.
	seenDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(seenDeadline) {
		allSeen := true
		for _, n := range nodes {
			if n.RaftLeaderChanges() == 0 {
				allSeen = false
				break
			}
		}
		if allSeen {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	for i, n := range nodes {
		if n.RaftLeaderChanges() == 0 {
			t.Fatalf("node %d did not observe initial leader within 5s", i+1)
		}
	}

	beforeChanges := make([]uint64, len(nodes))
	for i, n := range nodes {
		beforeChanges[i] = n.RaftLeaderChanges()
	}
	cli := newTestClient(t, nodes[leaderIdx].Addr())
	defer cli.Close()

	// Seed 160 x 64KiB (~10MiB) pods, then run 16 concurrent writers across 10+ Raft compactions + MVCC compact.
	bigVal := string(bytes.Repeat([]byte("k"), 64*1024))
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for w := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 20 {
				c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, perr := cli.Put(c, fmt.Sprintf("/pods/w%02d-k%03d", worker, i), bigVal)
				cancel()
				if perr != nil {
					errCh <- perr
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for perr := range errCh {
		t.Fatalf("seed Put failed: %v", perr)
	}

	// Concurrent churn + RangeStream readers + MVCC compaction across multiple RaftCompactInterval boundaries.
	var churnWG sync.WaitGroup
	churnErrs := make(chan error, 64)
	for w := range 16 {
		churnWG.Add(1)
		go func(worker int) {
			defer churnWG.Done()
			for i := range 25 {
				c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, perr := cli.Put(c, fmt.Sprintf("/leases/node-%02d", worker), fmt.Sprintf("hb-%d", i))
				cancel()
				if perr != nil {
					churnErrs <- perr
					return
				}
			}
		}(w)
	}
	for range 2 {
		churnWG.Add(1)
		go func() {
			defer churnWG.Done()
			for range 5 {
				c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, rerr := cli.Get(c, "/pods/", clientv3.WithPrefix())
				cancel()
				if rerr != nil {
					churnErrs <- rerr
					return
				}
			}
		}()
	}
	churnWG.Wait()
	close(churnErrs)
	for cerr := range churnErrs {
		t.Fatalf("churn op failed: %v", cerr)
	}

	for i, n := range nodes {
		if got := n.RaftLeaderChanges(); got != beforeChanges[i] {
			t.Fatalf("node %d had spurious leader change during churn+compaction: before=%d after=%d", i+1, beforeChanges[i], got)
		}
	}
}
