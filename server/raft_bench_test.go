package server_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "github.com/ameukam/x-etcd/internal/client"
	"github.com/ameukam/x-etcd/server"
	"github.com/ameukam/x-etcd/storage"
)

func startBenchCluster3(tb testing.TB) ([]*server.Server, int, func()) {
	tb.Helper()
	root := tb.TempDir()
	peers := make([]server.Peer, 3)
	for i := range 3 {
		peers[i] = server.Peer{ID: uint64(i + 1), Name: fmt.Sprintf("b-n%d", i+1), PeerAddr: freeTestPort(tb.(*testing.T))}
	}
	cfgs := make([]server.Config, 3)
	for i := range 3 {
		dir := filepath.Join(root, fmt.Sprintf("n%d", i+1))
		_ = os.MkdirAll(dir, 0o755)
		cfgs[i] = server.Config{
			Name:           peers[i].Name,
			ListenAddr:     "127.0.0.1:0",
			PeerAddr:       peers[i].PeerAddr,
			InitialCluster: peers,
			ClusterID:      9001,
			MemberID:       peers[i].ID,
			Backend:        storage.Config{Type: "pebble", Dir: dir},
		}
	}
	nodes, err := server.StartCluster(cfgs)
	if err != nil {
		tb.Fatalf("StartCluster: %v", err)
	}
	cleanup := func() {
		for _, n := range nodes {
			_ = n.Stop()
		}
	}
	leaderIdx := -1
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && leaderIdx < 0 {
		for _, n := range nodes {
			cli, err := clientv3.New(clientv3.Config{Endpoints: []string{n.Addr()}, DialTimeout: time.Second})
			if err != nil {
				continue
			}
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
			time.Sleep(50 * time.Millisecond)
		}
	}
	if leaderIdx < 0 {
		cleanup()
		tb.Fatalf("no leader elected")
	}
	return nodes, leaderIdx, cleanup
}

func TestBenchRaft3NodeWrapperPerf(t *testing.T) {
	if testing.Short() {
		t.Skip("short mode")
	}
	nodes, leaderIdx, cleanup := startBenchCluster3(t)
	defer cleanup()

	lCli, err := clientv3.New(clientv3.Config{Endpoints: []string{nodes[leaderIdx].Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("leader client: %v", err)
	}
	defer lCli.Close()
	fCli, err := clientv3.New(clientv3.Config{Endpoints: []string{nodes[(leaderIdx+1)%3].Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("follower client: %v", err)
	}
	defer fCli.Close()

	runWrites := func(name string, workers, total int, val string) {
		lats := make([]int64, total)
		var failed atomic.Int64
		per := total / workers
		t0 := time.Now()
		var wg sync.WaitGroup
		for w := range workers {
			lo := w * per
			hi := lo + per
			if w == workers-1 {
				hi = total
			}
			wg.Add(1)
			go func(lo, hi int) {
				defer wg.Done()
				for i := lo; i < hi; i++ {
					s := time.Now()
					c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					_, err := lCli.Put(c, fmt.Sprintf("/raftbench/%s/k-%05d", name, i), val)
					cancel()
					lats[i] = time.Since(s).Microseconds()
					if err != nil {
						failed.Add(1)
					}
				}
			}(lo, hi)
		}
		wg.Wait()
		dur := time.Since(t0)
		if failed.Load() > 0 {
			t.Fatalf("%s: %d failed writes", name, failed.Load())
		}
		sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
		p50 := float64(lats[len(lats)/2]) / 1000.0
		p99 := float64(lats[int(float64(len(lats))*0.99)]) / 1000.0
		fmt.Printf("[RAFT3] %-22s ops/s=%7.1f  p50=%6.2fms  p99=%6.2fms  (n=%d, w=%d)\n",
			name, float64(total)/dur.Seconds(), p50, p99, total, workers)
	}

	runReads := func(name string, cli *clientv3.Client, workers, total int) {
		lats := make([]int64, total)
		var failed atomic.Int64
		per := total / workers
		t0 := time.Now()
		var wg sync.WaitGroup
		for w := range workers {
			lo := w * per
			hi := lo + per
			if w == workers-1 {
				hi = total
			}
			wg.Add(1)
			go func(lo, hi int) {
				defer wg.Done()
				for i := lo; i < hi; i++ {
					s := time.Now()
					c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					_, err := cli.Get(c, "/raftbench/small-32w/k-00000")
					cancel()
					lats[i] = time.Since(s).Microseconds()
					if err != nil {
						failed.Add(1)
					}
				}
			}(lo, hi)
		}
		wg.Wait()
		dur := time.Since(t0)
		if failed.Load() > 0 {
			t.Fatalf("%s: %d failed reads", name, failed.Load())
		}
		sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
		p50 := float64(lats[len(lats)/2]) / 1000.0
		p99 := float64(lats[int(float64(len(lats))*0.99)]) / 1000.0
		fmt.Printf("[RAFT3] %-22s ops/s=%7.1f  p50=%6.2fms  p99=%6.2fms  (n=%d, w=%d)\n",
			name, float64(total)/dur.Seconds(), p50, p99, total, workers)
	}

	runWrites("small-32w", 32, 160, "heartbeat-lease-payload")
	runWrites("pod20kb-16w", 16, 64, string(bytes.Repeat([]byte("p"), 20*1024)))
	runReads("leader-readidx-32w", lCli, 32, 160)
	runReads("follower-readidx-32w", fCli, 32, 160)
}
