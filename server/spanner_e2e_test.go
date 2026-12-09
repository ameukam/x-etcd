package server

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
	"github.com/ameukam/x-etcd/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestSpannerEndToEndAllP0P1P2 exercises P0 (RangeStream, Watch ProgressNotify,
// Quota/Compact/Defragment/DbSizeInUse, KEP-4331 HTTP probes+/metrics), P1 (distinct-rev
// lease expiry, adaptive Snappy compression, MaxRequestBytes, CRC32C CheckCorruption),
// and P2 (heterogeneous Pebble+Spanner PoolSet & restart durability) on the Spanner backend.
func TestSpannerEndToEndAllP0P1P2(t *testing.T) {
	spCfg, cleanup, ok, err := storage.TestEnv("spanner", t.TempDir())
	if err != nil || !ok {
		t.Fatalf("storage.TestEnv(spanner): ok=%v err=%v", ok, err)
	}
	defer cleanup()

	const quota int64 = 128 * 1024 // 128 KiB
	srv, err := New(Config{
		ListenAddr:             "127.0.0.1:0",
		MetricsListenAddr:      "127.0.0.1:0",
		Backend:                spCfg,
		QuotaBackendBytes:      quota,
		MaxRequestBytes:        64 * 1024,
		RangeStreamChunkBytes:  512,
		ProgressNotifyInterval: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New Spanner server: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start Spanner server: %v", err)
	}

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{srv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. P1-5 Adaptive Snappy compression shrinks compressible Pod objects stored in Spanner >3x.
	podJSON := strings.Repeat(`{"kind":"Pod","metadata":{"name":"web","namespace":"default"}}`, 300) // ~18 KiB
	for i := range 5 {
		if _, err := cli.Put(ctx, fmt.Sprintf("/pods/p-%d", i), podJSON); err != nil {
			t.Fatalf("Spanner Put pod %d: %v", i, err)
		}
	}
	stComp, err := cli.Status(ctx, srv.Addr())
	if err != nil {
		t.Fatalf("Spanner Status: %v", err)
	}
	uncompressedTotal := int64(5 * len(podJSON))
	if stComp.DbSizeInUse >= uncompressedTotal/3 {
		t.Fatalf("expected >3x Spanner row compression via MVCC Snappy, got DbSizeInUse=%d vs raw=%d", stComp.DbSizeInUse, uncompressedTotal)
	}

	// 2. P0-0 RangeStream parity + Unimplemented on non-default sort over Spanner.
	streamed, err := cli.GetStream(ctx, "/pods/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("Spanner GetStream: %v", err)
	}
	if len(streamed.Kvs) != 5 || streamed.Count != 5 || string(streamed.Kvs[0].Value) != podJSON {
		t.Fatalf("Spanner GetStream mismatch: len=%d count=%d", len(streamed.Kvs), streamed.Count)
	}
	badSt, err := cli.RangeStream(ctx, "/pods/", clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend))
	if err == nil {
		_, err = badSt.Recv()
	}
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented for DESCEND RangeStream on Spanner, got %v", err)
	}

	// 3. P0-1 Periodic ProgressNotify on Spanner.
	pCh := cli.Watch(ctx, "/pods/", clientv3.WithPrefix(), clientv3.WithProgressNotify())
	select {
	case resp := <-pCh:
		if !resp.IsProgressNotify() {
			t.Fatalf("expected ProgressNotify on Spanner, got %+v", resp)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for Spanner ProgressNotify")
	}

	// 4. P1-4 Shared lease expiry emits distinct monotonic revisions (#110210) on Spanner.
	lr, err := cli.Grant(ctx, 1)
	if err != nil {
		t.Fatalf("Spanner Grant: %v", err)
	}
	var lastLeasePut int64
	for i := range 3 {
		pr, err := cli.Put(ctx, fmt.Sprintf("/ev/%d", i), "e", clientv3.WithLease(lr.ID))
		if err != nil {
			t.Fatalf("Spanner Put lease key: %v", err)
		}
		lastLeasePut = pr.Header.Revision
	}
	evCh := cli.Watch(ctx, "/ev/", clientv3.WithPrefix(), clientv3.WithRev(lastLeasePut+1))
	var delRevs []int64
	dl := time.After(4 * time.Second)
	for len(delRevs) < 3 {
		select {
		case resp := <-evCh:
			for _, ev := range resp.Events {
				if ev.Type == mvccpb.DELETE {
					delRevs = append(delRevs, ev.Kv.ModRevision)
				}
			}
		case <-dl:
			t.Fatalf("Spanner lease expiry timed out: got %d/3", len(delRevs))
		}
	}
	if delRevs[1] <= delRevs[0] || delRevs[2] <= delRevs[1] {
		t.Fatalf("Spanner shared lease expiry did not emit distinct monotonic revs: %v", delRevs)
	}

	// 5. P0-2 Quota NOSPACE + Delete/Compact/Defragment + distinct DbSize/DbSizeInUse + recovery on Spanner.
	incomp := make([]byte, 24*1024)
	_, _ = rand.Read(incomp)
	hitNoSpace := false
	for i := range 16 {
		_, err := cli.Put(ctx, fmt.Sprintf("/big/%02d", i), string(incomp))
		if errors.Is(err, rpctypes.ErrNoSpace) {
			hitNoSpace = true
			break
		}
		if err != nil {
			t.Fatalf("Spanner Put big %d: %v", i, err)
		}
	}
	if !hitNoSpace {
		t.Fatalf("expected ErrNoSpace on Spanner under 128KiB quota")
	}
	dr, err := cli.Delete(ctx, "/big/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("Spanner Delete under NOSPACE: %v", err)
	}
	if _, err := cli.Compact(ctx, dr.Header.Revision); err != nil {
		t.Fatalf("Spanner Compact under NOSPACE: %v", err)
	}
	// MVCC Delete + Compact deletes rows in Spanner and drops live DbSizeInUse below quota.
	if _, err := cli.Defragment(ctx, srv.Addr()); err != nil {
		t.Fatalf("Spanner Defragment: %v", err)
	}
	stAfter, err := cli.Status(ctx, srv.Addr())
	if err != nil {
		t.Fatalf("Spanner Status after Compact: %v", err)
	}
	if stAfter.DbSizeInUse >= quota {
		t.Fatalf("Spanner Compact did not drop DbSizeInUse below quota=%d: got %d", quota, stAfter.DbSizeInUse)
	}
	if _, err := cli.AlarmDisarm(ctx, &clientv3.AlarmMember{MemberID: srv.cfg.MemberID, Alarm: pb.AlarmType_NOSPACE}); err != nil {
		t.Fatalf("Spanner AlarmDisarm: %v", err)
	}
	if _, err := cli.Put(ctx, "/recovered", "yes"); err != nil {
		t.Fatalf("Spanner Put after disarm: %v", err)
	}

	// 6. P0-3 + P1-6: HTTP /livez, /readyz, /features, /metrics + CRC32C CheckCorruption on Spanner.
	if err := srv.CheckCorruption(ctx); err != nil {
		t.Fatalf("Spanner CheckCorruption: %v", err)
	}
	for _, path := range []string{"/livez", "/readyz", "/features", "/metrics"} {
		resp, err := http.Get("http://" + srv.MetricsAddr() + path)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("Spanner GET %s failed: resp=%v err=%v", path, resp, err)
		}
		if path == "/features" {
			var specs []FeatureSpec
			if err := json.NewDecoder(resp.Body).Decode(&specs); err != nil || len(specs) == 0 {
				t.Fatalf("Spanner /features decode failed: %v", err)
			}
		}
		resp.Body.Close()
	}

	// 7. Stop & reopen Spanner server with InitialCorruptCheck=true and verify full durability + CRC32C.
	_ = cli.Close()
	_ = srv.Stop()

	srv2, err := New(Config{
		ListenAddr:   "127.0.0.1:0",
		Backend:      spCfg,
		FeatureGates: "InitialCorruptCheck=true",
	})
	if err != nil {
		t.Fatalf("Spanner reopen New: %v", err)
	}
	if err := srv2.Start(); err != nil {
		t.Fatalf("Spanner reopen Start (InitialCorruptCheck=true): %v", err)
	}
	defer srv2.Stop()

	cli2, err := clientv3.New(clientv3.Config{Endpoints: []string{srv2.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("cli2: %v", err)
	}
	defer cli2.Close()
	gotRec, err := cli2.Get(ctx, "/recovered")
	if err != nil || len(gotRec.Kvs) != 1 || string(gotRec.Kvs[0].Value) != "yes" {
		t.Fatalf("Spanner post-restart /recovered mismatch: resp=%+v err=%v", gotRec, err)
	}
	gotPods, err := cli2.GetStream(ctx, "/pods/", clientv3.WithPrefix())
	if err != nil || len(gotPods.Kvs) != 5 || string(gotPods.Kvs[4].Value) != podJSON {
		t.Fatalf("Spanner post-restart compressed pods mismatch: len=%d err=%v", len(gotPods.Kvs), err)
	}

	// 8. P2-8 Heterogeneous PoolSet: core on Pebble + global on Spanner in one process.
	spCfg2, cleanup2, ok2, err := storage.TestEnv("spanner", t.TempDir())
	if err != nil || !ok2 {
		t.Fatalf("storage.TestEnv(spanner pool): ok=%v err=%v", ok2, err)
	}
	defer cleanup2()

	ps, err := NewPoolSet([]PoolConfig{
		{Name: "core", Config: Config{ListenAddr: "127.0.0.1:0", Backend: storage.Config{Type: "pebble", Dir: t.TempDir()}}},
		{Name: "global", Config: Config{ListenAddr: "127.0.0.1:0", Backend: spCfg2}},
	})
	if err != nil {
		t.Fatalf("heterogeneous Pebble+Spanner NewPoolSet: %v", err)
	}
	if err := ps.Start(); err != nil {
		t.Fatalf("heterogeneous Pebble+Spanner PoolSet.Start: %v", err)
	}
	defer ps.Stop()

	globCli, err := clientv3.New(clientv3.Config{Endpoints: []string{ps.Addrs()["global"]}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("globCli: %v", err)
	}
	defer globCli.Close()
	if _, err := globCli.Put(ctx, "/global/cfg", "spanner-val"); err != nil {
		t.Fatalf("global pool Put: %v", err)
	}
	if r, err := globCli.Get(ctx, "/global/cfg"); err != nil || len(r.Kvs) != 1 || string(r.Kvs[0].Value) != "spanner-val" {
		t.Fatalf("global pool Get: resp=%+v err=%v", r, err)
	}
}

func TestSpannerPerfSummary(t *testing.T) {
	spCfg, cleanup, ok, err := storage.TestEnv("spanner", t.TempDir())
	if err != nil || !ok {
		t.Fatalf("storage.TestEnv(spanner): ok=%v err=%v", ok, err)
	}
	defer cleanup()

	srv, err := New(Config{
		ListenAddr: "127.0.0.1:0",
		Backend:    spCfg,
	})
	if err != nil {
		t.Fatalf("New Spanner perf: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start Spanner perf: %v", err)
	}
	defer srv.Stop()

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{srv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("cli: %v", err)
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Seed 10,000 K8s nodes in 1,000-key batches.
	const nNodes = 10000
	nodeVal := strings.Repeat("k8s-node-status-ready-conditions-", 8)
	seedStart := time.Now()
	var seedRev int64
	for start := 0; start < nNodes; start += 1000 {
		ops := make([]clientv3.Op, 0, 1000)
		for i := start; i < start+1000; i++ {
			ops = append(ops, clientv3.OpPut(fmt.Sprintf("/registry/minions/node-%05d", i), nodeVal))
		}
		tr, err := cli.Txn(ctx).Then(ops...).Commit()
		if err != nil {
			t.Fatalf("Spanner seed: %v", err)
		}
		seedRev = tr.Header.Revision
	}
	seedMS := float64(time.Since(seedStart).Microseconds()) / 1000.0

	// Paginated RangeStream across all 10k nodes.
	listStart := time.Now()
	rs, err := cli.GetStream(ctx, "/registry/minions/", clientv3.WithPrefix(), clientv3.WithRev(seedRev))
	if err != nil || len(rs.Kvs) != nNodes {
		t.Fatalf("Spanner RangeStream 10k: len=%d err=%v", len(rs.Kvs), err)
	}
	listMS := float64(time.Since(listStart).Microseconds()) / 1000.0

	// Concurrent 32-worker CAS heartbeats (500 ops) over Spanner gRPC emulator.
	const hbOps = 500
	const workers = 32
	lats := make([]int64, hbOps)
	hbStart := time.Now()
	var wg sync.WaitGroup
	per := hbOps / workers
	for w := range workers {
		lo := w * per
		hi := lo + per
		if w == workers-1 {
			hi = hbOps
		}
		wg.Add(1)
		go func(lo, hi int) {
			defer wg.Done()
			for i := lo; i < hi; i++ {
				k := fmt.Sprintf("/registry/leases/kube-node-lease/node-%05d", i)
				t0 := time.Now()
				_, err := cli.Txn(ctx).
					If(clientv3.Compare(clientv3.ModRevision(k), ">", -1)).
					Then(clientv3.OpPut(k, "renew")).
					Commit()
				lats[i] = time.Since(t0).Microseconds()
				if err != nil {
					t.Error(err)
					return
				}
			}
		}(lo, hi)
	}
	wg.Wait()
	hbDur := time.Since(hbStart)
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	p50 := float64(lats[len(lats)/2]) / 1000.0
	p99 := float64(lats[int(float64(len(lats))*0.99)]) / 1000.0
	st, _ := cli.Status(ctx, srv.Addr())
	t.Logf("[SPANNER-PERF] seed_10k=%.2fms  rangestream_10k=%.2fms  hb_ops=%.1f/s  hb_p50=%.2fms  hb_p99=%.2fms  db_size=%d  db_in_use=%d",
		seedMS, listMS, float64(hbOps)/hbDur.Seconds(), p50, p99, st.DbSize, st.DbSizeInUse)
}
