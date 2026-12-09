package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
	"github.com/ameukam/x-etcd/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeGCSStats struct {
	mu   sync.Mutex
	objs map[string][]byte
}

func (f *fakeGCSStats) totalBytes() (count int, total int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, b := range f.objs {
		count++
		total += int64(len(b))
	}
	return count, total
}

func startTestGCSEmulator(t *testing.T) (string, *fakeGCSStats) {
	t.Helper()
	st := &fakeGCSStats{objs: make(map[string][]byte)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch {
		case strings.Contains(p, "/upload/storage/v1/b/") && r.Method == http.MethodPost:
			name := r.URL.Query().Get("name")
			var payload []byte
			if mt, params, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err == nil && strings.HasPrefix(mt, "multipart/") {
				mr := multipart.NewReader(r.Body, params["boundary"])
				if p1, err := mr.NextPart(); err == nil {
					if name == "" {
						var meta struct {
							Name string `json:"name"`
						}
						_ = json.NewDecoder(p1).Decode(&meta)
						name = meta.Name
					}
					_ = p1.Close()
				}
				if p2, err := mr.NextPart(); err == nil {
					payload, _ = io.ReadAll(p2)
					_ = p2.Close()
				}
			} else {
				payload, _ = io.ReadAll(r.Body)
			}
			st.mu.Lock()
			if r.URL.Query().Get("ifGenerationMatch") == "0" {
				if _, exists := st.objs[name]; exists {
					st.mu.Unlock()
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			st.objs[name] = append([]byte(nil), payload...)
			st.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       name,
				"generation": "1",
				"size":       strconv.Itoa(len(payload)),
			})

		case strings.HasSuffix(p, "/o") && r.Method == http.MethodGet:
			prefix := r.URL.Query().Get("prefix")
			st.mu.Lock()
			var items []map[string]any
			for k, v := range st.objs {
				if strings.HasPrefix(k, prefix) {
					items = append(items, map[string]any{
						"name":       k,
						"generation": "1",
						"size":       strconv.Itoa(len(v)),
					})
				}
			}
			st.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})

		case strings.Contains(p, "/o/"):
			idx := strings.Index(p, "/o/")
			name, _ := url.PathUnescape(p[idx+3:])
			st.mu.Lock()
			data, ok := st.objs[name]
			if r.Method == http.MethodDelete {
				delete(st.objs, name)
				st.mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
				return
			}
			st.mu.Unlock()
			if r.Method != http.MethodGet {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(data))

		case r.Method == http.MethodGet:
			trimmed := strings.TrimPrefix(p, "/")
			if _, obj, ok := strings.Cut(trimmed, "/"); ok && obj != "" {
				name, _ := url.PathUnescape(obj)
				st.mu.Lock()
				data, found := st.objs[name]
				st.mu.Unlock()
				if found {
					w.Header().Set("Content-Type", "application/octet-stream")
					http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(data))
					return
				}
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL, st
}

// TestGCSEndToEndAllP0P1P2 exercises P0 (RangeStream, non-blocking Watch, Quota/AutoCompact/DbSizeInUse,
// KEP-4331 HTTP probes+/metrics), P1 (distinct-rev lease expiry, adaptive Snappy compression on GCS
// objects, MaxRequestBytes, CRC32C CheckCorruption), and P2 (heterogeneous Pebble+GCS PoolSet &
// restart durability) end-to-end on the GCS backend.
func TestGCSEndToEndAllP0P1P2(t *testing.T) {
	ep, gcsStats := startTestGCSEmulator(t)
	gcsCfg := storage.Config{
		Type:     "gcs",
		Bucket:   "k8s-etcd-test",
		Prefix:   "cluster-gcs",
		Endpoint: ep,
	}

	const quota int64 = 128 * 1024 // 128 KiB
	srv, err := New(Config{
		ListenAddr:             "127.0.0.1:0",
		MetricsListenAddr:      "127.0.0.1:0",
		Backend:                gcsCfg,
		QuotaBackendBytes:      quota,
		MaxRequestBytes:        64 * 1024,
		RangeStreamChunkBytes:  512,
		ProgressNotifyInterval: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New GCS server: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start GCS server: %v", err)
	}

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{srv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. P1-5 Adaptive Snappy compression shrinks compressible Pod objects stored in GCS >3x.
	podJSON := strings.Repeat(`{"kind":"Pod","metadata":{"name":"web","namespace":"default"}}`, 300) // ~18 KiB
	for i := range 5 {
		if _, err := cli.Put(ctx, fmt.Sprintf("/pods/p-%d", i), podJSON); err != nil {
			t.Fatalf("Put pod %d: %v", i, err)
		}
	}
	_, gcsRawBytes := gcsStats.totalBytes()
	uncompressedTotal := int64(5 * len(podJSON))
	if gcsRawBytes >= uncompressedTotal/3 {
		t.Fatalf("expected >3x GCS object compression via MVCC Snappy, got gcsBytes=%d vs raw=%d", gcsRawBytes, uncompressedTotal)
	}

	// 2. P0-0 RangeStream parity + Unimplemented on non-default sort over GCS.
	streamed, err := cli.GetStream(ctx, "/pods/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("GCS GetStream: %v", err)
	}
	if len(streamed.Kvs) != 5 || streamed.Count != 5 || string(streamed.Kvs[0].Value) != podJSON {
		t.Fatalf("GCS GetStream mismatch: len=%d count=%d", len(streamed.Kvs), streamed.Count)
	}
	badSt, err := cli.RangeStream(ctx, "/pods/", clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend))
	if err == nil {
		_, err = badSt.Recv()
	}
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented for DESCEND RangeStream on GCS, got %v", err)
	}

	// 3. P0-1 Periodic ProgressNotify on GCS.
	pCh := cli.Watch(ctx, "/pods/", clientv3.WithPrefix(), clientv3.WithProgressNotify())
	select {
	case resp := <-pCh:
		if !resp.IsProgressNotify() {
			t.Fatalf("expected ProgressNotify on GCS, got %+v", resp)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for GCS ProgressNotify")
	}

	// 4. P1-4 Shared lease expiry emits distinct monotonic revisions (#110210) on GCS.
	lr, err := cli.Grant(ctx, 1)
	if err != nil {
		t.Fatalf("GCS Grant: %v", err)
	}
	var lastLeasePut int64
	for i := range 3 {
		pr, err := cli.Put(ctx, fmt.Sprintf("/ev/%d", i), "e", clientv3.WithLease(lr.ID))
		if err != nil {
			t.Fatalf("GCS Put lease key: %v", err)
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
			t.Fatalf("GCS lease expiry timed out: got %d/3", len(delRevs))
		}
	}
	if delRevs[1] <= delRevs[0] || delRevs[2] <= delRevs[1] {
		t.Fatalf("GCS shared lease expiry did not emit distinct monotonic revs: %v", delRevs)
	}

	// 5. P0-2 Quota NOSPACE + distinct DbSize/DbSizeInUse + Defragment (.ckpt + prune .seg) + recovery on GCS.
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
			t.Fatalf("GCS Put big %d: %v", i, err)
		}
	}
	if !hitNoSpace {
		t.Fatalf("expected ErrNoSpace on GCS under 128KiB quota")
	}
	dr, err := cli.Delete(ctx, "/big/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("GCS Delete under NOSPACE: %v", err)
	}
	if _, err := cli.Compact(ctx, dr.Header.Revision); err != nil {
		t.Fatalf("GCS Compact under NOSPACE: %v", err)
	}
	// Before Defragment, DbSize (includes uncompacted .seg) > DbSizeInUse (live keys only).
	stBefore, err := cli.Status(ctx, srv.Addr())
	if err != nil {
		t.Fatalf("GCS Status before Defragment: %v", err)
	}
	if stBefore.DbSizeInUse >= stBefore.DbSize {
		t.Fatalf("expected GCS DbSize (%d) > DbSizeInUse (%d) before Defragment", stBefore.DbSize, stBefore.DbSizeInUse)
	}
	if _, err := cli.Defragment(ctx, srv.Addr()); err != nil {
		t.Fatalf("GCS Defragment: %v", err)
	}
	stAfter, err := cli.Status(ctx, srv.Addr())
	if err != nil {
		t.Fatalf("GCS Status after Defragment: %v", err)
	}
	if stAfter.DbSize >= stBefore.DbSize || stAfter.DbSizeInUse >= quota {
		t.Fatalf("GCS Defragment did not shrink DbSize: before=%d after=%d inUse=%d", stBefore.DbSize, stAfter.DbSize, stAfter.DbSizeInUse)
	}
	if _, err := cli.AlarmDisarm(ctx, &clientv3.AlarmMember{MemberID: srv.cfg.MemberID, Alarm: pb.AlarmType_NOSPACE}); err != nil {
		t.Fatalf("GCS AlarmDisarm: %v", err)
	}
	if _, err := cli.Put(ctx, "/recovered", "yes"); err != nil {
		t.Fatalf("GCS Put after disarm: %v", err)
	}

	// 6. P0-3 + P1-6: HTTP /livez, /readyz, /metrics + CRC32C CheckCorruption on GCS.
	if err := srv.CheckCorruption(ctx); err != nil {
		t.Fatalf("GCS CheckCorruption: %v", err)
	}
	for _, path := range []string{"/livez", "/readyz", "/features", "/metrics"} {
		resp, err := http.Get("http://" + srv.MetricsAddr() + path)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("GCS GET %s failed: resp=%v err=%v", path, resp, err)
		}
		resp.Body.Close()
	}

	// 7. Stop & reopen GCS server from compacted .ckpt + .seg and verify full durability + CRC32C.
	_ = cli.Close()
	_ = srv.Stop()

	srv2, err := New(Config{
		ListenAddr:   "127.0.0.1:0",
		Backend:      gcsCfg,
		FeatureGates: "InitialCorruptCheck=true",
	})
	if err != nil {
		t.Fatalf("GCS reopen New: %v", err)
	}
	if err := srv2.Start(); err != nil {
		t.Fatalf("GCS reopen Start (InitialCorruptCheck=true): %v", err)
	}
	defer srv2.Stop()

	cli2, err := clientv3.New(clientv3.Config{Endpoints: []string{srv2.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("cli2: %v", err)
	}
	defer cli2.Close()
	gotRec, err := cli2.Get(ctx, "/recovered")
	if err != nil || len(gotRec.Kvs) != 1 || string(gotRec.Kvs[0].Value) != "yes" {
		t.Fatalf("GCS post-restart /recovered mismatch: resp=%+v err=%v", gotRec, err)
	}
	gotPods, err := cli2.GetStream(ctx, "/pods/", clientv3.WithPrefix())
	if err != nil || len(gotPods.Kvs) != 5 || string(gotPods.Kvs[4].Value) != podJSON {
		t.Fatalf("GCS post-restart compressed pods mismatch: len=%d err=%v", len(gotPods.Kvs), err)
	}

	// 8. P2-8 Heterogeneous PoolSet: core on Pebble + archive on GCS in one process.
	ps, err := NewPoolSet([]PoolConfig{
		{Name: "core", Config: Config{ListenAddr: "127.0.0.1:0", Backend: storage.Config{Type: "pebble", Dir: t.TempDir()}}},
		{Name: "archive", Config: Config{ListenAddr: "127.0.0.1:0", Backend: storage.Config{Type: "gcs", Bucket: "k8s-etcd-test", Prefix: "pool-archive", Endpoint: ep}}},
	})
	if err != nil {
		t.Fatalf("heterogeneous NewPoolSet: %v", err)
	}
	if err := ps.Start(); err != nil {
		t.Fatalf("heterogeneous PoolSet.Start: %v", err)
	}
	defer ps.Stop()

	archCli, err := clientv3.New(clientv3.Config{Endpoints: []string{ps.Addrs()["archive"]}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("archCli: %v", err)
	}
	defer archCli.Close()
	if _, err := archCli.Put(ctx, "/crds/c1", "crd-val"); err != nil {
		t.Fatalf("archive pool Put: %v", err)
	}
	if r, err := archCli.Get(ctx, "/crds/c1"); err != nil || len(r.Kvs) != 1 {
		t.Fatalf("archive pool Get: resp=%+v err=%v", r, err)
	}
}

func TestGCSPerfSummary(t *testing.T) {
	ep, gcsStats := startTestGCSEmulator(t)
	srv, err := New(Config{
		ListenAddr: "127.0.0.1:0",
		Backend:    storage.Config{Type: "gcs", Bucket: "bench-bucket", Prefix: "perf", Endpoint: ep},
	})
	if err != nil {
		t.Fatalf("New GCS perf: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start GCS perf: %v", err)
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
			t.Fatalf("seed: %v", err)
		}
		seedRev = tr.Header.Revision
	}
	seedMS := float64(time.Since(seedStart).Microseconds()) / 1000.0

	// Paginated RangeStream across all 10k nodes.
	listStart := time.Now()
	rs, err := cli.GetStream(ctx, "/registry/minions/", clientv3.WithPrefix(), clientv3.WithRev(seedRev))
	if err != nil || len(rs.Kvs) != nNodes {
		t.Fatalf("GCS RangeStream 10k: len=%d err=%v", len(rs.Kvs), err)
	}
	listMS := float64(time.Since(listStart).Microseconds()) / 1000.0

	// Concurrent 32-worker CAS heartbeats (500 ops) over GCS emulator.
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
	objs, bytesTotal := gcsStats.totalBytes()
	t.Logf("[GCS-PERF] seed_10k=%.2fms  rangestream_10k=%.2fms  hb_ops=%.1f/s  hb_p50=%.2fms  hb_p99=%.2fms  gcs_objs=%d  gcs_bytes=%d",
		seedMS, listMS, float64(hbOps)/hbDur.Seconds(), p50, p99, objs, bytesTotal)
}
