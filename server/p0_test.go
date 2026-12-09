package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
	"github.com/ameukam/x-etcd/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v", timeout)
}
func TestP0RangeStream(t *testing.T) {
	srv, err := New(Config{
		ListenAddr:            "127.0.0.1:0",
		Backend:               storage.Config{Type: "pebble", Dir: t.TempDir()},
		RangeStreamChunkBytes: 512,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{srv.Addr()},
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const total = 400
	val := strings.Repeat("x", 100)
	for i := range total {
		k := fmt.Sprintf("/pods/pod-%04d", i)
		if _, err := cli.Put(ctx, k, val); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}

	// 1. Verify raw chunk layout per KEP-5966 (Kvs-only intermediate chunks, Header+Count+More on final).
	stream, err := cli.RangeStream(ctx, "/pods/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("RangeStream: %v", err)
	}
	var chunks []*pb.RangeResponse
	for {
		c, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		chunks = append(chunks, c.RangeResponse)
	}
	if len(chunks) < 2 {
		t.Fatalf("expected >=2 streamed chunks with 512B target, got %d", len(chunks))
	}
	var gotKeys int
	for i, c := range chunks {
		gotKeys += len(c.Kvs)
		if i < len(chunks)-1 {
			if c.Header != nil || c.Count != 0 || c.More {
				t.Fatalf("intermediate chunk %d must carry Kvs only, got hdr=%v count=%d more=%v", i, c.Header, c.Count, c.More)
			}
		} else {
			if c.Header == nil || c.Count != total || c.More {
				t.Fatalf("final chunk invalid: hdr=%v count=%d more=%v", c.Header, c.Count, c.More)
			}
		}
	}
	if gotKeys != total {
		t.Fatalf("streamed keys=%d want %d", gotKeys, total)
	}

	// 2. Merged GetStream equals unary Get byte-for-byte.
	unary, err := cli.Get(ctx, "/pods/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("unary Get: %v", err)
	}
	streamed, err := cli.GetStream(ctx, "/pods/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("GetStream: %v", err)
	}
	if streamed.Count != unary.Count || len(streamed.Kvs) != len(unary.Kvs) || streamed.More != unary.More {
		t.Fatalf("mismatch count=%d/%d len=%d/%d more=%v/%v", streamed.Count, unary.Count, len(streamed.Kvs), len(unary.Kvs), streamed.More, unary.More)
	}
	for i := range unary.Kvs {
		if !bytes.Equal(unary.Kvs[i].Key, streamed.Kvs[i].Key) || !bytes.Equal(unary.Kvs[i].Value, streamed.Kvs[i].Value) {
			t.Fatalf("kv[%d] mismatch", i)
		}
	}

	// 3. Limit + More + full Count parity.
	lim, err := cli.GetStream(ctx, "/pods/", clientv3.WithPrefix(), clientv3.WithLimit(300))
	if err != nil {
		t.Fatalf("GetStream Limit: %v", err)
	}
	if len(lim.Kvs) != 300 || !lim.More || lim.Count != total {
		t.Fatalf("limited stream: len=%d more=%v count=%d", len(lim.Kvs), lim.More, lim.Count)
	}

	// 4. CountOnly and single-key parity.
	cnt, err := cli.GetStream(ctx, "/pods/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		t.Fatalf("GetStream CountOnly: %v", err)
	}
	if cnt.Count != total || len(cnt.Kvs) != 0 {
		t.Fatalf("CountOnly stream: count=%d len=%d", cnt.Count, len(cnt.Kvs))
	}
	single, err := cli.GetStream(ctx, "/pods/pod-0005")
	if err != nil {
		t.Fatalf("GetStream single: %v", err)
	}
	if len(single.Kvs) != 1 || string(single.Kvs[0].Key) != "/pods/pod-0005" {
		t.Fatalf("single stream: %+v", single.Kvs)
	}

	// 5. Non-default sort order must return codes.Unimplemented per KEP-5966.
	badStream, err := cli.RangeStream(ctx, "/pods/", clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend))
	if err == nil {
		_, err = badStream.Recv()
	}
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented for DESCEND sort, got %v", err)
	}
}

func TestP0WatchNonBlockingUnsyncedFragmentAndProgress(t *testing.T) {
	srv, err := New(Config{
		ListenAddr:             "127.0.0.1:0",
		Backend:                storage.Config{Type: "pebble", Dir: t.TempDir()},
		WatchStreamBufSize:     2,
		MaxWatchResponseBytes:  256,
		ProgressNotifyInterval: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{srv.Addr()},
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Periodic ProgressNotify fires automatically without explicit RequestProgress.
	progCh := cli.Watch(ctx, "/prog/", clientv3.WithPrefix(), clientv3.WithProgressNotify())
	select {
	case resp := <-progCh:
		if !resp.IsProgressNotify() {
			t.Fatalf("expected periodic progress notify, got %+v", resp)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for periodic ProgressNotify")
	}

	// 2. Fragmentation: multi-key Txn > MaxWatchResponseBytes (256B) splits with Fragment=true.
	fragWS := &watchStream{outCh: make(chan []*pb.WatchResponse, 16), done: make(chan struct{})}
	defer close(fragWS.done)
	fragSub := &watchSub{
		id:           9001,
		key:          []byte("/frag/"),
		rangeEnd:     []byte("/frag0"),
		origKey:      []byte("/frag/"),
		origRangeEnd: []byte("/frag0"),
		stream:       fragWS,
	}
	fragSub.lastSentRev.Store(srv.store.Rev())
	srv.watches.register(fragSub)
	defer srv.watches.unregister(fragSub.id)

	ops := make([]clientv3.Op, 8)
	bigVal := strings.Repeat("v", 120)
	for i := range 8 {
		ops[i] = clientv3.OpPut(fmt.Sprintf("/frag/k%d", i), bigVal)
	}
	if _, err := cli.Txn(ctx).Then(ops...).Commit(); err != nil {
		t.Fatalf("Txn frag: %v", err)
	}
	select {
	case batch := <-fragWS.outCh:
		if len(batch) < 2 {
			t.Fatalf("expected >=2 fragmented watch responses, got %d", len(batch))
		}
		var totalEvs int
		for i, r := range batch {
			totalEvs += len(r.Events)
			if i < len(batch)-1 && !r.Fragment {
				t.Fatalf("chunk %d expected Fragment=true", i)
			}
			if i == len(batch)-1 && r.Fragment {
				t.Fatalf("final chunk expected Fragment=false")
			}
		}
		if totalEvs != 8 {
			t.Fatalf("fragmented event count=%d want 8", totalEvs)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for fragmented watch responses")
	}

	// 3. Slow watcher isolation + unsynced catch-up (#123448).
	slowWS := &watchStream{outCh: make(chan []*pb.WatchResponse, 2), done: make(chan struct{})}
	defer close(slowWS.done)
	slowSub := &watchSub{
		id:           9002,
		key:          []byte("/iso/"),
		rangeEnd:     []byte("/iso0"),
		origKey:      []byte("/iso/"),
		origRangeEnd: []byte("/iso0"),
		stream:       slowWS,
	}
	slowSub.lastSentRev.Store(srv.store.Rev())
	srv.watches.register(slowSub)
	defer srv.watches.unregister(slowSub.id)

	fastCh := cli.Watch(ctx, "/iso/", clientv3.WithPrefix(), clientv3.WithCreatedNotify())
	<-fastCh // wait for created

	const nWrites = 25
	for i := range nWrites {
		if _, err := cli.Put(ctx, fmt.Sprintf("/iso/k-%02d", i), fmt.Sprintf("v-%d", i)); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}

	// Fast watcher must receive all 25 events without stalling behind slowWS.
	fastGot := 0
	deadline := time.After(3 * time.Second)
	for fastGot < nWrites {
		select {
		case resp := <-fastCh:
			fastGot += len(resp.Events)
		case <-deadline:
			t.Fatalf("fast watcher stalled behind slow watcher: got %d/%d", fastGot, nWrites)
		}
	}

	// Verify slowSub was demoted to unsynced (since outCh cap=2 < 25 writes).
	if !slowSub.unsynced.Load() {
		t.Fatalf("expected slow watcher to be demoted to unsynced")
	}

	// Drain slowWS and verify unsyncedLoop replays ALL 25 events losslessly and re-syncs.
	slowSeen := make(map[string]bool)
	drainDeadline := time.After(3 * time.Second)
	for len(slowSeen) < nWrites {
		select {
		case batch := <-slowWS.outCh:
			for _, r := range batch {
				for _, ev := range r.Events {
					slowSeen[string(ev.Kv.Key)] = true
				}
			}
		case <-drainDeadline:
			t.Fatalf("slow watcher failed to catch up: got %d/%d", len(slowSeen), nWrites)
		}
	}
	waitUntil(t, 2*time.Second, func() bool { return !slowSub.unsynced.Load() })
}

func TestP0WatchUnsyncedConcurrentWritesNoDuplicateOrLoss(t *testing.T) {
	srv, err := New(Config{
		ListenAddr:         "127.0.0.1:0",
		Backend:            storage.Config{Type: "pebble", Dir: t.TempDir()},
		WatchStreamBufSize: 2,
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

	slowWS := &watchStream{outCh: make(chan []*pb.WatchResponse, 2), done: make(chan struct{})}
	defer close(slowWS.done)
	slowSub := &watchSub{
		id:           9100,
		key:          []byte("/race/"),
		rangeEnd:     []byte("/race0"),
		origKey:      []byte("/race/"),
		origRangeEnd: []byte("/race0"),
		stream:       slowWS,
	}
	slowSub.lastSentRev.Store(srv.store.Rev())
	srv.watches.register(slowSub)
	defer srv.watches.unregister(slowSub.id)

	const total = 150
	writeDone := make(chan error, 1)
	go func() {
		for i := range total {
			if _, err := cli.Put(ctx, fmt.Sprintf("/race/%04d", i), "v"); err != nil {
				writeDone <- err
				return
			}
		}
		writeDone <- nil
	}()

	// Read intermittently while writes are still actively arriving to exercise
	// repeated unsynced demotion and re-sync promotion mid-stream.
	seen := make(map[string]int, total)
	var lastModRev int64
	sawUnsynced := false
	deadline := time.After(10 * time.Second)
	for len(seen) < total {
		if slowSub.unsynced.Load() {
			sawUnsynced = true
		}
		select {
		case batch := <-slowWS.outCh:
			for _, r := range batch {
				for _, ev := range r.Events {
					k := string(ev.Kv.Key)
					seen[k]++
					if seen[k] > 1 {
						t.Fatalf("duplicate event delivered for key %s at modRev=%d (lastModRev=%d)", k, ev.Kv.ModRevision, lastModRev)
					}
					if ev.Kv.ModRevision <= lastModRev {
						t.Fatalf("out-of-order revision: got %d after %d for key %s", ev.Kv.ModRevision, lastModRev, k)
					}
					lastModRev = ev.Kv.ModRevision
				}
			}
			// Occasionally pause briefly to force backpressure & re-demotion mid-writes.
			if len(seen)%15 == 0 {
				time.Sleep(15 * time.Millisecond)
			}
		case <-deadline:
			t.Fatalf("timed out: received %d/%d unique events", len(seen), total)
		}
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("writer failed: %v", err)
	}
	if !sawUnsynced {
		t.Log("note: consumer kept up without demotion on this run")
	}
	waitUntil(t, 2*time.Second, func() bool { return !slowSub.unsynced.Load() })
}

func TestP0QuotaAutoCompactAndDbSizeInUse(t *testing.T) {
	// 1. Quota enforcement + true recovery under UNCHANGED quota (no cumulative WAL.BytesIn trap).
	const quota int64 = 128 * 1024 // 128 KiB
	srv, err := New(Config{
		ListenAddr:        "127.0.0.1:0",
		Backend:           storage.Config{Type: "pebble", Dir: t.TempDir()},
		QuotaBackendBytes: quota,
	})
	if err != nil {
		t.Fatalf("New quota server: %v", err)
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

	rawPayload := make([]byte, 16*1024)
	_, _ = rand.Read(rawPayload)
	payload := string(rawPayload)
	hitNoSpace := false
	for i := range 64 {
		_, err := cli.Put(ctx, fmt.Sprintf("/q/%02d", i), payload)
		if errors.Is(err, rpctypes.ErrNoSpace) {
			hitNoSpace = true
			break
		}
		if err != nil {
			t.Fatalf("unexpected Put error before quota: %v", err)
		}
	}
	if !hitNoSpace {
		t.Fatalf("expected ErrNoSpace under %dB quota", quota)
	}

	// AlarmList must report NOSPACE.
	al, err := cli.AlarmList(ctx)
	if err != nil || len(al.Alarms) == 0 || al.Alarms[0].Alarm != pb.AlarmType_NOSPACE {
		t.Fatalf("expected NOSPACE alarm, got %+v err=%v", al, err)
	}

	// Txn containing Put must also be rejected under NOSPACE.
	_, err = cli.Txn(ctx).Then(clientv3.OpPut("/q/blocked", "x")).Commit()
	if !errors.Is(err, rpctypes.ErrNoSpace) {
		t.Fatalf("expected ErrNoSpace on Txn-with-Put, got %v", err)
	}

	// Delete, Compact, and Defragment must STILL succeed under NOSPACE and reclaim below quota.
	delResp, err := cli.Delete(ctx, "/q/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("Delete must succeed under NOSPACE: %v", err)
	}
	if _, err := cli.Compact(ctx, delResp.Header.Revision); err != nil {
		t.Fatalf("Compact must succeed under NOSPACE: %v", err)
	}
	if _, err := cli.Defragment(ctx, srv.Addr()); err != nil {
		t.Fatalf("Defragment must succeed under NOSPACE: %v", err)
	}

	// Check distinct DbSize / DbSizeInUse reporting (#126804) and confirm reclaim below quota.
	st, err := cli.Status(ctx, srv.Addr())
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.DbSize <= 0 || st.DbSizeInUse <= 0 || st.DbSizeInUse > st.DbSize {
		t.Fatalf("invalid DbSize=%d DbSizeInUse=%d", st.DbSize, st.DbSizeInUse)
	}
	if st.DbSizeInUse >= quota {
		t.Fatalf("expected Defragment to reclaim DbSizeInUse below quota=%d, got DbSize=%d DbSizeInUse=%d", quota, st.DbSize, st.DbSizeInUse)
	}

	// Disarm alarm WITHOUT raising quota: cumulative writes >2x quota across cycles must succeed.
	if _, err := cli.AlarmDisarm(ctx, &clientv3.AlarmMember{MemberID: srv.cfg.MemberID, Alarm: pb.AlarmType_NOSPACE}); err != nil {
		t.Fatalf("AlarmDisarm: %v", err)
	}
	for cycle := range 3 {
		for i := range 4 {
			if _, err := cli.Put(ctx, fmt.Sprintf("/cycle/%d/%d", cycle, i), payload); err != nil {
				t.Fatalf("cycle %d Put %d failed after reclaim (DbSize=%d): %v", cycle, i, srv.backend.Size(), err)
			}
		}
		dr, err := cli.Delete(ctx, "/cycle/", clientv3.WithPrefix())
		if err != nil {
			t.Fatalf("cycle %d Delete: %v", cycle, err)
		}
		if _, err := cli.Compact(ctx, dr.Header.Revision); err != nil {
			t.Fatalf("cycle %d Compact: %v", cycle, err)
		}
		if _, err := cli.Defragment(ctx, srv.Addr()); err != nil {
			t.Fatalf("cycle %d Defragment: %v", cycle, err)
		}
	}

	// 2. Auto-compaction (revision mode + min-revisions floor #80513).
	acSrv, err := New(Config{
		ListenAddr:                  "127.0.0.1:0",
		Backend:                     storage.Config{Type: "pebble", Dir: t.TempDir()},
		AutoCompactionMode:          "revision",
		AutoCompactionRetention:     "3",
		AutoCompactionMinRevisions:  5, // floor > retention -> must keep at least 5 revisions
		AutoCompactionCheckInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New autoCompact server: %v", err)
	}
	if err := acSrv.Start(); err != nil {
		t.Fatalf("Start autoCompact: %v", err)
	}
	defer acSrv.Stop()

	acCli, err := clientv3.New(clientv3.Config{Endpoints: []string{acSrv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("acCli: %v", err)
	}
	defer acCli.Close()

	var lastRev int64
	for i := range 12 {
		r, err := acCli.Put(ctx, "/ac/k", fmt.Sprintf("v-%d", i))
		if err != nil {
			t.Fatalf("ac Put: %v", err)
		}
		lastRev = r.Header.Revision
	}
	waitUntil(t, 2*time.Second, func() bool {
		return acSrv.store.CompactRev() >= lastRev-5
	})
	if cr := acSrv.store.CompactRev(); cr != lastRev-5 {
		t.Fatalf("expected min-revisions floor to compact to %d, got %d", lastRev-5, cr)
	}

	// 3. Auto-compaction (periodic mode + min-revisions floor).
	perSrv, err := New(Config{
		ListenAddr:                  "127.0.0.1:0",
		Backend:                     storage.Config{Type: "pebble", Dir: t.TempDir()},
		AutoCompactionMode:          "periodic",
		AutoCompactionRetention:     "60ms",
		AutoCompactionMinRevisions:  2,
		AutoCompactionCheckInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New periodic server: %v", err)
	}
	if err := perSrv.Start(); err != nil {
		t.Fatalf("Start periodic: %v", err)
	}
	defer perSrv.Stop()

	perCli, err := clientv3.New(clientv3.Config{Endpoints: []string{perSrv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("perCli: %v", err)
	}
	defer perCli.Close()

	var perLastRev int64
	for i := range 8 {
		r, err := perCli.Put(ctx, "/per/k", fmt.Sprintf("v-%d", i))
		if err != nil {
			t.Fatalf("per Put: %v", err)
		}
		perLastRev = r.Header.Revision
	}
	waitUntil(t, 2*time.Second, func() bool {
		return perSrv.store.CompactRev() >= perLastRev-2
	})
	if cr := perSrv.store.CompactRev(); cr > perLastRev-2 {
		t.Fatalf("periodic compactor violated min-revisions floor: compactRev=%d curRev=%d", cr, perLastRev)
	}
}

func TestP0HTTPProbesAndMetrics(t *testing.T) {
	srv, err := New(Config{
		ListenAddr:        "127.0.0.1:0",
		MetricsListenAddr: "127.0.0.1:0",
		Backend:           storage.Config{Type: "pebble", Dir: t.TempDir()},
		QuotaBackendBytes: 1024 * 1024,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	base := "http://" + srv.MetricsAddr()
	get := func(path string) (int, string) {
		t.Helper()
		resp, err := http.Get(base + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	// Healthy baseline.
	if code, _ := get("/livez?verbose"); code != http.StatusOK {
		t.Fatalf("/livez got %d", code)
	}
	if code, _ := get("/readyz?verbose"); code != http.StatusOK {
		t.Fatalf("/readyz got %d", code)
	}
	if code, _ := get("/readyz/serializable_read"); code != http.StatusOK {
		t.Fatalf("/readyz/serializable_read got %d", code)
	}
	if code, body := get("/version"); code != http.StatusOK || !strings.Contains(body, "3.7.3-xetcd") {
		t.Fatalf("/version got %d %s", code, body)
	} else {
		var v map[string]string
		if err := json.Unmarshal([]byte(body), &v); err != nil {
			t.Fatalf("/version invalid JSON: %v", err)
		}
	}

	// Per KEP-4331, NOSPACE MUST NOT fail /readyz, while legacy /health fails.
	srv.activateAlarm(pb.AlarmType_NOSPACE)
	if code, _ := get("/readyz"); code != http.StatusOK {
		t.Fatalf("/readyz must remain 200 under NOSPACE per KEP-4331, got %d", code)
	}
	if code, _ := get("/health"); code != http.StatusServiceUnavailable {
		t.Fatalf("legacy /health expected 503 under NOSPACE, got %d", code)
	}

	// Per KEP-4331, CORRUPT fails /readyz (unless excluded) but NOT /livez.
	srv.activateAlarm(pb.AlarmType_CORRUPT)
	if code, _ := get("/livez"); code != http.StatusOK {
		t.Fatalf("/livez must remain 200 under CORRUPT per KEP-4331, got %d", code)
	}
	if code, _ := get("/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz expected 503 under CORRUPT, got %d", code)
	}
	if code, _ := get("/readyz?exclude=data_corruption"); code != http.StatusOK {
		t.Fatalf("/readyz?exclude=data_corruption expected 200, got %d", code)
	}

	// Per KEP-4331, active defragmentation fails /readyz (unless excluded) but NOT /livez.
	srv.defragActive.Store(true)
	if code, _ := get("/livez"); code != http.StatusOK {
		t.Fatalf("/livez must remain 200 during defrag, got %d", code)
	}
	if code, _ := get("/readyz/defragmentation"); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz/defragmentation expected 503, got %d", code)
	}
	if code, _ := get("/readyz?exclude=data_corruption,defragmentation"); code != http.StatusOK {
		t.Fatalf("/readyz with exclusions expected 200, got %d", code)
	}
	srv.defragActive.Store(false)

	// Prometheus /metrics exposition.
	code, metrics := get("/metrics")
	if code != http.StatusOK {
		t.Fatalf("/metrics got %d", code)
	}
	for _, want := range []string{
		"etcd_mvcc_db_total_size_in_bytes ",
		"etcd_mvcc_db_total_size_in_use_in_bytes ",
		"etcd_server_quota_backend_bytes 1048576",
		"etcd_server_has_leader 1",
		"etcd_debugging_mvcc_watcher_total ",
		"etcd_disk_wal_fsync_duration_seconds_count ",
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, metrics)
		}
	}
}

func TestPersistentAlarmsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{
		ListenAddr: "127.0.0.1:0",
		MemberID:   1,
		Backend:    storage.Config{Type: "pebble", Dir: dir},
	}
	s1, err := New(cfg)
	if err != nil {
		t.Fatalf("New s1: %v", err)
	}
	ctx := context.Background()
	if _, err := s1.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_ACTIVATE, MemberID: 1, Alarm: pb.AlarmType_NOSPACE}); err != nil {
		t.Fatalf("activate NOSPACE: %v", err)
	}
	if _, err := s1.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_ACTIVATE, MemberID: 1, Alarm: pb.AlarmType_CORRUPT}); err != nil {
		t.Fatalf("activate CORRUPT: %v", err)
	}
	s1.Stop()

	// Reopen on the same Pebble directory and confirm both alarms survived restart.
	s2, err := New(cfg)
	if err != nil {
		t.Fatalf("New s2: %v", err)
	}
	resp, err := s2.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_GET})
	if err != nil {
		t.Fatalf("Alarm GET s2: %v", err)
	}
	if len(resp.Alarms) != 2 {
		t.Fatalf("expected 2 persisted alarms after restart, got %d: %+v", len(resp.Alarms), resp.Alarms)
	}
	if _, err := s2.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v")}); err == nil {
		t.Fatalf("expected Put to be rejected while persisted NOSPACE alarm is active")
	}
	// Disarm all alarms, restart again, and verify they stay cleared.
	if _, err := s2.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_DEACTIVATE, MemberID: 0, Alarm: pb.AlarmType_NONE}); err != nil {
		t.Fatalf("Alarm DEACTIVATE s2: %v", err)
	}
	s2.Stop()

	s3, err := New(cfg)
	if err != nil {
		t.Fatalf("New s3: %v", err)
	}
	defer s3.Stop()
	resp3, err := s3.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_GET})
	if err != nil {
		t.Fatalf("Alarm GET s3: %v", err)
	}
	if len(resp3.Alarms) != 0 {
		t.Fatalf("expected 0 alarms after disarm + restart, got %+v", resp3.Alarms)
	}
}

func TestAlarmConsistencyAcrossSnapshotRestoreAndRestart(t *testing.T) {
	ctx := context.Background()
	leaderDir := t.TempDir()
	followerDir := t.TempDir()

	leader, err := New(Config{ListenAddr: "127.0.0.1:0", MemberID: 1, Backend: storage.Config{Type: "pebble", Dir: leaderDir}})
	if err != nil {
		t.Fatalf("New leader: %v", err)
	}
	defer leader.Stop()

	// Case 1: Leader has no alarms; follower has NOSPACE. Restore snapshot + loadAlarms must clear both memory and disk.
	var cleanSnap bytes.Buffer
	if err := leader.store.SnapshotMVCC(&cleanSnap); err != nil {
		t.Fatalf("SnapshotMVCC clean: %v", err)
	}
	follower, err := New(Config{ListenAddr: "127.0.0.1:0", MemberID: 2, Backend: storage.Config{Type: "pebble", Dir: followerDir}})
	if err != nil {
		t.Fatalf("New follower: %v", err)
	}
	if _, err := follower.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_ACTIVATE, MemberID: 2, Alarm: pb.AlarmType_NOSPACE}); err != nil {
		t.Fatalf("activate follower NOSPACE: %v", err)
	}
	if err := follower.store.RestoreSnapshot(bytes.NewReader(cleanSnap.Bytes()), nil); err != nil {
		t.Fatalf("RestoreSnapshot clean: %v", err)
	}
	follower.loadAlarms()
	if r, _ := follower.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_GET}); len(r.Alarms) != 0 {
		t.Fatalf("expected 0 in-memory alarms after restoring clean snapshot, got %+v", r.Alarms)
	}
	follower.Stop()
	follower2, err := New(Config{ListenAddr: "127.0.0.1:0", MemberID: 2, Backend: storage.Config{Type: "pebble", Dir: followerDir}})
	if err != nil {
		t.Fatalf("reopen follower2: %v", err)
	}
	if r, _ := follower2.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_GET}); len(r.Alarms) != 0 {
		t.Fatalf("expected 0 alarms after restart, got %+v", r.Alarms)
	}

	// Case 2: Leader activates NOSPACE; follower restores leader snapshot + loadAlarms and restarts -> alarm persists.
	if _, err := leader.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_ACTIVATE, MemberID: 1, Alarm: pb.AlarmType_NOSPACE}); err != nil {
		t.Fatalf("activate leader NOSPACE: %v", err)
	}
	var alarmedSnap bytes.Buffer
	if err := leader.store.SnapshotMVCC(&alarmedSnap); err != nil {
		t.Fatalf("SnapshotMVCC alarmed: %v", err)
	}
	if err := follower2.store.RestoreSnapshot(bytes.NewReader(alarmedSnap.Bytes()), nil); err != nil {
		t.Fatalf("RestoreSnapshot alarmed: %v", err)
	}
	follower2.loadAlarms()
	if r, _ := follower2.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_GET}); len(r.Alarms) != 1 || r.Alarms[0].Alarm != pb.AlarmType_NOSPACE {
		t.Fatalf("expected NOSPACE alarm after restoring alarmed snapshot, got %+v", r.Alarms)
	}
	follower2.Stop()
	follower3, err := New(Config{ListenAddr: "127.0.0.1:0", MemberID: 2, Backend: storage.Config{Type: "pebble", Dir: followerDir}})
	if err != nil {
		t.Fatalf("reopen follower3: %v", err)
	}
	defer follower3.Stop()
	if r, _ := follower3.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_GET}); len(r.Alarms) != 1 || r.Alarms[0].Alarm != pb.AlarmType_NOSPACE {
		t.Fatalf("expected persisted NOSPACE alarm after restart, got %+v", r.Alarms)
	}
}
