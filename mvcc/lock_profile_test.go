package mvcc_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	"github.com/ameukam/x-etcd/mvcc"
	"github.com/ameukam/x-etcd/storage"
)

type delayedBackend struct {
	inner     storage.Backend
	delay     time.Duration
	failNext  atomic.Bool
	inBatch   atomic.Bool
	batchHit  chan struct{}
	unblockCh chan struct{}
}

func newDelayedBackend(t *testing.T, delay time.Duration) *delayedBackend {
	t.Helper()
	be, err := storage.Open(storage.Config{Type: "memory"})
	if err != nil {
		t.Fatalf("open memory: %v", err)
	}
	return &delayedBackend{inner: be, delay: delay}
}

func (d *delayedBackend) Name() string                       { return "delayed-memory" }
func (d *delayedBackend) Get(k []byte) ([]byte, bool, error) { return d.inner.Get(k) }
func (d *delayedBackend) Scan(s, e []byte, l int, fn func([]byte, []byte) bool) error {
	return d.inner.Scan(s, e, l, fn)
}
func (d *delayedBackend) Snapshot(w io.Writer) error { return d.inner.Snapshot(w) }
func (d *delayedBackend) Size() int64                { return d.inner.Size() }
func (d *delayedBackend) Close() error               { return d.inner.Close() }

func (d *delayedBackend) Batch(ops []storage.WriteOp) error {
	d.inBatch.Store(true)
	defer d.inBatch.Store(false)
	if d.batchHit != nil {
		select {
		case d.batchHit <- struct{}{}:
		default:
		}
	}
	if d.unblockCh != nil {
		<-d.unblockCh
	} else if d.delay > 0 {
		time.Sleep(d.delay)
	}
	if d.failNext.Swap(false) {
		return errors.New("injected batch failure")
	}
	return d.inner.Batch(ops)
}

func TestMVCCReadNeverSeesUncommittedBatch(t *testing.T) {
	be := newDelayedBackend(t, 0)
	defer be.Close()
	be.batchHit = make(chan struct{}, 1)
	be.unblockCh = make(chan struct{})
	s, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	close(be.unblockCh)
	if _, _, err := s.Put(&pb.PutRequest{Key: []byte("k1"), Value: []byte("v1")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	be.unblockCh = make(chan struct{})
	select {
	case <-be.batchHit:
	default:
	}

	done := make(chan error, 1)
	go func() {
		_, _, err := s.Put(&pb.PutRequest{Key: []byte("k1"), Value: []byte("v2-uncommitted")})
		done <- err
	}()
	<-be.batchHit

	sawUncommitted := make(chan bool, 1)
	go func() {
		resp, _, err := s.Range(&pb.RangeRequest{Key: []byte("k1")})
		if err == nil && len(resp.Kvs) == 1 && string(resp.Kvs[0].Value) == "v2-uncommitted" {
			sawUncommitted <- true
			return
		}
		sawUncommitted <- false
	}()

	select {
	case bad := <-sawUncommitted:
		if bad {
			close(be.unblockCh)
			t.Fatalf("reader observed uncommitted value while Batch was still in-flight")
		}
	case <-time.After(30 * time.Millisecond):
	}
	close(be.unblockCh)
	if err := <-done; err != nil {
		t.Fatalf("put: %v", err)
	}
	resp, _, err := s.Range(&pb.RangeRequest{Key: []byte("k1")})
	if err != nil || len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != "v2-uncommitted" {
		t.Fatalf("post-commit read: err=%v kvs=%v", err, resp.Kvs)
	}
}

func TestMVCCBatchErrorRollbackNoLeak(t *testing.T) {
	be := newDelayedBackend(t, 0)
	defer be.Close()
	s, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	if _, _, err := s.Put(&pb.PutRequest{Key: []byte("k1"), Value: []byte("v1")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	revBefore := s.Rev()

	be.failNext.Store(true)
	if _, _, err := s.Put(&pb.PutRequest{Key: []byte("k1"), Value: []byte("v2-bad")}); err == nil {
		t.Fatalf("expected injected batch error on Put")
	}
	if s.Rev() != revBefore {
		t.Fatalf("rev advanced on failed Put: got %d want %d", s.Rev(), revBefore)
	}
	resp, _, err := s.Range(&pb.RangeRequest{Key: []byte("k1")})
	if err != nil || len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != "v1" {
		t.Fatalf("leaked value after failed Put: err=%v kvs=%v", err, resp.Kvs)
	}

	be.failNext.Store(true)
	_, _, err = s.Txn(&pb.TxnRequest{
		Compare: []*pb.Compare{{Key: []byte("k1"), Target: pb.Compare_MOD, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_ModRevision{ModRevision: revBefore}}},
		Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("k2"), Value: []byte("v2-bad")}}}},
	})
	if err == nil {
		t.Fatalf("expected injected batch error on Txn")
	}
	if s.Rev() != revBefore {
		t.Fatalf("rev advanced on failed Txn: got %d want %d", s.Rev(), revBefore)
	}
	resp2, _, err := s.Range(&pb.RangeRequest{Key: []byte("k2")})
	if err != nil || len(resp2.Kvs) != 0 {
		t.Fatalf("leaked k2 after failed Txn: err=%v kvs=%v", err, resp2.Kvs)
	}
}

func TestMVCCWatchCommitOrderAndCompactNoDeadlock(t *testing.T) {
	be := newDelayedBackend(t, 2*time.Millisecond)
	defer be.Close()
	s, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	var hookMu sync.Mutex
	var lastRev int64
	var orderViolations int
	s.SetCommitHook(func(rev int64, events []mvcc.Event) {
		hookMu.Lock()
		if rev <= lastRev {
			orderViolations++
		}
		lastRev = rev
		hookMu.Unlock()
	})

	revs := make([]int64, 16)
	for i := 0; i < 16; i++ {
		_, rev, err := s.Put(&pb.PutRequest{Key: []byte(fmt.Sprintf("cas-%02d", i)), Value: []byte("init")})
		if err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
		revs[i] = rev
	}

	stopAt := time.Now().Add(400 * time.Millisecond)
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			k := []byte(fmt.Sprintf("cas-%02d", wid))
			for time.Now().Before(stopAt) {
				resp, rev, err := s.Txn(&pb.TxnRequest{
					Compare: []*pb.Compare{{Key: k, Target: pb.Compare_MOD, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_ModRevision{ModRevision: revs[wid]}}},
					Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: k, Value: []byte("next")}}}},
				})
				if err != nil || !resp.Succeeded {
					t.Errorf("cas %d failed: err=%v ok=%v", wid, err, resp != nil && resp.Succeeded)
					return
				}
				revs[wid] = rev
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(stopAt) {
				_, _, _ = s.Range(&pb.RangeRequest{Key: []byte("cas-"), RangeEnd: []byte("cas.")})
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for time.Now().Before(stopAt) {
			cur := s.Rev()
			if cur > 20 {
				_, _ = s.Compact(cur - 10)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}()
	wg.Wait()

	hookMu.Lock()
	v := orderViolations
	hookMu.Unlock()
	if v > 0 {
		t.Fatalf("watch commit order violations: %d", v)
	}
}

func TestMVCCLockProfileUnderDelayedBatch(t *testing.T) {
	be := newDelayedBackend(t, 25*time.Millisecond)
	defer be.Close()
	s, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	// Seed 500 keys (1KB each) without delay first
	be.delay = 0
	val := make([]byte, 1024)
	for i := 0; i < 500; i++ {
		if _, _, err := s.Put(&pb.PutRequest{Key: []byte(fmt.Sprintf("/pods/p-%04d", i)), Value: val}); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}
	revs := make([]int64, 32)
	for i := 0; i < 32; i++ {
		_, rev, err := s.Put(&pb.PutRequest{Key: []byte(fmt.Sprintf("/leases/l-%02d", i)), Value: val[:128]})
		if err != nil {
			t.Fatalf("seed lease %d: %v", i, err)
		}
		revs[i] = rev
	}
	be.delay = 25 * time.Millisecond

	stopAt := time.Now().Add(1500 * time.Millisecond)
	readLats := make([][]float64, 8)
	var writeOps atomic.Int64
	var wg sync.WaitGroup
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			for time.Now().Before(stopAt) {
				t0 := time.Now()
				resp, _, err := s.Range(&pb.RangeRequest{Key: []byte("/pods/"), RangeEnd: []byte("/pods0")})
				ms := float64(time.Since(t0).Microseconds()) / 1000.0
				if err == nil && len(resp.Kvs) == 500 {
					readLats[rid] = append(readLats[rid], ms)
				}
			}
		}(r)
	}
	for w := 0; w < 32; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			k := []byte(fmt.Sprintf("/leases/l-%02d", wid))
			for time.Now().Before(stopAt) {
				resp, rev, err := s.Txn(&pb.TxnRequest{
					Compare: []*pb.Compare{{Key: k, Target: pb.Compare_MOD, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_ModRevision{ModRevision: revs[wid]}}},
					Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: k, Value: val[:128]}}}},
				})
				if err == nil && resp.Succeeded {
					revs[wid] = rev
					writeOps.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()

	var all []float64
	for _, s := range readLats {
		all = append(all, s...)
	}
	sort.Float64s(all)
	pct := func(p float64) float64 {
		if len(all) == 0 {
			return 0
		}
		i := int(math.Ceil(p*float64(len(all)))) - 1
		if i < 0 {
			i = 0
		}
		if i >= len(all) {
			i = len(all) - 1
		}
		return all[i]
	}
	var sum float64
	for _, v := range all {
		sum += v
	}
	avg := 0.0
	if len(all) > 0 {
		avg = sum / float64(len(all))
	}
	t.Logf("BASELINE (25ms Batch delay, 32w + 8r, 1.5s): Range(500x1KB) n=%d avg=%.2fms p50=%.2fms p90=%.2fms p99=%.2fms | writes=%d (%.0f ops/s)",
		len(all), avg, pct(0.5), pct(0.9), pct(0.99), writeOps.Load(), float64(writeOps.Load())/1.5)
}

func TestMVCCRestoreSnapshotConcurrentWithDelayedBatch(t *testing.T) {
	be := newDelayedBackend(t, 0)
	defer be.Close()
	s, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for i := 0; i < 10; i++ {
		if _, _, err := s.Put(&pb.PutRequest{Key: []byte(fmt.Sprintf("k-%02d", i)), Value: []byte(fmt.Sprintf("orig-%d", i))}); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}
	var snapBuf bytes.Buffer
	if err := s.SnapshotMVCC(&snapBuf); err != nil {
		t.Fatalf("SnapshotMVCC: %v", err)
	}
	snapBytes := snapBuf.Bytes()

	be.delay = 15 * time.Millisecond
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for i := 0; i < 3; i++ {
				_, _, _ = s.Put(&pb.PutRequest{Key: []byte(fmt.Sprintf("w-%d-%d", wid, i)), Value: []byte("v")})
			}
		}(w)
	}
	time.Sleep(5 * time.Millisecond)
	if err := s.RestoreSnapshot(bytes.NewReader(snapBytes), nil); err != nil {
		t.Fatalf("RestoreSnapshot: %v", err)
	}
	wg.Wait()

	liveResp, liveRev, err := s.Range(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0xff}})
	if err != nil {
		t.Fatalf("live range: %v", err)
	}
	be.delay = 0
	s2, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	recResp, recRev, err := s2.Range(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0xff}})
	if err != nil {
		t.Fatalf("recovered range: %v", err)
	}
	if liveRev != recRev {
		t.Fatalf("rev mismatch after concurrent RestoreSnapshot: live=%d recovered=%d", liveRev, recRev)
	}
	if len(liveResp.Kvs) != len(recResp.Kvs) {
		t.Fatalf("kv count mismatch: live=%d recovered=%d", len(liveResp.Kvs), len(recResp.Kvs))
	}
	for i := range liveResp.Kvs {
		if !bytes.Equal(liveResp.Kvs[i].Key, recResp.Kvs[i].Key) || !bytes.Equal(liveResp.Kvs[i].Value, recResp.Kvs[i].Value) {
			t.Fatalf("kv[%d] mismatch: live=%s=%s recovered=%s=%s", i, liveResp.Kvs[i].Key, liveResp.Kvs[i].Value, recResp.Kvs[i].Key, recResp.Kvs[i].Value)
		}
	}
}

func TestMVCCCompactBatchErrorNoTreeMutation(t *testing.T) {
	be := newDelayedBackend(t, 0)
	defer be.Close()
	s, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	_, r1, err := s.Put(&pb.PutRequest{Key: []byte("k1"), Value: []byte("v1")})
	if err != nil {
		t.Fatalf("put1: %v", err)
	}
	_, r2, err := s.Put(&pb.PutRequest{Key: []byte("k1"), Value: []byte("v2")})
	if err != nil {
		t.Fatalf("put2: %v", err)
	}
	be.failNext.Store(true)
	if _, err := s.Compact(r2); err == nil {
		t.Fatalf("expected injected batch error on Compact")
	}
	if s.CompactRev() != 0 {
		t.Fatalf("compactRev advanced on failed Compact: got %d want 0", s.CompactRev())
	}
	resp, _, err := s.Range(&pb.RangeRequest{Key: []byte("k1"), Revision: r1})
	if err != nil || len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != "v1" {
		t.Fatalf("historical rev %d lost after failed Compact: err=%v kvs=%v", r1, err, resp.Kvs)
	}
}

func TestMVCCCompactConcurrentHistoricalReadNoMissingKey(t *testing.T) {
	be := newDelayedBackend(t, 0)
	defer be.Close()
	s, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	_, r1, err := s.Put(&pb.PutRequest{Key: []byte("k1"), Value: []byte("v1")})
	if err != nil {
		t.Fatalf("put1: %v", err)
	}
	_, r2, err := s.Put(&pb.PutRequest{Key: []byte("k1"), Value: []byte("v2")})
	if err != nil {
		t.Fatalf("put2: %v", err)
	}

	be.delay = 25 * time.Millisecond
	done := make(chan error, 1)
	go func() {
		_, cerr := s.Compact(r2)
		done <- cerr
	}()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				resp, _, rerr := s.Range(&pb.RangeRequest{Key: []byte("k1"), Revision: r1})
				if errors.Is(rerr, rpctypes.ErrCompacted) {
					continue
				}
				if rerr != nil {
					t.Errorf("unexpected error during concurrent compact: %v", rerr)
					return
				}
				if len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != "v1" {
					t.Errorf("spurious missing/wrong key during concurrent compact: kvs=%v", resp.Kvs)
					return
				}
			}
		}()
	}
	if err := <-done; err != nil {
		t.Fatalf("compact: %v", err)
	}
	wg.Wait()
}

func TestMVCCCompactBackendEquivalence(t *testing.T) {
	be := newDelayedBackend(t, 0)
	defer be.Close()
	s, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	var revs []int64
	for i := 0; i < 120; i++ {
		k := []byte(fmt.Sprintf("ek-%02d", i%12))
		if i%5 == 4 {
			_, rev, err := s.DeleteRange(&pb.DeleteRangeRequest{Key: k})
			if err != nil {
				t.Fatalf("del %d: %v", i, err)
			}
			revs = append(revs, rev)
		} else {
			_, rev, err := s.Put(&pb.PutRequest{Key: k, Value: []byte(fmt.Sprintf("val-%d", i))})
			if err != nil {
				t.Fatalf("put %d: %v", i, err)
			}
			revs = append(revs, rev)
		}
	}
	for _, target := range []int64{revs[30], revs[70], revs[len(revs)-1]} {
		if _, err := s.Compact(target); err != nil {
			t.Fatalf("compact %d: %v", target, err)
		}
		live, liveRev, err := s.Range(&pb.RangeRequest{Key: []byte("ek-"), RangeEnd: []byte("ek.")})
		if err != nil {
			t.Fatalf("live range: %v", err)
		}
		s2, err := mvcc.Open(be)
		if err != nil {
			t.Fatalf("reopen after compact %d: %v", target, err)
		}
		rec, recRev, err := s2.Range(&pb.RangeRequest{Key: []byte("ek-"), RangeEnd: []byte("ek.")})
		if err != nil {
			t.Fatalf("recovered range: %v", err)
		}
		if liveRev != recRev || len(live.Kvs) != len(rec.Kvs) {
			t.Fatalf("compact %d mismatch: live(rev=%d,n=%d) vs rec(rev=%d,n=%d)", target, liveRev, len(live.Kvs), recRev, len(rec.Kvs))
		}
		for i := range live.Kvs {
			if !bytes.Equal(live.Kvs[i].Key, rec.Kvs[i].Key) || !bytes.Equal(live.Kvs[i].Value, rec.Kvs[i].Value) {
				t.Fatalf("compact %d kv[%d] mismatch", target, i)
			}
		}
	}
}

func TestMVCCApplyBatchDecoupledSafety(t *testing.T) {
	be := newDelayedBackend(t, 0)
	defer be.Close()
	s, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	if _, _, err := s.Put(&pb.PutRequest{Key: []byte("k-del"), Value: []byte("old")}); err != nil {
		t.Fatalf("seed del: %v", err)
	}
	if _, _, err := s.Put(&pb.PutRequest{Key: []byte("k-keep"), Value: []byte("v1")}); err != nil {
		t.Fatalf("seed keep: %v", err)
	}
	revBefore := s.Rev()

	var hookCalls atomic.Int64
	var lastHookRev atomic.Int64
	var hookOrderErr atomic.Bool
	s.SetCommitHook(func(rev int64, events []mvcc.Event) {
		hookCalls.Add(1)
		prev := lastHookRev.Swap(rev)
		if rev <= prev {
			hookOrderErr.Store(true)
		}
	})

	ops := []mvcc.BatchOp{
		{Put: &pb.PutRequest{Key: []byte("k-new"), Value: []byte("fresh")}},
		{Txn: &pb.TxnRequest{
			Compare: []*pb.Compare{{Key: []byte("k-keep"), Target: pb.Compare_MOD, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_ModRevision{ModRevision: 999999}}},
			Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("k-nope"), Value: []byte("no")}}}},
		}},
		{Delete: &pb.DeleteRangeRequest{Key: []byte("k-del")}},
	}
	extra := storage.WriteOp{Type: storage.OpPut, Key: []byte("r/applied"), Value: []byte("42")}

	// (b) Injected Batch error must roll back tree, rev, and results completely.
	be.failNext.Store(true)
	if _, err := s.ApplyBatch(ops, extra); err == nil {
		t.Fatalf("expected injected Batch error on ApplyBatch")
	}
	if s.Rev() != revBefore {
		t.Fatalf("rev leaked after failed ApplyBatch: got %d want %d", s.Rev(), revBefore)
	}
	if resp, _, _ := s.Range(&pb.RangeRequest{Key: []byte("k-new")}); len(resp.Kvs) != 0 {
		t.Fatalf("k-new leaked after failed ApplyBatch")
	}
	if resp, _, _ := s.Range(&pb.RangeRequest{Key: []byte("k-del")}); len(resp.Kvs) != 1 {
		t.Fatalf("k-del not rolled back after failed ApplyBatch")
	}
	if hookCalls.Load() != 0 {
		t.Fatalf("commit hook fired %d times on failed ApplyBatch", hookCalls.Load())
	}

	// (a) Concurrent Range must never observe uncommitted ops while Batch is in-flight.
	be.batchHit = make(chan struct{}, 1)
	be.unblockCh = make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, aerr := s.ApplyBatch(ops, extra)
		done <- aerr
	}()
	<-be.batchHit

	rNew, _, err := s.Range(&pb.RangeRequest{Key: []byte("k-new")})
	if err != nil || len(rNew.Kvs) != 0 {
		close(be.unblockCh)
		t.Fatalf("reader observed uncommitted k-new mid-ApplyBatch: err=%v kvs=%v", err, rNew.Kvs)
	}
	rDel, _, err := s.Range(&pb.RangeRequest{Key: []byte("k-del")})
	if err != nil || len(rDel.Kvs) != 1 {
		close(be.unblockCh)
		t.Fatalf("reader observed uncommitted delete of k-del mid-ApplyBatch: err=%v kvs=%v", err, rDel.Kvs)
	}
	close(be.unblockCh)
	if err := <-done; err != nil {
		t.Fatalf("ApplyBatch commit: %v", err)
	}

	// (c) Commit hook fired exactly once per event-producing op (Put + Delete = 2), strictly ordered.
	if hookCalls.Load() != 2 || hookOrderErr.Load() {
		t.Fatalf("commit hooks: calls=%d (want 2), orderErr=%v", hookCalls.Load(), hookOrderErr.Load())
	}
	if v, ok, err := be.Get([]byte("r/applied")); err != nil || !ok || string(v) != "42" {
		t.Fatalf("extraOp r/applied not persisted: ok=%v v=%q err=%v", ok, v, err)
	}

	// (d) Live state equals fresh mvcc.Open recovery.
	live, liveRev, err := s.Range(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0xff}})
	if err != nil {
		t.Fatalf("live range: %v", err)
	}
	s2, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	rec, recRev, err := s2.Range(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0xff}})
	if err != nil {
		t.Fatalf("recovered range: %v", err)
	}
	if liveRev != recRev || len(live.Kvs) != len(rec.Kvs) {
		t.Fatalf("live(rev=%d,n=%d) != recovered(rev=%d,n=%d)", liveRev, len(live.Kvs), recRev, len(rec.Kvs))
	}
}
