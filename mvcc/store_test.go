package mvcc_test

import (
	"errors"
	"fmt"
	"testing"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"

	"github.com/ameukam/x-etcd/mvcc"
	"github.com/ameukam/x-etcd/storage"
)

func TestApplyBatchInsertThenCompare(t *testing.T) {
	for _, match := range []bool{false, true} {
		t.Run(fmt.Sprintf("match=%t", match), func(t *testing.T) {
			be := storage.NewMemory()
			defer be.Close()
			s, err := mvcc.Open(be)
			if err != nil {
				t.Fatal(err)
			}
			key := []byte("/register")
			first := s.Rev() + 1
			compare, wantRev, wantValue := first-1, first, "first"
			if match {
				compare, wantRev, wantValue = first, first+1, "second"
			}
			txn := &pb.TxnRequest{
				Compare: []*pb.Compare{{Key: key, Target: pb.Compare_MOD, Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{ModRevision: compare}}},
				Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{
					RequestPut: &pb.PutRequest{Key: key, Value: []byte("second")},
				}}},
			}
			results, err := s.ApplyBatch([]mvcc.BatchOp{
				{Put: &pb.PutRequest{Key: key, Value: []byte("first")}},
				{Txn: txn},
			})
			if err != nil || results[0].Err != nil || results[1].Err != nil {
				t.Fatalf("batch: %+v, %v", results, err)
			}
			if results[1].Resp.(*pb.TxnResponse).Succeeded != match || results[1].Rev != wantRev {
				t.Errorf("compare after insert: %+v, want matched=%t revision=%d", results[1], match, wantRev)
			}
			reopened, err := mvcc.Open(be)
			if err != nil {
				t.Fatal(err)
			}
			for name, store := range map[string]*mvcc.Store{"live": s, "reopened": reopened} {
				got, rev, err := store.Range(&pb.RangeRequest{Key: key})
				if err != nil || rev != wantRev || len(got.Kvs) != 1 || string(got.Kvs[0].Value) != wantValue ||
					got.Kvs[0].CreateRevision != first || got.Kvs[0].ModRevision != wantRev {
					t.Errorf("%s read: %+v revision=%d err=%v, want %q at %d", name, got, rev, err, wantValue, wantRev)
				}
			}
		})
	}
}

func TestMVCCInlinePromotionCompactionAndHashKV(t *testing.T) {
	be := storage.NewMemory()
	st, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("mvcc.Open: %v", err)
	}

	// Single-revision inline fast path
	_, r1, err := st.Put(&pb.PutRequest{Key: []byte("/a"), Value: []byte("v1")})
	if err != nil {
		t.Fatalf("Put v1: %v", err)
	}
	g, _, err := st.Range(&pb.RangeRequest{Key: []byte("/a"), Revision: r1})
	if err != nil || len(g.Kvs) != 1 || string(g.Kvs[0].Value) != "v1" {
		t.Fatalf("inline Range at r1 failed: err=%v kvs=%+v", err, g)
	}

	// Promote inline keyIndex to multi-revision generations
	_, r2, err := st.Put(&pb.PutRequest{Key: []byte("/a"), Value: []byte("v2")})
	if err != nil {
		t.Fatalf("Put v2: %v", err)
	}
	_, r3, err := st.DeleteRange(&pb.DeleteRangeRequest{Key: []byte("/a")})
	if err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	// Re-create in a new generation
	_, r4, err := st.Put(&pb.PutRequest{Key: []byte("/a"), Value: []byte("v3")})
	if err != nil {
		t.Fatalf("Put v3: %v", err)
	}

	// Historical reads across generations and tombstone
	for _, tc := range []struct {
		rev  int64
		want string
		ok   bool
	}{
		{r1, "v1", true},
		{r2, "v2", true},
		{r3, "", false},
		{r4, "v3", true},
	} {
		resp, _, err := st.Range(&pb.RangeRequest{Key: []byte("/a"), Revision: tc.rev})
		if err != nil {
			t.Fatalf("Range rev=%d: %v", tc.rev, err)
		}
		if tc.ok && (len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != tc.want) {
			t.Fatalf("Range rev=%d: got %+v, want %q", tc.rev, resp.Kvs, tc.want)
		}
		if !tc.ok && len(resp.Kvs) != 0 {
			t.Fatalf("Range rev=%d: expected deleted, got %+v", tc.rev, resp.Kvs)
		}
	}

	// Compact at r4: older revisions must return ErrCompacted, r4 remains readable
	if _, err := st.Compact(r4); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if _, _, err := st.Range(&pb.RangeRequest{Key: []byte("/a"), Revision: r2}); !errors.Is(err, rpctypes.ErrCompacted) {
		t.Fatalf("expected ErrCompacted at r2, got %v", err)
	}
	h1, _, _, err := st.HashKV(r4)
	if err != nil || h1 == 0 {
		t.Fatalf("HashKV failed: err=%v hash=%d", err, h1)
	}

	// Reopen from same backend and verify identical HashKV
	st2, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("reopen mvcc: %v", err)
	}
	h2, _, _, err := st2.HashKV(r4)
	if err != nil || h1 != h2 {
		t.Fatalf("HashKV mismatch after reopen: %d vs %d (err=%v)", h1, h2, err)
	}
}

func TestMVCCPinnedLiveSnapshotAcrossWrites(t *testing.T) {
	be := storage.NewMemory()
	st, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("mvcc.Open: %v", err)
	}
	var pinRev int64
	for i := range 1100 {
		_, pinRev, err = st.Put(&pb.PutRequest{
			Key:   []byte(fmt.Sprintf("/nodes/n%04d", i)),
			Value: []byte("v1"),
		})
		if err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	// Page 1 at latest rev populates liveSnapshot at pinRev.
	p1, _, err := st.Range(&pb.RangeRequest{
		Key:      []byte("/nodes/"),
		RangeEnd: []byte("/nodes0"),
		Limit:    500,
	})
	if err != nil || len(p1.Kvs) != 500 || !p1.More {
		t.Fatalf("Page 1 failed: err=%v len=%d more=%v", err, len(p1.Kvs), p1.More)
	}
	// Concurrent heartbeat mutates key in Page 2 while LIST is in flight.
	if _, _, err := st.Put(&pb.PutRequest{Key: []byte("/nodes/n0600"), Value: []byte("v2")}); err != nil {
		t.Fatalf("concurrent Put: %v", err)
	}
	if _, _, err := st.DeleteRange(&pb.DeleteRangeRequest{Key: []byte("/nodes/n0601")}); err != nil {
		t.Fatalf("concurrent DeleteRange: %v", err)
	}
	// Page 2 pinned at pinRev must still see pre-mutation "v1" for both n0600 and deleted n0601.
	nextKey := append(append([]byte(nil), p1.Kvs[len(p1.Kvs)-1].Key...), 0)
	p2, _, err := st.Range(&pb.RangeRequest{
		Key:      nextKey,
		RangeEnd: []byte("/nodes0"),
		Revision: pinRev,
		Limit:    500,
	})
	if err != nil || len(p2.Kvs) != 500 {
		t.Fatalf("Page 2 failed: err=%v len=%d", err, len(p2.Kvs))
	}
	var saw600, saw601 bool
	for _, kv := range p2.Kvs {
		if string(kv.Key) == "/nodes/n0600" {
			saw600 = true
			if string(kv.Value) != "v1" {
				t.Fatalf("pinned Page 2 saw mutated value %q, want v1", kv.Value)
			}
		}
		if string(kv.Key) == "/nodes/n0601" {
			saw601 = true
			if string(kv.Value) != "v1" {
				t.Fatalf("pinned Page 2 saw wrong value for deleted key %q, want v1", kv.Value)
			}
		}
	}
	if !saw600 || !saw601 {
		t.Fatalf("pinned Page 2 missing keys: saw600=%v saw601=%v", saw600, saw601)
	}
	// After Compact(pinRev+1), reading at pinRev must return ErrCompacted, not stale liveSnapshot.
	if _, err := st.Compact(pinRev + 1); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if _, _, err := st.Range(&pb.RangeRequest{
		Key:      nextKey,
		RangeEnd: []byte("/nodes0"),
		Revision: pinRev,
		Limit:    500,
	}); !errors.Is(err, rpctypes.ErrCompacted) {
		t.Fatalf("expected ErrCompacted after Compact(pinRev+1), got %v", err)
	}
}

func TestMVCCReadOnlyTxnRLockFastPath(t *testing.T) {
	be := storage.NewMemory()
	st, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("mvcc.Open: %v", err)
	}
	_, r1, err := st.Put(&pb.PutRequest{Key: []byte("/ro"), Value: []byte("ok")})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	roTxn := &pb.TxnRequest{
		Compare: []*pb.Compare{{
			Key:         []byte("/ro"),
			Result:      pb.Compare_EQUAL,
			Target:      pb.Compare_VALUE,
			TargetUnion: &pb.Compare_Value{Value: []byte("ok")},
		}},
		Success: []*pb.RequestOp{{
			Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("/ro")}},
		}},
		Failure: []*pb.RequestOp{{
			Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("/ro")}},
				}},
			}},
		}},
	}
	if !mvcc.IsReadOnlyTxn(roTxn) {
		t.Fatalf("expected IsReadOnlyTxn=true")
	}
	resp, rev, err := st.Txn(roTxn)
	if err != nil || !resp.Succeeded || rev != r1 || len(resp.Responses) != 1 ||
		string(resp.Responses[0].GetResponseRange().Kvs[0].Value) != "ok" {
		t.Fatalf("read-only Txn failed: err=%v rev=%d resp=%+v", err, rev, resp)
	}
}

type failBatchBackend struct {
	storage.Backend
	failNext bool
}

func (f *failBatchBackend) Batch(ops []storage.WriteOp) error {
	if f.failNext {
		f.failNext = false
		return errors.New("injected disk I/O error")
	}
	return f.Backend.Batch(ops)
}

func TestMVCCApplyBatchAtomicRollback(t *testing.T) {
	fb := &failBatchBackend{Backend: storage.NewMemory()}
	st, err := mvcc.Open(fb)
	if err != nil {
		t.Fatalf("mvcc.Open: %v", err)
	}
	if _, _, err := st.Put(&pb.PutRequest{Key: []byte("/k1"), Value: []byte("initial")}); err != nil {
		t.Fatalf("seed Put: %v", err)
	}
	revBefore := st.Rev()

	fb.failNext = true
	_, err = st.ApplyBatch([]mvcc.BatchOp{
		{Put: &pb.PutRequest{Key: []byte("/k1"), Value: []byte("mutated")}},
		{Put: &pb.PutRequest{Key: []byte("/k2"), Value: []byte("new")}},
	})
	if err == nil || !mvcc.IsBackendError(err) {
		t.Fatalf("expected BackendError from failing ApplyBatch, got %v", err)
	}
	if st.Rev() != revBefore {
		t.Fatalf("rev leaked after failed ApplyBatch: got %d want %d", st.Rev(), revBefore)
	}
	g1, _, _ := st.Range(&pb.RangeRequest{Key: []byte("/k1")})
	if len(g1.Kvs) != 1 || string(g1.Kvs[0].Value) != "initial" {
		t.Fatalf("k1 not rolled back: %+v", g1.Kvs)
	}
	g2, _, _ := st.Range(&pb.RangeRequest{Key: []byte("/k2")})
	if len(g2.Kvs) != 0 {
		t.Fatalf("k2 leaked after rollback: %+v", g2.Kvs)
	}
}
