package mvcc_test

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	"github.com/ameukam/x-etcd/mvcc"
)

// refMVCC is a trivially correct map-snapshot reference model for differential testing.
type refMVCC struct {
	rev        int64
	compactRev int64
	live       map[string]string
	modRev     map[string]int64
}

func newRefMVCC() *refMVCC {
	return &refMVCC{
		rev:    1,
		live:   make(map[string]string),
		modRev: make(map[string]int64),
	}
}

func (r *refMVCC) put(k, v string) int64 {
	r.rev++
	r.live[k] = v
	r.modRev[k] = r.rev
	return r.rev
}

func (r *refMVCC) del(k string) (int64, bool) {
	if _, ok := r.live[k]; !ok {
		return r.rev, false
	}
	r.rev++
	delete(r.live, k)
	delete(r.modRev, k)
	return r.rev, true
}
func TestMVCCDifferentialRandomOpsWithBatchFailures(t *testing.T) {
	for seed := range uint64(25) {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			runMVCCDifferentialSeed(t, seed)
		})
	}
}

func runMVCCDifferentialSeed(t *testing.T, seed uint64) {
	t.Helper()
	be := newDelayedBackend(t, 0)
	defer be.Close()
	s, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("seed=%d open: %v", seed, err)
	}
	ref := newRefMVCC()
	rng := rand.New(rand.NewPCG(2026+seed, 1208+seed*31))
	stopReaders := make(chan struct{})
	var rwg sync.WaitGroup
	for range 2 {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				if _, _, err := s.Range(&pb.RangeRequest{Key: []byte("k-"), RangeEnd: []byte("k.")}); err != nil {
					t.Errorf("concurrent latest Range failed: %v", err)
					return
				}
				// Historical read at rev 1 must either succeed or return ErrCompacted.
				if _, _, err := s.Range(&pb.RangeRequest{Key: []byte("k-00"), Revision: 1}); err != nil && !errors.Is(err, rpctypes.ErrCompacted) {
					t.Errorf("concurrent historical Range unexpected err: %v", err)
					return
				}
			}
		}()
	}

	keys := make([]string, 16)
	for i := range keys {
		keys[i] = fmt.Sprintf("k-%02d", i)
	}

	checkEquiv := func(step int, opName string) {
		t.Helper()
		if s.Rev() != ref.rev {
			t.Fatalf("step %d (%s): rev got=%d want=%d", step, opName, s.Rev(), ref.rev)
		}
		if s.CompactRev() != ref.compactRev {
			t.Fatalf("step %d (%s): compactRev got=%d want=%d", step, opName, s.CompactRev(), ref.compactRev)
		}
		resp, _, err := s.Range(&pb.RangeRequest{Key: []byte("k-"), RangeEnd: []byte("k.")})
		if err != nil {
			t.Fatalf("step %d (%s): Range err=%v", step, opName, err)
		}
		got := make(map[string]string, len(resp.Kvs))
		for _, kv := range resp.Kvs {
			got[string(kv.Key)] = string(kv.Value)
		}
		if !maps.Equal(got, ref.live) {
			t.Fatalf("step %d (%s): live map mismatch\ngot:  %v\nwant: %v", step, opName, got, ref.live)
		}
	}

	for step := range 200 {
		injectFail := rng.IntN(7) == 0 // ~14% injected backend Batch failure rate
		k := keys[rng.IntN(len(keys))]
		v := fmt.Sprintf("v-%d-%d", step, rng.IntN(1000))
		op := rng.IntN(5)

		switch op {
		case 0: // Put
			if injectFail {
				be.failNext.Store(true)
			}
			_, _, err := s.Put(&pb.PutRequest{Key: []byte(k), Value: []byte(v)})
			if injectFail {
				if err == nil {
					t.Fatalf("step %d: expected injected Put error", step)
				}
			} else {
				if err != nil {
					t.Fatalf("step %d: Put err=%v", step, err)
				}
				ref.put(k, v)
			}
			checkEquiv(step, "Put")

		case 1: // DeleteRange
			_, exists := ref.live[k]
			if injectFail && exists {
				be.failNext.Store(true)
			}
			_, _, err := s.DeleteRange(&pb.DeleteRangeRequest{Key: []byte(k)})
			if injectFail && exists {
				if err == nil {
					t.Fatalf("step %d: expected injected DeleteRange error", step)
				}
			} else {
				if err != nil {
					t.Fatalf("step %d: DeleteRange err=%v", step, err)
				}
				ref.del(k)
			}
			checkEquiv(step, "DeleteRange")

		case 2: // Txn CAS (match current modRev or deliberately mismatch)
			wantMod := ref.modRev[k]
			if rng.IntN(2) == 0 {
				wantMod = 999999 // deliberate CAS mismatch (read-only Txn, no backend Batch)
			}
			willMutate := wantMod == ref.modRev[k]
			if injectFail && willMutate {
				be.failNext.Store(true)
			}
			resp, _, err := s.Txn(&pb.TxnRequest{
				Compare: []*pb.Compare{{Key: []byte(k), Target: pb.Compare_MOD, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_ModRevision{ModRevision: wantMod}}},
				Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(k), Value: []byte(v)}}}},
			})
			if injectFail && willMutate {
				if err == nil {
					t.Fatalf("step %d: expected injected Txn error", step)
				}
			} else {
				if err != nil {
					t.Fatalf("step %d: Txn err=%v", step, err)
				}
				if resp.Succeeded != willMutate {
					t.Fatalf("step %d: Txn succeeded=%v want=%v", step, resp.Succeeded, willMutate)
				}
				if willMutate {
					ref.put(k, v)
				}
			}
			checkEquiv(step, "Txn")

		case 3: // ApplyBatch (Put k + Delete k2)
			k2 := keys[rng.IntN(len(keys))]
			if injectFail {
				be.failNext.Store(true)
			}
			_, err := s.ApplyBatch([]mvcc.BatchOp{
				{Put: &pb.PutRequest{Key: []byte(k), Value: []byte(v)}},
				{Delete: &pb.DeleteRangeRequest{Key: []byte(k2)}},
			})
			if injectFail {
				if err == nil {
					t.Fatalf("step %d: expected injected ApplyBatch error", step)
				}
			} else {
				if err != nil {
					t.Fatalf("step %d: ApplyBatch err=%v", step, err)
				}
				ref.put(k, v)
				ref.del(k2)
			}
			checkEquiv(step, "ApplyBatch")

		case 4: // Compact
			if ref.rev > ref.compactRev+1 {
				target := ref.compactRev + 1 + rng.Int64N(ref.rev-ref.compactRev)
				if injectFail {
					be.failNext.Store(true)
				}
				_, err := s.Compact(target)
				if injectFail {
					if err == nil {
						t.Fatalf("step %d: expected injected Compact error", step)
					}
				} else {
					if err != nil {
						t.Fatalf("step %d: Compact(%d) err=%v", step, target, err)
					}
					ref.compactRev = target
				}
				checkEquiv(step, "Compact")
			}
		}
		if step%50 == 0 {
			time.Sleep(time.Millisecond)
		}
	}

	close(stopReaders)
	rwg.Wait()

	// Final recovery parity: reopen fresh mvcc.Store from backend and compare against ref.
	s2, err := mvcc.Open(be)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if s2.Rev() != ref.rev || s2.CompactRev() != ref.compactRev {
		t.Fatalf("reopen rev/compactRev=(%d,%d) want=(%d,%d)", s2.Rev(), s2.CompactRev(), ref.rev, ref.compactRev)
	}
	resp2, _, err := s2.Range(&pb.RangeRequest{Key: []byte("k-"), RangeEnd: []byte("k.")})
	if err != nil {
		t.Fatalf("reopen Range: %v", err)
	}
	got2 := make(map[string]string, len(resp2.Kvs))
	for _, kv := range resp2.Kvs {
		got2[string(kv.Key)] = string(kv.Value)
	}
	if !maps.Equal(got2, ref.live) {
		t.Fatalf("reopen live map mismatch\ngot:  %v\nwant: %v", got2, ref.live)
	}
}
