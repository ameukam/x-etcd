package mvcc

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/storage"
)

func TestP1AdaptiveSnappyCompressionAndKEP6264Skip(t *testing.T) {
	be, err := storage.Open(storage.Config{Type: "pebble", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer be.Close()

	st, err := Open(be)
	if err != nil {
		t.Fatalf("mvcc.Open: %v", err)
	}

	compressible := []byte(strings.Repeat(`{"kind":"Pod","metadata":{"name":"web","namespace":"default"}}`, 300))
	k8sEncrypted := append([]byte("k8s:enc:aescbc:v1:key1:"), bytes.Repeat([]byte("A"), 4096)...)
	kep6264Frame := append([]byte{0x00, 0x01}, bytes.Repeat([]byte("B"), 4096)...)
	smallVal := []byte("small-value")
	randomVal := make([]byte, 8192)
	_, _ = rand.Read(randomVal)

	cases := []struct {
		key            string
		val            []byte
		wantCompressed bool
	}{
		{"/pods/compressible", compressible, true},
		{"/secrets/encrypted", k8sEncrypted, false},
		{"/pods/precompressed", kep6264Frame, false},
		{"/small/k", smallVal, false},
		{"/random/incompressible", randomVal, false},
	}

	for _, tc := range cases {
		_, rev, err := st.Put(&pb.PutRequest{Key: []byte(tc.key), Value: tc.val})
		if err != nil {
			t.Fatalf("Put %s: %v", tc.key, err)
		}
		raw, ok, err := be.Get(encodeRevKey(Revision{Main: rev, Sub: 0}))
		if err != nil || !ok {
			t.Fatalf("raw backend Get %s: ok=%v err=%v", tc.key, ok, err)
		}
		flags := raw[0]
		if (flags & recordFlagCRC32C) == 0 {
			t.Fatalf("%s missing recordFlagCRC32C", tc.key)
		}
		gotCompressed := (flags & recordFlagCompressed) != 0
		if gotCompressed != tc.wantCompressed {
			t.Fatalf("%s compressed=%v want %v (raw=%d orig=%d)", tc.key, gotCompressed, tc.wantCompressed, len(raw), len(tc.val))
		}
		if tc.wantCompressed && len(raw) >= len(tc.val)/3 {
			t.Fatalf("%s expected >3x compression, got raw=%d orig=%d", tc.key, len(raw), len(tc.val))
		}
		// Verify decoded value matches original byte-for-byte via backend decode AND Range.
		kv, tomb, err := decodeRecord(raw)
		if err != nil || tomb || !bytes.Equal(kv.Value, tc.val) {
			t.Fatalf("%s decodeRecord mismatch: tomb=%v err=%v", tc.key, tomb, err)
		}
		resp, _, err := st.Range(&pb.RangeRequest{Key: []byte(tc.key)})
		if err != nil || len(resp.Kvs) != 1 || !bytes.Equal(resp.Kvs[0].Value, tc.val) {
			t.Fatalf("%s Range mismatch: err=%v", tc.key, err)
		}
	}
}

func TestP1RecordCRC32CAndBitflipDetection(t *testing.T) {
	dir := t.TempDir()
	be, err := storage.Open(storage.Config{Type: "pebble", Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer be.Close()

	st, err := Open(be)
	if err != nil {
		t.Fatalf("mvcc.Open: %v", err)
	}

	_, r1, err := st.Put(&pb.PutRequest{Key: []byte("/k1"), Value: []byte("good-v1")})
	if err != nil {
		t.Fatalf("Put v1: %v", err)
	}
	if _, _, err := st.Put(&pb.PutRequest{Key: []byte("/k1"), Value: []byte("good-v2")}); err != nil {
		t.Fatalf("Put v2: %v", err)
	}
	if err := st.VerifyAll(); err != nil {
		t.Fatalf("VerifyAll clean store failed: %v", err)
	}

	// Legacy record (no flagCRC32C) must still decode cleanly.
	legacy := make([]byte, 37+3+3)
	legacy[0] = 0
	binary.LittleEndian.PutUint32(legacy[33:37], 3)
	copy(legacy[37:40], "/ok")
	copy(legacy[40:43], "val")
	if kv, tomb, err := decodeRecord(legacy); err != nil || tomb || string(kv.Value) != "val" {
		t.Fatalf("legacy record decode failed: kv=%+v tomb=%v err=%v", kv, tomb, err)
	}

	// Flip 1 bit in persisted r1 record and verify detection across VerifyAll, historical Range, and Open().
	rk := encodeRevKey(Revision{Main: r1, Sub: 0})
	raw, ok, err := be.Get(rk)
	if err != nil || !ok {
		t.Fatalf("backend Get r1: ok=%v err=%v", ok, err)
	}
	corrupted := append([]byte(nil), raw...)
	corrupted[len(corrupted)-5] ^= 0x01 // flip 1 bit in value payload
	if err := be.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: rk, Value: corrupted}}); err != nil {
		t.Fatalf("inject bitflip: %v", err)
	}

	if err := st.VerifyAll(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("VerifyAll expected ErrCorrupt, got %v", err)
	}
	if _, _, err := st.Range(&pb.RangeRequest{Key: []byte("/k1"), Revision: r1}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("historical Range on bitflipped rev expected ErrCorrupt, got %v", err)
	}
	if _, err := Open(be); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("reopen Open() on bitflipped store expected ErrCorrupt, got %v", err)
	}
}

type countingFailBackend struct {
	storage.Backend
	batchCalls atomic.Int64
	failNext   atomic.Bool
}

func (c *countingFailBackend) Batch(ops []storage.WriteOp) error {
	c.batchCalls.Add(1)
	if c.failNext.Load() {
		return errors.New("injected batch failure")
	}
	return c.Backend.Batch(ops)
}

func TestP1DeleteKeysDistinctRevsAtomicRollback(t *testing.T) {
	inner, err := storage.Open(storage.Config{Type: "pebble", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer inner.Close()

	be := &countingFailBackend{Backend: inner}
	st, err := Open(be)
	if err != nil {
		t.Fatalf("mvcc.Open: %v", err)
	}

	var eventRevs []int64
	st.SetCommitHook(func(rev int64, evs []Event) {
		eventRevs = append(eventRevs, rev)
	})

	var keys [][]byte
	for i := range 5 {
		k := []byte(fmt.Sprintf("/ev/%d", i))
		keys = append(keys, k)
		if _, _, err := st.Put(&pb.PutRequest{Key: k, Value: []byte("v")}); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	revBefore := st.Rev()
	eventRevs = nil

	// 1. Failing Batch rolls back completely with unchanged rev and all 5 keys live.
	be.failNext.Store(true)
	if _, err := st.DeleteKeysDistinctRevs(keys); err == nil {
		t.Fatalf("expected error on injected failure")
	}
	be.failNext.Store(false)
	if st.Rev() != revBefore {
		t.Fatalf("rev mutated on rollback: got %d want %d", st.Rev(), revBefore)
	}
	if resp, _, err := st.Range(&pb.RangeRequest{Key: []byte("/ev/"), RangeEnd: []byte("/ev0")}); err != nil || len(resp.Kvs) != 5 {
		t.Fatalf("keys lost after rollback: len=%d err=%v", len(resp.Kvs), err)
	}

	// 2. Successful DeleteKeysDistinctRevs uses ONE backend.Batch call and emits 5 distinct monotonic revs.
	callsBefore := be.batchCalls.Load()
	finalRev, err := st.DeleteKeysDistinctRevs(keys)
	if err != nil {
		t.Fatalf("DeleteKeysDistinctRevs: %v", err)
	}
	if calls := be.batchCalls.Load() - callsBefore; calls != 1 {
		t.Fatalf("expected 1 single backend.Batch fsync, got %d", calls)
	}
	if finalRev != revBefore+5 {
		t.Fatalf("finalRev=%d want %d", finalRev, revBefore+5)
	}
	if len(eventRevs) != 5 {
		t.Fatalf("expected 5 distinct commit hook revisions, got %v", eventRevs)
	}
	for i := 1; i < len(eventRevs); i++ {
		if eventRevs[i] != eventRevs[i-1]+1 {
			t.Fatalf("non-monotonic distinct revisions: %v", eventRevs)
		}
	}
}

func BenchmarkMVCCDecodeRecord256B_WithCRC(b *testing.B) {
	kv := &pb.PutRequest{Key: []byte("/registry/minions/node-00001"), Value: []byte(strings.Repeat("k8s-node-status-ready-conditions-", 8))}
	wb := writeBatch{arena: make([]byte, 0, 512)}
	rec := wb.appendRecord(&mvccpb.KeyValue{Key: kv.Key, Value: kv.Value, CreateRevision: 2, ModRevision: 2, Version: 1}, false)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, _, err := decodeRecord(rec); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMVCCDecodeRecord256B_LegacyNoCRC(b *testing.B) {
	kv := &pb.PutRequest{Key: []byte("/registry/minions/node-00001"), Value: []byte(strings.Repeat("k8s-node-status-ready-conditions-", 8))}
	wb := writeBatch{arena: make([]byte, 0, 512)}
	rec := wb.appendRecord(&mvccpb.KeyValue{Key: kv.Key, Value: kv.Value, CreateRevision: 2, ModRevision: 2, Version: 1}, false)
	legacy := append([]byte(nil), rec[:len(rec)-4]...)
	legacy[0] &^= recordFlagCRC32C
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, _, err := decodeRecord(legacy); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMVCCDecodeRecord20KBPod_SnappyCRC(b *testing.B) {
	val := []byte(strings.Repeat(`{"kind":"Pod","metadata":{"name":"web","namespace":"default"}}`, 330))
	wb := writeBatch{arena: make([]byte, 0, 32768)}
	rec := wb.appendRecord(&mvccpb.KeyValue{Key: []byte("/registry/pods/default/pod-0001"), Value: val, CreateRevision: 2, ModRevision: 2, Version: 1}, false)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, _, err := decodeRecord(rec); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMVCCDecodeRecord20KBPod_RawNoCRC(b *testing.B) {
	val := []byte(strings.Repeat(`{"kind":"Pod","metadata":{"name":"web","namespace":"default"}}`, 330))
	st := &Store{}
	st.SetCompressionEnabled(false)
	wb := writeBatch{s: st, arena: make([]byte, 0, 32768)}
	rec := wb.appendRecord(&mvccpb.KeyValue{Key: []byte("/registry/pods/default/pod-0001"), Value: val, CreateRevision: 2, ModRevision: 2, Version: 1}, false)
	legacy := append([]byte(nil), rec[:len(rec)-4]...)
	legacy[0] &^= recordFlagCRC32C
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, _, err := decodeRecord(legacy); err != nil {
			b.Fatal(err)
		}
	}
}
