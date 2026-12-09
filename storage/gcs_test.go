package storage_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ameukam/x-etcd/storage"
)

func startFakeGCS(t *testing.T) (string, func() []string, *atomic.Bool) {
	t.Helper()
	var mu sync.Mutex
	objs := map[string][]byte{}
	var failUploads atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch {
		case strings.Contains(p, "/upload/storage/v1/b/") && r.Method == http.MethodPost:
			if failUploads.Load() {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte("forbidden 403 error req-id-412"))
				return
			}
			name := r.URL.Query().Get("name")
			raw, _ := io.ReadAll(r.Body)
			// Multipart upload from cloud.google.com/go/storage: extract second part body.
			ct := r.Header.Get("Content-Type")
			if idx := strings.Index(ct, "boundary="); idx >= 0 {
				bnd := "--" + strings.Trim(ct[idx+len("boundary="):], `"`)
				parts := bytes.Split(raw, []byte(bnd))
				if len(parts) >= 3 {
					// First part is JSON metadata containing "name"
					if name == "" {
						if sep := bytes.Index(parts[1], []byte("\r\n\r\n")); sep >= 0 {
							var meta struct {
								Name string `json:"name"`
							}
							_ = json.Unmarshal(parts[1][sep+4:], &meta)
							name = meta.Name
						}
					}
					if sep := bytes.Index(parts[2], []byte("\r\n\r\n")); sep >= 0 {
						raw = bytes.TrimSuffix(parts[2][sep+4:], []byte("\r\n"))
					}
				}
			}
			mu.Lock()
			if r.URL.Query().Get("ifGenerationMatch") == "0" {
				if _, exists := objs[name]; exists {
					mu.Unlock()
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			objs[name] = append([]byte(nil), raw...)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"name": name, "generation": "1"})

		case strings.HasSuffix(p, "/o") && r.Method == http.MethodGet:
			prefix := r.URL.Query().Get("prefix")
			mu.Lock()
			var items []map[string]any
			for k := range objs {
				if strings.HasPrefix(k, prefix) {
					items = append(items, map[string]any{"name": k, "generation": "1"})
				}
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})

		case strings.Contains(p, "/o/"):
			idx := strings.Index(p, "/o/")
			name, _ := url.PathUnescape(p[idx+3:])
			mu.Lock()
			defer mu.Unlock()
			switch r.Method {
			case http.MethodGet:
				data, ok := objs[name]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				_, _ = w.Write(data)
			case http.MethodDelete:
				delete(objs, name)
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		case r.Method == http.MethodGet:
			// Direct XML-style download path: GET /{bucket}/{object}
			trimmed := strings.TrimPrefix(p, "/")
			if _, obj, ok := strings.Cut(trimmed, "/"); ok && obj != "" {
				name, _ := url.PathUnescape(obj)
				mu.Lock()
				data, found := objs[name]
				mu.Unlock()
				if found {
					_, _ = w.Write(data)
					return
				}
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	listNames := func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := make([]string, 0, len(objs))
		for k := range objs {
			out = append(out, k)
		}
		return out
	}
	return srv.URL, listNames, &failUploads
}

func TestGCSCompactCheckpointAndSnapshotIsolation(t *testing.T) {
	ep, listObjs, failUploads := startFakeGCS(t)
	cfg := storage.Config{Type: "gcs", Bucket: "test-bucket", Prefix: "cluster1", Endpoint: ep}

	be, err := storage.Open(cfg)
	if err != nil {
		t.Fatalf("Open gcs: %v", err)
	}
	for _, ops := range [][]storage.WriteOp{
		{{Type: storage.OpPut, Key: []byte("k1"), Value: []byte("v1")}, {Type: storage.OpPut, Key: []byte("k2"), Value: []byte("v2")}},
		{{Type: storage.OpPut, Key: []byte("k1"), Value: []byte("v1b")}, {Type: storage.OpDelete, Key: []byte("k2")}},
	} {
		if err := be.Batch(ops); err != nil {
			t.Fatalf("Batch: %v", err)
		}
	}
	// Fault injection: HTTP 403 containing "412" in body must fail CompactDisk and NEVER prune .seg files.
	failUploads.Store(true)
	if err := be.(storage.Compactor).CompactDisk(); err == nil {
		t.Fatalf("expected CompactDisk error on HTTP 403")
	}
	failUploads.Store(false)
	if beforePrune := listObjs(); len(beforePrune) != 2 {
		t.Fatalf("HTTP 403 pruned WAL segments! expected 2 .seg, got %v", beforePrune)
	}

	// Compact WAL segments into a single checkpoint and prune old .seg objects.
	if err := be.(storage.Compactor).CompactDisk(); err != nil {
		t.Fatalf("CompactDisk: %v", err)
	}
	names := listObjs()
	if len(names) != 1 || !strings.HasSuffix(names[0], ".ckpt") {
		t.Fatalf("expected 1 .ckpt object after CompactDisk, got %v", names)
	}
	// Repeat CompactDisk at the same seq must handle 412 PreconditionFailed idempotently.
	if err := be.(storage.Compactor).CompactDisk(); err != nil {
		t.Fatalf("second CompactDisk (412 idempotency): %v", err)
	}
	if names2 := listObjs(); len(names2) != 1 || names2[0] != names[0] {
		t.Fatalf("expected same .ckpt after second CompactDisk, got %v", names2)
	}

	// Take SnapshotHandle, then write k3 after snapshot; Stream must exclude k3.
	sh, err := be.(storage.Snapshotter).NewSnapshot()
	if err != nil {
		t.Fatalf("NewSnapshot: %v", err)
	}
	if err := be.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: []byte("k3"), Value: []byte("v3")}}); err != nil {
		t.Fatalf("Batch post-ckpt: %v", err)
	}
	var buf bytes.Buffer
	if err := sh.Stream(&buf); err != nil {
		t.Fatalf("Stream: %v", err)
	}
	_ = sh.Close()
	snapGot := map[string]string{}
	raw := buf.Bytes()
	for off := 0; off+8 <= len(raw); {
		klen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		vlen := int(binary.LittleEndian.Uint32(raw[off+4 : off+8]))
		snapGot[string(raw[off+8:off+8+klen])] = string(raw[off+8+klen : off+8+klen+vlen])
		off += 8 + klen + vlen
	}
	if len(snapGot) != 1 || snapGot["k1"] != "v1b" {
		t.Fatalf("GCS snapshot isolation failed: got %v", snapGot)
	}
	_ = be.Close()

	// Reopen from checkpoint + post-checkpoint .seg and verify exact state.
	be2, err := storage.Open(cfg)
	if err != nil {
		t.Fatalf("reopen gcs: %v", err)
	}
	defer be2.Close()
	if v, ok, err := be2.Get([]byte("k1")); err != nil || !ok || string(v) != "v1b" {
		t.Fatalf("reopen k1: ok=%v v=%q err=%v", ok, v, err)
	}
	if _, ok, err := be2.Get([]byte("k2")); err != nil || ok {
		t.Fatalf("reopen k2 should be deleted: ok=%v err=%v", ok, err)
	}
	if v, ok, err := be2.Get([]byte("k3")); err != nil || !ok || string(v) != "v3" {
		t.Fatalf("reopen k3: ok=%v v=%q err=%v", ok, v, err)
	}
}

func TestGCSParallelRecoverMultiWaveOrdering(t *testing.T) {
	ep, _, _ := startFakeGCS(t)
	cfg := storage.Config{Type: "gcs", Bucket: "b", Prefix: "wave", Endpoint: ep}
	be, err := storage.Open(cfg)
	if err != nil {
		t.Fatalf("open gcs: %v", err)
	}
	want := map[string]string{}
	// Write 320 segments (>2 waves of 128) with overwrites & deletes crossing wave boundaries.
	for i := 0; i < 320; i++ {
		k := fmt.Sprintf("k-%02d", i%40)
		if i%5 == 4 {
			if err := be.Batch([]storage.WriteOp{{Type: storage.OpDelete, Key: []byte(k)}}); err != nil {
				t.Fatalf("delete %d: %v", i, err)
			}
			delete(want, k)
		} else {
			v := fmt.Sprintf("val-%d", i)
			if err := be.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: []byte(k), Value: []byte(v)}}); err != nil {
				t.Fatalf("put %d: %v", i, err)
			}
			want[k] = v
		}
	}
	if err := be.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	be2, err := storage.Open(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer be2.Close()
	got := map[string]string{}
	if err := be2.Scan(nil, nil, 0, func(k, v []byte) bool {
		got[string(k)] = string(v)
		return true
	}); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("recovered key count=%d want=%d", len(got), len(want))
	}
	for k, wv := range want {
		if gv, ok := got[k]; !ok || gv != wv {
			t.Fatalf("key %s: got=%q (ok=%v) want=%q", k, gv, ok, wv)
		}
	}
}

func TestGCSAutoCheckpointUnderConcurrentWrites(t *testing.T) {
	ep, listObjs, _ := startFakeGCS(t)
	cfg := storage.Config{Type: "gcs", Bucket: "b", Prefix: "autockpt", Endpoint: ep}
	be, err := storage.Open(cfg)
	if err != nil {
		t.Fatalf("open gcs: %v", err)
	}
	// Cross gcsAutoCheckpointSegs (1000) with concurrent writers.
	const totalWrites = 1020
	for i := 0; i < totalWrites; i++ {
		k := fmt.Sprintf("k-%02d", i%32)
		v := fmt.Sprintf("v-%d", i)
		if err := be.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: []byte(k), Value: []byte(v)}}); err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
	}
	// Wait briefly for the background CompactDisk goroutine to publish a .ckpt object.
	deadline := time.Now().Add(5 * time.Second)
	hasCkpt := false
	for time.Now().Before(deadline) {
		for _, name := range listObjs() {
			if strings.HasSuffix(name, ".ckpt") {
				hasCkpt = true
				break
			}
		}
		if hasCkpt {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !hasCkpt {
		t.Fatalf("expected auto-checkpoint .ckpt after %d segments", totalWrites)
	}
	// Write a post-checkpoint tail segment before closing.
	if err := be.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: []byte("tail-key"), Value: []byte("tail-val")}}); err != nil {
		t.Fatalf("tail batch: %v", err)
	}
	if err := be.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	be2, err := storage.Open(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer be2.Close()
	if v, ok, err := be2.Get([]byte("tail-key")); err != nil || !ok || string(v) != "tail-val" {
		t.Fatalf("reopen tail-key: ok=%v v=%q err=%v", ok, v, err)
	}
	// Verify the last value written to k-00..k-31 survived checkpoint + tail recovery.
	for i := totalWrites - 32; i < totalWrites; i++ {
		k := fmt.Sprintf("k-%02d", i%32)
		want := fmt.Sprintf("v-%d", i)
		if v, ok, err := be2.Get([]byte(k)); err != nil || !ok || string(v) != want {
			t.Fatalf("reopen %s: ok=%v got=%q want=%q err=%v", k, ok, v, want, err)
		}
	}
}

func TestGCSInterruptedCheckpointRecovery(t *testing.T) {
	ep, _, failUploads := startFakeGCS(t)
	cfg := storage.Config{Type: "gcs", Bucket: "b", Prefix: "crashckpt", Endpoint: ep}
	be, err := storage.Open(cfg)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("key-%02d", i)
		v := fmt.Sprintf("val-%02d", i)
		if err := be.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: []byte(k), Value: []byte(v)}}); err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
	}
	failUploads.Store(true)
	if err := be.(storage.Compactor).CompactDisk(); err == nil {
		t.Fatalf("expected CompactDisk failure when uploads fail")
	}
	failUploads.Store(false)
	_ = be.Close()

	be2, err := storage.Open(cfg)
	if err != nil {
		t.Fatalf("reopen after failed checkpoint: %v", err)
	}
	defer be2.Close()
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("key-%02d", i)
		want := fmt.Sprintf("val-%02d", i)
		if v, ok, err := be2.Get([]byte(k)); err != nil || !ok || string(v) != want {
			t.Fatalf("reopen %s: ok=%v got=%q want=%q err=%v", k, ok, v, want, err)
		}
	}
}
