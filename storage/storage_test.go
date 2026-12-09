package storage_test

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io/fs"
	"path/filepath"
	"testing"
	"time"

	"github.com/ameukam/x-etcd/storage"
)

func TestTier1SnapshotIsolation(t *testing.T) {
	for _, name := range []string{"pebble", "badger", "rocksdb"} {
		t.Run(name, func(t *testing.T) {
			be, err := storage.Open(storage.Config{Type: name, Dir: t.TempDir()})
			if err != nil {
				t.Fatalf("Open %s: %v", name, err)
			}
			defer be.Close()

			if err := be.Batch([]storage.WriteOp{
				{Type: storage.OpPut, Key: []byte("k1"), Value: []byte("before")},
			}); err != nil {
				t.Fatalf("Batch 1: %v", err)
			}

			snapper, ok := be.(storage.Snapshotter)
			if !ok {
				t.Fatalf("%s does not implement Snapshotter", name)
			}
			sh, err := snapper.NewSnapshot()
			if err != nil {
				t.Fatalf("NewSnapshot: %v", err)
			}
			defer sh.Close()

			// Concurrent writes after NewSnapshot must NOT leak into the snapshot.
			if err := be.Batch([]storage.WriteOp{
				{Type: storage.OpPut, Key: []byte("k1"), Value: []byte("after")},
				{Type: storage.OpPut, Key: []byte("k2"), Value: []byte("new")},
			}); err != nil {
				t.Fatalf("Batch 2: %v", err)
			}

			var buf bytes.Buffer
			if err := sh.Stream(&buf); err != nil {
				t.Fatalf("Stream: %v", err)
			}

			got := map[string]string{}
			raw := buf.Bytes()
			for off := 0; off+8 <= len(raw); {
				klen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
				vlen := int(binary.LittleEndian.Uint32(raw[off+4 : off+8]))
				k := string(raw[off+8 : off+8+klen])
				v := string(raw[off+8+klen : off+8+klen+vlen])
				got[k] = v
				off += 8 + klen + vlen
			}
			if len(got) != 1 || got["k1"] != "before" {
				t.Fatalf("%s snapshot leaked post-snapshot writes: got %v", name, got)
			}
			compactor, ok := be.(storage.Compactor)
			if !ok {
				t.Fatalf("%s does not implement Compactor", name)
			}
			if err := compactor.CompactDisk(); err != nil {
				t.Fatalf("%s CompactDisk failed: %v", name, err)
			}
		})
	}
}

func sstBytes(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && filepath.Ext(d.Name()) == ".sst" {
			if info, ierr := d.Info(); ierr == nil {
				total += info.Size()
			}
		}
		return nil
	})
	return total
}

func TestTier1CompactDiskReclaim(t *testing.T) {
	for _, name := range []string{"pebble", "badger", "rocksdb"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			be, err := storage.Open(storage.Config{Type: name, Dir: dir})
			if err != nil {
				t.Fatalf("Open %s: %v", name, err)
			}
			putOps := make([]storage.WriteOp, 2000)
			delOps := make([]storage.WriteOp, 2000)
			for i := range 2000 {
				k := []byte(fmt.Sprintf("reclaim/%05d", i))
				val := make([]byte, 256)
				_, _ = rand.Read(val)
				putOps[i] = storage.WriteOp{Type: storage.OpPut, Key: k, Value: val}
				delOps[i] = storage.WriteOp{Type: storage.OpDelete, Key: k}
			}
			if err := be.Batch(putOps); err != nil {
				t.Fatalf("Batch put: %v", err)
			}
			// Flush puts deterministically to an SST before deleting (RocksDB Close may leave data in WAL).
			if err := be.(storage.Compactor).CompactDisk(); err != nil {
				t.Fatalf("%s CompactDisk puts: %v", name, err)
			}
			_ = be.Close()
			be, err = storage.Open(storage.Config{Type: name, Dir: dir})
			if err != nil {
				t.Fatalf("reopen 1 %s: %v", name, err)
			}
			if err := be.Batch(delOps); err != nil {
				t.Fatalf("Batch del: %v", err)
			}
			_ = be.Close()
			before := sstBytes(t, dir)
			be, err = storage.Open(storage.Config{Type: name, Dir: dir})
			if err != nil {
				t.Fatalf("reopen %s: %v", name, err)
			}
			defer be.Close()
			compactor := be.(storage.Compactor)
			if err := compactor.CompactDisk(); err != nil {
				t.Fatalf("%s CompactDisk: %v", name, err)
			}
			after := sstBytes(t, dir)
			if name != "badger" {
				// Pebble unlinks obsolete SST files asynchronously after Compact returns.
				for deadline := time.Now().Add(2 * time.Second); before > 0 && after >= before && time.Now().Before(deadline); {
					time.Sleep(5 * time.Millisecond)
					after = sstBytes(t, dir)
				}
			}
			t.Logf("%s sst bytes: before=%d after=%d", name, before, after)
			// Pebble and RocksDB drop tombstoned SSTs; Badger SST reclamation is not asserted here.
			if name != "badger" && (before == 0 || after >= before) {
				t.Fatalf("%s CompactDisk did not reclaim SST bytes: before=%d after=%d", name, before, after)
			}
			if _, ok, err := be.Get([]byte("reclaim/00000")); err != nil || ok {
				t.Fatalf("%s deleted key still present after CompactDisk: ok=%v err=%v", name, ok, err)
			}
		})
	}
}
