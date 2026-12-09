//go:build cgo

package storage

/*
#cgo darwin CFLAGS: -I/opt/homebrew/opt/rocksdb/include -I/usr/local/opt/rocksdb/include
#cgo darwin LDFLAGS: -L/opt/homebrew/opt/rocksdb/lib -L/usr/local/opt/rocksdb/lib -lrocksdb
#cgo linux LDFLAGS: -lrocksdb
#include <stdlib.h>
#include <rocksdb/c.h>
*/
import "C"

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"unsafe"
)

func init() {
	Register("rocksdb", openRocksDB)
}

type RocksDBBackend struct {
	mu          sync.RWMutex
	db          *C.rocksdb_t
	opts        *C.rocksdb_options_t
	ropts       *C.rocksdb_readoptions_t
	wopts       *C.rocksdb_writeoptions_t
	woptsNoSync *C.rocksdb_writeoptions_t
	closed      bool
}

func openRocksDB(cfg Config) (Backend, error) {
	if cfg.Dir == "" {
		return nil, errors.New("rocksdb: Dir is required")
	}
	opts := C.rocksdb_options_create()
	C.rocksdb_options_set_create_if_missing(opts, 1)
	C.rocksdb_options_increase_parallelism(opts, 4)
	C.rocksdb_options_optimize_level_style_compaction(opts, 64<<20)

	cdir := C.CString(cfg.Dir)
	defer C.free(unsafe.Pointer(cdir))

	var cerr *C.char
	db := C.rocksdb_open(opts, cdir, &cerr)
	if cerr != nil {
		msg := C.GoString(cerr)
		C.rocksdb_free(unsafe.Pointer(cerr))
		C.rocksdb_options_destroy(opts)
		return nil, fmt.Errorf("rocksdb open: %s", msg)
	}

	ropts := C.rocksdb_readoptions_create()
	wopts := C.rocksdb_writeoptions_create()
	C.rocksdb_writeoptions_set_sync(wopts, 1)
	woptsNoSync := C.rocksdb_writeoptions_create()
	C.rocksdb_writeoptions_set_sync(woptsNoSync, 0)
	return &RocksDBBackend{
		db:          db,
		opts:        opts,
		ropts:       ropts,
		wopts:       wopts,
		woptsNoSync: woptsNoSync,
	}, nil
}

func (r *RocksDBBackend) Name() string { return "rocksdb" }

func bytePtr(b []byte) *C.char {
	if len(b) == 0 {
		return nil
	}
	return (*C.char)(unsafe.Pointer(&b[0]))
}

func (r *RocksDBBackend) Get(key []byte) ([]byte, bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, false, ErrClosed
	}
	var vlen C.size_t
	var cerr *C.char
	cval := C.rocksdb_get(r.db, r.ropts, bytePtr(key), C.size_t(len(key)), &vlen, &cerr)
	if cerr != nil {
		msg := C.GoString(cerr)
		C.rocksdb_free(unsafe.Pointer(cerr))
		return nil, false, fmt.Errorf("rocksdb get: %s", msg)
	}
	if cval == nil {
		return nil, false, nil
	}
	out := C.GoBytes(unsafe.Pointer(cval), C.int(vlen))
	C.rocksdb_free(unsafe.Pointer(cval))
	return out, true, nil
}

func (r *RocksDBBackend) Batch(ops []WriteOp) error {
	return r.batchWithOpts(ops, r.wopts)
}

func (r *RocksDBBackend) BatchNoSync(ops []WriteOp) error {
	return r.batchWithOpts(ops, r.woptsNoSync)
}

func (r *RocksDBBackend) batchWithOpts(ops []WriteOp, wo *C.rocksdb_writeoptions_t) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return ErrClosed
	}
	wb := C.rocksdb_writebatch_create()
	defer C.rocksdb_writebatch_destroy(wb)

	for _, op := range ops {
		switch op.Type {
		case OpPut:
			C.rocksdb_writebatch_put(wb, bytePtr(op.Key), C.size_t(len(op.Key)), bytePtr(op.Value), C.size_t(len(op.Value)))
		case OpDelete:
			C.rocksdb_writebatch_delete(wb, bytePtr(op.Key), C.size_t(len(op.Key)))
		}
	}
	var cerr *C.char
	C.rocksdb_write(r.db, wo, wb, &cerr)
	if cerr != nil {
		msg := C.GoString(cerr)
		C.rocksdb_free(unsafe.Pointer(cerr))
		return fmt.Errorf("rocksdb write: %s", msg)
	}
	return nil
}

func (r *RocksDBBackend) Scan(start, end []byte, limit int, fn func(key, val []byte) bool) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return ErrClosed
	}
	it := C.rocksdb_create_iterator(r.db, r.ropts)
	defer C.rocksdb_iter_destroy(it)

	if len(start) > 0 {
		C.rocksdb_iter_seek(it, bytePtr(start), C.size_t(len(start)))
	} else {
		C.rocksdb_iter_seek_to_first(it)
	}

	n := 0
	for C.rocksdb_iter_valid(it) != 0 {
		var klen, vlen C.size_t
		ck := C.rocksdb_iter_key(it, &klen)
		k := C.GoBytes(unsafe.Pointer(ck), C.int(klen))
		if len(end) > 0 && bytes.Compare(k, end) >= 0 {
			break
		}
		cv := C.rocksdb_iter_value(it, &vlen)
		v := C.GoBytes(unsafe.Pointer(cv), C.int(vlen))
		if !fn(k, v) {
			break
		}
		n++
		if limit > 0 && n >= limit {
			break
		}
		C.rocksdb_iter_next(it)
	}
	var cerr *C.char
	C.rocksdb_iter_get_error(it, &cerr)
	if cerr != nil {
		msg := C.GoString(cerr)
		C.rocksdb_free(unsafe.Pointer(cerr))
		return fmt.Errorf("rocksdb iter: %s", msg)
	}
	return nil
}

type rocksdbSnapshot struct {
	r      *RocksDBBackend
	snap   *C.rocksdb_snapshot_t
	closed bool
}

func (r *RocksDBBackend) NewSnapshot() (SnapshotHandle, error) {
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return nil, ErrClosed
	}
	return &rocksdbSnapshot{r: r, snap: C.rocksdb_create_snapshot(r.db)}, nil
}

func (rs *rocksdbSnapshot) Stream(w io.Writer) error {
	ro := C.rocksdb_readoptions_create()
	defer C.rocksdb_readoptions_destroy(ro)
	C.rocksdb_readoptions_set_snapshot(ro, rs.snap)

	it := C.rocksdb_create_iterator(rs.r.db, ro)
	defer C.rocksdb_iter_destroy(it)

	var hdr [8]byte
	for C.rocksdb_iter_seek_to_first(it); C.rocksdb_iter_valid(it) != 0; C.rocksdb_iter_next(it) {
		var klen, vlen C.size_t
		ck := C.rocksdb_iter_key(it, &klen)
		cv := C.rocksdb_iter_value(it, &vlen)
		k := C.GoBytes(unsafe.Pointer(ck), C.int(klen))
		v := C.GoBytes(unsafe.Pointer(cv), C.int(vlen))
		binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(k)))
		binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(v)))
		if _, err := w.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := w.Write(k); err != nil {
			return err
		}
		if _, err := w.Write(v); err != nil {
			return err
		}
	}
	return nil
}

func (rs *rocksdbSnapshot) Close() error {
	if rs.closed {
		return nil
	}
	rs.closed = true
	C.rocksdb_release_snapshot(rs.r.db, rs.snap)
	rs.r.mu.RUnlock()
	return nil
}

func (r *RocksDBBackend) Snapshot(w io.Writer) error {
	sh, err := r.NewSnapshot()
	if err != nil {
		return err
	}
	defer sh.Close()
	return sh.Stream(w)
}

func (r *RocksDBBackend) Size() int64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return 0
	}
	prop := C.CString("rocksdb.estimate-live-data-size")
	defer C.free(unsafe.Pointer(prop))
	val := C.rocksdb_property_value(r.db, prop)
	if val == nil {
		return 4096
	}
	s := C.GoString(val)
	C.rocksdb_free(unsafe.Pointer(val))
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 {
		return 4096
	}
	return n
}

func (r *RocksDBBackend) CompactDisk() error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return ErrClosed
	}
	C.rocksdb_compact_range(r.db, nil, 0, nil, 0)
	return nil
}

func (r *RocksDBBackend) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	fopts := C.rocksdb_flushoptions_create()
	C.rocksdb_flushoptions_set_wait(fopts, 1)
	var cerr *C.char
	C.rocksdb_flush(r.db, fopts, &cerr)
	if cerr != nil {
		C.rocksdb_free(unsafe.Pointer(cerr))
	}
	C.rocksdb_flushoptions_destroy(fopts)

	C.rocksdb_close(r.db)
	C.rocksdb_readoptions_destroy(r.ropts)
	C.rocksdb_writeoptions_destroy(r.wopts)
	C.rocksdb_writeoptions_destroy(r.woptsNoSync)
	C.rocksdb_options_destroy(r.opts)
	return nil
}
