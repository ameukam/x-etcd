package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"runtime"
	"sync"

	"github.com/cockroachdb/pebble"
)

func init() {
	Register("pebble", openPebble)
}

type PebbleBackend struct {
	mu        sync.RWMutex
	db        *pebble.DB
	batchPool sync.Pool
	closed    bool
}

type discardPebbleLogger struct{}

func (discardPebbleLogger) Infof(string, ...any)  {}
func (discardPebbleLogger) Errorf(string, ...any) {}
func (discardPebbleLogger) Fatalf(string, ...any) {}

func openPebble(cfg Config) (Backend, error) {
	if cfg.Dir == "" {
		return nil, errors.New("pebble: Dir is required")
	}
	opts := &pebble.Options{
		Logger:                      discardPebbleLogger{},
		MemTableSize:                16 << 20,
		MemTableStopWritesThreshold: 4,
		L0CompactionThreshold:       12,
		L0StopWritesThreshold:       48,
		BytesPerSync:                0,
		MaxConcurrentCompactions:    func() int { return max(2, min(runtime.NumCPU()/2, 4)) },
		WALBytesPerSync:             0,
		WALDir:                      cfg.WALDir,
	}
	if cfg.PebbleFS != nil {
		opts.FS = cfg.PebbleFS
	}
	db, err := pebble.Open(cfg.Dir, opts)
	if err != nil {
		return nil, err
	}
	pb := &PebbleBackend{db: db}
	pb.batchPool.New = func() any {
		return db.NewBatch()
	}
	return pb, nil
}

func (p *PebbleBackend) Name() string { return "pebble" }

func (p *PebbleBackend) Get(key []byte) ([]byte, bool, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return nil, false, ErrClosed
	}
	val, closer, err := p.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	out := make([]byte, len(val))
	copy(out, val)
	_ = closer.Close()
	return out, true, nil
}

func (p *PebbleBackend) Batch(ops []WriteOp) error {
	return p.batchWithOpts(ops, pebble.Sync)
}

func (p *PebbleBackend) BatchNoSync(ops []WriteOp) error {
	return p.batchWithOpts(ops, pebble.NoSync)
}

func (p *PebbleBackend) batchWithOpts(ops []WriteOp, wo *pebble.WriteOptions) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return ErrClosed
	}
	b, _ := p.batchPool.Get().(*pebble.Batch)
	b.Reset()
	defer p.batchPool.Put(b)
	for _, op := range ops {
		switch op.Type {
		case OpPut:
			if err := b.Set(op.Key, op.Value, nil); err != nil {
				return err
			}
		case OpDelete:
			if err := b.Delete(op.Key, nil); err != nil {
				return err
			}
		}
	}
	return b.Commit(wo)
}

func (p *PebbleBackend) Scan(start, end []byte, limit int, fn func(key, val []byte) bool) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return ErrClosed
	}
	iterOpts := &pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	}
	iter, err := p.db.NewIter(iterOpts)
	if err != nil {
		return err
	}
	defer iter.Close()

	n := 0
	for iter.First(); iter.Valid(); iter.Next() {
		if len(end) > 0 && bytes.Compare(iter.Key(), end) >= 0 {
			break
		}
		k := append([]byte(nil), iter.Key()...)
		v := append([]byte(nil), iter.Value()...)
		if !fn(k, v) {
			break
		}
		n++
		if limit > 0 && n >= limit {
			break
		}
	}
	return iter.Error()
}

type pebbleSnapshot struct {
	p      *PebbleBackend
	snap   *pebble.Snapshot
	closed bool
}

func (p *PebbleBackend) NewSnapshot() (SnapshotHandle, error) {
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, ErrClosed
	}
	return &pebbleSnapshot{p: p, snap: p.db.NewSnapshot()}, nil
}

func (ps *pebbleSnapshot) Stream(w io.Writer) error {
	iter, err := ps.snap.NewIter(nil)
	if err != nil {
		return err
	}
	defer iter.Close()
	var hdr [8]byte
	for iter.First(); iter.Valid(); iter.Next() {
		k := iter.Key()
		v := iter.Value()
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
	return iter.Error()
}

func (ps *pebbleSnapshot) Close() error {
	if ps.closed {
		return nil
	}
	ps.closed = true
	err := ps.snap.Close()
	ps.p.mu.RUnlock()
	return err
}

func (p *PebbleBackend) Snapshot(w io.Writer) error {
	sh, err := p.NewSnapshot()
	if err != nil {
		return err
	}
	defer sh.Close()
	return sh.Stream(w)
}

func (p *PebbleBackend) Size() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return 0
	}
	m := p.db.Metrics()
	total := int64(m.DiskSpaceUsage())
	if total <= 0 {
		return 4096
	}
	return total
}

// SizeInUse returns live data bytes in active LSM levels plus live WAL data,
// excluding obsolete/zombie SSTables and obsolete/recycled WAL space.
func (p *PebbleBackend) SizeInUse() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return 0
	}
	m := p.db.Metrics()
	inUse := m.Total().Size + int64(m.WAL.Size)
	if inUse <= 0 {
		return 4096
	}
	return inUse
}

func (p *PebbleBackend) CompactDisk() error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return ErrClosed
	}
	if err := p.db.Flush(); err != nil {
		return err
	}
	return p.db.Compact([]byte{0x00}, []byte{0xff, 0xff, 0xff, 0xff}, true)
}

func (p *PebbleBackend) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	_ = p.db.Flush()
	return p.db.Close()
}
