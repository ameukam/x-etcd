package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sync"

	"github.com/dgraph-io/badger/v4"
)

func init() {
	Register("badger", openBadger)
}

type BadgerBackend struct {
	mu     sync.RWMutex
	db     *badger.DB
	closed bool
}

func openBadger(cfg Config) (Backend, error) {
	if cfg.Dir == "" {
		return nil, errors.New("badger: Dir is required")
	}
	opts := badger.DefaultOptions(cfg.Dir).
		WithLogger(nil).
		WithSyncWrites(true)
	db, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}
	return &BadgerBackend{db: db}, nil
}

func (b *BadgerBackend) Name() string { return "badger" }

func (b *BadgerBackend) Get(key []byte) ([]byte, bool, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return nil, false, ErrClosed
	}
	var out []byte
	err := b.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err != nil {
			return err
		}
		out, err = item.ValueCopy(nil)
		return err
	})
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return out, true, nil
}

func (b *BadgerBackend) Batch(ops []WriteOp) error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return ErrClosed
	}
	return b.db.Update(func(txn *badger.Txn) error {
		for _, op := range ops {
			switch op.Type {
			case OpPut:
				if err := txn.Set(op.Key, op.Value); err != nil {
					return err
				}
			case OpDelete:
				if err := txn.Delete(op.Key); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (b *BadgerBackend) Scan(start, end []byte, limit int, fn func(key, val []byte) bool) error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return ErrClosed
	}
	return b.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchSize = 100
		it := txn.NewIterator(opts)
		defer it.Close()

		if len(start) > 0 {
			it.Seek(start)
		} else {
			it.Rewind()
		}
		n := 0
		for ; it.Valid(); it.Next() {
			item := it.Item()
			k := item.KeyCopy(nil)
			if len(end) > 0 && bytes.Compare(k, end) >= 0 {
				break
			}
			v, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			if !fn(k, v) {
				break
			}
			n++
			if limit > 0 && n >= limit {
				break
			}
		}
		return nil
	})
}

type badgerSnapshot struct {
	b      *BadgerBackend
	txn    *badger.Txn
	closed bool
}

func (b *BadgerBackend) NewSnapshot() (SnapshotHandle, error) {
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return nil, ErrClosed
	}
	return &badgerSnapshot{b: b, txn: b.db.NewTransaction(false)}, nil
}

func (bs *badgerSnapshot) Stream(w io.Writer) error {
	it := bs.txn.NewIterator(badger.DefaultIteratorOptions)
	defer it.Close()
	var hdr [8]byte
	for it.Rewind(); it.Valid(); it.Next() {
		item := it.Item()
		k := item.Key()
		v, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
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

func (bs *badgerSnapshot) Close() error {
	if bs.closed {
		return nil
	}
	bs.closed = true
	bs.txn.Discard()
	bs.b.mu.RUnlock()
	return nil
}

func (b *BadgerBackend) Snapshot(w io.Writer) error {
	sh, err := b.NewSnapshot()
	if err != nil {
		return err
	}
	defer sh.Close()
	return sh.Stream(w)
}

func (b *BadgerBackend) Size() int64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return 0
	}
	lsm, vlog := b.db.Size()
	total := lsm + vlog
	if total <= 0 {
		return 4096
	}
	return total
}

func (b *BadgerBackend) CompactDisk() error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return ErrClosed
	}
	if err := b.db.Flatten(1); err != nil {
		return err
	}
	for {
		err := b.db.RunValueLogGC(0.5)
		if errors.Is(err, badger.ErrNoRewrite) || errors.Is(err, badger.ErrRejected) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func (b *BadgerBackend) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	_ = b.db.Sync()
	return b.db.Close()
}
