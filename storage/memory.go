package storage

import (
	"bytes"
	"encoding/binary"
	"io"
	"sort"
	"sync"
)

func init() {
	Register("memory", func(Config) (Backend, error) {
		return NewMemory(), nil
	})
}

// Memory is a minimal non-persistent baseline backend.
// shortcut: scans sort all keys on each call; replace default with Tier-1 backend in Phase 2.
type Memory struct {
	mu     sync.RWMutex
	data   map[string][]byte
	bytes  int64
	closed bool
}

func NewMemory() *Memory {
	return &Memory{data: make(map[string][]byte)}
}

func (m *Memory) Name() string { return "memory" }

func (m *Memory) Get(key []byte) ([]byte, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, false, ErrClosed
	}
	v, ok := m.data[string(key)]
	if !ok {
		return nil, false, nil
	}
	out := make([]byte, len(v))
	copy(out, v)
	return out, true, nil
}

func (m *Memory) Batch(ops []WriteOp) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	for _, op := range ops {
		k := string(op.Key)
		switch op.Type {
		case OpPut:
			if old, ok := m.data[k]; ok {
				m.bytes -= int64(len(old))
			} else {
				m.bytes += int64(len(k))
			}
			v := make([]byte, len(op.Value))
			copy(v, op.Value)
			m.data[k] = v
			m.bytes += int64(len(v))
		case OpDelete:
			if old, ok := m.data[k]; ok {
				m.bytes -= int64(len(k) + len(old))
				delete(m.data, k)
			}
		}
	}
	return nil
}

func (m *Memory) Scan(start, end []byte, limit int, fn func(key, val []byte) bool) error {
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return ErrClosed
	}
	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		kb := []byte(k)
		if len(start) > 0 && bytes.Compare(kb, start) < 0 {
			continue
		}
		if len(end) > 0 && bytes.Compare(kb, end) >= 0 {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	type kv struct{ k, v []byte }
	n := len(keys)
	if limit > 0 && limit < n {
		n = limit
	}
	items := make([]kv, n)
	for i := range n {
		k := keys[i]
		v := m.data[k]
		vc := make([]byte, len(v))
		copy(vc, v)
		items[i] = kv{k: []byte(k), v: vc}
	}
	m.mu.RUnlock()

	for _, it := range items {
		if !fn(it.k, it.v) {
			break
		}
	}
	return nil
}

func (m *Memory) Snapshot(w io.Writer) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return ErrClosed
	}
	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var hdr [8]byte
	for _, k := range keys {
		v := m.data[k]
		binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(k)))
		binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(v)))
		if _, err := w.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := io.WriteString(w, k); err != nil {
			return err
		}
		if _, err := w.Write(v); err != nil {
			return err
		}
	}
	return nil
}

func (m *Memory) Size() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.bytes
}

func (m *Memory) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	m.data = nil
	return nil
}
