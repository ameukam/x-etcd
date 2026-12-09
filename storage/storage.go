package storage

import (
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"

	"github.com/cockroachdb/pebble/vfs"
)

var (
	ErrUnknownBackend = errors.New("storage: unknown backend")
	ErrClosed         = errors.New("storage: backend closed")
)

// OpType identifies a batched mutation.
type OpType uint8

const (
	OpPut OpType = iota
	OpDelete
)

// WriteOp is a single atomic write operation within a Batch.
type WriteOp struct {
	Type  OpType
	Key   []byte
	Value []byte
}

// Config configures a storage backend instance.
type Config struct {
	Type                  string // memory, pebble, badger, rocksdb, gcs, spanner
	Dir                   string // filesystem directory for local backends / SSTables / cache
	WALDir                string // optional separate WAL directory for I/O isolation (Pebble)
	Endpoint              string // optional endpoint URL (e.g. GCS or Spanner emulator)
	Bucket                string // GCS bucket name
	Database              string // Spanner database resource name
	Prefix                string // optional key/object namespace prefix
	GCSAutoCheckpointSegs int    // GCS auto-checkpoint threshold in .seg count (0 = default 1000, <0 disables)
	PebbleFS              vfs.FS // optional Pebble VFS override (nil uses vfs.Default; used for strict power-loss testing)
}

// Backend is the persistent ordered key-value engine interface.
type Backend interface {
	Name() string
	Get(key []byte) (val []byte, ok bool, err error)
	Batch(ops []WriteOp) error
	// Scan visits keys in [start, end) in ascending lexicographical order.
	// Nil/empty end means unbounded. limit <= 0 means unlimited.
	// Returning false from fn stops iteration early.
	Scan(start, end []byte, limit int, fn func(key, val []byte) bool) error
	Snapshot(w io.Writer) error
	Size() int64
	Close() error
}

// SnapshotHandle represents an O(1) point-in-time read-only storage snapshot
// that can be streamed without holding MVCC write locks.
type SnapshotHandle interface {
	Stream(w io.Writer) error
	Close() error
}

// Snapshotter is optionally implemented by backends supporting O(1) point-in-time snapshots.
type Snapshotter interface {
	NewSnapshot() (SnapshotHandle, error)
}

// Compactor is optionally implemented by backends supporting explicit disk space reclamation (Defragment).
type Compactor interface {
	CompactDisk() error
}

// SizeInUseReporter is optionally implemented by backends that distinguish
// live logical bytes (DbSizeInUse) from total on-disk footprint (DbSize).
type SizeInUseReporter interface {
	SizeInUse() int64
}

// NoSyncBatcher is optionally implemented by WAL-backed local engines (Pebble,
// RocksDB) where Raft-mode MVCC apply and commit-only HardState writes can append
// atomically without a redundant fsync because Raft WAL persistReady already synced
// the log entries and log compaction syncs before deleting compacted WAL entries.
type NoSyncBatcher interface {
	BatchNoSync(ops []WriteOp) error
}

// Factory constructs a Backend from Config.
type Factory func(cfg Config) (Backend, error)

// TestEnvFactory optionally provides an offline test Config + cleanup for backends
// requiring an in-process service (e.g. Spanner gRPC emulator).
type TestEnvFactory func(dir string) (cfg Config, cleanup func(), err error)

var (
	regMu      sync.RWMutex
	factories  = map[string]Factory{}
	testEnvFns = map[string]TestEnvFactory{}
)

func Register(name string, f Factory) {
	regMu.Lock()
	defer regMu.Unlock()
	factories[name] = f
}

func RegisterTestEnv(name string, f TestEnvFactory) {
	regMu.Lock()
	defer regMu.Unlock()
	testEnvFns[name] = f
}

func TestEnv(name, dir string) (Config, func(), bool, error) {
	regMu.RLock()
	f, ok := testEnvFns[name]
	regMu.RUnlock()
	if !ok {
		return Config{}, nil, false, nil
	}
	cfg, cleanup, err := f(dir)
	return cfg, cleanup, true, err
}

func Open(cfg Config) (Backend, error) {
	regMu.RLock()
	f, ok := factories[cfg.Type]
	regMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownBackend, cfg.Type)
	}
	return f(cfg)
}

func IsRegistered(name string) bool {
	regMu.RLock()
	_, ok := factories[name]
	regMu.RUnlock()
	return ok
}

func Registered() []string {
	regMu.RLock()
	defer regMu.RUnlock()
	out := make([]string, 0, len(factories))
	for k := range factories {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
