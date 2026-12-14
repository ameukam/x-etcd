package mvcc

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	"github.com/golang/snappy"
	"github.com/google/btree"

	"github.com/ameukam/x-etcd/storage"
)

var (
	prefixMVCC     = []byte("m/")
	prefixMVCCEnd  = []byte("m0")
	keyMetaRev     = []byte("x/rev")
	keyMetaCompact = []byte("x/compact")

	// ErrCorrupt is returned when a stored MVCC record fails CRC32C or framing verification.
	ErrCorrupt = errors.New("mvcc: corrupt record")

	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
	k8sEncPrefix    = []byte("k8s:enc:")
)

const (
	recordFlagTombstone  byte = 1 << 0
	recordFlagCompressed byte = 1 << 1
	recordFlagCRC32C     byte = 1 << 2

	compressMinBytes = 1024
)

var snappyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

// shouldSkipCompression avoids wasting CPU on small, already-encrypted (k8s:enc:),
// or KEP-6264 pre-compressed (0x00-prefixed) Kubernetes payloads.
func shouldSkipCompression(val []byte) bool {
	if len(val) < compressMinBytes {
		return true
	}
	if val[0] == 0x00 || bytes.HasPrefix(val, k8sEncPrefix) {
		return true
	}
	return false
}

// BackendError wraps a storage.Backend I/O failure so Raft callers can
// distinguish fatal persistence errors from deterministic application errors.
type BackendError struct {
	Err error
}

func (e *BackendError) Error() string { return e.Err.Error() }
func (e *BackendError) Unwrap() error { return e.Err }

// IsBackendError reports whether err is a storage backend I/O error.
func IsBackendError(err error) bool {
	var be *BackendError
	return errors.As(err, &be)
}

// Revision identifies a single mutation inside the MVCC log.
type Revision struct {
	Main int64
	Sub  int64
}

func (r Revision) GreaterThan(b Revision) bool {
	if r.Main != b.Main {
		return r.Main > b.Main
	}
	return r.Sub > b.Sub
}

// Event represents a committed KV mutation for watch fan-out and historical replay.
type Event struct {
	Type   mvccpb.Event_EventType
	Kv     *mvccpb.KeyValue
	PrevKv *mvccpb.KeyValue
}

// generation tracks one creation-to-deletion lifecycle of a key.
type generation struct {
	ver     int64
	created Revision
	revs    []Revision
}

// keyIndex is stored in the B-Tree ordered by key.
type keyIndex struct {
	key         []byte
	modified    Revision
	generations []generation
	latest      *mvccpb.KeyValue // nil if deleted; immutable once published
}

func (ki *keyIndex) getAt(atRev int64) (rev Revision, found bool) {
	if len(ki.generations) == 0 {
		if ki.latest != nil && ki.modified.Main <= atRev {
			return ki.modified, true
		}
		return Revision{}, false
	}
	// Walk backwards from newest generation.
	for i := len(ki.generations) - 1; i >= 0; i-- {
		g := &ki.generations[i]
		if len(g.revs) == 0 {
			continue
		}
		if g.revs[0].Main > atRev {
			continue
		}
		// Find latest revision in this generation with Main <= atRev.
		idx := sort.Search(len(g.revs), func(j int) bool {
			return g.revs[j].Main > atRev
		}) - 1
		if idx < 0 {
			continue
		}
		// If this generation is NOT the last one (meaning it was terminated by a tombstone
		// at g.revs[len(g.revs)-1]), and idx is the last element, then key was deleted at/before atRev.
		if i < len(ki.generations)-1 && idx == len(g.revs)-1 {
			return Revision{}, false
		}
		return g.revs[idx], true
	}
	return Revision{}, false
}

func (ki *keyIndex) put(rev Revision, kv *mvccpb.KeyValue) {
	if len(ki.generations) == 0 {
		if ki.latest == nil && ki.modified == (Revision{}) {
			// Inline single-revision fast path: zero slice allocations for 65k single-rev keys.
			ki.modified = rev
			ki.latest = kv
			return
		}
		ki.generations = []generation{{
			ver:     2,
			created: ki.modified,
			revs:    []Revision{ki.modified, rev},
		}}
		ki.modified = rev
		ki.latest = kv
		return
	}
	g := &ki.generations[len(ki.generations)-1]
	if len(g.revs) == 0 {
		g.created = rev
	}
	g.ver++
	g.revs = append(g.revs, rev)
	ki.modified = rev
	ki.latest = kv
}

func (ki *keyIndex) tombstone(rev Revision) {
	if len(ki.generations) == 0 {
		if ki.latest == nil {
			return
		}
		ki.generations = []generation{
			{
				ver:     1,
				created: ki.modified,
				revs:    []Revision{ki.modified, rev},
			},
			{},
		}
		ki.modified = rev
		ki.latest = nil
		return
	}
	g := &ki.generations[len(ki.generations)-1]
	if len(g.revs) == 0 {
		return
	}
	g.revs = append(g.revs, rev)
	ki.generations = append(ki.generations, generation{})
	ki.modified = rev
	ki.latest = nil
}

func (ki *keyIndex) undoPut(prev *mvccpb.KeyValue, prevMod Revision) {
	if len(ki.generations) == 0 {
		ki.modified = prevMod
		ki.latest = prev
		return
	}
	g := &ki.generations[len(ki.generations)-1]
	g.revs = g.revs[:len(g.revs)-1]
	g.ver--
	if len(g.revs) == 0 {
		g.created = Revision{}
	}
	ki.modified = prevMod
	ki.latest = prev
}

func (ki *keyIndex) undoTombstone(prev *mvccpb.KeyValue, prevMod Revision) {
	if len(ki.generations) > 1 && len(ki.generations[len(ki.generations)-1].revs) == 0 {
		ki.generations = ki.generations[:len(ki.generations)-1]
	}
	g := &ki.generations[len(ki.generations)-1]
	if len(g.revs) > 0 {
		g.revs = g.revs[:len(g.revs)-1]
	}
	ki.modified = prevMod
	ki.latest = prev
}

// compact prunes revisions strictly below atRev (keeping the revision valid AT atRev)
// and returns the list of backend revision keys to delete, plus whether the whole keyIndex is now empty.
// compactPlan computes revisions to delete without mutating ki.generations.
func (ki *keyIndex) compactPlan(atRev int64) (toDelete []Revision) {
	if len(ki.generations) == 0 {
		return nil
	}
	keepFromGen := len(ki.generations) - 1
	for i := len(ki.generations) - 1; i >= 0; i-- {
		g := &ki.generations[i]
		if len(g.revs) == 0 {
			continue
		}
		if g.revs[0].Main <= atRev {
			keepFromGen = i
			break
		}
		keepFromGen = i
	}
	for i := range keepFromGen {
		toDelete = append(toDelete, ki.generations[i].revs...)
	}
	rem := ki.generations[keepFromGen:]
	g := &rem[0]
	if len(g.revs) > 0 {
		idx := sort.Search(len(g.revs), func(j int) bool {
			return g.revs[j].Main > atRev
		}) - 1
		if idx > 0 {
			if len(rem) > 1 && idx == len(g.revs)-1 {
				toDelete = append(toDelete, g.revs...)
			} else {
				toDelete = append(toDelete, g.revs[:idx]...)
			}
		} else if idx == 0 && len(rem) > 1 && len(g.revs) == 1 {
			toDelete = append(toDelete, g.revs...)
		}
	}
	return toDelete
}

func (ki *keyIndex) compact(atRev int64) (toDelete []Revision, empty bool) {
	if len(ki.generations) == 0 {
		return nil, ki.latest == nil
	}
	// Find which generation contains atRev.
	keepFromGen := len(ki.generations) - 1
	for i := len(ki.generations) - 1; i >= 0; i-- {
		g := &ki.generations[i]
		if len(g.revs) == 0 {
			continue
		}
		if g.revs[0].Main <= atRev {
			keepFromGen = i
			break
		}
		keepFromGen = i
	}
	// Drop all older generations completely.
	for i := range keepFromGen {
		toDelete = append(toDelete, ki.generations[i].revs...)
	}
	ki.generations = ki.generations[keepFromGen:]

	// Within the oldest kept generation, drop revisions superseded before or at atRev.
	g := &ki.generations[0]
	if len(g.revs) > 0 {
		// Last rev with Main <= atRev
		idx := sort.Search(len(g.revs), func(j int) bool {
			return g.revs[j].Main > atRev
		}) - 1
		if idx > 0 {
			// If this generation is closed (has a successor) and idx is the tombstone, drop whole gen.
			if len(ki.generations) > 1 && idx == len(g.revs)-1 {
				toDelete = append(toDelete, g.revs...)
				ki.generations = ki.generations[1:]
			} else {
				toDelete = append(toDelete, g.revs[:idx]...)
				g.revs = append([]Revision(nil), g.revs[idx:]...)
			}
		} else if idx == 0 && len(ki.generations) > 1 && len(g.revs) == 1 {
			toDelete = append(toDelete, g.revs...)
			ki.generations = ki.generations[1:]
		}
	}
	if len(ki.generations) == 1 && len(ki.generations[0].revs) == 0 {
		return toDelete, true
	}
	return toDelete, len(ki.generations) == 0
}

type liveSnapshot struct {
	rev   int64
	items []*mvccpb.KeyValue
}

// Store implements persistent revisioned MVCC on top of any storage.Backend.
type Store struct {
	writeMu            sync.Mutex // serializes writers + Compact; lock order: writeMu -> mu
	mu                 sync.RWMutex
	backend            storage.Backend
	noSync             storage.NoSyncBatcher
	asyncApply         atomic.Bool
	tree               *btree.BTreeG[*keyIndex]
	liveSnap           atomic.Pointer[liveSnapshot]
	rev                int64
	compactRev         int64
	hasWatch           func() bool
	onCommit           func(rev int64, events []Event)
	qMu                sync.Mutex
	qRunning           bool
	q                  []*commitReq
	qPeak              int
	qProbed            bool
	qFullCh            chan struct{}
	qTimer             *time.Timer
	leaseExists        func(id int64) bool
	onLease            func(key []byte, oldLease, newLease int64)
	disableCompression atomic.Bool
}

func keyIndexLess(a, b *keyIndex) bool {
	return bytes.Compare(a.key, b.key) < 0
}

// Open initializes an MVCC store and recovers its B-Tree index from backend.
func Open(be storage.Backend) (*Store, error) {
	t := time.NewTimer(time.Hour)
	t.Stop()
	noSync, _ := be.(storage.NoSyncBatcher)
	s := &Store{
		backend: be,
		noSync:  noSync,
		tree:    btree.NewG[*keyIndex](32, keyIndexLess),
		rev:     1,
		qFullCh: make(chan struct{}, 1),
		qTimer:  t,
	}
	if err := s.recover(); err != nil {
		return nil, err
	}
	return s, nil
}

// SetCompressionEnabled toggles adaptive Snappy value compression (AdaptiveCompression gate).
func (s *Store) SetCompressionEnabled(enabled bool) {
	s.disableCompression.Store(!enabled)
}

// SetAsyncApply toggles NoSync MVCC batch commits in Raft mode (safe because Raft WAL
// persistReady already fsyncs r/e/* entries and finishCompactLog fsyncs before deleting them).
func (s *Store) SetAsyncApply(enabled bool) {
	s.asyncApply.Store(enabled)
}

func (s *Store) commitBatch(ops []storage.WriteOp) error {
	if s.asyncApply.Load() && s.noSync != nil {
		return s.noSync.BatchNoSync(ops)
	}
	return s.backend.Batch(ops)
}

func (s *Store) SetCommitHook(fn func(rev int64, events []Event)) {
	s.mu.Lock()
	s.onCommit = fn
	s.mu.Unlock()
}

func (s *Store) SetWatchActiveFn(fn func() bool) {
	s.mu.Lock()
	s.hasWatch = fn
	s.mu.Unlock()
}

// SetLeaseValidator installs the server's lease membership check. Membership
// must stay stable from staging through publication of each write batch.
func (s *Store) SetLeaseValidator(exists func(id int64) bool) {
	s.mu.Lock()
	s.leaseExists = exists
	s.mu.Unlock()
}

func (s *Store) SetLeaseHook(fn func(key []byte, oldLease, newLease int64)) {
	s.mu.Lock()
	s.onLease = fn
	s.mu.Unlock()
}

func (s *Store) Backend() storage.Backend { return s.backend }

func (s *Store) Rev() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.rev
}

func (s *Store) CompactRev() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.compactRev
}

func encodeRevKey(r Revision) []byte {
	buf := make([]byte, 2+16)
	buf[0] = 'm'
	buf[1] = '/'
	binary.BigEndian.PutUint64(buf[2:10], uint64(r.Main))
	binary.BigEndian.PutUint64(buf[10:18], uint64(r.Sub))
	return buf
}

func decodeRevKey(b []byte) (Revision, bool) {
	if len(b) != 18 || b[0] != 'm' || b[1] != '/' {
		return Revision{}, false
	}
	return Revision{
		Main: int64(binary.BigEndian.Uint64(b[2:10])),
		Sub:  int64(binary.BigEndian.Uint64(b[10:18])),
	}, true
}

// Record binary format:
// [0]: flags (bit 0 = tombstone, bit 1 = snappy-compressed value, bit 2 = trailing 4-byte CRC32C)
// [1..9]: createRev
// [9..17]: modRev
// [17..25]: version
// [25..33]: lease
// [33..37]: keyLen (uint32)
// [37..37+keyLen]: key
// [37+keyLen..payloadEnd]: value (raw or Snappy-compressed)
// [payloadEnd..payloadEnd+4]: Castagnoli CRC32C (present iff flagCRC32C is set)
func decodeRecord(raw []byte) (*mvccpb.KeyValue, bool, error) {
	if len(raw) < 37 {
		return nil, false, fmt.Errorf("%w: short len=%d", ErrCorrupt, len(raw))
	}
	flags := raw[0]
	tombstone := (flags & recordFlagTombstone) != 0
	compressed := (flags & recordFlagCompressed) != 0
	hasCRC := (flags & recordFlagCRC32C) != 0

	body := raw
	if hasCRC {
		if len(raw) < 41 {
			return nil, false, fmt.Errorf("%w: short crc record len=%d", ErrCorrupt, len(raw))
		}
		body = raw[:len(raw)-4]
		want := binary.LittleEndian.Uint32(raw[len(raw)-4:])
		if got := crc32.Checksum(body, castagnoliTable); got != want {
			return nil, false, fmt.Errorf("%w: crc32c mismatch got=0x%08x want=0x%08x", ErrCorrupt, got, want)
		}
	}

	klen := int(binary.LittleEndian.Uint32(body[33:37]))
	if 37+klen > len(body) {
		return nil, false, fmt.Errorf("%w: invalid keyLen=%d", ErrCorrupt, klen)
	}
	key := make([]byte, klen)
	copy(key, body[37:37+klen])
	var val []byte
	if vlen := len(body) - (37 + klen); vlen > 0 {
		rawVal := body[37+klen:]
		if compressed {
			dec, err := snappy.Decode(nil, rawVal)
			if err != nil {
				return nil, false, fmt.Errorf("%w: snappy decode: %w", ErrCorrupt, err)
			}
			val = dec
		} else {
			val = make([]byte, vlen)
			copy(val, rawVal)
		}
	}
	kv := &mvccpb.KeyValue{
		Key:            key,
		Value:          val,
		CreateRevision: int64(binary.LittleEndian.Uint64(body[1:9])),
		ModRevision:    int64(binary.LittleEndian.Uint64(body[9:17])),
		Version:        int64(binary.LittleEndian.Uint64(body[17:25])),
		Lease:          int64(binary.LittleEndian.Uint64(body[25:33])),
	}
	return kv, tombstone, nil
}
func encodeInt64(v int64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(v))
	return b[:]
}

func (s *Store) recover() error {
	if b, ok, err := s.backend.Get(keyMetaRev); err != nil {
		return err
	} else if ok && len(b) == 8 {
		s.rev = int64(binary.LittleEndian.Uint64(b))
	}
	if b, ok, err := s.backend.Get(keyMetaCompact); err != nil {
		return err
	} else if ok && len(b) == 8 {
		s.compactRev = int64(binary.LittleEndian.Uint64(b))
	}

	var probe keyIndex
	var corruptErr error
	err := s.backend.Scan(prefixMVCC, prefixMVCCEnd, 0, func(k, v []byte) bool {
		r, ok := decodeRevKey(k)
		if !ok {
			return true
		}
		kv, tomb, err := decodeRecord(v)
		if err != nil {
			if errors.Is(err, ErrCorrupt) {
				corruptErr = err
				return false
			}
			return true
		}
		if r.Main > s.rev {
			s.rev = r.Main
		}
		probe.key = kv.Key
		ki, found := s.tree.Get(&probe)
		if !found {
			ki = &keyIndex{key: kv.Key}
			s.tree.ReplaceOrInsert(ki)
		}
		if tomb {
			ki.tombstone(r)
		} else {
			ki.put(r, kv)
		}
		return true
	})
	if corruptErr != nil {
		return corruptErr
	}
	return err
}

func (s *Store) readRev(r Revision) (*mvccpb.KeyValue, bool, error) {
	raw, ok, err := s.backend.Get(encodeRevKey(r))
	if err != nil || !ok {
		return nil, false, err
	}
	kv, tomb, err := decodeRecord(raw)
	if err != nil {
		return nil, false, err
	}
	return kv, tomb, nil
}

func (s *Store) getAtLocked(ki *keyIndex, atRev int64) (*mvccpb.KeyValue, error) {
	if ki == nil {
		return nil, nil
	}
	// Fast path: latest revision or key unchanged since atRev.
	if atRev >= ki.modified.Main {
		return ki.latest, nil
	}
	r, ok := ki.getAt(atRev)
	if !ok {
		return nil, nil
	}
	if ki.latest != nil && r == ki.modified {
		return ki.latest, nil
	}
	kv, tomb, err := s.readRev(r)
	if err != nil || tomb {
		return nil, err
	}
	return kv, nil
}

func normalizeRange(key, rangeEnd []byte) (start, end []byte, single bool) {
	if len(rangeEnd) == 0 {
		return key, nil, true
	}
	start = key
	if bytes.Equal(start, []byte{0}) {
		start = nil
	}
	end = rangeEnd
	if bytes.Equal(end, []byte{0}) {
		end = nil
	}
	return start, end, false
}

// Range executes an etcd v3 RangeRequest.
func (s *Store) Range(req *pb.RangeRequest) (*pb.RangeResponse, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	resp, err := s.rangeLocked(req)
	return resp, s.rev, err
}

func (s *Store) rangeLocked(req *pb.RangeRequest) (*pb.RangeResponse, error) {
	atRev := req.Revision
	if atRev <= 0 {
		atRev = s.rev
	} else if atRev > s.rev {
		return nil, rpctypes.ErrFutureRev
	} else if atRev < s.compactRev {
		return nil, rpctypes.ErrCompacted
	}

	start, end, single := normalizeRange(req.Key, req.RangeEnd)
	resp := &pb.RangeResponse{}

	if single {
		var probe keyIndex
		probe.key = start
		ki, ok := s.tree.Get(&probe)
		if !ok {
			return resp, nil
		}
		kv, err := s.getAtLocked(ki, atRev)
		if err != nil {
			return nil, err
		}
		if kv == nil || !matchesRevFilters(kv, req) {
			return resp, nil
		}
		resp.Count = 1
		if !req.CountOnly {
			resp.Kvs = []*mvccpb.KeyValue{formatKV(kv, req.KeysOnly)}
		}
		return resp, nil
	}

	needSort := req.SortOrder != pb.RangeRequest_NONE &&
		!(req.SortOrder == pb.RangeRequest_ASCEND && req.SortTarget == pb.RangeRequest_KEY)
	hasRevFilters := req.MinModRevision > 0 || req.MaxModRevision > 0 ||
		req.MinCreateRevision > 0 || req.MaxCreateRevision > 0

	limit := int(req.Limit)

	// Fast O(log N) paginated snapshot path for large keyspaces (e.g. 65k-node K8s Informer List).
	// Reuse an existing liveSnapshot at atRev; only build a new full-tree liveSnapshot when
	// paginating (limit > 0) so unpaginated full-prefix LISTs under write churn scan only [start, end).
	if !needSort && !hasRevFilters && s.tree.Len() >= 1024 {
		snap := s.liveSnap.Load()
		if snap == nil || snap.rev != atRev {
			if limit > 0 && atRev == s.rev {
				items := make([]*mvccpb.KeyValue, 0, s.tree.Len())
				s.tree.Ascend(func(ki *keyIndex) bool {
					if ki.latest != nil {
						items = append(items, ki.latest)
					}
					return true
				})
				snap = &liveSnapshot{rev: atRev, items: items}
				s.liveSnap.Store(snap)
			} else {
				snap = nil
			}
		}
		if snap != nil {
			items := snap.items
			lo := 0
			if len(start) > 0 {
				lo = sort.Search(len(items), func(i int) bool {
					return bytes.Compare(items[i].Key, start) >= 0
				})
			}
			hi := len(items)
			if len(end) > 0 {
				hi = lo + sort.Search(len(items)-lo, func(i int) bool {
					return bytes.Compare(items[lo+i].Key, end) >= 0
				})
			}
			count := int64(hi - lo)
			resp.Count = count
			if !req.CountOnly && count > 0 {
				n := hi - lo
				if limit > 0 && n > limit {
					n = limit
					resp.More = true
				}
				if !req.KeysOnly {
					resp.Kvs = items[lo : lo+n]
				} else {
					kvs := make([]*mvccpb.KeyValue, n)
					for i := range n {
						kvs[i] = formatKV(items[lo+i], true)
					}
					resp.Kvs = kvs
				}
			}
			return resp, nil
		}
	}
	var kvs []*mvccpb.KeyValue
	if !req.CountOnly && limit > 0 {
		kvs = make([]*mvccpb.KeyValue, 0, min(limit, 1024))
	}
	var count int64
	var scanErr error

	visit := func(ki *keyIndex) bool {
		if len(end) > 0 && bytes.Compare(ki.key, end) >= 0 {
			return false
		}
		// Fast check if key is live at atRev.
		var kv *mvccpb.KeyValue
		if atRev >= ki.modified.Main {
			kv = ki.latest
		} else {
			r, ok := ki.getAt(atRev)
			if !ok {
				return true
			}
			// If CountOnly and no mod/create rev filter, we don't even need backend lookup.
			if req.CountOnly && req.MinModRevision == 0 && req.MaxModRevision == 0 &&
				req.MinCreateRevision == 0 && req.MaxCreateRevision == 0 {
				count++
				return true
			}
			var err error
			if ki.latest != nil && r == ki.modified {
				kv = ki.latest
			} else {
				var tomb bool
				kv, tomb, err = s.readRev(r)
				if err != nil {
					scanErr = err
					return false
				}
				if tomb {
					return true
				}
			}
		}
		if kv == nil || !matchesRevFilters(kv, req) {
			return true
		}
		count++
		if req.CountOnly {
			return true
		}
		if !needSort && limit > 0 && len(kvs) >= limit {
			return true
		}
		kvs = append(kvs, formatKV(kv, req.KeysOnly))
		return true
	}

	if len(start) == 0 {
		s.tree.Ascend(visit)
	} else {
		s.tree.AscendGreaterOrEqual(&keyIndex{key: start}, visit)
	}
	if scanErr != nil {
		return nil, scanErr
	}

	if needSort && len(kvs) > 1 {
		sortKVs(kvs, req.SortTarget, req.SortOrder)
	}
	if limit > 0 && len(kvs) > limit {
		kvs = kvs[:limit]
	}

	resp.Count = count
	resp.Kvs = kvs
	if !req.CountOnly && limit > 0 && count > int64(limit) {
		resp.More = true
	}
	return resp, nil
}

func matchesRevFilters(kv *mvccpb.KeyValue, req *pb.RangeRequest) bool {
	if req.MinModRevision > 0 && kv.ModRevision < req.MinModRevision {
		return false
	}
	if req.MaxModRevision > 0 && kv.ModRevision > req.MaxModRevision {
		return false
	}
	if req.MinCreateRevision > 0 && kv.CreateRevision < req.MinCreateRevision {
		return false
	}
	if req.MaxCreateRevision > 0 && kv.CreateRevision > req.MaxCreateRevision {
		return false
	}
	return true
}

func formatKV(kv *mvccpb.KeyValue, keysOnly bool) *mvccpb.KeyValue {
	if !keysOnly {
		return kv
	}
	return &mvccpb.KeyValue{
		Key:            kv.Key,
		CreateRevision: kv.CreateRevision,
		ModRevision:    kv.ModRevision,
		Version:        kv.Version,
		Lease:          kv.Lease,
	}
}

func sortKVs(kvs []*mvccpb.KeyValue, target pb.RangeRequest_SortTarget, order pb.RangeRequest_SortOrder) {
	desc := order == pb.RangeRequest_DESCEND
	sort.Slice(kvs, func(i, j int) bool {
		a, b := kvs[i], kvs[j]
		var cmp int
		switch target {
		case pb.RangeRequest_VERSION:
			cmp = cmpInt64(a.Version, b.Version)
		case pb.RangeRequest_CREATE:
			cmp = cmpInt64(a.CreateRevision, b.CreateRevision)
		case pb.RangeRequest_MOD:
			cmp = cmpInt64(a.ModRevision, b.ModRevision)
		case pb.RangeRequest_VALUE:
			cmp = bytes.Compare(a.Value, b.Value)
		default:
			cmp = bytes.Compare(a.Key, b.Key)
		}
		if cmp == 0 {
			cmp = bytes.Compare(a.Key, b.Key)
		}
		if desc {
			return cmp > 0
		}
		return cmp < 0
	})
}

func cmpInt64(a, b int64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

type undoEntry struct {
	ki        *keyIndex
	prev      *mvccpb.KeyValue
	prevMod   Revision
	inserted  bool
	tombstone bool
}

// writeBatch accumulates mutations for a single atomic revision.
type writeBatch struct {
	s          *Store
	mainRev    int64
	subRev     int64
	ops        []storage.WriteOp
	events     []Event
	leaseHooks []func()
	undos      []undoEntry
	hintKI     *keyIndex
	arena      []byte
	opsBuf     [4]storage.WriteOp
	revMetaBuf [8]byte
}

var arenaPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 16384)
		return &b
	},
}

func (wb *writeBatch) appendRevKey(r Revision) []byte {
	start := len(wb.arena)
	wb.arena = append(wb.arena, 'm', '/', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
	binary.BigEndian.PutUint64(wb.arena[start+2:start+10], uint64(r.Main))
	binary.BigEndian.PutUint64(wb.arena[start+10:start+18], uint64(r.Sub))
	return wb.arena[start : start+18]
}

func (wb *writeBatch) appendRecord(kv *mvccpb.KeyValue, tombstone bool) []byte {
	klen := len(kv.Key)
	valPayload := kv.Value
	flags := recordFlagCRC32C
	if tombstone {
		flags |= recordFlagTombstone
	}

	var compBufPtr *[]byte
	if !tombstone && (wb.s == nil || !wb.s.disableCompression.Load()) && !shouldSkipCompression(kv.Value) {
		compBufPtr, _ = snappyBufPool.Get().(*[]byte)
		maxLen := snappy.MaxEncodedLen(len(kv.Value))
		if cap(*compBufPtr) < maxLen {
			*compBufPtr = make([]byte, maxLen)
		}
		encoded := snappy.Encode((*compBufPtr)[:maxLen], kv.Value)
		// Only store compressed bytes when savings exceed 15%.
		if len(encoded)*100 < len(kv.Value)*85 {
			valPayload = encoded
			flags |= recordFlagCompressed
		}
	}

	vlen := len(valPayload)
	n := 37 + klen + vlen + 4
	start := len(wb.arena)
	if cap(wb.arena)-start < n {
		grown := make([]byte, start, max(cap(wb.arena)*2, start+n))
		copy(grown, wb.arena)
		wb.arena = grown
	}
	wb.arena = wb.arena[:start+n]
	buf := wb.arena[start : start+n]
	buf[0] = flags
	binary.LittleEndian.PutUint64(buf[1:9], uint64(kv.CreateRevision))
	binary.LittleEndian.PutUint64(buf[9:17], uint64(kv.ModRevision))
	binary.LittleEndian.PutUint64(buf[17:25], uint64(kv.Version))
	binary.LittleEndian.PutUint64(buf[25:33], uint64(kv.Lease))
	binary.LittleEndian.PutUint32(buf[33:37], uint32(klen))
	copy(buf[37:37+klen], kv.Key)
	copy(buf[37+klen:37+klen+vlen], valPayload)
	if compBufPtr != nil {
		if cap(*compBufPtr) <= 4<<20 {
			*compBufPtr = (*compBufPtr)[:0]
			snappyBufPool.Put(compBufPtr)
		}
	}
	crc := crc32.Checksum(buf[:n-4], castagnoliTable)
	binary.LittleEndian.PutUint32(buf[n-4:n], crc)
	return buf
}

func (wb *writeBatch) nextRev() Revision {
	if wb.mainRev == 0 {
		wb.mainRev = wb.s.rev + 1
	}
	r := Revision{Main: wb.mainRev, Sub: wb.subRev}
	wb.subRev++
	return r
}

func (wb *writeBatch) put(req *pb.PutRequest) (*pb.PutResponse, error) {
	if len(req.Key) == 0 {
		return nil, rpctypes.ErrEmptyKey
	}
	var ki *keyIndex
	var ok bool
	if wb.hintKI != nil && bytes.Equal(wb.hintKI.key, req.Key) {
		ki, ok = wb.hintKI, true
	} else {
		var probe keyIndex
		probe.key = req.Key
		ki, ok = wb.s.tree.Get(&probe)
	}
	var prev *mvccpb.KeyValue
	if ok {
		prev = ki.latest
	}
	if req.IgnoreValue && prev == nil {
		return nil, rpctypes.ErrKeyNotFound
	}
	if req.IgnoreLease && prev == nil {
		return nil, rpctypes.ErrKeyNotFound
	}
	leaseID := req.Lease
	if req.IgnoreLease {
		leaseID = prev.Lease
	}
	// Check only executed puts, including nested transaction branches.
	if leaseID != 0 && wb.s.leaseExists != nil && !wb.s.leaseExists(leaseID) {
		return nil, rpctypes.ErrLeaseNotFound
	}

	r := wb.nextRev()
	var keyBytes []byte
	if ki != nil {
		keyBytes = ki.key
	} else {
		keyBytes = make([]byte, len(req.Key))
		copy(keyBytes, req.Key)
	}

	var valBytes []byte
	if req.IgnoreValue {
		valBytes = prev.Value
	} else if len(req.Value) > 0 {
		valBytes = make([]byte, len(req.Value))
		copy(valBytes, req.Value)
	}

	kv := &mvccpb.KeyValue{
		Key:            keyBytes,
		Value:          valBytes,
		CreateRevision: r.Main,
		ModRevision:    r.Main,
		Version:        1,
		Lease:          leaseID,
	}
	if prev != nil {
		kv.CreateRevision = prev.CreateRevision
		kv.Version = prev.Version + 1
	}

	wb.ops = append(wb.ops, storage.WriteOp{
		Type:  storage.OpPut,
		Key:   wb.appendRevKey(r),
		Value: wb.appendRecord(kv, false),
	})
	if wb.s.hasWatch == nil || wb.s.hasWatch() {
		wb.events = append(wb.events, Event{
			Type:   mvccpb.PUT,
			Kv:     kv,
			PrevKv: prev,
		})
	}

	// Apply in-memory immediately (within write lock) and record undo for atomic rollback.
	inserted := false
	var prevMod Revision
	if ki == nil {
		ki = &keyIndex{key: keyBytes}
		wb.s.tree.ReplaceOrInsert(ki)
		inserted = true
	} else {
		prevMod = ki.modified
	}
	ki.put(r, kv)
	wb.undos = append(wb.undos, undoEntry{ki: ki, prev: prev, prevMod: prevMod, inserted: inserted})

	var oldLease int64
	if prev != nil {
		oldLease = prev.Lease
	}
	if wb.s.onLease != nil && oldLease != leaseID {
		k := keyBytes
		ol, nl := oldLease, leaseID
		wb.leaseHooks = append(wb.leaseHooks, func() {
			wb.s.onLease(k, ol, nl)
		})
	}

	resp := &pb.PutResponse{}
	if req.PrevKv && prev != nil {
		resp.PrevKv = prev
	}
	return resp, nil
}

func (wb *writeBatch) deleteRange(req *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) { //nolint:unparam // matches execWrite fn signature alongside put/execTxnLocked
	start, end, single := normalizeRange(req.Key, req.RangeEnd)
	var targets []*keyIndex
	if single {
		var probe keyIndex
		probe.key = start
		if ki, ok := wb.s.tree.Get(&probe); ok && ki.latest != nil {
			targets = append(targets, ki)
		}
	} else {
		visit := func(ki *keyIndex) bool {
			if len(end) > 0 && bytes.Compare(ki.key, end) >= 0 {
				return false
			}
			if ki.latest != nil {
				targets = append(targets, ki)
			}
			return true
		}
		if len(start) == 0 {
			wb.s.tree.Ascend(visit)
		} else {
			wb.s.tree.AscendGreaterOrEqual(&keyIndex{key: start}, visit)
		}
	}

	resp := &pb.DeleteRangeResponse{}
	if len(targets) == 0 {
		return resp, nil
	}
	if req.PrevKv {
		resp.PrevKvs = make([]*mvccpb.KeyValue, 0, len(targets))
	}

	for _, ki := range targets {
		prev := ki.latest
		r := wb.nextRev()
		tombKV := &mvccpb.KeyValue{
			Key:         ki.key,
			ModRevision: r.Main,
		}
		wb.ops = append(wb.ops, storage.WriteOp{
			Type:  storage.OpPut,
			Key:   wb.appendRevKey(r),
			Value: wb.appendRecord(tombKV, true),
		})
		if wb.s.hasWatch == nil || wb.s.hasWatch() {
			wb.events = append(wb.events, Event{
				Type:   mvccpb.DELETE,
				Kv:     tombKV,
				PrevKv: prev,
			})
		}
		prevMod := ki.modified
		ki.tombstone(r)
		wb.undos = append(wb.undos, undoEntry{ki: ki, prev: prev, prevMod: prevMod, tombstone: true})
		if req.PrevKv {
			resp.PrevKvs = append(resp.PrevKvs, prev)
		}
		if wb.s.onLease != nil && prev.Lease != 0 {
			k := ki.key
			ol := prev.Lease
			wb.leaseHooks = append(wb.leaseHooks, func() {
				wb.s.onLease(k, ol, 0)
			})
		}
	}
	resp.Deleted = int64(len(targets))
	return resp, nil
}

type commitResult struct {
	resp   any
	rev    int64
	err    error
	leader bool
}

type commitReq struct {
	fn       func(wb *writeBatch) (any, error)
	extraOps []storage.WriteOp
	done     chan commitResult
}

var commitReqPool = sync.Pool{
	New: func() any {
		return &commitReq{done: make(chan commitResult, 1)}
	},
}

type revEvents struct {
	rev    int64
	events []Event
}

func (wb *writeBatch) rollback(from int) {
	// A comparison may have cached an entry this rollback removes. Replay
	// must look it up again, or a Put can update a detached index entry.
	wb.hintKI = nil
	for i := len(wb.undos) - 1; i >= from; i-- {
		u := wb.undos[i]
		if u.tombstone {
			u.ki.undoTombstone(u.prev, u.prevMod)
		} else {
			u.ki.undoPut(u.prev, u.prevMod)
			if u.inserted {
				wb.s.tree.Delete(u.ki)
			}
		}
	}
	wb.undos = wb.undos[:from]
}

// execWrite runs a mutating MVCC operation using Leader-Follower Group Commit:
// concurrent writers coalesce into a single atomic storage.Backend.Batch call
// while preserving strict serializable revisions, atomic rollback on I/O error,
// and linearizable durability.
func (s *Store) execWrite(extraOps []storage.WriteOp, fn func(wb *writeBatch) (any, error)) (any, int64, error) {
	req, _ := commitReqPool.Get().(*commitReq)
	req.fn = fn
	req.extraOps = extraOps
	s.qMu.Lock()
	s.q = append(s.q, req)
	if s.qRunning {
		if s.qPeak >= 2 {
			target := s.qPeak
			if !s.qProbed && target < 64 {
				target++
			}
			if len(s.q) >= target || len(s.q) >= 64 {
				select {
				case s.qFullCh <- struct{}{}:
				default:
				}
			}
		}
		s.qMu.Unlock()
		res := <-req.done
		if !res.leader {
			req.fn = nil
			req.extraOps = nil
			commitReqPool.Put(req)
			return res.resp, res.rev, res.err
		}
		// Handed the leader baton: req is s.q[0] and s.qRunning remains true.
	} else {
		s.qRunning = true
		s.qMu.Unlock()
	}

	s.qMu.Lock()
	// Steady-state wave-locked group commit: probe once for qPeak+1 to absorb
	// any orphaned worker, then wake instantaneously at qPeak with 0us idle wait.
	if s.qPeak >= 2 {
		target := s.qPeak
		if !s.qProbed && target < 64 {
			target++
		}
		if len(s.q) < target && len(s.q) < 64 {
			select {
			case <-s.qFullCh:
			default:
			}
			deadline := time.Now().Add(1800 * time.Microsecond)
			s.qTimer.Reset(350 * time.Microsecond)
			for len(s.q) < target && len(s.q) < 64 {
				prevLen := len(s.q)
				s.qMu.Unlock()
				select {
				case <-s.qFullCh:
					s.qMu.Lock()
				case <-s.qTimer.C:
					s.qMu.Lock()
					if len(s.q) == prevLen || time.Now().After(deadline) {
						goto takeBatch
					}
					if len(s.q) >= s.qPeak {
						s.qTimer.Reset(100 * time.Microsecond)
					} else {
						s.qTimer.Reset(250 * time.Microsecond)
					}
				}
			}
		takeBatch:
			if !s.qTimer.Stop() {
				select {
				case <-s.qTimer.C:
				default:
				}
			}
		}
	}
	batch := s.q
	if len(batch) > 64 {
		batch = s.q[:64]
		s.q = s.q[64:]
	} else {
		s.q = nil
	}
	switch n := len(batch); {
	case n > s.qPeak:
		s.qPeak = n
		s.qProbed = false
	case n == s.qPeak && n >= 2:
		s.qProbed = true
	case n <= 1:
		s.qPeak = 1
		s.qProbed = false
	default:
		s.qPeak = (3*s.qPeak + n) / 4
		s.qProbed = false
	}
	s.qMu.Unlock()

	var resultsBuf [64]commitResult
	results := resultsBuf[:len(batch)]
	var pendingEvents []revEvents
	var pendingLeases []func()

	arenaPtr, _ := arenaPool.Get().(*[]byte)
	s.writeMu.Lock()
	s.mu.Lock()
	prevRev := s.rev
	var wb writeBatch
	wb.s = s
	wb.ops = wb.opsBuf[:0]
	wb.arena = (*arenaPtr)[:0]
	// runBatch replays r.fn after backend.Batch succeeds; all r.fn callbacks must be
	// deterministic and defer external side effects (lease/watch hooks) until post-commit.
	runBatch := func(collectOps bool) {
		wb.ops = wb.ops[:0]
		wb.undos = wb.undos[:0]
		pendingEvents = pendingEvents[:0]
		pendingLeases = pendingLeases[:0]
		for i, r := range batch {
			wb.mainRev = 0
			wb.subRev = 0
			wb.events = nil
			wb.leaseHooks = nil
			startOp := len(wb.ops)
			startUndo := len(wb.undos)
			resp, err := r.fn(&wb)
			if err != nil {
				wb.rollback(startUndo)
				wb.ops = wb.ops[:startOp]
				results[i] = commitResult{rev: s.rev, err: err}
				if collectOps && len(r.extraOps) > 0 {
					wb.ops = append(wb.ops, r.extraOps...)
				}
				continue
			}
			rev := s.rev
			if wb.mainRev != 0 {
				s.rev = wb.mainRev
				rev = wb.mainRev
			}
			results[i] = commitResult{resp: resp, rev: rev}
			if len(wb.events) > 0 {
				pendingEvents = append(pendingEvents, revEvents{rev: rev, events: wb.events})
			}
			if len(wb.leaseHooks) > 0 {
				pendingLeases = append(pendingLeases, wb.leaseHooks...)
			}
			if collectOps && len(r.extraOps) > 0 {
				wb.ops = append(wb.ops, r.extraOps...)
			}
		}
	}
	runBatch(true)
	var batchErr error
	var hook func(int64, []Event)
	if len(wb.ops) > 0 {
		if s.rev != prevRev {
			binary.LittleEndian.PutUint64(wb.revMetaBuf[:], uint64(s.rev))
			wb.ops = append(wb.ops, storage.WriteOp{
				Type:  storage.OpPut,
				Key:   keyMetaRev,
				Value: wb.revMetaBuf[:],
			})
		}
		// Roll back uncommitted in-memory state before releasing s.mu so concurrent
		// readers run lock-free during backend.Batch I/O without seeing uncommitted writes.
		wb.rollback(0)
		s.rev = prevRev
		s.mu.Unlock()

		if err := s.commitBatch(wb.ops); err != nil {
			batchErr = &BackendError{Err: err}
		} else {
			s.mu.Lock()
			runBatch(false)
			if snap := s.liveSnap.Load(); snap != nil && s.rev-snap.rev > 1024 {
				s.liveSnap.Store(nil)
			}
			hook = s.onCommit
			s.mu.Unlock()
		}
	} else {
		hook = s.onCommit
		s.mu.Unlock()
	}
	if cap(wb.arena) <= 8<<20 {
		*arenaPtr = wb.arena[:0]
		arenaPool.Put(arenaPtr)
	}
	s.writeMu.Unlock()
	if batchErr != nil {
		for i := range results {
			if results[i].err == nil || len(batch[i].extraOps) > 0 {
				results[i].err = batchErr
				results[i].rev = prevRev
			}
		}
	} else {
		for _, fn := range pendingLeases {
			fn()
		}
		if hook != nil {
			for _, pe := range pendingEvents {
				hook(pe.rev, pe.events)
			}
		}
	}

	// Hand off leader baton to next queued waiter before waking followers, so the
	// next wave starts immediately and this leader never stalls for a second fsync.
	s.qMu.Lock()
	var nextLeader *commitReq
	if len(s.q) == 0 {
		s.qRunning = false
	} else {
		nextLeader = s.q[0]
	}
	s.qMu.Unlock()
	if nextLeader != nil {
		nextLeader.done <- commitResult{leader: true}
	}

	var selfRes commitResult
	for i, r := range batch {
		if r == req {
			selfRes = results[i]
		} else {
			r.done <- results[i]
		}
	}
	req.fn = nil
	req.extraOps = nil
	commitReqPool.Put(req)
	return selfRes.resp, selfRes.rev, selfRes.err
}

// BatchOp describes one KV mutation in a Raft CommittedEntries apply batch.
type BatchOp struct {
	Put    *pb.PutRequest
	Delete *pb.DeleteRangeRequest
	Txn    *pb.TxnRequest
}

// BatchResult holds the per-op response, revision, and error from ApplyBatch.
type BatchResult struct {
	Resp any
	Rev  int64
	Err  error
}

// ApplyBatch executes an ordered slice of KV mutations plus extraOps (e.g. r/applied)
// in a single atomic backend.Batch (one fsync), rolling back individual app errors
// or the entire batch on backend I/O error.
func (s *Store) ApplyBatch(ops []BatchOp, extraOps ...storage.WriteOp) ([]BatchResult, error) {
	results := make([]BatchResult, len(ops))
	var pendingEvents []revEvents
	var pendingLeases []func()

	arenaPtr, _ := arenaPool.Get().(*[]byte)
	s.writeMu.Lock()
	s.mu.Lock()
	prevRev := s.rev
	var wb writeBatch
	wb.s = s
	wb.ops = wb.opsBuf[:0]
	wb.arena = (*arenaPtr)[:0]
	runApply := func() {
		wb.ops = wb.ops[:0]
		wb.undos = wb.undos[:0]
		pendingEvents = pendingEvents[:0]
		pendingLeases = pendingLeases[:0]
		for i := range ops {
			wb.mainRev = 0
			wb.subRev = 0
			wb.events = nil
			wb.leaseHooks = nil
			startOp := len(wb.ops)
			startUndo := len(wb.undos)

			var resp any
			var err error
			switch {
			case ops[i].Put != nil:
				resp, err = wb.put(ops[i].Put)
			case ops[i].Delete != nil:
				resp, err = wb.deleteRange(ops[i].Delete)
			case ops[i].Txn != nil:
				resp, err = s.execTxnLocked(&wb, ops[i].Txn)
			}
			if err != nil {
				wb.rollback(startUndo)
				wb.ops = wb.ops[:startOp]
				results[i] = BatchResult{Rev: s.rev, Err: err}
				continue
			}
			rev := s.rev
			if wb.mainRev != 0 {
				s.rev = wb.mainRev
				rev = wb.mainRev
			}
			results[i] = BatchResult{Resp: resp, Rev: rev}
			if len(wb.events) > 0 {
				pendingEvents = append(pendingEvents, revEvents{rev: rev, events: wb.events})
			}
			if len(wb.leaseHooks) > 0 {
				pendingLeases = append(pendingLeases, wb.leaseHooks...)
			}
		}
	}
	runApply()
	if len(extraOps) > 0 {
		wb.ops = append(wb.ops, extraOps...)
	}

	var batchErr error
	var hook func(int64, []Event)
	if len(wb.ops) > 0 {
		if s.rev != prevRev {
			binary.LittleEndian.PutUint64(wb.revMetaBuf[:], uint64(s.rev))
			wb.ops = append(wb.ops, storage.WriteOp{
				Type:  storage.OpPut,
				Key:   keyMetaRev,
				Value: wb.revMetaBuf[:],
			})
		}
		wb.rollback(0)
		s.rev = prevRev
		s.mu.Unlock()

		if err := s.commitBatch(wb.ops); err != nil {
			batchErr = &BackendError{Err: err}
		} else {
			s.mu.Lock()
			runApply()
			if snap := s.liveSnap.Load(); snap != nil && s.rev-snap.rev > 1024 {
				s.liveSnap.Store(nil)
			}
			hook = s.onCommit
			s.mu.Unlock()
		}
	} else {
		hook = s.onCommit
		s.mu.Unlock()
	}
	if cap(wb.arena) <= 8<<20 {
		*arenaPtr = wb.arena[:0]
		arenaPool.Put(arenaPtr)
	}
	s.writeMu.Unlock()
	if batchErr != nil {
		for i := range results {
			results[i].Err = batchErr
			results[i].Rev = prevRev
		}
		return results, batchErr
	}
	for _, fn := range pendingLeases {
		fn()
	}
	if hook != nil {
		for _, pe := range pendingEvents {
			hook(pe.rev, pe.events)
		}
	}
	return results, nil
}

// DeleteKeysDistinctRevs atomically deletes every live key in keys within ONE
// backend.Batch fsync while assigning each deleted key its own distinct monotonic
// MVCC revision so resumable watches never drop deletes on shared-lease expiry (#110210).
func (s *Store) DeleteKeysDistinctRevs(keys [][]byte, extraOps ...storage.WriteOp) (int64, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	prevRev := s.rev
	arenaPtr, _ := arenaPool.Get().(*[]byte)
	wb := writeBatch{s: s, arena: (*arenaPtr)[:0]}
	wb.ops = wb.opsBuf[:0]

	var pendingEvents []revEvents
	var pendingLeases []func()
	var probe keyIndex

	for _, rawKey := range keys {
		if len(rawKey) == 0 {
			continue
		}
		probe.key = rawKey
		ki, ok := s.tree.Get(&probe)
		if !ok || ki.latest == nil {
			continue
		}
		prev := ki.latest
		s.rev++
		r := Revision{Main: s.rev, Sub: 0}
		tombKV := &mvccpb.KeyValue{
			Key:         ki.key,
			ModRevision: r.Main,
		}
		wb.ops = append(wb.ops, storage.WriteOp{
			Type:  storage.OpPut,
			Key:   wb.appendRevKey(r),
			Value: wb.appendRecord(tombKV, true),
		})
		if s.hasWatch == nil || s.hasWatch() {
			pendingEvents = append(pendingEvents, revEvents{
				rev: r.Main,
				events: []Event{{
					Type:   mvccpb.DELETE,
					Kv:     tombKV,
					PrevKv: prev,
				}},
			})
		}
		prevMod := ki.modified
		ki.tombstone(r)
		wb.undos = append(wb.undos, undoEntry{ki: ki, prev: prev, prevMod: prevMod, tombstone: true})
		if s.onLease != nil && prev.Lease != 0 {
			k := ki.key
			ol := prev.Lease
			pendingLeases = append(pendingLeases, func() {
				s.onLease(k, ol, 0)
			})
		}
	}

	if len(extraOps) > 0 {
		wb.ops = append(wb.ops, extraOps...)
	}
	var batchErr error
	if len(wb.ops) > 0 {
		if s.rev != prevRev {
			binary.LittleEndian.PutUint64(wb.revMetaBuf[:], uint64(s.rev))
			wb.ops = append(wb.ops, storage.WriteOp{
				Type:  storage.OpPut,
				Key:   keyMetaRev,
				Value: wb.revMetaBuf[:],
			})
		}
		if err := s.commitBatch(wb.ops); err != nil {
			batchErr = &BackendError{Err: err}
			wb.rollback(0)
			s.rev = prevRev
		} else if snap := s.liveSnap.Load(); snap != nil && s.rev-snap.rev > 1024 {
			s.liveSnap.Store(nil)
		}
	}
	finalRev := s.rev
	hook := s.onCommit
	if cap(wb.arena) <= 8<<20 {
		*arenaPtr = wb.arena[:0]
		arenaPool.Put(arenaPtr)
	}
	s.mu.Unlock()

	if batchErr != nil {
		return prevRev, batchErr
	}
	for _, fn := range pendingLeases {
		fn()
	}
	if hook != nil {
		for _, pe := range pendingEvents {
			hook(pe.rev, pe.events)
		}
	}
	return finalRev, nil
}

// Put executes a single PutRequest atomically.
func (s *Store) Put(req *pb.PutRequest) (*pb.PutResponse, int64, error) {
	return s.PutWithOp(req, nil)
}

// PutWithOp executes PutRequest and atomically commits an optional metadata op in the same batch.
func (s *Store) PutWithOp(req *pb.PutRequest, extraOp *storage.WriteOp) (*pb.PutResponse, int64, error) {
	var extras []storage.WriteOp
	if extraOp != nil {
		extras = []storage.WriteOp{*extraOp}
	}
	resp, rev, err := s.execWrite(extras, func(wb *writeBatch) (any, error) {
		return wb.put(req)
	})
	if err != nil {
		return nil, rev, err
	}
	out, _ := resp.(*pb.PutResponse)
	return out, rev, nil
}

// DeleteRange executes a single DeleteRangeRequest atomically.
func (s *Store) DeleteRange(req *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, int64, error) {
	return s.DeleteRangeWithOp(req, nil)
}

// DeleteRangeWithOp executes DeleteRangeRequest and atomically commits an optional metadata op.
func (s *Store) DeleteRangeWithOp(req *pb.DeleteRangeRequest, extraOp *storage.WriteOp) (*pb.DeleteRangeResponse, int64, error) {
	var extras []storage.WriteOp
	if extraOp != nil {
		extras = []storage.WriteOp{*extraOp}
	}
	resp, rev, err := s.execWrite(extras, func(wb *writeBatch) (any, error) {
		return wb.deleteRange(req)
	})
	if err != nil {
		return nil, rev, err
	}
	out, _ := resp.(*pb.DeleteRangeResponse)
	return out, rev, nil
}

// IsReadOnlyTxn reports whether every op in req (including nested Txns) is a Range read.
func IsReadOnlyTxn(req *pb.TxnRequest) bool {
	if req == nil {
		return true
	}
	for _, op := range req.Success {
		if !isReadOnlyOp(op) {
			return false
		}
	}
	for _, op := range req.Failure {
		if !isReadOnlyOp(op) {
			return false
		}
	}
	return true
}

func isReadOnlyOp(op *pb.RequestOp) bool {
	if op == nil {
		return false
	}
	switch r := op.Request.(type) {
	case *pb.RequestOp_RequestRange:
		return true
	case *pb.RequestOp_RequestTxn:
		return r.RequestTxn != nil && IsReadOnlyTxn(r.RequestTxn)
	default:
		return false
	}
}

// Txn executes a (possibly nested) atomic etcd v3 transaction.
func (s *Store) Txn(req *pb.TxnRequest) (*pb.TxnResponse, int64, error) {
	if IsReadOnlyTxn(req) {
		s.mu.RLock()
		defer s.mu.RUnlock()
		resp, err := s.execTxnLocked(nil, req)
		return resp, s.rev, err
	}
	return s.TxnWithOps(req)
}

// TxnWithOp executes TxnRequest and atomically commits an optional metadata op.
func (s *Store) TxnWithOp(req *pb.TxnRequest, extraOp *storage.WriteOp) (*pb.TxnResponse, int64, error) {
	if extraOp == nil {
		return s.TxnWithOps(req)
	}
	return s.TxnWithOps(req, *extraOp)
}

// TxnWithOps executes TxnRequest and atomically commits extraOps in the exact same backend batch.
func (s *Store) TxnWithOps(req *pb.TxnRequest, extraOps ...storage.WriteOp) (*pb.TxnResponse, int64, error) {
	resp, rev, err := s.execWrite(extraOps, func(wb *writeBatch) (any, error) {
		return s.execTxnLocked(wb, req)
	})
	if err != nil {
		return nil, rev, err
	}
	out, _ := resp.(*pb.TxnResponse)
	return out, rev, nil
}
func (s *Store) execTxnLocked(wb *writeBatch, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	ok := true
	if wb != nil {
		wb.hintKI = nil
	}
	for _, cmp := range req.Compare {
		if !s.evalCompareLocked(wb, cmp) {
			ok = false
			break
		}
	}
	ops := req.Success
	if !ok {
		ops = req.Failure
	}
	resps := make([]*pb.ResponseOp, len(ops))
	for i, op := range ops {
		switch r := op.Request.(type) {
		case *pb.RequestOp_RequestRange:
			rr, err := s.rangeLocked(r.RequestRange)
			if err != nil {
				return nil, err
			}
			resps[i] = &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{ResponseRange: rr}}
		case *pb.RequestOp_RequestPut:
			pr, err := wb.put(r.RequestPut)
			if err != nil {
				return nil, err
			}
			resps[i] = &pb.ResponseOp{Response: &pb.ResponseOp_ResponsePut{ResponsePut: pr}}
		case *pb.RequestOp_RequestDeleteRange:
			dr, err := wb.deleteRange(r.RequestDeleteRange)
			if err != nil {
				return nil, err
			}
			resps[i] = &pb.ResponseOp{Response: &pb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: dr}}
		case *pb.RequestOp_RequestTxn:
			tr, err := s.execTxnLocked(wb, r.RequestTxn)
			if err != nil {
				return nil, err
			}
			resps[i] = &pb.ResponseOp{Response: &pb.ResponseOp_ResponseTxn{ResponseTxn: tr}}
		default:
			return nil, errors.New("mvcc: unsupported txn op")
		}
	}
	return &pb.TxnResponse{
		Succeeded: ok,
		Responses: resps,
	}, nil
}

func (s *Store) evalCompareLocked(wb *writeBatch, c *pb.Compare) bool {
	start, end, single := normalizeRange(c.Key, c.RangeEnd)
	if single {
		var kv *mvccpb.KeyValue
		var probe keyIndex
		probe.key = start
		if ki, ok := s.tree.Get(&probe); ok {
			kv = ki.latest
			if wb != nil {
				wb.hintKI = ki
			}
		}
		return compareKV(c, kv)
	}
	matched := true
	seen := false
	visit := func(ki *keyIndex) bool {
		if len(end) > 0 && bytes.Compare(ki.key, end) >= 0 {
			return false
		}
		if ki.latest == nil {
			return true
		}
		seen = true
		if !compareKV(c, ki.latest) {
			matched = false
			return false
		}
		return true
	}
	if len(start) == 0 {
		s.tree.Ascend(visit)
	} else {
		s.tree.AscendGreaterOrEqual(&keyIndex{key: start}, visit)
	}
	if !seen {
		return compareKV(c, nil)
	}
	return matched
}

func compareKV(c *pb.Compare, kv *mvccpb.KeyValue) bool {
	var cmp int
	switch c.Target {
	case pb.Compare_VERSION:
		var got int64
		if kv != nil {
			got = kv.Version
		}
		cmp = cmpInt64(got, c.GetVersion())
	case pb.Compare_CREATE:
		var got int64
		if kv != nil {
			got = kv.CreateRevision
		}
		cmp = cmpInt64(got, c.GetCreateRevision())
	case pb.Compare_MOD:
		var got int64
		if kv != nil {
			got = kv.ModRevision
		}
		cmp = cmpInt64(got, c.GetModRevision())
	case pb.Compare_LEASE:
		var got int64
		if kv != nil {
			got = kv.Lease
		}
		cmp = cmpInt64(got, c.GetLease())
	case pb.Compare_VALUE:
		if kv == nil {
			// Missing key does not match any value comparison except NOT_EQUAL.
			return c.Result == pb.Compare_NOT_EQUAL
		}
		cmp = bytes.Compare(kv.Value, c.GetValue())
	}
	switch c.Result {
	case pb.Compare_EQUAL:
		return cmp == 0
	case pb.Compare_GREATER:
		return cmp > 0
	case pb.Compare_LESS:
		return cmp < 0
	case pb.Compare_NOT_EQUAL:
		return cmp != 0
	}
	return false
}

// Compact discards all historical revisions strictly prior to rev.
func (s *Store) Compact(rev int64) (int64, error) {
	return s.CompactWithOp(rev, nil)
}

// CompactWithOp discards revisions strictly prior to rev and atomically commits extraOp.
func (s *Store) CompactWithOp(rev int64, extraOp *storage.WriteOp) (int64, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	persistExtra := func() error {
		if extraOp == nil {
			return nil
		}
		if err := s.commitBatch([]storage.WriteOp{*extraOp}); err != nil {
			return &BackendError{Err: err}
		}
		return nil
	}

	s.mu.Lock()
	curRev := s.rev
	curCompact := s.compactRev
	if rev > curRev {
		s.mu.Unlock()
		if berr := persistExtra(); berr != nil {
			return curRev, berr
		}
		return curRev, rpctypes.ErrFutureRev
	}
	if rev < curCompact {
		s.mu.Unlock()
		if berr := persistExtra(); berr != nil {
			return curRev, berr
		}
		return curRev, rpctypes.ErrCompacted
	}
	if rev == curCompact {
		s.mu.Unlock()
		if berr := persistExtra(); berr != nil {
			return curRev, berr
		}
		return curRev, nil
	}

	// Unlike a Put, this batch deletes records that readers of the old
	// index still need. Keep readers out through commit and publication:
	// exposing rev before a failed batch would report a false ErrCompacted.
	defer s.mu.Unlock()
	var ops []storage.WriteOp
	s.tree.Ascend(func(ki *keyIndex) bool {
		for _, r := range ki.compactPlan(rev) {
			ops = append(ops, storage.WriteOp{
				Type: storage.OpDelete,
				Key:  encodeRevKey(r),
			})
		}
		return true
	})

	ops = append(ops,
		storage.WriteOp{
			Type:  storage.OpPut,
			Key:   keyMetaCompact,
			Value: encodeInt64(rev),
		},
		storage.WriteOp{
			Type:  storage.OpPut,
			Key:   keyMetaRev,
			Value: encodeInt64(curRev),
		},
	)
	if extraOp != nil {
		ops = append(ops, *extraOp)
	}
	if err := s.commitBatch(ops); err != nil {
		return curRev, &BackendError{Err: err}
	}

	s.compactRev = rev
	var emptyKeys []*keyIndex
	s.tree.Ascend(func(ki *keyIndex) bool {
		if _, empty := ki.compact(rev); empty {
			emptyKeys = append(emptyKeys, ki)
		}
		return true
	})
	for _, ki := range emptyKeys {
		s.tree.Delete(ki)
	}
	s.liveSnap.Store(nil)
	return curRev, nil
}

// ScanHistory replays committed events in [startRev, curRev] matching [start, end).
func (s *Store) ScanHistory(startRev int64, key, rangeEnd []byte, prevKV bool) ([]Event, int64, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if startRev < s.compactRev {
		return nil, s.rev, s.compactRev, rpctypes.ErrCompacted
	}
	startKey, endKey, single := normalizeRange(key, rangeEnd)
	scanStart := encodeRevKey(Revision{Main: startRev, Sub: 0})
	var events []Event
	err := s.backend.Scan(scanStart, prefixMVCCEnd, 0, func(k, v []byte) bool {
		r, ok := decodeRevKey(k)
		if !ok || r.Main > s.rev {
			return false
		}
		kv, tomb, err := decodeRecord(v)
		if err != nil {
			return true
		}
		if single {
			if !bytes.Equal(kv.Key, startKey) {
				return true
			}
		} else {
			if len(startKey) > 0 && bytes.Compare(kv.Key, startKey) < 0 {
				return true
			}
			if len(endKey) > 0 && bytes.Compare(kv.Key, endKey) >= 0 {
				return true
			}
		}
		ev := Event{
			Type: mvccpb.PUT,
			Kv:   kv,
		}
		if tomb {
			ev.Type = mvccpb.DELETE
		}
		if prevKV && r.Main > 1 {
			if ki, ok := s.tree.Get(&keyIndex{key: kv.Key}); ok {
				if p, err := s.getAtLocked(ki, r.Main-1); err == nil {
					ev.PrevKv = p
				}
			}
		}
		events = append(events, ev)
		return true
	})
	return events, s.rev, s.compactRev, err
}

// HashKV computes a deterministic CRC32 hash of all live key-value pairs at rev.
func (s *Store) HashKV(rev int64) (hash uint32, curRev int64, compactRev int64, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	atRev := rev
	if atRev <= 0 {
		atRev = s.rev
	} else if atRev > s.rev {
		return 0, s.rev, s.compactRev, rpctypes.ErrFutureRev
	} else if atRev < s.compactRev {
		return 0, s.rev, s.compactRev, rpctypes.ErrCompacted
	}
	h := crc32.New(crc32.MakeTable(crc32.Castagnoli))
	var hdr [32]byte
	s.tree.Ascend(func(ki *keyIndex) bool {
		kv, gerr := s.getAtLocked(ki, atRev)
		if gerr != nil {
			err = gerr
			return false
		}
		if kv == nil {
			return true
		}
		binary.LittleEndian.PutUint64(hdr[0:8], uint64(kv.CreateRevision))
		binary.LittleEndian.PutUint64(hdr[8:16], uint64(kv.ModRevision))
		binary.LittleEndian.PutUint64(hdr[16:24], uint64(kv.Version))
		binary.LittleEndian.PutUint64(hdr[24:32], uint64(kv.Lease))
		_, _ = h.Write(hdr[:])
		_, _ = h.Write(kv.Key)
		_, _ = h.Write(kv.Value)
		return true
	})
	if err != nil {
		return 0, s.rev, s.compactRev, err
	}
	sum := h.Sum32()
	if sum == 0 {
		sum = 1 // etcd non-zero hash convention
	}
	return sum, s.rev, s.compactRev, nil
}

// VerifyAll scans every persisted MVCC record and verifies its CRC32C checksum and framing.
func (s *Store) VerifyAll() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var corruptErr error
	err := s.backend.Scan(prefixMVCC, prefixMVCCEnd, 0, func(k, v []byte) bool {
		if _, ok := decodeRevKey(k); !ok {
			return true
		}
		if _, _, derr := decodeRecord(v); derr != nil {
			corruptErr = derr
			return false
		}
		return true
	})
	if corruptErr != nil {
		return corruptErr
	}
	return err
}

// Snapshot streams a full backend snapshot.
func (s *Store) Snapshot(w io.Writer) error {
	if snapBe, ok := s.backend.(storage.Snapshotter); ok {
		s.mu.RLock()
		sh, err := snapBe.NewSnapshot()
		s.mu.RUnlock()
		if err != nil {
			return err
		}
		defer sh.Close()
		return sh.Stream(w)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.backend.Snapshot(w)
}

// ForEachLive visits every currently live KeyValue in key order.
func (s *Store) ForEachLive(fn func(kv *mvccpb.KeyValue)) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	s.tree.Ascend(func(ki *keyIndex) bool {
		if ki.latest != nil {
			fn(ki.latest)
		}
		return true
	})
}

// SnapshotMVCC streams all state-machine keys (MVCC m/*, x/*, leases l/*, auth a/*)
// in [klen][vlen][k][v] format while excluding peer-local Raft metadata (r/*).
func (s *Store) SnapshotMVCC(w io.Writer) error {
	if snapBe, ok := s.backend.(storage.Snapshotter); ok {
		s.mu.RLock()
		sh, err := snapBe.NewSnapshot()
		s.mu.RUnlock()
		if err != nil {
			return err
		}
		defer sh.Close()
		return StreamSnapshotHandle(sh, w)
	}
	pr, pw := io.Pipe()
	go func() {
		s.mu.RLock()
		err := s.backend.Snapshot(pw)
		s.mu.RUnlock()
		_ = pw.CloseWithError(err)
	}()
	return compressFilteredSnapshot(pr, w)
}

// StreamSnapshotHandle streams an already-captured O(1) SnapshotHandle into w
// as a gzip.BestSpeed compressed stream excluding peer-local Raft keys (r/*).
func StreamSnapshotHandle(sh storage.SnapshotHandle, w io.Writer) error {
	pr, pw := io.Pipe()
	go func() {
		err := sh.Stream(pw)
		_ = pw.CloseWithError(err)
	}()
	return compressFilteredSnapshot(pr, w)
}

func compressFilteredSnapshot(pr *io.PipeReader, w io.Writer) error {
	gw, err := gzip.NewWriterLevel(w, gzip.BestSpeed)
	if err != nil {
		_ = pr.Close()
		return err
	}

	var hdr [8]byte
	var kvBuf []byte
	for {
		_, err := io.ReadFull(pr, hdr[:])
		if err == io.EOF {
			break
		}
		if err != nil {
			_ = gw.Close()
			_ = pr.Close()
			return fmt.Errorf("mvcc snapshot hdr: %w", err)
		}
		klen := int(binary.LittleEndian.Uint32(hdr[0:4]))
		vlen := int(binary.LittleEndian.Uint32(hdr[4:8]))
		need := klen + vlen
		if cap(kvBuf) < need {
			kvBuf = make([]byte, need)
		} else {
			kvBuf = kvBuf[:need]
		}
		if _, err := io.ReadFull(pr, kvBuf); err != nil {
			_ = gw.Close()
			_ = pr.Close()
			return fmt.Errorf("mvcc snapshot body: %w", err)
		}
		if !bytes.HasPrefix(kvBuf[:klen], []byte("r/")) {
			if _, err := gw.Write(hdr[:]); err != nil {
				_ = gw.Close()
				_ = pr.Close()
				return err
			}
			if _, err := gw.Write(kvBuf); err != nil {
				_ = gw.Close()
				_ = pr.Close()
				return err
			}
		}
	}
	return gw.Close()
}

// RestoreSnapshot atomically replaces MVCC state from a gzip-compressed SnapshotMVCC
// stream and optionally co-commits extraOp in the same batch.
func (s *Store) RestoreSnapshot(r io.Reader, extraOp *storage.WriteOp) error {
	gr, err := gzip.NewReader(r)
	if err != nil {
		return fmt.Errorf("mvcc restore gzip: %w", err)
	}
	defer gr.Close()
	var putOps []storage.WriteOp
	var hdr [8]byte
	for {
		_, err := io.ReadFull(gr, hdr[:])
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("mvcc restore hdr: %w", err)
		}
		klen := binary.LittleEndian.Uint32(hdr[0:4])
		vlen := binary.LittleEndian.Uint32(hdr[4:8])
		k := make([]byte, klen)
		if _, err := io.ReadFull(gr, k); err != nil {
			return fmt.Errorf("mvcc restore key: %w", err)
		}
		var v []byte
		if vlen > 0 {
			v = make([]byte, vlen)
			if _, err := io.ReadFull(gr, v); err != nil {
				return fmt.Errorf("mvcc restore val: %w", err)
			}
		}
		putOps = append(putOps, storage.WriteOp{Type: storage.OpPut, Key: k, Value: v})
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	var ops []storage.WriteOp
	_ = s.backend.Scan(nil, nil, 0, func(k, _ []byte) bool {
		if !bytes.HasPrefix(k, []byte("r/")) {
			ops = append(ops, storage.WriteOp{Type: storage.OpDelete, Key: k})
		}
		return true
	})
	ops = append(ops, putOps...)
	if extraOp != nil {
		ops = append(ops, *extraOp)
	}
	if err := s.backend.Batch(ops); err != nil {
		return &BackendError{Err: err}
	}
	s.tree = btree.NewG[*keyIndex](32, keyIndexLess)
	s.rev = 1
	s.compactRev = 0
	s.liveSnap.Store(nil)
	return s.recover()
}
