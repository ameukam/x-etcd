package server

import (
	"container/heap"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	"github.com/ameukam/x-etcd/internal/api/wire"
	"github.com/ameukam/x-etcd/mvcc"
	"io"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ameukam/x-etcd/storage"
)

var (
	prefixLease    = []byte("l/")
	prefixLeaseEnd = []byte("l0")
)

type leaseRecord struct {
	ID         int64     `json:"id"`
	TTL        int64     `json:"ttl"`
	ExpiryUnix int64     `json:"expiry_unix"`
	expiry     time.Time `json:"-"`
	heapIdx    int       `json:"-"`
	keys       map[string]struct{}
}

// leaseHeap orders active leases by earliest expiry (O(1) peek, O(log N) push/fix/pop).
type leaseHeap []*leaseRecord //nolint:recvcheck // container/heap.Interface requires value Len/Less/Swap and pointer Push/Pop

func (h leaseHeap) Len() int { return len(h) }
func (h leaseHeap) Less(i, j int) bool {
	if h[i].expiry.Equal(h[j].expiry) {
		return h[i].ID < h[j].ID
	}
	return h[i].expiry.Before(h[j].expiry)
}
func (h leaseHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIdx = i
	h[j].heapIdx = j
}
func (h *leaseHeap) Push(x any) {
	rec := x.(*leaseRecord)
	rec.heapIdx = len(*h)
	*h = append(*h, rec)
}
func (h *leaseHeap) Pop() any {
	old := *h
	n := len(old)
	rec := old[n-1]
	old[n-1] = nil
	rec.heapIdx = -1
	*h = old[:n-1]
	return rec
}

type renewResult struct {
	ttl    int64
	err    error
	leader bool
}

type renewReq struct {
	id   int64
	done chan renewResult
}

type leaseManager struct {
	// Raft orders grants, KV batches and revocations in its apply loop.
	// Standalone KV writers share this lock through their post-commit
	// attachment hooks; a revoke must not snapshot keys in the middle.
	applyMu  sync.RWMutex
	mu       sync.RWMutex
	leases   map[int64]*leaseRecord
	expHeap  leaseHeap
	nextID   atomic.Int64
	server   *Server
	rMu      sync.Mutex
	rRunning bool
	rQueue   []renewReq
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

func newLeaseManager(s *Server) (*leaseManager, error) {
	lm := &leaseManager{
		leases: make(map[int64]*leaseRecord),
		server: s,
		stopCh: make(chan struct{}),
	}
	lm.nextID.Store(time.Now().UnixNano() & 0x7fffffff)
	if lm.nextID.Load() < 1 {
		lm.nextID.Store(1)
	}
	if err := lm.recover(); err != nil {
		return nil, err
	}
	return lm, nil
}

func leaseKey(id int64) []byte {
	return []byte(fmt.Sprintf("l/%016x", uint64(id)))
}

func (lm *leaseManager) recover() error {
	now := time.Now()
	if err := lm.server.backend.Scan(prefixLease, prefixLeaseEnd, 0, func(_, v []byte) bool {
		var rec leaseRecord
		if err := json.Unmarshal(v, &rec); err != nil {
			return true
		}
		rec.expiry = time.Unix(0, rec.ExpiryUnix)
		if rec.expiry.Before(now) {
			rec.expiry = now.Add(time.Duration(rec.TTL) * time.Second)
		}
		rec.keys = make(map[string]struct{})
		cp := rec
		cp.heapIdx = len(lm.expHeap)
		lm.leases[cp.ID] = &cp
		lm.expHeap = append(lm.expHeap, &cp)
		if cp.ID >= lm.nextID.Load() {
			lm.nextID.Store(cp.ID + 1)
		}
		return true
	}); err != nil {
		return err
	}
	heap.Init(&lm.expHeap)
	lm.server.store.ForEachLive(func(kv *mvccpb.KeyValue) {
		if kv.Lease != 0 {
			if rec, ok := lm.leases[kv.Lease]; ok {
				rec.keys[string(kv.Key)] = struct{}{}
			}
		}
	})
	return nil
}

func (lm *leaseManager) reload() error {
	lm.mu.Lock()
	clear(lm.leases)
	lm.expHeap = lm.expHeap[:0]
	err := lm.recover()
	lm.mu.Unlock()
	return err
}

// resetExpiries resets all lease TTL deadlines to now+TTL on Raft leader promotion
// (matching etcd's lessor.Promote behavior so kept-alive leases survive failover).
func (lm *leaseManager) resetExpiries() {
	now := time.Now()
	lm.mu.Lock()
	lm.expHeap = lm.expHeap[:0]
	for _, rec := range lm.leases {
		rec.expiry = now.Add(time.Duration(rec.TTL) * time.Second)
		rec.ExpiryUnix = rec.expiry.UnixNano()
		rec.heapIdx = len(lm.expHeap)
		lm.expHeap = append(lm.expHeap, rec)
	}
	heap.Init(&lm.expHeap)
	lm.mu.Unlock()
}

func (lm *leaseManager) start() {
	lm.wg.Add(1)
	go func() {
		defer lm.wg.Done()
		tk := time.NewTicker(100 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-lm.stopCh:
				return
			case now := <-tk.C:
				lm.expireDue(now)
			}
		}
	}()
}

func (lm *leaseManager) stop() {
	close(lm.stopCh)
	lm.wg.Wait()
}

func (lm *leaseManager) expireDue(now time.Time) {
	if lm.server.raft != nil && lm.server.raft.leader.Load() != lm.server.cfg.MemberID {
		return
	}
	lm.mu.Lock()
	var expired []*leaseRecord
	for len(lm.expHeap) > 0 && !now.Before(lm.expHeap[0].expiry) {
		rec := heap.Pop(&lm.expHeap).(*leaseRecord)
		expired = append(expired, rec)
	}
	lm.mu.Unlock()
	for _, rec := range expired {
		// Re-check under lock: a concurrent KeepAlive/renew may have extended
		// expiry and re-pushed this lease while we waited to revoke.
		lm.mu.RLock()
		cur, ok := lm.leases[rec.ID]
		checkNow := now
		if t := time.Now(); t.After(checkNow) {
			checkNow = t
		}
		stillDue := ok && !checkNow.Before(cur.expiry)
		lm.mu.RUnlock()
		if !stillDue {
			continue
		}
		var err error
		if lm.server.raft != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err = lm.server.LeaseRevoke(ctx, &pb.LeaseRevokeRequest{ID: rec.ID})
			cancel()
		} else {
			_, err = lm.revoke(rec.ID, nil)
		}
		if err != nil && !errors.Is(err, rpctypes.ErrLeaseNotFound) {
			// Re-enqueue only if still present, still due, and not already in heap.
			lm.mu.Lock()
			if cur, ok := lm.leases[rec.ID]; ok && cur.heapIdx < 0 {
				heap.Push(&lm.expHeap, cur)
			}
			lm.mu.Unlock()
		}
	}
}

func (lm *leaseManager) exists(id int64) bool {
	lm.mu.RLock()
	_, ok := lm.leases[id]
	lm.mu.RUnlock()
	return ok
}

func (lm *leaseManager) OnKeyLeaseChange(key []byte, oldLease, newLease int64) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	k := string(key)
	if oldLease != 0 {
		if rec, ok := lm.leases[oldLease]; ok {
			delete(rec.keys, k)
		}
	}
	if newLease != 0 {
		if rec, ok := lm.leases[newLease]; ok {
			rec.keys[k] = struct{}{}
		}
	}
}

func (lm *leaseManager) grant(id, ttl int64, extraOp *storage.WriteOp) (*leaseRecord, error) {
	if lm.server.raft == nil {
		lm.applyMu.Lock()
		defer lm.applyMu.Unlock()
	}
	if ttl <= 0 {
		ttl = 1
	}
	if ttl > 9000000000 {
		if extraOp != nil {
			if err := lm.server.backend.Batch([]storage.WriteOp{*extraOp}); err != nil {
				return nil, &mvcc.BackendError{Err: err}
			}
		}
		return nil, rpctypes.ErrLeaseTTLTooLarge
	}
	if id == 0 {
		id = lm.nextID.Add(1)
	}
	lm.mu.Lock()
	if _, exists := lm.leases[id]; exists {
		lm.mu.Unlock()
		if extraOp != nil {
			if err := lm.server.backend.Batch([]storage.WriteOp{*extraOp}); err != nil {
				return nil, &mvcc.BackendError{Err: err}
			}
		}
		return nil, rpctypes.ErrLeaseExist
	}
	exp := time.Now().Add(time.Duration(ttl) * time.Second)
	rec := &leaseRecord{
		ID:         id,
		TTL:        ttl,
		ExpiryUnix: exp.UnixNano(),
		expiry:     exp,
		keys:       make(map[string]struct{}),
	}
	raw, _ := json.Marshal(rec)
	ops := []storage.WriteOp{{
		Type:  storage.OpPut,
		Key:   leaseKey(id),
		Value: raw,
	}}
	if extraOp != nil {
		ops = append(ops, *extraOp)
	}
	if err := lm.server.backend.Batch(ops); err != nil {
		lm.mu.Unlock()
		return nil, &mvcc.BackendError{Err: err}
	}
	lm.leases[id] = rec
	heap.Push(&lm.expHeap, rec)
	if id >= lm.nextID.Load() {
		lm.nextID.Store(id + 1)
	}
	lm.mu.Unlock()
	return rec, nil
}

func (lm *leaseManager) revoke(id int64, extraOp *storage.WriteOp) (int64, error) {
	if lm.server.raft == nil {
		lm.applyMu.Lock()
		defer lm.applyMu.Unlock()
	}
	lm.mu.Lock()
	rec, ok := lm.leases[id]
	if !ok {
		lm.mu.Unlock()
		if extraOp != nil {
			if err := lm.server.backend.Batch([]storage.WriteOp{*extraOp}); err != nil {
				return lm.server.store.Rev(), &mvcc.BackendError{Err: err}
			}
		}
		return lm.server.store.Rev(), rpctypes.ErrLeaseNotFound
	}
	keys := make([]string, 0, len(rec.keys))
	for k := range rec.keys {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	lm.mu.Unlock()

	extraOps := []storage.WriteOp{{
		Type: storage.OpDelete,
		Key:  leaseKey(id),
	}}
	if extraOp != nil {
		extraOps = append(extraOps, *extraOp)
	}

	var rev int64
	if len(keys) == 0 {
		if err := lm.server.backend.Batch(extraOps); err != nil {
			return lm.server.store.Rev(), &mvcc.BackendError{Err: err}
		}
		rev = lm.server.store.Rev()
	} else if lm.server.FeatureEnabled("DistinctLeaseExpiryRevs") {
		// Atomically delete all attached keys + lease record + r/applied in ONE backend batch,
		// assigning each key its own distinct monotonic MVCC revision (#110210).
		keyBytes := make([][]byte, len(keys))
		for i, k := range keys {
			keyBytes[i] = []byte(k)
		}
		var err error
		rev, err = lm.server.store.DeleteKeysDistinctRevs(keyBytes, extraOps...)
		if err != nil {
			return rev, err
		}
	} else {
		ops := make([]*pb.RequestOp, len(keys))
		for i, k := range keys {
			ops[i] = &pb.RequestOp{
				Request: &pb.RequestOp_RequestDeleteRange{
					RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte(k)},
				},
			}
		}
		var err error
		_, rev, err = lm.server.store.TxnWithOps(&pb.TxnRequest{Success: ops}, extraOps...)
		if err != nil {
			return rev, err
		}
	}

	lm.mu.Lock()
	if cur, ok := lm.leases[id]; ok {
		if cur.heapIdx >= 0 && cur.heapIdx < len(lm.expHeap) {
			heap.Remove(&lm.expHeap, cur.heapIdx)
		}
		delete(lm.leases, id)
	}
	lm.mu.Unlock()
	return rev, nil
}

func (lm *leaseManager) renew(id int64, extraOp *storage.WriteOp) (int64, error) {
	ttls, err := lm.renewBatch([]int64{id}, extraOp)
	if err != nil {
		return 0, err
	}
	if ttls[0] <= 0 {
		return 0, rpctypes.ErrLeaseNotFound
	}
	return ttls[0], nil
}

func (lm *leaseManager) renewBatch(ids []int64, extraOp *storage.WriteOp) ([]int64, error) {
	now := time.Now()
	ttls := make([]int64, len(ids))
	lm.mu.Lock()
	for i, id := range ids {
		if rec, ok := lm.leases[id]; ok {
			rec.expiry = now.Add(time.Duration(rec.TTL) * time.Second)
			rec.ExpiryUnix = rec.expiry.UnixNano()
			if rec.heapIdx >= 0 && rec.heapIdx < len(lm.expHeap) {
				heap.Fix(&lm.expHeap, rec.heapIdx)
			} else {
				heap.Push(&lm.expHeap, rec)
			}
			ttls[i] = rec.TTL
		}
	}
	lm.mu.Unlock()
	if extraOp != nil {
		if err := lm.server.backend.Batch([]storage.WriteOp{*extraOp}); err != nil {
			return nil, &mvcc.BackendError{Err: err}
		}
	}
	return ttls, nil
}

// renewRaft coalesces concurrent LeaseKeepAlive renewals into a single Raft proposal
// (up to 512 lease IDs per fsync) using baton-passing so no stream ever stalls for a second batch.
func (lm *leaseManager) renewRaft(_ context.Context, id int64) (int64, error) {
	req := renewReq{id: id, done: make(chan renewResult, 1)}
	lm.rMu.Lock()
	lm.rQueue = append(lm.rQueue, req)
	if lm.rRunning {
		lm.rMu.Unlock()
		// Always receive req.done (bounded by leader's 2s propose timeout) so a
		// disconnecting client never drops a handed-off leader baton.
		res := <-req.done
		if !res.leader {
			return res.ttl, res.err
		}
		// Handed leader baton: req is rQueue[0] and rRunning remains true.
	} else {
		lm.rRunning = true
		lm.rMu.Unlock()
	}

	lm.rMu.Lock()
	batch := lm.rQueue
	if len(batch) > 512 {
		batch = lm.rQueue[:512]
		lm.rQueue = lm.rQueue[512:]
	} else {
		lm.rQueue = nil
	}
	lm.rMu.Unlock()

	ids := make([]int64, len(batch))
	for i, r := range batch {
		ids[i] = r.id
	}
	raw, err := json.Marshal(ids)
	var ttls []int64
	if err == nil {
		// Coalesced batch outlives any single caller's ctx; bound by 2s propose timeout.
		propCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		var res applyResult
		res, err = lm.server.raft.propose(propCtx, raftOpLeaseRenew, raw) //nolint:contextcheck // coalesced batch uses detached 2s timeout
		cancel()
		if err == nil {
			ttls = res.resp.([]int64)
		}
	}

	// Hand off leader baton before waking followers so next batch starts immediately.
	lm.rMu.Lock()
	var nextLeader chan renewResult
	if len(lm.rQueue) == 0 {
		lm.rRunning = false
	} else {
		nextLeader = lm.rQueue[0].done
	}
	lm.rMu.Unlock()
	if nextLeader != nil {
		nextLeader <- renewResult{leader: true}
	}

	var selfRes renewResult
	for i, r := range batch {
		var rr renewResult
		if err != nil {
			rr.err = err
		} else if ttls[i] <= 0 {
			rr.err = rpctypes.ErrLeaseNotFound
		} else {
			rr.ttl = ttls[i]
		}
		if r.done == req.done {
			selfRes = rr
		} else {
			r.done <- rr
		}
	}
	return selfRes.ttl, selfRes.err
}

func (s *Server) LeaseGrant(ctx context.Context, req *pb.LeaseGrantRequest) (*pb.LeaseGrantResponse, error) {
	if s.raft != nil {
		id := req.ID
		if id == 0 {
			id = s.leases.nextID.Add(1)
		}
		propReq := &pb.LeaseGrantRequest{ID: id, TTL: req.TTL}
		raw, err := wire.Marshal(propReq)
		if err != nil {
			return nil, err
		}
		res, err := s.raft.propose(ctx, raftOpLeaseGrant, raw)
		if err != nil {
			return nil, err
		}
		rec := res.resp.(*leaseRecord)
		return &pb.LeaseGrantResponse{
			Header: s.header(res.rev),
			ID:     rec.ID,
			TTL:    rec.TTL,
		}, nil
	}
	rec, err := s.leases.grant(req.ID, req.TTL, nil)
	if err != nil {
		return nil, err
	}
	return &pb.LeaseGrantResponse{
		Header: s.header(s.store.Rev()),
		ID:     rec.ID,
		TTL:    rec.TTL,
	}, nil
}

func (s *Server) LeaseRevoke(ctx context.Context, req *pb.LeaseRevokeRequest) (*pb.LeaseRevokeResponse, error) {
	if s.raft != nil {
		raw, err := wire.Marshal(req)
		if err != nil {
			return nil, err
		}
		res, err := s.raft.propose(ctx, raftOpLeaseRevoke, raw)
		if err != nil {
			return nil, err
		}
		return &pb.LeaseRevokeResponse{Header: s.header(res.rev)}, nil
	}
	rev, err := s.leases.revoke(req.ID, nil)
	if err != nil {
		return nil, err
	}
	return &pb.LeaseRevokeResponse{Header: s.header(rev)}, nil
}

func (s *Server) LeaseKeepAlive(stream pb.Lease_LeaseKeepAliveServer) error {
	type recvRes struct {
		req *pb.LeaseKeepAliveRequest
		err error
	}
	done := make(chan struct{})
	defer close(done)
	recvCh := make(chan recvRes, 1)
	go func() {
		for {
			req, err := stream.Recv()
			select {
			case recvCh <- recvRes{req: req, err: err}:
				if err != nil {
					return
				}
			case <-done:
				return
			}
		}
	}()
	for {
		var req *pb.LeaseKeepAliveRequest
		var err error
		select {
		case <-s.leases.stopCh:
			return nil
		case rr := <-recvCh:
			req, err = rr.req, rr.err
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		var ttl int64
		var rerr error
		if s.raft != nil {
			ttl, rerr = s.leases.renewRaft(stream.Context(), req.ID)
		} else {
			ttl, rerr = s.leases.renew(req.ID, nil)
		}
		if rerr != nil {
			if errors.Is(rerr, rpctypes.ErrLeaseNotFound) {
				if err := stream.Send(&pb.LeaseKeepAliveResponse{
					Header: s.header(s.store.Rev()),
					ID:     req.ID,
					TTL:    0,
				}); err != nil {
					return err
				}
				continue
			}
			return rerr
		}
		if err := stream.Send(&pb.LeaseKeepAliveResponse{
			Header: s.header(s.store.Rev()),
			ID:     req.ID,
			TTL:    ttl,
		}); err != nil {
			return err
		}
	}
}

func (s *Server) LeaseTimeToLive(ctx context.Context, req *pb.LeaseTimeToLiveRequest) (*pb.LeaseTimeToLiveResponse, error) {
	s.leases.mu.RLock()
	rec, ok := s.leases.leases[req.ID]
	if !ok {
		s.leases.mu.RUnlock()
		return &pb.LeaseTimeToLiveResponse{
			Header: s.header(s.store.Rev()),
			ID:     req.ID,
			TTL:    -1,
		}, nil
	}
	rem := int64(math.Ceil(time.Until(rec.expiry).Seconds()))
	if rem < 0 {
		rem = 0
	}
	granted := rec.TTL
	var keys [][]byte
	if req.Keys {
		keys = make([][]byte, 0, len(rec.keys))
		for k := range rec.keys {
			keys = append(keys, []byte(k))
		}
		sort.Slice(keys, func(i, j int) bool { return string(keys[i]) < string(keys[j]) })
	}
	s.leases.mu.RUnlock()

	return &pb.LeaseTimeToLiveResponse{
		Header:     s.header(s.store.Rev()),
		ID:         req.ID,
		TTL:        rem,
		GrantedTTL: granted,
		Keys:       keys,
	}, nil
}

func (s *Server) LeaseLeases(ctx context.Context, req *pb.LeaseLeasesRequest) (*pb.LeaseLeasesResponse, error) {
	s.leases.mu.RLock()
	items := make([]*pb.LeaseStatus, 0, len(s.leases.leases))
	for id := range s.leases.leases {
		items = append(items, &pb.LeaseStatus{ID: id})
	}
	s.leases.mu.RUnlock()
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return &pb.LeaseLeasesResponse{
		Header: s.header(s.store.Rev()),
		Leases: items,
	}, nil
}
