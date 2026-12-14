package server

import (
	"bytes"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"

	"github.com/ameukam/x-etcd/mvcc"
)

type watchRangeKey struct {
	start string
	end   string
}

type rangeBucket struct {
	key      []byte
	rangeEnd []byte
	subs     []*watchSub
}

func (b *rangeBucket) matchesKey(k []byte) bool {
	if len(b.key) > 0 && bytes.Compare(k, b.key) < 0 {
		return false
	}
	if len(b.rangeEnd) > 0 && bytes.Compare(k, b.rangeEnd) >= 0 {
		return false
	}
	return true
}

type watchStream struct {
	outCh chan []*pb.WatchResponse
	done  chan struct{}
}

const (
	defaultMaxWatchRespBytes  = 1536 * 1024 // 1.5 MiB default fragmentation threshold
	defaultProgressNotifyIntv = 10 * time.Minute
)

func (ws *watchStream) sendOne(resp *pb.WatchResponse) {
	ws.sendBatch([]*pb.WatchResponse{resp})
}

func (ws *watchStream) sendBatch(batch []*pb.WatchResponse) {
	if len(batch) == 0 {
		return
	}
	select {
	case ws.outCh <- batch:
	case <-ws.done:
	}
}

// trySendBatch enqueues batch without blocking; returns false if the consumer is backed up or closed.
func (ws *watchStream) trySendBatch(batch []*pb.WatchResponse) bool {
	if len(batch) == 0 {
		return true
	}
	select {
	case <-ws.done:
		return false
	default:
	}
	select {
	case ws.outCh <- batch:
		return true
	case <-ws.done:
		return false
	default:
		return false
	}
}

func (ws *watchStream) isClosed() bool {
	select {
	case <-ws.done:
		return true
	default:
		return false
	}
}

type watchSub struct {
	id             int64
	key            []byte
	rangeEnd       []byte
	origKey        []byte
	origRangeEnd   []byte
	single         bool
	prevKV         bool
	noPut          bool
	noDelete       bool
	progressNotify bool
	bucketKey      watchRangeKey

	lastSentRev atomic.Int64
	unsynced    atomic.Bool
	canceled    atomic.Bool
	stream      *watchStream
}

type watchNotify struct {
	rev    int64
	events []mvcc.Event
}

type watchDispatchItem struct {
	sub *watchSub
	rev int64
	evs []*mvccpb.Event
}

type watchHub struct {
	mu                sync.RWMutex
	nextID            atomic.Int64
	exact             map[string][]*watchSub
	rangeBuckets      map[watchRangeKey]*rangeBucket
	allByID           map[int64]*watchSub
	hasWatchers       atomic.Bool
	lastDispatchedRev atomic.Int64
	notifyCh          chan watchNotify

	unsyncedMu   sync.Mutex
	unsynced     map[int64]*watchSub
	unsyncedWake chan struct{}

	maxRespBytes int
	progressIntv time.Duration
	// Scratch maps owned exclusively by the single watchHub.start() dispatcher goroutine.
	singleResps map[*watchStream][]*pb.WatchResponse
	singleSubs  map[*watchStream][]*watchSub

	stopCh chan struct{}
	wg     sync.WaitGroup
	server *Server
}

func newWatchHub(s *Server) *watchHub {
	maxBytes := s.cfg.MaxWatchResponseBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxWatchRespBytes
	}
	progIntv := s.cfg.ProgressNotifyInterval
	if progIntv == 0 {
		progIntv = defaultProgressNotifyIntv
	}
	return &watchHub{
		exact:        make(map[string][]*watchSub),
		rangeBuckets: make(map[watchRangeKey]*rangeBucket),
		allByID:      make(map[int64]*watchSub),
		notifyCh:     make(chan watchNotify, 2048),
		unsynced:     make(map[int64]*watchSub),
		unsyncedWake: make(chan struct{}, 1),
		maxRespBytes: maxBytes,
		progressIntv: progIntv,
		singleResps:  make(map[*watchStream][]*pb.WatchResponse, 16),
		singleSubs:   make(map[*watchStream][]*watchSub, 16),
		stopCh:       make(chan struct{}),
		server:       s,
	}
}

func (h *watchHub) Count() int {
	h.mu.RLock()
	n := len(h.allByID)
	h.mu.RUnlock()
	return n
}

func (h *watchHub) UnsyncedCount() int {
	h.unsyncedMu.Lock()
	n := len(h.unsynced)
	h.unsyncedMu.Unlock()
	return n
}

func (h *watchHub) start() {
	h.wg.Add(2)
	go func() {
		defer h.wg.Done()
		batchBuf := make([]watchNotify, 0, 64)
		for {
			select {
			case <-h.stopCh:
				return
			case n := <-h.notifyCh:
				if len(h.notifyCh) == 0 {
					if len(n.events) == 1 {
						h.notifySingle(n.rev, n.events[0])
					} else {
						h.notifyBatch(n.rev, n.events)
					}
					continue
				}
				batchBuf = append(batchBuf[:0], n)
				batch := batchBuf
			drain:
				for len(batch) < 64 {
					select {
					case m := <-h.notifyCh:
						batch = append(batch, m)
					default:
						break drain
					}
				}
				h.notifyCoalesced(batch)
			}
		}
	}()
	go h.unsyncedLoop()
	if h.progressIntv > 0 {
		h.wg.Add(1)
		go h.progressLoop()
	}
}

func (h *watchHub) stop() {
	close(h.stopCh)
	h.wg.Wait()
}

func (h *watchHub) markUnsynced(w *watchSub) {
	if w.canceled.Load() || w.stream.isClosed() {
		return
	}
	w.unsynced.Store(true)
	h.unsyncedMu.Lock()
	h.unsynced[w.id] = w
	h.unsyncedMu.Unlock()
	select {
	case h.unsyncedWake <- struct{}{}:
	default:
	}
}

// fragmentResponses splits a WatchResponse whose serialized size exceeds maxBytes,
// marking all non-final chunks with Fragment=true while keeping individual events intact.
func (h *watchHub) fragmentResponses(hdr *pb.ResponseHeader, watchID int64, evs []*mvccpb.Event) []*pb.WatchResponse {
	if len(evs) <= 1 || h.maxRespBytes <= 0 {
		return []*pb.WatchResponse{{Header: hdr, WatchId: watchID, Events: evs}}
	}
	hdrBytes := hdr.SizeVT() + 16
	total := hdrBytes
	for _, ev := range evs {
		total += ev.SizeVT() + 4
	}
	if total <= h.maxRespBytes {
		return []*pb.WatchResponse{{Header: hdr, WatchId: watchID, Events: evs}}
	}
	var out []*pb.WatchResponse
	start := 0
	cur := hdrBytes
	for i, ev := range evs {
		sz := ev.SizeVT() + 4
		if i > start && cur+sz > h.maxRespBytes {
			out = append(out, &pb.WatchResponse{
				Header:   hdr,
				WatchId:  watchID,
				Events:   evs[start:i],
				Fragment: true,
			})
			start = i
			cur = hdrBytes
		}
		cur += sz
	}
	out = append(out, &pb.WatchResponse{
		Header:  hdr,
		WatchId: watchID,
		Events:  evs[start:],
	})
	return out
}

// dispatchStream delivers responses non-blockingly to ws. On backpressure, all watchers
// in items are demoted to unsynced without advancing lastSentRev so no events are lost.
func (h *watchHub) dispatchStream(ws *watchStream, items []watchDispatchItem) {
	if len(items) == 0 {
		return
	}
	resps := make([]*pb.WatchResponse, 0, len(items))
	var cachedRev int64
	var cachedHdr *pb.ResponseHeader
	for _, it := range items {
		if it.sub.canceled.Load() || it.sub.unsynced.Load() {
			continue
		}
		if cachedHdr == nil || cachedRev != it.rev {
			cachedRev = it.rev
			cachedHdr = h.server.header(it.rev)
		}
		if len(it.evs) <= 1 || h.maxRespBytes <= 0 {
			resps = append(resps, &pb.WatchResponse{
				Header:  cachedHdr,
				WatchId: it.sub.id,
				Events:  it.evs,
			})
		} else {
			resps = append(resps, h.fragmentResponses(cachedHdr, it.sub.id, it.evs)...)
		}
	}
	if len(resps) == 0 {
		return
	}
	if ws.trySendBatch(resps) {
		for _, it := range items {
			if !it.sub.canceled.Load() && !it.sub.unsynced.Load() {
				it.sub.lastSentRev.Store(it.rev)
			}
		}
		return
	}
	if ws.isClosed() {
		return
	}
	for _, it := range items {
		h.markUnsynced(it.sub)
	}
}

func (h *watchHub) unsyncedLoop() {
	defer h.wg.Done()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-h.stopCh:
			return
		case <-h.unsyncedWake:
		case <-ticker.C:
		}
		h.unsyncedMu.Lock()
		if len(h.unsynced) == 0 {
			h.unsyncedMu.Unlock()
			continue
		}
		snapshot := make([]*watchSub, 0, len(h.unsynced))
		for _, w := range h.unsynced {
			snapshot = append(snapshot, w)
		}
		h.unsyncedMu.Unlock()

		for _, w := range snapshot {
			if w.canceled.Load() || w.stream.isClosed() {
				h.unsyncedMu.Lock()
				delete(h.unsynced, w.id)
				h.unsyncedMu.Unlock()
				continue
			}
			startRev := w.lastSentRev.Load() + 1
			events, curRev, compactRev, err := h.server.store.ScanHistory(startRev, w.origKey, w.origRangeEnd, w.prevKV)
			if errors.Is(err, rpctypes.ErrCompacted) {
				cancelBatch := []*pb.WatchResponse{{
					Header:          h.server.header(curRev),
					WatchId:         w.id,
					Canceled:        true,
					CompactRevision: compactRev,
				}}
				if w.stream.trySendBatch(cancelBatch) || w.stream.isClosed() {
					h.unregister(w.id)
					h.unsyncedMu.Lock()
					delete(h.unsynced, w.id)
					h.unsyncedMu.Unlock()
				}
				continue
			}
			if err != nil {
				continue
			}
			var pbEvs []*mvccpb.Event
			for _, ev := range events {
				if (w.noPut && ev.Type == mvccpb.PUT) || (w.noDelete && ev.Type == mvccpb.DELETE) {
					continue
				}
				pe := &mvccpb.Event{Type: ev.Type, Kv: ev.Kv}
				if w.prevKV {
					pe.PrevKv = ev.PrevKv
				}
				pbEvs = append(pbEvs, pe)
			}
			if len(pbEvs) > 0 {
				resps := h.fragmentResponses(h.server.header(curRev), w.id, pbEvs)
				if !w.stream.trySendBatch(resps) {
					continue
				}
			}
			w.lastSentRev.Store(curRev)
			// Promote back to synced under write lock only once the live dispatcher
			// has already drained notifyCh through storeRev and curRev covers storeRev,
			// guaranteeing zero queued duplicate notifies and zero skipped revisions.
			h.mu.Lock()
			storeRev := h.server.store.Rev()
			if curRev >= storeRev && h.lastDispatchedRev.Load() >= storeRev {
				w.unsynced.Store(false)
				h.unsyncedMu.Lock()
				delete(h.unsynced, w.id)
				h.unsyncedMu.Unlock()
			}
			h.mu.Unlock()
		}
	}
}

func (h *watchHub) progressLoop() {
	defer h.wg.Done()
	ticker := time.NewTicker(h.progressIntv)
	defer ticker.Stop()
	for {
		select {
		case <-h.stopCh:
			return
		case <-ticker.C:
			curRev := h.server.store.Rev()
			hdr := h.server.header(curRev)
			byStream := make(map[*watchStream][]*pb.WatchResponse)
			h.mu.RLock()
			for _, w := range h.allByID {
				if !w.progressNotify || w.canceled.Load() || w.unsynced.Load() {
					continue
				}
				byStream[w.stream] = append(byStream[w.stream], &pb.WatchResponse{
					Header:  hdr,
					WatchId: w.id,
				})
			}
			h.mu.RUnlock()
			for ws, batch := range byStream {
				ws.trySendBatch(batch)
			}
		}
	}
}
func (h *watchHub) HasWatchers() bool {
	return h.hasWatchers.Load()
}

func (h *watchHub) register(w *watchSub) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.allByID[w.id] = w
	if w.single {
		k := string(w.key)
		h.exact[k] = append(h.exact[k], w)
	} else {
		rk := watchRangeKey{start: string(w.key), end: string(w.rangeEnd)}
		w.bucketKey = rk
		b := h.rangeBuckets[rk]
		if b == nil {
			b = &rangeBucket{key: w.key, rangeEnd: w.rangeEnd}
			h.rangeBuckets[rk] = b
		}
		b.subs = append(b.subs, w)
	}
	h.hasWatchers.Store(true)
}

// activate joins the live dispatcher only after Created and any history
// are queued. The dispatcher takes mu for matching, not for stream I/O.
// A write that passed us while paused must be recovered from MVCC.
func (h *watchHub) activate(w *watchSub) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.server.store.Rev() > w.lastSentRev.Load() {
		h.markUnsynced(w)
		return
	}
	w.unsynced.Store(false)
}

func removeSub(subs []*watchSub, id int64) []*watchSub {
	for i, s := range subs {
		if s.id == id {
			last := len(subs) - 1
			subs[i] = subs[last]
			subs[last] = nil
			return subs[:last]
		}
	}
	return subs
}

func (h *watchHub) unregister(id int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	w, ok := h.allByID[id]
	if !ok {
		return
	}
	w.canceled.Store(true)
	delete(h.allByID, id)
	h.unsyncedMu.Lock()
	delete(h.unsynced, id)
	h.unsyncedMu.Unlock()
	if w.single {
		k := string(w.key)
		rem := removeSub(h.exact[k], id)
		if len(rem) == 0 {
			delete(h.exact, k)
		} else {
			h.exact[k] = rem
		}
	} else {
		if b := h.rangeBuckets[w.bucketKey]; b != nil {
			b.subs = removeSub(b.subs, id)
			if len(b.subs) == 0 {
				delete(h.rangeBuckets, w.bucketKey)
			}
		}
	}
	h.hasWatchers.Store(len(h.allByID) > 0)
}

// Notify enqueues committed MVCC events for ordered async fan-out.
func (h *watchHub) Notify(rev int64, events []mvcc.Event) {
	if len(events) == 0 || !h.hasWatchers.Load() {
		return
	}
	select {
	case h.notifyCh <- watchNotify{rev: rev, events: events}:
	case <-h.stopCh:
	}
}

func (h *watchHub) notifySingle(rev int64, ev mvcc.Event) {
	plainSlice := []*mvccpb.Event{{Type: ev.Type, Kv: ev.Kv}}
	var prevSlice []*mvccpb.Event
	hdr := h.server.header(rev)

	respsByStream := h.singleResps
	subsByStream := h.singleSubs
	matchedAny := false

	dispatch := func(subs []*watchSub) {
		for _, w := range subs {
			if w.canceled.Load() || w.unsynced.Load() {
				continue
			}
			if (w.noPut && ev.Type == mvccpb.PUT) || (w.noDelete && ev.Type == mvccpb.DELETE) {
				continue
			}
			if rev <= w.lastSentRev.Load() {
				continue
			}
			evs := plainSlice
			if w.prevKV {
				if prevSlice == nil {
					prevSlice = []*mvccpb.Event{{Type: ev.Type, Kv: ev.Kv, PrevKv: ev.PrevKv}}
				}
				evs = prevSlice
			}
			ws := w.stream
			respsByStream[ws] = append(respsByStream[ws], &pb.WatchResponse{
				Header:  hdr,
				WatchId: w.id,
				Events:  evs,
			})
			subsByStream[ws] = append(subsByStream[ws], w)
			matchedAny = true
		}
	}

	h.mu.RLock()
	if subs := h.exact[string(ev.Kv.Key)]; len(subs) > 0 {
		dispatch(subs)
	}
	for _, b := range h.rangeBuckets {
		if b.matchesKey(ev.Kv.Key) {
			dispatch(b.subs)
		}
	}
	h.lastDispatchedRev.Store(rev)
	h.mu.RUnlock()

	if !matchedAny {
		return
	}
	for ws, resps := range respsByStream {
		subs := subsByStream[ws]
		delete(respsByStream, ws)
		delete(subsByStream, ws)
		if ws.trySendBatch(resps) {
			for _, w := range subs {
				if !w.canceled.Load() && !w.unsynced.Load() {
					w.lastSentRev.Store(rev)
				}
			}
		} else if !ws.isClosed() {
			for _, w := range subs {
				h.markUnsynced(w)
			}
		}
	}
}

func (h *watchHub) notifyBatch(rev int64, events []mvcc.Event) {
	pbPlain := make([]*mvccpb.Event, len(events))
	pbWithPrev := make([]*mvccpb.Event, len(events))
	for i, ev := range events {
		pbPlain[i] = &mvccpb.Event{Type: ev.Type, Kv: ev.Kv}
		pbWithPrev[i] = &mvccpb.Event{Type: ev.Type, Kv: ev.Kv, PrevKv: ev.PrevKv}
	}

	h.mu.RLock()
	matched := make(map[*watchSub][]int)
	for i, ev := range events {
		if subs := h.exact[string(ev.Kv.Key)]; len(subs) > 0 {
			for _, w := range subs {
				if w.canceled.Load() || w.unsynced.Load() {
					continue
				}
				if (w.noPut && ev.Type == mvccpb.PUT) || (w.noDelete && ev.Type == mvccpb.DELETE) {
					continue
				}
				matched[w] = append(matched[w], i)
			}
		}
		for _, b := range h.rangeBuckets {
			if !b.matchesKey(ev.Kv.Key) {
				continue
			}
			for _, w := range b.subs {
				if w.canceled.Load() || w.unsynced.Load() {
					continue
				}
				if (w.noPut && ev.Type == mvccpb.PUT) || (w.noDelete && ev.Type == mvccpb.DELETE) {
					continue
				}
				matched[w] = append(matched[w], i)
			}
		}
	}
	h.lastDispatchedRev.Store(rev)
	h.mu.RUnlock()

	if len(matched) == 0 {
		return
	}
	byStream := make(map[*watchStream][]watchDispatchItem)
	for w, idxs := range matched {
		if w.canceled.Load() || w.unsynced.Load() {
			continue
		}
		if rev <= w.lastSentRev.Load() {
			continue
		}
		evs := make([]*mvccpb.Event, len(idxs))
		src := pbPlain
		if w.prevKV {
			src = pbWithPrev
		}
		for j, idx := range idxs {
			evs[j] = src[idx]
		}
		byStream[w.stream] = append(byStream[w.stream], watchDispatchItem{
			sub: w,
			rev: rev,
			evs: evs,
		})
	}
	for ws, items := range byStream {
		h.dispatchStream(ws, items)
	}
}

func (h *watchHub) notifyCoalesced(batch []watchNotify) {
	type acc struct {
		evs     []*mvccpb.Event
		lastRev int64
	}
	matched := make(map[*watchSub]*acc)
	var maxRev int64

	h.mu.RLock()
	for _, n := range batch {
		if n.rev > maxRev {
			maxRev = n.rev
		}
		for _, ev := range n.events {
			var plainEv, prevEv *mvccpb.Event
			addSub := func(w *watchSub) {
				if w.canceled.Load() || w.unsynced.Load() {
					return
				}
				if (w.noPut && ev.Type == mvccpb.PUT) || (w.noDelete && ev.Type == mvccpb.DELETE) {
					return
				}
				if n.rev <= w.lastSentRev.Load() {
					return
				}
				a := matched[w]
				if a == nil {
					a = &acc{evs: make([]*mvccpb.Event, 0, 4)}
					matched[w] = a
				}
				var pbEv *mvccpb.Event
				if w.prevKV {
					if prevEv == nil {
						prevEv = &mvccpb.Event{Type: ev.Type, Kv: ev.Kv, PrevKv: ev.PrevKv}
					}
					pbEv = prevEv
				} else {
					if plainEv == nil {
						plainEv = &mvccpb.Event{Type: ev.Type, Kv: ev.Kv}
					}
					pbEv = plainEv
				}
				a.evs = append(a.evs, pbEv)
				a.lastRev = n.rev
			}
			if subs := h.exact[string(ev.Kv.Key)]; len(subs) > 0 {
				for _, w := range subs {
					addSub(w)
				}
			}
			for _, b := range h.rangeBuckets {
				if b.matchesKey(ev.Kv.Key) {
					for _, w := range b.subs {
						addSub(w)
					}
				}
			}
		}
	}
	if maxRev > 0 {
		h.lastDispatchedRev.Store(maxRev)
	}
	h.mu.RUnlock()

	if len(matched) == 0 {
		return
	}
	byStream := make(map[*watchStream][]watchDispatchItem)
	for w, a := range matched {
		if w.canceled.Load() || w.unsynced.Load() {
			continue
		}
		byStream[w.stream] = append(byStream[w.stream], watchDispatchItem{
			sub: w,
			rev: a.lastRev,
			evs: a.evs,
		})
	}
	for ws, items := range byStream {
		h.dispatchStream(ws, items)
	}
}

func (s *Server) Watch(stream pb.Watch_WatchServer) error {
	bufSz := s.cfg.WatchStreamBufSize
	if bufSz <= 0 {
		bufSz = 512
	}
	ws := &watchStream{
		outCh: make(chan []*pb.WatchResponse, bufSz),
		done:  make(chan struct{}),
	}
	senderDone := make(chan struct{})
	var sendErr atomic.Value

	go func() {
		defer close(senderDone)
		for {
			select {
			case <-ws.done:
				return
			case batch := <-ws.outCh:
				for _, resp := range batch {
					if err := stream.Send(resp); err != nil {
						sendErr.Store(err)
						return
					}
				}
			}
		}
	}()

	// Only the request loop owns this stream's registrations.
	streamWatchers := make(map[int64]*watchSub)
	unregister := func(id int64) {
		delete(streamWatchers, id)
		s.watches.unregister(id)
	}

	defer func() {
		close(ws.done)
		for id := range streamWatchers {
			s.watches.unregister(id)
		}
		<-senderDone
	}()

	type recvRes struct {
		req *pb.WatchRequest
		err error
	}
	recvCh := make(chan recvRes, 1)
	go func() {
		for {
			req, err := stream.Recv()
			select {
			case recvCh <- recvRes{req: req, err: err}:
				if err != nil {
					return
				}
			case <-ws.done:
				return
			}
		}
	}()

	for {
		var req *pb.WatchRequest
		var err error
		select {
		case <-s.watches.stopCh:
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
		if v := sendErr.Load(); v != nil {
			return v.(error)
		}

		switch r := req.RequestUnion.(type) {
		case *pb.WatchRequest_CreateRequest:
			cr := r.CreateRequest
			if s.auth != nil && s.auth.IsEnabled() {
				if err := s.auth.AuthorizeRange(stream.Context(), cr.Key, cr.RangeEnd, false); err != nil {
					return err
				}
			}
			id := cr.WatchId
			if id == 0 {
				id = s.watches.nextID.Add(1) - 1
			}
			startKey := cr.Key
			endKey := cr.RangeEnd
			single := len(endKey) == 0
			if !single {
				if bytes.Equal(startKey, []byte{0}) {
					startKey = nil
				}
				if bytes.Equal(endKey, []byte{0}) {
					endKey = nil
				}
			}
			w := &watchSub{
				id:             id,
				key:            append([]byte(nil), startKey...),
				rangeEnd:       append([]byte(nil), endKey...),
				origKey:        append([]byte(nil), cr.Key...),
				origRangeEnd:   append([]byte(nil), cr.RangeEnd...),
				single:         single,
				prevKV:         cr.PrevKv,
				progressNotify: cr.ProgressNotify,
				stream:         ws,
			}
			for _, f := range cr.Filters {
				switch f {
				case pb.WatchCreateRequest_NOPUT:
					w.noPut = true
				case pb.WatchCreateRequest_NODELETE:
					w.noDelete = true
				}
			}

			// Enable commit notifications before taking the snapshot, but
			// keep both live delivery and periodic progress behind Created.
			// Only activate may enqueue this subscription for catch-up.
			w.unsynced.Store(true)
			s.watches.register(w)
			streamWatchers[id] = w
			if cr.StartRevision > 0 {
				events, curRev, compactRev, herr := s.store.ScanHistory(cr.StartRevision, cr.Key, cr.RangeEnd, cr.PrevKv)
				if errors.Is(herr, rpctypes.ErrCompacted) {
					unregister(id)
					ws.sendBatch([]*pb.WatchResponse{
						{
							Header:  s.header(curRev),
							WatchId: id,
							Created: true,
						},
						{
							Header:          s.header(curRev),
							WatchId:         id,
							Canceled:        true,
							CompactRevision: compactRev,
						},
					})
					continue
				}
				if herr != nil {
					return herr
				}
				w.lastSentRev.Store(max(curRev, cr.StartRevision-1))

				batch := []*pb.WatchResponse{{
					Header:  s.header(curRev),
					WatchId: id,
					Created: true,
				}}
				if len(events) > 0 {
					var pbEvs []*mvccpb.Event
					for _, ev := range events {
						if (w.noPut && ev.Type == mvccpb.PUT) || (w.noDelete && ev.Type == mvccpb.DELETE) {
							continue
						}
						pe := &mvccpb.Event{Type: ev.Type, Kv: ev.Kv}
						if w.prevKV {
							pe.PrevKv = ev.PrevKv
						}
						pbEvs = append(pbEvs, pe)
					}
					if len(pbEvs) > 0 {
						batch = append(batch, s.watches.fragmentResponses(s.header(curRev), id, pbEvs)...)
					}
				}
				ws.sendBatch(batch)
			} else {
				curRev := s.store.Rev()
				w.lastSentRev.Store(curRev)
				ws.sendOne(&pb.WatchResponse{
					Header:  s.header(curRev),
					WatchId: id,
					Created: true,
				})
			}
			s.watches.activate(w)

		case *pb.WatchRequest_CancelRequest:
			id := r.CancelRequest.WatchId
			unregister(id)
			ws.sendOne(&pb.WatchResponse{
				Header:   s.header(s.store.Rev()),
				WatchId:  id,
				Canceled: true,
			})

		case *pb.WatchRequest_ProgressRequest:
			curRev := s.store.Rev()
			batch := make([]*pb.WatchResponse, 0, len(streamWatchers))
			for id, w := range streamWatchers {
				if w.canceled.Load() || w.unsynced.Load() {
					continue
				}
				batch = append(batch, &pb.WatchResponse{
					Header:  s.header(curRev),
					WatchId: id,
				})
			}
			ws.sendBatch(batch)
		}
	}
}
