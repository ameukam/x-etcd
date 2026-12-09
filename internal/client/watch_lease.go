package client

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
)

// --- Multiplexed Single-Stream Watch Engine ---

// WatchResponse mirrors clientv3.WatchResponse ergonomics.
type WatchResponse struct {
	Header          pb.ResponseHeader
	Events          []*mvccpb.Event
	CompactRevision int64
	Canceled        bool
	Created         bool
	cancelReason    string
	err             error
}

func (wr *WatchResponse) Err() error {
	if wr.err != nil {
		return wr.err
	}
	if wr.CompactRevision != 0 {
		return rpctypes.ErrCompacted
	}
	if wr.Canceled {
		if wr.cancelReason != "" {
			return errors.New(wr.cancelReason)
		}
		return rpctypes.ErrWatchCanceled
	}
	return nil
}

func (wr *WatchResponse) IsProgressNotify() bool {
	return len(wr.Events) == 0 && !wr.Canceled && !wr.Created && wr.CompactRevision == 0 && wr.Header.Revision != 0
}

type WatchChan <-chan WatchResponse

type watchEntry struct {
	id            int64
	ctx           context.Context //nolint:containedctx // tracks per-watcher cancellation on multiplexed stream
	ch            chan WatchResponse
	createdNotify bool
	createdCh     chan struct{}
	createdOnce   sync.Once
	mu            sync.Mutex
	closed        bool
}

func (w *watchEntry) send(wr WatchResponse, stop <-chan struct{}) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return false
	}
	select {
	case w.ch <- wr:
		return true
	case <-w.ctx.Done():
		return false
	case <-stop:
		return false
	}
}

func (w *watchEntry) close() {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		close(w.ch)
	}
	w.mu.Unlock()
}

type watchManager struct {
	c       *Client
	ctx     context.Context //nolint:containedctx // stream lifecycle context canceled on watchManager.close()
	cancel  context.CancelFunc
	sendMu  sync.Mutex
	stream  pb.Watch_WatchClient
	nextID  atomic.Int64
	subs    sync.Map // int64 -> *watchEntry
	pending chan *watchEntry
	closed  atomic.Bool
}

func (c *Client) getWatchManager() (*watchManager, error) {
	c.watchMu.Lock()
	defer c.watchMu.Unlock()
	if c.watchMgr != nil && !c.watchMgr.closed.Load() {
		return c.watchMgr, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	ep := c.pickEndpoint()
	stream, err := ep.watch.Watch(c.withAuth(ctx), c.callOpts...)
	if err != nil {
		cancel()
		return nil, rpctypes.Error(err)
	}
	wm := &watchManager{
		c:       c,
		ctx:     ctx,
		cancel:  cancel,
		stream:  stream,
		pending: make(chan *watchEntry, 256),
	}
	c.watchMgr = wm
	go wm.recvLoop()
	return wm, nil
}

func (wm *watchManager) close() {
	if !wm.closed.CompareAndSwap(false, true) {
		return
	}
	wm.cancel()
	wm.subs.Range(func(k, v any) bool {
		if w, ok := v.(*watchEntry); ok {
			w.close()
		}
		wm.subs.Delete(k)
		return true
	})
}

func (wm *watchManager) send(req *pb.WatchRequest) error {
	wm.sendMu.Lock()
	defer wm.sendMu.Unlock()
	return wm.stream.Send(req)
}

func (wm *watchManager) recvLoop() {
	defer wm.close()
	for {
		resp, err := wm.stream.Recv()
		if err != nil {
			mapped := rpctypes.Error(err)
			wm.subs.Range(func(k, v any) bool {
				w, _ := v.(*watchEntry)
				w.send(WatchResponse{Canceled: true, err: mapped}, wm.ctx.Done())
				w.close()
				wm.subs.Delete(k)
				return true
			})
			return
		}
		var w *watchEntry
		if v, ok := wm.subs.Load(resp.WatchId); ok {
			w, _ = v.(*watchEntry)
		} else if resp.Created {
			// Match FIFO pending watch if server assigned an ID.
			select {
			case w = <-wm.pending:
				w.id = resp.WatchId
				wm.subs.Store(resp.WatchId, w)
			default:
			}
		}
		if w == nil {
			continue
		}
		if resp.Created {
			w.createdOnce.Do(func() { close(w.createdCh) })
			if !w.createdNotify {
				continue
			}
		}
		wr := WatchResponse{
			Events:          resp.Events,
			CompactRevision: resp.CompactRevision,
			Canceled:        resp.Canceled,
			Created:         resp.Created,
			cancelReason:    resp.CancelReason,
		}
		if resp.Header != nil {
			wr.Header = *resp.Header
		}
		if !w.send(wr, wm.ctx.Done()) {
			w.close()
			wm.subs.Delete(resp.WatchId)
			continue
		}
		if resp.Canceled {
			w.close()
			wm.subs.Delete(resp.WatchId)
		}
	}
}

// Watch subscribes to key or prefix events over the client's multiplexed Watch stream.
func (c *Client) Watch(ctx context.Context, key string, opts ...OpOption) WatchChan {
	op := OpGet(key, opts...)
	ch := make(chan WatchResponse, 64)
	wm, err := c.getWatchManager() //nolint:contextcheck // multiplexed Watch stream outlives individual Watch(ctx) calls
	if err != nil {
		ch <- WatchResponse{Canceled: true, err: err}
		close(ch)
		return ch
	}

	id := wm.nextID.Add(1)
	w := &watchEntry{
		id:            id,
		ctx:           ctx,
		ch:            ch,
		createdNotify: op.createdNotify,
		createdCh:     make(chan struct{}),
	}
	wm.subs.Store(id, w)

	var filters []pb.WatchCreateRequest_FilterType
	if op.filterPut {
		filters = append(filters, pb.WatchCreateRequest_NOPUT)
	}
	if op.filterDelete {
		filters = append(filters, pb.WatchCreateRequest_NODELETE)
	}
	req := &pb.WatchRequest{
		RequestUnion: &pb.WatchRequest_CreateRequest{
			CreateRequest: &pb.WatchCreateRequest{
				Key:            op.key,
				RangeEnd:       op.end,
				StartRevision:  op.rev,
				ProgressNotify: op.progressNotify,
				Filters:        filters,
				PrevKv:         op.prevKV,
				WatchId:        id,
			},
		},
	}
	if err := wm.send(req); err != nil {
		wm.subs.Delete(id)
		ch <- WatchResponse{Canceled: true, err: rpctypes.Error(err)}
		w.close()
		return ch
	}

	go func() {
		<-ctx.Done()
		_ = wm.send(&pb.WatchRequest{
			RequestUnion: &pb.WatchRequest_CancelRequest{
				CancelRequest: &pb.WatchCancelRequest{WatchId: id},
			},
		})
		wm.subs.Delete(id)
		w.close()
	}()
	if !op.createdNotify {
		select {
		case <-w.createdCh:
		case <-ctx.Done():
		case <-wm.ctx.Done():
		}
	}
	return ch
}

// RequestProgress requests a watch progress notification on the client's Watch stream.
func (c *Client) RequestProgress(ctx context.Context) error {
	wm, err := c.getWatchManager() //nolint:contextcheck // multiplexed Watch stream outlives individual RequestProgress(ctx) calls
	if err != nil {
		return err
	}
	return rpctypes.Error(wm.send(&pb.WatchRequest{
		RequestUnion: &pb.WatchRequest_ProgressRequest{
			ProgressRequest: &pb.WatchProgressRequest{},
		},
	}))
}

// --- Coalesced Lease & KeepAlive Engine ---

type kaSub struct {
	id     LeaseID
	ctx    context.Context //nolint:containedctx // tracks per-subscriber cancellation on multiplexed keepalive stream
	ch     chan *LeaseKeepAliveResponse
	ttl    atomic.Int64
	mu     sync.Mutex
	closed bool
}

func (k *kaSub) send(resp *LeaseKeepAliveResponse) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.closed {
		return false
	}
	select {
	case k.ch <- resp:
	default:
	}
	return true
}

func (k *kaSub) isClosed() bool {
	k.mu.Lock()
	c := k.closed
	k.mu.Unlock()
	return c
}

func (k *kaSub) close() {
	k.mu.Lock()
	if !k.closed {
		k.closed = true
		close(k.ch)
	}
	k.mu.Unlock()
}

type leaseManager struct {
	c      *Client
	ctx    context.Context //nolint:containedctx // stream lifecycle context canceled on leaseManager.close()
	cancel context.CancelFunc
	sendMu sync.Mutex
	stream pb.Lease_LeaseKeepAliveClient
	mu     sync.RWMutex
	subs   map[LeaseID][]*kaSub
	closed atomic.Bool
}

func (c *Client) getLeaseManager() (*leaseManager, error) {
	c.leaseMu.Lock()
	defer c.leaseMu.Unlock()
	if c.leaseMgr != nil && !c.leaseMgr.closed.Load() {
		return c.leaseMgr, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	ep := c.pickEndpoint()
	stream, err := ep.lease.LeaseKeepAlive(c.withAuth(ctx), c.callOpts...)
	if err != nil {
		cancel()
		return nil, rpctypes.Error(err)
	}
	lm := &leaseManager{
		c:      c,
		ctx:    ctx,
		cancel: cancel,
		stream: stream,
		subs:   make(map[LeaseID][]*kaSub),
	}
	c.leaseMgr = lm
	go lm.recvLoop()
	return lm, nil
}

func (lm *leaseManager) close() {
	if !lm.closed.CompareAndSwap(false, true) {
		return
	}
	lm.cancel()
	lm.mu.Lock()
	for id, list := range lm.subs {
		for _, s := range list {
			s.close()
		}
		delete(lm.subs, id)
	}
	lm.mu.Unlock()
}

func (lm *leaseManager) sendKeepAlive(id LeaseID) error {
	lm.sendMu.Lock()
	defer lm.sendMu.Unlock()
	return lm.stream.Send(&pb.LeaseKeepAliveRequest{ID: id})
}

func (lm *leaseManager) recvLoop() {
	defer lm.close()
	for {
		resp, err := lm.stream.Recv()
		if err != nil {
			return
		}
		id := resp.ID
		lm.mu.RLock()
		list := append([]*kaSub(nil), lm.subs[id]...)
		lm.mu.RUnlock()
		for _, s := range list {
			if resp.TTL <= 0 {
				s.close()
				continue
			}
			s.ttl.Store(resp.TTL)
			s.send(resp)
		}
	}
}

func (c *Client) Grant(ctx context.Context, ttl int64) (*LeaseGrantResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*LeaseGrantResponse, error) {
		return ep.lease.LeaseGrant(ctx, &pb.LeaseGrantRequest{TTL: ttl}, c.callOpts...)
	})
}

func (c *Client) Revoke(ctx context.Context, id LeaseID) (*LeaseRevokeResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*LeaseRevokeResponse, error) {
		return ep.lease.LeaseRevoke(ctx, &pb.LeaseRevokeRequest{ID: id}, c.callOpts...)
	})
}

func (c *Client) TimeToLive(ctx context.Context, id LeaseID, opts ...LeaseOption) (*LeaseTimeToLiveResponse, error) {
	var lo leaseOp
	for _, fn := range opts {
		fn(&lo)
	}
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*LeaseTimeToLiveResponse, error) {
		return ep.lease.LeaseTimeToLive(ctx, &pb.LeaseTimeToLiveRequest{ID: id, Keys: lo.attachedKeys}, c.callOpts...)
	})
}

func (c *Client) Leases(ctx context.Context) (*LeaseLeasesResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*LeaseLeasesResponse, error) {
		return ep.lease.LeaseLeases(ctx, &pb.LeaseLeasesRequest{}, c.callOpts...)
	})
}

type leaseOp struct{ attachedKeys bool }
type LeaseOption func(*leaseOp)

func WithAttachedKeys() LeaseOption {
	return func(o *leaseOp) { o.attachedKeys = true }
}

func (c *Client) KeepAliveOnce(ctx context.Context, id LeaseID) (*LeaseKeepAliveResponse, error) {
	ep := c.pickEndpoint()
	stream, err := ep.lease.LeaseKeepAlive(c.withAuth(ctx), c.callOpts...)
	if err != nil {
		return nil, rpctypes.Error(err)
	}
	if err := stream.Send(&pb.LeaseKeepAliveRequest{ID: id}); err != nil {
		return nil, rpctypes.Error(err)
	}
	_ = stream.CloseSend()
	resp, err := stream.Recv()
	if err != nil {
		return nil, rpctypes.Error(err)
	}
	if resp.TTL <= 0 {
		return nil, rpctypes.ErrLeaseNotFound
	}
	return resp, nil
}

func (c *Client) KeepAlive(ctx context.Context, id LeaseID) (<-chan *LeaseKeepAliveResponse, error) {
	lm, err := c.getLeaseManager() //nolint:contextcheck // multiplexed KeepAlive stream outlives individual KeepAlive(ctx) calls
	if err != nil {
		return nil, err
	}
	sub := &kaSub{
		id:  id,
		ctx: ctx,
		ch:  make(chan *LeaseKeepAliveResponse, 16),
	}
	lm.mu.Lock()
	lm.subs[id] = append(lm.subs[id], sub)
	lm.mu.Unlock()

	if err := lm.sendKeepAlive(id); err != nil {
		lm.mu.Lock()
		lm.removeSubLocked(id, sub)
		lm.mu.Unlock()
		sub.close()
		return nil, rpctypes.Error(err)
	}

	go func() {
		timer := time.NewTimer(300 * time.Millisecond)
		defer timer.Stop()
		defer func() {
			lm.mu.Lock()
			lm.removeSubLocked(id, sub)
			lm.mu.Unlock()
			sub.close()
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case <-lm.ctx.Done():
				return
			case <-timer.C:
				if sub.isClosed() {
					return
				}
				if err := lm.sendKeepAlive(id); err != nil {
					return
				}
				interval := 300 * time.Millisecond
				if ttl := sub.ttl.Load(); ttl > 0 {
					interval = time.Duration(ttl) * time.Second / 3
					if interval < 250*time.Millisecond {
						interval = 250 * time.Millisecond
					} else if interval > 5*time.Second {
						interval = 5 * time.Second
					}
				}
				timer.Reset(interval)
			}
		}
	}()
	return sub.ch, nil
}

func (lm *leaseManager) removeSubLocked(id LeaseID, target *kaSub) {
	list := lm.subs[id]
	for i, s := range list {
		if s == target {
			list[i] = list[len(list)-1]
			list = list[:len(list)-1]
			break
		}
	}
	if len(list) == 0 {
		delete(lm.subs, id)
	} else {
		lm.subs[id] = list
	}
}
