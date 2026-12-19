package server

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	"github.com/ameukam/x-etcd/internal/api/wire"

	"github.com/ameukam/x-etcd/mvcc"
	"github.com/ameukam/x-etcd/storage"
)

// Config configures a single x-etcd server node.
type Config struct {
	Name                string
	ListenAddr          string   // e.g. "127.0.0.1:0", "https://0.0.0.0:4001", or "unixs://..."
	PeerAddr            string   // optional Raft peer listen address
	MetricsListenAddr   string   // optional HTTP /livez, /readyz, /health, /version, /metrics address
	AdvertiseClientURLs []string // advertised client URLs reported in MemberList
	AdvertisePeerURLs   []string // advertised peer URLs reported in MemberList
	InitialCluster      []Peer   // optional Raft cluster peers (1-node or multi-node)
	InitialClusterState string   // "new" (default) or "existing"
	InitialClusterToken string   // optional cluster token for deterministic cluster/member IDs
	ForceNewCluster     bool     // rewrites Raft membership to self only (used during restore)
	ServerVersion       string   // reported by /version, Status, Downgrade (default "3.7.3-xetcd")
	ClusterID           uint64
	MemberID            uint64
	Backend             storage.Config
	ClientTLS           *tls.Config
	PeerTLS             *tls.Config

	// QuotaBackendBytes enforces a storage space ceiling; 0 disables quota enforcement.
	QuotaBackendBytes int64

	// MaxRequestBytes limits single Put/Txn request wire size (0 disables).
	MaxRequestBytes int
	// MaxConcurrentRanges bounds concurrent Range/RangeStream executions (0 disables).
	MaxConcurrentRanges int
	// CorruptCheckTime runs periodic local CRC32C + cross-peer HashKV verification (0 disables).
	CorruptCheckTime time.Duration
	// FeatureGates configures KEP-4578/4647 server feature gates ("Name=true,Other=false").
	FeatureGates string
	// MaxConcurrentStreams sets HTTP/2 concurrent streams per gRPC connection (0 defaults to 2048).
	MaxConcurrentStreams uint32

	// Auto-compaction configuration ("periodic" or "revision"; empty disables).
	AutoCompactionMode          string
	AutoCompactionRetention     string
	AutoCompactionMinRevisions  int64         // minimum revision history floor (#80513)
	AutoCompactionCheckInterval time.Duration // optional override for testing

	// Watch & RangeStream tuning (0 uses defaults).
	ProgressNotifyInterval time.Duration // negative disables periodic ticker
	MaxWatchResponseBytes  int
	WatchStreamBufSize     int
	RangeStreamChunkBytes  int

	// Raft timing overrides (0 uses etcd-compatible defaults: 100ms heartbeat, 1000ms election).
	RaftHeartbeatInterval time.Duration
	RaftElectionTimeout   time.Duration
	// EnablePprof registers /debug/pprof/* handlers on the metrics HTTP server (default false).
	EnablePprof bool
}

// Peer describes a cluster member for multi-node startup.
type Peer struct {
	ID       uint64
	Name     string
	PeerAddr string
	PeerURL  string // optional full URL (e.g. "https://etcd-a.internal:2380")
}

type alarmKey struct {
	memberID uint64
	alarm    pb.AlarmType
}

// DefaultBackendConfig returns the production default storage configuration for dir.
func DefaultBackendConfig(dir string) storage.Config {
	return storage.Config{
		Type: "pebble",
		Dir:  dir,
	}
}

// Server is the etcd v3 gRPC server.
type Server struct {
	pb.UnimplementedKVServer
	pb.UnimplementedWatchServer
	pb.UnimplementedLeaseServer
	pb.UnimplementedAuthServer
	pb.UnimplementedClusterServer
	pb.UnimplementedMaintenanceServer

	cfg          Config
	backend      storage.Backend
	store        *mvcc.Store
	watches      *watchHub
	leases       *leaseManager
	auth         *authManager
	membership   *membership
	raft         *raftNode
	alarmMu      sync.Mutex
	alarms       map[alarmKey]struct{}
	noSpaceAlarm atomic.Bool
	corruptAlarm atomic.Bool
	defragActive atomic.Bool
	quotaCounter atomic.Uint64
	rangeSem     chan struct{}
	features     *FeatureGates

	autoCompactStop chan struct{}
	autoCompactWg   sync.WaitGroup
	corruptStop     chan struct{}
	corruptWg       sync.WaitGroup

	grpcSrv       *grpc.Server
	clientHTTPSrv *http.Server
	mux           *clientMux
	lis           net.Listener
	httpSrv       *http.Server
	httpLis       net.Listener
}

func New(cfg Config) (*Server, error) {
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:0"
	}
	if cfg.ClusterID == 0 {
		cfg.ClusterID = 1
	}
	if cfg.MemberID == 0 {
		cfg.MemberID = 1
	}
	if cfg.Name == "" {
		cfg.Name = "default"
	}
	if cfg.Backend.Type == "" {
		cfg.Backend = DefaultBackendConfig(cfg.Backend.Dir)
	}
	fg := NewFeatureGates()
	if err := fg.Set(cfg.FeatureGates); err != nil {
		return nil, err
	}
	be, err := storage.Open(cfg.Backend)
	if err != nil {
		return nil, err
	}
	st, err := mvcc.Open(be)
	if err != nil {
		_ = be.Close()
		return nil, err
	}
	s := &Server{
		cfg:        cfg,
		backend:    be,
		store:      st,
		membership: newMembership(cfg, be),
		alarms:     make(map[alarmKey]struct{}),
		features:   fg,
	}
	s.loadAlarms()
	st.SetCompressionEnabled(fg.Enabled("AdaptiveCompression"))
	if cfg.MaxConcurrentRanges > 0 {
		s.rangeSem = make(chan struct{}, cfg.MaxConcurrentRanges)
	}
	s.watches = newWatchHub(s)
	s.leases, err = newLeaseManager(s)
	if err != nil {
		_ = be.Close()
		return nil, err
	}
	s.auth, err = newAuthManager(s)
	if err != nil {
		_ = be.Close()
		return nil, err
	}
	if cfg.PeerAddr != "" && (len(cfg.InitialCluster) >= 1 || cfg.InitialClusterState == "existing") {
		s.raft, err = newRaftNode(s, cfg)
		if err != nil {
			_ = be.Close()
			return nil, err
		}
		st.SetAsyncApply(true)
	}
	st.SetCommitHook(s.watches.Notify)
	st.SetWatchActiveFn(s.watches.HasWatchers)
	st.SetLeaseValidator(s.leases.exists)
	st.SetLeaseHook(s.leases.OnKeyLeaseChange)
	return s, nil
}

// FeatureEnabled reports whether a named KEP-4578 server feature gate is enabled.
func (s *Server) FeatureEnabled(name string) bool {
	return s.features.Enabled(name)
}

func (s *Server) Start() error {
	if s.features.Enabled("InitialCorruptCheck") {
		if err := s.store.VerifyAll(); err != nil {
			s.activateAlarm(pb.AlarmType_CORRUPT)
			return err
		}
	}
	lis, err := listenEndpoint(s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	s.lis = lis
	// Only mutate local membership directly when publishSelfLoop will not replicate
	// ClientURLs through Raft (standalone mode or static Raft without AdvertiseClientURLs).
	if s.raft == nil || !shouldPublishSelf(s.cfg) {
		if m, ok := s.membership.members[s.cfg.MemberID]; ok {
			if len(s.cfg.AdvertiseClientURLs) > 0 {
				m.ClientURLs = append([]string(nil), s.cfg.AdvertiseClientURLs...)
			} else if len(m.ClientURLs) == 0 {
				scheme := "http://"
				if s.cfg.ClientTLS != nil {
					scheme = "https://"
				}
				m.ClientURLs = []string{scheme + lis.Addr().String()}
			}
		}
	}
	s.watches.start()
	s.leases.start()
	if s.raft != nil {
		s.raft.start()
	}
	if err := s.startAutoCompact(); err != nil {
		return err
	}
	s.startCorruptCheck()
	if err := s.startHTTP(); err != nil {
		s.stopCorruptCheck()
		s.stopAutoCompact()
		return err
	}
	maxStreams := s.cfg.MaxConcurrentStreams
	if maxStreams == 0 {
		maxStreams = 2048
	}
	grpcOpts := []grpc.ServerOption{
		grpc.ForceServerCodecV2(wire.Codec()),
		grpc.MaxRecvMsgSize(64 * 1024 * 1024),
		grpc.MaxSendMsgSize(64 * 1024 * 1024),
		grpc.InitialWindowSize(4 * 1024 * 1024),
		grpc.InitialConnWindowSize(16 * 1024 * 1024),
		grpc.MaxConcurrentStreams(maxStreams),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    2 * time.Hour,
			Timeout: 20 * time.Second,
		}),
		grpc.UnaryInterceptor(s.authUnaryInterceptor),
	}
	s.grpcSrv = grpc.NewServer(grpcOpts...)
	pb.RegisterKVServer(s.grpcSrv, s)
	pb.RegisterWatchServer(s.grpcSrv, s)
	pb.RegisterLeaseServer(s.grpcSrv, s)
	pb.RegisterAuthServer(s.grpcSrv, s)
	pb.RegisterClusterServer(s.grpcSrv, s)
	pb.RegisterMaintenanceServer(s.grpcSrv, s)

	mux := newClientMux(lis, s.cfg.ClientTLS)
	clientHTTPSrv := &http.Server{
		Handler:           s.HTTPHandler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	grpcSrv := s.grpcSrv
	s.mux = mux
	s.clientHTTPSrv = clientHTTPSrv
	go func() {
		_ = clientHTTPSrv.Serve(mux.httpLis)
	}()
	go func() {
		_ = grpcSrv.Serve(mux.grpcLis)
	}()
	return nil
}

func (s *Server) Stop() error {
	s.stopCorruptCheck()
	s.stopAutoCompact()
	s.stopHTTP()
	if s.clientHTTPSrv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = s.clientHTTPSrv.Shutdown(ctx)
		cancel()
		s.clientHTTPSrv = nil
	}
	if s.leases != nil {
		s.leases.stop()
	}
	if s.watches != nil {
		s.watches.stop()
	}
	if s.grpcSrv != nil {
		done := make(chan struct{})
		go func() {
			s.grpcSrv.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			s.grpcSrv.Stop()
			<-done
		}
	}
	if s.raft != nil {
		s.raft.stop()
	}
	if s.mux != nil {
		_ = s.mux.Close()
	} else if s.lis != nil {
		_ = s.lis.Close()
	}
	if s.backend != nil {
		return s.backend.Close()
	}
	return nil
}

func (s *Server) Addr() string {
	if s.lis == nil {
		return ""
	}
	return s.lis.Addr().String()
}

func (s *Server) BackendName() string {
	return s.backend.Name()
}

func (s *Server) leaderID() uint64 {
	if s.raft != nil {
		return s.raft.leader.Load()
	}
	return s.cfg.MemberID
}

func (s *Server) raftStatus() (uint64, uint64) {
	if s.raft != nil {
		idx := s.raft.appliedIndex.Load()
		term := s.raft.term.Load()
		if term == 0 {
			term = 1
		}
		return idx, term
	}
	return uint64(s.store.Rev()), 1
}

func (s *Server) header(rev int64) *pb.ResponseHeader {
	_, term := s.raftStatus()
	return &pb.ResponseHeader{
		ClusterId: s.cfg.ClusterID,
		MemberId:  s.cfg.MemberID,
		Revision:  rev,
		RaftTerm:  term,
	}
}

func (s *Server) checkMaxRequestBytes(sz int) error {
	if s.cfg.MaxRequestBytes > 0 && sz > s.cfg.MaxRequestBytes {
		return rpctypes.ErrGRPCRequestTooLarge
	}
	return nil
}

func (s *Server) acquireRangeSlot() error {
	if s.rangeSem == nil {
		return nil
	}
	select {
	case s.rangeSem <- struct{}{}:
		return nil
	default:
		return rpctypes.ErrGRPCRequestTooManyRequests
	}
}

func (s *Server) releaseRangeSlot() {
	if s.rangeSem != nil {
		<-s.rangeSem
	}
}

func (s *Server) mapStoreErr(err error) error {
	if errors.Is(err, mvcc.ErrCorrupt) {
		s.activateAlarm(pb.AlarmType_CORRUPT)
		return status.Error(codes.DataLoss, err.Error())
	}
	return err
}

func (s *Server) checkQuota() error {
	if s.noSpaceAlarm.Load() {
		return rpctypes.ErrGRPCNoSpace
	}
	quota := s.cfg.QuotaBackendBytes
	if quota <= 0 {
		return nil
	}
	// Check every write for small quotas (<64MiB) or every 256 writes for large quotas.
	if quota >= 64<<20 && s.quotaCounter.Add(1)&255 != 1 {
		return nil
	}
	var inUse int64
	if rep, ok := s.backend.(storage.SizeInUseReporter); ok {
		inUse = rep.SizeInUse()
	} else {
		inUse = s.backend.Size()
	}
	if inUse >= quota {
		s.activateAlarm(pb.AlarmType_NOSPACE)
		return rpctypes.ErrGRPCNoSpace
	}
	return nil
}

func txnOpsHavePut(ops []*pb.RequestOp) bool {
	for _, op := range ops {
		switch x := op.Request.(type) {
		case *pb.RequestOp_RequestPut:
			return true
		case *pb.RequestOp_RequestTxn:
			if txnHasPut(x.RequestTxn) {
				return true
			}
		}
	}
	return false
}

func txnHasPut(req *pb.TxnRequest) bool {
	if req == nil {
		return false
	}
	return txnOpsHavePut(req.Success) || txnOpsHavePut(req.Failure)
}

func (s *Server) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	if s.cfg.MaxRequestBytes > 0 {
		if err := s.checkMaxRequestBytes(req.SizeVT()); err != nil {
			return nil, err
		}
	}
	if s.noSpaceAlarm.Load() || s.cfg.QuotaBackendBytes > 0 {
		if err := s.checkQuota(); err != nil {
			return nil, err
		}
	}
	if s.raft != nil {
		raw, err := wire.Marshal(req)
		if err != nil {
			return nil, err
		}
		res, err := s.raft.propose(ctx, raftOpPut, raw)
		if err != nil {
			s.raft.proposalsFailed.Add(1)
			return nil, err
		}
		resp := res.resp.(*pb.PutResponse)
		resp.Header = s.header(res.rev)
		return resp, nil
	}
	s.leases.applyMu.RLock()
	defer s.leases.applyMu.RUnlock()
	resp, rev, err := s.store.Put(req)
	if err != nil {
		return nil, err
	}
	resp.Header = s.header(rev)
	return resp, nil
}

func (s *Server) Range(ctx context.Context, req *pb.RangeRequest) (*pb.RangeResponse, error) {
	if s.rangeSem != nil {
		if err := s.acquireRangeSlot(); err != nil {
			return nil, err
		}
		defer s.releaseRangeSlot()
	}
	if s.raft != nil && !req.Serializable {
		if err := s.raft.linearizableRead(ctx); err != nil {
			return nil, err
		}
	}
	resp, rev, err := s.store.Range(req)
	if err != nil {
		return nil, s.mapStoreErr(err)
	}
	resp.Header = s.header(rev)
	return resp, nil
}

// RangeStream implements KEP-5966 KV.RangeStream: pins one MVCC revision on the first
// chunk, streams disjoint Kvs with adaptive chunk sizing, and sends Header+Count+More
// on the final chunk.
func (s *Server) RangeStream(req *pb.RangeRequest, stream pb.KV_RangeStreamServer) error {
	if !s.features.Enabled("RangeStream") {
		return status.Error(codes.Unimplemented, "RangeStream feature gate disabled")
	}
	ctx := stream.Context()
	if s.auth != nil && s.auth.IsEnabled() {
		if err := s.auth.AuthorizeRange(ctx, req.Key, req.RangeEnd, false); err != nil {
			return err
		}
	}
	if req.SortOrder != pb.RangeRequest_NONE &&
		!(req.SortOrder == pb.RangeRequest_ASCEND && req.SortTarget == pb.RangeRequest_KEY) {
		return status.Error(codes.Unimplemented, "RangeStream does not support non-default sort order")
	}
	if err := s.acquireRangeSlot(); err != nil {
		return err
	}
	defer s.releaseRangeSlot()
	if s.raft != nil && !req.Serializable {
		if err := s.raft.linearizableRead(ctx); err != nil {
			return err
		}
	}

	// Single-key and count-only requests complete in a single chunk.
	if req.CountOnly || len(req.RangeEnd) == 0 {
		resp, rev, err := s.store.Range(req)
		if err != nil {
			return s.mapStoreErr(err)
		}
		resp.Header = s.header(rev)
		return stream.Send(&pb.RangeStreamResponse{RangeResponse: resp})
	}

	targetBytes := s.cfg.RangeStreamChunkBytes
	if targetBytes <= 0 {
		targetBytes = 1 << 20 // 1 MiB target chunk size
	}
	chunkLimit := int64(256)
	if req.Limit > 0 && req.Limit < chunkLimit {
		chunkLimit = req.Limit
	}

	curKey := req.Key
	var (
		pinnedRev  int64 = req.Revision
		headerRev  int64
		totalCount int64
		sentKeys   int64
		firstChunk = true
	)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if req.Limit > 0 {
			rem := req.Limit - sentKeys
			if rem <= 0 {
				return stream.Send(&pb.RangeStreamResponse{
					RangeResponse: &pb.RangeResponse{
						Header: s.header(headerRev),
						Count:  totalCount,
					},
				})
			}
			if chunkLimit > rem {
				chunkLimit = rem
			}
		}

		chunkReq := &pb.RangeRequest{
			Key:               curKey,
			RangeEnd:          req.RangeEnd,
			Limit:             chunkLimit,
			Revision:          pinnedRev,
			Serializable:      req.Serializable,
			KeysOnly:          req.KeysOnly,
			MinModRevision:    req.MinModRevision,
			MaxModRevision:    req.MaxModRevision,
			MinCreateRevision: req.MinCreateRevision,
			MaxCreateRevision: req.MaxCreateRevision,
		}
		resp, rev, err := s.store.Range(chunkReq)
		if err != nil {
			return s.mapStoreErr(err)
		}
		if firstChunk {
			firstChunk = false
			headerRev = rev
			if pinnedRev <= 0 {
				pinnedRev = rev
			}
			totalCount = resp.Count
		}

		sentKeys += int64(len(resp.Kvs))
		reachedLimit := req.Limit > 0 && sentKeys >= req.Limit
		isFinal := !resp.More || reachedLimit || len(resp.Kvs) == 0

		if isFinal {
			return stream.Send(&pb.RangeStreamResponse{
				RangeResponse: &pb.RangeResponse{
					Header: s.header(headerRev),
					Kvs:    resp.Kvs,
					More:   resp.More,
					Count:  totalCount,
				},
			})
		}

		// Intermediate chunk: Kvs only per KEP-5966.
		if err := stream.Send(&pb.RangeStreamResponse{
			RangeResponse: &pb.RangeResponse{Kvs: resp.Kvs},
		}); err != nil {
			return err
		}

		lastKey := resp.Kvs[len(resp.Kvs)-1].Key
		nextKey := make([]byte, len(lastKey)+1)
		copy(nextKey, lastKey)
		curKey = nextKey

		// Adapt chunk key limit toward targetBytes.
		chunkBytes := 0
		for _, kv := range resp.Kvs {
			chunkBytes += len(kv.Key) + len(kv.Value) + 48
		}
		if chunkBytes < targetBytes/2 && chunkLimit < 4096 {
			chunkLimit *= 2
		} else if chunkBytes > targetBytes && chunkLimit > 16 {
			chunkLimit /= 2
		}
	}
}
func (s *Server) DeleteRange(ctx context.Context, req *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	if s.raft != nil {
		raw, err := wire.Marshal(req)
		if err != nil {
			return nil, err
		}
		res, err := s.raft.propose(ctx, raftOpDeleteRange, raw)
		if err != nil {
			return nil, err
		}
		resp := res.resp.(*pb.DeleteRangeResponse)
		resp.Header = s.header(res.rev)
		return resp, nil
	}
	s.leases.applyMu.RLock()
	defer s.leases.applyMu.RUnlock()
	resp, rev, err := s.store.DeleteRange(req)
	if err != nil {
		return nil, err
	}
	resp.Header = s.header(rev)
	return resp, nil
}

func (s *Server) Txn(ctx context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	if s.cfg.MaxRequestBytes > 0 {
		if err := s.checkMaxRequestBytes(req.SizeVT()); err != nil {
			return nil, err
		}
	}
	if (s.noSpaceAlarm.Load() || s.cfg.QuotaBackendBytes > 0) && txnHasPut(req) {
		if err := s.checkQuota(); err != nil {
			return nil, err
		}
	}
	if s.raft != nil {
		if mvcc.IsReadOnlyTxn(req) {
			if err := s.raft.linearizableRead(ctx); err != nil {
				return nil, err
			}
		} else {
			raw, err := wire.Marshal(req)
			if err != nil {
				return nil, err
			}
			res, err := s.raft.propose(ctx, raftOpTxn, raw)
			if err != nil {
				s.raft.proposalsFailed.Add(1)
				return nil, err
			}
			resp := res.resp.(*pb.TxnResponse)
			resp.Header = s.header(res.rev)
			populateTxnHeaders(resp, resp.Header)
			return resp, nil
		}
	} else {
		s.leases.applyMu.RLock()
		defer s.leases.applyMu.RUnlock()
	}
	resp, rev, err := s.store.Txn(req)
	if err != nil {
		return nil, s.mapStoreErr(err)
	}
	resp.Header = s.header(rev)
	populateTxnHeaders(resp, resp.Header)
	return resp, nil
}

func populateTxnHeaders(resp *pb.TxnResponse, hdr *pb.ResponseHeader) {
	for _, r := range resp.Responses {
		switch x := r.Response.(type) {
		case *pb.ResponseOp_ResponseRange:
			x.ResponseRange.Header = hdr
		case *pb.ResponseOp_ResponsePut:
			x.ResponsePut.Header = hdr
		case *pb.ResponseOp_ResponseDeleteRange:
			x.ResponseDeleteRange.Header = hdr
		case *pb.ResponseOp_ResponseTxn:
			x.ResponseTxn.Header = hdr
			populateTxnHeaders(x.ResponseTxn, hdr)
		}
	}
}

func (s *Server) Compact(ctx context.Context, req *pb.CompactionRequest) (*pb.CompactionResponse, error) {
	if s.raft != nil {
		raw, err := wire.Marshal(req)
		if err != nil {
			return nil, err
		}
		res, err := s.raft.propose(ctx, raftOpCompact, raw)
		if err != nil {
			return nil, err
		}
		return &pb.CompactionResponse{Header: s.header(res.rev)}, nil
	}
	rev, err := s.store.Compact(req.Revision)
	if err != nil {
		return nil, err
	}
	return &pb.CompactionResponse{Header: s.header(rev)}, nil
}

func (s *Server) MoveLeader(ctx context.Context, req *pb.MoveLeaderRequest) (*pb.MoveLeaderResponse, error) {
	if s.raft != nil {
		if err := s.raft.transferLeadership(ctx, req.TargetID); err != nil {
			return nil, err
		}
	}
	return &pb.MoveLeaderResponse{Header: s.header(s.store.Rev())}, nil
}

// StartCluster starts a multi-node Raft cluster of Servers.
func StartCluster(cfgs []Config) ([]*Server, error) {
	nodes := make([]*Server, len(cfgs))
	for i := range cfgs {
		s, err := New(cfgs[i])
		if err != nil {
			for j := range i {
				_ = nodes[j].Stop()
			}
			return nil, err
		}
		nodes[i] = s
	}
	for i, s := range nodes {
		if err := s.Start(); err != nil {
			for j := range len(nodes) {
				if j <= i {
					_ = nodes[j].Stop()
				}
			}
			return nil, err
		}
	}
	return nodes, nil
}

// RaftSnapshotsApplied returns the number of Raft snapshots applied on this node.
func (s *Server) RaftSnapshotsApplied() uint64 {
	if s.raft == nil {
		return 0
	}
	return s.raft.snapshotsApplied.Load()
}

// RaftLeaderChanges returns the number of Raft leader changes observed on this node.
func (s *Server) RaftLeaderChanges() uint64 {
	if s.raft == nil {
		return 0
	}
	return s.raft.leaderChanges.Load()
}

// RaftVoters returns the current Raft voting member IDs from raft.Status().Config.Voters.
func (s *Server) RaftVoters() []uint64 {
	if s.raft == nil {
		return []uint64{s.cfg.MemberID}
	}
	v, _ := s.raft.votersAndLearners()
	return v
}

// RaftLearners returns the current Raft learner member IDs from raft.Status().Config.Learners.
func (s *Server) RaftLearners() []uint64 {
	if s.raft == nil {
		return nil
	}
	_, l := s.raft.votersAndLearners()
	return l
}
