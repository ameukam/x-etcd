// Package client implements an in-tree high-performance etcd v3 gRPC client
// with P2C EWMA latency-aware endpoint selection, multiplexed Watch streams,
// coalesced LeaseKeepAlive, and optional snappy compression.
package client

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/ameukam/x-etcd/internal/api/authpb"
	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	"github.com/ameukam/x-etcd/internal/api/wire"
)

// Type aliases matching etcd clientv3 ergonomics.
type (
	PutResponse                      = pb.PutResponse
	GetResponse                      = pb.RangeResponse
	DeleteResponse                   = pb.DeleteRangeResponse
	TxnResponse                      = pb.TxnResponse
	CompactResponse                  = pb.CompactionResponse
	LeaseID                          = int64
	LeaseGrantResponse               = pb.LeaseGrantResponse
	LeaseRevokeResponse              = pb.LeaseRevokeResponse
	LeaseKeepAliveResponse           = pb.LeaseKeepAliveResponse
	LeaseTimeToLiveResponse          = pb.LeaseTimeToLiveResponse
	LeaseLeasesResponse              = pb.LeaseLeasesResponse
	MemberListResponse               = pb.MemberListResponse
	MemberAddResponse                = pb.MemberAddResponse
	MemberUpdateResponse             = pb.MemberUpdateResponse
	MemberPromoteResponse            = pb.MemberPromoteResponse
	MemberRemoveResponse             = pb.MemberRemoveResponse
	StatusResponse                   = pb.StatusResponse
	DefragmentResponse               = pb.DefragmentResponse
	HashKVResponse                   = pb.HashKVResponse
	AlarmResponse                    = pb.AlarmResponse
	AlarmMember                      = pb.AlarmMember
	MoveLeaderResponse               = pb.MoveLeaderResponse
	AuthEnableResponse               = pb.AuthEnableResponse
	AuthDisableResponse              = pb.AuthDisableResponse
	AuthStatusResponse               = pb.AuthStatusResponse
	AuthUserAddResponse              = pb.AuthUserAddResponse
	AuthUserGetResponse              = pb.AuthUserGetResponse
	AuthUserListResponse             = pb.AuthUserListResponse
	AuthUserDeleteResponse           = pb.AuthUserDeleteResponse
	AuthRoleAddResponse              = pb.AuthRoleAddResponse
	AuthRoleGetResponse              = pb.AuthRoleGetResponse
	AuthRoleListResponse             = pb.AuthRoleListResponse
	AuthRoleDeleteResponse           = pb.AuthRoleDeleteResponse
	AuthRoleGrantPermissionResponse  = pb.AuthRoleGrantPermissionResponse
	AuthRoleRevokePermissionResponse = pb.AuthRoleRevokePermissionResponse
	AuthUserGrantRoleResponse        = pb.AuthUserGrantRoleResponse
	AuthUserRevokeRoleResponse       = pb.AuthUserRevokeRoleResponse
	AuthUserChangePasswordResponse   = pb.AuthUserChangePasswordResponse
	Event                            = mvccpb.Event
	PermissionType                   = authpb.Permission_Type
)

const (
	EventTypePut    = mvccpb.PUT
	EventTypeDelete = mvccpb.DELETE

	PermRead      = authpb.READ
	PermWrite     = authpb.WRITE
	PermReadWrite = authpb.READWRITE
)

// Config configures a high-performance in-tree x-etcd Client.
type Config struct {
	Endpoints   []string
	DialTimeout time.Duration
	TLS         *tls.Config
	Username    string
	Password    string
	UseSnappy   bool
}

type epConn struct {
	addr      string
	cc        *grpc.ClientConn
	kv        pb.KVClient
	watch     pb.WatchClient
	lease     pb.LeaseClient
	auth      pb.AuthClient
	cluster   pb.ClusterClient
	maint     pb.MaintenanceClient
	ewmaNS    atomic.Int64 // EWMA latency in nanoseconds for P2C balancing
	unhealthy atomic.Int64 // unix nanos until endpoint is deprioritized
}

func (e *epConn) recordLatency(d time.Duration, err error) {
	if err != nil {
		if st, ok := status.FromError(err); ok && (st.Code() == codes.Unavailable || st.Code() == codes.DeadlineExceeded) {
			e.unhealthy.Store(time.Now().Add(500 * time.Millisecond).UnixNano())
			return
		}
	}
	e.unhealthy.Store(0)
	ns := d.Nanoseconds()
	if ns < 1 {
		ns = 1
	}
	for {
		old := e.ewmaNS.Load()
		var next int64
		if old == 0 {
			next = ns
		} else {
			next = (3*old + ns) / 4
		}
		if e.ewmaNS.CompareAndSwap(old, next) {
			return
		}
	}
}

// Client is a high-performance etcd v3 gRPC client with P2C latency-aware
// endpoint selection, multiplexed Watch, and coalesced LeaseKeepAlive.
type Client struct {
	cfg      Config
	eps      []*epConn
	callOpts []grpc.CallOption

	tokenMu sync.RWMutex
	token   string

	watchMu  sync.Mutex
	watchMgr *watchManager

	leaseMu  sync.Mutex
	leaseMgr *leaseManager

	closed atomic.Bool
}

// New creates a new Client connected to cfg.Endpoints.
func New(cfg Config) (*Client, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("client: at least one endpoint is required")
	}
	var dialOpts []grpc.DialOption
	if cfg.TLS != nil {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(cfg.TLS)))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	dialOpts = append(dialOpts,
		grpc.WithDefaultCallOptions(
			grpc.ForceCodecV2(wire.Codec()),
			grpc.MaxCallRecvMsgSize(64*1024*1024),
			grpc.MaxCallSendMsgSize(64*1024*1024),
		),
		grpc.WithInitialWindowSize(4*1024*1024),
		grpc.WithInitialConnWindowSize(16*1024*1024),
	)

	eps := make([]*epConn, 0, len(cfg.Endpoints))
	for _, raw := range cfg.Endpoints {
		addr := strings.TrimPrefix(strings.TrimPrefix(raw, "http://"), "https://")
		if strings.HasPrefix(addr, "unixs://") {
			addr = "unix://" + strings.TrimPrefix(addr, "unixs://")
		}
		cc, err := grpc.NewClient(addr, dialOpts...)
		if err != nil {
			for _, e := range eps {
				_ = e.cc.Close()
			}
			return nil, err
		}
		eps = append(eps, &epConn{
			addr:    addr,
			cc:      cc,
			kv:      pb.NewKVClient(cc),
			watch:   pb.NewWatchClient(cc),
			lease:   pb.NewLeaseClient(cc),
			auth:    pb.NewAuthClient(cc),
			cluster: pb.NewClusterClient(cc),
			maint:   pb.NewMaintenanceClient(cc),
		})
	}

	c := &Client{cfg: cfg, eps: eps}
	if cfg.UseSnappy {
		c.callOpts = append(c.callOpts, grpc.UseCompressor("snappy"))
	}
	if cfg.Username != "" {
		timeout := cfg.DialTimeout
		if timeout <= 0 {
			timeout = 3 * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		err := c.authenticate(ctx)
		cancel()
		if err != nil {
			_ = c.Close()
			return nil, err
		}
	}
	return c, nil
}

// Close shuts down all background watch/lease streams and gRPC connections.
func (c *Client) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	c.watchMu.Lock()
	if c.watchMgr != nil {
		c.watchMgr.close()
	}
	c.watchMu.Unlock()

	c.leaseMu.Lock()
	if c.leaseMgr != nil {
		c.leaseMgr.close()
	}
	c.leaseMu.Unlock()

	var firstErr error
	for _, e := range c.eps {
		if err := e.cc.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// pickEndpoint selects the lowest-EWMA-latency healthy endpoint using Power-of-Two-Choices.
func (c *Client) pickEndpoint() *epConn {
	n := len(c.eps)
	if n == 1 {
		return c.eps[0]
	}
	now := time.Now().UnixNano()
	a := c.eps[rand.IntN(n)]
	b := c.eps[rand.IntN(n)]
	if a == b {
		b = c.eps[(rand.IntN(n-1)+1)%n]
	}
	aBad := a.unhealthy.Load() > now
	bBad := b.unhealthy.Load() > now
	if aBad && !bBad {
		return b
	}
	if bBad && !aBad {
		return a
	}
	if b.ewmaNS.Load() < a.ewmaNS.Load() {
		return b
	}
	return a
}

func (c *Client) endpointByAddr(target string) *epConn {
	clean := strings.TrimPrefix(strings.TrimPrefix(target, "http://"), "https://")
	for _, e := range c.eps {
		if e.addr == clean {
			return e
		}
	}
	return c.eps[0]
}

func (c *Client) withAuth(ctx context.Context) context.Context {
	c.tokenMu.RLock()
	tok := c.token
	c.tokenMu.RUnlock()
	if tok == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "token", tok)
}

func (c *Client) authenticate(ctx context.Context) error {
	ep := c.pickEndpoint()
	resp, err := ep.auth.Authenticate(ctx, &pb.AuthenticateRequest{
		Name:     c.cfg.Username,
		Password: c.cfg.Password,
	}, c.callOpts...)
	if err != nil {
		return rpctypes.Error(err)
	}
	c.tokenMu.Lock()
	c.token = resp.Token
	c.tokenMu.Unlock()
	return nil
}

func isRetryable(err error) bool {
	if err == nil {
		return false
	}
	mapped := rpctypes.Error(err)
	if errors.Is(mapped, rpctypes.ErrNoLeader) || errors.Is(mapped, rpctypes.ErrLeaderChanged) {
		return true
	}
	if st, ok := status.FromError(err); ok {
		return st.Code() == codes.Unavailable
	}
	return false
}

func doRPC[Resp any](c *Client, ctx context.Context, fn func(context.Context, *epConn) (*Resp, error)) (*Resp, error) {
	maxAttempts := max(len(c.eps), 1)
	if maxAttempts > 3 {
		maxAttempts = 3
	}
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		ep := c.pickEndpoint()
		if attempt > 0 && len(c.eps) > 1 {
			ep = c.eps[attempt%len(c.eps)]
		}
		t0 := time.Now()
		resp, err := fn(c.withAuth(ctx), ep)
		ep.recordLatency(time.Since(t0), err)
		if err == nil {
			return resp, nil
		}
		mapped := rpctypes.Error(err)
		if errors.Is(mapped, rpctypes.ErrInvalidAuthToken) && c.cfg.Username != "" {
			if aerr := c.authenticate(ctx); aerr == nil {
				resp, err = fn(c.withAuth(ctx), ep)
				if err == nil {
					return resp, nil
				}
				mapped = rpctypes.Error(err)
			}
		}
		lastErr = mapped
		if !isRetryable(err) || ctx.Err() != nil {
			return nil, lastErr
		}
	}
	return nil, lastErr
}

// --- Cluster API ---

func (c *Client) MemberList(ctx context.Context) (*MemberListResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*MemberListResponse, error) {
		return ep.cluster.MemberList(ctx, &pb.MemberListRequest{}, c.callOpts...)
	})
}

func (c *Client) MemberAdd(ctx context.Context, peerAddrs []string) (*MemberAddResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*MemberAddResponse, error) {
		return ep.cluster.MemberAdd(ctx, &pb.MemberAddRequest{PeerURLs: peerAddrs}, c.callOpts...)
	})
}

func (c *Client) MemberAddAsLearner(ctx context.Context, peerAddrs []string) (*MemberAddResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*MemberAddResponse, error) {
		return ep.cluster.MemberAdd(ctx, &pb.MemberAddRequest{PeerURLs: peerAddrs, IsLearner: true}, c.callOpts...)
	})
}

func (c *Client) MemberUpdate(ctx context.Context, id uint64, peerAddrs []string) (*MemberUpdateResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*MemberUpdateResponse, error) {
		return ep.cluster.MemberUpdate(ctx, &pb.MemberUpdateRequest{ID: id, PeerURLs: peerAddrs}, c.callOpts...)
	})
}

func (c *Client) MemberPromote(ctx context.Context, id uint64) (*MemberPromoteResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*MemberPromoteResponse, error) {
		return ep.cluster.MemberPromote(ctx, &pb.MemberPromoteRequest{ID: id}, c.callOpts...)
	})
}

func (c *Client) MemberRemove(ctx context.Context, id uint64) (*MemberRemoveResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*MemberRemoveResponse, error) {
		return ep.cluster.MemberRemove(ctx, &pb.MemberRemoveRequest{ID: id}, c.callOpts...)
	})
}

// --- Auth API ---

func (c *Client) AuthEnable(ctx context.Context) (*AuthEnableResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthEnableResponse, error) {
		return ep.auth.AuthEnable(ctx, &pb.AuthEnableRequest{}, c.callOpts...)
	})
}

func (c *Client) AuthDisable(ctx context.Context) (*AuthDisableResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthDisableResponse, error) {
		return ep.auth.AuthDisable(ctx, &pb.AuthDisableRequest{}, c.callOpts...)
	})
}

func (c *Client) AuthStatus(ctx context.Context) (*AuthStatusResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthStatusResponse, error) {
		return ep.auth.AuthStatus(ctx, &pb.AuthStatusRequest{}, c.callOpts...)
	})
}

func (c *Client) UserAdd(ctx context.Context, name, password string) (*AuthUserAddResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthUserAddResponse, error) {
		return ep.auth.UserAdd(ctx, &pb.AuthUserAddRequest{Name: name, Password: password}, c.callOpts...)
	})
}

func (c *Client) UserGet(ctx context.Context, name string) (*AuthUserGetResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthUserGetResponse, error) {
		return ep.auth.UserGet(ctx, &pb.AuthUserGetRequest{Name: name}, c.callOpts...)
	})
}

func (c *Client) UserList(ctx context.Context) (*AuthUserListResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthUserListResponse, error) {
		return ep.auth.UserList(ctx, &pb.AuthUserListRequest{}, c.callOpts...)
	})
}

func (c *Client) UserDelete(ctx context.Context, name string) (*AuthUserDeleteResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthUserDeleteResponse, error) {
		return ep.auth.UserDelete(ctx, &pb.AuthUserDeleteRequest{Name: name}, c.callOpts...)
	})
}

func (c *Client) UserChangePassword(ctx context.Context, name, password string) (*AuthUserChangePasswordResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthUserChangePasswordResponse, error) {
		return ep.auth.UserChangePassword(ctx, &pb.AuthUserChangePasswordRequest{Name: name, Password: password}, c.callOpts...)
	})
}

func (c *Client) UserGrantRole(ctx context.Context, user, role string) (*AuthUserGrantRoleResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthUserGrantRoleResponse, error) {
		return ep.auth.UserGrantRole(ctx, &pb.AuthUserGrantRoleRequest{User: user, Role: role}, c.callOpts...)
	})
}

func (c *Client) UserRevokeRole(ctx context.Context, name, role string) (*AuthUserRevokeRoleResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthUserRevokeRoleResponse, error) {
		return ep.auth.UserRevokeRole(ctx, &pb.AuthUserRevokeRoleRequest{Name: name, Role: role}, c.callOpts...)
	})
}

func (c *Client) RoleAdd(ctx context.Context, name string) (*AuthRoleAddResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthRoleAddResponse, error) {
		return ep.auth.RoleAdd(ctx, &pb.AuthRoleAddRequest{Name: name}, c.callOpts...)
	})
}

func (c *Client) RoleGet(ctx context.Context, role string) (*AuthRoleGetResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthRoleGetResponse, error) {
		return ep.auth.RoleGet(ctx, &pb.AuthRoleGetRequest{Role: role}, c.callOpts...)
	})
}

func (c *Client) RoleList(ctx context.Context) (*AuthRoleListResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthRoleListResponse, error) {
		return ep.auth.RoleList(ctx, &pb.AuthRoleListRequest{}, c.callOpts...)
	})
}

func (c *Client) RoleDelete(ctx context.Context, role string) (*AuthRoleDeleteResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthRoleDeleteResponse, error) {
		return ep.auth.RoleDelete(ctx, &pb.AuthRoleDeleteRequest{Role: role}, c.callOpts...)
	})
}

func (c *Client) RoleGrantPermission(ctx context.Context, name, key, rangeEnd string, permType PermissionType) (*AuthRoleGrantPermissionResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthRoleGrantPermissionResponse, error) {
		return ep.auth.RoleGrantPermission(ctx, &pb.AuthRoleGrantPermissionRequest{
			Name: name,
			Perm: &authpb.Permission{
				PermType: permType,
				Key:      []byte(key),
				RangeEnd: []byte(rangeEnd),
			},
		}, c.callOpts...)
	})
}

func (c *Client) RoleRevokePermission(ctx context.Context, role, key, rangeEnd string) (*AuthRoleRevokePermissionResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AuthRoleRevokePermissionResponse, error) {
		return ep.auth.RoleRevokePermission(ctx, &pb.AuthRoleRevokePermissionRequest{
			Role:     role,
			Key:      []byte(key),
			RangeEnd: []byte(rangeEnd),
		}, c.callOpts...)
	})
}

// --- Maintenance API ---

func (c *Client) Status(ctx context.Context, endpoint string) (*StatusResponse, error) {
	ep := c.endpointByAddr(endpoint)
	resp, err := ep.maint.Status(c.withAuth(ctx), &pb.StatusRequest{}, c.callOpts...)
	return resp, rpctypes.Error(err)
}

func (c *Client) Defragment(ctx context.Context, endpoint string) (*DefragmentResponse, error) {
	ep := c.endpointByAddr(endpoint)
	resp, err := ep.maint.Defragment(c.withAuth(ctx), &pb.DefragmentRequest{}, c.callOpts...)
	return resp, rpctypes.Error(err)
}

func (c *Client) HashKV(ctx context.Context, endpoint string, rev int64) (*HashKVResponse, error) {
	ep := c.endpointByAddr(endpoint)
	resp, err := ep.maint.HashKV(c.withAuth(ctx), &pb.HashKVRequest{Revision: rev}, c.callOpts...)
	return resp, rpctypes.Error(err)
}

func (c *Client) AlarmList(ctx context.Context) (*AlarmResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AlarmResponse, error) {
		return ep.maint.Alarm(ctx, &pb.AlarmRequest{Action: pb.AlarmRequest_GET}, c.callOpts...)
	})
}

func (c *Client) AlarmDisarm(ctx context.Context, m *AlarmMember) (*AlarmResponse, error) {
	req := &pb.AlarmRequest{Action: pb.AlarmRequest_DEACTIVATE}
	if m != nil {
		req.MemberID = m.MemberID
		req.Alarm = m.Alarm
	}
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*AlarmResponse, error) {
		return ep.maint.Alarm(ctx, req, c.callOpts...)
	})
}

func (c *Client) MoveLeader(ctx context.Context, transfereeID uint64) (*MoveLeaderResponse, error) {
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*MoveLeaderResponse, error) {
		return ep.maint.MoveLeader(ctx, &pb.MoveLeaderRequest{TargetID: transfereeID}, c.callOpts...)
	})
}

func (c *Client) Snapshot(ctx context.Context) (io.ReadCloser, error) {
	ep := c.pickEndpoint()
	stream, err := ep.maint.Snapshot(c.withAuth(ctx), &pb.SnapshotRequest{}, c.callOpts...)
	if err != nil {
		return nil, rpctypes.Error(err)
	}
	pr, pw := io.Pipe()
	go func() {
		for {
			resp, rerr := stream.Recv()
			if errors.Is(rerr, io.EOF) {
				_ = pw.Close()
				return
			}
			if rerr != nil {
				_ = pw.CloseWithError(rpctypes.Error(rerr))
				return
			}
			if len(resp.Blob) > 0 {
				if _, werr := pw.Write(resp.Blob); werr != nil {
					return
				}
			}
			if resp.RemainingBytes == 0 {
				_ = pw.Close()
				return
			}
		}
	}()
	return pr, nil
}
