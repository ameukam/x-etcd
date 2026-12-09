package server

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ameukam/x-etcd/internal/api/authpb"
	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	"github.com/ameukam/x-etcd/mvcc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/ameukam/x-etcd/storage"
)

var keyAuthState = []byte("a/state")

type authPerm struct {
	PermType int32  `json:"perm_type"`
	Key      []byte `json:"key"`
	RangeEnd []byte `json:"range_end"`
}

type authUser struct {
	Name         string   `json:"name"`
	PasswordHash string   `json:"password_hash"`
	Roles        []string `json:"roles"`
}

type authRole struct {
	Name  string     `json:"name"`
	Perms []authPerm `json:"perms"`
}

type authSnapshot struct {
	Enabled     bool                 `json:"enabled"`
	Revision    uint64               `json:"revision"`
	TokenSecret string               `json:"token_secret,omitempty"`
	Users       map[string]*authUser `json:"users"`
	Roles       map[string]*authRole `json:"roles"`
}

type authManager struct {
	enabled     atomic.Bool
	mu          sync.RWMutex
	rev         uint64
	tokenSecret []byte
	users       map[string]*authUser
	roles       map[string]*authRole
	tokens      map[string]string // token -> username
	server      *Server
}

func newAuthManager(s *Server) (*authManager, error) {
	am := &authManager{
		users:  make(map[string]*authUser),
		roles:  make(map[string]*authRole),
		tokens: make(map[string]string),
		server: s,
	}
	if err := am.reload(); err != nil {
		return nil, err
	}
	return am, nil
}

func (am *authManager) reload() error {
	am.mu.Lock()
	defer am.mu.Unlock()
	raw, ok, err := am.server.backend.Get(keyAuthState)
	if err != nil {
		return err
	}
	if !ok {
		am.enabled.Store(false)
		am.rev = 0
		am.tokenSecret = nil
		clear(am.users)
		clear(am.roles)
		return nil
	}
	var snap authSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return err
	}
	am.enabled.Store(snap.Enabled)
	am.rev = snap.Revision
	if snap.TokenSecret != "" {
		if sec, err := hex.DecodeString(snap.TokenSecret); err == nil && len(sec) == 32 {
			am.tokenSecret = sec
		}
	}
	if snap.Users != nil {
		am.users = snap.Users
	} else {
		am.users = make(map[string]*authUser)
	}
	if snap.Roles != nil {
		am.roles = snap.Roles
	} else {
		am.roles = make(map[string]*authRole)
	}
	return nil
}

func (am *authManager) IsEnabled() bool {
	return am.enabled.Load()
}

func (am *authManager) ensureSecretLocked() {}
func (am *authManager) persistLocked(extraOp *storage.WriteOp) error {
	am.ensureSecretLocked()
	snap := authSnapshot{
		Enabled:     am.enabled.Load(),
		Revision:    am.rev,
		TokenSecret: hex.EncodeToString(am.tokenSecret),
		Users:       am.users,
		Roles:       am.roles,
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	ops := []storage.WriteOp{{
		Type:  storage.OpPut,
		Key:   keyAuthState,
		Value: raw,
	}}
	if extraOp != nil {
		ops = append(ops, *extraOp)
	}
	if err := am.server.backend.Batch(ops); err != nil {
		return &mvcc.BackendError{Err: err}
	}
	return nil
}

type authCommand struct {
	Op       string   `json:"op"`
	Name     string   `json:"name,omitempty"`
	Password string   `json:"password,omitempty"`
	Role     string   `json:"role,omitempty"`
	Perm     authPerm `json:"perm,omitempty"`
	Secret   string   `json:"secret,omitempty"`
}

func (s *Server) execAuth(ctx context.Context, cmd authCommand) error {
	if s.raft != nil {
		raw, err := json.Marshal(cmd) //nolint:gosec // G117: Raft auth replication command carries user password
		if err != nil {
			return err
		}
		_, err = s.raft.propose(ctx, raftOpAuth, raw)
		return err
	}
	return s.auth.apply(cmd, nil)
}

func (am *authManager) apply(cmd authCommand, extraOp *storage.WriteOp) error {
	persistExtra := func() error {
		if extraOp == nil {
			return nil
		}
		if err := am.server.backend.Batch([]storage.WriteOp{*extraOp}); err != nil {
			return &mvcc.BackendError{Err: err}
		}
		return nil
	}
	fail := func(appErr error) error {
		if berr := persistExtra(); berr != nil {
			return berr
		}
		return appErr
	}

	am.mu.Lock()
	defer am.mu.Unlock()
	switch cmd.Op {
	case "enable":
		root, ok := am.users["root"]
		if !ok {
			return fail(rpctypes.ErrRootUserNotExist)
		}
		hasRootRole := false
		for _, r := range root.Roles {
			if r == "root" {
				hasRootRole = true
				break
			}
		}
		if !hasRootRole {
			return fail(rpctypes.ErrRootRoleNotExist)
		}
		if len(am.tokenSecret) != 32 && cmd.Secret != "" {
			if sec, err := hex.DecodeString(cmd.Secret); err == nil && len(sec) == 32 {
				am.tokenSecret = sec
			}
		}
		am.enabled.Store(true)
	case "disable":
		am.enabled.Store(false)
	case "user_add":
		if cmd.Name == "" {
			return fail(rpctypes.ErrUserEmpty)
		}
		if _, exists := am.users[cmd.Name]; exists {
			return fail(rpctypes.ErrUserAlreadyExist)
		}
		am.users[cmd.Name] = &authUser{
			Name:         cmd.Name,
			PasswordHash: hashPassword(cmd.Name, cmd.Password),
		}
	case "user_del":
		if _, ok := am.users[cmd.Name]; !ok {
			return fail(rpctypes.ErrUserNotFound)
		}
		delete(am.users, cmd.Name)
		for tok, u := range am.tokens {
			if u == cmd.Name {
				delete(am.tokens, tok)
			}
		}
	case "user_pw":
		u, ok := am.users[cmd.Name]
		if !ok {
			return fail(rpctypes.ErrUserNotFound)
		}
		u.PasswordHash = hashPassword(cmd.Name, cmd.Password)
	case "user_grant_role":
		u, ok := am.users[cmd.Name]
		if !ok {
			return fail(rpctypes.ErrUserNotFound)
		}
		if _, ok := am.roles[cmd.Role]; !ok && cmd.Role != "root" {
			return fail(rpctypes.ErrRoleNotFound)
		}
		for _, r := range u.Roles {
			if r == cmd.Role {
				return persistExtra()
			}
		}
		u.Roles = append(u.Roles, cmd.Role)
		sort.Strings(u.Roles)
	case "user_revoke_role":
		u, ok := am.users[cmd.Name]
		if !ok {
			return fail(rpctypes.ErrUserNotFound)
		}
		out := u.Roles[:0]
		for _, r := range u.Roles {
			if r != cmd.Role {
				out = append(out, r)
			}
		}
		u.Roles = out
	case "role_add":
		if cmd.Name == "" {
			return fail(rpctypes.ErrRoleEmpty)
		}
		if _, exists := am.roles[cmd.Name]; exists {
			return fail(rpctypes.ErrRoleAlreadyExist)
		}
		am.roles[cmd.Name] = &authRole{Name: cmd.Name}
	case "role_del":
		if _, ok := am.roles[cmd.Name]; !ok {
			return fail(rpctypes.ErrRoleNotFound)
		}
		delete(am.roles, cmd.Name)
	case "role_grant_perm":
		r, ok := am.roles[cmd.Name]
		if !ok {
			return fail(rpctypes.ErrRoleNotFound)
		}
		replaced := false
		for i, p := range r.Perms {
			if bytes.Equal(p.Key, cmd.Perm.Key) && bytes.Equal(p.RangeEnd, cmd.Perm.RangeEnd) {
				r.Perms[i] = cmd.Perm
				replaced = true
				break
			}
		}
		if !replaced {
			r.Perms = append(r.Perms, cmd.Perm)
		}
	case "role_revoke_perm":
		r, ok := am.roles[cmd.Name]
		if !ok {
			return fail(rpctypes.ErrRoleNotFound)
		}
		out := r.Perms[:0]
		for _, p := range r.Perms {
			if bytes.Equal(p.Key, cmd.Perm.Key) && bytes.Equal(p.RangeEnd, cmd.Perm.RangeEnd) {
				continue
			}
			out = append(out, p)
		}
		r.Perms = out
	default:
		return persistExtra()
	}
	clear(am.tokens)
	am.rev++
	return am.persistLocked(extraOp)
}
func hashPassword(user, pass string) string {
	h := sha256.Sum256([]byte(user + ":" + pass))
	return hex.EncodeToString(h[:])
}

func (am *authManager) signTokenLocked(user string) string {
	var nonce [12]byte
	_, _ = rand.Read(nonce[:])
	if len(am.tokenSecret) != 32 {
		return hex.EncodeToString(nonce[:])
	}
	exp := time.Now().Add(time.Hour).Unix()
	payload := fmt.Sprintf("%s.%d.%d.%s", hex.EncodeToString([]byte(user)), am.rev, exp, hex.EncodeToString(nonce[:]))
	mac := hmac.New(sha256.New, am.tokenSecret)
	_, _ = mac.Write([]byte(payload))
	return payload + "." + hex.EncodeToString(mac.Sum(nil))
}

func (am *authManager) verifyTokenLocked(tok string) (string, bool) {
	if len(am.tokenSecret) != 32 {
		if user, ok := am.tokens[tok]; ok {
			if _, exists := am.users[user]; exists {
				return user, true
			}
		}
		return "", false
	}
	parts := strings.Split(tok, ".")
	if len(parts) != 5 {
		return "", false
	}
	payload := parts[0] + "." + parts[1] + "." + parts[2] + "." + parts[3]
	mac := hmac.New(sha256.New, am.tokenSecret)
	_, _ = mac.Write([]byte(payload))
	want := hex.EncodeToString(mac.Sum(nil))
	if !hmac.Equal([]byte(want), []byte(parts[4])) {
		return "", false
	}
	tokRev, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil || tokRev != am.rev {
		return "", false
	}
	exp, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || time.Now().Unix() > exp {
		return "", false
	}
	ub, err := hex.DecodeString(parts[0])
	if err != nil {
		return "", false
	}
	user := string(ub)
	if _, exists := am.users[user]; !exists {
		return "", false
	}
	return user, true
}

func (am *authManager) userFromCtx(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", rpctypes.ErrUserEmpty
	}
	vals := md.Get("token")
	if len(vals) == 0 || vals[0] == "" {
		return "", rpctypes.ErrUserEmpty
	}
	am.mu.RLock()
	user, ok := am.verifyTokenLocked(vals[0])
	am.mu.RUnlock()
	if !ok {
		return "", rpctypes.ErrInvalidAuthToken
	}
	return user, nil
}

func (am *authManager) isRootLocked(username string) bool {
	u, ok := am.users[username]
	if !ok {
		return false
	}
	for _, r := range u.Roles {
		if r == "root" {
			return true
		}
	}
	return false
}

func (am *authManager) requireRoot(ctx context.Context) error {
	if !am.enabled.Load() {
		return nil
	}
	user, err := am.userFromCtx(ctx)
	if err != nil {
		return err
	}
	am.mu.RLock()
	ok := am.isRootLocked(user)
	am.mu.RUnlock()
	if !ok {
		return rpctypes.ErrPermissionDenied
	}
	return nil
}

func (am *authManager) AuthorizeRange(ctx context.Context, key, rangeEnd []byte, write bool) error {
	if !am.enabled.Load() {
		return nil
	}
	user, err := am.userFromCtx(ctx)
	if err != nil {
		return err
	}
	am.mu.RLock()
	defer am.mu.RUnlock()
	if am.isRootLocked(user) {
		return nil
	}
	u, ok := am.users[user]
	if !ok {
		return rpctypes.ErrUserNotFound
	}
	for _, rname := range u.Roles {
		role, ok := am.roles[rname]
		if !ok {
			continue
		}
		for _, p := range role.Perms {
			if write && p.PermType != int32(authpb.WRITE) && p.PermType != int32(authpb.READWRITE) {
				continue
			}
			if !write && p.PermType != int32(authpb.READ) && p.PermType != int32(authpb.READWRITE) {
				continue
			}
			if permCovers(p.Key, p.RangeEnd, key, rangeEnd) {
				return nil
			}
		}
	}
	return rpctypes.ErrPermissionDenied
}

func permCovers(pKey, pEnd, reqKey, reqEnd []byte) bool {
	if len(pEnd) == 0 {
		return len(reqEnd) == 0 && bytes.Equal(pKey, reqKey)
	}
	if !bytes.Equal(pKey, []byte{0}) && bytes.Compare(reqKey, pKey) < 0 {
		return false
	}
	if bytes.Equal(pEnd, []byte{0}) {
		return true
	}
	if len(reqEnd) == 0 {
		return bytes.Compare(reqKey, pEnd) < 0
	}
	if bytes.Equal(reqEnd, []byte{0}) {
		return false
	}
	return bytes.Compare(reqEnd, pEnd) <= 0
}

func (am *authManager) authorizeTxn(ctx context.Context, req *pb.TxnRequest) error {
	if !am.enabled.Load() {
		return nil
	}
	for _, c := range req.Compare {
		if err := am.AuthorizeRange(ctx, c.Key, c.RangeEnd, false); err != nil {
			return err
		}
	}
	checkOps := func(ops []*pb.RequestOp) error {
		for _, op := range ops {
			switch r := op.Request.(type) {
			case *pb.RequestOp_RequestRange:
				if err := am.AuthorizeRange(ctx, r.RequestRange.Key, r.RequestRange.RangeEnd, false); err != nil {
					return err
				}
			case *pb.RequestOp_RequestPut:
				if err := am.AuthorizeRange(ctx, r.RequestPut.Key, nil, true); err != nil {
					return err
				}
			case *pb.RequestOp_RequestDeleteRange:
				if err := am.AuthorizeRange(ctx, r.RequestDeleteRange.Key, r.RequestDeleteRange.RangeEnd, true); err != nil {
					return err
				}
			case *pb.RequestOp_RequestTxn:
				if err := am.authorizeTxn(ctx, r.RequestTxn); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := checkOps(req.Success); err != nil {
		return err
	}
	return checkOps(req.Failure)
}

func (s *Server) authUnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if !s.auth.IsEnabled() {
		return handler(ctx, req)
	}
	switch info.FullMethod {
	case "/etcdserverpb.Auth/Authenticate", "/etcdserverpb.Auth/AuthStatus", "/etcdserverpb.Maintenance/Status":
		return handler(ctx, req)
	case "/etcdserverpb.KV/Range":
		r, _ := req.(*pb.RangeRequest)
		if err := s.auth.AuthorizeRange(ctx, r.Key, r.RangeEnd, false); err != nil {
			return nil, err
		}
	case "/etcdserverpb.KV/Put":
		r, _ := req.(*pb.PutRequest)
		if err := s.auth.AuthorizeRange(ctx, r.Key, nil, true); err != nil {
			return nil, err
		}
	case "/etcdserverpb.KV/DeleteRange":
		r, _ := req.(*pb.DeleteRangeRequest)
		if err := s.auth.AuthorizeRange(ctx, r.Key, r.RangeEnd, true); err != nil {
			return nil, err
		}
	case "/etcdserverpb.KV/Txn":
		r, _ := req.(*pb.TxnRequest)
		if err := s.auth.authorizeTxn(ctx, r); err != nil {
			return nil, err
		}
	case "/etcdserverpb.KV/Compact":
		if _, err := s.auth.userFromCtx(ctx); err != nil {
			return nil, err
		}
	default:
		if err := s.auth.requireRoot(ctx); err != nil {
			return nil, err
		}
	}
	return handler(ctx, req)
}

// --- Auth gRPC RPCs ---

func (s *Server) AuthEnable(ctx context.Context, _ *pb.AuthEnableRequest) (*pb.AuthEnableResponse, error) {
	var sec [32]byte
	_, _ = rand.Read(sec[:])
	if err := s.execAuth(ctx, authCommand{Op: "enable", Secret: hex.EncodeToString(sec[:])}); err != nil {
		return nil, err
	}
	return &pb.AuthEnableResponse{Header: s.header(s.store.Rev())}, nil
}

func (s *Server) AuthDisable(ctx context.Context, _ *pb.AuthDisableRequest) (*pb.AuthDisableResponse, error) {
	if err := s.execAuth(ctx, authCommand{Op: "disable"}); err != nil {
		return nil, err
	}
	return &pb.AuthDisableResponse{Header: s.header(s.store.Rev())}, nil
}

func (s *Server) AuthStatus(ctx context.Context, _ *pb.AuthStatusRequest) (*pb.AuthStatusResponse, error) {
	s.auth.mu.RLock()
	rev := s.auth.rev
	s.auth.mu.RUnlock()
	return &pb.AuthStatusResponse{
		Header:       s.header(s.store.Rev()),
		Enabled:      s.auth.IsEnabled(),
		AuthRevision: rev,
	}, nil
}

func (s *Server) Authenticate(ctx context.Context, req *pb.AuthenticateRequest) (*pb.AuthenticateResponse, error) {
	s.auth.mu.Lock()
	defer s.auth.mu.Unlock()
	u, ok := s.auth.users[req.Name]
	if !ok || u.PasswordHash != hashPassword(req.Name, req.Password) {
		return nil, rpctypes.ErrAuthFailed
	}
	tok := s.auth.signTokenLocked(req.Name)
	if len(s.auth.tokenSecret) != 32 {
		s.auth.tokens[tok] = req.Name
	}
	return &pb.AuthenticateResponse{
		Header: s.header(s.store.Rev()),
		Token:  tok,
	}, nil
}

func (s *Server) UserAdd(ctx context.Context, req *pb.AuthUserAddRequest) (*pb.AuthUserAddResponse, error) {
	if err := s.execAuth(ctx, authCommand{Op: "user_add", Name: req.Name, Password: req.Password}); err != nil {
		return nil, err
	}
	return &pb.AuthUserAddResponse{Header: s.header(s.store.Rev())}, nil
}

func (s *Server) UserGet(ctx context.Context, req *pb.AuthUserGetRequest) (*pb.AuthUserGetResponse, error) {
	s.auth.mu.RLock()
	defer s.auth.mu.RUnlock()
	u, ok := s.auth.users[req.Name]
	if !ok {
		return nil, rpctypes.ErrUserNotFound
	}
	roles := append([]string(nil), u.Roles...)
	return &pb.AuthUserGetResponse{
		Header: s.header(s.store.Rev()),
		Roles:  roles,
	}, nil
}

func (s *Server) UserList(ctx context.Context, _ *pb.AuthUserListRequest) (*pb.AuthUserListResponse, error) {
	s.auth.mu.RLock()
	defer s.auth.mu.RUnlock()
	users := make([]string, 0, len(s.auth.users))
	for name := range s.auth.users {
		users = append(users, name)
	}
	sort.Strings(users)
	return &pb.AuthUserListResponse{
		Header: s.header(s.store.Rev()),
		Users:  users,
	}, nil
}

func (s *Server) UserDelete(ctx context.Context, req *pb.AuthUserDeleteRequest) (*pb.AuthUserDeleteResponse, error) {
	if err := s.execAuth(ctx, authCommand{Op: "user_del", Name: req.Name}); err != nil {
		return nil, err
	}
	return &pb.AuthUserDeleteResponse{Header: s.header(s.store.Rev())}, nil
}

func (s *Server) UserChangePassword(ctx context.Context, req *pb.AuthUserChangePasswordRequest) (*pb.AuthUserChangePasswordResponse, error) {
	if err := s.execAuth(ctx, authCommand{Op: "user_pw", Name: req.Name, Password: req.Password}); err != nil {
		return nil, err
	}
	return &pb.AuthUserChangePasswordResponse{Header: s.header(s.store.Rev())}, nil
}

func (s *Server) UserGrantRole(ctx context.Context, req *pb.AuthUserGrantRoleRequest) (*pb.AuthUserGrantRoleResponse, error) {
	if err := s.execAuth(ctx, authCommand{Op: "user_grant_role", Name: req.User, Role: req.Role}); err != nil {
		return nil, err
	}
	return &pb.AuthUserGrantRoleResponse{Header: s.header(s.store.Rev())}, nil
}

func (s *Server) UserRevokeRole(ctx context.Context, req *pb.AuthUserRevokeRoleRequest) (*pb.AuthUserRevokeRoleResponse, error) {
	if err := s.execAuth(ctx, authCommand{Op: "user_revoke_role", Name: req.Name, Role: req.Role}); err != nil {
		return nil, err
	}
	return &pb.AuthUserRevokeRoleResponse{Header: s.header(s.store.Rev())}, nil
}

func (s *Server) RoleAdd(ctx context.Context, req *pb.AuthRoleAddRequest) (*pb.AuthRoleAddResponse, error) {
	if err := s.execAuth(ctx, authCommand{Op: "role_add", Name: req.Name}); err != nil {
		return nil, err
	}
	return &pb.AuthRoleAddResponse{Header: s.header(s.store.Rev())}, nil
}

func (s *Server) RoleGet(ctx context.Context, req *pb.AuthRoleGetRequest) (*pb.AuthRoleGetResponse, error) {
	s.auth.mu.RLock()
	defer s.auth.mu.RUnlock()
	r, ok := s.auth.roles[req.Role]
	if !ok {
		return nil, rpctypes.ErrRoleNotFound
	}
	perms := make([]*authpb.Permission, len(r.Perms))
	for i, p := range r.Perms {
		perms[i] = &authpb.Permission{
			PermType: authpb.Permission_Type(p.PermType),
			Key:      p.Key,
			RangeEnd: p.RangeEnd,
		}
	}
	return &pb.AuthRoleGetResponse{
		Header: s.header(s.store.Rev()),
		Perm:   perms,
	}, nil
}

func (s *Server) RoleList(ctx context.Context, _ *pb.AuthRoleListRequest) (*pb.AuthRoleListResponse, error) {
	s.auth.mu.RLock()
	defer s.auth.mu.RUnlock()
	roles := make([]string, 0, len(s.auth.roles))
	for name := range s.auth.roles {
		roles = append(roles, name)
	}
	sort.Strings(roles)
	return &pb.AuthRoleListResponse{
		Header: s.header(s.store.Rev()),
		Roles:  roles,
	}, nil
}

func (s *Server) RoleDelete(ctx context.Context, req *pb.AuthRoleDeleteRequest) (*pb.AuthRoleDeleteResponse, error) {
	if err := s.execAuth(ctx, authCommand{Op: "role_del", Name: req.Role}); err != nil {
		return nil, err
	}
	return &pb.AuthRoleDeleteResponse{Header: s.header(s.store.Rev())}, nil
}

func (s *Server) RoleGrantPermission(ctx context.Context, req *pb.AuthRoleGrantPermissionRequest) (*pb.AuthRoleGrantPermissionResponse, error) {
	if req.Perm == nil {
		return nil, rpctypes.ErrPermissionNotGranted
	}
	p := authPerm{
		PermType: int32(req.Perm.PermType),
		Key:      append([]byte(nil), req.Perm.Key...),
		RangeEnd: append([]byte(nil), req.Perm.RangeEnd...),
	}
	if err := s.execAuth(ctx, authCommand{Op: "role_grant_perm", Name: req.Name, Perm: p}); err != nil {
		return nil, err
	}
	return &pb.AuthRoleGrantPermissionResponse{Header: s.header(s.store.Rev())}, nil
}

func (s *Server) RoleRevokePermission(ctx context.Context, req *pb.AuthRoleRevokePermissionRequest) (*pb.AuthRoleRevokePermissionResponse, error) {
	p := authPerm{
		Key:      append([]byte(nil), req.Key...),
		RangeEnd: append([]byte(nil), req.RangeEnd...),
	}
	if err := s.execAuth(ctx, authCommand{Op: "role_revoke_perm", Name: req.Role, Perm: p}); err != nil {
		return nil, err
	}
	return &pb.AuthRoleRevokePermissionResponse{Header: s.header(s.store.Rev())}, nil
}
