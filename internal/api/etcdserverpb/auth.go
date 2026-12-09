package etcdserverpb

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/ameukam/x-etcd/internal/api/authpb"
	"github.com/ameukam/x-etcd/internal/api/wire"
)

// --- Auth messages ---

type AuthEnableRequest struct{}

func (*AuthEnableRequest) SizeVT() int              { return 0 }
func (*AuthEnableRequest) MarshalToVT([]byte) int   { return 0 }
func (*AuthEnableRequest) UnmarshalVT([]byte) error { return nil }

type AuthEnableResponse struct{ Header *ResponseHeader }

func (r *AuthEnableResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *AuthEnableResponse) MarshalToVT(d []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(d[:0], 1, r.Header))
}
func (r *AuthEnableResponse) UnmarshalVT(s []byte) error { return unmarshalHeaderOnly(s, &r.Header) }

type AuthDisableRequest struct{}

func (*AuthDisableRequest) SizeVT() int              { return 0 }
func (*AuthDisableRequest) MarshalToVT([]byte) int   { return 0 }
func (*AuthDisableRequest) UnmarshalVT([]byte) error { return nil }

type AuthDisableResponse struct{ Header *ResponseHeader }

func (r *AuthDisableResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *AuthDisableResponse) MarshalToVT(d []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(d[:0], 1, r.Header))
}
func (r *AuthDisableResponse) UnmarshalVT(s []byte) error { return unmarshalHeaderOnly(s, &r.Header) }

type AuthStatusRequest struct{}

func (*AuthStatusRequest) SizeVT() int              { return 0 }
func (*AuthStatusRequest) MarshalToVT([]byte) int   { return 0 }
func (*AuthStatusRequest) UnmarshalVT([]byte) error { return nil }

type AuthStatusResponse struct {
	Header       *ResponseHeader
	Enabled      bool
	AuthRevision uint64
}

func (r *AuthStatusResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if r.Enabled {
		n += wire.SizeVarintField(2, 1)
	}
	if r.AuthRevision != 0 {
		n += wire.SizeVarintField(3, r.AuthRevision)
	}
	return n
}
func (r *AuthStatusResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if r.Enabled {
		b = wire.AppendVarintField(b, 2, 1)
	}
	if r.AuthRevision != 0 {
		b = wire.AppendVarintField(b, 3, r.AuthRevision)
	}
	return len(b)
}
func (r *AuthStatusResponse) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			if r.Header == nil {
				r.Header = &ResponseHeader{}
			}
			if err := r.Header.UnmarshalVT(v); err != nil {
				return err
			}
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Enabled = v != 0
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.AuthRevision = v
			src = src[m:]
		default:
			var err error
			src, err = wire.SkipField(src, num, typ)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

type AuthenticateRequest struct {
	Name     string
	Password string
}

func (r *AuthenticateRequest) SizeVT() int { return sizeTwoStrings(r.Name, r.Password) }
func (r *AuthenticateRequest) MarshalToVT(d []byte) int {
	return marshalTwoStrings(d, r.Name, r.Password)
}
func (r *AuthenticateRequest) UnmarshalVT(s []byte) error {
	return unmarshalTwoStrings(s, &r.Name, &r.Password)
}

type AuthenticateResponse struct {
	Header *ResponseHeader
	Token  string
}

func (r *AuthenticateResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if len(r.Token) > 0 {
		n += wire.SizeBytesField(2, len(r.Token))
	}
	return n
}
func (r *AuthenticateResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if len(r.Token) > 0 {
		b = wire.AppendStringField(b, 2, r.Token)
	}
	return len(b)
}
func (r *AuthenticateResponse) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			if r.Header == nil {
				r.Header = &ResponseHeader{}
			}
			if err := r.Header.UnmarshalVT(v); err != nil {
				return err
			}
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Token = v
			src = src[m:]
		default:
			var err error
			src, err = wire.SkipField(src, num, typ)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

type AuthUserAddRequest struct {
	Name           string
	Password       string
	Options        *authpb.UserAddOptions
	HashedPassword string
}

func (r *AuthUserAddRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := sizeTwoStrings(r.Name, r.Password)
	if r.Options != nil {
		n += wire.SizeMessageField(3, r.Options)
	}
	if len(r.HashedPassword) > 0 {
		n += wire.SizeBytesField(4, len(r.HashedPassword))
	}
	return n
}
func (r *AuthUserAddRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:marshalTwoStrings(dst, r.Name, r.Password)]
	if r.Options != nil {
		b = wire.AppendMessageField(b, 3, r.Options)
	}
	if len(r.HashedPassword) > 0 {
		b = wire.AppendStringField(b, 4, r.HashedPassword)
	}
	return len(b)
}
func (r *AuthUserAddRequest) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Name = v
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Password = v
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			if r.Options == nil {
				r.Options = &authpb.UserAddOptions{}
			}
			if err := r.Options.UnmarshalVT(v); err != nil {
				return err
			}
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.HashedPassword = v
			src = src[m:]
		default:
			var err error
			src, err = wire.SkipField(src, num, typ)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

type AuthUserAddResponse struct{ Header *ResponseHeader }

func (r *AuthUserAddResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *AuthUserAddResponse) MarshalToVT(d []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(d[:0], 1, r.Header))
}
func (r *AuthUserAddResponse) UnmarshalVT(s []byte) error { return unmarshalHeaderOnly(s, &r.Header) }

type AuthUserGetRequest struct{ Name string }

func (r *AuthUserGetRequest) SizeVT() int              { return sizeOneString(r.Name) }
func (r *AuthUserGetRequest) MarshalToVT(d []byte) int { return marshalOneString(d, r.Name) }
func (r *AuthUserGetRequest) UnmarshalVT(s []byte) error {
	return unmarshalOneString(s, &r.Name)
}

type AuthUserGetResponse struct {
	Header *ResponseHeader
	Roles  []string
}

func (r *AuthUserGetResponse) SizeVT() int { return sizeStringListResp(r.Header, r.Roles) }
func (r *AuthUserGetResponse) MarshalToVT(d []byte) int {
	return marshalStringListResp(d, r.Header, r.Roles)
}
func (r *AuthUserGetResponse) UnmarshalVT(s []byte) error {
	return unmarshalStringListResp(s, &r.Header, &r.Roles)
}

type AuthUserListRequest struct{}

func (*AuthUserListRequest) SizeVT() int              { return 0 }
func (*AuthUserListRequest) MarshalToVT([]byte) int   { return 0 }
func (*AuthUserListRequest) UnmarshalVT([]byte) error { return nil }

type AuthUserListResponse struct {
	Header *ResponseHeader
	Users  []string
}

func (r *AuthUserListResponse) SizeVT() int { return sizeStringListResp(r.Header, r.Users) }
func (r *AuthUserListResponse) MarshalToVT(d []byte) int {
	return marshalStringListResp(d, r.Header, r.Users)
}
func (r *AuthUserListResponse) UnmarshalVT(s []byte) error {
	return unmarshalStringListResp(s, &r.Header, &r.Users)
}

type AuthUserDeleteRequest struct{ Name string }

func (r *AuthUserDeleteRequest) SizeVT() int              { return sizeOneString(r.Name) }
func (r *AuthUserDeleteRequest) MarshalToVT(d []byte) int { return marshalOneString(d, r.Name) }
func (r *AuthUserDeleteRequest) UnmarshalVT(s []byte) error {
	return unmarshalOneString(s, &r.Name)
}

type AuthUserDeleteResponse struct{ Header *ResponseHeader }

func (r *AuthUserDeleteResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *AuthUserDeleteResponse) MarshalToVT(d []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(d[:0], 1, r.Header))
}
func (r *AuthUserDeleteResponse) UnmarshalVT(s []byte) error {
	return unmarshalHeaderOnly(s, &r.Header)
}

type AuthUserChangePasswordRequest struct {
	Name           string
	Password       string
	HashedPassword string
}

func (r *AuthUserChangePasswordRequest) SizeVT() int {
	n := sizeTwoStrings(r.Name, r.Password)
	if len(r.HashedPassword) > 0 {
		n += wire.SizeBytesField(3, len(r.HashedPassword))
	}
	return n
}
func (r *AuthUserChangePasswordRequest) MarshalToVT(dst []byte) int {
	b := dst[:marshalTwoStrings(dst, r.Name, r.Password)]
	if len(r.HashedPassword) > 0 {
		b = wire.AppendStringField(b, 3, r.HashedPassword)
	}
	return len(b)
}
func (r *AuthUserChangePasswordRequest) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Name = v
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Password = v
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.HashedPassword = v
			src = src[m:]
		default:
			var err error
			src, err = wire.SkipField(src, num, typ)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

type AuthUserChangePasswordResponse struct{ Header *ResponseHeader }

func (r *AuthUserChangePasswordResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *AuthUserChangePasswordResponse) MarshalToVT(d []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(d[:0], 1, r.Header))
}
func (r *AuthUserChangePasswordResponse) UnmarshalVT(s []byte) error {
	return unmarshalHeaderOnly(s, &r.Header)
}

type AuthUserGrantRoleRequest struct {
	User string
	Role string
}

func (r *AuthUserGrantRoleRequest) SizeVT() int { return sizeTwoStrings(r.User, r.Role) }
func (r *AuthUserGrantRoleRequest) MarshalToVT(d []byte) int {
	return marshalTwoStrings(d, r.User, r.Role)
}
func (r *AuthUserGrantRoleRequest) UnmarshalVT(s []byte) error {
	return unmarshalTwoStrings(s, &r.User, &r.Role)
}

type AuthUserGrantRoleResponse struct{ Header *ResponseHeader }

func (r *AuthUserGrantRoleResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *AuthUserGrantRoleResponse) MarshalToVT(d []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(d[:0], 1, r.Header))
}
func (r *AuthUserGrantRoleResponse) UnmarshalVT(s []byte) error {
	return unmarshalHeaderOnly(s, &r.Header)
}

type AuthUserRevokeRoleRequest struct {
	Name string
	Role string
}

func (r *AuthUserRevokeRoleRequest) SizeVT() int { return sizeTwoStrings(r.Name, r.Role) }
func (r *AuthUserRevokeRoleRequest) MarshalToVT(d []byte) int {
	return marshalTwoStrings(d, r.Name, r.Role)
}
func (r *AuthUserRevokeRoleRequest) UnmarshalVT(s []byte) error {
	return unmarshalTwoStrings(s, &r.Name, &r.Role)
}

type AuthUserRevokeRoleResponse struct{ Header *ResponseHeader }

func (r *AuthUserRevokeRoleResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *AuthUserRevokeRoleResponse) MarshalToVT(d []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(d[:0], 1, r.Header))
}
func (r *AuthUserRevokeRoleResponse) UnmarshalVT(s []byte) error {
	return unmarshalHeaderOnly(s, &r.Header)
}

type AuthRoleAddRequest struct{ Name string }

func (r *AuthRoleAddRequest) SizeVT() int              { return sizeOneString(r.Name) }
func (r *AuthRoleAddRequest) MarshalToVT(d []byte) int { return marshalOneString(d, r.Name) }
func (r *AuthRoleAddRequest) UnmarshalVT(s []byte) error {
	return unmarshalOneString(s, &r.Name)
}

type AuthRoleAddResponse struct{ Header *ResponseHeader }

func (r *AuthRoleAddResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *AuthRoleAddResponse) MarshalToVT(d []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(d[:0], 1, r.Header))
}
func (r *AuthRoleAddResponse) UnmarshalVT(s []byte) error { return unmarshalHeaderOnly(s, &r.Header) }

type AuthRoleGetRequest struct{ Role string }

func (r *AuthRoleGetRequest) SizeVT() int              { return sizeOneString(r.Role) }
func (r *AuthRoleGetRequest) MarshalToVT(d []byte) int { return marshalOneString(d, r.Role) }
func (r *AuthRoleGetRequest) UnmarshalVT(s []byte) error {
	return unmarshalOneString(s, &r.Role)
}

type AuthRoleGetResponse struct {
	Header *ResponseHeader
	Perm   []*authpb.Permission
}

func (r *AuthRoleGetResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	for _, p := range r.Perm {
		n += wire.SizeMessageField(2, p)
	}
	return n
}
func (r *AuthRoleGetResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	for _, p := range r.Perm {
		b = wire.AppendMessageField(b, 2, p)
	}
	return len(b)
}
func (r *AuthRoleGetResponse) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			if r.Header == nil {
				r.Header = &ResponseHeader{}
			}
			if err := r.Header.UnmarshalVT(v); err != nil {
				return err
			}
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			p := &authpb.Permission{}
			if err := p.UnmarshalVT(v); err != nil {
				return err
			}
			r.Perm = append(r.Perm, p)
			src = src[m:]
		default:
			var err error
			src, err = wire.SkipField(src, num, typ)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

type AuthRoleListRequest struct{}

func (*AuthRoleListRequest) SizeVT() int              { return 0 }
func (*AuthRoleListRequest) MarshalToVT([]byte) int   { return 0 }
func (*AuthRoleListRequest) UnmarshalVT([]byte) error { return nil }

type AuthRoleListResponse struct {
	Header *ResponseHeader
	Roles  []string
}

func (r *AuthRoleListResponse) SizeVT() int { return sizeStringListResp(r.Header, r.Roles) }
func (r *AuthRoleListResponse) MarshalToVT(d []byte) int {
	return marshalStringListResp(d, r.Header, r.Roles)
}
func (r *AuthRoleListResponse) UnmarshalVT(s []byte) error {
	return unmarshalStringListResp(s, &r.Header, &r.Roles)
}

type AuthRoleDeleteRequest struct{ Role string }

func (r *AuthRoleDeleteRequest) SizeVT() int              { return sizeOneString(r.Role) }
func (r *AuthRoleDeleteRequest) MarshalToVT(d []byte) int { return marshalOneString(d, r.Role) }
func (r *AuthRoleDeleteRequest) UnmarshalVT(s []byte) error {
	return unmarshalOneString(s, &r.Role)
}

type AuthRoleDeleteResponse struct{ Header *ResponseHeader }

func (r *AuthRoleDeleteResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *AuthRoleDeleteResponse) MarshalToVT(d []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(d[:0], 1, r.Header))
}
func (r *AuthRoleDeleteResponse) UnmarshalVT(s []byte) error {
	return unmarshalHeaderOnly(s, &r.Header)
}

type AuthRoleGrantPermissionRequest struct {
	Name string
	Perm *authpb.Permission
}

func (r *AuthRoleGrantPermissionRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if len(r.Name) > 0 {
		n += wire.SizeBytesField(1, len(r.Name))
	}
	if r.Perm != nil {
		n += wire.SizeMessageField(2, r.Perm)
	}
	return n
}
func (r *AuthRoleGrantPermissionRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if len(r.Name) > 0 {
		b = wire.AppendStringField(b, 1, r.Name)
	}
	if r.Perm != nil {
		b = wire.AppendMessageField(b, 2, r.Perm)
	}
	return len(b)
}
func (r *AuthRoleGrantPermissionRequest) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Name = v
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			if r.Perm == nil {
				r.Perm = &authpb.Permission{}
			}
			if err := r.Perm.UnmarshalVT(v); err != nil {
				return err
			}
			src = src[m:]
		default:
			var err error
			src, err = wire.SkipField(src, num, typ)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

type AuthRoleGrantPermissionResponse struct{ Header *ResponseHeader }

func (r *AuthRoleGrantPermissionResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *AuthRoleGrantPermissionResponse) MarshalToVT(d []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(d[:0], 1, r.Header))
}
func (r *AuthRoleGrantPermissionResponse) UnmarshalVT(s []byte) error {
	return unmarshalHeaderOnly(s, &r.Header)
}

type AuthRoleRevokePermissionRequest struct {
	Role     string
	Key      []byte
	RangeEnd []byte
}

func (r *AuthRoleRevokePermissionRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if len(r.Role) > 0 {
		n += wire.SizeBytesField(1, len(r.Role))
	}
	if len(r.Key) > 0 {
		n += wire.SizeBytesField(2, len(r.Key))
	}
	if len(r.RangeEnd) > 0 {
		n += wire.SizeBytesField(3, len(r.RangeEnd))
	}
	return n
}
func (r *AuthRoleRevokePermissionRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if len(r.Role) > 0 {
		b = wire.AppendStringField(b, 1, r.Role)
	}
	if len(r.Key) > 0 {
		b = wire.AppendBytesField(b, 2, r.Key)
	}
	if len(r.RangeEnd) > 0 {
		b = wire.AppendBytesField(b, 3, r.RangeEnd)
	}
	return len(b)
}
func (r *AuthRoleRevokePermissionRequest) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Role = v
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Key = wire.CopyBytes(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.RangeEnd = wire.CopyBytes(v)
			src = src[m:]
		default:
			var err error
			src, err = wire.SkipField(src, num, typ)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

type AuthRoleRevokePermissionResponse struct{ Header *ResponseHeader }

func (r *AuthRoleRevokePermissionResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *AuthRoleRevokePermissionResponse) MarshalToVT(d []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(d[:0], 1, r.Header))
}
func (r *AuthRoleRevokePermissionResponse) UnmarshalVT(s []byte) error {
	return unmarshalHeaderOnly(s, &r.Header)
}

// --- Compact string helpers ---

func sizeOneString(s string) int {
	if len(s) == 0 {
		return 0
	}
	return wire.SizeBytesField(1, len(s))
}
func marshalOneString(dst []byte, s string) int {
	if len(s) == 0 {
		return 0
	}
	return len(wire.AppendStringField(dst[:0], 1, s))
}
func unmarshalOneString(src []byte, dst *string) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		if num == 1 {
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			*dst = v
			src = src[m:]
		} else {
			var err error
			src, err = wire.SkipField(src, num, typ)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func sizeTwoStrings(a, b string) int {
	n := 0
	if len(a) > 0 {
		n += wire.SizeBytesField(1, len(a))
	}
	if len(b) > 0 {
		n += wire.SizeBytesField(2, len(b))
	}
	return n
}
func marshalTwoStrings(dst []byte, a, s2 string) int {
	b := dst[:0]
	if len(a) > 0 {
		b = wire.AppendStringField(b, 1, a)
	}
	if len(s2) > 0 {
		b = wire.AppendStringField(b, 2, s2)
	}
	return len(b)
}
func unmarshalTwoStrings(src []byte, a, b *string) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			*a = v
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			*b = v
			src = src[m:]
		default:
			var err error
			src, err = wire.SkipField(src, num, typ)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func sizeStringListResp(hdr *ResponseHeader, ss []string) int {
	n := 0
	if hdr != nil {
		n += wire.SizeMessageField(1, hdr)
	}
	for _, s := range ss {
		n += wire.SizeBytesField(2, len(s))
	}
	return n
}
func marshalStringListResp(dst []byte, hdr *ResponseHeader, ss []string) int {
	b := dst[:0]
	if hdr != nil {
		b = wire.AppendMessageField(b, 1, hdr)
	}
	for _, s := range ss {
		b = wire.AppendStringField(b, 2, s)
	}
	return len(b)
}
func unmarshalStringListResp(src []byte, hdr **ResponseHeader, ss *[]string) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			if *hdr == nil {
				*hdr = &ResponseHeader{}
			}
			if err := (*hdr).UnmarshalVT(v); err != nil {
				return err
			}
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			*ss = append(*ss, v)
			src = src[m:]
		default:
			var err error
			src, err = wire.SkipField(src, num, typ)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// --- gRPC Auth Service ---

type AuthServer interface {
	AuthEnable(context.Context, *AuthEnableRequest) (*AuthEnableResponse, error)
	AuthDisable(context.Context, *AuthDisableRequest) (*AuthDisableResponse, error)
	AuthStatus(context.Context, *AuthStatusRequest) (*AuthStatusResponse, error)
	Authenticate(context.Context, *AuthenticateRequest) (*AuthenticateResponse, error)
	UserAdd(context.Context, *AuthUserAddRequest) (*AuthUserAddResponse, error)
	UserGet(context.Context, *AuthUserGetRequest) (*AuthUserGetResponse, error)
	UserList(context.Context, *AuthUserListRequest) (*AuthUserListResponse, error)
	UserDelete(context.Context, *AuthUserDeleteRequest) (*AuthUserDeleteResponse, error)
	UserChangePassword(context.Context, *AuthUserChangePasswordRequest) (*AuthUserChangePasswordResponse, error)
	UserGrantRole(context.Context, *AuthUserGrantRoleRequest) (*AuthUserGrantRoleResponse, error)
	UserRevokeRole(context.Context, *AuthUserRevokeRoleRequest) (*AuthUserRevokeRoleResponse, error)
	RoleAdd(context.Context, *AuthRoleAddRequest) (*AuthRoleAddResponse, error)
	RoleGet(context.Context, *AuthRoleGetRequest) (*AuthRoleGetResponse, error)
	RoleList(context.Context, *AuthRoleListRequest) (*AuthRoleListResponse, error)
	RoleDelete(context.Context, *AuthRoleDeleteRequest) (*AuthRoleDeleteResponse, error)
	RoleGrantPermission(context.Context, *AuthRoleGrantPermissionRequest) (*AuthRoleGrantPermissionResponse, error)
	RoleRevokePermission(context.Context, *AuthRoleRevokePermissionRequest) (*AuthRoleRevokePermissionResponse, error)
}

type UnimplementedAuthServer struct{}

func (UnimplementedAuthServer) AuthEnable(context.Context, *AuthEnableRequest) (*AuthEnableResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) AuthDisable(context.Context, *AuthDisableRequest) (*AuthDisableResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) AuthStatus(context.Context, *AuthStatusRequest) (*AuthStatusResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) Authenticate(context.Context, *AuthenticateRequest) (*AuthenticateResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) UserAdd(context.Context, *AuthUserAddRequest) (*AuthUserAddResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) UserGet(context.Context, *AuthUserGetRequest) (*AuthUserGetResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) UserList(context.Context, *AuthUserListRequest) (*AuthUserListResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) UserDelete(context.Context, *AuthUserDeleteRequest) (*AuthUserDeleteResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) UserChangePassword(context.Context, *AuthUserChangePasswordRequest) (*AuthUserChangePasswordResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) UserGrantRole(context.Context, *AuthUserGrantRoleRequest) (*AuthUserGrantRoleResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) UserRevokeRole(context.Context, *AuthUserRevokeRoleRequest) (*AuthUserRevokeRoleResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) RoleAdd(context.Context, *AuthRoleAddRequest) (*AuthRoleAddResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) RoleGet(context.Context, *AuthRoleGetRequest) (*AuthRoleGetResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) RoleList(context.Context, *AuthRoleListRequest) (*AuthRoleListResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) RoleDelete(context.Context, *AuthRoleDeleteRequest) (*AuthRoleDeleteResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) RoleGrantPermission(context.Context, *AuthRoleGrantPermissionRequest) (*AuthRoleGrantPermissionResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedAuthServer) RoleRevokePermission(context.Context, *AuthRoleRevokePermissionRequest) (*AuthRoleRevokePermissionResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}

func RegisterAuthServer(s grpc.ServiceRegistrar, srv AuthServer) {
	s.RegisterService(&Auth_ServiceDesc, srv)
}

func authUnary[Req any, Resp any](method string, call func(AuthServer, context.Context, *Req) (*Resp, error)) grpc.MethodHandler {
	return func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
		in := new(Req)
		if err := dec(in); err != nil {
			return nil, err
		}
		if interceptor == nil {
			return call(srv.(AuthServer), ctx, in)
		}
		info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Auth/" + method}
		return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
			return call(srv.(AuthServer), ctx, req.(*Req))
		})
	}
}

var Auth_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "etcdserverpb.Auth",
	HandlerType: (*AuthServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "AuthEnable", Handler: authUnary("AuthEnable", AuthServer.AuthEnable)},
		{MethodName: "AuthDisable", Handler: authUnary("AuthDisable", AuthServer.AuthDisable)},
		{MethodName: "AuthStatus", Handler: authUnary("AuthStatus", AuthServer.AuthStatus)},
		{MethodName: "Authenticate", Handler: authUnary("Authenticate", AuthServer.Authenticate)},
		{MethodName: "UserAdd", Handler: authUnary("UserAdd", AuthServer.UserAdd)},
		{MethodName: "UserGet", Handler: authUnary("UserGet", AuthServer.UserGet)},
		{MethodName: "UserList", Handler: authUnary("UserList", AuthServer.UserList)},
		{MethodName: "UserDelete", Handler: authUnary("UserDelete", AuthServer.UserDelete)},
		{MethodName: "UserChangePassword", Handler: authUnary("UserChangePassword", AuthServer.UserChangePassword)},
		{MethodName: "UserGrantRole", Handler: authUnary("UserGrantRole", AuthServer.UserGrantRole)},
		{MethodName: "UserRevokeRole", Handler: authUnary("UserRevokeRole", AuthServer.UserRevokeRole)},
		{MethodName: "RoleAdd", Handler: authUnary("RoleAdd", AuthServer.RoleAdd)},
		{MethodName: "RoleGet", Handler: authUnary("RoleGet", AuthServer.RoleGet)},
		{MethodName: "RoleList", Handler: authUnary("RoleList", AuthServer.RoleList)},
		{MethodName: "RoleDelete", Handler: authUnary("RoleDelete", AuthServer.RoleDelete)},
		{MethodName: "RoleGrantPermission", Handler: authUnary("RoleGrantPermission", AuthServer.RoleGrantPermission)},
		{MethodName: "RoleRevokePermission", Handler: authUnary("RoleRevokePermission", AuthServer.RoleRevokePermission)},
	},
}

type AuthClient interface {
	AuthEnable(ctx context.Context, in *AuthEnableRequest, opts ...grpc.CallOption) (*AuthEnableResponse, error)
	AuthDisable(ctx context.Context, in *AuthDisableRequest, opts ...grpc.CallOption) (*AuthDisableResponse, error)
	AuthStatus(ctx context.Context, in *AuthStatusRequest, opts ...grpc.CallOption) (*AuthStatusResponse, error)
	Authenticate(ctx context.Context, in *AuthenticateRequest, opts ...grpc.CallOption) (*AuthenticateResponse, error)
	UserAdd(ctx context.Context, in *AuthUserAddRequest, opts ...grpc.CallOption) (*AuthUserAddResponse, error)
	UserGet(ctx context.Context, in *AuthUserGetRequest, opts ...grpc.CallOption) (*AuthUserGetResponse, error)
	UserList(ctx context.Context, in *AuthUserListRequest, opts ...grpc.CallOption) (*AuthUserListResponse, error)
	UserDelete(ctx context.Context, in *AuthUserDeleteRequest, opts ...grpc.CallOption) (*AuthUserDeleteResponse, error)
	UserChangePassword(ctx context.Context, in *AuthUserChangePasswordRequest, opts ...grpc.CallOption) (*AuthUserChangePasswordResponse, error)
	UserGrantRole(ctx context.Context, in *AuthUserGrantRoleRequest, opts ...grpc.CallOption) (*AuthUserGrantRoleResponse, error)
	UserRevokeRole(ctx context.Context, in *AuthUserRevokeRoleRequest, opts ...grpc.CallOption) (*AuthUserRevokeRoleResponse, error)
	RoleAdd(ctx context.Context, in *AuthRoleAddRequest, opts ...grpc.CallOption) (*AuthRoleAddResponse, error)
	RoleGet(ctx context.Context, in *AuthRoleGetRequest, opts ...grpc.CallOption) (*AuthRoleGetResponse, error)
	RoleList(ctx context.Context, in *AuthRoleListRequest, opts ...grpc.CallOption) (*AuthRoleListResponse, error)
	RoleDelete(ctx context.Context, in *AuthRoleDeleteRequest, opts ...grpc.CallOption) (*AuthRoleDeleteResponse, error)
	RoleGrantPermission(ctx context.Context, in *AuthRoleGrantPermissionRequest, opts ...grpc.CallOption) (*AuthRoleGrantPermissionResponse, error)
	RoleRevokePermission(ctx context.Context, in *AuthRoleRevokePermissionRequest, opts ...grpc.CallOption) (*AuthRoleRevokePermissionResponse, error)
}

type authClient struct{ cc grpc.ClientConnInterface }

func NewAuthClient(cc grpc.ClientConnInterface) AuthClient { return &authClient{cc} }

func invokeAuth[Resp any](cc grpc.ClientConnInterface, ctx context.Context, method string, in any, opts []grpc.CallOption) (*Resp, error) {
	out := new(Resp)
	err := cc.Invoke(ctx, "/etcdserverpb.Auth/"+method, in, out, opts...)
	return out, err
}

func (c *authClient) AuthEnable(ctx context.Context, in *AuthEnableRequest, opts ...grpc.CallOption) (*AuthEnableResponse, error) {
	return invokeAuth[AuthEnableResponse](c.cc, ctx, "AuthEnable", in, opts)
}
func (c *authClient) AuthDisable(ctx context.Context, in *AuthDisableRequest, opts ...grpc.CallOption) (*AuthDisableResponse, error) {
	return invokeAuth[AuthDisableResponse](c.cc, ctx, "AuthDisable", in, opts)
}
func (c *authClient) AuthStatus(ctx context.Context, in *AuthStatusRequest, opts ...grpc.CallOption) (*AuthStatusResponse, error) {
	return invokeAuth[AuthStatusResponse](c.cc, ctx, "AuthStatus", in, opts)
}
func (c *authClient) Authenticate(ctx context.Context, in *AuthenticateRequest, opts ...grpc.CallOption) (*AuthenticateResponse, error) {
	return invokeAuth[AuthenticateResponse](c.cc, ctx, "Authenticate", in, opts)
}
func (c *authClient) UserAdd(ctx context.Context, in *AuthUserAddRequest, opts ...grpc.CallOption) (*AuthUserAddResponse, error) {
	return invokeAuth[AuthUserAddResponse](c.cc, ctx, "UserAdd", in, opts)
}
func (c *authClient) UserGet(ctx context.Context, in *AuthUserGetRequest, opts ...grpc.CallOption) (*AuthUserGetResponse, error) {
	return invokeAuth[AuthUserGetResponse](c.cc, ctx, "UserGet", in, opts)
}
func (c *authClient) UserList(ctx context.Context, in *AuthUserListRequest, opts ...grpc.CallOption) (*AuthUserListResponse, error) {
	return invokeAuth[AuthUserListResponse](c.cc, ctx, "UserList", in, opts)
}
func (c *authClient) UserDelete(ctx context.Context, in *AuthUserDeleteRequest, opts ...grpc.CallOption) (*AuthUserDeleteResponse, error) {
	return invokeAuth[AuthUserDeleteResponse](c.cc, ctx, "UserDelete", in, opts)
}
func (c *authClient) UserChangePassword(ctx context.Context, in *AuthUserChangePasswordRequest, opts ...grpc.CallOption) (*AuthUserChangePasswordResponse, error) {
	return invokeAuth[AuthUserChangePasswordResponse](c.cc, ctx, "UserChangePassword", in, opts)
}
func (c *authClient) UserGrantRole(ctx context.Context, in *AuthUserGrantRoleRequest, opts ...grpc.CallOption) (*AuthUserGrantRoleResponse, error) {
	return invokeAuth[AuthUserGrantRoleResponse](c.cc, ctx, "UserGrantRole", in, opts)
}
func (c *authClient) UserRevokeRole(ctx context.Context, in *AuthUserRevokeRoleRequest, opts ...grpc.CallOption) (*AuthUserRevokeRoleResponse, error) {
	return invokeAuth[AuthUserRevokeRoleResponse](c.cc, ctx, "UserRevokeRole", in, opts)
}
func (c *authClient) RoleAdd(ctx context.Context, in *AuthRoleAddRequest, opts ...grpc.CallOption) (*AuthRoleAddResponse, error) {
	return invokeAuth[AuthRoleAddResponse](c.cc, ctx, "RoleAdd", in, opts)
}
func (c *authClient) RoleGet(ctx context.Context, in *AuthRoleGetRequest, opts ...grpc.CallOption) (*AuthRoleGetResponse, error) {
	return invokeAuth[AuthRoleGetResponse](c.cc, ctx, "RoleGet", in, opts)
}
func (c *authClient) RoleList(ctx context.Context, in *AuthRoleListRequest, opts ...grpc.CallOption) (*AuthRoleListResponse, error) {
	return invokeAuth[AuthRoleListResponse](c.cc, ctx, "RoleList", in, opts)
}
func (c *authClient) RoleDelete(ctx context.Context, in *AuthRoleDeleteRequest, opts ...grpc.CallOption) (*AuthRoleDeleteResponse, error) {
	return invokeAuth[AuthRoleDeleteResponse](c.cc, ctx, "RoleDelete", in, opts)
}
func (c *authClient) RoleGrantPermission(ctx context.Context, in *AuthRoleGrantPermissionRequest, opts ...grpc.CallOption) (*AuthRoleGrantPermissionResponse, error) {
	return invokeAuth[AuthRoleGrantPermissionResponse](c.cc, ctx, "RoleGrantPermission", in, opts)
}
func (c *authClient) RoleRevokePermission(ctx context.Context, in *AuthRoleRevokePermissionRequest, opts ...grpc.CallOption) (*AuthRoleRevokePermissionResponse, error) {
	return invokeAuth[AuthRoleRevokePermissionResponse](c.cc, ctx, "RoleRevokePermission", in, opts)
}
