package etcdserverpb

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/ameukam/x-etcd/internal/api/wire"
)

// --- Lease ---

type LeaseGrantRequest struct {
	TTL int64
	ID  int64
}

func (r *LeaseGrantRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.TTL != 0 {
		n += wire.SizeVarintField(1, uint64(r.TTL))
	}
	if r.ID != 0 {
		n += wire.SizeVarintField(2, uint64(r.ID))
	}
	return n
}

func (r *LeaseGrantRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.TTL != 0 {
		b = wire.AppendVarintField(b, 1, uint64(r.TTL))
	}
	if r.ID != 0 {
		b = wire.AppendVarintField(b, 2, uint64(r.ID))
	}
	return len(b)
}

func (r *LeaseGrantRequest) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.TTL = int64(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.ID = int64(v)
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

type LeaseGrantResponse struct {
	Header *ResponseHeader
	ID     int64
	TTL    int64
	Error  string
}

func (r *LeaseGrantResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if r.ID != 0 {
		n += wire.SizeVarintField(2, uint64(r.ID))
	}
	if r.TTL != 0 {
		n += wire.SizeVarintField(3, uint64(r.TTL))
	}
	if len(r.Error) > 0 {
		n += wire.SizeBytesField(4, len(r.Error))
	}
	return n
}

func (r *LeaseGrantResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if r.ID != 0 {
		b = wire.AppendVarintField(b, 2, uint64(r.ID))
	}
	if r.TTL != 0 {
		b = wire.AppendVarintField(b, 3, uint64(r.TTL))
	}
	if len(r.Error) > 0 {
		b = wire.AppendStringField(b, 4, r.Error)
	}
	return len(b)
}

func (r *LeaseGrantResponse) UnmarshalVT(src []byte) error {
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
			r.ID = int64(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.TTL = int64(v)
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Error = v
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

type LeaseRevokeRequest struct{ ID int64 }

func (r *LeaseRevokeRequest) SizeVT() int {
	if r == nil || r.ID == 0 {
		return 0
	}
	return wire.SizeVarintField(1, uint64(r.ID))
}
func (r *LeaseRevokeRequest) MarshalToVT(dst []byte) int {
	if r == nil || r.ID == 0 {
		return 0
	}
	return len(wire.AppendVarintField(dst[:0], 1, uint64(r.ID)))
}
func (r *LeaseRevokeRequest) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		if num == 1 {
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.ID = int64(v)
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

type LeaseRevokeResponse struct{ Header *ResponseHeader }

func (r *LeaseRevokeResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *LeaseRevokeResponse) MarshalToVT(dst []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(dst[:0], 1, r.Header))
}
func (r *LeaseRevokeResponse) UnmarshalVT(src []byte) error {
	return unmarshalHeaderOnly(src, &r.Header)
}

type LeaseKeepAliveRequest struct{ ID int64 }

func (r *LeaseKeepAliveRequest) SizeVT() int {
	if r == nil || r.ID == 0 {
		return 0
	}
	return wire.SizeVarintField(1, uint64(r.ID))
}
func (r *LeaseKeepAliveRequest) MarshalToVT(dst []byte) int {
	if r == nil || r.ID == 0 {
		return 0
	}
	return len(wire.AppendVarintField(dst[:0], 1, uint64(r.ID)))
}
func (r *LeaseKeepAliveRequest) UnmarshalVT(src []byte) error {
	return (*LeaseRevokeRequest)(r).UnmarshalVT(src)
}

type LeaseKeepAliveResponse struct {
	Header *ResponseHeader
	ID     int64
	TTL    int64
}

func (r *LeaseKeepAliveResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if r.ID != 0 {
		n += wire.SizeVarintField(2, uint64(r.ID))
	}
	if r.TTL != 0 {
		n += wire.SizeVarintField(3, uint64(r.TTL))
	}
	return n
}

func (r *LeaseKeepAliveResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if r.ID != 0 {
		b = wire.AppendVarintField(b, 2, uint64(r.ID))
	}
	if r.TTL != 0 {
		b = wire.AppendVarintField(b, 3, uint64(r.TTL))
	}
	return len(b)
}

func (r *LeaseKeepAliveResponse) UnmarshalVT(src []byte) error {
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
			r.ID = int64(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.TTL = int64(v)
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

type LeaseTimeToLiveRequest struct {
	ID   int64
	Keys bool
}

func (r *LeaseTimeToLiveRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.ID != 0 {
		n += wire.SizeVarintField(1, uint64(r.ID))
	}
	if r.Keys {
		n += wire.SizeVarintField(2, 1)
	}
	return n
}

func (r *LeaseTimeToLiveRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.ID != 0 {
		b = wire.AppendVarintField(b, 1, uint64(r.ID))
	}
	if r.Keys {
		b = wire.AppendVarintField(b, 2, 1)
	}
	return len(b)
}

func (r *LeaseTimeToLiveRequest) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.ID = int64(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Keys = v != 0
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

type LeaseTimeToLiveResponse struct {
	Header     *ResponseHeader
	ID         int64
	TTL        int64
	GrantedTTL int64
	Keys       [][]byte
}

func (r *LeaseTimeToLiveResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if r.ID != 0 {
		n += wire.SizeVarintField(2, uint64(r.ID))
	}
	if r.TTL != 0 {
		n += wire.SizeVarintField(3, uint64(r.TTL))
	}
	if r.GrantedTTL != 0 {
		n += wire.SizeVarintField(4, uint64(r.GrantedTTL))
	}
	for _, k := range r.Keys {
		n += wire.SizeBytesField(5, len(k))
	}
	return n
}

func (r *LeaseTimeToLiveResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if r.ID != 0 {
		b = wire.AppendVarintField(b, 2, uint64(r.ID))
	}
	if r.TTL != 0 {
		b = wire.AppendVarintField(b, 3, uint64(r.TTL))
	}
	if r.GrantedTTL != 0 {
		b = wire.AppendVarintField(b, 4, uint64(r.GrantedTTL))
	}
	for _, k := range r.Keys {
		b = wire.AppendBytesField(b, 5, k)
	}
	return len(b)
}

func (r *LeaseTimeToLiveResponse) UnmarshalVT(src []byte) error {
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
			r.ID = int64(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.TTL = int64(v)
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.GrantedTTL = int64(v)
			src = src[m:]
		case 5:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Keys = append(r.Keys, wire.CopyBytes(v))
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

type LeaseLeasesRequest struct{}

func (*LeaseLeasesRequest) SizeVT() int              { return 0 }
func (*LeaseLeasesRequest) MarshalToVT([]byte) int   { return 0 }
func (*LeaseLeasesRequest) UnmarshalVT([]byte) error { return nil }

type LeaseStatus struct{ ID int64 }

func (r *LeaseStatus) SizeVT() int {
	if r == nil || r.ID == 0 {
		return 0
	}
	return wire.SizeVarintField(1, uint64(r.ID))
}
func (r *LeaseStatus) MarshalToVT(dst []byte) int {
	if r == nil || r.ID == 0 {
		return 0
	}
	return len(wire.AppendVarintField(dst[:0], 1, uint64(r.ID)))
}
func (r *LeaseStatus) UnmarshalVT(src []byte) error {
	return (*LeaseRevokeRequest)(r).UnmarshalVT(src)
}

type LeaseLeasesResponse struct {
	Header *ResponseHeader
	Leases []*LeaseStatus
}

func (r *LeaseLeasesResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	for _, l := range r.Leases {
		n += wire.SizeMessageField(2, l)
	}
	return n
}

func (r *LeaseLeasesResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	for _, l := range r.Leases {
		b = wire.AppendMessageField(b, 2, l)
	}
	return len(b)
}

func (r *LeaseLeasesResponse) UnmarshalVT(src []byte) error {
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
			ls := &LeaseStatus{}
			if err := ls.UnmarshalVT(v); err != nil {
				return err
			}
			r.Leases = append(r.Leases, ls)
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

// --- Cluster ---

type Member struct {
	ID         uint64
	Name       string
	PeerURLs   []string
	ClientURLs []string
	IsLearner  bool
}

func (m *Member) Clone() *Member {
	if m == nil {
		return nil
	}
	return &Member{
		ID:         m.ID,
		Name:       m.Name,
		PeerURLs:   append([]string(nil), m.PeerURLs...),
		ClientURLs: append([]string(nil), m.ClientURLs...),
		IsLearner:  m.IsLearner,
	}
}

func (m *Member) SizeVT() int {
	if m == nil {
		return 0
	}
	n := 0
	if m.ID != 0 {
		n += wire.SizeVarintField(1, m.ID)
	}
	if len(m.Name) > 0 {
		n += wire.SizeBytesField(2, len(m.Name))
	}
	for _, u := range m.PeerURLs {
		n += wire.SizeBytesField(3, len(u))
	}
	for _, u := range m.ClientURLs {
		n += wire.SizeBytesField(4, len(u))
	}
	if m.IsLearner {
		n += wire.SizeVarintField(5, 1)
	}
	return n
}

func (m *Member) MarshalToVT(dst []byte) int {
	if m == nil {
		return 0
	}
	b := dst[:0]
	if m.ID != 0 {
		b = wire.AppendVarintField(b, 1, m.ID)
	}
	if len(m.Name) > 0 {
		b = wire.AppendStringField(b, 2, m.Name)
	}
	for _, u := range m.PeerURLs {
		b = wire.AppendStringField(b, 3, u)
	}
	for _, u := range m.ClientURLs {
		b = wire.AppendStringField(b, 4, u)
	}
	if m.IsLearner {
		b = wire.AppendVarintField(b, 5, 1)
	}
	return len(b)
}

func (m *Member) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, k := protowire.ConsumeVarint(src)
			if k < 0 {
				return protowire.ParseError(k)
			}
			m.ID = v
			src = src[k:]
		case 2:
			v, k := protowire.ConsumeString(src)
			if k < 0 {
				return protowire.ParseError(k)
			}
			m.Name = v
			src = src[k:]
		case 3:
			v, k := protowire.ConsumeString(src)
			if k < 0 {
				return protowire.ParseError(k)
			}
			m.PeerURLs = append(m.PeerURLs, v)
			src = src[k:]
		case 4:
			v, k := protowire.ConsumeString(src)
			if k < 0 {
				return protowire.ParseError(k)
			}
			m.ClientURLs = append(m.ClientURLs, v)
			src = src[k:]
		case 5:
			v, k := protowire.ConsumeVarint(src)
			if k < 0 {
				return protowire.ParseError(k)
			}
			m.IsLearner = v != 0
			src = src[k:]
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

type MemberAddRequest struct {
	PeerURLs  []string
	IsLearner bool
}

func (r *MemberAddRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	for _, u := range r.PeerURLs {
		n += wire.SizeBytesField(1, len(u))
	}
	if r.IsLearner {
		n += wire.SizeVarintField(2, 1)
	}
	return n
}

func (r *MemberAddRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	for _, u := range r.PeerURLs {
		b = wire.AppendStringField(b, 1, u)
	}
	if r.IsLearner {
		b = wire.AppendVarintField(b, 2, 1)
	}
	return len(b)
}

func (r *MemberAddRequest) UnmarshalVT(src []byte) error {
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
			r.PeerURLs = append(r.PeerURLs, v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.IsLearner = v != 0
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

type MemberAddResponse struct {
	Header  *ResponseHeader
	Member  *Member
	Members []*Member
}

func (r *MemberAddResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if r.Member != nil {
		n += wire.SizeMessageField(2, r.Member)
	}
	for _, mem := range r.Members {
		n += wire.SizeMessageField(3, mem)
	}
	return n
}

func (r *MemberAddResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if r.Member != nil {
		b = wire.AppendMessageField(b, 2, r.Member)
	}
	for _, mem := range r.Members {
		b = wire.AppendMessageField(b, 3, mem)
	}
	return len(b)
}

func (r *MemberAddResponse) UnmarshalVT(src []byte) error {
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
			if r.Member == nil {
				r.Member = &Member{}
			}
			if err := r.Member.UnmarshalVT(v); err != nil {
				return err
			}
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			mem := &Member{}
			if err := mem.UnmarshalVT(v); err != nil {
				return err
			}
			r.Members = append(r.Members, mem)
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

type MemberRemoveRequest struct{ ID uint64 }

func (r *MemberRemoveRequest) SizeVT() int {
	if r == nil || r.ID == 0 {
		return 0
	}
	return wire.SizeVarintField(1, r.ID)
}
func (r *MemberRemoveRequest) MarshalToVT(dst []byte) int {
	if r == nil || r.ID == 0 {
		return 0
	}
	return len(wire.AppendVarintField(dst[:0], 1, r.ID))
}
func (r *MemberRemoveRequest) UnmarshalVT(src []byte) error {
	return unmarshalUint64Field1(src, &r.ID)
}

type MemberRemoveResponse struct {
	Header  *ResponseHeader
	Members []*Member
}

func (r *MemberRemoveResponse) SizeVT() int { return sizeMembersResp(r.Header, r.Members) }
func (r *MemberRemoveResponse) MarshalToVT(d []byte) int {
	return marshalMembersResp(d, r.Header, r.Members)
}
func (r *MemberRemoveResponse) UnmarshalVT(s []byte) error {
	return unmarshalMembersResp(s, &r.Header, &r.Members)
}

type MemberUpdateRequest struct {
	ID       uint64
	PeerURLs []string
}

func (r *MemberUpdateRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.ID != 0 {
		n += wire.SizeVarintField(1, r.ID)
	}
	for _, u := range r.PeerURLs {
		n += wire.SizeBytesField(2, len(u))
	}
	return n
}

func (r *MemberUpdateRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.ID != 0 {
		b = wire.AppendVarintField(b, 1, r.ID)
	}
	for _, u := range r.PeerURLs {
		b = wire.AppendStringField(b, 2, u)
	}
	return len(b)
}

func (r *MemberUpdateRequest) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.ID = v
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.PeerURLs = append(r.PeerURLs, v)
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

type MemberUpdateResponse struct {
	Header  *ResponseHeader
	Members []*Member
}

func (r *MemberUpdateResponse) SizeVT() int { return sizeMembersResp(r.Header, r.Members) }
func (r *MemberUpdateResponse) MarshalToVT(d []byte) int {
	return marshalMembersResp(d, r.Header, r.Members)
}
func (r *MemberUpdateResponse) UnmarshalVT(s []byte) error {
	return unmarshalMembersResp(s, &r.Header, &r.Members)
}

type MemberListRequest struct{ Linearizable bool }

func (r *MemberListRequest) SizeVT() int {
	if r == nil || !r.Linearizable {
		return 0
	}
	return wire.SizeVarintField(1, 1)
}
func (r *MemberListRequest) MarshalToVT(dst []byte) int {
	if r == nil || !r.Linearizable {
		return 0
	}
	return len(wire.AppendVarintField(dst[:0], 1, 1))
}
func (r *MemberListRequest) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		if num == 1 {
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Linearizable = v != 0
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

type MemberListResponse struct {
	Header  *ResponseHeader
	Members []*Member
}

func (r *MemberListResponse) SizeVT() int { return sizeMembersResp(r.Header, r.Members) }
func (r *MemberListResponse) MarshalToVT(d []byte) int {
	return marshalMembersResp(d, r.Header, r.Members)
}
func (r *MemberListResponse) UnmarshalVT(s []byte) error {
	return unmarshalMembersResp(s, &r.Header, &r.Members)
}

type MemberPromoteRequest struct{ ID uint64 }

func (r *MemberPromoteRequest) SizeVT() int {
	if r == nil || r.ID == 0 {
		return 0
	}
	return wire.SizeVarintField(1, r.ID)
}
func (r *MemberPromoteRequest) MarshalToVT(dst []byte) int {
	if r == nil || r.ID == 0 {
		return 0
	}
	return len(wire.AppendVarintField(dst[:0], 1, r.ID))
}
func (r *MemberPromoteRequest) UnmarshalVT(src []byte) error {
	return unmarshalUint64Field1(src, &r.ID)
}

type MemberPromoteResponse struct {
	Header  *ResponseHeader
	Members []*Member
}

func (r *MemberPromoteResponse) SizeVT() int { return sizeMembersResp(r.Header, r.Members) }
func (r *MemberPromoteResponse) MarshalToVT(d []byte) int {
	return marshalMembersResp(d, r.Header, r.Members)
}
func (r *MemberPromoteResponse) UnmarshalVT(s []byte) error {
	return unmarshalMembersResp(s, &r.Header, &r.Members)
}

// --- Maintenance ---

type AlarmType int32

const (
	AlarmType_NONE    AlarmType = 0
	AlarmType_NOSPACE AlarmType = 1
	AlarmType_CORRUPT AlarmType = 2
)

type AlarmRequest_AlarmAction int32

const (
	AlarmRequest_GET        AlarmRequest_AlarmAction = 0
	AlarmRequest_ACTIVATE   AlarmRequest_AlarmAction = 1
	AlarmRequest_DEACTIVATE AlarmRequest_AlarmAction = 2
)

type AlarmRequest struct {
	Action   AlarmRequest_AlarmAction
	MemberID uint64
	Alarm    AlarmType
}

func (r *AlarmRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Action != 0 {
		n += wire.SizeVarintField(1, uint64(r.Action))
	}
	if r.MemberID != 0 {
		n += wire.SizeVarintField(2, r.MemberID)
	}
	if r.Alarm != 0 {
		n += wire.SizeVarintField(3, uint64(r.Alarm))
	}
	return n
}

func (r *AlarmRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Action != 0 {
		b = wire.AppendVarintField(b, 1, uint64(r.Action))
	}
	if r.MemberID != 0 {
		b = wire.AppendVarintField(b, 2, r.MemberID)
	}
	if r.Alarm != 0 {
		b = wire.AppendVarintField(b, 3, uint64(r.Alarm))
	}
	return len(b)
}

func (r *AlarmRequest) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Action = AlarmRequest_AlarmAction(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.MemberID = v
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Alarm = AlarmType(v)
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

type AlarmMember struct {
	MemberID uint64
	Alarm    AlarmType
}

func (r *AlarmMember) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.MemberID != 0 {
		n += wire.SizeVarintField(1, r.MemberID)
	}
	if r.Alarm != 0 {
		n += wire.SizeVarintField(2, uint64(r.Alarm))
	}
	return n
}

func (r *AlarmMember) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.MemberID != 0 {
		b = wire.AppendVarintField(b, 1, r.MemberID)
	}
	if r.Alarm != 0 {
		b = wire.AppendVarintField(b, 2, uint64(r.Alarm))
	}
	return len(b)
}

func (r *AlarmMember) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.MemberID = v
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Alarm = AlarmType(v)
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

type AlarmResponse struct {
	Header *ResponseHeader
	Alarms []*AlarmMember
}

func (r *AlarmResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	for _, a := range r.Alarms {
		n += wire.SizeMessageField(2, a)
	}
	return n
}

func (r *AlarmResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	for _, a := range r.Alarms {
		b = wire.AppendMessageField(b, 2, a)
	}
	return len(b)
}

func (r *AlarmResponse) UnmarshalVT(src []byte) error {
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
			am := &AlarmMember{}
			if err := am.UnmarshalVT(v); err != nil {
				return err
			}
			r.Alarms = append(r.Alarms, am)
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

type StatusRequest struct{}

func (*StatusRequest) SizeVT() int              { return 0 }
func (*StatusRequest) MarshalToVT([]byte) int   { return 0 }
func (*StatusRequest) UnmarshalVT([]byte) error { return nil }

type StatusResponse struct {
	Header           *ResponseHeader
	Version          string
	DbSize           int64
	Leader           uint64
	RaftIndex        uint64
	RaftTerm         uint64
	RaftAppliedIndex uint64
	Errors           []string
	DbSizeInUse      int64
	IsLearner        bool
	StorageVersion   string
	DbSizeQuota      int64
}

func (r *StatusResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if len(r.Version) > 0 {
		n += wire.SizeBytesField(2, len(r.Version))
	}
	if r.DbSize != 0 {
		n += wire.SizeVarintField(3, uint64(r.DbSize))
	}
	if r.Leader != 0 {
		n += wire.SizeVarintField(4, r.Leader)
	}
	if r.RaftIndex != 0 {
		n += wire.SizeVarintField(5, r.RaftIndex)
	}
	if r.RaftTerm != 0 {
		n += wire.SizeVarintField(6, r.RaftTerm)
	}
	if r.RaftAppliedIndex != 0 {
		n += wire.SizeVarintField(7, r.RaftAppliedIndex)
	}
	for _, e := range r.Errors {
		n += wire.SizeBytesField(8, len(e))
	}
	if r.DbSizeInUse != 0 {
		n += wire.SizeVarintField(9, uint64(r.DbSizeInUse))
	}
	if r.IsLearner {
		n += wire.SizeVarintField(10, 1)
	}
	if len(r.StorageVersion) > 0 {
		n += wire.SizeBytesField(11, len(r.StorageVersion))
	}
	if r.DbSizeQuota != 0 {
		n += wire.SizeVarintField(12, uint64(r.DbSizeQuota))
	}
	return n
}

func (r *StatusResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if len(r.Version) > 0 {
		b = wire.AppendStringField(b, 2, r.Version)
	}
	if r.DbSize != 0 {
		b = wire.AppendVarintField(b, 3, uint64(r.DbSize))
	}
	if r.Leader != 0 {
		b = wire.AppendVarintField(b, 4, r.Leader)
	}
	if r.RaftIndex != 0 {
		b = wire.AppendVarintField(b, 5, r.RaftIndex)
	}
	if r.RaftTerm != 0 {
		b = wire.AppendVarintField(b, 6, r.RaftTerm)
	}
	if r.RaftAppliedIndex != 0 {
		b = wire.AppendVarintField(b, 7, r.RaftAppliedIndex)
	}
	for _, e := range r.Errors {
		b = wire.AppendStringField(b, 8, e)
	}
	if r.DbSizeInUse != 0 {
		b = wire.AppendVarintField(b, 9, uint64(r.DbSizeInUse))
	}
	if r.IsLearner {
		b = wire.AppendVarintField(b, 10, 1)
	}
	if len(r.StorageVersion) > 0 {
		b = wire.AppendStringField(b, 11, r.StorageVersion)
	}
	if r.DbSizeQuota != 0 {
		b = wire.AppendVarintField(b, 12, uint64(r.DbSizeQuota))
	}
	return len(b)
}

func (r *StatusResponse) UnmarshalVT(src []byte) error {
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
			r.Version = v
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.DbSize = int64(v)
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Leader = v
			src = src[m:]
		case 5:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.RaftIndex = v
			src = src[m:]
		case 6:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.RaftTerm = v
			src = src[m:]
		case 7:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.RaftAppliedIndex = v
			src = src[m:]
		case 8:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Errors = append(r.Errors, v)
			src = src[m:]
		case 9:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.DbSizeInUse = int64(v)
			src = src[m:]
		case 10:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.IsLearner = v != 0
			src = src[m:]
		case 11:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.StorageVersion = v
			src = src[m:]
		case 12:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.DbSizeQuota = int64(v)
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

type DefragmentRequest struct{}

func (*DefragmentRequest) SizeVT() int              { return 0 }
func (*DefragmentRequest) MarshalToVT([]byte) int   { return 0 }
func (*DefragmentRequest) UnmarshalVT([]byte) error { return nil }

type DefragmentResponse struct{ Header *ResponseHeader }

func (r *DefragmentResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *DefragmentResponse) MarshalToVT(dst []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(dst[:0], 1, r.Header))
}
func (r *DefragmentResponse) UnmarshalVT(src []byte) error {
	return unmarshalHeaderOnly(src, &r.Header)
}

type HashRequest struct{}

func (*HashRequest) SizeVT() int              { return 0 }
func (*HashRequest) MarshalToVT([]byte) int   { return 0 }
func (*HashRequest) UnmarshalVT([]byte) error { return nil }

type HashResponse struct {
	Header *ResponseHeader
	Hash   uint32
}

func (r *HashResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if r.Hash != 0 {
		n += wire.SizeVarintField(2, uint64(r.Hash))
	}
	return n
}

func (r *HashResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if r.Hash != 0 {
		b = wire.AppendVarintField(b, 2, uint64(r.Hash))
	}
	return len(b)
}

func (r *HashResponse) UnmarshalVT(src []byte) error {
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
			r.Hash = uint32(v)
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

type HashKVRequest struct{ Revision int64 }

func (r *HashKVRequest) SizeVT() int {
	if r == nil || r.Revision == 0 {
		return 0
	}
	return wire.SizeVarintField(1, uint64(r.Revision))
}
func (r *HashKVRequest) MarshalToVT(dst []byte) int {
	if r == nil || r.Revision == 0 {
		return 0
	}
	return len(wire.AppendVarintField(dst[:0], 1, uint64(r.Revision)))
}
func (r *HashKVRequest) UnmarshalVT(src []byte) error {
	var u uint64
	if err := unmarshalUint64Field1(src, &u); err != nil {
		return err
	}
	r.Revision = int64(u)
	return nil
}

type HashKVResponse struct {
	Header          *ResponseHeader
	Hash            uint32
	CompactRevision int64
	HashRevision    int64
}

func (r *HashKVResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if r.Hash != 0 {
		n += wire.SizeVarintField(2, uint64(r.Hash))
	}
	if r.CompactRevision != 0 {
		n += wire.SizeVarintField(3, uint64(r.CompactRevision))
	}
	if r.HashRevision != 0 {
		n += wire.SizeVarintField(4, uint64(r.HashRevision))
	}
	return n
}

func (r *HashKVResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if r.Hash != 0 {
		b = wire.AppendVarintField(b, 2, uint64(r.Hash))
	}
	if r.CompactRevision != 0 {
		b = wire.AppendVarintField(b, 3, uint64(r.CompactRevision))
	}
	if r.HashRevision != 0 {
		b = wire.AppendVarintField(b, 4, uint64(r.HashRevision))
	}
	return len(b)
}

func (r *HashKVResponse) UnmarshalVT(src []byte) error {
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
			r.Hash = uint32(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.CompactRevision = int64(v)
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.HashRevision = int64(v)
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

type SnapshotRequest struct{}

func (*SnapshotRequest) SizeVT() int              { return 0 }
func (*SnapshotRequest) MarshalToVT([]byte) int   { return 0 }
func (*SnapshotRequest) UnmarshalVT([]byte) error { return nil }

type SnapshotResponse struct {
	Header         *ResponseHeader
	RemainingBytes uint64
	Blob           []byte
	Version        string
}

func (r *SnapshotResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if r.RemainingBytes != 0 {
		n += wire.SizeVarintField(2, r.RemainingBytes)
	}
	if len(r.Blob) > 0 {
		n += wire.SizeBytesField(3, len(r.Blob))
	}
	if len(r.Version) > 0 {
		n += wire.SizeBytesField(4, len(r.Version))
	}
	return n
}

func (r *SnapshotResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if r.RemainingBytes != 0 {
		b = wire.AppendVarintField(b, 2, r.RemainingBytes)
	}
	if len(r.Blob) > 0 {
		b = wire.AppendBytesField(b, 3, r.Blob)
	}
	if len(r.Version) > 0 {
		b = wire.AppendStringField(b, 4, r.Version)
	}
	return len(b)
}

func (r *SnapshotResponse) UnmarshalVT(src []byte) error {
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
			r.RemainingBytes = v
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Blob = wire.CopyBytes(v)
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Version = v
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

type MoveLeaderRequest struct{ TargetID uint64 }

func (r *MoveLeaderRequest) SizeVT() int {
	if r == nil || r.TargetID == 0 {
		return 0
	}
	return wire.SizeVarintField(1, r.TargetID)
}
func (r *MoveLeaderRequest) MarshalToVT(dst []byte) int {
	if r == nil || r.TargetID == 0 {
		return 0
	}
	return len(wire.AppendVarintField(dst[:0], 1, r.TargetID))
}
func (r *MoveLeaderRequest) UnmarshalVT(src []byte) error {
	return unmarshalUint64Field1(src, &r.TargetID)
}

type MoveLeaderResponse struct{ Header *ResponseHeader }

func (r *MoveLeaderResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}
func (r *MoveLeaderResponse) MarshalToVT(dst []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(dst[:0], 1, r.Header))
}
func (r *MoveLeaderResponse) UnmarshalVT(src []byte) error {
	return unmarshalHeaderOnly(src, &r.Header)
}

type DowngradeRequest struct {
	Action  int32
	Version string
}

func (r *DowngradeRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Action != 0 {
		n += wire.SizeVarintField(1, uint64(r.Action))
	}
	if len(r.Version) > 0 {
		n += wire.SizeBytesField(2, len(r.Version))
	}
	return n
}
func (r *DowngradeRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Action != 0 {
		b = wire.AppendVarintField(b, 1, uint64(r.Action))
	}
	if len(r.Version) > 0 {
		b = wire.AppendStringField(b, 2, r.Version)
	}
	return len(b)
}
func (r *DowngradeRequest) UnmarshalVT(src []byte) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case 1:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Action = int32(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Version = v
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

type DowngradeResponse struct {
	Header  *ResponseHeader
	Version string
}

func (r *DowngradeResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if len(r.Version) > 0 {
		n += wire.SizeBytesField(2, len(r.Version))
	}
	return n
}
func (r *DowngradeResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if len(r.Version) > 0 {
		b = wire.AppendStringField(b, 2, r.Version)
	}
	return len(b)
}
func (r *DowngradeResponse) UnmarshalVT(src []byte) error {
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
			r.Version = v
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

// --- Shared helpers ---

func unmarshalHeaderOnly(src []byte, hdr **ResponseHeader) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		if num == 1 {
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

func unmarshalUint64Field1(src []byte, dst *uint64) error {
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return protowire.ParseError(n)
		}
		src = src[n:]
		if num == 1 {
			v, m := protowire.ConsumeVarint(src)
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

func sizeMembersResp(hdr *ResponseHeader, members []*Member) int {
	n := 0
	if hdr != nil {
		n += wire.SizeMessageField(1, hdr)
	}
	for _, mem := range members {
		n += wire.SizeMessageField(2, mem)
	}
	return n
}

func marshalMembersResp(dst []byte, hdr *ResponseHeader, members []*Member) int {
	b := dst[:0]
	if hdr != nil {
		b = wire.AppendMessageField(b, 1, hdr)
	}
	for _, mem := range members {
		b = wire.AppendMessageField(b, 2, mem)
	}
	return len(b)
}

func unmarshalMembersResp(src []byte, hdr **ResponseHeader, members *[]*Member) error {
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
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			mem := &Member{}
			if err := mem.UnmarshalVT(v); err != nil {
				return err
			}
			*members = append(*members, mem)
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

// --- gRPC Lease, Cluster, Maintenance Services ---

type Lease_LeaseKeepAliveServer interface {
	Send(*LeaseKeepAliveResponse) error
	Recv() (*LeaseKeepAliveRequest, error)
	grpc.ServerStream
}

type leaseKeepAliveServer struct{ grpc.ServerStream }

func (x *leaseKeepAliveServer) Send(m *LeaseKeepAliveResponse) error {
	return x.ServerStream.SendMsg(m)
}
func (x *leaseKeepAliveServer) Recv() (*LeaseKeepAliveRequest, error) {
	m := new(LeaseKeepAliveRequest)
	if err := x.ServerStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

type LeaseServer interface {
	LeaseGrant(context.Context, *LeaseGrantRequest) (*LeaseGrantResponse, error)
	LeaseRevoke(context.Context, *LeaseRevokeRequest) (*LeaseRevokeResponse, error)
	LeaseKeepAlive(Lease_LeaseKeepAliveServer) error
	LeaseTimeToLive(context.Context, *LeaseTimeToLiveRequest) (*LeaseTimeToLiveResponse, error)
	LeaseLeases(context.Context, *LeaseLeasesRequest) (*LeaseLeasesResponse, error)
}

type UnimplementedLeaseServer struct{}

func (UnimplementedLeaseServer) LeaseGrant(context.Context, *LeaseGrantRequest) (*LeaseGrantResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedLeaseServer) LeaseRevoke(context.Context, *LeaseRevokeRequest) (*LeaseRevokeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedLeaseServer) LeaseKeepAlive(Lease_LeaseKeepAliveServer) error {
	return status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedLeaseServer) LeaseTimeToLive(context.Context, *LeaseTimeToLiveRequest) (*LeaseTimeToLiveResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedLeaseServer) LeaseLeases(context.Context, *LeaseLeasesRequest) (*LeaseLeasesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}

func RegisterLeaseServer(s grpc.ServiceRegistrar, srv LeaseServer) {
	s.RegisterService(&Lease_ServiceDesc, srv)
}

func _Lease_LeaseGrant_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(LeaseGrantRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(LeaseServer).LeaseGrant(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Lease/LeaseGrant"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(LeaseServer).LeaseGrant(ctx, req.(*LeaseGrantRequest))
	})
}

func _Lease_LeaseRevoke_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(LeaseRevokeRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(LeaseServer).LeaseRevoke(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Lease/LeaseRevoke"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(LeaseServer).LeaseRevoke(ctx, req.(*LeaseRevokeRequest))
	})
}

func _Lease_LeaseKeepAlive_Handler(srv any, stream grpc.ServerStream) error {
	return srv.(LeaseServer).LeaseKeepAlive(&leaseKeepAliveServer{stream})
}

func _Lease_LeaseTimeToLive_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(LeaseTimeToLiveRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(LeaseServer).LeaseTimeToLive(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Lease/LeaseTimeToLive"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(LeaseServer).LeaseTimeToLive(ctx, req.(*LeaseTimeToLiveRequest))
	})
}

func _Lease_LeaseLeases_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(LeaseLeasesRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(LeaseServer).LeaseLeases(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Lease/LeaseLeases"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(LeaseServer).LeaseLeases(ctx, req.(*LeaseLeasesRequest))
	})
}

var Lease_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "etcdserverpb.Lease",
	HandlerType: (*LeaseServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "LeaseGrant", Handler: _Lease_LeaseGrant_Handler},
		{MethodName: "LeaseRevoke", Handler: _Lease_LeaseRevoke_Handler},
		{MethodName: "LeaseTimeToLive", Handler: _Lease_LeaseTimeToLive_Handler},
		{MethodName: "LeaseLeases", Handler: _Lease_LeaseLeases_Handler},
	},
	Streams: []grpc.StreamDesc{
		{StreamName: "LeaseKeepAlive", Handler: _Lease_LeaseKeepAlive_Handler, ServerStreams: true, ClientStreams: true},
	},
}

type Lease_LeaseKeepAliveClient interface {
	Send(*LeaseKeepAliveRequest) error
	Recv() (*LeaseKeepAliveResponse, error)
	grpc.ClientStream
}

type leaseKeepAliveClient struct{ grpc.ClientStream }

func (x *leaseKeepAliveClient) Send(m *LeaseKeepAliveRequest) error { return x.ClientStream.SendMsg(m) }
func (x *leaseKeepAliveClient) Recv() (*LeaseKeepAliveResponse, error) {
	m := new(LeaseKeepAliveResponse)
	if err := x.ClientStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

type LeaseClient interface {
	LeaseGrant(ctx context.Context, in *LeaseGrantRequest, opts ...grpc.CallOption) (*LeaseGrantResponse, error)
	LeaseRevoke(ctx context.Context, in *LeaseRevokeRequest, opts ...grpc.CallOption) (*LeaseRevokeResponse, error)
	LeaseKeepAlive(ctx context.Context, opts ...grpc.CallOption) (Lease_LeaseKeepAliveClient, error)
	LeaseTimeToLive(ctx context.Context, in *LeaseTimeToLiveRequest, opts ...grpc.CallOption) (*LeaseTimeToLiveResponse, error)
	LeaseLeases(ctx context.Context, in *LeaseLeasesRequest, opts ...grpc.CallOption) (*LeaseLeasesResponse, error)
}

type leaseClient struct{ cc grpc.ClientConnInterface }

func NewLeaseClient(cc grpc.ClientConnInterface) LeaseClient { return &leaseClient{cc} }

func (c *leaseClient) LeaseGrant(ctx context.Context, in *LeaseGrantRequest, opts ...grpc.CallOption) (*LeaseGrantResponse, error) {
	out := new(LeaseGrantResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Lease/LeaseGrant", in, out, opts...)
	return out, err
}
func (c *leaseClient) LeaseRevoke(ctx context.Context, in *LeaseRevokeRequest, opts ...grpc.CallOption) (*LeaseRevokeResponse, error) {
	out := new(LeaseRevokeResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Lease/LeaseRevoke", in, out, opts...)
	return out, err
}
func (c *leaseClient) LeaseKeepAlive(ctx context.Context, opts ...grpc.CallOption) (Lease_LeaseKeepAliveClient, error) {
	stream, err := c.cc.NewStream(ctx, &Lease_ServiceDesc.Streams[0], "/etcdserverpb.Lease/LeaseKeepAlive", opts...)
	if err != nil {
		return nil, err
	}
	return &leaseKeepAliveClient{stream}, nil
}
func (c *leaseClient) LeaseTimeToLive(ctx context.Context, in *LeaseTimeToLiveRequest, opts ...grpc.CallOption) (*LeaseTimeToLiveResponse, error) {
	out := new(LeaseTimeToLiveResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Lease/LeaseTimeToLive", in, out, opts...)
	return out, err
}
func (c *leaseClient) LeaseLeases(ctx context.Context, in *LeaseLeasesRequest, opts ...grpc.CallOption) (*LeaseLeasesResponse, error) {
	out := new(LeaseLeasesResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Lease/LeaseLeases", in, out, opts...)
	return out, err
}

// Cluster service

type ClusterServer interface {
	MemberAdd(context.Context, *MemberAddRequest) (*MemberAddResponse, error)
	MemberRemove(context.Context, *MemberRemoveRequest) (*MemberRemoveResponse, error)
	MemberUpdate(context.Context, *MemberUpdateRequest) (*MemberUpdateResponse, error)
	MemberList(context.Context, *MemberListRequest) (*MemberListResponse, error)
	MemberPromote(context.Context, *MemberPromoteRequest) (*MemberPromoteResponse, error)
}

type UnimplementedClusterServer struct{}

func (UnimplementedClusterServer) MemberAdd(context.Context, *MemberAddRequest) (*MemberAddResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedClusterServer) MemberRemove(context.Context, *MemberRemoveRequest) (*MemberRemoveResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedClusterServer) MemberUpdate(context.Context, *MemberUpdateRequest) (*MemberUpdateResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedClusterServer) MemberList(context.Context, *MemberListRequest) (*MemberListResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedClusterServer) MemberPromote(context.Context, *MemberPromoteRequest) (*MemberPromoteResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}

func RegisterClusterServer(s grpc.ServiceRegistrar, srv ClusterServer) {
	s.RegisterService(&Cluster_ServiceDesc, srv)
}

func _Cluster_MemberAdd_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(MemberAddRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ClusterServer).MemberAdd(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Cluster/MemberAdd"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(ClusterServer).MemberAdd(ctx, req.(*MemberAddRequest))
	})
}

func _Cluster_MemberRemove_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(MemberRemoveRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ClusterServer).MemberRemove(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Cluster/MemberRemove"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(ClusterServer).MemberRemove(ctx, req.(*MemberRemoveRequest))
	})
}

func _Cluster_MemberUpdate_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(MemberUpdateRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ClusterServer).MemberUpdate(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Cluster/MemberUpdate"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(ClusterServer).MemberUpdate(ctx, req.(*MemberUpdateRequest))
	})
}

func _Cluster_MemberList_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(MemberListRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ClusterServer).MemberList(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Cluster/MemberList"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(ClusterServer).MemberList(ctx, req.(*MemberListRequest))
	})
}

func _Cluster_MemberPromote_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(MemberPromoteRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ClusterServer).MemberPromote(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Cluster/MemberPromote"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(ClusterServer).MemberPromote(ctx, req.(*MemberPromoteRequest))
	})
}

var Cluster_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "etcdserverpb.Cluster",
	HandlerType: (*ClusterServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "MemberAdd", Handler: _Cluster_MemberAdd_Handler},
		{MethodName: "MemberRemove", Handler: _Cluster_MemberRemove_Handler},
		{MethodName: "MemberUpdate", Handler: _Cluster_MemberUpdate_Handler},
		{MethodName: "MemberList", Handler: _Cluster_MemberList_Handler},
		{MethodName: "MemberPromote", Handler: _Cluster_MemberPromote_Handler},
	},
}

type ClusterClient interface {
	MemberAdd(ctx context.Context, in *MemberAddRequest, opts ...grpc.CallOption) (*MemberAddResponse, error)
	MemberRemove(ctx context.Context, in *MemberRemoveRequest, opts ...grpc.CallOption) (*MemberRemoveResponse, error)
	MemberUpdate(ctx context.Context, in *MemberUpdateRequest, opts ...grpc.CallOption) (*MemberUpdateResponse, error)
	MemberList(ctx context.Context, in *MemberListRequest, opts ...grpc.CallOption) (*MemberListResponse, error)
	MemberPromote(ctx context.Context, in *MemberPromoteRequest, opts ...grpc.CallOption) (*MemberPromoteResponse, error)
}

type clusterClient struct{ cc grpc.ClientConnInterface }

func NewClusterClient(cc grpc.ClientConnInterface) ClusterClient { return &clusterClient{cc} }

func (c *clusterClient) MemberAdd(ctx context.Context, in *MemberAddRequest, opts ...grpc.CallOption) (*MemberAddResponse, error) {
	out := new(MemberAddResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Cluster/MemberAdd", in, out, opts...)
	return out, err
}
func (c *clusterClient) MemberRemove(ctx context.Context, in *MemberRemoveRequest, opts ...grpc.CallOption) (*MemberRemoveResponse, error) {
	out := new(MemberRemoveResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Cluster/MemberRemove", in, out, opts...)
	return out, err
}
func (c *clusterClient) MemberUpdate(ctx context.Context, in *MemberUpdateRequest, opts ...grpc.CallOption) (*MemberUpdateResponse, error) {
	out := new(MemberUpdateResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Cluster/MemberUpdate", in, out, opts...)
	return out, err
}
func (c *clusterClient) MemberList(ctx context.Context, in *MemberListRequest, opts ...grpc.CallOption) (*MemberListResponse, error) {
	out := new(MemberListResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Cluster/MemberList", in, out, opts...)
	return out, err
}
func (c *clusterClient) MemberPromote(ctx context.Context, in *MemberPromoteRequest, opts ...grpc.CallOption) (*MemberPromoteResponse, error) {
	out := new(MemberPromoteResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Cluster/MemberPromote", in, out, opts...)
	return out, err
}

// Maintenance service

type Maintenance_SnapshotServer interface {
	Send(*SnapshotResponse) error
	grpc.ServerStream
}

type maintSnapshotServer struct{ grpc.ServerStream }

func (x *maintSnapshotServer) Send(m *SnapshotResponse) error { return x.ServerStream.SendMsg(m) }

type MaintenanceServer interface {
	Alarm(context.Context, *AlarmRequest) (*AlarmResponse, error)
	Status(context.Context, *StatusRequest) (*StatusResponse, error)
	Defragment(context.Context, *DefragmentRequest) (*DefragmentResponse, error)
	Hash(context.Context, *HashRequest) (*HashResponse, error)
	HashKV(context.Context, *HashKVRequest) (*HashKVResponse, error)
	Snapshot(*SnapshotRequest, Maintenance_SnapshotServer) error
	MoveLeader(context.Context, *MoveLeaderRequest) (*MoveLeaderResponse, error)
	Downgrade(context.Context, *DowngradeRequest) (*DowngradeResponse, error)
}

type UnimplementedMaintenanceServer struct{}

func (UnimplementedMaintenanceServer) Alarm(context.Context, *AlarmRequest) (*AlarmResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedMaintenanceServer) Status(context.Context, *StatusRequest) (*StatusResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedMaintenanceServer) Defragment(context.Context, *DefragmentRequest) (*DefragmentResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedMaintenanceServer) Hash(context.Context, *HashRequest) (*HashResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedMaintenanceServer) HashKV(context.Context, *HashKVRequest) (*HashKVResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedMaintenanceServer) Snapshot(*SnapshotRequest, Maintenance_SnapshotServer) error {
	return status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedMaintenanceServer) MoveLeader(context.Context, *MoveLeaderRequest) (*MoveLeaderResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}
func (UnimplementedMaintenanceServer) Downgrade(context.Context, *DowngradeRequest) (*DowngradeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unimplemented")
}

func RegisterMaintenanceServer(s grpc.ServiceRegistrar, srv MaintenanceServer) {
	s.RegisterService(&Maintenance_ServiceDesc, srv)
}

func _Maintenance_Alarm_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(AlarmRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(MaintenanceServer).Alarm(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Maintenance/Alarm"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(MaintenanceServer).Alarm(ctx, req.(*AlarmRequest))
	})
}

func _Maintenance_Status_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(StatusRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(MaintenanceServer).Status(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Maintenance/Status"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(MaintenanceServer).Status(ctx, req.(*StatusRequest))
	})
}

func _Maintenance_Defragment_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(DefragmentRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(MaintenanceServer).Defragment(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Maintenance/Defragment"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(MaintenanceServer).Defragment(ctx, req.(*DefragmentRequest))
	})
}

func _Maintenance_Hash_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(HashRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(MaintenanceServer).Hash(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Maintenance/Hash"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(MaintenanceServer).Hash(ctx, req.(*HashRequest))
	})
}

func _Maintenance_HashKV_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(HashKVRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(MaintenanceServer).HashKV(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Maintenance/HashKV"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(MaintenanceServer).HashKV(ctx, req.(*HashKVRequest))
	})
}

func _Maintenance_Snapshot_Handler(srv any, stream grpc.ServerStream) error {
	m := new(SnapshotRequest)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(MaintenanceServer).Snapshot(m, &maintSnapshotServer{stream})
}

func _Maintenance_MoveLeader_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(MoveLeaderRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(MaintenanceServer).MoveLeader(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Maintenance/MoveLeader"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(MaintenanceServer).MoveLeader(ctx, req.(*MoveLeaderRequest))
	})
}

func _Maintenance_Downgrade_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(DowngradeRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(MaintenanceServer).Downgrade(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.Maintenance/Downgrade"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(MaintenanceServer).Downgrade(ctx, req.(*DowngradeRequest))
	})
}

var Maintenance_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "etcdserverpb.Maintenance",
	HandlerType: (*MaintenanceServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "Alarm", Handler: _Maintenance_Alarm_Handler},
		{MethodName: "Status", Handler: _Maintenance_Status_Handler},
		{MethodName: "Defragment", Handler: _Maintenance_Defragment_Handler},
		{MethodName: "Hash", Handler: _Maintenance_Hash_Handler},
		{MethodName: "HashKV", Handler: _Maintenance_HashKV_Handler},
		{MethodName: "MoveLeader", Handler: _Maintenance_MoveLeader_Handler},
		{MethodName: "Downgrade", Handler: _Maintenance_Downgrade_Handler},
	},
	Streams: []grpc.StreamDesc{
		{StreamName: "Snapshot", Handler: _Maintenance_Snapshot_Handler, ServerStreams: true},
	},
}

type Maintenance_SnapshotClient interface {
	Recv() (*SnapshotResponse, error)
	grpc.ClientStream
}

type maintSnapshotClient struct{ grpc.ClientStream }

func (x *maintSnapshotClient) Recv() (*SnapshotResponse, error) {
	m := new(SnapshotResponse)
	if err := x.ClientStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

type MaintenanceClient interface {
	Alarm(ctx context.Context, in *AlarmRequest, opts ...grpc.CallOption) (*AlarmResponse, error)
	Status(ctx context.Context, in *StatusRequest, opts ...grpc.CallOption) (*StatusResponse, error)
	Defragment(ctx context.Context, in *DefragmentRequest, opts ...grpc.CallOption) (*DefragmentResponse, error)
	Hash(ctx context.Context, in *HashRequest, opts ...grpc.CallOption) (*HashResponse, error)
	HashKV(ctx context.Context, in *HashKVRequest, opts ...grpc.CallOption) (*HashKVResponse, error)
	Snapshot(ctx context.Context, in *SnapshotRequest, opts ...grpc.CallOption) (Maintenance_SnapshotClient, error)
	MoveLeader(ctx context.Context, in *MoveLeaderRequest, opts ...grpc.CallOption) (*MoveLeaderResponse, error)
	Downgrade(ctx context.Context, in *DowngradeRequest, opts ...grpc.CallOption) (*DowngradeResponse, error)
}

type maintClient struct{ cc grpc.ClientConnInterface }

func NewMaintenanceClient(cc grpc.ClientConnInterface) MaintenanceClient { return &maintClient{cc} }

func (c *maintClient) Alarm(ctx context.Context, in *AlarmRequest, opts ...grpc.CallOption) (*AlarmResponse, error) {
	out := new(AlarmResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Maintenance/Alarm", in, out, opts...)
	return out, err
}
func (c *maintClient) Status(ctx context.Context, in *StatusRequest, opts ...grpc.CallOption) (*StatusResponse, error) {
	out := new(StatusResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Maintenance/Status", in, out, opts...)
	return out, err
}
func (c *maintClient) Defragment(ctx context.Context, in *DefragmentRequest, opts ...grpc.CallOption) (*DefragmentResponse, error) {
	out := new(DefragmentResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Maintenance/Defragment", in, out, opts...)
	return out, err
}
func (c *maintClient) Hash(ctx context.Context, in *HashRequest, opts ...grpc.CallOption) (*HashResponse, error) {
	out := new(HashResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Maintenance/Hash", in, out, opts...)
	return out, err
}
func (c *maintClient) HashKV(ctx context.Context, in *HashKVRequest, opts ...grpc.CallOption) (*HashKVResponse, error) {
	out := new(HashKVResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Maintenance/HashKV", in, out, opts...)
	return out, err
}
func (c *maintClient) Snapshot(ctx context.Context, in *SnapshotRequest, opts ...grpc.CallOption) (Maintenance_SnapshotClient, error) {
	stream, err := c.cc.NewStream(ctx, &Maintenance_ServiceDesc.Streams[0], "/etcdserverpb.Maintenance/Snapshot", opts...)
	if err != nil {
		return nil, err
	}
	if err := stream.SendMsg(in); err != nil {
		return nil, err
	}
	if err := stream.CloseSend(); err != nil {
		return nil, err
	}
	return &maintSnapshotClient{stream}, nil
}
func (c *maintClient) MoveLeader(ctx context.Context, in *MoveLeaderRequest, opts ...grpc.CallOption) (*MoveLeaderResponse, error) {
	out := new(MoveLeaderResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Maintenance/MoveLeader", in, out, opts...)
	return out, err
}
func (c *maintClient) Downgrade(ctx context.Context, in *DowngradeRequest, opts ...grpc.CallOption) (*DowngradeResponse, error) {
	out := new(DowngradeResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.Maintenance/Downgrade", in, out, opts...)
	return out, err
}
