// Package authpb provides wire-compatible etcd v3 Auth RBAC protobuf types
// with zero-reflection protowire encoding/decoding.
package authpb

import (
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/ameukam/x-etcd/internal/api/wire"
)

type Permission_Type int32

const (
	READ      Permission_Type = 0
	WRITE     Permission_Type = 1
	READWRITE Permission_Type = 2
)

type UserAddOptions struct {
	NoPassword bool
}

func (u *UserAddOptions) SizeVT() int {
	if u == nil || !u.NoPassword {
		return 0
	}
	return wire.SizeVarintField(1, 1)
}

func (u *UserAddOptions) MarshalToVT(dst []byte) int {
	if u == nil || !u.NoPassword {
		return 0
	}
	return len(wire.AppendVarintField(dst[:0], 1, 1))
}

func (u *UserAddOptions) UnmarshalVT(src []byte) error {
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
			u.NoPassword = v != 0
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

type Permission struct {
	PermType Permission_Type
	Key      []byte
	RangeEnd []byte
}

func (p *Permission) SizeVT() int {
	if p == nil {
		return 0
	}
	n := 0
	if p.PermType != 0 {
		n += wire.SizeVarintField(1, uint64(p.PermType))
	}
	if len(p.Key) > 0 {
		n += wire.SizeBytesField(2, len(p.Key))
	}
	if len(p.RangeEnd) > 0 {
		n += wire.SizeBytesField(3, len(p.RangeEnd))
	}
	return n
}

func (p *Permission) MarshalToVT(dst []byte) int {
	if p == nil {
		return 0
	}
	b := dst[:0]
	if p.PermType != 0 {
		b = wire.AppendVarintField(b, 1, uint64(p.PermType))
	}
	if len(p.Key) > 0 {
		b = wire.AppendBytesField(b, 2, p.Key)
	}
	if len(p.RangeEnd) > 0 {
		b = wire.AppendBytesField(b, 3, p.RangeEnd)
	}
	return len(b)
}

func (p *Permission) UnmarshalVT(src []byte) error {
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
			p.PermType = Permission_Type(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			p.Key = wire.CopyBytes(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			p.RangeEnd = wire.CopyBytes(v)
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

type User struct {
	Name     []byte
	Password []byte
	Roles    []string
	Options  *UserAddOptions
}

type Role struct {
	Name          []byte
	KeyPermission []*Permission
}
