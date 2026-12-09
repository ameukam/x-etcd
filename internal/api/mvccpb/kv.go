// Package mvccpb provides wire-compatible etcd v3 KeyValue and Event types
// with zero-reflection protowire encoding/decoding.
package mvccpb

import (
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/ameukam/x-etcd/internal/api/wire"
)

type Event_EventType int32

const (
	PUT    Event_EventType = 0
	DELETE Event_EventType = 1
)

type KeyValue struct {
	Key            []byte
	CreateRevision int64
	ModRevision    int64
	Version        int64
	Value          []byte
	Lease          int64
}

func (kv *KeyValue) SizeVT() int {
	if kv == nil {
		return 0
	}
	n := 0
	if len(kv.Key) > 0 {
		n += wire.SizeBytesField(1, len(kv.Key))
	}
	if kv.CreateRevision != 0 {
		n += wire.SizeVarintField(2, uint64(kv.CreateRevision))
	}
	if kv.ModRevision != 0 {
		n += wire.SizeVarintField(3, uint64(kv.ModRevision))
	}
	if kv.Version != 0 {
		n += wire.SizeVarintField(4, uint64(kv.Version))
	}
	if len(kv.Value) > 0 {
		n += wire.SizeBytesField(5, len(kv.Value))
	}
	if kv.Lease != 0 {
		n += wire.SizeVarintField(6, uint64(kv.Lease))
	}
	return n
}

func (kv *KeyValue) MarshalToVT(dst []byte) int {
	if kv == nil {
		return 0
	}
	b := dst[:0]
	if len(kv.Key) > 0 {
		b = wire.AppendBytesField(b, 1, kv.Key)
	}
	if kv.CreateRevision != 0 {
		b = wire.AppendVarintField(b, 2, uint64(kv.CreateRevision))
	}
	if kv.ModRevision != 0 {
		b = wire.AppendVarintField(b, 3, uint64(kv.ModRevision))
	}
	if kv.Version != 0 {
		b = wire.AppendVarintField(b, 4, uint64(kv.Version))
	}
	if len(kv.Value) > 0 {
		b = wire.AppendBytesField(b, 5, kv.Value)
	}
	if kv.Lease != 0 {
		b = wire.AppendVarintField(b, 6, uint64(kv.Lease))
	}
	return len(b)
}

func (kv *KeyValue) UnmarshalVT(src []byte) error {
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
			kv.Key = wire.CopyBytes(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			kv.CreateRevision = int64(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			kv.ModRevision = int64(v)
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			kv.Version = int64(v)
			src = src[m:]
		case 5:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			kv.Value = wire.CopyBytes(v)
			src = src[m:]
		case 6:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			kv.Lease = int64(v)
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

type Event struct {
	Type   Event_EventType
	Kv     *KeyValue
	PrevKv *KeyValue
}

func (e *Event) IsCreate() bool {
	return e.Type == PUT && e.Kv != nil && e.Kv.CreateRevision == e.Kv.ModRevision
}

func (e *Event) IsModify() bool {
	return e.Type == PUT && e.Kv != nil && e.Kv.CreateRevision != e.Kv.ModRevision
}

func (e *Event) SizeVT() int {
	if e == nil {
		return 0
	}
	n := 0
	if e.Type != 0 {
		n += wire.SizeVarintField(1, uint64(e.Type))
	}
	if e.Kv != nil {
		n += wire.SizeMessageField(2, e.Kv)
	}
	if e.PrevKv != nil {
		n += wire.SizeMessageField(3, e.PrevKv)
	}
	return n
}

func (e *Event) MarshalToVT(dst []byte) int {
	if e == nil {
		return 0
	}
	b := dst[:0]
	if e.Type != 0 {
		b = wire.AppendVarintField(b, 1, uint64(e.Type))
	}
	if e.Kv != nil {
		b = wire.AppendMessageField(b, 2, e.Kv)
	}
	if e.PrevKv != nil {
		b = wire.AppendMessageField(b, 3, e.PrevKv)
	}
	return len(b)
}

func (e *Event) UnmarshalVT(src []byte) error {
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
			e.Type = Event_EventType(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			if e.Kv == nil {
				e.Kv = &KeyValue{}
			}
			if err := e.Kv.UnmarshalVT(v); err != nil {
				return err
			}
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			if e.PrevKv == nil {
				e.PrevKv = &KeyValue{}
			}
			if err := e.PrevKv.UnmarshalVT(v); err != nil {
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
