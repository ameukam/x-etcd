// Package etcdserverpb provides wire-compatible etcd v3 gRPC messages and
// service descriptors with zero-reflection protowire encoding/decoding.
package etcdserverpb

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/internal/api/wire"
)

// --- ResponseHeader ---

type ResponseHeader struct {
	ClusterId uint64
	MemberId  uint64
	Revision  int64
	RaftTerm  uint64
}

func (h *ResponseHeader) SizeVT() int {
	if h == nil {
		return 0
	}
	n := 0
	if h.ClusterId != 0 {
		n += wire.SizeVarintField(1, h.ClusterId)
	}
	if h.MemberId != 0 {
		n += wire.SizeVarintField(2, h.MemberId)
	}
	if h.Revision != 0 {
		n += wire.SizeVarintField(3, uint64(h.Revision))
	}
	if h.RaftTerm != 0 {
		n += wire.SizeVarintField(4, h.RaftTerm)
	}
	return n
}

func (h *ResponseHeader) MarshalToVT(dst []byte) int {
	if h == nil {
		return 0
	}
	b := dst[:0]
	if h.ClusterId != 0 {
		b = wire.AppendVarintField(b, 1, h.ClusterId)
	}
	if h.MemberId != 0 {
		b = wire.AppendVarintField(b, 2, h.MemberId)
	}
	if h.Revision != 0 {
		b = wire.AppendVarintField(b, 3, uint64(h.Revision))
	}
	if h.RaftTerm != 0 {
		b = wire.AppendVarintField(b, 4, h.RaftTerm)
	}
	return len(b)
}

func (h *ResponseHeader) UnmarshalVT(src []byte) error {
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
			h.ClusterId = v
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			h.MemberId = v
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			h.Revision = int64(v)
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			h.RaftTerm = v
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

// --- Range ---

type RangeRequest_SortOrder int32

const (
	RangeRequest_NONE    RangeRequest_SortOrder = 0
	RangeRequest_ASCEND  RangeRequest_SortOrder = 1
	RangeRequest_DESCEND RangeRequest_SortOrder = 2
)

type RangeRequest_SortTarget int32

const (
	RangeRequest_KEY     RangeRequest_SortTarget = 0
	RangeRequest_VERSION RangeRequest_SortTarget = 1
	RangeRequest_CREATE  RangeRequest_SortTarget = 2
	RangeRequest_MOD     RangeRequest_SortTarget = 3
	RangeRequest_VALUE   RangeRequest_SortTarget = 4
)

type RangeRequest struct {
	Key               []byte
	RangeEnd          []byte
	Limit             int64
	Revision          int64
	SortOrder         RangeRequest_SortOrder
	SortTarget        RangeRequest_SortTarget
	Serializable      bool
	KeysOnly          bool
	CountOnly         bool
	MinModRevision    int64
	MaxModRevision    int64
	MinCreateRevision int64
	MaxCreateRevision int64
}

func (r *RangeRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if len(r.Key) > 0 {
		n += wire.SizeBytesField(1, len(r.Key))
	}
	if len(r.RangeEnd) > 0 {
		n += wire.SizeBytesField(2, len(r.RangeEnd))
	}
	if r.Limit != 0 {
		n += wire.SizeVarintField(3, uint64(r.Limit))
	}
	if r.Revision != 0 {
		n += wire.SizeVarintField(4, uint64(r.Revision))
	}
	if r.SortOrder != 0 {
		n += wire.SizeVarintField(5, uint64(r.SortOrder))
	}
	if r.SortTarget != 0 {
		n += wire.SizeVarintField(6, uint64(r.SortTarget))
	}
	if r.Serializable {
		n += wire.SizeVarintField(7, 1)
	}
	if r.KeysOnly {
		n += wire.SizeVarintField(8, 1)
	}
	if r.CountOnly {
		n += wire.SizeVarintField(9, 1)
	}
	if r.MinModRevision != 0 {
		n += wire.SizeVarintField(10, uint64(r.MinModRevision))
	}
	if r.MaxModRevision != 0 {
		n += wire.SizeVarintField(11, uint64(r.MaxModRevision))
	}
	if r.MinCreateRevision != 0 {
		n += wire.SizeVarintField(12, uint64(r.MinCreateRevision))
	}
	if r.MaxCreateRevision != 0 {
		n += wire.SizeVarintField(13, uint64(r.MaxCreateRevision))
	}
	return n
}

func (r *RangeRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if len(r.Key) > 0 {
		b = wire.AppendBytesField(b, 1, r.Key)
	}
	if len(r.RangeEnd) > 0 {
		b = wire.AppendBytesField(b, 2, r.RangeEnd)
	}
	if r.Limit != 0 {
		b = wire.AppendVarintField(b, 3, uint64(r.Limit))
	}
	if r.Revision != 0 {
		b = wire.AppendVarintField(b, 4, uint64(r.Revision))
	}
	if r.SortOrder != 0 {
		b = wire.AppendVarintField(b, 5, uint64(r.SortOrder))
	}
	if r.SortTarget != 0 {
		b = wire.AppendVarintField(b, 6, uint64(r.SortTarget))
	}
	if r.Serializable {
		b = wire.AppendVarintField(b, 7, 1)
	}
	if r.KeysOnly {
		b = wire.AppendVarintField(b, 8, 1)
	}
	if r.CountOnly {
		b = wire.AppendVarintField(b, 9, 1)
	}
	if r.MinModRevision != 0 {
		b = wire.AppendVarintField(b, 10, uint64(r.MinModRevision))
	}
	if r.MaxModRevision != 0 {
		b = wire.AppendVarintField(b, 11, uint64(r.MaxModRevision))
	}
	if r.MinCreateRevision != 0 {
		b = wire.AppendVarintField(b, 12, uint64(r.MinCreateRevision))
	}
	if r.MaxCreateRevision != 0 {
		b = wire.AppendVarintField(b, 13, uint64(r.MaxCreateRevision))
	}
	return len(b)
}

func (r *RangeRequest) UnmarshalVT(src []byte) error {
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
			r.Key = wire.CopyBytes(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.RangeEnd = wire.CopyBytes(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Limit = int64(v)
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Revision = int64(v)
			src = src[m:]
		case 5:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.SortOrder = RangeRequest_SortOrder(v)
			src = src[m:]
		case 6:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.SortTarget = RangeRequest_SortTarget(v)
			src = src[m:]
		case 7:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Serializable = v != 0
			src = src[m:]
		case 8:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.KeysOnly = v != 0
			src = src[m:]
		case 9:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.CountOnly = v != 0
			src = src[m:]
		case 10:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.MinModRevision = int64(v)
			src = src[m:]
		case 11:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.MaxModRevision = int64(v)
			src = src[m:]
		case 12:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.MinCreateRevision = int64(v)
			src = src[m:]
		case 13:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.MaxCreateRevision = int64(v)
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

type RangeResponse struct {
	Header *ResponseHeader
	Kvs    []*mvccpb.KeyValue
	More   bool
	Count  int64
}

func (r *RangeResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	for _, kv := range r.Kvs {
		n += wire.SizeMessageField(2, kv)
	}
	if r.More {
		n += wire.SizeVarintField(3, 1)
	}
	if r.Count != 0 {
		n += wire.SizeVarintField(4, uint64(r.Count))
	}
	return n
}

func (r *RangeResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	for _, kv := range r.Kvs {
		b = wire.AppendMessageField(b, 2, kv)
	}
	if r.More {
		b = wire.AppendVarintField(b, 3, 1)
	}
	if r.Count != 0 {
		b = wire.AppendVarintField(b, 4, uint64(r.Count))
	}
	return len(b)
}

// MarshalChunked marshals large RangeResponses directly into pooled 1 MiB mem.Buffer chunks
// in a single pass, eliminating monolithic 20+ MiB allocations and SimpleBufferPool churn.
func (r *RangeResponse) MarshalChunked(pool mem.BufferPool) mem.BufferSlice {
	if r == nil || len(r.Kvs) <= 128 {
		return nil
	}
	const chunkCap = 1 << 20 // matches mem.DefaultBufferPool's 1 MiB power-of-2 bucket
	var out mem.BufferSlice
	curPtr := pool.Get(chunkCap)
	cur := (*curPtr)[:0]

	flush := func() {
		if len(cur) == 0 {
			return
		}
		*curPtr = cur
		out = append(out, mem.NewBuffer(curPtr, pool))
		curPtr = pool.Get(chunkCap)
		cur = (*curPtr)[:0]
	}

	if r.Header != nil {
		hsz := wire.SizeMessageField(1, r.Header)
		if hsz <= chunkCap {
			cur = wire.AppendMessageField(cur, 1, r.Header)
		} else {
			hb := make([]byte, 0, hsz)
			hb = wire.AppendMessageField(hb, 1, r.Header)
			out = append(out, mem.SliceBuffer(hb))
		}
	}
	for _, kv := range r.Kvs {
		sz := wire.SizeMessageField(2, kv)
		if sz > chunkCap {
			flush()
			big := make([]byte, 0, sz)
			big = wire.AppendMessageField(big, 2, kv)
			out = append(out, mem.SliceBuffer(big))
			continue
		}
		if len(cur)+sz > chunkCap {
			flush()
		}
		cur = wire.AppendMessageField(cur, 2, kv)
	}
	if len(cur)+32 > chunkCap {
		flush()
	}
	if r.More {
		cur = wire.AppendVarintField(cur, 3, 1)
	}
	if r.Count != 0 {
		cur = wire.AppendVarintField(cur, 4, uint64(r.Count))
	}
	if len(cur) > 0 {
		*curPtr = cur
		out = append(out, mem.NewBuffer(curPtr, pool))
	} else {
		pool.Put(curPtr)
	}
	return out
}

func (r *RangeResponse) UnmarshalVT(src []byte) error {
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
			kv := &mvccpb.KeyValue{}
			if err := kv.UnmarshalVT(v); err != nil {
				return err
			}
			r.Kvs = append(r.Kvs, kv)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.More = v != 0
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Count = int64(v)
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

// RangeStreamResponse is the KEP-5966 server-streaming response for KV.RangeStream.
type RangeStreamResponse struct {
	RangeResponse *RangeResponse
}

func (r *RangeStreamResponse) SizeVT() int {
	if r == nil || r.RangeResponse == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.RangeResponse)
}

func (r *RangeStreamResponse) MarshalToVT(dst []byte) int {
	if r == nil || r.RangeResponse == nil {
		return 0
	}
	b := wire.AppendMessageField(dst[:0], 1, r.RangeResponse)
	return len(b)
}

func (r *RangeStreamResponse) UnmarshalVT(src []byte) error {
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
			if r.RangeResponse == nil {
				r.RangeResponse = &RangeResponse{}
			}
			if err := r.RangeResponse.UnmarshalVT(v); err != nil {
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

// --- Put ---

type PutRequest struct {
	Key         []byte
	Value       []byte
	Lease       int64
	PrevKv      bool
	IgnoreValue bool
	IgnoreLease bool
}

func (r *PutRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if len(r.Key) > 0 {
		n += wire.SizeBytesField(1, len(r.Key))
	}
	if len(r.Value) > 0 {
		n += wire.SizeBytesField(2, len(r.Value))
	}
	if r.Lease != 0 {
		n += wire.SizeVarintField(3, uint64(r.Lease))
	}
	if r.PrevKv {
		n += wire.SizeVarintField(4, 1)
	}
	if r.IgnoreValue {
		n += wire.SizeVarintField(5, 1)
	}
	if r.IgnoreLease {
		n += wire.SizeVarintField(6, 1)
	}
	return n
}

func (r *PutRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if len(r.Key) > 0 {
		b = wire.AppendBytesField(b, 1, r.Key)
	}
	if len(r.Value) > 0 {
		b = wire.AppendBytesField(b, 2, r.Value)
	}
	if r.Lease != 0 {
		b = wire.AppendVarintField(b, 3, uint64(r.Lease))
	}
	if r.PrevKv {
		b = wire.AppendVarintField(b, 4, 1)
	}
	if r.IgnoreValue {
		b = wire.AppendVarintField(b, 5, 1)
	}
	if r.IgnoreLease {
		b = wire.AppendVarintField(b, 6, 1)
	}
	return len(b)
}

func (r *PutRequest) UnmarshalVT(src []byte) error {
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
			r.Key = wire.CopyBytes(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Value = wire.CopyBytes(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Lease = int64(v)
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.PrevKv = v != 0
			src = src[m:]
		case 5:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.IgnoreValue = v != 0
			src = src[m:]
		case 6:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.IgnoreLease = v != 0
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

type PutResponse struct {
	Header *ResponseHeader
	PrevKv *mvccpb.KeyValue
}

func (r *PutResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if r.PrevKv != nil {
		n += wire.SizeMessageField(2, r.PrevKv)
	}
	return n
}

func (r *PutResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if r.PrevKv != nil {
		b = wire.AppendMessageField(b, 2, r.PrevKv)
	}
	return len(b)
}

func (r *PutResponse) UnmarshalVT(src []byte) error {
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
			if r.PrevKv == nil {
				r.PrevKv = &mvccpb.KeyValue{}
			}
			if err := r.PrevKv.UnmarshalVT(v); err != nil {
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

// --- DeleteRange ---

type DeleteRangeRequest struct {
	Key      []byte
	RangeEnd []byte
	PrevKv   bool
}

func (r *DeleteRangeRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if len(r.Key) > 0 {
		n += wire.SizeBytesField(1, len(r.Key))
	}
	if len(r.RangeEnd) > 0 {
		n += wire.SizeBytesField(2, len(r.RangeEnd))
	}
	if r.PrevKv {
		n += wire.SizeVarintField(3, 1)
	}
	return n
}

func (r *DeleteRangeRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if len(r.Key) > 0 {
		b = wire.AppendBytesField(b, 1, r.Key)
	}
	if len(r.RangeEnd) > 0 {
		b = wire.AppendBytesField(b, 2, r.RangeEnd)
	}
	if r.PrevKv {
		b = wire.AppendVarintField(b, 3, 1)
	}
	return len(b)
}

func (r *DeleteRangeRequest) UnmarshalVT(src []byte) error {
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
			r.Key = wire.CopyBytes(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.RangeEnd = wire.CopyBytes(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.PrevKv = v != 0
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

type DeleteRangeResponse struct {
	Header  *ResponseHeader
	Deleted int64
	PrevKvs []*mvccpb.KeyValue
}

func (r *DeleteRangeResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if r.Deleted != 0 {
		n += wire.SizeVarintField(2, uint64(r.Deleted))
	}
	for _, kv := range r.PrevKvs {
		n += wire.SizeMessageField(3, kv)
	}
	return n
}

func (r *DeleteRangeResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if r.Deleted != 0 {
		b = wire.AppendVarintField(b, 2, uint64(r.Deleted))
	}
	for _, kv := range r.PrevKvs {
		b = wire.AppendMessageField(b, 3, kv)
	}
	return len(b)
}

func (r *DeleteRangeResponse) UnmarshalVT(src []byte) error {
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
			r.Deleted = int64(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			kv := &mvccpb.KeyValue{}
			if err := kv.UnmarshalVT(v); err != nil {
				return err
			}
			r.PrevKvs = append(r.PrevKvs, kv)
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

// --- Compare & Txn ---

type Compare_CompareResult int32

const (
	Compare_EQUAL     Compare_CompareResult = 0
	Compare_GREATER   Compare_CompareResult = 1
	Compare_LESS      Compare_CompareResult = 2
	Compare_NOT_EQUAL Compare_CompareResult = 3
)

type Compare_CompareTarget int32

const (
	Compare_VERSION Compare_CompareTarget = 0
	Compare_CREATE  Compare_CompareTarget = 1
	Compare_MOD     Compare_CompareTarget = 2
	Compare_VALUE   Compare_CompareTarget = 3
	Compare_LEASE   Compare_CompareTarget = 4
)

type isCompare_TargetUnion interface {
	isCompare_TargetUnion()
}

type Compare_Version struct{ Version int64 }
type Compare_CreateRevision struct{ CreateRevision int64 }
type Compare_ModRevision struct{ ModRevision int64 }
type Compare_Value struct{ Value []byte }
type Compare_Lease struct{ Lease int64 }

func (*Compare_Version) isCompare_TargetUnion()        {}
func (*Compare_CreateRevision) isCompare_TargetUnion() {}
func (*Compare_ModRevision) isCompare_TargetUnion()    {}
func (*Compare_Value) isCompare_TargetUnion()          {}
func (*Compare_Lease) isCompare_TargetUnion()          {}

type Compare struct {
	Result      Compare_CompareResult
	Target      Compare_CompareTarget
	Key         []byte
	TargetUnion isCompare_TargetUnion
	RangeEnd    []byte
}

func (c *Compare) GetVersion() int64 {
	if v, ok := c.TargetUnion.(*Compare_Version); ok {
		return v.Version
	}
	return 0
}

func (c *Compare) GetCreateRevision() int64 {
	if v, ok := c.TargetUnion.(*Compare_CreateRevision); ok {
		return v.CreateRevision
	}
	return 0
}

func (c *Compare) GetModRevision() int64 {
	if v, ok := c.TargetUnion.(*Compare_ModRevision); ok {
		return v.ModRevision
	}
	return 0
}

func (c *Compare) GetValue() []byte {
	if v, ok := c.TargetUnion.(*Compare_Value); ok {
		return v.Value
	}
	return nil
}

func (c *Compare) GetLease() int64 {
	if v, ok := c.TargetUnion.(*Compare_Lease); ok {
		return v.Lease
	}
	return 0
}

func (c *Compare) SizeVT() int {
	if c == nil {
		return 0
	}
	n := 0
	if c.Result != 0 {
		n += wire.SizeVarintField(1, uint64(c.Result))
	}
	if c.Target != 0 {
		n += wire.SizeVarintField(2, uint64(c.Target))
	}
	if len(c.Key) > 0 {
		n += wire.SizeBytesField(3, len(c.Key))
	}
	switch u := c.TargetUnion.(type) {
	case *Compare_Version:
		n += wire.SizeVarintField(4, uint64(u.Version))
	case *Compare_CreateRevision:
		n += wire.SizeVarintField(5, uint64(u.CreateRevision))
	case *Compare_ModRevision:
		n += wire.SizeVarintField(6, uint64(u.ModRevision))
	case *Compare_Value:
		n += wire.SizeBytesField(7, len(u.Value))
	case *Compare_Lease:
		n += wire.SizeVarintField(8, uint64(u.Lease))
	}
	if len(c.RangeEnd) > 0 {
		n += wire.SizeBytesField(64, len(c.RangeEnd))
	}
	return n
}

func (c *Compare) MarshalToVT(dst []byte) int {
	if c == nil {
		return 0
	}
	b := dst[:0]
	if c.Result != 0 {
		b = wire.AppendVarintField(b, 1, uint64(c.Result))
	}
	if c.Target != 0 {
		b = wire.AppendVarintField(b, 2, uint64(c.Target))
	}
	if len(c.Key) > 0 {
		b = wire.AppendBytesField(b, 3, c.Key)
	}
	if len(c.RangeEnd) > 0 {
		b = wire.AppendBytesField(b, 64, c.RangeEnd)
	}
	switch u := c.TargetUnion.(type) {
	case *Compare_Version:
		b = wire.AppendVarintField(b, 4, uint64(u.Version))
	case *Compare_CreateRevision:
		b = wire.AppendVarintField(b, 5, uint64(u.CreateRevision))
	case *Compare_ModRevision:
		b = wire.AppendVarintField(b, 6, uint64(u.ModRevision))
	case *Compare_Value:
		b = wire.AppendBytesField(b, 7, u.Value)
	case *Compare_Lease:
		b = wire.AppendVarintField(b, 8, uint64(u.Lease))
	}
	return len(b)
}

func (c *Compare) UnmarshalVT(src []byte) error {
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
			c.Result = Compare_CompareResult(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			c.Target = Compare_CompareTarget(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			c.Key = wire.CopyBytes(v)
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			c.TargetUnion = &Compare_Version{Version: int64(v)}
			src = src[m:]
		case 5:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			c.TargetUnion = &Compare_CreateRevision{CreateRevision: int64(v)}
			src = src[m:]
		case 6:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			c.TargetUnion = &Compare_ModRevision{ModRevision: int64(v)}
			src = src[m:]
		case 7:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			c.TargetUnion = &Compare_Value{Value: wire.CopyBytes(v)}
			src = src[m:]
		case 8:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			c.TargetUnion = &Compare_Lease{Lease: int64(v)}
			src = src[m:]
		case 64:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			c.RangeEnd = wire.CopyBytes(v)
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

type isRequestOp_Request interface {
	isRequestOp_Request()
}

type RequestOp_RequestRange struct{ RequestRange *RangeRequest }
type RequestOp_RequestPut struct{ RequestPut *PutRequest }
type RequestOp_RequestDeleteRange struct{ RequestDeleteRange *DeleteRangeRequest }
type RequestOp_RequestTxn struct{ RequestTxn *TxnRequest }

func (*RequestOp_RequestRange) isRequestOp_Request()       {}
func (*RequestOp_RequestPut) isRequestOp_Request()         {}
func (*RequestOp_RequestDeleteRange) isRequestOp_Request() {}
func (*RequestOp_RequestTxn) isRequestOp_Request()         {}

type RequestOp struct {
	Request isRequestOp_Request
}

func (op *RequestOp) SizeVT() int {
	if op == nil {
		return 0
	}
	switch r := op.Request.(type) {
	case *RequestOp_RequestRange:
		return wire.SizeMessageField(1, r.RequestRange)
	case *RequestOp_RequestPut:
		return wire.SizeMessageField(2, r.RequestPut)
	case *RequestOp_RequestDeleteRange:
		return wire.SizeMessageField(3, r.RequestDeleteRange)
	case *RequestOp_RequestTxn:
		return wire.SizeMessageField(4, r.RequestTxn)
	}
	return 0
}

func (op *RequestOp) MarshalToVT(dst []byte) int {
	if op == nil {
		return 0
	}
	b := dst[:0]
	switch r := op.Request.(type) {
	case *RequestOp_RequestRange:
		b = wire.AppendMessageField(b, 1, r.RequestRange)
	case *RequestOp_RequestPut:
		b = wire.AppendMessageField(b, 2, r.RequestPut)
	case *RequestOp_RequestDeleteRange:
		b = wire.AppendMessageField(b, 3, r.RequestDeleteRange)
	case *RequestOp_RequestTxn:
		b = wire.AppendMessageField(b, 4, r.RequestTxn)
	}
	return len(b)
}

func (op *RequestOp) UnmarshalVT(src []byte) error {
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
			rr := &RangeRequest{}
			if err := rr.UnmarshalVT(v); err != nil {
				return err
			}
			op.Request = &RequestOp_RequestRange{RequestRange: rr}
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			pr := &PutRequest{}
			if err := pr.UnmarshalVT(v); err != nil {
				return err
			}
			op.Request = &RequestOp_RequestPut{RequestPut: pr}
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			dr := &DeleteRangeRequest{}
			if err := dr.UnmarshalVT(v); err != nil {
				return err
			}
			op.Request = &RequestOp_RequestDeleteRange{RequestDeleteRange: dr}
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			tr := &TxnRequest{}
			if err := tr.UnmarshalVT(v); err != nil {
				return err
			}
			op.Request = &RequestOp_RequestTxn{RequestTxn: tr}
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

type isResponseOp_Response interface {
	isResponseOp_Response()
}

type ResponseOp_ResponseRange struct{ ResponseRange *RangeResponse }
type ResponseOp_ResponsePut struct{ ResponsePut *PutResponse }
type ResponseOp_ResponseDeleteRange struct{ ResponseDeleteRange *DeleteRangeResponse }
type ResponseOp_ResponseTxn struct{ ResponseTxn *TxnResponse }

func (*ResponseOp_ResponseRange) isResponseOp_Response()       {}
func (*ResponseOp_ResponsePut) isResponseOp_Response()         {}
func (*ResponseOp_ResponseDeleteRange) isResponseOp_Response() {}
func (*ResponseOp_ResponseTxn) isResponseOp_Response()         {}

type ResponseOp struct {
	Response isResponseOp_Response
}

func (op *ResponseOp) GetResponseRange() *RangeResponse {
	if r, ok := op.Response.(*ResponseOp_ResponseRange); ok {
		return r.ResponseRange
	}
	return nil
}

func (op *ResponseOp) GetResponsePut() *PutResponse {
	if r, ok := op.Response.(*ResponseOp_ResponsePut); ok {
		return r.ResponsePut
	}
	return nil
}

func (op *ResponseOp) GetResponseDeleteRange() *DeleteRangeResponse {
	if r, ok := op.Response.(*ResponseOp_ResponseDeleteRange); ok {
		return r.ResponseDeleteRange
	}
	return nil
}

func (op *ResponseOp) GetResponseTxn() *TxnResponse {
	if r, ok := op.Response.(*ResponseOp_ResponseTxn); ok {
		return r.ResponseTxn
	}
	return nil
}

func (op *ResponseOp) SizeVT() int {
	if op == nil {
		return 0
	}
	switch r := op.Response.(type) {
	case *ResponseOp_ResponseRange:
		return wire.SizeMessageField(1, r.ResponseRange)
	case *ResponseOp_ResponsePut:
		return wire.SizeMessageField(2, r.ResponsePut)
	case *ResponseOp_ResponseDeleteRange:
		return wire.SizeMessageField(3, r.ResponseDeleteRange)
	case *ResponseOp_ResponseTxn:
		return wire.SizeMessageField(4, r.ResponseTxn)
	}
	return 0
}

func (op *ResponseOp) MarshalToVT(dst []byte) int {
	if op == nil {
		return 0
	}
	b := dst[:0]
	switch r := op.Response.(type) {
	case *ResponseOp_ResponseRange:
		b = wire.AppendMessageField(b, 1, r.ResponseRange)
	case *ResponseOp_ResponsePut:
		b = wire.AppendMessageField(b, 2, r.ResponsePut)
	case *ResponseOp_ResponseDeleteRange:
		b = wire.AppendMessageField(b, 3, r.ResponseDeleteRange)
	case *ResponseOp_ResponseTxn:
		b = wire.AppendMessageField(b, 4, r.ResponseTxn)
	}
	return len(b)
}

func (op *ResponseOp) UnmarshalVT(src []byte) error {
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
			rr := &RangeResponse{}
			if err := rr.UnmarshalVT(v); err != nil {
				return err
			}
			op.Response = &ResponseOp_ResponseRange{ResponseRange: rr}
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			pr := &PutResponse{}
			if err := pr.UnmarshalVT(v); err != nil {
				return err
			}
			op.Response = &ResponseOp_ResponsePut{ResponsePut: pr}
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			dr := &DeleteRangeResponse{}
			if err := dr.UnmarshalVT(v); err != nil {
				return err
			}
			op.Response = &ResponseOp_ResponseDeleteRange{ResponseDeleteRange: dr}
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			tr := &TxnResponse{}
			if err := tr.UnmarshalVT(v); err != nil {
				return err
			}
			op.Response = &ResponseOp_ResponseTxn{ResponseTxn: tr}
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

type TxnRequest struct {
	Compare []*Compare
	Success []*RequestOp
	Failure []*RequestOp
}

func (r *TxnRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	for _, c := range r.Compare {
		n += wire.SizeMessageField(1, c)
	}
	for _, op := range r.Success {
		n += wire.SizeMessageField(2, op)
	}
	for _, op := range r.Failure {
		n += wire.SizeMessageField(3, op)
	}
	return n
}

func (r *TxnRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	for _, c := range r.Compare {
		b = wire.AppendMessageField(b, 1, c)
	}
	for _, op := range r.Success {
		b = wire.AppendMessageField(b, 2, op)
	}
	for _, op := range r.Failure {
		b = wire.AppendMessageField(b, 3, op)
	}
	return len(b)
}

func (r *TxnRequest) UnmarshalVT(src []byte) error {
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
			c := &Compare{}
			if err := c.UnmarshalVT(v); err != nil {
				return err
			}
			r.Compare = append(r.Compare, c)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			op := &RequestOp{}
			if err := op.UnmarshalVT(v); err != nil {
				return err
			}
			r.Success = append(r.Success, op)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			op := &RequestOp{}
			if err := op.UnmarshalVT(v); err != nil {
				return err
			}
			r.Failure = append(r.Failure, op)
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

type TxnResponse struct {
	Header    *ResponseHeader
	Succeeded bool
	Responses []*ResponseOp
}

func (r *TxnResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if r.Succeeded {
		n += wire.SizeVarintField(2, 1)
	}
	for _, op := range r.Responses {
		n += wire.SizeMessageField(3, op)
	}
	return n
}

func (r *TxnResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if r.Succeeded {
		b = wire.AppendVarintField(b, 2, 1)
	}
	for _, op := range r.Responses {
		b = wire.AppendMessageField(b, 3, op)
	}
	return len(b)
}

func (r *TxnResponse) UnmarshalVT(src []byte) error {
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
			r.Succeeded = v != 0
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			op := &ResponseOp{}
			if err := op.UnmarshalVT(v); err != nil {
				return err
			}
			r.Responses = append(r.Responses, op)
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

// --- Compaction ---

type CompactionRequest struct {
	Revision int64
	Physical bool
}

func (r *CompactionRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Revision != 0 {
		n += wire.SizeVarintField(1, uint64(r.Revision))
	}
	if r.Physical {
		n += wire.SizeVarintField(2, 1)
	}
	return n
}

func (r *CompactionRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Revision != 0 {
		b = wire.AppendVarintField(b, 1, uint64(r.Revision))
	}
	if r.Physical {
		b = wire.AppendVarintField(b, 2, 1)
	}
	return len(b)
}

func (r *CompactionRequest) UnmarshalVT(src []byte) error {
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
			r.Revision = int64(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Physical = v != 0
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

type CompactionResponse struct {
	Header *ResponseHeader
}

func (r *CompactionResponse) SizeVT() int {
	if r == nil || r.Header == nil {
		return 0
	}
	return wire.SizeMessageField(1, r.Header)
}

func (r *CompactionResponse) MarshalToVT(dst []byte) int {
	if r == nil || r.Header == nil {
		return 0
	}
	return len(wire.AppendMessageField(dst[:0], 1, r.Header))
}

func (r *CompactionResponse) UnmarshalVT(src []byte) error {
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
			if r.Header == nil {
				r.Header = &ResponseHeader{}
			}
			if err := r.Header.UnmarshalVT(v); err != nil {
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

// --- Watch ---

type WatchCreateRequest_FilterType int32

const (
	WatchCreateRequest_NOPUT    WatchCreateRequest_FilterType = 0
	WatchCreateRequest_NODELETE WatchCreateRequest_FilterType = 1
)

type WatchCreateRequest struct {
	Key            []byte
	RangeEnd       []byte
	StartRevision  int64
	ProgressNotify bool
	Filters        []WatchCreateRequest_FilterType
	PrevKv         bool
	WatchId        int64
	Fragment       bool
}

func (r *WatchCreateRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if len(r.Key) > 0 {
		n += wire.SizeBytesField(1, len(r.Key))
	}
	if len(r.RangeEnd) > 0 {
		n += wire.SizeBytesField(2, len(r.RangeEnd))
	}
	if r.StartRevision != 0 {
		n += wire.SizeVarintField(3, uint64(r.StartRevision))
	}
	if r.ProgressNotify {
		n += wire.SizeVarintField(4, 1)
	}
	if len(r.Filters) > 0 {
		psz := 0
		for _, f := range r.Filters {
			psz += protowire.SizeVarint(uint64(f))
		}
		n += wire.SizeBytesField(5, psz)
	}
	if r.PrevKv {
		n += wire.SizeVarintField(6, 1)
	}
	if r.WatchId != 0 {
		n += wire.SizeVarintField(7, uint64(r.WatchId))
	}
	if r.Fragment {
		n += wire.SizeVarintField(8, 1)
	}
	return n
}

func (r *WatchCreateRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if len(r.Key) > 0 {
		b = wire.AppendBytesField(b, 1, r.Key)
	}
	if len(r.RangeEnd) > 0 {
		b = wire.AppendBytesField(b, 2, r.RangeEnd)
	}
	if r.StartRevision != 0 {
		b = wire.AppendVarintField(b, 3, uint64(r.StartRevision))
	}
	if r.ProgressNotify {
		b = wire.AppendVarintField(b, 4, 1)
	}
	if len(r.Filters) > 0 {
		psz := 0
		for _, f := range r.Filters {
			psz += protowire.SizeVarint(uint64(f))
		}
		b = protowire.AppendTag(b, 5, protowire.BytesType)
		b = protowire.AppendVarint(b, uint64(psz))
		for _, f := range r.Filters {
			b = protowire.AppendVarint(b, uint64(f))
		}
	}
	if r.PrevKv {
		b = wire.AppendVarintField(b, 6, 1)
	}
	if r.WatchId != 0 {
		b = wire.AppendVarintField(b, 7, uint64(r.WatchId))
	}
	if r.Fragment {
		b = wire.AppendVarintField(b, 8, 1)
	}
	return len(b)
}

func (r *WatchCreateRequest) UnmarshalVT(src []byte) error {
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
			r.Key = wire.CopyBytes(v)
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.RangeEnd = wire.CopyBytes(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.StartRevision = int64(v)
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.ProgressNotify = v != 0
			src = src[m:]
		case 5:
			if typ == protowire.BytesType {
				// Packed repeated enum
				pb, m := protowire.ConsumeBytes(src)
				if m < 0 {
					return protowire.ParseError(m)
				}
				for len(pb) > 0 {
					v, k := protowire.ConsumeVarint(pb)
					if k < 0 {
						return protowire.ParseError(k)
					}
					r.Filters = append(r.Filters, WatchCreateRequest_FilterType(v))
					pb = pb[k:]
				}
				src = src[m:]
			} else {
				v, m := protowire.ConsumeVarint(src)
				if m < 0 {
					return protowire.ParseError(m)
				}
				r.Filters = append(r.Filters, WatchCreateRequest_FilterType(v))
				src = src[m:]
			}
		case 6:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.PrevKv = v != 0
			src = src[m:]
		case 7:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.WatchId = int64(v)
			src = src[m:]
		case 8:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Fragment = v != 0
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

type WatchCancelRequest struct {
	WatchId int64
}

func (r *WatchCancelRequest) SizeVT() int {
	if r == nil || r.WatchId == 0 {
		return 0
	}
	return wire.SizeVarintField(1, uint64(r.WatchId))
}

func (r *WatchCancelRequest) MarshalToVT(dst []byte) int {
	if r == nil || r.WatchId == 0 {
		return 0
	}
	return len(wire.AppendVarintField(dst[:0], 1, uint64(r.WatchId)))
}

func (r *WatchCancelRequest) UnmarshalVT(src []byte) error {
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
			r.WatchId = int64(v)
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

type WatchProgressRequest struct{}

func (*WatchProgressRequest) SizeVT() int              { return 0 }
func (*WatchProgressRequest) MarshalToVT([]byte) int   { return 0 }
func (*WatchProgressRequest) UnmarshalVT([]byte) error { return nil }

type isWatchRequest_RequestUnion interface {
	isWatchRequest_RequestUnion()
}

type WatchRequest_CreateRequest struct{ CreateRequest *WatchCreateRequest }
type WatchRequest_CancelRequest struct{ CancelRequest *WatchCancelRequest }
type WatchRequest_ProgressRequest struct{ ProgressRequest *WatchProgressRequest }

func (*WatchRequest_CreateRequest) isWatchRequest_RequestUnion()   {}
func (*WatchRequest_CancelRequest) isWatchRequest_RequestUnion()   {}
func (*WatchRequest_ProgressRequest) isWatchRequest_RequestUnion() {}

type WatchRequest struct {
	RequestUnion isWatchRequest_RequestUnion
}

func (r *WatchRequest) SizeVT() int {
	if r == nil {
		return 0
	}
	switch u := r.RequestUnion.(type) {
	case *WatchRequest_CreateRequest:
		return wire.SizeMessageField(1, u.CreateRequest)
	case *WatchRequest_CancelRequest:
		return wire.SizeMessageField(2, u.CancelRequest)
	case *WatchRequest_ProgressRequest:
		return wire.SizeMessageField(3, u.ProgressRequest)
	}
	return 0
}

func (r *WatchRequest) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	switch u := r.RequestUnion.(type) {
	case *WatchRequest_CreateRequest:
		b = wire.AppendMessageField(b, 1, u.CreateRequest)
	case *WatchRequest_CancelRequest:
		b = wire.AppendMessageField(b, 2, u.CancelRequest)
	case *WatchRequest_ProgressRequest:
		b = wire.AppendMessageField(b, 3, u.ProgressRequest)
	}
	return len(b)
}

func (r *WatchRequest) UnmarshalVT(src []byte) error {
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
			cr := &WatchCreateRequest{}
			if err := cr.UnmarshalVT(v); err != nil {
				return err
			}
			r.RequestUnion = &WatchRequest_CreateRequest{CreateRequest: cr}
			src = src[m:]
		case 2:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			cr := &WatchCancelRequest{}
			if err := cr.UnmarshalVT(v); err != nil {
				return err
			}
			r.RequestUnion = &WatchRequest_CancelRequest{CancelRequest: cr}
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			pr := &WatchProgressRequest{}
			if err := pr.UnmarshalVT(v); err != nil {
				return err
			}
			r.RequestUnion = &WatchRequest_ProgressRequest{ProgressRequest: pr}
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

type WatchResponse struct {
	Header          *ResponseHeader
	WatchId         int64
	Created         bool
	Canceled        bool
	CompactRevision int64
	CancelReason    string
	Fragment        bool
	Events          []*mvccpb.Event
}

func (r *WatchResponse) SizeVT() int {
	if r == nil {
		return 0
	}
	n := 0
	if r.Header != nil {
		n += wire.SizeMessageField(1, r.Header)
	}
	if r.WatchId != 0 {
		n += wire.SizeVarintField(2, uint64(r.WatchId))
	}
	if r.Created {
		n += wire.SizeVarintField(3, 1)
	}
	if r.Canceled {
		n += wire.SizeVarintField(4, 1)
	}
	if r.CompactRevision != 0 {
		n += wire.SizeVarintField(5, uint64(r.CompactRevision))
	}
	if len(r.CancelReason) > 0 {
		n += wire.SizeBytesField(6, len(r.CancelReason))
	}
	if r.Fragment {
		n += wire.SizeVarintField(7, 1)
	}
	for _, ev := range r.Events {
		n += wire.SizeMessageField(11, ev)
	}
	return n
}

func (r *WatchResponse) MarshalToVT(dst []byte) int {
	if r == nil {
		return 0
	}
	b := dst[:0]
	if r.Header != nil {
		b = wire.AppendMessageField(b, 1, r.Header)
	}
	if r.WatchId != 0 {
		b = wire.AppendVarintField(b, 2, uint64(r.WatchId))
	}
	if r.Created {
		b = wire.AppendVarintField(b, 3, 1)
	}
	if r.Canceled {
		b = wire.AppendVarintField(b, 4, 1)
	}
	if r.CompactRevision != 0 {
		b = wire.AppendVarintField(b, 5, uint64(r.CompactRevision))
	}
	if len(r.CancelReason) > 0 {
		b = wire.AppendStringField(b, 6, r.CancelReason)
	}
	if r.Fragment {
		b = wire.AppendVarintField(b, 7, 1)
	}
	for _, ev := range r.Events {
		b = wire.AppendMessageField(b, 11, ev)
	}
	return len(b)
}

func (r *WatchResponse) UnmarshalVT(src []byte) error {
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
			r.WatchId = int64(v)
			src = src[m:]
		case 3:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Created = v != 0
			src = src[m:]
		case 4:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Canceled = v != 0
			src = src[m:]
		case 5:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.CompactRevision = int64(v)
			src = src[m:]
		case 6:
			v, m := protowire.ConsumeString(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.CancelReason = v
			src = src[m:]
		case 7:
			v, m := protowire.ConsumeVarint(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Fragment = v != 0
			src = src[m:]
		case 11:
			v, m := protowire.ConsumeBytes(src)
			if m < 0 {
				return protowire.ParseError(m)
			}
			ev := &mvccpb.Event{}
			if err := ev.UnmarshalVT(v); err != nil {
				return err
			}
			r.Events = append(r.Events, ev)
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

// --- gRPC KV & Watch Services ---

type KV_RangeStreamServer interface {
	Send(*RangeStreamResponse) error
	grpc.ServerStream
}

type kvRangeStreamServer struct{ grpc.ServerStream }

func (x *kvRangeStreamServer) Send(m *RangeStreamResponse) error {
	return x.ServerStream.SendMsg(m)
}

type KV_RangeStreamClient interface {
	Recv() (*RangeStreamResponse, error)
	grpc.ClientStream
}

type kvRangeStreamClient struct{ grpc.ClientStream }

func (x *kvRangeStreamClient) Recv() (*RangeStreamResponse, error) {
	m := new(RangeStreamResponse)
	if err := x.ClientStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

type KVServer interface {
	Range(context.Context, *RangeRequest) (*RangeResponse, error)
	RangeStream(*RangeRequest, KV_RangeStreamServer) error
	Put(context.Context, *PutRequest) (*PutResponse, error)
	DeleteRange(context.Context, *DeleteRangeRequest) (*DeleteRangeResponse, error)
	Txn(context.Context, *TxnRequest) (*TxnResponse, error)
	Compact(context.Context, *CompactionRequest) (*CompactionResponse, error)
}

type UnimplementedKVServer struct{}

func (UnimplementedKVServer) Range(context.Context, *RangeRequest) (*RangeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Range not implemented")
}
func (UnimplementedKVServer) RangeStream(*RangeRequest, KV_RangeStreamServer) error {
	return status.Error(codes.Unimplemented, "method RangeStream not implemented")
}
func (UnimplementedKVServer) Put(context.Context, *PutRequest) (*PutResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Put not implemented")
}
func (UnimplementedKVServer) DeleteRange(context.Context, *DeleteRangeRequest) (*DeleteRangeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method DeleteRange not implemented")
}
func (UnimplementedKVServer) Txn(context.Context, *TxnRequest) (*TxnResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Txn not implemented")
}
func (UnimplementedKVServer) Compact(context.Context, *CompactionRequest) (*CompactionResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Compact not implemented")
}
func RegisterKVServer(s grpc.ServiceRegistrar, srv KVServer) {
	s.RegisterService(&KV_ServiceDesc, srv)
}

func _KV_Range_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(RangeRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(KVServer).Range(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.KV/Range"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(KVServer).Range(ctx, req.(*RangeRequest))
	})
}

func _KV_Put_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(PutRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(KVServer).Put(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.KV/Put"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(KVServer).Put(ctx, req.(*PutRequest))
	})
}

func _KV_DeleteRange_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(DeleteRangeRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(KVServer).DeleteRange(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.KV/DeleteRange"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(KVServer).DeleteRange(ctx, req.(*DeleteRangeRequest))
	})
}

func _KV_Txn_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(TxnRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(KVServer).Txn(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.KV/Txn"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(KVServer).Txn(ctx, req.(*TxnRequest))
	})
}

func _KV_Compact_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(CompactionRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(KVServer).Compact(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/etcdserverpb.KV/Compact"}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(KVServer).Compact(ctx, req.(*CompactionRequest))
	})
}

func _KV_RangeStream_Handler(srv any, stream grpc.ServerStream) error {
	m := new(RangeRequest)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(KVServer).RangeStream(m, &kvRangeStreamServer{stream})
}

var KV_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "etcdserverpb.KV",
	HandlerType: (*KVServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "Range", Handler: _KV_Range_Handler},
		{MethodName: "Put", Handler: _KV_Put_Handler},
		{MethodName: "DeleteRange", Handler: _KV_DeleteRange_Handler},
		{MethodName: "Txn", Handler: _KV_Txn_Handler},
		{MethodName: "Compact", Handler: _KV_Compact_Handler},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "RangeStream",
			Handler:       _KV_RangeStream_Handler,
			ServerStreams: true,
		},
	},
}

type KVClient interface {
	Range(ctx context.Context, in *RangeRequest, opts ...grpc.CallOption) (*RangeResponse, error)
	RangeStream(ctx context.Context, in *RangeRequest, opts ...grpc.CallOption) (KV_RangeStreamClient, error)
	Put(ctx context.Context, in *PutRequest, opts ...grpc.CallOption) (*PutResponse, error)
	DeleteRange(ctx context.Context, in *DeleteRangeRequest, opts ...grpc.CallOption) (*DeleteRangeResponse, error)
	Txn(ctx context.Context, in *TxnRequest, opts ...grpc.CallOption) (*TxnResponse, error)
	Compact(ctx context.Context, in *CompactionRequest, opts ...grpc.CallOption) (*CompactionResponse, error)
}

type kvClient struct{ cc grpc.ClientConnInterface }

func NewKVClient(cc grpc.ClientConnInterface) KVClient { return &kvClient{cc} }

func (c *kvClient) Range(ctx context.Context, in *RangeRequest, opts ...grpc.CallOption) (*RangeResponse, error) {
	out := new(RangeResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.KV/Range", in, out, opts...)
	return out, err
}
func (c *kvClient) RangeStream(ctx context.Context, in *RangeRequest, opts ...grpc.CallOption) (KV_RangeStreamClient, error) {
	stream, err := c.cc.NewStream(ctx, &KV_ServiceDesc.Streams[0], "/etcdserverpb.KV/RangeStream", opts...)
	if err != nil {
		return nil, err
	}
	x := &kvRangeStreamClient{stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}
func (c *kvClient) Put(ctx context.Context, in *PutRequest, opts ...grpc.CallOption) (*PutResponse, error) {
	out := new(PutResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.KV/Put", in, out, opts...)
	return out, err
}
func (c *kvClient) DeleteRange(ctx context.Context, in *DeleteRangeRequest, opts ...grpc.CallOption) (*DeleteRangeResponse, error) {
	out := new(DeleteRangeResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.KV/DeleteRange", in, out, opts...)
	return out, err
}
func (c *kvClient) Txn(ctx context.Context, in *TxnRequest, opts ...grpc.CallOption) (*TxnResponse, error) {
	out := new(TxnResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.KV/Txn", in, out, opts...)
	return out, err
}
func (c *kvClient) Compact(ctx context.Context, in *CompactionRequest, opts ...grpc.CallOption) (*CompactionResponse, error) {
	out := new(CompactionResponse)
	err := c.cc.Invoke(ctx, "/etcdserverpb.KV/Compact", in, out, opts...)
	return out, err
}

// Watch service

type Watch_WatchServer interface {
	Send(*WatchResponse) error
	Recv() (*WatchRequest, error)
	grpc.ServerStream
}

type watchWatchServer struct{ grpc.ServerStream }

func (x *watchWatchServer) Send(m *WatchResponse) error { return x.ServerStream.SendMsg(m) }
func (x *watchWatchServer) Recv() (*WatchRequest, error) {
	m := new(WatchRequest)
	if err := x.ServerStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

type WatchServer interface {
	Watch(Watch_WatchServer) error
}

type UnimplementedWatchServer struct{}

func (UnimplementedWatchServer) Watch(Watch_WatchServer) error {
	return status.Error(codes.Unimplemented, "method Watch not implemented")
}

func RegisterWatchServer(s grpc.ServiceRegistrar, srv WatchServer) {
	s.RegisterService(&Watch_ServiceDesc, srv)
}

func _Watch_Watch_Handler(srv any, stream grpc.ServerStream) error {
	return srv.(WatchServer).Watch(&watchWatchServer{stream})
}

var Watch_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "etcdserverpb.Watch",
	HandlerType: (*WatchServer)(nil),
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "Watch",
			Handler:       _Watch_Watch_Handler,
			ServerStreams: true,
			ClientStreams: true,
		},
	},
}

type Watch_WatchClient interface {
	Send(*WatchRequest) error
	Recv() (*WatchResponse, error)
	grpc.ClientStream
}

type watchWatchClient struct{ grpc.ClientStream }

func (x *watchWatchClient) Send(m *WatchRequest) error { return x.ClientStream.SendMsg(m) }
func (x *watchWatchClient) Recv() (*WatchResponse, error) {
	m := new(WatchResponse)
	if err := x.ClientStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

type WatchClient interface {
	Watch(ctx context.Context, opts ...grpc.CallOption) (Watch_WatchClient, error)
}

type watchClient struct{ cc grpc.ClientConnInterface }

func NewWatchClient(cc grpc.ClientConnInterface) WatchClient { return &watchClient{cc} }

func (c *watchClient) Watch(ctx context.Context, opts ...grpc.CallOption) (Watch_WatchClient, error) {
	stream, err := c.cc.NewStream(ctx, &Watch_ServiceDesc.Streams[0], "/etcdserverpb.Watch/Watch", opts...)
	if err != nil {
		return nil, err
	}
	return &watchWatchClient{stream}, nil
}
