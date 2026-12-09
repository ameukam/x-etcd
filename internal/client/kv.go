package client

import (
	"context"
	"errors"
	"io"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
)

// SortTarget and SortOrder match etcd v3 RangeRequest sort options.
type SortTarget int
type SortOrder int

const (
	SortByKey SortTarget = iota
	SortByVersion
	SortByCreateRevision
	SortByModRevision
	SortByValue
)

const (
	SortNone SortOrder = iota
	SortAscend
	SortDescend
)

// GetPrefixRangeEnd returns the exclusive range end for a prefix scan.
func GetPrefixRangeEnd(prefix string) string {
	end := []byte(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return string(end[:i+1])
		}
	}
	return "\x00"
}

// OpOption configures KV, Watch, or Compact operations.
type OpOption func(*Op)

// Op represents an etcd v3 KV/Watch/Compact operation.
type Op struct { //nolint:recvcheck // OpOption applies via pointer during construction while Op values are immutable
	t              opType
	key            []byte
	end            []byte
	val            []byte
	limit          int64
	rev            int64
	sortTarget     SortTarget
	sortOrder      SortOrder
	serializable   bool
	keysOnly       bool
	countOnly      bool
	minModRev      int64
	maxModRev      int64
	minCreateRev   int64
	maxCreateRev   int64
	leaseID        LeaseID
	prevKV         bool
	ignoreValue    bool
	ignoreLease    bool
	physical       bool
	createdNotify  bool
	progressNotify bool
	filterPut      bool
	filterDelete   bool
	cmps           []Cmp
	thenOps        []Op
	elseOps        []Op
}

type opType int

const (
	tRange opType = iota + 1
	tPut
	tDeleteRange
	tTxn
)

func (op *Op) applyOpts(opts []OpOption) {
	for _, fn := range opts {
		fn(op)
	}
}

func WithRange(endKey string) OpOption {
	return func(op *Op) { op.end = []byte(endKey) }
}

func WithFromKey() OpOption {
	return func(op *Op) {
		if len(op.key) == 0 {
			op.key = []byte{0}
		}
		op.end = []byte{0}
	}
}

func WithPrefix() OpOption {
	return func(op *Op) {
		if len(op.key) == 0 {
			op.key = []byte{0}
			op.end = []byte{0}
			return
		}
		op.end = []byte(GetPrefixRangeEnd(string(op.key)))
	}
}

func WithLimit(n int64) OpOption          { return func(op *Op) { op.limit = n } }
func WithRev(rev int64) OpOption          { return func(op *Op) { op.rev = rev } }
func WithSerializable() OpOption          { return func(op *Op) { op.serializable = true } }
func WithKeysOnly() OpOption              { return func(op *Op) { op.keysOnly = true } }
func WithCountOnly() OpOption             { return func(op *Op) { op.countOnly = true } }
func WithPrevKV() OpOption                { return func(op *Op) { op.prevKV = true } }
func WithIgnoreValue() OpOption           { return func(op *Op) { op.ignoreValue = true } }
func WithIgnoreLease() OpOption           { return func(op *Op) { op.ignoreLease = true } }
func WithLease(id LeaseID) OpOption       { return func(op *Op) { op.leaseID = id } }
func WithMinModRev(rev int64) OpOption    { return func(op *Op) { op.minModRev = rev } }
func WithMaxModRev(rev int64) OpOption    { return func(op *Op) { op.maxModRev = rev } }
func WithMinCreateRev(rev int64) OpOption { return func(op *Op) { op.minCreateRev = rev } }
func WithMaxCreateRev(rev int64) OpOption { return func(op *Op) { op.maxCreateRev = rev } }
func WithPhysical() OpOption              { return func(op *Op) { op.physical = true } }
func WithCreatedNotify() OpOption         { return func(op *Op) { op.createdNotify = true } }
func WithProgressNotify() OpOption        { return func(op *Op) { op.progressNotify = true } }
func WithFilterPut() OpOption             { return func(op *Op) { op.filterPut = true } }
func WithFilterDelete() OpOption          { return func(op *Op) { op.filterDelete = true } }

func WithSort(target SortTarget, order SortOrder) OpOption {
	return func(op *Op) {
		op.sortTarget = target
		op.sortOrder = order
	}
}

// CompactOption is an alias for OpOption matching etcd clientv3.
type CompactOption = OpOption

func WithCompactPhysical() CompactOption { return WithPhysical() }

func OpGet(key string, opts ...OpOption) Op {
	op := Op{t: tRange, key: []byte(key)}
	op.applyOpts(opts)
	return op
}

func OpPut(key, val string, opts ...OpOption) Op {
	op := Op{t: tPut, key: []byte(key), val: []byte(val)}
	op.applyOpts(opts)
	return op
}

func OpDelete(key string, opts ...OpOption) Op {
	op := Op{t: tDeleteRange, key: []byte(key)}
	op.applyOpts(opts)
	return op
}

func OpTxn(cmps []Cmp, thenOps []Op, elseOps []Op) Op {
	return Op{t: tTxn, cmps: cmps, thenOps: thenOps, elseOps: elseOps}
}

func (op Op) toRangeRequest() *pb.RangeRequest {
	return &pb.RangeRequest{
		Key:               op.key,
		RangeEnd:          op.end,
		Limit:             op.limit,
		Revision:          op.rev,
		SortOrder:         pb.RangeRequest_SortOrder(op.sortOrder),
		SortTarget:        pb.RangeRequest_SortTarget(op.sortTarget),
		Serializable:      op.serializable,
		KeysOnly:          op.keysOnly,
		CountOnly:         op.countOnly,
		MinModRevision:    op.minModRev,
		MaxModRevision:    op.maxModRev,
		MinCreateRevision: op.minCreateRev,
		MaxCreateRevision: op.maxCreateRev,
	}
}

func (op Op) toPutRequest() *pb.PutRequest {
	return &pb.PutRequest{
		Key:         op.key,
		Value:       op.val,
		Lease:       op.leaseID,
		PrevKv:      op.prevKV,
		IgnoreValue: op.ignoreValue,
		IgnoreLease: op.ignoreLease,
	}
}

func (op Op) toDeleteRequest() *pb.DeleteRangeRequest {
	return &pb.DeleteRangeRequest{
		Key:      op.key,
		RangeEnd: op.end,
		PrevKv:   op.prevKV,
	}
}

func (op Op) toRequestOp() *pb.RequestOp {
	switch op.t {
	case tRange:
		return &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: op.toRangeRequest()}}
	case tPut:
		return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: op.toPutRequest()}}
	case tDeleteRange:
		return &pb.RequestOp{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: op.toDeleteRequest()}}
	case tTxn:
		tr := &pb.TxnRequest{
			Compare: make([]*pb.Compare, len(op.cmps)),
			Success: make([]*pb.RequestOp, len(op.thenOps)),
			Failure: make([]*pb.RequestOp, len(op.elseOps)),
		}
		for i := range op.cmps {
			c := pb.Compare(op.cmps[i])
			tr.Compare[i] = &c
		}
		for i := range op.thenOps {
			tr.Success[i] = op.thenOps[i].toRequestOp()
		}
		for i := range op.elseOps {
			tr.Failure[i] = op.elseOps[i].toRequestOp()
		}
		return &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: tr}}
	}
	return nil
}

// --- Compare & Txn builder ---

type Cmp pb.Compare

func Value(key string) Cmp {
	return Cmp{Key: []byte(key), Target: pb.Compare_VALUE}
}
func Version(key string) Cmp {
	return Cmp{Key: []byte(key), Target: pb.Compare_VERSION}
}
func CreateRevision(key string) Cmp {
	return Cmp{Key: []byte(key), Target: pb.Compare_CREATE}
}
func ModRevision(key string) Cmp {
	return Cmp{Key: []byte(key), Target: pb.Compare_MOD}
}
func LeaseValue(key string) Cmp {
	return Cmp{Key: []byte(key), Target: pb.Compare_LEASE}
}

func Compare(cmp Cmp, result string, v any) Cmp {
	switch result {
	case "=":
		cmp.Result = pb.Compare_EQUAL
	case "!=":
		cmp.Result = pb.Compare_NOT_EQUAL
	case ">":
		cmp.Result = pb.Compare_GREATER
	case "<":
		cmp.Result = pb.Compare_LESS
	}
	switch cmp.Target {
	case pb.Compare_VALUE:
		switch val := v.(type) {
		case string:
			cmp.TargetUnion = &pb.Compare_Value{Value: []byte(val)}
		case []byte:
			cmp.TargetUnion = &pb.Compare_Value{Value: val}
		}
	case pb.Compare_VERSION:
		cmp.TargetUnion = &pb.Compare_Version{Version: toInt64(v)}
	case pb.Compare_CREATE:
		cmp.TargetUnion = &pb.Compare_CreateRevision{CreateRevision: toInt64(v)}
	case pb.Compare_MOD:
		cmp.TargetUnion = &pb.Compare_ModRevision{ModRevision: toInt64(v)}
	case pb.Compare_LEASE:
		cmp.TargetUnion = &pb.Compare_Lease{Lease: toInt64(v)}
	}
	return cmp
}

func (cmp Cmp) WithPrefix() Cmp {
	cmp.RangeEnd = []byte(GetPrefixRangeEnd(string(cmp.Key)))
	return cmp
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int64:
		return x
	default:
		return 0
	}
}

// Txn builds and commits an atomic etcd v3 transaction.
type Txn struct {
	c       *Client
	ctx     context.Context //nolint:containedctx // etcd clientv3.Txn builder API binds ctx at Txn(ctx)
	cmps    []*pb.Compare
	thenOps []*pb.RequestOp
	elseOps []*pb.RequestOp
}

func (c *Client) Txn(ctx context.Context) *Txn {
	return &Txn{c: c, ctx: ctx}
}

func (t *Txn) If(cs ...Cmp) *Txn {
	for i := range cs {
		cp := pb.Compare(cs[i])
		t.cmps = append(t.cmps, &cp)
	}
	return t
}

func (t *Txn) Then(ops ...Op) *Txn {
	for i := range ops {
		t.thenOps = append(t.thenOps, ops[i].toRequestOp())
	}
	return t
}

func (t *Txn) Else(ops ...Op) *Txn {
	for i := range ops {
		t.elseOps = append(t.elseOps, ops[i].toRequestOp())
	}
	return t
}

func (t *Txn) Commit() (*TxnResponse, error) {
	req := &pb.TxnRequest{
		Compare: t.cmps,
		Success: t.thenOps,
		Failure: t.elseOps,
	}
	return doRPC(t.c, t.ctx, func(ctx context.Context, ep *epConn) (*TxnResponse, error) {
		return ep.kv.Txn(ctx, req, t.c.callOpts...)
	})
}

// --- KV RPCs ---

func (c *Client) Put(ctx context.Context, key, val string, opts ...OpOption) (*PutResponse, error) {
	req := OpPut(key, val, opts...).toPutRequest()
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*PutResponse, error) {
		return ep.kv.Put(ctx, req, c.callOpts...)
	})
}

func (c *Client) Get(ctx context.Context, key string, opts ...OpOption) (*GetResponse, error) {
	req := OpGet(key, opts...).toRangeRequest()
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*GetResponse, error) {
		return ep.kv.Range(ctx, req, c.callOpts...)
	})
}

// GetStream executes KV.RangeStream and merges all streamed chunks into a single GetResponse.
func (c *Client) GetStream(ctx context.Context, key string, opts ...OpOption) (*GetResponse, error) {
	req := OpGet(key, opts...).toRangeRequest()
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*GetResponse, error) {
		stream, err := ep.kv.RangeStream(ctx, req, c.callOpts...)
		if err != nil {
			return nil, err
		}
		merged := &GetResponse{}
		for {
			chunk, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return merged, nil
			}
			if err != nil {
				return nil, err
			}
			rr := chunk.RangeResponse
			if rr == nil {
				continue
			}
			if rr.Header != nil {
				merged.Header = rr.Header
			}
			if len(rr.Kvs) > 0 {
				merged.Kvs = append(merged.Kvs, rr.Kvs...)
			}
			if rr.More {
				merged.More = true
			}
			if rr.Count != 0 {
				merged.Count = rr.Count
			}
		}
	})
}

// RangeStream opens a raw KEP-5966 KV.RangeStream client stream for chunk-by-chunk consumption.
func (c *Client) RangeStream(ctx context.Context, key string, opts ...OpOption) (pb.KV_RangeStreamClient, error) {
	req := OpGet(key, opts...).toRangeRequest()
	ep := c.pickEndpoint()
	return ep.kv.RangeStream(c.withAuth(ctx), req, c.callOpts...)
}

func (c *Client) Delete(ctx context.Context, key string, opts ...OpOption) (*DeleteResponse, error) {
	req := OpDelete(key, opts...).toDeleteRequest()
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*DeleteResponse, error) {
		return ep.kv.DeleteRange(ctx, req, c.callOpts...)
	})
}

func (c *Client) Compact(ctx context.Context, rev int64, opts ...CompactOption) (*CompactResponse, error) {
	var op Op
	op.applyOpts(opts)
	req := &pb.CompactionRequest{Revision: rev, Physical: op.physical}
	return doRPC(c, ctx, func(ctx context.Context, ep *epConn) (*CompactResponse, error) {
		return ep.kv.Compact(ctx, req, c.callOpts...)
	})
}
