package storage

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"net"
	"sort"
	"sync"
	"sync/atomic"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func init() {
	RegisterTestEnv("spanner", startSpannerTestEnv)
}

// spannerFakeServer is a deterministic offline gRPC Spanner server speaking the real
// google.spanner.v1.Spanner wire protocol for local testing without live GCP access.
type spannerFakeServer struct {
	spannerpb.UnimplementedSpannerServer

	mu   sync.RWMutex
	rows map[string][]byte
	seq  atomic.Uint64
	srv  *grpc.Server
	lis  net.Listener
}

func startSpannerTestEnv(_ string) (Config, func(), error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return Config{}, nil, err
	}
	fs := &spannerFakeServer{
		rows: make(map[string][]byte),
		srv:  grpc.NewServer(grpc.MaxRecvMsgSize(64<<20), grpc.MaxSendMsgSize(64<<20)),
		lis:  lis,
	}
	spannerpb.RegisterSpannerServer(fs.srv, fs)
	go func() {
		_ = fs.srv.Serve(lis)
	}()

	cfg := Config{
		Type:     "spanner",
		Endpoint: lis.Addr().String(),
		Database: "projects/test/instances/test/databases/xetcd",
	}
	cleanup := func() {
		fs.srv.Stop()
		_ = lis.Close()
	}
	return cfg, cleanup, nil
}

func (f *spannerFakeServer) newSessionName(db string) string {
	return fmt.Sprintf("%s/sessions/s-%d", db, f.seq.Add(1))
}

func (f *spannerFakeServer) CreateSession(_ context.Context, req *spannerpb.CreateSessionRequest) (*spannerpb.Session, error) {
	return &spannerpb.Session{
		Name:        f.newSessionName(req.Database),
		Multiplexed: req.GetSession().GetMultiplexed(),
	}, nil
}

func (f *spannerFakeServer) BatchCreateSessions(_ context.Context, req *spannerpb.BatchCreateSessionsRequest) (*spannerpb.BatchCreateSessionsResponse, error) {
	n := int(req.SessionCount)
	if n <= 0 {
		n = 1
	}
	sessions := make([]*spannerpb.Session, n)
	for i := range n {
		sessions[i] = &spannerpb.Session{Name: f.newSessionName(req.Database)}
	}
	return &spannerpb.BatchCreateSessionsResponse{Session: sessions}, nil
}

func (f *spannerFakeServer) DeleteSession(_ context.Context, _ *spannerpb.DeleteSessionRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func (f *spannerFakeServer) BeginTransaction(_ context.Context, _ *spannerpb.BeginTransactionRequest) (*spannerpb.Transaction, error) {
	id := fmt.Sprintf("tx-%d", f.seq.Add(1))
	return &spannerpb.Transaction{Id: []byte(id)}, nil
}

func (f *spannerFakeServer) Rollback(_ context.Context, _ *spannerpb.RollbackRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func decodeSpannerBytes(v *structpb.Value) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	return base64.StdEncoding.DecodeString(v.GetStringValue())
}

func encodeSpannerBytes(b []byte) *structpb.Value {
	return structpb.NewStringValue(base64.StdEncoding.EncodeToString(b))
}

func (f *spannerFakeServer) Commit(_ context.Context, req *spannerpb.CommitRequest) (*spannerpb.CommitResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, mut := range req.Mutations {
		switch op := mut.Operation.(type) {
		case *spannerpb.Mutation_InsertOrUpdate:
			w := op.InsertOrUpdate
			kIdx, vIdx := 0, 1
			for i, col := range w.Columns {
				if col == "k" {
					kIdx = i
				} else if col == "v" {
					vIdx = i
				}
			}
			for _, row := range w.Values {
				if len(row.Values) <= max(kIdx, vIdx) {
					continue
				}
				k, err := decodeSpannerBytes(row.Values[kIdx])
				if err != nil {
					return nil, err
				}
				v, err := decodeSpannerBytes(row.Values[vIdx])
				if err != nil {
					return nil, err
				}
				f.rows[string(k)] = v
			}
		case *spannerpb.Mutation_Delete_:
			ks := op.Delete.KeySet
			if ks.All {
				clear(f.rows)
				continue
			}
			for _, keyList := range ks.Keys {
				if len(keyList.Values) == 0 {
					continue
				}
				k, err := decodeSpannerBytes(keyList.Values[0])
				if err != nil {
					return nil, err
				}
				delete(f.rows, string(k))
			}
		}
	}
	return &spannerpb.CommitResponse{
		CommitTimestamp: timestamppb.Now(),
	}, nil
}

func (f *spannerFakeServer) StreamingRead(req *spannerpb.ReadRequest, stream spannerpb.Spanner_StreamingReadServer) error {
	f.mu.RLock()
	var matched []string
	ks := req.KeySet
	switch {
	case ks == nil || ks.All:
		for k := range f.rows {
			matched = append(matched, k)
		}
		sort.Strings(matched)
	case len(ks.Keys) > 0:
		for _, kl := range ks.Keys {
			if len(kl.Values) == 0 {
				continue
			}
			k, err := decodeSpannerBytes(kl.Values[0])
			if err != nil {
				f.mu.RUnlock()
				return err
			}
			if _, ok := f.rows[string(k)]; ok {
				matched = append(matched, string(k))
			}
		}
		sort.Strings(matched)
	case len(ks.Ranges) > 0:
		for k := range f.rows {
			kb := []byte(k)
			for _, kr := range ks.Ranges {
				if inSpannerKeyRange(kb, kr) {
					matched = append(matched, k)
					break
				}
			}
		}
		sort.Strings(matched)
	}

	if req.Limit > 0 && int64(len(matched)) > req.Limit {
		matched = matched[:req.Limit]
	}

	fields := make([]*spannerpb.StructType_Field, len(req.Columns))
	for i, col := range req.Columns {
		fields[i] = &spannerpb.StructType_Field{
			Name: col,
			Type: &spannerpb.Type{Code: spannerpb.TypeCode_BYTES},
		}
	}

	values := make([]*structpb.Value, 0, len(matched)*len(req.Columns))
	for _, k := range matched {
		v := f.rows[k]
		for _, col := range req.Columns {
			if col == "k" {
				values = append(values, encodeSpannerBytes([]byte(k)))
			} else {
				values = append(values, encodeSpannerBytes(v))
			}
		}
	}
	f.mu.RUnlock()

	return stream.Send(&spannerpb.PartialResultSet{
		Metadata: &spannerpb.ResultSetMetadata{
			RowType: &spannerpb.StructType{Fields: fields},
		},
		Values: values,
	})
}

func inSpannerKeyRange(k []byte, kr *spannerpb.KeyRange) bool {
	switch s := kr.StartKeyType.(type) {
	case *spannerpb.KeyRange_StartClosed:
		if len(s.StartClosed.GetValues()) > 0 {
			sb, err := decodeSpannerBytes(s.StartClosed.Values[0])
			if err == nil && len(sb) > 0 && bytes.Compare(k, sb) < 0 {
				return false
			}
		}
	case *spannerpb.KeyRange_StartOpen:
		if len(s.StartOpen.GetValues()) > 0 {
			sb, err := decodeSpannerBytes(s.StartOpen.Values[0])
			if err == nil && bytes.Compare(k, sb) <= 0 {
				return false
			}
		}
	}
	switch e := kr.EndKeyType.(type) {
	case *spannerpb.KeyRange_EndClosed:
		if len(e.EndClosed.GetValues()) > 0 {
			eb, err := decodeSpannerBytes(e.EndClosed.Values[0])
			if err == nil && len(eb) > 0 && bytes.Compare(k, eb) > 0 {
				return false
			}
		}
	case *spannerpb.KeyRange_EndOpen:
		if len(e.EndOpen.GetValues()) > 0 {
			eb, err := decodeSpannerBytes(e.EndOpen.Values[0])
			if err == nil && len(eb) > 0 && bytes.Compare(k, eb) >= 0 {
				return false
			}
		}
	}
	return true
}
