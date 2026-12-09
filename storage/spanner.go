package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
)

func init() {
	Register("spanner", openSpanner)
}

const spannerTable = "kv"

// SpannerBackend persists ordered KV entries directly to Cloud Spanner
// (schema: CREATE TABLE kv (k BYTES(MAX) NOT NULL, v BYTES(MAX) NOT NULL) PRIMARY KEY (k)).
type SpannerBackend struct {
	mu        sync.RWMutex
	client    *spanner.Client
	sizeMu    sync.Mutex
	keySizes  map[string]int
	liveBytes int64
	closed    bool
}

func openSpanner(cfg Config) (Backend, error) {
	if cfg.Database == "" {
		return nil, errors.New("spanner: Database is required")
	}
	ctx := context.Background()
	opts := []option.ClientOption{
		option.WithGRPCDialOption(grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(64<<20),
			grpc.MaxCallSendMsgSize(64<<20),
		)),
	}
	if cfg.Endpoint != "" {
		opts = append(opts,
			option.WithEndpoint(cfg.Endpoint),
			option.WithoutAuthentication(),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		)
	}
	ccfg := spanner.ClientConfig{
		DisableNativeMetrics: true,
	}
	client, err := spanner.NewClientWithConfig(ctx, cfg.Database, ccfg, opts...)
	if err != nil {
		return nil, fmt.Errorf("spanner open: %w", err)
	}
	sb := &SpannerBackend{
		client:   client,
		keySizes: make(map[string]int),
	}
	if err := sb.initSizes(); err != nil {
		client.Close()
		return nil, fmt.Errorf("spanner init sizes: %w", err)
	}
	return sb, nil
}

func (s *SpannerBackend) initSizes() error {
	return s.Scan(nil, nil, 0, func(k, v []byte) bool {
		sz := len(k) + len(v)
		s.keySizes[string(k)] = sz
		s.liveBytes += int64(sz)
		return true
	})
}

func (s *SpannerBackend) Name() string { return "spanner" }

func (s *SpannerBackend) Get(key []byte) ([]byte, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, false, ErrClosed
	}
	row, err := s.client.Single().ReadRow(context.Background(), spannerTable, spanner.Key{key}, []string{"v"})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return nil, false, nil
		}
		return nil, false, err
	}
	var val []byte
	if err := row.Columns(&val); err != nil {
		return nil, false, err
	}
	return val, true, nil
}

func (s *SpannerBackend) Batch(ops []WriteOp) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	if len(ops) == 0 {
		return nil
	}
	muts := make([]*spanner.Mutation, 0, len(ops))
	for _, op := range ops {
		switch op.Type {
		case OpPut:
			v := op.Value
			if v == nil {
				v = []byte{}
			}
			muts = append(muts, spanner.InsertOrUpdate(spannerTable, []string{"k", "v"}, []any{op.Key, v}))
		case OpDelete:
			muts = append(muts, spanner.Delete(spannerTable, spanner.Key{op.Key}))
		}
	}
	if _, err := s.client.Apply(context.Background(), muts); err != nil {
		return err
	}
	s.sizeMu.Lock()
	for _, op := range ops {
		ks := string(op.Key)
		switch op.Type {
		case OpPut:
			sz := len(op.Key) + len(op.Value)
			if old, ok := s.keySizes[ks]; ok {
				s.liveBytes -= int64(old)
			}
			s.keySizes[ks] = sz
			s.liveBytes += int64(sz)
		case OpDelete:
			if old, ok := s.keySizes[ks]; ok {
				s.liveBytes -= int64(old)
				delete(s.keySizes, ks)
			}
		}
	}
	s.sizeMu.Unlock()
	return nil
}

func (s *SpannerBackend) Scan(start, end []byte, limit int, fn func(key, val []byte) bool) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	var ks spanner.KeySet
	switch {
	case len(start) == 0 && len(end) == 0:
		ks = spanner.AllKeys()
	case len(start) > 0 && len(end) == 0:
		ks = spanner.KeyRange{Start: spanner.Key{start}, End: spanner.Key{}, Kind: spanner.ClosedClosed}
	case len(start) == 0 && len(end) > 0:
		ks = spanner.KeyRange{Start: spanner.Key{}, End: spanner.Key{end}, Kind: spanner.ClosedOpen}
	default:
		ks = spanner.KeyRange{Start: spanner.Key{start}, End: spanner.Key{end}, Kind: spanner.ClosedOpen}
	}

	ro := &spanner.ReadOptions{}
	if limit > 0 {
		ro.Limit = limit
	}
	iter := s.client.Single().ReadWithOptions(context.Background(), spannerTable, ks, []string{"k", "v"}, ro)
	defer iter.Stop()

	n := 0
	for {
		row, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return err
		}
		var k, v []byte
		if err := row.Columns(&k, &v); err != nil {
			return err
		}
		if len(start) > 0 && bytes.Compare(k, start) < 0 {
			continue
		}
		if len(end) > 0 && bytes.Compare(k, end) >= 0 {
			break
		}
		if !fn(k, v) {
			break
		}
		n++
		if limit > 0 && n >= limit {
			break
		}
	}
	return nil
}

type spannerSnapshot struct {
	s      *SpannerBackend
	ro     *spanner.ReadOnlyTransaction
	closed bool
}

func (s *SpannerBackend) NewSnapshot() (SnapshotHandle, error) {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, ErrClosed
	}
	ro := s.client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	// Issue a lightweight point read to eagerly pin the strong-read timestamp on the server.
	if _, err := ro.ReadRow(context.Background(), spannerTable, spanner.Key{[]byte{}}, []string{"k"}); err != nil && spanner.ErrCode(err) != codes.NotFound {
		ro.Close()
		s.mu.RUnlock()
		return nil, err
	}
	return &spannerSnapshot{s: s, ro: ro}, nil
}

func (ss *spannerSnapshot) Stream(w io.Writer) error {
	iter := ss.ro.Read(context.Background(), spannerTable, spanner.AllKeys(), []string{"k", "v"})
	defer iter.Stop()
	var hdr [8]byte
	for {
		row, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			return nil
		}
		if err != nil {
			return err
		}
		var k, v []byte
		if err := row.Columns(&k, &v); err != nil {
			return err
		}
		binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(k)))
		binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(v)))
		if _, err := w.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := w.Write(k); err != nil {
			return err
		}
		if _, err := w.Write(v); err != nil {
			return err
		}
	}
}

func (ss *spannerSnapshot) Close() error {
	if ss.closed {
		return nil
	}
	ss.closed = true
	ss.ro.Close()
	ss.s.mu.RUnlock()
	return nil
}

func (s *SpannerBackend) Snapshot(w io.Writer) error {
	sh, err := s.NewSnapshot()
	if err != nil {
		return err
	}
	defer sh.Close()
	return sh.Stream(w)
}

// Size returns live logical KV bytes stored in Spanner rows (Spanner compacts storage server-side).
func (s *SpannerBackend) Size() int64 {
	s.sizeMu.Lock()
	inUse := s.liveBytes
	s.sizeMu.Unlock()
	if inUse <= 0 {
		return 4096
	}
	return inUse
}

func (s *SpannerBackend) SizeInUse() int64 {
	return s.Size()
}
func (s *SpannerBackend) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.client.Close()
	return nil
}
