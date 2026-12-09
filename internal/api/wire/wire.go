// Package wire provides a zero-reflection protobuf wire codec and gRPC CodecV2
// with pooled buffer allocation for x-etcd's in-tree etcd v3 API.
package wire

import (
	"fmt"
	"io"
	"sync"

	"github.com/golang/snappy"
	"google.golang.org/grpc/encoding"
	_ "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// WireMessage is implemented by all in-tree etcd v3 protobuf types for
// zero-reflection, pre-sized single-pass wire encoding and decoding.
type WireMessage interface {
	SizeVT() int
	MarshalToVT(dst []byte) int
	UnmarshalVT(src []byte) error
}

// ChunkedWireMessage is optionally implemented by large repeated-field responses
// (e.g. RangeResponse) to marshal directly into pooled <=1 MiB mem.Buffer chunks,
// avoiding monolithic >1 MiB allocations and SimpleBufferPool misses/retention.
type ChunkedWireMessage interface {
	MarshalChunked(pool mem.BufferPool) mem.BufferSlice
}

// Marshal encodes m into a newly allocated byte slice sized exactly to m.SizeVT().
func Marshal(m WireMessage) ([]byte, error) {
	n := m.SizeVT()
	if n == 0 {
		return nil, nil
	}
	buf := make([]byte, n)
	m.MarshalToVT(buf)
	return buf, nil
}

// Unmarshal decodes src into m using m's zero-reflection decoder.
func Unmarshal(src []byte, m WireMessage) error {
	return m.UnmarshalVT(src)
}

// AppendVarintField encodes a protobuf varint field (tag + value) into dst.
func AppendVarintField(dst []byte, num protowire.Number, v uint64) []byte {
	dst = protowire.AppendTag(dst, num, protowire.VarintType)
	return protowire.AppendVarint(dst, v)
}

// AppendBytesField encodes a length-delimited bytes field into dst.
func AppendBytesField(dst []byte, num protowire.Number, v []byte) []byte {
	dst = protowire.AppendTag(dst, num, protowire.BytesType)
	return protowire.AppendBytes(dst, v)
}

// AppendStringField encodes a length-delimited string field into dst.
func AppendStringField(dst []byte, num protowire.Number, v string) []byte {
	dst = protowire.AppendTag(dst, num, protowire.BytesType)
	return protowire.AppendString(dst, v)
}

// AppendMessageField encodes a nested WireMessage field into dst.
func AppendMessageField(dst []byte, num protowire.Number, m WireMessage) []byte {
	sz := m.SizeVT()
	dst = protowire.AppendTag(dst, num, protowire.BytesType)
	dst = protowire.AppendVarint(dst, uint64(sz))
	off := len(dst)
	dst = dst[:off+sz]
	m.MarshalToVT(dst[off:])
	return dst
}

// SizeVarintField returns the wire byte size of a non-zero varint field.
func SizeVarintField(num protowire.Number, v uint64) int {
	return protowire.SizeTag(num) + protowire.SizeVarint(v)
}

// SizeBytesField returns the wire byte size of a bytes/string field.
func SizeBytesField(num protowire.Number, n int) int {
	return protowire.SizeTag(num) + protowire.SizeBytes(n)
}

// SizeMessageField returns the wire byte size of an embedded message field.
func SizeMessageField(num protowire.Number, m WireMessage) int {
	sz := m.SizeVT()
	return protowire.SizeTag(num) + protowire.SizeBytes(sz)
}

// CopyBytes returns an owned copy of b (or nil if empty).
func CopyBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

// SkipField skips an unknown protobuf field in src and returns the remaining slice.
func SkipField(src []byte, num protowire.Number, typ protowire.Type) ([]byte, error) {
	n := protowire.ConsumeFieldValue(num, typ, src)
	if n < 0 {
		return nil, protowire.ParseError(n)
	}
	return src[n:], nil
}

// fastProtoCodec implements grpc/encoding.CodecV2 with zero-reflection dispatch
// for WireMessage and standard proto fallback for external protobufs (e.g. Spanner/Raft).
// Codec returns the zero-reflection protobuf gRPC CodecV2.
func Codec() encoding.CodecV2 { return fastProtoCodec{} }

// fastProtoCodec implements grpc/encoding.CodecV2 with zero-reflection dispatch
// for WireMessage and standard proto fallback for external protobufs (e.g. Spanner/Raft).
type fastProtoCodec struct{}

func (fastProtoCodec) Name() string { return "proto" }

func (fastProtoCodec) Marshal(v any) (mem.BufferSlice, error) {
	pool := mem.DefaultBufferPool()
	if cm, ok := v.(ChunkedWireMessage); ok {
		if out := cm.MarshalChunked(pool); out != nil {
			return out, nil
		}
	}
	if wm, ok := v.(WireMessage); ok {
		n := wm.SizeVT()
		if n == 0 {
			return nil, nil
		}
		// Avoid grpc's SimpleBufferPool for >1 MiB payloads: it drops on 1-byte size growth
		// and retains giant buffers in sync.Pool, inflating RSS under large LIST bursts.
		if n > 1<<20 {
			b := make([]byte, n)
			wm.MarshalToVT(b)
			return mem.BufferSlice{mem.SliceBuffer(b)}, nil
		}
		buf := pool.Get(n)
		b := (*buf)[:n]
		wm.MarshalToVT(b)
		return mem.BufferSlice{mem.NewBuffer(buf, pool)}, nil
	}
	if pm, ok := v.(proto.Message); ok {
		b, err := proto.Marshal(pm)
		if err != nil {
			return nil, err
		}
		if len(b) == 0 {
			return nil, nil
		}
		return mem.BufferSlice{mem.SliceBuffer(b)}, nil
	}
	return nil, fmt.Errorf("wire: cannot marshal %T", v)
}

func (fastProtoCodec) Unmarshal(data mem.BufferSlice, v any) error {
	raw := data.Materialize()
	if wm, ok := v.(WireMessage); ok {
		return wm.UnmarshalVT(raw)
	}
	if pm, ok := v.(proto.Message); ok {
		return proto.Unmarshal(raw, pm)
	}
	return fmt.Errorf("wire: cannot unmarshal into %T", v)
}

// snappyCompressor implements grpc/encoding.Compressor using framed snappy
// for high-throughput large-resource LIST/Watch payloads (#134375).
type snappyCompressor struct {
	wPool sync.Pool
}

type pooledSnappyWriter struct {
	*snappy.Writer
	pool *sync.Pool
}

func (w *pooledSnappyWriter) Close() error {
	err := w.Writer.Close()
	w.Writer.Reset(nil)
	w.pool.Put(w)
	return err
}

func (sc *snappyCompressor) Name() string { return "snappy" }

func (sc *snappyCompressor) Compress(w io.Writer) (io.WriteCloser, error) {
	if v := sc.wPool.Get(); v != nil {
		pw := v.(*pooledSnappyWriter)
		pw.Writer.Reset(w)
		return pw, nil
	}
	return &pooledSnappyWriter{Writer: snappy.NewBufferedWriter(w), pool: &sc.wPool}, nil
}

func (sc *snappyCompressor) Decompress(r io.Reader) (io.Reader, error) {
	return snappy.NewReader(r), nil
}

func init() {
	encoding.RegisterCodecV2(fastProtoCodec{})
	encoding.RegisterCompressor(&snappyCompressor{})
}
