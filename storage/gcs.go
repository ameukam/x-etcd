package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	gcs "cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

func init() {
	Register("gcs", openGCS)
}

const (
	gcsRecoverWorkers     = 64
	gcsRecoverWave        = 128
	gcsPruneWorkers       = 32
	gcsAutoCheckpointSegs = 1000
)

// GCSBackend persists atomic write-ahead segments to Google Cloud Storage using
// optimistic generation preconditions (DoesNotExist) and serves ordered reads from
// an in-memory mirror reconstructed on Open.
type GCSBackend struct {
	mu                 sync.RWMutex
	client             *gcs.Client
	bucket             *gcs.BucketHandle
	prefix             string
	seq                uint64
	data               map[string][]byte
	bytes              int64
	walBytes           int64
	segsSinceCkpt      int
	autoCheckpointSegs int
	compacting         atomic.Bool
	closed             bool
}

func openGCS(cfg Config) (Backend, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("gcs: Bucket is required")
	}
	ctx := context.Background()
	var opts []option.ClientOption
	if cfg.Endpoint != "" {
		ep := strings.TrimRight(cfg.Endpoint, "/") + "/storage/v1/"
		opts = append(opts,
			option.WithEndpoint(ep),
			option.WithoutAuthentication(),
			option.WithHTTPClient(http.DefaultClient),
		)
	}
	client, err := gcs.NewClient(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("gcs client: %w", err)
	}

	prefix := cfg.Prefix
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	autoCkpt := cfg.GCSAutoCheckpointSegs
	if autoCkpt == 0 {
		autoCkpt = gcsAutoCheckpointSegs
	}
	b := &GCSBackend{
		autoCheckpointSegs: autoCkpt,
		client:             client,
		bucket:             client.Bucket(cfg.Bucket),
		prefix:             prefix,
		data:               make(map[string][]byte),
	}
	if err := b.recover(ctx); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("gcs recover: %w", err)
	}
	return b, nil
}

func (g *GCSBackend) Name() string { return "gcs" }

func (g *GCSBackend) walPrefix() string {
	return g.prefix + "wal/"
}

func (g *GCSBackend) walObject(seq uint64) string {
	return fmt.Sprintf("%s%020d.seg", g.walPrefix(), seq)
}

func (g *GCSBackend) ckptObject(seq uint64) string {
	return fmt.Sprintf("%s%020d.ckpt", g.walPrefix(), seq)
}

func parseSeq(prefix, name, suffix string) (uint64, bool) {
	if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
		return 0, false
	}
	base := strings.TrimSuffix(strings.TrimPrefix(name, prefix), suffix)
	seq, err := strconv.ParseUint(base, 10, 64)
	return seq, err == nil
}

func encodeBatch(ops []WriteOp) []byte {
	var buf bytes.Buffer
	var hdr [9]byte
	for _, op := range ops {
		hdr[0] = byte(op.Type)
		binary.LittleEndian.PutUint32(hdr[1:5], uint32(len(op.Key)))
		binary.LittleEndian.PutUint32(hdr[5:9], uint32(len(op.Value)))
		buf.Write(hdr[:])
		buf.Write(op.Key)
		buf.Write(op.Value)
	}
	return buf.Bytes()
}

func decodeBatch(raw []byte) ([]WriteOp, error) {
	var ops []WriteOp
	off := 0
	for off < len(raw) {
		if off+9 > len(raw) {
			return nil, errors.New("gcs: truncated wal header")
		}
		typ := OpType(raw[off])
		klen := int(binary.LittleEndian.Uint32(raw[off+1 : off+5]))
		vlen := int(binary.LittleEndian.Uint32(raw[off+5 : off+9]))
		off += 9
		if off+klen+vlen > len(raw) {
			return nil, errors.New("gcs: truncated wal payload")
		}
		k := make([]byte, klen)
		copy(k, raw[off:off+klen])
		off += klen
		var v []byte
		if vlen > 0 {
			v = make([]byte, vlen)
			copy(v, raw[off:off+vlen])
			off += vlen
		}
		ops = append(ops, WriteOp{Type: typ, Key: k, Value: v})
	}
	return ops, nil
}

func (g *GCSBackend) applyMemLocked(ops []WriteOp) {
	for _, op := range ops {
		k := string(op.Key)
		switch op.Type {
		case OpPut:
			if old, ok := g.data[k]; ok {
				g.bytes -= int64(len(old))
			} else {
				g.bytes += int64(len(k))
			}
			cp := make([]byte, len(op.Value))
			copy(cp, op.Value)
			g.data[k] = cp
			g.bytes += int64(len(cp))
		case OpDelete:
			if old, ok := g.data[k]; ok {
				g.bytes -= int64(len(k) + len(old))
				delete(g.data, k)
			}
		}
	}
}

func (g *GCSBackend) recover(ctx context.Context) error {
	prefix := g.walPrefix()
	it := g.bucket.Objects(ctx, &gcs.Query{Prefix: prefix})
	type walObj struct {
		seq  uint64
		name string
	}
	var ckpts, segs []walObj
	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return err
		}
		if seq, ok := parseSeq(prefix, attrs.Name, ".ckpt"); ok {
			ckpts = append(ckpts, walObj{seq: seq, name: attrs.Name})
		} else if seq, ok := parseSeq(prefix, attrs.Name, ".seg"); ok {
			segs = append(segs, walObj{seq: seq, name: attrs.Name})
		}
	}
	applyObj := func(o walObj) error {
		rc, err := g.bucket.Object(o.name).NewReader(ctx)
		if err != nil {
			return err
		}
		raw, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			return err
		}
		ops, err := decodeBatch(raw)
		if err != nil {
			return err
		}
		g.applyMemLocked(ops)
		g.walBytes += int64(len(raw))
		if o.seq > g.seq {
			g.seq = o.seq
		}
		return nil
	}
	var minSeq uint64
	if len(ckpts) > 0 {
		sort.Slice(ckpts, func(i, j int) bool { return ckpts[i].seq < ckpts[j].seq })
		latest := ckpts[len(ckpts)-1]
		if err := applyObj(latest); err != nil {
			return err
		}
		minSeq = latest.seq
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].seq < segs[j].seq })
	pending := segs[:0]
	for _, s := range segs {
		if s.seq > minSeq {
			pending = append(pending, s)
		}
	}
	type fetchedSeg struct {
		obj walObj
		raw []byte
		err error
	}
	for base := 0; base < len(pending); base += gcsRecoverWave {
		end := min(base+gcsRecoverWave, len(pending))
		wave := pending[base:end]
		results := make([]fetchedSeg, len(wave))
		workers := min(gcsRecoverWorkers, len(wave))
		jobs := make(chan int, len(wave))
		for i := range wave {
			jobs <- i
		}
		close(jobs)
		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for idx := range jobs {
					o := wave[idx]
					rc, err := g.bucket.Object(o.name).NewReader(ctx)
					if err != nil {
						results[idx] = fetchedSeg{obj: o, err: err}
						continue
					}
					raw, err := io.ReadAll(rc)
					_ = rc.Close()
					results[idx] = fetchedSeg{obj: o, raw: raw, err: err}
				}
			}()
		}
		wg.Wait()
		for _, res := range results {
			if res.err != nil {
				return res.err
			}
			ops, err := decodeBatch(res.raw)
			if err != nil {
				return err
			}
			g.applyMemLocked(ops)
			g.walBytes += int64(len(res.raw))
			if res.obj.seq > g.seq {
				g.seq = res.obj.seq
			}
		}
	}
	g.segsSinceCkpt = len(pending)
	return nil
}

func (g *GCSBackend) Get(key []byte) ([]byte, bool, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.closed {
		return nil, false, ErrClosed
	}
	v, ok := g.data[string(key)]
	if !ok {
		return nil, false, nil
	}
	out := make([]byte, len(v))
	copy(out, v)
	return out, true, nil
}

func (g *GCSBackend) Batch(ops []WriteOp) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return ErrClosed
	}
	if len(ops) == 0 {
		return nil
	}
	nextSeq := g.seq + 1
	payload := encodeBatch(ops)
	obj := g.bucket.Object(g.walObject(nextSeq)).If(gcs.Conditions{DoesNotExist: true})
	w := obj.NewWriter(context.Background())
	if _, err := w.Write(payload); err != nil {
		_ = w.Close()
		return fmt.Errorf("gcs write: %w", err)
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("gcs commit: %w", err)
	}
	g.seq = nextSeq
	g.walBytes += int64(len(payload))
	g.segsSinceCkpt++
	triggerCompact := g.autoCheckpointSegs > 0 && g.segsSinceCkpt >= g.autoCheckpointSegs && g.compacting.CompareAndSwap(false, true)
	g.applyMemLocked(ops)
	if triggerCompact {
		go func() {
			defer g.compacting.Store(false)
			_ = g.CompactDisk()
		}()
	}
	return nil
}

func (g *GCSBackend) Scan(start, end []byte, limit int, fn func(key, val []byte) bool) error {
	g.mu.RLock()
	if g.closed {
		g.mu.RUnlock()
		return ErrClosed
	}
	keys := make([]string, 0, len(g.data))
	for k := range g.data {
		kb := []byte(k)
		if len(start) > 0 && bytes.Compare(kb, start) < 0 {
			continue
		}
		if len(end) > 0 && bytes.Compare(kb, end) >= 0 {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	n := len(keys)
	if limit > 0 && limit < n {
		n = limit
	}
	type kv struct{ k, v []byte }
	items := make([]kv, n)
	for i := range n {
		k := keys[i]
		v := g.data[k]
		vc := make([]byte, len(v))
		copy(vc, v)
		items[i] = kv{k: []byte(k), v: vc}
	}
	g.mu.RUnlock()

	for _, it := range items {
		if !fn(it.k, it.v) {
			break
		}
	}
	return nil
}

type gcsSnapItem struct {
	k string
	v []byte
}

type gcsSnapshot struct {
	items []gcsSnapItem
}

func (g *GCSBackend) NewSnapshot() (SnapshotHandle, error) {
	g.mu.RLock()
	if g.closed {
		g.mu.RUnlock()
		return nil, ErrClosed
	}
	items := make([]gcsSnapItem, 0, len(g.data))
	for k, v := range g.data {
		items = append(items, gcsSnapItem{k: k, v: v})
	}
	g.mu.RUnlock()
	sort.Slice(items, func(i, j int) bool { return items[i].k < items[j].k })
	return &gcsSnapshot{items: items}, nil
}

func (gs *gcsSnapshot) Stream(w io.Writer) error {
	var hdr [8]byte
	for _, it := range gs.items {
		binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(it.k)))
		binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(it.v)))
		if _, err := w.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := io.WriteString(w, it.k); err != nil {
			return err
		}
		if _, err := w.Write(it.v); err != nil {
			return err
		}
	}
	return nil
}

func (gs *gcsSnapshot) Close() error {
	gs.items = nil
	return nil
}

func (g *GCSBackend) Snapshot(w io.Writer) error {
	sh, err := g.NewSnapshot()
	if err != nil {
		return err
	}
	defer sh.Close()
	return sh.Stream(w)
}

// Size returns total GCS object footprint (live + uncompacted WAL segments).
func (g *GCSBackend) Size() int64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	total := max(g.bytes, g.walBytes)
	if total <= 0 {
		return 4096
	}
	return total
}

// SizeInUse returns live logical key-value bytes currently stored in GCS.
func (g *GCSBackend) SizeInUse() int64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.bytes <= 0 {
		return 4096
	}
	return g.bytes
}

func (g *GCSBackend) CompactDisk() error {
	g.mu.RLock()
	if g.closed {
		g.mu.RUnlock()
		return ErrClosed
	}
	compactSeq := g.seq
	if compactSeq == 0 {
		g.mu.RUnlock()
		return nil
	}
	walBytesAtSnap := g.walBytes
	ops := make([]WriteOp, 0, len(g.data))
	for k, v := range g.data {
		ops = append(ops, WriteOp{Type: OpPut, Key: []byte(k), Value: v})
	}
	prefix := g.walPrefix()
	ckptName := g.ckptObject(compactSeq)
	g.mu.RUnlock()

	payload := encodeBatch(ops)
	ctx := context.Background()
	w := g.bucket.Object(ckptName).If(gcs.Conditions{DoesNotExist: true}).NewWriter(ctx)
	if _, err := w.Write(payload); err != nil {
		_ = w.Close()
		return fmt.Errorf("gcs compact write: %w", err)
	}
	if err := w.Close(); err != nil {
		var gerr *googleapi.Error
		if !errors.As(err, &gerr) || gerr.Code != http.StatusPreconditionFailed {
			return fmt.Errorf("gcs compact commit: %w", err)
		}
	}

	// Best-effort parallel prune of superseded WAL segments (<= compactSeq) and older checkpoints (< compactSeq).
	var toDelete []string
	it := g.bucket.Objects(ctx, &gcs.Query{Prefix: prefix})
	for {
		attrs, err := it.Next()
		if err != nil {
			break
		}
		if seq, ok := parseSeq(prefix, attrs.Name, ".seg"); ok && seq <= compactSeq {
			toDelete = append(toDelete, attrs.Name)
		} else if seq, ok := parseSeq(prefix, attrs.Name, ".ckpt"); ok && seq < compactSeq {
			toDelete = append(toDelete, attrs.Name)
		}
	}
	if len(toDelete) > 0 {
		workers := min(gcsPruneWorkers, len(toDelete))
		jobs := make(chan string, len(toDelete))
		for _, name := range toDelete {
			jobs <- name
		}
		close(jobs)
		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for name := range jobs {
					_ = g.bucket.Object(name).Delete(ctx)
				}
			}()
		}
		wg.Wait()
	}
	g.mu.Lock()
	if g.walBytes >= walBytesAtSnap {
		g.walBytes = g.walBytes - walBytesAtSnap + int64(len(payload))
	} else {
		g.walBytes = int64(len(payload))
	}
	g.segsSinceCkpt = 0
	g.mu.Unlock()
	return nil
}
func (g *GCSBackend) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil
	}
	g.closed = true
	return g.client.Close()
}
