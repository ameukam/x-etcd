// Copyright The Kubernetes Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

const (
	sizePrefix   = "/arena/size/"
	sizeKeys     = 16
	sizeRanges   = 128
	sizeLists    = 64
	sizeUpdates  = 128
	sizeRenewals = 32
)

type sizeRow struct {
	key, value                 string
	created, modified, version int64
}

func (r sizeRow) matches(kv *mvccpb.KeyValue) bool {
	return kv != nil && string(kv.Key) == r.key && string(kv.Value) == r.value &&
		kv.CreateRevision == r.created && kv.ModRevision == r.modified && kv.Version == r.version && kv.Lease == 0
}

func sizeCheckRead(r *clientv3.GetResponse, want []sizeRow, rev int64) error {
	if r.Header == nil || r.Header.Revision != rev {
		return fmt.Errorf("expected revision %d, got header %+v", rev, r.Header)
	}
	if r.More || r.Count != int64(len(want)) || len(r.Kvs) != len(want) {
		return fmt.Errorf("expected %d rows, count=%d returned=%d more=%t", len(want), r.Count, len(r.Kvs), r.More)
	}
	for i, row := range want {
		if !row.matches(r.Kvs[i]) {
			return fmt.Errorf("wrong key, value or MVCC metadata for %s at index %d", row.key, i)
		}
	}
	return nil
}

func sizeUS(d time.Duration) int64 {
	return (d + time.Microsecond - 1).Microseconds()
}

type sizeTrace struct {
	bytes, compact int64
	samples        map[string][]int64
}

func (s *sizeTrace) result() map[string]any {
	out := map[string]any{"bytes": s.bytes, "compact_us": s.compact, "samples_us": s.samples}
	for op, samples := range s.samples {
		// Preserve call order, including the pairing between Txn and Watch.
		out[op+"_us"] = latency(slices.Clone(samples))
	}
	return out
}

func runSizes(leader string, size int) (map[string]any, error) {
	s := sizeTrace{samples: map[string][]int64{
		"range": make([]int64, 0, sizeRanges), "list": make([]int64, 0, sizeLists),
		"txn": make([]int64, 0, sizeUpdates), "watch": make([]int64, 0, sizeUpdates),
		"lease": make([]int64, 0, sizeRenewals),
	}}
	if size <= 0 {
		return s.result(), errors.New("nonpositive value size")
	}
	cli := dial(leader)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := s.run(ctx, cli, size)
	return s.result(), errors.Join(err, cli.Close())
}

func (s *sizeTrace) run(ctx context.Context, cli *clientv3.Client, size int) error {
	// Use the same non-repeating synthetic data on both backends. Tag each
	// payload even for a one-byte run. Generation is outside timed calls.
	rng := rand.NewChaCha8([32]byte{})
	buf := make([]byte, size)
	value := func(seq int) string {
		_, _ = rng.Read(buf)
		buf[0] = byte(seq)
		return string(buf)
	}
	// Seed separately: 16 x 100 KiB would exceed etcd's default request limit.
	var rows [sizeKeys]sizeRow
	var rev int64
	for i := range rows {
		key, val := fmt.Sprintf("%s%02d", sizePrefix, i), value(i)
		r, err := cli.Put(ctx, key, val)
		if err != nil {
			return fmt.Errorf("seed %d: %w", i, err)
		}
		s.bytes += int64(size)
		if r.Header == nil || r.Header.Revision <= 0 || (i > 0 && r.Header.Revision != rev+1) {
			return fmt.Errorf("seed %d: invalid header %+v after revision %d", i, r.Header, rev)
		}
		rev = r.Header.Revision
		rows[i] = sizeRow{key, val, rev, rev, 1}
	}
	for i := range sizeRanges {
		j := i % len(rows)
		if err := s.read(ctx, cli, "range", rows[j].key, rows[j:j+1], rev); err != nil {
			return fmt.Errorf("Range %d: %w", i, err)
		}
	}
	for i := range sizeLists {
		if err := s.read(ctx, cli, "list", sizePrefix, rows[:], rev, clientv3.WithPrefix()); err != nil {
			return fmt.Errorf("LIST %d: %w", i, err)
		}
	}
	last := &rows[sizeKeys-1]
	if err := s.update(ctx, cli, last, value); err != nil {
		return err
	}
	if err := s.lease(ctx, cli); err != nil {
		return err
	}

	// Every Txn advanced the revision by exactly one. Check strictly below
	// the penultimate revision, not at the compaction boundary itself.
	cutoff := last.modified - 1
	start := time.Now()
	compact, err := cli.Compact(ctx, cutoff)
	elapsed := time.Since(start)
	if err != nil {
		return fmt.Errorf("compact through %d: %w", cutoff, err)
	}
	if compact.Header == nil || compact.Header.Revision != last.modified {
		return fmt.Errorf("compact through %d: invalid header %+v", cutoff, compact.Header)
	}
	s.compact = sizeUS(elapsed)
	if _, err := cli.Get(ctx, last.key, clientv3.WithRev(cutoff-1)); !errors.Is(err, rpctypes.ErrCompacted) {
		return fmt.Errorf("expected compacted revision %d, got %v", cutoff-1, err)
	}
	current, err := cli.Get(ctx, last.key)
	if err != nil {
		return fmt.Errorf("current read after compact: %w", err)
	}
	return sizeCheckRead(current, rows[sizeKeys-1:], last.modified)
}

func (s *sizeTrace) read(ctx context.Context, cli *clientv3.Client, op, key string, rows []sizeRow, rev int64, opts ...clientv3.OpOption) error {
	start := time.Now()
	r, err := cli.Get(ctx, key, opts...)
	elapsed := time.Since(start)
	if err != nil {
		return err
	}
	if err := sizeCheckRead(r, rows, rev); err != nil {
		return err
	}
	s.samples[op] = append(s.samples[op], sizeUS(elapsed))
	return nil
}

func sizeCheckTxn(r *clientv3.TxnResponse, rev int64) error {
	if !r.Succeeded || r.Header == nil || r.Header.Revision != rev {
		return fmt.Errorf("expected successful compare at revision %d, succeeded=%t header=%+v", rev, r.Succeeded, r.Header)
	}
	if len(r.Responses) != 1 || r.Responses[0] == nil || r.Responses[0].GetResponsePut() == nil {
		return fmt.Errorf("expected one Put response, got %d operations", len(r.Responses))
	}
	return nil
}

func sizeCheckWatch(r clientv3.WatchResponse, want sizeRow) error {
	if err := r.Err(); err != nil {
		return err
	}
	if r.Created || r.Header.Revision != want.modified || len(r.Events) != 1 {
		return fmt.Errorf("expected one event at revision %d, got %d at %d", want.modified, len(r.Events), r.Header.Revision)
	}
	ev := r.Events[0]
	if ev == nil || ev.Type != clientv3.EventTypePut || !want.matches(ev.Kv) {
		return fmt.Errorf("invalid Put for %s at revision %d", want.key, want.modified)
	}
	return nil
}

type sizeReceipt struct {
	at   time.Time
	resp clientv3.WatchResponse
}

// A Watch can arrive before Commit returns. Timestamp it independently rather
// than reporting the later of event receipt and the unary RPC response.
func sizeReceive(ctx context.Context, watch clientv3.WatchChan, receipts chan<- sizeReceipt) {
	defer close(receipts)
	for {
		select {
		case <-ctx.Done():
			return
		case r, ok := <-watch:
			if !ok {
				return
			}
			select {
			case receipts <- sizeReceipt{time.Now(), r}:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (s *sizeTrace) update(ctx context.Context, cli *clientv3.Client, row *sizeRow, value func(int) string) error {
	// Watch creation sends on a client-owned stream, so a deadline must
	// also break a blocked stream send.
	stop := context.AfterFunc(ctx, func() { _ = cli.Close() })
	defer stop()
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	watch := cli.Watch(wctx, row.key, clientv3.WithCreatedNotify())
	select {
	case <-ctx.Done():
		return fmt.Errorf("Watch creation: %w", ctx.Err())
	case r, ok := <-watch:
		if err := r.Err(); err != nil {
			return fmt.Errorf("Watch creation: %w", err)
		}
		if !ok || !r.Created || len(r.Events) != 0 || r.Header.Revision != row.modified {
			return fmt.Errorf("expected Watch creation at revision %d", row.modified)
		}
	}

	receipts := make(chan sizeReceipt)
	go sizeReceive(wctx, watch, receipts)
	for i := range sizeUpdates {
		next := value(sizeKeys + i)
		start := time.Now()
		r, err := cli.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(row.key), "=", row.modified)).
			Then(clientv3.OpPut(row.key, next)).Commit()
		elapsed := time.Since(start)
		if err != nil {
			return fmt.Errorf("Txn %d: %w", i, err)
		}
		if r.Succeeded {
			s.bytes += int64(len(next))
		}
		if err := sizeCheckTxn(r, row.modified+1); err != nil {
			return fmt.Errorf("Txn %d: %w", i, err)
		}
		s.samples["txn"] = append(s.samples["txn"], sizeUS(elapsed))
		row.modified, row.value = r.Header.Revision, next
		row.version++
		got, ok := <-receipts
		if !ok {
			return fmt.Errorf("Watch %d: %w", i, errors.Join(errors.New("stream closed"), ctx.Err()))
		}
		if err := sizeCheckWatch(got.resp, *row); err != nil {
			return fmt.Errorf("Watch %d: %w", i, err)
		}
		if got.at.Before(start) {
			return fmt.Errorf("Watch %d preceded its Txn", i)
		}
		s.samples["watch"] = append(s.samples["watch"], sizeUS(got.at.Sub(start)))
	}
	return nil
}

func (s *sizeTrace) lease(ctx context.Context, cli *clientv3.Client) (err error) {
	const ttl = 60
	grant, err := cli.Grant(ctx, ttl)
	if err != nil {
		return fmt.Errorf("grant: %w", err)
	}
	if grant.Error != "" || grant.ID == 0 {
		return fmt.Errorf("invalid grant id=%d error=%q", grant.ID, grant.Error)
	}
	defer func() {
		// Still attempt a bounded revoke after a timed-out renewal.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if _, revokeErr := cli.Revoke(cleanup, grant.ID); revokeErr != nil {
			err = errors.Join(err, fmt.Errorf("revoke: %w", revokeErr))
		}
	}()
	if grant.TTL != ttl {
		return fmt.Errorf("granted TTL %d, want %d", grant.TTL, ttl)
	}
	for i := range sizeRenewals {
		start := time.Now()
		r, err := cli.KeepAliveOnce(ctx, grant.ID)
		elapsed := time.Since(start)
		if err != nil {
			return fmt.Errorf("KeepAliveOnce %d: %w", i, err)
		}
		if r.ID != grant.ID || r.TTL != ttl {
			return fmt.Errorf("KeepAliveOnce %d: got id=%d ttl=%d, want id=%d ttl=%d", i, r.ID, r.TTL, grant.ID, ttl)
		}
		s.samples["lease"] = append(s.samples["lease"], sizeUS(elapsed))
	}
	return nil
}
