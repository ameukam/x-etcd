package main

import (
	"context"
	"encoding/binary"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

func TestListPilotRejectsChangedSnapshot(t *testing.T) {
	seed := pb.ResponseHeader{ClusterId: 7, MemberId: 2, Revision: 9, RaftTerm: 4}
	pods := []pilotPod{{"a", "first"}, {"b", "second"}}
	response := func() *clientv3.GetResponse {
		header := seed
		return &clientv3.GetResponse{Header: &header, Count: 2, Kvs: []*mvccpb.KeyValue{
			{Key: []byte("a"), Value: []byte("first"), Version: 1, CreateRevision: 9, ModRevision: 9},
			{Key: []byte("b"), Value: []byte("second"), Version: 1, CreateRevision: 9, ModRevision: 9},
		}}
	}
	if err := checkPilotList(response(), &seed, pods); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*clientv3.GetResponse){
		"stale value":  func(r *clientv3.GetResponse) { r.Kvs[1].Value = []byte("first") },
		"duplicate":    func(r *clientv3.GetResponse) { r.Kvs[1] = r.Kvs[0] },
		"truncated":    func(r *clientv3.GetResponse) { r.More = true },
		"new term":     func(r *clientv3.GetResponse) { r.Header.RaftTerm++ },
		"new revision": func(r *clientv3.GetResponse) { r.Header.Revision++ },
		"prior write":  func(r *clientv3.GetResponse) { r.Kvs[0].Version++ },
	} {
		got := response()
		change(got)
		if err := checkPilotList(got, &seed, pods); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestListNearestRankAndRawOrder(t *testing.T) {
	samples := []float64{90, 2, 1, 3, 4, 5, 6, 7, 8, 9}
	r := idleListResult(slices.Clone(samples), 10, time.Second)
	if r.P99Ms != 90 || r.P50Ms != 5 || !slices.Equal(r.SamplesMs, samples) {
		t.Fatalf("lost tail or acquisition order: %+v", r)
	}
	if pct([]float64{1, 2, 3, 4}, 75) != 3 || pct(nil, 99) != 0 {
		t.Fatal("nearest rank at an exact boundary or empty sample")
	}
	if !r.valid() || idleListResult(samples, 11, time.Second).valid() || idleListResult(nil, 0, time.Second).valid() {
		t.Fatal("idle LIST requires all scheduled responses and at least one success")
	}
}

func TestFixedArrivalsAccountForOverload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var starts []time.Duration
		// With two workers each gets every other arrival. A long first call
		// misses the second slot on this worker, but cannot shift later slots.
		stats := runArrivals(start, time.Second, 8, 0, 2, func(id int) bool {
			starts = append(starts, time.Since(start))
			if id == 0 {
				time.Sleep(550 * time.Millisecond)
			}
			return id != 6
		})
		if !slices.Equal(starts, []time.Duration{0, 550 * time.Millisecond, 750 * time.Millisecond}) {
			t.Fatalf("arrival times shifted: %v", starts)
		}
		if stats.overload != 1 || stats.errors != 1 || !slices.Equal(stats.lats, []float64{550, 50}) {
			t.Fatalf("scheduled-to-completion accounting: %+v", stats)
		}
		writes, lists := mixedResults([]arrivalStats{stats}, []listStats{{lats: []float64{10, 20}, errors: 1}}, 4, time.Second, time.Second)
		if writes.Offered != 4 || writes.Overload != 1 || writes.Attempts != 3 || writes.Ops != 2 || writes.Errors != 1 || writes.valid() {
			t.Fatalf("unaccounted write: %+v", writes)
		}
		if lists.Attempts != 3 || lists.Ops != 2 || lists.Errors != 1 || lists.valid() {
			t.Fatalf("unaccounted LIST: %+v", lists)
		}
	})
}

func TestFixedArrivalsNonDivisibleRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var wg sync.WaitGroup
		var starts [7]time.Duration
		for worker := range 3 {
			wg.Go(func() {
				runArrivals(start, time.Second, 7, worker, 3, func(id int) bool {
					starts[id] = time.Since(start)
					return true
				})
			})
		}
		wg.Wait()
		for i, got := range starts {
			if want := time.Duration(i) * time.Second / 7; got != want {
				t.Fatalf("arrival %d: got %v, want %v", i, got, want)
			}
		}
	})
}

func watchEvent(key string, id uint64) *mvccpb.Event {
	v := make([]byte, 256)
	binary.LittleEndian.PutUint64(v, id)
	return &mvccpb.Event{Kv: &mvccpb.KeyValue{Key: []byte(key), Value: v}}
}

func TestWatchAllConnectionsAndUniqueDeliveries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		keys := []string{"a", "b"}
		start := time.Now()
		streams := make([]watchStream, 20)
		receipts := make([]float64, len(keys)*len(streams))
		for i := range streams {
			time.Sleep(time.Millisecond)
			ch := make(chan clientv3.WatchResponse, 2)
			ch <- clientv3.WatchResponse{Events: []*mvccpb.Event{watchEvent("b", 1), watchEvent("a", 0)}}
			ch <- clientv3.WatchResponse{Events: []*mvccpb.Event{watchEvent("end", 0)}}
			streams[i] = receiveWatch(t.Context(), ch, keys, "end", start, receipts[i*2:i*2+2])
		}
		r := watchResult("fanout", 10, streams, receipts, []float64{0.25, 0.5}, 0, false, 10*time.Millisecond)
		if !r.valid() || r.Ops != 40 || r.OpsSec != 2000 || r.P99Ms != 19.75 || r.P50Ms != 9.75 {
			t.Fatalf("expected both events on all connections, excluding fence: %+v", r)
		}
		for i, s := range r.Watch.Streams {
			if s.Connection != i%10 || s.Unique != 2 || !s.Fenced {
				t.Fatalf("stream %d: %+v", i, s)
			}
		}
	})
}

func TestWatchRejectsDuplicatesGapsAndBadEvents(t *testing.T) {
	start := time.Now().Add(-time.Second)
	keys := []string{"a", "b"}
	ch := make(chan clientv3.WatchResponse, 2)
	ch <- clientv3.WatchResponse{Events: []*mvccpb.Event{watchEvent("a", 0), watchEvent("a", 0)}}
	ch <- clientv3.WatchResponse{Events: []*mvccpb.Event{nil, watchEvent("wrong", 1), watchEvent("b", 2), watchEvent("end", 0)}}
	close(ch)
	receipts := make([]float64, 2)
	s := receiveWatch(t.Context(), ch, keys, "end", start, receipts)
	r := watchResult("fanout", 1, []watchStream{s}, receipts, []float64{1, 2}, 0, false, time.Second)
	if r.valid() || r.Ops != 1 || s.Duplicates != 1 || s.Invalid != 3 || !s.Fenced || r.Watch.Incomplete != 1 {
		t.Fatalf("duplicate replaced a missing delivery: %+v %+v", r, s)
	}
}

func TestWatchTimeoutAndEarlyClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		var wg sync.WaitGroup
		streams := make([]watchStream, 2)
		receipts := make([]float64, 2)
		start := time.Now()
		for i := range streams {
			wg.Go(func() {
				ch := make(chan clientv3.WatchResponse, 1)
				if i == 0 {
					time.Sleep(time.Millisecond)
					ch <- clientv3.WatchResponse{Events: []*mvccpb.Event{watchEvent("a", 0)}}
					close(ch)
				}
				streams[i] = receiveWatch(ctx, ch, []string{"a"}, "end", start, receipts[i:i+1])
			})
		}
		wg.Wait()
		r := watchResult("fanout", 2, streams, receipts, []float64{0.25}, 0, false, time.Second)
		if r.valid() || r.Watch.Incomplete != 2 || r.Ops != 1 || r.P99Ms != 0.75 {
			t.Fatalf("accepted missing fence or lost partial data: %+v", r)
		}
	})
}
