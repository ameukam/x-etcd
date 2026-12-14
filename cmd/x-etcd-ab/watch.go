package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

type watchStream struct {
	Connection int  `json:"connection"`
	Unique     int  `json:"unique"`
	Duplicates int  `json:"duplicates"`
	Invalid    int  `json:"invalid"`
	Fenced     bool `json:"fenced"`
}

type watchStats struct {
	Puts       int           `json:"puts"`
	PutErrors  int64         `json:"put_errors"`
	FenceError bool          `json:"fence_error"`
	TimedOut   bool          `json:"timed_out"`
	Expected   int64         `json:"expected_deliveries"`
	Incomplete int           `json:"incomplete_streams"`
	Streams    []watchStream `json:"streams"`
}

// A final ordered Put fences every subscription. Counting events alone would
// accept a duplicate in place of a missing key, or miss a trailing duplicate.
func receiveWatch(ctx context.Context, ch clientv3.WatchChan, keys []string, fence string, start time.Time, receipts []float64) watchStream {
	var s watchStream
	for !s.Fenced {
		select {
		case <-ctx.Done():
			return s
		case resp, ok := <-ch:
			now := float64(time.Since(start)) / 1e6
			if !ok || resp.Err() != nil {
				return s
			}
			for _, ev := range resp.Events {
				if s.Fenced || ev == nil || ev.Type != mvccpb.PUT || ev.Kv == nil {
					s.Invalid++
					continue
				}
				if string(ev.Kv.Key) == fence {
					s.Fenced = true
					continue
				}
				if len(ev.Kv.Value) != 256 {
					s.Invalid++
					continue
				}
				id := binary.LittleEndian.Uint64(ev.Kv.Value)
				switch {
				case id >= uint64(len(keys)) || string(ev.Kv.Key) != keys[id]:
					s.Invalid++
				case receipts[id] != 0:
					s.Duplicates++
				default:
					receipts[id] = now
					s.Unique++
				}
			}
		}
	}
	return s
}

// Only the joining goroutine reads both timestamp arrays. Compact the valid
// observations in place before sorting. Times share one monotonic origin;
// neither the Put response nor a server-side commit timestamp is the origin.
func watchResult(name string, conns int, streams []watchStream, receipts, sent []float64, putErrors int64, fenceError bool, elapsed time.Duration) WorkloadResult {
	stats := &watchStats{
		Puts: len(sent), PutErrors: putErrors, FenceError: fenceError,
		Expected: int64(len(receipts)), Streams: streams,
	}
	lats := receipts[:0]
	for i := range streams {
		s := &streams[i]
		s.Connection = i % conns
		for j, at := range sent {
			received := receipts[i*len(sent)+j]
			if received == 0 {
				continue
			}
			if received < at {
				s.Invalid++
				s.Unique--
				continue
			}
			elapsed = max(elapsed, time.Duration(received*1e6))
			lats = append(lats, received-at)
		}
		if !s.Fenced || s.Unique != len(sent) || s.Invalid != 0 || s.Duplicates != 0 {
			stats.Incomplete++
		}
	}
	errs := putErrors + int64(stats.Incomplete)
	if fenceError {
		errs++
	}
	r := summarize(name, lats, errs, elapsed)
	r.Unit, r.Latency = "unique_delivery", "pre_put_to_receipt"
	r.Attempts, r.Watch = 0, stats
	return r
}

func runWatchBench(name, prefix, leaderEP string, writers []*clientv3.Client, watchers, conns, puts, parallel int) WorkloadResult {
	gctx, gcancel := context.WithTimeout(context.Background(), 5*time.Second)
	gr, err := writers[0].Get(gctx, "/registry/watch-anchor")
	gcancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "watch anchor get: %v\n", err)
		os.Exit(1)
	}
	clients := make([]*clientv3.Client, conns)
	for i := range clients {
		clients[i] = makeClient(leaderEP)
	}
	defer closeAll(clients)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	keys := make([]string, puts)
	for i := range keys {
		keys[i] = fmt.Sprintf("%sk-%05d", prefix, i)
	}
	fence := prefix + "end"
	streams := make([]watchStream, watchers)
	receipts := make([]float64, watchers*puts)
	sent := make([]float64, puts)
	var start time.Time
	begin := make(chan struct{})
	var ready, receivers sync.WaitGroup
	ready.Add(watchers)
	setupDone := make(chan struct{})
	setup := time.AfterFunc(15*time.Second, func() {
		cancel()
		// Watch creation can be blocked sending on a client-owned stream.
		closeAll(clients)
		close(setupDone)
	})
	for i := range streams {
		receivers.Go(func() {
			// Watch waits for server creation unless WithCreatedNotify is set.
			ch := clients[i%conns].Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(gr.Header.Revision+1))
			ready.Done()
			<-begin
			streams[i] = receiveWatch(ctx, ch, keys, fence, start, receipts[i*puts:(i+1)*puts])
		})
	}
	ready.Wait()
	setupTimeout := !setup.Stop()
	if setupTimeout {
		<-setupDone
	}
	var wg sync.WaitGroup
	var putErrors atomic.Int64
	start = time.Now()
	close(begin)
	for w := range parallel {
		wg.Go(func() {
			cli := writers[w%len(writers)]
			var buf [256]byte
			for id := w; id < puts; id += parallel {
				binary.LittleEndian.PutUint64(buf[:], uint64(id))
				value := string(buf[:])
				pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
				sent[id] = float64(time.Since(start)) / 1e6
				_, err := cli.Put(pctx, keys[id], value)
				pcancel()
				if err != nil {
					putErrors.Add(1)
				}
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	// The fence itself is neither a measured write nor a delivery. Throughput
	// ends at the later of writer completion and the last unique receipt.
	fctx, fcancel := context.WithTimeout(ctx, 5*time.Second)
	_, fenceErr := writers[0].Put(fctx, fence, "end")
	fcancel()
	if fenceErr != nil {
		cancel()
	}
	drain := time.AfterFunc(15*time.Second, cancel)
	receivers.Wait()
	drainTimeout := !drain.Stop()
	r := watchResult(name, conns, streams, receipts, sent, putErrors.Load(), fenceErr != nil, elapsed)
	r.Watch.TimedOut = setupTimeout || drainTimeout
	return r
}
