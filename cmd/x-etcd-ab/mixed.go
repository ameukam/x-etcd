package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

const (
	writeWorkers = 32
	listWorkers  = 2
)

func listPods(cli *clientv3.Client, keys int) (float64, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	start := time.Now()
	gr, err := cli.Get(ctx, "/registry/pods/default/", clientv3.WithPrefix())
	return float64(time.Since(start)) / 1e6, err == nil && !gr.More && len(gr.Kvs) == keys
}

type listStats struct {
	lats   []float64
	errors int64
}

type arrivalStats struct {
	listStats
	overload int64
	maxLag   time.Duration
}

// Offer arrival i at start+i*window/count, independent of responses. Each
// worker owns disjoint keys. An arrival still waiting at the next slot for
// that worker (or the window end) is overload, not a delayed catch-up burst.
func runArrivals(start time.Time, window time.Duration, count, worker, workers int, cas func(int) bool) arrivalStats {
	var s arrivalStats
	s.lats = make([]float64, 0, (count+workers-1)/workers)
	due := func(i int) time.Time { return start.Add(time.Duration(i) * window / time.Duration(count)) }
	for i := worker; i < count; i += workers {
		at := due(i)
		time.Sleep(time.Until(at))
		now := time.Now()
		if !now.Before(due(min(i+workers, count))) {
			s.overload++
			continue
		}
		s.maxLag = max(s.maxLag, now.Sub(at))
		if cas(i) {
			s.lats = append(s.lats, float64(time.Since(at))/1e6)
		} else {
			s.errors++
		}
	}
	return s
}

func mixedResults(writes []arrivalStats, lists []listStats, count int, window, elapsed time.Duration) (WorkloadResult, WorkloadResult) {
	wl := make([]float64, 0, count)
	var ll []float64
	var writeErrors, listErrors, overload int64
	var maxLag time.Duration
	for _, s := range writes {
		wl = append(wl, s.lats...)
		writeErrors += s.errors
		overload += s.overload
		maxLag = max(maxLag, s.maxLag)
	}
	for _, s := range lists {
		ll = append(ll, s.lats...)
		listErrors += s.errors
	}
	w := summarize(fmt.Sprintf("W5a_FixedRate_CAS_%dw", len(writes)), wl, writeErrors, elapsed)
	w.Unit, w.Latency = "completed_cas", "scheduled_arrival_to_response"
	w.Offered, w.Overload, w.MaxLagMs = int64(count), overload, float64(maxLag)/1e6
	l := summarize("W5b_MixedChurn_List_2w", ll, listErrors, elapsed)
	l.Unit = "completed_list"
	w.WindowSec, l.WindowSec = window.Seconds(), window.Seconds()
	w.SamplesMs, l.SamplesMs = wl, ll
	return w, l
}

func runMixed(leader string, conns []*clientv3.Client, revs []int64, listKeys int, plan mixedPlan, fixedValue string, metrics *telemetry) (WorkloadResult, WorkloadResult, error) {
	count, window := plan.slots(), plan.window
	readers := make([]*clientv3.Client, listWorkers)
	for i := range readers {
		readers[i] = makeClient(leader)
	}
	defer closeAll(readers)
	vals := make([]string, plan.writers)
	for w := range vals {
		vals[w] = fixedValue
		if fixedValue == "" {
			vals[w] = realisticPodJSON(uint64(70000+w), 256)
		}
	}
	writes := make([]arrivalStats, plan.writers)
	lists := make([]listStats, listWorkers)
	var wg sync.WaitGroup
	var err error
	if metrics != nil {
		metrics.before, err = metrics.snapshot(leader, nil)
		if err != nil {
			return WorkloadResult{}, WorkloadResult{}, fmt.Errorf("before mixed window: %w", err)
		}
	}
	start := time.Now()
	for w := range writes {
		wg.Go(func() {
			cli := conns[w%len(conns)]
			writes[w] = runArrivals(start, window, count, w, plan.writers, func(id int) bool {
				idx := id % len(revs) // 1024 keys, a multiple of either writer count
				k := fmt.Sprintf("/registry/leases/kube-node-lease/node-%04d", idx)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				tr, err := cli.Txn(ctx).
					If(clientv3.Compare(clientv3.ModRevision(k), "=", revs[idx])).
					Then(clientv3.OpPut(k, vals[w])).Commit()
				if err != nil || !tr.Succeeded || tr.Header == nil {
					return false
				}
				revs[idx] = tr.Header.Revision
				return true
			})
		})
	}
	for i, cli := range readers {
		wg.Go(func() {
			var s listStats
			for time.Since(start) < window {
				if ms, ok := listPods(cli, listKeys); ok {
					s.lats = append(s.lats, ms)
				} else {
					s.errors++
				}
			}
			lists[i] = s
		})
	}
	wg.Wait()
	// Both denominators include drain time for calls issued inside the window.
	elapsed := time.Since(start)
	if metrics != nil {
		metrics.after, err = metrics.snapshot(leader, metrics.before)
		if err != nil {
			return WorkloadResult{}, WorkloadResult{}, fmt.Errorf("after mixed window: %w", err)
		}
	}
	w, l := mixedResults(writes, lists, count, window, elapsed)
	if fixedValue == "" {
		// The original suite reports only the mixed workload summaries.
		w.SamplesMs, l.SamplesMs = nil, nil
	}
	return w, l, nil
}
