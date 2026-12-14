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
	"sync"
	"time"

	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

const (
	gridKeys     = 1024
	gridPods     = 128
	gridBatch    = 64
	gridSeconds  = 5
	gridListRate = 10
	gridLeases   = "/registry/leases/kube-node-lease/"
	gridPodPath  = "/registry/pods/default/"
)

type gridRow struct {
	key, value        string
	created, modified int64
}

type gridSample struct {
	arrival, dispatch, rpc int64 // microseconds; arrival 0 = missed, -1 = failed
}

func gridUS(d time.Duration) int64 {
	return (d + time.Microsecond - 1).Microseconds()
}

// The clock returned by call is sampled at response, before validation.
func gridWorker(start time.Time, trace []gridSample, first, stride, rate int, call func(int) (time.Time, error)) error {
	var firstErr error
	for i := first; i < len(trace); i += stride {
		due := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
		time.Sleep(time.Until(due))
		dispatch := time.Now()
		if dispatch.Sub(due) >= 10*time.Millisecond {
			continue
		}
		end, err := call(i)
		if err != nil {
			trace[i].arrival = -1
			if firstErr == nil {
				firstErr = fmt.Errorf("slot %d: %w", i, err)
			}
			continue
		}
		trace[i] = gridSample{max(1, gridUS(end.Sub(due))), gridUS(dispatch.Sub(due)), gridUS(end.Sub(dispatch))}
	}
	return firstErr
}

func gridSeed(cli *clientv3.Client, rows []gridRow) (int, error) {
	written := 0
	for start := 0; start < len(rows); start += gridBatch {
		batch := rows[start : start+gridBatch]
		var ops [gridBatch]clientv3.Op
		for i, row := range batch {
			ops[i] = clientv3.OpPut(row.key, row.value)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		resp, err := cli.Txn(ctx).Then(ops[:]...).Commit()
		cancel()
		if err != nil {
			return written, fmt.Errorf("seed offset %d: %w", start, err)
		}
		if !resp.Succeeded || resp.Header == nil || resp.Header.Revision <= 0 {
			return written, fmt.Errorf("invalid seed response at offset %d", start)
		}
		for i := range batch {
			batch[i].created, batch[i].modified = resp.Header.Revision, resp.Header.Revision
			written += len(batch[i].value)
		}
	}
	return written, nil
}

func gridCheck(got *clientv3.GetResponse, rows []gridRow, writes []gridSample) error {
	if got.Header == nil || got.More || got.Count != int64(len(rows)) || len(got.Kvs) != len(rows) {
		return fmt.Errorf("incomplete range: count=%d returned=%d more=%t", got.Count, len(got.Kvs), got.More)
	}
	for i, row := range rows {
		// Reconstruct the expected version from slot outcomes, independently
		// of the mutable revision used by the CAS loop.
		version := int64(1)
		for j := i; j < len(writes); j += len(rows) {
			if writes[j].arrival > 0 {
				version++
			}
		}
		kv := got.Kvs[i]
		if kv == nil || string(kv.Key) != row.key || string(kv.Value) != row.value || kv.Lease != 0 {
			return fmt.Errorf("unexpected key, value or lease at %s", row.key)
		}
		if kv.CreateRevision != row.created || kv.ModRevision != row.modified || kv.Version != version || got.Header.Revision < row.modified {
			return fmt.Errorf("%s: create/mod/version=%d/%d/%d at revision %d, want %d/%d/%d",
				row.key, kv.CreateRevision, kv.ModRevision, kv.Version, got.Header.Revision, row.created, row.modified, version)
		}
	}
	return nil
}

func gridRead(cli *clientv3.Client, prefix string, rows []gridRow, writes []gridSample) (time.Time, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	got, err := cli.Get(ctx, prefix, clientv3.WithPrefix())
	end := time.Now()
	if err != nil {
		return end, err
	}
	return end, gridCheck(got, rows, writes)
}

func gridCAS(cli *clientv3.Client, row *gridRow) (time.Time, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := cli.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(row.key), "=", row.modified)).
		Then(clientv3.OpPut(row.key, row.value)).Commit()
	end := time.Now()
	if err != nil {
		return end, err
	}
	if !resp.Succeeded || resp.Header == nil || resp.Header.Revision <= row.modified {
		return end, fmt.Errorf("invalid CAS response for %s at mod revision %d", row.key, row.modified)
	}
	row.modified = resp.Header.Revision
	return end, nil
}

// Group by scheduled second, so late completions stay with their offers.
func gridSummarize(out map[string]any, prefix string, trace []gridSample, rate int) int {
	arrival := make([]int64, 0, len(trace))
	var dispatch, rpc []int64
	if prefix == "" {
		dispatch, rpc = make([]int64, 0, len(trace)), make([]int64, 0, len(trace))
	}
	seconds := make([]map[string]int64, len(trace)/rate)
	failed := 0
	for sec := range seconds {
		start, errs := len(arrival), 0
		for _, s := range trace[sec*rate : (sec+1)*rate] {
			switch {
			case s.arrival < 0:
				errs++
			case s.arrival > 0:
				arrival = append(arrival, s.arrival)
				if prefix == "" {
					dispatch = append(dispatch, s.dispatch)
					rpc = append(rpc, s.rpc)
				}
			}
		}
		ok := len(arrival) - start
		seconds[sec] = map[string]int64{
			"offered": int64(rate), "ok": int64(ok), "missed": int64(rate - ok - errs),
			"errors": int64(errs), "p99_us": latency(arrival[start:])["p99"],
		}
		failed += errs
	}
	// Only materialize the ordered trace after the timed drain. This keeps
	// both dispatch lag and RPC duration available for independent replay.
	slots := make([][3]int64, len(trace))
	for i, s := range trace {
		slots[i] = [3]int64{s.arrival, s.dispatch, s.rpc}
	}
	out[prefix+"slots_us"] = slots
	out[prefix+"seconds"] = seconds
	out[prefix+"offered"], out[prefix+"ok"] = len(trace), len(arrival)
	out[prefix+"missed"], out[prefix+"errors"] = len(trace)-len(arrival)-failed, failed
	if prefix == "" {
		out["arrival_us"], out["dispatch_us"], out["rpc_us"] = latency(arrival), latency(dispatch), latency(rpc)
	} else {
		out["list_us"] = latency(arrival)
	}
	return len(arrival)
}

func runGrid(leader string, width, rate, seconds int) (map[string]any, error) {
	out := map[string]any{"bytes": 0, "audited": 0}
	if width <= 0 || gridKeys%width != 0 || rate <= 0 || rate > 12000 {
		return out, fmt.Errorf("invalid pressure width=%d rate=%d", width, rate)
	}
	var conns [8]*clientv3.Client
	for i := range conns {
		conns[i] = dial(leader)
		defer conns[i].Close()
	}
	reader := dial(leader)
	defer reader.Close()
	rows := make([]gridRow, gridKeys+gridPods)
	leases, pods := rows[:gridKeys], rows[gridKeys:]
	for i := range leases {
		leases[i].key = fmt.Sprintf("%snode-%04d", gridLeases, i)
		leases[i].value = fmt.Sprintf("%0256d", i)
	}
	for i := range pods {
		name := fmt.Sprintf("pod-%05d", i)
		pods[i].key = gridPodPath + name
		pod := fmt.Sprintf(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":%q,"namespace":"default"},"spec":{"containers":[{"name":"main","image":"example.invalid/main:1"}]}}`, name)
		pods[i].value = fmt.Sprintf("%-2048s", pod)
	}
	seedBytes, err := gridSeed(conns[0], rows)
	out["bytes"] = seedBytes
	if err != nil {
		return out, err
	}
	if _, err := gridRead(conns[0], "/registry/", rows, nil); err != nil {
		return out, fmt.Errorf("seed audit: %w", err)
	}

	writes := make([]gridSample, seconds*rate)
	lists := make([]gridSample, seconds*gridListRate)
	workerErrs := make([]error, width)
	var listErr error
	var wg sync.WaitGroup
	start := time.Now()
	for w := range width {
		wg.Go(func() {
			cli := conns[w%len(conns)]
			workerErrs[w] = gridWorker(start, writes, w, width, rate, func(i int) (time.Time, error) {
				// Width divides gridKeys, so each row has a single owner.
				return gridCAS(cli, &leases[i%gridKeys])
			})
		})
	}
	wg.Go(func() {
		listErr = gridWorker(start, lists, 0, 1, gridListRate, func(int) (time.Time, error) {
			return gridRead(reader, gridPodPath, pods, nil)
		})
	})
	time.Sleep(time.Until(start.Add(time.Duration(seconds) * time.Second)))
	wg.Wait()
	out["elapsed_us"] = gridUS(time.Since(start))
	ok := gridSummarize(out, "", writes, rate)
	gridSummarize(out, "list_", lists, gridListRate)
	out["bytes"] = seedBytes + ok*len(leases[0].value)
	for w, failure := range workerErrs {
		if failure != nil {
			err = fmt.Errorf("writer %d: %w", w, failure)
			break
		}
	}
	if listErr != nil {
		err = errors.Join(err, fmt.Errorf("LIST: %w", listErr))
	}
	if _, auditErr := gridRead(conns[0], gridLeases, leases, writes); auditErr != nil {
		return out, errors.Join(err, fmt.Errorf("final audit: %w", auditErr))
	}
	out["audited"] = len(leases)
	return out, err
}
