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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

const (
	pulseUp     = 2 * 500
	pulseDown   = pulseUp + 20*6500
	pulseWrites = pulseDown + 5*500
	pulseSecs   = 2 + 20 + 5
)

func pulsePlan(flags map[string]string, procs int) (mixedPlan, []string, bool) {
	p := mixedPlan{stage: "pulse"}
	if len(flags) != 3 || procs != 4 || strings.TrimSpace(flags["label"]) == "" {
		return p, nil, false
	}
	switch flags["pulse"] {
	case "A":
		p.writers = 32
	case "B":
		p.writers = 256
	case "C":
		p.writers, p.listRate = 32, 10
	case "D":
		p.writers, p.listRate = 256, 10
	default:
		return p, nil, false
	}
	eps, ok := localMembers(flags["endpoints"], 3)
	return p, eps, ok
}

// Multiply before dividing so fractional nanoseconds never accumulate.
func pulseWriteDue(i int) time.Duration {
	switch {
	case i < pulseUp:
		return time.Duration(i) * time.Second / 500
	case i < pulseDown:
		return 2*time.Second + time.Duration(i-pulseUp)*time.Second/6500
	default:
		return 22*time.Second + time.Duration(i-pulseDown)*time.Second/500
	}
}

func pulseWorker(start time.Time, trace []int64, first, stride int, due func(int) time.Duration, call func(int) bool) {
	for i := first; i < len(trace); i += stride {
		at := start.Add(due(i))
		deadline := start.Add(due(min(i+stride, len(trace))))
		time.Sleep(time.Until(at))
		if !time.Now().Before(deadline) {
			continue // Zero is reserved for an unsent slot.
		}
		// The deadline gates dispatch, not completion. Keep late responses.
		if call(i) {
			trace[i] = max(1, (time.Since(at) + time.Microsecond - 1).Microseconds())
		} else {
			trace[i] = -1
		}
	}
}

func checkPulseAudit(got *clientv3.GetResponse, rows []pilotPod, created, modified, writes []int64) error {
	if got.More || got.Count != int64(len(rows)) || len(got.Kvs) != len(rows) {
		return fmt.Errorf("lease audit count=%d returned=%d more=%t", got.Count, len(got.Kvs), got.More)
	}
	// Reconstruct acknowledged counts independently from the ordered trace.
	acks := make([]int64, len(rows))
	for i, us := range writes {
		if us > 0 {
			acks[i%len(rows)]++
		}
	}
	for i, kv := range got.Kvs {
		if kv == nil || string(kv.Key) != rows[i].key || string(kv.Value) != rows[i].value || kv.Lease != 0 {
			return fmt.Errorf("lease audit: unexpected key, value or lease at %s", rows[i].key)
		}
		if kv.CreateRevision != created[i] || kv.ModRevision != modified[i] || kv.Version != 1+acks[i] {
			return fmt.Errorf("lease audit %s: create/mod/version=%d/%d/%d, expected %d/%d/%d (%d acknowledged)",
				rows[i].key, kv.CreateRevision, kv.ModRevision, kv.Version, created[i], modified[i], 1+acks[i], acks[i])
		}
	}
	return nil
}

func runPulse(leader string, endpoints []string, conns []*clientv3.Client, rows []pilotPod, created []int64, p mixedPlan, out map[string]any) (err error) {
	var reader *clientv3.Client
	if p.listRate != 0 {
		reader = makeClient(leader)
		defer reader.Close()
	}
	// Preserve the trace even when the post-window scrape or audit fails.
	defer func() { err = errors.Join(err, json.NewEncoder(os.Stdout).Encode(out)) }()
	metrics := telemetry{endpoints: endpoints}
	before, err := metrics.snapshot(leader, nil)
	out["before"] = before
	if err != nil {
		return fmt.Errorf("before pulse: %w", err)
	}

	modified := slices.Clone(created)
	writes := make([]int64, pulseWrites)
	lists := make([]int64, pulseSecs*p.listRate)
	var wg sync.WaitGroup
	start := time.Now()
	for w := range p.writers {
		wg.Go(func() {
			cli := conns[w%len(conns)]
			pulseWorker(start, writes, w, p.writers, pulseWriteDue, func(i int) bool {
				// Both writer counts divide 1024, so only this worker mutates j.
				j := i % len(rows)
				row := rows[j]
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				tr, err := cli.Txn(ctx).
					If(clientv3.Compare(clientv3.ModRevision(row.key), "=", modified[j])).
					Then(clientv3.OpPut(row.key, row.value)).Commit()
				if err != nil || !tr.Succeeded || tr.Header == nil || tr.Header.Revision <= modified[j] {
					return false
				}
				modified[j] = tr.Header.Revision
				return true
			})
		})
	}
	if reader != nil {
		wg.Go(func() {
			due := func(i int) time.Duration { return time.Duration(i) * time.Second / time.Duration(p.listRate) }
			pulseWorker(start, lists, 0, 1, due, func(int) bool {
				_, ok := listPods(reader, pressurePods)
				return ok
			})
		})
	}
	time.Sleep(time.Until(start.Add(pulseSecs * time.Second)))
	wg.Wait()
	out["elapsed_us"] = (time.Since(start) + time.Microsecond - 1).Microseconds()
	out["writes_us"], out["lists_us"] = writes, lists
	after, err := metrics.snapshot(leader, before)
	out["after"] = after
	if err != nil {
		return fmt.Errorf("after pulse: %w", err)
	}

	// Default Get is linearizable. Keep the audit outside both snapshots.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	got, err := conns[0].Get(ctx, "/registry/leases/kube-node-lease/", clientv3.WithPrefix())
	if err != nil {
		return fmt.Errorf("lease audit: %w", err)
	}
	if err := checkPulseAudit(got, rows, created, modified, writes); err != nil {
		return err
	}
	out["audited_keys"] = len(rows)
	return nil
}
