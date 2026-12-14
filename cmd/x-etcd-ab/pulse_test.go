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
	"maps"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

func TestPulsePlan(t *testing.T) {
	base := map[string]string{"pulse": "A", "label": "local", "endpoints": "127.0.0.1:1000,127.0.0.1:2000,127.0.0.1:3000"}
	for _, tc := range []struct {
		cell          string
		writers, rate int
	}{{"A", 32, 0}, {"B", 256, 0}, {"C", 32, 10}, {"D", 256, 10}} {
		base["pulse"] = tc.cell
		p, eps, ok := pulsePlan(base, 4)
		if !ok || len(eps) != 3 || p.writers != tc.writers || p.listRate != tc.rate {
			t.Fatalf("%s: %+v %v", tc.cell, p, eps)
		}
	}
	for k, v := range map[string]string{
		"label": " ", "pulse": "d", "headroom": "normal", "writers": "256", "smoke": "false",
		"pressure-rate": "0", "endpoints": "127.0.0.1:1000,127.0.0.1:2000,127.0.0.2:1000",
	} {
		flags := maps.Clone(base)
		flags[k] = v
		if _, _, ok := pulsePlan(flags, 4); ok {
			t.Errorf("accepted %s=%q", k, v)
		}
	}
	if _, _, ok := pulsePlan(base, 3); ok {
		t.Fatal("accepted incorrect GOMAXPROCS")
	}
}

func TestPulseBoundaries(t *testing.T) {
	for slot, want := range map[int]time.Duration{
		0: 0, 999: 1998 * time.Millisecond, 1000: 2 * time.Second,
		1001: 2*time.Second + 153846*time.Nanosecond, 130999: 22*time.Second - 153847*time.Nanosecond,
		131000: 22 * time.Second, 131001: 22002 * time.Millisecond, 133499: 26998 * time.Millisecond,
		133500: 27 * time.Second,
	} {
		if got := pulseWriteDue(slot); got != want {
			t.Errorf("slot %d: got %v, want %v", slot, got, want)
		}
	}
}

func TestPulseLateResponses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// At slot 2's exact due time slot 1 must be missed. The final
		// response arrives after the window, but is still a success.
		trace := make([]int64, 4)
		pulseWorker(time.Now(), trace, 0, 1, pulseWriteDue, func(i int) bool {
			switch i {
			case 0:
				time.Sleep(4 * time.Millisecond)
			case 2:
				return false
			case 3:
				time.Sleep(3*time.Millisecond + time.Nanosecond)
			}
			return true
		})
		if !slices.Equal(trace, []int64{4000, 0, -1, 3001}) {
			t.Fatalf("unexpected trace %v", trace)
		}
	})
}

func TestPulseStripeAcrossDownshift(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// At 22.010s this writer's last plateau slot is still eligible:
		// its next slot is 16 slots into the slow phase at 22.032s.
		const first = pulseDown - 16
		trace := make([]int64, pulseDown+17)
		start := time.Now().Add(-22010 * time.Millisecond)
		pulseWorker(start, trace, first, 32, pulseWriteDue, func(i int) bool {
			time.Sleep(24 * time.Millisecond)
			return true
		})
		// Returning exactly at this shortened trace's end (22.034s)
		// excludes its final slot even though the next stripe is later.
		if trace[first] != 36462 || trace[first+32] != 0 {
			t.Fatalf("cross-phase slots: %d, %d", trace[first], trace[first+32])
		}
	})
}

func TestPulseAudit(t *testing.T) {
	rows := []pilotPod{{"a", "one"}, {"b", "two"}}
	kv := &mvccpb.KeyValue{Key: []byte("a"), Value: []byte("one"), Version: 3, CreateRevision: 2, ModRevision: 5}
	got := &clientv3.GetResponse{Count: 2, Kvs: []*mvccpb.KeyValue{
		kv, {Key: []byte("b"), Value: []byte("two"), Version: 1, CreateRevision: 3, ModRevision: 3},
	}}
	trace := []int64{1, 0, 4, -1}
	check := func() error {
		return checkPulseAudit(got, rows, []int64{2, 3}, []int64{5, 3}, trace)
	}
	if err := check(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(){
		"version":       func() { kv.Version++ },
		"create":        func() { kv.CreateRevision++ },
		"mod":           func() { kv.ModRevision++ },
		"value":         func() { kv.Value[0]++ },
		"count":         func() { got.Count++ },
		"missing ack":   func() { trace[2] = -1 },
		"misplaced ack": func() { trace[2], trace[3] = trace[3], trace[2] },
	} {
		change()
		if err := check(); err == nil {
			t.Errorf("accepted incorrect %s", name)
		}
		kv.Version, kv.CreateRevision, kv.ModRevision, kv.Value[0] = 3, 2, 5, 'o'
		got.Count, trace[2], trace[3] = 2, 4, -1
	}
}
