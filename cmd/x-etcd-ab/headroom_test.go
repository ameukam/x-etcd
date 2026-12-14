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
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestHeadroomSchedulerSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, writers := range []int{32, 256} {
			// An uneven final round must still dispatch exactly once per slot.
			p := mixedPlan{stage: "scheduler", writers: writers, rate: 513, window: time.Second}
			got := runScheduler("local", p)
			if got.Offered != 513 || got.Dispatched != 513 || got.Missed != 0 || got.MaxLagMs != 0 {
				t.Fatalf("%d writers: %+v", writers, got)
			}
		}
	})
}

func TestHeadroomPlan(t *testing.T) {
	base := map[string]string{"headroom": "long", "writers": "256", "label": "local", "endpoints": "127.0.0.1:1000,127.0.0.1:2000,127.0.0.1:3000"}
	if p, _, ok := headroomPlan(base, 4); !ok || p.slots() != 195000 || p.writers != 256 {
		t.Fatalf("long plan: %+v", p)
	}
	for key, value := range map[string]string{
		"headroom": "scheduler", "writers": "32", "label": " ", "smoke": "false",
		"pressure-rate": "0", "list-pilot": "false", "w5-write-rate": "6500",
	} {
		flags := maps.Clone(base)
		flags[key] = value
		if _, _, ok := headroomPlan(flags, 4); ok {
			t.Errorf("accepted %s=%q", key, value)
		}
	}
	for _, last := range []string{"127.0.0.1:1000", "127.0.0.1:65534", "192.0.2.1:3000", "localhost:3000"} {
		flags := maps.Clone(base)
		flags["endpoints"] = "127.0.0.1:1000,127.0.0.1:2000," + last
		if _, _, ok := headroomPlan(flags, 4); ok {
			t.Errorf("accepted %s", last)
		}
	}
	if _, _, ok := headroomPlan(base, 3); ok {
		t.Fatal("accepted incorrect GOMAXPROCS")
	}
	base["headroom"], base["endpoints"], base["writers"] = "memory", "127.0.0.1:1000", "32"
	if p, eps, ok := headroomPlan(base, 4); !ok || len(eps) != 1 || p.slots() != 65000 {
		t.Fatalf("memory plan: %+v %v", p, eps)
	}
}

const leaderMetrics = `# TYPE etcd_server_is_leader gauge
etcd_server_is_leader 1
etcd_server_leader_changes_seen_total 2
etcd_server_proposals_failed_total 0
etcd_disk_wal_fsync_duration_seconds_count 20
etcd_disk_wal_fsync_duration_seconds_sum 0.125
unrelated{label="value"} 3
`

func TestHeadroomTelemetry(t *testing.T) {
	const extra = "headroom_sync_ns 42\n"
	got, err := readCounters(strings.NewReader(leaderMetrics+extra), true)
	if err != nil || len(got) != 6 || got["headroom_sync_ns"] != 42 || got["etcd_disk_wal_fsync_duration_seconds_sum"] != 0.125 {
		t.Fatalf("diagnostic metrics: %v, %v", got, err)
	}
	for _, bad := range []string{"", extra + extra, "headroom_sync_ns", "headroom_sync_ns -1", "headroom_sync_ns NaN", "headroom_sync_ns +Inf", "headroom_sync_ns 2 junk", "headroom_sync_ns{a=\"b\"} 3"} {
		if _, err := readCounters(strings.NewReader(leaderMetrics+bad), true); err == nil {
			t.Errorf("accepted diagnostic counters %q", bad)
		}
	}
	if _, err := readCounters(strings.NewReader(leaderMetrics+extra), false); err == nil {
		t.Fatal("accepted instrumented normal build")
	}
	if _, err := readCounters(strings.NewReader(strings.ReplaceAll(leaderMetrics, "etcd_server_is_leader", "missing")), false); err == nil {
		t.Fatal("accepted missing election gauge")
	}
}

func TestHeadroomStableLeader(t *testing.T) {
	m := telemetry{endpoints: []string{"a", "b", "c"}}
	before := []counters{
		{isLeader: 0, leaderChanges: 1, "headroom_sync_ns": 10},
		{isLeader: 1, leaderChanges: 2, "headroom_sync_ns": 20},
		{isLeader: 0, leaderChanges: 1, "headroom_sync_ns": 30},
	}
	if err := m.validate("b", nil, before); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func([]counters){
		"no leader":     func(v []counters) { v[1][isLeader] = 0 },
		"two leaders":   func(v []counters) { v[2][isLeader] = 1 },
		"new leader":    func(v []counters) { v[0][isLeader], v[1][isLeader] = 1, 0 },
		"re-election":   func(v []counters) { v[2][leaderChanges]++ },
		"counter reset": func(v []counters) { v[0]["headroom_sync_ns"] = 0 },
		"missing probe": func(v []counters) { delete(v[1], "headroom_sync_ns") },
	} {
		after := []counters{maps.Clone(before[0]), maps.Clone(before[1]), maps.Clone(before[2])}
		after[1]["headroom_sync_ns"]++
		if err := m.validate("b", before, after); err != nil {
			t.Fatal(err)
		}
		change(after)
		if err := m.validate("b", before, after); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}
