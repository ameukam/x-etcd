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
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/netip"
	"os"
	"runtime"
	"strings"
	"time"

	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

const (
	pressureLeases = 1024
	pressurePods   = 128
	pressureWindow = 10 * time.Second
	pressureBatch  = 64
)

func pressureConfigOK(rate int, eps []string) bool {
	switch rate {
	case 1000, 3250, 6500, 9000:
	default:
		return false
	}
	if len(eps) != 3 || runtime.GOMAXPROCS(0) != 4 {
		return false
	}
	seen := make(map[netip.AddrPort]bool)
	for _, ep := range eps {
		addr, err := netip.ParseAddrPort(ep)
		if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 || seen[addr] {
			return false
		}
		seen[addr] = true
	}
	return true
}

func checkPressureSeed(got *clientv3.GetResponse, rows []pilotPod, revs []int64) error {
	if got.More || got.Count != int64(len(rows)) || len(got.Kvs) != len(rows) {
		return fmt.Errorf("unexpected seed count=%d returned=%d more=%t", got.Count, len(got.Kvs), got.More)
	}
	for i, kv := range got.Kvs {
		if kv == nil || string(kv.Key) != rows[i].key || string(kv.Value) != rows[i].value ||
			kv.Version != 1 || kv.CreateRevision != revs[i] || kv.ModRevision != revs[i] || kv.Lease != 0 {
			return fmt.Errorf("unexpected key, value or revision at %s", rows[i].key)
		}
	}
	return nil
}

func pressureSnapshot(cli *clientv3.Client) (*clientv3.GetResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return cli.Get(ctx, "", clientv3.WithFromKey())
}

func runPressure(label, leader, follower string, endpoints []string, plan mixedPlan) error {
	conns := make([]*clientv3.Client, 8)
	defer closeAll(conns)
	for i := range conns {
		conns[i] = makeClient(leader)
	}
	cli := conns[0]
	initial, err := pressureSnapshot(cli)
	if err != nil {
		return fmt.Errorf("initial range: %w", err)
	}
	if err := checkPressureSeed(initial, nil, nil); err != nil {
		return fmt.Errorf("expected fresh cluster: %w", err)
	}

	value := strings.Repeat("L", 256)
	rows := make([]pilotPod, pressureLeases+pressurePods)
	for i := range pressureLeases {
		rows[i] = pilotPod{fmt.Sprintf("/registry/leases/kube-node-lease/node-%04d", i), value}
	}
	for i := range pressurePods {
		// Leave room for the last complete container, then pad with JSON whitespace.
		pod := fmt.Sprintf("%-2048s", realisticPodJSON(uint64(50000+i), 1800))
		if len(pod) != 2048 {
			return fmt.Errorf("pod %d: unexpected length %d", i, len(pod))
		}
		rows[pressureLeases+i] = pilotPod{fmt.Sprintf("%spod-%05d", pilotPrefix, i), pod}
	}
	digest := sha256.New()
	revs := make([]int64, len(rows))
	for start := 0; start < len(rows); start += pressureBatch {
		var puts [pressureBatch]clientv3.Op
		for j, row := range rows[start : start+pressureBatch] {
			fmt.Fprintf(digest, "%d:%s%d:%s", len(row.key), row.key, len(row.value), row.value)
			puts[j] = clientv3.OpPut(row.key, row.value)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		seed, err := cli.Txn(ctx).Then(puts[:]...).Commit()
		cancel()
		if err != nil {
			return fmt.Errorf("seed offset %d: %w", start, err)
		}
		if !seed.Succeeded || seed.Header == nil || seed.Header.Revision <= 0 {
			return fmt.Errorf("invalid seed response at offset %d", start)
		}
		for j := range puts {
			revs[start+j] = seed.Header.Revision
		}
	}
	seeded, err := pressureSnapshot(cli)
	if err != nil {
		return fmt.Errorf("seed range: %w", err)
	}
	if err := checkPressureSeed(seeded, rows, revs); err != nil {
		return err
	}
	config := map[string]any{
		"gomaxprocs": runtime.GOMAXPROCS(0), "initial_keys": initial.Count, "seeded_keys": seeded.Count,
		"seed_batch": pressureBatch, "dataset_sha256": fmt.Sprintf("%x", digest.Sum(nil)),
		"lease_keys": pressureLeases, "lease_value_bytes": len(value),
		"list_keys": pressurePods, "pod_value_bytes": len(rows[pressureLeases].value),
		"write_connections": len(conns),
	}
	out := map[string]any{
		"label": label, "leader": leader, "follower": follower, "endpoints": endpoints, "config": config,
	}
	if plan.stage == "pulse" {
		config["profile"], config["writers"], config["list_rate"] = "pulse-v1", plan.writers, plan.listRate
		return runPulse(leader, endpoints, conns, rows[:pressureLeases], revs[:pressureLeases], plan, out)
	}
	profile := "lease-pressure-v1"
	var metrics *telemetry
	if plan.stage != "" {
		profile = "headroom-v1"
		if plan.stage != "memory" {
			metrics = &telemetry{endpoints: endpoints, diagnostic: plan.stage != "normal"}
		}
	}
	w, l, err := runMixed(leader, conns, revs[:pressureLeases], pressurePods, plan, value, metrics)
	if err != nil {
		return err
	}
	// Missed arrivals are evidence, not a reason to truncate the schedule.
	out["valid"], out["workloads"] = w.valid() && l.valid(), []WorkloadResult{w, l}
	config["profile"], config["percentile"], config["sample_order"] = profile, "nearest_rank", "ascending"
	config["w5_write_rate"], config["w5_window_sec"] = plan.rate, plan.window.Seconds()
	config["w5_write_workers"], config["w5_list_workers"] = plan.writers, listWorkers
	if plan.stage != "" {
		out["stage"] = plan.stage
	}
	if metrics != nil {
		out["before"], out["after"] = metrics.before, metrics.after
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}
