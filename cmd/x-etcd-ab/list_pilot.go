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
	"os"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

const (
	pilotPrefix  = "/registry/pods/default/"
	pilotKeys    = 64
	pilotWarmup  = 64
	pilotSamples = 1000
)

type pilotPod struct{ key, value string }

func checkPilotList(got *clientv3.GetResponse, seed *pb.ResponseHeader, pods []pilotPod) error {
	if got.Header == nil || *got.Header != *seed {
		return fmt.Errorf("cluster, member, term or revision changed: seed=%+v read=%+v", seed, got.Header)
	}
	if got.More || got.Count != int64(len(pods)) || len(got.Kvs) != len(pods) {
		return fmt.Errorf("incomplete LIST: count=%d returned=%d more=%t", got.Count, len(got.Kvs), got.More)
	}
	for i, kv := range got.Kvs {
		if kv == nil || string(kv.Key) != pods[i].key || string(kv.Value) != pods[i].value ||
			kv.Version != 1 || kv.CreateRevision != seed.Revision || kv.ModRevision != seed.Revision || kv.Lease != 0 {
			return fmt.Errorf("unexpected key, value or metadata at position %d", i)
		}
	}
	return nil
}

// runListPilot excludes the timed writes in the full suite. Every cluster
// starts with exactly one application transaction and the same ordered data.
func runListPilot(label, leader, follower string, endpoints []string) error {
	cli := makeClient(leader)
	defer cli.Close()
	var pods [pilotKeys]pilotPod
	var puts [pilotKeys]clientv3.Op
	var absent [pilotKeys]clientv3.Cmp
	digest := sha256.New()
	valueBytes := 0
	for i := range pods {
		key := fmt.Sprintf("%spod-%05d", pilotPrefix, i)
		value := realisticPodJSON(uint64(50000+i), 2048)
		pods[i] = pilotPod{key, value}
		puts[i] = clientv3.OpPut(key, value)
		absent[i] = clientv3.Compare(clientv3.Version(key), "=", int64(0))
		valueBytes += len(value)
		fmt.Fprintf(digest, "%d:%s%d:%s", len(key), key, len(value), value)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	seed, err := cli.Txn(ctx).If(absent[:]...).Then(puts[:]...).Commit()
	cancel()
	if err != nil {
		return fmt.Errorf("seed LIST pilot: %w", err)
	}
	if !seed.Succeeded || seed.Header == nil || seed.Header.Revision <= 0 {
		return fmt.Errorf("expected a fresh cluster and a committed seed transaction")
	}

	samples := make([]float64, pilotSamples)
	var start time.Time
	for i := -pilotWarmup; i < pilotSamples; i++ {
		if i == 0 {
			start = time.Now()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		t0 := time.Now()
		resp, err := cli.Get(ctx, pilotPrefix, clientv3.WithPrefix())
		elapsed := time.Since(t0)
		cancel()
		if err != nil {
			return fmt.Errorf("LIST %d: %w", i, err)
		}
		if err := checkPilotList(resp, seed.Header, pods[:]); err != nil {
			return fmt.Errorf("LIST %d: %w", i, err)
		}
		if i >= 0 {
			samples[i] = float64(elapsed) / 1e6
		}
	}
	result := idleListResult(samples, pilotSamples, time.Since(start))
	result.Name = "W4_IsolatedList"
	return json.NewEncoder(os.Stdout).Encode(map[string]any{
		"label": label, "leader": leader, "follower": follower, "endpoints": endpoints,
		"valid": result.valid(), "workloads": []WorkloadResult{result},
		"config": map[string]any{
			"profile": "list-pilot-v1", "percentile": "nearest_rank", "smoke": false,
			"list_keys": pilotKeys, "warmup": pilotWarmup, "w4_samples": pilotSamples,
			"value_bytes": valueBytes, "dataset_sha256": fmt.Sprintf("%x", digest.Sum(nil)),
		},
	})
}
