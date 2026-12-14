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
	"slices"
	"time"

	clientv3 "github.com/ameukam/x-etcd/internal/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var voters = []string{"10.219.97.2:2379", "10.219.97.3:2379", "10.219.97.4:2379"}

func renewIndex(c *clientv3.Client, out *observation) error {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	lease, err := c.Grant(ctx, 60)
	if err != nil {
		return err
	}
	if lease.ID == 0 || lease.TTL != 60 || lease.Error != "" {
		return errors.New("invalid lease grant")
	}
	var indexes [3]uint64
	var durations [32]int64
	var elapsed time.Duration
	for i := range indexes {
		st, err := c.Status(ctx, out.Leader)
		if err != nil {
			return err
		}
		if st.Header == nil || st.Leader != st.Header.MemberId || st.RaftTerm != out.Term || st.RaftAppliedIndex == 0 {
			return errors.New("leader or term changed")
		}
		indexes[i] = st.RaftAppliedIndex
		switch i {
		case 0:
			start := time.Now()
			for j := range durations {
				t := time.Now()
				r, err := c.KeepAliveOnce(ctx, lease.ID)
				durations[j] = gridUS(time.Since(t))
				if err != nil {
					return err
				}
				if r.ID != lease.ID || r.TTL != 60 {
					return fmt.Errorf("invalid renewal at %d", j)
				}
			}
			elapsed = time.Since(start)
		case 1:
			time.Sleep(elapsed)
		}
	}
	out.Result["indexes"], out.Result["samples_us"], out.Result["active_us"] = indexes, durations, gridUS(elapsed)
	_, err = c.Revoke(ctx, lease.ID)
	return err
}

// The sole live endpoint was the elected leader before the other two voters
// stopped. Do not retry the ambiguous write or wait for a new majority here.
func minority(ep string, out *observation) error {
	if !slices.Contains(voters, ep) {
		return errors.New("unexpected minority endpoint")
	}
	cli := dial(ep)
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 750*time.Millisecond)
	defer cancel()
	_, err := cli.Put(ctx, "/uncertain", "attempt")
	out.Result = map[string]any{"code": status.Code(err).String()}
	if err == nil {
		return errors.New("minority acknowledged write")
	}
	if status.Code(err) != codes.DeadlineExceeded && status.Code(err) != codes.Unavailable && !errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("unexpected minority outcome: %w", err)
	}
	return nil
}

func resolveMinority(clients []*clientv3.Client, out *observation) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var revision int64
	for i, cli := range clients {
		r, err := cli.Get(ctx, "/uncertain")
		if err != nil {
			return err
		}
		var observed int64
		if len(r.Kvs) != 0 {
			kv := r.Kvs[0]
			if len(r.Kvs) != 1 || string(kv.Value) != "attempt" || kv.Version != 1 || kv.CreateRevision != kv.ModRevision || kv.ModRevision <= 0 {
				return errors.New("ambiguous write corrupted or repeated")
			}
			observed = kv.ModRevision
		}
		if i > 0 && observed != revision {
			return errors.New("ambiguous write diverged across readers")
		}
		revision = observed
	}
	out.Result["uncertain"] = revision
	return nil
}
