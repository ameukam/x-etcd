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
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

func TestGridDispatchBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Odd slots are due at 1, 3, 5 and 7 ms. Returning at 13 ms
		// expires slot 3 exactly, but the remaining slots can still start
		// after the nominal 8 ms window and finish after their deadlines.
		trace := make([]gridSample, 8)
		var called []int
		fail := errors.New("failed request")
		err := gridWorker(time.Now(), trace, 1, 2, 1000, func(i int) (time.Time, error) {
			called = append(called, i)
			switch i {
			case 1:
				time.Sleep(12 * time.Millisecond)
			case 5:
				time.Sleep(4*time.Millisecond - time.Nanosecond)
				return time.Now(), fail
			case 7:
				time.Sleep(2 * time.Nanosecond)
			}
			return time.Now(), nil
		})
		if !errors.Is(err, fail) || !slices.Equal(called, []int{1, 5, 7}) {
			t.Fatalf("calls %v, error %v", called, err)
		}
		if trace[3].arrival != 0 || trace[5].arrival != -1 || trace[7] != (gridSample{arrival: 10001, dispatch: 10000, rpc: 1}) {
			t.Fatalf("unexpected trace %+v", trace)
		}
	})
}

func TestGridAuditAcknowledgements(t *testing.T) {
	rows := []gridRow{{"a", "one", 2, 5}, {"b", "two", 2, 2}}
	got := &clientv3.GetResponse{
		Header: &pb.ResponseHeader{Revision: 5}, Count: 2,
		Kvs: []*mvccpb.KeyValue{
			{Key: []byte("a"), Value: []byte("one"), Version: 3, CreateRevision: 2, ModRevision: 5},
			{Key: []byte("b"), Value: []byte("two"), Version: 1, CreateRevision: 2, ModRevision: 2},
		},
	}
	trace := []gridSample{{arrival: 1}, {}, {arrival: 3}, {arrival: -1}}
	if err := gridCheck(got, rows, trace); err != nil {
		t.Fatal(err)
	}
	trace[2], trace[3] = trace[3], trace[2]
	if gridCheck(got, rows, trace) == nil {
		t.Fatal("accepted the correct total acknowledgements on the wrong keys")
	}
	trace[2], trace[3] = trace[3], trace[2]
	got.Kvs[0].ModRevision--
	if gridCheck(got, rows, trace) == nil {
		t.Fatal("accepted stale modification revision")
	}
	got.Kvs[0].ModRevision++
	got.Kvs[1].Value[0]++
	if gridCheck(got, rows, trace) == nil {
		t.Fatal("accepted corrupt value on an untouched key")
	}
}
