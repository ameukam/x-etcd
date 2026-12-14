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
	"slices"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

func TestSizeReads(t *testing.T) {
	rows := []sizeRow{{"a", "one", 2, 2, 1}, {"b", "new", 3, 5, 3}}
	read := func() *clientv3.GetResponse {
		return &clientv3.GetResponse{Header: &pb.ResponseHeader{Revision: 5}, Count: 2, Kvs: []*mvccpb.KeyValue{
			{Key: []byte("a"), Value: []byte("one"), CreateRevision: 2, ModRevision: 2, Version: 1},
			{Key: []byte("b"), Value: []byte("new"), CreateRevision: 3, ModRevision: 5, Version: 3},
		}}
	}
	if err := sizeCheckRead(read(), rows, 5); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*clientv3.GetResponse){
		"stale":     func(r *clientv3.GetResponse) { r.Header.Revision-- },
		"count":     func(r *clientv3.GetResponse) { r.Count-- },
		"partial":   func(r *clientv3.GetResponse) { r.More = true },
		"missing":   func(r *clientv3.GetResponse) { r.Kvs = r.Kvs[:1] },
		"duplicate": func(r *clientv3.GetResponse) { r.Kvs[1] = r.Kvs[0] },
		"value":     func(r *clientv3.GetResponse) { r.Kvs[1].Value = []byte("old") },
		"create":    func(r *clientv3.GetResponse) { r.Kvs[1].CreateRevision++ },
		"mod":       func(r *clientv3.GetResponse) { r.Kvs[1].ModRevision-- },
		"version":   func(r *clientv3.GetResponse) { r.Kvs[1].Version-- },
		"lease":     func(r *clientv3.GetResponse) { r.Kvs[1].Lease = 9 },
	} {
		r := read()
		change(r)
		if err := sizeCheckRead(r, rows, 5); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestSizeTxn(t *testing.T) {
	put := &pb.ResponseOp{Response: &pb.ResponseOp_ResponsePut{ResponsePut: &pb.PutResponse{}}}
	r := &clientv3.TxnResponse{Succeeded: true, Header: &pb.ResponseHeader{Revision: 7}, Responses: []*pb.ResponseOp{put}}
	if err := sizeCheckTxn(r, 7); err != nil {
		t.Fatal(err)
	}
	if err := sizeCheckTxn(r, 8); err == nil {
		t.Error("accepted a stale acknowledgement")
	}
	r.Succeeded = false
	if err := sizeCheckTxn(r, 7); err == nil {
		t.Error("accepted a failed compare")
	}
	r.Succeeded = true
	get := &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{ResponseRange: &pb.RangeResponse{}}}
	for _, ops := range [][]*pb.ResponseOp{nil, {put, put}, {get}} {
		r.Responses = ops
		if err := sizeCheckTxn(r, 7); err == nil {
			t.Errorf("accepted invalid put responses %v", ops)
		}
	}
}

func TestSizeWatch(t *testing.T) {
	row := sizeRow{"k", "now", 3, 5, 3}
	event := &clientv3.Event{Type: clientv3.EventTypePut, Kv: &mvccpb.KeyValue{
		Key: []byte("k"), Value: []byte("now"), CreateRevision: 3, ModRevision: 5, Version: 3,
	}}
	deleted := &clientv3.Event{Type: clientv3.EventTypeDelete, Kv: event.Kv}
	valid := clientv3.WatchResponse{Header: pb.ResponseHeader{Revision: 5}, Events: []*clientv3.Event{event}}
	if err := sizeCheckWatch(valid, row); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*clientv3.WatchResponse){
		"canceled":  func(r *clientv3.WatchResponse) { r.Canceled = true },
		"compacted": func(r *clientv3.WatchResponse) { r.CompactRevision = 4 },
		"duplicate": func(r *clientv3.WatchResponse) { r.Events = []*clientv3.Event{event, event} },
		"missing":   func(r *clientv3.WatchResponse) { r.Events = nil },
		"delete":    func(r *clientv3.WatchResponse) { r.Events = []*clientv3.Event{deleted} },
		"stale":     func(r *clientv3.WatchResponse) { r.Header.Revision-- },
	} {
		r := valid
		change(&r)
		if err := sizeCheckWatch(r, row); err == nil {
			t.Errorf("accepted %s event", name)
		}
	}
	event.Kv.ModRevision--
	if err := sizeCheckWatch(valid, row); err == nil {
		t.Error("accepted prior revision with current header")
	}
}

func TestSizeWatchReceiptBeforeAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		watch := make(chan clientv3.WatchResponse)
		receipts := make(chan sizeReceipt)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go sizeReceive(ctx, watch, receipts)
		start := time.Now()
		time.Sleep(time.Microsecond + 1)
		watch <- clientv3.WatchResponse{}
		close(watch)
		synctest.Wait()
		time.Sleep(3 * time.Millisecond)
		if us := sizeUS((<-receipts).at.Sub(start)); us != 2 {
			t.Fatalf("watch receipt delayed until acknowledgement: %d us", us)
		}
		if _, ok := <-receipts; ok {
			t.Error("extra receipt after stream close")
		}
	})
}

func TestSizePartialResults(t *testing.T) {
	s := sizeTrace{bytes: 18 * 256, samples: map[string][]int64{"txn": {9, 3}, "watch": {7}}}
	got := s.result()
	if got["bytes"] != int64(18*256) || got["txn_us"].(map[string]int64)["n"] != 2 || got["watch_us"].(map[string]int64)["n"] != 1 {
		t.Fatalf("lost committed bytes or unpaired Txn: %v", got)
	}
	if !slices.Equal(got["samples_us"].(map[string][]int64)["txn"], []int64{9, 3}) {
		t.Fatalf("sort lost call order: %v", got)
	}
}
