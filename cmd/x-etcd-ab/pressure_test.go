// Copyright (c) 2026 Arnaud Meukam. All rights reserved.
// Proprietary license: see LICENSE in the repository root.

package main

import (
	"slices"
	"testing"
	"time"

	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

func TestPressureSeedRejectsWrongRevision(t *testing.T) {
	rows := []pilotPod{{"a", "one"}, {"b", "two"}}
	r := &clientv3.GetResponse{Count: 2, Kvs: []*mvccpb.KeyValue{
		{Key: []byte("a"), Value: []byte("one"), Version: 1, CreateRevision: 2, ModRevision: 2},
		{Key: []byte("b"), Value: []byte("two"), Version: 1, CreateRevision: 3, ModRevision: 3},
	}}
	if err := checkPressureSeed(r, rows, []int64{2, 3}); err != nil {
		t.Fatal(err)
	}
	if err := checkPressureSeed(r, rows, []int64{3, 3}); err == nil {
		t.Fatal("accepted the last batch revision for an earlier key")
	}
	r.Kvs[1] = r.Kvs[0]
	if err := checkPressureSeed(r, rows, []int64{2, 2}); err == nil {
		t.Fatal("duplicate masked missing key")
	}
}

func TestPressureOverloadDrain(t *testing.T) {
	writes := []arrivalStats{{listStats: listStats{lats: []float64{9, 1}}, overload: 2}}
	lists := []listStats{{lats: []float64{4}}, {lats: []float64{2}}}
	w, l := mixedResults(writes, lists, 4, time.Second, 2*time.Second)
	if w.valid() || w.Overload != 2 || w.Attempts != 2 || w.Errors != 0 || !l.valid() ||
		w.OpsSec != 1 || l.OpsSec != 1 || !slices.Equal(w.SamplesMs, []float64{1, 9}) || !slices.Equal(l.SamplesMs, []float64{2, 4}) {
		t.Fatalf("lost misses, drain or successful samples: %+v %+v", w, l)
	}
}
