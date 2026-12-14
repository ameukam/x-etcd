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

package k8sconformance

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/etcd3"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
)

// Each direct child has its own process, data directory and client. Some
// upstream functions run parallel subtests, so use Cleanup, not defer, here.
func TestUpstreamStorageSuite(t *testing.T) {
	bin := storeBinary(t)
	fresh := func(t *testing.T) (context.Context, *wrapStore, *clientv3.Client) {
		t.Helper()
		client := startClient(t, bin)
		compactor := etcd3.StartCompactorPerEndpoint(client.Client, 0)
		t.Cleanup(compactor.Stop)
		store := newPodStore(t, client, compactor)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		t.Cleanup(cancel)
		return ctx, store, client.Client
	}
	standard := func(name string, run func(context.Context, *testing.T, storage.Interface)) {
		t.Run(name, func(t *testing.T) {
			ctx, store, _ := fresh(t)
			run(ctx, t, store)
		})
	}
	t.Run("RunTestCreate", func(t *testing.T) {
		ctx, store, cli := fresh(t)
		storagetesting.RunTestCreate(ctx, t, store, checkStoredKey(cli, "/registry"))
	})
	standard("RunTestCreateWithKeyExist", storagetesting.RunTestCreateWithKeyExist)
	standard("RunTestCreateWithTTL", storagetesting.RunTestCreateWithTTL)
	standard("RunTestGet", storagetesting.RunTestGet)
	standard("RunTestConditionalDelete", storagetesting.RunTestConditionalDelete)
	standard("RunTestPreconditionalDeleteWithOnlySuggestionPass", storagetesting.RunTestPreconditionalDeleteWithOnlySuggestionPass)
	standard("RunTestDeleteWithConflict", storagetesting.RunTestDeleteWithConflict)
	t.Run("RunTestList", func(t *testing.T) {
		ctx, store, cli := fresh(t)
		// No watch cache, so there are no cache-to-etcd calls to record.
		storagetesting.RunTestList(ctx, t, store, compactStore(store, cli), false, nil)
	})
	standard("RunTestListPaging", storagetesting.RunTestListPaging)
	t.Run("RunTestListContinuation", func(t *testing.T) {
		ctx, store, _ := fresh(t)
		storagetesting.RunTestListContinuation(ctx, t, store, checkPageReads(store))
	})
	t.Run("RunTestListContinuationWithFilter", func(t *testing.T) {
		ctx, store, _ := fresh(t)
		storagetesting.RunTestListContinuationWithFilter(ctx, t, store, checkPageReads(store))
	})
	t.Run("RunTestListInconsistentContinuation", func(t *testing.T) {
		ctx, store, cli := fresh(t)
		storagetesting.RunTestListInconsistentContinuation(ctx, t, store, compactStore(store, cli))
	})
	t.Run("RunTestListResourceVersionMatch", func(t *testing.T) {
		ctx, store, _ := fresh(t)
		storagetesting.RunTestListResourceVersionMatch(ctx, t, store)
	})
	t.Run("RunTestCompactRevision", func(t *testing.T) {
		ctx, store, cli := fresh(t)
		storagetesting.RunTestCompactRevision(ctx, t, store, increaseRevision(cli), compactStore(store, cli))
	})
	t.Run("RunTestWatchFromZero", func(t *testing.T) {
		ctx, store, cli := fresh(t)
		storagetesting.RunTestWatchFromZero(ctx, t, store, compactStore(store, cli))
	})
	standard("RunTestWatchFromNonZero", storagetesting.RunTestWatchFromNonZero)
	standard("RunTestWatchDeleteEventObjectHaveLatestRV", storagetesting.RunTestWatchDeleteEventObjectHaveLatestRV)
	standard("RunWatchSemanticInitialEventsExtended", storagetesting.RunWatchSemanticInitialEventsExtended)
	t.Run("WatchProgressResume", func(t *testing.T) {
		ctx, store, cli := fresh(t)
		watchProgressResume(ctx, t, store, cli)
	})
	t.Run("ClientRevisionHistory", func(t *testing.T) {
		ctx, _, cli := fresh(t)
		clientRevisionHistory(ctx, t, cli)
	})
	t.Run("ClientLease", func(t *testing.T) {
		ctx, _, cli := fresh(t)
		clientLease(ctx, t, cli)
	})
}

func checkPageReads(store *wrapStore) storagetesting.CallsValidation {
	tr := store.mt.tr.(*storagetesting.PrefixTransformer)
	return func(t *testing.T, pageSize, processed uint64) {
		t.Helper()
		if n := tr.GetReadsAndReset(); n != processed {
			t.Fatalf("page size %d decoded %d objects, want %d", pageSize, n, processed)
		}
	}
}

func increaseRevision(cli *clientv3.Client) storagetesting.IncreaseRVFunc {
	return func(ctx context.Context, t *testing.T) int64 {
		t.Helper()
		resp, err := cli.Put(ctx, "/other", "advance")
		if err != nil {
			t.Fatal(err)
		}
		return resp.Header.Revision
	}
}

// Each case compacts once. Use Kubernetes' marker-key CAS and require the
// independent compactor observer to catch up, not just a successful Compact RPC.
func compactStore(store storage.Interface, cli *clientv3.Client) storagetesting.Compaction {
	return func(ctx context.Context, t *testing.T, resourceVersion string) {
		t.Helper()
		rv, err := strconv.ParseInt(resourceVersion, 10, 64)
		if err != nil || rv <= 0 {
			t.Fatalf("invalid compaction revision %q", resourceVersion)
		}
		version, _, compacted, err := etcd3.Compact(ctx, cli, 0, rv)
		if err != nil || version != 1 || compacted != rv {
			t.Fatalf("compact %d: marker version %d, compacted %d, err %v", rv, version, compacted, err)
		}
		err = wait.PollUntilContextCancel(ctx, 25*time.Millisecond, true, func(context.Context) (bool, error) {
			return store.CompactRevision() == rv, nil
		})
		if err != nil {
			t.Fatalf("waiting for compact revision %d, observed %d: %v", rv, store.CompactRevision(), err)
		}
	}
}

func watchProgressResume(ctx context.Context, t *testing.T, store storage.Interface, cli *clientv3.Client) {
	const key = "/pods/default/probe"
	start := func(rv string) watch.Interface {
		t.Helper()
		w, err := store.Watch(ctx, key, storage.ListOptions{ResourceVersion: rv, Predicate: storage.Everything, ProgressNotify: true})
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	expect := func(w watch.Interface, typ watch.EventType, want *example.Pod) {
		t.Helper()
		select {
		case event, ok := <-w.ResultChan():
			if !ok || event.Type != typ || !reflect.DeepEqual(event.Object, want) {
				t.Fatalf("got %s %#v, want %s %#v", event.Type, event.Object, typ, want)
			}
		case <-ctx.Done():
			t.Fatalf("waiting for %s at %s: %v", typ, want.ResourceVersion, ctx.Err())
		}
	}
	advance := increaseRevision(cli)
	w := start(strconv.FormatInt(advance(ctx, t), 10))
	input := &example.Pod{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: "default", UID: "first"}}
	created := &example.Pod{}
	if err := store.Create(ctx, key, input, created, 0); err != nil {
		t.Fatal(err)
	}
	// Receive a real event before requesting progress: Watch returns before
	// the backing stream is necessarily registered. Advance outside its key.
	expect(w, watch.Added, created)
	rv := strconv.FormatInt(advance(ctx, t), 10)
	if err := store.RequestWatchProgress(ctx); err != nil {
		t.Fatal(err)
	}
	expect(w, watch.Bookmark, &example.Pod{ObjectMeta: metav1.ObjectMeta{ResourceVersion: rv}})
	w.Stop()

	deleted := &example.Pod{}
	if err := store.Delete(ctx, key, deleted, nil, storage.ValidateAllObjectFunc, nil, storage.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	input.UID = "second"
	recreated := &example.Pod{}
	if err := store.Create(ctx, key, input, recreated, 0); err != nil {
		t.Fatal(err)
	}
	resumed := start(rv)
	defer resumed.Stop()
	expect(resumed, watch.Deleted, deleted)
	expect(resumed, watch.Added, recreated)
}

func clientRevisionHistory(ctx context.Context, t *testing.T, cli *clientv3.Client) {
	const key = "/history/probe"
	first, err := cli.Put(ctx, key, "first")
	if err != nil {
		t.Fatal(err)
	}
	del, err := cli.Delete(ctx, key)
	if err != nil || del.Deleted != 1 {
		t.Fatalf("delete: %v, %v", del, err)
	}
	last, err := cli.Put(ctx, key, "last")
	if err != nil {
		t.Fatal(err)
	}
	a, b, c := first.Header.Revision, del.Header.Revision, last.Header.Revision
	if a <= 0 || b != a+1 || c != b+1 {
		t.Fatalf("unexpected isolated write revisions: %d %d %d", a, b, c)
	}
	check := func(rv int64, value string) {
		t.Helper()
		resp, err := cli.Get(ctx, key, clientv3.WithRev(rv))
		if err != nil {
			t.Fatal(err)
		}
		if value == "" {
			if resp.Count != 0 || len(resp.Kvs) != 0 {
				t.Fatalf("key present at deletion revision %d: %v", rv, resp)
			}
			return
		}
		if resp.Count != 1 || len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != value ||
			resp.Kvs[0].CreateRevision != rv || resp.Kvs[0].ModRevision != rv || resp.Kvs[0].Version != 1 {
			t.Fatalf("want fresh %q at revision %d, got %v", value, rv, resp)
		}
	}
	check(a, "first")
	check(b, "")
	if _, err := cli.Get(ctx, key, clientv3.WithRev(c+1)); !errors.Is(err, rpctypes.ErrFutureRev) {
		t.Fatalf("future read: %v", err)
	}
	if _, err := cli.Compact(ctx, b); err != nil {
		t.Fatal(err)
	}
	if _, err := cli.Get(ctx, key, clientv3.WithRev(a)); !errors.Is(err, rpctypes.ErrCompacted) {
		t.Fatalf("compacted read: %v", err)
	}
	check(b, "")
	check(c, "last")
	resp := <-cli.Watch(ctx, key, clientv3.WithRev(a))
	if !resp.Canceled || resp.CompactRevision != b || !errors.Is(resp.Err(), rpctypes.ErrCompacted) {
		t.Fatalf("watch from %d across compaction %d: %+v, %v", a, b, resp, resp.Err())
	}
}

func clientLease(ctx context.Context, t *testing.T, cli *clientv3.Client) {
	const key = "/lease/probe"
	lease, err := cli.Grant(ctx, 30)
	if err != nil || lease.ID == 0 {
		t.Fatalf("grant: %v, %v", lease, err)
	}
	if _, err := cli.Put(ctx, key, "temporary", clientv3.WithLease(lease.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := cli.Put(ctx, key+"-neighbor", "persistent"); err != nil {
		t.Fatal(err)
	}
	ttl, err := cli.TimeToLive(ctx, lease.ID, clientv3.WithAttachedKeys())
	if err != nil || ttl.ID != lease.ID || ttl.TTL <= 0 || len(ttl.Keys) != 1 || string(ttl.Keys[0]) != key {
		t.Fatalf("attached keys: %v, %v", ttl, err)
	}
	keep, err := cli.KeepAliveOnce(ctx, lease.ID)
	if err != nil || keep.ID != lease.ID || keep.TTL <= 0 {
		t.Fatalf("keepalive: %v, %v", keep, err)
	}
	if _, err := cli.Revoke(ctx, lease.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := cli.Put(ctx, key, "invalid", clientv3.WithLease(lease.ID)); !errors.Is(err, rpctypes.ErrLeaseNotFound) {
		t.Fatalf("attach revoked lease: %v", err)
	}
	resp, err := cli.Get(ctx, key, clientv3.WithPrefix())
	if err != nil || len(resp.Kvs) != 1 || string(resp.Kvs[0].Key) != key+"-neighbor" || string(resp.Kvs[0].Value) != "persistent" {
		t.Fatalf("after revoke: %v, %v", resp, err)
	}
}
