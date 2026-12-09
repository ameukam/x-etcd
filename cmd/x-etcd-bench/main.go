package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
	"github.com/ameukam/x-etcd/server"
	"github.com/ameukam/x-etcd/storage"
)

const (
	numK8sNodes      = 65000
	listPageLimit    = 500
	seedBatchSize    = 500
	heartbeatOps     = 2000
	heartbeatWorkers = 32
	watchFanoutCount = 100
	watchBurstPairs  = 100 // 100 puts + 100 deletes = 200 events * 100 watchers = 20,000 deliveries
	benchSeed        = 42
)

type checkResult struct {
	name string
	pass bool
	err  string
}

func newClient(endpoints []string, user, pass string) (*clientv3.Client, error) {
	return clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 3 * time.Second,
		Username:    user,
		Password:    pass,
	})
}

func freePort() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr, nil
}

func runCheck(name string, fn func() error) checkResult {
	err := fn()
	if err != nil {
		return checkResult{name: name, pass: false, err: err.Error()}
	}
	return checkResult{name: name, pass: true}
}

func main() {
	tmpRoot, err := os.MkdirTemp("", "x-etcd-bench-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "mktemp failed: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpRoot)

	// 1. Etcd v3 Feature Parity Suite
	parityResults := runParitySuite(filepath.Join(tmpRoot, "parity"))
	parityPassed := 0
	for _, r := range parityResults {
		if r.pass {
			parityPassed++
			fmt.Printf("[PASS] parity/%s\n", r.name)
		} else {
			fmt.Printf("[FAIL] parity/%s: %s\n", r.name, r.err)
		}
	}
	parityTotal := len(parityResults)
	parityScore := 500.0 * float64(parityPassed) / float64(parityTotal)

	// 2. Storage Backend Suite (Tier-1: pebble, badger, rocksdb; Cloud: gcs, spanner)
	backendResults := runBackendSuite(filepath.Join(tmpRoot, "backends"))
	backendsPassed := 0
	backendScore := 0.0
	cloudPassed := 0
	for _, r := range backendResults {
		if r.pass {
			backendsPassed++
			fmt.Printf("[PASS] backend/%s\n", r.name)
			switch r.name {
			case "pebble", "badger", "rocksdb":
				backendScore += 100.0
			case "gcs", "spanner":
				cloudPassed++
			}
		} else {
			fmt.Printf("[FAIL] backend/%s: %s\n", r.name, r.err)
		}
	}
	if cloudPassed == 1 {
		backendScore += 150.0
	} else if cloudPassed >= 2 {
		backendScore += 200.0
	}

	// 3. 65k-Node Kubernetes Workload Benchmark
	perf := runK8s65kBench(filepath.Join(tmpRoot, "k8s65k"))
	fmt.Printf("[PERF] backend=%s persistent=%v list_ok=%v list_ms=%.2f hb_ok=%v hb_cas=%v hb_ops=%.1f hb_p99=%.3fms watch_ok=%v watch_ev=%.1f alloc_mb=%.2f\n",
		perf.backendName, perf.persistentDefault, perf.listOK, perf.list65kMS,
		perf.heartbeatOK, perf.heartbeatCAS, perf.heartbeatOpsSec, perf.heartbeatP99MS,
		perf.watchOK, perf.watchEventsSec, perf.allocMB)

	perfRaw := 0.0
	if perf.listOK {
		perfRaw += 100.0 * (1000.0 / (1000.0 + perf.list65kMS))
	}
	if perf.heartbeatOK {
		hbMult := 0.5
		if perf.heartbeatCAS {
			hbMult = 1.0
		}
		perfRaw += hbMult * (200.0 * (perf.heartbeatOpsSec / (perf.heartbeatOpsSec + 10000.0)))
		perfRaw += hbMult * (100.0 * (10.0 / (10.0 + perf.heartbeatP99MS)))
	}
	if perf.watchOK {
		perfRaw += 100.0 * (perf.watchEventsSec / (perf.watchEventsSec + 100000.0))
	}
	// Reward running the 65k workload on a real persistent backend (not in-memory baseline).
	if !perf.persistentDefault {
		perfRaw *= 0.5
	}

	totalScore := parityScore + backendScore + perfRaw

	fmt.Printf("METRIC score=%.3f\n", totalScore)
	fmt.Printf("METRIC parity_passed=%d\n", parityPassed)
	fmt.Printf("METRIC parity_total=%d\n", parityTotal)
	fmt.Printf("METRIC backends_passed=%d\n", backendsPassed)
	fmt.Printf("METRIC list_65k_ms=%.3f\n", perf.list65kMS)
	fmt.Printf("METRIC heartbeat_ops_sec=%.2f\n", perf.heartbeatOpsSec)
	fmt.Printf("METRIC heartbeat_p99_ms=%.3f\n", perf.heartbeatP99MS)
	fmt.Printf("METRIC watch_events_sec=%.2f\n", perf.watchEventsSec)
	fmt.Printf("METRIC alloc_mb=%.2f\n", perf.allocMB)
}

func startSingleServer(dir string, beCfg *storage.Config) (*server.Server, *clientv3.Client, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, err
	}
	cfg := server.Config{
		Name:       "node-1",
		ListenAddr: "127.0.0.1:0",
		ClusterID:  1001,
		MemberID:   1,
		Backend:    server.DefaultBackendConfig(dir),
	}
	if beCfg != nil {
		cfg.Backend = *beCfg
	}
	srv, err := server.New(cfg)
	if err != nil {
		return nil, nil, err
	}
	if err := srv.Start(); err != nil {
		_ = srv.Stop()
		return nil, nil, err
	}
	cli, err := newClient([]string{srv.Addr()}, "", "")
	if err != nil {
		_ = srv.Stop()
		return nil, nil, err
	}
	return srv, cli, nil
}

func runParitySuite(root string) []checkResult {
	var results []checkResult

	srv, cli, err := startSingleServer(filepath.Join(root, "main"), nil)
	if err != nil {
		return []checkResult{{name: "server_boot", pass: false, err: err.Error()}}
	}
	defer func() {
		_ = cli.Close()
		_ = srv.Stop()
	}()

	ctx := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 2*time.Second)
	}

	// --- KV (10 checks) ---
	results = append(results, runCheck("kv_put_get", func() error {
		c, cancel := ctx()
		defer cancel()
		pr, err := cli.Put(c, "/kv/a", "v1")
		if err != nil {
			return err
		}
		gr, err := cli.Get(c, "/kv/a")
		if err != nil {
			return err
		}
		if len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != "v1" || gr.Kvs[0].Version != 1 ||
			gr.Kvs[0].CreateRevision != pr.Header.Revision || gr.Kvs[0].ModRevision != pr.Header.Revision {
			return fmt.Errorf("unexpected kv: %+v", gr.Kvs)
		}
		return nil
	}))

	results = append(results, runCheck("kv_put_prev_kv", func() error {
		c, cancel := ctx()
		defer cancel()
		p1, err := cli.Put(c, "/kv/prev", "one")
		if err != nil {
			return err
		}
		p2, err := cli.Put(c, "/kv/prev", "two", clientv3.WithPrevKV())
		if err != nil {
			return err
		}
		if p2.PrevKv == nil || string(p2.PrevKv.Value) != "one" || p2.PrevKv.ModRevision != p1.Header.Revision {
			return fmt.Errorf("bad prev_kv: %+v", p2.PrevKv)
		}
		gr, err := cli.Get(c, "/kv/prev")
		if err != nil {
			return err
		}
		if len(gr.Kvs) != 1 || gr.Kvs[0].Version != 2 || gr.Kvs[0].CreateRevision != p1.Header.Revision || gr.Kvs[0].ModRevision != p2.Header.Revision {
			return fmt.Errorf("bad version/revisions: %+v", gr.Kvs)
		}
		return nil
	}))

	results = append(results, runCheck("kv_put_ignore_value_lease", func() error {
		c, cancel := ctx()
		defer cancel()
		if _, err := cli.Put(c, "/kv/ign", "keepme"); err != nil {
			return err
		}
		if _, err := cli.Put(c, "/kv/ign", "", clientv3.WithIgnoreValue()); err != nil {
			return err
		}
		gr, err := cli.Get(c, "/kv/ign")
		if err != nil {
			return err
		}
		if len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != "keepme" || gr.Kvs[0].Version != 2 {
			return fmt.Errorf("ignore_value failed: %+v", gr.Kvs)
		}
		lr, err := cli.Grant(c, 30)
		if err != nil {
			return err
		}
		if _, err := cli.Put(c, "/kv/ign", "newval", clientv3.WithLease(lr.ID)); err != nil {
			return err
		}
		if _, err := cli.Put(c, "/kv/ign", "newval2", clientv3.WithIgnoreLease()); err != nil {
			return err
		}
		gr, err = cli.Get(c, "/kv/ign")
		if err != nil {
			return err
		}
		if len(gr.Kvs) != 1 || gr.Kvs[0].Lease != lr.ID || string(gr.Kvs[0].Value) != "newval2" {
			return fmt.Errorf("ignore_lease failed: %+v", gr.Kvs)
		}
		return nil
	}))

	results = append(results, runCheck("kv_range_prefix_limit", func() error {
		c, cancel := ctx()
		defer cancel()
		for i := range 5 {
			if _, err := cli.Put(c, fmt.Sprintf("/pfx/k%d", i), fmt.Sprintf("v%d", i)); err != nil {
				return err
			}
		}
		gr, err := cli.Get(c, "/pfx/", clientv3.WithPrefix(), clientv3.WithLimit(2))
		if err != nil {
			return err
		}
		if len(gr.Kvs) != 2 || !gr.More || gr.Count != 5 {
			return fmt.Errorf("bad limited prefix scan: len=%d more=%v count=%d", len(gr.Kvs), gr.More, gr.Count)
		}
		if string(gr.Kvs[0].Key) != "/pfx/k0" || string(gr.Kvs[1].Key) != "/pfx/k1" {
			return fmt.Errorf("bad order: %s, %s", gr.Kvs[0].Key, gr.Kvs[1].Key)
		}
		return nil
	}))

	results = append(results, runCheck("kv_range_sort_filters", func() error {
		c, cancel := ctx()
		defer cancel()
		r1, err := cli.Put(c, "/sf/b", "2")
		if err != nil {
			return err
		}
		r2, err := cli.Put(c, "/sf/a", "3")
		if err != nil {
			return err
		}
		_, err = cli.Put(c, "/sf/c", "1")
		if err != nil {
			return err
		}
		desc, err := cli.Get(c, "/sf/", clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend))
		if err != nil {
			return err
		}
		if len(desc.Kvs) != 3 || string(desc.Kvs[0].Key) != "/sf/c" || string(desc.Kvs[2].Key) != "/sf/a" {
			return fmt.Errorf("sort descend failed: %+v", desc.Kvs)
		}
		byVal, err := cli.Get(c, "/sf/", clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByValue, clientv3.SortAscend))
		if err != nil {
			return err
		}
		if len(byVal.Kvs) != 3 || string(byVal.Kvs[0].Value) != "1" || string(byVal.Kvs[2].Value) != "3" {
			return fmt.Errorf("sort by value failed")
		}
		co, err := cli.Get(c, "/sf/", clientv3.WithPrefix(), clientv3.WithCountOnly())
		if err != nil || co.Count != 3 || len(co.Kvs) != 0 {
			return fmt.Errorf("count_only failed: err=%w count=%d kvs=%d", err, co.Count, len(co.Kvs))
		}
		ko, err := cli.Get(c, "/sf/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
		if err != nil || len(ko.Kvs) != 3 || len(ko.Kvs[0].Value) != 0 {
			return fmt.Errorf("keys_only failed")
		}
		mm, err := cli.Get(c, "/sf/", clientv3.WithPrefix(), clientv3.WithMinModRev(r1.Header.Revision), clientv3.WithMaxModRev(r2.Header.Revision))
		if err != nil || len(mm.Kvs) != 2 {
			return fmt.Errorf("min/max mod rev filter failed: err=%w len=%d", err, len(mm.Kvs))
		}
		return nil
	}))

	results = append(results, runCheck("kv_delete_range_prev", func() error {
		c, cancel := ctx()
		defer cancel()
		for i := range 3 {
			if _, err := cli.Put(c, fmt.Sprintf("/del/k%d", i), fmt.Sprintf("v%d", i)); err != nil {
				return err
			}
		}
		dr, err := cli.Delete(c, "/del/", clientv3.WithPrefix(), clientv3.WithPrevKV())
		if err != nil {
			return err
		}
		if dr.Deleted != 3 || len(dr.PrevKvs) != 3 {
			return fmt.Errorf("bad delete: deleted=%d prev=%d", dr.Deleted, len(dr.PrevKvs))
		}
		gr, err := cli.Get(c, "/del/", clientv3.WithPrefix())
		if err != nil || len(gr.Kvs) != 0 {
			return fmt.Errorf("keys remained after delete")
		}
		return nil
	}))

	var compactTargetRev int64
	results = append(results, runCheck("kv_mvcc_historical_read", func() error {
		c, cancel := ctx()
		defer cancel()
		p1, err := cli.Put(c, "/mvcc/k", "v1")
		if err != nil {
			return err
		}
		p2, err := cli.Put(c, "/mvcc/k", "v2")
		if err != nil {
			return err
		}
		if _, err := cli.Delete(c, "/mvcc/k"); err != nil {
			return err
		}
		compactTargetRev = p2.Header.Revision

		g1, err := cli.Get(c, "/mvcc/k", clientv3.WithRev(p1.Header.Revision))
		if err != nil || len(g1.Kvs) != 1 || string(g1.Kvs[0].Value) != "v1" {
			return fmt.Errorf("rev1 read failed: err=%v kvs=%+v", err, g1)
		}
		g2, err := cli.Get(c, "/mvcc/k", clientv3.WithRev(p2.Header.Revision))
		if err != nil || len(g2.Kvs) != 1 || string(g2.Kvs[0].Value) != "v2" {
			return fmt.Errorf("rev2 read failed: err=%v kvs=%+v", err, g2)
		}
		gNow, err := cli.Get(c, "/mvcc/k")
		if err != nil || len(gNow.Kvs) != 0 {
			return fmt.Errorf("latest read should be empty after delete")
		}
		return nil
	}))

	results = append(results, runCheck("kv_compact", func() error {
		c, cancel := ctx()
		defer cancel()
		p1, err := cli.Put(c, "/cmp/k", "a")
		if err != nil {
			return err
		}
		p2, err := cli.Put(c, "/cmp/k", "b")
		if err != nil {
			return err
		}
		if _, err := cli.Compact(c, p2.Header.Revision); err != nil {
			return err
		}
		compactTargetRev = p2.Header.Revision
		_, err = cli.Get(c, "/cmp/k", clientv3.WithRev(p1.Header.Revision))
		if !errors.Is(err, rpctypes.ErrCompacted) {
			return fmt.Errorf("expected ErrCompacted, got %v", err)
		}
		g2, err := cli.Get(c, "/cmp/k", clientv3.WithRev(p2.Header.Revision))
		if err != nil || len(g2.Kvs) != 1 || string(g2.Kvs[0].Value) != "b" {
			return fmt.Errorf("post-compact read failed: %v", err)
		}
		return nil
	}))

	results = append(results, runCheck("kv_txn_cas", func() error {
		c, cancel := ctx()
		defer cancel()
		// Create only if missing (CreateRevision == 0)
		tr1, err := cli.Txn(c).
			If(clientv3.Compare(clientv3.CreateRevision("/txn/a"), "=", 0)).
			Then(clientv3.OpPut("/txn/a", "init"), clientv3.OpPut("/txn/b", "paired")).
			Else(clientv3.OpGet("/txn/a")).
			Commit()
		if err != nil || !tr1.Succeeded {
			return fmt.Errorf("create txn failed: err=%v ok=%v", err, tr1)
		}
		// Verify both keys share exact same revision (atomic txn)
		ga, _ := cli.Get(c, "/txn/a")
		gb, _ := cli.Get(c, "/txn/b")
		if len(ga.Kvs) != 1 || len(gb.Kvs) != 1 || ga.Kvs[0].ModRevision != gb.Kvs[0].ModRevision {
			return fmt.Errorf("txn not atomic across keys")
		}
		// Failed CAS goes to Else
		tr2, err := cli.Txn(c).
			If(clientv3.Compare(clientv3.Value("/txn/a"), "=", "wrong")).
			Then(clientv3.OpPut("/txn/a", "bad")).
			Else(clientv3.OpGet("/txn/a")).
			Commit()
		if err != nil || tr2.Succeeded || len(tr2.Responses) != 1 {
			return fmt.Errorf("else branch failed: err=%v tr=%+v", err, tr2)
		}
		if string(tr2.Responses[0].GetResponseRange().Kvs[0].Value) != "init" {
			return fmt.Errorf("unexpected else response")
		}
		return nil
	}))

	results = append(results, runCheck("kv_txn_nested", func() error {
		c, cancel := ctx()
		defer cancel()
		if _, err := cli.Put(c, "/ntxn/x", "1"); err != nil {
			return err
		}
		tr, err := cli.Txn(c).
			If(clientv3.Compare(clientv3.Version("/ntxn/x"), "=", 1)).
			Then(clientv3.OpTxn(
				[]clientv3.Cmp{clientv3.Compare(clientv3.LeaseValue("/ntxn/x"), "=", 0)},
				[]clientv3.Op{clientv3.OpPut("/ntxn/x", "2")},
				nil,
			)).
			Commit()
		if err != nil || !tr.Succeeded {
			return fmt.Errorf("nested txn failed: err=%v", err)
		}
		g, err := cli.Get(c, "/ntxn/x")
		if err != nil || len(g.Kvs) != 1 || string(g.Kvs[0].Value) != "2" {
			return fmt.Errorf("nested txn did not apply")
		}
		return nil
	}))

	// --- Watch (6 checks) ---
	results = append(results, runCheck("watch_put_delete", func() error {
		c, cancel := ctx()
		defer cancel()
		wch := cli.Watch(c, "/w/live/", clientv3.WithPrefix())
		if _, err := cli.Put(c, "/w/live/1", "hello"); err != nil {
			return err
		}
		if _, err := cli.Delete(c, "/w/live/1"); err != nil {
			return err
		}
		var events []*clientv3.Event
		for len(events) < 2 {
			select {
			case resp, ok := <-wch:
				if !ok || resp.Err() != nil {
					return fmt.Errorf("watch closed/err: ok=%v err=%v", ok, resp.Err())
				}
				events = append(events, resp.Events...)
			case <-c.Done():
				return fmt.Errorf("watch timeout, got %d events", len(events))
			}
		}
		if events[0].Type != mvccpb.PUT || string(events[0].Kv.Value) != "hello" || events[1].Type != mvccpb.DELETE {
			return fmt.Errorf("unexpected watch events: %+v", events)
		}
		return nil
	}))

	results = append(results, runCheck("watch_start_rev", func() error {
		c, cancel := ctx()
		defer cancel()
		p1, err := cli.Put(c, "/w/hist/k", "v1")
		if err != nil {
			return err
		}
		if _, err := cli.Put(c, "/w/hist/k", "v2"); err != nil {
			return err
		}
		wch := cli.Watch(c, "/w/hist/k", clientv3.WithRev(p1.Header.Revision))
		var events []*clientv3.Event
		for len(events) < 2 {
			select {
			case resp, ok := <-wch:
				if !ok || resp.Err() != nil {
					return fmt.Errorf("historical watch failed: ok=%v err=%v", ok, resp.Err())
				}
				events = append(events, resp.Events...)
			case <-c.Done():
				return fmt.Errorf("historical watch timeout, got %d", len(events))
			}
		}
		if string(events[0].Kv.Value) != "v1" || string(events[1].Kv.Value) != "v2" {
			return fmt.Errorf("bad replay values")
		}
		return nil
	}))

	results = append(results, runCheck("watch_prev_kv_filters", func() error {
		c, cancel := ctx()
		defer cancel()
		if _, err := cli.Put(c, "/w/filt/k", "old"); err != nil {
			return err
		}
		wch := cli.Watch(c, "/w/filt/k", clientv3.WithPrevKV(), clientv3.WithFilterDelete())
		if _, err := cli.Put(c, "/w/filt/k", "new"); err != nil {
			return err
		}
		if _, err := cli.Delete(c, "/w/filt/k"); err != nil {
			return err
		}
		select {
		case resp, ok := <-wch:
			if !ok || resp.Err() != nil || len(resp.Events) != 1 {
				return fmt.Errorf("bad filtered watch resp: ok=%v err=%v len=%d", ok, resp.Err(), len(resp.Events))
			}
			ev := resp.Events[0]
			if ev.Type != mvccpb.PUT || ev.PrevKv == nil || string(ev.PrevKv.Value) != "old" {
				return fmt.Errorf("missing prev_kv on watch event")
			}
		case <-c.Done():
			return fmt.Errorf("timeout waiting for prev_kv watch")
		}
		// Ensure filtered DELETE does not arrive
		select {
		case resp := <-wch:
			if len(resp.Events) > 0 {
				return fmt.Errorf("delete filter failed, received event")
			}
		case <-time.After(100 * time.Millisecond):
		}
		return nil
	}))

	results = append(results, runCheck("watch_progress_notify", func() error {
		c, cancel := ctx()
		defer cancel()
		wch := cli.Watch(c, "/w/prog/", clientv3.WithPrefix())
		if err := cli.RequestProgress(c); err != nil {
			return err
		}
		select {
		case resp, ok := <-wch:
			if !ok || resp.Err() != nil || !resp.IsProgressNotify() {
				return fmt.Errorf("expected progress notify, got ok=%v err=%v prog=%v", ok, resp.Err(), resp.IsProgressNotify())
			}
		case <-c.Done():
			return fmt.Errorf("progress notify timeout")
		}
		return nil
	}))

	results = append(results, runCheck("watch_compacted", func() error {
		if compactTargetRev <= 1 {
			return fmt.Errorf("compaction did not advance revision")
		}
		c, cancel := ctx()
		defer cancel()
		wch := cli.Watch(c, "/cmp/k", clientv3.WithRev(compactTargetRev-1))
		select {
		case resp := <-wch:
			if !errors.Is(resp.Err(), rpctypes.ErrCompacted) || resp.CompactRevision != compactTargetRev {
				return fmt.Errorf("expected ErrCompacted at %d, got err=%v rev=%d", compactTargetRev, resp.Err(), resp.CompactRevision)
			}
		case <-c.Done():
			return fmt.Errorf("timeout waiting for compacted watch error")
		}
		return nil
	}))

	results = append(results, runCheck("watch_cancel_multi", func() error {
		c1, cancel1 := ctx()
		c2, cancel2 := ctx()
		defer cancel2()
		w1 := cli.Watch(c1, "/w/multi/", clientv3.WithPrefix())
		w2 := cli.Watch(c2, "/w/multi/", clientv3.WithPrefix())
		cancel1()
		// Drain w1 close
		for range w1 {
		}
		if _, err := cli.Put(c2, "/w/multi/a", "1"); err != nil {
			return err
		}
		select {
		case resp, ok := <-w2:
			if !ok || resp.Err() != nil || len(resp.Events) != 1 {
				return fmt.Errorf("sibling watcher broken after cancel")
			}
		case <-c2.Done():
			return fmt.Errorf("sibling watcher timeout")
		}
		return nil
	}))

	// --- Lease (5 checks) ---
	results = append(results, runCheck("lease_grant_attach_revoke", func() error {
		c, cancel := ctx()
		defer cancel()
		lr, err := cli.Grant(c, 30)
		if err != nil {
			return err
		}
		wch := cli.Watch(c, "/lease/k1")
		if _, err := cli.Put(c, "/lease/k1", "v", clientv3.WithLease(lr.ID)); err != nil {
			return err
		}
		if _, err := cli.Revoke(c, lr.ID); err != nil {
			return err
		}
		gr, err := cli.Get(c, "/lease/k1")
		if err != nil || len(gr.Kvs) != 0 {
			return fmt.Errorf("key not deleted on lease revoke")
		}
		gotDel := false
		for !gotDel {
			select {
			case resp, ok := <-wch:
				if !ok || resp.Err() != nil {
					return fmt.Errorf("watch err during revoke: %v", resp.Err())
				}
				for _, ev := range resp.Events {
					if ev.Type == mvccpb.DELETE {
						gotDel = true
					}
				}
			case <-c.Done():
				return fmt.Errorf("no watch delete event on lease revoke")
			}
		}
		return nil
	}))

	results = append(results, runCheck("lease_ttl_expiry", func() error {
		c, cancel := context.WithTimeout(context.Background(), 3500*time.Millisecond)
		defer cancel()
		lr, err := cli.Grant(c, 1)
		if err != nil {
			return err
		}
		if _, err := cli.Put(c, "/lease/exp", "v", clientv3.WithLease(lr.ID)); err != nil {
			return err
		}
		deadline := time.Now().Add(2800 * time.Millisecond)
		for time.Now().Before(deadline) {
			gr, err := cli.Get(c, "/lease/exp")
			if err != nil {
				return err
			}
			if len(gr.Kvs) == 0 {
				return nil
			}
			time.Sleep(100 * time.Millisecond)
		}
		return fmt.Errorf("leased key did not expire within 2.8s")
	}))

	results = append(results, runCheck("lease_keepalive", func() error {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		lr, err := cli.Grant(c, 2)
		if err != nil {
			return err
		}
		if _, err := cli.Put(c, "/lease/ka", "alive", clientv3.WithLease(lr.ID)); err != nil {
			return err
		}
		ka, err := cli.KeepAliveOnce(c, lr.ID)
		if err != nil || ka.TTL <= 0 {
			return fmt.Errorf("keepalive_once failed: err=%v resp=%+v", err, ka)
		}
		ch, err := cli.KeepAlive(c, lr.ID)
		if err != nil {
			return err
		}
		select {
		case resp, ok := <-ch:
			if !ok || resp == nil || resp.TTL <= 0 {
				return fmt.Errorf("keepalive stream failed")
			}
		case <-c.Done():
			return fmt.Errorf("keepalive stream timeout")
		}
		return nil
	}))

	results = append(results, runCheck("lease_timetolive_keys", func() error {
		c, cancel := ctx()
		defer cancel()
		lr, err := cli.Grant(c, 30)
		if err != nil {
			return err
		}
		defer cli.Revoke(c, lr.ID)
		if _, err := cli.Put(c, "/lease/ttl/a", "1", clientv3.WithLease(lr.ID)); err != nil {
			return err
		}
		if _, err := cli.Put(c, "/lease/ttl/b", "2", clientv3.WithLease(lr.ID)); err != nil {
			return err
		}
		ttl, err := cli.TimeToLive(c, lr.ID, clientv3.WithAttachedKeys())
		if err != nil {
			return err
		}
		if ttl.GrantedTTL != 30 || ttl.TTL <= 0 || len(ttl.Keys) != 2 {
			return fmt.Errorf("unexpected ttl resp: %+v", ttl)
		}
		return nil
	}))

	results = append(results, runCheck("lease_list", func() error {
		c, cancel := ctx()
		defer cancel()
		lr, err := cli.Grant(c, 30)
		if err != nil {
			return err
		}
		defer cli.Revoke(c, lr.ID)
		list, err := cli.Leases(c)
		if err != nil {
			return err
		}
		for _, item := range list.Leases {
			if item.ID == lr.ID {
				return nil
			}
		}
		return fmt.Errorf("granted lease %d missing from Leases()", lr.ID)
	}))

	// --- Auth (5 checks) ---
	results = append(results, runCheck("auth_user_crud", func() error {
		c, cancel := ctx()
		defer cancel()
		if _, err := cli.UserAdd(c, "alice", "secret1"); err != nil {
			return err
		}
		if _, err := cli.UserChangePassword(c, "alice", "secret2"); err != nil {
			return err
		}
		ug, err := cli.UserGet(c, "alice")
		if err != nil || ug == nil {
			return fmt.Errorf("user get failed: %v", err)
		}
		ul, err := cli.UserList(c)
		if err != nil || !containsStr(ul.Users, "alice") {
			return fmt.Errorf("user list missing alice: %v", err)
		}
		if _, err := cli.UserDelete(c, "alice"); err != nil {
			return err
		}
		return nil
	}))

	results = append(results, runCheck("auth_role_perm", func() error {
		c, cancel := ctx()
		defer cancel()
		if _, err := cli.RoleAdd(c, "reader"); err != nil {
			return err
		}
		if _, err := cli.RoleGrantPermission(c, "reader", "/pub/", "/pub0", clientv3.PermRead); err != nil {
			return err
		}
		rg, err := cli.RoleGet(c, "reader")
		if err != nil || len(rg.Perm) != 1 {
			return fmt.Errorf("role get failed: %v", err)
		}
		rl, err := cli.RoleList(c)
		if err != nil || !containsStr(rl.Roles, "reader") {
			return fmt.Errorf("role list missing reader")
		}
		if _, err := cli.RoleRevokePermission(c, "reader", "/pub/", "/pub0"); err != nil {
			return err
		}
		if _, err := cli.RoleDelete(c, "reader"); err != nil {
			return err
		}
		return nil
	}))

	results = append(results, runCheck("auth_enable_enforce", func() error {
		c, cancel := ctx()
		defer cancel()
		if _, err := cli.UserAdd(c, "root", "rootpw"); err != nil {
			return err
		}
		if _, err := cli.RoleAdd(c, "root"); err != nil {
			return err
		}
		if _, err := cli.UserGrantRole(c, "root", "root"); err != nil {
			return err
		}
		if _, err := cli.AuthEnable(c); err != nil {
			return err
		}
		// Unauthenticated write must fail
		if _, err := cli.Put(c, "/auth/test", "nope"); err == nil {
			return fmt.Errorf("unauthenticated Put succeeded while auth enabled")
		}
		rootCli, err := newClient([]string{srv.Addr()}, "root", "rootpw")
		if err != nil {
			return err
		}
		defer rootCli.Close()
		if _, err := rootCli.Put(c, "/auth/test", "ok"); err != nil {
			return fmt.Errorf("authenticated root Put failed: %v", err)
		}
		return nil
	}))

	results = append(results, runCheck("auth_rbac_isolation", func() error {
		c, cancel := ctx()
		defer cancel()
		rootCli, err := newClient([]string{srv.Addr()}, "root", "rootpw")
		if err != nil {
			return err
		}
		defer rootCli.Close()
		if _, err := rootCli.UserAdd(c, "bob", "bobpw"); err != nil {
			return err
		}
		if _, err := rootCli.RoleAdd(c, "bobrole"); err != nil {
			return err
		}
		if _, err := rootCli.RoleGrantPermission(c, "bobrole", "/bob/", "/bob0", clientv3.PermReadWrite); err != nil {
			return err
		}
		if _, err := rootCli.UserGrantRole(c, "bob", "bobrole"); err != nil {
			return err
		}
		bobCli, err := newClient([]string{srv.Addr()}, "bob", "bobpw")
		if err != nil {
			return err
		}
		defer bobCli.Close()
		if _, err := bobCli.Put(c, "/bob/ok", "1"); err != nil {
			return fmt.Errorf("bob allowed put failed: %v", err)
		}
		if _, err := bobCli.Put(c, "/secret/denied", "1"); !errors.Is(err, rpctypes.ErrPermissionDenied) {
			return fmt.Errorf("expected ErrPermissionDenied, got %v", err)
		}
		return nil
	}))

	results = append(results, runCheck("auth_disable_status", func() error {
		c, cancel := ctx()
		defer cancel()
		rootCli, err := newClient([]string{srv.Addr()}, "root", "rootpw")
		if err != nil {
			return err
		}
		defer rootCli.Close()
		st, err := rootCli.AuthStatus(c)
		if err != nil || !st.Enabled {
			return fmt.Errorf("auth status expected enabled: err=%v st=%+v", err, st)
		}
		if _, err := rootCli.AuthDisable(c); err != nil {
			return err
		}
		st, err = cli.AuthStatus(c)
		if err != nil || st.Enabled {
			return fmt.Errorf("auth status expected disabled")
		}
		if _, err := cli.Put(c, "/auth/after", "open"); err != nil {
			return fmt.Errorf("put after auth disable failed: %v", err)
		}
		return nil
	}))

	// --- Cluster (3 checks) ---
	results = append(results, runCheck("cluster_member_list", func() error {
		c, cancel := ctx()
		defer cancel()
		ml, err := cli.MemberList(c)
		if err != nil {
			return err
		}
		if len(ml.Members) != 1 || ml.Members[0].ID == 0 || ml.Members[0].Name == "" {
			return fmt.Errorf("bad member list: %+v", ml.Members)
		}
		return nil
	}))

	results = append(results, runCheck("cluster_member_lifecycle", func() error {
		c, cancel := ctx()
		defer cancel()
		add, err := cli.MemberAddAsLearner(c, []string{"http://127.0.0.1:23801"})
		if err != nil || add.Member == nil || !add.Member.IsLearner {
			return fmt.Errorf("member add learner failed: err=%v m=%+v", err, add)
		}
		mid := add.Member.ID
		if _, err := cli.MemberUpdate(c, mid, []string{"http://127.0.0.1:23802"}); err != nil {
			return err
		}
		if _, err := cli.MemberPromote(c, mid); err != nil {
			return err
		}
		if _, err := cli.MemberRemove(c, mid); err != nil {
			return err
		}
		return nil
	}))

	// --- Maintenance (5 checks: 4 single-node + MoveLeader in 3-node) ---
	results = append(results, runCheck("maint_status_defrag", func() error {
		c, cancel := ctx()
		defer cancel()
		st, err := cli.Status(c, srv.Addr())
		if err != nil {
			return err
		}
		if st.Version == "" || st.Leader == 0 || st.DbSize <= 0 {
			return fmt.Errorf("incomplete status: %+v", st)
		}
		if _, err := cli.Defragment(c, srv.Addr()); err != nil {
			return err
		}
		return nil
	}))

	results = append(results, runCheck("maint_hash_hashkv", func() error {
		c, cancel := ctx()
		defer cancel()
		h1, err := cli.HashKV(c, srv.Addr(), 0)
		if err != nil || h1.Hash == 0 {
			return fmt.Errorf("hashkv failed: err=%v resp=%+v", err, h1)
		}
		h2, err := cli.HashKV(c, srv.Addr(), 0)
		if err != nil || h1.Hash != h2.Hash {
			return fmt.Errorf("hashkv non-deterministic: %d vs %d", h1.Hash, h2.Hash)
		}
		return nil
	}))

	results = append(results, runCheck("maint_snapshot", func() error {
		c, cancel := ctx()
		defer cancel()
		rc, err := cli.Snapshot(c)
		if err != nil {
			return err
		}
		defer rc.Close()
		data, err := io.ReadAll(rc)
		if err != nil || len(data) == 0 {
			return fmt.Errorf("empty snapshot: err=%v len=%d", err, len(data))
		}
		return nil
	}))

	results = append(results, runCheck("maint_alarm", func() error {
		c, cancel := ctx()
		defer cancel()
		al, err := cli.AlarmList(c)
		if err != nil || al == nil {
			return fmt.Errorf("alarm list failed: %v", err)
		}
		return nil
	}))

	// --- 3-Node Raft Cluster + Failover + MoveLeader (2 checks) ---
	raftRes, moveRes := runRaft3NodeChecks(filepath.Join(root, "raft3"))
	results = append(results, raftRes, moveRes)

	return results
}

func runRaft3NodeChecks(root string) (checkResult, checkResult) {
	peers := make([]server.Peer, 3)
	cfgs := make([]server.Config, 3)
	for i := range 3 {
		peerAddr, err := freePort()
		if err != nil {
			e := checkResult{name: "cluster_raft_3node", pass: false, err: err.Error()}
			return e, checkResult{name: "maint_move_leader", pass: false, err: err.Error()}
		}
		peers[i] = server.Peer{
			ID:       uint64(i + 1),
			Name:     fmt.Sprintf("node-%d", i+1),
			PeerAddr: peerAddr,
		}
	}
	for i := range 3 {
		dir := filepath.Join(root, fmt.Sprintf("n%d", i+1))
		_ = os.MkdirAll(dir, 0o755)
		cfgs[i] = server.Config{
			Name:           peers[i].Name,
			ListenAddr:     "127.0.0.1:0",
			PeerAddr:       peers[i].PeerAddr,
			InitialCluster: peers,
			ClusterID:      2002,
			MemberID:       peers[i].ID,
			Backend:        server.DefaultBackendConfig(dir),
		}
	}

	nodes, err := server.StartCluster(cfgs)
	if err != nil {
		return checkResult{name: "cluster_raft_3node", pass: false, err: err.Error()},
			checkResult{name: "maint_move_leader", pass: false, err: err.Error()}
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Stop()
			}
		}
	}()

	addrs := make([]string, 3)
	for i, n := range nodes {
		addrs[i] = n.Addr()
	}

	findLeader := func() (int, uint64, error) {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			for i, a := range addrs {
				if nodes[i] == nil {
					continue
				}
				cli, err := newClient([]string{a}, "", "")
				if err != nil {
					continue
				}
				c, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				st, err := cli.Status(c, a)
				cancel()
				_ = cli.Close()
				if err == nil && st.Leader != 0 {
					for idx := range peers {
						if peers[idx].ID == st.Leader && nodes[idx] != nil {
							return idx, st.Leader, nil
						}
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		return -1, 0, fmt.Errorf("no leader elected within 4s")
	}

	var moveRes checkResult
	raftRes := runCheck("cluster_raft_3node", func() error {
		leaderIdx, _, err := findLeader()
		if err != nil {
			return err
		}
		cli, err := newClient([]string{addrs[leaderIdx]}, "", "")
		if err != nil {
			return err
		}
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err = cli.Put(c, "/raft/k1", "replicated")
		cancel()
		_ = cli.Close()
		if err != nil {
			return fmt.Errorf("leader put failed: %v", err)
		}
		// Read from a follower to verify replication
		followerIdx := (leaderIdx + 1) % 3
		fCli, err := newClient([]string{addrs[followerIdx]}, "", "")
		if err != nil {
			return err
		}
		c, cancel = context.WithTimeout(context.Background(), 2*time.Second)
		gr, err := fCli.Get(c, "/raft/k1")
		cancel()
		_ = fCli.Close()
		if err != nil || len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != "replicated" {
			return fmt.Errorf("follower read failed: err=%v kvs=%+v", err, gr)
		}

		// Test MoveLeader before killing a node
		moveRes = runCheck("maint_move_leader", func() error {
			lCli, err := newClient([]string{addrs[leaderIdx]}, "", "")
			if err != nil {
				return err
			}
			defer lCli.Close()
			targetID := peers[followerIdx].ID
			mc, mcancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err = lCli.MoveLeader(mc, targetID)
			mcancel()
			if err != nil {
				return err
			}
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				_, curLeader, lerr := findLeader()
				if lerr == nil && curLeader == targetID {
					return nil
				}
				time.Sleep(100 * time.Millisecond)
			}
			return fmt.Errorf("leadership did not move to %d", targetID)
		})

		// Kill current leader and verify failover with quorum (2 of 3)
		curLeaderIdx, _, err := findLeader()
		if err != nil {
			return err
		}
		_ = nodes[curLeaderIdx].Stop()
		nodes[curLeaderIdx] = nil

		newLeaderIdx, _, err := findLeader()
		if err != nil {
			return fmt.Errorf("failover failed: %v", err)
		}
		nCli, err := newClient([]string{addrs[newLeaderIdx]}, "", "")
		if err != nil {
			return err
		}
		defer nCli.Close()
		c, cancel = context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		gr, err = nCli.Get(c, "/raft/k1")
		if err != nil || len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != "replicated" {
			return fmt.Errorf("data lost after failover: err=%v", err)
		}
		if _, err := nCli.Put(c, "/raft/k2", "post-failover"); err != nil {
			return fmt.Errorf("post-failover write failed: %v", err)
		}
		return nil
	})

	if moveRes.name == "" {
		moveRes = checkResult{name: "maint_move_leader", pass: false, err: "skipped: 3-node cluster did not form"}
	}
	return raftRes, moveRes
}

func runBackendSuite(root string) []checkResult {
	gcsEmu := startGCSEmulator()
	defer gcsEmu.Close()

	backends := []string{"pebble", "badger", "rocksdb", "gcs", "spanner"}
	results := make([]checkResult, 0, len(backends))

	for _, name := range backends {
		results = append(results, runCheck(name, func() error {
			if !storage.IsRegistered(name) {
				return fmt.Errorf("backend %q not registered", name)
			}
			dir := filepath.Join(root, name)
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return err
			}

			var cfg storage.Config
			var cleanup func()
			switch name {
			case "gcs":
				cfg = storage.Config{
					Type:     "gcs",
					Dir:      dir,
					Endpoint: gcsEmu.URL(),
					Bucket:   "x-etcd-bench",
					Prefix:   "test/",
				}
			case "spanner":
				if envCfg, fn, ok, err := storage.TestEnv("spanner", dir); err != nil {
					return err
				} else if ok {
					cfg = envCfg
					cleanup = fn
				} else {
					cfg = storage.Config{
						Type:     "spanner",
						Dir:      dir,
						Endpoint: os.Getenv("SPANNER_EMULATOR_HOST"),
						Database: "projects/test/instances/test/databases/xetcd",
					}
				}
			default:
				cfg = storage.Config{Type: name, Dir: dir}
			}
			if cleanup != nil {
				defer cleanup()
			}

			// Phase 1: start server, write keys, delete one, verify MVCC/prefix
			srv1, cli1, err := startSingleServer(dir, &cfg)
			if err != nil {
				return fmt.Errorf("boot 1 failed: %w", err)
			}
			c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			var p1Rev int64
			for i := range 20 {
				pr, err := cli1.Put(c, fmt.Sprintf("/be/%02d", i), fmt.Sprintf("val-%02d", i))
				if err != nil {
					cancel()
					_ = cli1.Close()
					_ = srv1.Stop()
					return fmt.Errorf("put failed: %w", err)
				}
				if i == 5 {
					p1Rev = pr.Header.Revision
				}
			}
			if _, err := cli1.Put(c, "/be/05", "val-05-updated"); err != nil {
				cancel()
				_ = cli1.Close()
				_ = srv1.Stop()
				return fmt.Errorf("update failed: %w", err)
			}
			if _, err := cli1.Delete(c, "/be/19"); err != nil {
				cancel()
				_ = cli1.Close()
				_ = srv1.Stop()
				return fmt.Errorf("delete failed: %w", err)
			}
			cancel()
			_ = cli1.Close()
			if err := srv1.Stop(); err != nil {
				return fmt.Errorf("stop 1 failed: %w", err)
			}

			// Phase 2: restart server on same persistent storage and verify full durability
			srv2, cli2, err := startSingleServer(dir, &cfg)
			if err != nil {
				return fmt.Errorf("boot 2 (restart) failed: %w", err)
			}
			defer func() {
				_ = cli2.Close()
				_ = srv2.Stop()
			}()

			c2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel2()
			gr, err := cli2.Get(c2, "/be/", clientv3.WithPrefix())
			if err != nil {
				return fmt.Errorf("post-restart range failed: %w", err)
			}
			if len(gr.Kvs) != 19 {
				return fmt.Errorf("post-restart expected 19 keys, got %d", len(gr.Kvs))
			}
			g5, err := cli2.Get(c2, "/be/05")
			if err != nil || len(g5.Kvs) != 1 || string(g5.Kvs[0].Value) != "val-05-updated" {
				return fmt.Errorf("post-restart updated value mismatch")
			}
			g19, err := cli2.Get(c2, "/be/19")
			if err != nil || len(g19.Kvs) != 0 {
				return fmt.Errorf("post-restart deleted key resurrected")
			}
			// Verify post-restart write continues monotonically
			prNext, err := cli2.Put(c2, "/be/post", "ok")
			if err != nil || prNext.Header.Revision <= p1Rev {
				return fmt.Errorf("post-restart revision did not advance: err=%v rev=%d <= %d", err, prNext.Header.Revision, p1Rev)
			}
			return nil
		}))
	}
	return results
}

type k8sPerfResult struct {
	backendName       string
	persistentDefault bool
	listOK            bool
	list65kMS         float64
	heartbeatOK       bool
	heartbeatCAS      bool
	heartbeatOpsSec   float64
	heartbeatP99MS    float64
	watchOK           bool
	watchEventsSec    float64
	allocMB           float64
}

func runK8s65kBench(dir string) k8sPerfResult {
	var res k8sPerfResult
	srv, cli, err := startSingleServer(dir, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "k8s bench boot failed: %v\n", err)
		return res
	}
	defer func() {
		_ = cli.Close()
		_ = srv.Stop()
	}()

	res.backendName = srv.BackendName()
	res.persistentDefault = res.backendName != "memory"

	// Deterministic realistic K8s Node payload (~256B) and Lease payload (~128B)
	nodeVal := strings.Repeat("k8s-node-status-ready-conditions-", 8)
	leaseValBase := strings.Repeat("k8s-lease-renew-time-", 6)

	// Probe whether Txn works for fast batch seeding
	probeCtx, probeCancel := context.WithTimeout(context.Background(), 2*time.Second)
	probeResp, probeErr := cli.Txn(probeCtx).Then(clientv3.OpPut("/_probe", "1")).Commit()
	probeCancel()
	hasTxn := probeErr == nil && probeResp != nil

	// Phase A: Seed 65,000 Kubernetes node objects deterministically
	seedCtx, seedCancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer seedCancel()
	var seedRev int64
	if hasTxn {
		for start := 0; start < numK8sNodes; start += seedBatchSize {
			end := min(start+seedBatchSize, numK8sNodes)
			ops := make([]clientv3.Op, 0, end-start)
			for i := start; i < end; i++ {
				ops = append(ops, clientv3.OpPut(fmt.Sprintf("/registry/minions/node-%05d", i), nodeVal))
			}
			tr, err := cli.Txn(seedCtx).Then(ops...).Commit()
			if err != nil {
				fmt.Fprintf(os.Stderr, "seed txn failed: %v\n", err)
				return res
			}
			seedRev = tr.Header.Revision
		}
	} else {
		// Concurrent Put fallback for baseline before Txn is implemented
		var wg sync.WaitGroup
		var seedErr atomic.Value
		var maxRev atomic.Int64
		workers := 32
		chunk := (numK8sNodes + workers - 1) / workers
		for w := range workers {
			lo := w * chunk
			hi := min(lo+chunk, numK8sNodes)
			wg.Add(1)
			go func(lo, hi int) {
				defer wg.Done()
				for i := lo; i < hi; i++ {
					pr, err := cli.Put(seedCtx, fmt.Sprintf("/registry/minions/node-%05d", i), nodeVal)
					if err != nil {
						seedErr.Store(err)
						return
					}
					for {
						cur := maxRev.Load()
						if pr.Header.Revision <= cur || maxRev.CompareAndSwap(cur, pr.Header.Revision) {
							break
						}
					}
				}
			}(lo, hi)
		}
		wg.Wait()
		if v := seedErr.Load(); v != nil {
			fmt.Fprintf(os.Stderr, "seed puts failed: %v\n", v)
			return res
		}
		seedRev = maxRev.Load()
	}

	// Phase B: Snapshot-consistent Paginated Informer List across all 65,000 nodes
	listStart := time.Now()
	listed := 0
	var lastKey []byte
	nextKey := "/registry/minions/"
	rangeEnd := clientv3.GetPrefixRangeEnd("/registry/minions/")
	listOK := true
	for {
		c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		gr, err := cli.Get(c, nextKey,
			clientv3.WithRange(rangeEnd),
			clientv3.WithLimit(listPageLimit),
			clientv3.WithRev(seedRev),
		)
		cancel()
		if err != nil {
			listOK = false
			break
		}
		for _, kv := range gr.Kvs {
			if len(lastKey) > 0 && bytes.Compare(kv.Key, lastKey) <= 0 {
				listOK = false
				break
			}
			lastKey = append(lastKey[:0], kv.Key...)
			listed++
		}
		if !listOK || !gr.More || len(gr.Kvs) == 0 {
			break
		}
		nextKey = string(append(append([]byte(nil), lastKey...), 0))
	}
	res.list65kMS = float64(time.Since(listStart).Microseconds()) / 1000.0
	res.listOK = listOK && listed == numK8sNodes

	// Phase C: Concurrent Node Heartbeats (deterministic targets across 65k node space)
	rng := rand.New(rand.NewPCG(benchSeed, 1))
	targets := make([]int, heartbeatOps)
	for i := range targets {
		targets[i] = rng.IntN(numK8sNodes)
	}
	latencies := make([]int64, heartbeatOps)
	var hbFailed atomic.Int64
	hbStart := time.Now()
	var wg sync.WaitGroup
	perWorker := heartbeatOps / heartbeatWorkers
	for w := range heartbeatWorkers {
		lo := w * perWorker
		hi := lo + perWorker
		if w == heartbeatWorkers-1 {
			hi = heartbeatOps
		}
		wg.Add(1)
		go func(lo, hi int) {
			defer wg.Done()
			for i := lo; i < hi; i++ {
				key := fmt.Sprintf("/registry/leases/kube-node-lease/node-%05d", targets[i])
				val := fmt.Sprintf("%s%d", leaseValBase, i)
				t0 := time.Now()
				c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				var err error
				if hasTxn {
					_, err = cli.Txn(c).
						If(clientv3.Compare(clientv3.ModRevision(key), ">", -1)).
						Then(clientv3.OpPut(key, val)).
						Commit()
				} else {
					_, err = cli.Put(c, key, val)
				}
				cancel()
				latencies[i] = time.Since(t0).Microseconds()
				if err != nil {
					hbFailed.Add(1)
				}
			}
		}(lo, hi)
	}
	wg.Wait()
	hbDur := time.Since(hbStart)
	if hbFailed.Load() == 0 && hbDur > 0 {
		res.heartbeatOK = true
		res.heartbeatCAS = hasTxn
		res.heartbeatOpsSec = float64(heartbeatOps) / hbDur.Seconds()
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		p99Idx := min(int(float64(len(latencies))*0.99), len(latencies)-1)
		res.heartbeatP99MS = float64(latencies[p99Idx]) / 1000.0
	}

	// Phase D: Watch Fan-out (100 concurrent watchers receiving 200 pod Put/Delete events each)
	watchCtx, watchCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer watchCancel()
	wantPerWatcher := watchBurstPairs * 2
	var watchReady sync.WaitGroup
	var watchDone sync.WaitGroup
	var watchErrors atomic.Int64
	var totalDelivered atomic.Int64

	// Establish watchers using WithCreatedNotify so every watcher is active before burst
	for range watchFanoutCount {
		watchReady.Add(1)
		watchDone.Add(1)
		go func() {
			defer watchDone.Done()
			wch := cli.Watch(watchCtx, "/registry/pods/", clientv3.WithPrefix(), clientv3.WithCreatedNotify())
			firstResp, ok := <-wch
			if !ok || firstResp.Err() != nil || !firstResp.Created {
				watchErrors.Add(1)
				watchReady.Done()
				return
			}
			watchReady.Done()
			got := 0
			var lastRev int64
			for got < wantPerWatcher {
				select {
				case resp, ok := <-wch:
					if !ok || resp.Err() != nil {
						watchErrors.Add(1)
						return
					}
					for _, ev := range resp.Events {
						if ev.Kv.ModRevision < lastRev {
							watchErrors.Add(1)
							return
						}
						lastRev = ev.Kv.ModRevision
						got++
					}
				case <-watchCtx.Done():
					watchErrors.Add(1)
					return
				}
			}
			totalDelivered.Add(int64(got))
		}()
	}
	watchReady.Wait()

	if watchErrors.Load() == 0 {
		wStart := time.Now()
		for i := range watchBurstPairs {
			k := fmt.Sprintf("/registry/pods/default/pod-%04d", i)
			if _, err := cli.Put(watchCtx, k, "running"); err != nil {
				watchErrors.Add(1)
				break
			}
			if _, err := cli.Delete(watchCtx, k); err != nil {
				watchErrors.Add(1)
				break
			}
		}
		watchDone.Wait()
		wDur := time.Since(wStart)
		expectedTotal := int64(watchFanoutCount * wantPerWatcher)
		if watchErrors.Load() == 0 && totalDelivered.Load() == expectedTotal && wDur > 0 {
			res.watchOK = true
			res.watchEventsSec = float64(expectedTotal) / wDur.Seconds()
		}
	} else {
		watchCancel()
		watchDone.Wait()
	}

	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	res.allocMB = float64(ms.HeapAlloc) / (1024 * 1024)

	return res
}

func containsStr(ss []string, target string) bool {
	for _, s := range ss {
		if s == target {
			return true
		}
	}
	return false
}
