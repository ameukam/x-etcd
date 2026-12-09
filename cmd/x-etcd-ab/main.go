// Command x-etcd-ab runs the reproducible W1-W6b Kubernetes-style A/B workload
// suite against any etcd v3 wire-compatible cluster (x-etcd or upstream etcd).
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

type WorkloadResult struct {
	Name   string  `json:"name"`
	Ops    int64   `json:"ops"`
	Errors int64   `json:"errors"`
	Sec    float64 `json:"sec"`
	OpsSec float64 `json:"ops_sec"`
	P50Ms  float64 `json:"p50_ms"`
	P95Ms  float64 `json:"p95_ms"`
	P99Ms  float64 `json:"p99_ms"`
	Extra  string  `json:"extra,omitempty"`
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := min(max(int(float64(len(sorted)-1)*p), 0), len(sorted)-1)
	return sorted[idx]
}

func summarize(name string, lats []float64, errs int64, dur time.Duration, extra string) WorkloadResult {
	sort.Float64s(lats)
	sec := dur.Seconds()
	ops := int64(len(lats))
	fmt.Fprintf(os.Stderr, "[PHASE] %s ops=%d err=%d p99=%.2fms\n", name, ops, errs, pct(lats, 0.99))
	return WorkloadResult{
		Name:   name,
		Ops:    ops,
		Errors: errs,
		Sec:    sec,
		OpsSec: float64(ops) / sec,
		P50Ms:  pct(lats, 0.50),
		P95Ms:  pct(lats, 0.95),
		P99Ms:  pct(lats, 0.99),
		Extra:  extra,
	}
}

func realisticPodJSON(seed uint64, targetBytes int) string {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	var b strings.Builder
	b.Grow(targetBytes + 256)
	fmt.Fprintf(&b, `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"pod-%06d","namespace":"default","uid":"%08x-%04x-%04x-%04x-%012x","resourceVersion":"%d","labels":{"app":"workload-%d","tier":"compute","zone":"us-central1-%c"}},"spec":{"nodeName":"kwok-node-%05d","serviceAccountName":"default","containers":[`,
		seed, rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint32()&0xffff, rng.Uint64()&0xffffffffffff,
		10000+seed, seed%64, byte('a'+(seed%3)), seed%5000)
	for c := 0; b.Len() < targetBytes-128; c++ {
		if c > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"name":"c-%d","image":"registry.k8s.io/pause:3.10","env":[{"name":"TOKEN_%d","value":"%016x%016x"}],"resources":{"requests":{"cpu":"250m","memory":"512Mi"}}}`,
			c, c, rng.Uint64(), rng.Uint64())
	}
	b.WriteString(`]},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}`)
	return b.String()
}

func makeClient(ep string) *clientv3.Client {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{ep},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "client dial %s: %v\n", ep, err)
		os.Exit(1)
	}
	return cli
}

func waitReady(eps []string) (leaderEP, followerEP string) {
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for _, ep := range eps {
			cli := makeClient(ep)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			st, err := cli.Status(ctx, ep)
			cancel()
			_ = cli.Close()
			if err == nil && st.Leader != 0 {
				if st.Header != nil && st.Leader == st.Header.MemberId {
					leaderEP = ep
				} else if followerEP == "" {
					followerEP = ep
				}
			}
		}
		if leaderEP != "" && (len(eps) == 1 || followerEP != "") {
			return leaderEP, followerEP
		}
		time.Sleep(150 * time.Millisecond)
	}
	fmt.Fprintf(os.Stderr, "cluster failed to elect leader across %v\n", eps)
	os.Exit(1)
	return "", ""
}

func closeAll(conns []*clientv3.Client) {
	for _, c := range conns {
		if c != nil {
			_ = c.Close()
		}
	}
}

func runWatchBench(name, prefix, leaderEP string, leaderConns []*clientv3.Client, numWatchers, numConns, numPuts, writers int) WorkloadResult {
	gctx, gcancel := context.WithTimeout(context.Background(), 5*time.Second)
	gr, err := leaderConns[0].Get(gctx, "/registry/watch-anchor")
	gcancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "watch anchor get: %v\n", err)
		os.Exit(1)
	}
	startRev := gr.Header.Revision + 1

	wConns := make([]*clientv3.Client, numConns)
	for i := range numConns {
		wConns[i] = makeClient(leaderEP)
	}
	defer closeAll(wConns)
	wctx, wcancel := context.WithCancel(context.Background())
	defer wcancel()

	var readyWG, recvWG sync.WaitGroup
	sampleLats := make([][]float64, numWatchers)
	var recvTotal, recvErrs atomic.Int64
	for i := range numWatchers {
		readyWG.Add(1)
		recvWG.Add(1)
		go func(idx int) {
			defer recvWG.Done()
			ch := wConns[idx%numConns].Watch(wctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(startRev))
			readyWG.Done()
			var lats []float64
			if idx%10 == 0 {
				lats = make([]float64, 0, numPuts)
			}
			seen := 0
			for resp := range ch {
				if resp.Canceled {
					recvErrs.Add(1)
					return
				}
				now := time.Now().UnixNano()
				for _, ev := range resp.Events {
					seen++
					recvTotal.Add(1)
					if lats != nil && len(ev.Kv.Value) >= 8 {
						sent := int64(binary.LittleEndian.Uint64(ev.Kv.Value[:8]))
						lats = append(lats, float64(now-sent)/1e6)
					}
				}
				if seen >= numPuts {
					sampleLats[idx] = lats
					return
				}
			}
		}(i)
	}
	readyWG.Wait()
	time.Sleep(200 * time.Millisecond)

	t0 := time.Now()
	perW := numPuts / writers
	var pwg sync.WaitGroup
	for w := range writers {
		pwg.Add(1)
		go func(w int) {
			defer pwg.Done()
			var buf [256]byte
			cli := leaderConns[w%len(leaderConns)]
			for i := range perW {
				id := w*perW + i
				binary.LittleEndian.PutUint64(buf[:8], uint64(time.Now().UnixNano()))
				pctx, pcancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, perr := cli.Put(pctx, fmt.Sprintf("%sk-%05d", prefix, id), string(buf[:]))
				pcancel()
				if perr != nil {
					recvErrs.Add(1)
				}
			}
		}(w)
	}
	pwg.Wait()
	doneCh := make(chan struct{})
	go func() {
		recvWG.Wait()
		close(doneCh)
	}()
	select {
	case <-doneCh:
	case <-time.After(15 * time.Second):
		recvErrs.Add(1)
	}
	elapsed := time.Since(t0)
	wcancel()
	var all []float64
	for _, s := range sampleLats {
		all = append(all, s...)
	}
	res := summarize(name, all, recvErrs.Load(), elapsed, fmt.Sprintf("deliveries=%d", recvTotal.Load()))
	res.Ops = recvTotal.Load()
	res.OpsSec = float64(recvTotal.Load()) / elapsed.Seconds()
	return res
}

func main() {
	endpointsFlag := flag.String("endpoints", "", "comma-separated client endpoints")
	label := flag.String("label", "target", "run label")
	flag.Parse()

	if *endpointsFlag == "" {
		fmt.Fprintln(os.Stderr, "--endpoints is required")
		os.Exit(2)
	}
	eps := strings.Split(*endpointsFlag, ",")
	leaderEP, followerEP := waitReady(eps)
	fmt.Fprintf(os.Stderr, "[%s] leader=%s follower=%s\n", *label, leaderEP, followerEP)

	const connPool = 8
	leaderConns := make([]*clientv3.Client, connPool)
	for i := range connPool {
		leaderConns[i] = makeClient(leaderEP)
	}
	defer closeAll(leaderConns)

	var results []WorkloadResult

	const leaseKeys = 1024
	leaseRevs := make([]int64, leaseKeys)
	{
		var swg sync.WaitGroup
		for w := range 16 {
			swg.Add(1)
			go func(w int) {
				defer swg.Done()
				cli := leaderConns[w%connPool]
				for i := w; i < leaseKeys; i += 16 {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					pr, err := cli.Put(ctx, fmt.Sprintf("/registry/leases/kube-node-lease/node-%04d", i), realisticPodJSON(uint64(i), 256))
					cancel()
					if err != nil {
						fmt.Fprintf(os.Stderr, "seed lease %d: %v\n", i, err)
						os.Exit(1)
					}
					leaseRevs[i] = pr.Header.Revision
				}
			}(w)
		}
		swg.Wait()
	}
	{
		const workers = 64
		const dur = 6 * time.Second
		vals := make([]string, workers)
		for w := range workers {
			vals[w] = realisticPodJSON(uint64(10000+w), 256)
		}
		perWorker := make([][]float64, workers)
		var errs atomic.Int64
		stop := make(chan struct{})
		t0 := time.Now()
		var wg sync.WaitGroup
		for w := range workers {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				cli := leaderConns[w%connPool]
				lats := make([]float64, 0, 2048)
				keyIdx := w
				for {
					select {
					case <-stop:
						perWorker[w] = lats
						return
					default:
					}
					k := fmt.Sprintf("/registry/leases/kube-node-lease/node-%04d", keyIdx)
					rev := leaseRevs[keyIdx]
					s := time.Now()
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					tr, err := cli.Txn(ctx).
						If(clientv3.Compare(clientv3.ModRevision(k), "=", rev)).
						Then(clientv3.OpPut(k, vals[w])).
						Commit()
					cancel()
					if err != nil || !tr.Succeeded {
						errs.Add(1)
					} else {
						leaseRevs[keyIdx] = tr.Header.Revision
						lats = append(lats, float64(time.Since(s).Microseconds())/1000.0)
					}
					keyIdx += workers
					if keyIdx >= leaseKeys {
						keyIdx = w
					}
				}
			}(w)
		}
		time.Sleep(dur)
		close(stop)
		wg.Wait()
		elapsed := time.Since(t0)
		var all []float64
		for _, s := range perWorker {
			all = append(all, s...)
		}
		results = append(results, summarize("W1_LeaseCAS_256B_64w", all, errs.Load(), elapsed, ""))
	}

	{
		const workers = 32
		const dur = 6 * time.Second
		payloads := make([]string, workers)
		for w := range workers {
			payloads[w] = realisticPodJSON(uint64(20000+w), 20*1024)
		}
		perWorker := make([][]float64, workers)
		var errs atomic.Int64
		stop := make(chan struct{})
		t0 := time.Now()
		var wg sync.WaitGroup
		for w := range workers {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				cli := leaderConns[w%connPool]
				lats := make([]float64, 0, 1024)
				seq := 0
				for {
					select {
					case <-stop:
						perWorker[w] = lats
						return
					default:
					}
					k := fmt.Sprintf("/registry/churn/w%02d/pod-%03d", w, seq%32)
					seq++
					s := time.Now()
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					_, err := cli.Put(ctx, k, payloads[w])
					cancel()
					if err != nil {
						errs.Add(1)
					} else {
						lats = append(lats, float64(time.Since(s).Microseconds())/1000.0)
					}
				}
			}(w)
		}
		time.Sleep(dur)
		close(stop)
		wg.Wait()
		elapsed := time.Since(t0)
		var all []float64
		for _, s := range perWorker {
			all = append(all, s...)
		}
		results = append(results, summarize("W2_PodPut_20KB_32w", all, errs.Load(), elapsed, ""))
	}

	runPointGet := func(name, targetEP string) {
		conns := make([]*clientv3.Client, connPool)
		for i := range connPool {
			conns[i] = makeClient(targetEP)
		}
		defer closeAll(conns)
		const workers = 64
		const dur = 4 * time.Second
		perWorker := make([][]float64, workers)
		var errs atomic.Int64
		stop := make(chan struct{})
		t0 := time.Now()
		var wg sync.WaitGroup
		for w := range workers {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				cli := conns[w%connPool]
				lats := make([]float64, 0, 4096)
				idx := w
				for {
					select {
					case <-stop:
						perWorker[w] = lats
						return
					default:
					}
					k := fmt.Sprintf("/registry/leases/kube-node-lease/node-%04d", idx%leaseKeys)
					idx += workers
					s := time.Now()
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					gr, err := cli.Get(ctx, k)
					cancel()
					if err != nil || len(gr.Kvs) != 1 {
						errs.Add(1)
					} else {
						lats = append(lats, float64(time.Since(s).Microseconds())/1000.0)
					}
				}
			}(w)
		}
		time.Sleep(dur)
		close(stop)
		wg.Wait()
		elapsed := time.Since(t0)
		var all []float64
		for _, s := range perWorker {
			all = append(all, s...)
		}
		results = append(results, summarize(name, all, errs.Load(), elapsed, ""))
	}
	runPointGet("W3a_LinearGet_Leader_64w", leaderEP)
	if followerEP != "" {
		runPointGet("W3b_LinearGet_Follower_64w", followerEP)
	}

	const listKeys = 10000
	{
		var swg sync.WaitGroup
		for w := range 32 {
			swg.Add(1)
			go func(w int) {
				defer swg.Done()
				cli := leaderConns[w%connPool]
				for i := w; i < listKeys; i += 32 {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					_, err := cli.Put(ctx, fmt.Sprintf("/registry/pods/default/pod-%05d", i), realisticPodJSON(uint64(50000+i), 2048))
					cancel()
					if err != nil {
						fmt.Fprintf(os.Stderr, "seed pod %d: %v\n", i, err)
						os.Exit(1)
					}
				}
			}(w)
		}
		swg.Wait()
	}

	{
		const iters = 10
		lats := make([]float64, 0, iters)
		var errs int64
		cli := leaderConns[0]
		t0 := time.Now()
		for range iters {
			s := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			gr, err := cli.Get(ctx, "/registry/pods/default/", clientv3.WithPrefix())
			cancel()
			if err != nil || len(gr.Kvs) != listKeys {
				errs++
			} else {
				lats = append(lats, float64(time.Since(s).Microseconds())/1000.0)
			}
		}
		results = append(results, summarize("W4_List10k_20MB_Idle", lats, errs, time.Since(t0), ""))
	}

	{
		const writeWorkers = 32
		const listWorkers = 2
		const dur = 8 * time.Second
		vals := make([]string, writeWorkers)
		for w := range writeWorkers {
			vals[w] = realisticPodJSON(uint64(70000+w), 256)
		}
		writeLats := make([][]float64, writeWorkers)
		listLats := make([][]float64, listWorkers)
		var writeErrs, listErrs atomic.Int64
		stop := make(chan struct{})
		t0 := time.Now()
		var wg sync.WaitGroup
		for w := range writeWorkers {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				cli := leaderConns[w%connPool]
				lats := make([]float64, 0, 2048)
				keyIdx := w
				for {
					select {
					case <-stop:
						writeLats[w] = lats
						return
					default:
					}
					k := fmt.Sprintf("/registry/leases/kube-node-lease/node-%04d", keyIdx)
					rev := leaseRevs[keyIdx]
					s := time.Now()
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					tr, err := cli.Txn(ctx).
						If(clientv3.Compare(clientv3.ModRevision(k), "=", rev)).
						Then(clientv3.OpPut(k, vals[w])).
						Commit()
					cancel()
					if err != nil || !tr.Succeeded {
						writeErrs.Add(1)
					} else {
						leaseRevs[keyIdx] = tr.Header.Revision
						lats = append(lats, float64(time.Since(s).Microseconds())/1000.0)
					}
					keyIdx += writeWorkers
					if keyIdx >= leaseKeys {
						keyIdx = w
					}
				}
			}(w)
		}
		for r := range listWorkers {
			wg.Add(1)
			go func(r int) {
				defer wg.Done()
				cli := makeClient(leaderEP)
				defer cli.Close()
				lats := make([]float64, 0, 64)
				for {
					select {
					case <-stop:
						listLats[r] = lats
						return
					default:
					}
					s := time.Now()
					ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
					gr, err := cli.Get(ctx, "/registry/pods/default/", clientv3.WithPrefix())
					cancel()
					if err != nil || len(gr.Kvs) != listKeys {
						listErrs.Add(1)
					} else {
						lats = append(lats, float64(time.Since(s).Microseconds())/1000.0)
					}
				}
			}(r)
		}
		time.Sleep(dur)
		close(stop)
		wg.Wait()
		elapsed := time.Since(t0)
		var allW, allL []float64
		for _, s := range writeLats {
			allW = append(allW, s...)
		}
		for _, s := range listLats {
			allL = append(allL, s...)
		}
		results = append(results, summarize("W5a_MixedChurn_CAS_32w", allW, writeErrs.Load(), elapsed, ""))
		results = append(results, summarize("W5b_MixedChurn_List10k_2w", allL, listErrs.Load(), elapsed, ""))
	}

	results = append(results, runWatchBench("W6a_WatchFanout_500w_seq", "/registry/fanout-seq/", leaderEP, leaderConns, 500, 10, 500, 1))
	results = append(results, runWatchBench("W6b_WatchFanout_1000w_16w", "/registry/fanout-conc/", leaderEP, leaderConns, 1000, 10, 1600, 16))

	out := map[string]any{
		"label":     *label,
		"leader":    leaderEP,
		"follower":  followerEP,
		"workloads": results,
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
}
