// Command x-etcd-ab runs the reproducible W1-W6b Kubernetes-style A/B workload
// suite against any etcd v3 wire-compatible cluster (x-etcd or upstream etcd).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

type WorkloadResult struct {
	Name      string      `json:"name"`
	Unit      string      `json:"ops_unit"`
	Latency   string      `json:"latency"`
	Ops       int64       `json:"ops"`
	Attempts  int64       `json:"attempts,omitempty"`
	Errors    int64       `json:"errors"`
	Sec       float64     `json:"sec"`
	OpsSec    float64     `json:"ops_sec"`
	P50Ms     float64     `json:"p50_ms"`
	P95Ms     float64     `json:"p95_ms"`
	P99Ms     float64     `json:"p99_ms"`
	SamplesMs []float64   `json:"samples_ms,omitempty"`
	WindowSec float64     `json:"window_sec,omitempty"`
	Offered   int64       `json:"offered,omitempty"`
	Overload  int64       `json:"overload"`
	MaxLagMs  float64     `json:"max_start_lag_ms,omitempty"`
	Watch     *watchStats `json:"watch,omitempty"`
}

func (r WorkloadResult) valid() bool {
	return r.Ops > 0 && r.Sec > 0 && r.Errors == 0 && r.Overload == 0 &&
		(r.Offered == 0 || r.Ops == r.Offered) &&
		(r.Watch == nil || (!r.Watch.TimedOut && r.Ops == r.Watch.Expected))
}

// Nearest rank: the ceil(p*N/100)-th observation, with ranks starting at 1.
func pct(sorted []float64, p int) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[(len(sorted)*p-1)/100]
}

func summarize(name string, lats []float64, errs int64, dur time.Duration) WorkloadResult {
	slices.Sort(lats)
	sec := dur.Seconds()
	ops := int64(len(lats))
	return WorkloadResult{
		Name:     name,
		Unit:     "successful_request",
		Latency:  "request_to_response",
		Ops:      ops,
		Attempts: ops + errs,
		Errors:   errs,
		Sec:      sec,
		OpsSec:   float64(ops) / sec,
		P50Ms:    pct(lats, 50),
		P95Ms:    pct(lats, 95),
		P99Ms:    pct(lats, 99),
	}
}

func idleListResult(samples []float64, scheduled int, elapsed time.Duration) WorkloadResult {
	// Keep acquisition order, not just order statistics, for block resampling.
	r := summarize("W4_List_Idle", slices.Clone(samples), int64(scheduled-len(samples)), elapsed)
	r.SamplesMs = samples
	r.Unit = "completed_list"
	return r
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
		leaderEP, followerEP = "", ""
		var leader uint64
		ready := true
		for _, ep := range eps {
			cli := makeClient(ep)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			st, err := cli.Status(ctx, ep)
			cancel()
			_ = cli.Close()
			if err != nil || st.Header == nil || st.Leader == 0 || (leader != 0 && st.Leader != leader) {
				ready = false
				continue
			}
			leader = st.Leader
			if leader == st.Header.MemberId {
				leaderEP = ep
			} else if followerEP == "" {
				followerEP = ep
			}
		}
		if ready && leaderEP != "" && (len(eps) == 1 || followerEP != "") {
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

func main() {
	os.Exit(run())
}

func run() int {
	endpointsFlag := flag.String("endpoints", "", "comma-separated client endpoints")
	label := flag.String("label", "target", "run label")
	samples := flag.Int("w4-samples", 2000, "serial idle LIST attempts (minimum 1000 outside smoke mode)")
	rate := flag.Int("w5-write-rate", 1000, "fixed offered CAS arrivals per second")
	smoke := flag.Bool("smoke", false, "tiny fixtures and short windows for local checks only (default 3 idle LISTs)")
	pilot := flag.Bool("list-pilot", false, "run only the fixed isolated LIST protocol on a fresh cluster")
	pressure := flag.Int("pressure-rate", 0, "run only lease pressure at 1000, 3250, 6500 or 9000 arrivals/s")
	flag.String("headroom", "", "fixed headroom stage: scheduler, memory, normal, probe, delay or long")
	flag.String("writers", "", "headroom writers: 32 or 256")
	flag.String("pulse", "", "fixed pulse cell: A, B, C or D")
	flag.Parse()
	explicit := make(map[string]string)
	flag.Visit(func(f *flag.Flag) { explicit[f.Name] = f.Value.String() })
	_, headroomRequested := explicit["headroom"]
	_, writersRequested := explicit["writers"]
	_, pulseRequested := explicit["pulse"]
	if headroomRequested || writersRequested || pulseRequested {
		parse := headroomPlan
		if pulseRequested {
			parse = pulsePlan
		}
		plan, eps, ok := parse(explicit, runtime.GOMAXPROCS(0))
		if !ok || flag.NArg() != 0 {
			flag.Usage()
			return 2
		}
		var err error
		if plan.stage == "scheduler" {
			err = json.NewEncoder(os.Stdout).Encode(runScheduler(*label, plan))
		} else {
			leader, follower := waitReady(eps)
			err = runPressure(*label, leader, follower, eps, plan)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}
	if _, requested := explicit["pressure-rate"]; requested {
		pressureConflict := false
		for name := range explicit {
			if name != "endpoints" && name != "label" && name != "pressure-rate" {
				pressureConflict = true
			}
		}
		eps := strings.Split(*endpointsFlag, ",")
		if pressureConflict || flag.NArg() != 0 || !pressureConfigOK(*pressure, eps) {
			flag.Usage()
			return 2
		}
		leader, follower := waitReady(eps)
		plan := mixedPlan{rate: *pressure, writers: writeWorkers, window: pressureWindow}
		if err := runPressure(*label, leader, follower, eps, plan); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}
	if *pilot {
		conflict := false
		flag.Visit(func(f *flag.Flag) {
			if f.Name == "smoke" || f.Name == "w4-samples" || f.Name == "w5-write-rate" {
				conflict = true
			}
		})
		eps := strings.Split(*endpointsFlag, ",")
		if conflict || len(eps) != 3 || flag.NArg() != 0 {
			flag.Usage()
			return 2
		}
		leader, follower := waitReady(eps)
		if err := runListPilot(*label, leader, follower, eps); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}

	if *smoke {
		explicit := false
		flag.Visit(func(f *flag.Flag) { explicit = explicit || f.Name == "w4-samples" })
		if !explicit {
			*samples = 3
		}
	}
	if *endpointsFlag == "" || flag.NArg() != 0 || *samples < 1 || (!*smoke && *samples < 1000) || *rate < 1 || *rate > 1_000_000 {
		flag.Usage()
		return 2
	}
	writeDur, readDur, mixedDur := 6*time.Second, 4*time.Second, 8*time.Second
	listKeys, seqWatchers, seqPuts, concWatchers, concPuts := 10000, 500, 500, 1000, 1600
	if *smoke {
		writeDur, readDur, mixedDur = 100*time.Millisecond, 100*time.Millisecond, time.Second
		listKeys, seqWatchers, seqPuts, concWatchers, concPuts = 100, 10, 8, 20, 32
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
		dur := writeDur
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
		results = append(results, summarize("W1_LeaseCAS_256B_64w", all, errs.Load(), elapsed))
	}

	{
		const workers = 32
		dur := writeDur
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
		results = append(results, summarize("W2_PodPut_20KB_32w", all, errs.Load(), elapsed))
	}

	runPointGet := func(name, targetEP string) {
		conns := make([]*clientv3.Client, connPool)
		for i := range connPool {
			conns[i] = makeClient(targetEP)
		}
		defer closeAll(conns)
		const workers = 64
		dur := readDur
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
		results = append(results, summarize(name, all, errs.Load(), elapsed))
	}
	runPointGet("W3a_LinearGet_Leader_64w", leaderEP)
	if followerEP != "" {
		runPointGet("W3b_LinearGet_Follower_64w", followerEP)
	}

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

	lats := make([]float64, 0, *samples)
	t0 := time.Now()
	for range *samples {
		if ms, ok := listPods(leaderConns[0], listKeys); ok {
			lats = append(lats, ms)
		}
	}
	results = append(results, idleListResult(lats, *samples, time.Since(t0)))
	plan := mixedPlan{rate: *rate, writers: writeWorkers, window: mixedDur}
	writes, lists, err := runMixed(leaderEP, leaderConns, leaseRevs, listKeys, plan, "", nil)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	results = append(results, writes, lists)
	results = append(results, runWatchBench("W6a_WatchFanout_seq", "/registry/fanout-seq/", leaderEP, leaderConns, seqWatchers, 10, seqPuts, 1))
	results = append(results, runWatchBench("W6b_WatchFanout_concurrent", "/registry/fanout-conc/", leaderEP, leaderConns, concWatchers, 10, concPuts, 16))

	valid := true
	for _, r := range results {
		fmt.Fprintf(os.Stderr, "[PHASE] %s %s=%d err=%d %s_p99=%.3fms",
			r.Name, r.Unit, r.Ops, r.Errors, r.Latency, r.P99Ms)
		if r.Offered > 0 {
			fmt.Fprintf(os.Stderr, " offered=%d overload=%d", r.Offered, r.Overload)
		}
		if r.Watch == nil {
			fmt.Fprintf(os.Stderr, " attempts=%d", r.Attempts)
		} else {
			fmt.Fprintf(os.Stderr, " expected=%d incomplete=%d timeout=%t", r.Watch.Expected, r.Watch.Incomplete, r.Watch.TimedOut)
		}
		fmt.Fprintln(os.Stderr)
		valid = valid && r.valid()
	}
	out := map[string]any{
		"label": *label, "leader": leaderEP, "follower": followerEP, "endpoints": eps,
		"valid": valid, "workloads": results,
		"config": map[string]any{
			"smoke": *smoke, "percentile": "nearest_rank", "list_keys": listKeys,
			"write_sec": writeDur.Seconds(), "read_sec": readDur.Seconds(),
			"w4_samples": *samples, "w5_write_rate": *rate, "w5_window_sec": mixedDur.Seconds(),
			"w5_write_workers": writeWorkers, "w5_list_workers": listWorkers,
			"w6_connections": 10, "w6a_watchers": seqWatchers, "w6a_puts": seqPuts,
			"w6b_watchers": concWatchers, "w6b_puts": concPuts,
		},
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if !valid {
		return 1
	}
	return 0
}
