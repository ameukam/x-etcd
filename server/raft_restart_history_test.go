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

//go:build unix

package server

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/mvcc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const restartChildDir = "XETCD_RESTART_HISTORY_CHILD_DIR"

// New normally bypasses Raft for one member. Attach the same node, WAL and
// asynchronous MVCC apply path used for multiple voters, on both opens.
func restartHistoryVoter(t *testing.T, dir string, hook func(int64, []mvcc.Event)) *Server {
	t.Helper()
	const local = "127.0.0.1:0"
	cfg := Config{
		Name: "restart", MemberID: 1, ListenAddr: local, PeerAddr: local,
		InitialCluster:        []Peer{{ID: 1, Name: "restart", PeerAddr: local}},
		Backend:               DefaultBackendConfig(dir),
		RaftHeartbeatInterval: 20 * time.Millisecond,
		RaftElectionTimeout:   200 * time.Millisecond,
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Stop(); err != nil {
			t.Error(err)
		}
	})
	s.raft, err = newRaftNode(s, s.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if s.raft.wal == nil {
		t.Fatal("missing file-backed Raft WAL")
	}
	s.store.SetAsyncApply(true)
	if hook != nil {
		s.store.SetWatchActiveFn(func() bool { return true })
		s.store.SetCommitHook(hook)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	return s
}

// Only the server dies. The parent owns the clients and their logical clock.
// The seed fixes the cut and dispatch schedule, not the winner of a race.
func TestRaftRestartHistory(t *testing.T) {
	if dir := os.Getenv(restartChildDir); dir != "" {
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		s := restartHistoryVoter(t, dir, func(rev int64, events []mvcc.Event) {
			// ApplyBatch has published this revision but cannot return to
			// the Raft waiters until the hook returns. No extra sync here.
			for _, ev := range events {
				if value := string(ev.Kv.Value); strings.HasPrefix(value, "cut-") {
					fmt.Println("published", rev, value)
					<-ctx.Done()
				}
			}
		})
		fmt.Println(s.Addr())
		<-ctx.Done()
		t.Fatal("parent did not kill server at publication barrier")
	}
	for _, seed := range []uint64{17, 41, 97} {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			runRestartHistory(t, seed)
		})
	}
}

func runRestartHistory(t *testing.T, seed uint64) {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 0))
	cut := 2 + rng.IntN(5) // complete this many races before interrupting the next
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestRaftRestartHistory$", "-test.timeout=30s")
	cmd.Env = append(os.Environ(), restartChildDir+"="+dir)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		if stderr.Len() != 0 {
			t.Errorf("unexpected child diagnostics: %s", stderr.String())
		}
	}()
	control := bufio.NewReader(out)
	var addr string
	if _, err := fmt.Fscan(control, &addr); err != nil {
		t.Fatalf("waiting for child address: %v", err)
	}
	var clients [3]pb.KVClient
	for i := range clients {
		conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithNoProxy(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		clients[i] = pb.NewKVClient(conn)
	}
	h := linHistory{linModel: linRegister}
	initial, err := clients[0].Put(ctx, &pb.PutRequest{Key: []byte(h.keys[0]), Value: []byte(h.seed[0])})
	if err != nil || initial.Header == nil {
		t.Fatalf("seed Put: %+v, %v", initial, err)
	}
	seedRev := initial.Header.Revision
	values := []string{h.seed[0]}
	var published int64
	var winner string
	kill := func() {
		var phase string
		if _, err := fmt.Fscan(control, &phase, &published, &winner); err != nil || phase != "published" {
			t.Fatalf("waiting for publication: phase=%q err=%v", phase, err)
		}
		if err := cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		var exit *exec.ExitError
		if err := cmd.Wait(); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL || ctx.Err() != nil {
			t.Fatalf("expected deliberate SIGKILL: wait=%v context=%v", err, ctx.Err())
		}
	}

	// Both writers independently read before either compares. The reader
	// races the first pair of CASes, then joins a randomly chosen wave.
	// In the interrupted round it finishes before the two ambiguous CASes.
	var completed, ambiguous int
	for round := 0; round <= cut; round++ {
		crash := round == cut
		reads := []linEvent{{kind: linWriterRead}, {kind: linWriterRead}}
		writes := []linEvent{{kind: linCAS}, {kind: linCAS}}
		if crash || (round != 0 && rng.IntN(2) == 0) {
			reads = append(reads, linEvent{kind: linRead})
		} else {
			writes = append(writes, linEvent{kind: linRead})
		}
		restartWave(ctx, &h, clients, reads, rng, nil)
		for _, e := range reads {
			if e.err != nil {
				t.Fatalf("read: %+v", e)
			}
			completed++
		}
		for i := range 2 {
			writes[i].mods = reads[i].mods
			writes[i].values[0] = fmt.Sprintf("w%d-%d", i, round)
			if crash {
				writes[i].values[0] = fmt.Sprintf("cut-%d", i)
			}
		}
		if crash {
			restartWave(ctx, &h, clients, writes, rng, kill)
		} else {
			restartWave(ctx, &h, clients, writes, rng, nil)
		}
		for _, e := range writes {
			if crash {
				if status.Code(e.err) != codes.Unavailable {
					t.Fatalf("expected lost CAS response: %+v", e)
				}
				ambiguous++
				continue
			}
			if e.err != nil {
				t.Fatalf("pre-cut operation: %+v", e)
			}
			completed++
			if e.succeeded {
				values = append(values, e.values[0])
			}
		}
		if !crash && len(values) != round+2 {
			t.Fatalf("expected exactly one acknowledged winner in round %d: %+v", round, writes)
		}
	}

	s := restartHistoryVoter(t, dir, nil)
	final, ok := h.read(t, s, linFinal, 5*time.Second)
	if !ok {
		t.Fatalf("post-restart linearizable Range: %v", final.err)
	}
	t.Logf("seed=%d cut=%d completed=%d ambiguous=%d recovered_revision=%d winner=%s", seed, cut, completed, ambiguous, final.rev, winner)
	if err := h.check(seedRev, h.events); err != nil {
		t.Fatalf("non-linearizable restart history: %v; events=%+v", err, h.events)
	}
	// The model alone could omit an ambiguous CAS. The publication witness
	// independently pins its actual effect, including which writer won.
	values = append(values, winner)
	if final.rev != published || final.values[0] != winner || published != seedRev+int64(len(values)-1) {
		t.Fatalf("publication %d=%q, recovered %+v", published, winner, final)
	}
	if applied := checkReplayState(t, s.backend, len(values)); applied != s.raft.appliedIndex.Load() {
		t.Fatalf("recovered applied marker %d disagrees with running voter", applied)
	}
	records, rev, _, err := s.store.ScanHistory(seedRev, []byte(h.keys[0]), nil, false)
	if err != nil || rev != final.rev || len(records) != len(values) {
		t.Fatalf("recovered history: records=%d rev=%d err=%v", len(records), rev, err)
	}
	for i, record := range records {
		kv := record.Kv
		if kv.CreateRevision != seedRev || kv.ModRevision != seedRev+int64(i) || kv.Version != int64(i+1) || string(kv.Value) != values[i] {
			t.Fatalf("recovered record %d: %+v, expected %q", i, kv, values[i])
		}
	}

	// Keep the real invocation/return interval. Neither rolling back past an
	// acknowledged CAS nor inventing a value at the ambiguous revision is legal.
	last := &h.events[len(h.events)-1]
	last.rev, last.mods, last.values = seedRev, h.mods(seedRev), h.seed
	if h.check(seedRev, h.events) == nil {
		t.Fatal("checker accepted a recovered rollback to the seed")
	}
	*last = final
	last.values[0] = "never-proposed"
	if h.check(seedRev, h.events) == nil {
		t.Fatal("checker accepted a phantom recovered value")
	}
}

func restartWave(ctx context.Context, h *linHistory, clients [3]pb.KVClient, wave []linEvent, rng *rand.Rand, kill func()) {
	var invoked, done sync.WaitGroup
	invoked.Add(len(wave))
	for _, i := range rng.Perm(len(wave)) {
		done.Go(func() {
			e := &wave[i]
			key := []byte(h.keys[0])
			if e.kind == linCAS {
				req := &pb.TxnRequest{
					Compare: []*pb.Compare{{Key: key, Target: pb.Compare_MOD, Result: pb.Compare_EQUAL,
						TargetUnion: &pb.Compare_ModRevision{ModRevision: e.mods[0]}}},
					Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{Key: key, Value: []byte(e.values[0])},
					}}},
				}
				e.start = h.clock.Add(1)
				invoked.Done()
				res, err := clients[i].Txn(ctx, req)
				e.end = h.clock.Add(1)
				e.err = err
				if err == nil {
					if res.Header == nil || (res.Succeeded && len(res.Responses) != 1) || (!res.Succeeded && len(res.Responses) != 0) {
						e.err = fmt.Errorf("malformed CAS response: %+v", res)
						return
					}
					e.rev, e.succeeded = res.Header.Revision, res.Succeeded
				}
				return
			}
			e.start = h.clock.Add(1)
			invoked.Done()
			res, err := clients[i].Range(ctx, &pb.RangeRequest{Key: key})
			e.end = h.clock.Add(1)
			e.err = err
			if err == nil {
				if res.Header == nil || len(res.Kvs) != 1 || string(res.Kvs[0].Key) != h.keys[0] {
					e.err = fmt.Errorf("malformed Range response: %+v", res)
					return
				}
				e.rev, e.mods[0], e.values[0] = res.Header.Revision, res.Kvs[0].ModRevision, string(res.Kvs[0].Value)
			}
		})
	}
	if kill != nil {
		invoked.Wait()
		defer done.Wait() // also join clients if the cut fails via t.Fatal
		kill()
	}
	done.Wait()
	h.events = append(h.events, wave...)
}
