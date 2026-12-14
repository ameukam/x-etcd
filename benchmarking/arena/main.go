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

// Command arena drives disposable loopback or isolated three-zone clusters.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

func dial(ep string) *clientv3.Client {
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{ep}, DialTimeout: 3 * time.Second})
	if err != nil {
		panic(err)
	}
	return c
}

func latency(us []int64) map[string]int64 {
	slices.Sort(us)
	pick := func(p int) int64 {
		if len(us) == 0 {
			return 0
		}
		return us[(len(us)*p-1)/100]
	}
	return map[string]int64{"n": int64(len(us)), "p50": pick(50), "p95": pick(95), "p99": pick(99), "max": pick(100)}
}

type observation struct {
	Leader   string         `json:"leader"`
	Follower string         `json:"follower"`
	Term     uint64         `json:"term"`
	Result   map[string]any `json:"result"`
	Error    string         `json:"error,omitempty"`
}

func observe(eps []string, clients []*clientv3.Client, out *observation) error {
	var last error
	for until := time.Now().Add(20 * time.Second); time.Now().Before(until); {
		var leader, term, cluster uint64
		var primary, secondary string
		seen := make(map[uint64]bool)
		last = nil
		for i, ep := range eps {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			s, err := clients[i].Status(ctx, ep)
			cancel()
			if err != nil {
				last = err
				break
			}
			if s.Header == nil || s.Leader == 0 || s.RaftTerm == 0 || seen[s.Header.MemberId] ||
				(i > 0 && (s.Leader != leader || s.RaftTerm != term || s.Header.ClusterId != cluster)) {
				last = fmt.Errorf("no common cluster, leader and term at %s", ep)
				break
			}
			seen[s.Header.MemberId] = true
			leader, term, cluster = s.Leader, s.RaftTerm, s.Header.ClusterId
			if s.Header.MemberId == leader {
				primary = ep
			} else if secondary == "" {
				secondary = ep
			}
		}
		if last == nil && primary != "" && secondary != "" {
			out.Leader, out.Follower, out.Term = primary, secondary, term
			return nil
		}
		if last == nil {
			last = errors.New("leader outside live set")
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("status deadline: %w", last)
}

func canary(mode string, eps []string, clients []*clientv3.Client, out *observation) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	leader := clients[slices.Index(eps, out.Leader)]
	out.Result["bytes"] = 0
	for i, key := range []string{"/before", "/after"} {
		value := strings.Repeat(key[1:2], 256)
		if (i == 0 && mode == "seed") || (i == 1 && mode == "verify") {
			put, err := leader.Put(ctx, key, value)
			if err != nil {
				return err
			}
			out.Result["bytes"], out.Result["revision"] = len(value), put.Header.Revision
		}
		var revision int64
		for j, c := range clients {
			resp, err := c.Get(ctx, key)
			if err != nil {
				return fmt.Errorf("%s on %s: %w", key, eps[j], err)
			}
			if len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != value || resp.Kvs[0].Version != 1 ||
				(j != 0 && resp.Kvs[0].ModRevision != revision) {
				return fmt.Errorf("canary %s missing or inconsistent on %s", key, eps[j])
			}
			revision = resp.Kvs[0].ModRevision
		}
		out.Result[key[1:]] = revision
		if mode == "seed" {
			break
		}
	}
	return nil
}

func run(args []string, out *observation) error {
	zonal := len(args) > 0 && args[0] == "zonal"
	if zonal {
		args = args[1:]
	}
	if len(args) < 2 {
		return errors.New("expected mode and endpoints")
	}
	mode, eps := args[0], strings.Split(args[1], ",")
	if len(eps) < 2 || len(eps) > 3 {
		return errors.New("expected two or three live members")
	}
	for i, ep := range eps {
		addr, err := netip.ParseAddrPort(ep)
		allowed := addr.Addr().String() == "127.0.0.1"
		if zonal {
			allowed = slices.Contains(voters, ep)
		}
		if err != nil || !allowed || addr.Port() == 0 || ep != addr.String() || slices.Contains(eps[:i], ep) {
			return errors.New("expected distinct endpoints in the selected fixture")
		}
	}
	clients := make([]*clientv3.Client, len(eps))
	for i, ep := range eps {
		clients[i] = dial(ep)
		defer clients[i].Close()
	}
	if err := observe(eps, clients, out); err != nil {
		return err
	}
	out.Result = make(map[string]any)
	var err error
	switch {
	case zonal && mode == "renew" && len(args) == 2 && len(eps) == 3:
		return renewIndex(clients[slices.Index(eps, out.Leader)], out)
	case zonal && mode == "resolve" && len(args) == 2 && len(eps) == 3:
		return resolveMinority(clients, out)
	case zonal && mode == "sustain" && len(args) == 2 && len(eps) == 3:
		out.Result, err = runGrid(out.Leader, 256, 6500, 60)
	case zonal && mode == "shift" && len(args) == 3 && len(eps) == 3:
		size, _ := strconv.Atoi(args[2])
		if size != 20480 && size != 102400 {
			return errors.New("unknown displacement")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		extra := make([]byte, size)
		_, _ = rand.NewChaCha8([32]byte{1}).Read(extra)
		extra[0] = 255
		if _, err := clients[slices.Index(eps, out.Leader)].Put(ctx, "/extra", string(extra)); err != nil {
			return err
		}
		out.Result, err = runSizes(out.Leader, size)
		out.Result["bytes"] = out.Result["bytes"].(int64) + int64(size)
	case mode == "ready" && len(args) == 2:
		return nil
	case (mode == "seed" || mode == "verify" || mode == "check") && len(args) == 2:
		return canary(mode, eps, clients, out)
	case mode == "pressure" && len(args) == 4 && len(eps) == 3:
		width, _ := strconv.Atoi(args[2])
		rate, _ := strconv.Atoi(args[3])
		out.Result, err = runGrid(out.Leader, width, rate, gridSeconds)
	case mode == "sizes" && len(args) == 3 && len(eps) == 3:
		size, _ := strconv.Atoi(args[2])
		if !slices.Contains([]int{256, 2048, 20480, 102400}, size) {
			return errors.New("unknown object size")
		}
		out.Result, err = runSizes(out.Leader, size)
	default:
		return errors.New("unexpected mode or arguments")
	}
	return err
}

func main() {
	var out observation
	args := os.Args[1:]
	var err error
	if len(args) == 3 && args[0] == "zonal" && args[1] == "minority" {
		err = minority(args[2], &out)
	} else {
		err = run(args, &out)
	}
	if err != nil {
		out.Error = err.Error()
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if out.Error != "" {
		os.Exit(1)
	}
}
