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
	"net/netip"
	"strings"
	"sync"
	"time"
)

type mixedPlan struct {
	stage    string
	rate     int
	writers  int
	window   time.Duration
	listRate int
}

func (p mixedPlan) slots() int { return p.rate * int(p.window/time.Second) }

func headroomPlan(flags map[string]string, procs int) (mixedPlan, []string, bool) {
	p := mixedPlan{stage: flags["headroom"], rate: 6500, window: pressureWindow}
	if procs != 4 || strings.TrimSpace(flags["label"]) == "" {
		return p, nil, false
	}
	switch flags["writers"] {
	case "32":
		p.writers = 32
	case "256":
		p.writers = 256
	default:
		return p, nil, false
	}
	members := 3
	switch p.stage {
	case "scheduler":
		return p, nil, len(flags) == 3
	case "memory":
		members = 1
	case "normal", "probe", "delay":
	case "long":
		if p.writers != 256 {
			return p, nil, false
		}
		p.window = 30 * time.Second
	default:
		return p, nil, false
	}
	eps, ok := localMembers(flags["endpoints"], members)
	return p, eps, ok && len(flags) == 4
}

func localMembers(endpoints string, members int) ([]string, bool) {
	eps := strings.Split(endpoints, ",")
	if len(eps) != members {
		return nil, false
	}
	// The HTTP listener is always on 127.0.0.1, even for another loopback
	// client address. Distinct member ports must map to distinct scrapes.
	seen := make(map[uint16]bool)
	for _, ep := range eps {
		addr, err := netip.ParseAddrPort(ep)
		port := addr.Port()
		if err != nil || !addr.Addr().IsLoopback() || port == 0 || seen[port] || (members == 3 && port > 65533) {
			return nil, false
		}
		seen[port] = true
	}
	return eps, true
}

type schedulerResult struct {
	Label      string  `json:"label"`
	Stage      string  `json:"stage"`
	Writers    int     `json:"writers"`
	Offered    int     `json:"offered"`
	Dispatched int     `json:"dispatched"`
	Missed     int64   `json:"missed"`
	Sec        float64 `json:"sec"`
	MaxLagMs   float64 `json:"max_start_lag_ms"`
}

func runScheduler(label string, p mixedPlan) schedulerResult {
	r := schedulerResult{Label: label, Stage: p.stage, Writers: p.writers, Offered: p.slots()}
	stats := make([]arrivalStats, p.writers)
	var wg sync.WaitGroup
	start := time.Now()
	for w := range stats {
		wg.Go(func() {
			stats[w] = runArrivals(start, p.window, r.Offered, w, p.writers, func(int) bool { return true })
		})
	}
	wg.Wait()
	r.Sec = time.Since(start).Seconds()
	for _, s := range stats {
		r.Dispatched += len(s.lats)
		r.Missed += s.overload
		r.MaxLagMs = max(r.MaxLagMs, float64(s.maxLag)/1e6)
	}
	return r
}
