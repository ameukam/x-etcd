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
	"bufio"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	isLeader      = "etcd_server_is_leader"
	leaderChanges = "etcd_server_leader_changes_seen_total"
	walSeconds    = "etcd_disk_wal_fsync_duration_seconds_sum"
)

var requiredCounters = []string{
	isLeader, leaderChanges, walSeconds,
	"etcd_disk_wal_fsync_duration_seconds_count",
	"etcd_server_proposals_failed_total",
}

var diagnosticName = regexp.MustCompile(`^headroom_[a-zA-Z0-9_]+$`)

type counters map[string]float64

func readCounters(r io.Reader, diagnostic bool) (counters, error) {
	values := make(counters)
	s := bufio.NewScanner(r)
	for s.Scan() {
		fields := strings.Fields(s.Text())
		if len(fields) == 0 {
			continue
		}
		name := fields[0]
		if strings.HasPrefix(name, "headroom_") {
			if !diagnostic || !diagnosticName.MatchString(name) {
				return nil, fmt.Errorf("unexpected metric %q", name)
			}
		} else if !slices.Contains(requiredCounters, name) {
			continue
		}
		if _, ok := values[name]; ok || len(fields) != 2 {
			return nil, fmt.Errorf("duplicate or malformed metric %s", name)
		}
		v, err := strconv.ParseFloat(fields[1], 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || (name != walSeconds && math.Trunc(v) != v) {
			return nil, fmt.Errorf("invalid %s value %q", name, fields[1])
		}
		values[name] = v
	}
	if err := s.Err(); err != nil {
		return nil, err
	}
	for _, name := range requiredCounters {
		if _, ok := values[name]; !ok {
			return nil, fmt.Errorf("missing metric %s", name)
		}
	}
	if diagnostic && len(values) == len(requiredCounters) {
		return nil, fmt.Errorf("missing headroom counters")
	}
	return values, nil
}

func scrapeMember(client *http.Client, ep string, diagnostic bool) (counters, error) {
	// headroomPlan already checked the address and the port offset.
	port := netip.MustParseAddrPort(ep).Port() + 2
	resp, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", port))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("metrics: %s", resp.Status)
	}
	return readCounters(resp.Body, diagnostic)
}

type telemetry struct {
	endpoints     []string
	diagnostic    bool
	before, after []counters
}

func (m *telemetry) snapshot(leader string, before []counters) ([]counters, error) {
	client := &http.Client{
		Transport:     &http.Transport{DisableKeepAlives: true}, // no environment proxy
		Timeout:       2 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	values := make([]counters, len(m.endpoints))
	for i, ep := range m.endpoints {
		v, err := scrapeMember(client, ep, m.diagnostic)
		if err != nil {
			return nil, fmt.Errorf("metrics for %s: %w", ep, err)
		}
		values[i] = v
	}
	return values, m.validate(leader, before, values)
}

func (m *telemetry) validate(leader string, before, values []counters) error {
	for i, ep := range m.endpoints {
		v := values[i]
		want := 0.0
		if ep == leader {
			want = 1
		}
		if v[isLeader] != want {
			return fmt.Errorf("%s: is_leader=%g, expected leader %s", ep, v[isLeader], leader)
		}
		if i > 0 && !mapsSameKeys(v, values[0]) {
			return fmt.Errorf("%s: inconsistent member counter set", ep)
		}
		if before == nil {
			continue
		}
		if !mapsSameKeys(v, before[i]) || v[leaderChanges] != before[i][leaderChanges] {
			return fmt.Errorf("%s: counter set or leadership changed", ep)
		}
		for name, prev := range before[i] {
			if v[name] < prev {
				return fmt.Errorf("%s: counter %s decreased", ep, name)
			}
		}
	}
	return nil
}

func mapsSameKeys(a, b counters) bool {
	if len(a) != len(b) {
		return false
	}
	for name := range a {
		if _, ok := b[name]; !ok {
			return false
		}
	}
	return true
}
