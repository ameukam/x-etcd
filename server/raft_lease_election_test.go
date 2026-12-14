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

package server_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
)

type leaseVoter struct {
	id     uint64
	status func(context.Context) (*clientv3.StatusResponse, error)
}

type leaseReport struct {
	member uint64 // expected identity of the endpoint queried
	status *clientv3.StatusResponse
	err    error
}

func (r leaseReport) String() string {
	if r.member == 0 {
		return "stopped"
	}
	s := r.status
	if s == nil {
		return fmt.Sprintf("member=%d status=nil err=%v", r.member, r.err)
	}
	return fmt.Sprintf("member=%d header=%+v leader=%d term=%d index=%d applied=%d learner=%t errors=%q err=%v",
		r.member, s.Header, s.Leader, s.RaftTerm, s.RaftIndex, s.RaftAppliedIndex, s.IsLearner, s.Errors, r.err)
}

func (r leaseReport) valid(clusterID uint64) bool {
	s := r.status
	return r.err == nil && s != nil && s.Header != nil && !s.IsLearner && len(s.Errors) == 0 &&
		s.Header.ClusterId == clusterID && r.member != 0 && s.Header.MemberId == r.member &&
		s.RaftTerm != 0 && s.RaftTerm == s.Header.RaftTerm
}

type leaseElection struct {
	index int
	term  uint64
}

// A quorum of the original three voters must include the leader itself.
// Don't accept an older pair if a third voter has already observed a newer
// term, or if two leaders are reported for the same term.
func leaseQuorum(clusterID, afterTerm uint64, round [3]leaseReport) (leaseElection, bool) {
	var term uint64
	for _, r := range round {
		if r.valid(clusterID) {
			term = max(term, r.status.RaftTerm)
		}
	}
	if term <= afterTerm {
		return leaseElection{}, false
	}
	index := -1
	var leader uint64
	var witness bool
	for i, r := range round {
		if !r.valid(clusterID) || r.status.RaftTerm != term || r.status.Leader == 0 {
			continue
		}
		if leader != 0 && leader != r.status.Leader {
			return leaseElection{}, false
		}
		leader = r.status.Leader
		if r.member == leader {
			index = i
		} else {
			witness = true
		}
	}
	return leaseElection{index, term}, index >= 0 && witness
}

func observeLeaseElection(ctx context.Context, t *testing.T, clusterID uint64, voters [3]leaseVoter, previous *leaseElection) (leaseElection, error) {
	t.Helper()
	phase := "initial"
	var stopped, afterTerm uint64
	if previous != nil {
		phase = "reelection"
		stopped, afterTerm = voters[previous.index].id, previous.term
	}
	start := time.Now()
	deadline := start.Add(5 * time.Second)
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	for attempt := 1; ctx.Err() == nil && time.Now().Before(deadline); attempt++ {
		// Fresh, concurrent Status RPCs: a slow endpoint cannot serially
		// consume the other voters' budgets. Never carry a vote across polls.
		var round [3]leaseReport
		var wg sync.WaitGroup
		for i, voter := range voters {
			if voter.id == stopped {
				continue
			}
			wg.Go(func() {
				call, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
				defer cancel()
				s, err := voter.status(call)
				if err == nil {
					err = call.Err()
				}
				round[i] = leaseReport{voter.id, s, err}
			})
		}
		wg.Wait()
		end := time.Now()
		t.Logf("phase=%s stopped=%d after_term=%d round=%d elapsed=%s status=%v", phase, stopped, afterTerm, attempt, end.Sub(start), round)
		if ctx.Err() != nil || !end.Before(deadline) {
			break
		}
		if result, ok := leaseQuorum(clusterID, afterTerm, round); ok {
			t.Logf("phase=%s quorum leader=%d term=%d elapsed=%s", phase, voters[result.index].id, result.term, end.Sub(start))
			return result, nil
		}
		select {
		case <-ctx.Done():
		case <-poll.C:
		}
	}
	err := ctx.Err()
	if err == nil {
		err = context.DeadlineExceeded
	}
	return leaseElection{}, fmt.Errorf("phase=%s stopped=%d after_term=%d no leader quorum after %s: %w", phase, stopped, afterTerm, time.Since(start), err)
}

func leaseTestReport(member, leader, term uint64) leaseReport {
	return leaseReport{member: member, status: &clientv3.StatusResponse{
		Header: &pb.ResponseHeader{ClusterId: 102, MemberId: member, RaftTerm: term},
		Leader: leader, RaftTerm: term,
	}}
}

func TestLeaseElectionRequiresLiveQuorum(t *testing.T) {
	// Members 2 and 3 suffice when 1 is stopped or unreachable.
	good := [3]leaseReport{{}, leaseTestReport(2, 2, 3), leaseTestReport(3, 2, 3)}
	if got, ok := leaseQuorum(102, 2, good); !ok || got != (leaseElection{1, 3}) {
		t.Fatalf("rejected live quorum: %v", good)
	}
	for _, tc := range []struct {
		name   string
		change func(*[3]leaseReport)
	}{
		{"no leader", func(r *[3]leaseReport) { r[1].status.Leader, r[2].status.Leader = 0, 0 }},
		{"stopped leader", func(r *[3]leaseReport) { r[1].status.Leader, r[2].status.Leader = 1, 1 }},
		{"unknown leader", func(r *[3]leaseReport) { r[1].status.Leader, r[2].status.Leader = 9, 9 }},
		{"two followers without self report", func(r *[3]leaseReport) {
			r[0] = leaseTestReport(1, 2, 3)
			r[1].status = nil
		}},
		{"no witness", func(r *[3]leaseReport) { r[2].status.Leader = 0 }},
		{"split leaders", func(r *[3]leaseReport) { r[2].status.Leader = 3 }},
		{"split terms", func(r *[3]leaseReport) { r[2] = leaseTestReport(3, 2, 4) }},
		{"stale term", func(r *[3]leaseReport) { r[1], r[2] = leaseTestReport(2, 2, 2), leaseTestReport(3, 2, 2) }},
		{"zero term", func(r *[3]leaseReport) { r[1], r[2] = leaseTestReport(2, 2, 0), leaseTestReport(3, 2, 0) }},
		{"missing header", func(r *[3]leaseReport) { r[2].status.Header = nil }},
		{"wrong cluster", func(r *[3]leaseReport) { r[2].status.Header.ClusterId++ }},
		{"duplicate member", func(r *[3]leaseReport) { r[2].status.Header.MemberId = 2 }},
		{"torn term", func(r *[3]leaseReport) { r[2].status.Header.RaftTerm++ }},
		{"learner", func(r *[3]leaseReport) { r[2].status.IsLearner = true }},
		{"server error", func(r *[3]leaseReport) { r[2].status.Errors = []string{"unhealthy"} }},
		{"rpc error", func(r *[3]leaseReport) { r[2].err = context.DeadlineExceeded }},
		{"superseded pair", func(r *[3]leaseReport) { r[0] = leaseTestReport(1, 0, 4) }},
		{"conflicting pair", func(r *[3]leaseReport) { r[0] = leaseTestReport(1, 1, 3) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			round := [3]leaseReport{{}, leaseTestReport(2, 2, 3), leaseTestReport(3, 2, 3)}
			tc.change(&round)
			if got, ok := leaseQuorum(102, 2, round); ok {
				t.Fatalf("accepted %+v from %v", got, round)
			}
		})
	}
}

func TestLeaseElectionObservationWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The two survivors only name the same leader in different rounds.
		// An expired RPC must not turn those partial reports into a quorum.
		start := time.Now()
		var voters [3]leaseVoter
		for i := range voters {
			id := uint64(i + 1)
			voters[i] = leaseVoter{id, func(ctx context.Context) (*clientv3.StatusResponse, error) {
				if id == 1 {
					t.Error("queried stopped leader")
				}
				elapsed := time.Since(start)
				if elapsed == 0 {
					// Offset subsequent RPCs so the final one must be clipped.
					return leaseTestReport(id, 1, 2).status, nil
				}
				if (elapsed < time.Second && id == 2) || (elapsed >= time.Second && id == 3) {
					return leaseTestReport(id, 2, 3).status, nil
				}
				<-ctx.Done()
				return leaseTestReport(id, 2, 3).status, ctx.Err()
			}}
		}
		_, err := observeLeaseElection(t.Context(), t, 102, voters, &leaseElection{0, 2})
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 5*time.Second {
			t.Fatalf("expected bounded reelection failure, elapsed=%s err=%v", time.Since(start), err)
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var voters [3]leaseVoter
	for i := range voters {
		id := uint64(i + 1)
		voters[i] = leaseVoter{id, func(context.Context) (*clientv3.StatusResponse, error) {
			cancel()
			return leaseTestReport(id, 1, 2).status, nil
		}}
	}
	if _, err := observeLeaseElection(ctx, t, 102, voters, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("accepted canceled initial election: %v", err)
	}
}
