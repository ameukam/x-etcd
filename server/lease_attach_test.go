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

package server

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	"github.com/ameukam/x-etcd/storage"
)

func TestRevokedLeaseAttachment(t *testing.T) {
	for _, n := range []int{1, 3} {
		t.Run(fmt.Sprintf("members=%d", n), func(t *testing.T) {
			peers := make([]Peer, n)
			for i := range peers {
				peers[i] = Peer{ID: uint64(i + 1), Name: fmt.Sprintf("n%d", i), PeerAddr: freeAddr(t)}
			}
			cfg := make([]Config, n)
			for i, p := range peers {
				cfg[i] = Config{
					Name: p.Name, MemberID: p.ID, ClusterID: 31, PeerAddr: p.PeerAddr, InitialCluster: peers,
					ListenAddr: "127.0.0.1:0", Backend: storage.Config{Type: "pebble", Dir: t.TempDir()},
					RaftHeartbeatInterval: 25 * time.Millisecond, RaftElectionTimeout: 250 * time.Millisecond,
				}
			}
			nodes, err := StartCluster(cfg)
			if err != nil {
				t.Fatal(err)
			}
			for _, node := range nodes {
				t.Cleanup(func() {
					if err := node.Stop(); err != nil {
						t.Error(err)
					}
				})
			}
			s := nodes[0]
			if n > 1 {
				waitUntil(t, 5*time.Second, func() bool { return s.leaderID() != 0 })
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			live, err := s.LeaseGrant(ctx, &pb.LeaseGrantRequest{TTL: 30})
			if err != nil {
				t.Fatal(err)
			}
			stale, err := s.LeaseGrant(ctx, &pb.LeaseGrantRequest{TTL: 30})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.LeaseRevoke(ctx, &pb.LeaseRevokeRequest{ID: stale.ID}); err != nil {
				t.Fatal(err)
			}

			put := func(key string, lease int64) *pb.RequestOp {
				return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{
					Key: []byte(key), Value: []byte("value"), Lease: lease,
				}}}
			}
			invalid := put("/invalid", stale.ID)
			// An invalid lease in an unselected branch cannot veto a valid write.
			seed, err := s.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{put("/seed", live.ID)}, Failure: []*pb.RequestOp{invalid}})
			if err != nil || !seed.Succeeded {
				t.Fatalf("seed: %+v, %v", seed, err)
			}
			if _, err := s.Put(ctx, &pb.PutRequest{Key: []byte("/direct"), Lease: stale.ID}); !errors.Is(err, rpctypes.ErrLeaseNotFound) {
				t.Errorf("Put with revoked lease: %v", err)
			}
			// The invalid nested Put must discard the preceding attachment and
			// detachment as well as their records, revision and watch events.
			nested := &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
				Compare: []*pb.Compare{{Key: []byte("/seed"), Target: pb.Compare_VERSION,
					Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Version{Version: 0}}},
				Failure: []*pb.RequestOp{invalid},
			}}}
			if _, err := s.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{put("/extra", live.ID), put("/seed", 0), nested}}); !errors.Is(err, rpctypes.ErrLeaseNotFound) {
				t.Errorf("Txn with revoked lease: %v", err)
			}
			for _, node := range nodes {
				resp, err := node.Range(ctx, &pb.RangeRequest{Key: []byte("/"), RangeEnd: []byte("0")})
				if err != nil || resp.Header.Revision != seed.Header.Revision || len(resp.Kvs) != 1 ||
					string(resp.Kvs[0].Key) != "/seed" || resp.Kvs[0].Lease != live.ID || resp.Kvs[0].Version != 1 {
					t.Errorf("member %d: rejected writes changed KV state: %+v, %v", node.cfg.MemberID, resp, err)
				}
				ttl, err := node.LeaseTimeToLive(ctx, &pb.LeaseTimeToLiveRequest{ID: live.ID, Keys: true})
				if err != nil || len(ttl.Keys) != 1 || string(ttl.Keys[0]) != "/seed" {
					t.Errorf("member %d: rejected transaction changed lease keys: %+v, %v", node.cfg.MemberID, ttl, err)
				}
			}
		})
	}
}
