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
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/wire"
	"github.com/ameukam/x-etcd/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Watch 1 is the witness: its receipt on the same stream proves the write
// has passed through the dispatcher while watch 2 is still being created.
func TestWatchCreationHandoff(t *testing.T) {
	for _, cut := range []string{"scanned", "publishing"} {
		t.Run(cut, func(t *testing.T) {
			s, err := New(Config{ListenAddr: "127.0.0.1:0", Backend: storage.Config{Type: "pebble", Dir: t.TempDir()}})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			paused, resume := make(chan struct{}), make(chan struct{})
			s.watches.creationCut = func(at string, id int64) {
				if at == cut && id == 2 {
					close(paused)
					select {
					case <-resume:
					case <-ctx.Done():
					}
				}
			}
			if err := s.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := s.Stop(); err != nil {
					t.Error(err)
				}
			})
			conn, err := grpc.NewClient(s.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDefaultCallOptions(grpc.ForceCodecV2(wire.Codec())))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			stream, err := pb.NewWatchClient(conn).Watch(ctx)
			if err != nil {
				t.Fatal(err)
			}
			key := []byte("/registry/pods/default/probe")
			create := func(id, start int64) {
				t.Helper()
				cr := &pb.WatchCreateRequest{Key: key, WatchId: id, StartRevision: start, PrevKv: true, ProgressNotify: true}
				if err := stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: cr}}); err != nil {
					t.Fatal(err)
				}
			}
			expect := func(id, rev int64, value string) int64 {
				t.Helper()
				r, err := stream.Recv()
				if err != nil {
					t.Fatalf("watch %d missing %q at %d: %v", id, value, rev, err)
				}
				if (id != 0 && r.WatchId != id) || r.Canceled || r.Created != (value == "") || r.Header.Revision != rev {
					t.Fatalf("want watch %d value %q at %d; got watch %d Created=%v events=%d at %d",
						id, value, rev, r.WatchId, r.Created, len(r.Events), r.Header.Revision)
				}
				if value == "" {
					if len(r.Events) != 0 {
						t.Fatal("events in creation receipt")
					}
				} else if len(r.Events) != 1 || string(r.Events[0].Kv.Value) != value || r.Events[0].Kv.ModRevision != rev {
					t.Fatalf("watch %d wrong mutation at %d: %v", id, rev, r.Events)
				}
				return r.WatchId
			}
			// Different watches can deliver a given revision in either order.
			expectAll := func(n int, rev int64, value string) {
				t.Helper()
				seen := make([]bool, n+1)
				for range n {
					id := expect(0, rev, value)
					if id < 1 || id > int64(n) || seen[id] {
						t.Fatalf("unexpected or repeated watch %d at %d", id, rev)
					}
					seen[id] = true
				}
			}
			put := func(value string) int64 {
				t.Helper()
				r, err := s.Put(ctx, &pb.PutRequest{Key: key, Value: []byte(value)})
				if err != nil {
					t.Fatal(err)
				}
				return r.Header.Revision
			}
			base := put("history")
			create(1, 0)
			expect(1, base, "")
			create(2, base)
			select {
			case <-paused:
			case <-ctx.Done():
				t.Fatal("watch did not reach creation boundary")
			}
			next := put("during")
			expect(1, next, "during")
			close(resume)
			expect(2, base, "")
			expect(2, base, "history")
			expect(2, next, "during")
			last := put("live")
			expectAll(2, last, "live")

			// A watch that starts in the future must not admit writes
			// between its snapshot and the requested lower bound.
			create(3, last+2)
			expect(3, last, "")
			expectAll(2, put("before-bound"), "before-bound")
			expectAll(3, put("at-bound"), "at-bound")
		})
	}
}
