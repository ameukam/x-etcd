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
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/mvcc"
	"github.com/ameukam/x-etcd/storage"
	"github.com/cockroachdb/pebble/vfs"
)

// TestArenaMechanismPebbleRotation checks a prediction about write ordinals,
// not latency. Replay only the size treatment's successful MVCC writes. If a
// Pebble boundary, not the Txn number itself, selects the unusual operations,
// one extra seed should move every boundary one update earlier.
func TestArenaMechanismPebbleRotation(t *testing.T) {
	for _, tc := range []struct {
		size, seeds int
		want        []int
	}{
		{256, 16, nil},
		{20480, 16, []int{22, 72}},
		{20480, 17, []int{21, 71}},
		{102400, 16, []int{2, 22, 62}},
		{102400, 17, []int{1, 21, 61}},
	} {
		t.Run(fmt.Sprintf("bytes-%d-seeds-%d", tc.size, tc.seeds), func(t *testing.T) {
			fs := vfs.NewMem()
			be, err := storage.Open(storage.Config{Type: "pebble", Dir: "db", PebbleFS: fs})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := be.Close(); err != nil {
					t.Error(err)
				}
			})
			st, err := mvcc.Open(be)
			if err != nil {
				t.Fatal(err)
			}
			st.SetAsyncApply(true)

			// Pebble assigns increasing file numbers even to recycled logs.
			// Older .log files may disappear asynchronously, so don't count files.
			latestLog := func() string {
				names, err := fs.List("db")
				if err != nil {
					t.Fatal(err)
				}
				var latest string
				for _, name := range names {
					if strings.HasSuffix(name, ".log") {
						latest = max(latest, name)
					}
				}
				if latest == "" {
					t.Fatal("no Pebble log")
				}
				return latest
			}
			rng := rand.NewChaCha8([32]byte{})
			var rotations []int
			var previous string
			rev := st.Rev()
			// i=-1 inserts one incompressible value without changing the
			// 16 keys, 128 updates or their random byte stream.
			for i := 16 - tc.seeds; i < 16+128; i++ {
				value := make([]byte, tc.size)
				var key []byte
				if i < 0 {
					key = []byte("/extra")
					_, _ = rand.NewChaCha8([32]byte{1}).Read(value)
					value[0] = 255
				} else {
					key = []byte(fmt.Sprintf("/arena/size/%02d", min(i, 15)))
					_, _ = rng.Read(value)
					value[0] = byte(i)
				}
				put := &pb.PutRequest{Key: key, Value: value}
				op := mvcc.BatchOp{Put: put}
				if i >= 16 {
					op = mvcc.BatchOp{Txn: &pb.TxnRequest{
						Compare: []*pb.Compare{{Key: key, Target: pb.Compare_MOD, Result: pb.Compare_EQUAL,
							TargetUnion: &pb.Compare_ModRevision{ModRevision: rev}}},
						Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: put}}},
					}}
				}
				marker := storage.WriteOp{Type: storage.OpPut, Key: keyRaftApplied,
					Value: binary.LittleEndian.AppendUint64(nil, uint64(rev))}
				out, err := st.ApplyBatch([]mvcc.BatchOp{op}, marker)
				if err != nil || len(out) != 1 || out[0].Err != nil || out[0].Rev != rev+1 {
					t.Fatalf("write %d: results=%+v error=%v", rev, out, err)
				}
				rev++
				if i >= 15 {
					log := latestLog()
					if previous != "" && previous != log {
						rotations = append(rotations, i-15)
					}
					previous = log
				}
			}
			if !slices.Equal(rotations, tc.want) {
				t.Fatalf("Pebble log changed on updates %v, predicted %v", rotations, tc.want)
			}
			t.Logf("Pebble log changed on updates %v", rotations)
		})
	}
}
