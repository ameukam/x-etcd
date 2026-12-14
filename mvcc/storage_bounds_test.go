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

package mvcc

import (
	"errors"
	"testing"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	"github.com/ameukam/x-etcd/storage"
)

type compactFault struct {
	storage.Backend
	reject func() error
}

func (b *compactFault) Batch(ops []storage.WriteOp) error {
	if b.reject != nil {
		return b.reject()
	}
	return b.Backend.Batch(ops)
}

// A reader may wait for a pending Compact, but must never see ErrCompacted
// followed by the same revision becoming readable after the batch fails.
func TestMVCCFailedCompactVisibility(t *testing.T) {
	be, err := storage.Open(storage.Config{Type: "pebble", Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer be.Close()
	fault := &compactFault{Backend: be}
	s, err := Open(fault)
	if err != nil {
		t.Fatal(err)
	}
	key := []byte("k")
	for _, v := range []string{"old", "new"} {
		if _, _, err := s.Put(&pb.PutRequest{Key: key, Value: []byte(v)}); err != nil {
			t.Fatal(err)
		}
	}
	req := &pb.RangeRequest{Key: key, Revision: 2}
	checkOld := func(when string) {
		t.Helper()
		resp, rev, err := s.Range(req)
		if err != nil || rev != 3 || len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != "old" {
			t.Errorf("%s: revision 2: got %v at %d, err=%v", when, resp, rev, err)
		}
	}
	injected := errors.New("reject delete batch")
	fault.reject = func() error {
		// The batch is paused here. Probe only if a reader can enter;
		// otherwise the first possible read is after the failure below.
		if s.mu.TryRLock() {
			s.mu.RUnlock()
			checkOld("during failed Compact")
		}
		return injected
	}
	if _, err := s.Compact(3); !errors.Is(err, injected) || !IsBackendError(err) {
		t.Fatalf("expected injected storage error, got %v", err)
	}
	checkOld("after failed Compact")
	fault.reject = nil
	if _, err := s.Compact(3); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Range(req); !errors.Is(err, rpctypes.ErrCompacted) {
		t.Fatalf("after successful Compact: revision 2: %v", err)
	}
}
