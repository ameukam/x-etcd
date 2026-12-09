package mvcc

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/ameukam/x-etcd/internal/api/mvccpb"
)

func TestCompactPlanEqualsCompact(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 7))
	for trial := range 50 {
		var ki keyIndex
		ki.key = []byte("k")
		var maxRev int64
		for step := 1; step <= 40; step++ {
			rev := Revision{Main: int64(step), Sub: int64(rng.IntN(3))}
			maxRev = rev.Main
			if rng.IntN(4) == 0 {
				ki.tombstone(rev)
			} else {
				ki.put(rev, &mvccpb.KeyValue{Key: ki.key, ModRevision: rev.Main})
			}
		}
		for target := int64(1); target <= maxRev; target++ {
			// Clone ki so we can run compactPlan and compact on identical state.
			clone := keyIndex{
				key:      ki.key,
				modified: ki.modified,
				latest:   ki.latest,
			}
			if len(ki.generations) > 0 {
				clone.generations = make([]generation, len(ki.generations))
				for i, g := range ki.generations {
					clone.generations[i] = generation{
						ver:     g.ver,
						created: g.created,
						revs:    append([]Revision(nil), g.revs...),
					}
				}
			}
			plan := clone.compactPlan(target)
			got, _ := clone.compact(target)
			if !slices.Equal(plan, got) {
				t.Fatalf("trial=%d target=%d: compactPlan=%v != compact=%v", trial, target, plan, got)
			}
		}
	}
}
