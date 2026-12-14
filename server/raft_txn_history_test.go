package server

import (
	"context"
	"fmt"
	"strconv"
	"testing"
)

const (
	linRead       = "read"
	linWriterRead = "writer-read"
	linFinal      = "final-read"
	linCAS        = "cas"
)

type linEvent struct {
	kind       string
	start, end uint64 // invocation and return, including error returns
	rev        int64  // response header; unknown on error
	mods       [2]int64
	values     [2]string // observed (mods, values) for reads; compared mods and proposed values for CAS
	succeeded  bool      // CAS with a definite response; false means no mutation
	err        error
}

type linModel struct {
	keys []string
	seed [2]string
}

var (
	linRegister = linModel{keys: []string{"/lin/register"}, seed: [2]string{"v-0"}}
	linBank     = linModel{keys: []string{"/bank/a", "/bank/b"}, seed: [2]string{"100", "100"}}
)

func (m linModel) mods(rev int64) (mods [2]int64) {
	for i := range m.keys {
		mods[i] = rev
	}
	return mods
}

// The seed completes before the clients start. There are no other writers,
// and each successful CAS replaces *every* key at one new MVCC revision.
// This pins a successful CAS against r to r+1, and all reads/failed compares
// reporting r to the state after write r and before write r+1. A failure
// returning an error has no known outcome: a CAS may be omitted or remain
// pending past the error (including timeout), but cannot precede invocation.
func (m linModel) check(seedRev int64, events []linEvent) error {
	if seedRev <= 0 {
		return fmt.Errorf("invalid seed revision %d", seedRev)
	}
	last := seedRev
	for i := range events {
		e := &events[i]
		if e.err == nil {
			if e.rev < seedRev || e.rev-seedRev > int64(len(events)) {
				return fmt.Errorf("unreachable revision from seed %d: %+v", seedRev, e)
			}
			last = max(last, e.rev)
		}
	}

	type step struct {
		write, read         *linEvent
		pending             []*linEvent
		firstEnd, lastStart uint64 // observations (reads and failed compares) at this revision
	}
	steps := make([]step, last-seedRev+1)
	for i := range events {
		e := &events[i]
		if e.err != nil {
			prior := e.mods[0]
			if e.kind == linCAS && prior >= seedRev && prior < last && e.mods == m.mods(prior) {
				s := &steps[prior-seedRev+1]
				s.pending = append(s.pending, e)
			}
			continue
		}
		s := &steps[e.rev-seedRev]
		switch {
		case e.kind == linCAS && e.succeeded:
			if e.rev == seedRev || e.mods != m.mods(e.rev-1) {
				return fmt.Errorf("CAS succeeded without matching the prior revision: %+v", e)
			}
			if s.write != nil {
				return fmt.Errorf("two successes at revision %d: %+v and %+v", e.rev, s.write, e)
			}
			s.write = e
			continue
		case e.kind == linCAS:
			if e.mods == m.mods(e.rev) {
				return fmt.Errorf("CAS failed despite matching both state and header: %+v", e)
			}
		default:
			if e.mods != m.mods(e.rev) {
				return fmt.Errorf("read ModRevision disagrees with header: %+v", e)
			}
			if s.read != nil && e.values != s.read.values {
				return fmt.Errorf("conflicting reads at revision %d: %+v and %+v", e.rev, s.read, e)
			}
			s.read = e
		}
		if s.firstEnd == 0 || e.end < s.firstEnd {
			s.firstEnd = e.end
		}
		s.lastStart = max(s.lastStart, e.start)
	}

	// Sweep in the forced order. The earliest legal point of the next
	// operation is the latest invocation of any predecessor. Observations
	// within a single state commute, so each must finish after that bound,
	// but only constrain the following write, not each other.
	var earliest uint64
	state := m.seed
	bank := len(m.keys) == 2
	balanceA := 100
	for i := range steps {
		s := &steps[i]
		rev := seedRev + int64(i)
		if i > 0 {
			// Transfer values are determined even at unobserved revisions.
			// A register's value is constrained only by reads at this revision:
			// the next CAS compares ModRevision, not the value.
			if bank {
				if balanceA > 10 {
					balanceA--
				} else {
					balanceA++
				}
				state = [2]string{strconv.Itoa(balanceA), strconv.Itoa(200 - balanceA)}
			}
			write := s.write
			if write == nil {
				// Only fill gaps. Among eligible pending writes with the
				// required effect, the earliest invocation dominates all others.
				for _, p := range s.pending {
					if (bank && p.values != state) || (s.read != nil && p.values != s.read.values) {
						continue
					}
					if write == nil || p.start < write.start {
						write = p
					}
				}
			}
			if write == nil {
				return fmt.Errorf("no matching write for revision %d (read=%+v, pending attempts=%d)", rev, s.read, len(s.pending))
			}
			if bank && write.values != state {
				return fmt.Errorf("transfer at revision %d requires %q, got write %+v", rev, state, write)
			}
			state = write.values
			earliest = max(earliest, write.start)
			if write.err == nil && write.end < earliest {
				return fmt.Errorf("write completed before a predecessor started at %d: %+v", earliest, write)
			}
		}
		if s.read != nil && s.read.values != state {
			return fmt.Errorf("read disagrees with state %q at revision %d: %+v", state, rev, s.read)
		}
		if s.firstEnd != 0 && s.firstEnd < earliest {
			return fmt.Errorf("observation at revision %d returned at %d before a predecessor started at %d", rev, s.firstEnd, earliest)
		}
		earliest = max(earliest, s.lastStart)
	}
	return nil
}

func TestLinearizabilityCheckerRejectsStaleRead(t *testing.T) {
	t.Parallel()
	registerWrite := linEvent{kind: linCAS, start: 3, end: 5, rev: 5, mods: [2]int64{4}, values: [2]string{"v-1"}, succeeded: true}
	bankWrite := linEvent{kind: linCAS, start: 3, end: 5, rev: 5, mods: [2]int64{4, 4}, values: [2]string{"99", "101"}, succeeded: true}
	for _, tc := range []struct {
		name        string
		model       linModel
		write, read linEvent
	}{
		{"older header after CAS", linRegister, registerWrite, linEvent{kind: linRead, start: 6, end: 7, rev: 4, mods: [2]int64{4}, values: linRegister.seed}},
		{"read before same revision CAS starts", linRegister, registerWrite, linEvent{kind: linRead, start: 1, end: 2, rev: 5, mods: [2]int64{5}, values: registerWrite.values}},
		{"stale writer read", linRegister, registerWrite, linEvent{kind: linWriterRead, start: 6, end: 7, rev: 5, mods: [2]int64{5}, values: linRegister.seed}},
		{"old balances fresh header and mods", linBank, bankWrite, linEvent{kind: linRead, start: 6, end: 7, rev: 5, mods: [2]int64{5, 5}, values: linBank.seed}},
		{"old balances fresh header only", linBank, bankWrite, linEvent{kind: linWriterRead, start: 6, end: 7, rev: 5, mods: [2]int64{4, 4}, values: linBank.seed}},
		{"torn final mods", linBank, bankWrite, linEvent{kind: linFinal, start: 6, end: 7, rev: 5, mods: [2]int64{5, 4}, values: bankWrite.values}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.model.check(4, []linEvent{tc.write, tc.read}); err == nil {
				t.Fatalf("accepted impossible read: %+v", tc.read)
			}
		})
	}
}

func TestLinearizabilityCheckerCASOutcomes(t *testing.T) {
	t.Parallel()
	write := linEvent{kind: linCAS, start: 3, end: 6, rev: 5, mods: [2]int64{4, 4}, values: [2]string{"99", "101"}, succeeded: true}
	competing := linEvent{kind: linCAS, start: 1, end: 7, rev: 5, mods: [2]int64{4, 4}, values: write.values}
	oldRead := linEvent{kind: linWriterRead, start: 4, end: 5, rev: 4, mods: [2]int64{4, 4}, values: linBank.seed}
	final := linEvent{kind: linFinal, start: 8, end: 9, rev: 5, mods: [2]int64{5, 5}, values: write.values}
	if err := linBank.check(4, []linEvent{oldRead, write, competing, final}); err != nil {
		t.Fatalf("rejected overlapping old read, successful CAS and stale compare failure: %v", err)
	}
	for _, tc := range []struct {
		name   string
		events []linEvent
	}{
		{"two successes one revision", []linEvent{write, {kind: linCAS, start: 1, end: 7, rev: 5, mods: [2]int64{4, 4}, values: write.values, succeeded: true}}},
		{"two successes one prior revision", []linEvent{write, {kind: linCAS, start: 1, end: 7, rev: 6, mods: [2]int64{4, 4}, values: [2]string{"98", "102"}, succeeded: true}}},
		{"wrong second operand", []linEvent{{kind: linCAS, start: 1, end: 2, rev: 5, mods: [2]int64{4, 3}, values: write.values, succeeded: true}}},
		{"illegal transfer preserving sum", []linEvent{{kind: linCAS, start: 1, end: 2, rev: 5, mods: [2]int64{4, 4}, values: [2]string{"98", "102"}, succeeded: true}}},
		{"false compare with matching operands", []linEvent{write, {kind: linCAS, start: 7, end: 8, rev: 5, mods: [2]int64{5, 5}}}},
		{"definite failure as hidden write", []linEvent{competing, final}},
		{"failed compare before winning write starts", []linEvent{write, {kind: linCAS, start: 1, end: 2, rev: 5, mods: [2]int64{4, 4}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := linBank.check(4, tc.events); err == nil {
				t.Fatalf("accepted impossible history: %+v", tc.events)
			}
		})
	}
}

func TestLinearizabilityCheckerAmbiguousWrites(t *testing.T) {
	t.Parallel()
	timeout := linEvent{kind: linCAS, start: 1, end: 2, mods: [2]int64{4}, values: [2]string{"v-1"}, err: context.DeadlineExceeded}
	oldRead := linEvent{kind: linRead, start: 3, end: 4, rev: 4, mods: [2]int64{4}, values: linRegister.seed}
	observed := linEvent{kind: linWriterRead, start: 5, end: 6, rev: 5, mods: [2]int64{5}, values: timeout.values}
	other := linEvent{kind: linCAS, start: 3, end: 4, mods: [2]int64{4}, values: [2]string{"v-2"}, err: context.Canceled}
	later := linEvent{kind: linCAS, start: 7, end: 8, rev: 6, mods: [2]int64{5}, values: [2]string{"v-3"}, succeeded: true}
	transfer := linEvent{kind: linCAS, start: 1, end: 2, mods: [2]int64{4, 4}, values: [2]string{"99", "101"}, err: context.DeadlineExceeded}
	bankRead := linEvent{kind: linRead, start: 3, end: 4, rev: 5, mods: [2]int64{5, 5}, values: transfer.values}
	for _, tc := range []struct {
		name   string
		model  linModel
		valid  bool
		events []linEvent
	}{
		{"timeout omitted", linRegister, true, []linEvent{timeout, oldRead}},
		{"commit after timeout", linRegister, true, []linEvent{timeout, oldRead, observed, later}},
		{"matching candidate among errors", linRegister, true, []linEvent{other, timeout, observed}},
		{"unobserved intermediate commit", linRegister, true, []linEvent{timeout, later}},
		{"ambiguous transfer", linBank, true, []linEvent{transfer, bankRead}},
		{"wrong proposed value", linRegister, false, []linEvent{other, observed}},
		{"error cannot replace acknowledged write", linRegister, false, []linEvent{timeout, observed, {kind: linCAS, start: 3, end: 4, rev: 5, mods: other.mods, values: other.values, succeeded: true}}},
		{"two register successes one prior revision", linRegister, false, []linEvent{
			{kind: linCAS, start: 1, end: 2, rev: 5, mods: timeout.mods, values: timeout.values, succeeded: true},
			{kind: linCAS, start: 3, end: 4, rev: 6, mods: other.mods, values: other.values, succeeded: true},
		}},
		{"unexplained gap", linRegister, false, []linEvent{oldRead, later}},
		{"one timeout cannot fill two revisions", linRegister, false, []linEvent{timeout, {kind: linFinal, start: 3, end: 4, rev: 6, mods: [2]int64{6}, values: timeout.values}}},
		{"observed before invocation", linRegister, false, []linEvent{observed, {kind: linCAS, start: 7, end: 8, mods: timeout.mods, values: timeout.values, err: timeout.err}}},
		{"wrong transfer operand", linBank, false, []linEvent{bankRead, {kind: linCAS, start: 1, end: 2, mods: [2]int64{4, 3}, values: transfer.values, err: transfer.err}}},
		{"error cannot mask invalid transfer", linBank, false, []linEvent{bankRead, {kind: linCAS, start: 1, end: 2, mods: transfer.mods, values: linBank.seed, err: transfer.err}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.model.check(4, tc.events)
			if (err == nil) != tc.valid {
				t.Fatalf("want valid=%v, got %v for %+v", tc.valid, err, tc.events)
			}
		})
	}
}
