package server

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
)

type revSample struct {
	at  time.Time
	rev int64
}

func (s *Server) startAutoCompact() error {
	mode := strings.ToLower(strings.TrimSpace(s.cfg.AutoCompactionMode))
	if mode == "" {
		return nil
	}
	retStr := strings.TrimSpace(s.cfg.AutoCompactionRetention)
	if retStr == "" || retStr == "0" {
		return nil
	}
	minRevs := s.cfg.AutoCompactionMinRevisions
	if minRevs < 0 {
		minRevs = 0
	}

	switch mode {
	case "revision":
		retRevs, err := strconv.ParseInt(retStr, 10, 64)
		if err != nil || retRevs <= 0 {
			return fmt.Errorf("invalid auto-compaction retention %q for revision mode", retStr)
		}
		interval := s.cfg.AutoCompactionCheckInterval
		if interval <= 0 {
			interval = 5 * time.Minute
		}
		s.autoCompactStop = make(chan struct{})
		s.autoCompactWg.Add(1)
		go s.runRevisionCompactor(retRevs, minRevs, interval)
		return nil

	case "periodic":
		dur, err := parseRetentionDuration(retStr)
		if err != nil || dur <= 0 {
			return fmt.Errorf("invalid auto-compaction retention %q for periodic mode", retStr)
		}
		sampleInterval := s.cfg.AutoCompactionCheckInterval
		if sampleInterval <= 0 {
			sampleInterval = dur / 10
			if sampleInterval < 50*time.Millisecond {
				sampleInterval = 50 * time.Millisecond
			}
			if sampleInterval > time.Minute {
				sampleInterval = time.Minute
			}
		}
		s.autoCompactStop = make(chan struct{})
		s.autoCompactWg.Add(1)
		go s.runPeriodicCompactor(dur, minRevs, sampleInterval)
		return nil

	default:
		return fmt.Errorf("unsupported auto-compaction mode %q (want periodic or revision)", mode)
	}
}

func (s *Server) stopAutoCompact() {
	if s.autoCompactStop != nil {
		close(s.autoCompactStop)
		s.autoCompactWg.Wait()
		s.autoCompactStop = nil
	}
}

func parseRetentionDuration(raw string) (time.Duration, error) {
	if hours, err := strconv.Atoi(raw); err == nil {
		return time.Duration(hours) * time.Hour, nil
	}
	return time.ParseDuration(raw)
}

func (s *Server) runRevisionCompactor(retention, minRevs int64, interval time.Duration) {
	defer s.autoCompactWg.Done()
	keep := retention
	if minRevs > keep {
		keep = minRevs
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.autoCompactStop:
			return
		case <-ticker.C:
			cur := s.store.Rev()
			target := cur - keep
			if target > s.store.CompactRev() {
				s.doAutoCompact(target)
			}
		}
	}
}

func (s *Server) runPeriodicCompactor(retention time.Duration, minRevs int64, interval time.Duration) {
	defer s.autoCompactWg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	samples := make([]revSample, 0, 32)
	for {
		select {
		case <-s.autoCompactStop:
			return
		case now := <-ticker.C:
			cur := s.store.Rev()
			samples = append(samples, revSample{at: now, rev: cur})
			cutoff := now.Add(-retention)
			var target int64
			drop := 0
			for i, sm := range samples {
				if !sm.at.After(cutoff) {
					target = sm.rev
					drop = i + 1
				} else {
					break
				}
			}
			if drop > 0 {
				samples = append(samples[:0], samples[drop:]...)
			}
			if minRevs > 0 && target > cur-minRevs {
				target = cur - minRevs
			}
			if target > s.store.CompactRev() {
				s.doAutoCompact(target)
			}
		}
	}
}

func (s *Server) doAutoCompact(target int64) {
	if s.raft != nil {
		if s.leaderID() != s.cfg.MemberID {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = s.Compact(ctx, compactReq(target))
		return
	}
	_, _ = s.store.Compact(target)
}
