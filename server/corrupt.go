package server

import (
	"context"
	"fmt"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
)

func (s *Server) startCorruptCheck() {
	if s.cfg.CorruptCheckTime <= 0 || !s.features.Enabled("CorruptCheck") {
		return
	}
	s.corruptStop = make(chan struct{})
	s.corruptWg.Add(1)
	go func() {
		defer s.corruptWg.Done()
		tk := time.NewTicker(s.cfg.CorruptCheckTime)
		defer tk.Stop()
		for {
			select {
			case <-s.corruptStop:
				return
			case <-tk.C:
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = s.CheckCorruption(ctx)
				cancel()
			}
		}
	}()
}

func (s *Server) stopCorruptCheck() {
	if s.corruptStop != nil {
		close(s.corruptStop)
		s.corruptWg.Wait()
		s.corruptStop = nil
	}
}

// CheckCorruption verifies local MVCC CRC32C record integrity and, in Raft mode
func (s *Server) CheckCorruption(ctx context.Context) error {
	if !s.features.Enabled("CorruptCheck") {
		return nil
	}
	if err := s.store.VerifyAll(); err != nil {
		s.activateAlarm(pb.AlarmType_CORRUPT)
		return err
	}
	if s.raft == nil {
		return nil
	}
	if s.leaderID() != s.cfg.MemberID {
		return nil
	}
	localHash, rev, localCompact, err := s.store.HashKV(0)
	if err != nil {
		return err
	}
	for id, addr := range s.raft.peerAddrs() {
		peerHash, peerRev, peerCompact, perr := s.raft.queryPeerHashKV(ctx, addr, rev)
		if perr != nil {
			continue // peer unreachable or lagging behind rev
		}
		if peerRev >= rev && peerCompact == localCompact && peerHash != localHash {
			s.activateAlarm(pb.AlarmType_CORRUPT)
			return fmt.Errorf("corrupt check mismatch at rev=%d: local=0x%08x peer(%d)=0x%08x", rev, localHash, id, peerHash)
		}
	}
	return nil
}
