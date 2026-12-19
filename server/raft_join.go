package server

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/storage"
)

const joinQueryFrameMagic = ^uint32(0) - 2

// r/identity is node-local Raft metadata; the r/ prefix is excluded from SnapshotMVCC
// and RestoreSnapshot so a leader snapshot never overwrites a follower's MemberID.
var keyClusterIdentity = []byte("r/identity")

type clusterIdentity struct {
	ClusterID uint64 `json:"cluster_id"`
	MemberID  uint64 `json:"member_id"`
}

func loadClusterIdentity(be storage.Backend) (clusterIdentity, bool, error) {
	if be == nil {
		return clusterIdentity{}, false, nil
	}
	raw, ok, err := be.Get(keyClusterIdentity)
	if err != nil || !ok || len(raw) == 0 {
		return clusterIdentity{}, false, err
	}
	var id clusterIdentity
	if err := json.Unmarshal(raw, &id); err != nil {
		return clusterIdentity{}, false, err
	}
	if id.ClusterID == 0 || id.MemberID == 0 {
		return clusterIdentity{}, false, nil
	}
	return id, true, nil
}

func saveClusterIdentity(be storage.Backend, id clusterIdentity) error {
	if be == nil || id.ClusterID == 0 || id.MemberID == 0 {
		return nil
	}
	raw, err := json.Marshal(id)
	if err != nil {
		return err
	}
	return be.Batch([]storage.WriteOp{{
		Type:  storage.OpPut,
		Key:   keyClusterIdentity,
		Value: raw,
	}})
}

// clearRaftState removes persisted Raft log, HardState, Snapshot, Applied index, and WAL
// while preserving MVCC/lease/auth data (used by --force-new-cluster during backup restore).
func clearRaftState(be storage.Backend, walRoot string) error {
	var ops []storage.WriteOp
	ops = append(ops,
		storage.WriteOp{Type: storage.OpDelete, Key: keyRaftHardState},
		storage.WriteOp{Type: storage.OpDelete, Key: keyRaftSnapshot},
		storage.WriteOp{Type: storage.OpDelete, Key: keyRaftApplied},
	)
	if err := be.Scan(prefixRaftEntry, prefixRaftEnd, 0, func(k, _ []byte) bool {
		ops = append(ops, storage.WriteOp{Type: storage.OpDelete, Key: append([]byte(nil), k...)})
		return true
	}); err != nil {
		return err
	}
	if err := be.Batch(ops); err != nil {
		return err
	}
	if walRoot != "" {
		_ = os.RemoveAll(filepath.Join(walRoot, "raft-wal"))
	}
	return nil
}

type joinQueryReq struct {
	PeerURLs []string `json:"peer_urls"`
}

type joinQueryResp struct {
	OK        bool           `json:"ok"`
	Error     string         `json:"error,omitempty"`
	ClusterID uint64         `json:"cluster_id,omitempty"`
	MemberID  uint64         `json:"member_id,omitempty"`
	Members   []storedMember `json:"members,omitempty"`
}

func (rn *raftNode) handleJoinQueryFrame(r io.Reader, conn net.Conn) {
	var lenBuf [4]byte
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return
	}
	reqLen := binary.BigEndian.Uint32(lenBuf[:])
	if reqLen == 0 || reqLen > 64*1024 {
		return
	}
	reqBuf := make([]byte, reqLen)
	if _, err := io.ReadFull(r, reqBuf); err != nil {
		return
	}
	var q joinQueryReq
	var resp joinQueryResp
	if err := json.Unmarshal(reqBuf, &q); err != nil {
		resp.Error = err.Error()
	} else if mem := rn.server.membership.findByPeerURLs(q.PeerURLs); mem == nil {
		resp.Error = "member peer URL not registered in cluster"
	} else {
		resp.OK = true
		resp.ClusterID = rn.server.cfg.ClusterID
		resp.MemberID = mem.ID
		for _, m := range rn.server.membership.list() {
			resp.Members = append(resp.Members, storedMember{
				ID:         m.ID,
				Name:       m.Name,
				PeerURLs:   m.PeerURLs,
				ClientURLs: m.ClientURLs,
				IsLearner:  m.IsLearner,
			})
		}
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		return
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(raw)))
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, _ = conn.Write(hdr[:])
	_, _ = conn.Write(raw)
}

func dialPeerConn(ctx context.Context, rawAddr string, peerTLS *tls.Config) (net.Conn, error) {
	network, addr := parseEndpoint(rawAddr)
	d := net.Dialer{Timeout: 2 * time.Second}
	if peerTLS != nil {
		td := tls.Dialer{NetDialer: &d, Config: peerTLS}
		return td.DialContext(ctx, network, addr)
	}
	return d.DialContext(ctx, network, addr)
}

func queryExistingCluster(cfg Config) (*joinQueryResp, error) {
	selfURLs := cfg.AdvertisePeerURLs
	if len(selfURLs) == 0 && cfg.PeerAddr != "" {
		scheme := "http://"
		if cfg.PeerTLS != nil {
			scheme = "https://"
		}
		if strings.Contains(cfg.PeerAddr, "://") {
			selfURLs = []string{cfg.PeerAddr}
		} else {
			selfURLs = []string{scheme + cfg.PeerAddr}
		}
	}
	if len(selfURLs) == 0 {
		return nil, errors.New("join existing cluster requires advertised peer URLs")
	}

	selfSet := make(map[string]struct{}, len(selfURLs))
	for _, u := range selfURLs {
		selfSet[normalizePeerURL(u)] = struct{}{}
	}
	var peerTargets []string
	for _, p := range cfg.InitialCluster {
		if p.Name != "" && p.Name == cfg.Name {
			continue
		}
		if p.PeerURL != "" {
			if _, isSelf := selfSet[normalizePeerURL(p.PeerURL)]; isSelf {
				continue
			}
			peerTargets = append(peerTargets, p.PeerURL)
			continue
		}
		if p.PeerAddr != "" {
			if _, isSelf := selfSet[normalizePeerURL(p.PeerAddr)]; isSelf {
				continue
			}
			peerTargets = append(peerTargets, p.PeerAddr)
		}
	}
	if len(peerTargets) == 0 {
		return nil, errors.New("join existing cluster found no remote peers in initial-cluster")
	}

	reqRaw, err := json.Marshal(joinQueryReq{PeerURLs: selfURLs})
	if err != nil {
		return nil, err
	}
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], joinQueryFrameMagic)
	binary.BigEndian.PutUint32(hdr[4:8], uint32(len(reqRaw)))

	var lastErr error
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for _, target := range peerTargets {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			c, err := dialPeerConn(ctx, target, cfg.PeerTLS)
			cancel()
			if err != nil {
				lastErr = err
				continue
			}
			_ = c.SetWriteDeadline(time.Now().Add(3 * time.Second))
			if _, err := c.Write(hdr[:]); err != nil {
				_ = c.Close()
				lastErr = err
				continue
			}
			if _, err := c.Write(reqRaw); err != nil {
				_ = c.Close()
				lastErr = err
				continue
			}
			var respHdr [4]byte
			_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
			if _, err := io.ReadFull(c, respHdr[:]); err != nil {
				_ = c.Close()
				lastErr = err
				continue
			}
			respLen := binary.BigEndian.Uint32(respHdr[:])
			if respLen == 0 || respLen > 1<<20 {
				_ = c.Close()
				lastErr = fmt.Errorf("invalid join response length %d", respLen)
				continue
			}
			respBuf := make([]byte, respLen)
			if _, err := io.ReadFull(c, respBuf); err != nil {
				_ = c.Close()
				lastErr = err
				continue
			}
			_ = c.Close()
			var resp joinQueryResp
			if err := json.Unmarshal(respBuf, &resp); err != nil {
				lastErr = err
				continue
			}
			if !resp.OK {
				lastErr = errors.New(resp.Error)
				continue
			}
			return &resp, nil
		}
		time.Sleep(150 * time.Millisecond)
	}
	return nil, fmt.Errorf("failed to join existing cluster via %v: %w", peerTargets, lastErr)
}

func (rn *raftNode) publishSelfLoop() {
	defer rn.wg.Done()
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-rn.stopCh:
			return
		case <-t.C:
			if rn.leader.Load() == 0 {
				continue
			}
			wantName := rn.server.cfg.Name
			wantClientURLs := rn.server.cfg.AdvertiseClientURLs
			if len(wantClientURLs) == 0 && rn.server.lis != nil {
				scheme := "http://"
				if rn.server.cfg.ClientTLS != nil {
					scheme = "https://"
				}
				wantClientURLs = []string{scheme + rn.server.lis.Addr().String()}
			}
			if rn.server.membership.matchesSelf(rn.id, wantName, wantClientURLs) {
				return
			}
			raw, err := json.Marshal(clusterCommand{
				Op:         "publish",
				ID:         rn.id,
				Name:       wantName,
				ClientURLs: wantClientURLs,
			})
			if err != nil {
				return
			}
			ctx, cancel := context.WithTimeout(rn.stopCtx, 2*time.Second)
			_, err = rn.propose(ctx, raftOpCluster, raw)
			cancel()
			if err == nil {
				return
			}
		}
	}
}

func storedMembersToPB(list []storedMember) []*pb.Member {
	out := make([]*pb.Member, 0, len(list))
	for _, sm := range list {
		out = append(out, &pb.Member{
			ID:         sm.ID,
			Name:       sm.Name,
			PeerURLs:   append([]string(nil), sm.PeerURLs...),
			ClientURLs: append([]string(nil), sm.ClientURLs...),
			IsLearner:  sm.IsLearner,
		})
	}
	return out
}
