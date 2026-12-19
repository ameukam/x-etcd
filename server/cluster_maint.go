package server

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	"github.com/ameukam/x-etcd/mvcc"
	"github.com/ameukam/x-etcd/storage"
	"go.etcd.io/raft/v3/raftpb"
)

var keyClusterMembers = []byte("c/members")

type storedMember struct {
	ID         uint64   `json:"id"`
	Name       string   `json:"name"`
	PeerURLs   []string `json:"peer_urls"`
	ClientURLs []string `json:"client_urls"`
	IsLearner  bool     `json:"is_learner"`
}

type clusterCommand struct {
	Op         string    `json:"op"`
	ID         uint64    `json:"id"`
	Name       string    `json:"name,omitempty"`
	PeerURLs   []string  `json:"peer_urls,omitempty"`
	ClientURLs []string  `json:"client_urls,omitempty"`
	IsLearner  bool      `json:"is_learner,omitempty"`
	Request    requestID `json:"request,omitzero"`
}

type membership struct {
	mu      sync.RWMutex
	members map[uint64]*pb.Member
	nextID  atomic.Uint64
	backend storage.Backend
}

func normalizePeerURL(u string) string {
	s := strings.TrimSpace(strings.TrimRight(u, "/"))
	return s
}

func peerURLFromPeer(p Peer, hasPeerTLS bool) string {
	if p.PeerURL != "" {
		return p.PeerURL
	}
	if strings.Contains(p.PeerAddr, "://") {
		return p.PeerAddr
	}
	if hasPeerTLS {
		return "https://" + p.PeerAddr
	}
	return "http://" + p.PeerAddr
}

func newMembership(cfg Config, be storage.Backend) *membership {
	m := &membership{
		members: make(map[uint64]*pb.Member),
		backend: be,
	}
	var maxID uint64 = cfg.MemberID
	hasPeerTLS := cfg.PeerTLS != nil
	if len(cfg.InitialCluster) > 0 {
		for _, p := range cfg.InitialCluster {
			peerURLs := []string{peerURLFromPeer(p, hasPeerTLS)}
			var clientURLs []string
			if p.ID == cfg.MemberID {
				if len(cfg.AdvertisePeerURLs) > 0 {
					peerURLs = append([]string(nil), cfg.AdvertisePeerURLs...)
				}
				if !shouldPublishSelf(cfg) && len(cfg.AdvertiseClientURLs) > 0 {
					clientURLs = append([]string(nil), cfg.AdvertiseClientURLs...)
				}
			}
			m.members[p.ID] = &pb.Member{
				ID:         p.ID,
				Name:       p.Name,
				PeerURLs:   peerURLs,
				ClientURLs: clientURLs,
			}
			if p.ID > maxID {
				maxID = p.ID
			}
		}
	} else {
		peerURLs := cfg.AdvertisePeerURLs
		if len(peerURLs) == 0 {
			peerURL := "http://127.0.0.1:2380"
			if cfg.PeerAddr != "" {
				peerURL = peerURLFromPeer(Peer{PeerAddr: cfg.PeerAddr}, hasPeerTLS)
			}
			peerURLs = []string{peerURL}
		}
		var clientURLs []string
		if !shouldPublishSelf(cfg) && len(cfg.AdvertiseClientURLs) > 0 {
			clientURLs = append([]string(nil), cfg.AdvertiseClientURLs...)
		}
		m.members[cfg.MemberID] = &pb.Member{
			ID:         cfg.MemberID,
			Name:       cfg.Name,
			PeerURLs:   append([]string(nil), peerURLs...),
			ClientURLs: clientURLs,
		}
	}
	m.nextID.Store(maxID + 100)
	_ = m.reload()
	return m
}

func (m *membership) findByPeerURLs(urls []string) *pb.Member {
	if len(urls) == 0 {
		return nil
	}
	want := make(map[string]struct{}, len(urls))
	for _, u := range urls {
		want[normalizePeerURL(u)] = struct{}{}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, mem := range m.members {
		for _, pu := range mem.PeerURLs {
			if _, ok := want[normalizePeerURL(pu)]; ok {
				return mem.Clone()
			}
		}
	}
	return nil
}

func (m *membership) replaceAll(list []*pb.Member) {
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.members)
	var maxID uint64
	for _, mem := range list {
		m.members[mem.ID] = mem.Clone()
		if mem.ID > maxID {
			maxID = mem.ID
		}
	}
	if maxID >= m.nextID.Load() {
		m.nextID.Store(maxID + 1)
	}
}

func (m *membership) forceSelf(id uint64, name string, peerURLs, clientURLs []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.members)
	m.members[id] = &pb.Member{
		ID:         id,
		Name:       name,
		PeerURLs:   append([]string(nil), peerURLs...),
		ClientURLs: append([]string(nil), clientURLs...),
	}
	if id >= m.nextID.Load() {
		m.nextID.Store(id + 1)
	}
	return m.persistLocked(nil)
}

func (m *membership) matchesSelf(id uint64, name string, clientURLs []string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	mem, ok := m.members[id]
	if !ok {
		return false
	}
	if mem.Name != name || len(mem.ClientURLs) != len(clientURLs) {
		return false
	}
	for i := range clientURLs {
		if mem.ClientURLs[i] != clientURLs[i] {
			return false
		}
	}
	return true
}

func (m *membership) nextMemberID() uint64 {
	m.mu.RLock()
	var maxID uint64
	for id := range m.members {
		if id > maxID {
			maxID = id
		}
	}
	m.mu.RUnlock()
	for {
		cur := m.nextID.Load()
		next := cur + 1
		if maxID >= next {
			next = maxID + 1
		}
		if m.nextID.CompareAndSwap(cur, next) {
			return next
		}
	}
}

func (m *membership) reload() error {
	if m.backend == nil {
		return nil
	}
	raw, ok, err := m.backend.Get(keyClusterMembers)
	if err != nil || !ok {
		return err
	}
	var list []storedMember
	if err := json.Unmarshal(raw, &list); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.members)
	for _, sm := range list {
		m.members[sm.ID] = &pb.Member{
			ID:         sm.ID,
			Name:       sm.Name,
			PeerURLs:   sm.PeerURLs,
			ClientURLs: sm.ClientURLs,
			IsLearner:  sm.IsLearner,
		}
		if sm.ID >= m.nextID.Load() {
			m.nextID.Store(sm.ID + 1)
		}
	}
	return nil
}

func (m *membership) persistLocked(extraOp *storage.WriteOp) error {
	if m.backend == nil {
		return nil
	}
	list := make([]storedMember, 0, len(m.members))
	for _, mem := range m.members {
		list = append(list, storedMember{
			ID:         mem.ID,
			Name:       mem.Name,
			PeerURLs:   mem.PeerURLs,
			ClientURLs: mem.ClientURLs,
			IsLearner:  mem.IsLearner,
		})
	}
	raw, err := json.Marshal(list)
	if err != nil {
		return err
	}
	ops := []storage.WriteOp{{
		Type:  storage.OpPut,
		Key:   keyClusterMembers,
		Value: raw,
	}}
	if extraOp != nil {
		ops = append(ops, *extraOp)
	}
	if err := m.backend.Batch(ops); err != nil {
		return &mvcc.BackendError{Err: err}
	}
	return nil
}

func (m *membership) apply(cmd clusterCommand, extraOp *storage.WriteOp) (*pb.Member, error) {
	persistExtra := func() error {
		if extraOp == nil || m.backend == nil {
			return nil
		}
		if err := m.backend.Batch([]storage.WriteOp{*extraOp}); err != nil {
			return &mvcc.BackendError{Err: err}
		}
		return nil
	}
	fail := func(appErr error) (*pb.Member, error) {
		if berr := persistExtra(); berr != nil {
			return nil, berr
		}
		return nil, appErr
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	var added *pb.Member
	switch cmd.Op {
	case "add":
		if _, exists := m.members[cmd.ID]; exists {
			return fail(rpctypes.ErrMemberExist)
		}
		want := make(map[string]struct{}, len(cmd.PeerURLs))
		for _, u := range cmd.PeerURLs {
			want[normalizePeerURL(u)] = struct{}{}
		}
		for _, existing := range m.members {
			for _, pu := range existing.PeerURLs {
				if _, dup := want[normalizePeerURL(pu)]; dup {
					return fail(rpctypes.ErrPeerURLExist)
				}
			}
		}
		mem := &pb.Member{
			ID:        cmd.ID,
			PeerURLs:  append([]string(nil), cmd.PeerURLs...),
			IsLearner: cmd.IsLearner,
		}
		m.members[cmd.ID] = mem
		if cmd.ID >= m.nextID.Load() {
			m.nextID.Store(cmd.ID + 1)
		}
		added = mem.Clone()
	case "update":
		mem, ok := m.members[cmd.ID]
		if !ok {
			return fail(rpctypes.ErrMemberNotFound)
		}
		mem.PeerURLs = append([]string(nil), cmd.PeerURLs...)
	case "publish":
		mem, ok := m.members[cmd.ID]
		if !ok {
			return fail(rpctypes.ErrMemberNotFound)
		}
		if cmd.Name != "" {
			mem.Name = cmd.Name
		}
		if len(cmd.ClientURLs) > 0 {
			mem.ClientURLs = append([]string(nil), cmd.ClientURLs...)
		}
		added = mem.Clone()
	case "promote":
		mem, ok := m.members[cmd.ID]
		if !ok {
			return fail(rpctypes.ErrMemberNotFound)
		}
		mem.IsLearner = false
	case "remove":
		if _, ok := m.members[cmd.ID]; !ok {
			return fail(rpctypes.ErrMemberNotFound)
		}
		delete(m.members, cmd.ID)
	default:
		return nil, persistExtra()
	}
	if err := m.persistLocked(extraOp); err != nil {
		return nil, err
	}
	return added, nil
}

func (m *membership) list() []*pb.Member {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*pb.Member, 0, len(m.members))
	for _, mem := range m.members {
		out = append(out, mem.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *Server) execCluster(ctx context.Context, cmd clusterCommand) (*pb.Member, error) {
	if s.raft != nil {
		var res applyResult
		var err error
		switch cmd.Op {
		case "add":
			ccType := raftpb.ConfChangeAddNode
			if cmd.IsLearner {
				ccType = raftpb.ConfChangeAddLearnerNode
			}
			res, err = s.raft.proposeConfChange(ctx, ccType, cmd)
		case "promote":
			res, err = s.raft.proposeConfChange(ctx, raftpb.ConfChangeAddNode, cmd)
		case "remove":
			res, err = s.raft.proposeConfChange(ctx, raftpb.ConfChangeRemoveNode, cmd)
		default:
			raw, marshalErr := json.Marshal(cmd)
			if marshalErr != nil {
				return nil, marshalErr
			}
			res, err = s.raft.propose(ctx, raftOpCluster, raw)
		}
		if err != nil {
			return nil, err
		}
		if res.resp == nil {
			return nil, nil
		}
		return res.resp.(*pb.Member), nil
	}
	return s.membership.apply(cmd, nil)
}

// --- Cluster RPCs ---

func (s *Server) MemberList(ctx context.Context, _ *pb.MemberListRequest) (*pb.MemberListResponse, error) {
	return &pb.MemberListResponse{
		Header:  s.header(s.store.Rev()),
		Members: s.membership.list(),
	}, nil
}

func (s *Server) MemberAdd(ctx context.Context, req *pb.MemberAddRequest) (*pb.MemberAddResponse, error) {
	if s.membership.findByPeerURLs(req.PeerURLs) != nil {
		return nil, rpctypes.ErrPeerURLExist
	}
	id := s.membership.nextMemberID()
	mem, err := s.execCluster(ctx, clusterCommand{
		Op:        "add",
		ID:        id,
		PeerURLs:  append([]string(nil), req.PeerURLs...),
		IsLearner: req.IsLearner,
	})
	if err != nil {
		return nil, err
	}
	return &pb.MemberAddResponse{
		Header:  s.header(s.store.Rev()),
		Member:  mem,
		Members: s.membership.list(),
	}, nil
}

func (s *Server) MemberUpdate(ctx context.Context, req *pb.MemberUpdateRequest) (*pb.MemberUpdateResponse, error) {
	if _, err := s.execCluster(ctx, clusterCommand{
		Op:       "update",
		ID:       req.ID,
		PeerURLs: append([]string(nil), req.PeerURLs...),
	}); err != nil {
		return nil, err
	}
	return &pb.MemberUpdateResponse{
		Header:  s.header(s.store.Rev()),
		Members: s.membership.list(),
	}, nil
}

func (s *Server) MemberPromote(ctx context.Context, req *pb.MemberPromoteRequest) (*pb.MemberPromoteResponse, error) {
	if _, err := s.execCluster(ctx, clusterCommand{Op: "promote", ID: req.ID}); err != nil {
		return nil, err
	}
	return &pb.MemberPromoteResponse{
		Header:  s.header(s.store.Rev()),
		Members: s.membership.list(),
	}, nil
}

func (s *Server) MemberRemove(ctx context.Context, req *pb.MemberRemoveRequest) (*pb.MemberRemoveResponse, error) {
	if _, err := s.execCluster(ctx, clusterCommand{Op: "remove", ID: req.ID}); err != nil {
		return nil, err
	}
	return &pb.MemberRemoveResponse{
		Header:  s.header(s.store.Rev()),
		Members: s.membership.list(),
	}, nil
}

// --- Maintenance RPCs ---

func (s *Server) Status(ctx context.Context, _ *pb.StatusRequest) (*pb.StatusResponse, error) {
	sz, szInUse := s.dbSizes()
	leader := s.leaderID()
	raftIdx, raftTerm := s.raftStatus()
	return &pb.StatusResponse{
		Header:           s.header(s.store.Rev()),
		Version:          s.serverVersion(),
		DbSize:           sz,
		DbSizeInUse:      szInUse,
		Leader:           leader,
		RaftIndex:        raftIdx,
		RaftTerm:         raftTerm,
		RaftAppliedIndex: raftIdx,
	}, nil
}

func (s *Server) dbSizes() (total, inUse int64) {
	total = s.backend.Size()
	if total <= 0 {
		total = 4096
	}
	inUse = total
	if r, ok := s.backend.(storage.SizeInUseReporter); ok {
		if u := r.SizeInUse(); u > 0 {
			inUse = u
		}
	}
	if inUse > total {
		inUse = total
	}
	return total, inUse
}
func (s *Server) Hash(ctx context.Context, _ *pb.HashRequest) (*pb.HashResponse, error) {
	h, rev, _, err := s.store.HashKV(0)
	if err != nil {
		return nil, err
	}
	return &pb.HashResponse{
		Header: s.header(rev),
		Hash:   h,
	}, nil
}

func (s *Server) HashKV(ctx context.Context, req *pb.HashKVRequest) (*pb.HashKVResponse, error) {
	h, rev, compactRev, err := s.store.HashKV(req.Revision)
	if err != nil {
		return nil, err
	}
	return &pb.HashKVResponse{
		Header:          s.header(rev),
		Hash:            h,
		CompactRevision: compactRev,
		HashRevision:    rev,
	}, nil
}

func (s *Server) Defragment(ctx context.Context, _ *pb.DefragmentRequest) (*pb.DefragmentResponse, error) {
	s.defragActive.Store(true)
	defer s.defragActive.Store(false)
	if c, ok := s.backend.(storage.Compactor); ok {
		if err := c.CompactDisk(); err != nil {
			return nil, err
		}
	}
	return &pb.DefragmentResponse{
		Header: s.header(s.store.Rev()),
	}, nil
}

func (s *Server) Snapshot(_ *pb.SnapshotRequest, stream pb.Maintenance_SnapshotServer) error {
	hdr := s.header(s.store.Rev())
	hasher := sha256.New()
	pr, pw := io.Pipe()
	snapDone := make(chan struct{})
	go func() {
		defer close(snapDone)
		err := s.store.SnapshotMVCC(pw)
		_ = pw.CloseWithError(err)
	}()
	defer func() {
		_ = pr.Close()
		<-snapDone
	}()
	const chunkSize = 64 * 1024
	buf := make([]byte, chunkSize)
	var total uint64
	for {
		n, err := pr.Read(buf)
		if n > 0 {
			total += uint64(n)
			_, _ = hasher.Write(buf[:n])
			if serr := stream.Send(&pb.SnapshotResponse{
				Header:         hdr,
				RemainingBytes: 1,
				Blob:           buf[:n],
			}); serr != nil {
				_ = pr.CloseWithError(serr)
				return serr
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	if total == 0 {
		empty := []byte("x-etcd-empty-snapshot")
		_, _ = hasher.Write(empty)
		if serr := stream.Send(&pb.SnapshotResponse{
			Header:         hdr,
			RemainingBytes: sha256.Size,
			Blob:           empty,
		}); serr != nil {
			return serr
		}
	}
	return stream.Send(&pb.SnapshotResponse{
		Header:         hdr,
		RemainingBytes: 0,
		Blob:           hasher.Sum(nil),
	})
}

var keyMetaAlarms = []byte("m/alarms")

func (s *Server) loadAlarms() {
	raw, ok, err := s.backend.Get(keyMetaAlarms)
	s.alarmMu.Lock()
	clear(s.alarms)
	if err == nil && ok && len(raw) > 0 {
		for off := 0; off+12 <= len(raw); off += 12 {
			mid := binary.LittleEndian.Uint64(raw[off : off+8])
			at := pb.AlarmType(binary.LittleEndian.Uint32(raw[off+8 : off+12]))
			if at != pb.AlarmType_NONE {
				s.alarms[alarmKey{memberID: mid, alarm: at}] = struct{}{}
			}
		}
	}
	s.syncAlarmFlagsLocked()
	s.alarmMu.Unlock()
}

func (s *Server) persistAlarmsLocked() {
	if len(s.alarms) == 0 {
		if err := s.backend.Batch([]storage.WriteOp{{Type: storage.OpDelete, Key: keyMetaAlarms}}); err != nil {
			log.Printf("x-etcd: failed to clear persisted alarms: %v", err)
		}
		return
	}
	buf := make([]byte, 0, len(s.alarms)*12)
	var entry [12]byte
	for k := range s.alarms {
		binary.LittleEndian.PutUint64(entry[0:8], k.memberID)
		binary.LittleEndian.PutUint32(entry[8:12], uint32(k.alarm))
		buf = append(buf, entry[:]...)
	}
	if err := s.backend.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: keyMetaAlarms, Value: buf}}); err != nil {
		log.Printf("x-etcd: failed to persist alarms: %v", err)
	}
}

func (s *Server) syncAlarmFlagsLocked() {
	var noSpace, corrupt bool
	for k := range s.alarms {
		switch k.alarm {
		case pb.AlarmType_NOSPACE:
			noSpace = true
		case pb.AlarmType_CORRUPT:
			corrupt = true
		default:
		}
	}
	s.noSpaceAlarm.Store(noSpace)
	s.corruptAlarm.Store(corrupt)
}

func (s *Server) activateAlarm(t pb.AlarmType) {
	if t == pb.AlarmType_NONE {
		return
	}
	s.alarmMu.Lock()
	s.alarms[alarmKey{memberID: s.cfg.MemberID, alarm: t}] = struct{}{}
	s.syncAlarmFlagsLocked()
	s.persistAlarmsLocked()
	s.alarmMu.Unlock()
}

func (s *Server) Alarm(ctx context.Context, req *pb.AlarmRequest) (*pb.AlarmResponse, error) {
	s.alarmMu.Lock()
	defer s.alarmMu.Unlock()
	switch req.Action {
	case pb.AlarmRequest_ACTIVATE:
		if req.Alarm != pb.AlarmType_NONE {
			s.alarms[alarmKey{memberID: req.MemberID, alarm: req.Alarm}] = struct{}{}
			s.syncAlarmFlagsLocked()
			s.persistAlarmsLocked()
		}
	case pb.AlarmRequest_DEACTIVATE:
		for k := range s.alarms {
			if (req.MemberID == 0 || k.memberID == req.MemberID) &&
				(req.Alarm == pb.AlarmType_NONE || k.alarm == req.Alarm) {
				delete(s.alarms, k)
			}
		}
		s.syncAlarmFlagsLocked()
		s.persistAlarmsLocked()
	default:
	}
	out := make([]*pb.AlarmMember, 0, len(s.alarms))
	for k := range s.alarms {
		out = append(out, &pb.AlarmMember{MemberID: k.memberID, Alarm: k.alarm})
	}
	return &pb.AlarmResponse{
		Header: s.header(s.store.Rev()),
		Alarms: out,
	}, nil
}

func (s *Server) Downgrade(ctx context.Context, req *pb.DowngradeRequest) (*pb.DowngradeResponse, error) {
	return &pb.DowngradeResponse{
		Header:  s.header(s.store.Rev()),
		Version: s.serverVersion(),
	}, nil
}
