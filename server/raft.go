package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/rpctypes"
	"github.com/ameukam/x-etcd/internal/api/wire"
	"github.com/golang/snappy"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/ameukam/x-etcd/mvcc"
	"github.com/ameukam/x-etcd/storage"
)

var (
	keyRaftHardState = []byte("r/hs")
	keyRaftSnapshot  = []byte("r/snap")
	keyRaftApplied   = []byte("r/applied")
	prefixRaftEntry  = []byte("r/e/")
	prefixRaftEnd    = []byte("r/e0")
)

// RaftCompactInterval controls how many applied entries trigger metadata-only Raft log compaction.
var RaftCompactInterval uint64 = 10000

// RaftCompactMaxBytes triggers metadata-only Raft log compaction when retained
// entry payload bytes in raft.MemoryStorage reach this budget (0 disables).
var RaftCompactMaxBytes int64 = 8 << 20

// RaftCompactCatchUpEntries is the preferred trailing entry window retained on
// byte-budget compactions (bounded by RaftCompactMaxBytes) so followers stay on MsgApp.
var RaftCompactCatchUpEntries uint64 = 256

func raftEntryKey(index uint64) []byte {
	var b [4 + 8]byte
	copy(b[0:4], prefixRaftEntry)
	binary.BigEndian.PutUint64(b[4:12], index)
	return b[:]
}

type raftOpKind uint8

const (
	raftOpPut raftOpKind = iota + 1
	raftOpDeleteRange
	raftOpTxn
	raftOpCompact
	raftOpLeaseGrant
	raftOpLeaseRevoke
	raftOpLeaseRenew
	raftOpAuth
	raftOpCluster
)

const (
	raftCmdBinaryMagic = 0x01
	raftCmdBatchMagic  = 0x02
	raftCmdSnappyMagic = 0x03
)

// A waiter belongs to one invocation, not to a reusable member/sequence pair.
// Old log entries have no token: they still apply, but cannot wake a waiter.
type requestID [16]byte

func newRequestID() requestID {
	var id requestID
	for id == (requestID{}) {
		_, _ = rand.Read(id[:])
	}
	return id
}

type raftCommand struct {
	Request requestID  `json:"request"`
	Kind    raftOpKind `json:"kind"`
	Payload []byte     `json:"payload"`
}

// Keep the original binary envelope for protobuf requests. The v1 numeric
// waiter ID stays zero. Older decoders skip the unknown length-delimited field
// and apply the same request. Never change the public etcd protobuf schema.
const requestField = protowire.MaxValidNumber

func encodeRaftCommand(id requestID, kind raftOpKind, payload []byte) []byte {
	buf := make([]byte, 10, 10+wire.SizeBytesField(requestField, len(id))+len(payload))
	buf[0] = raftCmdBinaryMagic
	buf[1] = byte(kind)
	buf = wire.AppendBytesField(buf, requestField, id[:])
	return append(buf, payload...)
}

func decodeRaftCommand(data []byte) (raftCommand, error) {
	var cmd raftCommand
	if len(data) >= 10 && data[0] == raftCmdBinaryMagic {
		cmd.Kind = raftOpKind(data[1])
		cmd.Payload = data[10:]
		if binary.BigEndian.Uint64(data[2:10]) == 0 {
			num, typ, n := protowire.ConsumeTag(cmd.Payload)
			if num == requestField && typ == protowire.BytesType {
				id, size := protowire.ConsumeBytes(cmd.Payload[n:])
				if size < 0 || len(id) != len(cmd.Request) {
					return raftCommand{}, errors.New("invalid raft request token")
				}
				copy(cmd.Request[:], id)
				cmd.Payload = cmd.Payload[n+size:]
			}
		}
		return cmd, nil
	}
	err := json.Unmarshal(data, &cmd)
	return cmd, err
}

func encodeRaftBatch(items [][]byte) []byte {
	total := 1
	for _, it := range items {
		total += 4 + len(it)
	}
	buf := make([]byte, total)
	buf[0] = raftCmdBatchMagic
	off := 1
	for _, it := range items {
		binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(it)))
		off += 4
		copy(buf[off:off+len(it)], it)
		off += len(it)
	}
	return buf
}

type propReq struct {
	raw []byte
	err chan error
}

type applyResult struct {
	resp any
	rev  int64
	err  error
}

type peerSender struct {
	id     uint64
	addr   string
	mu     sync.Mutex
	conn   net.Conn
	prioCh chan []byte
	ch     chan []byte
	stopCh chan struct{}
}

type applyJob struct {
	snap    *raftpb.Snapshot
	entries []*raftpb.Entry
}

// raftStorage wraps raft.MemoryStorage so steady-state log compaction stores only
// lightweight metadata (~60B), while full MVCC snapshots are materialized lazily on
// demand only when a lagging follower actually requires MsgSnap.
type raftStorage struct {
	*raft.MemoryStorage
	memBytes atomic.Int64
	snapMu   sync.Mutex
	fullSnap *raftpb.Snapshot
	onNeed   func()
}

func (rs *raftStorage) initMemBytes() {
	firstIdx, err1 := rs.FirstIndex()
	lastIdx, err2 := rs.LastIndex()
	if err1 != nil || err2 != nil || lastIdx < firstIdx {
		rs.memBytes.Store(0)
		return
	}
	ents, err := rs.Entries(firstIdx, lastIdx+1, math.MaxUint64)
	if err != nil {
		rs.memBytes.Store(0)
		return
	}
	var total int64
	for _, e := range ents {
		total += int64(len(e.Data))
	}
	rs.memBytes.Store(total)
}

func (rs *raftStorage) Append(entries []*raftpb.Entry) error {
	if err := rs.MemoryStorage.Append(entries); err != nil {
		return err
	}
	var added int64
	for _, e := range entries {
		added += int64(len(e.Data))
	}
	if added > 0 {
		rs.memBytes.Add(added)
	}
	return nil
}

func (rs *raftStorage) ApplySnapshot(snap *raftpb.Snapshot) error {
	if err := rs.MemoryStorage.ApplySnapshot(snap); err != nil {
		return err
	}
	rs.memBytes.Store(0)
	return nil
}

func (rs *raftStorage) Compact(compactIndex uint64) error {
	var compacted int64
	if firstIdx, err := rs.FirstIndex(); err == nil && compactIndex >= firstIdx {
		if ents, eerr := rs.Entries(firstIdx, compactIndex+1, math.MaxUint64); eerr == nil {
			for _, e := range ents {
				compacted += int64(len(e.Data))
			}
		}
	}
	if err := rs.MemoryStorage.Compact(compactIndex); err != nil {
		return err
	}
	if compacted > 0 {
		if rs.memBytes.Add(-compacted) < 0 {
			for {
				cur := rs.memBytes.Load()
				if cur >= 0 || rs.memBytes.CompareAndSwap(cur, 0) {
					break
				}
			}
		}
	}
	return nil
}

// byteBudgetCompactIndex returns the highest log index <= maxIdx that can be compacted
// while retaining a trailing suffix of retainBytes (or up to retainEntries within maxBudget).
// Returns 0 when nothing exceeds the retention budget.
func (rs *raftStorage) byteBudgetCompactIndex(maxIdx uint64, retainBytes, maxBudget int64, retainEntries uint64) uint64 {
	firstIdx, err := rs.FirstIndex()
	if err != nil || maxIdx < firstIdx {
		return 0
	}
	ents, err := rs.Entries(firstIdx, maxIdx+1, math.MaxUint64)
	if err != nil || len(ents) == 0 {
		return 0
	}
	var keptBytes int64
	var keptEntries uint64
	for i := len(ents) - 1; i >= 0; i-- {
		keptBytes += int64(len(ents[i].Data))
		keptEntries++
		if keptBytes > retainBytes && (keptEntries > retainEntries || keptBytes > maxBudget) {
			return ents[i].GetIndex()
		}
	}
	return 0
}
func (rs *raftStorage) Snapshot() (*raftpb.Snapshot, error) {
	metaSnap, err := rs.MemoryStorage.Snapshot()
	if err != nil {
		return nil, err
	}
	var minIdx uint64
	if metaSnap != nil && metaSnap.Metadata != nil {
		minIdx = metaSnap.Metadata.GetIndex()
	}
	rs.snapMu.Lock()
	snap := rs.fullSnap
	if snap != nil && snap.Metadata.GetIndex() >= minIdx {
		rs.fullSnap = nil
		rs.snapMu.Unlock()
		return snap, nil
	}
	rs.snapMu.Unlock()
	if rs.onNeed != nil {
		rs.onNeed()
	}
	return nil, raft.ErrSnapshotTemporarilyUnavailable
}

func (rs *raftStorage) setFullSnapshot(snap *raftpb.Snapshot) {
	rs.snapMu.Lock()
	if rs.fullSnap == nil || snap.Metadata.GetIndex() >= rs.fullSnap.Metadata.GetIndex() {
		rs.fullSnap = snap
	}
	rs.snapMu.Unlock()
}

type raftNode struct {
	id           uint64
	tickInterval time.Duration
	sendersMu    sync.RWMutex
	senders      map[uint64]*peerSender
	node         raft.Node
	storage      *raftStorage
	wal          *raftWAL
	server       *Server
	peerLis      net.Listener
	peerTLS      *tls.Config

	mu           sync.Mutex
	confChangeMu sync.Mutex // etcd/raft drops concurrent ConfChanges while pendingConfIndex is unapplied
	pending      map[requestID]chan applyResult
	readWaiters  map[string]chan uint64
	applyWaiters []applyWaiter

	readBatchMu        sync.Mutex
	readInFlight       bool
	readNextBatch      *readBatch
	readStopped        bool // under readBatchMu: set by stop before wg.Wait, so no read adds to wg afterwards
	propCh             chan propReq
	propPeak           atomic.Int32
	persisting         atomic.Bool
	persistDoneCh      chan struct{}
	applyMu            sync.Mutex
	applyQueue         []applyJob
	applyWake          chan struct{}
	applyDrain         chan struct{}
	applyPending       atomic.Int64
	snapReqCh          chan struct{}
	applyFatalCh       chan struct{}
	leader             atomic.Uint64
	term               atomic.Uint64
	savedTerm          uint64
	savedVote          uint64
	appliedIndex       atomic.Uint64
	appliedTerm        atomic.Uint64
	confState          *raftpb.ConfState
	snapMu             sync.Mutex
	snapshotIndex      atomic.Uint64
	compactedIndex     atomic.Uint64
	lastByteCompactIdx atomic.Uint64
	snapshotsApplied   atomic.Uint64
	compacting         atomic.Bool
	buildingSnap       atomic.Bool
	leaderChanges      atomic.Uint64
	proposalsFailed    atomic.Uint64
	walFsyncCount      atomic.Uint64
	walFsyncNanos      atomic.Uint64
	stopCh             chan struct{}
	stopCtx            context.Context //nolint:containedctx // node lifecycle context canceled by stopCancel on Stop()
	stopCancel         context.CancelFunc
	stopped            atomic.Bool
	wg                 sync.WaitGroup
}

type applyWaiter struct {
	index uint64
	ch    chan struct{}
}

type readBatch struct {
	done chan struct{}
	idx  uint64
	err  error
}

func recoverRaftStorage(be storage.Backend) (*raft.MemoryStorage, []*raftpb.Entry, uint64, *raftpb.Snapshot, bool, error) {
	ms := raft.NewMemoryStorage()
	hasState := false
	var applied uint64
	var snapIdx uint64
	var pendingSnap *raftpb.Snapshot

	if raw, ok, err := be.Get(keyRaftApplied); err != nil {
		return nil, nil, 0, nil, false, err
	} else if ok && len(raw) == 8 {
		applied = binary.LittleEndian.Uint64(raw)
	}

	if raw, ok, err := be.Get(keyRaftSnapshot); err != nil {
		return nil, nil, 0, nil, false, err
	} else if ok && len(raw) > 0 {
		var snap raftpb.Snapshot
		if err := proto.Unmarshal(raw, &snap); err != nil {
			return nil, nil, 0, nil, false, err
		}
		snapIdx = snap.Metadata.GetIndex()
		if len(snap.Data) > 0 && applied < snapIdx {
			// Node crashed after persisting MsgSnap to r/snap before applyLoop finished RestoreSnapshot.
			snapCopy := proto.Clone(&snap).(*raftpb.Snapshot)
			pendingSnap = snapCopy
		}
		metaOnly := &raftpb.Snapshot{
			Metadata: proto.Clone(snap.Metadata).(*raftpb.SnapshotMetadata),
		}
		if err := ms.ApplySnapshot(metaOnly); err != nil {
			return nil, nil, 0, nil, false, err
		}
		hasState = true
	}

	var entries []*raftpb.Entry
	if err := be.Scan(prefixRaftEntry, prefixRaftEnd, 0, func(_, v []byte) bool {
		var ent raftpb.Entry
		if err := proto.Unmarshal(v, &ent); err == nil && ent.GetIndex() > snapIdx {
			entries = append(entries, &ent)
		}
		return true
	}); err != nil {
		return nil, nil, 0, nil, false, err
	}
	if len(entries) > 0 {
		if err := ms.Append(entries); err != nil {
			return nil, nil, 0, nil, false, err
		}
		hasState = true
	}
	if raw, ok, err := be.Get(keyRaftHardState); err != nil {
		return nil, nil, 0, nil, false, err
	} else if ok && len(raw) > 0 {
		var hs raftpb.HardState
		if err := proto.Unmarshal(raw, &hs); err != nil {
			return nil, nil, 0, nil, false, err
		}
		if applied > hs.GetCommit() {
			hs.Commit = proto.Uint64(applied)
		}
		if err := ms.SetHardState(&hs); err != nil {
			return nil, nil, 0, nil, false, err
		}
		hasState = true
	}
	return ms, entries, applied, pendingSnap, hasState, nil
}

func newRaftNode(s *Server, cfg Config) (*raftNode, error) {
	walRoot := cfg.Backend.WALDir
	if walRoot == "" && cfg.Backend.Dir != "" &&
		(cfg.Backend.Type == "" || cfg.Backend.Type == "pebble" || cfg.Backend.Type == "badger" || cfg.Backend.Type == "rocksdb") {
		walRoot = cfg.Backend.Dir
	}

	if cfg.ForceNewCluster {
		if err := clearRaftState(s.backend, walRoot); err != nil {
			return nil, fmt.Errorf("raft force-new-cluster reset: %w", err)
		}
		peerURLs := cfg.AdvertisePeerURLs
		if len(peerURLs) == 0 && cfg.PeerAddr != "" {
			peerURLs = []string{peerURLFromPeer(Peer{PeerAddr: cfg.PeerAddr}, cfg.PeerTLS != nil)}
		}
		if err := s.membership.forceSelf(cfg.MemberID, cfg.Name, peerURLs, cfg.AdvertiseClientURLs); err != nil {
			return nil, fmt.Errorf("raft force-new-cluster membership: %w", err)
		}
	}

	ms, recoveredEntries, applied, pendingSnap, hasState, err := recoverRaftStorage(s.backend)
	if err != nil {
		return nil, fmt.Errorf("raft recover: %w", err)
	}

	var wal *raftWAL
	if walRoot != "" {
		var walRep walReplay
		wal, walRep, err = openRaftWALWithFS(filepath.Join(walRoot, "raft-wal"), cfg.Backend.PebbleFS)
		if err != nil {
			return nil, fmt.Errorf("raft wal open: %w", err)
		}
		if walRep.hasState {
			var curSnapIdx uint64
			if curSnap, serr := ms.Snapshot(); serr == nil && curSnap != nil && curSnap.Metadata != nil {
				curSnapIdx = curSnap.Metadata.GetIndex()
			}
			if walRep.snapshot != nil && walRep.snapshot.Metadata.GetIndex() > curSnapIdx {
				si := walRep.snapshot.Metadata.GetIndex()
				if len(walRep.snapshot.Data) > 0 && applied < si {
					pendingSnap = proto.Clone(walRep.snapshot).(*raftpb.Snapshot)
				}
				metaOnly := &raftpb.Snapshot{
					Metadata: proto.Clone(walRep.snapshot.Metadata).(*raftpb.SnapshotMetadata),
				}
				if err := ms.ApplySnapshot(metaOnly); err != nil {
					_ = wal.Close()
					return nil, fmt.Errorf("raft wal apply snap: %w", err)
				}
				curSnapIdx = si
				recoveredEntries = nil
			}
			if len(walRep.entries) > 0 {
				var filtered []*raftpb.Entry
				for _, e := range walRep.entries {
					if e.GetIndex() > curSnapIdx {
						filtered = append(filtered, e)
					}
				}
				if len(filtered) > 0 {
					if err := ms.Append(filtered); err != nil {
						_ = wal.Close()
						return nil, fmt.Errorf("raft wal append entries: %w", err)
					}
					recoveredEntries = append(recoveredEntries, filtered...)
				}
			}
			if walRep.hardState != nil {
				hs := proto.Clone(walRep.hardState).(*raftpb.HardState)
				if applied > hs.GetCommit() {
					hs.Commit = proto.Uint64(applied)
				}
				if err := ms.SetHardState(hs); err != nil {
					_ = wal.Close()
					return nil, fmt.Errorf("raft wal set hardstate: %w", err)
				}
			}
			hasState = true
		}
	}

	if pendingSnap != nil {
		snapIdx := pendingSnap.Metadata.GetIndex()
		var appliedBuf [8]byte
		binary.LittleEndian.PutUint64(appliedBuf[:], snapIdx)
		appliedOp := storage.WriteOp{
			Type:  storage.OpPut,
			Key:   keyRaftApplied,
			Value: appliedBuf[:],
		}
		if err := s.store.RestoreSnapshot(bytes.NewReader(pendingSnap.Data), &appliedOp); err != nil {
			if wal != nil {
				_ = wal.Close()
			}
			return nil, fmt.Errorf("raft recover snapshot restore: %w", err)
		}
		_ = s.leases.reload()
		_ = s.auth.reload()
		_ = s.membership.reload()
		s.loadAlarms()
		metaOnly := &raftpb.Snapshot{Metadata: proto.Clone(pendingSnap.Metadata).(*raftpb.SnapshotMetadata)}
		if rawMeta, merr := proto.Marshal(metaOnly); merr == nil {
			delOps := []storage.WriteOp{{Type: storage.OpPut, Key: keyRaftSnapshot, Value: rawMeta}}
			_ = s.backend.Scan(prefixRaftEntry, raftEntryKey(snapIdx+1), 0, func(k, _ []byte) bool {
				delOps = append(delOps, storage.WriteOp{Type: storage.OpDelete, Key: k})
				return true
			})
			_ = s.backend.Batch(delOps)
		}
		if wal != nil {
			_ = wal.Compact(metaOnly, snapIdx)
		}
		applied = snapIdx
	}
	hbInterval := cfg.RaftHeartbeatInterval
	if hbInterval <= 0 {
		hbInterval = 100 * time.Millisecond
	}
	elecTimeout := cfg.RaftElectionTimeout
	if elecTimeout <= 0 {
		elecTimeout = 1000 * time.Millisecond
	}
	elecTicks := max(int(elecTimeout/hbInterval), 3)

	stopCtx, stopCancel := context.WithCancel(context.Background())
	snapReqCh := make(chan struct{}, 1)
	rs := &raftStorage{
		MemoryStorage: ms,
		onNeed: func() {
			select {
			case snapReqCh <- struct{}{}:
			default:
			}
		},
	}
	rs.initMemBytes()
	rc := &raft.Config{
		ID:                        cfg.MemberID,
		ElectionTick:              elecTicks,
		HeartbeatTick:             1,
		Storage:                   rs,
		Applied:                   applied,
		MaxSizePerMsg:             4 * 1024 * 1024,
		MaxInflightMsgs:           256,
		MaxCommittedSizePerReady:  64 << 20,
		MaxUncommittedEntriesSize: 1 << 30,
		CheckQuorum:               true,
		PreVote:                   true,
		Logger:                    &discardRaftLogger{},
	}

	rn := &raftNode{
		id:            cfg.MemberID,
		tickInterval:  hbInterval,
		storage:       rs,
		wal:           wal,
		server:        s,
		pending:       make(map[requestID]chan applyResult),
		readWaiters:   make(map[string]chan uint64),
		propCh:        make(chan propReq, 512),
		persistDoneCh: make(chan struct{}, 1),
		applyWake:     make(chan struct{}, 1),
		applyDrain:    make(chan struct{}, 1),
		snapReqCh:     snapReqCh,
		applyFatalCh:  make(chan struct{}),
		stopCh:        make(chan struct{}),
		stopCtx:       stopCtx,
		stopCancel:    stopCancel,
	}

	if hs, _, herr := ms.InitialState(); herr == nil && hs != nil {
		rn.savedTerm = hs.GetTerm()
		rn.savedVote = hs.GetVote()
	}
	rn.appliedIndex.Store(applied)
	if applied > 0 {
		if t, terr := ms.Term(applied); terr == nil {
			rn.appliedTerm.Store(t)
		}
	}
	if snap, err := ms.Snapshot(); err == nil && snap != nil && snap.Metadata != nil {
		rn.snapshotIndex.Store(snap.Metadata.GetIndex())
		rn.compactedIndex.Store(snap.Metadata.GetIndex())
		if snap.Metadata.ConfState != nil {
			rn.confState = proto.Clone(snap.Metadata.ConfState).(*raftpb.ConfState)
		}
	}
	joinExisting := !hasState && !cfg.ForceNewCluster && strings.TrimSpace(cfg.InitialClusterState) == "existing"
	if hasState {
		if cfg.InitialClusterState == "existing" || cfg.MemberID == 0 {
			if id, ok, idErr := loadClusterIdentity(s.backend); idErr == nil && ok {
				cfg.ClusterID = id.ClusterID
				cfg.MemberID = id.MemberID
				s.cfg.ClusterID = id.ClusterID
				s.cfg.MemberID = id.MemberID
				rc.ID = id.MemberID
				rn.id = id.MemberID
			}
		}
	} else if joinExisting {
		resp, qerr := queryExistingCluster(cfg)
		if qerr != nil {
			stopCancel()
			if wal != nil {
				_ = wal.Close()
			}
			return nil, qerr
		}
		cfg.ClusterID = resp.ClusterID
		cfg.MemberID = resp.MemberID
		s.cfg.ClusterID = resp.ClusterID
		s.cfg.MemberID = resp.MemberID
		rc.ID = resp.MemberID
		rn.id = resp.MemberID
		s.membership.replaceAll(storedMembersToPB(resp.Members))
		_ = saveClusterIdentity(s.backend, clusterIdentity{ClusterID: cfg.ClusterID, MemberID: cfg.MemberID})
	} else {
		_ = saveClusterIdentity(s.backend, clusterIdentity{ClusterID: cfg.ClusterID, MemberID: cfg.MemberID})
	}

	senders := make(map[uint64]*peerSender, len(cfg.InitialCluster))
	raftPeers := make([]raft.Peer, 0, len(cfg.InitialCluster))
	if cfg.ForceNewCluster {
		raftPeers = append(raftPeers, raft.Peer{ID: cfg.MemberID})
	} else if !joinExisting {
		for _, p := range cfg.InitialCluster {
			raftPeers = append(raftPeers, raft.Peer{ID: p.ID})
			if p.ID != cfg.MemberID {
				addr := p.PeerAddr
				if p.PeerURL != "" {
					addr = p.PeerURL
				}
				senders[p.ID] = &peerSender{
					id:     p.ID,
					addr:   addr,
					prioCh: make(chan []byte, 128),
					ch:     make(chan []byte, 512),
					stopCh: make(chan struct{}),
				}
			}
		}
	}
	for _, m := range s.membership.list() {
		if m.ID != cfg.MemberID && len(m.PeerURLs) > 0 {
			if _, exists := senders[m.ID]; !exists {
				senders[m.ID] = &peerSender{
					id:     m.ID,
					addr:   m.PeerURLs[0],
					prioCh: make(chan []byte, 128),
					ch:     make(chan []byte, 512),
					stopCh: make(chan struct{}),
				}
			}
		}
	}
	rn.senders = senders

	lis, err := listenEndpoint(cfg.PeerAddr)
	if err != nil {
		stopCancel()
		if wal != nil {
			_ = wal.Close()
		}
		return nil, err
	}
	if cfg.PeerTLS != nil {
		rn.peerTLS = cfg.PeerTLS.Clone()
		lis = tls.NewListener(lis, rn.peerTLS)
	}
	rn.peerLis = lis
	if hasState {
		rn.node = raft.RestartNode(rc)
		// Collect removed IDs so replay skips only rejected duplicate adds (never in membership or removed).
		removedIDs := make(map[uint64]struct{})
		for _, ent := range recoveredEntries {
			if ent.GetIndex() <= applied && ent.GetType() == raftpb.EntryConfChange {
				var cc raftpb.ConfChange
				if proto.Unmarshal(ent.Data, &cc) == nil && cc.GetType() == raftpb.ConfChangeRemoveNode {
					removedIDs[cc.GetNodeId()] = struct{}{}
				}
			}
		}
		currentMembers := make(map[uint64]struct{})
		for _, m := range s.membership.list() {
			currentMembers[m.ID] = struct{}{}
		}
		// Restore cluster voter configuration from already-applied ConfChange entries.
		for _, ent := range recoveredEntries {
			if ent.GetIndex() <= applied && ent.GetType() == raftpb.EntryConfChange {
				var cc raftpb.ConfChange
				if proto.Unmarshal(ent.Data, &cc) == nil {
					if (cc.GetType() == raftpb.ConfChangeAddNode || cc.GetType() == raftpb.ConfChangeAddLearnerNode) && len(cc.Context) > 0 {
						_, inCurrent := currentMembers[cc.GetNodeId()]
						_, wasRemoved := removedIDs[cc.GetNodeId()]
						if !inCurrent && !wasRemoved {
							continue
						}
					}
					if cs := rn.node.ApplyConfChange(&cc); cs != nil {
						rn.confState = proto.Clone(cs).(*raftpb.ConfState)
					}
				}
			}
		}
	} else if joinExisting {
		rn.node = raft.RestartNode(rc)
	} else {
		rn.node = raft.StartNode(rc, raftPeers)
	}
	return rn, nil
}

func batchNoSync(be storage.Backend, ops []storage.WriteOp) error {
	if ns, ok := be.(storage.NoSyncBatcher); ok {
		return ns.BatchNoSync(ops)
	}
	return be.Batch(ops)
}

func (rn *raftNode) persistReady(rd raft.Ready) error {
	hasSnap := !raft.IsEmptySnap(rd.Snapshot)
	hasEnts := len(rd.Entries) > 0
	hasHS := !raft.IsEmptyHardState(rd.HardState)
	if !hasSnap && !hasEnts && !hasHS {
		return nil
	}
	needSync := hasSnap || hasEnts
	if hasHS && (rd.HardState.GetTerm() != rn.savedTerm || rd.HardState.GetVote() != rn.savedVote) {
		needSync = true
	}

	var err error
	if rn.wal != nil {
		var snap *raftpb.Snapshot
		if hasSnap {
			snap = rd.Snapshot
		}
		var hs *raftpb.HardState
		if hasHS {
			hs = rd.HardState
		}
		if needSync {
			rn.persisting.Store(true)
			t0 := time.Now()
			err = rn.wal.Save(snap, rd.Entries, hs, true)
			rn.walFsyncNanos.Add(uint64(time.Since(t0).Nanoseconds()))
			rn.walFsyncCount.Add(1)
			rn.persisting.Store(false)
			select {
			case rn.persistDoneCh <- struct{}{}:
			default:
			}
		} else {
			err = rn.wal.Save(nil, nil, hs, false)
		}
	} else {
		var ops []storage.WriteOp
		if hasSnap {
			raw, merr := proto.Marshal(rd.Snapshot)
			if merr != nil {
				return merr
			}
			ops = append(ops, storage.WriteOp{
				Type:  storage.OpPut,
				Key:   keyRaftSnapshot,
				Value: raw,
			})
		}
		for _, ent := range rd.Entries {
			raw, merr := proto.Marshal(ent)
			if merr != nil {
				return merr
			}
			ops = append(ops, storage.WriteOp{
				Type:  storage.OpPut,
				Key:   raftEntryKey(ent.GetIndex()),
				Value: raw,
			})
		}
		if hasHS {
			raw, merr := proto.Marshal(rd.HardState)
			if merr != nil {
				return merr
			}
			ops = append(ops, storage.WriteOp{
				Type:  storage.OpPut,
				Key:   keyRaftHardState,
				Value: raw,
			})
		}
		if needSync {
			rn.persisting.Store(true)
			t0 := time.Now()
			err = rn.server.backend.Batch(ops)
			rn.walFsyncNanos.Add(uint64(time.Since(t0).Nanoseconds()))
			rn.walFsyncCount.Add(1)
			rn.persisting.Store(false)
			select {
			case rn.persistDoneCh <- struct{}{}:
			default:
			}
		} else {
			// Commit-only HardState update (volatile per Raft §5.2): append without redundant fsync.
			err = batchNoSync(rn.server.backend, ops)
		}
	}
	if err == nil && hasHS {
		rn.savedTerm = rd.HardState.GetTerm()
		rn.savedVote = rd.HardState.GetVote()
	}
	return err
}

func shouldPublishSelf(cfg Config) bool {
	return cfg.PeerAddr != "" && (cfg.InitialClusterState == "existing" || len(cfg.AdvertiseClientURLs) > 0)
}

func (rn *raftNode) start() {
	needPublish := shouldPublishSelf(rn.server.cfg)
	rn.sendersMu.RLock()
	nGoroutines := 4 + len(rn.senders)
	if needPublish {
		nGoroutines++
	}
	rn.wg.Add(nGoroutines)
	go rn.acceptLoop()
	go rn.runLoop()
	go rn.applyLoop()
	go rn.proposeLoop()
	if needPublish {
		go rn.publishSelfLoop()
	}
	for _, ps := range rn.senders {
		go rn.senderLoop(ps)
	}
	rn.sendersMu.RUnlock()
}

func (rn *raftNode) addPeer(id uint64, peerURL string) {
	if id == 0 || id == rn.id || peerURL == "" || rn.stopped.Load() {
		return
	}
	rn.sendersMu.Lock()
	defer rn.sendersMu.Unlock()
	if rn.stopped.Load() {
		return
	}
	if existing, exists := rn.senders[id]; exists {
		existing.mu.Lock()
		if existing.addr != peerURL {
			existing.addr = peerURL
			if existing.conn != nil {
				_ = existing.conn.Close()
				existing.conn = nil
			}
		}
		existing.mu.Unlock()
		return
	}
	ps := &peerSender{
		id:     id,
		addr:   peerURL,
		prioCh: make(chan []byte, 128),
		ch:     make(chan []byte, 512),
		stopCh: make(chan struct{}),
	}
	rn.senders[id] = ps
	rn.wg.Add(1)
	go rn.senderLoop(ps)
}

func (rn *raftNode) removePeer(id uint64) {
	rn.sendersMu.Lock()
	ps, ok := rn.senders[id]
	if ok {
		delete(rn.senders, id)
	}
	rn.sendersMu.Unlock()
	if ok {
		if ps.stopCh != nil {
			close(ps.stopCh)
		}
		ps.mu.Lock()
		if ps.conn != nil {
			_ = ps.conn.Close()
			ps.conn = nil
		}
		ps.mu.Unlock()
	}
}

func (rn *raftNode) stop() {
	if !rn.stopped.CompareAndSwap(false, true) {
		return
	}
	close(rn.stopCh)
	rn.readBatchMu.Lock()
	rn.readStopped = true
	rn.readBatchMu.Unlock()
	rn.stopCancel()
	_ = rn.peerLis.Close()
	rn.node.Stop()
	rn.sendersMu.RLock()
	for _, ps := range rn.senders {
		ps.mu.Lock()
		if ps.conn != nil {
			_ = ps.conn.Close()
			ps.conn = nil
		}
		ps.mu.Unlock()
	}
	rn.sendersMu.RUnlock()
	rn.wg.Wait()
	if rn.wal != nil {
		_ = rn.wal.Close()
	}
}

func (rn *raftNode) acceptLoop() {
	defer rn.wg.Done()
	for {
		conn, err := rn.peerLis.Accept()
		if err != nil {
			return
		}
		go rn.handlePeerConn(conn)
	}
}

const (
	chunkedFrameMagic = ^uint32(0)
	hashKVFrameMagic  = ^uint32(0) - 1
	snapChunkSize     = 1 << 20  // 1 MiB per chunk
	maxSingleFrame    = 64 << 20 // 64 MiB max single non-chunked Raft frame
	maxChunkSize      = 4 << 20  // 4 MiB max individual chunk
)

var maxChunkedTotal int64 = 1 << 30 // 1 GiB max reassembled compressed snapshot
func (rn *raftNode) handlePeerConn(conn net.Conn) {
	defer conn.Close()
	br := bufio.NewReaderSize(conn, 64*1024)
	var lenBuf [4]byte
	var msgBuf []byte
	for {
		if br.Buffered() == 0 {
			_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		}
		if _, err := io.ReadFull(br, lenBuf[:]); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(lenBuf[:])
		if n == hashKVFrameMagic {
			rn.handleHashKVFrame(br, conn)
			return
		}
		if n == joinQueryFrameMagic {
			rn.handleJoinQueryFrame(br, conn)
			return
		}
		var payload []byte
		if n == chunkedFrameMagic {
			var buf bytes.Buffer
			var total int64
			for {
				if rn.stopped.Load() {
					return
				}
				if br.Buffered() == 0 {
					_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
				}
				if _, err := io.ReadFull(br, lenBuf[:]); err != nil {
					return
				}
				cn := binary.BigEndian.Uint32(lenBuf[:])
				if cn == 0 {
					break
				}
				if cn > maxChunkSize || total+int64(cn) > maxChunkedTotal {
					return
				}
				if _, err := io.CopyN(&buf, br, int64(cn)); err != nil {
					return
				}
				total += int64(cn)
			}
			if total == 0 {
				return
			}
			payload = buf.Bytes()
		} else {
			if n == 0 || n > maxSingleFrame {
				return
			}
			if uint32(cap(msgBuf)) < n {
				msgBuf = make([]byte, n)
			} else {
				msgBuf = msgBuf[:n]
			}
			if br.Buffered() < int(n) {
				_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
			}
			if _, err := io.ReadFull(br, msgBuf); err != nil {
				return
			}
			payload = msgBuf
		}
		var msg raftpb.Message
		if err := proto.Unmarshal(payload, &msg); err != nil {
			return
		}
		if cap(msgBuf) > 256*1024 {
			msgBuf = nil
		}
		if rn.stopped.Load() {
			return
		}
		// Drop self-addressed or misrouted frames (e.g. reused peer address after member replacement)
		// before stepping etcd/raft, which panics on From == self.
		if msg.GetFrom() == rn.id || (msg.GetTo() != 0 && msg.GetTo() != rn.id) {
			continue
		}
		ctx, cancel := context.WithTimeout(rn.stopCtx, 2*time.Second)
		stepErr := rn.node.Step(ctx, &msg)
		cancel()
		if n == chunkedFrameMagic && stepErr == nil {
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			_, _ = conn.Write([]byte{1})
		}
	}
}

func (rn *raftNode) handleHashKVFrame(r io.Reader, conn net.Conn) {
	var reqBuf [8]byte
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(r, reqBuf[:]); err != nil {
		return
	}
	rev := int64(binary.BigEndian.Uint64(reqBuf[:]))
	h, hashRev, compactRev, err := rn.server.store.HashKV(rev)
	var resp [21]byte
	if err == nil {
		resp[0] = 1
		binary.BigEndian.PutUint32(resp[1:5], h)
		binary.BigEndian.PutUint64(resp[5:13], uint64(hashRev))
		binary.BigEndian.PutUint64(resp[13:21], uint64(compactRev))
	}
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, _ = conn.Write(resp[:])
}

func (rn *raftNode) queryPeerHashKV(ctx context.Context, addr string, rev int64) (hash uint32, hashRev, compactRev int64, err error) {
	c, err := dialPeerConn(ctx, addr, rn.peerTLS)
	if err != nil {
		return 0, 0, 0, err
	}
	defer c.Close()
	var req [12]byte
	binary.BigEndian.PutUint32(req[0:4], hashKVFrameMagic)
	binary.BigEndian.PutUint64(req[4:12], uint64(rev))
	_ = c.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if _, err := c.Write(req[:]); err != nil {
		return 0, 0, 0, err
	}
	var resp [21]byte
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(c, resp[:]); err != nil {
		return 0, 0, 0, err
	}
	if resp[0] != 1 {
		return 0, 0, 0, fmt.Errorf("peer HashKV(%d) failed", rev)
	}
	return binary.BigEndian.Uint32(resp[1:5]),
		int64(binary.BigEndian.Uint64(resp[5:13])),
		int64(binary.BigEndian.Uint64(resp[13:21])),
		nil
}

func (rn *raftNode) peerAddrs() map[uint64]string {
	rn.sendersMu.RLock()
	defer rn.sendersMu.RUnlock()
	out := make(map[uint64]string, len(rn.senders))
	for id, ps := range rn.senders {
		out[id] = ps.addr
	}
	return out
}

func isPriorityRaftMsg(t raftpb.MessageType) bool {
	switch t {
	case raftpb.MsgHeartbeat, raftpb.MsgHeartbeatResp,
		raftpb.MsgVote, raftpb.MsgVoteResp,
		raftpb.MsgPreVote, raftpb.MsgPreVoteResp,
		raftpb.MsgTimeoutNow,
		raftpb.MsgReadIndex, raftpb.MsgReadIndexResp:
		return true
	default:
		return false
	}
}

func (rn *raftNode) reportUnreachableAsync(to uint64) {
	if rn.stopped.Load() {
		return
	}
	go rn.node.ReportUnreachable(to)
}

func (rn *raftNode) sendMessages(msgs []*raftpb.Message) {
	for _, m := range msgs {
		to := m.GetTo()
		if to == 0 || to == rn.id {
			continue
		}
		rn.sendersMu.RLock()
		ps, ok := rn.senders[to]
		rn.sendersMu.RUnlock()
		if !ok {
			continue
		}
		raw, err := proto.Marshal(m)
		if err != nil {
			continue
		}
		if m.GetType() == raftpb.MsgSnap {
			rn.wg.Add(1)
			go rn.sendSnapshotMsg(to, ps.addr, raw)
			continue
		}
		if isPriorityRaftMsg(m.GetType()) {
			select {
			case ps.prioCh <- raw:
			default:
				rn.reportUnreachableAsync(to)
			}
			continue
		}
		select {
		case ps.ch <- raw:
		default:
			rn.reportUnreachableAsync(to)
		}
	}
}

func (rn *raftNode) sendSnapshotMsg(to uint64, addr string, raw []byte) {
	defer rn.wg.Done()
	if rn.stopped.Load() {
		return
	}
	if int64(len(raw)) > maxChunkedTotal {
		rn.node.ReportSnapshot(to, raft.SnapshotFailure)
		return
	}
	c, err := dialPeerConn(rn.stopCtx, addr, rn.peerTLS)
	if err != nil {
		if !rn.stopped.Load() {
			rn.node.ReportUnreachable(to)
			rn.node.ReportSnapshot(to, raft.SnapshotFailure)
		}
		return
	}
	done := make(chan struct{})
	go func() {
		select {
		case <-rn.stopCh:
			_ = c.Close()
		case <-done:
		}
	}()
	defer func() {
		close(done)
		_ = c.Close()
	}()
	var frame [4]byte
	binary.BigEndian.PutUint32(frame[:], chunkedFrameMagic)
	_ = c.SetWriteDeadline(time.Now().Add(30 * time.Second))
	_, err = c.Write(frame[:])
	for off := 0; err == nil && off < len(raw); off += snapChunkSize {
		end := min(off+snapChunkSize, len(raw))
		binary.BigEndian.PutUint32(frame[:], uint32(end-off))
		_ = c.SetWriteDeadline(time.Now().Add(30 * time.Second))
		if _, err = c.Write(frame[:]); err == nil {
			_, err = c.Write(raw[off:end])
		}
	}
	if err == nil {
		binary.BigEndian.PutUint32(frame[:], 0)
		_ = c.SetWriteDeadline(time.Now().Add(30 * time.Second))
		_, err = c.Write(frame[:])
	}
	if err == nil {
		var ack [1]byte
		_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
		_, err = io.ReadFull(c, ack[:])
		if err == nil && ack[0] != 1 {
			err = io.ErrUnexpectedEOF
		}
	}
	if rn.stopped.Load() {
		return
	}
	if err != nil {
		rn.node.ReportUnreachable(to)
		rn.node.ReportSnapshot(to, raft.SnapshotFailure)
		return
	}
	rn.node.ReportSnapshot(to, raft.SnapshotFinish)
}

func (rn *raftNode) senderLoop(ps *peerSender) {
	defer rn.wg.Done()
	var headers [32][4]byte
	var payloads [32][]byte
	var iov net.Buffers
	for {
		var first []byte
		isPrio := false
		// Prioritize heartbeats/votes/readindex ahead of bulky MsgApp traffic.
		select {
		case <-rn.stopCh:
			return
		case <-ps.stopCh:
			return
		case first = <-ps.prioCh:
			isPrio = true
		default:
			select {
			case <-rn.stopCh:
				return
			case <-ps.stopCh:
				return
			case first = <-ps.prioCh:
				isPrio = true
			case first = <-ps.ch:
			}
		}
		if rn.stopped.Load() {
			return
		}
		payloads[0] = first
		count := 1
		if isPrio {
			// Flush priority control frames immediately without coalescing behind large MsgApp payloads.
		drainPrio:
			for count < len(payloads) {
				select {
				case next := <-ps.prioCh:
					payloads[count] = next
					count++
				default:
					break drainPrio
				}
			}
		} else {
		drainData:
			for count < len(payloads) {
				select {
				case next := <-ps.ch:
					payloads[count] = next
					count++
				default:
					break drainData
				}
			}
		}
		ps.mu.Lock()
		conn := ps.conn
		if conn == nil {
			c, err := dialPeerConn(rn.stopCtx, ps.addr, rn.peerTLS)
			if err != nil {
				ps.mu.Unlock()
				rn.reportUnreachableAsync(ps.id)
				continue
			}
			ps.conn = c
			conn = c
		}
		iov = iov[:0]
		for i := range count {
			binary.BigEndian.PutUint32(headers[i][:], uint32(len(payloads[i])))
			iov = append(iov, headers[i][:], payloads[i])
		}
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		_, err := iov.WriteTo(conn)
		if err != nil {
			_ = conn.Close()
			ps.conn = nil
			ps.mu.Unlock()
			rn.reportUnreachableAsync(ps.id)
			continue
		}
		ps.mu.Unlock()
	}
}

func (rn *raftNode) runLoop() {
	defer rn.wg.Done()
	tick := rn.tickInterval
	if tick <= 0 {
		tick = 100 * time.Millisecond
	}
	tk := time.NewTicker(tick)
	defer tk.Stop()

	for {
		select {
		case <-rn.stopCh:
			return
		case <-rn.applyFatalCh:
			return
		case <-tk.C:
			rn.node.Tick()
		case rd := <-rn.node.Ready():
			if rd.SoftState != nil {
				prevLead := rn.leader.Swap(rd.SoftState.Lead)
				if rd.SoftState.Lead != prevLead {
					rn.leaderChanges.Add(1)
				}
				if rd.SoftState.Lead == rn.id && prevLead != rn.id {
					rn.server.leases.resetExpiries()
				}
			}
			// Safe leader MsgApp/MsgHeartbeat pipelining: when leader has no HardState/Snapshot
			// change, overlap follower MsgApp network+fsync with local leader WAL persistReady.
			// Followers and any HardState/Vote/Snap messages ALWAYS persist strictly before send.
			var afterPersistMsgs []*raftpb.Message
			hardStateUnchanged := raft.IsEmptyHardState(rd.HardState) ||
				(rd.HardState.GetTerm() == rn.savedTerm && rd.HardState.GetVote() == rn.savedVote)
			if len(rd.Messages) > 0 && rn.leader.Load() == rn.id &&
				raft.IsEmptySnap(rd.Snapshot) && hardStateUnchanged {
				var asyncMsgs []*raftpb.Message
				for _, m := range rd.Messages {
					switch m.GetType() {
					case raftpb.MsgApp, raftpb.MsgHeartbeat, raftpb.MsgHeartbeatResp, raftpb.MsgReadIndexResp:
						asyncMsgs = append(asyncMsgs, m)
					default:
						afterPersistMsgs = append(afterPersistMsgs, m)
					}
				}
				if len(asyncMsgs) > 0 {
					rn.sendMessages(asyncMsgs)
				}
			} else {
				afterPersistMsgs = rd.Messages
			}
			// Persist HardState, Entries, and Snapshot durably BEFORE sending remaining messages.
			// Never call Advance() if persistence fails.
			if err := rn.persistReady(rd); err != nil {
				return
			}
			if !raft.IsEmptyHardState(rd.HardState) {
				rn.term.Store(rd.HardState.GetTerm())
				_ = rn.storage.SetHardState(rd.HardState)
			}
			var snapJob *raftpb.Snapshot
			if !raft.IsEmptySnap(rd.Snapshot) {
				snapJob = rd.Snapshot
				metaOnly := &raftpb.Snapshot{
					Metadata: proto.Clone(rd.Snapshot.Metadata).(*raftpb.SnapshotMetadata),
				}
				rn.snapMu.Lock()
				_ = rn.storage.ApplySnapshot(metaOnly)
				rn.snapMu.Unlock()
			}
			if len(rd.Entries) > 0 {
				_ = rn.storage.Append(rd.Entries)
			}
			if len(afterPersistMsgs) > 0 {
				rn.sendMessages(afterPersistMsgs)
			}
			for _, rs := range rd.ReadStates {
				key := string(rs.RequestCtx)
				rn.mu.Lock()
				ch, ok := rn.readWaiters[key]
				if ok {
					delete(rn.readWaiters, key)
				}
				rn.mu.Unlock()
				if ok {
					ch <- rs.Index
				}
			}
			if snapJob != nil || len(rd.CommittedEntries) > 0 {
				var ents []*raftpb.Entry
				if len(rd.CommittedEntries) > 0 {
					ents = append([]*raftpb.Entry(nil), rd.CommittedEntries...)
				}
				rn.enqueueApply(applyJob{snap: snapJob, entries: ents})
			}
			rn.node.Advance()
		}
	}
}

func (rn *raftNode) enqueueApply(job applyJob) {
	rn.applyMu.Lock()
	rn.applyQueue = append(rn.applyQueue, job)
	rn.applyPending.Store(int64(len(rn.applyQueue)))
	rn.applyMu.Unlock()
	select {
	case rn.applyWake <- struct{}{}:
	default:
	}
}

// applyLoop applies committed Raft entries and snapshots off runLoop so MVCC writes,
// compaction, and snapshot restores never starve Raft heartbeats or elections.
func (rn *raftNode) applyLoop() {
	defer rn.wg.Done()
	var batch []applyJob
	var mergedEnts []*raftpb.Entry
	for {
		rn.applyMu.Lock()
		if len(rn.applyQueue) > 0 {
			batch, rn.applyQueue = rn.applyQueue, batch[:0]
			rn.applyPending.Store(0)
		}
		rn.applyMu.Unlock()
		if len(batch) > 0 {
			select {
			case rn.applyDrain <- struct{}{}:
			default:
			}
			mergedEnts = mergedEnts[:0]
			for i, job := range batch {
				batch[i] = applyJob{}
				if job.snap != nil {
					if len(mergedEnts) > 0 {
						if !rn.applyCommittedEntries(mergedEnts) {
							close(rn.applyFatalCh)
							return
						}
						mergedEnts = mergedEnts[:0]
					}
					if !rn.applySnapshot(job.snap) {
						close(rn.applyFatalCh)
						return
					}
				}
				if len(job.entries) > 0 {
					mergedEnts = append(mergedEnts, job.entries...)
				}
			}
			if len(mergedEnts) > 0 {
				if !rn.applyCommittedEntries(mergedEnts) {
					close(rn.applyFatalCh)
					return
				}
				clear(mergedEnts)
				mergedEnts = mergedEnts[:0]
			}
			batch = batch[:0]
			select {
			case <-rn.snapReqCh:
				rn.startFullSnapshotBuild()
			default:
			}
			continue
		}
		select {
		case <-rn.stopCh:
			return
		case <-rn.applyWake:
		case <-rn.snapReqCh:
			rn.startFullSnapshotBuild()
		}
	}
}

func (rn *raftNode) applySnapshot(snap *raftpb.Snapshot) bool {
	rn.snapMu.Lock()
	defer rn.snapMu.Unlock()
	snapIdx := snap.Metadata.GetIndex()
	var appliedBuf [8]byte
	binary.LittleEndian.PutUint64(appliedBuf[:], snapIdx)
	appliedOp := storage.WriteOp{
		Type:  storage.OpPut,
		Key:   keyRaftApplied,
		Value: appliedBuf[:],
	}
	if len(snap.Data) > 0 {
		if err := rn.server.store.RestoreSnapshot(bytes.NewReader(snap.Data), &appliedOp); err != nil {
			return false
		}
		_ = rn.server.leases.reload()
		_ = rn.server.auth.reload()
		_ = rn.server.membership.reload()
		// Replace in-memory alarms with snapshot state; a still-over-quota node re-triggers on its next client write RPC via checkQuota.
		rn.server.loadAlarms()
		for _, m := range rn.server.membership.list() {
			if m.ID != rn.id && len(m.PeerURLs) > 0 {
				rn.addPeer(m.ID, m.PeerURLs[0])
			}
		}
	} else if err := rn.server.backend.Batch([]storage.WriteOp{appliedOp}); err != nil {
		return false
	}
	// Replace on-disk r/snap with metadata-only record and prune stale Raft log entries <= snapIdx.
	var cleanupOps []storage.WriteOp
	metaOnly := &raftpb.Snapshot{Metadata: proto.Clone(snap.Metadata).(*raftpb.SnapshotMetadata)}
	if rawMeta, err := proto.Marshal(metaOnly); err == nil {
		cleanupOps = append(cleanupOps, storage.WriteOp{
			Type:  storage.OpPut,
			Key:   keyRaftSnapshot,
			Value: rawMeta,
		})
	}
	if rn.wal == nil {
		_ = rn.server.backend.Scan(prefixRaftEntry, raftEntryKey(snapIdx+1), 0, func(k, _ []byte) bool {
			cleanupOps = append(cleanupOps, storage.WriteOp{Type: storage.OpDelete, Key: k})
			return true
		})
	}
	if len(cleanupOps) > 0 {
		_ = rn.server.backend.Batch(cleanupOps)
	}
	if rn.wal != nil {
		_ = rn.wal.Compact(metaOnly, snapIdx)
	}
	rn.snapshotIndex.Store(snapIdx)
	rn.compactedIndex.Store(snapIdx)
	rn.snapshotsApplied.Add(1)
	if snap.Metadata.ConfState != nil {
		rn.confState = proto.Clone(snap.Metadata.ConfState).(*raftpb.ConfState)
	}
	if snapIdx > rn.appliedIndex.Load() {
		rn.appliedTerm.Store(snap.Metadata.GetTerm())
		rn.appliedIndex.Store(snapIdx)
		rn.notifyApplied(snapIdx)
	}
	return true
}

// startFullSnapshotBuild materializes a point-in-time MVCC snapshot on demand for a lagging follower.
func (rn *raftNode) startFullSnapshotBuild() {
	idx := rn.appliedIndex.Load()
	if idx == 0 {
		return
	}
	term := rn.appliedTerm.Load()
	if term == 0 {
		if t, err := rn.storage.Term(idx); err == nil {
			term = t
		}
	}
	if !rn.buildingSnap.CompareAndSwap(false, true) {
		return
	}
	var cs *raftpb.ConfState
	if rn.confState != nil {
		cs = proto.Clone(rn.confState).(*raftpb.ConfState)
	}
	if cs == nil || (len(cs.Voters) == 0 && len(cs.VotersOutgoing) == 0) {
		voters, learners := rn.votersAndLearners()
		cs = &raftpb.ConfState{Voters: voters, Learners: learners}
	}
	if snapBe, ok := rn.server.backend.(storage.Snapshotter); ok {
		sh, err := snapBe.NewSnapshot()
		if err != nil {
			rn.buildingSnap.Store(false)
			return
		}
		rn.wg.Add(1)
		go func() {
			defer rn.wg.Done()
			defer rn.buildingSnap.Store(false)
			var buf bytes.Buffer
			err := mvcc.StreamSnapshotHandle(sh, &buf)
			_ = sh.Close()
			if err != nil || rn.stopped.Load() {
				return
			}
			rn.storage.setFullSnapshot(&raftpb.Snapshot{
				Metadata: &raftpb.SnapshotMetadata{
					Index:     proto.Uint64(idx),
					Term:      proto.Uint64(term),
					ConfState: cs,
				},
				Data: buf.Bytes(),
			})
		}()
		return
	}
	defer rn.buildingSnap.Store(false)
	var buf bytes.Buffer
	if err := rn.server.store.SnapshotMVCC(&buf); err != nil {
		return
	}
	rn.storage.setFullSnapshot(&raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(idx),
			Term:      proto.Uint64(term),
			ConfState: cs,
		},
		Data: buf.Bytes(),
	})
}

func (rn *raftNode) maybeCompactLog(appliedIdx uint64) {
	if rn.storage == nil {
		return
	}
	snapIdx := rn.snapshotIndex.Load()
	var byteBudget bool
	switch {
	case RaftCompactInterval > 0 && appliedIdx > snapIdx+RaftCompactInterval:
		byteBudget = false
	case RaftCompactMaxBytes > 0 && rn.storage.memBytes.Load() >= RaftCompactMaxBytes:
		backoff := max(RaftCompactCatchUpEntries/4, 1)
		if last := rn.lastByteCompactIdx.Load(); last > 0 && appliedIdx < last+backoff {
			return
		}
		byteBudget = true
	default:
		return
	}
	if !rn.compacting.CompareAndSwap(false, true) {
		return
	}
	var cs *raftpb.ConfState
	if rn.confState != nil {
		cs = proto.Clone(rn.confState).(*raftpb.ConfState)
	}
	rn.wg.Add(1)
	go func() {
		defer rn.wg.Done()
		defer rn.compacting.Store(false)
		rn.finishCompactLog(appliedIdx, cs, byteBudget)
	}()
}

func (rn *raftNode) finishCompactLog(appliedIdx uint64, cs *raftpb.ConfState, byteBudget bool) {
	rn.snapMu.Lock()
	defer rn.snapMu.Unlock()
	snapIdx := rn.snapshotIndex.Load()
	compIdx := rn.compactedIndex.Load()
	if rn.stopped.Load() || appliedIdx <= snapIdx {
		return
	}
	compactIdx := appliedIdx
	if byteBudget {
		rn.lastByteCompactIdx.Store(appliedIdx)
		maxBudget := RaftCompactMaxBytes
		retainBytes := maxBudget / 2
		compactIdx = rn.storage.byteBudgetCompactIndex(appliedIdx, retainBytes, maxBudget, RaftCompactCatchUpEntries)
		if compactIdx <= compIdx {
			return
		}
		// On the leader, avoid compacting past an active follower's Match when that follower
		// is within 2*RaftCompactCatchUpEntries of appliedIdx; farther-behind or dead peers
		// are excluded so they cannot pin unbounded Raft log memory.
		maxFollowerLag := 2 * RaftCompactCatchUpEntries
		if maxFollowerLag > 0 && rn.leader.Load() == rn.id && !rn.stopped.Load() {
			st := rn.node.Status()
			for id, pr := range st.Progress {
				if id == rn.id || pr.Match == 0 || pr.Match >= compactIdx {
					continue
				}
				if appliedIdx-pr.Match <= maxFollowerLag {
					compactIdx = pr.Match
				}
			}
		}
		if compactIdx <= compIdx {
			return
		}
	}
	// Always create and persist the lightweight metadata snapshot at appliedIdx so its
	// ConfState matches appliedIdx 1:1 on restart (preventing ConfChange replay divergence),
	// while MemoryStorage.Compact(compactIdx) retains the trailing (compactIdx, appliedIdx]
	// suffix in RAM for active followers.
	snap, err := rn.storage.CreateSnapshot(appliedIdx, cs, nil)
	if err != nil {
		return
	}
	rawSnap, err := proto.Marshal(snap)
	if err != nil {
		return
	}
	// Sync r/snap metadata to backend FIRST so all prior NoSync MVCC batches + r/applied <= appliedIdx
	// are durably flushed before any older Raft WAL segments/entries <= appliedIdx are deleted.
	ops := []storage.WriteOp{{
		Type:  storage.OpPut,
		Key:   keyRaftSnapshot,
		Value: rawSnap,
	}}
	if rn.wal == nil {
		endKey := raftEntryKey(appliedIdx + 1)
		_ = rn.server.backend.Scan(prefixRaftEntry, endKey, 0, func(k, _ []byte) bool {
			ops = append(ops, storage.WriteOp{Type: storage.OpDelete, Key: k})
			return true
		})
	}
	if err := rn.server.backend.Batch(ops); err != nil {
		return
	}
	if rn.wal != nil {
		if err := rn.wal.Compact(snap, appliedIdx); err != nil {
			return
		}
	}
	if compactIdx > compIdx {
		if err := rn.storage.Compact(compactIdx); err == nil {
			rn.compactedIndex.Store(compactIdx)
		}
	}
	rn.snapshotIndex.Store(appliedIdx)
}

func (rn *raftNode) notifyApplied(idx uint64) {
	rn.mu.Lock()
	rem := rn.applyWaiters[:0]
	for _, w := range rn.applyWaiters {
		if idx >= w.index {
			close(w.ch)
		} else {
			rem = append(rem, w)
		}
	}
	rn.applyWaiters = rem
	rn.mu.Unlock()
}

func (rn *raftNode) waitApplied(ctx context.Context, idx uint64) error {
	if rn.appliedIndex.Load() >= idx {
		return nil
	}
	ch := make(chan struct{})
	rn.mu.Lock()
	if rn.appliedIndex.Load() >= idx {
		rn.mu.Unlock()
		return nil
	}
	rn.applyWaiters = append(rn.applyWaiters, applyWaiter{index: idx, ch: ch})
	rn.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-rn.stopCh:
		return errors.New("raft stopped")
	}
}

func (rn *raftNode) linearizableRead(ctx context.Context) error {
	rn.readBatchMu.Lock()
	if rn.readStopped {
		rn.readBatchMu.Unlock()
		return errors.New("raft stopped")
	}
	if rn.readInFlight {
		// Coalesce all concurrent readers arriving during an in-flight ReadIndex
		// into one single next wave (strictly linearizable: its ReadIndex starts
		// strictly after all queued callers entered linearizableRead).
		if rn.readNextBatch == nil {
			rn.readNextBatch = &readBatch{done: make(chan struct{})}
		}
		b := rn.readNextBatch
		rn.readBatchMu.Unlock()
		select {
		case <-b.done:
			if b.err != nil {
				return b.err
			}
			return rn.waitApplied(ctx, b.idx)
		case <-ctx.Done():
			return ctx.Err()
		case <-rn.stopCh:
			return errors.New("raft stopped")
		}
	}
	rn.readInFlight = true
	rn.readBatchMu.Unlock()

	idx, err := rn.execReadIndex(ctx)

	// Serve any queued next-wave readers in one ReadIndex before releasing leader baton.
	rn.readBatchMu.Lock()
	next := rn.readNextBatch
	if next == nil || rn.readStopped {
		// After stop, queued readers return on stopCh.
		rn.readNextBatch = nil
		rn.readInFlight = false
		rn.readBatchMu.Unlock()
	} else {
		rn.readNextBatch = nil
		// Add under readBatchMu: stop sets readStopped under it before wg.Wait.
		rn.wg.Add(1)
		rn.readBatchMu.Unlock()

		// Dispatch next wave asynchronously so the current caller returns immediately.
		go func(b *readBatch) {
			defer rn.wg.Done()
			for {
				nIdx, nErr := rn.execReadIndex(rn.stopCtx)
				b.idx, b.err = nIdx, nErr
				close(b.done)
				rn.readBatchMu.Lock()
				b = rn.readNextBatch
				if b == nil {
					rn.readInFlight = false
					rn.readBatchMu.Unlock()
					return
				}
				rn.readNextBatch = nil
				rn.readBatchMu.Unlock()
			}
		}(next)
	}
	if err != nil {
		return err
	}
	return rn.waitApplied(ctx, idx)
}

func (rn *raftNode) execReadIndex(ctx context.Context) (uint64, error) {
	for {
		keyBuf := newRequestID()
		key := string(keyBuf[:])
		ch := make(chan uint64, 1)
		rn.mu.Lock()
		rn.readWaiters[key] = ch
		rn.mu.Unlock()

		if err := rn.node.ReadIndex(ctx, keyBuf[:]); err != nil {
			rn.mu.Lock()
			delete(rn.readWaiters, key)
			rn.mu.Unlock()
			return 0, err
		}
		retry := time.NewTimer(250 * time.Millisecond)
		select {
		case idx := <-ch:
			retry.Stop()
			return idx, nil
		case <-retry.C:
			rn.mu.Lock()
			delete(rn.readWaiters, key)
			rn.mu.Unlock()
		case <-ctx.Done():
			retry.Stop()
			rn.mu.Lock()
			delete(rn.readWaiters, key)
			rn.mu.Unlock()
			return 0, ctx.Err()
		case <-rn.stopCh:
			retry.Stop()
			return 0, errors.New("raft stopped")
		}
	}
}

func (rn *raftNode) proposeLoop() {
	defer rn.wg.Done()
	const maxBatch = 256
	batch := make([]propReq, 0, maxBatch)
	raws := make([][]byte, 0, maxBatch)
	var compBuf []byte
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()

	stopTimer := func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}

	for {
		// Backpressure proposals when applyLoop lags so applyQueue stays bounded without blocking runLoop.
		for rn.applyPending.Load() > 128 {
			select {
			case <-rn.stopCh:
				return
			case <-rn.applyFatalCh:
				return
			case <-rn.applyDrain:
			}
		}
		select {
		case <-rn.stopCh:
			return
		case <-rn.applyFatalCh:
			return
		case first := <-rn.propCh:
			batch = append(batch[:0], first)
			totalBytes := len(first.raw)
			peak := int(rn.propPeak.Load())

			// Persist-aware group commit: if persistReady is currently executing an fsync,
			// coalesce all arriving proposals into one single Raft entry until the fsync finishes
			// (zero added latency since runLoop cannot persist the next entry until then).
			select {
			case <-rn.persistDoneCh:
			default:
			}
			if rn.persisting.Load() && len(batch) < maxBatch && totalBytes < 2<<20 {
				timer.Reset(15 * time.Millisecond)
			waitPersist:
				for len(batch) < maxBatch && totalBytes < 2<<20 {
					select {
					case next := <-rn.propCh:
						batch = append(batch, next)
						totalBytes += len(next.raw)
					case <-rn.persistDoneCh:
						break waitPersist
					case <-timer.C:
						break waitPersist
					case <-rn.stopCh:
						return
					}
				}
				stopTimer()
			} else if peak >= 2 && totalBytes < 2<<20 {
				target := min(peak, maxBatch)
				if len(batch) < target {
					waitWin := 250 * time.Microsecond
					if peak >= 8 {
						waitWin = 1000 * time.Microsecond
					}
					timer.Reset(waitWin)
				collect:
					for len(batch) < target && totalBytes < 2<<20 {
						select {
						case next := <-rn.propCh:
							batch = append(batch, next)
							totalBytes += len(next.raw)
						case <-timer.C:
							break collect
						case <-rn.stopCh:
							return
						}
					}
					stopTimer()
				}
			}
			// Non-blocking drain of any remaining immediately ready proposals.
		drain:
			for len(batch) < maxBatch && totalBytes < 2<<20 {
				select {
				case next := <-rn.propCh:
					batch = append(batch, next)
					totalBytes += len(next.raw)
				default:
					break drain
				}
			}
			n := len(batch)
			if n > peak {
				rn.propPeak.Store(int32(n))
			} else if n <= 1 {
				rn.propPeak.Store(1)
			} else {
				rn.propPeak.Store(int32((3*peak + n) / 4))
			}

			var payload []byte
			if n == 1 {
				payload = batch[0].raw
			} else {
				raws = raws[:0]
				for _, p := range batch {
					raws = append(raws, p.raw)
				}
				payload = encodeRaftBatch(raws)
			}
			// Compress Raft log entry payloads >= 512B with Snappy when >=12.5% smaller,
			// cutting peer network bandwidth and Raft WAL write amplification on large batches/Pods.
			if len(payload) >= 512 {
				need := 1 + snappy.MaxEncodedLen(len(payload))
				if cap(compBuf) < need {
					compBuf = make([]byte, need)
				}
				encoded := snappy.Encode(compBuf[1:need], payload)
				if 1+len(encoded) < len(payload)-len(payload)/8 {
					out := make([]byte, 1+len(encoded))
					out[0] = raftCmdSnappyMagic
					copy(out[1:], encoded)
					payload = out
				}
				if cap(compBuf) > 4<<20 {
					compBuf = nil
				}
			}
			err := rn.node.Propose(rn.stopCtx, payload)
			for _, p := range batch {
				p.err <- err
			}
		}
	}
}

func (rn *raftNode) propose(ctx context.Context, kind raftOpKind, payload []byte) (applyResult, error) {
	id := newRequestID()
	var raw []byte
	switch kind {
	case raftOpLeaseRenew, raftOpAuth, raftOpCluster:
		// JSON payloads cannot carry protobuf fields. The original JSON
		// envelope permits adding a token without modifying their contents.
		var err error
		raw, err = json.Marshal(raftCommand{Request: id, Kind: kind, Payload: payload})
		if err != nil {
			return applyResult{}, err
		}
	default:
		raw = encodeRaftCommand(id, kind, payload)
	}
	ch := make(chan applyResult, 1)
	rn.mu.Lock()
	rn.pending[id] = ch
	rn.mu.Unlock()
	defer func() {
		rn.mu.Lock()
		delete(rn.pending, id)
		rn.mu.Unlock()
	}()
	if kind == raftOpPut || kind == raftOpDeleteRange || kind == raftOpTxn {
		errCh := make(chan error, 1)
		select {
		case rn.propCh <- propReq{raw: raw, err: errCh}:
		case <-ctx.Done():
			return applyResult{}, ctx.Err()
		case <-rn.stopCh:
			return applyResult{}, errors.New("raft stopped")
		}
		select {
		case err := <-errCh:
			if err != nil {
				return applyResult{}, err
			}
		case <-ctx.Done():
			return applyResult{}, ctx.Err()
		case <-rn.stopCh:
			return applyResult{}, errors.New("raft stopped")
		}
	} else {
		if err := rn.node.Propose(ctx, raw); err != nil {
			return applyResult{}, err
		}
	}
	select {
	case res := <-ch:
		return res, res.err
	case <-ctx.Done():
		return applyResult{}, ctx.Err()
	case <-rn.stopCh:
		return applyResult{}, errors.New("raft stopped")
	}
}

func (rn *raftNode) proposeConfChange(ctx context.Context, ccType raftpb.ConfChangeType, cmd clusterCommand) (applyResult, error) {
	rn.confChangeMu.Lock()
	defer rn.confChangeMu.Unlock()
	if cmd.Op == "add" && rn.server.membership.findByPeerURLs(cmd.PeerURLs) != nil {
		return applyResult{}, rpctypes.ErrPeerURLExist
	}
	id := newRequestID()
	cmd.Request = id
	ctxData, err := json.Marshal(cmd)
	if err != nil {
		return applyResult{}, err
	}
	cc := &raftpb.ConfChange{
		Type:    ccType.Enum(),
		NodeId:  proto.Uint64(cmd.ID),
		Context: ctxData,
	}
	ch := make(chan applyResult, 1)
	rn.mu.Lock()
	rn.pending[id] = ch
	rn.mu.Unlock()
	defer func() {
		rn.mu.Lock()
		delete(rn.pending, id)
		rn.mu.Unlock()
	}()
	if err := rn.node.ProposeConfChange(ctx, cc); err != nil {
		return applyResult{}, err
	}
	select {
	case res := <-ch:
		return res, res.err
	case <-ctx.Done():
		return applyResult{}, ctx.Err()
	case <-rn.stopCh:
		return applyResult{}, errors.New("raft stopped")
	}
}

func (rn *raftNode) votersAndLearners() (voters []uint64, learners []uint64) {
	st := rn.node.Status()
	for id := range st.Config.Voters.IDs() {
		voters = append(voters, id)
	}
	for id := range st.Config.Learners {
		learners = append(learners, id)
	}
	sort.Slice(voters, func(i, j int) bool { return voters[i] < voters[j] })
	sort.Slice(learners, func(i, j int) bool { return learners[i] < learners[j] })
	return voters, learners
}

type kvBatchItem struct {
	id requestID
}

func (rn *raftNode) applyCommittedEntries(entries []*raftpb.Entry) bool {
	if len(entries) == 0 {
		return true
	}
	var kvItems []kvBatchItem
	var kvOps []mvcc.BatchOp
	var kvLastIdx uint64
	var kvLastTerm uint64

	flushKV := func(persistApplied bool) bool {
		if len(kvItems) == 0 {
			return true
		}
		var extraOps []storage.WriteOp
		var appliedBuf [8]byte
		if persistApplied {
			binary.LittleEndian.PutUint64(appliedBuf[:], kvLastIdx)
			extraOps = []storage.WriteOp{{
				Type:  storage.OpPut,
				Key:   keyRaftApplied,
				Value: appliedBuf[:],
			}}
		}
		results, batchErr := rn.server.store.ApplyBatch(kvOps, extraOps...)
		rn.mu.Lock()
		for i, item := range kvItems {
			if ch, ok := rn.pending[item.id]; ok {
				delete(rn.pending, item.id)
				ch <- applyResult{resp: results[i].Resp, rev: results[i].Rev, err: results[i].Err}
			}
		}
		rn.mu.Unlock()
		if batchErr != nil {
			return false
		}
		if persistApplied && kvLastIdx > rn.appliedIndex.Load() {
			rn.appliedTerm.Store(kvLastTerm)
			rn.appliedIndex.Store(kvLastIdx)
			rn.notifyApplied(kvLastIdx)
			rn.maybeCompactLog(kvLastIdx)
		}
		kvItems = kvItems[:0]
		kvOps = kvOps[:0]
		kvLastIdx = 0
		kvLastTerm = 0
		return true
	}

	for _, ent := range entries {
		idx := ent.GetIndex()
		term := ent.GetTerm()
		data := ent.Data
		if ent.GetType() == raftpb.EntryNormal && len(data) > 0 {
			if data[0] == raftCmdSnappyMagic {
				dec, derr := snappy.Decode(nil, data[1:])
				if derr != nil {
					return false
				}
				data = dec
			}
			if len(data) > 0 && data[0] == raftCmdBatchMagic {
				if !rn.applyBatchedEntry(data[1:], idx, term, &kvItems, &kvOps, &kvLastIdx, &kvLastTerm, flushKV) {
					return false
				}
				continue
			}
			if rn.tryQueueKV(data, idx, term, &kvItems, &kvOps, &kvLastIdx, &kvLastTerm) {
				continue
			}
		}
		if !flushKV(true) {
			return false
		}
		var appliedBuf [8]byte
		binary.LittleEndian.PutUint64(appliedBuf[:], idx)
		appliedOp := storage.WriteOp{
			Type:  storage.OpPut,
			Key:   keyRaftApplied,
			Value: appliedBuf[:],
		}
		switch ent.GetType() {
		case raftpb.EntryNormal:
			if len(data) > 0 {
				if !rn.applyEntry(data, &appliedOp) {
					return false
				}
			} else if err := batchNoSync(rn.server.backend, []storage.WriteOp{appliedOp}); err != nil {
				return false
			}
		case raftpb.EntryConfChange:
			var cc raftpb.ConfChange
			if proto.Unmarshal(ent.Data, &cc) == nil {
				if len(cc.Context) > 0 {
					var cmd clusterCommand
					var res applyResult
					if err := json.Unmarshal(cc.Context, &cmd); err != nil {
						res.err = err
					} else {
						mem, err := rn.server.membership.apply(cmd, &appliedOp)
						res.resp, res.rev, res.err = mem, rn.server.store.Rev(), err
					}
					if res.err == nil {
						if cs := rn.node.ApplyConfChange(&cc); cs != nil {
							rn.confState = proto.Clone(cs).(*raftpb.ConfState)
						}
						switch cmd.Op {
						case "add":
							if len(cmd.PeerURLs) > 0 {
								rn.addPeer(cmd.ID, cmd.PeerURLs[0])
							}
						case "remove":
							rn.removePeer(cmd.ID)
						}
					} else if !mvcc.IsBackendError(res.err) {
						// Clear etcd/raft pendingConfIndex without mutating ConfState on rejected ConfChange.
						if cs := rn.node.ApplyConfChange(&raftpb.ConfChange{}); cs != nil {
							rn.confState = proto.Clone(cs).(*raftpb.ConfState)
						}
					}
					rn.mu.Lock()
					ch, ok := rn.pending[cmd.Request]
					if ok {
						delete(rn.pending, cmd.Request)
					}
					rn.mu.Unlock()
					if ok {
						ch <- res
					}
					if mvcc.IsBackendError(res.err) {
						return false
					}
					break
				}
				if cs := rn.node.ApplyConfChange(&cc); cs != nil {
					rn.confState = proto.Clone(cs).(*raftpb.ConfState)
				}
			}
			if err := rn.server.backend.Batch([]storage.WriteOp{appliedOp}); err != nil {
				return false
			}
		default:
		}
		if idx > rn.appliedIndex.Load() {
			rn.appliedTerm.Store(term)
			rn.appliedIndex.Store(idx)
			rn.notifyApplied(idx)
			rn.maybeCompactLog(idx)
		}
	}
	return flushKV(true)
}

func (rn *raftNode) tryQueueKV(data []byte, idx, term uint64, kvItems *[]kvBatchItem, kvOps *[]mvcc.BatchOp, kvLastIdx, kvLastTerm *uint64) bool {
	cmd, err := decodeRaftCommand(data)
	if err != nil {
		return false
	}
	switch cmd.Kind {
	case raftOpPut:
		var req pb.PutRequest
		if wire.Unmarshal(cmd.Payload, &req) == nil {
			*kvItems = append(*kvItems, kvBatchItem{id: cmd.Request})
			*kvOps = append(*kvOps, mvcc.BatchOp{Put: &req})
			*kvLastIdx = idx
			*kvLastTerm = term
			return true
		}
	case raftOpDeleteRange:
		var req pb.DeleteRangeRequest
		if wire.Unmarshal(cmd.Payload, &req) == nil {
			*kvItems = append(*kvItems, kvBatchItem{id: cmd.Request})
			*kvOps = append(*kvOps, mvcc.BatchOp{Delete: &req})
			*kvLastIdx = idx
			*kvLastTerm = term
			return true
		}
	case raftOpTxn:
		var req pb.TxnRequest
		if wire.Unmarshal(cmd.Payload, &req) == nil {
			*kvItems = append(*kvItems, kvBatchItem{id: cmd.Request})
			*kvOps = append(*kvOps, mvcc.BatchOp{Txn: &req})
			*kvLastIdx = idx
			*kvLastTerm = term
			return true
		}
	default:
	}
	return false
}

func (rn *raftNode) applyBatchedEntry(body []byte, idx, term uint64, kvItems *[]kvBatchItem, kvOps *[]mvcc.BatchOp, kvLastIdx, kvLastTerm *uint64, flushKV func(persistApplied bool) bool) bool {
	// Collect sub-commands first so we know which one is final for r/applied durability.
	var subs [][]byte
	for off := 0; off+4 <= len(body); {
		n := int(binary.BigEndian.Uint32(body[off : off+4]))
		off += 4
		if off+n > len(body) {
			break
		}
		subs = append(subs, body[off:off+n])
		off += n
	}
	var appliedBuf [8]byte
	binary.LittleEndian.PutUint64(appliedBuf[:], idx)
	appliedOp := storage.WriteOp{
		Type:  storage.OpPut,
		Key:   keyRaftApplied,
		Value: appliedBuf[:],
	}
	appliedFinalNonKV := false
	for i, sub := range subs {
		isLast := i == len(subs)-1
		if rn.tryQueueKV(sub, idx, term, kvItems, kvOps, kvLastIdx, kvLastTerm) {
			continue
		}
		// Flush prior KV sub-commands WITHOUT advancing r/applied to idx yet!
		if !flushKV(false) {
			return false
		}
		var op *storage.WriteOp
		if isLast {
			op = &appliedOp
		}
		if !rn.applyEntry(sub, op) {
			return false
		}
		if isLast {
			appliedFinalNonKV = true
		}
	}
	if appliedFinalNonKV && len(*kvItems) == 0 && idx > rn.appliedIndex.Load() {
		rn.appliedTerm.Store(term)
		rn.appliedIndex.Store(idx)
		rn.notifyApplied(idx)
		rn.maybeCompactLog(idx)
	}
	return true
}

func (rn *raftNode) applyEntry(data []byte, appliedOp *storage.WriteOp) bool {
	cmd, err := decodeRaftCommand(data)
	if err != nil {
		return false
	}
	var res applyResult
	switch cmd.Kind {
	case raftOpPut:
		var req pb.PutRequest
		if err := wire.Unmarshal(cmd.Payload, &req); err != nil {
			res.err = err
		} else {
			res.resp, res.rev, res.err = rn.server.store.PutWithOp(&req, appliedOp)
		}
	case raftOpDeleteRange:
		var req pb.DeleteRangeRequest
		if err := wire.Unmarshal(cmd.Payload, &req); err != nil {
			res.err = err
		} else {
			res.resp, res.rev, res.err = rn.server.store.DeleteRangeWithOp(&req, appliedOp)
		}
	case raftOpTxn:
		var req pb.TxnRequest
		if err := wire.Unmarshal(cmd.Payload, &req); err != nil {
			res.err = err
		} else {
			res.resp, res.rev, res.err = rn.server.store.TxnWithOp(&req, appliedOp)
		}
	case raftOpCompact:
		var req pb.CompactionRequest
		if err := wire.Unmarshal(cmd.Payload, &req); err != nil {
			res.err = err
		} else {
			res.rev, res.err = rn.server.store.CompactWithOp(req.Revision, appliedOp)
		}
	case raftOpLeaseGrant:
		var req pb.LeaseGrantRequest
		if err := wire.Unmarshal(cmd.Payload, &req); err != nil {
			res.err = err
		} else {
			rec, err := rn.server.leases.grant(req.ID, req.TTL, appliedOp)
			res.resp, res.rev, res.err = rec, rn.server.store.Rev(), err
		}
	case raftOpLeaseRevoke:
		var req pb.LeaseRevokeRequest
		if err := wire.Unmarshal(cmd.Payload, &req); err != nil {
			res.err = err
		} else {
			res.rev, res.err = rn.server.leases.revoke(req.ID, appliedOp)
		}
	case raftOpLeaseRenew:
		var ids []int64
		if err := json.Unmarshal(cmd.Payload, &ids); err != nil {
			res.err = err
		} else {
			ttls, err := rn.server.leases.renewBatch(ids, appliedOp)
			res.resp, res.rev, res.err = ttls, rn.server.store.Rev(), err
		}
	case raftOpAuth:
		var ac authCommand
		if err := json.Unmarshal(cmd.Payload, &ac); err != nil {
			res.err = err
		} else {
			res.rev, res.err = rn.server.store.Rev(), rn.server.auth.apply(ac, appliedOp)
		}
	case raftOpCluster:
		var cc clusterCommand
		if err := json.Unmarshal(cmd.Payload, &cc); err != nil {
			res.err = err
		} else {
			mem, err := rn.server.membership.apply(cc, appliedOp)
			res.resp, res.rev, res.err = mem, rn.server.store.Rev(), err
			if err == nil && cc.Op == "update" && len(cc.PeerURLs) > 0 {
				rn.addPeer(cc.ID, cc.PeerURLs[0])
			}
		}
	}

	rn.mu.Lock()
	ch, ok := rn.pending[cmd.Request]
	if ok {
		delete(rn.pending, cmd.Request)
	}
	rn.mu.Unlock()
	if ok {
		ch <- res
	}
	return !mvcc.IsBackendError(res.err)
}

func (rn *raftNode) transferLeadership(ctx context.Context, targetID uint64) error {
	lead := rn.leader.Load()
	if lead == 0 {
		return errors.New("no current leader")
	}
	rn.node.TransferLeadership(ctx, lead, targetID)
	return nil
}

type discardRaftLogger struct{}

func (*discardRaftLogger) Debug(...any)              {}
func (*discardRaftLogger) Debugf(string, ...any)     {}
func (*discardRaftLogger) Error(...any)              {}
func (*discardRaftLogger) Errorf(string, ...any)     {}
func (*discardRaftLogger) Info(...any)               {}
func (*discardRaftLogger) Infof(string, ...any)      {}
func (*discardRaftLogger) Warning(...any)            {}
func (*discardRaftLogger) Warningf(string, ...any)   {}
func (*discardRaftLogger) Fatal(v ...any)            { panic(fmt.Sprint(v...)) }
func (*discardRaftLogger) Fatalf(f string, v ...any) { panic(fmt.Sprintf(f, v...)) }
func (*discardRaftLogger) Panic(v ...any)            { panic(fmt.Sprint(v...)) }
func (*discardRaftLogger) Panicf(f string, v ...any) { panic(fmt.Sprintf(f, v...)) }
