package server

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/cockroachdb/pebble/vfs"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	walRecHardState byte = 1
	walRecEntry     byte = 2
	walRecSnapshot  byte = 3 // incoming MsgSnap: replaces entire prior log (matches MemoryStorage.ApplySnapshot)
	walRecCompact   byte = 4 // local log compaction: trims only entries <= snapIdx, keeping suffix > snapIdx
	walRecReady     byte = 5 // atomic Ready bundle containing [1B type][4B len][payload]... under one outer CRC32C

	walMaxSegmentBytes = 16 << 20
	walHeaderBytes     = 8 // 4B payload len (incl. 1B type) + 4B CRC32C
)

var walCRC32Table = crc32.MakeTable(crc32.Castagnoli)

type walSegMeta struct {
	seq      uint64
	path     string
	maxIndex uint64
}

// raftWAL is a dedicated append-only, CRC32C-framed sequential WAL for Raft
// HardState, Entries, and Snapshot metadata. Keeping the Raft WAL outside Pebble
// isolates Raft fsync latency from LSM memtable flushes, L0 compactions, and tombstones.
type walFile interface {
	io.Reader
	io.WriterAt
	Sync() error
	Close() error
}

type raftWAL struct {
	mu      sync.Mutex
	dir     string
	fs      vfs.FS // nil uses real OS filesystem (*os.File with sparse Truncate prealloc)
	curSeq  uint64
	curFile walFile
	curSize int64
	curMax  uint64
	lastHS  *raftpb.HardState
	segs    []walSegMeta
	buf     []byte
	closed  bool
}

type walReplay struct {
	hardState *raftpb.HardState
	snapshot  *raftpb.Snapshot
	entries   []*raftpb.Entry
	hasState  bool
}

func openRaftWAL(dir string) (*raftWAL, walReplay, error) {
	return openRaftWALWithFS(dir, nil)
}

func syncDir(fs vfs.FS, dir string) error {
	if fs != nil {
		df, err := fs.OpenDir(dir)
		if err != nil {
			return err
		}
		syncErr := df.Sync()
		_ = df.Close()
		return syncErr
	}
	df, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := df.Sync()
	_ = df.Close()
	return syncErr
}

func openRaftWALWithFS(dir string, fs vfs.FS) (*raftWAL, walReplay, error) {
	if fs != nil {
		if err := fs.MkdirAll(dir, 0o750); err != nil {
			return nil, walReplay{}, fmt.Errorf("raftwal mkdir: %w", err)
		}
		// Sync newly created directory and its parent chain so the raft-wal entry survives power loss.
		for cur := filepath.Clean(dir); ; {
			parent := filepath.Dir(cur)
			_ = syncDir(fs, parent)
			if parent == cur {
				break
			}
			cur = parent
		}
	} else {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return nil, walReplay{}, fmt.Errorf("raftwal mkdir: %w", err)
		}
		parent := filepath.Dir(filepath.Clean(dir))
		_ = syncDir(nil, parent)
		if grand := filepath.Dir(parent); grand != parent {
			_ = syncDir(nil, grand)
		}
	}
	var names []string
	if fs != nil {
		list, err := fs.List(dir)
		if err != nil {
			return nil, walReplay{}, fmt.Errorf("raftwal list: %w", err)
		}
		names = list
	} else {
		dirEntries, err := os.ReadDir(dir)
		if err != nil {
			return nil, walReplay{}, fmt.Errorf("raftwal readdir: %w", err)
		}
		for _, de := range dirEntries {
			if !de.IsDir() {
				names = append(names, de.Name())
			}
		}
	}
	var seqs []uint64
	for _, name := range names {
		if !strings.HasSuffix(name, ".wal") {
			continue
		}
		numStr := strings.TrimSuffix(name, ".wal")
		seq, perr := strconv.ParseUint(numStr, 10, 64)
		if perr == nil && seq > 0 {
			seqs = append(seqs, seq)
		}
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })

	w := &raftWAL{
		dir: dir,
		fs:  fs,
		buf: make([]byte, 0, 64*1024),
	}
	var rep walReplay
	entByIdx := make(map[uint64]*raftpb.Entry)
	var snapIdx uint64

	for i, seq := range seqs {
		p := w.segPath(seq)
		isLast := i == len(seqs)-1
		maxIdx, sz, rerr := w.replaySegment(p, isLast, &rep, entByIdx, &snapIdx)
		if rerr != nil {
			return nil, walReplay{}, rerr
		}
		w.segs = append(w.segs, walSegMeta{seq: seq, path: p, maxIndex: maxIdx})
		if isLast {
			w.curSeq = seq
			w.curMax = maxIdx
			w.curSize = sz
		}
	}
	if rep.hardState != nil {
		w.lastHS = proto.Clone(rep.hardState).(*raftpb.HardState)
	}
	if len(entByIdx) > 0 {
		idxs := make([]uint64, 0, len(entByIdx))
		for idx := range entByIdx {
			if idx > snapIdx {
				idxs = append(idxs, idx)
			}
		}
		sort.Slice(idxs, func(i, j int) bool { return idxs[i] < idxs[j] })
		rep.entries = make([]*raftpb.Entry, 0, len(idxs))
		for _, idx := range idxs {
			rep.entries = append(rep.entries, entByIdx[idx])
		}
		if len(rep.entries) > 0 {
			rep.hasState = true
		}
	}

	if w.curSeq == 0 {
		if err := w.openNewSegmentLocked(); err != nil {
			return nil, walReplay{}, err
		}
	} else {
		f, err := w.openFileRW(w.segPath(w.curSeq), false)
		if err != nil {
			return nil, walReplay{}, err
		}
		if w.curSize < walMaxSegmentBytes {
			if tr, ok := f.(interface{ Truncate(int64) error }); ok {
				if terr := tr.Truncate(walMaxSegmentBytes); terr == nil {
					_ = f.Sync()
				}
			}
		}
		w.curFile = f
	}
	return w, rep, nil
}

func (w *raftWAL) openFileRW(path string, create bool) (walFile, error) {
	if w.fs != nil {
		return w.fs.OpenReadWrite(path)
	}
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE
	}
	return os.OpenFile(path, flags, 0o600)
}

func truncateOrZero(f walFile, validOff int64) error {
	if tr, ok := f.(interface{ Truncate(int64) error }); ok {
		return tr.Truncate(validOff)
	}
	if st, ok := f.(interface{ Stat() (os.FileInfo, error) }); ok {
		info, err := st.Stat()
		if err != nil {
			return err
		}
		if rem := info.Size() - validOff; rem > 0 {
			_, err = f.WriteAt(make([]byte, rem), validOff)
			return err
		}
	}
	return nil
}

func (w *raftWAL) segPath(seq uint64) string {
	return filepath.Join(w.dir, fmt.Sprintf("%016d.wal", seq))
}

func (w *raftWAL) replaySegment(path string, allowTruncate bool, rep *walReplay, entByIdx map[uint64]*raftpb.Entry, snapIdx *uint64) (uint64, int64, error) {
	f, err := w.openFileRW(path, false)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()

	var hdr [walHeaderBytes]byte
	var validOff int64
	var maxIdx uint64

	for {
		_, rerr := io.ReadFull(f, hdr[:])
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			if allowTruncate && errors.Is(rerr, io.ErrUnexpectedEOF) {
				if terr := truncateOrZero(f, validOff); terr != nil {
					return 0, 0, terr
				}
				break
			}
			return 0, 0, fmt.Errorf("raftwal read hdr %s: %w", path, rerr)
		}
		recLen := binary.LittleEndian.Uint32(hdr[0:4])
		wantCRC := binary.LittleEndian.Uint32(hdr[4:8])
		if recLen == 0 && wantCRC == 0 {
			// Verify the rest of the preallocated segment is all zero; fail loudly if any
			// non-zero bytes follow a zero header (zeroed hole / out-of-order write corruption)
			// instead of silently dropping valid records after the hole.
			if zerr := verifyAllZeroTail(f, path, validOff); zerr != nil {
				return 0, 0, zerr
			}
			break
		}
		if recLen < 1 || recLen > uint32(maxChunkedTotal) {
			if allowTruncate {
				if terr := truncateOrZero(f, validOff); terr != nil {
					return 0, 0, terr
				}
				_ = f.Sync()
				break
			}
			return 0, 0, fmt.Errorf("raftwal invalid record length %d in %s", recLen, path)
		}
		body := make([]byte, recLen)
		if _, rerr = io.ReadFull(f, body); rerr != nil {
			if allowTruncate && (errors.Is(rerr, io.EOF) || errors.Is(rerr, io.ErrUnexpectedEOF)) {
				if terr := truncateOrZero(f, validOff); terr != nil {
					return 0, 0, terr
				}
				_ = f.Sync()
				break
			}
			return 0, 0, fmt.Errorf("raftwal read body %s: %w", path, rerr)
		}
		if crc32.Checksum(body, walCRC32Table) != wantCRC {
			if allowTruncate {
				if terr := truncateOrZero(f, validOff); terr != nil {
					return 0, 0, terr
				}
				_ = f.Sync()
				break
			}
			return 0, 0, fmt.Errorf("raftwal crc mismatch in %s at %d", path, validOff)
		}
		validOff += walHeaderBytes + int64(recLen)

		recType := body[0]
		payload := body[1:]
		if recType == walRecReady {
			off := 0
			for off+5 <= len(payload) {
				subType := payload[off]
				subLen := int(binary.LittleEndian.Uint32(payload[off+1 : off+5]))
				off += 5
				if off+subLen > len(payload) {
					return 0, 0, fmt.Errorf("raftwal truncated sub-record in %s", path)
				}
				if err := applyWALRecord(subType, payload[off:off+subLen], rep, entByIdx, snapIdx, &maxIdx); err != nil {
					return 0, 0, err
				}
				off += subLen
			}
			continue
		}
		if err := applyWALRecord(recType, payload, rep, entByIdx, snapIdx, &maxIdx); err != nil {
			return 0, 0, err
		}
	}
	return maxIdx, validOff, nil
}

func verifyAllZeroTail(r io.Reader, path string, zeroHdrOff int64) error {
	var buf [32 * 1024]byte
	for {
		n, err := r.Read(buf[:])
		for i := range n {
			if buf[i] != 0 {
				return fmt.Errorf("raftwal corruption: non-zero byte after zero header in %s (header at %d)", path, zeroHdrOff)
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("raftwal verify zero tail %s: %w", path, err)
		}
	}
}

func applyWALRecord(recType byte, payload []byte, rep *walReplay, entByIdx map[uint64]*raftpb.Entry, snapIdx, maxIdx *uint64) error {
	switch recType {
	case walRecHardState:
		var hs raftpb.HardState
		if err := proto.Unmarshal(payload, &hs); err != nil {
			return err
		}
		rep.hardState = &hs
		rep.hasState = true
	case walRecEntry:
		var ent raftpb.Entry
		if err := proto.Unmarshal(payload, &ent); err != nil {
			return err
		}
		idx := ent.GetIndex()
		// Handle Raft log overwrite on term change: discard any higher-index entries from older term.
		if prev, ok := entByIdx[idx]; ok && prev.GetTerm() != ent.GetTerm() {
			for k := range entByIdx {
				if k >= idx {
					delete(entByIdx, k)
				}
			}
			*maxIdx = idx
		}
		if idx > *maxIdx {
			*maxIdx = idx
		}
		entByIdx[idx] = &ent
		rep.hasState = true
	case walRecSnapshot:
		var snap raftpb.Snapshot
		if err := proto.Unmarshal(payload, &snap); err != nil {
			return err
		}
		si := snap.Metadata.GetIndex()
		if si >= *snapIdx {
			*snapIdx = si
			rep.snapshot = &snap
			// Incoming MsgSnap replaces the entire log (matching raft.MemoryStorage.ApplySnapshot),
			// discarding any stale uncommitted suffix > si before subsequent Ready entries replay.
			clear(entByIdx)
			*maxIdx = si
		}
		rep.hasState = true
	case walRecCompact:
		var snap raftpb.Snapshot
		if err := proto.Unmarshal(payload, &snap); err != nil {
			return err
		}
		si := snap.Metadata.GetIndex()
		if si >= *snapIdx {
			*snapIdx = si
			rep.snapshot = &snap
			if si > *maxIdx {
				*maxIdx = si
			}
			for k := range entByIdx {
				if k <= si {
					delete(entByIdx, k)
				}
			}
		}
		rep.hasState = true
	}
	return nil
}

func (w *raftWAL) openNewSegmentLocked() error {
	if w.curFile != nil {
		if err := w.curFile.Sync(); err != nil {
			return err
		}
		if len(w.segs) > 0 {
			w.segs[len(w.segs)-1].maxIndex = w.curMax
		}
		if err := w.curFile.Close(); err != nil {
			return err
		}
		w.curFile = nil
	}
	w.curSeq++
	p := w.segPath(w.curSeq)
	f, err := w.openFileRW(p, true)
	if err != nil {
		return err
	}
	// Preallocate logical file size once on OS files so subsequent WriteAt + Sync calls avoid
	// per-fsync filesystem inode-size metadata journal updates (~1.7x faster F_FULLFSYNC).
	if tr, ok := f.(interface{ Truncate(int64) error }); ok {
		if err := tr.Truncate(walMaxSegmentBytes); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if w.fs != nil {
		df, err := w.fs.OpenDir(w.dir)
		if err != nil {
			_ = f.Close()
			return err
		}
		syncErr := df.Sync()
		_ = df.Close()
		if syncErr != nil {
			_ = f.Close()
			return syncErr
		}
	} else {
		df, err := os.Open(w.dir)
		if err != nil {
			_ = f.Close()
			return err
		}
		syncErr := df.Sync()
		_ = df.Close()
		if syncErr != nil {
			_ = f.Close()
			return syncErr
		}
	}
	w.curFile = f
	w.curSize = 0
	w.curMax = 0
	w.segs = append(w.segs, walSegMeta{seq: w.curSeq, path: p})
	return nil
}

func appendWALSubRecord(buf []byte, subType byte, payload []byte) []byte {
	var hdr [5]byte
	hdr[0] = subType
	binary.LittleEndian.PutUint32(hdr[1:5], uint32(len(payload)))
	buf = append(buf, hdr[:]...)
	return append(buf, payload...)
}

func finalizeReadyFrame(buf []byte) []byte {
	recLen := len(buf) - walHeaderBytes
	crc := crc32.Checksum(buf[walHeaderBytes:], walCRC32Table)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(recLen))
	binary.LittleEndian.PutUint32(buf[4:8], crc)
	return buf
}

// Save writes snapshot, entries, and hardState as ONE atomic CRC32C-framed walRecReady record,
// calling f.Sync() when syncWrite is true so a crash never splits Snapshot/Entries/HardState.
func (w *raftWAL) Save(snap *raftpb.Snapshot, entries []*raftpb.Entry, hs *raftpb.HardState, syncWrite bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errors.New("raftwal closed")
	}
	w.buf = append(w.buf[:0], 0, 0, 0, 0, 0, 0, 0, 0, walRecReady)
	hasSub := false
	var maxIdx uint64
	if snap != nil && snap.Metadata != nil && snap.Metadata.GetIndex() > 0 {
		raw, err := proto.Marshal(snap)
		if err != nil {
			return err
		}
		w.buf = appendWALSubRecord(w.buf, walRecSnapshot, raw)
		hasSub = true
		if si := snap.Metadata.GetIndex(); si > maxIdx {
			maxIdx = si
		}
	}
	for _, ent := range entries {
		raw, err := proto.Marshal(ent)
		if err != nil {
			return err
		}
		w.buf = appendWALSubRecord(w.buf, walRecEntry, raw)
		hasSub = true
		if ei := ent.GetIndex(); ei > maxIdx {
			maxIdx = ei
		}
	}
	if hs != nil && (hs.GetTerm() != 0 || hs.GetVote() != 0 || hs.GetCommit() != 0) {
		raw, err := proto.Marshal(hs)
		if err != nil {
			return err
		}
		w.buf = appendWALSubRecord(w.buf, walRecHardState, raw)
		hasSub = true
		w.lastHS = proto.Clone(hs).(*raftpb.HardState)
	}
	if !hasSub {
		return nil
	}
	w.buf = finalizeReadyFrame(w.buf)
	if w.curSize > 0 && w.curSize+int64(len(w.buf)) > walMaxSegmentBytes {
		if err := w.openNewSegmentLocked(); err != nil {
			return err
		}
	}
	if _, err := w.curFile.WriteAt(w.buf, w.curSize); err != nil {
		return err
	}
	w.curSize += int64(len(w.buf))
	if maxIdx > w.curMax {
		w.curMax = maxIdx
		if len(w.segs) > 0 {
			w.segs[len(w.segs)-1].maxIndex = w.curMax
		}
	}
	if cap(w.buf) > 4<<20 {
		w.buf = make([]byte, 0, 64*1024)
	}
	if syncWrite {
		return syncWALFile(w.curFile)
	}
	return nil
}

// Compact records a metadata-only snapshot and the latest saved HardState at appliedIdx,
// rotates to a fresh WAL segment, and removes older segments whose entries are <= appliedIdx.
// Caller MUST sync MVCC/r/applied to durable storage BEFORE calling Compact.
func (w *raftWAL) Compact(snap *raftpb.Snapshot, appliedIdx uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errors.New("raftwal closed")
	}
	if err := w.openNewSegmentLocked(); err != nil {
		return err
	}
	w.buf = append(w.buf[:0], 0, 0, 0, 0, 0, 0, 0, 0, walRecReady)
	raw, err := proto.Marshal(snap)
	if err != nil {
		return err
	}
	w.buf = appendWALSubRecord(w.buf, walRecCompact, raw)
	if w.lastHS != nil {
		rawHS, herr := proto.Marshal(w.lastHS)
		if herr != nil {
			return herr
		}
		w.buf = appendWALSubRecord(w.buf, walRecHardState, rawHS)
	}
	w.buf = finalizeReadyFrame(w.buf)
	if _, err := w.curFile.WriteAt(w.buf, w.curSize); err != nil {
		return err
	}
	w.curSize += int64(len(w.buf))
	if appliedIdx > w.curMax {
		w.curMax = appliedIdx
		w.segs[len(w.segs)-1].maxIndex = w.curMax
	}
	if err := syncWALFile(w.curFile); err != nil {
		return err
	}
	// Delete ONLY a contiguous prefix of sealed segments whose maxIndex <= appliedIdx.
	// Stopping at the first segment with maxIndex > appliedIdx ensures a newer segment carrying
	// a term-change overwrite marker is never deleted while an older overwritten segment remains.
	drop := 0
	for drop < len(w.segs)-1 && w.segs[drop].maxIndex <= appliedIdx {
		if w.fs != nil {
			_ = w.fs.Remove(w.segs[drop].path)
		} else {
			_ = os.Remove(w.segs[drop].path)
		}
		drop++
	}
	if drop > 0 {
		w.segs = append(w.segs[:0], w.segs[drop:]...)
	}
	return nil
}

func (w *raftWAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.curFile != nil {
		_ = w.curFile.Sync()
		err := w.curFile.Close()
		w.curFile = nil
		return err
	}
	return nil
}
