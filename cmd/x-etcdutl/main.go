package main

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/ameukam/x-etcd/mvcc"
	"github.com/ameukam/x-etcd/server"
	"github.com/ameukam/x-etcd/storage"
)

const emptySnapshotSentinel = "x-etcd-empty-snapshot"

func main() {
	if len(os.Args) < 3 || os.Args[1] != "snapshot" || os.Args[2] != "restore" {
		fmt.Fprintf(os.Stderr, "usage: x-etcdutl snapshot restore <snapshot-file> --data-dir <dir> [etcdutl flags]\n")
		os.Exit(2)
	}
	if err := runSnapshotRestore(os.Args[3:]); err != nil {
		fmt.Fprintf(os.Stderr, "x-etcdutl snapshot restore: %v\n", err)
		os.Exit(1)
	}
}

func runSnapshotRestore(args []string) error {
	// Upstream etcdutl accepts the positional snapshot file before or after flags;
	// Go's flag.FlagSet stops at the first non-flag argument, so extract the positional file first.
	var snapFile string
	flagArgs := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			flagArgs = append(flagArgs, args[i+1:]...)
			break
		}
		if len(a) > 0 && a[0] == '-' {
			flagArgs = append(flagArgs, a)
			if !strings.ContainsRune(a, '=') && a != "--skip-hash-check" && i+1 < len(args) {
				i++
				flagArgs = append(flagArgs, args[i])
			}
			continue
		}
		if snapFile == "" {
			snapFile = a
		} else {
			return fmt.Errorf("unexpected extra argument %q", a)
		}
	}

	fs := flag.NewFlagSet("restore", flag.ContinueOnError)
	dataDir := fs.String("data-dir", "", "target x-etcd data directory")
	skipHash := fs.Bool("skip-hash-check", false, "skip trailing SHA-256 checksum verification")
	// Accepted for etcd-manager compatibility; membership/raft state is initialized on --force-new-cluster start.
	_ = fs.String("name", "default", "member name")
	_ = fs.String("initial-cluster", "", "initial cluster")
	_ = fs.String("initial-cluster-token", "", "initial cluster token")
	_ = fs.String("initial-advertise-peer-urls", "", "initial advertise peer URLs")
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}
	if snapFile == "" && fs.NArg() > 0 {
		snapFile = fs.Arg(0)
	}
	if snapFile == "" {
		return errors.New("snapshot file path is required")
	}
	if *dataDir == "" {
		return errors.New("--data-dir is required")
	}
	return restoreSnapshotFile(snapFile, *dataDir, *skipHash)
}

func verifyTrailingSHA256(f *os.File, size int64) (bool, error) {
	if size < sha256.Size {
		return false, nil
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	h := sha256.New()
	if _, err := io.CopyN(h, f, size-sha256.Size); err != nil {
		return false, err
	}
	var expected [sha256.Size]byte
	if _, err := io.ReadFull(f, expected[:]); err != nil {
		return false, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	return bytes.Equal(h.Sum(nil), expected[:]), nil
}

// unwrapOuterGzip detects snapshots wrapped in an outer gzip stream (e.g. etcd-manager's
// snapshot.db.gz) and decompresses them to a temporary file so the inner trailing SHA-256
// and SnapshotMVCC payload can be verified and restored.
func unwrapOuterGzip(src *os.File) (*os.File, int64, func(), error) {
	if _, err := src.Seek(0, io.SeekStart); err != nil {
		return nil, 0, nil, err
	}
	gz, err := gzip.NewReader(src)
	if err != nil {
		return nil, 0, nil, err
	}
	defer gz.Close()

	tmp, err := os.CreateTemp("", "x-etcdutl-unzip-*")
	if err != nil {
		return nil, 0, nil, err
	}
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
	}
	n, err := io.Copy(tmp, gz) //nolint:gosec // local operator backup snapshot
	if err != nil {
		cleanup()
		return nil, 0, nil, err
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		cleanup()
		return nil, 0, nil, err
	}
	return tmp, n, cleanup, nil
}

func restoreSnapshotFile(snapshotPath, dataDir string, skipHash bool) error {
	f, err := os.Open(filepath.Clean(snapshotPath)) //nolint:gosec // CLI snapshot path intentionally provided by operator/etcd-manager
	if err != nil {
		return fmt.Errorf("open snapshot: %w", err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat snapshot: %w", err)
	}
	size := info.Size()
	if size < sha256.Size {
		return fmt.Errorf("snapshot %q too small (%d bytes)", snapshotPath, size)
	}

	ok, verr := verifyTrailingSHA256(f, size)
	if verr != nil && !skipHash {
		return fmt.Errorf("verify snapshot checksum: %w", verr)
	}
	if !ok {
		// Unwrap outer gzip layer (e.g. etcd-manager snapshot.db.gz) even when --skip-hash-check
		// is passed: if the decompressed payload itself verifies or starts with gzip/sentinel, use it.
		if unwrapped, unSize, cleanup, gerr := unwrapOuterGzip(f); gerr == nil {
			defer cleanup()
			innerOK, _ := verifyTrailingSHA256(unwrapped, unSize)
			var hdr [len(emptySnapshotSentinel)]byte
			nHdr, _ := unwrapped.ReadAt(hdr[:], 0)
			isInnerGzip := nHdr >= 2 && hdr[0] == 0x1f && hdr[1] == 0x8b
			isSentinel := nHdr == len(emptySnapshotSentinel) && string(hdr[:]) == emptySnapshotSentinel
			if innerOK || (skipHash && (isInnerGzip || isSentinel)) {
				f = unwrapped
				size = unSize
				ok = innerOK
			}
		}
	}
	if !skipHash && !ok {
		return errors.New("snapshot SHA-256 checksum mismatch")
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek snapshot: %w", err)
	}
	payloadSize := size
	if ok || !skipHash {
		payloadSize = size - sha256.Size
	}

	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return fmt.Errorf("mkdir data-dir: %w", err)
	}
	be, err := storage.Open(server.DefaultBackendConfig(dataDir))
	if err != nil {
		return fmt.Errorf("open storage: %w", err)
	}
	defer be.Close()

	st, err := mvcc.Open(be)
	if err != nil {
		return fmt.Errorf("open mvcc: %w", err)
	}

	if payloadSize == int64(len(emptySnapshotSentinel)) {
		var buf [len(emptySnapshotSentinel)]byte
		if _, err := io.ReadFull(f, buf[:]); err != nil {
			return err
		}
		if string(buf[:]) == emptySnapshotSentinel {
			return nil
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return err
		}
	}

	if err := st.RestoreSnapshot(io.LimitReader(f, payloadSize), nil); err != nil {
		return fmt.Errorf("restore mvcc snapshot: %w", err)
	}
	return nil
}
