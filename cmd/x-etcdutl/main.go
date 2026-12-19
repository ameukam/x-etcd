package main

import (
	"bytes"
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
	if info.Size() < sha256.Size {
		return fmt.Errorf("snapshot %q too small (%d bytes)", snapshotPath, info.Size())
	}

	payloadSize := info.Size() - sha256.Size
	if !skipHash {
		h := sha256.New()
		if _, err := io.CopyN(h, f, payloadSize); err != nil {
			return fmt.Errorf("hash snapshot payload: %w", err)
		}
		var expected [sha256.Size]byte
		if _, err := io.ReadFull(f, expected[:]); err != nil {
			return fmt.Errorf("read snapshot checksum: %w", err)
		}
		if !bytes.Equal(h.Sum(nil), expected[:]) {
			return errors.New("snapshot SHA-256 checksum mismatch")
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return fmt.Errorf("seek snapshot: %w", err)
		}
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
