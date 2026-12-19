package main

import (
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	clientv3 "github.com/ameukam/x-etcd/internal/client"
	"github.com/ameukam/x-etcd/server"
	"github.com/ameukam/x-etcd/storage"
)

func TestSnapshotSaveAndRestoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srv, err := server.New(server.Config{
		Name:       "src",
		ListenAddr: "127.0.0.1:0",
		Backend:    storage.Config{Type: "pebble", Dir: srcDir},
	})
	if err != nil {
		t.Fatalf("new src server: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("start src server: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"http://" + srv.Addr()},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("clientv3 src: %v", err)
	}
	defer cli.Close()

	if _, err := cli.Put(ctx, "/registry/pods/default/p1", "pod-payload-1"); err != nil {
		t.Fatalf("put p1: %v", err)
	}
	if _, err := cli.Put(ctx, "/registry/nodes/n1", "node-payload-1"); err != nil {
		t.Fatalf("put n1: %v", err)
	}

	snapPath := filepath.Join(t.TempDir(), "snapshot.db")
	rc, err := cli.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot RPC: %v", err)
	}
	snapBytes, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("read Snapshot stream: %v", err)
	}
	if err := os.WriteFile(snapPath, snapBytes, 0o600); err != nil {
		t.Fatalf("write snapshot file: %v", err)
	}

	// Verify checksum tamper detection.
	badPath := filepath.Join(t.TempDir(), "bad.db")
	tampered := append([]byte(nil), snapBytes...)
	tampered[0] ^= 0xff
	_ = os.WriteFile(badPath, tampered, 0o600)
	if err := runSnapshotRestore([]string{badPath, "--data-dir", filepath.Join(t.TempDir(), "bad-out")}); err == nil {
		t.Fatalf("expected checksum mismatch error on tampered snapshot")
	}

	// Verify outer-gzipped snapshot.db.gz (as written by etcd-manager SnapshotSave) restores cleanly.
	gzPath := filepath.Join(t.TempDir(), "snapshot.db.gz")
	gzFile, err := os.Create(gzPath)
	if err != nil {
		t.Fatalf("create gz snapshot: %v", err)
	}
	gzw := gzip.NewWriter(gzFile)
	if _, err := gzw.Write(snapBytes); err != nil {
		t.Fatalf("write gz snapshot: %v", err)
	}
	if err := gzw.Close(); err != nil || gzFile.Close() != nil {
		t.Fatalf("close gz snapshot: %v", err)
	}
	if err := runSnapshotRestore([]string{gzPath, "--data-dir", filepath.Join(t.TempDir(), "restored-gz")}); err != nil {
		t.Fatalf("runSnapshotRestore(outer-gzip): %v", err)
	}
	if err := runSnapshotRestore([]string{gzPath, "--skip-hash-check", "--data-dir", filepath.Join(t.TempDir(), "restored-gz-skip")}); err != nil {
		t.Fatalf("runSnapshotRestore(outer-gzip, --skip-hash-check): %v", err)
	}

	// Invoke with etcd-manager's exact argument layout.
	restoreDir := filepath.Join(t.TempDir(), "restored")
	err = runSnapshotRestore([]string{
		snapPath,
		"--name", "restore",
		"--initial-cluster", "restore=http://127.0.0.1:2380",
		"--initial-cluster-token", "restore-tok",
		"--initial-advertise-peer-urls", "http://127.0.0.1:2380",
		"--data-dir", restoreDir,
	})
	if err != nil {
		t.Fatalf("runSnapshotRestore: %v", err)
	}

	// Boot a fresh x-etcd server with ForceNewCluster=true over the restored directory.
	dstSrv, err := server.New(server.Config{
		Name:                  "restore",
		ListenAddr:            "127.0.0.1:0",
		PeerAddr:              "127.0.0.1:0",
		InitialCluster:        []server.Peer{{ID: 1, Name: "restore", PeerAddr: "127.0.0.1:2380"}},
		ForceNewCluster:       true,
		RaftHeartbeatInterval: 40 * time.Millisecond,
		RaftElectionTimeout:   400 * time.Millisecond,
		Backend:               storage.Config{Type: "pebble", Dir: restoreDir},
	})
	if err != nil {
		t.Fatalf("new dst server: %v", err)
	}
	if err := dstSrv.Start(); err != nil {
		t.Fatalf("start dst server: %v", err)
	}
	defer func() { _ = dstSrv.Stop() }()

	dstCli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"http://" + dstSrv.Addr()},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("clientv3 dst: %v", err)
	}
	defer dstCli.Close()

	deadline := time.Now().Add(5 * time.Second)
	for {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		gr, gerr := dstCli.Get(cctx, "/registry/", clientv3.WithPrefix())
		cancel()
		if gerr == nil && len(gr.Kvs) == 2 {
			if string(gr.Kvs[0].Key) != "/registry/nodes/n1" || string(gr.Kvs[0].Value) != "node-payload-1" ||
				string(gr.Kvs[1].Key) != "/registry/pods/default/p1" || string(gr.Kvs[1].Value) != "pod-payload-1" {
				t.Fatalf("restored KVs mismatch: %+v", gr.Kvs)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out reading restored KVs: err=%v gr=%+v", gerr, gr)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
