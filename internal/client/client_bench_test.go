package client_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ameukam/x-etcd/internal/client"
	"github.com/ameukam/x-etcd/server"
	"github.com/ameukam/x-etcd/storage"
)

func benchClientList150x20KB(b *testing.B, useSnappy bool) {
	b.Helper()
	srv, err := server.New(server.Config{
		Name: "b1", ListenAddr: "127.0.0.1:0", ClusterID: 1, MemberID: 1,
		Backend: storage.Config{Type: "pebble", Dir: b.TempDir()},
	})
	if err != nil {
		b.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		b.Fatal(err)
	}
	defer srv.Stop()

	cli, err := client.New(client.Config{
		Endpoints: []string{srv.Addr()}, DialTimeout: 3 * time.Second, UseSnappy: useSnappy,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer cli.Close()

	val := string(bytes.Repeat([]byte("p"), 20*1024))
	ctx := context.Background()
	for i := range 150 {
		if _, err := cli.Put(ctx, fmt.Sprintf("/pods/p-%04d", i), val); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		gr, err := cli.Get(ctx, "/pods/", client.WithPrefix())
		if err != nil || len(gr.Kvs) != 150 {
			b.Fatalf("get: err=%v len=%d", err, len(gr.Kvs))
		}
	}
}

func BenchmarkClientList150x20KB_InTree(b *testing.B) {
	benchClientList150x20KB(b, false)
}

func BenchmarkClientList150x20KB_InTreeSnappy(b *testing.B) {
	benchClientList150x20KB(b, true)
}
