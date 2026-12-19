package server_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	etcdrpctypes "github.com/ameukam/x-etcd/internal/api/rpctypes"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
	"github.com/ameukam/x-etcd/server"
	"github.com/ameukam/x-etcd/storage"
)

func testMTLSConfigs(t *testing.T) (srvTLS, cliTLS *tls.Config) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-etcd-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen leaf key: %v", err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	cert := tls.Certificate{
		Certificate: [][]byte{leafDER},
		PrivateKey:  leafKey,
	}
	srvTLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		ClientCAs:    pool,
		RootCAs:      pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	cliTLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
	}
	return srvTLS, cliTLS
}

func freeTCPAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freeTCPAddr: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// TestEtcdManager1To3DynamicClusterMTLS exercises the exact kubernetes-sigs/etcd-manager
// lifecycle over full client+peer mTLS:
// 1. 1-node seed cluster + HTTP /version & /health muxed on the HTTPS client port
// 2. MemberAdd (including ErrPeerURLExist idempotency) + dynamic join-existing (1->2->3)
// 3. Auto-publish of Name + ClientURLs on dynamically joined members
// 4. MemberRemove + empty-disk replacement re-add with fresh member ID
func TestEtcdManager1To3DynamicClusterMTLS(t *testing.T) {
	srvTLS, cliTLS := testMTLSConfigs(t)
	ctx := context.Background()

	clientAddrA, peerAddrA := freeTCPAddr(t), freeTCPAddr(t)
	clientAddrB, peerAddrB := freeTCPAddr(t), freeTCPAddr(t)
	clientAddrC, peerAddrC := freeTCPAddr(t), freeTCPAddr(t)

	peerURLA := "https://" + peerAddrA
	peerURLB := "https://" + peerAddrB
	peerURLC := "https://" + peerAddrC
	clientURLA := "https://" + clientAddrA
	clientURLB := "https://" + clientAddrB
	clientURLC := "https://" + clientAddrC

	// Step 1: Boot 1-node seed cluster (etcd-manager PHASE_INITIAL_CLUSTER).
	srvA, err := server.New(server.Config{
		Name:                  "etcd-a",
		ListenAddr:            clientAddrA,
		PeerAddr:              peerAddrA,
		AdvertiseClientURLs:   []string{clientURLA},
		AdvertisePeerURLs:     []string{peerURLA},
		InitialCluster:        []server.Peer{{ID: 101, Name: "etcd-a", PeerAddr: peerAddrA, PeerURL: peerURLA}},
		InitialClusterState:   "new",
		ClusterID:             7777,
		MemberID:              101,
		ServerVersion:         "3.7.4",
		ClientTLS:             srvTLS,
		PeerTLS:               srvTLS,
		RaftHeartbeatInterval: 40 * time.Millisecond,
		RaftElectionTimeout:   400 * time.Millisecond,
		Backend:               storage.Config{Type: "pebble", Dir: filepath.Join(t.TempDir(), "a")},
	})
	if err != nil {
		t.Fatalf("new srvA: %v", err)
	}
	if err := srvA.Start(); err != nil {
		t.Fatalf("start srvA: %v", err)
	}
	t.Cleanup(func() { _ = srvA.Stop() })

	// Step 2: Verify etcd-manager's HTTP GET /version & /health directly on the HTTPS client port.
	httpCli := &http.Client{
		Transport: &http.Transport{TLSClientConfig: cliTLS},
		Timeout:   5 * time.Second,
	}
	resp, err := httpCli.Get(clientURLA + "/version")
	if err != nil {
		t.Fatalf("GET /version over client mTLS: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /version status=%d body=%s", resp.StatusCode, string(body))
	}
	var ver struct {
		Server  string `json:"etcdserver"`
		Cluster string `json:"etcdcluster"`
	}
	if err := json.Unmarshal(body, &ver); err != nil {
		t.Fatalf("unmarshal /version: %v (%s)", err, string(body))
	}
	if ver.Server != "3.7.4" {
		t.Fatalf("etcdserver version = %q, want 3.7.4", ver.Server)
	}

	cliA, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{clientURLA},
		DialTimeout: 5 * time.Second,
		TLS:         cliTLS,
	})
	if err != nil {
		t.Fatalf("clientv3 A: %v", err)
	}
	t.Cleanup(func() { _ = cliA.Close() })

	// Wait for 1-node leader election and write initial data.
	waitForCondition(t, 5*time.Second, "node A Put", func() bool {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		_, perr := cliA.Put(cctx, "/registry/seed", "v1")
		return perr == nil
	})

	hResp, err := httpCli.Get(clientURLA + "/health")
	if err != nil {
		t.Fatalf("GET /health over client mTLS: %v", err)
	}
	hBody, _ := io.ReadAll(hResp.Body)
	hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /health status=%d body=%s", hResp.StatusCode, string(hBody))
	}

	// Step 3: Concurrent MemberAdd(Node B) — exactly one succeeds, duplicate gets ErrPeerURLExist
	// without adding a phantom voter to Raft ConfState.
	type addRes struct {
		resp *clientv3.MemberAddResponse
		err  error
	}
	addCh := make(chan addRes, 2)
	for range 2 {
		go func() {
			r, e := cliA.MemberAdd(ctx, []string{peerURLB})
			addCh <- addRes{resp: r, err: e}
		}()
	}
	var addB *clientv3.MemberAddResponse
	var dupSeen bool
	for range 2 {
		ar := <-addCh
		if ar.err == nil {
			if addB != nil {
				t.Fatalf("both concurrent MemberAdd(B) calls succeeded")
			}
			addB = ar.resp
		} else if errors.Is(ar.err, etcdrpctypes.ErrPeerURLExist) {
			dupSeen = true
		} else {
			t.Fatalf("unexpected concurrent MemberAdd B err: %v", ar.err)
		}
	}
	if addB == nil || addB.Member == nil || addB.Member.ID == 0 || !dupSeen {
		t.Fatalf("expected 1 MemberAdd success + 1 ErrPeerURLExist, got addB=%+v dupSeen=%v", addB, dupSeen)
	}

	// Boot Node B with InitialClusterState="existing" (etcd-manager PHASE_JOIN_EXISTING).
	dirB := filepath.Join(t.TempDir(), "b")
	cfgB := server.Config{
		Name:                "etcd-b",
		ListenAddr:          clientAddrB,
		PeerAddr:            peerAddrB,
		AdvertiseClientURLs: []string{clientURLB},
		AdvertisePeerURLs:   []string{peerURLB},
		InitialCluster: []server.Peer{
			{Name: "etcd-a", PeerAddr: peerAddrA, PeerURL: peerURLA},
			{Name: "etcd-b", PeerAddr: peerAddrB, PeerURL: peerURLB},
		},
		InitialClusterState:   "existing",
		ServerVersion:         "3.7.4",
		ClientTLS:             srvTLS,
		PeerTLS:               srvTLS,
		RaftHeartbeatInterval: 40 * time.Millisecond,
		RaftElectionTimeout:   400 * time.Millisecond,
		Backend:               storage.Config{Type: "pebble", Dir: dirB},
	}
	srvB, err := server.New(cfgB)
	if err != nil {
		t.Fatalf("new srvB: %v", err)
	}
	if err := srvB.Start(); err != nil {
		t.Fatalf("start srvB: %v", err)
	}
	srvBStopped := false
	t.Cleanup(func() {
		if !srvBStopped {
			_ = srvB.Stop()
		}
	})

	// Wait for Node B to replicate data and publish its Name + ClientURLs.
	cliB, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{clientURLB},
		DialTimeout: 5 * time.Second,
		TLS:         cliTLS,
	})
	if err != nil {
		t.Fatalf("clientv3 B: %v", err)
	}
	t.Cleanup(func() { _ = cliB.Close() })

	waitForCondition(t, 8*time.Second, "node B sync + publish", func() bool {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		gr, gerr := cliB.Get(cctx, "/registry/seed")
		if gerr != nil || len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != "v1" {
			return false
		}
		ml, merr := cliA.MemberList(cctx)
		if merr != nil || len(ml.Members) != 2 {
			return false
		}
		for _, m := range ml.Members {
			if m.ID == addB.Member.ID && m.Name == "etcd-b" && len(m.ClientURLs) == 1 && m.ClientURLs[0] == clientURLB {
				return true
			}
		}
		return false
	})

	// Step 4: Expand to 3-node cluster (MemberAdd C + join-existing).
	addC, err := cliA.MemberAdd(ctx, []string{peerURLC})
	if err != nil {
		t.Fatalf("MemberAdd C: %v", err)
	}
	srvC, err := server.New(server.Config{
		Name:                "etcd-c",
		ListenAddr:          clientAddrC,
		PeerAddr:            peerAddrC,
		AdvertiseClientURLs: []string{clientURLC},
		AdvertisePeerURLs:   []string{peerURLC},
		InitialCluster: []server.Peer{
			{Name: "etcd-a", PeerAddr: peerAddrA, PeerURL: peerURLA},
			{Name: "etcd-b", PeerAddr: peerAddrB, PeerURL: peerURLB},
			{Name: "etcd-c", PeerAddr: peerAddrC, PeerURL: peerURLC},
		},
		InitialClusterState:   "existing",
		ServerVersion:         "3.7.4",
		ClientTLS:             srvTLS,
		PeerTLS:               srvTLS,
		RaftHeartbeatInterval: 40 * time.Millisecond,
		RaftElectionTimeout:   400 * time.Millisecond,
		Backend:               storage.Config{Type: "pebble", Dir: filepath.Join(t.TempDir(), "c")},
	})
	if err != nil {
		t.Fatalf("new srvC: %v", err)
	}
	if err := srvC.Start(); err != nil {
		t.Fatalf("start srvC: %v", err)
	}
	cliC, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{clientURLC},
		DialTimeout: 5 * time.Second,
		TLS:         cliTLS,
	})
	if err != nil {
		t.Fatalf("clientv3 C: %v", err)
	}
	defer cliC.Close()

	if _, err := cliA.Put(ctx, "/registry/k3", "v3"); err != nil {
		t.Fatalf("Put k3: %v", err)
	}
	waitForCondition(t, 8*time.Second, "node C sync + publish", func() bool {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		gr, gerr := cliC.Get(cctx, "/registry/k3")
		if gerr != nil || len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != "v3" {
			return false
		}
		ml, merr := cliA.MemberList(cctx)
		if merr != nil || len(ml.Members) != 3 {
			return false
		}
		for _, m := range ml.Members {
			if m.ID == addC.Member.ID && m.Name == "etcd-c" && len(m.ClientURLs) == 1 && m.ClientURLs[0] == clientURLC {
				return true
			}
		}
		return false
	})

	// Step 5: Simulate empty-disk replacement of Node C (MemberRemove + re-add same PeerURL).
	_ = cliC.Close()
	_ = srvC.Stop()
	if _, err := cliA.MemberRemove(ctx, addC.Member.ID); err != nil {
		t.Fatalf("MemberRemove C: %v", err)
	}
	addC2, err := cliA.MemberAdd(ctx, []string{peerURLC})
	if err != nil {
		t.Fatalf("MemberAdd C2: %v", err)
	}
	if addC2.Member.ID == addC.Member.ID {
		t.Fatalf("expected fresh member ID on replacement, got same ID %d", addC2.Member.ID)
	}
	srvC2, err := server.New(server.Config{
		Name:                "etcd-c",
		ListenAddr:          clientAddrC,
		PeerAddr:            peerAddrC,
		AdvertiseClientURLs: []string{clientURLC},
		AdvertisePeerURLs:   []string{peerURLC},
		InitialCluster: []server.Peer{
			{Name: "etcd-a", PeerAddr: peerAddrA, PeerURL: peerURLA},
			{Name: "etcd-b", PeerAddr: peerAddrB, PeerURL: peerURLB},
			{Name: "etcd-c", PeerAddr: peerAddrC, PeerURL: peerURLC},
		},
		InitialClusterState:   "existing",
		ServerVersion:         "3.7.4",
		ClientTLS:             srvTLS,
		PeerTLS:               srvTLS,
		RaftHeartbeatInterval: 40 * time.Millisecond,
		RaftElectionTimeout:   400 * time.Millisecond,
		Backend:               storage.Config{Type: "pebble", Dir: filepath.Join(t.TempDir(), "c2")},
	})
	if err != nil {
		t.Fatalf("new srvC2: %v", err)
	}
	if err := srvC2.Start(); err != nil {
		t.Fatalf("start srvC2: %v", err)
	}
	t.Cleanup(func() { _ = srvC2.Stop() })

	cliC2, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{clientURLC},
		DialTimeout: 5 * time.Second,
		TLS:         cliTLS,
	})
	if err != nil {
		t.Fatalf("clientv3 C2: %v", err)
	}
	t.Cleanup(func() { _ = cliC2.Close() })

	waitForCondition(t, 8*time.Second, "replacement node C2 catch-up", func() bool {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		gr, gerr := cliC2.Get(cctx, "/registry/k3")
		return gerr == nil && len(gr.Kvs) == 1 && string(gr.Kvs[0].Value) == "v3"
	})

	// Step 6: Restart follower B with InitialClusterState="existing" and verify it keeps its
	// own MemberID (r/identity preserved, never overwritten by leader snapshots).
	_ = cliB.Close()
	srvBStopped = true
	_ = srvB.Stop()
	srvB2, err := server.New(cfgB)
	if err != nil {
		t.Fatalf("restart srvB: %v", err)
	}
	if err := srvB2.Start(); err != nil {
		t.Fatalf("start restarted srvB: %v", err)
	}
	t.Cleanup(func() { _ = srvB2.Stop() })
	cliB2, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{clientURLB},
		DialTimeout: 5 * time.Second,
		TLS:         cliTLS,
	})
	if err != nil {
		t.Fatalf("clientv3 B2: %v", err)
	}
	t.Cleanup(func() { _ = cliB2.Close() })
	waitForCondition(t, 5*time.Second, "restarted node B retains own MemberID and serves reads", func() bool {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		st, serr := cliB2.Status(cctx, clientURLB)
		return serr == nil && st.Header.MemberId == addB.Member.ID && st.Leader != 0
	})
}

// TestRaftStaticClusterPublishesAllClientURLs verifies that when a 3-node cluster boots with
// InitialClusterState="new" and AdvertiseClientURLs (as etcd-manager does on initial 3-node
// clusters), every member replicates its ClientURLs via Raft so MemberList on every node
// includes endpoints for all 3 peers.
func TestRaftStaticClusterPublishesAllClientURLs(t *testing.T) {
	ctx := context.Background()
	srvTLS, cliTLS := testMTLSConfigs(t)

	cAddrs := []string{freeTCPAddr(t), freeTCPAddr(t), freeTCPAddr(t)}
	pAddrs := []string{freeTCPAddr(t), freeTCPAddr(t), freeTCPAddr(t)}
	names := []string{"etcd-a", "etcd-b", "etcd-c"}
	peers := make([]server.Peer, 3)
	for i := range 3 {
		peers[i] = server.Peer{
			ID:       uint64(i + 1),
			Name:     names[i],
			PeerAddr: pAddrs[i],
			PeerURL:  "https://" + pAddrs[i],
		}
	}

	var clis []*clientv3.Client
	for i := range 3 {
		srv, err := server.New(server.Config{
			Name:                  names[i],
			ListenAddr:            cAddrs[i],
			PeerAddr:              pAddrs[i],
			AdvertiseClientURLs:   []string{"https://" + cAddrs[i]},
			AdvertisePeerURLs:     []string{"https://" + pAddrs[i]},
			InitialCluster:        peers,
			InitialClusterState:   "new",
			ClusterID:             777,
			MemberID:              uint64(i + 1),
			ClientTLS:             srvTLS,
			PeerTLS:               srvTLS,
			RaftHeartbeatInterval: 40 * time.Millisecond,
			RaftElectionTimeout:   400 * time.Millisecond,
			Backend:               storage.Config{Type: "pebble", Dir: filepath.Join(t.TempDir(), names[i])},
		})
		if err != nil {
			t.Fatalf("new node %d: %v", i, err)
		}
		if err := srv.Start(); err != nil {
			t.Fatalf("start node %d: %v", i, err)
		}
		t.Cleanup(func() { _ = srv.Stop() })

		cli, err := clientv3.New(clientv3.Config{
			Endpoints:   []string{"https://" + cAddrs[i]},
			DialTimeout: 5 * time.Second,
			TLS:         cliTLS,
		})
		if err != nil {
			t.Fatalf("client node %d: %v", i, err)
		}
		t.Cleanup(func() { _ = cli.Close() })
		clis = append(clis, cli)
	}

	wantURLs := map[string]string{
		"etcd-a": "https://" + cAddrs[0],
		"etcd-b": "https://" + cAddrs[1],
		"etcd-c": "https://" + cAddrs[2],
	}
	for i, cli := range clis {
		waitForCondition(t, 8*time.Second, fmt.Sprintf("node %d observes all 3 members' ClientURLs", i), func() bool {
			cctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			ml, err := cli.MemberList(cctx)
			if err != nil || len(ml.Members) != 3 {
				return false
			}
			for _, m := range ml.Members {
				want, ok := wantURLs[m.Name]
				if !ok || len(m.ClientURLs) != 1 || m.ClientURLs[0] != want {
					return false
				}
			}
			return true
		})
	}
}

// TestEtcdManagerUnixSocketForceNewCluster exercises etcd-manager's restore process mode:
// unixs:// client and peer sockets with mTLS and --force-new-cluster.
func TestEtcdManagerUnixSocketForceNewCluster(t *testing.T) {
	srvTLS, cliTLS := testMTLSConfigs(t)
	// Use a short /tmp path so Unix socket paths stay below macOS's 104-byte sun_path limit.
	dir, err := os.MkdirTemp("/tmp", "xeu-") //nolint:usetesting // t.TempDir exceeds macOS 104-byte Unix sun_path limit
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	clientSock := filepath.Join(dir, "client.sock")
	peerSock := filepath.Join(dir, "peer.sock")
	clientURL := "unixs://" + clientSock
	peerURL := "unixs://" + peerSock

	srv, err := server.New(server.Config{
		Name:                  "restore",
		ListenAddr:            clientURL,
		PeerAddr:              peerURL,
		AdvertiseClientURLs:   []string{clientURL},
		AdvertisePeerURLs:     []string{peerURL},
		InitialCluster:        []server.Peer{{ID: 1, Name: "restore", PeerAddr: peerURL, PeerURL: peerURL}},
		ForceNewCluster:       true,
		ServerVersion:         "3.7.4",
		ClientTLS:             srvTLS,
		PeerTLS:               srvTLS,
		RaftHeartbeatInterval: 40 * time.Millisecond,
		RaftElectionTimeout:   400 * time.Millisecond,
		Backend:               storage.Config{Type: "pebble", Dir: filepath.Join(dir, "data")},
	})
	if err != nil {
		t.Fatalf("new unixs srv: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("start unixs srv: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })

	// Connect with clientv3 over unixs:// + mTLS (ServerName=localhost matches cert SAN).
	cliTLSClone := cliTLS.Clone()
	cliTLSClone.ServerName = "localhost"
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{fmt.Sprintf("unixs://%s", clientSock)},
		DialTimeout: 5 * time.Second,
		TLS:         cliTLSClone,
	})
	if err != nil {
		t.Fatalf("clientv3 unixs: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })

	ctx := context.Background()
	waitForCondition(t, 5*time.Second, "unixs Put/Get", func() bool {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		if _, perr := cli.Put(cctx, "/restored/key", "ok"); perr != nil {
			return false
		}
		gr, gerr := cli.Get(cctx, "/restored/key")
		return gerr == nil && len(gr.Kvs) == 1 && string(gr.Kvs[0].Value) == "ok"
	})
}
