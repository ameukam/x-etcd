package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	clientv3 "github.com/ameukam/x-etcd/internal/client"
	"github.com/ameukam/x-etcd/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestP2SeparateWALDirPebble(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	walDir := filepath.Join(t.TempDir(), "wal")

	cfg := Config{
		ListenAddr: "127.0.0.1:0",
		Backend: storage.Config{
			Type:   "pebble",
			Dir:    dataDir,
			WALDir: walDir,
		},
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{srv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := cli.Put(ctx, "/wal/k1", "durable-v1"); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Verify WAL .log files live in walDir, not dataDir.
	walEntries, err := os.ReadDir(walDir)
	if err != nil {
		t.Fatalf("ReadDir walDir: %v", err)
	}
	hasWAL := false
	for _, e := range walEntries {
		if strings.HasSuffix(e.Name(), ".log") {
			hasWAL = true
		}
	}
	if !hasWAL {
		t.Fatalf("expected Pebble .log WAL file in walDir=%s, entries=%v", walDir, walEntries)
	}
	dataEntries, _ := os.ReadDir(dataDir)
	for _, e := range dataEntries {
		if strings.HasSuffix(e.Name(), ".log") {
			t.Fatalf("unexpected WAL .log file in dataDir=%s: %s", dataDir, e.Name())
		}
	}
	_ = cli.Close()
	_ = srv.Stop()

	// Reopen with same (dataDir, walDir) and confirm persistence.
	srv2, err := New(cfg)
	if err != nil {
		t.Fatalf("reopen New: %v", err)
	}
	if err := srv2.Start(); err != nil {
		t.Fatalf("reopen Start: %v", err)
	}
	defer srv2.Stop()

	cli2, err := clientv3.New(clientv3.Config{Endpoints: []string{srv2.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("cli2: %v", err)
	}
	defer cli2.Close()
	resp, err := cli2.Get(ctx, "/wal/k1")
	if err != nil || len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != "durable-v1" {
		t.Fatalf("reopened Get failed: resp=%+v err=%v", resp, err)
	}
}

func generateSignedCert(t *testing.T, caCert *x509.Certificate, caKey *ecdsa.PrivateKey, cn string) ([]byte, []byte) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &priv.PublicKey, caKey)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("MarshalECPrivateKey: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func TestP2HotReloadTLSConfig(t *testing.T) {
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("CA cert: %v", err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPath := filepath.Join(dir, "ca.pem")
	_ = os.WriteFile(caPath, caPEM, 0o600)

	c1PEM, k1PEM := generateSignedCert(t, caCert, caKey, "server-v1")
	certPath := filepath.Join(dir, "server.pem")
	keyPath := filepath.Join(dir, "server.key")
	_ = os.WriteFile(certPath, c1PEM, 0o600)
	_ = os.WriteFile(keyPath, k1PEM, 0o600)

	srvTLS, err := LoadReloadableTLSConfig(certPath, keyPath, caPath)
	if err != nil {
		t.Fatalf("LoadReloadableTLSConfig: %v", err)
	}
	srv, err := New(Config{
		ListenAddr: "127.0.0.1:0",
		Backend:    storage.Config{Type: "memory"},
		ClientTLS:  srvTLS,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	cliCertPEM, cliKeyPEM := generateSignedCert(t, caCert, caKey, "client")
	cliPair, err := tls.X509KeyPair(cliCertPEM, cliKeyPEM)
	if err != nil {
		t.Fatalf("cli X509KeyPair: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	dialCN := func() string {
		t.Helper()
		conn, err := tls.Dial("tcp", srv.Addr(), &tls.Config{
			MinVersion:   tls.VersionTLS13,
			RootCAs:      pool,
			Certificates: []tls.Certificate{cliPair},
		})
		if err != nil {
			t.Fatalf("tls.Dial: %v", err)
		}
		defer conn.Close()
		return conn.ConnectionState().PeerCertificates[0].Subject.CommonName
	}

	if cn := dialCN(); cn != "server-v1" {
		t.Fatalf("initial cert CN=%q want server-v1", cn)
	}

	// Rotate server cert/key in-place without restarting Server.
	c2PEM, k2PEM := generateSignedCert(t, caCert, caKey, "server-v2")
	_ = os.WriteFile(certPath, c2PEM, 0o600)
	_ = os.WriteFile(keyPath, k2PEM, 0o600)
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(certPath, future, future)
	_ = os.Chtimes(keyPath, future, future)

	if cn := dialCN(); cn != "server-v2" {
		t.Fatalf("rotated cert CN=%q want server-v2", cn)
	}

	// Mid-write corrupt PEM must gracefully fall back to last valid cert (server-v2).
	_ = os.WriteFile(certPath, []byte("partial-write"), 0o600)
	future2 := future.Add(2 * time.Second)
	_ = os.Chtimes(certPath, future2, future2)
	if cn := dialCN(); cn != "server-v2" {
		t.Fatalf("fallback cert CN=%q want server-v2", cn)
	}
}

func TestP2StoragePoolsIsolation(t *testing.T) {
	coreDir := filepath.Join(t.TempDir(), "core")
	evDir := filepath.Join(t.TempDir(), "events")

	pc1, err := ParseStoragePoolSpec("core=127.0.0.1:0=pebble=" + coreDir)
	if err != nil {
		t.Fatalf("ParseStoragePoolSpec core: %v", err)
	}
	pc2, err := ParseStoragePoolSpec("events=127.0.0.1:0=pebble=" + evDir)
	if err != nil {
		t.Fatalf("ParseStoragePoolSpec events: %v", err)
	}
	ps, err := NewPoolSet([]PoolConfig{pc1, pc2})
	if err != nil {
		t.Fatalf("NewPoolSet: %v", err)
	}
	if err := ps.Start(); err != nil {
		t.Fatalf("PoolSet.Start: %v", err)
	}
	defer ps.Stop()

	addrs := ps.Addrs()
	coreCli, err := clientv3.New(clientv3.Config{Endpoints: []string{addrs["core"]}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("coreCli: %v", err)
	}
	defer coreCli.Close()
	evCli, err := clientv3.New(clientv3.Config{Endpoints: []string{addrs["events"]}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("evCli: %v", err)
	}
	defer evCli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := coreCli.Put(ctx, "/registry/pods/p1", "pod-data"); err != nil {
		t.Fatalf("core Put: %v", err)
	}
	if _, err := evCli.Put(ctx, "/registry/events/e1", "event-data"); err != nil {
		t.Fatalf("events Put: %v", err)
	}

	// Verify strict pool isolation.
	if resp, err := coreCli.Get(ctx, "/registry/events/e1"); err != nil || len(resp.Kvs) != 0 {
		t.Fatalf("events leaked into core pool: resp=%+v err=%v", resp, err)
	}
	if resp, err := evCli.Get(ctx, "/registry/pods/p1"); err != nil || len(resp.Kvs) != 0 {
		t.Fatalf("pods leaked into events pool: resp=%+v err=%v", resp, err)
	}
	if resp, err := evCli.Get(ctx, "/registry/events/e1"); err != nil || len(resp.Kvs) != 1 {
		t.Fatalf("events pool Get failed: resp=%+v err=%v", resp, err)
	}
}

func TestP2FeatureGatesEnforcementAndExposure(t *testing.T) {
	// 1. Validation rejects unknown and locked GA gate overrides.
	fg := NewFeatureGates()
	if err := fg.Set("NoSuchGate=true"); err == nil {
		t.Fatalf("expected error on unknown feature gate")
	}
	if err := fg.Set("TxnModeWriteWithSharedBuffer=false"); err == nil {
		t.Fatalf("expected error disabling locked GA gate")
	}

	// 2. RangeStream=false disables KV.RangeStream and surfaces on /features and /metrics.
	srv, err := New(Config{
		ListenAddr:        "127.0.0.1:0",
		MetricsListenAddr: "127.0.0.1:0",
		Backend:           storage.Config{Type: "pebble", Dir: t.TempDir()},
		FeatureGates:      "RangeStream=false,InitialCorruptCheck=true",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	if srv.FeatureEnabled("RangeStream") || !srv.FeatureEnabled("InitialCorruptCheck") {
		t.Fatalf("unexpected feature gate state")
	}

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{srv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("cli: %v", err)
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := cli.RangeStream(ctx, "/a", clientv3.WithPrefix())
	if err == nil {
		_, err = st.Recv()
	}
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented when RangeStream=false, got %v", err)
	}

	// Check /features JSON and /metrics gauge.
	fResp, err := http.Get("http://" + srv.MetricsAddr() + "/features")
	if err != nil {
		t.Fatalf("GET /features: %v", err)
	}
	var specs []FeatureSpec
	_ = json.NewDecoder(fResp.Body).Decode(&specs)
	fResp.Body.Close()
	foundDisabled := false
	for _, sp := range specs {
		if sp.Name == "RangeStream" && !sp.Enabled {
			foundDisabled = true
		}
	}
	if !foundDisabled {
		t.Fatalf("/features missing RangeStream=false: %+v", specs)
	}

	mResp, err := http.Get("http://" + srv.MetricsAddr() + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	mb, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	if !strings.Contains(string(mb), `etcd_server_feature_gate{name="RangeStream",stage="BETA"} 0`) {
		t.Fatalf("/metrics missing RangeStream=0 gauge:\n%s", string(mb))
	}

	// 3. InitialCorruptCheck=true rejects Start() when an MVCC record is bitflipped.
	cSrv, err := New(Config{
		ListenAddr:   "127.0.0.1:0",
		Backend:      storage.Config{Type: "pebble", Dir: t.TempDir()},
		FeatureGates: "InitialCorruptCheck=true",
	})
	if err != nil {
		t.Fatalf("New cSrv: %v", err)
	}
	// Put a real key via store directly before Start(), flip 1 bit, then assert Start() fails.
	_, rev, err := cSrv.store.Put(&pb.PutRequest{Key: []byte("/k"), Value: []byte("good")})
	if err != nil {
		t.Fatalf("store.Put: %v", err)
	}
	var rk [18]byte
	rk[0], rk[1] = 'm', '/'
	binary.BigEndian.PutUint64(rk[2:10], uint64(rev))
	raw, ok, err := cSrv.backend.Get(rk[:])
	if err != nil || !ok {
		t.Fatalf("raw Get: ok=%v err=%v", ok, err)
	}
	bad := append([]byte(nil), raw...)
	bad[len(bad)-5] ^= 0x01
	_ = cSrv.backend.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: rk[:], Value: bad}})
	if err := cSrv.Start(); err == nil {
		_ = cSrv.Stop()
		t.Fatalf("expected InitialCorruptCheck=true to fail Start() on bitflipped store")
	}
	if !cSrv.corruptAlarm.Load() {
		t.Fatalf("expected CORRUPT alarm set on failed InitialCorruptCheck")
	}

	// 4. Verify AdaptiveCompression=false, DistinctLeaseExpiryRevs=false, and CorruptCheck=false take effect at runtime.
	disSrv, err := New(Config{
		ListenAddr:   "127.0.0.1:0",
		Backend:      storage.Config{Type: "pebble", Dir: t.TempDir()},
		FeatureGates: "AdaptiveCompression=false,DistinctLeaseExpiryRevs=false,CorruptCheck=false",
	})
	if err != nil {
		t.Fatalf("New disSrv: %v", err)
	}
	if err := disSrv.Start(); err != nil {
		t.Fatalf("Start disSrv: %v", err)
	}
	defer disSrv.Stop()
	dCli, err := clientv3.New(clientv3.Config{Endpoints: []string{disSrv.Addr()}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("dCli: %v", err)
	}
	defer dCli.Close()
	compVal := strings.Repeat(`{"kind":"Pod"}`, 300)
	prComp, err := dCli.Put(ctx, "/uncomp", compVal)
	if err != nil {
		t.Fatalf("Put /uncomp: %v", err)
	}
	var compRK [18]byte
	compRK[0], compRK[1] = 'm', '/'
	binary.BigEndian.PutUint64(compRK[2:10], uint64(prComp.Header.Revision))
	rawComp, ok, err := disSrv.backend.Get(compRK[:])
	if err != nil || !ok || (rawComp[0]&(1<<1)) != 0 {
		t.Fatalf("AdaptiveCompression=false still compressed record: ok=%v err=%v flags=0x%x", ok, err, rawComp[0])
	}
	dlr, err := dCli.Grant(ctx, 10)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	var beforeRev int64
	for _, k := range []string{"/dl/1", "/dl/2", "/dl/3"} {
		pr, err := dCli.Put(ctx, k, "v", clientv3.WithLease(dlr.ID))
		if err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
		beforeRev = pr.Header.Revision
	}
	revResp, err := dCli.Revoke(ctx, dlr.ID)
	if err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if revResp.Header.Revision != beforeRev+1 {
		t.Fatalf("DistinctLeaseExpiryRevs=false expected +1 rev, got %d -> %d", beforeRev, revResp.Header.Revision)
	}
	rawBad := append([]byte(nil), rawComp...)
	rawBad[len(rawBad)-5] ^= 0x01
	_ = disSrv.backend.Batch([]storage.WriteOp{{Type: storage.OpPut, Key: compRK[:], Value: rawBad}})
	if err := disSrv.CheckCorruption(ctx); err != nil || disSrv.corruptAlarm.Load() {
		t.Fatalf("CorruptCheck=false should skip check, got err=%v alarm=%v", err, disSrv.corruptAlarm.Load())
	}
}
