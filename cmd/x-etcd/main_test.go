package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"flag"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadTLSConfig(t *testing.T) {
	if cfg, err := loadTLSConfig("", "", ""); err != nil || cfg != nil {
		t.Fatalf("empty flags: got cfg=%v err=%v", cfg, err)
	}
	if _, err := loadTLSConfig("only-cert.pem", "", ""); err == nil {
		t.Fatalf("expected error when key file missing")
	}

	dir := t.TempDir()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-x-etcd"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("MarshalECPrivateKey: %v", err)
	}
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	_ = os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	_ = os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600)

	cfg, err := loadTLSConfig(certPath, keyPath, certPath)
	if err != nil {
		t.Fatalf("loadTLSConfig: %v", err)
	}
	if cfg.MinVersion != tls.VersionTLS13 || cfg.ClientAuth != tls.RequireAndVerifyClientCert || cfg.RootCAs == nil {
		t.Fatalf("unexpected TLS config: min=%v auth=%v roots=%v", cfg.MinVersion, cfg.ClientAuth, cfg.RootCAs)
	}
}

func TestStripURLScheme(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in, want string
	}{
		{"http://127.0.0.1:2380", "127.0.0.1:2380"},
		{"https://10.0.0.1:2380", "10.0.0.1:2380"},
		{"127.0.0.1:2380", "127.0.0.1:2380"},
		{"", ""},
	}
	for _, tc := range cases {
		if got := stripURLScheme(tc.in); got != tc.want {
			t.Errorf("stripURLScheme(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestApplyEtcdEnvAndParseInitialCluster(t *testing.T) {
	t.Parallel()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	name := fs.String("name", "default", "")
	dataDir := fs.String("data-dir", "", "")
	listenClient := fs.String("listen-client-urls", "", "")
	clusterFlag := fs.String("initial-cluster", "", "")
	clusterState := fs.String("initial-cluster-state", "new", "")
	clusterToken := fs.String("initial-cluster-token", "", "")
	version := fs.String("version", "", "")
	strictReconfig := fs.Bool("strict-reconfig-check", false, "")

	if err := fs.Parse([]string{"--name=cli-wins"}); err != nil {
		t.Fatalf("Parse: %v", err)
	}
	envMap := map[string]string{
		"ETCD_NAME":                  "env-ignored",
		"ETCD_DATA_DIR":              "/var/etcd/data",
		"ETCD_LISTEN_CLIENT_URLS":    "https://0.0.0.0:4001",
		"ETCD_INITIAL_CLUSTER":       "etcd-a=https://etcd-a.internal:2380,etcd-b=https://etcd-b.internal:2380",
		"ETCD_INITIAL_CLUSTER_STATE": "existing",
		"ETCD_INITIAL_CLUSTER_TOKEN": "tok-123",
		"ETCD_STRICT_RECONFIG_CHECK": "true",
		"XETCD_VERSION":              "3.7.4",
	}
	err := applyEtcdEnv(fs, func(k string) (string, bool) {
		v, ok := envMap[k]
		return v, ok
	})
	if err != nil {
		t.Fatalf("applyEtcdEnv: %v", err)
	}
	if *name != "cli-wins" {
		t.Fatalf("CLI flag should win over env: got name=%q", *name)
	}
	if *dataDir != "/var/etcd/data" || *listenClient != "https://0.0.0.0:4001" ||
		*clusterState != "existing" || *clusterToken != "tok-123" || !*strictReconfig || *version != "3.7.4" {
		t.Fatalf("unexpected env-applied flags: dataDir=%q listen=%q state=%q token=%q strict=%v ver=%q",
			*dataDir, *listenClient, *clusterState, *clusterToken, *strictReconfig, *version)
	}

	peers, cid, explicit, err := parseInitialCluster(*clusterFlag, *clusterToken)
	if err != nil {
		t.Fatalf("parseInitialCluster(etcd format): %v", err)
	}
	if explicit || cid == 0 || len(peers) != 2 {
		t.Fatalf("unexpected parsed etcd cluster: explicit=%v cid=%d peers=%+v", explicit, cid, peers)
	}
	if peers[0].Name != "etcd-a" || peers[0].PeerURL != "https://etcd-a.internal:2380" || peers[0].PeerAddr != "etcd-a.internal:2380" || peers[0].ID == 0 {
		t.Fatalf("unexpected peer[0]: %+v", peers[0])
	}
	if peers[0].ID == peers[1].ID {
		t.Fatalf("expected distinct deterministic peer IDs, got %d", peers[0].ID)
	}
	// Legacy x-etcd explicit id=name=addr format must continue to work.
	legacyPeers, _, legacyExplicit, err := parseInitialCluster("1=n1=10.0.0.1:2380,2=n2=10.0.0.2:2380", "")
	if err != nil || !legacyExplicit || len(legacyPeers) != 2 || legacyPeers[0].ID != 1 || legacyPeers[1].ID != 2 {
		t.Fatalf("legacy parseInitialCluster failed: err=%v explicit=%v peers=%+v", err, legacyExplicit, legacyPeers)
	}
}
