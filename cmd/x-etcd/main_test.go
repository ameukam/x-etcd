package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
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
