package server

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

type certReloader struct {
	certPath string
	keyPath  string

	mu        sync.RWMutex
	cert      *tls.Certificate
	certMtime time.Time
	certSize  int64
	keyMtime  time.Time
	keySize   int64
}

func newCertReloader(certPath, keyPath string) (*certReloader, error) {
	r := &certReloader{certPath: certPath, keyPath: keyPath}
	if err := r.reloadLocked(true); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *certReloader) reloadLocked(force bool) error {
	cs, err := os.Stat(r.certPath)
	if err != nil {
		return err
	}
	ks, err := os.Stat(r.keyPath)
	if err != nil {
		return err
	}
	if !force && cs.ModTime().Equal(r.certMtime) && cs.Size() == r.certSize &&
		ks.ModTime().Equal(r.keyMtime) && ks.Size() == r.keySize {
		return nil
	}
	pair, err := tls.LoadX509KeyPair(r.certPath, r.keyPath)
	if err != nil {
		return err
	}
	r.cert = &pair
	r.certMtime = cs.ModTime()
	r.certSize = cs.Size()
	r.keyMtime = ks.ModTime()
	r.keySize = ks.Size()
	return nil
}

func (r *certReloader) getCertificate() (*tls.Certificate, error) {
	cs, cerr := os.Stat(r.certPath)
	ks, kerr := os.Stat(r.keyPath)
	r.mu.RLock()
	cur := r.cert
	unchanged := cerr == nil && kerr == nil &&
		cs.ModTime().Equal(r.certMtime) && cs.Size() == r.certSize &&
		ks.ModTime().Equal(r.keyMtime) && ks.Size() == r.keySize
	r.mu.RUnlock()
	if unchanged || cerr != nil || kerr != nil {
		return cur, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	// Keep previous valid certificate if files are mid-rotation/unreadable.
	_ = r.reloadLocked(false)
	return r.cert, nil
}

// LoadReloadableTLSConfig loads a TLS 1.3 (Go 1.27 PQC X25519MLKEM768) config
// that automatically hot-reloads certPath/keyPath on mtime or size change without restarts.
func LoadReloadableTLSConfig(certPath, keyPath, caPath string) (*tls.Config, error) {
	if certPath == "" && keyPath == "" && caPath == "" {
		return nil, nil
	}
	if certPath == "" || keyPath == "" {
		return nil, errors.New("both cert and key files are required")
	}
	reloader, err := newCertReloader(certPath, keyPath)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return reloader.getCertificate()
		},
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return reloader.getCertificate()
		},
	}
	if caPath != "" {
		pemBytes, err := os.ReadFile(caPath)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("failed to parse CA certificates from %s", caPath)
		}
		cfg.RootCAs = pool
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}
