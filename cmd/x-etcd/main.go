package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ameukam/x-etcd/server"
	"github.com/ameukam/x-etcd/storage"
)

type multiStringFlag []string

func (m *multiStringFlag) String() string { return strings.Join(*m, ",") }
func (m *multiStringFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}
func main() {
	var (
		name            = flag.String("name", "default", "member name")
		listenClient    = flag.String("listen-client-urls", "127.0.0.1:2379", "gRPC client listen address")
		listenPeer      = flag.String("listen-peer-urls", "", "Raft peer listen address (multi-node)")
		listenMetrics   = flag.String("listen-metrics-urls", "", "HTTP /livez, /readyz, /health, /metrics listen address")
		clusterFlag     = flag.String("initial-cluster", "", "comma-separated id=name=peerAddr entries")
		clusterID       = flag.Uint64("cluster-id", 1, "cluster ID")
		memberID        = flag.Uint64("member-id", 1, "member ID")
		backend         = flag.String("backend", "pebble", "storage backend: pebble|badger|rocksdb|gcs|spanner|memory")
		dataDir         = flag.String("data-dir", "./x-etcd-data", "local data directory")
		walDir          = flag.String("wal-dir", "", "optional separate WAL directory for I/O isolation (Pebble)")
		gcsBucket       = flag.String("gcs-bucket", "", "GCS bucket name (when --backend=gcs)")
		gcsPrefix       = flag.String("gcs-prefix", "", "GCS object prefix")
		gcsEndpoint     = flag.String("gcs-endpoint", "", "optional GCS emulator endpoint URL")
		gcsAutoCkpt     = flag.Int("gcs-auto-checkpoint-segs", 1000, "GCS background auto-checkpoint interval in .seg count (<0 disables)")
		spannerDB       = flag.String("spanner-database", "", "Spanner database path (when --backend=spanner)")
		spannerEP       = flag.String("spanner-endpoint", "", "optional Spanner emulator host:port")
		quotaBytes      = flag.Int64("quota-backend-bytes", 2*1024*1024*1024, "storage quota in bytes (0 disables)")
		maxReqBytes     = flag.Int("max-request-bytes", 1572864, "maximum Put/Txn request size in bytes (0 disables)")
		maxConcRanges   = flag.Int("max-concurrent-ranges", 0, "maximum concurrent Range/RangeStream RPCs (0 unlimited)")
		maxConcStreams  = flag.Uint("max-concurrent-streams", 2048, "HTTP/2 max concurrent streams per client connection")
		corruptCheck    = flag.Duration("corrupt-check-time", 0, "periodic local CRC32C + cross-peer HashKV check interval (0 disables)")
		featureGates    = flag.String("feature-gates", "", "comma-separated KEP-4578 feature gates (e.g. RangeStream=true,InitialCorruptCheck=true)")
		autoCompactMode = flag.String("auto-compaction-mode", "", "auto-compaction mode: periodic|revision")
		autoCompactRet  = flag.String("auto-compaction-retention", "", "auto-compaction retention (e.g. 1h, 5m, or 1000)")
		autoCompactMin  = flag.Int64("auto-compaction-min-revisions", 0, "minimum revision history floor for auto-compaction")
		certFile        = flag.String("cert-file", "", "client TLS server certificate PEM file")
		keyFile         = flag.String("key-file", "", "client TLS server private key PEM file")
		caFile          = flag.String("trusted-ca-file", "", "client TLS trusted CA PEM file (enables client mTLS)")
		peerCertFile    = flag.String("peer-cert-file", "", "Raft peer TLS certificate PEM file")
		peerKeyFile     = flag.String("peer-key-file", "", "Raft peer TLS private key PEM file")
		peerCAFile      = flag.String("peer-trusted-ca-file", "", "Raft peer trusted CA PEM file (enables peer mTLS)")
		insecurePeer    = flag.Bool("insecure-peer", false, "allow plaintext Raft peer traffic in multi-node clusters")
		heartbeatMs     = flag.Int("heartbeat-interval", 100, "Raft heartbeat interval in milliseconds")
		electionMs      = flag.Int("election-timeout", 1000, "Raft election timeout in milliseconds")
		enablePprof     = flag.Bool("enable-pprof", false, "enable /debug/pprof/* handlers on the metrics HTTP server")
		storagePools    multiStringFlag
	)
	flag.Var(&storagePools, "storage-pool", "repeatable KEP-6546 storage pool spec: name=listenAddr=backend=dir")
	flag.Parse()

	var peers []server.Peer
	if *clusterFlag != "" {
		for _, entry := range strings.Split(*clusterFlag, ",") {
			parts := strings.SplitN(strings.TrimSpace(entry), "=", 3)
			if len(parts) != 3 {
				fmt.Fprintf(os.Stderr, "invalid --initial-cluster entry %q (want id=name=addr)\n", entry)
				os.Exit(2)
			}
			id, err := strconv.ParseUint(parts[0], 10, 64)
			if err != nil {
				fmt.Fprintf(os.Stderr, "invalid member id %q: %v\n", parts[0], err)
				os.Exit(2)
			}
			peers = append(peers, server.Peer{ID: id, Name: parts[1], PeerAddr: parts[2]})
		}
	}

	ep := *gcsEndpoint
	if *backend == "spanner" && *spannerEP != "" {
		ep = *spannerEP
	}

	clientTLS, err := loadTLSConfig(*certFile, *keyFile, *caFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "client TLS config failed: %v\n", err)
		os.Exit(2)
	}
	peerTLS, err := loadTLSConfig(*peerCertFile, *peerKeyFile, *peerCAFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "peer TLS config failed: %v\n", err)
		os.Exit(2)
	}
	if len(peers) > 1 && (peerTLS == nil || peerTLS.ClientAuth != tls.RequireAndVerifyClientCert) && !*insecurePeer {
		fmt.Fprintf(os.Stderr, "refusing multi-node cluster without full peer mTLS (--peer-cert-file, --peer-key-file, --peer-trusted-ca-file; pass --insecure-peer to override)\n")
		os.Exit(2)
	}

	clientAddr := stripURLScheme(*listenClient)
	peerAddr := stripURLScheme(*listenPeer)
	cfg := server.Config{
		Name:                       *name,
		ListenAddr:                 clientAddr,
		PeerAddr:                   peerAddr,
		MetricsListenAddr:          *listenMetrics,
		InitialCluster:             peers,
		ClusterID:                  *clusterID,
		MemberID:                   *memberID,
		QuotaBackendBytes:          *quotaBytes,
		MaxRequestBytes:            *maxReqBytes,
		MaxConcurrentRanges:        *maxConcRanges,
		MaxConcurrentStreams:       uint32(*maxConcStreams),
		CorruptCheckTime:           *corruptCheck,
		FeatureGates:               *featureGates,
		AutoCompactionMode:         *autoCompactMode,
		AutoCompactionRetention:    *autoCompactRet,
		AutoCompactionMinRevisions: *autoCompactMin,
		RaftHeartbeatInterval:      time.Duration(*heartbeatMs) * time.Millisecond,
		EnablePprof:                *enablePprof,
		RaftElectionTimeout:        time.Duration(*electionMs) * time.Millisecond,
		Backend: storage.Config{
			Type:                  *backend,
			GCSAutoCheckpointSegs: *gcsAutoCkpt,
			Dir:                   *dataDir,
			WALDir:                *walDir,
			Endpoint:              ep,
			Bucket:                *gcsBucket,
			Database:              *spannerDB,
			Prefix:                *gcsPrefix,
		},
		ClientTLS: clientTLS,
		PeerTLS:   peerTLS,
	}

	var poolSet *server.PoolSet
	if len(storagePools) > 0 {
		poolCfgs := make([]server.PoolConfig, 0, len(storagePools))
		for _, raw := range storagePools {
			pc, perr := server.ParseStoragePoolSpec(raw)
			if perr != nil {
				fmt.Fprintf(os.Stderr, "%v\n", perr)
				os.Exit(2)
			}
			pc.Config.ClientTLS = clientTLS
			pc.Config.FeatureGates = *featureGates
			pc.Config.QuotaBackendBytes = *quotaBytes
			pc.Config.MaxRequestBytes = *maxReqBytes
			poolCfgs = append(poolCfgs, pc)
		}
		poolSet, err = server.NewPoolSet(poolCfgs)
		if err != nil {
			fmt.Fprintf(os.Stderr, "x-etcd pool init failed: %v\n", err)
			os.Exit(1)
		}
		if err := poolSet.Start(); err != nil {
			fmt.Fprintf(os.Stderr, "x-etcd pool start failed: %v\n", err)
			os.Exit(1)
		}
	}

	srv, err := server.New(cfg)
	if err != nil {
		if poolSet != nil {
			_ = poolSet.Stop()
		}
		fmt.Fprintf(os.Stderr, "x-etcd init failed: %v\n", err)
		os.Exit(1)
	}
	if err := srv.Start(); err != nil {
		if poolSet != nil {
			_ = poolSet.Stop()
		}
		fmt.Fprintf(os.Stderr, "x-etcd start failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("x-etcd listening on %s (backend=%s, registered=%v)\n", srv.Addr(), srv.BackendName(), storage.Registered())

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	_ = srv.Stop()
	if poolSet != nil {
		_ = poolSet.Stop()
	}
}

func loadTLSConfig(certPath, keyPath, caPath string) (*tls.Config, error) {
	return server.LoadReloadableTLSConfig(certPath, keyPath, caPath)
}

func stripURLScheme(raw string) string {
	return strings.TrimPrefix(strings.TrimPrefix(raw, "https://"), "http://")
}
