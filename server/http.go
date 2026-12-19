package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"strings"
	"time"

	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
)

type probeCheck struct {
	name string
	fn   func(ctx context.Context) error
}

func compactReq(rev int64) *pb.CompactionRequest {
	return &pb.CompactionRequest{Revision: rev}
}

// MetricsAddr returns the bound HTTP listener address when MetricsListenAddr is configured.
func (s *Server) MetricsAddr() string {
	if s.httpLis == nil {
		return ""
	}
	return s.httpLis.Addr().String()
}

// HTTPHandler returns the KEP-4331 probe and Prometheus metrics HTTP handler.
func (s *Server) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/livez", s.handleLivez)
	mux.HandleFunc("/livez/", s.handleLivez)
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/readyz/", s.handleReadyz)
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/version", s.handleVersion)
	mux.HandleFunc("/features", s.handleFeatures)
	mux.HandleFunc("/metrics", s.handleMetrics)
	if s.cfg.EnablePprof {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	return mux
}

func (s *Server) startHTTP() error {
	addr := strings.TrimSpace(s.cfg.MetricsListenAddr)
	if addr == "" {
		return nil
	}
	addr = strings.TrimPrefix(strings.TrimPrefix(addr, "https://"), "http://")
	var lc net.ListenConfig
	lis, err := lc.Listen(context.Background(), "tcp", addr)
	if err != nil {
		return err
	}
	s.httpLis = lis
	s.httpSrv = &http.Server{
		Handler:           s.HTTPHandler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = s.httpSrv.Serve(lis)
	}()
	return nil
}

func (s *Server) stopHTTP() {
	if s.httpSrv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = s.httpSrv.Shutdown(ctx)
		cancel()
		s.httpSrv = nil
	}
	if s.httpLis != nil {
		_ = s.httpLis.Close()
		s.httpLis = nil
	}
}

func (s *Server) livezChecks() []probeCheck {
	return []probeCheck{
		{
			name: "serializable_read",
			fn: func(_ context.Context) error {
				_, _, err := s.store.Range(&pb.RangeRequest{
					Key:          []byte{0},
					Limit:        1,
					Serializable: true,
				})
				return err
			},
		},
	}
}

// readyzChecks implements KEP-4331 readiness checks. Per KEP-4331, NOSPACE does NOT fail /readyz.
func (s *Server) readyzChecks() []probeCheck {
	return []probeCheck{
		{
			name: "defragmentation",
			fn: func(_ context.Context) error {
				if s.defragActive.Load() {
					return errors.New("defragmentation in progress")
				}
				return nil
			},
		},
		{
			name: "data_corruption",
			fn: func(_ context.Context) error {
				if s.corruptAlarm.Load() {
					return errors.New("CORRUPT alarm active")
				}
				return nil
			},
		},
		{
			name: "read_index",
			fn: func(ctx context.Context) error {
				if s.raft == nil {
					return nil
				}
				if s.leaderID() == 0 {
					return errors.New("no raft leader")
				}
				rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				return s.raft.linearizableRead(rctx)
			},
		},
		{
			name: "serializable_read",
			fn: func(_ context.Context) error {
				_, _, err := s.store.Range(&pb.RangeRequest{
					Key:          []byte{0},
					Limit:        1,
					Serializable: true,
				})
				return err
			},
		},
	}
}

func (s *Server) handleLivez(w http.ResponseWriter, r *http.Request) {
	s.serveProbe(w, r, "/livez", s.livezChecks())
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	s.serveProbe(w, r, "/readyz", s.readyzChecks())
}

func (s *Server) serveProbe(w http.ResponseWriter, r *http.Request, prefix string, checks []probeCheck) {
	sub := strings.TrimPrefix(r.URL.Path, prefix)
	sub = strings.TrimPrefix(sub, "/")

	if sub != "" {
		for _, c := range checks {
			if c.name == sub {
				if err := c.fn(r.Context()); err != nil {
					http.Error(w, fmt.Sprintf("[-]%s failed: %v\n", c.name, err), http.StatusServiceUnavailable)
					return
				}
				w.Header().Set("Content-Type", "text/plain; charset=utf-8")
				_, _ = fmt.Fprintf(w, "[+]%s ok\n", c.name)
				return
			}
		}
		http.NotFound(w, r)
		return
	}

	excluded := make(map[string]struct{})
	for _, ex := range r.URL.Query()["exclude"] {
		for _, part := range strings.Split(ex, ",") {
			if part != "" {
				excluded[part] = struct{}{}
			}
		}
	}
	_, verbose := r.URL.Query()["verbose"]

	var buf strings.Builder
	failed := false
	for _, c := range checks {
		if _, skip := excluded[c.name]; skip {
			if verbose {
				fmt.Fprintf(&buf, "[+]%s excluded: ok\n", c.name)
			}
			continue
		}
		if err := c.fn(r.Context()); err != nil {
			failed = true
			fmt.Fprintf(&buf, "[-]%s failed: %v\n", c.name, err)
		} else if verbose {
			fmt.Fprintf(&buf, "[+]%s ok\n", c.name)
		}
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if failed {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = fmt.Fprintf(w, "%s%s check failed\n", buf.String(), strings.TrimPrefix(prefix, "/"))
		return
	}
	if verbose {
		_, _ = fmt.Fprintf(w, "%s%s check passed\n", buf.String(), strings.TrimPrefix(prefix, "/"))
		return
	}
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.noSpaceAlarm.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{"health": "false", "reason": "NOSPACE"})
		return
	}
	for _, c := range s.readyzChecks() {
		if err := c.fn(r.Context()); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{"health": "false", "reason": err.Error()})
			return
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]string{"health": "true", "reason": ""})
}

func (s *Server) serverVersion() string {
	if s.cfg.ServerVersion != "" {
		return s.cfg.ServerVersion
	}
	return "3.7.3-xetcd"
}

func (s *Server) handleVersion(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{
		"etcdserver":  s.serverVersion(),
		"etcdcluster": "3.7.0",
	})
}

func (s *Server) handleFeatures(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.features.List())
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	sz, szInUse := s.dbSizes()
	leader := s.leaderID()
	hasLeader := 0
	isLeader := 0
	if leader != 0 {
		hasLeader = 1
		if leader == s.cfg.MemberID {
			isLeader = 1
		}
	}
	var leaderChanges, propFailed, fsyncCount uint64
	var fsyncSec float64
	if s.raft != nil {
		leaderChanges = s.raft.leaderChanges.Load()
		propFailed = s.raft.proposalsFailed.Load()
		fsyncCount = s.raft.walFsyncCount.Load()
		fsyncSec = float64(s.raft.walFsyncNanos.Load()) / 1e9
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	var b strings.Builder
	fmt.Fprintf(&b, "# TYPE etcd_mvcc_db_total_size_in_bytes gauge\netcd_mvcc_db_total_size_in_bytes %d\n", sz)
	fmt.Fprintf(&b, "# TYPE etcd_mvcc_db_total_size_in_use_in_bytes gauge\netcd_mvcc_db_total_size_in_use_in_bytes %d\n", szInUse)
	fmt.Fprintf(&b, "# TYPE etcd_server_quota_backend_bytes gauge\netcd_server_quota_backend_bytes %d\n", s.cfg.QuotaBackendBytes)
	fmt.Fprintf(&b, "# TYPE etcd_server_has_leader gauge\netcd_server_has_leader %d\n", hasLeader)
	fmt.Fprintf(&b, "# TYPE etcd_server_is_leader gauge\netcd_server_is_leader %d\n", isLeader)
	fmt.Fprintf(&b, "# TYPE etcd_server_leader_changes_seen_total counter\netcd_server_leader_changes_seen_total %d\n", leaderChanges)
	fmt.Fprintf(&b, "# TYPE etcd_server_proposals_failed_total counter\netcd_server_proposals_failed_total %d\n", propFailed)
	fmt.Fprintf(&b, "# TYPE etcd_debugging_mvcc_watcher_total gauge\netcd_debugging_mvcc_watcher_total %d\n", s.watches.Count())
	fmt.Fprintf(&b, "# TYPE etcd_debugging_mvcc_unsynced_watcher_total gauge\netcd_debugging_mvcc_unsynced_watcher_total %d\n", s.watches.UnsyncedCount())
	fmt.Fprintf(&b, "# TYPE etcd_disk_wal_fsync_duration_seconds summary\netcd_disk_wal_fsync_duration_seconds_sum %.9f\netcd_disk_wal_fsync_duration_seconds_count %d\n", fsyncSec, fsyncCount)
	fmt.Fprintf(&b, "# TYPE etcd_server_feature_gate gauge\n")
	for _, sp := range s.features.List() {
		v := 0
		if sp.Enabled {
			v = 1
		}
		fmt.Fprintf(&b, "etcd_server_feature_gate{name=%q,stage=%q} %d\n", sp.Name, sp.Stage, v)
	}
	_, _ = w.Write([]byte(b.String()))
}
