package server

import (
	"errors"
	"fmt"
	"strings"

	"github.com/ameukam/x-etcd/storage"
)

// PoolConfig configures one isolated named etcd storage pool (KEP-6546).
type PoolConfig struct {
	Name   string
	Config Config
}

// PoolSet manages multiple isolated x-etcd storage pools (e.g. core, events, crds)
// within one process, each with its own backend, MVCC store, compaction, and gRPC endpoint.
type PoolSet struct {
	order   []string
	servers map[string]*Server
}

// ParseStoragePoolSpec parses "name=listenAddr=backend=dir" into a PoolConfig.
func ParseStoragePoolSpec(spec string) (PoolConfig, error) {
	parts := strings.SplitN(strings.TrimSpace(spec), "=", 4)
	if len(parts) != 4 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return PoolConfig{}, fmt.Errorf("invalid --storage-pool %q (want name=listenAddr=backend=dir)", spec)
	}
	addr := strings.TrimPrefix(strings.TrimPrefix(parts[1], "https://"), "http://")
	return PoolConfig{
		Name: parts[0],
		Config: Config{
			Name:       parts[0],
			ListenAddr: addr,
			Backend: storage.Config{
				Type: parts[2],
				Dir:  parts[3],
			},
		},
	}, nil
}

// NewPoolSet initializes every configured storage pool.
func NewPoolSet(pools []PoolConfig) (*PoolSet, error) {
	ps := &PoolSet{
		order:   make([]string, 0, len(pools)),
		servers: make(map[string]*Server, len(pools)),
	}
	for i := range pools {
		pc := pools[i]
		if pc.Name == "" {
			_ = ps.Stop()
			return nil, errors.New("storage pool name is required")
		}
		if _, dup := ps.servers[pc.Name]; dup {
			_ = ps.Stop()
			return nil, fmt.Errorf("duplicate storage pool %q", pc.Name)
		}
		if pc.Config.Name == "" {
			pc.Config.Name = pc.Name
		}
		srv, err := New(pc.Config)
		if err != nil {
			_ = ps.Stop()
			return nil, fmt.Errorf("pool %q init: %w", pc.Name, err)
		}
		ps.order = append(ps.order, pc.Name)
		ps.servers[pc.Name] = srv
	}
	return ps, nil
}

// Start starts all pools, stopping already-started pools on error.
func (ps *PoolSet) Start() error {
	for i, name := range ps.order {
		if err := ps.servers[name].Start(); err != nil {
			for j := range i {
				_ = ps.servers[ps.order[j]].Stop()
			}
			return fmt.Errorf("pool %q start: %w", name, err)
		}
	}
	return nil
}

// Stop stops all pools cleanly.
func (ps *PoolSet) Stop() error {
	var firstErr error
	for _, name := range ps.order {
		if err := ps.servers[name].Stop(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Get returns the Server for the named pool.
func (ps *PoolSet) Get(name string) *Server {
	return ps.servers[name]
}

// Addrs returns a map of pool name to bound gRPC client address.
func (ps *PoolSet) Addrs() map[string]string {
	out := make(map[string]string, len(ps.servers))
	for name, srv := range ps.servers {
		out[name] = srv.Addr()
	}
	return out
}
