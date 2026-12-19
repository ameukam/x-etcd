package main

import (
	"crypto/sha256"
	"encoding/binary"
	"flag"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/ameukam/x-etcd/server"
)

// applyEtcdEnv populates unset CLI flags from standard ETCD_<UPPER_SNAKE> env vars
// (plus XETCD_VERSION for --version), matching upstream etcd precedence where CLI flags win.
func applyEtcdEnv(fs *flag.FlagSet, lookupEnv func(string) (string, bool)) error {
	explicit := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		explicit[f.Name] = true
	})
	var firstErr error
	fs.VisitAll(func(f *flag.Flag) {
		if firstErr != nil || explicit[f.Name] {
			return
		}
		envKey := "ETCD_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		val, ok := lookupEnv(envKey)
		if !ok && f.Name == "version" {
			val, ok = lookupEnv("XETCD_VERSION")
		}
		if !ok || val == "" {
			return
		}
		if err := fs.Set(f.Name, val); err != nil {
			firstErr = fmt.Errorf("invalid %s=%q: %w", envKey, val, err)
		}
	})
	return firstErr
}

func deterministicID(parts []string, token string) uint64 {
	sorted := append([]string(nil), parts...)
	sort.Strings(sorted)
	h := sha256.New()
	for _, p := range sorted {
		_, _ = h.Write([]byte(strings.TrimSpace(strings.TrimRight(p, "/"))))
		_, _ = h.Write([]byte{0})
	}
	if token != "" {
		_, _ = h.Write([]byte(token))
	}
	sum := h.Sum(nil)
	id := binary.BigEndian.Uint64(sum[:8])
	if id == 0 {
		id = 1
	}
	return id
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func firstEndpoint(raw string) string {
	urls := splitCSV(raw)
	if len(urls) == 0 {
		return ""
	}
	return urls[0]
}

// parseInitialCluster parses either x-etcd's "id=name=addr" format or upstream etcd's
// "name=https://host:port,..." format (used by etcd-manager).
func parseInitialCluster(raw, token string) (peers []server.Peer, clusterID uint64, explicitIDs bool, err error) {
	entries := splitCSV(raw)
	if len(entries) == 0 {
		return nil, 0, false, nil
	}

	type rawMember struct {
		name string
		urls []string
	}
	order := make([]string, 0, len(entries))
	byName := make(map[string]*rawMember, len(entries))

	for _, entry := range entries {
		parts := strings.SplitN(entry, "=", 3)
		if len(parts) == 3 {
			if id, perr := strconv.ParseUint(strings.TrimSpace(parts[0]), 10, 64); perr == nil && id != 0 {
				explicitIDs = true
				name := strings.TrimSpace(parts[1])
				rawAddr := strings.TrimSpace(parts[2])
				peerAddr := rawAddr
				if !strings.HasPrefix(rawAddr, "unix://") && !strings.HasPrefix(rawAddr, "unixs://") {
					peerAddr = stripURLScheme(rawAddr)
				}
				peers = append(peers, server.Peer{
					ID:       id,
					Name:     name,
					PeerAddr: peerAddr,
					PeerURL:  rawAddr,
				})
				continue
			}
		}
		kv := strings.SplitN(entry, "=", 2)
		if len(kv) != 2 || strings.TrimSpace(kv[0]) == "" || strings.TrimSpace(kv[1]) == "" {
			return nil, 0, false, fmt.Errorf("invalid --initial-cluster entry %q (want name=url or id=name=addr)", entry)
		}
		name := strings.TrimSpace(kv[0])
		u := strings.TrimSpace(kv[1])
		rm, ok := byName[name]
		if !ok {
			rm = &rawMember{name: name}
			byName[name] = rm
			order = append(order, name)
		}
		rm.urls = append(rm.urls, u)
	}

	if explicitIDs {
		return peers, 0, true, nil
	}

	clusterInputs := make([]string, 0, len(order))
	for _, name := range order {
		rm := byName[name]
		id := deterministicID(rm.urls, token)
		firstURL := rm.urls[0]
		peerAddr := firstURL
		if !strings.HasPrefix(firstURL, "unix://") && !strings.HasPrefix(firstURL, "unixs://") {
			peerAddr = stripURLScheme(firstURL)
		}
		peers = append(peers, server.Peer{
			ID:       id,
			Name:     name,
			PeerAddr: peerAddr,
			PeerURL:  firstURL,
		})
		clusterInputs = append(clusterInputs, strconv.FormatUint(id, 10))
	}
	clusterID = deterministicID(clusterInputs, token)
	return peers, clusterID, false, nil
}
