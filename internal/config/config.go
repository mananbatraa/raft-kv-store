// Package config loads kvnode configuration from environment variables
// (overridable by flags in cmd/kvnode).
package config

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mananbatraa/raft-kv-store/kv"
)

// Node is the configuration of one kvnode process.
type Node struct {
	ID                string
	Peers             map[string]string // ID -> base URL (includes self)
	Join              bool              // start without a configuration and wait to be added
	Listen            string
	DataDir           string
	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
	RPCTimeout        time.Duration
	RequestTimeout    time.Duration
	MaxRaftState      int
	SnapshotChunkSize int
	WatchHistory      int // change events kept for watchers to resume from
	MaxWatchers       int // concurrent watches per node
	ReadMode          kv.ReadMode
	LogLevel          string
}

// PeerIDs returns the sorted member IDs.
func (n Node) PeerIDs() []string {
	ids := make([]string, 0, len(n.Peers))
	for id := range n.Peers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// ParsePeers parses "n1=http://host1:8080,n2=http://host2:8080".
func ParsePeers(s string) (map[string]string, error) {
	peers := make(map[string]string)
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		id, addr = strings.TrimSpace(id), strings.TrimSpace(addr)
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("invalid peer %q (want id=url)", part)
		}
		if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
			addr = "http://" + addr
		}
		if _, dup := peers[id]; dup {
			return nil, fmt.Errorf("duplicate peer id %q", id)
		}
		peers[id] = strings.TrimRight(addr, "/")
	}
	if len(peers) == 0 {
		return nil, fmt.Errorf("no peers given")
	}
	return peers, nil
}

// Getenv abstracts os.Getenv for tests.
type Getenv func(string) string

// FromEnv reads KV_* variables, applying defaults.
func FromEnv(getenv Getenv) (Node, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	n := Node{
		ID:                getenv("KV_ID"),
		Listen:            orDefault(getenv("KV_LISTEN"), ":8080"),
		DataDir:           orDefault(getenv("KV_DATA_DIR"), "./data"),
		ElectionTimeout:   300 * time.Millisecond,
		HeartbeatInterval: 50 * time.Millisecond,
		RPCTimeout:        200 * time.Millisecond,
		RequestTimeout:    3 * time.Second,
		MaxRaftState:      8 << 20,
		SnapshotChunkSize: 1 << 20,
		WatchHistory:      kv.DefaultWatchHistory,
		MaxWatchers:       kv.DefaultMaxWatchers,
		LogLevel:          orDefault(getenv("KV_LOG_LEVEL"), "info"),
	}
	var err error
	if v := getenv("KV_JOIN"); v != "" {
		if n.Join, err = strconv.ParseBool(v); err != nil {
			return n, fmt.Errorf("KV_JOIN: %w", err)
		}
	}
	if v := getenv("KV_PEERS"); v != "" {
		if n.Peers, err = ParsePeers(v); err != nil {
			return n, fmt.Errorf("KV_PEERS: %w", err)
		}
	}
	durations := []struct {
		name string
		dst  *time.Duration
	}{
		{"KV_ELECTION_TIMEOUT", &n.ElectionTimeout},
		{"KV_HEARTBEAT_INTERVAL", &n.HeartbeatInterval},
		{"KV_RPC_TIMEOUT", &n.RPCTimeout},
		{"KV_REQUEST_TIMEOUT", &n.RequestTimeout},
	}
	for _, d := range durations {
		if v := getenv(d.name); v != "" {
			if *d.dst, err = time.ParseDuration(v); err != nil {
				return n, fmt.Errorf("%s: %w", d.name, err)
			}
		}
	}
	if v := getenv("KV_MAX_RAFT_STATE"); v != "" {
		if n.MaxRaftState, err = strconv.Atoi(v); err != nil {
			return n, fmt.Errorf("KV_MAX_RAFT_STATE: %w", err)
		}
	}
	ints := []struct {
		name string
		dst  *int
	}{
		{"KV_SNAPSHOT_CHUNK_SIZE", &n.SnapshotChunkSize},
		{"KV_WATCH_HISTORY", &n.WatchHistory},
		{"KV_MAX_WATCHERS", &n.MaxWatchers},
	}
	for _, i := range ints {
		if v := getenv(i.name); v != "" {
			if *i.dst, err = strconv.Atoi(v); err != nil {
				return n, fmt.Errorf("%s: %w", i.name, err)
			}
		}
	}
	if n.ReadMode, err = kv.ParseReadMode(getenv("KV_READ_MODE")); err != nil {
		return n, fmt.Errorf("KV_READ_MODE: %w", err)
	}
	return n, nil
}

// Validate checks the configuration is usable.
func (n Node) Validate() error {
	if n.ID == "" {
		return fmt.Errorf("node ID is required (KV_ID or -id)")
	}
	if len(n.Peers) == 0 {
		return fmt.Errorf("peers are required (KV_PEERS or -peers)")
	}
	if _, ok := n.Peers[n.ID]; !ok {
		return fmt.Errorf("node ID %q is not in peers", n.ID)
	}
	if n.HeartbeatInterval <= 0 || n.ElectionTimeout <= n.HeartbeatInterval {
		return fmt.Errorf("need 0 < heartbeat (%v) < election timeout (%v)", n.HeartbeatInterval, n.ElectionTimeout)
	}
	if n.RPCTimeout <= 0 || n.RequestTimeout <= 0 {
		return fmt.Errorf("timeouts must be positive")
	}
	if n.MaxRaftState < 0 {
		return fmt.Errorf("max raft state must be >= 0")
	}
	if n.SnapshotChunkSize <= 0 {
		return fmt.Errorf("snapshot chunk size must be > 0")
	}
	if n.WatchHistory <= 0 || n.MaxWatchers <= 0 {
		return fmt.Errorf("watch history and max watchers must be > 0")
	}
	return nil
}

func orDefault(v, d string) string {
	if v == "" {
		return d
	}
	return v
}
