package config

import (
	"strings"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/kv"
)

func env(m map[string]string) Getenv { return func(k string) string { return m[k] } }

func TestFromEnvDefaults(t *testing.T) {
	n, err := FromEnv(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if n.Listen != ":8080" || n.ElectionTimeout != 300*time.Millisecond || n.ReadMode != kv.ReadIndex {
		t.Fatalf("unexpected defaults: %+v", n)
	}
	if err := n.Validate(); err == nil {
		t.Fatal("empty ID should not validate")
	}
}

func TestFromEnvFull(t *testing.T) {
	n, err := FromEnv(env(map[string]string{
		"KV_ID": "n2", "KV_PEERS": "n1=h1:8080, n2=http://h2:8080/ ,n3=https://h3",
		"KV_ELECTION_TIMEOUT": "1s", "KV_HEARTBEAT_INTERVAL": "100ms",
		"KV_MAX_RAFT_STATE": "1024", "KV_READ_MODE": "log", "KV_JOIN": "true",
		"KV_SNAPSHOT_CHUNK_SIZE": "4096", "KV_WATCH_HISTORY": "500", "KV_MAX_WATCHERS": "16",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Validate(); err != nil {
		t.Fatal(err)
	}
	if n.Peers["n1"] != "http://h1:8080" || n.Peers["n2"] != "http://h2:8080" || n.Peers["n3"] != "https://h3" {
		t.Fatalf("peers = %v", n.Peers)
	}
	if got := strings.Join(n.PeerIDs(), ","); got != "n1,n2,n3" {
		t.Fatalf("PeerIDs = %s", got)
	}
	if n.ElectionTimeout != time.Second || n.MaxRaftState != 1024 || n.ReadMode != kv.ReadLog || !n.Join ||
		n.SnapshotChunkSize != 4096 || n.WatchHistory != 500 || n.MaxWatchers != 16 {
		t.Fatalf("parsed %+v", n)
	}
}

func TestFromEnvErrors(t *testing.T) {
	for name, m := range map[string]map[string]string{
		"bad peer":     {"KV_PEERS": "n1"},
		"dup peer":     {"KV_PEERS": "n1=a,n1=b"},
		"bad duration": {"KV_ELECTION_TIMEOUT": "soon"},
		"bad int":      {"KV_MAX_RAFT_STATE": "big"},
		"bad mode":     {"KV_READ_MODE": "maybe"},
		"bad join":     {"KV_JOIN": "perhaps"},
		"bad chunk":    {"KV_SNAPSHOT_CHUNK_SIZE": "1MB"},
		"bad history":  {"KV_WATCH_HISTORY": "lots"},
		"bad watchers": {"KV_MAX_WATCHERS": "-x"},
	} {
		if _, err := FromEnv(env(m)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
	if _, err := ParsePeers(" , "); err == nil {
		t.Error("empty peers should fail")
	}
}

func TestValidate(t *testing.T) {
	base := Node{ID: "a", Peers: map[string]string{"a": "http://a"}, ElectionTimeout: time.Second,
		HeartbeatInterval: 100 * time.Millisecond, RPCTimeout: time.Second, RequestTimeout: time.Second,
		SnapshotChunkSize: 1 << 20, WatchHistory: 100, MaxWatchers: 10}
	if err := base.Validate(); err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(*Node){
		"id not in peers": func(n *Node) { n.ID = "b" },
		"no peers":        func(n *Node) { n.Peers = nil },
		"heartbeat":       func(n *Node) { n.HeartbeatInterval = 2 * time.Second },
		"rpc timeout":     func(n *Node) { n.RPCTimeout = 0 },
		"max raft":        func(n *Node) { n.MaxRaftState = -1 },
		"chunk size":      func(n *Node) { n.SnapshotChunkSize = 0 },
		"watch history":   func(n *Node) { n.WatchHistory = 0 },
		"max watchers":    func(n *Node) { n.MaxWatchers = -1 },
	}
	for name, mut := range cases {
		n := base
		mut(&n)
		if err := n.Validate(); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}
