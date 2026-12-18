package metrics_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/mananbatraa/raft-kv-store/internal/metrics"
	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/raft"
	"github.com/mananbatraa/raft-kv-store/server"
	"github.com/mananbatraa/raft-kv-store/simnet"
	"github.com/mananbatraa/raft-kv-store/transport/httpraft"
)

type fakeStats struct{ st kv.Stats }

func (f fakeStats) Stats() kv.Stats { return f.st }

func scrape(t *testing.T, h http.Handler) string {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("scrape: %d", rec.Code)
	}
	return rec.Body.String()
}

func requireLines(t *testing.T, body string, lines ...string) {
	t.Helper()
	for _, l := range lines {
		if !strings.Contains(body, "\n"+l+"\n") {
			t.Errorf("missing line %q", l)
		}
	}
	if t.Failed() {
		t.Logf("scrape:\n%s", body)
	}
}

func TestStateCollector(t *testing.T) {
	m := metrics.New()
	m.SetSource(fakeStats{kv.Stats{
		Raft: raft.Status{
			Role: "leader", Term: 7, CommitIndex: 120, LastLogIndex: 125, StableIndex: 124,
			SnapshotIndex: 100, LogEntries: 25, Members: make([]raft.Member, 3),
			Learners: []string{"n4"}, Campaigns: 2, ElectionsWon: 1,
			LeaseReads: 40, LeaseFallbacks: 2,
			FollowerReads: 55, ReadIndexForwards: 6, ReadIndexRequests: 11,
		},
		Applied: 117, Keys: 9, StateSize: 4096, Snapshots: 3,
		Watchers: 4, WatchEvents: 250, WatchFloor: 60,
	}})
	body := scrape(t, m.Handler())
	requireLines(t, body,
		"raftkv_raft_term 7",
		"raftkv_raft_commit_index 120",
		"raftkv_raft_applied_index 117",
		"raftkv_raft_apply_lag_entries 3",
		"raftkv_raft_last_log_index 125",
		"raftkv_raft_stable_index 124",
		"raftkv_raft_snapshot_index 100",
		"raftkv_raft_log_entries 25",
		"raftkv_raft_members 3",
		"raftkv_raft_learners 1",
		"raftkv_raft_is_leader 1",
		`raftkv_raft_role{role="leader"} 1`,
		`raftkv_raft_role{role="follower"} 0`,
		"raftkv_raft_campaigns_total 2",
		"raftkv_raft_elections_won_total 1",
		"raftkv_raft_lease_reads_total 40",
		"raftkv_raft_lease_read_fallbacks_total 2",
		"raftkv_raft_follower_reads_total 55",
		"raftkv_raft_read_index_forwards_total 6",
		"raftkv_raft_read_index_requests_total 11",
		"raftkv_kv_keys 9",
		"raftkv_kv_raft_state_bytes 4096",
		"raftkv_kv_snapshots_total 3",
		"raftkv_kv_watchers 4",
		"raftkv_kv_watch_events_total 250",
		"raftkv_kv_watch_history_floor 60",
	)
	// The registry must be internally consistent (no duplicate or
	// mismatched descriptors).
	if problems, err := testutil.GatherAndLint(m.Registry()); err != nil || len(problems) > 0 {
		t.Fatalf("lint: %v %v", problems, err)
	}
}

func TestApplyLagNeverNegative(t *testing.T) {
	m := metrics.New()
	// Applied can briefly run ahead of the commit index a node reports
	// (a snapshot installed between the two reads).
	m.SetSource(fakeStats{kv.Stats{Raft: raft.Status{Role: "follower", CommitIndex: 5}, Applied: 9}})
	requireLines(t, scrape(t, m.Handler()), "raftkv_raft_apply_lag_entries 0", "raftkv_raft_is_leader 0")
}

func TestStorageDecorator(t *testing.T) {
	m := metrics.New()
	s := m.Storage(raft.NewMemoryStorage())
	if err := s.Append([]raft.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append([]raft.Entry{{Index: 4, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetHardState(raft.HardState{Term: 1, VotedFor: "n1"}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSnapshot([]byte("snap"), raft.HardState{Term: 1}, []raft.Entry{{Index: 4, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	body := scrape(t, m.Handler())
	requireLines(t, body,
		"raftkv_wal_append_batch_entries_count 2",
		"raftkv_wal_append_batch_entries_sum 4",
		"raftkv_wal_append_duration_seconds_count 2",
		"raftkv_wal_hard_state_duration_seconds_count 1",
		"raftkv_wal_snapshot_duration_seconds_count 1",
	)
	// Reads go straight through.
	hs, entries, snap, err := s.Load()
	if err != nil || hs.Term != 1 || len(entries) != 1 || string(snap) != "snap" {
		t.Fatalf("Load = %+v %v %q %v", hs, entries, snap, err)
	}
}

func TestTransportDecoratorKeepsAddressSetter(t *testing.T) {
	m := metrics.New()
	inner := httpraft.NewTransport(nil)
	tr := m.Transport(inner)
	setter, ok := tr.(raft.PeerAddressSetter)
	if !ok {
		t.Fatal("wrapped HTTP transport lost PeerAddressSetter")
	}
	setter.SetPeerAddr("n9", "http://n9:8080/")
	if addr, ok := inner.PeerAddr("n9"); !ok || addr != "http://n9:8080" {
		t.Fatalf("address not forwarded: %q %v", addr, ok)
	}
	// Errors are counted under outcome="error".
	if _, err := tr.AppendEntries(context.Background(), "unknown", &raft.AppendEntriesArgs{}); err == nil {
		t.Fatal("unknown peer should fail")
	}
	requireLines(t, scrape(t, m.Handler()),
		`raftkv_raft_rpc_duration_seconds_count{outcome="error",rpc="heartbeat"} 1`)

	if _, ok := m.Transport(simnet.New(1).Transport("a")).(raft.PeerAddressSetter); ok {
		t.Fatal("a transport without SetPeerAddr should not gain one")
	}
}

// TestNodeMetricsEndToEnd runs a three-node cluster on the simulated
// network with instrumented storage and transports, drives writes through
// the HTTP API and checks the leader's scrape.
func TestNodeMetricsEndToEnd(t *testing.T) {
	net := simnet.New(42)
	ids := []string{"n0", "n1", "n2"}
	ms := map[string]*metrics.Metrics{}
	srvs := map[string]*kv.Server{}
	for _, id := range ids {
		m := metrics.New()
		srv, err := kv.NewServer(kv.Config{Raft: raft.Config{
			ID: id, Peers: ids, Transport: m.Transport(net.Transport(id)), Storage: m.Storage(raft.NewMemoryStorage()),
			ElectionTimeout: 150 * time.Millisecond, HeartbeatInterval: 30 * time.Millisecond,
			RPCTimeout: 100 * time.Millisecond,
		}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(srv.Stop)
		m.SetSource(srv)
		net.Register(id, srv.Node())
		ms[id], srvs[id] = m, srv
	}
	var leader string
	for deadline := time.Now().Add(5 * time.Second); leader == "" && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		for _, id := range ids {
			if _, ok := srvs[id].Node().State(); ok {
				leader = id
			}
		}
	}
	if leader == "" {
		t.Fatal("no leader")
	}
	m := ms[leader]
	api := server.New(srvs[leader], nil, server.Options{Observer: m, Metrics: m.Handler()})
	ts := httptest.NewServer(api)
	defer ts.Close()

	for i := range 10 {
		req, _ := http.NewRequest(http.MethodPut, fmt.Sprintf("%s/v1/kv/k%d", ts.URL, i), strings.NewReader("v"))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("put: %s", resp.Status)
		}
	}
	resp, err := http.Get(ts.URL + "/v1/kv/missing")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	resp, err = http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	body := string(raw)
	requireLines(t, body,
		"raftkv_raft_is_leader 1",
		"raftkv_kv_keys 10",
		`raftkv_http_requests_total{code="200",route="PUT /v1/kv/{key...}"} 10`,
		`raftkv_http_requests_total{code="404",route="GET /v1/kv/{key...}"} 1`,
	)
	for _, prefix := range []string{
		`raftkv_raft_rpc_duration_seconds_count{outcome="ok",rpc="append_entries"} `,
		`raftkv_raft_rpc_duration_seconds_count{outcome="ok",rpc="heartbeat"} `,
		"raftkv_wal_append_duration_seconds_count ",
		"go_goroutines ",
	} {
		if !strings.Contains(body, "\n"+prefix) {
			t.Errorf("missing %q", prefix)
		}
	}
	// Per-key paths must never become label values.
	if strings.Contains(body, "/v1/kv/k3") {
		t.Error("raw request path leaked into labels")
	}
}
