package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/client"
	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/raft"
	"github.com/mananbatraa/raft-kv-store/server"
	"github.com/mananbatraa/raft-kv-store/transport/httpraft"
)

// swapHandler lets a test "crash" a node (serve 503s, like a dead process
// behind a load balancer) and restart it without changing its address.
type swapHandler struct {
	mu sync.RWMutex
	h  http.Handler
}

func (s *swapHandler) set(h http.Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.h = h
}

func (s *swapHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	h := s.h
	s.mu.RUnlock()
	if h == nil {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	h.ServeHTTP(w, r)
}

type httpCluster struct {
	t       *testing.T
	ids     []string
	urls    map[string]string
	dirs    map[string]string
	swaps   map[string]*swapHandler
	mu      sync.Mutex
	servers map[string]*kv.Server
	stores  map[string]*raft.FileStorage
	joiners map[string]bool
	// kvCfg, when set, adjusts each node's kv.Config before it starts.
	kvCfg func(*kv.Config)
}

func newHTTPCluster(t *testing.T, n int, opts ...func(*httpCluster)) *httpCluster {
	t.Helper()
	c := &httpCluster{t: t, urls: map[string]string{}, dirs: map[string]string{},
		swaps: map[string]*swapHandler{}, servers: map[string]*kv.Server{}, stores: map[string]*raft.FileStorage{},
		joiners: map[string]bool{}}
	for _, o := range opts {
		o(c)
	}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("n%d", i+1)
		c.ids = append(c.ids, id)
		sw := &swapHandler{}
		ts := httptest.NewServer(sw)
		t.Cleanup(ts.Close)
		c.swaps[id], c.urls[id], c.dirs[id] = sw, ts.URL, t.TempDir()
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
	})
	return c
}

func (c *httpCluster) start(id string) {
	storage, err := raft.NewFileStorage(c.dirs[id])
	if err != nil {
		c.t.Fatal(err)
	}
	cfg := kv.Config{
		Raft: raft.Config{
			ID: id, Peers: c.ids, Join: c.joiners[id], Transport: httpraft.NewTransport(c.urls), Storage: storage,
			ElectionTimeout: 150 * time.Millisecond, HeartbeatInterval: 30 * time.Millisecond,
			RPCTimeout: 100 * time.Millisecond,
		},
		MaxRaftState: 2000, // small, so the test exercises snapshots on disk
	}
	if c.kvCfg != nil {
		c.kvCfg(&cfg)
	}
	srv, err := kv.NewServer(cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.servers[id] = srv
	c.stores[id] = storage
	c.mu.Unlock()
	c.swaps[id].set(server.New(srv, srv.Node(), server.Options{Peers: c.urls, Membership: srv.Node(),
		WatchProgressInterval: 200 * time.Millisecond}))
}

// addJoiner starts a new server with no configuration, ready to be added.
func (c *httpCluster) addJoiner(id string) string {
	sw := &swapHandler{}
	ts := httptest.NewServer(sw)
	c.t.Cleanup(ts.Close)
	c.swaps[id], c.urls[id], c.dirs[id] = sw, ts.URL, c.t.TempDir()
	c.joiners[id] = true
	c.ids = append(c.ids, id)
	c.start(id)
	c.t.Cleanup(func() { c.stop(id) })
	return ts.URL
}

func (c *httpCluster) stop(id string) {
	c.swaps[id].set(nil)
	c.mu.Lock()
	srv, store := c.servers[id], c.stores[id]
	delete(c.servers, id)
	delete(c.stores, id)
	c.mu.Unlock()
	if srv != nil {
		srv.Stop()
	}
	if store != nil {
		_ = store.Close()
	}
}

func (c *httpCluster) leader() string {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for id, s := range c.servers {
			if _, ok := s.Node().State(); ok {
				c.mu.Unlock()
				return id
			}
		}
		c.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return ""
}

func (c *httpCluster) endpoints() []string {
	out := make([]string, 0, len(c.ids))
	for _, id := range c.ids {
		out = append(out, c.urls[id])
	}
	return out
}

func TestHTTPClusterEndToEnd(t *testing.T) {
	c := newHTTPCluster(t, 3)
	cl, err := client.New(c.endpoints(), client.WithBackoff(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := cl.Put(ctx, "greeting", "hello"); err != nil {
		t.Fatalf("put: %v", err)
	}
	for _, mode := range []client.Consistency{client.Linearizable, client.LogRead} {
		v, found, err := cl.Get(ctx, "greeting", mode)
		if err != nil || !found || v != "hello" {
			t.Fatalf("get (%s) = %q %v %v", mode, v, found, err)
		}
	}
	if v, err := cl.Append(ctx, "greeting", ", world"); err != nil || v != "hello, world" {
		t.Fatalf("append = %q %v", v, err)
	}
	old := "hello, world"
	if ok, _, err := cl.CAS(ctx, "greeting", &old, "hi"); err != nil || !ok {
		t.Fatalf("cas = %v %v", ok, err)
	}
	if ok, cur, err := cl.CAS(ctx, "greeting", nil, "x"); err != nil || ok || cur != "hi" {
		t.Fatalf("cas expect-absent on existing key = %v %q %v", ok, cur, err)
	}
	if existed, err := cl.Delete(ctx, "greeting"); err != nil || !existed {
		t.Fatalf("delete = %v %v", existed, err)
	}
	if _, found, err := cl.Get(ctx, "greeting", client.Linearizable); err != nil || found {
		t.Fatalf("get after delete: found=%v err=%v", found, err)
	}

	// Hierarchical keys round-trip through the client and the API.
	for _, key := range []string{"users/42/name", "a//b", "/abs", "dir/", "sp ace?#%"} {
		if err := cl.Put(ctx, key, "val:"+key); err != nil {
			t.Fatalf("put %q: %v", key, err)
		}
		if v, found, err := cl.Get(ctx, key, client.Linearizable); err != nil || !found || v != "val:"+key {
			t.Fatalf("get %q = %q %v %v", key, v, found, err)
		}
		if existed, err := cl.Delete(ctx, key); err != nil || !existed {
			t.Fatalf("delete %q = %v %v", key, existed, err)
		}
	}

	// Write enough to force snapshots to disk, then fail over the leader.
	for i := 0; i < 100; i++ {
		if err := cl.Put(ctx, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put k%d: %v", i, err)
		}
	}
	leader := c.leader()
	c.stop(leader)
	if err := cl.Put(ctx, "after-failover", "yes"); err != nil {
		t.Fatalf("put after failover: %v", err)
	}
	if v, _, err := cl.Get(ctx, "k42", client.Linearizable); err != nil || v != "v42" {
		t.Fatalf("k42 after failover = %q %v", v, err)
	}

	// The old leader restarts from its data directory and catches up.
	c.start(leader)
	if err := cl.Put(ctx, "after-restart", "yes"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		c.mu.Lock()
		st := c.servers[leader].Stats()
		c.mu.Unlock()
		if st.Applied > 0 && st.Keys == 102 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted node did not catch up: %+v", st)
		}
		time.Sleep(20 * time.Millisecond)
	}

	raw, err := cl.Status(ctx, c.urls[leader])
	if err != nil {
		t.Fatal(err)
	}
	var st kv.Stats
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatal(err)
	}
	if st.Raft.ID != leader || st.Raft.SnapshotIndex == 0 {
		t.Fatalf("status = %+v (expected snapshots)", st)
	}
}

// TestHTTPFollowerReads: with consistency=follower the client spreads
// reads over every node, followers forward ReadIndex to the leader over
// the HTTP transport, and every read sees the write that preceded it.
func TestHTTPFollowerReads(t *testing.T) {
	c := newHTTPCluster(t, 3)
	cl, err := client.New(c.endpoints(), client.WithBackoff(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range 30 {
		want := fmt.Sprint(i)
		if err := cl.Put(ctx, "counter", want); err != nil {
			t.Fatalf("put: %v", err)
		}
		v, found, err := cl.Get(ctx, "counter", client.Follower)
		if err != nil || !found || v != want {
			t.Fatalf("follower read after put %q = %q %v %v", want, v, found, err)
		}
	}
	leader := c.leader()
	served := map[string]uint64{}
	for id, url := range c.urls {
		raw, err := cl.Status(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		var st kv.Stats
		if err := json.Unmarshal(raw, &st); err != nil {
			t.Fatal(err)
		}
		served[id] = st.Raft.FollowerReads
		if id == leader && st.Raft.ReadIndexRequests == 0 {
			t.Fatalf("leader answered no forwarded ReadIndex: %+v", st.Raft)
		}
	}
	var followers uint64
	for id, n := range served {
		if id != leader {
			followers += n
		}
	}
	// Reads rotate over 3 nodes, so about two thirds land on followers.
	if followers < 10 {
		t.Fatalf("followers served %d of 30 reads (%v)", followers, served)
	}
}

func TestClientWriteIdempotentAcrossRetries(t *testing.T) {
	c := newHTTPCluster(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cl, _ := client.New(c.endpoints())
	if err := cl.Put(ctx, "k", ""); err != nil {
		t.Fatal(err)
	}
	leaderURL := c.urls[c.leader()]
	// Replay the same request (same client ID and sequence) three times, as
	// a client would after timeouts.
	for i := 0; i < 3; i++ {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, leaderURL+"/v1/kv/k",
			jsonBody(`{"op":"append","value":"x"}`))
		req.Header.Set(server.HeaderClientID, "replayer")
		req.Header.Set(server.HeaderSeq, "1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("attempt %d: %s", i, resp.Status)
		}
	}
	if v, _, err := cl.Get(ctx, "k", client.Linearizable); err != nil || v != "x" {
		t.Fatalf("value %q (%v): duplicate applied", v, err)
	}
}

func TestClientErrors(t *testing.T) {
	if _, err := client.New(nil); err == nil {
		t.Fatal("expected error for no endpoints")
	}
	c := newHTTPCluster(t, 1)
	cl, _ := client.New(c.endpoints())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// A 4xx is not retried and surfaces as an APIError.
	_, _, err := cl.Get(ctx, "k", client.Consistency("psychic"))
	if apiErr, ok := err.(*client.APIError); !ok || apiErr.Status != http.StatusBadRequest {
		t.Fatalf("err = %v, want 400 APIError", err)
	}
	// An unreachable cluster times out with the context.
	dead, _ := client.New([]string{"http://127.0.0.1:1"}, client.WithBackoff(time.Millisecond))
	short, cancel2 := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel2()
	if err := dead.Put(short, "k", "v"); err == nil {
		t.Fatal("expected error from unreachable cluster")
	}
	if _, err := cl.Status(ctx, "http://127.0.0.1:1"); err == nil {
		t.Fatal("expected status error")
	}
}

func TestHTTPMembershipChanges(t *testing.T) {
	c := newHTTPCluster(t, 3)
	cl, err := client.New(c.endpoints(), client.WithBackoff(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range 20 {
		if err := cl.Put(ctx, fmt.Sprintf("k%d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}

	// Validation errors are not retried.
	var apiErr *client.APIError
	if _, err := cl.AddMember(ctx, "n9", "not a url"); !errors.As(err, &apiErr) || apiErr.Status != http.StatusBadRequest {
		t.Fatalf("bad addr: %v", err)
	}

	// Add a fourth server that was started with -join.
	url4 := c.addJoiner("n4")
	resp, err := cl.AddMember(ctx, "n4", url4)
	if err != nil {
		t.Fatalf("add member: %v", err)
	}
	if len(resp.Members) != 4 {
		t.Fatalf("members after add: %+v", resp.Members)
	}
	for _, m := range resp.Members {
		if m.Addr != c.urls[m.ID] {
			t.Fatalf("member %s has addr %q, want %q", m.ID, m.Addr, c.urls[m.ID])
		}
	}
	if err := cl.Put(ctx, "after-add", "yes"); err != nil {
		t.Fatal(err)
	}
	// The new server has the whole history.
	only4, _ := client.New([]string{url4})
	deadline := time.Now().Add(5 * time.Second)
	for {
		v, found, err := only4.Get(ctx, "after-add", client.Stale)
		if err == nil && found && v == "yes" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("new member never caught up: %q %v %v", v, found, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if v, _, err := only4.Get(ctx, "k3", client.Stale); err != nil || v != "v" {
		t.Fatalf("k3 on new member = %q %v", v, err)
	}

	// Remove the current leader; the others carry on.
	leader := c.leader()
	if resp, err = cl.RemoveMember(ctx, leader); err != nil {
		t.Fatalf("remove leader: %v", err)
	}
	if len(resp.Members) != 3 {
		t.Fatalf("members after remove: %+v", resp.Members)
	}
	rest := make([]string, 0, 3)
	for _, id := range c.ids {
		if id != leader {
			rest = append(rest, c.urls[id])
		}
	}
	cl2, _ := client.New(rest, client.WithBackoff(10*time.Millisecond))
	if err := cl2.Put(ctx, "after-remove", "yes"); err != nil {
		t.Fatalf("put after removing leader: %v", err)
	}
	mr, err := cl2.Members(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if mr.LeaderID == leader || mr.LeaderID == "" {
		t.Fatalf("leader after removal = %q", mr.LeaderID)
	}
}

func TestHTTPLeadershipTransfer(t *testing.T) {
	c := newHTTPCluster(t, 3)
	cl, err := client.New(c.endpoints(), client.WithBackoff(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cl.Put(ctx, "before", "1"); err != nil {
		t.Fatal(err)
	}
	old := c.leader()
	var target string
	for _, id := range c.ids {
		if id != old {
			target = id
			break
		}
	}
	resp, err := cl.TransferLeadership(ctx, target)
	if err != nil {
		t.Fatalf("transfer: %v", err)
	}
	if resp.LeaderID != target {
		t.Fatalf("leader after transfer = %q, want %q", resp.LeaderID, target)
	}
	if v, _, err := cl.Get(ctx, "before", client.Linearizable); err != nil || v != "1" {
		t.Fatalf("get after transfer = %q, %v", v, err)
	}
	if err := cl.Put(ctx, "after", "2"); err != nil {
		t.Fatal(err)
	}

	// Empty target: any other voter.
	if resp, err = cl.TransferLeadership(ctx, ""); err != nil || resp.LeaderID == target || resp.LeaderID == "" {
		t.Fatalf("transfer to any = %+v, %v", resp, err)
	}
	var apiErr *client.APIError
	if _, err := cl.TransferLeadership(ctx, "nobody"); !errors.As(err, &apiErr) || apiErr.Status != http.StatusBadRequest {
		t.Fatalf("transfer to non-member: %v", err)
	}
}
