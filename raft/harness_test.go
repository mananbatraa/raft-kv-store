package raft_test

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/raft"
	"github.com/mananbatraa/raft-kv-store/simnet"
)

const (
	testElectionTimeout = 150 * time.Millisecond
	testHeartbeat       = 30 * time.Millisecond
	testRPCTimeout      = 100 * time.Millisecond
)

// testSeed returns RAFT_TEST_SEED if set, otherwise a fresh seed. Failing
// tests log the seed so the fault schedule can be replayed.
func testSeed(t *testing.T) int64 {
	if s := os.Getenv("RAFT_TEST_SEED"); s != "" {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatalf("bad RAFT_TEST_SEED: %v", err)
		}
		return v
	}
	return time.Now().UnixNano()
}

type cluster struct {
	t    *testing.T
	seed int64
	rng  *rand.Rand
	net  *simnet.Network
	ids  []string

	snapshotEvery int
	opts          func(*raft.Config)

	mu        sync.Mutex
	nodes     map[string]*raft.Node
	stores    map[string]*raft.MemoryStorage
	stopApply map[string]chan struct{}
	applyDone map[string]chan struct{}
	connected map[string]bool
	joiners   map[string]bool
	logs      map[string]map[uint64]string // node -> index -> command
	applied   map[string]uint64
	applyErr  string
	maxIndex  uint64
}

type clusterOption func(*cluster)

func withSnapshots(every int) clusterOption { return func(c *cluster) { c.snapshotEvery = every } }
func withConfig(f func(*raft.Config)) clusterOption {
	return func(c *cluster) { c.opts = f }
}

func newCluster(t *testing.T, n int, reliable bool, opts ...clusterOption) *cluster {
	t.Helper()
	seed := testSeed(t)
	c := &cluster{
		t:         t,
		seed:      seed,
		rng:       rand.New(rand.NewSource(seed)), //nolint:gosec // test
		net:       simnet.New(seed),
		nodes:     make(map[string]*raft.Node),
		stores:    make(map[string]*raft.MemoryStorage),
		stopApply: make(map[string]chan struct{}),
		applyDone: make(map[string]chan struct{}),
		connected: make(map[string]bool),
		joiners:   make(map[string]bool),
		logs:      make(map[string]map[uint64]string),
		applied:   make(map[string]uint64),
	}
	for _, o := range opts {
		o(c)
	}
	c.net.SetReliable(reliable)
	for i := 0; i < n; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i))
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("replay with RAFT_TEST_SEED=%d", c.seed)
		}
		c.cleanup()
	})
	return c
}

func (c *cluster) cleanup() {
	for _, id := range c.ids {
		c.crash(id)
	}
}

// start boots node id from its (possibly crashed) storage and connects it.
func (c *cluster) start(id string) {
	c.crash(id)
	c.mu.Lock()
	store := c.stores[id]
	if store == nil {
		store = raft.NewMemoryStorage()
	} else {
		store = store.Clone()
	}
	c.stores[id] = store
	c.logs[id] = make(map[uint64]string)
	c.applied[id] = 0
	join := c.joiners[id]
	c.mu.Unlock()

	applyCh := make(chan raft.ApplyMsg)
	cfg := raft.Config{
		ID: id, Peers: c.ids, Join: join,
		Transport: c.net.Transport(id), Storage: store, ApplyCh: applyCh,
		ElectionTimeout: testElectionTimeout, HeartbeatInterval: testHeartbeat,
		RPCTimeout: testRPCTimeout, Seed: c.rng.Int63(),
	}
	if c.opts != nil {
		c.opts(&cfg)
	}
	node, err := raft.NewNode(cfg)
	if err != nil {
		c.t.Fatalf("start %s: %v", id, err)
	}
	stop, done := make(chan struct{}), make(chan struct{})
	c.mu.Lock()
	c.nodes[id] = node
	c.stopApply[id] = stop
	c.applyDone[id] = done
	c.connected[id] = true
	c.mu.Unlock()
	go c.applier(id, node, applyCh, stop, done)
	c.net.Register(id, node)
}

// join starts a new server id with no configuration, ready to be added
// with AddMember.
func (c *cluster) join(id string) {
	c.mu.Lock()
	c.ids = append(c.ids, id)
	c.joiners[id] = true
	c.mu.Unlock()
	c.start(id)
}

// crash disconnects and stops node id. Its storage survives, as on disk.
func (c *cluster) crash(id string) {
	c.net.Disconnect(id)
	c.mu.Lock()
	node := c.nodes[id]
	stop, done := c.stopApply[id], c.applyDone[id]
	delete(c.nodes, id)
	c.connected[id] = false
	if store := c.stores[id]; store != nil {
		// Freeze the "disk" so a zombie write after the crash is ignored.
		c.stores[id] = store.Clone()
	}
	c.mu.Unlock()
	if node != nil {
		node.Stop()
		close(stop)
		<-done
	}
}

func (c *cluster) disconnect(id string) {
	c.net.Disconnect(id)
	c.mu.Lock()
	c.connected[id] = false
	c.mu.Unlock()
}

func (c *cluster) connect(id string) {
	c.net.Connect(id)
	c.mu.Lock()
	c.connected[id] = true
	c.mu.Unlock()
}

func (c *cluster) isConnected(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected[id] && c.nodes[id] != nil
}

func (c *cluster) node(id string) *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

type testSnapshot struct {
	Index uint64
	Log   map[uint64]string
}

func (c *cluster) applier(id string, node *raft.Node, ch <-chan raft.ApplyMsg, stop, done chan struct{}) {
	defer close(done)
	for {
		var m raft.ApplyMsg
		select {
		case <-stop:
			return
		case m = <-ch:
		}
		if m.IsSnapshot {
			var s testSnapshot
			if err := gob.NewDecoder(bytes.NewReader(m.Snapshot)).Decode(&s); err != nil {
				c.fail("%s: decode snapshot: %v", id, err)
				continue
			}
			c.mu.Lock()
			if m.SnapshotIndex > c.applied[id] {
				c.logs[id] = s.Log
				c.applied[id] = m.SnapshotIndex
			}
			c.mu.Unlock()
			continue
		}
		c.mu.Lock()
		if m.Index <= c.applied[id] {
			c.mu.Unlock()
			continue // covered by a snapshot we already installed
		}
		if m.Index != c.applied[id]+1 {
			c.mu.Unlock()
			c.fail("%s: applied index %d out of order (last %d)", id, m.Index, c.applied[id])
			continue
		}
		c.applied[id] = m.Index
		if m.Type == raft.EntryCommand {
			cmd := string(m.Data)
			for other, log := range c.logs {
				if prev, ok := log[m.Index]; ok && prev != cmd && c.applyErr == "" {
					c.applyErr = fmt.Sprintf("index %d: %s applied %q but %s applied %q",
						m.Index, id, cmd, other, prev)
				}
			}
			c.logs[id][m.Index] = cmd
			if m.Index > c.maxIndex {
				c.maxIndex = m.Index
			}
		}
		snap := c.snapshotEvery > 0 && m.Index%uint64(c.snapshotEvery) == 0
		var data []byte
		if snap {
			var buf bytes.Buffer
			if err := gob.NewEncoder(&buf).Encode(testSnapshot{Index: m.Index, Log: c.logs[id]}); err != nil {
				c.mu.Unlock()
				c.fail("encode snapshot: %v", err)
				continue
			}
			data = buf.Bytes()
		}
		c.mu.Unlock()
		if snap {
			if err := node.Snapshot(m.Index, data); err != nil && err != raft.ErrStopped {
				c.fail("%s: snapshot at %d: %v", id, m.Index, err)
			}
		}
	}
}

func (c *cluster) fail(format string, args ...any) {
	c.mu.Lock()
	if c.applyErr == "" {
		c.applyErr = fmt.Sprintf(format, args...)
	}
	c.mu.Unlock()
}

func (c *cluster) checkApplyErr() {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.applyErr != "" {
		c.t.Fatal(c.applyErr)
	}
}

// checkOneLeader waits for exactly one leader among connected nodes and
// returns it.
func (c *cluster) checkOneLeader() string {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
		leaders := make(map[uint64][]string)
		for _, id := range c.ids {
			if !c.isConnected(id) {
				continue
			}
			if term, ok := c.node(id).State(); ok {
				leaders[term] = append(leaders[term], id)
			}
		}
		var lastTerm uint64
		for term, ls := range leaders {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
			lastTerm = max(lastTerm, term)
		}
		if len(leaders) > 0 {
			return leaders[lastTerm][0]
		}
	}
	c.t.Fatal("expected one leader, got none")
	return ""
}

func (c *cluster) checkNoLeader() {
	c.t.Helper()
	for _, id := range c.ids {
		if !c.isConnected(id) {
			continue
		}
		if _, ok := c.node(id).State(); ok {
			c.t.Fatalf("expected no leader among connected nodes, but %s claims to be", id)
		}
	}
}

func (c *cluster) checkTerms() uint64 {
	c.t.Helper()
	var term uint64
	for _, id := range c.ids {
		if !c.isConnected(id) {
			continue
		}
		t, _ := c.node(id).State()
		if term == 0 {
			term = t
		} else if t != term {
			c.t.Fatalf("nodes disagree on term: %d vs %d", term, t)
		}
	}
	return term
}

// nCommitted returns how many nodes have applied index and the command.
func (c *cluster) nCommitted(index uint64) (int, string) {
	c.checkApplyErr()
	c.mu.Lock()
	defer c.mu.Unlock()
	count, cmd := 0, ""
	for _, id := range c.ids {
		if v, ok := c.logs[id][index]; ok {
			count++
			cmd = v
		}
	}
	return count, cmd
}

// one proposes cmd and waits until at least expected nodes applied it. With
// retry, it re-proposes if leadership changed before commit.
func (c *cluster) one(cmd string, expected int, retry bool) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	start := 0
	for time.Now().Before(deadline) {
		var index uint64
		found := false
		for i := 0; i < len(c.ids); i++ {
			id := c.ids[(start+i)%len(c.ids)]
			if !c.isConnected(id) {
				continue
			}
			if idx, _, err := c.node(id).Propose([]byte(cmd)); err == nil {
				index, found = idx, true
				break
			}
		}
		start++
		if !found {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		t1 := time.Now()
		for time.Since(t1) < 2*time.Second {
			n, got := c.nCommitted(index)
			if n > 0 && n >= expected && got == cmd {
				return index
			}
			time.Sleep(20 * time.Millisecond)
		}
		if !retry {
			c.t.Fatalf("one(%q) failed to reach agreement", cmd)
		}
	}
	c.t.Fatalf("one(%q) failed to reach agreement in time", cmd)
	return 0
}

// wait waits until at least n nodes applied index, giving up early if the
// term moves past startTerm (the entry may have been lost).
func (c *cluster) wait(index uint64, n int, startTerm uint64) string {
	c.t.Helper()
	to := 10 * time.Millisecond
	for iters := 0; iters < 30; iters++ {
		if nc, _ := c.nCommitted(index); nc >= n {
			break
		}
		time.Sleep(to)
		if to < time.Second {
			to *= 2
		}
		if startTerm > 0 {
			for _, id := range c.ids {
				if node := c.node(id); node != nil {
					if t, _ := node.State(); t > startTerm {
						return ""
					}
				}
			}
		}
	}
	nc, cmd := c.nCommitted(index)
	if nc < n {
		c.t.Fatalf("only %d decided for index %d; wanted %d", nc, index, n)
	}
	return cmd
}

func (c *cluster) others(id string) []string {
	var out []string
	for _, o := range c.ids {
		if o != id {
			out = append(out, o)
		}
	}
	return out
}
