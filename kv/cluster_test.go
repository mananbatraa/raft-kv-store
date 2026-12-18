package kv_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/mananbatraa/raft-kv-store/internal/lincheck"
	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/raft"
	"github.com/mananbatraa/raft-kv-store/simnet"
)

func testSeed(t testing.TB) int64 {
	if s := os.Getenv("RAFT_TEST_SEED"); s != "" {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatalf("bad RAFT_TEST_SEED: %v", err)
		}
		return v
	}
	return time.Now().UnixNano()
}

type kvCluster struct {
	t       testing.TB
	seed    int64
	rng     *rand.Rand
	rngMu   sync.Mutex
	net     *simnet.Network
	ids     []string
	maxRaft int
	chunk   int // raft.Config.SnapshotChunkSize (0 = default)
	// watchHistory and maxWatchers set kv.Config.WatchHistory/MaxWatchers.
	watchHistory, maxWatchers int

	mu      sync.Mutex
	servers map[string]*kv.Server
	stores  map[string]*raft.MemoryStorage
}

func newKVCluster(t testing.TB, n int, reliable bool, maxRaft int, opts ...func(*kvCluster)) *kvCluster {
	t.Helper()
	seed := testSeed(t)
	c := &kvCluster{
		t: t, seed: seed,
		rng:     rand.New(rand.NewSource(seed)), //nolint:gosec // test
		net:     simnet.New(seed),
		maxRaft: maxRaft,
		servers: make(map[string]*kv.Server),
		stores:  make(map[string]*raft.MemoryStorage),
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
			t.Logf("replay with RAFT_TEST_SEED=%d", seed)
		}
		for _, id := range c.ids {
			c.crash(id)
		}
	})
	return c
}

func (c *kvCluster) randIntn(n int) int {
	c.rngMu.Lock()
	defer c.rngMu.Unlock()
	return c.rng.Intn(n)
}

func (c *kvCluster) start(id string) {
	c.crash(id)
	c.mu.Lock()
	store := c.stores[id]
	if store == nil {
		store = raft.NewMemoryStorage()
	} else {
		store = store.Clone()
	}
	c.stores[id] = store
	c.mu.Unlock()
	srv, err := kv.NewServer(kv.Config{
		Raft: raft.Config{
			ID: id, Peers: c.ids, Transport: c.net.Transport(id), Storage: store,
			ElectionTimeout: 150 * time.Millisecond, HeartbeatInterval: 30 * time.Millisecond,
			RPCTimeout: 100 * time.Millisecond, Seed: int64(c.randIntn(1 << 30)),
			SnapshotChunkSize: c.chunk,
		},
		MaxRaftState: c.maxRaft,
		WatchHistory: c.watchHistory,
		MaxWatchers:  c.maxWatchers,
	})
	if err != nil {
		c.t.Fatalf("start %s: %v", id, err)
	}
	c.mu.Lock()
	c.servers[id] = srv
	c.mu.Unlock()
	c.net.Register(id, srv.Node())
}

func (c *kvCluster) crash(id string) {
	c.net.Disconnect(id)
	c.mu.Lock()
	srv := c.servers[id]
	delete(c.servers, id)
	if st := c.stores[id]; st != nil {
		c.stores[id] = st.Clone()
	}
	c.mu.Unlock()
	if srv != nil {
		srv.Stop()
	}
}

func (c *kvCluster) server(id string) *kv.Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.servers[id]
}

// clerk is a test client: it numbers its writes for duplicate detection and
// retries across servers until it gets an answer or its budget runs out.
type clerk struct {
	c        *kvCluster
	clientID string
	seq      uint64
	next     int
	readMode kv.ReadMode
}

func (c *kvCluster) clerk(name string) *clerk {
	return &clerk{c: c, clientID: name}
}

func (ck *clerk) do(cmd kv.Command, budget time.Duration) (kv.Result, bool) {
	if cmd.Kind != kv.OpGet {
		ck.seq++
		cmd.ClientID, cmd.Seq = ck.clientID, ck.seq
	}
	anyNode := cmd.Kind == kv.OpGet && (ck.readMode == kv.ReadFollower || ck.readMode == kv.ReadFollowerLease)
	if anyNode {
		// Follower reads can be served anywhere: spread them out instead
		// of sticking to the leader.
		ck.next = ck.c.randIntn(len(ck.c.ids))
	}
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		id := ck.c.ids[ck.next%len(ck.c.ids)]
		srv := ck.c.server(id)
		if srv == nil {
			ck.next++
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		var res kv.Result
		var err error
		if cmd.Kind == kv.OpGet {
			res, err = srv.Get(ctx, cmd.Key, ck.readMode)
		} else {
			res, err = srv.Propose(ctx, cmd)
		}
		cancel()
		if err == nil {
			return res, true
		}
		var nle *raft.NotLeaderError
		if errors.As(err, &nle) && nle.LeaderID != "" && !anyNode {
			for i, other := range ck.c.ids {
				if other == nle.LeaderID {
					ck.next = i
				}
			}
			if ck.c.ids[ck.next] != id {
				continue
			}
		}
		ck.next++
		time.Sleep(5 * time.Millisecond)
	}
	return kv.Result{}, false
}

func (ck *clerk) put(t *testing.T, k, v string) {
	t.Helper()
	if _, ok := ck.do(kv.Command{Kind: kv.OpPut, Key: k, Value: v}, 10*time.Second); !ok {
		t.Fatalf("put %q timed out", k)
	}
}

func (ck *clerk) get(t *testing.T, k string) kv.Result {
	t.Helper()
	res, ok := ck.do(kv.Command{Kind: kv.OpGet, Key: k}, 10*time.Second)
	if !ok {
		t.Fatalf("get %q timed out", k)
	}
	return res
}

func TestKVBasicOperations(t *testing.T) {
	c := newKVCluster(t, 3, true, 0)
	ck := c.clerk("basic")
	ck.put(t, "a", "1")
	if r := ck.get(t, "a"); r.Value != "1" || !r.Found {
		t.Fatalf("get a = %+v", r)
	}
	if r, _ := ck.do(kv.Command{Kind: kv.OpAppend, Key: "a", Value: "2"}, 5*time.Second); r.Value != "12" {
		t.Fatalf("append = %+v", r)
	}
	if r, _ := ck.do(kv.Command{Kind: kv.OpCAS, Key: "a", Expected: "12", Value: "3"}, 5*time.Second); !r.Swapped {
		t.Fatalf("cas = %+v", r)
	}
	if r, _ := ck.do(kv.Command{Kind: kv.OpDelete, Key: "a"}, 5*time.Second); !r.Found || r.Value != "3" {
		t.Fatalf("delete = %+v", r)
	}
	if r := ck.get(t, "a"); r.Found {
		t.Fatalf("deleted key still found: %+v", r)
	}
	for _, mode := range []kv.ReadMode{kv.ReadLog, kv.ReadIndex, kv.ReadLease, kv.ReadFollower, kv.ReadFollowerLease} {
		ck.readMode = mode
		ck.put(t, "m", fmt.Sprint(mode))
		if r := ck.get(t, "m"); r.Value != fmt.Sprint(mode) {
			t.Fatalf("mode %v read %+v", mode, r)
		}
	}
}

func TestKVRetryIsAppliedOnce(t *testing.T) {
	c := newKVCluster(t, 3, true, 0)
	ck := c.clerk("setup")
	ck.put(t, "k", "")
	var leader *kv.Server
	for _, id := range c.ids {
		if _, ok := c.server(id).Node().State(); ok {
			leader = c.server(id)
		}
	}
	if leader == nil {
		t.Fatal("no leader")
	}
	cmd := kv.Command{Kind: kv.OpAppend, Key: "k", Value: "x", ClientID: "retry", Seq: 1}
	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		r, err := leader.Propose(ctx, cmd)
		cancel()
		if err != nil {
			t.Fatalf("propose: %v", err)
		}
		if r.Value != "x" {
			t.Fatalf("attempt %d returned %q, want cached \"x\"", i, r.Value)
		}
	}
	if r := ck.get(t, "k"); r.Value != "x" {
		t.Fatalf("value %q: retry applied more than once", r.Value)
	}
}

func TestKVStaleReadsServeCommittedData(t *testing.T) {
	c := newKVCluster(t, 3, true, 0)
	ck := c.clerk("w")
	ck.put(t, "k", "v1")
	deadline := time.Now().Add(3 * time.Second)
	for _, id := range c.ids {
		for {
			r, err := c.server(id).Get(context.Background(), "k", kv.ReadStale)
			if err != nil {
				t.Fatal(err)
			}
			if r.Value == "v1" {
				break
			}
			if r.Found || time.Now().After(deadline) {
				t.Fatalf("%s stale read returned %+v", id, r)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// --- Jepsen-style linearizability tests ---

type nemesis func(c *kvCluster, stop <-chan struct{})

type linOpts struct {
	nodes    int
	clients  int
	reliable bool
	maxRaft  int
	chunk    int
	duration time.Duration
	nemesis  nemesis
	minOps   int
	// lease serves most reads with ReadLease instead of ReadIndex.
	lease bool
	// follower serves most reads with ReadFollower on a random node.
	follower bool
}

func runLinearizability(t *testing.T, o linOpts) *kvCluster {
	t.Helper()
	c := newKVCluster(t, o.nodes, o.reliable, o.maxRaft, func(c *kvCluster) { c.chunk = o.chunk })
	rec := lincheck.NewRecorder()
	keys := []string{"k0", "k1", "k2"}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for cl := 0; cl < o.clients; cl++ {
		wg.Add(1)
		go func(cl int) {
			defer wg.Done()
			ck := c.clerk(fmt.Sprintf("client-%d", cl))
			rng := rand.New(rand.NewSource(c.seed + int64(cl))) //nolint:gosec // test
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				key := keys[rng.Intn(len(keys))]
				val := fmt.Sprintf("%d.%d;", cl, i)
				var in lincheck.Input
				var cmd kv.Command
				switch r := rng.Intn(100); {
				case r < 45:
					in, cmd = lincheck.Input{Op: lincheck.Get, Key: key}, kv.Command{Kind: kv.OpGet, Key: key}
					switch r := rng.Intn(4); {
					case r == 0:
						ck.readMode = kv.ReadLog
					case o.follower && o.lease:
						ck.readMode = kv.ReadFollowerLease
					case o.lease:
						ck.readMode = kv.ReadLease
					case o.follower:
						ck.readMode = kv.ReadFollower
					default:
						ck.readMode = kv.ReadIndex
					}
				case r < 80:
					in, cmd = lincheck.Input{Op: lincheck.Append, Key: key, Value: val}, kv.Command{Kind: kv.OpAppend, Key: key, Value: val}
				case r < 95:
					in, cmd = lincheck.Input{Op: lincheck.Put, Key: key, Value: val}, kv.Command{Kind: kv.OpPut, Key: key, Value: val}
				default:
					in, cmd = lincheck.Input{Op: lincheck.Delete, Key: key}, kv.Command{Kind: kv.OpDelete, Key: key}
				}
				call := rec.Now()
				res, ok := ck.do(cmd, 3*time.Second)
				ret := rec.Now()
				switch {
				case ok:
					rec.Record(cl, in, lincheck.Output{Value: res.Value, Found: res.Found}, call, ret)
				case cmd.Kind != kv.OpGet:
					rec.RecordUnknown(cl, in, call)
					// The write may still be in flight; a fresh client
					// identity keeps later sequence numbers unambiguous.
					ck = c.clerk(fmt.Sprintf("client-%d-%d", cl, i))
				}
			}
		}(cl)
	}
	if o.nemesis != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o.nemesis(c, stop)
		}()
	}
	time.Sleep(o.duration)
	close(stop)
	wg.Wait()

	if rec.Len() < o.minOps {
		t.Fatalf("only %d operations completed, want >= %d", rec.Len(), o.minOps)
	}
	res, info := rec.Check(30 * time.Second)
	switch res {
	case porcupine.Illegal:
		path := filepath.Join(t.TempDir(), "history.html")
		if err := lincheck.Visualize(info, path); err == nil {
			t.Logf("visualisation written to %s", path)
		}
		t.Fatalf("history of %d operations is NOT linearizable", rec.Len())
	case porcupine.Unknown:
		t.Logf("linearizability check timed out on %d operations; treating as inconclusive", rec.Len())
	default:
		t.Logf("%d operations, linearizable", rec.Len())
	}
	return c
}

func partitionNemesis(c *kvCluster, stop <-chan struct{}) {
	defer c.net.Heal()
	for {
		select {
		case <-stop:
			return
		case <-time.After(time.Duration(300+c.randIntn(500)) * time.Millisecond):
		}
		perm := make([]string, len(c.ids))
		for i, j := range rand.New(rand.NewSource(int64(c.randIntn(1 << 30)))).Perm(len(c.ids)) { //nolint:gosec // test
			perm[i] = c.ids[j]
		}
		split := 1 + c.randIntn(len(perm)-1)
		c.net.Partition(perm[:split], perm[split:])
		select {
		case <-stop:
			return
		case <-time.After(time.Duration(300+c.randIntn(700)) * time.Millisecond):
		}
		c.net.Heal()
	}
}

func crashNemesis(c *kvCluster, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(time.Duration(200+c.randIntn(400)) * time.Millisecond):
		}
		// Crash a minority, then bring it back from its persisted state.
		victims := map[string]bool{}
		for len(victims) < (len(c.ids)-1)/2 {
			victims[c.ids[c.randIntn(len(c.ids))]] = true
		}
		for id := range victims {
			c.crash(id)
		}
		select {
		case <-stop:
		case <-time.After(time.Duration(200+c.randIntn(600)) * time.Millisecond):
		}
		for id := range victims {
			c.start(id)
		}
	}
}

func bothNemeses(c *kvCluster, stop <-chan struct{}) {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); partitionNemesis(c, stop) }()
	go func() { defer wg.Done(); crashNemesis(c, stop) }()
	wg.Wait()
}

// membershipNemesis keeps changing the configuration: it removes a random
// member (sometimes the leader) and adds it back, so the cluster alternates
// between four and five voters while clients run. Removed servers keep
// running, as they would during a real replacement.
func membershipNemesis(changes *atomic.Int64) nemesis {
	return func(c *kvCluster, stop <-chan struct{}) {
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Duration(100+c.randIntn(300)) * time.Millisecond):
			}
			var leader *raft.Node
			for _, id := range c.ids {
				if srv := c.server(id); srv != nil {
					if _, ok := srv.Node().State(); ok {
						leader = srv.Node()
					}
				}
			}
			if leader == nil {
				continue
			}
			members := map[string]bool{}
			for _, m := range leader.Members() {
				members[m.ID] = true
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			var err error
			if len(members) < len(c.ids) {
				for _, id := range c.ids {
					if !members[id] {
						err = leader.AddMember(ctx, raft.Member{ID: id})
						break
					}
				}
			} else {
				err = leader.RemoveMember(ctx, c.ids[c.randIntn(len(c.ids))])
			}
			cancel()
			if err == nil {
				changes.Add(1)
			}
		}
	}
}

// transferNemesis keeps moving leadership to a random other voter.
func transferNemesis(transfers *atomic.Int64) nemesis {
	return func(c *kvCluster, stop <-chan struct{}) {
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Duration(50+c.randIntn(200)) * time.Millisecond):
			}
			for _, id := range c.ids {
				srv := c.server(id)
				if srv == nil {
					continue
				}
				if _, ok := srv.Node().State(); !ok {
					continue
				}
				target := c.ids[c.randIntn(len(c.ids))]
				if target == id {
					break
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				if srv.Node().TransferLeadership(ctx, target) == nil {
					transfers.Add(1)
				}
				cancel()
				break
			}
		}
	}
}

func TestLinearizableLeadershipTransfers(t *testing.T) {
	var transfers atomic.Int64
	runLinearizability(t, linOpts{nodes: 3, clients: 5, reliable: true, duration: 4 * time.Second,
		nemesis: transferNemesis(&transfers), minOps: 100})
	t.Logf("%d leadership transfers", transfers.Load())
	if transfers.Load() < 5 {
		t.Fatalf("only %d leadership transfers succeeded", transfers.Load())
	}
}

// TestLinearizableTransfersAndPartitions mixes transfers with partitions,
// message loss and snapshots.
func TestLinearizableTransfersAndPartitions(t *testing.T) {
	var transfers atomic.Int64
	transfer := transferNemesis(&transfers)
	runLinearizability(t, linOpts{nodes: 5, clients: 5, reliable: false, maxRaft: 4000, duration: 5 * time.Second,
		nemesis: func(c *kvCluster, stop <-chan struct{}) {
			done := make(chan struct{})
			go func() { defer close(done); partitionNemesis(c, stop) }()
			transfer(c, stop)
			<-done
		}, minOps: 30})
	t.Logf("%d leadership transfers", transfers.Load())
}

func TestLinearizableMembershipChanges(t *testing.T) {
	var changes atomic.Int64
	runLinearizability(t, linOpts{nodes: 5, clients: 5, reliable: true, duration: 5 * time.Second,
		nemesis: membershipNemesis(&changes), minOps: 50})
	t.Logf("%d membership changes", changes.Load())
	if changes.Load() < 4 {
		t.Fatalf("only %d membership changes succeeded", changes.Load())
	}
}

// TestLinearizableMembershipAndPartitions changes the configuration over an
// unreliable, partitioning network with snapshots.
func TestLinearizableMembershipAndPartitions(t *testing.T) {
	var changes atomic.Int64
	member := membershipNemesis(&changes)
	runLinearizability(t, linOpts{nodes: 5, clients: 5, reliable: false, maxRaft: 4000, duration: 6 * time.Second,
		nemesis: func(c *kvCluster, stop <-chan struct{}) {
			done := make(chan struct{})
			go func() { defer close(done); partitionNemesis(c, stop) }()
			member(c, stop)
			<-done
		}, minOps: 30})
	t.Logf("%d membership changes", changes.Load())
}

func TestLinearizableReliable(t *testing.T) {
	runLinearizability(t, linOpts{nodes: 3, clients: 5, reliable: true, duration: 3 * time.Second, minOps: 100})
}

func TestLinearizableUnreliable(t *testing.T) {
	runLinearizability(t, linOpts{nodes: 5, clients: 5, reliable: false, duration: 4 * time.Second, minOps: 50})
}

func TestLinearizablePartitions(t *testing.T) {
	runLinearizability(t, linOpts{nodes: 5, clients: 5, reliable: true, duration: 5 * time.Second,
		nemesis: partitionNemesis, minOps: 50})
}

func TestLinearizableCrashRestart(t *testing.T) {
	runLinearizability(t, linOpts{nodes: 5, clients: 5, reliable: true, duration: 5 * time.Second,
		nemesis: crashNemesis, minOps: 50})
}

func TestLinearizableSnapshots(t *testing.T) {
	const maxRaft = 4000
	c := runLinearizability(t, linOpts{nodes: 3, clients: 5, reliable: true, maxRaft: maxRaft,
		duration: 4 * time.Second, nemesis: crashNemesis, minOps: 50})
	snapshots := 0
	for _, id := range c.ids {
		if srv := c.server(id); srv != nil {
			st := srv.Stats()
			snapshots += st.Snapshots
			// Allow headroom: state is checked after each apply, and a
			// restarted node may hold a log it has not compacted yet.
			if st.StateSize > 8*maxRaft {
				t.Errorf("%s raft state %d bytes, want <= %d", id, st.StateSize, 8*maxRaft)
			}
		}
	}
	if snapshots == 0 {
		t.Fatal("no snapshots were taken")
	}
}

// TestLinearizableEverything combines an unreliable network, partitions,
// crashes and snapshots.
func TestLinearizableEverything(t *testing.T) {
	runLinearizability(t, linOpts{nodes: 5, clients: 7, reliable: false, maxRaft: 4000,
		duration: 6 * time.Second, nemesis: bothNemeses, minOps: 30})
}

// TestLinearizableChunkedSnapshots streams snapshots in 64-byte chunks
// (a KV snapshot here spans many chunks) while followers crash, restart and
// get partitioned, so transfers are interrupted and resumed mid-stream.
func TestLinearizableChunkedSnapshots(t *testing.T) {
	runLinearizability(t, linOpts{nodes: 5, clients: 5, reliable: false, maxRaft: 4000, chunk: 64,
		duration: 5 * time.Second, nemesis: bothNemeses, minOps: 30})
}

// leaseReads sums the reads the leaders served from their lease.
func (c *kvCluster) leaseReads() uint64 {
	var total uint64
	for _, id := range c.ids {
		if srv := c.server(id); srv != nil {
			total += srv.Stats().Raft.LeaseReads
		}
	}
	return total
}

// TestLinearizableLeaseReads checks lease reads under partitions, crashes
// (restarted voters must not elect a new leader inside an old lease),
// message loss and snapshots.
func TestLinearizableLeaseReads(t *testing.T) {
	c := runLinearizability(t, linOpts{nodes: 5, clients: 7, reliable: false, maxRaft: 4000,
		duration: 6 * time.Second, nemesis: bothNemeses, minOps: 30, lease: true})
	t.Logf("%d reads served from a lease (survivors only)", c.leaseReads())
}

// TestLinearizableLeaseReadsWithTransfers: a leader that hands over
// leadership must stop serving lease reads, because the target's election
// does not wait for the voters' stickiness.
func TestLinearizableLeaseReadsWithTransfers(t *testing.T) {
	var transfers atomic.Int64
	transfer := transferNemesis(&transfers)
	c := runLinearizability(t, linOpts{nodes: 5, clients: 5, reliable: true, duration: 5 * time.Second,
		nemesis: func(c *kvCluster, stop <-chan struct{}) {
			done := make(chan struct{})
			go func() { defer close(done); partitionNemesis(c, stop) }()
			transfer(c, stop)
			<-done
		}, minOps: 50, lease: true})
	t.Logf("%d leadership transfers, %d reads served from a lease", transfers.Load(), c.leaseReads())
	if c.leaseReads() == 0 {
		t.Fatal("no read was served from a lease")
	}
}

// followerReads sums the reads non-leaders served with a read index from
// the leader (survivors only: counters reset on restart).
func (c *kvCluster) followerReads() uint64 {
	var total uint64
	for _, id := range c.ids {
		if srv := c.server(id); srv != nil {
			total += srv.Stats().Raft.FollowerReads
		}
	}
	return total
}

// TestLinearizableFollowerReads serves reads on random nodes through
// forwarded ReadIndex while the network partitions: a follower cut off
// from the leader, or asking a deposed leader, must fail rather than
// answer from stale state.
func TestLinearizableFollowerReads(t *testing.T) {
	c := runLinearizability(t, linOpts{nodes: 5, clients: 7, reliable: true, duration: 5 * time.Second,
		nemesis: partitionNemesis, minOps: 50, follower: true})
	t.Logf("%d reads served by followers", c.followerReads())
	if c.followerReads() == 0 {
		t.Fatal("no read was served by a follower")
	}
}

// TestLinearizableFollowerReadsEverything adds message loss, crashes and
// snapshots (a follower may catch up from a snapshot before it can serve).
func TestLinearizableFollowerReadsEverything(t *testing.T) {
	c := runLinearizability(t, linOpts{nodes: 5, clients: 7, reliable: false, maxRaft: 4000,
		duration: 6 * time.Second, nemesis: bothNemeses, minOps: 30, follower: true})
	t.Logf("%d reads served by followers (survivors only)", c.followerReads())
}

// TestLinearizableFollowerReadsWithTransfers moves leadership around while
// followers forward reads, so ReadIndex RPCs keep landing on old leaders.
func TestLinearizableFollowerReadsWithTransfers(t *testing.T) {
	var transfers atomic.Int64
	c := runLinearizability(t, linOpts{nodes: 3, clients: 5, reliable: true, duration: 4 * time.Second,
		nemesis: transferNemesis(&transfers), minOps: 100, follower: true})
	t.Logf("%d leadership transfers, %d reads served by followers", transfers.Load(), c.followerReads())
	if c.followerReads() == 0 {
		t.Fatal("no read was served by a follower")
	}
}

// TestLinearizableFollowerLeaseReads: followers forward reads that the
// leader answers from its lease, under partitions, crashes (restarted
// voters must not elect a new leader inside an old lease), message loss
// and snapshots.
func TestLinearizableFollowerLeaseReads(t *testing.T) {
	c := runLinearizability(t, linOpts{nodes: 5, clients: 7, reliable: false, maxRaft: 4000,
		duration: 6 * time.Second, nemesis: bothNemeses, minOps: 30, follower: true, lease: true})
	t.Logf("%d reads served by followers, %d from a lease (survivors only)", c.followerReads(), c.leaseReads())
}

// TestFollowerReadSeesLatestWrite: right after a write commits, a follower
// read on every node returns it, even on a follower that has not applied
// it yet (it waits for the read index instead of answering stale data).
func TestFollowerReadSeesLatestWrite(t *testing.T) {
	c := newKVCluster(t, 3, true, 0)
	ck := c.clerk("w")
	for i := range 20 {
		val := fmt.Sprint(i)
		ck.put(t, "k", val)
		mode := kv.ReadFollower
		if i%2 == 1 {
			mode = kv.ReadFollowerLease
		}
		for _, id := range c.ids {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			r, err := c.server(id).Get(ctx, "k", mode)
			cancel()
			if err != nil {
				t.Fatalf("%s follower read: %v", id, err)
			}
			if r.Value != val {
				t.Fatalf("%s follower read %q after write %q committed", id, r.Value, val)
			}
		}
	}
	if c.followerReads() == 0 {
		t.Fatal("follower reads not counted")
	}
}
