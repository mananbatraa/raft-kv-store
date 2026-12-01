package raft_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/raft"
)

// --- leader election ---

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3, true)
	c.checkOneLeader()
	time.Sleep(50 * time.Millisecond)
	term1 := c.checkTerms()
	if term1 < 1 {
		t.Fatalf("term is %d, want >= 1", term1)
	}
	// With no failures the term should stay put.
	time.Sleep(2 * testElectionTimeout * 3)
	if term2 := c.checkTerms(); term1 != term2 {
		t.Logf("warning: term changed from %d to %d with no failures", term1, term2)
	}
	c.checkOneLeader()
}

func TestReElection(t *testing.T) {
	c := newCluster(t, 3, true)
	leader1 := c.checkOneLeader()

	// Leader disconnects: a new one must be elected.
	c.disconnect(leader1)
	c.checkOneLeader()

	// The old leader rejoins: it must not disturb the new leader.
	c.connect(leader1)
	leader2 := c.checkOneLeader()

	// No quorum: no leader.
	c.disconnect(leader2)
	c.disconnect(c.others(leader2)[0])
	time.Sleep(4 * testElectionTimeout)
	c.checkNoLeader()

	// Quorum restored.
	c.connect(c.others(leader2)[0])
	c.checkOneLeader()

	c.connect(leader2)
	c.checkOneLeader()
}

func TestManyElections(t *testing.T) {
	c := newCluster(t, 7, true)
	c.checkOneLeader()
	for iter := 0; iter < 10; iter++ {
		perm := c.rng.Perm(len(c.ids))
		down := []string{c.ids[perm[0]], c.ids[perm[1]], c.ids[perm[2]]}
		for _, id := range down {
			c.disconnect(id)
		}
		// Four of seven remain: still a quorum.
		c.checkOneLeader()
		for _, id := range down {
			c.connect(id)
		}
	}
	c.checkOneLeader()
}

// --- log replication ---

func TestBasicAgree(t *testing.T) {
	c := newCluster(t, 3, true)
	for i := 1; i <= 3; i++ {
		if n, _ := c.nCommitted(uint64(i) + 1); n > 0 {
			t.Fatal("some have committed before Propose()")
		}
		c.one(fmt.Sprintf("cmd-%d", i), 3, false)
	}
}

func TestFollowerFailure(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("a", 3, false)
	leader1 := c.checkOneLeader()
	c.disconnect(c.others(leader1)[0])
	c.one("b", 2, false)
	time.Sleep(2 * testElectionTimeout)
	c.one("c", 2, false)

	// Disconnect the remaining follower: no more commits.
	leader2 := c.checkOneLeader()
	for _, id := range c.others(leader2) {
		c.disconnect(id)
	}
	index, _, err := c.node(leader2).Propose([]byte("d"))
	if err != nil {
		t.Fatalf("leader rejected Propose: %v", err)
	}
	time.Sleep(2 * testElectionTimeout)
	if n, _ := c.nCommitted(index); n > 0 {
		t.Fatalf("%d committed without a majority", n)
	}
}

func TestLeaderFailure(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("a", 3, false)
	leader1 := c.checkOneLeader()
	c.disconnect(leader1)
	c.one("b", 2, false)
	time.Sleep(2 * testElectionTimeout)
	c.one("c", 2, false)

	leader2 := c.checkOneLeader()
	c.disconnect(leader2)
	for _, id := range c.ids {
		if node := c.node(id); node != nil {
			_, _, _ = node.Propose([]byte("d"))
		}
	}
	time.Sleep(2 * testElectionTimeout)
	// Only one node left connected: nothing may commit. We can't know the
	// index, so check that no new command appeared anywhere.
	for i := uint64(1); i < 20; i++ {
		if _, cmd := c.nCommitted(i); cmd == "d" {
			t.Fatalf("command committed with only one live node")
		}
	}
}

func TestFailAgree(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("101", 3, false)
	leader := c.checkOneLeader()
	follower := c.others(leader)[0]
	c.disconnect(follower)
	c.one("102", 2, false)
	c.one("103", 2, false)
	time.Sleep(2 * testElectionTimeout)
	c.one("104", 2, false)
	c.one("105", 2, false)

	c.connect(follower)
	c.one("106", 3, true)
	time.Sleep(2 * testElectionTimeout)
	c.one("107", 3, true)
}

func TestFailNoAgree(t *testing.T) {
	c := newCluster(t, 5, true)
	c.one("10", 5, false)
	leader := c.checkOneLeader()
	others := c.others(leader)
	for _, id := range others[:3] {
		c.disconnect(id)
	}
	index, _, err := c.node(leader).Propose([]byte("20"))
	if err != nil {
		t.Fatalf("leader rejected Propose: %v", err)
	}
	time.Sleep(2 * testElectionTimeout)
	if n, _ := c.nCommitted(index); n > 0 {
		t.Fatalf("%d committed but no majority", n)
	}
	for _, id := range others[:3] {
		c.connect(id)
	}
	leader2 := c.checkOneLeader()
	if _, _, err := c.node(leader2).Propose([]byte("30")); err != nil {
		t.Fatalf("new leader rejected Propose: %v", err)
	}
	c.one("1000", 5, true)
}

func TestConcurrentProposals(t *testing.T) {
	c := newCluster(t, 3, true)
	var success bool
	for try := 0; try < 5 && !success; try++ {
		if try > 0 {
			time.Sleep(3 * time.Second)
		}
		leader := c.checkOneLeader()
		_, term, err := c.node(leader).Propose([]byte("first"))
		if err != nil {
			continue
		}
		var wg sync.WaitGroup
		indexes := make(chan uint64, 10)
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				idx, t2, err := c.node(leader).Propose([]byte(fmt.Sprintf("c%d", i)))
				if err == nil && t2 == term {
					indexes <- idx
				}
			}(i)
		}
		wg.Wait()
		close(indexes)
		if tt, _ := c.node(leader).State(); tt != term {
			continue
		}
		got := map[string]bool{}
		failed := false
		for idx := range indexes {
			cmd := c.wait(idx, 3, term)
			if cmd == "" {
				failed = true
				break
			}
			got[cmd] = true
		}
		if failed {
			continue
		}
		for i := 0; i < 10; i++ {
			if !got[fmt.Sprintf("c%d", i)] {
				t.Fatalf("command c%d missing", i)
			}
		}
		success = true
	}
	if !success {
		t.Fatal("term changed too often")
	}
}

func TestRejoin(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("101", 3, true)
	leader1 := c.checkOneLeader()
	c.disconnect(leader1)
	// The isolated leader appends entries that never commit.
	for _, cmd := range []string{"102", "103", "104"} {
		_, _, _ = c.node(leader1).Propose([]byte(cmd))
	}
	c.one("103", 2, true)

	leader2 := c.checkOneLeader()
	c.disconnect(leader2)
	c.connect(leader1)
	c.one("104", 2, true)

	c.connect(leader2)
	c.one("105", 3, true)
}

// TestBackup checks that a leader can quickly bring a follower with a long
// conflicting log back in line (fast backtracking by term).
func TestBackup(t *testing.T) {
	c := newCluster(t, 5, true)
	c.one("start", 5, true)

	leader1 := c.checkOneLeader()
	o := c.others(leader1)
	c.disconnect(o[1])
	c.disconnect(o[2])
	c.disconnect(o[3])
	for i := 0; i < 50; i++ {
		_, _, _ = c.node(leader1).Propose([]byte(fmt.Sprintf("lost-%d", i)))
	}
	time.Sleep(testElectionTimeout)
	c.disconnect(leader1)
	c.disconnect(o[0])

	c.connect(o[1])
	c.connect(o[2])
	c.connect(o[3])
	for i := 0; i < 50; i++ {
		c.one(fmt.Sprintf("a-%d", i), 3, true)
	}

	leader2 := c.checkOneLeader()
	other := o[1]
	if other == leader2 {
		other = o[2]
	}
	c.disconnect(other)
	for i := 0; i < 50; i++ {
		_, _, _ = c.node(leader2).Propose([]byte(fmt.Sprintf("lost2-%d", i)))
	}
	time.Sleep(testElectionTimeout)

	for _, id := range c.ids {
		c.disconnect(id)
	}
	c.connect(leader1)
	c.connect(o[0])
	c.connect(other)
	for i := 0; i < 50; i++ {
		c.one(fmt.Sprintf("b-%d", i), 3, true)
	}
	for _, id := range c.ids {
		c.connect(id)
	}
	c.one("end", 5, true)
}

func TestRPCCountIsModest(t *testing.T) {
	c := newCluster(t, 3, true)
	c.checkOneLeader()
	before := c.net.RPCCount()
	for i := 0; i < 10; i++ {
		c.one(fmt.Sprintf("x%d", i), 3, false)
	}
	used := c.net.RPCCount() - before
	// 10 sequential agreements with heartbeats in between: generous bound
	// that still catches a replicator busy-looping.
	if used > 400 {
		t.Fatalf("too many RPCs (%d) for 10 entries", used)
	}
}

// --- persistence ---

func TestPersistRestartAll(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("11", 3, true)
	for _, id := range c.ids {
		c.start(id) // crash + restart
	}
	c.one("12", 3, true)

	leader1 := c.checkOneLeader()
	c.start(leader1)
	c.one("13", 3, true)

	leader2 := c.checkOneLeader()
	c.crash(leader2)
	c.one("14", 2, true)
	c.start(leader2)
	c.wait(4, 3, 0) // all three applied up to index 4 (noops included)

	i3 := c.others(c.checkOneLeader())[0]
	c.crash(i3)
	c.one("15", 2, true)
	c.start(i3)
	c.one("16", 3, true)
}

func TestPersistLeaderAndFollowerCrash(t *testing.T) {
	c := newCluster(t, 5, true)
	index := 1
	for iters := 0; iters < 5; iters++ {
		c.one(fmt.Sprintf("p%d", index), 5, true)
		index++
		leader1 := c.checkOneLeader()
		o := c.others(leader1)
		c.crash(o[0])
		c.crash(o[1])
		c.one(fmt.Sprintf("p%d", index), 3, true)
		index++
		c.crash(leader1)
		c.crash(o[2])
		c.crash(o[3])
		c.start(o[0])
		c.start(o[1])
		c.start(o[2])
		c.one(fmt.Sprintf("p%d", index), 3, true)
		index++
		c.start(o[3])
		c.start(leader1)
	}
	c.one("final", 5, true)
}

func TestPersistPartitionedLeader(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("101", 3, true)
	leader := c.checkOneLeader()
	o := c.others(leader)
	c.disconnect(o[1])
	c.one("102", 2, true)
	c.crash(leader)
	c.crash(o[0])
	c.connect(o[1])
	c.start(leader)
	c.one("103", 2, true)
	c.start(o[0])
	c.one("104", 3, true)
}

// TestFigure8 exercises the scenario of Figure 8 in the Raft paper: leaders
// crash after appending entries that reach only some followers, and a new
// leader must not commit entries from earlier terms by counting replicas.
func TestFigure8(t *testing.T) {
	c := newCluster(t, 5, true)
	c.one("start", 1, true)
	nup := len(c.ids)
	for iters := 0; iters < 300; iters++ {
		leader := ""
		for _, id := range c.ids {
			if node := c.node(id); node != nil && c.isConnected(id) {
				if _, _, err := node.Propose([]byte(fmt.Sprintf("f%d", iters))); err == nil {
					leader = id
				}
			}
		}
		if c.rng.Intn(1000) < 100 {
			time.Sleep(time.Duration(c.rng.Int63n(int64(testElectionTimeout))))
		} else {
			time.Sleep(time.Duration(c.rng.Int63n(13)) * time.Millisecond)
		}
		if leader != "" {
			c.crash(leader)
			nup--
		}
		if nup < 3 {
			id := c.ids[c.rng.Intn(len(c.ids))]
			if c.node(id) == nil {
				c.start(id)
				nup++
			}
		}
	}
	for _, id := range c.ids {
		if c.node(id) == nil {
			c.start(id)
		}
	}
	c.one("end", 5, true)
}

// --- unreliable network ---

func TestUnreliableAgree(t *testing.T) {
	c := newCluster(t, 5, false)
	var wg sync.WaitGroup
	for iters := 1; iters < 30; iters++ {
		for j := 0; j < 4; j++ {
			wg.Add(1)
			go func(iters, j int) {
				defer wg.Done()
				c.one(fmt.Sprintf("u%d-%d", iters, j), 1, true)
			}(iters, j)
		}
		c.one(fmt.Sprintf("u%d", iters), 1, true)
	}
	c.net.SetReliable(true)
	wg.Wait()
	c.one("end", 5, true)
}

func TestFigure8Unreliable(t *testing.T) {
	c := newCluster(t, 5, false)
	c.one("start", 1, true)
	nup := len(c.ids)
	for iters := 0; iters < 300; iters++ {
		if iters == 100 {
			c.net.SetLongReordering(true)
		}
		leader := ""
		for _, id := range c.ids {
			if node := c.node(id); node != nil && c.isConnected(id) {
				if _, _, err := node.Propose([]byte(fmt.Sprintf("f%d", iters))); err == nil {
					leader = id
				}
			}
		}
		if c.rng.Intn(1000) < 100 {
			time.Sleep(time.Duration(c.rng.Int63n(int64(testElectionTimeout))))
		} else {
			time.Sleep(time.Duration(c.rng.Int63n(13)) * time.Millisecond)
		}
		if leader != "" && c.rng.Int63n(1000) < testElectionTimeout.Milliseconds()/2 {
			c.disconnect(leader)
			nup--
		}
		if nup < 3 {
			id := c.ids[c.rng.Intn(len(c.ids))]
			if !c.isConnected(id) {
				c.connect(id)
				nup++
			}
		}
	}
	for _, id := range c.ids {
		c.connect(id)
	}
	c.net.SetLongReordering(false)
	c.net.SetReliable(true)
	c.one("end", 5, true)
}

func TestUnreliableChurn(t *testing.T) {
	c := newCluster(t, 5, false)
	stop := make(chan struct{})
	var mu sync.Mutex
	var committed []string
	var wg sync.WaitGroup
	for cl := 0; cl < 3; cl++ {
		wg.Add(1)
		go func(cl int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				cmd := fmt.Sprintf("churn-%d-%d", cl, i)
				for _, id := range c.ids {
					node := c.node(id)
					if node == nil || !c.isConnected(id) {
						continue
					}
					idx, _, err := node.Propose([]byte(cmd))
					if err != nil {
						continue
					}
					for to := 10 * time.Millisecond; to < 2*time.Second; to *= 2 {
						if _, got := c.nCommittedNoFail(idx); got == cmd {
							mu.Lock()
							committed = append(committed, cmd)
							mu.Unlock()
							break
						}
						time.Sleep(to)
					}
					break
				}
				time.Sleep(time.Duration(79+cl*17) * time.Millisecond)
			}
		}(cl)
	}
	for iters := 0; iters < 20; iters++ {
		id := c.ids[c.rng.Intn(len(c.ids))]
		switch r := c.rng.Intn(1000); {
		case r < 200:
			c.disconnect(id)
		case r < 500:
			if c.node(id) == nil {
				c.start(id)
			}
			c.connect(id)
		case r < 700:
			c.crash(id)
		}
		time.Sleep(testElectionTimeout * 7 / 10)
	}
	time.Sleep(testElectionTimeout)
	c.net.SetReliable(true)
	for _, id := range c.ids {
		if c.node(id) == nil {
			c.start(id)
		}
		c.connect(id)
	}
	close(stop)
	wg.Wait()

	last := c.one("final", 5, true)
	// Every command a client saw commit must be in the final log.
	present := map[string]bool{}
	for i := uint64(1); i <= last; i++ {
		if _, cmd := c.nCommitted(i); cmd != "" {
			present[cmd] = true
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, cmd := range committed {
		if !present[cmd] {
			t.Fatalf("committed command %q missing from the final log", cmd)
		}
	}
}

func (c *cluster) nCommittedNoFail(index uint64) (int, string) {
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

// --- pre-vote and check-quorum ---

// TestPreVotePreventsDisruption checks that a follower isolated for a long
// time (and timing out repeatedly) does not force the healthy leader to step
// down when it rejoins.
func TestPreVotePreventsDisruption(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("a", 3, true)
	leader := c.checkOneLeader()
	termBefore, _ := c.node(leader).State()
	isolated := c.others(leader)[0]
	c.disconnect(isolated)
	time.Sleep(10 * testElectionTimeout)
	if term, _ := c.node(isolated).State(); term != termBefore {
		t.Fatalf("isolated node bumped its term from %d to %d despite pre-vote", termBefore, term)
	}
	c.connect(isolated)
	time.Sleep(4 * testElectionTimeout)
	if term, ok := c.node(leader).State(); !ok || term != termBefore {
		t.Fatalf("leader disrupted: still leader=%v, term %d -> %d", ok, termBefore, term)
	}
	c.one("b", 3, true)
}

func TestWithoutPreVoteRejoinDisrupts(t *testing.T) {
	c := newCluster(t, 3, true, withConfig(func(cfg *raft.Config) { cfg.DisablePreVote = true }))
	c.one("a", 3, true)
	leader := c.checkOneLeader()
	termBefore, _ := c.node(leader).State()
	isolated := c.others(leader)[0]
	c.disconnect(isolated)
	time.Sleep(10 * testElectionTimeout)
	if term, _ := c.node(isolated).State(); term <= termBefore {
		t.Fatalf("without pre-vote the isolated node should campaign; term %d -> %d", termBefore, term)
	}
	c.connect(isolated)
	c.one("b", 3, true) // the cluster still converges
}

func TestCheckQuorumLeaderStepsDown(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("a", 3, true)
	leader := c.checkOneLeader()
	c.disconnect(leader)
	deadline := time.Now().Add(10 * testElectionTimeout)
	for {
		if _, ok := c.node(leader).State(); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("isolated leader did not step down")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// --- ReadIndex ---

func TestReadIndexReflectsCommittedWrites(t *testing.T) {
	c := newCluster(t, 3, true)
	idx := c.one("w1", 3, true)
	leader := c.checkOneLeader()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ri, err := c.node(leader).ReadIndex(ctx)
	if err != nil {
		t.Fatalf("ReadIndex: %v", err)
	}
	if ri < idx {
		t.Fatalf("read index %d below committed write %d", ri, idx)
	}
}

func TestReadIndexFollowerRejects(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("w1", 3, true)
	leader := c.checkOneLeader()
	follower := c.others(leader)[0]
	_, err := c.node(follower).ReadIndex(context.Background())
	var nle *raft.NotLeaderError
	if !errors.As(err, &nle) || !errors.Is(err, raft.ErrNotLeader) {
		t.Fatalf("follower ReadIndex err = %v, want NotLeaderError", err)
	}
	if nle.LeaderID != leader {
		t.Fatalf("leader hint %q, want %q", nle.LeaderID, leader)
	}
}

// TestReadIndexIsolatedLeaderCannotServe guards against stale reads: a
// leader cut off from the majority must not confirm a read.
func TestReadIndexIsolatedLeaderCannotServe(t *testing.T) {
	c := newCluster(t, 5, true, withConfig(func(cfg *raft.Config) { cfg.DisableCheckQuorum = true }))
	c.one("w1", 5, true)
	leader := c.checkOneLeader()
	c.disconnect(leader)
	ctx, cancel := context.WithTimeout(context.Background(), 3*testElectionTimeout)
	defer cancel()
	if ri, err := c.node(leader).ReadIndex(ctx); err == nil {
		t.Fatalf("isolated leader served a read at index %d", ri)
	}
}

// --- snapshots ---

func snapCluster(t *testing.T, n int, reliable bool) *cluster {
	return newCluster(t, n, reliable, withSnapshots(10))
}

func TestSnapshotBasic(t *testing.T) {
	c := snapCluster(t, 3, true)
	for i := 0; i < 50; i++ {
		c.one(fmt.Sprintf("s%d", i), 3, true)
	}
	for _, id := range c.ids {
		st := c.node(id).Status()
		if st.SnapshotIndex == 0 {
			t.Fatalf("%s never compacted its log", id)
		}
		if st.LogEntries > 20 {
			t.Fatalf("%s log has %d entries after compaction", id, st.LogEntries)
		}
	}
}

func snapshotScenario(t *testing.T, reliable, disconnect, crash bool) {
	c := snapCluster(t, 3, reliable)
	c.one("init", 1, true)
	for i := 0; i < 15; i++ {
		leader := c.checkOneLeader()
		victim := c.others(leader)[c.rng.Intn(2)]
		if i%3 == 1 {
			victim = leader
		}
		if disconnect {
			c.disconnect(victim)
			c.one(fmt.Sprintf("d%d", i), 2, true)
		}
		if crash {
			c.crash(victim)
			c.one(fmt.Sprintf("c%d", i), 2, true)
		}
		// Push enough entries past the victim that the leader must send it
		// a snapshot rather than log entries.
		for j := 0; j < 12; j++ {
			_, _, _ = c.node(c.checkOneLeader()).Propose([]byte(fmt.Sprintf("x%d-%d", i, j)))
		}
		if disconnect {
			c.connect(victim)
			c.one(fmt.Sprintf("rd%d", i), 3, true)
		}
		if crash {
			c.start(victim)
			c.one(fmt.Sprintf("rc%d", i), 3, true)
		}
	}
}

func TestSnapshotInstall(t *testing.T)                { snapshotScenario(t, true, true, false) }
func TestSnapshotInstallUnreliable(t *testing.T)      { snapshotScenario(t, false, true, false) }
func TestSnapshotInstallCrash(t *testing.T)           { snapshotScenario(t, true, false, true) }
func TestSnapshotInstallUnreliableCrash(t *testing.T) { snapshotScenario(t, false, false, true) }

func TestSnapshotAllCrash(t *testing.T) {
	c := snapCluster(t, 3, true)
	c.one("init", 3, true)
	for i := 0; i < 5; i++ {
		for j := 0; j < 12; j++ {
			c.one(fmt.Sprintf("a%d-%d", i, j), 3, true)
		}
		index1 := c.one(fmt.Sprintf("mark%d", i), 3, true)
		for _, id := range c.ids {
			c.crash(id)
		}
		for _, id := range c.ids {
			c.start(id)
		}
		index2 := c.one(fmt.Sprintf("after%d", i), 3, true)
		if index2 < index1+1 {
			t.Fatalf("index decreased from %d to %d", index1, index2)
		}
	}
}

func TestSnapshotInitRestart(t *testing.T) {
	c := snapCluster(t, 3, true)
	c.one("init", 3, true)
	for i := 0; i < 15; i++ {
		c.one(fmt.Sprintf("s%d", i), 3, true)
	}
	for _, id := range c.ids {
		c.crash(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	c.one("after", 3, true)
	// A second restart before any new snapshot must still restore from the
	// snapshot written before the first crash.
	for _, id := range c.ids {
		c.crash(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	c.one("after2", 3, true)
}
