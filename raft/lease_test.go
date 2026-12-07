package raft_test

import (
	"context"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/raft"
)

// waitLease waits until leader holds a lease with at least min remaining
// (right after a quorum acknowledged a heartbeat).
func waitLease(t *testing.T, n *raft.Node, minLeft time.Duration) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for n.LeaseRemaining() < minLeft {
		if time.Now().After(deadline) {
			t.Fatalf("leader never held a lease with %v left (has %v)", minLeft, n.LeaseRemaining())
		}
		time.Sleep(time.Millisecond)
	}
}

// TestLeaseReadNeedsNoRoundTrip shows what a lease buys: with every
// follower unreachable, a leader whose lease is still valid answers a read
// at once, and once the lease runs out it can no longer serve reads.
func TestLeaseReadNeedsNoRoundTrip(t *testing.T) {
	c := newCluster(t, 3, true, withConfig(func(cfg *raft.Config) { cfg.DisableCheckQuorum = true }))
	idx := c.one("w1", 3, true)
	leader := c.checkOneLeader()
	ln := c.node(leader)
	waitLease(t, ln, testElectionTimeout/2)
	for _, id := range c.others(leader) {
		c.disconnect(id)
	}

	// No peer is reachable, so only the lease can answer this in time.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	ri, err := ln.LeaseRead(ctx)
	cancel()
	if err != nil {
		t.Fatalf("lease read with a valid lease: %v", err)
	}
	if ri < idx {
		t.Fatalf("lease read index %d below committed write %d", ri, idx)
	}
	if st := ln.Status(); st.LeaseReads == 0 {
		t.Fatalf("lease read not counted: %+v", st)
	}

	time.Sleep(testElectionTimeout) // longer than the lease
	if left := ln.LeaseRemaining(); left != 0 {
		t.Fatalf("isolated leader still has %v of lease", left)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 3*testElectionTimeout)
	defer cancel()
	if ri, err := ln.LeaseRead(ctx); err == nil {
		t.Fatalf("isolated leader with an expired lease served a read at %d", ri)
	}
	if st := ln.Status(); st.LeaseFallbacks == 0 {
		t.Fatalf("fallback to ReadIndex not counted: %+v", st)
	}
}

// TestLeaseReadFallsBackToReadIndex: a new leader has no lease until a
// quorum acknowledges it, and LeaseRead still answers through ReadIndex.
func TestLeaseReadFallsBackToReadIndex(t *testing.T) {
	c := newCluster(t, 3, true)
	idx := c.one("w1", 3, true)
	leader := c.checkOneLeader()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for range 50 {
		ri, err := c.node(leader).LeaseRead(ctx)
		if err != nil {
			t.Fatalf("LeaseRead: %v", err)
		}
		if ri < idx {
			t.Fatalf("read index %d below committed write %d", ri, idx)
		}
	}
	follower := c.others(leader)[0]
	if _, err := c.node(follower).LeaseRead(ctx); err == nil {
		t.Fatal("follower served a lease read")
	}
	if c.node(follower).LeaseRemaining() != 0 {
		t.Fatal("follower reports a lease")
	}
}

// TestLeaseExpiresBeforeAnyNewLeader is the safety property: an isolated
// leader keeps serving lease reads, and no other node may win an election
// until the last of them. The scenario targets the subtle case: the
// followers that acknowledged the lease restart (forgetting the leader) and
// two nodes that were away come back and campaign at once. Without the
// restart vote guard the restarted nodes would elect one of them while the
// old leader still serves reads.
func TestLeaseExpiresBeforeAnyNewLeader(t *testing.T) {
	for round := range 3 {
		c := newCluster(t, 5, true, withConfig(func(cfg *raft.Config) { cfg.DisableCheckQuorum = true }))
		c.one("w1", 5, true)
		leader := c.checkOneLeader()
		others := c.others(leader)
		acking, away := others[:2], others[2:]
		for _, id := range away {
			c.disconnect(id)
		}
		time.Sleep(3 * testElectionTimeout) // the away nodes time out and pre-vote in vain
		ln := c.node(leader)
		waitLease(t, ln, testElectionTimeout/2)

		// Cut the leader off and hammer it with lease reads.
		c.disconnect(leader)
		stop := make(chan struct{})
		lastLease := make(chan time.Time, 1)
		go func() {
			var last time.Time
			defer func() { lastLease <- last }()
			for {
				select {
				case <-stop:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
				_, err := ln.LeaseRead(ctx)
				cancel()
				if err == nil {
					last = time.Now()
				}
			}
		}()
		for _, id := range acking {
			c.crash(id)
			c.start(id)
		}
		for _, id := range away {
			c.connect(id)
		}

		var elected time.Time
		deadline := time.Now().Add(10 * time.Second)
		for elected.IsZero() {
			if time.Now().After(deadline) {
				t.Fatal("no new leader elected")
			}
			for _, id := range others {
				if _, ok := c.node(id).State(); ok {
					elected = time.Now()
				}
			}
			time.Sleep(100 * time.Microsecond)
		}
		close(stop)
		last := <-lastLease
		if last.IsZero() {
			t.Fatal("isolated leader served no lease read at all; the test proves nothing")
		}
		if !last.Before(elected) {
			t.Fatalf("round %d: old leader served a lease read at %v, after a new leader was seen at %v",
				round, last.Format(time.StampMicro), elected.Format(time.StampMicro))
		}
		t.Logf("round %d: last lease read %v before the new leader", round, elected.Sub(last))
	}
}

// TestFollowerIgnoresVotesWhileLeaderIsAlive covers leader stickiness: a
// follower that hears from a live leader ignores a vote request, without
// adopting its term, unless it is the election a leadership transfer
// started.
func TestFollowerIgnoresVotesWhileLeaderIsAlive(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("w1", 3, true)
	leader := c.checkOneLeader()
	fn := c.node(c.others(leader)[0])
	term, _ := fn.State()
	args := &raft.RequestVoteArgs{Term: term + 5, CandidateID: "intruder", LastLogIndex: 1 << 30, LastLogTerm: term + 4}
	if reply := fn.HandleRequestVote(args); reply.VoteGranted || reply.Term != term {
		t.Fatalf("sticky follower answered %+v", reply)
	}
	if now, _ := fn.State(); now != term {
		t.Fatalf("follower adopted the intruder's term: %d -> %d", term, now)
	}
	if reply := c.node(leader).HandleRequestVote(args); reply.VoteGranted {
		t.Fatal("leader voted for another candidate")
	}
	if _, ok := c.node(leader).State(); !ok {
		t.Fatal("leader deposed by a vote request")
	}

	args.LeadershipTransfer = true
	if reply := fn.HandleRequestVote(args); !reply.VoteGranted || reply.Term != term+5 {
		t.Fatalf("transfer election not granted: %+v", reply)
	}
}

// TestRestartedNodeWithholdsVotes: a node that just started may have
// acknowledged a leader before it crashed, so it refuses votes for an
// election timeout.
func TestRestartedNodeWithholdsVotes(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("w1", 3, true)
	leader := c.checkOneLeader()
	id := c.others(leader)[0]
	c.crash(id)
	c.start(id)
	// Nobody may remind the restarted node of a leader or elect one under
	// it; the vote requests below are delivered by hand.
	c.disconnect(id)
	n := c.node(id)
	term, _ := n.State()
	args := &raft.RequestVoteArgs{Term: term + 1, CandidateID: "candidate", LastLogIndex: 1 << 30, LastLogTerm: term + 1}
	if reply := n.HandleRequestVote(args); reply.VoteGranted {
		t.Fatal("freshly restarted node granted a vote")
	}
	pre := *args
	pre.PreVote = true
	if reply := n.HandleRequestVote(&pre); reply.VoteGranted {
		t.Fatal("freshly restarted node granted a pre-vote")
	}
	time.Sleep(testElectionTimeout + 10*time.Millisecond)
	if reply := n.HandleRequestVote(&pre); !reply.VoteGranted {
		t.Fatal("pre-vote still refused after an election timeout")
	}
}

// TestTransferRevokesLease: once a leader has sent TimeoutNow, the target
// may win without waiting for the voters' stickiness, so the old leader
// must not serve lease reads for the rest of its term, even if the
// transfer fails.
func TestTransferRevokesLease(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("w1", 3, true)
	leader := c.checkOneLeader()
	ln := c.node(leader)
	waitLease(t, ln, 0)
	target := c.others(leader)[0]
	c.disconnect(target) // caught up, so TimeoutNow goes out at once and is lost

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ln.TransferLeadership(ctx, target); err == nil {
		t.Fatal("transfer to a disconnected node succeeded")
	}
	term, ok := ln.State()
	if !ok {
		t.Fatal("leader lost leadership")
	}
	time.Sleep(3 * testHeartbeat) // fresh quorum acknowledgements arrive
	if left := ln.LeaseRemaining(); left != 0 {
		t.Fatalf("leader regained a lease (%v) in term %d after sending TimeoutNow", left, term)
	}
	before := ln.Status().LeaseFallbacks
	if _, err := ln.LeaseRead(ctx); err != nil {
		t.Fatalf("LeaseRead fallback: %v", err)
	}
	if ln.Status().LeaseFallbacks != before+1 {
		t.Fatal("read was not served through ReadIndex")
	}
}

func TestMaxClockDriftValidation(t *testing.T) {
	for _, drift := range []float64{-0.1, 1, 2} {
		_, err := raft.NewNode(raft.Config{
			ID: "a", Peers: []string{"a"}, Transport: nil, MaxClockDrift: drift,
			Storage: raft.NewMemoryStorage(), ApplyCh: make(chan raft.ApplyMsg),
		})
		if err == nil {
			t.Fatalf("MaxClockDrift %v accepted", drift)
		}
	}
}
