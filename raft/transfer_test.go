package raft_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/raft"
)

// transfer runs TransferLeadership on the current leader and returns the
// leader it started from and how long the call took.
func (c *cluster) transfer(target string) (from string, took time.Duration, err error) {
	c.t.Helper()
	from = c.checkOneLeader()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	err = c.node(from).TransferLeadership(ctx, target)
	return from, time.Since(start), err
}

func TestTransferLeadership(t *testing.T) {
	c := newCluster(t, 3, true)
	first := c.one("a", 3, true)
	old := c.checkOneLeader()
	oldTerm, _ := c.node(old).State()
	target := c.others(old)[1]

	from, took, err := c.transfer(target)
	if err != nil {
		t.Fatal(err)
	}
	if from != old {
		t.Fatalf("leader moved before the transfer: %s -> %s", old, from)
	}
	// One round trip plus an election, not an election timeout.
	if took >= testElectionTimeout {
		t.Fatalf("transfer took %v, want < election timeout %v", took, testElectionTimeout)
	}
	if l := c.checkOneLeader(); l != target {
		t.Fatalf("leader = %s, want %s", l, target)
	}
	if term, _ := c.node(target).State(); term != oldTerm+1 {
		t.Fatalf("new term = %d, want %d (exactly one election)", term, oldTerm+1)
	}
	// Nothing committed is lost and the new leader makes progress.
	c.wait(first, 3, 0)
	c.one("b", 3, true)
}

func TestTransferLeadershipToMostUpToDate(t *testing.T) {
	c := newCluster(t, 5, true)
	c.one("a", 5, true)
	leader := c.checkOneLeader()
	lagging := c.others(leader)[0]
	c.disconnect(lagging)
	for _, cmd := range []string{"b", "c", "d"} {
		c.one(cmd, 4, true)
	}
	c.connect(lagging) // behind until the next heartbeat round catches it up

	from, _, err := c.transfer("")
	if err != nil {
		t.Fatal(err)
	}
	to := c.checkOneLeader()
	if to == from {
		t.Fatalf("leadership stayed on %s", from)
	}
	c.one("e", 5, true)
}

// TestTransferLeadershipCatchesUpTarget: the target is behind when the
// transfer starts; the leader brings it up to date before TimeoutNow.
func TestTransferLeadershipCatchesUpTarget(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("a", 3, true)
	leader := c.checkOneLeader()
	target := c.others(leader)[0]
	c.disconnect(target)
	var last uint64
	for i := range 20 {
		last = c.one(string(rune('b'+i)), 2, true)
	}
	c.connect(target)
	if _, _, err := c.transfer(target); err != nil {
		t.Fatal(err)
	}
	if l := c.checkOneLeader(); l != target {
		t.Fatalf("leader = %s, want %s", l, target)
	}
	c.wait(last, 3, 0)
}

// TestTransferLeadershipTimesOut: an unreachable target never takes over.
// The leader refuses proposals during the attempt, gives up after an
// election timeout and then serves requests again.
func TestTransferLeadershipTimesOut(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("a", 3, true)
	leader := c.checkOneLeader()
	target := c.others(leader)[0]
	c.disconnect(target)

	errc := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		errc <- c.node(leader).TransferLeadership(ctx, target)
	}()
	var err error
	for deadline := time.Now().Add(testElectionTimeout / 2); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if _, _, err = c.node(leader).Propose([]byte("during")); err != nil {
			break
		}
	}
	if !errors.Is(err, raft.ErrTransferInProgress) {
		t.Fatalf("Propose during transfer = %v, want ErrTransferInProgress", err)
	} else if !errors.Is(err, raft.ErrNotLeader) {
		t.Fatalf("ErrTransferInProgress should match ErrNotLeader")
	}
	if err := c.node(leader).TransferLeadership(context.Background(), ""); !errors.Is(err, raft.ErrTransferInProgress) {
		t.Fatalf("second transfer = %v, want ErrTransferInProgress", err)
	}

	select {
	case err := <-errc:
		if !errors.Is(err, raft.ErrTransferFailed) {
			t.Fatalf("transfer to unreachable node = %v, want ErrTransferFailed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("transfer did not give up")
	}
	if l := c.checkOneLeader(); l != leader {
		t.Fatalf("leader = %s, want %s to keep leading", l, leader)
	}
	c.one("after", 2, true)
}

func TestTransferLeadershipErrors(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("a", 3, true)
	leader := c.checkOneLeader()
	follower := c.others(leader)[0]
	ctx := context.Background()

	var nle *raft.NotLeaderError
	if err := c.node(follower).TransferLeadership(ctx, leader); !errors.As(err, &nle) || nle.LeaderID != leader {
		t.Fatalf("transfer on follower = %v, want NotLeaderError naming %s", err, leader)
	}
	if err := c.node(leader).TransferLeadership(ctx, "nobody"); !errors.Is(err, raft.ErrInvalidMember) {
		t.Fatalf("transfer to non-member = %v, want ErrInvalidMember", err)
	}
	if err := c.node(leader).TransferLeadership(ctx, leader); err != nil {
		t.Fatalf("transfer to self = %v, want nil", err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := c.node(leader).TransferLeadership(cctx, follower); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled transfer = %v", err)
	}
	// A cancelled transfer that had not finished is abandoned, so the
	// cluster keeps accepting writes from whoever leads.
	c.one("b", 3, true)

	single := newCluster(t, 1, true)
	single.one("x", 1, true)
	l := single.checkOneLeader()
	if err := single.node(l).TransferLeadership(ctx, ""); !errors.Is(err, raft.ErrInvalidMember) {
		t.Fatalf("transfer in a one-node cluster = %v, want ErrInvalidMember", err)
	}
}

// TestRemovedLeaderHandsOff: a leader that removes itself sends TimeoutNow
// to a caught-up voter, so a new leader appears well within an election
// timeout instead of after one.
func TestRemovedLeaderHandsOff(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("a", 3, true)
	old := c.checkOneLeader()
	rest := c.others(old)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.node(old).RemoveMember(ctx, old); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	var leader string
	for leader == "" && time.Since(start) < 5*time.Second {
		for _, id := range rest {
			if _, ok := c.node(id).State(); ok {
				leader = id
			}
		}
		time.Sleep(time.Millisecond)
	}
	took := time.Since(start)
	if leader == "" {
		t.Fatal("no new leader")
	}
	// Without the hand-off the earliest election starts an election
	// timeout after the last heartbeat (>= 150-30 ms here).
	if took >= testElectionTimeout*2/3 {
		t.Fatalf("new leader after %v; hand-off should take a round trip", took)
	}
	c.one("b", 2, true)
}
