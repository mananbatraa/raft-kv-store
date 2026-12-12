package raft_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/raft"
)

// TestFollowerReadIndexCoversCommittedWrites: every node, leader or not,
// gets a read index at or above the latest committed write, and followers
// count the reads they served.
func TestFollowerReadIndexCoversCommittedWrites(t *testing.T) {
	c := newCluster(t, 3, true)
	for i := range 10 {
		idx := c.one(string(rune('a'+i)), 3, true)
		for _, id := range c.ids {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			ri, err := c.node(id).FollowerReadIndex(ctx)
			cancel()
			if err != nil {
				t.Fatalf("%s: FollowerReadIndex: %v", id, err)
			}
			if ri < idx {
				t.Fatalf("%s: read index %d below committed write %d", id, ri, idx)
			}
		}
	}
	leader := c.checkOneLeader()
	if st := c.node(leader).Status(); st.ReadIndexRequests == 0 || st.FollowerReads != 0 {
		t.Fatalf("leader counters: %+v", st)
	}
	for _, id := range c.others(leader) {
		if st := c.node(id).Status(); st.FollowerReads != 10 || st.ReadIndexForwards == 0 {
			t.Fatalf("%s counters: follower_reads=%d forwards=%d", id, st.FollowerReads, st.ReadIndexForwards)
		}
	}
}

// TestFollowerReadsShareOneRPC: concurrent follower reads are coalesced,
// so a burst of reads costs a handful of ReadIndex RPCs, not one each.
func TestFollowerReadsShareOneRPC(t *testing.T) {
	c := newCluster(t, 3, true)
	idx := c.one("w", 3, true)
	leader := c.checkOneLeader()
	follower := c.node(c.others(leader)[0])

	const reads = 200
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, reads)
	for range reads {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			ri, err := follower.FollowerReadIndex(ctx)
			if err == nil && ri < idx {
				err = errors.New("read index below committed write")
			}
			if err != nil {
				errs <- err
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	st := follower.Status()
	t.Logf("%d follower reads used %d ReadIndex RPCs", st.FollowerReads, st.ReadIndexForwards)
	if st.FollowerReads != reads {
		t.Fatalf("follower_reads = %d, want %d", st.FollowerReads, reads)
	}
	if st.ReadIndexForwards > reads/4 {
		t.Fatalf("%d reads sent %d RPCs: not batched", reads, st.ReadIndexForwards)
	}
}

// TestFollowerReadFailsWithoutLeader: a follower cut off from the leader
// cannot get a read index, so it fails instead of serving local state.
func TestFollowerReadFailsWithoutLeader(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("w", 3, true)
	leader := c.checkOneLeader()
	id := c.others(leader)[0]
	c.disconnect(id)
	ctx, cancel := context.WithTimeout(context.Background(), 3*testElectionTimeout)
	defer cancel()
	if ri, err := c.node(id).FollowerReadIndex(ctx); err == nil {
		t.Fatalf("partitioned follower served a read at index %d", ri)
	}
}

// TestFollowerReadDeposedLeader: a follower stuck in a minority with the
// old leader asks it for a read index. The old leader cannot confirm its
// leadership with a quorum, so the read fails, even though the majority
// has since elected a new leader and committed new writes.
func TestFollowerReadDeposedLeader(t *testing.T) {
	c := newCluster(t, 5, true, withConfig(func(cfg *raft.Config) { cfg.DisableCheckQuorum = true }))
	c.one("before", 5, true)
	oldLeader := c.checkOneLeader()
	minorityFollower := c.others(oldLeader)[0]
	minority := []string{oldLeader, minorityFollower}
	var majority []string
	for _, id := range c.ids {
		if id != oldLeader && id != minorityFollower {
			majority = append(majority, id)
		}
	}
	c.net.Partition(minority, majority)

	// The majority moves on.
	deadline := time.Now().Add(5 * time.Second)
	var newLeader string
	for newLeader == "" && time.Now().Before(deadline) {
		for _, id := range majority {
			if _, ok := c.node(id).State(); ok {
				newLeader = id
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if newLeader == "" {
		t.Fatal("majority elected no leader")
	}
	if _, ok := c.node(oldLeader).State(); !ok {
		t.Skip("old leader stepped down; nothing to check") // check-quorum is off, so this should not happen
	}
	if got := c.node(minorityFollower).LeaderID(); got != oldLeader {
		t.Fatalf("minority follower follows %q, want old leader %q", got, oldLeader)
	}
	for range 5 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*testElectionTimeout)
		ri, err := c.node(minorityFollower).FollowerReadIndex(ctx)
		cancel()
		if err == nil {
			t.Fatalf("follower read through a deposed leader returned index %d", ri)
		}
	}
	c.net.Heal()
}

// TestFollowerReadOnLeaderIsReadIndex: on the leader FollowerReadIndex is
// plain ReadIndex and sends no forwarded RPC.
func TestFollowerReadOnLeaderIsReadIndex(t *testing.T) {
	c := newCluster(t, 3, true)
	idx := c.one("w", 3, true)
	ln := c.node(c.checkOneLeader())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ri, err := ln.FollowerReadIndex(ctx)
	if err != nil || ri < idx {
		t.Fatalf("FollowerReadIndex on leader = %d, %v (want >= %d)", ri, err, idx)
	}
	if st := ln.Status(); st.ReadIndexForwards != 0 || st.FollowerReads != 0 {
		t.Fatalf("leader forwarded its own read: %+v", st)
	}
}

// TestFollowerReadStopWhileWaiting: stopping a follower with reads in
// flight returns promptly and fails the reads.
func TestFollowerReadStopWhileWaiting(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("w", 3, true)
	leader := c.checkOneLeader()
	id := c.others(leader)[0]
	fn := c.node(id)
	// Cut the leader off from everyone so its ReadIndex rounds hang.
	c.net.Partition([]string{leader}, c.others(leader))
	errs := make(chan error, 10)
	for range 10 {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := fn.FollowerReadIndex(ctx)
			errs <- err
		}()
	}
	time.Sleep(20 * time.Millisecond)
	done := make(chan struct{})
	go func() { c.crash(id); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop hung with follower reads in flight")
	}
	for range 10 {
		select {
		case err := <-errs:
			if err == nil {
				t.Fatal("read succeeded although the leader was unreachable")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("follower read did not return after Stop")
		}
	}
	c.net.Heal()
}

// TestFollowerLeaseReadUsesLeadersLease: a forwarded lease read is
// answered from the leader's lease, not with a ReadIndex quorum round.
func TestFollowerLeaseReadUsesLeadersLease(t *testing.T) {
	c := newCluster(t, 3, true)
	idx := c.one("w", 3, true)
	leader := c.checkOneLeader()
	ln := c.node(leader)
	reader := c.node(c.others(leader)[0])
	for range 20 {
		waitLease(t, ln, testElectionTimeout/2)
		before := ln.Status()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		ri, err := reader.FollowerLeaseRead(ctx)
		cancel()
		if err != nil || ri < idx {
			t.Fatalf("FollowerLeaseRead = %d, %v (want >= %d)", ri, err, idx)
		}
		after := ln.Status()
		if after.LeaseReads <= before.LeaseReads {
			t.Fatalf("leader did not answer from its lease (lease_reads %d -> %d, fallbacks %d -> %d)",
				before.LeaseReads, after.LeaseReads, before.LeaseFallbacks, after.LeaseFallbacks)
		}
	}
}
