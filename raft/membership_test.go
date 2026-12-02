package raft_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/raft"
)

func memberIDs(ms []raft.Member) []string {
	ids := make([]string, len(ms))
	for i, m := range ms {
		ids[i] = m.ID
	}
	slices.Sort(ids)
	return ids
}

// changeConfig retries a membership change on the current leader until it
// succeeds, riding out leader changes and a no-op not yet committed.
func (c *cluster) changeConfig(f func(ctx context.Context, n *raft.Node) error) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var err error
	for time.Now().Before(deadline) {
		leader := c.checkOneLeader()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err = f(ctx, c.node(leader))
		cancel()
		if err == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("membership change failed: %v", err)
}

// waitMembers waits until node id reports the given configuration.
func (c *cluster) waitMembers(id string, want ...string) {
	c.t.Helper()
	slices.Sort(want)
	deadline := time.Now().Add(5 * time.Second)
	var got []string
	for time.Now().Before(deadline) {
		if n := c.node(id); n != nil {
			got = memberIDs(n.Members())
			if slices.Equal(got, want) {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("%s members = %v, want %v", id, got, want)
}

func TestAddMember(t *testing.T) {
	c := newCluster(t, 3, true)
	before := c.one("before", 3, true)
	c.join("n3")
	c.changeConfig(func(ctx context.Context, n *raft.Node) error {
		return n.AddMember(ctx, raft.Member{ID: "n3"})
	})
	for _, id := range c.ids {
		c.waitMembers(id, "n0", "n1", "n2", "n3")
	}
	// The new member caught up on history and takes part from now on.
	c.one("after", 4, true)
	c.wait(before, 4, 0)

	// With four voters the quorum is three: losing one server is fine...
	c.crash(c.others(c.checkOneLeader())[0])
	c.one("three-of-four", 3, true)
	// ...but losing a second one stops progress.
	leader := c.checkOneLeader()
	for _, id := range c.others(leader) {
		if c.node(id) != nil {
			c.crash(id)
			break
		}
	}
	idx, _, err := c.node(leader).Propose([]byte("stuck"))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(4 * testElectionTimeout)
	if n, _ := c.nCommitted(idx); n > 0 {
		t.Fatal("committed with two of four voters")
	}
}

func TestAddMemberThroughSnapshot(t *testing.T) {
	c := newCluster(t, 3, true, withSnapshots(10))
	for i := range 35 {
		c.one(fmt.Sprintf("x%d", i), 3, true)
	}
	c.join("n3")
	c.changeConfig(func(ctx context.Context, n *raft.Node) error {
		return n.AddMember(ctx, raft.Member{ID: "n3"})
	})
	c.one("y", 4, true)
	if st := c.node("n3").Status(); st.SnapshotIndex == 0 {
		t.Fatalf("new member did not receive a snapshot: %+v", st)
	}
	// Compact past the configuration entry everywhere, then restart: the
	// configuration must come back from the snapshot.
	for i := range 25 {
		c.one(fmt.Sprintf("z%d", i), 4, true)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	for _, id := range c.ids {
		c.waitMembers(id, "n0", "n1", "n2", "n3")
	}
	c.one("after-restart", 4, true)
}

func TestRemoveFollower(t *testing.T) {
	c := newCluster(t, 5, true)
	c.one("a", 5, true)
	leader := c.checkOneLeader()
	victim := c.others(leader)[0]
	c.changeConfig(func(ctx context.Context, n *raft.Node) error { return n.RemoveMember(ctx, victim) })
	rest := c.others(victim)
	for _, id := range rest {
		c.waitMembers(id, rest...)
	}
	term, _ := c.node(c.checkOneLeader()).State()

	// The removed server stays connected but gets no heartbeats. Pre-vote
	// keeps it from disrupting the cluster.
	time.Sleep(6 * testElectionTimeout)
	newLeader := c.checkOneLeader()
	if t2, _ := c.node(newLeader).State(); t2 != term {
		t.Fatalf("term moved from %d to %d after removing %s", term, t2, victim)
	}
	if newLeader == victim {
		t.Fatal("removed server became leader")
	}
	// Four voters: one more failure is tolerated.
	for _, id := range c.others(newLeader) {
		if id != victim {
			c.crash(id)
			break
		}
	}
	c.one("b", 3, true)
}

func TestRemoveLeader(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("a", 3, true)
	old := c.checkOneLeader()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.node(old).RemoveMember(ctx, old); err != nil {
		t.Fatal(err)
	}
	rest := c.others(old)
	for _, id := range rest {
		c.waitMembers(id, rest...)
	}
	leader := c.checkOneLeader()
	if leader == old {
		t.Fatal("removed leader is still leader")
	}
	c.one("b", 2, true)
	// The old leader never campaigns again, even though it hears nothing.
	time.Sleep(6 * testElectionTimeout)
	if _, isLeader := c.node(old).State(); isLeader {
		t.Fatal("removed server became leader again")
	}
	if l := c.checkOneLeader(); l == old {
		t.Fatal("removed server leads")
	}
}

// TestUncommittedConfigReverted: an isolated leader removes a member, which
// takes effect locally but cannot commit; the majority moves on, and when the
// old leader rejoins its change is overwritten and its configuration reverts.
func TestUncommittedConfigReverted(t *testing.T) {
	c := newCluster(t, 3, true, withConfig(func(cfg *raft.Config) { cfg.DisableCheckQuorum = true }))
	c.one("a", 3, true)
	old := c.checkOneLeader()
	o := c.others(old)
	c.disconnect(old)

	errc := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		errc <- c.node(old).RemoveMember(ctx, o[1])
	}()
	c.waitMembers(old, old, o[0])
	// A second change while the first is pending is refused.
	if err := c.node(old).RemoveMember(context.Background(), o[0]); !errors.Is(err, raft.ErrConfigChangeInProgress) {
		t.Fatalf("second change: %v", err)
	}

	newLeader := ""
	deadline := time.Now().Add(5 * time.Second)
	for newLeader == "" && time.Now().Before(deadline) {
		for _, id := range o {
			if _, ok := c.node(id).State(); ok {
				newLeader = id
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newLeader == "" {
		t.Fatal("majority elected no leader")
	}
	c.one("b", 2, true)
	c.connect(old)
	c.waitMembers(old, "n0", "n1", "n2")
	if err := <-errc; !errors.Is(err, raft.ErrConfigChangeLost) {
		t.Fatalf("pending change returned %v, want ErrConfigChangeLost", err)
	}
	c.one("c", 3, true)
}

func TestJoiningNodeWaits(t *testing.T) {
	c := newCluster(t, 1, true)
	c.one("a", 1, true)
	c.join("n1")
	time.Sleep(4 * testElectionTimeout)
	st := c.node("n1").Status()
	if st.Role != "follower" || st.Term != 0 || len(st.Members) != 0 {
		t.Fatalf("joining node acted on its own: %+v", st)
	}
	// Grow a single-node cluster to two: both must now agree.
	c.changeConfig(func(ctx context.Context, n *raft.Node) error {
		return n.AddMember(ctx, raft.Member{ID: "n1"})
	})
	c.one("b", 2, true)
}

func TestAddUnreachableMember(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("a", 3, true)
	c.join("n3")
	c.disconnect("n3")
	leader := c.node(c.checkOneLeader())
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := leader.AddMember(ctx, raft.Member{ID: "n3"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("AddMember = %v, want deadline exceeded", err)
	}
	if st := leader.Status(); len(st.Learners) != 0 || len(st.Members) != 3 {
		t.Fatalf("failed add left state behind: %+v", st)
	}
	// The cluster is unaffected and a later attempt works.
	c.one("b", 3, true)
	c.connect("n3")
	c.changeConfig(func(ctx context.Context, n *raft.Node) error {
		return n.AddMember(ctx, raft.Member{ID: "n3"})
	})
	c.one("c", 4, true)
}

func TestMembershipErrors(t *testing.T) {
	c := newCluster(t, 1, true)
	c.one("a", 1, true)
	n := c.node("n0")
	ctx := context.Background()
	if err := n.AddMember(ctx, raft.Member{}); !errors.Is(err, raft.ErrInvalidMember) {
		t.Fatalf("empty ID: %v", err)
	}
	if err := n.RemoveMember(ctx, "n0"); !errors.Is(err, raft.ErrInvalidMember) {
		t.Fatalf("remove last: %v", err)
	}
	if err := n.RemoveMember(ctx, "nobody"); err != nil {
		t.Fatalf("remove non-member: %v", err)
	}
	if err := n.AddMember(ctx, raft.Member{ID: "n0"}); err != nil {
		t.Fatalf("add existing member: %v", err)
	}
	c.join("n1")
	var nle *raft.NotLeaderError
	if err := c.node("n1").AddMember(ctx, raft.Member{ID: "x"}); !errors.As(err, &nle) {
		t.Fatalf("follower AddMember: %v", err)
	}
	c.node("n1").Stop()
	if err := c.node("n1").RemoveMember(ctx, "n0"); !errors.Is(err, raft.ErrStopped) {
		t.Fatalf("stopped: %v", err)
	}
}
