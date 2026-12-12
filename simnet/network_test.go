package simnet

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/raft"
)

type countingHandler struct{ calls int }

func (h *countingHandler) HandleRequestVote(a *raft.RequestVoteArgs) *raft.RequestVoteReply {
	h.calls++
	return &raft.RequestVoteReply{Term: a.Term}
}
func (h *countingHandler) HandleAppendEntries(a *raft.AppendEntriesArgs) *raft.AppendEntriesReply {
	h.calls++
	return &raft.AppendEntriesReply{Term: a.Term, Success: true}
}
func (h *countingHandler) HandleInstallSnapshot(a *raft.InstallSnapshotArgs) *raft.InstallSnapshotReply {
	h.calls++
	return &raft.InstallSnapshotReply{Term: a.Term}
}
func (h *countingHandler) HandleTimeoutNow(a *raft.TimeoutNowArgs) *raft.TimeoutNowReply {
	h.calls++
	return &raft.TimeoutNowReply{Term: a.Term}
}
func (h *countingHandler) HandleReadIndex(a *raft.ReadIndexArgs) *raft.ReadIndexReply {
	h.calls++
	return &raft.ReadIndexReply{Term: a.Term}
}

func ping(n *Network, from, to string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := n.Transport(from).AppendEntries(ctx, to, &raft.AppendEntriesArgs{Term: 1, Entries: []raft.Entry{{Data: []byte("x")}}})
	return err
}

func TestConnectivity(t *testing.T) {
	n := New(1)
	for _, id := range []string{"a", "b", "c"} {
		n.Register(id, &countingHandler{})
	}
	if err := ping(n, "a", "b"); err != nil {
		t.Fatalf("connected ping: %v", err)
	}
	n.Disconnect("b")
	if err := ping(n, "a", "b"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("disconnected ping: %v", err)
	}
	n.Connect("b")
	n.Partition([]string{"a"}, []string{"b", "c"})
	if ping(n, "a", "b") == nil || ping(n, "b", "c") != nil {
		t.Fatal("partition not enforced")
	}
	n.Heal()
	if err := ping(n, "a", "c"); err != nil {
		t.Fatalf("after heal: %v", err)
	}
	if n.RPCCount() != 5 || n.Bytes() == 0 {
		t.Fatalf("counters: %d rpcs, %d bytes", n.RPCCount(), n.Bytes())
	}
	if _, err := n.Transport("a").RequestVote(context.Background(), "zzz", &raft.RequestVoteArgs{}); err == nil {
		t.Fatal("unknown node should be unreachable")
	}
}

func TestUnreliableDropsSome(t *testing.T) {
	n := New(42)
	n.Register("a", &countingHandler{})
	n.Register("b", &countingHandler{})
	n.SetReliable(false)
	n.SetDropRate(0.5)
	fails := 0
	for i := 0; i < 100; i++ {
		if ping(n, "a", "b") != nil {
			fails++
		}
	}
	// Request and reply each dropped with p=0.5: ~75% fail.
	if fails < 50 || fails > 95 {
		t.Fatalf("%d/100 failed with drop rate 0.5", fails)
	}
}

func TestLongDelaysHonourContext(t *testing.T) {
	n := New(3)
	n.Register("a", &countingHandler{})
	n.SetLongDelays(true)
	start := time.Now()
	if err := ping(n, "a", "missing"); err == nil {
		t.Fatal("expected error")
	}
	if d := time.Since(start); d < 150*time.Millisecond {
		t.Fatalf("black-holed RPC returned after %v, expected to wait for the deadline", d)
	}
	n.SetLongReordering(true)
	n.Register("b", &countingHandler{})
	_ = ping(n, "a", "b") // may succeed or time out; must not hang
}
