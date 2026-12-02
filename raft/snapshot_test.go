package raft_test

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/raft"
	"github.com/mananbatraa/raft-kv-store/simnet"
)

// newFollower starts a joining node (it never campaigns) so tests can drive
// HandleInstallSnapshot directly.
func newFollower(t *testing.T) (*raft.Node, <-chan raft.ApplyMsg) {
	t.Helper()
	applyCh := make(chan raft.ApplyMsg, 16)
	n, err := raft.NewNode(raft.Config{
		ID: "f", Join: true,
		Transport: simnet.New(1).Transport("f"), Storage: raft.NewMemoryStorage(),
		ApplyCh: applyCh, ElectionTimeout: time.Second, HeartbeatInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	return n, applyCh
}

var snapMembers = []raft.Member{{ID: "l"}, {ID: "f"}}

func chunk(term uint64, index uint64, data string, off int, size int) *raft.InstallSnapshotArgs {
	end := min(off+size, len(data))
	return &raft.InstallSnapshotArgs{
		Term: term, LeaderID: "l", LastIncludedIndex: index, LastIncludedTerm: term,
		Members: snapMembers, Offset: uint64(off), Data: []byte(data[off:end]), Done: end == len(data),
	}
}

func expectSnapshot(t *testing.T, ch <-chan raft.ApplyMsg, index uint64, data string) {
	t.Helper()
	select {
	case m := <-ch:
		if !m.IsSnapshot || m.SnapshotIndex != index || string(m.Snapshot) != data {
			t.Fatalf("applied %+v, want snapshot %d %q", m, index, data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot never applied")
	}
}

func expectNothing(t *testing.T, ch <-chan raft.ApplyMsg) {
	t.Helper()
	select {
	case m := <-ch:
		t.Fatalf("unexpected apply %+v", m)
	case <-time.After(50 * time.Millisecond):
	}
}

func checkReply(t *testing.T, r *raft.InstallSnapshotReply, next uint64, installed bool) {
	t.Helper()
	if r.NextOffset != next || r.Installed != installed {
		t.Fatalf("reply %+v, want NextOffset %d Installed %v", r, next, installed)
	}
}

const snapData = "0123456789abcdefghijklmnopqrstuvwxyz"

func TestInstallSnapshotChunksInOrder(t *testing.T) {
	n, ch := newFollower(t)
	for off := 0; off < len(snapData); off += 8 {
		r := n.HandleInstallSnapshot(chunk(1, 20, snapData, off, 8))
		done := off+8 >= len(snapData)
		checkReply(t, r, uint64(min(off+8, len(snapData))), done)
		if !done {
			expectNothing(t, ch) // nothing is installed before the last chunk
			if st := n.Status(); st.SnapshotIndex != 0 || st.CommitIndex != 0 {
				t.Fatalf("partial snapshot changed state: %+v", st)
			}
		}
	}
	expectSnapshot(t, ch, 20, snapData)
	st := n.Status()
	if st.SnapshotIndex != 20 || st.CommitIndex != 20 || len(st.Members) != 2 {
		t.Fatalf("status after install: %+v", st)
	}
	// The leader resending the last chunk (its reply was lost) is answered
	// with Installed so it moves on.
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 20, snapData, 32, 8)), 0, true)
	expectNothing(t, ch)
}

func TestInstallSnapshotDuplicateAndOverlap(t *testing.T) {
	n, ch := newFollower(t)
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 20, snapData, 0, 10)), 10, false)
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 20, snapData, 0, 10)), 10, false) // duplicate
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 20, snapData, 5, 10)), 15, false) // overlap
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 20, snapData, 15, 100)), uint64(len(snapData)), true)
	expectSnapshot(t, ch, 20, snapData)
}

func TestInstallSnapshotGapAsksForMissingBytes(t *testing.T) {
	n, ch := newFollower(t)
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 20, snapData, 0, 10)), 10, false)
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 20, snapData, 20, 10)), 10, false) // gap
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 20, snapData, 10, 100)), uint64(len(snapData)), true)
	expectSnapshot(t, ch, 20, snapData)
}

func TestInstallSnapshotRestartsOnNewSnapshot(t *testing.T) {
	n, ch := newFollower(t)
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 20, snapData, 0, 10)), 10, false)
	// The leader compacted again: a mid-stream chunk of another snapshot
	// is refused and the follower asks for it from the start.
	other := strings.ToUpper(snapData) + "!!"
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 30, other, 10, 10)), 0, false)
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 30, other, 0, 16)), 16, false)
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 30, other, 16, 100)), uint64(len(other)), true)
	expectSnapshot(t, ch, 30, other)
}

func TestInstallSnapshotNewLeaderDiscardsPartial(t *testing.T) {
	n, ch := newFollower(t)
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 20, snapData, 0, 10)), 10, false)
	// A new leader (term 2) sending the same index must start from 0: its
	// snapshot bytes need not match the old leader's.
	checkReply(t, n.HandleInstallSnapshot(chunk(2, 20, snapData, 10, 10)), 0, false)
	// A chunk from the deposed leader is now stale and ignored.
	r := n.HandleInstallSnapshot(chunk(1, 20, snapData, 0, 100))
	if r.Term != 2 || r.Installed {
		t.Fatalf("stale leader chunk: %+v", r)
	}
	checkReply(t, n.HandleInstallSnapshot(chunk(2, 20, snapData, 0, 100)), uint64(len(snapData)), true)
	expectSnapshot(t, ch, 20, snapData)
}

func TestInstallSnapshotFinalChunkMismatch(t *testing.T) {
	n, ch := newFollower(t)
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 20, snapData, 0, 20)), 20, false)
	// A Done chunk that ends before the bytes we hold cannot belong to
	// this snapshot: the buffer is dropped rather than installed.
	bad := chunk(1, 20, snapData[:12], 4, 100)
	checkReply(t, n.HandleInstallSnapshot(bad), 0, false)
	expectNothing(t, ch)
	checkReply(t, n.HandleInstallSnapshot(chunk(1, 20, snapData, 0, 100)), uint64(len(snapData)), true)
	expectSnapshot(t, ch, 20, snapData)
}

func TestSnapshotChunkSizeValidation(t *testing.T) {
	_, err := raft.NewNode(raft.Config{
		ID: "a", Peers: []string{"a"}, Transport: simnet.New(1).Transport("a"),
		Storage: raft.NewMemoryStorage(), ApplyCh: make(chan raft.ApplyMsg), SnapshotChunkSize: -1,
	})
	if err == nil {
		t.Fatal("negative SnapshotChunkSize accepted")
	}
}

// chunkCounter records the InstallSnapshot chunks a node sends.
type chunkCounter struct {
	raft.Transport
	mu       sync.Mutex
	chunks   int
	maxBytes int
	done     int
}

func (c *chunkCounter) InstallSnapshot(ctx context.Context, peer string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	c.mu.Lock()
	c.chunks++
	c.maxBytes = max(c.maxBytes, len(args.Data))
	if args.Done {
		c.done++
	}
	c.mu.Unlock()
	return c.Transport.InstallSnapshot(ctx, peer, args)
}

func chunkedScenario(t *testing.T, reliable bool) {
	const chunkSize = 64
	var (
		mu       sync.Mutex
		counters []*chunkCounter
	)
	c := newCluster(t, 3, reliable, withSnapshots(10), withConfig(func(cfg *raft.Config) {
		cfg.SnapshotChunkSize = chunkSize
		cc := &chunkCounter{Transport: cfg.Transport}
		cfg.Transport = cc
		mu.Lock()
		counters = append(counters, cc)
		mu.Unlock()
	}))
	c.one("init", 3, true)
	for i := 0; i < 6; i++ {
		leader := c.checkOneLeader()
		victim := c.others(leader)[c.rng.Intn(2)]
		c.disconnect(victim)
		// Enough entries (with padded commands, so the snapshot spans many
		// chunks) that the victim must be caught up with a snapshot.
		for j := 0; j < 25; j++ {
			c.one(fmt.Sprintf("x%d-%d-%s", i, j, bytes.Repeat([]byte("p"), 20)), 2, true)
		}
		c.connect(victim)
		c.one(fmt.Sprintf("r%d", i), 3, true)
	}
	mu.Lock()
	defer mu.Unlock()
	var chunks, done, maxBytes int
	for _, cc := range counters {
		cc.mu.Lock()
		chunks, done, maxBytes = chunks+cc.chunks, done+cc.done, max(maxBytes, cc.maxBytes)
		cc.mu.Unlock()
	}
	if done == 0 || chunks < 4*done {
		t.Fatalf("expected multi-chunk snapshot transfers, got %d chunks, %d final", chunks, done)
	}
	if maxBytes > chunkSize {
		t.Fatalf("chunk of %d bytes exceeds SnapshotChunkSize %d", maxBytes, chunkSize)
	}
	t.Logf("%d chunks, %d transfers completed", chunks, done)
}

func TestSnapshotInstallChunked(t *testing.T)           { chunkedScenario(t, true) }
func TestSnapshotInstallChunkedUnreliable(t *testing.T) { chunkedScenario(t, false) }
