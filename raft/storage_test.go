package raft

import (
	"bytes"
	"encoding/gob"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestFileStorageRoundTrip(t *testing.T) {
	dir := t.TempDir()
	fs, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := fs.ReadState(); err != nil || b != nil {
		t.Fatalf("empty state = %v, %v", b, err)
	}
	if err := fs.SaveState([]byte("state-1")); err != nil {
		t.Fatal(err)
	}
	if err := fs.SaveStateAndSnapshot([]byte("state-2"), []byte("snap")); err != nil {
		t.Fatal(err)
	}
	if fs.StateSize() != len("state-2") {
		t.Fatalf("StateSize = %d", fs.StateSize())
	}
	// Reopen: data and size survive.
	fs2, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, _ := fs2.ReadState()
	sn, _ := fs2.ReadSnapshot()
	if string(st) != "state-2" || string(sn) != "snap" || fs2.StateSize() != 7 {
		t.Fatalf("reopened: %q %q %d", st, sn, fs2.StateSize())
	}
	// No temp files left behind.
	entries, _ := os.ReadDir(dir)
	if len(entries) != 2 {
		t.Fatalf("dir has %d entries, want 2", len(entries))
	}
}

func TestFileStorageErrors(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFileStorage(filepath.Join(file, "sub")); err == nil {
		t.Fatal("expected error creating storage under a file")
	}
}

func TestMemoryStorageClone(t *testing.T) {
	m := NewMemoryStorage()
	_ = m.SaveStateAndSnapshot([]byte("a"), []byte("b"))
	c := m.Clone()
	_ = m.SaveState([]byte("changed"))
	if s, _ := c.ReadState(); string(s) != "a" {
		t.Fatalf("clone shares state: %q", s)
	}
	if c.SnapshotSize() != 1 || c.StateSize() != 1 {
		t.Fatalf("sizes: %d %d", c.SnapshotSize(), c.StateSize())
	}
}

type nopTransport struct{ Transport }

func newTestNode(t *testing.T, store Storage) (*Node, chan ApplyMsg) {
	t.Helper()
	ch := make(chan ApplyMsg, 16)
	n, err := NewNode(Config{
		ID: "a", Peers: []string{"a", "b", "c"}, Transport: nopTransport{}, Storage: store, ApplyCh: ch,
		ElectionTimeout: time.Hour, HeartbeatInterval: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	return n, ch
}

// TestRestoreSnapshotNewerThanState covers a crash between writing the
// snapshot and the state file: the node must drop the log entries the
// snapshot covers and deliver the snapshot first.
func TestRestoreSnapshotNewerThanState(t *testing.T) {
	store := NewMemoryStorage()
	var st, sn bytes.Buffer
	_ = gob.NewEncoder(&st).Encode(persistentState{Term: 3, VotedFor: "b", Entries: []Entry{
		{}, {Index: 1, Term: 1}, {Index: 2, Term: 2}, {Index: 3, Term: 3, Data: []byte("keep")},
	}})
	_ = gob.NewEncoder(&sn).Encode(snapshotFileFormat{Index: 2, Term: 2, Data: []byte("snap")})
	_ = store.SaveStateAndSnapshot(st.Bytes(), sn.Bytes())

	n, ch := newTestNode(t, store)
	s := n.Status()
	if s.SnapshotIndex != 2 || s.LastLogIndex != 3 || s.Term != 3 || s.CommitIndex != 2 {
		t.Fatalf("status after restore: %+v", s)
	}
	select {
	case m := <-ch:
		if !m.IsSnapshot || m.SnapshotIndex != 2 || string(m.Snapshot) != "snap" {
			t.Fatalf("first apply = %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("snapshot not delivered")
	}
}

func TestRestoreRejectsCorruptState(t *testing.T) {
	store := NewMemoryStorage()
	_ = store.SaveState([]byte("garbage"))
	if _, err := NewNode(Config{ID: "a", Peers: []string{"a"}, Transport: nopTransport{}, Storage: store,
		ApplyCh: make(chan ApplyMsg)}); err == nil {
		t.Fatal("expected decode error")
	}
}

func TestConfigValidation(t *testing.T) {
	base := Config{ID: "a", Peers: []string{"a"}, Transport: nopTransport{}, Storage: NewMemoryStorage(), ApplyCh: make(chan ApplyMsg)}
	bad := []func(*Config){
		func(c *Config) { c.ID = "" },
		func(c *Config) { c.Peers = []string{"b"} },
		func(c *Config) { c.Transport = nil },
		func(c *Config) { c.HeartbeatInterval, c.ElectionTimeout = time.Second, time.Second },
	}
	for i, mut := range bad {
		cfg := base
		mut(&cfg)
		if _, err := NewNode(cfg); err == nil {
			t.Errorf("case %d: expected error", i)
		}
	}
}

func TestSingleNodeCluster(t *testing.T) {
	ch := make(chan ApplyMsg, 16)
	n, err := NewNode(Config{ID: "solo", Peers: []string{"solo"}, Transport: nopTransport{},
		Storage: NewMemoryStorage(), ApplyCh: ch,
		ElectionTimeout: 50 * time.Millisecond, HeartbeatInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, ok := n.State(); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("single node never became leader")
		}
		time.Sleep(5 * time.Millisecond)
	}
	idx, _, err := n.Propose([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	for m := range ch {
		if m.Index == idx {
			if string(m.Data) != "x" {
				t.Fatalf("applied %q", m.Data)
			}
			break
		}
	}
	if err := n.Snapshot(idx, []byte("s")); err != nil {
		t.Fatal(err)
	}
	if err := n.Snapshot(idx+10, []byte("s")); err == nil {
		t.Fatal("snapshot beyond commit should fail")
	}
	if ri, err := n.ReadIndex(t.Context()); err != nil || ri < idx {
		t.Fatalf("ReadIndex = %d, %v", ri, err)
	}
	n.Stop()
	if _, _, err := n.Propose([]byte("y")); err != ErrStopped {
		t.Fatalf("Propose after stop: %v", err)
	}
}

func TestRoleAndErrorStrings(t *testing.T) {
	for r, s := range map[Role]string{Follower: "follower", PreCandidate: "pre-candidate", Candidate: "candidate", Leader: "leader", Role(9): "role(9)"} {
		if r.String() != s {
			t.Errorf("%d: %q", r, r.String())
		}
	}
	if (&NotLeaderError{}).Error() == (&NotLeaderError{LeaderID: "x"}).Error() {
		t.Error("leader hint missing from message")
	}
}
