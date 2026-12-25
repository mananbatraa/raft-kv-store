package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
)

func ents(term uint64, from, to uint64) []Entry {
	var es []Entry
	for i := from; i <= to; i++ {
		es = append(es, Entry{Index: i, Term: term, Type: EntryCommand, Data: []byte(fmt.Sprintf("e%d-t%d", i, term))})
	}
	return es
}

// storageContract runs the same scenario against any Storage; reopen returns
// the storage as it would be read back after a restart.
func storageContract(t *testing.T, s Storage, reopen func() Storage) {
	t.Helper()
	if hs, es, snap, err := s.Load(); err != nil || hs != (HardState{}) || es != nil || snap != nil {
		t.Fatalf("empty load = %v %v %v %v", hs, es, snap, err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.SetHardState(HardState{Term: 1, VotedFor: "a"}))
	must(s.Append(ents(1, 1, 5)))
	must(s.SetHardState(HardState{Term: 2, VotedFor: "b"}))
	// Replace a conflicting suffix from index 4.
	must(s.Append(ents(2, 4, 6)))
	// Re-appending entries already stored is harmless.
	must(s.Append(ents(2, 6, 7)))
	if err := s.Append(ents(2, 9, 9)); err == nil {
		t.Fatal("append with a gap should fail")
	}
	want := append(append([]Entry{{}}, ents(1, 1, 3)...), ents(2, 4, 7)...)
	check := func(st Storage, wantHS HardState, want []Entry, wantSnap []byte) {
		t.Helper()
		hs, es, snap, err := st.Load()
		if err != nil {
			t.Fatal(err)
		}
		if hs != wantHS {
			t.Fatalf("hard state = %+v, want %+v", hs, wantHS)
		}
		if !reflect.DeepEqual(es, want) {
			t.Fatalf("entries =\n%+v\nwant\n%+v", es, want)
		}
		if !bytes.Equal(snap, wantSnap) {
			t.Fatalf("snapshot = %q, want %q", snap, wantSnap)
		}
	}
	r := reopen()
	check(r, HardState{Term: 2, VotedFor: "b"}, want, nil)
	sizeBefore := r.StateSize()
	if sizeBefore <= 0 {
		t.Fatalf("StateSize = %d", sizeBefore)
	}

	// Snapshot through index 5 and keep 6..7.
	compacted := append([]Entry{{Index: 5, Term: 2}}, ents(2, 6, 7)...)
	must(r.SaveSnapshot([]byte("snap"), HardState{Term: 3}, compacted))
	if r.StateSize() >= sizeBefore {
		t.Fatalf("snapshot did not shrink the log: %d >= %d", r.StateSize(), sizeBefore)
	}
	// Appends after a snapshot continue the compacted log; entries the
	// snapshot covers are skipped.
	must(r.Append(ents(3, 5, 8)[1:]))
	must(r.Append(ents(2, 4, 5)))
	r2 := reopen()
	check(r2, HardState{Term: 3}, append([]Entry{{Index: 5, Term: 2}}, ents(3, 6, 8)...), []byte("snap"))
}

func TestMemoryStorageContract(t *testing.T) {
	cur := NewMemoryStorage()
	storageContract(t, cur, func() Storage {
		cur = cur.Clone()
		return cur
	})
}

func TestFileStorageContract(t *testing.T) {
	dir := t.TempDir()
	fs, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	var opened []*FileStorage
	t.Cleanup(func() {
		for _, f := range opened {
			_ = f.Close()
		}
	})
	storageContract(t, fs, func() Storage {
		for _, f := range append(opened, fs) {
			_ = f.Close()
		}
		f, err := NewFileStorage(dir)
		if err != nil {
			t.Fatal(err)
		}
		opened = append(opened, f)
		return f
	})
	// Only the log and the snapshot are left in the directory.
	files, _ := os.ReadDir(dir)
	if len(files) != 2 {
		t.Fatalf("dir has %d files, want 2", len(files))
	}
}

func TestFileStorageTornTail(t *testing.T) {
	dir := t.TempDir()
	fs, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.Append(ents(1, 1, 3)); err != nil {
		t.Fatal(err)
	}
	if err := fs.Append(ents(1, 4, 6)); err != nil {
		t.Fatal(err)
	}
	_ = fs.Close()

	// Cut the last record in half, as a crash mid-write would.
	path := filepath.Join(dir, walFile)
	info, _ := os.Stat(path)
	if err := os.Truncate(path, info.Size()-10); err != nil {
		t.Fatal(err)
	}
	fs, err = NewFileStorage(dir)
	if err != nil {
		t.Fatalf("torn tail should be tolerated: %v", err)
	}
	_, es, _, _ := fs.Load()
	if len(es) != 4 || es[3].Index != 3 {
		t.Fatalf("after torn tail: %+v", es)
	}
	// New records go right after the last good one.
	if err := fs.Append(ents(2, 4, 4)); err != nil {
		t.Fatal(err)
	}
	_ = fs.Close()
	fs, err = NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	_, es, _, _ = fs.Load()
	if len(es) != 5 || es[4].Term != 2 {
		t.Fatalf("after re-append: %+v", es)
	}
}

func TestFileStorageCorruptionDetected(t *testing.T) {
	dir := t.TempDir()
	fs, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	_ = fs.Append(ents(1, 1, 3))
	_ = fs.SetHardState(HardState{Term: 1})
	_ = fs.Close()

	// Flip a byte inside the entries record, which is not the last record.
	path := filepath.Join(dir, walFile)
	b, _ := os.ReadFile(path)
	b[len(encodeBase(Entry{}))+recordHeaderSize+10] ^= 0xff
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFileStorage(dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

// What a power failure can leave where the last record was being written, and
// what is damage. Found by deterministic simulation: a sector that never got
// to the disk reads as zeros, and with the header in it the node refused to
// start.
func TestFileStorageUnreadableRecord(t *testing.T) {
	good := bytes.Join([][]byte{
		encodeBase(Entry{}), encodeHardState(HardState{Term: 1, VotedFor: "a"}), encodeEntries(ents(1, 1, 3)),
	}, nil)
	last := encodeEntries(ents(1, 4, 60))
	zeroed := func(from, to int) []byte {
		b := bytes.Clone(last)
		clear(b[from:to])
		return b
	}
	for _, tt := range []struct {
		name string
		tail []byte
		torn bool
	}{
		{"nothing", nil, true},
		{"part of a header", last[:5], true},
		{"header only", last[:recordHeaderSize], true},
		{"cut short", last[:len(last)-1], true},
		{"all zeros", make([]byte, len(last)), true},
		{"beginning is zeros", zeroed(0, 512), true},
		{"part of the header is zeros", zeroed(0, 3), true},
		{"middle is zeros", zeroed(512, 1024), true},
		{"end is zeros", zeroed(len(last)-100, len(last)), true},
		{"zeros before a record", append(make([]byte, 30), last...), false},
		{"wrong length before a record", append([]byte{0xff, 0xff, 0xff, 0, 1, 2, 3, 4, 5}, last...), false},
		{"wrong checksum before a record", append(zeroed(512, 1024), encodeHardState(HardState{Term: 2})...), false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, walFile)
			if err := os.WriteFile(path, append(bytes.Clone(good), tt.tail...), 0o600); err != nil {
				t.Fatal(err)
			}
			fs, err := NewFileStorage(dir)
			if !tt.torn {
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("err = %v, want ErrCorrupt", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer fs.Close()
			hs, es, _, _ := fs.Load()
			if hs != (HardState{Term: 1, VotedFor: "a"}) || len(es) != 4 {
				t.Fatalf("loaded %+v and %d entries", hs, len(es))
			}
			// The rest is gone, so new records are readable.
			if b, err := os.ReadFile(path); err != nil || !bytes.Equal(b, good) {
				t.Fatalf("the log has %d bytes, want %d (%v)", len(b), len(good), err)
			}
		})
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
	fs, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_ = fs.Close()
	if err := fs.SetHardState(HardState{Term: 1}); err == nil {
		t.Fatal("write after close should fail")
	}
	if err := fs.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

func FuzzReplayWAL(f *testing.F) {
	var seed []byte
	seed = append(seed, encodeBase(Entry{Index: 2, Term: 1})...)
	seed = append(seed, encodeHardState(HardState{Term: 3, VotedFor: "x"})...)
	seed = append(seed, encodeEntries(ents(3, 3, 5))...)
	f.Add(seed)
	f.Add([]byte{})
	f.Add([]byte{1, 0, 0, 0, 0, 0, 0, 0, 9})
	f.Fuzz(func(t *testing.T, data []byte) {
		hs, es, off, err := replayWAL(bytes.NewReader(data))
		if err != nil {
			return
		}
		if off < 0 || off > int64(len(data)) {
			t.Fatalf("offset %d out of range", off)
		}
		// Whatever was accepted must survive a re-encode and replay.
		if es == nil {
			return
		}
		var buf []byte
		buf = append(buf, encodeBase(es[0])...)
		buf = append(buf, encodeHardState(hs)...)
		if len(es) > 1 {
			buf = append(buf, encodeEntries(es[1:])...)
		}
		hs2, es2, _, err := replayWAL(bytes.NewReader(buf))
		if err != nil || hs2 != hs || len(es2) != len(es) {
			t.Fatalf("re-encode mismatch: %v", err)
		}
	})
}

func TestMemoryStorageClone(t *testing.T) {
	m := NewMemoryStorage()
	_ = m.SaveSnapshot([]byte("b"), HardState{Term: 1}, []Entry{{}})
	_ = m.Append(ents(1, 1, 1))
	c := m.Clone()
	_ = m.SetHardState(HardState{Term: 9})
	_ = m.Append(ents(1, 2, 2))
	hs, es, _, _ := c.Load()
	if hs.Term != 1 || len(es) != 2 {
		t.Fatalf("clone shares state: %+v %+v", hs, es)
	}
	if c.SnapshotSize() != 1 || c.Appends() != 0 || m.Appends() != 2 {
		t.Fatalf("sizes: %d appends %d %d", c.SnapshotSize(), c.Appends(), m.Appends())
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

func encodeSnap(index, term uint64, data string) []byte {
	var sn bytes.Buffer
	_ = gob.NewEncoder(&sn).Encode(snapshotFileFormat{Index: index, Term: term, Data: []byte(data)})
	return sn.Bytes()
}

// TestRestoreSnapshotNewerThanLog covers a crash between writing the
// snapshot and rewriting the log: the node must drop the log entries the
// snapshot covers, bring storage back in line, and deliver the snapshot
// first.
func TestRestoreSnapshotNewerThanLog(t *testing.T) {
	store := NewMemoryStorage()
	log := []Entry{{}, {Index: 1, Term: 1}, {Index: 2, Term: 2}, {Index: 3, Term: 3, Data: []byte("keep")}}
	_ = store.SaveSnapshot(encodeSnap(2, 2, "snap"), HardState{Term: 3, VotedFor: "b"}, log)

	n, ch := newTestNode(t, store)
	s := n.Status()
	if s.SnapshotIndex != 2 || s.LastLogIndex != 3 || s.StableIndex != 3 || s.Term != 3 || s.CommitIndex != 2 {
		t.Fatalf("status after restore: %+v", s)
	}
	if _, es, _, _ := store.Load(); es[0].Index != 2 || len(es) != 2 {
		t.Fatalf("storage not reconciled: %+v", es)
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

// TestRestoreSnapshotBeyondLog: the snapshot covers more than the old log
// holds, so the log must be rewritten or the next append would leave a gap.
func TestRestoreSnapshotBeyondLog(t *testing.T) {
	dir := t.TempDir()
	fs, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	_ = fs.Append(ents(1, 1, 2))
	_ = fs.Close()
	if err := writeFileAtomic(dir, snapshotFile, encodeSnap(10, 4, "s")); err != nil {
		t.Fatal(err)
	}
	fs, err = NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	n, _ := newTestNode(t, fs)
	if s := n.Status(); s.SnapshotIndex != 10 || s.LastLogIndex != 10 {
		t.Fatalf("status: %+v", s)
	}
	n.Stop()
	if err := fs.Append(ents(5, 11, 11)); err != nil {
		t.Fatalf("append after reconcile: %v", err)
	}
}

func TestRestoreRejectsCorruptSnapshot(t *testing.T) {
	store := NewMemoryStorage()
	_ = store.SaveSnapshot([]byte("garbage"), HardState{}, []Entry{{}})
	if _, err := NewNode(Config{ID: "a", Peers: []string{"a"}, Transport: nopTransport{}, Storage: store,
		ApplyCh: make(chan ApplyMsg)}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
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

func waitLeader(t *testing.T, n *Node) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, ok := n.State(); ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("single node never became leader")
		}
		time.Sleep(5 * time.Millisecond)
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
	waitLeader(t, n)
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

// TestGroupCommit proposes from many goroutines on a single durable node and
// checks that far fewer fsyncs than proposals were needed, and that every
// entry survives a restart.
func TestGroupCommit(t *testing.T) {
	dir := t.TempDir()
	fs, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan ApplyMsg, 4096)
	n, err := NewNode(Config{ID: "solo", Peers: []string{"solo"}, Transport: nopTransport{},
		Storage: fs, ApplyCh: ch, ElectionTimeout: 50 * time.Millisecond, HeartbeatInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	waitLeader(t, n)
	before := fs.Syncs()

	const writers, each = 32, 40
	var wg sync.WaitGroup
	var maxIdx uint64
	var mu sync.Mutex
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				idx, _, err := n.Propose([]byte(fmt.Sprintf("w%d-%d", w, i)))
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				maxIdx = max(maxIdx, idx)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	applied := 0
	timeout := time.After(10 * time.Second)
	for done := false; !done; {
		select {
		case m := <-ch:
			if m.Type == EntryCommand {
				applied++
			}
			done = m.Index == maxIdx
		case <-timeout:
			t.Fatalf("only %d of %d applied", applied, writers*each)
		}
	}
	syncs := fs.Syncs() - before
	t.Logf("%d proposals, %d fsyncs", writers*each, syncs)
	if syncs >= writers*each {
		t.Fatalf("no batching: %d fsyncs for %d proposals", syncs, writers*each)
	}
	n.Stop()
	_ = fs.Close()

	fs2, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer fs2.Close()
	_, es, _, _ := fs2.Load()
	if got := es[len(es)-1].Index; got < maxIdx {
		t.Fatalf("restart lost committed entries: last %d < %d", got, maxIdx)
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
