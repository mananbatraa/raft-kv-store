package kv

import (
	"fmt"
	"testing"
)

func TestApplySemantics(t *testing.T) {
	sm := NewStateMachine(0)
	steps := []struct {
		cmd  Command
		want Result
	}{
		{Command{Kind: OpGet, Key: "a"}, Result{}},
		{Command{Kind: OpPut, Key: "a", Value: "1"}, Result{Value: "1", Found: true}},
		{Command{Kind: OpAppend, Key: "a", Value: "2"}, Result{Value: "12", Found: true}},
		{Command{Kind: OpGet, Key: "a"}, Result{Value: "12", Found: true}},
		{Command{Kind: OpCAS, Key: "a", Expected: "nope", Value: "x"}, Result{Value: "12", Found: true}},
		{Command{Kind: OpCAS, Key: "a", Expected: "12", Value: "x"}, Result{Value: "x", Found: true, Swapped: true}},
		{Command{Kind: OpCAS, Key: "b", ExpectAbsent: true, Value: "new"}, Result{Value: "new", Swapped: true}},
		{Command{Kind: OpCAS, Key: "b", ExpectAbsent: true, Value: "again"}, Result{Value: "new", Found: true}},
		{Command{Kind: OpDelete, Key: "a"}, Result{Value: "x", Found: true}},
		{Command{Kind: OpDelete, Key: "a"}, Result{}},
		{Command{Kind: OpAppend, Key: "c", Value: "z"}, Result{Value: "z", Found: true}},
		{Command{Kind: OpKind(99), Key: "c"}, Result{}},
	}
	for i, st := range steps {
		got := sm.Apply(uint64(i+1), st.cmd)
		st.want.Index = uint64(i + 1)
		if got != st.want {
			t.Fatalf("step %d %v: got %+v, want %+v", i, st.cmd.Kind, got, st.want)
		}
	}
	if sm.Len() != 2 {
		t.Fatalf("Len = %d, want 2", sm.Len())
	}
}

func TestDuplicateDetection(t *testing.T) {
	sm := NewStateMachine(0)
	first := sm.Apply(1, Command{Kind: OpAppend, Key: "k", Value: "x", ClientID: "c1", Seq: 1})
	dup := sm.Apply(2, Command{Kind: OpAppend, Key: "k", Value: "x", ClientID: "c1", Seq: 1})
	if dup != first {
		t.Fatalf("duplicate returned %+v, want cached %+v", dup, first)
	}
	if v, _ := sm.Get("k"); v != "x" {
		t.Fatalf("duplicate append applied twice: %q", v)
	}
	// An older request (already answered) is not re-executed either.
	sm.Apply(3, Command{Kind: OpAppend, Key: "k", Value: "y", ClientID: "c1", Seq: 2})
	sm.Apply(4, Command{Kind: OpAppend, Key: "k", Value: "x", ClientID: "c1", Seq: 1})
	if v, _ := sm.Get("k"); v != "xy" {
		t.Fatalf("stale retry re-executed: %q", v)
	}
	// Other clients are independent.
	sm.Apply(5, Command{Kind: OpAppend, Key: "k", Value: "z", ClientID: "c2", Seq: 1})
	if v, _ := sm.Get("k"); v != "xyz" {
		t.Fatalf("got %q, want xyz", v)
	}
}

func TestSessionEvictionIsDeterministic(t *testing.T) {
	run := func() *StateMachine {
		sm := NewStateMachine(3)
		for i := 0; i < 10; i++ {
			sm.Apply(uint64(i+1), Command{Kind: OpPut, Key: "k", Value: "v", ClientID: fmt.Sprintf("c%d", i), Seq: 1})
		}
		return sm
	}
	a, b := run(), run()
	if len(a.sessions) != 3 {
		t.Fatalf("sessions = %d, want 3", len(a.sessions))
	}
	for id := range a.sessions {
		if _, ok := b.sessions[id]; !ok {
			t.Fatalf("replicas evicted different sessions")
		}
	}
	for _, id := range []string{"c7", "c8", "c9"} {
		if _, ok := a.sessions[id]; !ok {
			t.Fatalf("most recent session %s evicted", id)
		}
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	sm := NewStateMachine(0)
	sm.Apply(1, Command{Kind: OpPut, Key: "a", Value: "1", ClientID: "c", Seq: 7})
	sm.Apply(2, Command{Kind: OpPut, Key: "b", Value: "2"})
	snap, err := sm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := NewStateMachine(0)
	if err := restored.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if v, ok := restored.Get("a"); !ok || v != "1" {
		t.Fatalf("a = %q,%v", v, ok)
	}
	// Sessions survive, so a retry after restore is still deduplicated.
	restored.Apply(3, Command{Kind: OpPut, Key: "a", Value: "dup", ClientID: "c", Seq: 7})
	if v, _ := restored.Get("a"); v != "1" {
		t.Fatalf("retry after restore re-executed: %q", v)
	}
	if err := restored.Restore([]byte("garbage")); err == nil {
		t.Fatal("expected error restoring garbage")
	}
}

func TestCommandCodec(t *testing.T) {
	in := Command{Kind: OpCAS, Key: "k", Value: "v", Expected: "e", ExpectAbsent: true, ClientID: "c", Seq: 9}
	b, err := EncodeCommand(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := DecodeCommand(b)
	if err != nil || out != in {
		t.Fatalf("round trip: %+v, %v", out, err)
	}
	if _, err := DecodeCommand([]byte("{")); err == nil {
		t.Fatal("expected decode error")
	}
}

func TestParseReadMode(t *testing.T) {
	for in, want := range map[string]ReadMode{"": ReadIndex, "index": ReadIndex, "lease": ReadLease, "follower": ReadFollower, "follower-lease": ReadFollowerLease, "log": ReadLog, "stale": ReadStale} {
		got, err := ParseReadMode(in)
		if err != nil || got != want {
			t.Fatalf("ParseReadMode(%q) = %v, %v", in, got, err)
		}
	}
	if _, err := ParseReadMode("bogus"); err == nil {
		t.Fatal("expected error")
	}
}

func TestOpKindString(t *testing.T) {
	for k, want := range map[OpKind]string{OpGet: "get", OpPut: "put", OpAppend: "append", OpDelete: "delete", OpCAS: "cas", OpTxn: "txn", 42: "op(42)"} {
		if k.String() != want {
			t.Fatalf("%d.String() = %q", k, k.String())
		}
	}
}
