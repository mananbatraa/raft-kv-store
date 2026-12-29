package kv

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func txnSM(t *testing.T) (*StateMachine, *[]Event) {
	t.Helper()
	sm := NewStateMachine(0)
	sm.Apply(1, Command{Kind: OpPut, Key: "a", Value: "1"})
	sm.Apply(2, Command{Kind: OpPut, Key: "b", Value: "2"})
	events := new([]Event)
	sm.onChange = func(e Event) { *events = append(*events, e) }
	return sm, events
}

func TestTxnCompares(t *testing.T) {
	cases := []struct {
		cmp  Compare
		want bool
	}{
		{Compare{"a", CompareEqual, "1"}, true},
		{Compare{"a", CompareEqual, "2"}, false},
		{Compare{"nope", CompareEqual, ""}, false},
		{Compare{"a", CompareNotEqual, "2"}, true},
		{Compare{"a", CompareNotEqual, "1"}, false},
		{Compare{"nope", CompareNotEqual, "1"}, true},
		{Compare{"a", CompareExists, ""}, true},
		{Compare{"nope", CompareExists, ""}, false},
		{Compare{"a", CompareAbsent, ""}, false},
		{Compare{"nope", CompareAbsent, ""}, true},
		{Compare{"a", "bogus", ""}, false},
	}
	sm, _ := txnSM(t)
	for _, tc := range cases {
		// A condition that always holds must not mask the one under test.
		txn := &Txn{Compare: []Compare{{"b", CompareEqual, "2"}, tc.cmp}}
		if got := sm.Apply(3, Command{Kind: OpTxn, Txn: txn}).Txn.Succeeded; got != tc.want {
			t.Errorf("%+v = %v, want %v", tc.cmp, got, tc.want)
		}
	}
}

func TestTxnRunsOneBranchInOrder(t *testing.T) {
	sm, events := txnSM(t)
	txn := &Txn{
		Compare: []Compare{{"a", CompareEqual, "1"}},
		Then: []TxnOp{
			{TxnPut, "c", "x"}, {TxnAppend, "c", "y"}, {TxnGet, "c", ""},
			{TxnDelete, "a", ""}, {TxnGet, "a", ""}, {TxnDelete, "a", ""},
		},
		Else: []TxnOp{{TxnGet, "a", ""}, {TxnPut, "lost", "1"}},
	}
	res := sm.Apply(7, Command{Kind: OpTxn, Txn: txn})
	want := []TxnOpResult{
		{TxnPut, "c", "", true}, {TxnAppend, "c", "xy", true}, {TxnGet, "c", "xy", true},
		{TxnDelete, "a", "", true}, {TxnGet, "a", "", false}, {TxnDelete, "a", "", false},
	}
	if res.Index != 7 || !res.Txn.Succeeded || !reflect.DeepEqual(res.Txn.Results, want) {
		t.Fatalf("result = %+v %+v", res, res.Txn)
	}
	// One event per key with its net change, in order of first write.
	if want := []Event{{EventPut, "c", "xy", 7}, {EventDelete, "a", "", 7}}; !reflect.DeepEqual(*events, want) {
		t.Fatalf("events = %+v", *events)
	}
	// The same transaction again: "a" is gone, so Else runs.
	res = sm.Apply(8, Command{Kind: OpTxn, Txn: txn})
	if res.Txn.Succeeded || len(res.Txn.Results) != 2 || res.Txn.Results[0].Found {
		t.Fatalf("else = %+v", res.Txn)
	}
	items, _ := sm.Range("", "", 0, 0)
	if got := keysOf(items); !reflect.DeepEqual(got, []string{"b", "c", "lost"}) {
		t.Fatalf("keys = %v", got)
	}
}

// A key created and deleted by the same transaction was never visible, so
// watchers hear nothing about it.
func TestTxnNetNothingHasNoEvent(t *testing.T) {
	sm, events := txnSM(t)
	sm.Apply(3, Command{Kind: OpTxn, Txn: &Txn{Then: []TxnOp{{TxnPut, "t", "1"}, {TxnDelete, "t", ""}, {TxnDelete, "u", ""}}}})
	if len(*events) != 0 || sm.Len() != 2 {
		t.Fatalf("events %+v, %d keys", *events, sm.Len())
	}
}

func TestTxnTooLargeHasNoEffect(t *testing.T) {
	sm, events := txnSM(t)
	sm.Apply(3, Command{Kind: OpPut, Key: "big", Value: strings.Repeat("x", MaxTxnReadBytes/2+1)})
	*events = nil
	res := sm.Apply(4, Command{Kind: OpTxn, Txn: &Txn{Then: []TxnOp{
		{TxnPut, "a", "changed"}, {TxnDelete, "b", ""}, {TxnPut, "new", "1"}, {TxnDelete, "new", ""}, {TxnPut, "new2", "1"},
		{TxnGet, "big", ""}, {TxnAppend, "big", "!"},
	}}})
	if !res.Txn.TooLarge || res.Txn.Succeeded || res.Txn.Results != nil || len(*events) != 0 {
		t.Fatalf("result = %+v, events %+v", res.Txn, *events)
	}
	items, _ := sm.Range("", "", 0, 0)
	if got := keysOf(items); !reflect.DeepEqual(got, []string{"a", "b", "big"}) {
		t.Fatalf("keys after undo = %v", got)
	}
	if items[0].Value != "1" || items[1].Value != "2" || len(items[2].Value) != MaxTxnReadBytes/2+1 {
		t.Fatal("a value was not restored")
	}
}

func TestTxnAppliedOnceAcrossSnapshot(t *testing.T) {
	sm, _ := txnSM(t)
	cmd := Command{Kind: OpTxn, ClientID: "c", Seq: 1, Txn: &Txn{Then: []TxnOp{{TxnAppend, "a", "+"}, {TxnAppend, "b", "+"}}}}
	first := sm.Apply(3, cmd)
	snap, err := sm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := NewStateMachine(0)
	if err := restored.Restore(snap); err != nil {
		t.Fatal(err)
	}
	for _, m := range []*StateMachine{sm, restored} {
		if dup := m.Apply(4, cmd); !reflect.DeepEqual(dup, first) {
			t.Fatalf("retry = %+v %+v, want %+v", dup, dup.Txn, first.Txn)
		}
		if a, _ := m.Get("a"); a != "1+" {
			t.Fatalf("a = %q: applied twice", a)
		}
	}
	// Read-only transactions are not worth a session entry.
	sm.Apply(5, Command{Kind: OpTxn, ClientID: "reader", Seq: 1, Txn: &Txn{Then: []TxnOp{{TxnGet, "a", ""}}}})
	if _, ok := sm.sessions["reader"]; ok {
		t.Fatal("read-only transaction cached in the session table")
	}
}

func TestTxnMalformedCommandIsNoOp(t *testing.T) {
	sm, events := txnSM(t)
	if res := sm.Apply(3, Command{Kind: OpTxn}); res.Txn != nil {
		t.Fatalf("result = %+v", res)
	}
	sm.Apply(4, Command{Kind: OpTxn, Txn: &Txn{Then: []TxnOp{{"bogus", "a", "x"}}}})
	if v, _ := sm.Get("a"); v != "1" {
		t.Fatalf("a = %q", v)
	}
	_ = events
}

func TestTxnValidate(t *testing.T) {
	many := make([]TxnOp, MaxTxnOps+1)
	for i := range many {
		many[i] = TxnOp{TxnGet, "k", ""}
	}
	for name, txn := range map[string]*Txn{
		"nil":             nil,
		"empty":           {},
		"too many":        {Then: many},
		"compare op":      {Compare: []Compare{{"a", "==", "1"}}},
		"compare key":     {Compare: []Compare{{"", CompareExists, ""}}},
		"op":              {Then: []TxnOp{{"cas", "a", ""}}},
		"key":             {Else: []TxnOp{{TxnPut, "", "v"}}},
		"no compare kind": {Compare: []Compare{{Key: "a"}}},
	} {
		if err := txn.Validate(); !errors.Is(err, ErrInvalidTxn) {
			t.Errorf("%s: %v", name, err)
		}
	}
	ok := &Txn{Then: many[:MaxTxnOps]}
	if err := ok.Validate(); err != nil || !ok.ReadOnly() {
		t.Fatalf("max size: %v, read-only %v", err, ok.ReadOnly())
	}
	if (&Txn{Else: []TxnOp{{TxnDelete, "a", ""}}}).ReadOnly() {
		t.Fatal("a delete in else is not read-only")
	}
}

// A batch limit must not cut a transaction in two: the watcher would resume
// at the next index and lose the rest.
func TestHistoryKeepsTransactionsWhole(t *testing.T) {
	h := newHistory(100)
	for idx := uint64(1); idx <= 5; idx++ {
		for k := range 3 {
			h.push(Event{Type: EventPut, Key: fmt.Sprintf("k%d", k), Index: idx})
		}
	}
	for limit := 1; limit <= 16; limit++ {
		got, from := 0, uint64(1)
		for from <= 5 {
			events, through := h.collect(from, 5, "", limit)
			if len(events)%3 != 0 || len(events) == 0 {
				t.Fatalf("limit %d: batch of %d events splits a transaction", limit, len(events))
			}
			got += len(events)
			from = through + 1
		}
		if got != 15 {
			t.Fatalf("limit %d: %d events, want 15", limit, got)
		}
	}
	if events, through := h.collect(1, 5, "k1", 0); len(events) != 5 || through != 5 {
		t.Fatalf("no limit: %d events through %d", len(events), through)
	}
}
