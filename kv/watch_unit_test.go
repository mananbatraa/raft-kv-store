package kv

import (
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestChangeEvents(t *testing.T) {
	sm := NewStateMachine(0)
	var got []Event
	sm.onChange = func(e Event) { got = append(got, e) }
	cmds := []Command{
		{Kind: OpGet, Key: "a"},                                    // 1: read, no event
		{Kind: OpPut, Key: "a", Value: "1"},                        // 2
		{Kind: OpAppend, Key: "a", Value: "2"},                     // 3: full value "12"
		{Kind: OpCAS, Key: "a", Expected: "nope", Value: "x"},      // 4: failed, no event
		{Kind: OpCAS, Key: "a", Expected: "12", Value: "x"},        // 5
		{Kind: OpDelete, Key: "missing"},                           // 6: nothing deleted
		{Kind: OpDelete, Key: "a"},                                 // 7
		{Kind: OpPut, Key: "b", Value: "v", ClientID: "c", Seq: 1}, // 8
		{Kind: OpPut, Key: "b", Value: "v", ClientID: "c", Seq: 1}, // 9: duplicate, no event
		{Kind: OpKind(99), Key: "b"},                               // 10: unknown, no event
	}
	for i, c := range cmds {
		sm.Apply(uint64(i+1), c)
	}
	want := []Event{
		{Type: EventPut, Key: "a", Value: "1", Index: 2},
		{Type: EventPut, Key: "a", Value: "12", Index: 3},
		{Type: EventPut, Key: "a", Value: "x", Index: 5},
		{Type: EventDelete, Key: "a", Index: 7},
		{Type: EventPut, Key: "b", Value: "v", Index: 8},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("events:\n got %+v\nwant %+v", got, want)
	}
}

func keysOf(items []KeyValue) []string {
	out := make([]string, len(items))
	for i, kv := range items {
		out[i] = kv.Key
	}
	return out
}

func TestRange(t *testing.T) {
	sm := NewStateMachine(0)
	for i, k := range []string{"users/2", "users/10", "users/1", "user", "users0", "a", "users/1/x", "z"} {
		sm.Apply(uint64(i+1), Command{Kind: OpPut, Key: k, Value: "v" + k})
	}
	sm.Apply(100, Command{Kind: OpDelete, Key: "users/2"})
	cases := []struct {
		prefix, after string
		limit         int
		want          []string
		more          bool
	}{
		{"users/", "", 0, []string{"users/1", "users/1/x", "users/10"}, false},
		{"users/", "", 2, []string{"users/1", "users/1/x"}, true},
		{"users/", "users/1/x", 2, []string{"users/10"}, false},
		{"users/", "users/10", 0, nil, false},
		{"users/", "a", 0, []string{"users/1", "users/1/x", "users/10"}, false}, // after before the prefix
		{"", "", 0, []string{"a", "user", "users/1", "users/1/x", "users/10", "users0", "z"}, false},
		{"", "users0", 0, []string{"z"}, false},
		{"nope", "", 0, nil, false},
	}
	for _, c := range cases {
		items, more := sm.Range(c.prefix, c.after, c.limit, 0)
		if got := keysOf(items); (len(got) > 0 || len(c.want) > 0) && !reflect.DeepEqual(got, c.want) || more != c.more {
			t.Errorf("Range(%q, %q, %d) = %v more=%v, want %v more=%v", c.prefix, c.after, c.limit, got, more, c.want, c.more)
		}
		for _, kv := range items {
			if kv.Value != "v"+kv.Key {
				t.Errorf("value of %q = %q", kv.Key, kv.Value)
			}
		}
	}
}

func TestRangeByteBudget(t *testing.T) {
	sm := NewStateMachine(0)
	for i := range 5 {
		sm.Apply(uint64(i+1), Command{Kind: OpPut, Key: fmt.Sprint("k", i), Value: strings.Repeat("x", 98)})
	}
	// Each entry is 100 bytes: a 250-byte budget fits two.
	items, more := sm.Range("", "", 0, 250)
	if len(items) != 2 || !more {
		t.Fatalf("got %d items more=%v, want 2 more=true", len(items), more)
	}
	// One entry is always returned, so paging cannot get stuck.
	items, more = sm.Range("", "", 0, 10)
	if len(items) != 1 || !more {
		t.Fatalf("tiny budget: got %d items more=%v, want 1 more=true", len(items), more)
	}
}

// TestRangeMatchesModel checks the key index against a sorted copy of the
// map through random puts, appends, CAS, deletes and a snapshot restore.
func TestRangeMatchesModel(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	sm := NewStateMachine(0)
	model := map[string]string{}
	key := func() string { return fmt.Sprintf("%c/%d", 'a'+rng.Intn(3), rng.Intn(40)) }
	check := func(step int) {
		t.Helper()
		var want []string
		for k := range model {
			want = append(want, k)
		}
		sort.Strings(want)
		var got []string
		after := ""
		for { // page through in small pages
			items, more := sm.Range("", after, 7, 0)
			got = append(got, keysOf(items)...)
			if !more {
				break
			}
			after = items[len(items)-1].Key
		}
		if !reflect.DeepEqual(got, want) && len(got)+len(want) > 0 {
			t.Fatalf("step %d: range %v, model %v", step, got, want)
		}
	}
	for i := 1; i <= 3000; i++ {
		k := key()
		switch rng.Intn(4) {
		case 0:
			sm.Apply(uint64(i), Command{Kind: OpPut, Key: k, Value: "v"})
			model[k] = "v"
		case 1:
			sm.Apply(uint64(i), Command{Kind: OpAppend, Key: k, Value: "a"})
			model[k] += "a"
		case 2:
			if sm.Apply(uint64(i), Command{Kind: OpCAS, Key: k, ExpectAbsent: true, Value: "c"}).Swapped {
				model[k] = "c"
			}
		default:
			sm.Apply(uint64(i), Command{Kind: OpDelete, Key: k})
			delete(model, k)
		}
		if i%250 == 0 {
			check(i)
		}
		if i == 1500 {
			snap, err := sm.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			sm = NewStateMachine(0)
			if err := sm.Restore(snap); err != nil {
				t.Fatal(err)
			}
			check(i)
		}
	}
}

func TestHistoryRing(t *testing.T) {
	h := newHistory(4)
	for i := uint64(1); i <= 6; i++ {
		h.push(Event{Type: EventPut, Key: fmt.Sprint("k", i%2), Index: i * 10})
	}
	// Capacity 4: events 10 and 20 were evicted.
	if h.floor != 20 {
		t.Fatalf("floor = %d, want 20", h.floor)
	}
	evs, through := h.collect(21, 100, "", 0)
	if len(evs) != 4 || evs[0].Index != 30 || evs[3].Index != 60 || through != 100 {
		t.Fatalf("collect all: %+v through %d", evs, through)
	}
	evs, through = h.collect(35, 55, "k0", 0) // 40 (k0); 50 is k1; 60 is past 55
	if len(evs) != 1 || evs[0].Index != 40 || through != 55 {
		t.Fatalf("collect window/prefix: %+v through %d", evs, through)
	}
	evs, through = h.collect(0, 100, "", 2)
	if len(evs) != 2 || through != 40 {
		t.Fatalf("collect limit: %+v through %d, want 2 events through 40", evs, through)
	}
	h.reset(70)
	if h.floor != 70 || h.n != 0 {
		t.Fatalf("after reset: floor %d n %d", h.floor, h.n)
	}
	h.reset(5) // never moves backwards
	if h.floor != 70 {
		t.Fatalf("floor moved back to %d", h.floor)
	}
}

func TestCompactedErrorMessage(t *testing.T) {
	var err error = &CompactedError{Compacted: 9}
	var ce *CompactedError
	if !errors.As(err, &ce) || ce.Compacted != 9 || !strings.Contains(err.Error(), "9") {
		t.Fatalf("bad CompactedError: %v", err)
	}
}
