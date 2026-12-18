package kv_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/kv"
)

// collectUntil reads w until it has reported every index <= target.
func collectUntil(t *testing.T, w *kv.Watcher, target uint64) []kv.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var out []kv.Event
	for {
		evs, through, err := w.Next(ctx, 3) // small batches exercise the limit path
		if err != nil {
			t.Fatalf("watch next: %v (have %d events)", err, len(out))
		}
		out = append(out, evs...)
		if through >= target {
			return out
		}
	}
}

func mustWatch(t *testing.T, srv *kv.Server, req kv.WatchRequest) *kv.Watcher {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w, err := srv.Watch(ctx, req)
	if err != nil {
		t.Fatalf("watch %+v: %v", req, err)
	}
	t.Cleanup(w.Close)
	return w
}

// writeMix applies a mix of writes and returns the events they should
// produce, in order.
func writeMix(t *testing.T, ck *clerk, n int) []kv.Event {
	t.Helper()
	var want []kv.Event
	do := func(cmd kv.Command) kv.Result {
		res, ok := ck.do(cmd, 10*time.Second)
		if !ok {
			t.Fatalf("%v %q timed out", cmd.Kind, cmd.Key)
		}
		return res
	}
	for i := range n {
		key := fmt.Sprintf("w/%d", i%5)
		switch i % 4 {
		case 0, 1:
			res := do(kv.Command{Kind: kv.OpPut, Key: key, Value: fmt.Sprint(i)})
			want = append(want, kv.Event{Type: kv.EventPut, Key: key, Value: res.Value, Index: res.Index})
		case 2:
			res := do(kv.Command{Kind: kv.OpAppend, Key: key, Value: "+"})
			want = append(want, kv.Event{Type: kv.EventPut, Key: key, Value: res.Value, Index: res.Index})
		case 3:
			if res := do(kv.Command{Kind: kv.OpDelete, Key: key}); res.Found {
				want = append(want, kv.Event{Type: kv.EventDelete, Key: key, Index: res.Index})
			}
		}
		// Writes outside the prefix must not show up in w/ watches.
		do(kv.Command{Kind: kv.OpPut, Key: "other", Value: fmt.Sprint(i)})
	}
	return want
}

// TestWatchSameEventsOnEveryReplica: every replica applies the same log, so
// a watch on any node reports the same events with the same indexes.
func TestWatchSameEventsOnEveryReplica(t *testing.T) {
	c := newKVCluster(t, 3, true, 0)
	watchers := map[string]*kv.Watcher{}
	for _, id := range c.ids {
		watchers[id] = mustWatch(t, c.server(id), kv.WatchRequest{Prefix: "w/", From: 1})
	}
	want := writeMix(t, c.clerk("w"), 40)
	last := want[len(want)-1].Index
	for id, w := range watchers {
		if got := collectUntil(t, w, last); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s saw\n%+v\nwant\n%+v", id, got, want)
		}
	}
}

// TestWatchResumesOnAnotherNode: a client that loses its node resumes on
// another one from the index after the last event it saw, with no gap and
// no duplicate.
func TestWatchResumesOnAnotherNode(t *testing.T) {
	c := newKVCluster(t, 3, true, 0)
	want := writeMix(t, c.clerk("w"), 30)
	cut := want[9].Index
	var first []kv.Event
	for _, e := range collectUntil(t, mustWatch(t, c.server("n0"), kv.WatchRequest{Prefix: "w/", From: 1}), cut) {
		if e.Index <= cut { // the last batch may run past the cut
			first = append(first, e)
		}
	}
	rest := collectUntil(t, mustWatch(t, c.server("n2"), kv.WatchRequest{Prefix: "w/", From: cut + 1}), want[len(want)-1].Index)
	if got := append(first, rest...); !reflect.DeepEqual(got, want) {
		t.Fatalf("resumed stream\n%+v\nwant\n%+v", got, want)
	}
}

// TestWatchFromNowSkipsHistory: From == 0 starts after the current state,
// read linearizably on any node (follower modes) or on the leader.
func TestWatchFromNowSkipsHistory(t *testing.T) {
	c := newKVCluster(t, 3, true, 0)
	ck := c.clerk("w")
	ck.put(t, "k", "old")
	for _, mode := range []kv.ReadMode{kv.ReadFollower, kv.ReadFollowerLease, kv.ReadIndex} {
		srv := c.server("n1")
		if mode == kv.ReadIndex {
			srv = c.leader(t)
		}
		w := mustWatch(t, srv, kv.WatchRequest{Mode: mode})
		if w.Start() < 2 {
			t.Fatalf("mode %v: watch starts at %d, before the existing write", mode, w.Start())
		}
		ck.put(t, "k", fmt.Sprint("new", mode))
		res := ck.get(t, "k")
		evs := collectUntil(t, w, res.Index)
		if len(evs) != 1 || evs[0].Value != fmt.Sprint("new", mode) {
			t.Fatalf("mode %v: events %+v, want only the new write", mode, evs)
		}
	}
}

// TestWatchHistoryCompaction: a watcher that falls further behind than the
// history, or asks for an index the history no longer has, gets a
// CompactedError naming the index it can resume after.
func TestWatchHistoryCompaction(t *testing.T) {
	c := newKVCluster(t, 3, true, 0, func(c *kvCluster) { c.watchHistory = 8 })
	ck := c.clerk("w")
	srv := c.server("n0")
	slow := mustWatch(t, srv, kv.WatchRequest{From: 1})
	for i := range 20 {
		ck.put(t, fmt.Sprint("k", i), "v")
	}
	res := ck.get(t, "k19")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Let n0 apply every write first, so its history stops moving.
	if _, err := srv.Range(ctx, kv.RangeRequest{Mode: kv.ReadFollower}); err != nil {
		t.Fatal(err)
	}
	var ce *kv.CompactedError
	if _, _, err := slow.Next(ctx, 0); !errors.As(err, &ce) || ce.Compacted == 0 {
		t.Fatalf("slow watcher: err %v, want CompactedError", err)
	}
	if _, err := srv.Watch(ctx, kv.WatchRequest{From: 1}); !errors.As(err, &ce) {
		t.Fatalf("watch from 1: err %v, want CompactedError", err)
	}
	// Resuming right after the floor works and yields the retained events.
	w := mustWatch(t, srv, kv.WatchRequest{From: ce.Compacted + 1})
	evs := collectUntil(t, w, res.Index)
	if len(evs) == 0 || evs[0].Index <= ce.Compacted || evs[len(evs)-1].Key != "k19" {
		t.Fatalf("events after floor %d: %+v", ce.Compacted, evs)
	}
	if st := srv.Stats(); st.WatchFloor != ce.Compacted {
		t.Fatalf("Stats.WatchFloor = %d, want %d", st.WatchFloor, ce.Compacted)
	}
}

// TestWatchAfterSnapshotInstall: a follower that catches up by installing
// a snapshot has no events before it, and says so instead of silently
// skipping them.
func TestWatchAfterSnapshotInstall(t *testing.T) {
	c := newKVCluster(t, 3, true, 1500)
	ck := c.clerk("w")
	ck.put(t, "a", "1")
	c.crash("n2")
	for i := range 200 {
		ck.put(t, fmt.Sprint("k", i%10), fmt.Sprint(i))
	}
	c.start("n2")
	ck.put(t, "after", "x")
	srv := c.server("n2")
	deadline := time.Now().Add(10 * time.Second)
	for srv.Stats().WatchFloor == 0 {
		if time.Now().After(deadline) {
			t.Fatal("restarted follower never installed a snapshot")
		}
		time.Sleep(20 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var ce *kv.CompactedError
	if _, err := srv.Watch(ctx, kv.WatchRequest{From: 2}); !errors.As(err, &ce) {
		t.Fatalf("watch before snapshot: err %v, want CompactedError", err)
	}
	// The recovery path: list, then watch from the list's index + 1.
	page, err := srv.Range(ctx, kv.RangeRequest{Prefix: "k", Mode: kv.ReadFollower})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 10 {
		t.Fatalf("list after snapshot: %d keys, want 10", len(page.Items))
	}
	w := mustWatch(t, srv, kv.WatchRequest{Prefix: "k", From: page.Index + 1})
	res, _ := ck.do(kv.Command{Kind: kv.OpPut, Key: "k0", Value: "final"}, 10*time.Second)
	if evs := collectUntil(t, w, res.Index); len(evs) != 1 || evs[0].Value != "final" {
		t.Fatalf("events after recovery: %+v", evs)
	}
}

// TestListThenWatchConverges is the list+watch contract under concurrent
// writes: list in small pages (each at its own index) from a follower,
// watch from the first page's index + 1, apply every event on top, and the
// mirror equals the store.
func TestListThenWatchConverges(t *testing.T) {
	c := newKVCluster(t, 3, true, 0)
	c.leader(t)
	c.clerk("init").put(t, "init", "x") // every node knows the leader
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := c.clerk(fmt.Sprint("writer", w))
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				key := fmt.Sprintf("m/%02d", c.randIntn(30))
				var cmd kv.Command
				switch c.randIntn(4) {
				case 0:
					cmd = kv.Command{Kind: kv.OpDelete, Key: key}
				case 1:
					cmd = kv.Command{Kind: kv.OpAppend, Key: key, Value: "+"}
				case 2:
					cmd = kv.Command{Kind: kv.OpCAS, Key: key, ExpectAbsent: true, Value: "new"}
				default:
					cmd = kv.Command{Kind: kv.OpPut, Key: key, Value: fmt.Sprint(w, ":", i)}
				}
				ck.do(cmd, 5*time.Second)
			}
		}()
	}
	time.Sleep(200 * time.Millisecond) // let some state build up

	srv := c.server("n1")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	mirror := map[string]string{}
	var from uint64
	after := ""
	for {
		page, err := srv.Range(ctx, kv.RangeRequest{Prefix: "m/", After: after, Limit: 4, Mode: kv.ReadFollower})
		if err != nil {
			t.Fatal(err)
		}
		if from == 0 {
			from = page.Index + 1
		}
		for _, it := range page.Items {
			mirror[it.Key] = it.Value
		}
		if !page.More {
			break
		}
		after = page.Items[len(page.Items)-1].Key
		time.Sleep(10 * time.Millisecond) // let writes land between pages
	}
	w := mustWatch(t, srv, kv.WatchRequest{Prefix: "m/", From: from})
	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()

	final, err := c.server("n0").Range(ctx, kv.RangeRequest{Prefix: "m/", Limit: 1000, Mode: kv.ReadFollower})
	if err != nil {
		t.Fatal(err)
	}
	var applied int
	for _, e := range collectUntil(t, w, final.Index) {
		applied++
		switch e.Type {
		case kv.EventPut:
			mirror[e.Key] = e.Value
		case kv.EventDelete:
			delete(mirror, e.Key)
		}
	}
	want := map[string]string{}
	for _, it := range final.Items {
		want[it.Key] = it.Value
	}
	if !reflect.DeepEqual(mirror, want) {
		t.Fatalf("mirror diverged after %d events:\n got %v\nwant %v", applied, mirror, want)
	}
	if applied == 0 {
		t.Fatal("no events were applied; the test did not exercise the watch")
	}
}

// leader waits for a leader and returns its server.
func (c *kvCluster) leader(t *testing.T) *kv.Server {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range c.ids {
			if srv := c.server(id); srv != nil {
				if _, ok := srv.Node().State(); ok {
					return srv
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no leader")
	return nil
}

func TestWatcherLimit(t *testing.T) {
	c := newKVCluster(t, 1, true, 0, func(c *kvCluster) { c.maxWatchers = 2 })
	srv := c.server("n0")
	c.clerk("w").put(t, "k", "v")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w1, err := srv.Watch(ctx, kv.WatchRequest{From: 1})
	if err != nil {
		t.Fatal(err)
	}
	mustWatch(t, srv, kv.WatchRequest{From: 1})
	if _, err := srv.Watch(ctx, kv.WatchRequest{From: 1}); !errors.Is(err, kv.ErrTooManyWatchers) {
		t.Fatalf("third watcher: err %v, want ErrTooManyWatchers", err)
	}
	if n := srv.Stats().Watchers; n != 2 {
		t.Fatalf("Stats.Watchers = %d, want 2", n)
	}
	w1.Close()
	w1.Close() // idempotent
	if _, _, err := w1.Next(ctx, 0); !errors.Is(err, kv.ErrWatcherClosed) {
		t.Fatalf("Next after Close: %v", err)
	}
	mustWatch(t, srv, kv.WatchRequest{From: 1})
}

// TestWatchEndsOnStop: a blocked Next returns when the replica stops.
func TestWatchEndsOnStop(t *testing.T) {
	c := newKVCluster(t, 3, true, 0)
	c.clerk("w").put(t, "k", "v")
	w := mustWatch(t, c.server("n1"), kv.WatchRequest{Mode: kv.ReadFollower})
	errCh := make(chan error, 1)
	go func() {
		for { // a leader change may apply a no-op entry: keep reading
			if _, _, err := w.Next(context.Background(), 0); err != nil {
				errCh <- err
				return
			}
		}
	}()
	time.Sleep(50 * time.Millisecond)
	c.crash("n1")
	select {
	case err := <-errCh:
		if !errors.Is(err, kv.ErrStopped) {
			t.Fatalf("Next after stop: %v, want ErrStopped", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Next did not return after Stop")
	}
}
