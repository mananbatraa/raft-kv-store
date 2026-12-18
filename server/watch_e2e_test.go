package server_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/client"
	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/server"
)

func newTestClient(t *testing.T, endpoints []string) *client.Client {
	t.Helper()
	cl, err := client.New(endpoints, client.WithBackoff(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	return cl
}

func TestHTTPListKeys(t *testing.T) {
	c := newHTTPCluster(t, 3)
	cl := newTestClient(t, c.endpoints())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range 25 {
		if err := cl.Put(ctx, fmt.Sprintf("u/%02d", i), fmt.Sprint("v", i)); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range []string{"u", "u0", "t/1", "v/1"} { // around the prefix
		if err := cl.Put(ctx, k, "x"); err != nil {
			t.Fatal(err)
		}
	}
	for _, cons := range []client.Consistency{client.Linearizable, client.Follower, client.Lease} {
		items, index, err := cl.List(ctx, "u/", cons)
		if err != nil {
			t.Fatalf("list (%s): %v", cons, err)
		}
		if len(items) != 25 || index == 0 {
			t.Fatalf("list (%s): %d items at index %d", cons, len(items), index)
		}
		for i, it := range items {
			if it.Key != fmt.Sprintf("u/%02d", i) || it.Value != fmt.Sprint("v", i) {
				t.Fatalf("list (%s) item %d = %+v", cons, i, it)
			}
		}
	}
	page, err := cl.ListPage(ctx, client.ListOptions{Prefix: "u/", Limit: 10, After: "u/04"})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 10 || !page.More || page.Items[0].Key != "u/05" || page.Items[9].Key != "u/14" {
		t.Fatalf("page = %+v", page)
	}
	all, _, err := cl.List(ctx, "", client.Follower)
	if err != nil || len(all) != 29 {
		t.Fatalf("list everything: %d items, %v", len(all), err)
	}
	empty, err := cl.ListPage(ctx, client.ListOptions{Prefix: "nope/"})
	if err != nil || empty.Items == nil || len(empty.Items) != 0 || empty.More {
		t.Fatalf("empty list = %+v %v", empty, err)
	}
	for _, q := range []string{"limit=0", "limit=10001", "limit=ten", "consistency=maybe"} {
		resp, err := http.Get(c.urls["n1"] + "/v1/keys?" + q)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("GET /v1/keys?%s = %d, want 400", q, resp.StatusCode)
		}
	}
}

type sseEvent struct {
	id, event, data string
}

// readEvents reads n events from an SSE body.
func readEvents(t *testing.T, sc *bufio.Scanner, n int) []sseEvent {
	t.Helper()
	var out []sseEvent
	var cur sseEvent
	for len(out) < n && sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			out = append(out, cur)
			cur = sseEvent{}
		case strings.HasPrefix(line, "id: "):
			cur.id = strings.TrimPrefix(line, "id: ")
		case strings.HasPrefix(line, "event: "):
			cur.event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			cur.data = strings.TrimPrefix(line, "data: ")
		}
	}
	if len(out) < n {
		t.Fatalf("stream ended after %d of %d events: %v", len(out), n, sc.Err())
	}
	return out
}

// openWatch opens a watch stream, closed when the test ends.
func openWatch(t *testing.T, ctx context.Context, url string, header map[string]string) (int, http.Header, *bufio.Scanner) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp.StatusCode, resp.Header, bufio.NewScanner(resp.Body)
}

// TestHTTPWatchStream checks the wire format: a progress event at the
// start, one event per change with the log index as its id, progress
// keep-alives, and resumption through Last-Event-ID.
func TestHTTPWatchStream(t *testing.T) {
	c := newHTTPCluster(t, 3)
	cl := newTestClient(t, c.endpoints())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cl.Put(ctx, "before", "x"); err != nil {
		t.Fatal(err)
	}
	follower := "n1"
	if follower == c.leader() {
		follower = "n2"
	}
	status, hdr, sc := openWatch(t, ctx, c.urls[follower]+"/v1/watch?prefix=w/&consistency=follower", nil)
	if status != http.StatusOK || hdr.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("watch: %d %s", status, hdr.Get("Content-Type"))
	}
	start := readEvents(t, sc, 1)[0]
	var p server.ProgressEvent
	if start.event != "progress" || json.Unmarshal([]byte(start.data), &p) != nil || p.Index == 0 || start.id != fmt.Sprint(p.Index) {
		t.Fatalf("first event = %+v", start)
	}
	if err := cl.Put(ctx, "w/a", "1"); err != nil {
		t.Fatal(err)
	}
	if err := cl.Put(ctx, "other", "ignored"); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Delete(ctx, "w/a"); err != nil {
		t.Fatal(err)
	}
	var got []kv.Event
	for len(got) < 2 {
		for _, e := range readEvents(t, sc, 1) {
			if e.event == "progress" {
				continue
			}
			var ev kv.Event
			if err := json.Unmarshal([]byte(e.data), &ev); err != nil {
				t.Fatalf("event %+v: %v", e, err)
			}
			if e.id != fmt.Sprint(ev.Index) || e.event != string(ev.Type) {
				t.Fatalf("event header %+v does not match data %+v", e, ev)
			}
			got = append(got, ev)
		}
	}
	if got[0].Type != kv.EventPut || got[0].Key != "w/a" || got[0].Value != "1" ||
		got[1].Type != kv.EventDelete || got[1].Key != "w/a" || got[1].Index <= got[0].Index {
		t.Fatalf("events = %+v", got)
	}
	// Idle streams get progress keep-alives (interval 200ms in tests).
	if e := readEvents(t, sc, 1)[0]; e.event != "progress" {
		t.Fatalf("expected a keep-alive, got %+v", e)
	}

	// An EventSource reconnecting with Last-Event-ID resumes after it, on
	// any node.
	_, _, sc2 := openWatch(t, ctx, c.urls[c.leader()]+"/v1/watch?prefix=w/",
		map[string]string{"Last-Event-ID": fmt.Sprint(got[0].Index)})
	evs := readEvents(t, sc2, 2)
	if evs[0].event != "progress" || evs[0].id != fmt.Sprint(got[0].Index) || evs[1].event != "delete" ||
		evs[1].id != fmt.Sprint(got[1].Index) {
		t.Fatalf("resumed stream = %+v", evs)
	}

	for _, q := range []string{"from=x", "consistency=maybe"} {
		r, err := http.Get(c.urls["n1"] + "/v1/watch?" + q)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusBadRequest {
			t.Fatalf("watch ?%s = %d, want 400", q, r.StatusCode)
		}
	}
}

// TestHTTPWatchCompacted: asking for events the node no longer keeps is a
// 410 with the index to resume after, and the client reports ErrCompacted.
func TestHTTPWatchCompacted(t *testing.T) {
	c := newHTTPCluster(t, 3, func(c *httpCluster) {
		c.kvCfg = func(cfg *kv.Config) { cfg.WatchHistory = 4; cfg.MaxWatchers = 1 }
	})
	cl := newTestClient(t, c.endpoints())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range 10 {
		if err := cl.Put(ctx, fmt.Sprint("k", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := cl.List(ctx, "", client.Follower); err != nil { // all nodes caught up
		t.Fatal(err)
	}
	leader := c.urls[c.leader()]
	resp, err := http.Get(leader + "/v1/watch?from=1")
	if err != nil {
		t.Fatal(err)
	}
	var er server.ErrorResponse
	_ = json.NewDecoder(resp.Body).Decode(&er)
	resp.Body.Close()
	if resp.StatusCode != http.StatusGone || er.Error != "compacted" || er.CompactedIndex == 0 {
		t.Fatalf("watch from 1: %d %+v, want 410 compacted", resp.StatusCode, er)
	}

	w := newTestClient(t, []string{leader}).Watch(ctx, "", client.WatchOptions{From: 1})
	for range w.Events() {
		t.Fatal("unexpected event")
	}
	if err := w.Err(); !errors.Is(err, client.ErrCompacted) {
		t.Fatalf("client watch err = %v, want ErrCompacted", err)
	}

	// MaxWatchers = 1: a second stream on the same node is a 429.
	_, _, sc := openWatch(t, ctx, leader+"/v1/watch?from="+fmt.Sprint(er.CompactedIndex+1), nil)
	readEvents(t, sc, 1)
	resp, err = http.Get(leader + "/v1/watch")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second watcher = %d, want 429", resp.StatusCode)
	}
}

// TestClientWatchSurvivesNodeFailure: the client's watch resumes on
// another node when the one streaming it dies, without losing or repeating
// an event.
func TestClientWatchSurvivesNodeFailure(t *testing.T) {
	c := newHTTPCluster(t, 3)
	writer := newTestClient(t, c.endpoints())
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := writer.Put(ctx, "seed", "x"); err != nil {
		t.Fatal(err)
	}
	// A fresh client starts its first stream on the first endpoint, n1.
	w := newTestClient(t, c.endpoints()).Watch(ctx, "c/", client.WatchOptions{})
	const n = 40
	done := make(chan error, 1)
	go func() {
		for i := range n {
			if i == n/2 {
				c.stop("n1") // kills the stream mid-way (and maybe the leader)
			}
			if err := writer.Put(ctx, "c/k", fmt.Sprint(i)); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	// The watch may start after the first few writes if n1 is slow to
	// answer; every event it does see must be in order, exactly once.
	next := -1
	for e := range w.Events() {
		var v int
		if _, err := fmt.Sscan(e.Value, &v); err != nil {
			t.Fatalf("event %+v", e)
		}
		if next >= 0 && v != next {
			t.Fatalf("got value %d, want %d (lost or repeated event)", v, next)
		}
		next = v + 1
		if v == n-1 {
			break
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if next != n {
		t.Fatalf("watch ended at %d: %v", next, w.Err())
	}
	if next < n/2+5 {
		t.Fatal("watch saw too few events to have crossed the failure")
	}
	cancel()
	for range w.Events() { // drain until the watch notices
	}
	if err := w.Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("err after cancel = %v", err)
	}
}
