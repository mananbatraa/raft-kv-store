package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/server"
)

// ListOptions selects a page of keys.
type ListOptions struct {
	Prefix string
	// After is exclusive: the last key of the previous page.
	After string
	// Limit is the page size (0: the server's default, 1000).
	Limit       int
	Consistency Consistency
}

// ListPage fetches one page of keys in key order. Follower and stale
// consistency spread pages over every node; the others go to the leader.
func (c *Client) ListPage(ctx context.Context, opts ListOptions) (*server.ListResponse, error) {
	q := url.Values{}
	if opts.Prefix != "" {
		q.Set("prefix", opts.Prefix)
	}
	if opts.After != "" {
		q.Set("after", opts.After)
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.Consistency != "" {
		q.Set("consistency", string(opts.Consistency))
	}
	raw, err := c.doRaw(ctx, http.MethodGet, "/v1/keys?"+q.Encode(), nil, nil, routeFor(opts.Consistency))
	if err != nil {
		return nil, err
	}
	var lr server.ListResponse
	if err := json.Unmarshal(raw, &lr); err != nil {
		return nil, fmt.Errorf("client: decode response: %w", err)
	}
	return &lr, nil
}

// List returns every key under prefix, paging as needed, and the index of
// the first page. Pages are read at different indexes, so the result is
// not a snapshot; but watching from index+1 and applying every event on
// top of it yields exactly the store's state (events carry full values).
func (c *Client) List(ctx context.Context, prefix string, consistency Consistency) ([]kv.KeyValue, uint64, error) {
	var out []kv.KeyValue
	var index uint64
	opts := ListOptions{Prefix: prefix, Consistency: consistency}
	for {
		page, err := c.ListPage(ctx, opts)
		if err != nil {
			return nil, 0, err
		}
		if index == 0 {
			index = page.Index
		}
		out = append(out, page.Items...)
		if !page.More || len(page.Items) == 0 {
			return out, index, nil
		}
		opts.After = page.Items[len(page.Items)-1].Key
	}
}

// ErrCompacted means a watch can no longer resume where it left off: the
// events it needs are gone from the cluster's history. List the keys again
// and watch from the list's index + 1. It wraps the server's answer, a
// *kv.CompactedError.
var ErrCompacted = errors.New("client: watch history compacted")

// WatchOptions configures a watch.
type WatchOptions struct {
	// From is the first log index to report; 0 means "from now", read with
	// Consistency (default Follower, so any node can start the watch).
	From        uint64
	Consistency Consistency
}

// Watch follows changes to the keys under prefix. Events arrive in log
// order on the returned channel, which is closed when ctx ends or the
// watch fails; Err then says why. If the node serving the stream fails,
// the watch resumes on another node from the index after the last event
// or progress report it saw, so no event is lost or repeated.
func (c *Client) Watch(ctx context.Context, prefix string, opts WatchOptions) *Watch {
	if opts.Consistency == "" {
		opts.Consistency = Follower
	}
	w := &Watch{events: make(chan kv.Event, 64), done: make(chan struct{})}
	go w.run(ctx, c, prefix, opts)
	return w
}

// Watch is a running watch; see Client.Watch.
type Watch struct {
	events chan kv.Event
	done   chan struct{}
	err    error
	next   uint64 // first index not yet seen in full
	seen   int    // events of index next already delivered (part of a transaction)
}

// Events delivers changes in log order.
func (w *Watch) Events() <-chan kv.Event { return w.events }

// Err returns why the watch ended, once Events is closed: ctx.Err() when
// the caller cancelled it, or an error wrapping ErrCompacted.
func (w *Watch) Err() error {
	<-w.done
	return w.err
}

func (w *Watch) run(ctx context.Context, c *Client, prefix string, opts WatchOptions) {
	defer close(w.done)
	defer close(w.events)
	w.next = opts.From
	backoff := c.backoff
	for {
		endpoint := c.pick(0, routeSpread)
		progressed, err := w.stream(ctx, c, endpoint, prefix, opts.Consistency)
		if ctx.Err() != nil {
			w.err = ctx.Err()
			return
		}
		var ce *kv.CompactedError
		if errors.As(err, &ce) {
			w.err = fmt.Errorf("%w: %w", ErrCompacted, err)
			return
		}
		var ae *APIError
		if errors.As(err, &ae) {
			w.err = err
			return
		}
		if progressed {
			backoff = c.backoff
		}
		select {
		case <-ctx.Done():
			w.err = ctx.Err()
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 500*time.Millisecond)
	}
}

// stream runs one connection. It reports whether it saw any event, and
// the error that ended it (a *kv.CompactedError or *APIError is final).
func (w *Watch) stream(ctx context.Context, c *Client, endpoint, prefix string, consistency Consistency) (bool, error) {
	q := url.Values{}
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	if w.next > 0 {
		q.Set("from", strconv.FormatUint(w.next, 10))
	} else {
		q.Set("consistency", string(consistency))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/v1/watch?"+q.Encode(), nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Accept", "text/event-stream")
	// The client's request timeout would cut the stream: use the same
	// transport without one. Liveness comes from the progress events.
	hc := &http.Client{Transport: c.http.Transport}
	resp, err := hc.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var er server.ErrorResponse
		_ = json.NewDecoder(resp.Body).Decode(&er)
		switch resp.StatusCode {
		case http.StatusGone:
			return false, &kv.CompactedError{Compacted: er.CompactedIndex}
		case http.StatusBadRequest:
			return false, &APIError{Status: resp.StatusCode, Message: er.Error}
		}
		return false, fmt.Errorf("%s: %s", resp.Status, er.Error)
	}
	progressed := false
	skip := w.seen // the new stream starts index next over
	err = readSSE(resp.Body, func(event string, complete bool, data []byte) error {
		switch event {
		case "put", "delete":
			var e kv.Event
			if err := json.Unmarshal(data, &e); err != nil {
				return err
			}
			if e.Index < w.next { // never repeat an event
				return nil
			}
			if skip > 0 && e.Index == w.next {
				skip--
				return nil
			}
			select {
			case w.events <- e:
			case <-ctx.Done():
				return ctx.Err()
			}
			switch {
			case complete:
				w.next, w.seen = e.Index+1, 0
			case e.Index == w.next:
				w.seen++
			default:
				w.next, w.seen = e.Index, 1
			}
			progressed = true
		case "progress":
			var p server.ProgressEvent
			if err := json.Unmarshal(data, &p); err != nil {
				return err
			}
			if p.Index >= w.next {
				w.next, w.seen = p.Index+1, 0
			}
		case "error":
			var er server.ErrorResponse
			_ = json.Unmarshal(data, &er)
			if er.Error == "compacted" {
				return &kv.CompactedError{Compacted: er.CompactedIndex}
			}
			return errors.New("watch: " + er.Error)
		}
		return nil
	})
	return progressed, err
}

// readSSE parses a text/event-stream body and calls fn for each event.
// complete is whether the event had an id: the server leaves it out on all
// but the last event of a transaction.
func readSSE(body io.Reader, fn func(event string, complete bool, data []byte) error) error {
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 64<<10), 8<<20) // one event holds a value of up to 1 MiB, JSON-escaped
	var event string
	var complete bool
	var data bytes.Buffer
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			if event != "" || data.Len() > 0 {
				if event == "" {
					event = "message"
				}
				if err := fn(event, complete, data.Bytes()); err != nil {
					return err
				}
			}
			event, complete = "", false
			data.Reset()
		case strings.HasPrefix(line, ":"): // comment
		case strings.HasPrefix(line, "id:"):
			complete = true
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.WriteString(strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return errors.New("watch stream ended")
}
