package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/mananbatraa/raft-kv-store/kv"
)

// MaxListLimit caps ?limit= on GET /v1/keys.
const MaxListLimit = 10_000

// watchBatch caps the events read from the history per write to the stream.
const watchBatch = 256

// ListResponse is the body of GET /v1/keys.
type ListResponse struct {
	Items []kv.KeyValue `json:"items"`
	// More means keys remain: ask again with ?after=<last key>.
	More bool `json:"more"`
	// Index is the applied log index the page was read at. To follow the
	// keys from here, watch with ?from=Index+1 (using the first page's
	// index when paging).
	Index uint64 `json:"index"`
}

// ProgressEvent is the data of a watch stream's "progress" event: every
// change with an index <= Index has been sent.
type ProgressEvent struct {
	Index uint64 `json:"index"`
}

// handleList serves GET /v1/keys?prefix=&after=&limit=&consistency=.
func (a *API) handleList(w http.ResponseWriter, r *http.Request, ws Watchable) {
	mode, ok := a.readMode(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	req := kv.RangeRequest{Prefix: q.Get("prefix"), After: q.Get("after"), Mode: mode}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > MaxListLimit {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: fmt.Sprintf("limit must be 1..%d", MaxListLimit)})
			return
		}
		req.Limit = n
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.opts.RequestTimeout)
	defer cancel()
	res, err := ws.Range(ctx, req)
	if err != nil {
		a.writeError(w, err)
		return
	}
	if res.Items == nil {
		res.Items = []kv.KeyValue{}
	}
	writeJSON(w, http.StatusOK, ListResponse{Items: res.Items, More: res.More, Index: res.Index})
}

// handleWatch serves GET /v1/watch?prefix=&from=&consistency= as a stream
// of server-sent events:
//
//	id: 42
//	event: put            (or delete)
//	data: {"type":"put","key":"users/1","value":"...","index":42}
//
//	id: 57
//	event: progress       (all changes through 57 sent; also a keep-alive)
//	data: {"index":57}
//
//	event: error          (the stream ends after it)
//	data: {"error":"compacted","compacted_index":90}
//
// A transaction that changed several keys sends one event per key, all with
// the same index; only the last one has an id, so that a client cut off in
// the middle resumes at the whole transaction rather than after it.
//
// Every id is a log index, so a client resumes on any node
// with ?from=<last id>+1, and a browser EventSource resumes by itself
// through the Last-Event-ID header. The first event is a progress event at
// the watch's start - 1.
func (a *API) handleWatch(w http.ResponseWriter, r *http.Request, ws Watchable) {
	mode, ok := a.readMode(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	req := kv.WatchRequest{Prefix: q.Get("prefix"), Mode: mode}
	from, last := q.Get("from"), r.Header.Get("Last-Event-ID")
	if from != "" {
		n, err := strconv.ParseUint(from, 10, 64)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "from must be a log index"})
			return
		}
		req.From = n
	}
	if last != "" { // an EventSource reconnecting: resume after its last event
		n, err := strconv.ParseUint(last, 10, 64)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "Last-Event-ID must be a log index"})
			return
		}
		req.From = n + 1
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.opts.RequestTimeout)
	watcher, err := ws.Watch(ctx, req)
	cancel()
	if err != nil {
		a.writeError(w, err)
		return
	}
	defer watcher.Close()

	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{}) // a stream outlives any server write timeout
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no") // disable proxy buffering (nginx)
	w.WriteHeader(http.StatusOK)

	through := watcher.Start() - 1
	if writeSSE(w, through, "progress", ProgressEvent{Index: through}) != nil || rc.Flush() != nil {
		return
	}
	interval := a.opts.WatchProgressInterval
	lastSent := time.Now()
	for {
		nctx, ncancel := context.WithTimeout(r.Context(), interval)
		events, upTo, err := watcher.Next(nctx, watchBatch)
		ncancel()
		var werr error
		switch {
		case err == nil:
			through = upTo
			for i, e := range events {
				id := e.Index
				if i+1 < len(events) && events[i+1].Index == e.Index {
					id = 0 // more of this transaction to come: not a resume point yet
				}
				if werr = writeSSE(w, id, string(e.Type), e); werr != nil {
					break
				}
			}
			if werr == nil && (len(events) > 0 || time.Since(lastSent) >= interval) {
				if len(events) == 0 || events[len(events)-1].Index < through {
					werr = writeSSE(w, through, "progress", ProgressEvent{Index: through})
				}
				lastSent = time.Now()
			}
		case r.Context().Err() != nil:
			return // the client went away
		case errors.Is(err, context.DeadlineExceeded):
			// Nothing applied for a whole interval: keep the stream alive.
			werr = writeSSE(w, through, "progress", ProgressEvent{Index: through})
			lastSent = time.Now()
		default:
			resp := ErrorResponse{Error: err.Error()}
			var ce *kv.CompactedError
			if errors.As(err, &ce) {
				resp = ErrorResponse{Error: "compacted", CompactedIndex: ce.Compacted}
			}
			_ = writeSSE(w, 0, "error", resp)
			_ = rc.Flush()
			return
		}
		if werr != nil || rc.Flush() != nil {
			return
		}
	}
}

// writeSSE writes one server-sent event; id 0 is omitted.
func writeSSE(w io.Writer, id uint64, event string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if id > 0 {
		if _, err := fmt.Fprintf(w, "id: %d\n", id); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, data)
	return err
}
