package kv

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// EventType says how a watched key changed.
type EventType string

// Event types.
const (
	EventPut    EventType = "put"
	EventDelete EventType = "delete"
)

// Event is one change to a key, as seen by watchers. Index is the Raft log
// index of the command that made the change: every replica applies the same
// log, so an event has the same index on every node, and a watcher can
// resume on any node from the index after the last one it saw.
//
// Value is the key's full value after the change (empty for a delete), not
// a delta, so a client that applies events on top of a list taken at or
// after an earlier index still ends in the right state.
//
// A transaction produces one event per key it changed, all with its index
// and always delivered next to each other.
type Event struct {
	Type  EventType `json:"type"`
	Key   string    `json:"key"`
	Value string    `json:"value,omitempty"`
	Index uint64    `json:"index"`
}

// DefaultWatchHistory is how many recent events each replica keeps for
// watchers to resume from.
const DefaultWatchHistory = 10_000

// DefaultMaxWatchers bounds concurrent watchers per replica.
const DefaultMaxWatchers = 1024

// Watch errors.
var (
	// ErrTooManyWatchers means the replica is at its watcher limit.
	ErrTooManyWatchers = errors.New("kv: too many watchers")
	// ErrWatcherClosed is returned by Next after Close.
	ErrWatcherClosed = errors.New("kv: watcher closed")
)

// CompactedError means the events a watcher needs are no longer in this
// replica's history: they were pushed out of the bounded buffer, or the
// replica installed a snapshot that skipped them. The client must list the
// keys again and watch from the list's index + 1.
type CompactedError struct {
	// Compacted is the highest index whose events may be missing; a watch
	// can resume from Compacted+1 or later.
	Compacted uint64
}

func (e *CompactedError) Error() string {
	return fmt.Sprintf("kv: watch history compacted through index %d", e.Compacted)
}

// history is a ring buffer of the most recent events, in index order.
type history struct {
	buf   []Event
	head  int // position of the oldest event
	n     int
	floor uint64 // events with index <= floor may be missing
}

func newHistory(capacity int) *history {
	if capacity <= 0 {
		capacity = DefaultWatchHistory
	}
	return &history{buf: make([]Event, capacity)}
}

func (h *history) at(i int) *Event { return &h.buf[(h.head+i)%len(h.buf)] }

func (h *history) push(e Event) {
	if h.n == len(h.buf) {
		h.floor = h.at(0).Index
		*h.at(0) = Event{} // release the value for the GC
		h.head = (h.head + 1) % len(h.buf)
		h.n--
	}
	*h.at(h.n) = e
	h.n++
}

// reset drops every event: the state jumped to a snapshot at index, so the
// changes before it are unknown.
func (h *history) reset(index uint64) {
	clear(h.buf)
	h.head, h.n = 0, 0
	h.floor = max(h.floor, index)
}

// collect returns about limit events with from <= index <= through whose
// key starts with prefix, and the index up to which the scan is complete
// (through, or the last event returned when the limit cut it short). It
// never splits the events of one index: a transaction can have several, and
// the caller resumes from the next index. So it may exceed limit by up to
// one transaction's events.
func (h *history) collect(from, through uint64, prefix string, limit int) ([]Event, uint64) {
	i := sort.Search(h.n, func(i int) bool { return h.at(i).Index >= from })
	var out []Event
	for ; i < h.n; i++ {
		e := h.at(i)
		if e.Index > through {
			break
		}
		if !strings.HasPrefix(e.Key, prefix) {
			continue
		}
		if limit > 0 && len(out) >= limit && e.Index != out[len(out)-1].Index {
			return out, out[len(out)-1].Index
		}
		out = append(out, *e)
	}
	return out, through
}

// WatchRequest describes a watch.
type WatchRequest struct {
	// Prefix selects the keys to watch ("" watches every key).
	Prefix string
	// From is the first log index to report. To mirror keys without a gap,
	// list them with Range and watch from the list's Index+1. 0 starts
	// after the current state, read with Mode: the watch then sees every
	// change that commits after the call, but may miss changes that
	// committed between an earlier Range and this call.
	From uint64
	// Mode is the read path for From == 0; ReadLog is treated as ReadIndex.
	Mode ReadMode
}

// Watcher streams changes to the keys under a prefix. It does not buffer:
// Next reads straight from the replica's event history, so a slow consumer
// costs nothing until it falls more than the history size behind, when
// Next returns a *CompactedError. A Watcher is not safe for concurrent use.
type Watcher struct {
	s      *Server
	prefix string
	next   uint64 // first index not yet reported
	closed bool
}

// Watch starts a watch. Close it when done.
func (s *Server) Watch(ctx context.Context, req WatchRequest) (*Watcher, error) {
	from := req.From
	if from == 0 {
		index, err := s.readBarrier(ctx, req.Mode)
		if err != nil {
			return nil, err
		}
		from = index + 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if from <= s.hist.floor {
		return nil, &CompactedError{Compacted: s.hist.floor}
	}
	if s.watchers >= s.maxWatchers {
		return nil, ErrTooManyWatchers
	}
	s.watchers++
	return &Watcher{s: s, prefix: req.Prefix, next: from}, nil
}

// Start is the first index the watcher reports: the index after the last
// change it will not report.
func (w *Watcher) Start() uint64 { return w.next }

// Next blocks until the replica has applied an entry at or after the
// watcher's position, then returns up to limit matching events (limit <= 0
// means no limit; a transaction's events are never split, so a batch may
// run over by one transaction) and the index through which the watcher is now complete:
// a client that has seen this batch resumes from through+1. The batch is
// empty when the new entries touched no watched key; through still moves,
// which lets a caller report progress so that a resumed watch does not fall
// behind the history for keys it does not care about.
func (w *Watcher) Next(ctx context.Context, limit int) (events []Event, through uint64, err error) {
	if w.closed {
		return nil, 0, ErrWatcherClosed
	}
	if err := w.s.waitApplied(ctx, w.next); err != nil {
		return nil, 0, err
	}
	s := w.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if w.next <= s.hist.floor {
		return nil, 0, &CompactedError{Compacted: s.hist.floor}
	}
	events, through = s.hist.collect(w.next, s.applied, w.prefix, limit)
	s.watchEvents += uint64(len(events))
	w.next = through + 1
	return events, through, nil
}

// Close releases the watcher's slot. It is safe to call more than once.
func (w *Watcher) Close() {
	if w.closed {
		return
	}
	w.closed = true
	w.s.mu.Lock()
	w.s.watchers--
	w.s.mu.Unlock()
}

// RangeRequest describes a range scan.
type RangeRequest struct {
	Prefix string
	// After is exclusive: pass the last key of the previous page.
	After string
	// Limit caps the number of entries (<= 0: DefaultRangeLimit).
	Limit int
	// MaxBytes caps the total size of keys and values (<= 0:
	// DefaultRangeBytes); at least one entry is returned regardless.
	MaxBytes int
	// Mode is the read path; ReadLog is treated as ReadIndex.
	Mode ReadMode
}

// RangeResult is one page of a range scan.
type RangeResult struct {
	Items []KeyValue
	// More reports whether keys under the prefix remain after the last item.
	More bool
	// Index is the applied index the page was read at.
	Index uint64
}

// Range scan defaults.
const (
	DefaultRangeLimit = 1000
	DefaultRangeBytes = 2 << 20
)

// Range lists keys under a prefix in key order, with the same consistency
// as Get in the given mode. Each page is a consistent view at its Index;
// pages of one listing may come from different indexes.
func (s *Server) Range(ctx context.Context, req RangeRequest) (RangeResult, error) {
	if req.Limit <= 0 {
		req.Limit = DefaultRangeLimit
	}
	if req.MaxBytes <= 0 {
		req.MaxBytes = DefaultRangeBytes
	}
	if _, err := s.readBarrier(ctx, req.Mode); err != nil {
		return RangeResult{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	items, more := s.sm.Range(req.Prefix, req.After, req.Limit, req.MaxBytes)
	return RangeResult{Items: items, More: more, Index: s.applied}, nil
}
