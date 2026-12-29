// Package kv is the replicated key-value state machine and the server that
// drives it through Raft.
package kv

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/google/btree"
)

// OpKind is the type of a KV command.
type OpKind uint8

// Supported operations. Get only goes through the log in ReadLog mode;
// normally reads use ReadIndex and never touch the log.
const (
	OpGet OpKind = iota + 1
	OpPut
	OpAppend
	OpDelete
	OpCAS
	OpTxn
)

func (k OpKind) String() string {
	switch k {
	case OpGet:
		return "get"
	case OpPut:
		return "put"
	case OpAppend:
		return "append"
	case OpDelete:
		return "delete"
	case OpCAS:
		return "cas"
	case OpTxn:
		return "txn"
	default:
		return fmt.Sprintf("op(%d)", k)
	}
}

// Command is a client request replicated through the Raft log.
//
// ClientID and Seq make writes idempotent: a client numbers its requests
// 1, 2, 3, ... and retries a request with the same Seq until it gets an
// answer, so a retry after a timeout or leader change is applied at most
// once and returns the original result.
type Command struct {
	Kind     OpKind `json:"k"`
	Key      string `json:"key"`
	Value    string `json:"v,omitempty"`
	Expected string `json:"e,omitempty"`
	// ExpectAbsent makes CAS succeed only if the key does not exist.
	ExpectAbsent bool   `json:"ea,omitempty"`
	ClientID     string `json:"c,omitempty"`
	Seq          uint64 `json:"s,omitempty"`
	// Txn is the transaction of an OpTxn; the key and value fields are
	// unused then.
	Txn *Txn `json:"t,omitempty"`
}

// Result is the outcome of applying a Command.
type Result struct {
	// Value is the value after the operation (for get, put, append, and a
	// successful CAS) or the current value (for a failed CAS).
	Value string `json:"value"`
	// Found reports whether the key existed before the operation (get,
	// delete, CAS) or exists after it (put, append).
	Found bool `json:"found"`
	// Swapped reports whether a CAS took effect.
	Swapped bool `json:"swapped,omitempty"`
	// Index is the log index at which the command was applied.
	Index uint64 `json:"index"`
	// Txn is the outcome of an OpTxn. It is shared with the session table:
	// do not modify it.
	Txn *TxnResult `json:"txn,omitempty"`
}

// EncodeCommand serialises a command for the Raft log.
func EncodeCommand(c Command) ([]byte, error) { return json.Marshal(c) }

// DecodeCommand parses a command from the Raft log.
func DecodeCommand(b []byte) (Command, error) {
	var c Command
	err := json.Unmarshal(b, &c)
	return c, err
}

type session struct {
	Seq       uint64
	Result    Result
	LastIndex uint64
}

// DefaultMaxSessions bounds the client-session table.
const DefaultMaxSessions = 10_000

// StateMachine is the deterministic KV state. It is not safe for concurrent
// use; Server serialises access.
type StateMachine struct {
	data map[string]string
	// keys orders the keys of data for range scans. Point reads stay on the
	// map (O(1)); only inserts and deletes of keys touch the tree.
	keys        *btree.BTreeG[string]
	sessions    map[string]session
	maxSessions int
	// onChange, when set, is called for every applied command that changed
	// a key, in log order. Server uses it to feed the watch history.
	onChange func(Event)
}

// keyTreeDegree is the B-tree fan-out (32 keeps nodes around a cache line
// of string headers per level and the tree shallow).
const keyTreeDegree = 32

func newKeyTree() *btree.BTreeG[string] {
	return btree.NewG(keyTreeDegree, func(a, b string) bool { return a < b })
}

// NewStateMachine returns an empty state machine that remembers the last
// result of up to maxSessions clients (DefaultMaxSessions if <= 0).
func NewStateMachine(maxSessions int) *StateMachine {
	if maxSessions <= 0 {
		maxSessions = DefaultMaxSessions
	}
	return &StateMachine{
		data:        make(map[string]string),
		keys:        newKeyTree(),
		sessions:    make(map[string]session),
		maxSessions: maxSessions,
	}
}

// Apply executes cmd at log index and returns its result. A duplicate of a
// client's latest request returns the cached result without re-executing.
func (s *StateMachine) Apply(index uint64, cmd Command) Result {
	if cmd.ClientID != "" {
		if sess, ok := s.sessions[cmd.ClientID]; ok && cmd.Seq <= sess.Seq {
			return sess.Result
		}
	}
	var res Result
	var events []Event
	if cmd.Kind == OpTxn && cmd.Txn != nil {
		var tr TxnResult
		tr, events = s.executeTxn(cmd.Txn)
		res.Txn = &tr
	} else {
		res = s.execute(cmd)
		if ev, ok := changeOf(cmd, res); ok {
			events = []Event{ev}
		}
	}
	res.Index = index
	if s.onChange != nil {
		for _, ev := range events {
			ev.Index = index
			s.onChange(ev)
		}
	}
	readOnly := cmd.Kind == OpGet || (cmd.Kind == OpTxn && cmd.Txn != nil && cmd.Txn.ReadOnly())
	if cmd.ClientID != "" && !readOnly {
		s.sessions[cmd.ClientID] = session{Seq: cmd.Seq, Result: res, LastIndex: index}
		s.evictSessions()
	}
	return res
}

func (s *StateMachine) execute(cmd Command) Result {
	cur, exists := s.data[cmd.Key]
	switch cmd.Kind {
	case OpGet:
		return Result{Value: cur, Found: exists}
	case OpPut:
		s.set(cmd.Key, cmd.Value, exists)
		return Result{Value: cmd.Value, Found: true}
	case OpAppend:
		v := cur + cmd.Value
		s.set(cmd.Key, v, exists)
		return Result{Value: v, Found: true}
	case OpDelete:
		s.remove(cmd.Key)
		return Result{Value: cur, Found: exists}
	case OpCAS:
		match := (cmd.ExpectAbsent && !exists) || (!cmd.ExpectAbsent && exists && cur == cmd.Expected)
		if !match {
			return Result{Value: cur, Found: exists}
		}
		s.set(cmd.Key, cmd.Value, exists)
		return Result{Value: cmd.Value, Found: exists, Swapped: true}
	default:
		// Unknown commands are no-ops so that every replica stays in step.
		return Result{}
	}
}

// set stores key = value; existed says whether key was already present.
func (s *StateMachine) set(key, value string, existed bool) {
	s.data[key] = value
	if !existed {
		s.keys.ReplaceOrInsert(key)
	}
}

// remove deletes key if it is present.
func (s *StateMachine) remove(key string) {
	if _, ok := s.data[key]; ok {
		delete(s.data, key)
		s.keys.Delete(key)
	}
}

// changeOf returns the watch event for a single-key command that changed state: puts,
// appends and successful CAS report the key's new value, deletes of an
// existing key report its removal. Reads, failed CAS and deletes of a
// missing key change nothing and produce no event.
func changeOf(cmd Command, res Result) (Event, bool) {
	switch cmd.Kind {
	case OpPut, OpAppend:
		return Event{Type: EventPut, Key: cmd.Key, Value: res.Value}, true
	case OpCAS:
		if res.Swapped {
			return Event{Type: EventPut, Key: cmd.Key, Value: res.Value}, true
		}
	case OpDelete:
		if res.Found {
			return Event{Type: EventDelete, Key: cmd.Key}, true
		}
	}
	return Event{}, false
}

// KeyValue is one entry of a range scan.
type KeyValue struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Range returns, in key order, up to limit keys that start with prefix and
// sort after the key after (exclusive; "" starts at the first key of the
// prefix). It stops early once the returned keys and values add up to
// maxBytes, but always returns at least one entry when one exists, so a
// caller paging with after = last key always makes progress. more reports
// whether matching keys remain. limit and maxBytes <= 0 mean no limit.
func (s *StateMachine) Range(prefix, after string, limit, maxBytes int) (items []KeyValue, more bool) {
	start := prefix
	if after >= prefix {
		start = after + "\x00" // the smallest key greater than after
	}
	size := 0
	s.keys.AscendGreaterOrEqual(start, func(k string) bool {
		if !strings.HasPrefix(k, prefix) {
			return false
		}
		v := s.data[k]
		if len(items) > 0 && ((limit > 0 && len(items) >= limit) || (maxBytes > 0 && size+len(k)+len(v) > maxBytes)) {
			more = true
			return false
		}
		items = append(items, KeyValue{Key: k, Value: v})
		size += len(k) + len(v)
		return true
	})
	return items, more
}

// evictSessions drops the least recently active session when over the limit.
// Eviction depends only on applied state, so all replicas evict the same one.
func (s *StateMachine) evictSessions() {
	for len(s.sessions) > s.maxSessions {
		var oldest string
		var oldestIndex uint64
		for id, sess := range s.sessions {
			if oldest == "" || sess.LastIndex < oldestIndex || (sess.LastIndex == oldestIndex && id < oldest) {
				oldest, oldestIndex = id, sess.LastIndex
			}
		}
		delete(s.sessions, oldest)
	}
}

// Get reads a key from local state.
func (s *StateMachine) Get(key string) (string, bool) {
	v, ok := s.data[key]
	return v, ok
}

// Len is the number of keys.
func (s *StateMachine) Len() int { return len(s.data) }

type snapshotData struct {
	Data     map[string]string
	Sessions map[string]session
}

// Snapshot serialises the full state, including client sessions (needed so
// that duplicate detection survives log compaction).
func (s *StateMachine) Snapshot() ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(snapshotData{Data: s.data, Sessions: s.sessions}); err != nil {
		return nil, fmt.Errorf("kv: encode snapshot: %w", err)
	}
	return buf.Bytes(), nil
}

// Restore replaces the state with a snapshot.
func (s *StateMachine) Restore(b []byte) error {
	var sd snapshotData
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&sd); err != nil {
		return fmt.Errorf("kv: decode snapshot: %w", err)
	}
	if sd.Data == nil {
		sd.Data = make(map[string]string)
	}
	if sd.Sessions == nil {
		sd.Sessions = make(map[string]session)
	}
	keys := newKeyTree()
	for k := range sd.Data {
		keys.ReplaceOrInsert(k)
	}
	s.data, s.keys, s.sessions = sd.Data, keys, sd.Sessions
	return nil
}
