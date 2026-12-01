// Package kv is the replicated key-value state machine and the server that
// drives it through Raft.
package kv

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"fmt"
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
	data        map[string]string
	sessions    map[string]session
	maxSessions int
}

// NewStateMachine returns an empty state machine that remembers the last
// result of up to maxSessions clients (DefaultMaxSessions if <= 0).
func NewStateMachine(maxSessions int) *StateMachine {
	if maxSessions <= 0 {
		maxSessions = DefaultMaxSessions
	}
	return &StateMachine{
		data:        make(map[string]string),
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
	res := s.execute(cmd)
	res.Index = index
	if cmd.ClientID != "" && cmd.Kind != OpGet {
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
		s.data[cmd.Key] = cmd.Value
		return Result{Value: cmd.Value, Found: true}
	case OpAppend:
		v := cur + cmd.Value
		s.data[cmd.Key] = v
		return Result{Value: v, Found: true}
	case OpDelete:
		delete(s.data, cmd.Key)
		return Result{Value: cur, Found: exists}
	case OpCAS:
		match := (cmd.ExpectAbsent && !exists) || (!cmd.ExpectAbsent && exists && cur == cmd.Expected)
		if !match {
			return Result{Value: cur, Found: exists}
		}
		s.data[cmd.Key] = cmd.Value
		return Result{Value: cmd.Value, Found: exists, Swapped: true}
	default:
		// Unknown commands are no-ops so that every replica stays in step.
		return Result{}
	}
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
	s.data, s.sessions = sd.Data, sd.Sessions
	return nil
}
