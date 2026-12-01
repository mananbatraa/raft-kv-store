package raft

import (
	"errors"
	"fmt"
	"sync"
)

// HardState is the part of a node's state that must be durable before it
// answers an RPC: its current term and the candidate it voted for in it.
type HardState struct {
	Term     uint64
	VotedFor string
}

// Storage persists a node's durable state: the hard state, the log and the
// latest snapshot. Every method that writes must make the write durable
// before returning.
//
// The log is passed in the node's own layout: entries[0] is a sentinel whose
// Index and Term describe the last entry covered by the snapshot (zero
// without one), followed by the entries after it.
type Storage interface {
	// Load returns everything persisted. An empty storage returns a zero
	// HardState and nil entries and snapshot.
	Load() (hs HardState, entries []Entry, snapshot []byte, err error)
	// SetHardState durably records term and vote.
	SetHardState(hs HardState) error
	// Append durably writes contiguous entries. If entries[0].Index is not
	// past the last stored entry, the stored log is first truncated so that
	// it ends just before entries[0] (a conflicting suffix is replaced).
	Append(entries []Entry) error
	// SaveSnapshot durably stores the snapshot and replaces the stored hard
	// state and log with hs and entries (sentinel first). It must be
	// crash-safe in the sense that, after a crash, the node reads back either
	// the old or the new snapshot, and a log that is either the old or the
	// new one. The node tolerates a snapshot newer than the log's sentinel.
	SaveSnapshot(snapshot []byte, hs HardState, entries []Entry) error
	// StateSize is the size in bytes of the persisted hard state and log,
	// used by services to decide when to snapshot.
	StateSize() int
}

// ErrCorrupt is returned when persisted state cannot be decoded.
var ErrCorrupt = errors.New("raft: corrupt storage")

// MemoryStorage keeps state in memory. It is used by tests, which "crash" a
// node by cloning its storage and starting a fresh node on the clone.
type MemoryStorage struct {
	mu       sync.Mutex
	hs       HardState
	entries  []Entry
	snapshot []byte
	appends  int
}

// NewMemoryStorage returns an empty in-memory storage.
func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

// Clone returns an independent copy, modelling the disk contents at the
// moment of a crash.
func (m *MemoryStorage) Clone() *MemoryStorage {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &MemoryStorage{hs: m.hs, entries: cloneEntries(m.entries), snapshot: clone(m.snapshot)}
}

// Load implements Storage.
func (m *MemoryStorage) Load() (HardState, []Entry, []byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hs, cloneEntries(m.entries), clone(m.snapshot), nil
}

// SetHardState implements Storage.
func (m *MemoryStorage) SetHardState(hs HardState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hs = hs
	return nil
}

// Append implements Storage.
func (m *MemoryStorage) Append(entries []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.entries) == 0 {
		m.entries = []Entry{{}}
	}
	log, err := appendToLog(m.entries, entries)
	if err != nil {
		return err
	}
	m.entries = log
	m.appends++
	return nil
}

// SaveSnapshot implements Storage.
func (m *MemoryStorage) SaveSnapshot(snapshot []byte, hs HardState, entries []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snapshot = clone(snapshot)
	m.hs = hs
	m.entries = cloneEntries(entries)
	return nil
}

// StateSize implements Storage. It reports the size the state would have in
// the write-ahead log format, so services see the same numbers in tests.
func (m *MemoryStorage) StateSize() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	size := recordHeaderSize + hardStateSize(m.hs)
	for _, e := range m.entries {
		size += entrySize(e)
	}
	return size
}

// SnapshotSize returns the size of the stored snapshot in bytes.
func (m *MemoryStorage) SnapshotSize() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.snapshot)
}

// Appends returns how many Append calls the storage has served, which tests
// use to observe group commit.
func (m *MemoryStorage) Appends() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.appends
}

// appendToLog applies the Storage.Append contract to log (sentinel first)
// and returns the new log.
func appendToLog(log, entries []Entry) ([]Entry, error) {
	if len(entries) == 0 {
		return log, nil
	}
	first, last := log[0].Index, log[len(log)-1].Index
	for i, e := range entries {
		if i > 0 && e.Index != entries[i-1].Index+1 {
			return nil, fmt.Errorf("raft: append: non-contiguous entries %d, %d", entries[i-1].Index, e.Index)
		}
	}
	start := entries[0].Index
	switch {
	case start > last+1:
		return nil, fmt.Errorf("raft: append: gap between stored index %d and %d", last, start)
	case start <= first:
		// Entries the snapshot already covers are committed and identical;
		// skip them.
		skip := first + 1 - start
		if skip >= uint64(len(entries)) {
			return log, nil
		}
		entries, start = entries[skip:], first+1
	}
	log = log[:start-first]
	return append(log, cloneEntries(entries)...), nil
}

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte(nil), b...)
}

func cloneEntries(es []Entry) []Entry {
	if es == nil {
		return nil
	}
	out := make([]Entry, len(es))
	for i, e := range es {
		out[i] = Entry{Index: e.Index, Term: e.Term, Type: e.Type, Data: clone(e.Data)}
	}
	return out
}
