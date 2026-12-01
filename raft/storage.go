package raft

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// Storage persists a node's durable state. The node encodes both blobs
// itself; Storage only has to make writes durable and atomic.
//
// SaveStateAndSnapshot must be crash-safe in the sense that after a crash the
// node reads back either the old or the new value of each blob. The node
// tolerates a snapshot that is newer than the state (it was written first)
// and reconciles the two on startup.
type Storage interface {
	SaveState(state []byte) error
	SaveStateAndSnapshot(state, snapshot []byte) error
	ReadState() ([]byte, error)
	ReadSnapshot() ([]byte, error)
	// StateSize is the size in bytes of the last saved state, used by
	// services to decide when to snapshot.
	StateSize() int
}

// MemoryStorage keeps state in memory. It is used by tests, which "crash" a
// node by cloning its storage and starting a fresh node on the clone.
type MemoryStorage struct {
	mu       sync.Mutex
	state    []byte
	snapshot []byte
}

// NewMemoryStorage returns an empty in-memory storage.
func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

// Clone returns an independent copy, modelling the disk contents at the
// moment of a crash.
func (m *MemoryStorage) Clone() *MemoryStorage {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &MemoryStorage{state: clone(m.state), snapshot: clone(m.snapshot)}
}

// SaveState implements Storage.
func (m *MemoryStorage) SaveState(state []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = clone(state)
	return nil
}

// SaveStateAndSnapshot implements Storage.
func (m *MemoryStorage) SaveStateAndSnapshot(state, snapshot []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = clone(state)
	m.snapshot = clone(snapshot)
	return nil
}

// ReadState implements Storage.
func (m *MemoryStorage) ReadState() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return clone(m.state), nil
}

// ReadSnapshot implements Storage.
func (m *MemoryStorage) ReadSnapshot() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return clone(m.snapshot), nil
}

// StateSize implements Storage.
func (m *MemoryStorage) StateSize() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.state)
}

// SnapshotSize returns the size of the stored snapshot in bytes.
func (m *MemoryStorage) SnapshotSize() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.snapshot)
}

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte(nil), b...)
}

const (
	stateFile    = "raft-state"
	snapshotFile = "snapshot"
)

// FileStorage persists state and snapshot as two files in a directory. Each
// write goes to a temporary file which is fsynced and atomically renamed over
// the old one, followed by an fsync of the directory.
type FileStorage struct {
	dir string

	mu        sync.Mutex
	stateSize int
}

// NewFileStorage opens (creating if needed) a storage directory.
func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	fs := &FileStorage{dir: dir}
	st, err := os.Stat(filepath.Join(dir, stateFile))
	switch {
	case err == nil:
		fs.stateSize = int(st.Size())
	case !errors.Is(err, os.ErrNotExist):
		return nil, fmt.Errorf("stat state: %w", err)
	}
	return fs, nil
}

// SaveState implements Storage.
func (f *FileStorage) SaveState(state []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.writeAtomic(stateFile, state); err != nil {
		return err
	}
	f.stateSize = len(state)
	return nil
}

// SaveStateAndSnapshot implements Storage. The snapshot is written first so a
// crash in between leaves a newer snapshot with an older state, which the
// node reconciles on startup.
func (f *FileStorage) SaveStateAndSnapshot(state, snapshot []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.writeAtomic(snapshotFile, snapshot); err != nil {
		return err
	}
	if err := f.writeAtomic(stateFile, state); err != nil {
		return err
	}
	f.stateSize = len(state)
	return nil
}

// ReadState implements Storage. A missing file reads as empty.
func (f *FileStorage) ReadState() ([]byte, error) { return f.read(stateFile) }

// ReadSnapshot implements Storage. A missing file reads as empty.
func (f *FileStorage) ReadSnapshot() ([]byte, error) { return f.read(snapshotFile) }

// StateSize implements Storage.
func (f *FileStorage) StateSize() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stateSize
}

func (f *FileStorage) read(name string) ([]byte, error) {
	b, err := os.ReadFile(filepath.Join(f.dir, name)) // #nosec G304 -- name is one of two constants
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", name, err)
	}
	return b, nil
}

func (f *FileStorage) writeAtomic(name string, data []byte) error {
	tmp, err := os.CreateTemp(f.dir, name+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp %s: %w", name, err)
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("write %s: %w", name, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("fsync %s: %w", name, err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("close %s: %w", name, err)
	}
	if err := os.Rename(tmpName, filepath.Join(f.dir, name)); err != nil {
		cleanup()
		return fmt.Errorf("rename %s: %w", name, err)
	}
	dir, err := os.Open(f.dir)
	if err != nil {
		return fmt.Errorf("open dir: %w", err)
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return fmt.Errorf("fsync dir: %w", err)
	}
	return nil
}
