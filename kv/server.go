package kv

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"

	"github.com/mananbatraa/raft-kv-store/raft"
)

// ReadMode selects how Get is served.
type ReadMode int

const (
	// ReadIndex (default) is linearizable: the leader confirms leadership
	// with a quorum and waits until it has applied its commit index.
	ReadIndex ReadMode = iota
	// ReadLog is linearizable: the read goes through the Raft log like a
	// write. Slower; kept for comparison in benchmarks.
	ReadLog
	// ReadStale serves from local state on any node. Fast but may return
	// stale data; it never returns uncommitted data.
	ReadStale
	// ReadLease is linearizable under a clock assumption: while the leader
	// holds a lease it serves reads with no quorum round trip, otherwise it
	// falls back to ReadIndex. See raft.Node.LeaseRead.
	ReadLease
	// ReadFollower is linearizable with no timing assumption and can be
	// served by any node: a non-leader gets a read index from the leader
	// (one RPC shared by concurrent reads), waits until it has applied it
	// and answers from its own state. Spreads read load across the
	// cluster. See raft.Node.FollowerReadIndex.
	ReadFollower
	// ReadFollowerLease is ReadFollower with the leader answering from its
	// lease, so a forwarded read costs it no quorum round; it carries
	// ReadLease's clock assumption. See raft.Node.FollowerLeaseRead.
	ReadFollowerLease
)

// ParseReadMode converts "index", "lease", "follower", "follower-lease",
// "log" or "stale" to a ReadMode.
func ParseReadMode(s string) (ReadMode, error) {
	switch s {
	case "", "index", "linearizable":
		return ReadIndex, nil
	case "lease":
		return ReadLease, nil
	case "follower":
		return ReadFollower, nil
	case "follower-lease":
		return ReadFollowerLease, nil
	case "log":
		return ReadLog, nil
	case "stale", "local":
		return ReadStale, nil
	}
	return 0, fmt.Errorf("unknown read mode %q (want index, lease, follower, follower-lease, log or stale)", s)
}

// Errors returned by Server.
var (
	// ErrLeadershipLost means the command was proposed but leadership changed
	// before it committed; it may or may not have been applied. Retrying with
	// the same ClientID/Seq is safe.
	ErrLeadershipLost = errors.New("kv: leadership lost before commit; outcome unknown, retry")
	// ErrStopped means the server is shutting down.
	ErrStopped = errors.New("kv: server stopped")
)

// Config configures a Server.
type Config struct {
	Raft raft.Config // ApplyCh is set by NewServer
	// MaxRaftState triggers a snapshot when the persisted Raft state grows
	// beyond this many bytes; 0 disables snapshots.
	MaxRaftState int
	// MaxSessions bounds the duplicate-detection table.
	MaxSessions int
	// WatchHistory is how many recent change events the replica keeps for
	// watchers (default DefaultWatchHistory). A watcher that falls further
	// behind gets a *CompactedError.
	WatchHistory int
	// MaxWatchers bounds concurrent watchers (default DefaultMaxWatchers).
	MaxWatchers int
	Logger      *slog.Logger
}

type applyResult struct {
	res Result
	err error
}

type waiter struct {
	term uint64
	ch   chan applyResult
}

// Server is one replica of the KV store.
type Server struct {
	node    *raft.Node
	storage raft.Storage
	log     *slog.Logger
	maxRaft int

	applyCh chan raft.ApplyMsg
	done    chan struct{}
	stopped chan struct{}
	once    sync.Once

	mu        sync.Mutex
	sm        *StateMachine
	applied   uint64
	appliedCh chan struct{} // closed and replaced whenever applied advances
	waiters   map[uint64]*waiter
	snapshots int

	hist        *history
	watchers    int
	maxWatchers int
	watchEvents uint64 // events delivered to watchers
}

// NewServer starts a replica.
func NewServer(cfg Config) (*Server, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	applyCh := make(chan raft.ApplyMsg, 256)
	cfg.Raft.ApplyCh = applyCh
	if cfg.Raft.Logger == nil {
		cfg.Raft.Logger = logger
	}
	s := &Server{
		storage:   cfg.Raft.Storage,
		log:       logger.With("node", cfg.Raft.ID),
		maxRaft:   cfg.MaxRaftState,
		applyCh:   applyCh,
		done:      make(chan struct{}),
		stopped:   make(chan struct{}),
		sm:        NewStateMachine(cfg.MaxSessions),
		appliedCh: make(chan struct{}),
		waiters:   make(map[uint64]*waiter),
		hist:      newHistory(cfg.WatchHistory),
	}
	s.maxWatchers = cfg.MaxWatchers
	if s.maxWatchers <= 0 {
		s.maxWatchers = DefaultMaxWatchers
	}
	s.sm.onChange = s.hist.push
	node, err := raft.NewNode(cfg.Raft)
	if err != nil {
		return nil, err
	}
	s.node = node
	go s.applyLoop()
	return s, nil
}

// Node exposes the underlying Raft node (to register it with a transport).
func (s *Server) Node() *raft.Node { return s.node }

// Stop shuts the replica down.
func (s *Server) Stop() {
	s.once.Do(func() {
		close(s.done)
		s.node.Stop()
		<-s.stopped
		s.mu.Lock()
		for idx, w := range s.waiters {
			w.ch <- applyResult{err: ErrStopped}
			delete(s.waiters, idx)
		}
		s.mu.Unlock()
	})
}

// Propose replicates a write (or a ReadLog get) and waits for its result.
func (s *Server) Propose(ctx context.Context, cmd Command) (Result, error) {
	data, err := EncodeCommand(cmd)
	if err != nil {
		return Result{}, fmt.Errorf("kv: encode: %w", err)
	}
	s.mu.Lock() // held across Propose so the waiter exists before apply
	index, term, err := s.node.Propose(data)
	if err != nil {
		s.mu.Unlock()
		return Result{}, err
	}
	w := &waiter{term: term, ch: make(chan applyResult, 1)}
	s.waiters[index] = w
	s.mu.Unlock()

	select {
	case r := <-w.ch:
		return r.res, r.err
	case <-ctx.Done():
		s.mu.Lock()
		if s.waiters[index] == w {
			delete(s.waiters, index)
		}
		s.mu.Unlock()
		return Result{}, ctx.Err()
	case <-s.done:
		return Result{}, ErrStopped
	}
}

// Get reads key using the given read mode.
func (s *Server) Get(ctx context.Context, key string, mode ReadMode) (Result, error) {
	switch mode {
	case ReadLog:
		return s.Propose(ctx, Command{Kind: OpGet, Key: key})
	case ReadStale:
		s.mu.Lock()
		defer s.mu.Unlock()
		v, ok := s.sm.Get(key)
		return Result{Value: v, Found: ok, Index: s.applied}, nil
	}
	if _, err := s.readBarrier(ctx, mode); err != nil {
		return Result{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.sm.Get(key)
	return Result{Value: v, Found: ok, Index: s.applied}, nil
}

// readBarrier waits until local state is fresh enough for a read in mode
// and returns the index it waited for. ReadStale returns the current
// applied index without waiting; ReadLog, which only Get can route through
// the log, is served as ReadIndex (equally linearizable).
func (s *Server) readBarrier(ctx context.Context, mode ReadMode) (uint64, error) {
	readIndex := s.node.ReadIndex
	switch mode {
	case ReadStale:
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.applied, nil
	case ReadLease:
		readIndex = s.node.LeaseRead
	case ReadFollower:
		readIndex = s.node.FollowerReadIndex
	case ReadFollowerLease:
		readIndex = s.node.FollowerLeaseRead
	}
	index, err := readIndex(ctx)
	if err != nil {
		return 0, err
	}
	if err := s.waitApplied(ctx, index); err != nil {
		return 0, err
	}
	return index, nil
}

func (s *Server) waitApplied(ctx context.Context, index uint64) error {
	for {
		s.mu.Lock()
		if s.applied >= index {
			s.mu.Unlock()
			return nil
		}
		ch := s.appliedCh
		s.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return ErrStopped
		}
	}
}

// Stats describes the replica for /status.
type Stats struct {
	Raft      raft.Status `json:"raft"`
	Applied   uint64      `json:"applied"`
	Keys      int         `json:"keys"`
	StateSize int         `json:"raft_state_bytes"`
	Snapshots int         `json:"snapshots_taken"`
	// Watchers is the number of open watches on this replica.
	Watchers int `json:"watchers"`
	// WatchEvents counts events delivered to watchers since boot.
	WatchEvents uint64 `json:"watch_events"`
	// WatchFloor is the highest index whose events may be missing from the
	// watch history: watches can resume from WatchFloor+1.
	WatchFloor uint64 `json:"watch_floor"`
}

// Stats returns a point-in-time view of the replica.
func (s *Server) Stats() Stats {
	st := s.node.Status()
	s.mu.Lock()
	defer s.mu.Unlock()
	return Stats{Raft: st, Applied: s.applied, Keys: s.sm.Len(), StateSize: s.storage.StateSize(), Snapshots: s.snapshots,
		Watchers: s.watchers, WatchEvents: s.watchEvents, WatchFloor: s.hist.floor}
}

func (s *Server) applyLoop() {
	defer close(s.stopped)
	for {
		select {
		case <-s.done:
			return
		case msg := <-s.applyCh:
			s.apply(msg)
		}
	}
}

func (s *Server) apply(msg raft.ApplyMsg) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if msg.IsSnapshot {
		if msg.SnapshotIndex <= s.applied {
			return
		}
		if err := s.sm.Restore(msg.Snapshot); err != nil {
			// A corrupt snapshot from our own Raft layer is unrecoverable.
			panic(fmt.Sprintf("kv: restore snapshot at %d: %v", msg.SnapshotIndex, err))
		}
		s.hist.reset(msg.SnapshotIndex)
		s.advance(msg.SnapshotIndex)
		// Writes waiting on indexes the snapshot covers lost their result;
		// the client retries and duplicate detection answers it.
		for idx, w := range s.waiters {
			if idx <= msg.SnapshotIndex {
				w.ch <- applyResult{err: ErrLeadershipLost}
				delete(s.waiters, idx)
			}
		}
		return
	}
	if msg.Index <= s.applied {
		return
	}
	var res Result
	var cmdErr error
	if msg.Type == raft.EntryCommand {
		cmd, err := DecodeCommand(msg.Data)
		if err != nil {
			s.log.Error("undecodable command; skipping", "index", msg.Index, "err", err)
			cmdErr = fmt.Errorf("kv: decode command: %w", err)
		} else {
			res = s.sm.Apply(msg.Index, cmd)
		}
	}
	if w, ok := s.waiters[msg.Index]; ok {
		if w.term == msg.Term {
			w.ch <- applyResult{res: res, err: cmdErr}
		} else {
			w.ch <- applyResult{err: ErrLeadershipLost}
		}
		delete(s.waiters, msg.Index)
	}
	s.advance(msg.Index)
	s.maybeSnapshot()
}

// advance records a new applied index and wakes readers. Caller holds mu.
func (s *Server) advance(index uint64) {
	s.applied = index
	close(s.appliedCh)
	s.appliedCh = make(chan struct{})
}

// maybeSnapshot compacts the log once the Raft state is large. Caller holds mu.
func (s *Server) maybeSnapshot() {
	if s.maxRaft <= 0 || s.storage.StateSize() < s.maxRaft {
		return
	}
	data, err := s.sm.Snapshot()
	if err != nil {
		s.log.Error("snapshot failed", "err", err)
		return
	}
	if err := s.node.Snapshot(s.applied, data); err != nil && !errors.Is(err, raft.ErrStopped) {
		s.log.Error("raft snapshot failed", "index", s.applied, "err", err)
		return
	}
	s.snapshots++
}
