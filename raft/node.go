package raft

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/rand"
	"slices"
	"sync"
	"time"
)

// Config configures a Node. Zero durations take the defaults below.
type Config struct {
	// ID is this node's unique ID; it must appear in Peers unless Join is set.
	ID string
	// Peers lists every voting member of the initial cluster, including ID.
	// It is only used when Storage holds no configuration yet; afterwards the
	// configuration comes from the log (see AddMember and RemoveMember).
	Peers []string
	// Join starts a node with no configuration: it never campaigns and waits
	// for a leader to add it with AddMember. Peers is ignored.
	Join bool

	Transport Transport
	Storage   Storage
	// ApplyCh receives committed entries and snapshots in order. The node
	// blocks when the channel is full, so the consumer must keep up.
	ApplyCh chan<- ApplyMsg

	// ElectionTimeout is the minimum election timeout; each timeout is drawn
	// uniformly from [ElectionTimeout, 2*ElectionTimeout).
	ElectionTimeout time.Duration
	// HeartbeatInterval is how often an idle leader sends AppendEntries.
	HeartbeatInterval time.Duration
	// RPCTimeout bounds a single RPC.
	RPCTimeout time.Duration
	// MaxEntriesPerAppend caps the entries in one AppendEntries RPC.
	MaxEntriesPerAppend int
	// SnapshotChunkSize caps the snapshot bytes in one InstallSnapshot RPC
	// (default 1 MiB). Each chunk gets its own RPC timeout, so a large
	// snapshot reaches a slow follower without one giant request.
	SnapshotChunkSize int
	// CatchUpRounds bounds the replication rounds AddMember waits for a new
	// server to catch up before giving up (default 10).
	CatchUpRounds int

	// DisablePreVote turns off the pre-vote phase (thesis §9.6).
	DisablePreVote bool
	// DisableCheckQuorum stops a leader from stepping down when it has not
	// heard from a majority for an election timeout.
	DisableCheckQuorum bool

	// MaxClockDrift bounds the relative clock-rate difference between any
	// two servers, for leader leases (see LeaseRead). The lease lasts
	// ElectionTimeout*(1-MaxClockDrift) from the start of the last heartbeat
	// round a quorum acknowledged. Default 0.1 (10%); must be in (0, 1).
	// Every server must use the same ElectionTimeout for leases to be safe.
	MaxClockDrift float64

	// Seed seeds election-timeout randomisation; 0 picks a random seed.
	Seed int64
	// Logger receives debug logs; nil discards them.
	Logger *slog.Logger
}

// Defaults applied by NewNode for zero-valued Config fields.
const (
	DefaultElectionTimeout     = 300 * time.Millisecond
	DefaultHeartbeatInterval   = 50 * time.Millisecond
	DefaultRPCTimeout          = 200 * time.Millisecond
	DefaultMaxEntriesPerAppend = 512
	DefaultSnapshotChunkSize   = 1 << 20
	DefaultCatchUpRounds       = 10
	DefaultMaxClockDrift       = 0.1
)

func (c *Config) setDefaults() error {
	if c.ID == "" {
		return errors.New("raft: config: empty ID")
	}
	if !c.Join && !slices.Contains(c.Peers, c.ID) {
		return fmt.Errorf("raft: config: ID %q not in peers %v", c.ID, c.Peers)
	}
	if c.Transport == nil || c.Storage == nil || c.ApplyCh == nil {
		return errors.New("raft: config: Transport, Storage and ApplyCh are required")
	}
	if c.ElectionTimeout == 0 {
		c.ElectionTimeout = DefaultElectionTimeout
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if c.HeartbeatInterval >= c.ElectionTimeout {
		return fmt.Errorf("raft: config: heartbeat %v must be below election timeout %v",
			c.HeartbeatInterval, c.ElectionTimeout)
	}
	if c.RPCTimeout == 0 {
		c.RPCTimeout = DefaultRPCTimeout
	}
	if c.MaxEntriesPerAppend == 0 {
		c.MaxEntriesPerAppend = DefaultMaxEntriesPerAppend
	}
	if c.SnapshotChunkSize < 0 {
		return fmt.Errorf("raft: config: negative SnapshotChunkSize %d", c.SnapshotChunkSize)
	}
	if c.SnapshotChunkSize == 0 {
		c.SnapshotChunkSize = DefaultSnapshotChunkSize
	}
	if c.MaxClockDrift == 0 {
		c.MaxClockDrift = DefaultMaxClockDrift
	}
	if c.MaxClockDrift < 0 || c.MaxClockDrift >= 1 {
		return fmt.Errorf("raft: config: MaxClockDrift %v must be in (0, 1)", c.MaxClockDrift)
	}
	if c.CatchUpRounds == 0 {
		c.CatchUpRounds = DefaultCatchUpRounds
	}
	if c.Seed == 0 {
		c.Seed = time.Now().UnixNano()
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return nil
}

// Node is a single Raft peer. All methods are safe for concurrent use.
type Node struct {
	mu      sync.Mutex
	cfg     Config
	id      string
	peers   []string // replication targets: other members and learners
	log     *slog.Logger
	rng     *rand.Rand
	applyCh chan<- ApplyMsg

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Persistent state.
	currentTerm uint64
	votedFor    string
	entries     []Entry // entries[0] is a sentinel holding the snapshot index/term
	snapshot    []byte

	// Durability. Entries up to stableIndex are known to be in Storage.
	// A leader appends proposals to memory only and the persister goroutine
	// writes whatever accumulated in one Append (group commit); logGen
	// changes whenever entries are removed, so a flush of a stale batch is
	// not counted. persistMu orders Storage writes: it is acquired while
	// holding mu (never the other way round), so writes reach storage in the
	// order the in-memory changes were made.
	stableIndex uint64
	logGen      uint64
	persistMu   sync.Mutex
	persistCh   chan struct{}

	// Configuration. members is the latest configuration in the log
	// (committed or not), defined by the entry at configIndex (0: from the
	// snapshot or bootstrap); snapMembers is the configuration as of the
	// snapshot. learners are servers catching up before being added.
	members     []Member
	configIndex uint64
	snapMembers []Member
	learners    map[string]Member
	replicators map[string]context.CancelFunc
	progress    chan struct{} // closed and replaced on progress; see waitFor

	// Volatile state.
	role              Role
	leaderID          string
	commitIndex       uint64
	lastApplied       uint64
	electionDeadline  time.Time
	lastLeaderContact time.Time
	startedAt         time.Time // votes are withheld for an election timeout after start
	pendingSnapshot   *ApplyMsg
	incoming          *incomingSnapshot // chunks received so far (follower)
	applyCond         *sync.Cond
	stopped           bool

	// Leader state.
	nextIndex     map[string]uint64
	matchIndex    map[string]uint64
	lastAck       map[string]time.Time
	ackSent       map[string]time.Time // send time of the latest RPC each peer acknowledged
	ackedSeq      map[string]uint64
	heartbeatSeq  uint64
	leaderSince   time.Time
	nextHeartbeat time.Time
	triggers      map[string]chan struct{}
	reads         []*readRequest
	snapSend      map[string]snapshotCursor // chunked snapshot transfers

	// Leadership transfer in progress (see transfer.go): proposals are
	// refused while transferTarget is set.
	transferTarget   string
	transferDeadline time.Time
	transferSent     bool

	// leaseRevokedTerm is the term in which this leader sent TimeoutNow: a
	// voter may elect the target without waiting out its lease, so the
	// leader serves no lease reads for the rest of that term.
	leaseRevokedTerm uint64

	// Counters for Status.
	campaigns      uint64
	electionsWon   uint64
	leaseReads     uint64
	leaseFallbacks uint64
	// Follower reads (followerread.go).
	forwarders      [2]readForwarder // [0] ReadIndex, [1] lease
	followerReads   uint64           // reads served here with a read index from the leader
	forwardRPCs     uint64           // ReadIndex RPCs sent to the leader for them
	readIndexServed uint64           // ReadIndex RPCs answered as leader
}

// NewNode restores a node from cfg.Storage and starts its background
// goroutines. Call Stop to shut it down.
func NewNode(cfg Config) (*Node, error) {
	if err := cfg.setDefaults(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:         cfg,
		id:          cfg.ID,
		log:         cfg.Logger.With("node", cfg.ID),
		rng:         rand.New(rand.NewSource(cfg.Seed)), //nolint:gosec // timing jitter, not security
		applyCh:     cfg.ApplyCh,
		ctx:         ctx,
		cancel:      cancel,
		entries:     []Entry{{}},
		triggers:    make(map[string]chan struct{}),
		persistCh:   make(chan struct{}, 1),
		learners:    make(map[string]Member),
		replicators: make(map[string]context.CancelFunc),
		progress:    make(chan struct{}),
		nextIndex:   make(map[string]uint64),
		matchIndex:  make(map[string]uint64),
		lastAck:     make(map[string]time.Time),
		ackSent:     make(map[string]time.Time),
		ackedSeq:    make(map[string]uint64),
	}
	if !cfg.Join {
		for _, p := range cfg.Peers {
			n.snapMembers = append(n.snapMembers, Member{ID: p})
		}
	}
	n.applyCond = sync.NewCond(&n.mu)
	n.forwarders[1].lease = true
	n.startedAt = time.Now()
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.restore(); err != nil {
		cancel()
		return nil, err
	}
	n.resetElectionTimer()

	n.wg.Add(3)
	go n.ticker()
	go n.applier()
	go n.persister()
	n.reloadConfig() // starts a replicator per peer
	return n, nil
}

// Stop shuts the node down and waits for its goroutines to exit. A stopped
// node ignores RPCs and rejects proposals.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	n.cancel()
	n.failReads(ErrStopped)
	n.applyCond.Broadcast()
	n.mu.Unlock()
	n.wg.Wait()
}

// ID returns the node's ID.
func (n *Node) ID() string { return n.id }

// State returns the current term and whether this node believes it is leader.
func (n *Node) State() (term uint64, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.role == Leader
}

// LeaderID returns the ID of the current leader as far as this node knows.
func (n *Node) LeaderID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// Status returns a snapshot of the node's state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:             n.id,
		Role:           n.role.String(),
		Term:           n.currentTerm,
		Leader:         n.leaderID,
		CommitIndex:    n.commitIndex,
		LastApplied:    n.lastApplied,
		LastLogIndex:   n.lastIndex(),
		StableIndex:    n.stableIndex,
		SnapshotIndex:  n.firstIndex(),
		LogEntries:     len(n.entries) - 1,
		Peers:          memberIDs(n.members),
		Members:        slices.Clone(n.members),
		Learners:       slices.Sorted(maps.Keys(n.learners)),
		Campaigns:      n.campaigns,
		ElectionsWon:   n.electionsWon,
		LeaseReads:     n.leaseReads,
		LeaseFallbacks: n.leaseFallbacks,

		FollowerReads:     n.followerReads,
		ReadIndexForwards: n.forwardRPCs,
		ReadIndexRequests: n.readIndexServed,
	}
}

// Propose appends data to the leader's log. It returns the index and term the
// entry will occupy if it commits; the caller learns about commitment from
// the apply channel and must check that the entry applied at index has the
// returned term (otherwise leadership changed and the entry was lost).
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return 0, 0, ErrStopped
	}
	if n.role != Leader {
		return 0, 0, &NotLeaderError{LeaderID: n.leaderID}
	}
	if n.transferTarget != "" {
		return 0, 0, ErrTransferInProgress
	}
	e := n.appendLocal(EntryCommand, data)
	return e.Index, e.Term, nil
}

// Snapshot tells Raft that the service has captured its state up to and
// including index in data, so the log up to index can be discarded.
func (n *Node) Snapshot(index uint64, data []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	if index <= n.firstIndex() {
		return nil // already compacted past this point
	}
	// Any committed index is safe: committed entries never change, and the
	// applier copies a batch before delivering it, so compaction cannot pull
	// entries out from under it.
	if index > n.commitIndex {
		return fmt.Errorf("%w: index %d, commit %d", ErrSnapshotOutOfRange, index, n.commitIndex)
	}
	n.snapMembers = n.membersAt(index)
	n.compact(index, n.termAt(index))
	n.snapshot = data
	n.persistSnapshot()
	n.log.Debug("snapshot taken", "index", index, "log_entries", len(n.entries)-1)
	return nil
}

// --- log helpers (caller holds mu) ---

func (n *Node) firstIndex() uint64 { return n.entries[0].Index }
func (n *Node) lastIndex() uint64  { return n.entries[len(n.entries)-1].Index }
func (n *Node) lastTerm() uint64   { return n.entries[len(n.entries)-1].Term }

// termAt returns the term of the entry at index, which must lie within
// [firstIndex, lastIndex].
func (n *Node) termAt(index uint64) uint64 { return n.entries[index-n.firstIndex()].Term }

// compact discards entries up to index, leaving a sentinel with (index, term).
func (n *Node) compact(index, term uint64) {
	var suffix []Entry
	if index < n.lastIndex() && index >= n.firstIndex() && n.termAt(index) == term {
		suffix = n.entries[index-n.firstIndex()+1:]
	}
	newEntries := make([]Entry, 0, 1+len(suffix))
	newEntries = append(newEntries, Entry{Index: index, Term: term})
	newEntries = append(newEntries, suffix...)
	n.entries = newEntries
	n.logGen++
}

// truncateFrom drops the entries from index on (a conflicting suffix),
// reverting a configuration change among them.
func (n *Node) truncateFrom(index uint64) {
	n.entries = n.entries[:index-n.firstIndex()]
	n.stableIndex = min(n.stableIndex, index-1)
	n.logGen++
	if n.configIndex >= index {
		n.reloadConfig()
	}
}

func (n *Node) appendLocal(t EntryType, data []byte) Entry {
	e := Entry{Index: n.lastIndex() + 1, Term: n.currentTerm, Type: t, Data: data}
	n.entries = append(n.entries, e)
	// Not durable yet: the persister batches it with concurrent proposals.
	// Followers may store it before we do (thesis §10.2.1); advanceCommit
	// only counts this node once the entry is stable.
	select {
	case n.persistCh <- struct{}{}:
	default:
	}
	n.triggerAll()
	return e
}

func (n *Node) resetElectionTimer() {
	et := n.cfg.ElectionTimeout
	n.electionDeadline = time.Now().Add(et + time.Duration(n.rng.Int63n(int64(et))))
}

// --- persistence (caller holds mu) ---

type snapshotFileFormat struct {
	Index   uint64
	Term    uint64
	Members []Member
	Data    []byte
}

func (n *Node) hardState() HardState { return HardState{Term: n.currentTerm, VotedFor: n.votedFor} }

// A node that cannot persist cannot safely continue (it could vote twice or
// lose acknowledged entries), so storage failures are fatal, as in etcd and
// other production Raft systems.
func mustPersist(what string, err error) {
	if err != nil {
		panic(fmt.Sprintf("raft: persist %s: %v", what, err))
	}
}

// persistHardState durably records term and vote.
func (n *Node) persistHardState() {
	n.persistMu.Lock()
	defer n.persistMu.Unlock()
	mustPersist("hard state", n.cfg.Storage.SetHardState(n.hardState()))
}

// flushLog synchronously makes every entry in the log durable. Followers
// call it before acknowledging entries.
func (n *Node) flushLog() {
	if n.stableIndex >= n.lastIndex() {
		return
	}
	from := max(n.stableIndex, n.firstIndex()) + 1
	batch := n.entries[from-n.firstIndex():]
	n.persistMu.Lock()
	defer n.persistMu.Unlock()
	mustPersist("log", n.cfg.Storage.Append(batch))
	n.stableIndex = n.lastIndex()
}

// persistSnapshot durably stores the snapshot together with the compacted
// log, which makes every entry durable.
func (n *Node) persistSnapshot() {
	var buf bytes.Buffer
	snap := snapshotFileFormat{Index: n.firstIndex(), Term: n.entries[0].Term, Members: n.snapMembers, Data: n.snapshot}
	if err := gob.NewEncoder(&buf).Encode(snap); err != nil {
		panic(fmt.Sprintf("raft: encode snapshot: %v", err))
	}
	n.persistMu.Lock()
	defer n.persistMu.Unlock()
	mustPersist("snapshot", n.cfg.Storage.SaveSnapshot(buf.Bytes(), n.hardState(), n.entries))
	n.stableIndex = n.lastIndex()
}

// persister writes the leader's newly proposed entries in batches: every
// proposal that arrives while one fsync is in progress goes out in the next
// one (group commit). The write happens outside mu so proposals, RPCs and
// replication carry on meanwhile.
func (n *Node) persister() {
	defer n.wg.Done()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.persistCh:
		}
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return
		}
		if n.stableIndex >= n.lastIndex() {
			n.mu.Unlock()
			continue
		}
		from := max(n.stableIndex, n.firstIndex()) + 1
		batch := cloneEntries(n.entries[from-n.firstIndex():])
		last, gen := n.lastIndex(), n.logGen
		n.persistMu.Lock()
		n.mu.Unlock()
		err := n.cfg.Storage.Append(batch)
		n.persistMu.Unlock()
		mustPersist("log", err)

		n.mu.Lock()
		if gen == n.logGen && last > n.stableIndex {
			n.stableIndex = last
			if n.role == Leader {
				n.advanceCommit()
			}
		}
		n.mu.Unlock()
	}
}

func (n *Node) restore() error {
	hs, entries, snapBytes, err := n.cfg.Storage.Load()
	if err != nil {
		return fmt.Errorf("raft: load: %w", err)
	}
	n.currentTerm, n.votedFor = hs.Term, hs.VotedFor
	if len(entries) > 0 {
		n.entries = entries
	}
	n.stableIndex = n.lastIndex()
	if len(snapBytes) > 0 {
		var sf snapshotFileFormat
		if err := gob.NewDecoder(bytes.NewReader(snapBytes)).Decode(&sf); err != nil {
			return fmt.Errorf("%w: decode snapshot: %w", ErrCorrupt, err)
		}
		// The snapshot is written before the log is rewritten, so after a
		// crash it may be newer than the log's sentinel: drop the entries it
		// covers and rewrite the log so storage agrees with memory.
		if sf.Members != nil {
			n.snapMembers = sf.Members
		}
		if sf.Index > n.firstIndex() {
			n.compact(sf.Index, sf.Term)
			n.snapshot = sf.Data
			n.persistSnapshot()
		}
		n.snapshot = sf.Data
		n.commitIndex = n.firstIndex()
		n.pendingSnapshot = &ApplyMsg{
			IsSnapshot: true, Snapshot: sf.Data,
			SnapshotIndex: n.firstIndex(), SnapshotTerm: n.entries[0].Term,
		}
	}
	n.log.Debug("restored", "term", n.currentTerm, "first", n.firstIndex(), "last", n.lastIndex())
	return nil
}

// --- role transitions (caller holds mu) ---

func (n *Node) becomeFollower(term uint64) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		n.leaderID = ""
		n.persistHardState()
	}
	if n.role == Leader {
		n.transferTarget, n.transferSent = "", false
		n.log.Debug("stepping down", "term", n.currentTerm)
		n.failReads(&NotLeaderError{})
		n.notifyProgress()
	}
	n.role = Follower
}

func (n *Node) becomeLeader() {
	n.log.Debug("became leader", "term", n.currentTerm)
	n.electionsWon++
	n.role = Leader
	n.leaderID = n.id
	now := time.Now()
	n.leaderSince = now
	n.nextHeartbeat = now.Add(n.cfg.HeartbeatInterval)
	n.nextIndex = make(map[string]uint64, len(n.peers))
	n.matchIndex = make(map[string]uint64, len(n.peers))
	n.lastAck = make(map[string]time.Time, len(n.peers))
	n.ackSent = make(map[string]time.Time, len(n.peers)) // no lease until a quorum acknowledges this term
	n.ackedSeq = make(map[string]uint64, len(n.peers))
	n.snapSend = make(map[string]snapshotCursor, len(n.peers))
	n.incoming = nil
	if len(n.learners) > 0 {
		clear(n.learners) // a previous term's catch-up is abandoned
		n.updatePeers()
	}
	for _, p := range n.peers {
		n.nextIndex[p] = n.lastIndex() + 1
		n.matchIndex[p] = 0
		n.lastAck[p] = now
	}
	// A no-op in the new term lets the leader commit entries from earlier
	// terms (§5.4.2) and establishes the commit index for ReadIndex.
	n.appendLocal(EntryNoop, nil)
}

// advanceCommit moves the leader's commit index to the highest index stored
// on a quorum, provided that entry is from the current term (§5.4.2).
//
// Only voters in the current configuration count, and this node only for
// entries that are durable. A leader that removed itself steps down once
// that change commits.
func (n *Node) advanceCommit() {
	defer n.notifyProgress()
	if len(n.members) == 0 {
		return
	}
	matches := make([]uint64, 0, len(n.members))
	for _, m := range n.members {
		if m.ID == n.id {
			matches = append(matches, n.stableIndex)
		} else {
			matches = append(matches, n.matchIndex[m.ID])
		}
	}
	slices.Sort(matches)
	slices.Reverse(matches)
	candidate := matches[n.quorum()-1]
	if candidate > n.commitIndex && candidate >= n.firstIndex() && n.termAt(candidate) == n.currentTerm {
		n.commitIndex = candidate
		n.applyCond.Broadcast()
	}
	if n.role == Leader && !n.isVoter(n.id) && n.commitIndex >= n.configIndex {
		n.log.Info("removed from the configuration; stepping down", "term", n.currentTerm)
		n.handOff()
		n.becomeFollower(n.currentTerm)
		n.leaderID = ""
	}
}

func (n *Node) triggerAll() {
	for _, ch := range n.triggers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// --- background loops ---

func (n *Node) ticker() {
	defer n.wg.Done()
	tick := min(n.cfg.HeartbeatInterval/2, 10*time.Millisecond)
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case now := <-t.C:
			n.tick(now)
		}
	}
}

func (n *Node) tick(now time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	if n.role == Leader {
		if !now.Before(n.nextHeartbeat) {
			n.nextHeartbeat = now.Add(n.cfg.HeartbeatInterval)
			n.triggerAll()
		}
		if n.transferTarget != "" && now.After(n.transferDeadline) {
			n.abortTransfer("timed out")
		}
		if !n.cfg.DisableCheckQuorum && now.Sub(n.leaderSince) > n.cfg.ElectionTimeout && !n.hasRecentQuorum(now) {
			n.log.Debug("check-quorum failed, stepping down", "term", n.currentTerm)
			n.becomeFollower(n.currentTerm)
			n.leaderID = ""
			n.resetElectionTimer()
		}
		return
	}
	if !now.Before(n.electionDeadline) {
		if !n.isVoter(n.id) {
			// Joining, or removed: never start elections.
			n.resetElectionTimer()
			return
		}
		if n.cfg.DisablePreVote {
			n.campaign()
		} else {
			n.preVote()
		}
	}
}

func (n *Node) hasRecentQuorum(now time.Time) bool {
	count := n.voterCount(true, func(p string) bool { return now.Sub(n.lastAck[p]) <= n.cfg.ElectionTimeout })
	return count >= n.quorum()
}

// applier delivers committed entries and snapshots to the service in order.
func (n *Node) applier() {
	defer n.wg.Done()
	n.mu.Lock()
	defer n.mu.Unlock()
	for {
		for !n.stopped && n.pendingSnapshot == nil && n.lastApplied >= n.commitIndex {
			n.applyCond.Wait()
		}
		if n.stopped {
			return
		}
		if snap := n.pendingSnapshot; snap != nil {
			n.pendingSnapshot = nil
			n.mu.Unlock()
			ok := n.deliver(*snap)
			n.mu.Lock()
			if !ok {
				return
			}
			if snap.SnapshotIndex > n.lastApplied {
				n.lastApplied = snap.SnapshotIndex
			}
			continue
		}
		start, end := n.lastApplied+1, n.commitIndex
		if start <= n.firstIndex() {
			// Unreachable: the log is only compacted up to applied or
			// snapshot-installed indexes. Guard against looping forever.
			n.lastApplied = n.firstIndex()
			continue
		}
		batch := make([]ApplyMsg, 0, end-start+1)
		for i := start; i <= end; i++ {
			e := n.entries[i-n.firstIndex()]
			batch = append(batch, ApplyMsg{Index: e.Index, Term: e.Term, Type: e.Type, Data: e.Data})
		}
		n.mu.Unlock()
		for _, m := range batch {
			if !n.deliver(m) {
				n.mu.Lock()
				return
			}
		}
		n.mu.Lock()
		if end > n.lastApplied {
			n.lastApplied = end
		}
	}
}

func (n *Node) deliver(m ApplyMsg) bool {
	select {
	case n.applyCh <- m:
		return true
	case <-n.ctx.Done():
		return false
	}
}
