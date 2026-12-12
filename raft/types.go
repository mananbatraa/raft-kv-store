// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// 2014) from scratch: leader election with pre-vote and check-quorum, log
// replication with fast conflict backtracking, durable state, snapshots with
// log compaction, ReadIndex linearizable reads, and leader-lease reads.
//
// The package is transport- and storage-agnostic: a Node talks to its peers
// through a Transport and persists through a Storage. The repository ships an
// HTTP transport for real clusters and a fault-injecting simulated network
// for tests.
package raft

import (
	"context"
	"errors"
	"fmt"
)

// Role is the role a node currently plays in the cluster.
type Role int

const (
	// Follower is the passive role: it answers RPCs from leaders and candidates.
	Follower Role = iota
	// PreCandidate is probing whether an election could succeed (pre-vote)
	// without disturbing the cluster's term.
	PreCandidate
	// Candidate is campaigning for leadership in a new term.
	Candidate
	// Leader accepts proposals and replicates the log.
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case PreCandidate:
		return "pre-candidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return fmt.Sprintf("role(%d)", int(r))
	}
}

// EntryType distinguishes application commands from internal entries.
type EntryType uint8

const (
	// EntryCommand carries an opaque application command.
	EntryCommand EntryType = iota
	// EntryNoop is appended by every new leader so that it can commit entries
	// from earlier terms and serve ReadIndex reads (Raft thesis §6.4).
	EntryNoop
	// EntryConfig carries a cluster configuration (JSON list of Members).
	EntryConfig
)

// Entry is a single log entry.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// ApplyMsg is delivered, in log order, on the apply channel. Exactly one of
// the entry fields or the snapshot fields is meaningful, selected by
// IsSnapshot.
type ApplyMsg struct {
	IsSnapshot bool

	// Committed log entry (IsSnapshot == false). Type is EntryNoop for
	// leader no-ops and EntryConfig for membership changes; services should
	// advance their applied index for them but otherwise ignore them.
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte

	// Snapshot to install (IsSnapshot == true). The service must replace its
	// state with Snapshot, which reflects every entry up to SnapshotIndex.
	Snapshot      []byte
	SnapshotIndex uint64
	SnapshotTerm  uint64
}

// Status is a point-in-time view of a node, for monitoring and tests.
type Status struct {
	ID            string   `json:"id"`
	Role          string   `json:"role"`
	Term          uint64   `json:"term"`
	Leader        string   `json:"leader"`
	CommitIndex   uint64   `json:"commit_index"`
	LastApplied   uint64   `json:"last_applied"`
	LastLogIndex  uint64   `json:"last_log_index"`
	StableIndex   uint64   `json:"stable_index"`
	SnapshotIndex uint64   `json:"snapshot_index"`
	LogEntries    int      `json:"log_entries"`
	Peers         []string `json:"peers"`
	Members       []Member `json:"members"`
	Learners      []string `json:"learners,omitempty"`
	// Campaigns counts elections this node started (not pre-votes);
	// ElectionsWon counts the ones it won. Both reset on restart.
	Campaigns    uint64 `json:"campaigns"`
	ElectionsWon uint64 `json:"elections_won"`
	// LeaseReads counts LeaseRead calls served from the leader lease, with
	// no network round trip; LeaseFallbacks counts the ones that fell back
	// to ReadIndex because the lease had expired or was revoked.
	LeaseReads     uint64 `json:"lease_reads"`
	LeaseFallbacks uint64 `json:"lease_fallbacks"`
	// FollowerReads counts reads this node served as a non-leader with a
	// read index from the leader; ReadIndexForwards counts the ReadIndex
	// RPCs it sent for them (concurrent reads share one), and
	// ReadIndexRequests counts the ones it answered as leader.
	FollowerReads     uint64 `json:"follower_reads"`
	ReadIndexForwards uint64 `json:"read_index_forwards"`
	ReadIndexRequests uint64 `json:"read_index_requests"`
}

// Errors returned by Node methods.
var (
	// ErrNotLeader means the node cannot serve the request because it is not
	// the leader. Use the NotLeaderError for a hint about who is.
	ErrNotLeader = errors.New("raft: not leader")
	// ErrStopped means the node has been shut down.
	ErrStopped = errors.New("raft: node stopped")
	// ErrSnapshotOutOfRange means a service snapshot index is not usable.
	ErrSnapshotOutOfRange = errors.New("raft: snapshot index out of range")
	// ErrTransferInProgress is returned by Propose and membership changes
	// while the leader is handing leadership over. It wraps ErrNotLeader:
	// the caller should retry, shortly, against whichever node leads next.
	ErrTransferInProgress = fmt.Errorf("%w: leadership transfer in progress", ErrNotLeader)
	// ErrTransferFailed means a leadership transfer did not complete within
	// an election timeout (or another node won the election). The old
	// leader, if still leading, accepts requests again.
	ErrTransferFailed = errors.New("raft: leadership transfer failed")
)

// NotLeaderError wraps ErrNotLeader with the ID of the node believed to be
// leader, which may be empty when unknown.
type NotLeaderError struct{ LeaderID string }

func (e *NotLeaderError) Error() string {
	if e.LeaderID == "" {
		return "raft: not leader (leader unknown)"
	}
	return "raft: not leader (leader is " + e.LeaderID + ")"
}

// Unwrap lets errors.Is(err, ErrNotLeader) match.
func (e *NotLeaderError) Unwrap() error { return ErrNotLeader }

// RequestVoteArgs is the RequestVote RPC request. With PreVote set it is a
// pre-vote probe: Term is the term the candidate would campaign in, and the
// receiver changes no state.
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
	PreVote      bool
	// LeadershipTransfer marks the election a TimeoutNow started. Voters
	// grant it even while they still hear from the current leader, which
	// asked for the election and has already given up its read lease.
	LeadershipTransfer bool
}

// RequestVoteReply is the RequestVote RPC response.
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs is the AppendEntries RPC request (also the heartbeat).
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
}

// AppendEntriesReply is the AppendEntries RPC response. On a log mismatch the
// follower fills ConflictTerm/ConflictIndex so the leader can skip a whole
// term per round trip instead of one entry.
type AppendEntriesReply struct {
	Term          uint64
	Success       bool
	ConflictTerm  uint64
	ConflictIndex uint64
}

// InstallSnapshotArgs is the InstallSnapshot RPC request (Raft paper,
// Figure 13). A snapshot is streamed in chunks of at most
// Config.SnapshotChunkSize bytes: Data holds the bytes at Offset, and Done
// marks the last chunk. The follower buffers chunks and installs the
// snapshot only when the final one arrives.
type InstallSnapshotArgs struct {
	Term              uint64
	LeaderID          string
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	// Members is the configuration as of LastIncludedIndex.
	Members []Member
	Offset  uint64
	Data    []byte
	Done    bool
}

// InstallSnapshotReply is the InstallSnapshot RPC response.
type InstallSnapshotReply struct {
	Term uint64
	// NextOffset is the offset the follower expects next for this snapshot.
	// A leader whose chunk was out of order (a lost reply, a restarted
	// follower) resumes from here instead of failing the transfer.
	NextOffset uint64
	// Installed is set when the follower holds the snapshot's state: it
	// installed the final chunk, or its commit index already covers
	// LastIncludedIndex. The leader stops sending chunks.
	Installed bool
}

// TimeoutNowArgs is the TimeoutNow RPC request (Raft thesis §3.10): the
// leader tells a caught-up follower to start an election at once, skipping
// pre-vote, so leadership moves without waiting for an election timeout.
type TimeoutNowArgs struct {
	Term     uint64
	LeaderID string
}

// TimeoutNowReply is the TimeoutNow RPC response.
type TimeoutNowReply struct {
	Term uint64
}

// ReadIndexArgs is the ReadIndex RPC request: a follower asks the leader
// for a read index so that it can serve a linearizable read itself (see
// Node.FollowerReadIndex).
type ReadIndexArgs struct {
	Term uint64
	From string
	// Lease asks the leader to answer from its lease when it holds one
	// (LeaseRead) instead of running a quorum round (ReadIndex).
	Lease bool
}

// ReadIndexReply is the ReadIndex RPC response. Success is false when the
// receiver is not leader or could not confirm its leadership; LeaderID is
// its leader hint.
type ReadIndexReply struct {
	Term     uint64
	Success  bool
	Index    uint64
	LeaderID string
}

// Transport sends RPCs to peers. Implementations must honour ctx for
// cancellation and deadlines and must be safe for concurrent use.
type Transport interface {
	RequestVote(ctx context.Context, peer string, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, peer string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
	TimeoutNow(ctx context.Context, peer string, args *TimeoutNowArgs) (*TimeoutNowReply, error)
	ReadIndex(ctx context.Context, peer string, args *ReadIndexArgs) (*ReadIndexReply, error)
}

// Handler is the receiving side of the RPCs; *Node implements it.
type Handler interface {
	HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply
	HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply
	HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply
	HandleTimeoutNow(args *TimeoutNowArgs) *TimeoutNowReply
	HandleReadIndex(args *ReadIndexArgs) *ReadIndexReply
}
