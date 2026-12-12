package raft

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Follower reads (Raft thesis §6.4, "read-only queries on followers").
//
// ReadIndex and LeaseRead make the leader serve every linearizable read, so
// read throughput is capped by one machine. A follower can serve a
// linearizable read itself if it learns a read index from the leader: it
// asks the leader for one (the leader runs its usual ReadIndex quorum round
// and returns the index), then waits until its own state machine has
// applied that index. Every write that completed before the read started is
// at or below the index, so the follower's state reflects it. The leader
// sends no data, only an index, and the follower does the waiting and the
// lookup.
//
// A follower keeps up to maxForwardsInFlight ReadIndex RPCs in flight;
// beyond that, concurrent reads share one queued RPC. A batch is only
// answered by an RPC sent after every read in it started: a read never
// joins an RPC that is already out, because the index that RPC returns may
// have been chosen before the read began.

// ErrNoLeader means a follower read could not reach a leader: none is
// known, or the leader did not answer. Retrying (on any node) is safe.
var ErrNoLeader = errors.New("raft: no reachable leader for follower read")

// forwardBatch is one ReadIndex RPC to the leader and the reads waiting on
// its answer.
type forwardBatch struct {
	done  chan struct{}
	index uint64
	err   error
	reads int
}

// maxForwardsInFlight caps the ReadIndex RPCs one follower has in flight.
// Below the cap a read is forwarded at once; at the cap, reads queue into
// one batch that goes out as soon as an RPC returns.
const maxForwardsInFlight = 1

// readForwarder coalesces concurrent follower reads into batches. It has
// its own mutex so that waiting reads never hold Node.mu.
type readForwarder struct {
	lease    bool // set by NewNode: this forwarder asks for lease reads
	mu       sync.Mutex
	inFlight int
	next     *forwardBatch // reads queued while maxForwardsInFlight RPCs are out
}

// FollowerReadIndex returns a read index for a linearizable read served on
// this node, whatever its role. On the leader it is ReadIndex. On any other
// node it asks the leader for a read index (sharing the RPC with
// concurrent callers); the caller then waits for its own state machine to
// apply the index before reading, exactly as after ReadIndex.
//
// It makes no timing assumption. It fails with ErrNoLeader when no leader
// is known or reachable, or with a *NotLeaderError when the node it asked
// is no longer leader.
func (n *Node) FollowerReadIndex(ctx context.Context) (uint64, error) {
	return n.followerRead(ctx, false)
}

// FollowerLeaseRead is FollowerReadIndex with the leader answering from
// its lease (LeaseRead) instead of a quorum round, so a forwarded read
// costs the leader no RPCs while it holds a lease. It carries the same
// clock assumption as LeaseRead.
func (n *Node) FollowerLeaseRead(ctx context.Context) (uint64, error) {
	return n.followerRead(ctx, true)
}

func (n *Node) followerRead(ctx context.Context, lease bool) (uint64, error) {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return 0, ErrStopped
	}
	if n.role == Leader {
		n.mu.Unlock()
		if lease {
			return n.LeaseRead(ctx)
		}
		return n.ReadIndex(ctx)
	}
	// n.mu is held while joining a batch so that the forwarding goroutine
	// is never started after Stop (lock order: Node.mu, then forwarder.mu).
	f := &n.forwarders[0]
	if lease {
		f = &n.forwarders[1]
	}
	f.mu.Lock()
	if f.next == nil {
		f.next = &forwardBatch{done: make(chan struct{})}
	}
	b := f.next
	b.reads++
	if f.inFlight < maxForwardsInFlight {
		// Send now. The batch leaves the queue before its RPC goes out,
		// so every read in it started before the leader picks the index.
		f.inFlight++
		f.next = nil
		n.wg.Add(1)
		go n.forward(f, b)
	}
	f.mu.Unlock()
	n.mu.Unlock()

	select {
	case <-b.done:
		if b.err == nil {
			n.mu.Lock()
			n.followerReads++
			n.mu.Unlock()
		}
		return b.index, b.err
	case <-ctx.Done():
		// The batch still completes for the others; this read just stops
		// waiting for it.
		return 0, ctx.Err()
	}
}

// forwardReadIndex asks the leader for a read index once.
func (n *Node) forwardReadIndex(lease bool) (uint64, error) {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return 0, ErrStopped
	}
	if n.role == Leader { // became leader while the batch waited
		n.mu.Unlock()
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeout)
		defer cancel()
		if lease {
			return n.LeaseRead(ctx)
		}
		return n.ReadIndex(ctx)
	}
	leader, term := n.leaderID, n.currentTerm
	if leader == "" {
		n.mu.Unlock()
		return 0, ErrNoLeader
	}
	n.forwardRPCs++
	n.mu.Unlock()

	// The leader needs a heartbeat round to a quorum before it can answer,
	// so allow an election timeout on top of the usual RPC timeout.
	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout+n.cfg.ElectionTimeout)
	defer cancel()
	reply, err := n.cfg.Transport.ReadIndex(ctx, leader, &ReadIndexArgs{Term: term, From: n.id, Lease: lease})
	if err != nil {
		if n.ctx.Err() != nil {
			return 0, ErrStopped
		}
		return 0, fmt.Errorf("%w: %s: %w", ErrNoLeader, leader, err)
	}
	if !reply.Success {
		if reply.LeaderID != "" && reply.LeaderID != leader {
			return 0, &NotLeaderError{LeaderID: reply.LeaderID}
		}
		return 0, fmt.Errorf("%w: %s is not leader (term %d)", ErrNoLeader, leader, reply.Term)
	}
	return reply.Index, nil
}

// HandleReadIndex implements Handler: the leader confirms its leadership
// with a quorum (ReadIndex) and returns the read index to the follower.
// It blocks for up to an election timeout.
func (n *Node) HandleReadIndex(args *ReadIndexArgs) *ReadIndexReply {
	n.mu.Lock()
	reply := &ReadIndexReply{Term: n.currentTerm, LeaderID: n.leaderID}
	if n.stopped || n.role != Leader {
		n.mu.Unlock()
		return reply
	}
	n.readIndexServed++
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeout)
	defer cancel()
	readIndex := n.ReadIndex
	if args.Lease {
		readIndex = n.LeaseRead
	}
	index, err := readIndex(ctx)
	if err != nil {
		n.log.Debug("forwarded ReadIndex failed", "from", args.From, "err", err)
		n.mu.Lock()
		reply.Term, reply.LeaderID = n.currentTerm, n.leaderID
		n.mu.Unlock()
		return reply
	}
	reply.Success, reply.Index = true, index
	return reply
}

// forward sends the RPC for b, then keeps sending queued batches until the
// queue is empty.
func (n *Node) forward(f *readForwarder, b *forwardBatch) {
	defer n.wg.Done()
	for {
		b.index, b.err = n.forwardReadIndex(f.lease)
		close(b.done)
		f.mu.Lock()
		b = f.next
		f.next = nil
		if b == nil {
			f.inFlight--
			f.mu.Unlock()
			return
		}
		f.mu.Unlock()
	}
}
