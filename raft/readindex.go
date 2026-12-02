package raft

import (
	"context"
	"slices"
	"time"
)

type readResult struct {
	index uint64
	err   error
}

type readRequest struct {
	seq   uint64
	index uint64
	ch    chan readResult
}

// ReadIndex implements linearizable reads without writing to the log
// (Raft thesis §6.4). It returns an index such that a state machine that has
// applied at least that index reflects every write that completed before
// ReadIndex was called. The leader:
//
//  1. waits until it has committed an entry in its current term (the no-op
//     it appends on election), so its commit index is up to date;
//  2. records the commit index as the read index;
//  3. confirms it is still leader by collecting acknowledgements from a
//     quorum for a heartbeat round started after step 2.
//
// The caller then waits for its state machine to apply the returned index
// before reading.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	for {
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return 0, ErrStopped
		}
		if n.role != Leader {
			leader := n.leaderID
			n.mu.Unlock()
			return 0, &NotLeaderError{LeaderID: leader}
		}
		if n.termAt(n.commitIndex) == n.currentTerm {
			break // keep mu
		}
		n.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}

	index := n.commitIndex
	if n.quorum() == 1 && n.isVoter(n.id) {
		n.mu.Unlock()
		return index, nil
	}
	n.heartbeatSeq++
	req := &readRequest{seq: n.heartbeatSeq, index: index, ch: make(chan readResult, 1)}
	n.reads = append(n.reads, req)
	n.triggerAll()
	n.mu.Unlock()

	select {
	case res := <-req.ch:
		return res.index, res.err
	case <-ctx.Done():
		n.mu.Lock()
		n.reads = slices.DeleteFunc(n.reads, func(r *readRequest) bool { return r == req })
		n.mu.Unlock()
		return 0, ctx.Err()
	}
}

// resolveReads completes every pending read whose heartbeat round has been
// acknowledged by a quorum. Caller holds mu.
func (n *Node) resolveReads() {
	if len(n.reads) == 0 {
		return
	}
	n.reads = slices.DeleteFunc(n.reads, func(r *readRequest) bool {
		acks := n.voterCount(true, func(p string) bool { return n.ackedSeq[p] >= r.seq })
		if acks < n.quorum() {
			return false
		}
		r.ch <- readResult{index: r.index}
		return true
	})
}

// failReads fails every pending read, e.g. on losing leadership. Caller
// holds mu.
func (n *Node) failReads(err error) {
	for _, r := range n.reads {
		r.ch <- readResult{err: err}
	}
	n.reads = nil
}
