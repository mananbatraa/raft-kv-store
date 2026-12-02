package raft

import (
	"context"
	"slices"
	"time"
)

// replicator owns the replication stream to one peer. It keeps at most one
// RPC in flight; entries proposed while an RPC is outstanding are batched
// into the next one. It wakes on proposals, heartbeats and read requests.
// The replicator exits when ctx is cancelled: on Stop, or when peer leaves
// the configuration.
func (n *Node) replicator(ctx context.Context, peer string, trigger <-chan struct{}) {
	defer n.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case <-trigger:
		}
		for n.replicateOnce(peer) {
			if ctx.Err() != nil {
				return
			}
		}
	}
}

// replicateOnce sends one AppendEntries or InstallSnapshot RPC to peer and
// processes the reply. It returns true when it should be called again right
// away (the peer is behind and reachable).
func (n *Node) replicateOnce(peer string) bool {
	n.mu.Lock()
	if n.stopped || n.role != Leader {
		n.mu.Unlock()
		return false
	}
	if _, ok := n.nextIndex[peer]; !ok { // removed from the configuration
		n.mu.Unlock()
		return false
	}
	term, seq := n.currentTerm, n.heartbeatSeq
	if n.nextIndex[peer] <= n.firstIndex() {
		return n.sendSnapshot(peer, term, seq) // unlocks mu
	}
	return n.sendAppend(peer, term, seq) // unlocks mu
}

// sendAppend is called with mu held and returns with it released.
func (n *Node) sendAppend(peer string, term, seq uint64) bool {
	next := n.nextIndex[peer]
	prev := next - 1
	last := min(n.lastIndex(), prev+uint64(n.cfg.MaxEntriesPerAppend))
	var entries []Entry
	if last > prev {
		entries = make([]Entry, last-prev)
		copy(entries, n.entries[next-n.firstIndex():last-n.firstIndex()+1])
	}
	args := &AppendEntriesArgs{
		Term: term, LeaderID: n.id,
		PrevLogIndex: prev, PrevLogTerm: n.termAt(prev),
		Entries: entries, LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
	reply, err := n.cfg.Transport.AppendEntries(ctx, peer, args)
	cancel()
	if err != nil {
		return false
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.handleReplyTerm(reply.Term, term) || !n.isTarget(peer) {
		return false
	}
	n.ack(peer, seq)
	if reply.Success {
		match := prev + uint64(len(entries))
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
		}
		if n.nextIndex[peer] < match+1 {
			n.nextIndex[peer] = match + 1
		}
		n.advanceCommit()
		if peer == n.transferTarget {
			n.maybeSendTimeoutNow()
		}
		return n.nextIndex[peer] <= n.lastIndex()
	}

	// Log mismatch: jump back using the follower's conflict hint. If we have
	// entries from ConflictTerm, resume after our last one; otherwise skip
	// the follower's whole conflicting term.
	newNext := reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		for i := n.lastIndex(); i > n.firstIndex(); i-- {
			t := n.termAt(i)
			if t == reply.ConflictTerm {
				newNext = i + 1
				break
			}
			if t < reply.ConflictTerm {
				break
			}
		}
	}
	newNext = max(newNext, n.matchIndex[peer]+1, 1)
	newNext = min(newNext, next) // never move forward on a rejection
	if newNext == next && next > 1 {
		newNext = next - 1 // guarantee progress against a confused follower
	}
	n.nextIndex[peer] = max(newNext, n.matchIndex[peer]+1)
	return true
}

// sendSnapshot is called with mu held and returns with it released.
func (n *Node) sendSnapshot(peer string, term, seq uint64) bool {
	args := &InstallSnapshotArgs{
		Term: term, LeaderID: n.id,
		LastIncludedIndex: n.firstIndex(), LastIncludedTerm: n.entries[0].Term,
		Members: n.snapMembers, Data: n.snapshot,
	}
	n.mu.Unlock()

	// Snapshots can be large; give them more time than a heartbeat.
	ctx, cancel := context.WithTimeout(n.ctx, 5*n.cfg.RPCTimeout)
	reply, err := n.cfg.Transport.InstallSnapshot(ctx, peer, args)
	cancel()
	if err != nil {
		return false
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.handleReplyTerm(reply.Term, term) || !n.isTarget(peer) {
		return false
	}
	n.ack(peer, seq)
	if args.LastIncludedIndex > n.matchIndex[peer] {
		n.matchIndex[peer] = args.LastIncludedIndex
	}
	if n.nextIndex[peer] < n.matchIndex[peer]+1 {
		n.nextIndex[peer] = n.matchIndex[peer] + 1
	}
	n.advanceCommit()
	if peer == n.transferTarget {
		n.maybeSendTimeoutNow()
	}
	return n.nextIndex[peer] <= n.lastIndex()
}

// handleReplyTerm steps down on a newer term and reports whether the reply
// is still relevant: we are leader in the term the request was sent in.
// Caller holds mu.
func (n *Node) handleReplyTerm(replyTerm, sentTerm uint64) bool {
	if n.stopped {
		return false
	}
	if replyTerm > n.currentTerm {
		n.becomeFollower(replyTerm)
		n.resetElectionTimer()
		return false
	}
	return n.role == Leader && n.currentTerm == sentTerm
}

// isTarget reports whether peer is still a replication target. Caller
// holds mu.
func (n *Node) isTarget(peer string) bool {
	_, ok := n.replicators[peer]
	return ok
}

// ack records that peer acknowledged us as leader for an RPC sent when the
// heartbeat sequence was seq. Caller holds mu.
func (n *Node) ack(peer string, seq uint64) {
	n.lastAck[peer] = time.Now()
	if seq > n.ackedSeq[peer] {
		n.ackedSeq[peer] = seq
		n.resolveReads()
	}
}

// HandleAppendEntries implements Handler.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply := &AppendEntriesReply{Term: n.currentTerm}
	if n.stopped || args.Term < n.currentTerm {
		return reply
	}
	n.acceptLeader(args.Term, args.LeaderID)
	reply.Term = n.currentTerm

	prevIndex, prevTerm, entries := args.PrevLogIndex, args.PrevLogTerm, args.Entries
	if prevIndex < n.firstIndex() {
		// The prefix up to our snapshot is committed and therefore matches;
		// drop the entries it already covers.
		skip := n.firstIndex() - prevIndex
		if skip >= uint64(len(entries)) {
			reply.Success = true
			return reply
		}
		entries = entries[skip:]
		prevIndex, prevTerm = n.firstIndex(), n.entries[0].Term
	}
	if prevIndex > n.lastIndex() {
		reply.ConflictIndex = n.lastIndex() + 1
		return reply
	}
	if t := n.termAt(prevIndex); t != prevTerm {
		reply.ConflictTerm = t
		i := prevIndex
		for i > n.firstIndex()+1 && n.termAt(i-1) == t {
			i--
		}
		reply.ConflictIndex = i
		return reply
	}

	for i, e := range entries {
		if e.Index <= n.lastIndex() {
			if n.termAt(e.Index) == e.Term {
				continue
			}
			// Conflicting suffix: truncate it (never committed, §5.3).
			n.truncateFrom(e.Index)
		}
		n.entries = append(n.entries, entries[i:]...)
		if slices.ContainsFunc(entries[i:], func(e Entry) bool { return e.Type == EntryConfig }) {
			n.reloadConfig()
		}
		break
	}
	// Everything we acknowledge must be durable, including matching entries
	// we appended as leader but had not flushed before stepping down.
	if n.stableIndex < prevIndex+uint64(len(entries)) {
		n.flushLog()
	}

	if args.LeaderCommit > n.commitIndex {
		lastNew := prevIndex + uint64(len(entries))
		newCommit := min(args.LeaderCommit, lastNew)
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			n.applyCond.Broadcast()
			n.notifyProgress()
		}
	}
	reply.Success = true
	return reply
}

// HandleInstallSnapshot implements Handler.
func (n *Node) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply := &InstallSnapshotReply{Term: n.currentTerm}
	if n.stopped || args.Term < n.currentTerm {
		return reply
	}
	n.acceptLeader(args.Term, args.LeaderID)
	reply.Term = n.currentTerm

	if args.LastIncludedIndex <= n.commitIndex {
		return reply // we already have everything the snapshot covers
	}
	n.compact(args.LastIncludedIndex, args.LastIncludedTerm)
	n.snapshot = args.Data
	if args.Members != nil {
		n.snapMembers = args.Members
	}
	n.reloadConfig()
	n.commitIndex = args.LastIncludedIndex
	n.notifyProgress()
	n.persistSnapshot()
	if n.lastApplied < args.LastIncludedIndex {
		n.pendingSnapshot = &ApplyMsg{
			IsSnapshot: true, Snapshot: args.Data,
			SnapshotIndex: args.LastIncludedIndex, SnapshotTerm: args.LastIncludedTerm,
		}
		n.applyCond.Broadcast()
	}
	n.log.Debug("installed snapshot", "index", args.LastIncludedIndex)
	return reply
}

// acceptLeader handles a valid RPC from the leader of term. Caller holds mu.
func (n *Node) acceptLeader(term uint64, leader string) {
	if term > n.currentTerm || n.role != Follower {
		n.becomeFollower(term)
	}
	if n.leaderID != leader {
		n.leaderID = leader
		n.notifyProgress()
	}
	n.lastLeaderContact = time.Now()
	n.resetElectionTimer()
}
