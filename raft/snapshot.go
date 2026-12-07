package raft

import (
	"bytes"
	"context"
	"time"
)

// Chunked snapshot transfer (Raft paper §7, Figure 13).
//
// The leader streams its latest snapshot to a lagging follower in chunks of
// at most Config.SnapshotChunkSize bytes, one RPC per chunk, so a large
// snapshot never has to fit in a single request or a single RPC timeout. The
// follower buffers the chunks of one snapshot (identified by the leader's
// term and ID plus the snapshot's index and term) and installs it only when
// the chunk marked Done arrives.
//
// Chunks are resumable: every reply carries the offset the follower expects
// next, so a lost reply or a duplicated chunk costs one round trip rather
// than a restart. A follower that sees a chunk for a different snapshot at
// a non-zero offset answers NextOffset 0 and the leader starts over. If the
// leader takes a new snapshot mid-transfer, its cursor no longer matches and
// it restarts from offset 0 with the new one.

// snapshotCursor is the leader's progress sending one snapshot to one peer.
type snapshotCursor struct {
	index  uint64 // LastIncludedIndex of the snapshot being sent
	offset uint64 // next byte to send
}

// incomingSnapshot is a follower's partially received snapshot.
type incomingSnapshot struct {
	term   uint64 // leader term that is sending it
	leader string
	index  uint64
	snapTm uint64
	buf    bytes.Buffer
}

func (in *incomingSnapshot) matches(args *InstallSnapshotArgs) bool {
	return in != nil && in.term == args.Term && in.leader == args.LeaderID &&
		in.index == args.LastIncludedIndex && in.snapTm == args.LastIncludedTerm
}

// sendSnapshot sends the next chunk of the leader's snapshot to peer. It is
// called with mu held and returns with it released.
func (n *Node) sendSnapshot(peer string, term, seq uint64) bool {
	index := n.firstIndex()
	cur := n.snapSend[peer]
	if cur.index != index || cur.offset > uint64(len(n.snapshot)) {
		cur = snapshotCursor{index: index} // new snapshot: start over
	}
	end := min(cur.offset+uint64(n.cfg.SnapshotChunkSize), uint64(len(n.snapshot)))
	args := &InstallSnapshotArgs{
		Term: term, LeaderID: n.id,
		LastIncludedIndex: index, LastIncludedTerm: n.entries[0].Term,
		Members: n.snapMembers,
		Offset:  cur.offset,
		// n.snapshot is replaced, never modified, so the chunk can alias it.
		Data: n.snapshot[cur.offset:end:end],
		Done: end == uint64(len(n.snapshot)),
	}
	n.snapSend[peer] = cur
	n.mu.Unlock()

	// A chunk is bounded in size, but give it more time than a heartbeat.
	sent := time.Now()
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
	n.ack(peer, seq, sent)
	if !reply.Installed {
		// Resume wherever the follower says it is; a stale or bogus offset
		// is caught by the bounds check on the next send.
		if c := n.snapSend[peer]; c.index == index {
			n.snapSend[peer] = snapshotCursor{index: index, offset: reply.NextOffset}
		}
		return true
	}
	delete(n.snapSend, peer)
	if index > n.matchIndex[peer] {
		n.matchIndex[peer] = index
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
		// We already have everything the snapshot covers; tell the leader
		// to stop streaming it.
		n.incoming = nil
		reply.Installed = true
		return reply
	}

	if !n.incoming.matches(args) {
		if args.Offset != 0 {
			n.incoming = nil
			return reply // NextOffset 0: the leader restarts this snapshot
		}
		n.incoming = &incomingSnapshot{
			term: args.Term, leader: args.LeaderID,
			index: args.LastIncludedIndex, snapTm: args.LastIncludedTerm,
		}
	}
	in := n.incoming
	chunk, have := args.Data, uint64(in.buf.Len())
	switch {
	case args.Offset > have:
		reply.NextOffset = have // a gap: ask for what we are missing
		return reply
	case args.Offset < have:
		// A duplicate of bytes we already hold (its reply was lost): keep
		// only the part past what we have, if any.
		chunk = chunk[min(have-args.Offset, uint64(len(chunk))):]
	}
	in.buf.Write(chunk)
	reply.NextOffset = uint64(in.buf.Len())
	if !args.Done {
		return reply
	}
	if end := args.Offset + uint64(len(args.Data)); end != reply.NextOffset {
		// We hold more bytes than the snapshot has: the buffer is not this
		// snapshot. Drop it and have the leader start over.
		n.incoming = nil
		reply.NextOffset = 0
		return reply
	}

	data := bytes.Clone(in.buf.Bytes())
	n.incoming = nil
	n.installSnapshot(args.LastIncludedIndex, args.LastIncludedTerm, args.Members, data)
	reply.Installed = true
	return reply
}

// installSnapshot replaces the log prefix through index with a received
// snapshot and hands it to the state machine. Caller holds mu.
func (n *Node) installSnapshot(index, term uint64, members []Member, data []byte) {
	n.compact(index, term)
	n.snapshot = data
	if members != nil {
		n.snapMembers = members
	}
	n.reloadConfig()
	n.commitIndex = index
	n.notifyProgress()
	n.persistSnapshot()
	if n.lastApplied < index {
		n.pendingSnapshot = &ApplyMsg{
			IsSnapshot: true, Snapshot: data,
			SnapshotIndex: index, SnapshotTerm: term,
		}
		n.applyCond.Broadcast()
	}
	n.log.Debug("installed snapshot", "index", index)
}
