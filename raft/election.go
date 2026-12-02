package raft

import (
	"context"
	"time"
)

// preVote starts a pre-vote round: the node asks whether peers would vote for
// it in term+1 without incrementing its own term. Only if a quorum agrees does
// it start a real election. This stops a node that was partitioned away (and
// kept timing out) from forcing a healthy leader to step down when it
// rejoins. Caller holds mu.
func (n *Node) preVote() {
	n.role = PreCandidate
	n.leaderID = ""
	n.resetElectionTimer()
	if n.quorum() == 1 {
		n.campaign()
		return
	}
	term := n.currentTerm
	args := &RequestVoteArgs{
		Term: term + 1, CandidateID: n.id,
		LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm(), PreVote: true,
	}
	n.log.Debug("starting pre-vote", "term", term+1)
	n.gatherVotes(args, func() bool {
		// Still pre-campaigning in the same term?
		return n.role == PreCandidate && n.currentTerm == term
	}, n.campaign)
}

// campaign starts a real election in a new term. Caller holds mu.
func (n *Node) campaign() {
	n.campaigns++
	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.id
	n.leaderID = ""
	n.persistHardState()
	n.resetElectionTimer()
	n.log.Debug("starting election", "term", n.currentTerm)
	if n.quorum() == 1 {
		n.becomeLeader()
		return
	}
	term := n.currentTerm
	args := &RequestVoteArgs{
		Term: term, CandidateID: n.id,
		LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm(),
	}
	n.gatherVotes(args, func() bool {
		return n.role == Candidate && n.currentTerm == term
	}, n.becomeLeader)
}

// gatherVotes sends args to every peer and calls won (with mu held) once a
// quorum, counting this node, has granted while stillValid holds.
func (n *Node) gatherVotes(args *RequestVoteArgs, stillValid func() bool, won func()) {
	votes := 1
	done := false
	for _, m := range n.members {
		if m.ID == n.id {
			continue
		}
		go func(peer string) {
			ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
			defer cancel()
			reply, err := n.cfg.Transport.RequestVote(ctx, peer, args)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.stopped {
				return
			}
			if reply.Term > n.currentTerm {
				// A pre-vote is denied with the receiver's term; a higher
				// term means we are behind regardless of vote type.
				n.becomeFollower(reply.Term)
				n.resetElectionTimer()
				return
			}
			if done || !reply.VoteGranted || !stillValid() {
				return
			}
			votes++
			if votes >= n.quorum() {
				done = true
				won()
			}
		}(m.ID)
	}
}

// isUpToDate reports whether a candidate's log is at least as up-to-date as
// ours (§5.4.1). Caller holds mu.
func (n *Node) isUpToDate(lastIndex, lastTerm uint64) bool {
	if lastTerm != n.lastTerm() {
		return lastTerm > n.lastTerm()
	}
	return lastIndex >= n.lastIndex()
}

// HandleRequestVote implements Handler.
func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply := &RequestVoteReply{Term: n.currentTerm}
	if n.stopped {
		return reply
	}

	if args.PreVote {
		// Grant only if a real election could succeed: the candidate's term
		// would be new, its log is current, and we have not heard from a
		// live leader within the minimum election timeout.
		if args.Term <= n.currentTerm {
			return reply
		}
		if n.role == Leader ||
			(n.leaderID != "" && time.Since(n.lastLeaderContact) < n.cfg.ElectionTimeout) {
			return reply
		}
		reply.VoteGranted = n.isUpToDate(args.LastLogIndex, args.LastLogTerm)
		return reply
	}

	if args.Term < n.currentTerm {
		return reply
	}
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
		reply.Term = n.currentTerm
	}
	if (n.votedFor == "" || n.votedFor == args.CandidateID) &&
		n.isUpToDate(args.LastLogIndex, args.LastLogTerm) {
		n.votedFor = args.CandidateID
		n.persistHardState()
		n.resetElectionTimer()
		reply.VoteGranted = true
	}
	return reply
}
