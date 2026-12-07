package raft

import (
	"context"
	"fmt"
	"time"
)

// Leadership transfer (Raft thesis §3.10).
//
// The leader stops accepting proposals, brings the target's log up to date,
// and sends it TimeoutNow. The target starts an election immediately, in a
// new term and without pre-vote, and wins it because its log is as
// up-to-date as any. Leadership moves in about one round trip instead of
// the election timeout plus an election that a crash would cost.
//
// The transfer is abandoned after an election timeout (the target may be
// slow or dead), after which the old leader accepts requests again.
//
// A leader that removes itself from the configuration hands off the same
// way once the change commits, so a rolling replacement of the leader does
// not leave the cluster without one for an election timeout.

// TransferLeadership hands leadership to the voter target, or to the most
// up-to-date voter when target is empty, and waits until the target has won
// an election. It returns ErrTransferFailed if leadership did not move
// within an election timeout. Transferring to the current leader is a no-op.
func (n *Node) TransferLeadership(ctx context.Context, target string) error {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return ErrStopped
	}
	if n.role != Leader {
		leader := n.leaderID
		n.mu.Unlock()
		return &NotLeaderError{LeaderID: leader}
	}
	if n.transferTarget != "" {
		n.mu.Unlock()
		return ErrTransferInProgress
	}
	if target == "" {
		target = n.bestTransferTarget()
		if target == "" {
			n.mu.Unlock()
			return fmt.Errorf("%w: no other voter to transfer leadership to", ErrInvalidMember)
		}
	}
	if target == n.id {
		n.mu.Unlock()
		return nil
	}
	if !n.isVoter(target) {
		n.mu.Unlock()
		return fmt.Errorf("%w: %q is not a voting member", ErrInvalidMember, target)
	}
	term := n.currentTerm
	n.transferTarget = target
	n.transferDeadline = time.Now().Add(n.cfg.ElectionTimeout)
	n.transferSent = false
	n.log.Info("transferring leadership", "target", target, "term", term)
	n.maybeSendTimeoutNow()
	if ch, ok := n.triggers[target]; ok {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	n.mu.Unlock()

	err := n.waitFor(ctx, func() (bool, error) {
		switch {
		case n.leaderID == target && n.currentTerm > term:
			return true, nil
		case n.role == Leader && n.currentTerm == term && n.transferTarget == "":
			return true, fmt.Errorf("%w: %s did not take over within %v", ErrTransferFailed, target, n.cfg.ElectionTimeout)
		case n.role == Leader && n.currentTerm > term:
			return true, fmt.Errorf("%w: this node was re-elected", ErrTransferFailed)
		case n.leaderID != "" && n.leaderID != target && n.currentTerm > term:
			return true, fmt.Errorf("%w: %s won the election instead", ErrTransferFailed, n.leaderID)
		}
		return false, nil
	})
	if err != nil {
		n.mu.Lock()
		if n.transferTarget == target && n.currentTerm == term {
			n.abortTransfer("caller gave up")
		}
		n.mu.Unlock()
	}
	return err
}

// bestTransferTarget picks the voter with the longest replicated log, or ""
// when there is no other voter. Caller holds mu.
func (n *Node) bestTransferTarget() string {
	best, bestMatch := "", uint64(0)
	for _, m := range n.members {
		if m.ID == n.id {
			continue
		}
		if match := n.matchIndex[m.ID]; best == "" || match > bestMatch {
			best, bestMatch = m.ID, match
		}
	}
	return best
}

// maybeSendTimeoutNow sends TimeoutNow to the transfer target once its log
// matches ours. Called after every successful replication to the target.
// Caller holds mu.
func (n *Node) maybeSendTimeoutNow() {
	if n.transferTarget == "" || n.transferSent || n.role != Leader {
		return
	}
	if n.matchIndex[n.transferTarget] < n.lastIndex() {
		return
	}
	n.transferSent = true
	n.sendTimeoutNow(n.transferTarget)
}

// sendTimeoutNow asynchronously tells peer to campaign now. Caller holds mu.
func (n *Node) sendTimeoutNow(peer string) {
	// The target's election skips the voters' leader stickiness, so the
	// lease no longer guarantees that nobody else can win this term.
	n.leaseRevokedTerm = n.currentTerm
	args := &TimeoutNowArgs{Term: n.currentTerm, LeaderID: n.id}
	n.log.Debug("sending TimeoutNow", "peer", peer, "term", args.Term)
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
		defer cancel()
		reply, err := n.cfg.Transport.TimeoutNow(ctx, peer, args)
		if err != nil {
			return
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if !n.stopped && reply.Term > n.currentTerm {
			n.becomeFollower(reply.Term)
			n.resetElectionTimer()
		}
	}()
}

// abortTransfer gives up on a pending transfer. Caller holds mu.
func (n *Node) abortTransfer(reason string) {
	if n.transferTarget == "" {
		return
	}
	n.log.Info("leadership transfer abandoned", "target", n.transferTarget, "reason", reason)
	n.transferTarget = ""
	n.transferSent = false
	n.notifyProgress()
}

// handOff is called by a leader that has just committed its own removal: it
// asks the most up-to-date remaining voter to campaign at once. Caller
// holds mu, before stepping down.
func (n *Node) handOff() {
	target := n.bestTransferTarget()
	if target == "" || n.matchIndex[target] < n.configIndex {
		return // nobody has the configuration yet; let elections sort it out
	}
	n.sendTimeoutNow(target)
}

// HandleTimeoutNow implements Handler.
func (n *Node) HandleTimeoutNow(args *TimeoutNowArgs) *TimeoutNowReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply := &TimeoutNowReply{Term: n.currentTerm}
	if n.stopped || args.Term < n.currentTerm || n.role == Leader {
		return reply
	}
	if !n.isVoter(n.id) {
		return reply
	}
	n.acceptLeader(args.Term, args.LeaderID)
	n.log.Info("received TimeoutNow; campaigning", "from", args.LeaderID, "term", n.currentTerm)
	n.startElection(true)
	reply.Term = n.currentTerm
	return reply
}
