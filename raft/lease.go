package raft

import (
	"context"
	"slices"
	"time"
)

// Leader leases (Raft thesis §6.4.1).
//
// ReadIndex costs every read a heartbeat round to a quorum. A lease lets
// the leader skip that round: once a quorum has acknowledged a heartbeat
// sent at time t, no other server can become leader before t plus an
// election timeout, because every server that acknowledged it refuses to
// help elect anyone else for an election timeout after hearing from the
// leader (see leaderSticky), and any election needs one of them. Until
// then the leader's commit index is up to date and it can answer reads
// from local state.
//
// The guarantee rests on clocks, so the lease is shortened by
// Config.MaxClockDrift. Each server measures intervals on its own monotonic
// clock, so only clock *rate* differences matter, not wall-clock offsets.
// Three more rules keep it safe:
//
//   - the lease starts at the send time of the acknowledged RPC, never the
//     reply time;
//   - a restarted server withholds votes for an election timeout, since it
//     may have acknowledged the leader just before crashing;
//   - leadership transfer (TimeoutNow) lets the target bypass stickiness,
//     so a leader that sends TimeoutNow gives up its lease for the term.

// leaseDuration is how long a quorum acknowledgement keeps the lease. The
// leader's clock may run fast relative to a voter's, so take the drift off.
func (n *Node) leaseDuration() time.Duration {
	return time.Duration(float64(n.cfg.ElectionTimeout) * (1 - n.cfg.MaxClockDrift))
}

// leaseExpiry returns when the leader's lease ends: the send time of the
// latest RPC acknowledged by a quorum of voters (this node counts as now)
// plus leaseDuration. The zero time means there is no lease. Caller holds
// mu.
func (n *Node) leaseExpiry(now time.Time) time.Time {
	if n.role != Leader || n.leaseRevokedTerm == n.currentTerm || n.transferTarget != "" {
		return time.Time{}
	}
	sent := make([]time.Time, 0, len(n.members))
	for _, m := range n.members {
		if m.ID == n.id {
			sent = append(sent, now)
		} else {
			sent = append(sent, n.ackSent[m.ID]) // zero if no ack this term
		}
	}
	if len(sent) == 0 {
		return time.Time{}
	}
	// Newest first: the quorum-th newest acknowledgement is the latest time
	// a whole quorum had heard from us.
	slices.SortFunc(sent, func(a, b time.Time) int { return b.Compare(a) })
	start := sent[n.quorum()-1]
	if start.IsZero() {
		return time.Time{}
	}
	return start.Add(n.leaseDuration())
}

// LeaseRead returns a read index like ReadIndex, but while the leader holds
// a valid lease it answers from local state without contacting any peer.
// Otherwise (no lease yet in this term, lease expired, or a leadership
// transfer in progress) it falls back to ReadIndex, whose quorum round also
// renews the lease.
//
// Lease reads are linearizable only if clock rates differ by less than
// Config.MaxClockDrift and every server uses the same ElectionTimeout;
// ReadIndex makes no timing assumption.
func (n *Node) LeaseRead(ctx context.Context) (uint64, error) {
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
	now := time.Now()
	// The commit index is only known to be current once the leader has
	// committed an entry in its own term (its no-op).
	if n.termAt(n.commitIndex) == n.currentTerm && now.Before(n.leaseExpiry(now)) {
		n.leaseReads++
		index := n.commitIndex
		n.mu.Unlock()
		return index, nil
	}
	n.leaseFallbacks++
	n.mu.Unlock()
	return n.ReadIndex(ctx)
}

// LeaseRemaining reports how much of the leader's lease is left; zero when
// this node is not leader or holds no lease. For tests and monitoring.
func (n *Node) LeaseRemaining() time.Duration {
	n.mu.Lock()
	defer n.mu.Unlock()
	now := time.Now()
	return max(n.leaseExpiry(now).Sub(now), 0)
}
