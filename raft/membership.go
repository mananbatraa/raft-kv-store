package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Cluster membership changes, one server at a time (Raft thesis §4.1).
//
// A configuration is the list of voting members. It is stored in the log as
// an EntryConfig entry and takes effect on every node as soon as the entry
// is appended, committed or not. Because two consecutive configurations
// differ by one server, any majority of the old one overlaps any majority of
// the new one, so no joint consensus is needed. Safety rests on three rules:
//
//   - at most one configuration change is uncommitted at any time;
//   - a leader changes the configuration only after it has committed an
//     entry in its own term (the fix for the single-server change bug that
//     Ongaro described on raft-dev in 2015);
//   - a leader that removes itself keeps managing the cluster without
//     counting itself, and steps down once the change commits.
//
// A new server first catches up as a non-voting learner (§4.2.1): the leader
// replicates to it in rounds, and adds it only once a round finishes within
// an election timeout, so adding a slow or empty server cannot stall commits.

// Errors returned by membership changes.
var (
	// ErrConfigChangeInProgress means another change is still uncommitted
	// or catching up, or this leader has not yet committed an entry in its
	// term. Retry shortly.
	ErrConfigChangeInProgress = errors.New("raft: configuration change in progress")
	// ErrConfigChangeLost means the change was overwritten by a new leader
	// before it committed. It did not take effect; retry it.
	ErrConfigChangeLost = errors.New("raft: configuration change lost to a leader change")
	// ErrCatchUpTimeout means a new server did not catch up with the leader
	// within the configured number of rounds.
	ErrCatchUpTimeout = errors.New("raft: new server did not catch up")
	// ErrInvalidMember is returned for an empty ID or removing the last
	// member.
	ErrInvalidMember = errors.New("raft: invalid membership change")
)

// Member is a voting member of the cluster. Addr is opaque to Raft: it is
// handed to transports that implement PeerAddressSetter, so a server added
// at runtime can be reached without restarting the cluster.
type Member struct {
	ID   string `json:"id"`
	Addr string `json:"addr,omitempty"`
}

// PeerAddressSetter is implemented by transports that can learn peer
// addresses at runtime. The node calls it whenever its configuration
// introduces a member or learner with a non-empty Addr.
type PeerAddressSetter interface {
	SetPeerAddr(id, addr string)
}

// Members returns the current configuration (the latest in the log).
func (n *Node) Members() []Member {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.members)
}

// AddMember adds a voting member. The server must already be running (with
// Config.Join set) and reachable through the transport. AddMember first
// brings its log up to date as a learner, then appends the configuration
// change and waits for it to commit. Adding an existing member is a no-op.
func (n *Node) AddMember(ctx context.Context, m Member) error {
	if m.ID == "" {
		return fmt.Errorf("%w: empty member ID", ErrInvalidMember)
	}
	n.mu.Lock()
	if err := n.canChangeConfig(); err != nil {
		n.mu.Unlock()
		return err
	}
	if n.isVoter(m.ID) {
		n.mu.Unlock()
		return nil
	}
	n.learners[m.ID] = m
	n.updatePeers()
	n.mu.Unlock()

	added := false
	defer func() {
		if !added {
			n.mu.Lock()
			if _, ok := n.learners[m.ID]; ok {
				delete(n.learners, m.ID)
				n.updatePeers()
			}
			n.mu.Unlock()
		}
	}()
	if err := n.catchUp(ctx, m.ID); err != nil {
		return err
	}

	n.mu.Lock()
	if n.role != Leader {
		leader := n.leaderID
		n.mu.Unlock()
		return &NotLeaderError{LeaderID: leader}
	}
	if n.configIndex > n.commitIndex {
		n.mu.Unlock()
		return ErrConfigChangeInProgress
	}
	if n.transferTarget != "" {
		n.mu.Unlock()
		return ErrTransferInProgress
	}
	delete(n.learners, m.ID)
	added = true
	index, term := n.appendConfig(append(slices.Clone(n.members), m))
	n.mu.Unlock()
	return n.waitCommitted(ctx, index, term)
}

// RemoveMember removes a voting member and waits for the change to commit.
// A leader may remove itself: it steps down once the change commits and the
// remaining members elect a new leader. Removing a non-member is a no-op.
func (n *Node) RemoveMember(ctx context.Context, id string) error {
	n.mu.Lock()
	if err := n.canChangeConfig(); err != nil {
		n.mu.Unlock()
		return err
	}
	if !n.isVoter(id) {
		n.mu.Unlock()
		return nil
	}
	if len(n.members) == 1 {
		n.mu.Unlock()
		return fmt.Errorf("%w: cannot remove the last member", ErrInvalidMember)
	}
	members := slices.DeleteFunc(slices.Clone(n.members), func(m Member) bool { return m.ID == id })
	index, term := n.appendConfig(members)
	n.mu.Unlock()
	return n.waitCommitted(ctx, index, term)
}

// canChangeConfig checks the preconditions for a change. Caller holds mu.
func (n *Node) canChangeConfig() error {
	if n.stopped {
		return ErrStopped
	}
	if n.role != Leader {
		return &NotLeaderError{LeaderID: n.leaderID}
	}
	if n.transferTarget != "" {
		return ErrTransferInProgress
	}
	if n.configIndex > n.commitIndex || len(n.learners) > 0 || n.termAt(n.commitIndex) != n.currentTerm {
		return ErrConfigChangeInProgress
	}
	return nil
}

// appendConfig appends a configuration entry, which takes effect at once.
// Caller holds mu.
func (n *Node) appendConfig(members []Member) (index, term uint64) {
	data, err := json.Marshal(members)
	if err != nil {
		panic(fmt.Sprintf("raft: encode configuration: %v", err))
	}
	e := n.appendLocal(EntryConfig, data)
	n.setConfig(members, e.Index)
	n.log.Info("configuration change appended", "index", e.Index, "members", memberIDs(members))
	return e.Index, e.Term
}

// catchUp replicates to a learner in rounds until a round (bringing it up to
// the leader's last index at the round's start) completes within an
// election timeout.
func (n *Node) catchUp(ctx context.Context, id string) error {
	rounds := n.cfg.CatchUpRounds
	for range rounds {
		n.mu.Lock()
		if n.role != Leader {
			leader := n.leaderID
			n.mu.Unlock()
			return &NotLeaderError{LeaderID: leader}
		}
		target := n.lastIndex()
		if ch, ok := n.triggers[id]; ok {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
		n.mu.Unlock()

		start := time.Now()
		err := n.waitFor(ctx, func() (bool, error) {
			if n.role != Leader {
				return true, &NotLeaderError{LeaderID: n.leaderID}
			}
			return n.matchIndex[id] >= target, nil
		})
		if err != nil {
			return err
		}
		if time.Since(start) < n.cfg.ElectionTimeout {
			return nil
		}
	}
	return fmt.Errorf("%w after %d rounds", ErrCatchUpTimeout, rounds)
}

// waitCommitted waits until index commits and reports whether the entry
// there is the one appended in term.
func (n *Node) waitCommitted(ctx context.Context, index, term uint64) error {
	return n.waitFor(ctx, func() (bool, error) {
		if n.commitIndex < index {
			return false, nil
		}
		if index > n.firstIndex() && n.termAt(index) != term {
			return true, ErrConfigChangeLost
		}
		return true, nil
	})
}

// waitFor blocks until cond (called with mu held) reports done, re-checking
// whenever the node makes progress.
func (n *Node) waitFor(ctx context.Context, cond func() (bool, error)) error {
	for {
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return ErrStopped
		}
		done, err := cond()
		ch := n.progress
		n.mu.Unlock()
		if done {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-n.ctx.Done():
			return ErrStopped
		case <-ch:
		}
	}
}

// notifyProgress wakes waitFor callers. Caller holds mu.
func (n *Node) notifyProgress() {
	close(n.progress)
	n.progress = make(chan struct{})
}

// --- configuration state (caller holds mu) ---

func (n *Node) isVoter(id string) bool {
	return slices.ContainsFunc(n.members, func(m Member) bool { return m.ID == id })
}

// quorum is the number of votes that make a majority of the configuration.
func (n *Node) quorum() int { return len(n.members)/2 + 1 }

// voterCount counts voters satisfying f, with this node counted by self.
func (n *Node) voterCount(self bool, f func(peer string) bool) int {
	count := 0
	for _, m := range n.members {
		if m.ID == n.id {
			if self {
				count++
			}
		} else if f(m.ID) {
			count++
		}
	}
	return count
}

// setConfig installs members as the current configuration, defined by the
// entry at index (0 for a bootstrap or snapshot configuration).
func (n *Node) setConfig(members []Member, index uint64) {
	n.members = slices.Clone(members)
	n.configIndex = index
	n.updatePeers()
}

// reloadConfig recomputes the configuration from the log, falling back to
// the snapshot's. Called after the log loses entries or gains config ones.
func (n *Node) reloadConfig() {
	for i := n.lastIndex(); i > n.firstIndex(); i-- {
		e := n.entries[i-n.firstIndex()]
		if e.Type != EntryConfig {
			continue
		}
		members, err := decodeMembers(e.Data)
		if err != nil {
			n.log.Error("undecodable configuration entry; ignoring", "index", i, "err", err)
			continue
		}
		if i != n.configIndex || !slices.Equal(members, n.members) {
			n.setConfig(members, i)
		}
		return
	}
	if n.configIndex != 0 || !slices.Equal(n.snapMembers, n.members) {
		n.setConfig(n.snapMembers, 0)
	}
}

// membersAt returns the configuration in effect at index, which must be at
// least firstIndex.
func (n *Node) membersAt(index uint64) []Member {
	for i := index; i > n.firstIndex(); i-- {
		if e := n.entries[i-n.firstIndex()]; e.Type == EntryConfig {
			if members, err := decodeMembers(e.Data); err == nil {
				return members
			}
		}
	}
	return slices.Clone(n.snapMembers)
}

// updatePeers reconciles replication targets (voters and learners other than
// this node) with the running replicators, and tells the transport about
// new addresses.
func (n *Node) updatePeers() {
	want := make(map[string]string)
	for _, m := range n.members {
		if m.ID != n.id {
			want[m.ID] = m.Addr
		}
	}
	for id, m := range n.learners {
		want[id] = m.Addr
	}
	setter, _ := n.cfg.Transport.(PeerAddressSetter)
	for id, addr := range want {
		if addr != "" && setter != nil {
			setter.SetPeerAddr(id, addr)
		}
		if _, ok := n.replicators[id]; ok {
			continue
		}
		if n.stopped {
			continue
		}
		ctx, cancel := context.WithCancel(n.ctx)
		n.replicators[id] = cancel
		n.triggers[id] = make(chan struct{}, 1)
		if n.role == Leader {
			n.nextIndex[id] = n.lastIndex() + 1
			n.matchIndex[id] = 0
			n.lastAck[id] = time.Now()
		}
		n.wg.Add(1)
		go n.replicator(ctx, id, n.triggers[id])
	}
	for id, cancel := range n.replicators {
		if _, ok := want[id]; ok {
			continue
		}
		cancel()
		delete(n.replicators, id)
		delete(n.triggers, id)
		delete(n.nextIndex, id)
		delete(n.matchIndex, id)
		delete(n.lastAck, id)
		delete(n.ackSent, id)
		delete(n.ackedSeq, id)
		delete(n.snapSend, id)
	}
	n.peers = n.peers[:0]
	for id := range n.replicators {
		n.peers = append(n.peers, id)
	}
	slices.Sort(n.peers)
}

func decodeMembers(data []byte) ([]Member, error) {
	var members []Member
	if err := json.Unmarshal(data, &members); err != nil {
		return nil, fmt.Errorf("decode configuration: %w", err)
	}
	return members, nil
}

func memberIDs(members []Member) []string {
	ids := make([]string, len(members))
	for i, m := range members {
		ids[i] = m.ID
	}
	return ids
}
