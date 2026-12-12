// Package simnet is an in-process network for testing Raft clusters under
// faults. It can disconnect nodes, split the cluster into partitions, drop
// requests and replies, add random delay (which reorders concurrent RPCs) and
// add long delays. Fault decisions come from a seeded PRNG, so a failing
// test logs a seed that can be replayed to reproduce the same fault
// schedule (goroutine scheduling still adds some nondeterminism).
//
// Every request and reply is round-tripped through encoding/gob, so nodes
// never share memory, exactly as over a real network.
package simnet

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mananbatraa/raft-kv-store/raft"
)

// ErrUnreachable is returned for RPCs that the network lost.
var ErrUnreachable = errors.New("simnet: unreachable")

// Network is a simulated network connecting raft.Handlers.
type Network struct {
	mu        sync.Mutex
	rng       *rand.Rand
	handlers  map[string]raft.Handler
	enabled   map[string]bool
	partition map[string]int // node -> group; nil means fully connected

	reliable    bool
	dropRate    float64
	maxDelay    time.Duration
	longReorder bool
	longDelays  bool

	rpcs  atomic.Int64
	bytes atomic.Int64
}

// New returns a reliable, fully connected network seeded with seed.
func New(seed int64) *Network {
	return &Network{
		rng:      rand.New(rand.NewSource(seed)), //nolint:gosec // test fault injection
		handlers: make(map[string]raft.Handler),
		enabled:  make(map[string]bool),
		reliable: true,
		dropRate: 0.1,
		maxDelay: 27 * time.Millisecond,
	}
}

// Register attaches handler as node id and connects it.
func (n *Network) Register(id string, h raft.Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
	n.enabled[id] = true
}

// Connect re-enables all traffic to and from id.
func (n *Network) Connect(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.enabled[id] = true
}

// Disconnect drops all traffic to and from id.
func (n *Network) Disconnect(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.enabled[id] = false
}

// Partition splits the cluster: nodes can only talk within their group.
// Nodes not listed in any group are isolated.
func (n *Network) Partition(groups ...[]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.partition = make(map[string]int)
	for g, members := range groups {
		for _, id := range members {
			n.partition[id] = g + 1
		}
	}
}

// Heal removes any partition (disconnected nodes stay disconnected).
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.partition = nil
}

// SetReliable toggles random drops and delays. With reliable=false each
// request and each reply is dropped with probability DropRate and every RPC
// is delayed by up to 27ms.
func (n *Network) SetReliable(reliable bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reliable = reliable
}

// SetDropRate sets the per-message drop probability used when unreliable.
func (n *Network) SetDropRate(p float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate = p
}

// SetLongReordering makes some replies arrive much later than others.
func (n *Network) SetLongReordering(on bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.longReorder = on
}

// SetLongDelays makes RPCs to unreachable nodes hang until their deadline
// instead of failing fast, like a real network black hole.
func (n *Network) SetLongDelays(on bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.longDelays = on
}

// RPCCount is the number of RPCs attempted so far.
func (n *Network) RPCCount() int64 { return n.rpcs.Load() }

// Bytes is the number of request and reply bytes delivered so far.
func (n *Network) Bytes() int64 { return n.bytes.Load() }

// connected reports whether from and to can exchange messages. Caller holds mu.
func (n *Network) connected(from, to string) bool {
	if !n.enabled[from] || !n.enabled[to] || n.handlers[to] == nil {
		return false
	}
	if n.partition != nil && n.partition[from] != n.partition[to] {
		return false
	}
	return n.partition == nil || n.partition[from] != 0
}

type plan struct {
	ok          bool
	handler     raft.Handler
	delay       time.Duration
	dropRequest bool
	dropReply   bool
	replyDelay  time.Duration
	failDelay   time.Duration
	longDelays  bool
}

func (n *Network) plan(from, to string) plan {
	n.mu.Lock()
	defer n.mu.Unlock()
	p := plan{ok: n.connected(from, to), handler: n.handlers[to], longDelays: n.longDelays}
	if !p.ok {
		p.failDelay = time.Duration(n.rng.Int63n(int64(10 * time.Millisecond)))
		return p
	}
	if !n.reliable {
		p.delay = time.Duration(n.rng.Int63n(int64(n.maxDelay)))
		p.dropRequest = n.rng.Float64() < n.dropRate
		p.dropReply = n.rng.Float64() < n.dropRate
	}
	if n.longReorder && n.rng.Intn(10) < 3 {
		p.replyDelay = 50*time.Millisecond + time.Duration(n.rng.Int63n(int64(500*time.Millisecond)))
	}
	return p
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func roundTrip[T any](n *Network, in *T) (*T, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(in); err != nil {
		return nil, fmt.Errorf("simnet: encode: %w", err)
	}
	n.bytes.Add(int64(buf.Len()))
	out := new(T)
	if err := gob.NewDecoder(&buf).Decode(out); err != nil {
		return nil, fmt.Errorf("simnet: decode: %w", err)
	}
	return out, nil
}

func call[A, R any](ctx context.Context, n *Network, from, to string, args *A,
	invoke func(raft.Handler, *A) *R) (*R, error) {
	n.rpcs.Add(1)
	p := n.plan(from, to)
	if !p.ok {
		if p.longDelays {
			<-ctx.Done()
			return nil, ErrUnreachable
		}
		_ = sleep(ctx, p.failDelay)
		return nil, ErrUnreachable
	}
	if err := sleep(ctx, p.delay); err != nil {
		return nil, err
	}
	if p.dropRequest {
		return nil, ErrUnreachable
	}
	argsCopy, err := roundTrip(n, args)
	if err != nil {
		return nil, err
	}
	reply := invoke(p.handler, argsCopy)

	n.mu.Lock()
	stillConnected := n.connected(from, to)
	n.mu.Unlock()
	if !stillConnected || p.dropReply {
		return nil, ErrUnreachable
	}
	if err := sleep(ctx, p.replyDelay); err != nil {
		return nil, err
	}
	return roundTrip(n, reply)
}

// Transport returns a raft.Transport that sends RPCs as node from.
func (n *Network) Transport(from string) raft.Transport { return &transport{net: n, from: from} }

type transport struct {
	net  *Network
	from string
}

func (t *transport) RequestVote(ctx context.Context, peer string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return call(ctx, t.net, t.from, peer, args, raft.Handler.HandleRequestVote)
}

func (t *transport) AppendEntries(ctx context.Context, peer string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return call(ctx, t.net, t.from, peer, args, raft.Handler.HandleAppendEntries)
}

func (t *transport) InstallSnapshot(ctx context.Context, peer string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	return call(ctx, t.net, t.from, peer, args, raft.Handler.HandleInstallSnapshot)
}

func (t *transport) TimeoutNow(ctx context.Context, peer string, args *raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error) {
	return call(ctx, t.net, t.from, peer, args, raft.Handler.HandleTimeoutNow)
}

func (t *transport) ReadIndex(ctx context.Context, peer string, args *raft.ReadIndexArgs) (*raft.ReadIndexReply, error) {
	return call(ctx, t.net, t.from, peer, args, raft.Handler.HandleReadIndex)
}
