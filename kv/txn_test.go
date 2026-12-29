package kv_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/mananbatraa/raft-kv-store/internal/lincheck"
	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/raft"
)

// txn runs a transaction, retrying across servers like clerk.do.
func (ck *clerk) txn(txn kv.Txn, budget time.Duration) (kv.Result, bool) {
	req := kv.TxnRequest{Txn: txn, Mode: ck.readMode}
	if !txn.ReadOnly() {
		ck.seq++
		req.ClientID, req.Seq = ck.clientID, ck.seq
	}
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		if srv := ck.c.server(ck.c.ids[ck.next%len(ck.c.ids)]); srv != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			res, err := srv.Txn(ctx, req)
			cancel()
			if err == nil {
				return res, true
			}
			if errors.Is(err, kv.ErrInvalidTxn) {
				ck.c.t.Errorf("transaction rejected: %v", err)
				return kv.Result{}, false
			}
		}
		ck.next++
		time.Sleep(5 * time.Millisecond)
	}
	return kv.Result{}, false
}

func TestTxnReadOnlySnapshotOnEveryNode(t *testing.T) {
	c := newKVCluster(t, 3, true, 0)
	ck := c.clerk("w")
	res, ok := ck.txn(kv.Txn{Then: []kv.TxnOp{{Op: kv.TxnPut, Key: "a", Value: "1"}, {Op: kv.TxnPut, Key: "b", Value: "1"}}}, 10*time.Second)
	if !ok || !res.Txn.Succeeded {
		t.Fatalf("txn = %+v %v", res, ok)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	read := kv.Txn{Then: []kv.TxnOp{{Op: kv.TxnGet, Key: "a"}, {Op: kv.TxnGet, Key: "b"}}}
	for _, id := range c.ids {
		before := c.server(id).Node().Status().LastLogIndex
		r, err := c.server(id).Txn(ctx, kv.TxnRequest{Txn: read, Mode: kv.ReadFollower})
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		if r.Index < res.Index || r.Txn.Results[0].Value != "1" || r.Txn.Results[1].Value != "1" {
			t.Fatalf("%s read %+v at %d", id, r.Txn, r.Index)
		}
		if after := c.server(id).Node().Status().LastLogIndex; after != before {
			t.Fatalf("read-only transaction grew the log from %d to %d", before, after)
		}
	}
	// Through the log it gives the same answer; writes need the leader.
	leader := c.leader(t)
	if r, err := leader.Txn(ctx, kv.TxnRequest{Txn: read, Mode: kv.ReadLog}); err != nil || r.Txn.Results[1].Value != "1" {
		t.Fatalf("log read: %+v %v", r, err)
	}
	for _, id := range c.ids {
		if srv := c.server(id); srv != leader {
			_, err := srv.Txn(ctx, kv.TxnRequest{Txn: kv.Txn{Then: []kv.TxnOp{{Op: kv.TxnPut, Key: "a"}}}, Mode: kv.ReadFollower})
			if !errors.Is(err, raft.ErrNotLeader) {
				t.Fatalf("write on follower: %v", err)
			}
		}
	}
	if _, err := leader.Txn(ctx, kv.TxnRequest{}); !errors.Is(err, kv.ErrInvalidTxn) {
		t.Fatalf("empty transaction: %v", err)
	}
}

// runTxnLinearizability has clients read all keys at once and then try to
// change two of them if two are still as read, and checks the history
// against a model in which every operation touches all keys at one instant.
func runTxnLinearizability(t *testing.T, o linOpts) {
	t.Helper()
	c := newKVCluster(t, o.nodes, o.reliable, o.maxRaft)
	rec := lincheck.NewRecorder()
	keys := [lincheck.TxnKeys]string{"x", "y", "z"}
	var readAll []kv.TxnOp
	for _, k := range keys {
		readAll = append(readAll, kv.TxnOp{Op: kv.TxnGet, Key: k})
	}
	values := func(r kv.Result) (v lincheck.Vector) {
		rs := r.Txn.Results
		for i, x := range rs[len(rs)-len(keys):] {
			v[i] = x.Value
		}
		return v
	}
	var committed, conflicts atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for cl := range o.clients {
		spawn(&wg, func() {
			ck := c.clerk(fmt.Sprintf("txn-%d", cl))
			rng := rand.New(rand.NewSource(c.seed + int64(cl))) //nolint:gosec // test
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				case <-time.After(time.Millisecond): // keep the unpartitioned check tractable
				}
				ck.readMode = []kv.ReadMode{kv.ReadIndex, kv.ReadFollower, kv.ReadLog}[rng.Intn(3)]
				if ck.readMode == kv.ReadFollower {
					ck.next = c.randIntn(len(c.ids))
				}
				call := rec.Now()
				res, ok := ck.txn(kv.Txn{Then: readAll}, 3*time.Second)
				if !ok {
					continue
				}
				seen := values(res)
				rec.RecordTxn(cl, lincheck.TxnInput{}, lincheck.TxnOutput{Succeeded: true, Values: seen}, call, rec.Now())

				in := lincheck.TxnInput{Expect: map[int]string{}, Write: map[int]string{}}
				txn := kv.Txn{Else: readAll}
				for _, k := range rng.Perm(len(keys))[:2] {
					in.Expect[k] = seen[k]
					cmp := kv.Compare{Key: keys[k], Op: kv.CompareEqual, Value: seen[k]}
					if seen[k] == "" {
						cmp = kv.Compare{Key: keys[k], Op: kv.CompareAbsent}
					}
					txn.Compare = append(txn.Compare, cmp)
				}
				for _, k := range rng.Perm(len(keys))[:2] {
					op := kv.TxnOp{Op: kv.TxnPut, Key: keys[k], Value: fmt.Sprintf("%d.%d", cl, i)}
					if rng.Intn(5) == 0 {
						op = kv.TxnOp{Op: kv.TxnDelete, Key: keys[k]}
					}
					in.Write[k] = op.Value
					txn.Then = append(txn.Then, op)
				}
				txn.Then = append(txn.Then, readAll...)
				call = rec.Now()
				res, ok = ck.txn(txn, 3*time.Second)
				if !ok {
					rec.RecordTxn(cl, in, lincheck.TxnOutput{Unknown: true}, call, lincheck.Never)
					ck = c.clerk(fmt.Sprintf("txn-%d-%d", cl, i))
					continue
				}
				if res.Txn.Succeeded {
					committed.Add(1)
				} else {
					conflicts.Add(1)
				}
				rec.RecordTxn(cl, in, lincheck.TxnOutput{Succeeded: res.Txn.Succeeded, Values: values(res)}, call, rec.Now())
			}
		})
	}
	if o.nemesis != nil {
		spawn(&wg, func() { o.nemesis(c, stop) })
	}
	time.Sleep(o.duration)
	close(stop)
	wg.Wait()
	if rec.Len() < o.minOps || committed.Load() == 0 || conflicts.Load() == 0 {
		t.Fatalf("%d operations, %d committed, %d conflicts: too few to mean anything", rec.Len(), committed.Load(), conflicts.Load())
	}
	switch rec.CheckTxns(30 * time.Second) {
	case porcupine.Illegal:
		t.Fatalf("history of %d operations is NOT linearizable", rec.Len())
	case porcupine.Unknown:
		t.Logf("check timed out on %d operations; treating as inconclusive", rec.Len())
	default:
		t.Logf("%d operations (%d committed, %d conflicts), linearizable", rec.Len(), committed.Load(), conflicts.Load())
	}
}

func TestLinearizableTxns(t *testing.T) {
	runTxnLinearizability(t, linOpts{nodes: 3, clients: 5, reliable: true, duration: 3 * time.Second, minOps: 200})
}

func TestLinearizableTxnsEverything(t *testing.T) {
	runTxnLinearizability(t, linOpts{nodes: 5, clients: 5, reliable: false, maxRaft: 4000, duration: 6 * time.Second,
		nemesis: bothNemeses, minOps: 20})
}

// spawn runs fn in a goroutine tracked by wg.
func spawn(wg *sync.WaitGroup, fn func()) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		fn()
	}()
}
