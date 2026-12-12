package kv_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/kv"
)

// benchCluster starts a reliable in-memory 3-node cluster (no network delay)
// and returns its leader, so benchmarks measure consensus and state-machine
// overhead rather than the network.
func benchCluster(b *testing.B, maxRaft int) *kv.Server {
	b.Helper()
	c := newKVCluster(b, 3, true, maxRaft)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range c.ids {
			if srv := c.server(id); srv != nil {
				if _, ok := srv.Node().State(); ok {
					// Wait for the no-op to commit so ReadIndex is ready.
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					_, err := srv.Get(ctx, "warmup", kv.ReadIndex)
					cancel()
					if err == nil {
						return srv
					}
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	b.Fatal("no leader")
	return nil
}

func BenchmarkPut(b *testing.B) {
	leader := benchCluster(b, 64<<10)
	var clientSeq atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := fmt.Sprintf("bench-%d", clientSeq.Add(1))
		var seq uint64
		for pb.Next() {
			seq++
			_, err := leader.Propose(context.Background(), kv.Command{
				Kind: kv.OpPut, Key: fmt.Sprintf("k%d", seq%1000), Value: "0123456789",
				ClientID: id, Seq: seq,
			})
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func benchmarkGet(b *testing.B, mode kv.ReadMode) {
	leader := benchCluster(b, 64<<10)
	if _, err := leader.Propose(context.Background(), kv.Command{Kind: kv.OpPut, Key: "k", Value: "v"}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := leader.Get(context.Background(), "k", mode); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkGetFollower serves linearizable reads on a follower, which
// asks the leader for a read index (one RPC per batch of concurrent reads).
func BenchmarkGetFollower(b *testing.B) { benchmarkFollowerGet(b, kv.ReadFollower) }

// BenchmarkGetFollowerLease is the same with the leader answering from its
// lease.
func BenchmarkGetFollowerLease(b *testing.B) { benchmarkFollowerGet(b, kv.ReadFollowerLease) }

func benchmarkFollowerGet(b *testing.B, mode kv.ReadMode) {
	c := newKVCluster(b, 3, true, 64<<10)
	var leader, follower *kv.Server
	deadline := time.Now().Add(5 * time.Second)
	for leader == nil && time.Now().Before(deadline) {
		for _, id := range c.ids {
			if _, ok := c.server(id).Node().State(); ok {
				leader = c.server(id)
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leader == nil {
		b.Fatal("no leader")
	}
	for _, id := range c.ids {
		if c.server(id) != leader {
			follower = c.server(id)
			break
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err := leader.Propose(ctx, kv.Command{Kind: kv.OpPut, Key: "k", Value: "v"})
	if err == nil {
		_, err = follower.Get(ctx, "k", mode)
	}
	cancel()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := follower.Get(context.Background(), "k", mode); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkGetReadIndex(b *testing.B) { benchmarkGet(b, kv.ReadIndex) }
func BenchmarkGetReadLog(b *testing.B)   { benchmarkGet(b, kv.ReadLog) }
func BenchmarkGetStale(b *testing.B)     { benchmarkGet(b, kv.ReadStale) }
func BenchmarkGetLease(b *testing.B)     { benchmarkGet(b, kv.ReadLease) }
