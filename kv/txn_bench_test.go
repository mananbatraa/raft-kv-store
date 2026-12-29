package kv_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/mananbatraa/raft-kv-store/kv"
)

func benchmarkTxn(b *testing.B, txn kv.Txn) {
	srv := benchCluster(b, 0)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := srv.Txn(context.Background(), kv.TxnRequest{Txn: txn}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkTxnPut8 writes 8 keys in one transaction (compare BenchmarkPut).
func BenchmarkTxnPut8(b *testing.B) {
	var txn kv.Txn
	for i := range 8 {
		txn.Then = append(txn.Then, kv.TxnOp{Op: kv.TxnPut, Key: fmt.Sprint("k", i), Value: "value"})
	}
	benchmarkTxn(b, txn)
}

// BenchmarkTxnGet8 reads 8 keys as one snapshot (compare
// BenchmarkGetReadIndex).
func BenchmarkTxnGet8(b *testing.B) {
	var txn kv.Txn
	for i := range 8 {
		txn.Then = append(txn.Then, kv.TxnOp{Op: kv.TxnGet, Key: fmt.Sprint("k", i)})
	}
	benchmarkTxn(b, txn)
}
