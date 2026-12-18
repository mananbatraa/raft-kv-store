package kv

import (
	"fmt"
	"testing"
)

// BenchmarkApplyPutNewKey measures inserting a new key (map + key index).
func BenchmarkApplyPutNewKey(b *testing.B) {
	sm := NewStateMachine(0)
	keys := make([]string, b.N)
	for i := range keys {
		keys[i] = fmt.Sprintf("user/%09d", (i*7919)%b.N)
	}
	b.ResetTimer()
	for i := range b.N {
		sm.Apply(uint64(i+1), Command{Kind: OpPut, Key: keys[i], Value: "v"})
	}
}

// BenchmarkApplyOverwrite measures updating an existing key (map only).
func BenchmarkApplyOverwrite(b *testing.B) {
	sm := NewStateMachine(0)
	for i := range 100_000 {
		sm.Apply(uint64(i+1), Command{Kind: OpPut, Key: fmt.Sprintf("user/%09d", i), Value: "v"})
	}
	b.ResetTimer()
	for i := range b.N {
		sm.Apply(uint64(i+100_001), Command{Kind: OpPut, Key: fmt.Sprintf("user/%09d", i%100_000), Value: "w"})
	}
}

// BenchmarkRange100 pages 100 keys out of a 100,000-key store.
func BenchmarkRange100(b *testing.B) {
	sm := NewStateMachine(0)
	for i := range 100_000 {
		sm.Apply(uint64(i+1), Command{Kind: OpPut, Key: fmt.Sprintf("user/%09d", i), Value: "value"})
	}
	b.ResetTimer()
	for i := range b.N {
		after := fmt.Sprintf("user/%09d", (i*7919)%99_000)
		if items, _ := sm.Range("user/", after, 100, 0); len(items) != 100 {
			b.Fatalf("got %d items", len(items))
		}
	}
}
