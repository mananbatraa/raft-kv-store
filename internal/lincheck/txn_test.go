package lincheck

import (
	"testing"

	"github.com/anishathalye/porcupine"
)

// The model must reject what a non-atomic store would do.
func TestTxnModel(t *testing.T) {
	op := func(client int, in TxnInput, out TxnOutput, call, ret int64) porcupine.Operation {
		return porcupine.Operation{ClientId: client, Input: in, Output: out, Call: call, Return: ret}
	}
	write := op(0, TxnInput{Write: map[int]string{0: "x", 1: "x"}}, TxnOutput{Succeeded: true, Values: Vector{"x", "x"}}, 0, 10)
	read := func(v Vector, call, ret int64) porcupine.Operation {
		return op(1, TxnInput{}, TxnOutput{Succeeded: true, Values: v}, call, ret)
	}
	swap := func(client int, to string) porcupine.Operation {
		return op(client, TxnInput{Expect: map[int]string{0: ""}, Write: map[int]string{0: to}},
			TxnOutput{Succeeded: true, Values: Vector{to}}, 0, 10)
	}
	for name, tc := range map[string]struct {
		ops  []porcupine.Operation
		want bool
	}{
		"before":      {[]porcupine.Operation{write, read(Vector{}, 1, 5)}, true},
		"after":       {[]porcupine.Operation{write, read(Vector{"x", "x"}, 1, 5)}, true},
		"torn":        {[]porcupine.Operation{write, read(Vector{"x", ""}, 1, 5)}, false},
		"stale":       {[]porcupine.Operation{write, read(Vector{}, 11, 12)}, false},
		"lost update": {[]porcupine.Operation{swap(0, "a"), swap(1, "b")}, false},
	} {
		if got := porcupine.CheckOperations(TxnModel, tc.ops); got != tc.want {
			t.Errorf("%s: linearizable = %v, want %v", name, got, tc.want)
		}
	}
}
