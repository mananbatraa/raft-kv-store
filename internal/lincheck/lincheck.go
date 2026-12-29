// Package lincheck records concurrent KV histories and checks them for
// linearizability with porcupine, Jepsen-style.
package lincheck

import (
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
)

// Op names an operation in a history.
type Op string

// Operations understood by the model.
const (
	Get    Op = "get"
	Put    Op = "put"
	Append Op = "append"
	Delete Op = "delete"
)

// Input is an operation's invocation.
type Input struct {
	Op    Op
	Key   string
	Value string
}

// Output is an operation's response. Unknown marks an operation whose
// outcome the client never learned (it timed out): it may or may not have
// taken effect.
type Output struct {
	Value   string
	Found   bool
	Unknown bool
}

type state struct {
	value  string
	exists bool
}

// Model is the porcupine model of a single-register-per-key KV store.
var Model = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := make(map[string][]porcupine.Operation)
		for _, op := range history {
			k := op.Input.(Input).Key
			byKey[k] = append(byKey[k], op)
		}
		keys := make([]string, 0, len(byKey))
		for k := range byKey {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() any { return state{} },
	Step: func(st, in, out any) (bool, any) {
		s, i, o := st.(state), in.(Input), out.(Output)
		switch i.Op {
		case Get:
			return o.Found == s.exists && o.Value == s.value, s
		case Put:
			return true, state{value: i.Value, exists: true}
		case Append:
			next := state{value: s.value + i.Value, exists: true}
			return o.Unknown || o.Value == next.value, next
		case Delete:
			return true, state{}
		}
		return false, s
	},
	Equal: func(a, b any) bool { return a.(state) == b.(state) },
	DescribeOperation: func(in, out any) string {
		i, o := in.(Input), out.(Output)
		if o.Unknown {
			return fmt.Sprintf("%s(%q, %q) -> ?", i.Op, i.Key, i.Value)
		}
		switch i.Op {
		case Get:
			return fmt.Sprintf("get(%q) -> %q found=%v", i.Key, o.Value, o.Found)
		case Append:
			return fmt.Sprintf("append(%q, %q) -> %q", i.Key, i.Value, o.Value)
		default:
			return fmt.Sprintf("%s(%q, %q)", i.Op, i.Key, i.Value)
		}
	},
	DescribeState: func(st any) string {
		s := st.(state)
		if !s.exists {
			return "<absent>"
		}
		return fmt.Sprintf("%q", s.value)
	},
}

// Recorder collects a concurrent history. Safe for concurrent use.
type Recorder struct {
	mu    sync.Mutex
	start time.Time
	ops   []porcupine.Operation
}

// NewRecorder starts a new history.
func NewRecorder() *Recorder { return &Recorder{start: time.Now()} }

// Now returns a timestamp for Call/Return.
func (r *Recorder) Now() int64 { return time.Since(r.start).Nanoseconds() }

// Record adds a completed operation.
func (r *Recorder) Record(client int, in Input, out Output, call, ret int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ops = append(r.ops, porcupine.Operation{ClientId: client, Input: in, Output: out, Call: call, Return: ret})
}

// RecordUnknown adds a write whose outcome is unknown. It is treated as
// possibly taking effect at any point after its call. Reads with unknown
// outcomes carry no information and should simply not be recorded.
func (r *Recorder) RecordUnknown(client int, in Input, call int64) {
	r.Record(client, in, Output{Unknown: true}, call, Never)
}

// Never is the return time of an operation whose outcome is unknown.
const Never = math.MaxInt64

// RecordTxn adds a multi-key operation. A history holds either these or
// single-key operations, not both.
func (r *Recorder) RecordTxn(client int, in TxnInput, out TxnOutput, call, ret int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ops = append(r.ops, porcupine.Operation{ClientId: client, Input: in, Output: out, Call: call, Return: ret})
}

// CheckTxns verifies a history of multi-key operations.
func (r *Recorder) CheckTxns(timeout time.Duration) porcupine.CheckResult {
	r.mu.Lock()
	defer r.mu.Unlock()
	return porcupine.CheckOperationsTimeout(TxnModel, r.ops, timeout)
}

// Len is the number of recorded operations.
func (r *Recorder) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.ops)
}

// Check verifies linearizability. It returns porcupine.Unknown if the check
// times out.
func (r *Recorder) Check(timeout time.Duration) (porcupine.CheckResult, porcupine.LinearizationInfo) {
	r.mu.Lock()
	ops := append([]porcupine.Operation(nil), r.ops...)
	r.mu.Unlock()
	return porcupine.CheckOperationsVerbose(Model, ops, timeout)
}

// Visualize writes porcupine's HTML visualisation of a check to path.
func Visualize(info porcupine.LinearizationInfo, path string) error {
	return porcupine.VisualizePath(Model, info, path)
}
