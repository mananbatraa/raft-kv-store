package kv

import (
	"context"
	"errors"
	"fmt"
)

// Transaction limits.
const (
	// MaxTxnOps caps each of a transaction's three lists.
	MaxTxnOps = 128
	// MaxTxnReadBytes caps the values one transaction returns. A
	// transaction that would return more has no effect.
	MaxTxnReadBytes = 4 << 20
)

// Transaction errors.
var (
	// ErrInvalidTxn means the transaction is malformed; nothing was
	// proposed.
	ErrInvalidTxn = errors.New("kv: invalid transaction")
	// ErrTxnTooLarge means the values the transaction reads add up to more
	// than MaxTxnReadBytes; it had no effect.
	ErrTxnTooLarge = fmt.Errorf("kv: transaction reads more than %d bytes", MaxTxnReadBytes)
)

// CompareOp is a condition on one key.
type CompareOp string

// Conditions. A missing key is not equal to any value, not even "".
const (
	CompareEqual    CompareOp = "equal"
	CompareNotEqual CompareOp = "not_equal"
	CompareExists   CompareOp = "exists"
	CompareAbsent   CompareOp = "absent"
)

// Compare is one condition of a transaction.
type Compare struct {
	Key string    `json:"key"`
	Op  CompareOp `json:"op"`
	// Value is the operand of equal and not_equal.
	Value string `json:"value,omitempty"`
}

// TxnOpKind is an operation inside a transaction.
type TxnOpKind string

// Operations allowed inside a transaction.
const (
	TxnGet    TxnOpKind = "get"
	TxnPut    TxnOpKind = "put"
	TxnAppend TxnOpKind = "append"
	TxnDelete TxnOpKind = "delete"
)

// TxnOp is one operation of a transaction branch.
type TxnOp struct {
	Op    TxnOpKind `json:"op"`
	Key   string    `json:"key"`
	Value string    `json:"value,omitempty"`
}

// Txn is an atomic multi-key transaction: if every condition in Compare
// holds, the operations in Then run, otherwise those in Else. It is one log
// entry, so nothing runs between the conditions and the operations, and no
// reader sees part of its writes. Operations run in order and see the
// effects of the ones before them.
type Txn struct {
	Compare []Compare `json:"compare,omitempty"`
	Then    []TxnOp   `json:"then,omitempty"`
	Else    []TxnOp   `json:"else,omitempty"`
}

// TxnOpResult is the outcome of one TxnOp.
type TxnOpResult struct {
	Op  TxnOpKind `json:"op"`
	Key string    `json:"key"`
	// Value is the key's value for get and append; put and delete leave it
	// empty.
	Value string `json:"value,omitempty"`
	// Found is false for a get or delete of a missing key.
	Found bool `json:"found"`
}

// TxnResult is the outcome of a transaction.
type TxnResult struct {
	// Succeeded reports whether every condition held (Then ran, not Else).
	Succeeded bool `json:"succeeded"`
	// Results has one entry per operation of the branch that ran.
	Results []TxnOpResult `json:"results"`
	// TooLarge marks a transaction undone for exceeding MaxTxnReadBytes.
	TooLarge bool `json:"too_large,omitempty"`
}

// Validate checks the transaction's shape; its errors wrap ErrInvalidTxn.
func (t *Txn) Validate() error {
	if t == nil || len(t.Compare)+len(t.Then)+len(t.Else) == 0 {
		return fmt.Errorf("%w: empty", ErrInvalidTxn)
	}
	if max(len(t.Compare), len(t.Then), len(t.Else)) > MaxTxnOps {
		return fmt.Errorf("%w: more than %d entries in compare, then or else", ErrInvalidTxn, MaxTxnOps)
	}
	for i, c := range t.Compare {
		switch c.Op {
		case CompareEqual, CompareNotEqual, CompareExists, CompareAbsent:
		default:
			return fmt.Errorf("%w: compare[%d]: unknown op %q (want equal, not_equal, exists or absent)", ErrInvalidTxn, i, c.Op)
		}
		if c.Key == "" {
			return fmt.Errorf("%w: compare[%d]: empty key", ErrInvalidTxn, i)
		}
	}
	for _, branch := range []struct {
		name string
		ops  []TxnOp
	}{{"then", t.Then}, {"else", t.Else}} {
		for i, op := range branch.ops {
			switch op.Op {
			case TxnGet, TxnPut, TxnAppend, TxnDelete:
			default:
				return fmt.Errorf("%w: %s[%d]: unknown op %q (want get, put, append or delete)", ErrInvalidTxn, branch.name, i, op.Op)
			}
			if op.Key == "" {
				return fmt.Errorf("%w: %s[%d]: empty key", ErrInvalidTxn, branch.name, i)
			}
		}
	}
	return nil
}

// ReadOnly reports whether neither branch can change a key.
func (t *Txn) ReadOnly() bool {
	for _, ops := range [][]TxnOp{t.Then, t.Else} {
		for _, op := range ops {
			if op.Op != TxnGet {
				return false
			}
		}
	}
	return true
}

func (s *StateMachine) holds(c Compare) bool {
	v, ok := s.data[c.Key]
	switch c.Op {
	case CompareEqual:
		return ok && v == c.Value
	case CompareNotEqual:
		return !ok || v != c.Value
	case CompareExists:
		return ok
	case CompareAbsent:
		return !ok
	}
	return false
}

// before is a key's state before a transaction first wrote it.
type before struct {
	key    string
	value  string
	exists bool
}

// executeTxn runs a transaction and returns its result with one event per
// key it changed, in order of first write. Events describe the net effect:
// watchers never see a value that no reader could have read.
func (s *StateMachine) executeTxn(t *Txn) (TxnResult, []Event) {
	ops, succeeded := t.Then, true
	for _, c := range t.Compare {
		if !s.holds(c) {
			ops, succeeded = t.Else, false
			break
		}
	}
	res := TxnResult{Succeeded: succeeded, Results: make([]TxnOpResult, 0, len(ops))}
	var undo []before
	written := make(map[string]bool)
	size := 0
	for _, op := range ops {
		cur, exists := s.data[op.Key]
		if op.Op != TxnGet && !written[op.Key] {
			written[op.Key] = true
			undo = append(undo, before{key: op.Key, value: cur, exists: exists})
		}
		r := TxnOpResult{Op: op.Op, Key: op.Key, Found: true}
		switch op.Op {
		case TxnGet:
			r.Value, r.Found = cur, exists
		case TxnPut:
			s.set(op.Key, op.Value, exists)
		case TxnAppend:
			r.Value = cur + op.Value
			s.set(op.Key, r.Value, exists)
		case TxnDelete:
			r.Found = exists
			s.remove(op.Key)
		}
		if size += len(r.Value); size > MaxTxnReadBytes {
			for _, b := range undo {
				if _, now := s.data[b.key]; b.exists {
					s.set(b.key, b.value, now)
				} else {
					s.remove(b.key)
				}
			}
			return TxnResult{TooLarge: true}, nil
		}
		res.Results = append(res.Results, r)
	}
	var events []Event
	for _, b := range undo {
		if v, ok := s.data[b.key]; ok {
			events = append(events, Event{Type: EventPut, Key: b.key, Value: v})
		} else if b.exists {
			events = append(events, Event{Type: EventDelete, Key: b.key})
		}
	}
	return res, events
}

// TxnRequest is a transaction with its client identity and read path.
type TxnRequest struct {
	Txn Txn
	// ClientID and Seq make a transaction that writes idempotent, as in
	// Command.
	ClientID string
	Seq      uint64
	// Mode is the read path of a read-only transaction. Transactions that
	// can write always go through the log.
	Mode ReadMode
}

// Txn runs a transaction atomically. One that can write is replicated like
// any other write. A read-only one needs no log entry: it is a consistent
// snapshot of its keys, served with the guarantees of Get in req.Mode (so,
// for ReadFollower, by any node).
func (s *Server) Txn(ctx context.Context, req TxnRequest) (Result, error) {
	if err := req.Txn.Validate(); err != nil {
		return Result{}, err
	}
	var res Result
	if req.Txn.ReadOnly() && req.Mode != ReadLog {
		if _, err := s.readBarrier(ctx, req.Mode); err != nil {
			return Result{}, err
		}
		s.mu.Lock()
		tr, _ := s.sm.executeTxn(&req.Txn)
		res = Result{Txn: &tr, Index: s.applied}
		s.mu.Unlock()
	} else {
		var err error
		res, err = s.Propose(ctx, Command{Kind: OpTxn, Txn: &req.Txn, ClientID: req.ClientID, Seq: req.Seq})
		if err != nil {
			return Result{}, err
		}
	}
	if res.Txn == nil { // the client reused a sequence number of another write
		return Result{}, fmt.Errorf("%w: sequence number already used by another request", ErrInvalidTxn)
	}
	if res.Txn.TooLarge {
		return Result{}, ErrTxnTooLarge
	}
	return res, nil
}
