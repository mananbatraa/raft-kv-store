package client

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"

	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/server"
)

// Txn runs an atomic multi-key transaction. Like other writes, one that can
// write is applied at most once however often it is retried. consistency
// ("" for the server's default) applies to read-only transactions, which
// skip the log.
func (c *Client) Txn(ctx context.Context, txn kv.Txn, consistency Consistency) (*server.TxnResponse, error) {
	body, err := json.Marshal(txn)
	if err != nil {
		return nil, fmt.Errorf("client: encode transaction: %w", err)
	}
	path := "/v1/txn"
	if consistency != "" {
		path += "?consistency=" + string(consistency)
	}
	r := routeFor(consistency)
	var headers map[string]string
	if !txn.ReadOnly() {
		r = routeLeader
		c.writeMu.Lock()
		defer c.writeMu.Unlock()
		c.seq++
		headers = map[string]string{
			server.HeaderClientID: c.clientID,
			server.HeaderSeq:      strconv.FormatUint(c.seq, 10),
		}
	}
	raw, err := c.doRaw(ctx, http.MethodPost, path, body, headers, r)
	if err != nil {
		return nil, err
	}
	var tr server.TxnResponse
	if err := json.Unmarshal(raw, &tr); err != nil {
		return nil, fmt.Errorf("client: decode response: %w", err)
	}
	return &tr, nil
}

// GetMany reads several keys at one point in the log: the result is a
// consistent snapshot, unlike separate Gets. Missing keys are left out.
func (c *Client) GetMany(ctx context.Context, keys []string, consistency Consistency) (map[string]string, error) {
	out := make(map[string]string, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	var txn kv.Txn
	for _, k := range keys {
		txn.Then = append(txn.Then, kv.TxnOp{Op: kv.TxnGet, Key: k})
	}
	resp, err := c.Txn(ctx, txn, consistency)
	if err != nil {
		return nil, err
	}
	for _, r := range resp.Results {
		if r.Found {
			out[r.Key] = r.Value
		}
	}
	return out, nil
}

type txValue struct {
	value string
	found bool
}

// Tx is the view of the store inside Client.Update. It is only valid during
// the call and not safe for concurrent use.
type Tx struct {
	ctx      context.Context
	c        *Client
	snapshot map[string]txValue // values learned from the last conflict
	reads    map[string]txValue
	readKeys []string
	writes   map[string]txValue // found = false: delete
	order    []string
	err      error // first failed read
}

// Get returns a key's value, including a write made earlier in this
// transaction.
func (tx *Tx) Get(key string) (value string, found bool, err error) {
	if v, ok := tx.writes[key]; ok {
		return v.value, v.found, nil
	}
	if v, ok := tx.reads[key]; ok {
		return v.value, v.found, nil
	}
	v, ok := tx.snapshot[key]
	if !ok {
		v.value, v.found, err = tx.c.Get(tx.ctx, key, Linearizable)
		if err != nil {
			if tx.err == nil {
				tx.err = err
			}
			return "", false, err
		}
	}
	tx.reads[key] = v
	tx.readKeys = append(tx.readKeys, key)
	return v.value, v.found, nil
}

// Put sets key when the transaction commits.
func (tx *Tx) Put(key, value string) { tx.write(key, txValue{value: value, found: true}) }

// Delete removes key when the transaction commits.
func (tx *Tx) Delete(key string) { tx.write(key, txValue{}) }

func (tx *Tx) write(key string, v txValue) {
	if _, ok := tx.writes[key]; !ok {
		tx.order = append(tx.order, key)
	}
	tx.writes[key] = v
}

// commitTxn builds the transaction that applies the writes if every key
// read still has the value fn saw, and otherwise reads those keys again.
func (tx *Tx) commitTxn(withWrites bool) kv.Txn {
	var t kv.Txn
	for _, k := range tx.readKeys {
		cmp := kv.Compare{Key: k, Op: kv.CompareAbsent}
		if v := tx.reads[k]; v.found {
			cmp.Op, cmp.Value = kv.CompareEqual, v.value
		}
		t.Compare = append(t.Compare, cmp)
		t.Else = append(t.Else, kv.TxnOp{Op: kv.TxnGet, Key: k})
	}
	if !withWrites {
		return t
	}
	for _, k := range tx.order {
		op := kv.TxnOp{Op: kv.TxnDelete, Key: k}
		if v := tx.writes[k]; v.found {
			op.Op, op.Value = kv.TxnPut, v.value
		}
		t.Then = append(t.Then, op)
	}
	return t
}

// Update runs fn as a serializable read-modify-write transaction with
// optimistic concurrency: reads go to the store, writes are buffered, and
// everything commits in one atomic step only if no key fn read has changed.
// On a conflict fn runs again with fresh values, until it commits or ctx
// ends, so fn must have no side effects other than through tx.
//
// If fn returns an error nothing is written and Update returns that error.
// While running, fn may see values from different moments (it is run again
// if so, even when it failed because of them); it must not rely on
// invariants between keys to terminate or to avoid a panic.
//
// A key fn only writes, without reading it first, is overwritten whatever
// its value. fn may read and write up to kv.MaxTxnOps keys each.
func (c *Client) Update(ctx context.Context, fn func(tx *Tx) error) error {
	var snapshot map[string]txValue
	backoff := time.Millisecond
	for {
		tx := &Tx{ctx: ctx, c: c, snapshot: snapshot, reads: map[string]txValue{}, writes: map[string]txValue{}}
		fnErr := fn(tx)
		if tx.err != nil {
			return tx.err
		}
		if fnErr != nil && len(tx.readKeys) < 2 {
			return fnErr // it saw a consistent state
		}
		txn := tx.commitTxn(fnErr == nil)
		if len(txn.Compare)+len(txn.Then) == 0 {
			return nil
		}
		resp, err := c.Txn(ctx, txn, Linearizable)
		if err != nil {
			if fnErr != nil {
				return fnErr
			}
			return err
		}
		if resp.Succeeded {
			return fnErr
		}
		snapshot = make(map[string]txValue, len(resp.Results))
		for _, r := range resp.Results {
			snapshot[r.Key] = txValue{value: r.Value, found: r.Found}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("client: transaction kept conflicting: %w", ctx.Err())
		case <-time.After(rand.N(backoff)): //nolint:gosec // jitter
		}
		backoff = min(backoff*2, 50*time.Millisecond)
	}
}
