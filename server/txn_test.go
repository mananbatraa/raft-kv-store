package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mananbatraa/raft-kv-store/client"
	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/server"
)

func TestHTTPTxnWireFormat(t *testing.T) {
	c := newHTTPCluster(t, 3)
	cl := newTestClient(t, c.endpoints())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cl.Put(ctx, "a", "1"); err != nil {
		t.Fatal(err)
	}
	post := func(node, query, body string, hdr map[string]string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.urls[node]+"/v1/txn"+query, jsonBody(body))
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	leader := c.leader()
	const move = `{"compare":[{"key":"a","op":"equal","value":"1"}],
		"then":[{"op":"delete","key":"a"},{"op":"put","key":"b","value":"1"}],"else":[{"op":"get","key":"a"}]}`
	code, body := post(leader, "", move, nil)
	if code != 200 || !strings.Contains(body, `"succeeded":true,"results":[{"op":"delete","key":"a","found":true},{"op":"put","key":"b","found":true}]`) {
		t.Fatalf("move: %d %s", code, body)
	}
	code, body = post(leader, "", move, nil)
	if code != 200 || !strings.Contains(body, `"succeeded":false,"results":[{"op":"get","key":"a","found":false}]`) {
		t.Fatalf("move again: %d %s", code, body)
	}
	if code, body = post(leader, "", `{"compare":[{"key":"b","op":"exists"}]}`, nil); code != 200 || !strings.Contains(body, `"results":[]`) {
		t.Fatalf("no operations: %d %s", code, body)
	}
	for _, id := range c.ids {
		if id == leader {
			continue
		}
		if code, _ := post(id, "", move, nil); code != http.StatusMisdirectedRequest {
			t.Fatalf("write on follower: %d, want 421", code)
		}
		code, body := post(id, "?consistency=follower", `{"then":[{"op":"get","key":"b"}]}`, nil)
		if code != 200 || !strings.Contains(body, `"key":"b","value":"1","found":true`) {
			t.Fatalf("read on follower: %d %s", code, body)
		}
	}
	for _, tc := range []struct {
		query, body string
		hdr         map[string]string
		want        int
	}{
		{"", `{}`, nil, 400},
		{"", `nope`, nil, 400},
		{"", `{"then":[{"op":"get","key":"a"}],"otherwise":[]}`, nil, 400},
		{"", `{"then":[{"op":"get","key":""}]}`, nil, 400},
		{"", `{"compare":[{"key":"a","value":"1"}]}`, nil, 400},
		{"?consistency=maybe", `{"then":[{"op":"get","key":"a"}]}`, nil, 400},
		{"", move, map[string]string{server.HeaderClientID: "c"}, 400},
		{"", `{"then":[{"op":"put","key":"a","value":"` + strings.Repeat("x", 1<<20) + `"}]}`, nil, 413},
	} {
		if code, body := post(leader, tc.query, tc.body, tc.hdr); code != tc.want {
			t.Errorf("%.60q%s: %d %s, want %d", tc.body, tc.query, code, body, tc.want)
		}
	}
	// A 64 KiB value read 65 times is more than one transaction may return.
	if err := cl.Put(ctx, "big", strings.Repeat("x", 64<<10)); err != nil {
		t.Fatal(err)
	}
	var reads kv.Txn
	for range kv.MaxTxnReadBytes/(64<<10) + 1 {
		reads.Then = append(reads.Then, kv.TxnOp{Op: kv.TxnGet, Key: "big"})
	}
	var ae *client.APIError
	if _, err := cl.Txn(ctx, reads, client.Linearizable); !errors.As(err, &ae) || ae.Status != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized read: %v", err)
	}
	reads.Then = append(reads.Then, kv.TxnOp{Op: kv.TxnPut, Key: "b", Value: "2"})
	if _, err := cl.Txn(ctx, reads, ""); !errors.As(err, &ae) || ae.Status != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized read-write: %v", err)
	}
	if v, _, err := cl.Get(ctx, "b", ""); err != nil || v != "1" {
		t.Fatalf("b = %q %v: rejected transaction had an effect", v, err)
	}
}

// Accounts are moved around by concurrent Update calls while the leader is
// stopped and restarted. Snapshot reads on all nodes must always see the
// same total, and no transfer may be lost or applied twice.
func TestClientUpdateBankSurvivesFailover(t *testing.T) {
	const accounts, workers, transfers, initial = 5, 4, 25, 100
	c := newHTTPCluster(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	key := func(i int) string { return fmt.Sprint("acct/", i) }
	var keys []string
	setup := newTestClient(t, c.endpoints())
	err := setup.Update(ctx, func(tx *client.Tx) error {
		keys = keys[:0]
		for i := range accounts {
			tx.Put(key(i), strconv.Itoa(initial))
			keys = append(keys, key(i))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var attempts atomic.Int64
	for w := range workers {
		spawn(&wg, func() {
			cl := newTestClient(t, c.endpoints())
			for i := range transfers {
				from, to := (w+i)%accounts, (w+2*i+1)%accounts
				if from == to {
					to = (to + 1) % accounts
				}
				err := cl.Update(ctx, func(tx *client.Tx) error {
					attempts.Add(1)
					for k, d := range map[string]int{key(from): -1, key(to): +1} {
						s, _, err := tx.Get(k)
						if err != nil {
							return err
						}
						n, err := strconv.Atoi(s)
						if err != nil {
							return err
						}
						tx.Put(k, strconv.Itoa(n+d))
					}
					// The receipt makes a transfer applied twice or lost visible.
					tx.Put(fmt.Sprintf("receipt/%d/%d", w, i), fmt.Sprint(from, ">", to))
					return nil
				})
				if err != nil {
					t.Errorf("worker %d transfer %d: %v", w, i, err)
					return
				}
			}
		})
	}
	stop := make(chan struct{})
	reads := 0
	var rg sync.WaitGroup
	spawn(&rg, func() {
		cl := newTestClient(t, c.endpoints())
		for {
			select {
			case <-stop:
				return
			default:
			}
			got, err := cl.GetMany(ctx, keys, client.Follower)
			if err != nil {
				t.Errorf("snapshot: %v", err)
				return
			}
			sum := 0
			for _, v := range got {
				n, _ := strconv.Atoi(v)
				sum += n
			}
			if sum != accounts*initial {
				t.Errorf("snapshot %v adds up to %d, want %d", got, sum, accounts*initial)
				return
			}
			reads++
		}
	})
	time.Sleep(100 * time.Millisecond)
	victim := c.leader()
	c.stop(victim)
	time.Sleep(300 * time.Millisecond)
	c.start(victim)
	wg.Wait()
	close(stop)
	rg.Wait()
	if t.Failed() {
		return
	}
	want := map[string]int{}
	for i := range accounts {
		want[key(i)] = initial
	}
	receipts, _, err := setup.List(ctx, "receipt/", "")
	if err != nil || len(receipts) != workers*transfers {
		t.Fatalf("%d receipts, want %d (%v)", len(receipts), workers*transfers, err)
	}
	for _, r := range receipts {
		var from, to int
		if _, err := fmt.Sscanf(strings.ReplaceAll(r.Value, ">", " "), "%d %d", &from, &to); err != nil {
			t.Fatalf("receipt %q: %v", r.Value, err)
		}
		want[key(from)]--
		want[key(to)]++
	}
	got, err := setup.GetMany(ctx, append(keys, "missing"), "")
	if err != nil || len(got) != accounts {
		t.Fatalf("balances %v %v", got, err)
	}
	for k, n := range want {
		if got[k] != strconv.Itoa(n) {
			t.Errorf("%s = %s, receipts say %d", k, got[k], n)
		}
	}
	t.Logf("%d transfers took %d attempts; %d consistent snapshots", workers*transfers, attempts.Load(), reads)
}

func TestClientUpdateSemantics(t *testing.T) {
	c := newHTTPCluster(t, 3)
	cl, other := newTestClient(t, c.endpoints()), newTestClient(t, c.endpoints())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	put := func(k, v string) {
		t.Helper()
		if err := other.Put(ctx, k, v); err != nil {
			t.Fatal(err)
		}
	}
	put("a", "1")
	// A conflict on a key that was only read makes fn run again.
	runs := 0
	err := cl.Update(ctx, func(tx *client.Tx) error {
		runs++
		a, _, err := tx.Get("a")
		if err != nil {
			return err
		}
		if _, found, _ := tx.Get("b"); found {
			t.Error("b should not exist")
		}
		if runs == 1 {
			put("a", "2")
		}
		tx.Put("b", a+"!")
		tx.Delete("a")
		if v, found, _ := tx.Get("b"); !found || v != a+"!" {
			t.Errorf("own write not visible: %q", v)
		}
		if _, found, _ := tx.Get("a"); found {
			t.Error("own delete not visible")
		}
		return nil
	})
	if err != nil || runs != 2 {
		t.Fatalf("update: %v after %d runs", err, runs)
	}
	got, err := cl.GetMany(ctx, []string{"a", "b"}, "")
	if err != nil || len(got) != 1 || got["b"] != "2!" {
		t.Fatalf("after update: %v %v", got, err)
	}
	// An error rolls back, and is not reported if fn saw a mix of states.
	boom := errors.New("boom")
	if err := cl.Update(ctx, func(tx *client.Tx) error { tx.Put("b", "x"); return boom }); !errors.Is(err, boom) {
		t.Fatalf("error = %v", err)
	}
	put("p", "1")
	put("q", "1")
	runs = 0
	err = cl.Update(ctx, func(tx *client.Tx) error {
		runs++
		p, _, _ := tx.Get("p")
		if runs == 1 {
			if _, err := other.Txn(ctx, kv.Txn{Then: []kv.TxnOp{{Op: kv.TxnPut, Key: "p", Value: "2"}, {Op: kv.TxnPut, Key: "q", Value: "2"}}}, ""); err != nil {
				t.Error(err)
			}
		}
		if q, _, _ := tx.Get("q"); p != q {
			return boom // p and q are always equal in the store
		}
		return nil
	})
	if err != nil || runs != 2 {
		t.Fatalf("inconsistent view: %v after %d runs", err, runs)
	}
	if v, _, _ := cl.Get(ctx, "b", ""); v != "2!" {
		t.Fatalf("b = %q: failed update wrote", v)
	}
	// Conflicting for ever ends with the context.
	cctx, ccancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer ccancel()
	n := 0
	err = cl.Update(cctx, func(tx *client.Tx) error {
		if _, _, err := tx.Get("p"); err != nil {
			return err
		}
		n++
		put("p", fmt.Sprint("busy", n))
		tx.Put("p", "never")
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("endless conflict: %v", err)
	}
}

func TestHTTPWatchTxnEvents(t *testing.T) {
	c := newHTTPCluster(t, 3)
	cl := newTestClient(t, c.endpoints())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := cl.Txn(ctx, kv.Txn{Then: []kv.TxnOp{
		{Op: kv.TxnPut, Key: "w/1", Value: "a"}, {Op: kv.TxnPut, Key: "w/2", Value: "b"}, {Op: kv.TxnPut, Key: "other", Value: "c"},
	}}, "")
	if err != nil {
		t.Fatal(err)
	}
	code, _, sc := openWatch(t, ctx, fmt.Sprintf("%s/v1/watch?prefix=w/&from=%d", c.urls[c.leader()], resp.Index), nil)
	if code != 200 {
		t.Fatalf("watch: %d", code)
	}
	ev := readEvents(t, sc, 3)[1:] // after the opening progress event
	if ev[0].id != "" || ev[1].id != strconv.FormatUint(resp.Index, 10) {
		t.Fatalf("ids %q, %q: only the last event of a transaction may be a resume point", ev[0].id, ev[1].id)
	}
	for i, want := range []string{"w/1", "w/2"} {
		var e kv.Event
		if err := json.Unmarshal([]byte(ev[i].data), &e); err != nil || e.Key != want || e.Index != resp.Index {
			t.Fatalf("event %d = %+v %v", i, e, err)
		}
	}
}

// A stream that breaks in the middle of a transaction resumes with the rest
// of it: nothing lost, nothing repeated.
func TestClientWatchResumesInsideTxn(t *testing.T) {
	event := func(id bool, key string, index int) string {
		s := ""
		if id {
			s = fmt.Sprintf("id: %d\n", index)
		}
		return s + fmt.Sprintf("event: put\ndata: {\"type\":\"put\",\"key\":%q,\"index\":%d}\n\n", key, index)
	}
	txn := []string{event(false, "a", 5), event(false, "b", 5), event(false, "c", 5), event(true, "d", 5)}
	conns := []string{
		event(true, "z", 4) + txn[0] + txn[1],
		txn[0] + txn[1] + txn[2], // breaks again, one event further
		strings.Join(txn, "") + event(true, "e", 6),
	}
	var mu sync.Mutex
	var froms []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		n := len(froms)
		froms = append(froms, r.URL.Query().Get("from"))
		mu.Unlock()
		if n < len(conns) {
			_, _ = io.WriteString(w, conns[n])
			return
		}
		<-r.Context().Done()
	}))
	defer ts.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	w := newTestClient(t, []string{ts.URL}).Watch(ctx, "", client.WatchOptions{From: 4})
	var got strings.Builder
	for range 6 {
		e, ok := <-w.Events()
		if !ok {
			t.Fatalf("watch ended after %q: %v", got.String(), w.Err())
		}
		got.WriteString(e.Key)
	}
	cancel()
	for e := range w.Events() {
		t.Errorf("extra event %+v", e)
	}
	mu.Lock()
	defer mu.Unlock()
	if got.String() != "zabcde" || strings.Join(froms[:3], ",") != "4,5,5" {
		t.Fatalf("events %q, resumed from %v", got.String(), froms)
	}
}

// spawn runs fn in a goroutine tracked by wg.
func spawn(wg *sync.WaitGroup, fn func()) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		fn()
	}()
}
