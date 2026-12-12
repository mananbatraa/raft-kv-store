package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/raft"
)

type fakeStore struct {
	err     error
	lastCmd kv.Command
	mode    kv.ReadMode
	res     kv.Result
}

func (f *fakeStore) Propose(_ context.Context, cmd kv.Command) (kv.Result, error) {
	f.lastCmd = cmd
	return f.res, f.err
}

func (f *fakeStore) Get(_ context.Context, _ string, mode kv.ReadMode) (kv.Result, error) {
	f.mode = mode
	return f.res, f.err
}

func (f *fakeStore) Stats() kv.Stats { return kv.Stats{Applied: 7} }

func do(t *testing.T, h http.Handler, method, path, body string, hdr map[string]string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var m map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &m)
	return rec, m
}

func TestErrorMapping(t *testing.T) {
	cases := []struct {
		err    error
		status int
	}{
		{&raft.NotLeaderError{LeaderID: "n2"}, http.StatusMisdirectedRequest},
		{raft.ErrNotLeader, http.StatusMisdirectedRequest},
		{context.DeadlineExceeded, http.StatusGatewayTimeout},
		{kv.ErrLeadershipLost, http.StatusServiceUnavailable},
		{kv.ErrStopped, http.StatusServiceUnavailable},
		{raft.ErrTransferInProgress, http.StatusServiceUnavailable},
		{fmt.Errorf("%w: n2: connection refused", raft.ErrNoLeader), http.StatusServiceUnavailable},
		{raft.ErrTransferFailed, http.StatusConflict},
		{raft.ErrInvalidMember, http.StatusBadRequest},
		{errors.New("boom"), http.StatusInternalServerError},
	}
	for _, tc := range cases {
		fs := &fakeStore{err: tc.err}
		api := New(fs, nil, Options{Peers: map[string]string{"n2": "http://n2:8080"}})
		rec, body := do(t, api, http.MethodPut, "/v1/kv/a", "v", nil)
		if rec.Code != tc.status {
			t.Fatalf("%v: status %d, want %d", tc.err, rec.Code, tc.status)
		}
		if tc.status == http.StatusMisdirectedRequest && errors.As(tc.err, new(*raft.NotLeaderError)) {
			if body["leader_addr"] != "http://n2:8080" || body["leader_id"] != "n2" {
				t.Fatalf("leader hint missing: %v", body)
			}
		}
	}
}

func TestGetModesAndNotFound(t *testing.T) {
	fs := &fakeStore{res: kv.Result{Value: "v", Found: true, Index: 3}}
	api := New(fs, nil, Options{DefaultReadMode: kv.ReadLog})
	rec, body := do(t, api, http.MethodGet, "/v1/kv/k", "", nil)
	if rec.Code != 200 || body["value"] != "v" || fs.mode != kv.ReadLog {
		t.Fatalf("get: %d %v mode=%v", rec.Code, body, fs.mode)
	}
	do(t, api, http.MethodGet, "/v1/kv/k?consistency=stale", "", nil)
	if fs.mode != kv.ReadStale {
		t.Fatalf("consistency param ignored: %v", fs.mode)
	}
	do(t, api, http.MethodGet, "/v1/kv/k?consistency=lease", "", nil)
	if fs.mode != kv.ReadLease {
		t.Fatalf("lease consistency ignored: %v", fs.mode)
	}
	do(t, api, http.MethodGet, "/v1/kv/k?consistency=follower", "", nil)
	if fs.mode != kv.ReadFollower {
		t.Fatalf("follower consistency ignored: %v", fs.mode)
	}
	if rec, _ := do(t, api, http.MethodGet, "/v1/kv/k?consistency=psychic", "", nil); rec.Code != 400 {
		t.Fatalf("bad consistency: %d", rec.Code)
	}
	fs.res = kv.Result{}
	if rec, body := do(t, api, http.MethodGet, "/v1/kv/k", "", nil); rec.Code != 404 || body["found"] != false {
		t.Fatalf("missing key: %d %v", rec.Code, body)
	}
}

func TestWritesBuildCommands(t *testing.T) {
	fs := &fakeStore{res: kv.Result{Value: "x", Found: true, Swapped: true}}
	api := New(fs, nil, Options{})
	hdr := map[string]string{HeaderClientID: "c1", HeaderSeq: "5"}

	if rec, _ := do(t, api, http.MethodPut, "/v1/kv/k", "hello", hdr); rec.Code != 200 {
		t.Fatalf("put: %d", rec.Code)
	}
	if fs.lastCmd != (kv.Command{Kind: kv.OpPut, Key: "k", Value: "hello", ClientID: "c1", Seq: 5}) {
		t.Fatalf("put cmd: %+v", fs.lastCmd)
	}
	do(t, api, http.MethodPost, "/v1/kv/k", `{"op":"append","value":"!"}`, nil)
	if fs.lastCmd.Kind != kv.OpAppend || fs.lastCmd.Value != "!" {
		t.Fatalf("append cmd: %+v", fs.lastCmd)
	}
	rec, body := do(t, api, http.MethodPost, "/v1/kv/k", `{"op":"cas","expected":"a","value":"b"}`, nil)
	if rec.Code != 200 || body["swapped"] != true || fs.lastCmd.Kind != kv.OpCAS || fs.lastCmd.Expected != "a" {
		t.Fatalf("cas: %d %v %+v", rec.Code, body, fs.lastCmd)
	}
	do(t, api, http.MethodPost, "/v1/kv/k", `{"op":"cas","expect_absent":true,"value":"b"}`, nil)
	if !fs.lastCmd.ExpectAbsent {
		t.Fatalf("expect_absent not passed: %+v", fs.lastCmd)
	}
	do(t, api, http.MethodDelete, "/v1/kv/k", "", nil)
	if fs.lastCmd.Kind != kv.OpDelete {
		t.Fatalf("delete cmd: %+v", fs.lastCmd)
	}
}

func TestBadRequests(t *testing.T) {
	api := New(&fakeStore{}, nil, Options{})
	cases := []struct {
		method, path, body string
		hdr                map[string]string
		want               int
	}{
		{http.MethodPost, "/v1/kv/k", `{"op":"explode"}`, nil, 400},
		{http.MethodPost, "/v1/kv/k", `not json`, nil, 400},
		{http.MethodPost, "/v1/kv/k", `{"op":"append","extra":1}`, nil, 400},
		{http.MethodPut, "/v1/kv/k", "v", map[string]string{HeaderClientID: "c"}, 400},
		{http.MethodPut, "/v1/kv/k", "v", map[string]string{HeaderClientID: "c", HeaderSeq: "0"}, 400},
		{http.MethodPut, "/v1/kv/k", strings.Repeat("x", maxValueBytes+1), nil, 413},
		{http.MethodPatch, "/v1/kv/k", "", nil, 405},
	}
	for _, tc := range cases {
		if rec, _ := do(t, api, tc.method, tc.path, tc.body, tc.hdr); rec.Code != tc.want {
			t.Errorf("%s %s %q: status %d, want %d", tc.method, tc.path, tc.body, rec.Code, tc.want)
		}
	}
}

func TestStatusAndHealth(t *testing.T) {
	api := New(&fakeStore{}, nil, Options{})
	if rec, body := do(t, api, http.MethodGet, "/v1/status", "", nil); rec.Code != 200 || body["applied"] != float64(7) {
		t.Fatalf("status: %d %v", rec.Code, body)
	}
	if rec, _ := do(t, api, http.MethodGet, "/healthz", "", nil); rec.Code != 200 {
		t.Fatalf("healthz: %d", rec.Code)
	}
}

// Keys may contain '/', sent raw or percent-encoded (the Go client encodes
// them), and may contain characters that need escaping.
func TestKeysWithSlashes(t *testing.T) {
	cases := []struct{ path, key string }{
		{"/v1/kv/users/42/name", "users/42/name"},
		{"/v1/kv/users%2F42%2Fname", "users/42/name"},
		{"/v1/kv/a%2F%2Fb", "a//b"},
		{"/v1/kv/%2Fleading", "/leading"},
		{"/v1/kv/trailing%2F", "trailing/"},
		{"/v1/kv/sp%20ace%3Fq", "sp ace?q"},
	}
	for _, tc := range cases {
		fs := &fakeStore{res: kv.Result{Value: "v", Found: true}}
		api := New(fs, nil, Options{})
		if rec, _ := do(t, api, http.MethodPut, tc.path, "v", nil); rec.Code != 200 {
			t.Fatalf("PUT %s: status %d", tc.path, rec.Code)
		}
		if fs.lastCmd.Key != tc.key {
			t.Fatalf("PUT %s: key %q, want %q", tc.path, fs.lastCmd.Key, tc.key)
		}
		rec, body := do(t, api, http.MethodGet, tc.path, "", nil)
		if rec.Code != 200 || body["key"] != tc.key {
			t.Fatalf("GET %s: %d %v, want key %q", tc.path, rec.Code, body, tc.key)
		}
	}
}

func TestEmptyKeyRejected(t *testing.T) {
	api := New(&fakeStore{}, nil, Options{})
	for _, m := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		if rec, _ := do(t, api, m, "/v1/kv/", "", nil); rec.Code != http.StatusBadRequest {
			t.Fatalf("%s /v1/kv/: status %d, want 400", m, rec.Code)
		}
	}
}
