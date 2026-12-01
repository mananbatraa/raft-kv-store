// Package server exposes a kv.Server over a JSON HTTP API and serves the
// node's Raft RPCs on the same listener.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/raft"
	"github.com/mananbatraa/raft-kv-store/transport/httpraft"
)

// Headers carrying a client's idempotency identity.
const (
	HeaderClientID = "X-Client-ID"
	HeaderSeq      = "X-Request-Seq"
	maxValueBytes  = 1 << 20
)

// Store is the subset of kv.Server the API needs.
type Store interface {
	Propose(ctx context.Context, cmd kv.Command) (kv.Result, error)
	Get(ctx context.Context, key string, mode kv.ReadMode) (kv.Result, error)
	Stats() kv.Stats
}

// Options configures the API.
type Options struct {
	// Peers maps node IDs to their base URLs, used to point clients at the
	// leader.
	Peers map[string]string
	// DefaultReadMode applies when a GET has no ?consistency= parameter.
	DefaultReadMode kv.ReadMode
	// RequestTimeout bounds each client request (default 3s).
	RequestTimeout time.Duration
	Logger         *slog.Logger
}

// API is the HTTP front end of a node.
type API struct {
	store Store
	opts  Options
	log   *slog.Logger
	mux   *http.ServeMux
}

// New builds the HTTP handler for a node. raftHandler may be nil when the
// node's Raft RPCs are served elsewhere.
func New(store Store, raftHandler raft.Handler, opts Options) *API {
	if opts.RequestTimeout == 0 {
		opts.RequestTimeout = 3 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	a := &API{store: store, opts: opts, log: opts.Logger, mux: http.NewServeMux()}
	a.mux.HandleFunc("GET /v1/kv/{key}", a.handleGet)
	a.mux.HandleFunc("PUT /v1/kv/{key}", a.handlePut)
	a.mux.HandleFunc("DELETE /v1/kv/{key}", a.handleDelete)
	a.mux.HandleFunc("POST /v1/kv/{key}", a.handlePost)
	a.mux.HandleFunc("GET /v1/status", a.handleStatus)
	a.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	if raftHandler != nil {
		a.mux.Handle("/raft/", httpraft.Handler(raftHandler))
	}
	return a
}

// ServeHTTP implements http.Handler.
func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) { a.mux.ServeHTTP(w, r) }

// KVResponse is the JSON body of successful KV requests.
type KVResponse struct {
	Key     string `json:"key"`
	Value   string `json:"value"`
	Found   bool   `json:"found"`
	Swapped *bool  `json:"swapped,omitempty"`
	Index   uint64 `json:"index"`
}

// ErrorResponse is the JSON body of failed requests.
type ErrorResponse struct {
	Error      string `json:"error"`
	LeaderID   string `json:"leader_id,omitempty"`
	LeaderAddr string `json:"leader_addr,omitempty"`
}

// PostRequest is the body of POST /v1/kv/{key}.
type PostRequest struct {
	Op           string `json:"op"` // "append" or "cas"
	Value        string `json:"value"`
	Expected     string `json:"expected,omitempty"`
	ExpectAbsent bool   `json:"expect_absent,omitempty"`
}

func (a *API) handleGet(w http.ResponseWriter, r *http.Request) {
	mode := a.opts.DefaultReadMode
	if q := r.URL.Query().Get("consistency"); q != "" {
		m, err := kv.ParseReadMode(q)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: err.Error()})
			return
		}
		mode = m
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.opts.RequestTimeout)
	defer cancel()
	key := r.PathValue("key")
	res, err := a.store.Get(ctx, key, mode)
	if err != nil {
		a.writeError(w, err)
		return
	}
	status := http.StatusOK
	if !res.Found {
		status = http.StatusNotFound
	}
	writeJSON(w, status, KVResponse{Key: key, Value: res.Value, Found: res.Found, Index: res.Index})
}

func (a *API) handlePut(w http.ResponseWriter, r *http.Request) {
	value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueBytes))
	if err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, ErrorResponse{Error: "value too large"})
		return
	}
	a.propose(w, r, kv.Command{Kind: kv.OpPut, Key: r.PathValue("key"), Value: string(value)})
}

func (a *API) handleDelete(w http.ResponseWriter, r *http.Request) {
	a.propose(w, r, kv.Command{Kind: kv.OpDelete, Key: r.PathValue("key")})
}

func (a *API) handlePost(w http.ResponseWriter, r *http.Request) {
	var req PostRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxValueBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "invalid JSON body: " + err.Error()})
		return
	}
	cmd := kv.Command{Key: r.PathValue("key"), Value: req.Value}
	switch req.Op {
	case "append":
		cmd.Kind = kv.OpAppend
	case "cas":
		cmd.Kind, cmd.Expected, cmd.ExpectAbsent = kv.OpCAS, req.Expected, req.ExpectAbsent
	default:
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: fmt.Sprintf("unknown op %q (want append or cas)", req.Op)})
		return
	}
	a.propose(w, r, cmd)
}

func (a *API) propose(w http.ResponseWriter, r *http.Request, cmd kv.Command) {
	if cmd.Key == "" {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "empty key"})
		return
	}
	if id := r.Header.Get(HeaderClientID); id != "" {
		seq, err := strconv.ParseUint(r.Header.Get(HeaderSeq), 10, 64)
		if err != nil || seq == 0 {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: HeaderSeq + " must be a positive integer when " + HeaderClientID + " is set"})
			return
		}
		cmd.ClientID, cmd.Seq = id, seq
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.opts.RequestTimeout)
	defer cancel()
	res, err := a.store.Propose(ctx, cmd)
	if err != nil {
		a.writeError(w, err)
		return
	}
	resp := KVResponse{Key: cmd.Key, Value: res.Value, Found: res.Found, Index: res.Index}
	if cmd.Kind == kv.OpCAS {
		swapped := res.Swapped
		resp.Swapped = &swapped
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *API) handleStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, a.store.Stats())
}

// writeError maps store errors to HTTP statuses:
//
//	421 Misdirected Request  not the leader (body names the leader if known)
//	503 Service Unavailable  leadership lost mid-request / shutting down
//	504 Gateway Timeout      no answer within the request timeout
func (a *API) writeError(w http.ResponseWriter, err error) {
	var nle *raft.NotLeaderError
	switch {
	case errors.As(err, &nle):
		writeJSON(w, http.StatusMisdirectedRequest, ErrorResponse{
			Error: "not leader", LeaderID: nle.LeaderID, LeaderAddr: a.opts.Peers[nle.LeaderID],
		})
	case errors.Is(err, raft.ErrNotLeader):
		writeJSON(w, http.StatusMisdirectedRequest, ErrorResponse{Error: "not leader"})
	case errors.Is(err, context.DeadlineExceeded):
		writeJSON(w, http.StatusGatewayTimeout, ErrorResponse{Error: "timed out waiting for the cluster"})
	case errors.Is(err, kv.ErrLeadershipLost), errors.Is(err, kv.ErrStopped),
		errors.Is(err, raft.ErrStopped), errors.Is(err, context.Canceled):
		writeJSON(w, http.StatusServiceUnavailable, ErrorResponse{Error: err.Error()})
	default:
		a.log.Error("request failed", "err", err)
		writeJSON(w, http.StatusInternalServerError, ErrorResponse{Error: "internal error"})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
