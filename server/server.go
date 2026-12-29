// Package server exposes a kv.Server over a JSON HTTP API and serves the
// node's Raft RPCs on the same listener.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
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

// Watchable is implemented by stores that support range scans and watches
// (kv.Server does). The /v1/keys and /v1/watch endpoints exist only when
// the store implements it.
type Watchable interface {
	Range(ctx context.Context, req kv.RangeRequest) (kv.RangeResult, error)
	Watch(ctx context.Context, req kv.WatchRequest) (*kv.Watcher, error)
}

// Transactional is implemented by stores that support transactions
// (kv.Server does). The /v1/txn endpoint exists only when the store
// implements it.
type Transactional interface {
	Txn(ctx context.Context, req kv.TxnRequest) (kv.Result, error)
}

// Membership is the subset of raft.Node the admin endpoints need.
type Membership interface {
	Members() []raft.Member
	AddMember(ctx context.Context, m raft.Member) error
	RemoveMember(ctx context.Context, id string) error
	TransferLeadership(ctx context.Context, target string) error
	LeaderID() string
}

// Options configures the API.
type Options struct {
	// Peers maps node IDs to their base URLs, used to point clients at the
	// leader. Members added at runtime are looked up in Membership.
	Peers map[string]string
	// Membership enables the /v1/members admin endpoints when set.
	Membership Membership
	// MembershipTimeout bounds a membership change, including the time a
	// new server needs to catch up (default 30s).
	MembershipTimeout time.Duration
	// DefaultReadMode applies when a GET has no ?consistency= parameter.
	DefaultReadMode kv.ReadMode
	// RequestTimeout bounds each client request (default 3s).
	RequestTimeout time.Duration
	Logger         *slog.Logger
	// Observer, when set, is told about every client API request.
	Observer RequestObserver
	// Metrics, when set, is served at GET /metrics.
	Metrics http.Handler
	// WatchProgressInterval is how often an idle watch stream gets a
	// progress event, which doubles as a keep-alive (default 5s).
	WatchProgressInterval time.Duration
}

// RequestObserver records client API requests, labelled by route pattern
// (never by raw path, which would give each key its own time series).
type RequestObserver interface {
	ObserveRequest(route string, status int, d time.Duration)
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
	if opts.MembershipTimeout == 0 {
		opts.MembershipTimeout = 30 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if opts.WatchProgressInterval == 0 {
		opts.WatchProgressInterval = 5 * time.Second
	}
	a := &API{store: store, opts: opts, log: opts.Logger, mux: http.NewServeMux()}
	a.handle("GET /v1/kv/{key...}", a.handleGet)
	a.handle("PUT /v1/kv/{key...}", a.handlePut)
	a.handle("DELETE /v1/kv/{key...}", a.handleDelete)
	a.handle("POST /v1/kv/{key...}", a.handlePost)
	a.handle("GET /v1/status", a.handleStatus)
	if ws, ok := store.(Watchable); ok {
		a.handle("GET /v1/keys", func(w http.ResponseWriter, r *http.Request) { a.handleList(w, r, ws) })
		// Not instrumented: a stream's lifetime is not a request latency.
		a.mux.HandleFunc("GET /v1/watch", func(w http.ResponseWriter, r *http.Request) { a.handleWatch(w, r, ws) })
	}
	if ts, ok := store.(Transactional); ok {
		a.handle("POST /v1/txn", func(w http.ResponseWriter, r *http.Request) { a.handleTxn(w, r, ts) })
	}
	if opts.Membership != nil {
		a.handle("GET /v1/members", a.handleMembers)
		a.handle("POST /v1/members", a.handleAddMember)
		a.handle("DELETE /v1/members/{id}", a.handleRemoveMember)
		a.handle("POST /v1/leader/transfer", a.handleTransfer)
	}
	a.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	if opts.Metrics != nil {
		a.mux.Handle("GET /metrics", opts.Metrics)
	}
	if raftHandler != nil {
		a.mux.Handle("/raft/", httpraft.Handler(raftHandler))
	}
	return a
}

// handle registers fn for pattern, instrumented when an Observer is set.
func (a *API) handle(pattern string, fn http.HandlerFunc) {
	obs := a.opts.Observer
	if obs == nil {
		a.mux.HandleFunc(pattern, fn)
		return
	}
	a.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		fn(sw, r)
		obs.ObserveRequest(pattern, sw.status, time.Since(start))
	})
}

// statusWriter remembers the status code written through it.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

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
	// CompactedIndex comes with 410 Gone: watches can resume from
	// CompactedIndex+1 on this node.
	CompactedIndex uint64 `json:"compacted_index,omitempty"`
}

// PostRequest is the body of POST /v1/kv/{key...}.
type PostRequest struct {
	Op           string `json:"op"` // "append" or "cas"
	Value        string `json:"value"`
	Expected     string `json:"expected,omitempty"`
	ExpectAbsent bool   `json:"expect_absent,omitempty"`
}

// readMode returns the ?consistency= mode of r, or the default. On error it
// has written a 400.
func (a *API) readMode(w http.ResponseWriter, r *http.Request) (kv.ReadMode, bool) {
	q := r.URL.Query().Get("consistency")
	if q == "" {
		return a.opts.DefaultReadMode, true
	}
	m, err := kv.ParseReadMode(q)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: err.Error()})
		return 0, false
	}
	return m, true
}

func (a *API) handleGet(w http.ResponseWriter, r *http.Request) {
	mode, ok := a.readMode(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.opts.RequestTimeout)
	defer cancel()
	key := r.PathValue("key")
	if key == "" {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "empty key"})
		return
	}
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

// clientIdentity returns the idempotency identity of r, empty if it has
// none. On error it has written a 400.
func clientIdentity(w http.ResponseWriter, r *http.Request) (id string, seq uint64, ok bool) {
	id = r.Header.Get(HeaderClientID)
	if id == "" {
		return "", 0, true
	}
	seq, err := strconv.ParseUint(r.Header.Get(HeaderSeq), 10, 64)
	if err != nil || seq == 0 {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: HeaderSeq + " must be a positive integer when " + HeaderClientID + " is set"})
		return "", 0, false
	}
	return id, seq, true
}

func (a *API) propose(w http.ResponseWriter, r *http.Request, cmd kv.Command) {
	if cmd.Key == "" {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "empty key"})
		return
	}
	var ok bool
	if cmd.ClientID, cmd.Seq, ok = clientIdentity(w, r); !ok {
		return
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

// MembersResponse is the body of the /v1/members endpoints.
type MembersResponse struct {
	Members  []raft.Member `json:"members"`
	LeaderID string        `json:"leader_id,omitempty"`
}

// AddMemberRequest is the body of POST /v1/members.
type AddMemberRequest struct {
	ID   string `json:"id"`
	Addr string `json:"addr"`
}

func (a *API) membersResponse() MembersResponse {
	m := a.opts.Membership
	members := m.Members()
	for i := range members {
		if members[i].Addr == "" { // bootstrap members carry no address
			members[i].Addr = a.opts.Peers[members[i].ID]
		}
	}
	return MembersResponse{Members: members, LeaderID: m.LeaderID()}
}

func (a *API) handleMembers(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, a.membersResponse())
}

func (a *API) handleAddMember(w http.ResponseWriter, r *http.Request) {
	var req AddMemberRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "invalid JSON body: " + err.Error()})
		return
	}
	if req.ID == "" || req.Addr == "" {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "id and addr are required"})
		return
	}
	if u, err := url.Parse(req.Addr); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "addr must be an http(s) base URL"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.opts.MembershipTimeout)
	defer cancel()
	if err := a.opts.Membership.AddMember(ctx, raft.Member{ID: req.ID, Addr: req.Addr}); err != nil {
		a.writeError(w, err)
		return
	}
	a.log.Info("member added", "id", req.ID, "addr", req.Addr)
	writeJSON(w, http.StatusOK, a.membersResponse())
}

func (a *API) handleRemoveMember(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ctx, cancel := context.WithTimeout(r.Context(), a.opts.MembershipTimeout)
	defer cancel()
	if err := a.opts.Membership.RemoveMember(ctx, id); err != nil {
		a.writeError(w, err)
		return
	}
	a.log.Info("member removed", "id", id)
	writeJSON(w, http.StatusOK, a.membersResponse())
}

// TransferRequest is the (optional) body of POST /v1/leader/transfer. An
// empty Target picks the most up-to-date voter.
type TransferRequest struct {
	Target string `json:"target,omitempty"`
}

func (a *API) handleTransfer(w http.ResponseWriter, r *http.Request) {
	var req TransferRequest
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<16))
	if err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, ErrorResponse{Error: "body too large"})
		return
	}
	if len(bytes.TrimSpace(body)) > 0 {
		dec := json.NewDecoder(bytes.NewReader(body))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "invalid JSON body: " + err.Error()})
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.opts.RequestTimeout)
	defer cancel()
	if err := a.opts.Membership.TransferLeadership(ctx, req.Target); err != nil {
		a.writeError(w, err)
		return
	}
	a.log.Info("leadership transferred", "target", req.Target, "leader", a.opts.Membership.LeaderID())
	writeJSON(w, http.StatusOK, a.membersResponse())
}

// addrOf returns the base URL of node id, from the static peer list or the
// current configuration.
func (a *API) addrOf(id string) string {
	if addr, ok := a.opts.Peers[id]; ok || id == "" {
		return addr
	}
	if a.opts.Membership != nil {
		for _, m := range a.opts.Membership.Members() {
			if m.ID == id {
				return m.Addr
			}
		}
	}
	return ""
}

func (a *API) handleStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, a.store.Stats())
}

// writeError maps store errors to HTTP statuses:
//
//	400 Bad Request          invalid membership change or transaction
//	409 Conflict             another membership change is in progress, the
//	                         change was lost to a leader change, or a
//	                         leadership transfer did not complete (retry)
//	410 Gone                 a watch asked for events this node no longer
//	                         keeps (list again, then watch from its index)
//	413 Content Too Large    a transaction would return too much data
//	421 Misdirected Request  not the leader (body names the leader if known)
//	429 Too Many Requests    the node is at its watcher limit
//	503 Service Unavailable  leadership lost mid-request, leadership being
//	                         transferred, no reachable leader for a
//	                         follower read, or shutting down
//	504 Gateway Timeout      no answer within the request timeout, or a new
//	                         member did not catch up
func (a *API) writeError(w http.ResponseWriter, err error) {
	var nle *raft.NotLeaderError
	var ce *kv.CompactedError
	switch {
	case errors.As(err, &ce):
		writeJSON(w, http.StatusGone, ErrorResponse{Error: "compacted", CompactedIndex: ce.Compacted})
	case errors.Is(err, raft.ErrTransferInProgress):
		writeJSON(w, http.StatusServiceUnavailable, ErrorResponse{Error: err.Error()})
	case errors.As(err, &nle):
		writeJSON(w, http.StatusMisdirectedRequest, ErrorResponse{
			Error: "not leader", LeaderID: nle.LeaderID, LeaderAddr: a.addrOf(nle.LeaderID),
		})
	case errors.Is(err, kv.ErrTooManyWatchers):
		writeJSON(w, http.StatusTooManyRequests, ErrorResponse{Error: err.Error()})
	case errors.Is(err, kv.ErrTxnTooLarge):
		writeJSON(w, http.StatusRequestEntityTooLarge, ErrorResponse{Error: err.Error()})
	case errors.Is(err, raft.ErrInvalidMember), errors.Is(err, kv.ErrInvalidTxn):
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: err.Error()})
	case errors.Is(err, raft.ErrConfigChangeInProgress), errors.Is(err, raft.ErrConfigChangeLost),
		errors.Is(err, raft.ErrTransferFailed):
		writeJSON(w, http.StatusConflict, ErrorResponse{Error: err.Error()})
	case errors.Is(err, raft.ErrCatchUpTimeout):
		writeJSON(w, http.StatusGatewayTimeout, ErrorResponse{Error: err.Error()})
	case errors.Is(err, raft.ErrNotLeader):
		writeJSON(w, http.StatusMisdirectedRequest, ErrorResponse{Error: "not leader"})
	case errors.Is(err, context.DeadlineExceeded):
		writeJSON(w, http.StatusGatewayTimeout, ErrorResponse{Error: "timed out waiting for the cluster"})
	case errors.Is(err, kv.ErrLeadershipLost), errors.Is(err, kv.ErrStopped), errors.Is(err, raft.ErrNoLeader),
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
