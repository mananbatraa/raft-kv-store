// Package client is a Go client for the raft-kv-store HTTP API. It finds the
// leader, follows leader hints, retries across nodes, and makes writes
// idempotent with a client ID and per-request sequence numbers, so a write
// retried after a timeout or failover is applied at most once.
package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mananbatraa/raft-kv-store/server"
)

// Consistency selects the read path for Get.
type Consistency string

// Read consistency levels.
const (
	Linearizable Consistency = "index" // ReadIndex on the leader (default)
	Lease        Consistency = "lease" // leader lease: no quorum round trip while it holds
	LogRead      Consistency = "log"   // read through the Raft log
	Stale        Consistency = "stale" // any node's local state
	// Follower is linearizable like Linearizable, but any node answers: a
	// follower gets a read index from the leader and serves the read
	// itself. The client spreads these reads over all endpoints.
	Follower Consistency = "follower"
	// FollowerLease is Follower with the leader answering from its lease
	// (no quorum round while it holds one); same clock assumption as Lease.
	FollowerLease Consistency = "follower-lease"
)

// route says which node a request goes to.
type route int

const (
	routeLeader route = iota // the leader (learned from responses)
	routeAny                 // the leader if known, else any node; never updates the leader
	routeSpread              // round-robin over all endpoints
)

// Client talks to a cluster. Writes from one Client are serialised (duplicate
// detection keeps one outstanding request per client ID); use several
// Clients for concurrent writers. Reads run concurrently.
type Client struct {
	endpoints []string
	http      *http.Client
	clientID  string
	backoff   time.Duration

	writeMu sync.Mutex
	seq     uint64

	mu     sync.Mutex
	leader string
	rr     int // next endpoint for routeSpread
}

// sharedTransport is the default transport of every Client. Go's default
// keeps only 2 idle connections per host, so a process with many
// concurrent requests (kvbench, or a busy application) would open and
// close a TCP connection for most of them.
var sharedTransport = func() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns = 1024
	t.MaxIdleConnsPerHost = 256
	return t
}()

// Option customises a Client.
type Option func(*Client)

// WithHTTPClient sets the HTTP client.
func WithHTTPClient(h *http.Client) Option { return func(c *Client) { c.http = h } }

// WithClientID sets the idempotency identity (random by default).
func WithClientID(id string) Option { return func(c *Client) { c.clientID = id } }

// WithBackoff sets the pause between retries (default 20ms, doubling to 500ms).
func WithBackoff(d time.Duration) Option { return func(c *Client) { c.backoff = d } }

// New returns a client for the given node base URLs.
func New(endpoints []string, opts ...Option) (*Client, error) {
	if len(endpoints) == 0 {
		return nil, errors.New("client: no endpoints")
	}
	c := &Client{
		http:    &http.Client{Timeout: 10 * time.Second, Transport: sharedTransport},
		backoff: 20 * time.Millisecond,
	}
	for _, e := range endpoints {
		c.endpoints = append(c.endpoints, strings.TrimRight(e, "/"))
	}
	for _, o := range opts {
		o(c)
	}
	if c.clientID == "" {
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			return nil, fmt.Errorf("client: generate id: %w", err)
		}
		c.clientID = hex.EncodeToString(b[:])
	}
	return c, nil
}

// Get reads key. found is false if the key does not exist.
func (c *Client) Get(ctx context.Context, key string, consistency Consistency) (value string, found bool, err error) {
	path := "/v1/kv/" + url.PathEscape(key)
	if consistency != "" {
		path += "?consistency=" + string(consistency)
	}
	resp, err := c.do(ctx, http.MethodGet, path, nil, nil, routeFor(consistency))
	if err != nil {
		return "", false, err
	}
	return resp.Value, resp.Found, nil
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.write(ctx, http.MethodPut, key, []byte(value))
	return err
}

// Append appends value to key and returns the new value.
func (c *Client) Append(ctx context.Context, key, value string) (string, error) {
	body, _ := json.Marshal(server.PostRequest{Op: "append", Value: value})
	resp, err := c.write(ctx, http.MethodPost, key, body)
	if err != nil {
		return "", err
	}
	return resp.Value, nil
}

// Delete removes key and reports whether it existed.
func (c *Client) Delete(ctx context.Context, key string) (bool, error) {
	resp, err := c.write(ctx, http.MethodDelete, key, nil)
	if err != nil {
		return false, err
	}
	return resp.Found, nil
}

// CAS sets key to value if its current value is expected (or, when expected
// is nil, if the key does not exist). It returns whether the swap happened
// and the value after the operation.
func (c *Client) CAS(ctx context.Context, key string, expected *string, value string) (bool, string, error) {
	req := server.PostRequest{Op: "cas", Value: value}
	if expected == nil {
		req.ExpectAbsent = true
	} else {
		req.Expected = *expected
	}
	body, _ := json.Marshal(req)
	resp, err := c.write(ctx, http.MethodPost, key, body)
	if err != nil {
		return false, "", err
	}
	return resp.Swapped != nil && *resp.Swapped, resp.Value, nil
}

// Members returns the cluster configuration as the leader sees it.
func (c *Client) Members(ctx context.Context) (*server.MembersResponse, error) {
	return c.members(ctx, http.MethodGet, "/v1/members", nil)
}

// AddMember adds a server, which must already be running with -join, at
// base URL addr. It returns once the change has committed.
func (c *Client) AddMember(ctx context.Context, id, addr string) (*server.MembersResponse, error) {
	body, _ := json.Marshal(server.AddMemberRequest{ID: id, Addr: addr})
	return c.members(ctx, http.MethodPost, "/v1/members", body)
}

// RemoveMember removes a server and returns once the change has committed.
func (c *Client) RemoveMember(ctx context.Context, id string) (*server.MembersResponse, error) {
	return c.members(ctx, http.MethodDelete, "/v1/members/"+url.PathEscape(id), nil)
}

// TransferLeadership moves leadership to target, or to the most up-to-date
// voter when target is empty, and returns the configuration with the new
// leader.
func (c *Client) TransferLeadership(ctx context.Context, target string) (*server.MembersResponse, error) {
	body, _ := json.Marshal(server.TransferRequest{Target: target})
	return c.members(ctx, http.MethodPost, "/v1/leader/transfer", body)
}

func (c *Client) members(ctx context.Context, method, path string, body []byte) (*server.MembersResponse, error) {
	raw, err := c.doRaw(ctx, method, path, body, nil, routeLeader)
	if err != nil {
		return nil, err
	}
	var mr server.MembersResponse
	if err := json.Unmarshal(raw, &mr); err != nil {
		return nil, fmt.Errorf("client: decode response: %w", err)
	}
	return &mr, nil
}

// Status fetches /v1/status from one endpoint as raw JSON.
func (c *Client) Status(ctx context.Context, endpoint string) (json.RawMessage, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(endpoint, "/")+"/v1/status", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("client: status %s: %s", resp.Status, bytes.TrimSpace(b))
	}
	return b, nil
}

func (c *Client) write(ctx context.Context, method, key string, body []byte) (*server.KVResponse, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.seq++
	headers := map[string]string{
		server.HeaderClientID: c.clientID,
		server.HeaderSeq:      strconv.FormatUint(c.seq, 10),
	}
	return c.do(ctx, method, "/v1/kv/"+url.PathEscape(key), body, headers, routeLeader)
}

// APIError is a non-retryable error returned by the server.
type APIError struct {
	Status  int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("kv: %d: %s", e.Status, e.Message) }

// do sends a KV request (see doRaw) and decodes the response.
func (c *Client) do(ctx context.Context, method, path string, body []byte, headers map[string]string, r route) (*server.KVResponse, error) {
	raw, err := c.doRaw(ctx, method, path, body, headers, r)
	if err != nil {
		return nil, err
	}
	var kr server.KVResponse
	if err := json.Unmarshal(raw, &kr); err != nil {
		return nil, fmt.Errorf("client: decode response: %w", err)
	}
	return &kr, nil
}

// doRaw sends a request, retrying on other nodes until ctx expires, and
// returns the body of a 200 or 404 response. With routeAny the first
// reachable node answers (stale reads); with routeSpread requests rotate
// over every endpoint (follower reads).
func (c *Client) doRaw(ctx context.Context, method, path string, body []byte, headers map[string]string, r route) ([]byte, error) {
	backoff := c.backoff
	var lastErr error
	for attempt := 0; ; attempt++ {
		endpoint := c.pick(attempt, r)
		resp, retry, err := c.once(ctx, endpoint, method, path, body, headers, r != routeLeader)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if !retry {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("client: %w (last error: %w)", ctx.Err(), lastErr)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 500*time.Millisecond)
	}
}

// routeFor picks where a read with the given consistency goes.
func routeFor(consistency Consistency) route {
	switch consistency {
	case Stale:
		return routeAny
	case Follower, FollowerLease:
		return routeSpread
	}
	return routeLeader
}

func (c *Client) pick(attempt int, r route) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r == routeSpread {
		e := c.endpoints[c.rr%len(c.endpoints)]
		c.rr++
		return e
	}
	if c.leader != "" {
		return c.leader
	}
	return c.endpoints[attempt%len(c.endpoints)]
}

func (c *Client) setLeader(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leader = addr
}

func (c *Client) once(ctx context.Context, endpoint, method, path string, body []byte,
	headers map[string]string, anyNode bool) ([]byte, bool, error) {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint+path, rd)
	if err != nil {
		return nil, false, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		c.setLeader("")
		return nil, true, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, true, err
	}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusNotFound:
		if !anyNode {
			c.setLeader(endpoint)
		}
		return raw, false, nil
	case http.StatusMisdirectedRequest:
		var er server.ErrorResponse
		_ = json.Unmarshal(raw, &er)
		c.setLeader(er.LeaderAddr)
		return nil, true, errors.New("not leader")
	case http.StatusConflict: // membership change in progress
		return nil, true, fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(raw))
	case http.StatusServiceUnavailable, http.StatusGatewayTimeout, http.StatusBadGateway:
		c.setLeader("")
		return nil, true, fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(raw))
	default:
		var er server.ErrorResponse
		if json.Unmarshal(raw, &er) != nil || er.Error == "" {
			er.Error = string(bytes.TrimSpace(raw))
		}
		return nil, false, &APIError{Status: resp.StatusCode, Message: er.Error}
	}
}
