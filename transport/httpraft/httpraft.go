// Package httpraft carries Raft RPCs over HTTP with gob-encoded bodies.
package httpraft

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/mananbatraa/raft-kv-store/raft"
)

// Paths served by Handler.
const (
	PathRequestVote     = "/raft/request-vote"
	PathAppendEntries   = "/raft/append-entries"
	PathInstallSnapshot = "/raft/install-snapshot"
	PathTimeoutNow      = "/raft/timeout-now"
	PathReadIndex       = "/raft/read-index"
	contentType         = "application/x-gob"
	// MaxBodyBytes bounds an RPC body. Snapshots arrive in chunks of
	// raft.Config.SnapshotChunkSize, so this only needs headroom over that.
	MaxBodyBytes = 256 << 20
)

// Transport implements raft.Transport over HTTP. It also implements
// raft.PeerAddressSetter, so servers added at runtime become reachable.
type Transport struct {
	mu     sync.RWMutex
	peers  map[string]string // node ID -> base URL, e.g. http://n1:8080
	client *http.Client
}

// SetPeerAddr implements raft.PeerAddressSetter.
func (t *Transport) SetPeerAddr(id, addr string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.peers[id] = strings.TrimRight(addr, "/")
}

// PeerAddr returns the base URL of a peer, if known.
func (t *Transport) PeerAddr(id string) (string, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	u, ok := t.peers[id]
	return u, ok
}

// NewTransport returns a transport that reaches peers at the given base URLs.
func NewTransport(peers map[string]string) *Transport {
	tr := &http.Transport{
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
	}
	cp := make(map[string]string, len(peers))
	for id, u := range peers {
		cp[id] = strings.TrimRight(u, "/")
	}
	return &Transport{peers: cp, client: &http.Client{Transport: tr}}
}

// RequestVote implements raft.Transport.
func (t *Transport) RequestVote(ctx context.Context, peer string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return post[raft.RequestVoteReply](ctx, t, peer, PathRequestVote, args)
}

// AppendEntries implements raft.Transport.
func (t *Transport) AppendEntries(ctx context.Context, peer string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return post[raft.AppendEntriesReply](ctx, t, peer, PathAppendEntries, args)
}

// InstallSnapshot implements raft.Transport.
func (t *Transport) InstallSnapshot(ctx context.Context, peer string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	return post[raft.InstallSnapshotReply](ctx, t, peer, PathInstallSnapshot, args)
}

// TimeoutNow implements raft.Transport.
func (t *Transport) TimeoutNow(ctx context.Context, peer string, args *raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error) {
	return post[raft.TimeoutNowReply](ctx, t, peer, PathTimeoutNow, args)
}

// ReadIndex implements raft.Transport.
func (t *Transport) ReadIndex(ctx context.Context, peer string, args *raft.ReadIndexArgs) (*raft.ReadIndexReply, error) {
	return post[raft.ReadIndexReply](ctx, t, peer, PathReadIndex, args)
}

func post[R any](ctx context.Context, t *Transport, peer, path string, args any) (*R, error) {
	base, ok := t.PeerAddr(peer)
	if !ok {
		return nil, fmt.Errorf("httpraft: unknown peer %q", peer)
	}
	var body bytes.Buffer
	if err := gob.NewEncoder(&body).Encode(args); err != nil {
		return nil, fmt.Errorf("httpraft: encode: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, &body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("httpraft: %s %s: %s: %s", peer, path, resp.Status, bytes.TrimSpace(msg))
	}
	reply := new(R)
	if err := gob.NewDecoder(resp.Body).Decode(reply); err != nil {
		return nil, fmt.Errorf("httpraft: decode reply: %w", err)
	}
	return reply, nil
}

// Handler serves Raft RPCs for h.
func Handler(h raft.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST "+PathRequestVote, serve(h.HandleRequestVote))
	mux.Handle("POST "+PathAppendEntries, serve(h.HandleAppendEntries))
	mux.Handle("POST "+PathInstallSnapshot, serve(h.HandleInstallSnapshot))
	mux.Handle("POST "+PathTimeoutNow, serve(h.HandleTimeoutNow))
	mux.Handle("POST "+PathReadIndex, serve(h.HandleReadIndex))
	return mux
}

func serve[A, R any](fn func(*A) *R) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		args := new(A)
		if err := gob.NewDecoder(http.MaxBytesReader(w, r.Body, MaxBodyBytes)).Decode(args); err != nil {
			status := http.StatusBadRequest
			var mbe *http.MaxBytesError
			if errors.As(err, &mbe) {
				status = http.StatusRequestEntityTooLarge
			}
			http.Error(w, "decode: "+err.Error(), status)
			return
		}
		reply := fn(args)
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(reply); err != nil {
			http.Error(w, "encode: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", contentType)
		_, _ = w.Write(buf.Bytes())
	})
}
