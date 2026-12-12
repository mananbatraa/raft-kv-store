package httpraft

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mananbatraa/raft-kv-store/raft"
)

type echoHandler struct{}

func (echoHandler) HandleRequestVote(a *raft.RequestVoteArgs) *raft.RequestVoteReply {
	return &raft.RequestVoteReply{Term: a.Term, VoteGranted: a.CandidateID == "good"}
}

func (echoHandler) HandleAppendEntries(a *raft.AppendEntriesArgs) *raft.AppendEntriesReply {
	return &raft.AppendEntriesReply{Term: a.Term, Success: len(a.Entries) == 2, ConflictIndex: a.Entries[1].Index}
}

func (echoHandler) HandleInstallSnapshot(a *raft.InstallSnapshotArgs) *raft.InstallSnapshotReply {
	return &raft.InstallSnapshotReply{Term: a.Term + uint64(len(a.Data))}
}

func (echoHandler) HandleTimeoutNow(a *raft.TimeoutNowArgs) *raft.TimeoutNowReply {
	return &raft.TimeoutNowReply{Term: a.Term + uint64(len(a.LeaderID))}
}

func (echoHandler) HandleReadIndex(a *raft.ReadIndexArgs) *raft.ReadIndexReply {
	return &raft.ReadIndexReply{Term: a.Term, Success: a.From == "f", Index: a.Term * 10, LeaderID: "l"}
}

func TestRoundTrip(t *testing.T) {
	ts := httptest.NewServer(Handler(echoHandler{}))
	defer ts.Close()
	tr := NewTransport(map[string]string{"p": ts.URL + "/"})
	ctx := context.Background()

	rv, err := tr.RequestVote(ctx, "p", &raft.RequestVoteArgs{Term: 4, CandidateID: "good"})
	if err != nil || !rv.VoteGranted || rv.Term != 4 {
		t.Fatalf("RequestVote = %+v, %v", rv, err)
	}
	ae, err := tr.AppendEntries(ctx, "p", &raft.AppendEntriesArgs{Term: 2, Entries: []raft.Entry{
		{Index: 1, Term: 1, Data: []byte("a")}, {Index: 2, Term: 2, Type: raft.EntryNoop},
	}})
	if err != nil || !ae.Success || ae.ConflictIndex != 2 {
		t.Fatalf("AppendEntries = %+v, %v", ae, err)
	}
	is, err := tr.InstallSnapshot(ctx, "p", &raft.InstallSnapshotArgs{Term: 1, Data: []byte("abc")})
	if err != nil || is.Term != 4 {
		t.Fatalf("InstallSnapshot = %+v, %v", is, err)
	}
	tn, err := tr.TimeoutNow(ctx, "p", &raft.TimeoutNowArgs{Term: 7, LeaderID: "n1"})
	if err != nil || tn.Term != 9 {
		t.Fatalf("TimeoutNow = %+v, %v", tn, err)
	}
	ri, err := tr.ReadIndex(ctx, "p", &raft.ReadIndexArgs{Term: 3, From: "f"})
	if err != nil || !ri.Success || ri.Index != 30 || ri.LeaderID != "l" {
		t.Fatalf("ReadIndex = %+v, %v", ri, err)
	}
}

func TestErrors(t *testing.T) {
	ts := httptest.NewServer(Handler(echoHandler{}))
	defer ts.Close()
	tr := NewTransport(map[string]string{"p": ts.URL, "dead": "http://127.0.0.1:1"})
	ctx := context.Background()
	if _, err := tr.RequestVote(ctx, "nobody", &raft.RequestVoteArgs{}); err == nil {
		t.Fatal("unknown peer should fail")
	}
	if _, err := tr.RequestVote(ctx, "dead", &raft.RequestVoteArgs{}); err == nil {
		t.Fatal("unreachable peer should fail")
	}
	resp, err := http.Post(ts.URL+PathRequestVote, contentType, strings.NewReader("not gob"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("garbage body: %s", resp.Status)
	}
	resp, err = http.Get(ts.URL + PathRequestVote)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET: %s", resp.Status)
	}
	// Non-200 from a peer surfaces as an error.
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "nope", http.StatusTeapot)
	}))
	defer bad.Close()
	tr2 := NewTransport(map[string]string{"b": bad.URL})
	if _, err := tr2.AppendEntries(ctx, "b", &raft.AppendEntriesArgs{}); err == nil || !strings.Contains(err.Error(), "418") {
		t.Fatalf("err = %v", err)
	}
}
