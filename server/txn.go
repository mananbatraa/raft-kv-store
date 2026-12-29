package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/mananbatraa/raft-kv-store/kv"
)

// TxnResponse is the body of POST /v1/txn. A transaction whose conditions
// did not hold is still a 200: Succeeded is false and Results are those of
// its else branch.
type TxnResponse struct {
	Succeeded bool             `json:"succeeded"`
	Results   []kv.TxnOpResult `json:"results"`
	Index     uint64           `json:"index"`
}

// handleTxn serves POST /v1/txn; the body is a kv.Txn. ?consistency=
// applies to read-only transactions, which skip the log.
func (a *API) handleTxn(w http.ResponseWriter, r *http.Request, ts Transactional) {
	mode, ok := a.readMode(w, r)
	if !ok {
		return
	}
	req := kv.TxnRequest{Mode: mode}
	if req.ClientID, req.Seq, ok = clientIdentity(w, r); !ok {
		return
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxValueBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req.Txn); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeJSON(w, http.StatusRequestEntityTooLarge, ErrorResponse{Error: "transaction too large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "invalid JSON body: " + err.Error()})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.opts.RequestTimeout)
	defer cancel()
	res, err := ts.Txn(ctx, req)
	if err != nil {
		a.writeError(w, err)
		return
	}
	resp := TxnResponse{Succeeded: res.Txn.Succeeded, Results: res.Txn.Results, Index: res.Index}
	if resp.Results == nil { // restored from a snapshot, which drops empty slices
		resp.Results = []kv.TxnOpResult{}
	}
	writeJSON(w, http.StatusOK, resp)
}
