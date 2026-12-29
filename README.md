# raft-kv-store

A distributed, strongly consistent key-value store in Go, built on an
implementation of the **Raft consensus algorithm written from scratch** (no
etcd/raft or hashicorp/raft). It includes leader election with pre-vote and
check-quorum, log replication with fast conflict backtracking, a
**write-ahead log with group commit**, snapshots with log compaction,
**single-server membership changes** with learner catch-up,
**leadership transfer** (TimeoutNow), **linearizable reads via ReadIndex**
opt-in **leader leases** (reads with no quorum round trip, about 2x read
throughput), **linearizable follower reads** (any node serves the read
after asking the leader for a read index, batched per follower),
**atomic multi-key transactions** (compare / then / else in one log entry,
with an optimistic read-modify-write loop in the Go client),
**ordered prefix scans and resumable watch streams** (list a prefix, then
follow its changes over server-sent events from any node, resuming on
another node by log index), and **Prometheus metrics** with alert rules and a provisioned **Grafana
dashboard**.
It is tested against a fault-injecting simulated network, and every
concurrent history is checked for **linearizability with
[porcupine](https://github.com/anishathalye/porcupine)**, Jepsen-style.

```
$ docker compose up -d --build
$ go run ./cmd/kvctl put greeting hello
OK
$ go run ./cmd/kvctl get greeting
hello
$ docker compose stop n2            # stop the leader; it hands off first
$ go run ./cmd/kvctl append greeting ", world"
hello, world
$ go run ./cmd/kvctl list                                # keys in order
greeting	hello, world
$ go run ./cmd/kvctl watch users/ &                      # follow a prefix
$ go run ./cmd/kvctl put users/1 ada
1042	put	users/1	ada
$ go run ./cmd/kvctl transfer-leader n3                 # move leadership
$ docker compose --profile join up -d n4                # a spare server
$ go run ./cmd/kvctl add-member n4 http://n4:8080       # grow to 4 voters
$ go run ./cmd/kvctl remove-member n1                   # shrink again
```

## Features

| Area | What's implemented |
|------|--------------------|
| Leader election | Randomised timeouts, **pre-vote** (a rejoining partitioned node can't depose a healthy leader), **check-quorum** (a leader that loses its majority steps down), **leader stickiness** (followers ignore vote requests while they hear from a live leader) |
| Replication | Per-peer replicator goroutines with batching (up to 512 entries/RPC), **fast backtracking** by conflicting term, commit only of current-term entries (§5.4.2), leader no-op on election |
| Persistence | Append-only **write-ahead log** (CRC-framed records, torn-tail recovery, corruption detection); **group commit**: concurrent proposals share one fsync, and the leader replicates before its own fsync finishes (thesis §10.2.1); followers fsync before acknowledging |
| Snapshots | Service-driven snapshots when the WAL exceeds a threshold, log compaction (WAL rewrite), chunked, resumable `InstallSnapshot` for lagging followers, crash between snapshot and WAL rewrite reconciled on restart |
| Membership | **Single-server add/remove** (thesis §4.1) through the log; new servers catch up as **non-voting learners** first; a leader can remove itself; uncommitted changes revert when overwritten; admin API + `kvctl add-member/remove-member` |
| Leadership transfer | **TimeoutNow** (thesis §3.10): the leader stops taking writes, catches the target up and tells it to campaign at once; abandoned after an election timeout. Used by `POST /v1/leader/transfer` / `kvctl transfer-leader`, on `SIGTERM` (graceful shutdown) and when a leader removes itself |
| Observability | `GET /metrics` (Prometheus): term, commit/applied/stable index, apply lag, role, elections, WAL fsync latency and **group-commit batch size**, per-RPC latency, HTTP latency by route; alert rules (no leader, election storms, lagging follower, slow fsync, 5xx rate) checked with `promtool test rules` in CI; provisioned **Grafana dashboard** (24 panels); a test checks every dashboard and alert query against the series a node really exports |
| Reads | **ReadIndex** (linearizable, no log write), **leader-lease reads** (linearizable under a clock-drift bound, no network round trip while the lease holds, falls back to ReadIndex), **follower reads** (linearizable on any node: one forwarded ReadIndex RPC per batch of concurrent reads, optionally answered from the leader's lease), log reads (linearizable, slower), stale local reads (fast, any node, may be stale) |
| KV semantics | `get`, `put`, `append`, `delete`, `cas` (incl. create-if-absent); keys kept in a B-tree index for **ordered prefix scans** with cursor paging and a byte budget per page |
| Transactions | `POST /v1/txn`: if every condition holds (`equal`, `not_equal`, `exists`, `absent`) run one list of operations, else another, **atomically** as a single log entry; read-only transactions skip the log and give a **consistent multi-key snapshot from any node**; `client.Update` runs a Go function as a **serializable transaction** with optimistic concurrency and retries |
| Watch | `GET /v1/watch` streams changes to a prefix as **server-sent events** whose ids are Raft log indexes, so every node reports the same events with the same ids and a client **resumes on any node** (`?from=` or a browser `EventSource`'s `Last-Event-ID`). Bounded per-node history (no per-watcher buffers), progress events as keep-alives and resume points, `410 Gone` when a watcher fell behind the history or the node installed a snapshot; Go client watch that fails over between nodes with no lost or repeated events |
| Exactly-once writes | Client ID + sequence number dedup table, replicated and included in snapshots, deterministic bounded eviction |
| API | JSON over HTTP; followers answer `421` with the leader's address; Go client follows hints and retries safely |
| Testing | Simulated network (partitions, drops, delays, reordering, black holes, crashes), seeded and replayable; porcupine linearizability checker, including under **membership churn** and **leadership transfers**; WAL fuzz test; race detector in CI; docker-compose smoke test with leader failover, adding/removing a server, leadership transfer and metrics |

## Architecture

```mermaid
flowchart LR
    subgraph Client side
        C[Go client / kvctl / kvbench]
    end
    subgraph Node["kvnode (one per replica)"]
        API[server: HTTP API<br/>/v1/kv/key, /v1/members,<br/>/v1/leader/transfer, /metrics]
        M[metrics<br/>Prometheus registry]
        KV[kv.Server<br/>state machine, dedup,<br/>waiters, snapshots]
        R[raft.Node<br/>election, replication,<br/>membership, ReadIndex]
        P[persister<br/>group commit]
        S[(FileStorage<br/>wal + snapshot)]
        T[httpraft transport<br/>/raft/*]
    end
    C -- "PUT/GET/POST/DELETE" --> API
    API -- "Propose / Get" --> KV
    KV -- "Propose, ReadIndex, Snapshot" --> R
    R -- "ApplyMsg (committed entries, snapshots)" --> KV
    R -- "new entries" --> P
    P -- "one fsync per batch" --> S
    R -- "votes, follower appends, snapshots" --> S
    R <-- "RequestVote / AppendEntries /<br/>InstallSnapshot / TimeoutNow" --> T
    T <--> Peers[(other replicas)]
    M -. "times WAL appends, RPCs,<br/>reads Status at scrape" .- R
    Prom[(Prometheus)] -- "GET /metrics" --> API
    Graf[(Grafana)] -- "PromQL" --> Prom
```

A write goes: client → leader's API → `kv.Server.Propose` → `raft.Node.Propose`
(append to the in-memory log) → in parallel, the persister appends everything
proposed since its last fsync to the WAL in one record and one fsync, and the
replicators send `AppendEntries` (followers fsync before replying) → once a
majority, counting the leader only for entries it has fsynced, has the entry,
the leader advances its commit index → the applier delivers the entry on the
apply channel → the state machine applies it (deduplicating by client
ID/sequence) → the waiting request gets its result.

A membership change goes: `POST /v1/members` on the leader → the leader
replicates to the new server as a learner (not counted in any quorum) in
rounds until a round completes within an election timeout → it appends a
configuration entry, which every node uses as soon as it is in its log → the
change commits under the new configuration.

A leadership transfer goes: `POST /v1/leader/transfer` on the leader → the
leader refuses new proposals (`503`, clients retry) → it replicates until
the target's log matches its own → it sends `TimeoutNow` → the target starts
an election immediately in the next term, skipping pre-vote, and wins
because its log is as up-to-date as any → the old leader steps down on the
higher term. If the target has not won within an election timeout, the
transfer is abandoned and the old leader takes writes again.

A linearizable read goes: leader records its commit index → confirms it is
still leader with one heartbeat round acknowledged by a majority → waits until
the state machine has applied that index → reads local state. No log entry,
no disk write.

### Package layout

| Path | Responsibility |
|------|----------------|
| `raft/` | Consensus: `node.go` (state, persistence, group commit, applier), `election.go` (pre-vote, voting), `replication.go` (AppendEntries), `snapshot.go` (chunked InstallSnapshot), `membership.go` (configuration changes, learners), `transfer.go` (leadership transfer), `readindex.go`, `lease.go` (leader leases), `followerread.go` (forwarded ReadIndex, batching), `storage.go` (Storage interface, memory storage), `wal.go` (write-ahead log file storage) |
| `kv/` | Replicated state machine (`statemachine.go`, with the B-tree key index), the server that drives it through Raft (`server.go`), transactions (`txn.go`), range scans and the watch history (`watch.go`) |
| `simnet/` | In-process fault-injecting network used by the tests |
| `internal/lincheck/` | Porcupine model and history recorder |
| `internal/metrics/` | Prometheus registry, scrape-time state collector, timing decorators for Storage and Transport |
| `deploy/prometheus/` | Scrape config, alert rules and `promtool` rule tests |
| `transport/httpraft/` | Raft RPCs over HTTP (gob bodies) |
| `server/` | Client-facing JSON HTTP API, SSE watch streams (`watch.go`), transactions (`txn.go`) |
| `client/` | Go client with leader discovery, retries and idempotent writes; list and failover-aware watch (`watch.go`); transactions and `Update` (`txn.go`) |
| `cmd/kvnode`, `cmd/kvctl`, `cmd/kvbench` | Server, CLI, load generator |

## Running

### docker compose (3 nodes)

```sh
docker compose up -d --build            # nodes on localhost:8081-8083
./scripts/smoke.sh                       # write, failover, restart, add/remove n4, transfer, metrics
docker compose --profile monitoring up -d  # Prometheus (:9090) + Grafana (:3000)
./scripts/monitoring-smoke.sh              # targets up, rules loaded, dashboard live
docker compose -f docker-compose.yml -f docker-compose.5node.yml up -d   # 5 nodes
```

### Dashboard

`docker compose --profile monitoring up -d` starts Prometheus (scraping every
node, with the alert rules) and Grafana with the dashboard provisioned as the
home page at <http://localhost:3000> (anonymous read-only access). The
screenshot below is a real run: 8 `kvbench` clients for 2.5 minutes, a
leadership transfer from n1 to n2 about 80 s in, then `docker compose kill
n2` (the leader, no hand-off) and a restart 15 s later. The orange
bands are leader changes; n2 catching up after the restart shows as the
~30,000-entry spike in follower lag and the `install_snapshot` RPCs. The
benchmark finished with 511,569 operations and 0 errors.

![Grafana dashboard during a leadership transfer and a leader crash](docs/grafana-dashboard.png)

Rows: **Cluster** (current leader, term, members, learners, elections,
leader by node, commit throughput), **Replication** (commit index, follower
lag, apply lag, RPC p99 latency and errors by type), **Client API** (requests
by route and status, p50/p99 latency), **Storage** (WAL fsync p50/p99,
group-commit batch size, WAL size, snapshots, keys). `cluster` and
`instance` variables filter every panel.

### Locally

```sh
make build
for i in 1 2 3; do
  KV_ID=n$i KV_PEERS=n1=localhost:8081,n2=localhost:8082,n3=localhost:8083 \
  KV_LISTEN=:808$i KV_DATA_DIR=./data/n$i ./bin/kvnode &
done
./bin/kvctl put k v && ./bin/kvctl get k && ./bin/kvctl status

# Add a fourth server: start it with -join, then add it through the leader.
./bin/kvnode -id n4 -join -listen :8084 -data-dir ./data/n4 \
  -peers n1=http://localhost:8081,n2=http://localhost:8082,n3=http://localhost:8083,n4=http://localhost:8084 &
./bin/kvctl add-member n4 http://localhost:8084
./bin/kvctl members
./bin/kvctl transfer-leader n2         # or no ID: the most up-to-date voter
```

A server started with `-join` never campaigns and waits to be added; once a
configuration exists in its data directory, the flag and `-peers` member list
are ignored on restart (addresses in `-peers` are still used to reach peers).

### HTTP API

| Method & path | Body | Result |
|---|---|---|
| `GET /v1/kv/{key...}?consistency=index\|lease\|follower\|follower-lease\|log\|stale` | | `200 {"key","value","found":true,"index"}` or `404` |
| `PUT /v1/kv/{key...}` | raw value | `200` |
| `POST /v1/kv/{key...}` | `{"op":"append","value":"..."}` | `200` with the new value |
| `POST /v1/kv/{key...}` | `{"op":"cas","expected":"old","value":"new"}` or `{"op":"cas","expect_absent":true,"value":"new"}` | `200 {"swapped":true\|false, "value": current}` |
| `DELETE /v1/kv/{key...}` | | `200 {"found": existed}` |
| `POST /v1/txn?consistency=` | `{"compare":[...],"then":[...],"else":[...]}` | `200 {"succeeded":true\|false,"results":[...],"index"}` (see [Transactions](#transactions)) |
| `GET /v1/keys?prefix=&after=&limit=&consistency=` | | `200 {"items":[{"key","value"}],"more":bool,"index"}` in key order; page with `after=<last key>`; `limit` 1–10,000 (default 1,000), pages also stop at ~2 MiB |
| `GET /v1/watch?prefix=&from=&consistency=` | | `text/event-stream` of `put` / `delete` / `progress` events (see [Watching keys](#watching-keys)) |
| `GET /v1/members` | | `{"members":[{"id","addr"}],"leader_id"}` |
| `POST /v1/members` | `{"id":"n4","addr":"http://n4:8080"}` | `200` once the server has caught up and the change has committed |
| `DELETE /v1/members/{id}` | | `200` once committed (removing the leader makes it step down and hand off) |
| `POST /v1/leader/transfer` | optional `{"target":"n2"}` | `200` with members and the new `leader_id` once the target has won |
| `GET /metrics` | | Prometheus text format |
| `GET /v1/status` | | node role, term, leader, commit/applied/stable index, snapshot index, WAL size, members |
| `GET /healthz` | | `200` |

Keys may contain `/` (`/v1/kv/users/42/name` is the key `users/42/name`);
percent-encode keys that contain `//`, `.`/`..` segments or reserved
characters, as the Go client and `kvctl` always do, so the router does not
clean the path. An empty key is a `400`.

Writes accept `X-Client-ID` and `X-Request-Seq` headers; a retried request
with the same pair is applied at most once and returns the original result.
Errors: `421` not leader (body has `leader_id` and `leader_addr`), `503`
leadership lost mid-request or being transferred (safe to retry), `504` no
quorum in time, `409` another membership change is in progress or a
leadership transfer did not complete (retry), `400` invalid membership
change, transfer target or transaction, `413` a value or transaction is too
large, `410` a watch asked for events the node no longer
keeps, `429` the node is at its watcher limit.

### Transactions

```
$ kvctl put stock/apple 3
$ kvctl txn '{
    "compare": [{"key":"stock/apple","op":"equal","value":"3"}, {"key":"orders/17","op":"absent"}],
    "then":    [{"op":"put","key":"stock/apple","value":"2"}, {"op":"put","key":"orders/17","value":"apple"}],
    "else":    [{"op":"get","key":"stock/apple"}, {"op":"get","key":"orders/17"}]
  }'
{ "succeeded": true, "results": [{"op":"put","key":"stock/apple","found":true}, ...], "index": 1044 }
```

- Conditions are `equal`, `not_equal` (true for a missing key), `exists` and
  `absent`; operations are `get`, `put`, `append` and `delete`, run in order.
  `succeeded: false` is a normal `200` with the results of `else`.
- A transaction that can write goes through the leader and is applied at
  most once, like any other write. One that only reads takes
  `?consistency=`, so with `follower` any node serves the snapshot.
- Up to 128 entries per list. A transaction whose results exceed 4 MiB is
  undone and answered with `413`.

From Go, `Update` does the compare-and-retry for you:

```go
err := c.Update(ctx, func(tx *client.Tx) error {
    from, _, err := tx.Get("acct/ada")
    if err != nil {
        return err
    }
    to, _, err := tx.Get("acct/bob")
    if err != nil {
        return err
    }
    if num(from) < 10 {
        return errInsufficientFunds // nothing is written
    }
    tx.Put("acct/ada", str(num(from)-10))
    tx.Put("acct/bob", str(num(to)+10))
    return nil
})
```

It commits only if no key the function read has changed; otherwise the
failed attempt's `else` branch has already fetched the current values and
the function runs again on them. `GetMany` reads several keys as one
snapshot.

### Watching keys

```
$ curl -N 'localhost:8082/v1/watch?prefix=users/&consistency=follower'
id: 1041
event: progress
data: {"index":1041}

id: 1042
event: put
data: {"type":"put","key":"users/1","value":"ada","index":1042}

id: 1043
event: delete
data: {"type":"delete","key":"users/1","index":1043}
```

- **Every id is a Raft log index.** All replicas apply the same log, so a
  change has the same index on every node: a client that loses its node
  reconnects to any other with `?from=<last id + 1>` (a browser
  `EventSource` does this by itself with `Last-Event-ID`). `progress`
  events say "everything through this index has been sent"; they open the
  stream, follow each batch, and keep idle streams alive every 5 s, so a
  client watching a quiet prefix still has a recent resume point.
- **List, then watch.** To mirror a prefix, `GET /v1/keys` (paging if
  needed) and watch from the first page's `index + 1`. Pages may be read at
  different indexes, but events carry the key's full value, not a delta,
  so replaying them over the listing converges to the store's exact state
  (`TestListThenWatchConverges` checks this under concurrent writers).
  `?from=` omitted starts "now", read with `consistency` (default
  `index`; `follower` lets any node start the stream).
- **Bounded memory.** Each node keeps the last `KV_WATCH_HISTORY` change
  events (default 10,000) in a ring buffer; watchers read straight from it,
  with no per-watcher queue. A watcher that falls further behind, or asks
  for an index the node no longer has (including everything before a
  snapshot it installed), gets `410 Gone` / an `error` event with
  `compacted_index`: list again and watch from there. The Go client
  surfaces this as `client.ErrCompacted`.
- **Transactions stay whole.** A transaction sends one event per key it
  changed, with the net result, all carrying its index. Only the last has an
  `id:`, so a client cut off half-way resumes at the whole transaction; the
  Go client also skips the part it had already delivered.
- Watches are served by any node from its applied state, so events are
  committed and never rolled back; a follower's stream may trail the
  leader's by its apply lag. Puts, appends and successful CAS are `put`
  events with the new value; deleting an existing key is a `delete`; reads,
  failed CAS, deletes of missing keys and duplicate retries produce none.

### Configuration (environment, flags override)

| Variable | Default | Meaning |
|---|---|---|
| `KV_ID` | | this node's ID (must be in `KV_PEERS`) |
| `KV_PEERS` | | `id=url,...` for every member |
| `KV_JOIN` | `false` | start with no configuration and wait to be added (`POST /v1/members`) |
| `KV_LISTEN` | `:8080` | API + Raft listener |
| `KV_DATA_DIR` | `./data` | write-ahead log and snapshot directory |
| `KV_ELECTION_TIMEOUT` | `300ms` | minimum election timeout (actual: random in [T, 2T)) |
| `KV_HEARTBEAT_INTERVAL` | `50ms` | leader heartbeat period |
| `KV_RPC_TIMEOUT` | `200ms` | per-RPC timeout |
| `KV_REQUEST_TIMEOUT` | `3s` | per-client-request timeout |
| `KV_MAX_RAFT_STATE` | `8388608` | snapshot when the write-ahead log exceeds this many bytes (0 = never) |
| `KV_SNAPSHOT_CHUNK_SIZE` | `1048576` | max snapshot bytes per InstallSnapshot RPC when catching up a follower |
| `KV_WATCH_HISTORY` | `10000` | change events each node keeps for watchers to resume from |
| `KV_MAX_WATCHERS` | `1024` | concurrent watch streams per node (more get `429`) |
| `KV_READ_MODE` | `index` | default read consistency: `index`, `lease`, `follower`, `follower-lease`, `log` or `stale` |
| `KV_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |

## Testing

```sh
make test     # all tests
make race     # with the race detector (what CI runs)
make lint     # golangci-lint
RAFT_TEST_SEED=1733071234 go test ./raft -run TestFigure8Unreliable   # replay a failure
```

**Raft tests** (`raft/raft_test.go`) run clusters of 3–7 nodes over `simnet`
and cover: initial election and re-election, many elections under churn,
basic agreement, follower/leader failure, no commit without a majority,
concurrent proposals, rejoin of a stale leader, fast backup over 50-entry
divergent logs, RPC budget, persistence across full-cluster restarts, the
**Figure 8** scenario (reliable and unreliable with long reordering),
unreliable churn with crash-restart, pre-vote preventing disruption (and a
control test showing disruption without it), check-quorum step-down,
ReadIndex (including an isolated leader that must *not* serve a read), and
snapshot install under disconnects, crashes and an unreliable network.

**Leader lease tests** (`raft/lease_test.go`) show a leader answering a read
with every follower unreachable while its lease holds, and refusing once it
has run out; a new leader falling back to ReadIndex until a quorum has
acknowledged it; followers ignoring vote requests (without adopting the
term) while they hear from a leader, except the election a transfer started;
a restarted node withholding votes for an election timeout; and a leader
giving up its lease for the term once it has sent `TimeoutNow`.
`TestLeaseExpiresBeforeAnyNewLeader` is the safety check: it isolates a
leader that keeps serving lease reads, restarts the two followers that
acknowledged its lease (so they forget it) and brings back two nodes that
were away and want to campaign, then asserts the last lease read happened
before any new leader appeared. With the restart vote guard switched off
this test fails: a new leader is elected while the old one still serves
reads.

**Follower read tests** (`raft/followerread_test.go`) check that every
node gets a read index at or above the latest committed write; that 200
concurrent reads on one follower share a handful of RPCs (2–5 in practice);
that a follower cut off from the leader fails instead of serving local
state; that a follower stuck in a minority with a **deposed leader** cannot
read through it while the majority has moved on (the old leader cannot
confirm a quorum); that stopping a follower with reads in flight returns
promptly; and that `follower-lease` reads are answered from the leader's
lease. `TestFollowerReadSeesLatestWrite` (kv) reads on every node right
after each write commits, and the linearizability tests below serve reads
on random nodes. With the follower returning its local state instead of
waiting for the read index, both the kv test and
`TestLinearizableFollowerReads` fail.

**Chunked snapshot tests** (`raft/snapshot_test.go`) drive the follower
side directly: nothing is installed before the final chunk, duplicate and
overlapping chunks (lost replies) are absorbed, a gap is answered with the
offset the follower needs, a chunk of a newer snapshot or from a new leader
restarts the transfer at 0, and a final chunk that contradicts the buffer is
dropped instead of installed. Cluster tests send real snapshots in 64-byte
chunks (~70 chunks per transfer) over reliable and lossy networks and check
no chunk exceeds the limit.

**Membership tests** (`raft/membership_test.go`) add a server (and check the
quorum grows: 3 of 4 commit, 2 of 4 do not), add one that must be brought up
to date with a snapshot and keep the configuration across a full restart
after it was compacted, remove a follower that keeps running (pre-vote stops
it disrupting the term), remove the leader, revert an uncommitted change made
by an isolated leader (`ErrConfigChangeLost`), refuse concurrent changes, and
give up cleanly on an unreachable new server.

**Leadership transfer tests** (`raft/transfer_test.go`) move leadership to a
named follower in under an election timeout with exactly one new term, pick
the most up-to-date voter when no target is given, catch up a target that
was 20 entries behind before sending `TimeoutNow`, give up on an unreachable
target after an election timeout (refusing proposals meanwhile, then serving
again), reject transfers from followers and to non-members, and check that a
leader that removes itself hands off within a round trip.

**Metrics tests** (`internal/metrics/`) check every scrape-time gauge
against a known status, lint the registry, check the WAL and RPC decorators
(including that the HTTP transport keeps learning peer addresses through the
wrapper), and scrape a live 3-node cluster to check that request metrics are
labelled by route, never by key. `queries_test.go` extracts every PromQL
expression from the Grafana dashboard (panels, variables, annotations) and
the alert rules and checks each `raftkv_*` series name, label matcher and
`by`/`on` label against what a node's registry actually exports, so renaming
a metric fails `go test` instead of leaving an empty panel or a silent alert
(a companion test makes sure the checker rejects typos). In CI,
`scripts/monitoring-smoke.sh` starts Prometheus and Grafana next to the
cluster and checks all three nodes are scraped, the rules load, and the
dashboard is provisioned and returns data through Grafana's datasource.

**Storage tests** (`raft/storage_test.go`) run one contract against the
memory and WAL storage, cut the last WAL record in half (torn write), flip a
byte mid-file (must be reported, not silently truncated), fuzz the WAL
decoder (`FuzzReplayWAL`), reconcile a snapshot newer than the log, and
check group commit (1,280 concurrent proposals took 2 fsyncs in one run).

**Deterministic simulation.** The unchanged code of the nodes and the client
also runs inside
[deterministic-sim-tester](https://github.com/mananbatraa/deterministic-sim-tester),
which crashes nodes, cuts power, delays disks and splits the network from a
seed. It found three ways in which a power failure could hurt the WAL (a new
log whose directory was never fsynced, replayed records that were only in the
page cache, and a torn write that reads as zeros), all fixed with tests.

The test harness checks, on every applied entry, that no two nodes ever apply
different commands at the same index and that each node applies in order.

**Range and watch tests.** `kv/watch_unit_test.go` checks which commands
produce events (and that failed CAS, missing deletes and duplicate retries
do not), range paging with prefixes, cursors, limits and the byte budget,
the B-tree index against a sorted model through 3,000 random operations and
a snapshot restore, and the history ring's eviction and floor.
`kv/watch_test.go` runs clusters: watches on all three replicas report the
identical event sequence; a watch stopped part-way resumes on another node
with no gap or duplicate; a watcher that falls behind an 8-event history,
or a follower that caught up through `InstallSnapshot`, gets a
`CompactedError` and recovers by list + watch; **list in 4-key pages from a
follower while three writers hammer the prefix, watch from the first page's
index, and the mirror must equal the store**; watcher limits; and a blocked
watcher returning on shutdown. `server/watch_e2e_test.go` checks the SSE
wire format (ids equal indexes, progress keep-alives, `Last-Event-ID`),
`410`/`429` and bad parameters, paging through the Go client, and a Go
client watch that **survives the death of the node streaming it**: 40
sequential writes, the serving node stopped half-way, every value seen
exactly once and in order. The docker smoke test lists and watches on a
follower with `curl`.

**Transaction tests.** `kv/txn_unit_test.go` checks conditions, branch
order, net-effect events, undo of oversized transactions, retries across a
snapshot and that no batch limit splits a transaction's events.
`TestLinearizableTxns` and `TestLinearizableTxnsEverything` (below) use a
second porcupine model that is *not* split by key, so a torn multi-key read
or a lost update fails the check (`internal/lincheck/txn_test.go` feeds the
model both). `TestClientUpdateBankSurvivesFailover` moves money between
accounts from four clients while the leader is stopped and restarted:
every snapshot read from any node adds up to the same total, and the final
balances match the receipts the transfers wrote.
`TestClientWatchResumesInsideTxn` cuts a watch stream in the middle of a
transaction, twice.

**Linearizability tests** (`kv/cluster_test.go`) run 5–7 concurrent clients
doing random `get`/`put`/`append`/`delete` on a few hot keys while a
**nemesis** injects faults, record every operation's invocation and response
time, and check the history with porcupine:

| Test | Faults | Typical ops checked |
|---|---|---|
| `TestLinearizableReliable` | none | ~88,000 |
| `TestLinearizableUnreliable` | 10% request + 10% reply drops, random delay | ~800 |
| `TestLinearizablePartitions` | random majority/minority splits every 0.3–1s | ~97,000 |
| `TestLinearizableCrashRestart` | crash a minority, restart from persisted state | ~91,000 |
| `TestLinearizableSnapshots` | crashes + 4 KB snapshot threshold | ~108,000 |
| `TestLinearizableMembershipChanges` | remove a random member (sometimes the leader) and add it back, ~15 changes in 5 s | ~95,000 |
| `TestLinearizableMembershipAndPartitions` | membership churn + partitions + unreliable network + snapshots | ~900 |
| `TestLinearizableLeadershipTransfers` | leadership moved to a random voter every 50–250 ms, ~20 transfers in 4 s | ~26,000 |
| `TestLinearizableTransfersAndPartitions` | transfers + partitions + unreliable network + snapshots | ~550 |
| `TestLinearizableLeaseReads` | most reads through leases; drops, partitions, crashes (restarted voters) and snapshots, 5 nodes, 7 clients | ~900 |
| `TestLinearizableLeaseReadsWithTransfers` | lease reads + ~17 leadership transfers + partitions | ~14,000 |
| `TestLinearizableFollowerReads` | reads on random nodes via forwarded ReadIndex + partitions, 5 nodes, 7 clients | ~16,000 |
| `TestLinearizableFollowerReadsWithTransfers` | follower reads + ~15 leadership transfers (RPCs land on old leaders) | ~20,000 |
| `TestLinearizableFollowerReadsEverything` | follower reads + drops, partitions, crashes and snapshots | ~250–500 |
| `TestLinearizableFollowerLeaseReads` | follower reads answered from the leader's lease + drops, partitions, crashes, snapshots | ~400 |
| `TestLinearizableChunkedSnapshots` | partitions + crashes + unreliable network, snapshots streamed in 64-byte chunks | ~400 |
| `TestLinearizableTxns` | none; multi-key snapshot reads and conditional writes, about half of them conflicting | ~5,700 |
| `TestLinearizableTxnsEverything` | the same with drops, partitions, crashes and snapshots, 5 nodes | ~470 |
| `TestLinearizableEverything` | drops, partitions, crashes and snapshots at once, 5 nodes, 7 clients | ~1,000 |

Writes whose outcome a client never learns are recorded as "may have taken
effect at any later time"; a non-linearizable history fails the test and
writes porcupine's HTML visualisation.

## Benchmarks

Real 3-node cluster over HTTP on one machine (4 vCPU Xeon 2.3 GHz cloud VM),
fsync'd WAL, `kvbench` with 16 clients and 100-byte values, 8 s per
run. "Before" is the previous storage, which rewrote and fsynced the whole
Raft state on every append; both were measured back to back on the same
machine.

| Workload | Before | With WAL + group commit | Read p50 / p99 | Write p50 / p99 |
|---|---|---|---|---|
| 100% writes | 161 ops/s | **8,440 ops/s** (52×) | | 1.7 ms / 4.6 ms |
| 50% reads, ReadIndex | 822 ops/s | **10,450 ops/s** | 1.3 ms / 3.5 ms | 1.5 ms / 4.0 ms |
| 95% reads, ReadIndex | 2,090 ops/s | **15,860 ops/s** | 0.9 ms / 3.0 ms | 1.2 ms / 3.6 ms |
| 95% reads, log reads | 188 ops/s | **9,660 ops/s** | 1.5 ms / 4.1 ms | 1.5 ms / 4.1 ms |

Two things changed. Each append now writes only the new entries instead of
the whole log, and fsyncs are shared: while one fsync is in flight, every
proposal that arrives joins the next batch, and replication to followers
proceeds in parallel with the leader's own fsync. (In `TestGroupCommit`,
1,280 proposals from 32 goroutines needed 2 fsyncs.)

In-process 3-node cluster over `simnet` with no network delay (consensus +
state-machine overhead; `make bench`, parallel clients):

| Operation | Latency/op (parallel) | Throughput |
|---|---|---|
| `put` (through the log) | 49 µs | ~20,000 ops/s |
| `get`, ReadIndex | 27 µs | ~37,000 ops/s |
| `get`, through the log | 45 µs | ~22,000 ops/s |
| `get`, stale local | 0.11 µs | ~9M ops/s |

| `get`, leader lease | 0.40 µs | ~2.5M ops/s |
| `get` on a follower, `follower` | 50 µs | ~20,000 ops/s |
| `get` on a follower, `follower-lease` | 24 µs | ~42,000 ops/s |

Without leases, **ReadIndex is the cheapest linearizable read**: it costs
one heartbeat round instead of a log append, an fsync on a majority and an
apply. A lease removes that round as well (100x in-process).

**Transactions** cost about one operation however many keys they touch
(measured together on another run of the same benchmark, so compare within
this table):

| Operation | Latency/op (parallel) |
|---|---|
| `put`, 1 key | 53–57 µs |
| transaction, 8 puts | 50–53 µs |
| `get`, ReadIndex, 1 key | 38–39 µs |
| read-only transaction, 8 gets, ReadIndex | 38–39 µs |

**Leader-lease reads over HTTP** (same 3-node cluster on one machine as
above, `kvbench -clients 16 -duration 8s`, 100-byte values, two runs each,
back to back; loopback networking, so this is the CPU and scheduling cost of
the heartbeat round, and the gap grows with real network latency):

| Workload | ReadIndex | Lease | Read p50 / p99, ReadIndex | Read p50 / p99, lease |
|---|---|---|---|---|
| 100% reads | 11,890 ops/s | **24,410 ops/s** (2.1x) | 1.19 ms / 3.9 ms | **0.47 ms** / 3.2 ms |
| 95% reads | 8,590–8,910 ops/s | **15,550–15,930 ops/s** (1.8x) | 1.6 ms / 5.0 ms | **0.62 ms** / 4.2 ms |

During those runs the leader served 434,561 lease reads with 0 fallbacks to
ReadIndex: heartbeats every 50 ms keep renewing a 270 ms lease.

**Follower reads over HTTP.** Same machine, 3 `kvnode` processes each
pinned to its own vCPU (`taskset`) and `kvbench` on the fourth, 100% reads,
8 s per run, client spreading reads over all three nodes. "Leader CPU" is
the leader process's CPU time divided by reads served:

| Mode | 64 clients | 256 clients | Leader CPU / read (256) | Read p99 (256) |
|---|---|---|---|---|
| `index` | 18,680–19,200 ops/s | 36,380 ops/s | 26.8 µs (leader at 98%) | 24.4 ms |
| `follower` | 19,040–19,330 ops/s | 35,790 ops/s | 23.8 µs (−11%) | 20.7 ms |
| `lease` | 34,490–34,530 ops/s | 40,290 ops/s | 23.5 µs (leader at 95%) | 24.9 ms |
| `follower-lease` | 24,470–24,810 ops/s | 40,470 ops/s | 18.6 µs (−21%) | 17.9 ms |

On one 4-vCPU box the load generator tops out near 40k ops/s, so follower
reads do not raise throughput here; what they change is *where* the work
happens. The leader stops being the only node doing read work (followers
went from ~0.15 s to ~5 s of CPU per run), its CPU per read drops 11–21%,
and tail latency improves (p99 −15% and −28%). With 64 clients the extra
hop costs latency and plain `lease` stays faster. The payoff grows on
separate machines and across zones, where a client can read from the
replica next to it. Batching matters: allowing 2 or 4 forwarded RPCs in
flight per follower instead of 1 made batches smaller and `follower-lease`
10–20% slower, so one RPC in flight it is.

While measuring this, the Go client turned out to use `http.DefaultTransport`,
which keeps only **2 idle connections per host**: with reads spread over
three nodes, most requests opened a new TCP connection. The client now has
its own transport (256 idle per host); follower-read throughput with 128
clients went from 13,100–13,900 to 25,700 ops/s, while leader-only modes
barely moved (`index` 27,300 to 28,900).

**Key index cost.** Keeping keys in a B-tree (degree 32) next to the
hash map costs only inserts and deletes of keys; point reads and overwrites
stay on the map. State machine only, 1M operations, same machine:

| Operation | Map only (before) | Map + B-tree |
|---|---|---|
| put of a new key | 0.55 µs | 1.25 µs |
| overwrite of an existing key | 0.26 µs | 0.27 µs |
| range of 100 keys out of 100,000 | (not possible) | 10 µs |

The extra 0.7 µs per new key is under 1% of a replicated write (about
120 µs at 8,440 writes/s).

**Failover with and without leadership transfer** (docker-compose cluster,
300 ms election timeout; time from the stop/kill command until another node
accepts a write, three runs each):

| How the leader goes away | Time to first accepted write |
|---|---|
| `docker compose kill` (crash: followers wait out the election timeout) | 400–506 ms |
| `docker compose stop` (SIGTERM: leader transfers first) | 119–130 ms |

Most of the graceful number is the `docker compose stop` command itself; the
node's log shows the hand-off taking about 5 ms from `SIGTERM` to the new
leader's first heartbeat.

## Design decisions

- **From-scratch Raft, single mutex per node.** Simple to reason about;
  RPCs, disk-free work and delivery to the state machine happen outside the
  lock. One replicator goroutine per peer keeps at most one RPC in flight and
  batches everything proposed meanwhile, which also means heartbeats never
  queue behind each other.
- **Pre-vote + check-quorum together.** Pre-vote alone stops a partitioned
  node from inflating terms; check-quorum makes a minority leader step down
  so clients fail over quickly instead of timing out. Followers deny
  pre-votes while they have heard from a leader within the minimum election
  timeout (leader stickiness).
- **ReadIndex by default, leases opt-in.** ReadIndex only needs a quorum
  round trip and is safe under arbitrary timing; the leader's election no-op
  guarantees its commit index is current before it serves reads. Leases
  (`consistency=lease`, thesis §6.4.1) skip the round trip but are only
  linearizable if clock *rates* differ by less than `MaxClockDrift` (default
  10%; each node measures intervals on its own monotonic clock, so
  wall-clock offsets and NTP jumps do not matter) and every node uses the
  same election timeout. How the lease is made safe:
  - **Leader stickiness on real votes too.** A follower that heard from a
    leader less than a minimum election timeout ago ignores `RequestVote`
    entirely, without adopting the candidate's term (as etcd does with
    check-quorum), so a heartbeat a quorum acknowledged at time t rules out
    any other leader before t + election timeout.
  - **The lease is measured from the send time** of the acknowledged
    heartbeat, never the reply time, and lasts
    `ElectionTimeout × (1 − MaxClockDrift)` (270 ms with the defaults).
  - **A restarted node withholds votes for an election timeout**: it may
    have acknowledged the leader just before crashing and forgotten it. A
    test shows the overlap this prevents.
  - **Leadership transfer bypasses stickiness** (the `TimeoutNow` election
    is flagged), so a leader that has sent `TimeoutNow` serves no lease reads
    for the rest of its term, even if the transfer fails.
  - Without a valid lease (new leader, isolated leader, transfer in
    progress) a lease read falls back to ReadIndex, which renews the lease.
    `raftkv_raft_lease_reads_total` and `raftkv_raft_lease_read_fallbacks_total`
    count both paths.
- **Follower reads forward an index, not data** (thesis §6.4). A follower
  sends the leader a `ReadIndex` RPC; the leader confirms its leadership as
  for its own ReadIndex reads (or from its lease with `follower-lease`) and
  returns its commit index; the follower waits until it has applied that
  index and answers from its own state. No timing assumption beyond the
  leader's own read path. Concurrent reads on a follower share one RPC, but
  a read **never joins an RPC that is already in flight**: the leader may
  have picked that index before the read started, so the read waits for the
  next batch. A follower that cannot reach a leader returns `503`, and the
  client retries on another node. `raftkv_raft_follower_reads_total`,
  `raftkv_raft_read_index_forwards_total` (batching ratio) and
  `raftkv_raft_read_index_requests_total` (on the leader) show it working.
- **Exactly-once via sessions in the state machine.** Dedup state is part of
  the replicated state (and of snapshots), so a retry routed to a new leader
  after failover still sees the original result. Eviction is by least-recent
  log index, so every replica evicts the same sessions.
- **Transactions are one log entry, not a lock protocol.** With a single Raft
  group every command already runs alone on every replica, so a
  compare/then/else command is atomic without locks or two-phase commit.
  Interactive transactions are built on top, in the client, by comparing the
  *values* read. Comparing versions would be stricter for no gain: a
  function of the values it read gives the same answer if they are back to
  what they were. What `Update` does not cover is a range: keys that appear
  under a prefix after `List` are not detected.
- **Snapshots are taken by the service, installed by Raft.** Raft hands the
  snapshot to the service on the same ordered apply channel as entries, so the
  service never sees a snapshot and entries out of order.
- **Snapshots stream in resumable chunks.** A lagging follower receives the
  leader's snapshot in `KV_SNAPSHOT_CHUNK_SIZE` pieces (Raft Figure 13), each
  with its own RPC timeout, so state size is not bounded by one request or
  one timeout. Every reply carries the offset the follower expects next, so a
  lost reply costs one round trip instead of a restart. Partial snapshots
  are keyed by leader term and ID plus snapshot index and term, and are
  only installed when the final chunk arrives, so a crash or leader change
  mid-stream never leaves a half-applied state machine.
- **Group commit without a separate log thread per request.** Proposals only
  append to memory; one persister goroutine flushes everything new in a
  single WAL record. The leader counts itself towards a quorum only for
  entries it has fsynced, so an entry can commit on followers' disks while
  the leader's fsync is still running, and a leader crash before its fsync
  loses nothing that was acknowledged. Storage writes are serialised by a
  second mutex taken while holding the node mutex, so they reach disk in the
  order the log changed, without holding the node mutex during fsync.
- **One WAL file, rewritten on snapshot.** Segmenting would avoid rewriting
  the retained suffix, but snapshots already bound the log, and a single
  file keeps recovery simple: replay records and truncate an unreadable
  tail. A tail is only what nothing intact follows; anything else is reported
  as corruption. Opening fsyncs the log and its directory before the node acts
  on what it has read.
- **Single-server membership changes, not joint consensus.** Adding or
  removing one server at a time keeps every old and new majority
  overlapping, so the configuration can switch as soon as the entry is
  appended. A leader only changes membership after committing an entry in
  its own term (the fix for the bug Ongaro reported in 2015), and new
  servers catch up as learners first so adding an empty server never stalls
  commits.
- **Leadership transfer refuses writes while in flight.** Accepting
  proposals during a transfer would let the leader's log run ahead of the
  target's, so `TimeoutNow` could never be sent (or the target would lose
  the election). The window is one round trip; a `503` makes clients retry
  on the new leader. `ErrTransferInProgress` wraps `ErrNotLeader`, so code
  that already handles "not leader" does the right thing.
- **Metrics without coupling Raft to Prometheus.** The `raft` package has
  no metrics dependency: state is read through `Status()` at scrape time,
  and latencies come from decorators around the `Storage` and `Transport`
  interfaces the node already uses. HTTP metrics are labelled by route
  pattern, so keys never become label values.
- **Storage failure is fatal.** A node that cannot persist cannot safely vote
  or acknowledge entries, so it panics (as etcd does) rather than continuing.
- **HTTP + gob for peer RPCs.** No code generation, binary-safe, and one
  listener per node for both the client API and Raft.
- **Watch ids are log indexes, history is a bounded ring.** Using the Raft
  index as the event id makes streams comparable across replicas, which is
  what lets a client fail over mid-stream; it costs nothing because every
  replica applies the same log. A ring buffer shared by all watchers (rather
  than a channel per watcher) keeps memory fixed no matter how slow a
  consumer is: a laggard is told it fell behind (`410`) instead of growing
  a queue, the same trade-off etcd and Kubernetes make with compaction.
  Progress events double as keep-alives and as resume points for quiet
  prefixes. The history is not in snapshots: a node that installs one says
  so rather than inventing events.
- **Simulated network over mocks.** Faults are injected below a real
  `raft.Transport` with gob round-trips, so tests exercise the same code paths
  as production, and a seed reproduces the fault schedule.

## Limitations and roadmap

- Range scans read each page at its own index (no MVCC), and the watch
  history lives in memory: after a restart a node can only resume watches
  from what it replays out of its log since the last snapshot.
- Nodes from before transactions skip `txn` log entries, so upgrade every
  node before sending the first one.
- Chunks of a snapshot are buffered in memory on the follower before
  install; very large state would want to spool them to disk.
- The WAL is one file rewritten at each snapshot rather than segments.
- A crashed (rather than stopped) leader still costs an election timeout
  before a new one is elected (leases do not change that: they make reads
  cheaper, not failover faster).
- `MaxClockDrift` is a library option only; `kvnode` uses the 10% default.
