# raft-kv-store

A distributed, strongly consistent key-value store in Go, built on an
implementation of the **Raft consensus algorithm written from scratch** (no
etcd/raft or hashicorp/raft). It includes leader election with pre-vote and
check-quorum, log replication with fast conflict backtracking, durable
state, snapshots with log compaction, and **linearizable reads via ReadIndex**.
It is tested against a fault-injecting simulated network, and every
concurrent history is checked for **linearizability with
[porcupine](https://github.com/anishathalye/porcupine)**, Jepsen-style.

```
$ docker compose up -d --build
$ go run ./cmd/kvctl put greeting hello
OK
$ go run ./cmd/kvctl get greeting
hello
$ docker compose stop n2            # kill the leader; a new one takes over
$ go run ./cmd/kvctl append greeting ", world"
hello, world
```

## Features

| Area | What's implemented |
|------|--------------------|
| Leader election | Randomised timeouts, **pre-vote** (a rejoining partitioned node can't depose a healthy leader), **check-quorum** (a leader that loses its majority steps down) |
| Replication | Per-peer replicator goroutines with batching (up to 512 entries/RPC), **fast backtracking** by conflicting term, commit only of current-term entries (§5.4.2), leader no-op on election |
| Persistence | Term, vote and log are made durable before replying; atomic write-temp + fsync + rename + dir fsync; crash between snapshot and state writes is reconciled on restart |
| Snapshots | Service-driven snapshots when Raft state exceeds a threshold, log compaction, `InstallSnapshot` for lagging followers, restore on restart |
| Reads | **ReadIndex** (linearizable, no log write), log reads (linearizable, slower), stale local reads (fast, any node) |
| KV semantics | `get`, `put`, `append`, `delete`, `cas` (incl. create-if-absent) |
| Exactly-once writes | Client ID + sequence number dedup table, replicated and included in snapshots, deterministic bounded eviction |
| API | JSON over HTTP; followers answer `421` with the leader's address; Go client follows hints and retries safely |
| Testing | Simulated network (partitions, drops, delays, reordering, black holes, crashes), seeded and replayable; porcupine linearizability checker; race detector in CI; docker-compose smoke test with leader failover |

## Architecture

```mermaid
flowchart LR
    subgraph Client side
        C[Go client / kvctl / kvbench]
    end
    subgraph Node["kvnode (one per replica)"]
        API[server: HTTP API<br/>/v1/kv/key, /v1/status]
        KV[kv.Server<br/>state machine, dedup,<br/>waiters, snapshots]
        R[raft.Node<br/>election, replication,<br/>ReadIndex]
        S[(FileStorage<br/>raft-state + snapshot)]
        T[httpraft transport<br/>/raft/*]
    end
    C -- "PUT/GET/POST/DELETE" --> API
    API -- "Propose / Get" --> KV
    KV -- "Propose, ReadIndex, Snapshot" --> R
    R -- "ApplyMsg (committed entries, snapshots)" --> KV
    R -- persist --> S
    R <-- "RequestVote / AppendEntries / InstallSnapshot" --> T
    T <--> Peers[(other replicas)]
```

A write goes: client → leader's API → `kv.Server.Propose` → `raft.Node.Propose`
(append + persist) → replicators send `AppendEntries` → once a majority has
persisted it, the leader advances its commit index → the applier delivers the
entry on the apply channel → the state machine applies it (deduplicating by
client ID/sequence) → the waiting request gets its result.

A linearizable read goes: leader records its commit index → confirms it is
still leader with one heartbeat round acknowledged by a majority → waits until
the state machine has applied that index → reads local state. No log entry,
no disk write.

### Package layout

| Path | Responsibility |
|------|----------------|
| `raft/` | Consensus: `node.go` (state, persistence, applier), `election.go` (pre-vote, voting), `replication.go` (AppendEntries, InstallSnapshot), `readindex.go`, `storage.go` (memory + file storage) |
| `kv/` | Replicated state machine (`statemachine.go`) and the server that drives it through Raft (`server.go`) |
| `simnet/` | In-process fault-injecting network used by the tests |
| `internal/lincheck/` | Porcupine model and history recorder |
| `transport/httpraft/` | Raft RPCs over HTTP (gob bodies) |
| `server/` | Client-facing JSON HTTP API |
| `client/` | Go client with leader discovery, retries and idempotent writes |
| `cmd/kvnode`, `cmd/kvctl`, `cmd/kvbench` | Server, CLI, load generator |

## Running

### docker compose (3 nodes)

```sh
docker compose up -d --build            # nodes on localhost:8081-8083
./scripts/smoke.sh                       # write, failover, restart, verify
docker compose -f docker-compose.yml -f docker-compose.5node.yml up -d   # 5 nodes
```

### Locally

```sh
make build
for i in 1 2 3; do
  KV_ID=n$i KV_PEERS=n1=localhost:8081,n2=localhost:8082,n3=localhost:8083 \
  KV_LISTEN=:808$i KV_DATA_DIR=./data/n$i ./bin/kvnode &
done
./bin/kvctl put k v && ./bin/kvctl get k && ./bin/kvctl status
```

### HTTP API

| Method & path | Body | Result |
|---|---|---|
| `GET /v1/kv/{key}?consistency=index\|log\|stale` | | `200 {"key","value","found":true,"index"}` or `404` |
| `PUT /v1/kv/{key}` | raw value | `200` |
| `POST /v1/kv/{key}` | `{"op":"append","value":"..."}` | `200` with the new value |
| `POST /v1/kv/{key}` | `{"op":"cas","expected":"old","value":"new"}` or `{"op":"cas","expect_absent":true,"value":"new"}` | `200 {"swapped":true\|false, "value": current}` |
| `DELETE /v1/kv/{key}` | | `200 {"found": existed}` |
| `GET /v1/status` | | node role, term, leader, commit/applied index, snapshot index, log size |
| `GET /healthz` | | `200` |

Writes accept `X-Client-ID` and `X-Request-Seq` headers; a retried request
with the same pair is applied at most once and returns the original result.
Errors: `421` not leader (body has `leader_id` and `leader_addr`), `503`
leadership lost mid-request (safe to retry), `504` no quorum in time.

### Configuration (environment, flags override)

| Variable | Default | Meaning |
|---|---|---|
| `KV_ID` | | this node's ID (must be in `KV_PEERS`) |
| `KV_PEERS` | | `id=url,...` for every member |
| `KV_LISTEN` | `:8080` | API + Raft listener |
| `KV_DATA_DIR` | `./data` | Raft state and snapshot directory |
| `KV_ELECTION_TIMEOUT` | `300ms` | minimum election timeout (actual: random in [T, 2T)) |
| `KV_HEARTBEAT_INTERVAL` | `50ms` | leader heartbeat period |
| `KV_RPC_TIMEOUT` | `200ms` | per-RPC timeout |
| `KV_REQUEST_TIMEOUT` | `3s` | per-client-request timeout |
| `KV_MAX_RAFT_STATE` | `8388608` | snapshot when persisted Raft state exceeds this many bytes (0 = never) |
| `KV_READ_MODE` | `index` | default read consistency: `index`, `log` or `stale` |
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

The test harness checks, on every applied entry, that no two nodes ever apply
different commands at the same index and that each node applies in order.

**Linearizability tests** (`kv/cluster_test.go`) run 5–7 concurrent clients
doing random `get`/`put`/`append`/`delete` on a few hot keys while a
**nemesis** injects faults, record every operation's invocation and response
time, and check the history with porcupine:

| Test | Faults | Typical ops checked |
|---|---|---|
| `TestLinearizableReliable` | none | ~5,000 |
| `TestLinearizableUnreliable` | 10% request + 10% reply drops, random delay | ~800 |
| `TestLinearizablePartitions` | random majority/minority splits every 0.3–1s | ~6,000 |
| `TestLinearizableCrashRestart` | crash a minority, restart from persisted state | ~6,000 |
| `TestLinearizableSnapshots` | crashes + 4 KB snapshot threshold | many |
| `TestLinearizableEverything` | all of the above at once, 5 nodes, 7 clients | ~500 |

Writes whose outcome a client never learns are recorded as "may have taken
effect at any later time"; a non-linearizable history fails the test and
writes porcupine's HTML visualisation.

## Benchmarks

In-process 3-node cluster over `simnet` with no network delay (measures
consensus + state-machine overhead; `make bench`, 8 parallel clients,
Intel Xeon 2.1 GHz, 4 vCPU):

| Operation | Latency/op (parallel) | Throughput |
|---|---|---|
| `put` (through the log) | 300 µs | ~3,300 ops/s |
| `get`, ReadIndex | 21 µs | ~48,000 ops/s |
| `get`, through the log | 338 µs | ~3,000 ops/s |
| `get`, stale local | 0.09 µs | ~11M ops/s |

Real 3-node cluster over HTTP on one machine with fsync'd file storage
(`kvbench`, 16 clients, 100-byte values):

| Workload | Throughput | Read p50 / p99 | Write p50 / p99 |
|---|---|---|---|
| 50% reads, ReadIndex | 790 ops/s | 16 ms / 42 ms | 21 ms / 65 ms |
| 95% reads, ReadIndex | 2,150 ops/s | 6 ms / 22 ms | 13 ms / 25 ms |
| 95% reads, log reads | 200 ops/s | 69 ms / 155 ms | 69 ms / 155 ms |

**ReadIndex is ~10× faster than reading through the log**, because a read
costs one heartbeat round instead of a log append, an fsync on a majority and
an apply. Write throughput is currently bounded by persistence: every append
rewrites and fsyncs the whole Raft state file. Replacing it with an
append-only write-ahead log with group commit is the next planned change
(see `PROGRESS.md`).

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
- **ReadIndex instead of leases.** Leases depend on bounded clock drift;
  ReadIndex only needs a quorum round trip and is safe under arbitrary
  timing. The leader's election no-op guarantees its commit index is current
  before it serves reads.
- **Exactly-once via sessions in the state machine.** Dedup state is part of
  the replicated state (and of snapshots), so a retry routed to a new leader
  after failover still sees the original result. Eviction is by least-recent
  log index, so every replica evicts the same sessions.
- **Snapshots are taken by the service, installed by Raft.** Raft hands the
  snapshot to the service on the same ordered apply channel as entries, so the
  service never sees a snapshot and entries out of order.
- **Storage failure is fatal.** A node that cannot persist cannot safely vote
  or acknowledge entries, so it panics (as etcd does) rather than continuing.
- **HTTP + gob for peer RPCs.** No code generation, binary-safe, and one
  listener per node for both the client API and Raft.
- **Simulated network over mocks.** Faults are injected below a real
  `raft.Transport` with gob round-trips, so tests exercise the same code paths
  as production, and a seed reproduces the fault schedule.

## Limitations and roadmap

- Membership changes (single-server add/remove) are not implemented yet; the
  peer set is fixed at startup.
- Persistence rewrites the whole state file per append (see Benchmarks); a
  segmented WAL with group commit is next.
- Snapshots are sent in one RPC (fine for this store's data sizes; chunking
  would be needed for very large state).
- Keys may not contain `/` in the HTTP API.
