# Progress

Handoff notes between build sessions (Dec 1-2 2026 slot).

## Status after run 1 (Dec 1, 10:40 AM MST)

Done:
- Raft from scratch (`raft/`): election with randomised timeouts, pre-vote,
  check-quorum, log replication with batching and fast backtracking,
  persistence (memory + file storage with atomic writes), snapshots / log
  compaction / InstallSnapshot, restore with snapshot-vs-state reconciliation,
  ReadIndex linearizable reads.
- Fault-injecting simulated network (`simnet/`): disconnects, partitions,
  drops, delays, long reordering, black holes; seeded (`RAFT_TEST_SEED`).
- KV state machine + server (`kv/`): get/put/append/delete/cas, client
  sessions for exactly-once writes (in snapshots, deterministic eviction),
  three read modes (ReadIndex, log, stale).
- Porcupine linearizability checker (`internal/lincheck/`) and Jepsen-style
  tests with partition and crash nemeses.
- HTTP transport for Raft RPCs, JSON client API (421 leader hints), Go client
  with retries and idempotent writes, `kvnode`, `kvctl`, `kvbench`.
- Dockerfile (distroless), docker-compose 3-node (+5-node override),
  `scripts/smoke.sh` (failover + restart), GitHub Actions CI (vet, lint,
  race tests, bench smoke, docker compose smoke test), README.

Tests: 73 top-level tests across 6 packages, all passing locally, including
under `-race` (raft package run twice with -race: clean). golangci-lint: 0 issues.
Full suite takes ~2 min (~3.5 min with -race), dominated by raft timing tests.

## Status after run 2 (Dec 1, 4:40 PM MST)

Done:
- **Write-ahead log with group commit.** `Storage` is now
  `Load/SetHardState/Append/SaveSnapshot/StateSize`. `FileStorage`
  (`raft/wal.go`) is one append-only file of CRC-32C framed records (base,
  hard state, entries); a torn tail is truncated on open, a bad checksum
  elsewhere is `ErrCorrupt`; `SaveSnapshot` writes the snapshot then
  atomically rewrites the WAL. The leader appends proposals to memory and a
  `persister` goroutine flushes each batch with one fsync; `advanceCommit`
  counts the leader only up to `stableIndex`; followers flush before
  acknowledging (including entries they appended as a former leader).
  `persistMu` is taken while holding `mu`, never the reverse, so writes hit
  storage in log order; `logGen` discards stale flush results after a
  truncation. Old `raft-state` files from run 1 are not migrated (fresh
  data dirs only).
- Benchmarks (same machine, before/after): writes 161 -> 8,440 ops/s; 50/50
  ReadIndex 822 -> 10,450 ops/s. README tables updated.
- **Membership changes** (`raft/membership.go`): single-server add/remove
  via `EntryConfig` entries (JSON `[]Member{ID, Addr}`), effective on
  append, reverted on truncation; snapshot + InstallSnapshot carry the
  configuration. Rules: one uncommitted change; leader must have committed
  an entry in its term; new servers catch up as learners (rounds,
  `CatchUpRounds`); removed leader steps down on commit; non-voters never
  campaign. `Config.Join` starts a server with no configuration. Replicators
  are now started/stopped per peer as the configuration changes.
- HTTP: `GET/POST /v1/members`, `DELETE /v1/members/{id}` (409 when a change
  is in progress); `httpraft.Transport` implements `raft.PeerAddressSetter`;
  `kvnode -join` / `KV_JOIN`; `kvctl members|add-member|remove-member`;
  compose has spare `n4` under the `join` profile; smoke test adds and
  removes it (ran locally against real containers: passes).

Tests: 90 tests + 1 fuzz target across 6 packages, all passing locally
with `-race`; golangci-lint 0 issues. New: storage contract (memory + WAL),
torn tail, corruption, fuzz, group commit, restore reconciliation,
8 membership tests, HTTP membership e2e, 2 linearizability tests under
membership churn (~15 changes per run, one with partitions + drops).

## Status after run 3 (Dec 1, 10:40 PM MST)

Done:
- **Leadership transfer** (`raft/transfer.go`, thesis §3.10):
  `Node.TransferLeadership(ctx, target)` (empty target = voter with the
  highest matchIndex). The leader sets `transferTarget`, refuses proposals
  and config changes with `ErrTransferInProgress` (wraps `ErrNotLeader`,
  HTTP 503), sends `TimeoutNow` once `matchIndex[target] == lastIndex`
  (checked after every successful append/snapshot to the target), and
  abandons the transfer in `tick` after one election timeout
  (`ErrTransferFailed`, HTTP 409). `HandleTimeoutNow` makes a voter
  campaign immediately (no pre-vote). `becomeFollower` clears the transfer;
  `acceptLeader` now calls `notifyProgress` when the leader changes so
  waiters notice. A leader that commits its own removal calls `handOff()`
  (TimeoutNow to the best caught-up voter) before stepping down.
  `Transport`/`Handler` gained `TimeoutNow` (simnet + httpraft
  `/raft/timeout-now`).
- `POST /v1/leader/transfer`, `client.TransferLeadership`,
  `kvctl transfer-leader [id]`; `kvnode` transfers leadership on SIGTERM
  before shutting the listener down (measured: ~5 ms hand-off; failover
  with `docker compose stop` 119-130 ms vs `kill` 400-506 ms).
- **Prometheus metrics** (`internal/metrics`, client_golang v1.22.0):
  scrape-time collector over `kv.Stats()` (term, commit/applied/stable/
  snapshot index, apply lag, role, members, learners, campaigns, elections
  won, keys, WAL bytes, snapshots); `Storage` decorator (WAL append latency,
  group-commit batch size, snapshot + hard-state latency); `Transport`
  decorator (per-RPC latency by type/outcome, keeps `PeerAddressSetter`);
  HTTP middleware via `server.Options.Observer` labelled by route pattern.
  `raft.Status` gained `Campaigns` and `ElectionsWon`.
- `deploy/prometheus/` scrape config + alert rules + `promtool` rule tests;
  compose `monitoring` profile; CI validates config and runs the rule tests
  with the `prom/prometheus` image (could not run promtool locally: Docker
  Hub rate-limited the sandbox and binary downloads are not allowed).
- Smoke test now also transfers leadership and checks `/metrics`; ran it
  locally against real containers: passes.

Tests: 103 tests + 1 fuzz target across 8 packages, all passing locally
with `-race`; golangci-lint 0 issues. New: 6 transfer tests, 2
linearizability tests with a transfer nemesis (~20 transfers per run),
HTTP transfer e2e, 5 metrics tests, extra error-mapping cases.

## Status after run 4 (Dec 2, 10:40 AM MST)

Done:
- **Chunked, resumable InstallSnapshot** (`raft/snapshot.go`, Raft paper
  Figure 13). `InstallSnapshotArgs` gained `Offset`/`Done`;
  `InstallSnapshotReply` gained `NextOffset`/`Installed`. The leader keeps a
  per-peer `snapshotCursor{index, offset}` (`n.snapSend`, reset in
  `becomeLeader`, dropped when a peer leaves) and sends at most
  `Config.SnapshotChunkSize` bytes (default 1 MiB) per RPC; a new snapshot
  restarts the cursor. The follower buffers chunks in `n.incoming`, keyed by
  leader term + ID + snapshot index + term, absorbs duplicate/overlapping
  chunks, answers a gap with the offset it needs, answers a chunk of another
  snapshot at a non-zero offset with 0 (restart), drops a buffer the final
  chunk contradicts, and installs only on the final chunk
  (`installSnapshot`). A follower whose commit index already covers the
  snapshot answers `Installed` at once. Mixed-version clusters are not
  supported (wire format changed).
- `KV_SNAPSHOT_CHUNK_SIZE` env var (config + validation + kvnode wiring),
  README config table, design decision, test section, limitations.

Tests: 113 tests + 1 fuzz target across 8 packages, all passing locally
with `-race`; golangci-lint 0 issues. New: 6 follower-side chunk protocol
tests, chunk-size validation, 2 cluster tests sending real snapshots in
64-byte chunks (reliable + lossy, ~70 chunks per transfer),
`TestLinearizableChunkedSnapshots` (5 nodes, partitions + crashes + drops,
64-byte chunks), config parsing/validation cases.

## Status after run 5 (Dec 2, 4:40 PM MST)

Done:
- **Grafana dashboard** (`deploy/grafana/`): datasource + dashboard
  provisioning, `dashboards/raftkv.json` (uid `raftkv-overview`, 24 panels
  in Cluster / Replication / Client API / Storage rows, `cluster` and
  `instance` variables, leader-change annotations). Compose `monitoring`
  profile now also runs `grafana/grafana:12.1.1` on :3000 (anonymous
  viewer, dashboard as home page).
- `internal/metrics/queries_test.go`: extracts every PromQL expression from
  the dashboards and `deploy/prometheus/rules.yml` and checks series names,
  label matchers and `by`/`on` labels against the registry's real output
  (histograms expanded to `_bucket/_sum/_count`); a third test makes sure
  the checker rejects typos.
- `scripts/monitoring-smoke.sh` (in CI after `smoke.sh`): Prometheus scrapes
  3 nodes, exactly one leader, rules loaded, Grafana healthy, dashboard
  provisioned, data through the Grafana datasource proxy. Ran locally: passes.
- Real run under load with a leadership transfer and a `kill` of the leader,
  screenshot in `docs/grafana-dashboard.png`, README "Dashboard" section.
  kvbench during that run: 3,410 ops/s, 511,569 ops, 0 errors.
- promtool config check and rule tests also ran locally this time
  (Docker Hub pulls worked).

Tests: 116 tests + 1 fuzz target across 8 packages; golangci-lint 0 issues.

Considered and skipped: a segmented WAL. The snapshot rewrite only copies
the entries after the snapshot index (the unapplied tail, normally tiny),
so segments would add complexity for little gain. Spooling snapshot chunks
to disk is also low value while the installed snapshot itself is held in
memory.

## Status after run 6 (Dec 2, 10:40 PM MST): final run of the slot

Done:
- Final polish. The HTTP API now accepts keys containing `/`: routes use
  the `{key...}` wildcard, so `/v1/kv/users/42/name` is the key
  `users/42/name`, and percent-encoded keys (what the Go client and `kvctl`
  send) still work, including `a//b` and leading/trailing slashes. Empty
  keys are a 400 on reads too. The HTTP metrics `route` label is now
  `GET /v1/kv/{key...}` etc. (no dashboard or alert depends on its value).
  This removed the last item in the README's limitations that was an API
  wart rather than a design trade-off.
- Smoke test also writes a hierarchical key; `scripts/smoke.sh` ran locally
  against real containers: passes. README read through and updated.

Tests: 118 tests + 1 fuzz target across 8 packages, all passing locally
with `-race`; go vet and golangci-lint 0 issues. New: `TestKeysWithSlashes`,
`TestEmptyKeyRejected`, hierarchical keys in `TestHTTPClusterEndToEnd`.

**Slot finished (Dec 1-2). ALL TESTS PASSING.** The schedule moves on to
event-order-pipeline; no more runs work on this repo.

## Improvement run (Dec 7 2026, 1:20 PM MST): leader leases

Done:
- **Leader-lease reads** (`raft/lease.go`, thesis §6.4.1):
  `Node.LeaseRead(ctx)` answers from the leader's commit index with no RPC
  while the lease holds, else falls back to `ReadIndex` (which renews it).
  Lease = send time of the quorum-th newest acknowledged RPC (`ackSent`,
  this node counts as now) + `ElectionTimeout*(1-MaxClockDrift)`;
  `Config.MaxClockDrift` default 0.1, validated in (0, 1).
  `LeaseRemaining()` for tests; `Status.LeaseReads/LeaseFallbacks` and
  metrics `raftkv_raft_lease_reads_total`,
  `raftkv_raft_lease_read_fallbacks_total`.
- **Leader stickiness on real votes** (`leaderSticky` in `election.go`):
  a node ignores RequestVote (pre and real, without adopting the term)
  while it is leader, heard from a leader < ElectionTimeout ago, or started
  < ElectionTimeout ago. `RequestVoteArgs.LeadershipTransfer` (set by the
  TimeoutNow election) bypasses it; sending TimeoutNow sets
  `leaseRevokedTerm`, so no lease reads for the rest of that term.
- kv `ReadLease` mode (`consistency=lease`, `KV_READ_MODE=lease`), client
  `client.Lease`, kvctl/kvbench flags, smoke test lease read.
- Benchmarks: in-process lease get 0.40 µs vs ReadIndex 39.5 µs; HTTP
  3-node 100% reads 11,890 -> 24,410 ops/s, read p50 1.19 -> 0.47 ms.

Tests: 127 tests + 1 fuzz target, all passing with `-race`; lint 0
issues. New: 7 in `raft/lease_test.go` (incl.
`TestLeaseExpiresBeforeAnyNewLeader`, verified to fail with the restart
vote guard removed), 2 porcupine tests with lease reads (crashes +
partitions + drops + snapshots; transfers + partitions).

## Improvement run (Dec 12 2026, 1:20 PM MST): follower reads

- `raft/followerread.go`: new `ReadIndex` RPC (`ReadIndexArgs{Term, From,
  Lease}` / `ReadIndexReply{Term, Success, Index, LeaderID}`) in
  Transport/Handler, simnet, httpraft (`/raft/read-index`) and the metrics
  transport decorator (`read_index`). `Node.FollowerReadIndex` (leader:
  plain ReadIndex) and `Node.FollowerLeaseRead` (leader answers via
  LeaseRead). Per follower one forwarded RPC in flight per kind; reads that
  arrive meanwhile queue into the next batch (never join an in-flight RPC).
  `ErrNoLeader` -> HTTP 503. `HandleReadIndex` blocks up to an election
  timeout. Goroutine started under `n.mu` so Stop's `wg.Wait` covers it.
- Status/metrics: `follower_reads`, `read_index_forwards`,
  `read_index_requests` (`raftkv_raft_*_total`).
- kv `ReadFollower` / `ReadFollowerLease` (`consistency=follower|follower-lease`),
  client `client.Follower`/`FollowerLease` spread reads round-robin over all
  endpoints. Client now has its own `http.Transport` (256 idle conns/host;
  the default 2 caused connection churn).
- Tests: 140 top-level (was 127): 7 raft, 5 kv (4 porcupine), HTTP e2e; plus API mapping,
  httpraft round trip, metrics; smoke test reads on a follower. Mutation
  check: follower answering locally fails the kv and porcupine tests.
- Benchmarks in README (taskset-pinned local cluster): same throughput on
  one box (load generator caps ~40k), leader CPU/read −11%/−21%, p99
  −15%/−28%; 2 or 4 RPCs in flight per follower measured slower than 1.

## Improvement run (Dec 18 2026, 1:20 PM MST): range scans + watch

- `kv/statemachine.go`: keys also kept in a `google/btree` (degree 32)
  next to the map (point reads/overwrites unchanged; new key 0.55 -> 1.25
  µs); `Range(prefix, after, limit, maxBytes)` always returns >= 1 item so
  paging progresses. Snapshot format unchanged (tree rebuilt on Restore).
  `onChange` hook emits `Event{Type put|delete, Key, Value (full), Index}`
  for put/append/successful CAS/delete of an existing key only.
- `kv/watch.go`: per-node ring `history` (`Config.WatchHistory`, default
  10k; `floor` = highest index whose events may be missing; reset to the
  snapshot index on restore). `Server.Watch(WatchRequest{Prefix, From,
  Mode})` -> `*Watcher` with pull-style `Next(ctx, limit)` returning events
  and `through` (no per-watcher buffers). `*CompactedError` when From <=
  floor or the watcher falls behind. `MaxWatchers` (default 1024,
  `ErrTooManyWatchers`). `Server.Range` with any read mode (shared
  `readBarrier`, which Get now uses too). Stats: watchers, watch_events,
  watch_floor (+ metrics `raftkv_kv_watchers`, `_watch_events_total`,
  `_watch_history_floor`).
- HTTP: `GET /v1/keys` (prefix/after/limit<=10k/consistency, ~2 MiB pages),
  `GET /v1/watch` SSE (`id:` = log index, `put`/`delete`/`progress`/`error`
  events, Last-Event-ID, progress every `WatchProgressInterval` = 5s; 410
  compacted with `compacted_index`, 429 at the limit). Watch route is not
  instrumented by the HTTP latency observer. `statusWriter.Unwrap` for
  `http.ResponseController`. kvnode: `KV_WATCH_HISTORY`, `KV_MAX_WATCHERS`;
  `BaseContext` cancelled before `Shutdown` so streams end promptly.
- Client: `ListPage`, `List` (index of first page), `Watch` (channel +
  `Err`; resumes on the next endpoint from the last id/progress + 1;
  `ErrCompacted`). kvctl `list`, `watch` (`-limit`, `-from`).
- Tests: kv unit (events, range, B-tree vs model, ring), kv cluster (same
  events on all replicas, resume elsewhere, compaction, snapshot-install
  floor, list+watch convergence under 3 writers, limit, stop), server e2e
  (list paging, SSE wire format, Last-Event-ID, 410/429, client watch
  survives the serving node's death). Smoke test lists + watches on a
  follower with curl (ran locally against docker compose: passes).
  158 top-level tests (was 140), all passing with -race; lint 0 issues.

## WAL fixes from deterministic simulation (Dec 25)

- `NewFileStorage` fsyncs the replayed log and the data directory. Before, a
  power failure before the first snapshot could remove the whole WAL (term,
  vote and log), and records left in the page cache by a killed process were
  taken for durable.
- An unreadable record is a torn write if no intact record follows it
  (`tornFrom`), else `ErrCorrupt`. Before, zeros in place of the last record
  made the node refuse to start, and a damaged length that pointed past the
  end of the file silently dropped the intact records after it.
- 159 top-level tests, all passing with -race; lint 0 issues.

## Transactions (Dec 29)

- `kv/txn.go`: `OpTxn` carries a `Txn` (compare/then/else) in one log entry;
  `Server.Txn` serves read-only ones through the read barrier without a log
  entry. One net event per changed key. Results over 4 MiB undo the
  transaction. `POST /v1/txn`, `client.Txn`, `GetMany`, `Update`,
  `kvctl txn`.
- One index can now have several watch events: `history.collect` never
  splits them, SSE puts the `id:` on the last one only, and the Go client
  tracks how many events of a partial index it has delivered.
- `lincheck.TxnModel` checks multi-key histories (not partitioned by key, so
  keep them to a few thousand operations).

## Possible future work

1. Spool incoming snapshot chunks to disk (only matters with a streaming
   state machine).
2. `KV_MAX_CLOCK_DRIFT` env var for kvnode.
3. Grafana panel for follower reads / forwarding batch ratio and watchers;
   let the Go client prefer a nearby node for follower reads and watches
   (zone-aware routing).
4. Watch: optional `prev_value` in events; persist/replay a longer history
   across restarts; MVCC so a multi-page list is one snapshot.

5. Values that are not valid UTF-8 are altered: commands and responses are
   JSON, which replaces invalid bytes with U+FFFD. Encode commands in binary
   (or base64) and return raw values, or reject such a PUT with 400.

## Notes for the next session

- Tests use 150ms election timeout / 30ms heartbeat. If a timing test flakes
  in CI, look at the logged `RAFT_TEST_SEED` and replay.
- `kv/bench_test.go` reuses the cluster harness via `testing.TB`.
- Local docker: start `dockerd` in the background; Dockerfile `go mod
  download` can't get through the sandbox proxy, so build the binaries with
  `CGO_ENABLED=0` and wrap them in a throwaway distroless image tagged
  `raft-kv-store:local`, then `docker compose up -d --no-build` and
  `./scripts/smoke.sh`.
- Raft harness `c.join(id)` starts a joining node; `kvCluster` lin tests can
  take any `nemesis` (`transferNemesis`, `membershipNemesis`, ...).
- Docker Hub may answer 429 to the sandbox; gcr.io (distroless) worked.
