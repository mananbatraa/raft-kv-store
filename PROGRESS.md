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

## Next steps (priority order)

1. Leadership transfer (TimeoutNow) for graceful shutdown and for removing
   the leader without an election-timeout gap.
2. Prometheus `/metrics` (term, commit index, apply lag, fsync batch size,
   RPC latency).
3. Chunked InstallSnapshot.
4. Segmented WAL (avoid rewriting the retained suffix on snapshot).
5. Final polish for the last run of the slot (Dec 2, 10:40 PM).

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
  take any `nemesis`.
