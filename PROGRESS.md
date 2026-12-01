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

## Next steps (priority order)

1. **Write-ahead log with group commit** to replace whole-state rewrites in
   `FileStorage`/`persist()` (writes are ~800 ops/s over HTTP, bound by
   fsync'ing the whole state per append). Keep the `Storage` interface or
   extend it with `Append(entries)`/`Truncate(index)`/`SetHardState`. Re-run
   `kvbench` and update the README benchmark tables.
2. Membership changes (single-server add/remove, thesis §4.1) with an admin
   endpoint and tests (add a node, remove the leader).
3. Leadership transfer (TimeoutNow) for graceful shutdown.
4. Prometheus `/metrics` (term, commit index, apply lag, RPC latency).
5. Chunked InstallSnapshot.
6. Confirm CI green on GitHub (docker job builds the real Dockerfile; the
   sandbox can't pull packages through its proxy).

## Notes for the next session

- Tests use 150ms election timeout / 30ms heartbeat. If a timing test flakes
  in CI, look at the logged `RAFT_TEST_SEED` and replay.
- `kv/bench_test.go` reuses the cluster harness via `testing.TB`.
