#!/usr/bin/env bash
# End-to-end smoke test against the docker-compose cluster: write, read,
# stop the leader (it hands off leadership), keep writing, restart it and
# check it caught up; add/remove a member; transfer leadership.
set -euo pipefail

PORTS=(8081 8082 8083)
NODES=(n1 n2 n3)
COMPOSE=${COMPOSE:-docker compose}

wait_for() { # url
  for _ in $(seq 1 60); do curl -fsS "$1" >/dev/null 2>&1 && return 0; sleep 1; done
  echo "timed out waiting for $1" >&2; return 1
}

leader_index() {
  for i in "${!PORTS[@]}"; do
    if curl -fsS "localhost:${PORTS[$i]}/v1/status" 2>/dev/null | grep -q '"role":"leader"'; then
      echo "$i"; return 0
    fi
  done
  return 1
}

wait_leader() {
  for _ in $(seq 1 60); do leader_index && return 0; sleep 1; done
  echo "no leader elected" >&2; return 1
}

put() { # port key value
  curl -fsS -X PUT --data "$3" "localhost:$1/v1/kv/$2" >/dev/null
}

get() { # port key
  curl -fsS "localhost:$1/v1/kv/$2" | sed -E 's/.*"value":"([^"]*)".*/\1/'
}

for p in "${PORTS[@]}"; do wait_for "localhost:$p/healthz"; done
L=$(wait_leader)
LP=${PORTS[$L]}
echo "leader: ${NODES[$L]}"

for i in $(seq 1 20); do put "$LP" "key$i" "value$i"; done
[ "$(get "$LP" key7)" = "value7" ] || { echo "read-your-write failed" >&2; exit 1; }
put "$LP" users/42/name ada
[ "$(get "$LP" users%2F42%2Fname)" = "ada" ] || { echo "hierarchical key failed" >&2; exit 1; }
lease=$(curl -fsS "localhost:$LP/v1/kv/key9?consistency=lease" | sed -E 's/.*"value":"([^"]*)".*/\1/')
[ "$lease" = "value9" ] || { echo "lease read failed: $lease" >&2; exit 1; }

# Followers redirect writes with 421 and a leader hint.
F=$(( (L + 1) % 3 ))
code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT --data x "localhost:${PORTS[$F]}/v1/kv/k")
[ "$code" = "421" ] || { echo "follower returned $code, want 421" >&2; exit 1; }

# ...but serve linearizable follower reads themselves (read index from the leader).
for mode in follower follower-lease; do
  fr=$(curl -fsS "localhost:${PORTS[$F]}/v1/kv/key9?consistency=$mode" | sed -E 's/.*"value":"([^"]*)".*/\1/')
  [ "$fr" = "value9" ] || { echo "$mode read on follower failed: $fr" >&2; exit 1; }
done
curl -fsS "localhost:${PORTS[$F]}/v1/status" | grep -q '"follower_reads":2' \
  || { echo "follower did not count its follower reads" >&2; exit 1; }

# Range scan and watch, both served by a follower: list users/, then follow
# the prefix from the list's index + 1 over server-sent events.
list=$(curl -fsS "localhost:${PORTS[$F]}/v1/keys?prefix=users/&consistency=follower")
echo "$list" | grep -q '"key":"users/42/name","value":"ada"' || { echo "list failed: $list" >&2; exit 1; }
idx=$(echo "$list" | sed -E 's/.*"index":([0-9]+).*/\1/')
watch_out=$(mktemp)
curl -sN --max-time 3 "localhost:${PORTS[$F]}/v1/watch?prefix=users/&from=$((idx + 1))" >"$watch_out" &
watch_pid=$!
sleep 0.5
put "$LP" users/7/name grace
put "$LP" other-key ignored
wait "$watch_pid" || true # curl exits 28 at --max-time
grep -q '"type":"put","key":"users/7/name","value":"grace"' "$watch_out" \
  || { echo "watch did not report the write:" >&2; cat "$watch_out" >&2; exit 1; }
! grep -q other-key "$watch_out" || { echo "watch leaked a key outside its prefix" >&2; exit 1; }
rm -f "$watch_out"

# Transactions: move a value between keys atomically; the second attempt's
# condition no longer holds. A follower serves an atomic multi-key read.
txn() { # port query json
  curl -fsS -X POST -H 'Content-Type: application/json' --data "$3" "localhost:$1/v1/txn$2"
}
put "$LP" from-key token
move='{"compare":[{"key":"from-key","op":"equal","value":"token"}],"then":[{"op":"delete","key":"from-key"},{"op":"put","key":"to-key","value":"token"}],"else":[{"op":"get","key":"to-key"}]}'
txn "$LP" "" "$move" | grep -q '"succeeded":true' || { echo "transaction did not commit" >&2; exit 1; }
txn "$LP" "" "$move" | grep -q '"succeeded":false.*"value":"token"' || { echo "transaction ran twice" >&2; exit 1; }
txn "${PORTS[$F]}" "?consistency=follower" '{"then":[{"op":"get","key":"from-key"},{"op":"get","key":"to-key"}]}' \
  | grep -q '"key":"from-key","found":false.*"key":"to-key","value":"token","found":true' \
  || { echo "multi-key read on follower failed" >&2; exit 1; }

echo "stopping leader ${NODES[$L]}"
$COMPOSE stop "${NODES[$L]}"
sleep 1
NL=$(wait_leader)
echo "new leader: ${NODES[$NL]}"
put "${PORTS[$NL]}" after-failover ok
[ "$(get "${PORTS[$NL]}" key20)" = "value20" ] || { echo "data lost in failover" >&2; exit 1; }

echo "restarting ${NODES[$L]}"
$COMPOSE start "${NODES[$L]}"
wait_for "localhost:${PORTS[$L]}/healthz"
stale_get() { # port key
  curl -fsS "localhost:$1/v1/kv/$2?consistency=stale" 2>/dev/null | sed -E 's/.*"value":"([^"]*)".*/\1/' || true
}

wait_value() { # port key value
  for _ in $(seq 1 30); do
    [ "$(stale_get "$1" "$2")" = "$3" ] && return 0
    sleep 1
  done
  return 1
}

wait_value "${PORTS[$L]}" after-failover ok || { echo "restarted node did not catch up" >&2; exit 1; }

# Membership: start n4 with KV_JOIN, add it, check it has the data, remove it.
member_change() { # method path [body]
  for _ in $(seq 1 20); do
    LP=${PORTS[$(wait_leader)]}
    if curl -fsS -X "$1" -H 'Content-Type: application/json' ${3:+--data "$3"} "localhost:$LP$2" >/dev/null; then
      return 0
    fi
    sleep 1
  done
  echo "membership change $1 $2 failed" >&2; return 1
}

echo "adding n4"
$COMPOSE --profile join up -d n4
wait_for "localhost:8084/healthz"
member_change POST /v1/members '{"id":"n4","addr":"http://n4:8080"}'
curl -fsS "localhost:${PORTS[$(wait_leader)]}/v1/members"; echo
wait_value 8084 key20 value20 || { echo "n4 did not catch up" >&2; exit 1; }

echo "removing n4"
member_change DELETE /v1/members/n4
put "${PORTS[$(wait_leader)]}" after-remove ok
[ "$(get "${PORTS[$(wait_leader)]}" after-remove)" = "ok" ] || { echo "write after removal failed" >&2; exit 1; }
# Leadership transfer: move leadership to a named follower.
L=$(wait_leader)
T=$(( (L + 1) % 3 ))
echo "transferring leadership ${NODES[$L]} -> ${NODES[$T]}"
curl -fsS -X POST -H 'Content-Type: application/json' --data "{\"target\":\"${NODES[$T]}\"}" \
  "localhost:${PORTS[$L]}/v1/leader/transfer" >/dev/null
[ "$(leader_index)" = "$T" ] || { echo "leadership did not move to ${NODES[$T]}" >&2; exit 1; }
put "${PORTS[$T]}" after-transfer ok
# Metrics: the leader reports itself and its WAL appends.
metrics=$(curl -fsS "localhost:${PORTS[$T]}/metrics")
grep -q '^raftkv_raft_is_leader 1$' <<<"$metrics" || { echo "leader metrics missing" >&2; exit 1; }
grep -q '^raftkv_wal_append_duration_seconds_count ' <<<"$metrics" || { echo "WAL metrics missing" >&2; exit 1; }
echo "smoke test passed"
