#!/usr/bin/env bash
# End-to-end smoke test against the docker-compose cluster: write, read,
# kill the leader, keep writing, restart it and check it caught up.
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

# Followers redirect writes with 421 and a leader hint.
F=$(( (L + 1) % 3 ))
code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT --data x "localhost:${PORTS[$F]}/v1/kv/k")
[ "$code" = "421" ] || { echo "follower returned $code, want 421" >&2; exit 1; }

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
for _ in $(seq 1 30); do
  v=$(curl -fsS "localhost:${PORTS[$L]}/v1/kv/after-failover?consistency=stale" 2>/dev/null | sed -E 's/.*"value":"([^"]*)".*/\1/' || true)
  [ "$v" = "ok" ] && { echo "smoke test passed"; exit 0; }
  sleep 1
done
echo "restarted node did not catch up" >&2
exit 1
