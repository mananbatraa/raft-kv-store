#!/usr/bin/env bash
# Starts the monitoring profile next to a running cluster and checks that
# Prometheus scrapes every node, the alert rules load, and Grafana serves the
# provisioned dashboard with live data through its Prometheus datasource.
#
#   docker compose up -d && ./scripts/monitoring-smoke.sh
set -euo pipefail

PROM=${PROM:-http://localhost:9090}
GRAFANA=${GRAFANA:-http://localhost:3000}
DEADLINE=${DEADLINE:-90}

docker compose --profile monitoring up -d --no-build prometheus grafana

# wait_for DESCRIPTION COMMAND...: retry COMMAND until it succeeds or DEADLINE.
wait_for() {
  local what=$1; shift
  for ((i = 0; i < DEADLINE; i++)); do
    if "$@" >/dev/null 2>&1; then echo "ok: $what"; return 0; fi
    sleep 1
  done
  echo "timed out waiting for: $what" >&2
  return 1
}

targets_up() {
  [[ $(curl -fsS "$PROM/api/v1/query" --data-urlencode 'query=sum(up{job="raftkv",spare!="true"})' |
    jq -r '.data.result[0].value[1]') == 3 ]]
}
one_leader() {
  [[ $(curl -fsS "$PROM/api/v1/query" --data-urlencode 'query=sum(raftkv_raft_is_leader)' |
    jq -r '.data.result[0].value[1]') == 1 ]]
}
rules_loaded() {
  [[ $(curl -fsS "$PROM/api/v1/rules" | jq '[.data.groups[].rules[]] | length') -ge 6 ]]
}
grafana_healthy() { curl -fsS "$GRAFANA/api/health" | jq -e '.database == "ok"'; }
dashboard_provisioned() {
  curl -fsS "$GRAFANA/api/dashboards/uid/raftkv-overview" | jq -e '.dashboard.panels | length > 10'
}
# Query Prometheus through Grafana's datasource proxy, as a panel would.
grafana_sees_data() {
  [[ $(curl -fsS "$GRAFANA/api/datasources/proxy/uid/prometheus/api/v1/query" \
    --data-urlencode 'query=count(raftkv_raft_term)' | jq -r '.data.result[0].value[1]') -ge 3 ]]
}

wait_for "Prometheus scrapes 3 nodes" targets_up
wait_for "exactly one leader reported" one_leader
wait_for "alert rules loaded" rules_loaded
wait_for "Grafana healthy" grafana_healthy
wait_for "dashboard provisioned" dashboard_provisioned
wait_for "Grafana reads node metrics" grafana_sees_data
echo "monitoring smoke test passed"
