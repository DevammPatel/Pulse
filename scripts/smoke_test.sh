#!/usr/bin/env bash
# End-to-end check of a running stack. Start it first (`make up` or
# `make up-full`), then run `make smoke`.
#
# It waits for ticks to reach every table, then checks through Trino that the
# data is fresh, complete and consistent, runs the Great Expectations gate and
# the dbt build, checks the Grafana dashboard's data source, restarts Spark to
# prove it resumes from its checkpoints, and, when Airflow is running, runs
# the whole DAG once.
set -euo pipefail
cd "$(dirname "$0")/.."

WAIT_SECONDS="${WAIT_SECONDS:-420}"   # how long to wait for the first candles
GRAFANA_URL="${GRAFANA_URL:-http://localhost:3000}"
GRAFANA_LOGIN="${GRAFANA_USER:-admin}:${GRAFANA_PASSWORD:-admin}"

step() { printf '\n== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

# Run one SQL statement in Trino and print the result as tab-separated text.
sql() { docker compose exec -T trino trino --output-format TSV --execute "$1" 2>/dev/null; }

# check "what is being checked" "SQL that returns one number" "awk condition on x"
check() {
  local label="$1" value
  value="$(sql "$2" | head -1)"
  if awk -v x="${value:-nan}" "BEGIN { exit !($3) }"; then
    printf '  ok    %-52s %s\n' "$label" "$value"
  else
    fail "$label: got '${value}', wanted $3"
  fi
}

wait_until() {  # wait_until "description" seconds command...
  local label="$1" deadline=$((SECONDS + $2)); shift 2
  until "$@" >/dev/null 2>&1; do
    [ "$SECONDS" -lt "$deadline" ] || fail "timed out waiting for ${label}"
    sleep 5
  done
  echo "  ok    ${label}"
}

running() { [ -n "$(docker compose ps --status running -q "$1" 2>/dev/null)" ]; }
candles_at_least() { [ "$(sql "SELECT count(*) FROM delta.market.gold_ohlc_1min" | head -1)" -ge "$1" ]; }
tables_registered() { [ "$(sql "SHOW TABLES FROM delta.market" | wc -l)" -ge 3 ]; }

SILVER="delta.market.silver_market_ticks"
GOLD="delta.market.gold_ohlc_1min"
TODAY="event_date >= current_date - interval '1' day"

step "Services"
for service in kafka seaweedfs producer spark trino grafana; do
  running "$service" || fail "$service is not running. Start the stack with 'make up'."
  echo "  ok    $service is running"
done

step "Data reaches every table"
wait_until "Trino answers" 180 sql "SELECT 1"
wait_until "bronze, silver and gold are registered in Trino" 300 tables_registered
wait_until "two rounds of candles are written (takes a few minutes)" "$WAIT_SECONDS" candles_at_least 44

step "Producer"
docker compose logs --tail=3 producer | grep -E "last_window=[0-9,]+ eps" | tail -1 \
  || fail "the producer is not reporting its rate"
if docker compose logs --tail=3 producer | grep -qE "delivery_failures=[1-9]"; then
  fail "the producer reports delivery failures"
fi

step "Silver ticks"
check "ticks in the last 2 minutes" \
  "SELECT count(*) FROM $SILVER WHERE $TODAY AND event_time > current_timestamp - interval '2' minute" "x > 0"
check "newest tick is at most 90 s old (seconds)" \
  "SELECT date_diff('second', max(event_time), current_timestamp) FROM $SILVER WHERE $TODAY" "x <= 90"
check "all 22 instruments are trading" \
  "SELECT count(DISTINCT symbol) FROM $SILVER WHERE $TODAY AND event_time > current_timestamp - interval '2' minute" "x == 22"
check "no tick is stored twice" \
  "SELECT count(*) FROM (SELECT 1 FROM $SILVER WHERE $TODAY AND event_time > current_timestamp - interval '2' minute GROUP BY symbol, event_time, seq HAVING count(*) > 1)" "x == 0"
check "no invalid tick got through" \
  "SELECT count(*) FROM $SILVER WHERE $TODAY AND event_time > current_timestamp - interval '2' minute AND (ltp <= 0 OR bid <= 0 OR ask < bid OR volume < 1)" "x == 0"

step "Bronze"
check "bronze has at least as many rows as silver" \
  "SELECT (SELECT count(*) FROM delta.market.bronze_market_ticks) - (SELECT count(*) FROM $SILVER)" "x >= 0"

step "Gold candles"
check "one candle per instrument per minute" \
  "SELECT count(*) FROM (SELECT 1 FROM $GOLD GROUP BY symbol, window_start HAVING count(*) > 1)" "x == 0"
check "open and close lie between low and high" \
  "SELECT count(*) FROM $GOLD WHERE high < low OR open NOT BETWEEN low AND high OR close NOT BETWEEN low AND high" "x == 0"
check "newest candle is at most 3 minutes old (seconds)" \
  "SELECT date_diff('second', max(window_end), current_timestamp) FROM $GOLD" "x <= 180"
# A finished candle must add up to the silver ticks of its minute.
check "a candle's tick count matches silver" \
  "WITH c AS (SELECT symbol, window_start, window_end, tick_count FROM $GOLD ORDER BY window_start DESC, symbol LIMIT 1)
   SELECT c.tick_count - count(*) FROM c JOIN $SILVER s
     ON s.symbol = c.symbol AND s.event_time >= c.window_start AND s.event_time < c.window_end
   WHERE s.event_date >= current_date - interval '1' day GROUP BY c.tick_count" "x == 0"

step "Great Expectations gate"
make --no-print-directory quality || fail "the quality gate failed"

step "dbt build"
make --no-print-directory dbt-build || fail "dbt build failed"
check "mart_symbol_daily has a row per instrument" \
  "SELECT count(DISTINCT symbol) FROM delta.analytics.mart_symbol_daily" "x == 22"
check "mart_sector_performance has every sector" \
  "SELECT count(*) FROM delta.analytics.mart_sector_performance" "x == 11"
check "mart_symbol_volatility has rows" \
  "SELECT count(*) FROM delta.analytics.mart_symbol_volatility" "x >= 22"

step "Grafana"
wait_until "Grafana answers" 120 curl -fsS "$GRAFANA_URL/api/health"
curl -fsS -u "$GRAFANA_LOGIN" "$GRAFANA_URL/api/dashboards/uid/pulse-live" >/dev/null \
  || fail "the dashboard 'pulse-live' is not loaded"
echo "  ok    dashboard 'pulse-live' is loaded"
# Run a query through Grafana's Trino data source, the way a panel does.
rows="$(curl -fsS -u "$GRAFANA_LOGIN" -H 'Content-Type: application/json' "$GRAFANA_URL/api/ds/query" -d '{
  "from": "now-5m", "to": "now",
  "queries": [{"refId": "A", "datasource": {"uid": "trino"}, "format": 1,
               "rawSQL": "SELECT count(*) AS candles FROM delta.market.gold_ohlc_1min"}]
}' | python3 -c 'import json, sys; print(json.load(sys.stdin)["results"]["A"]["frames"][0]["data"]["values"][0][0])')" \
  || fail "Grafana could not query Trino"
[ "$rows" -ge 44 ] || fail "Grafana's Trino query returned $rows candles"
echo "  ok    Grafana reads $rows candles through its Trino data source"

step "Spark resumes after a restart"
before="$(sql "SELECT count(*) FROM $GOLD" | head -1)"
docker compose restart spark >/dev/null
wait_until "new candles are written after the restart" 300 candles_at_least $((before + 22))
check "still one candle per instrument per minute" \
  "SELECT count(*) FROM (SELECT 1 FROM $GOLD GROUP BY symbol, window_start HAVING count(*) > 1)" "x == 0"
check "no minute is missing between the first and last candle" \
  "SELECT max(n) FROM (SELECT date_diff('minute', min(window_start), max(window_start)) + 1 - count(*) AS n FROM $GOLD GROUP BY symbol)" "x == 0"

if running airflow-scheduler; then
  step "Airflow DAG"
  # Runs every task of the DAG once, in order, and fails if one fails.
  docker compose exec -T airflow-scheduler airflow dags test lakehouse_batch >/tmp/pulse_dag_test.log 2>&1 \
    || { tail -40 /tmp/pulse_dag_test.log; fail "the lakehouse_batch DAG failed"; }
  echo "  ok    lakehouse_batch ran: quality_gate, dbt_run, dbt_test"
  wait_until "the Airflow web UI answers" 180 curl -fsS http://localhost:8081/health
fi

if running superset; then
  step "Superset"
  wait_until "Superset answers" 300 curl -fsS http://localhost:8088/health
fi

printf '\nAll checks passed.\n'
