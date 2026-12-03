#!/usr/bin/env bash
# Tell Trino where the Delta tables are that Spark writes to the lake.
#
# Runs inside the trino-init container. Safe to run again: a table that is
# already registered is left alone. A table Spark has not created yet is
# retried until WAIT_SECONDS is up.
set -uo pipefail

SERVER="${TRINO_SERVER:-http://trino:8080}"
LAKE="s3://${LAKE_BUCKET:-lakehouse}"
WAIT_SECONDS="${WAIT_SECONDS:-300}"

# The CLI warns on every call that it has no terminal; that line is dropped.
sql() {
  trino --server "$SERVER" --output-format TSV --execute "$1" \
    2> >(grep -v -E "jline|dumb terminal" >&2)
}

echo "[register] waiting for Trino..."
until sql "SELECT 1" >/dev/null 2>&1; do sleep 3; done

# market: the tables Spark writes. staging and analytics: what dbt builds.
for schema in market staging analytics; do
  sql "CREATE SCHEMA IF NOT EXISTS delta.${schema}" || exit 1
done

register() {
  local table="$1" location="$2" deadline=$((SECONDS + WAIT_SECONDS))
  if [ -n "$(sql "SHOW TABLES FROM delta.market LIKE '${table}'" 2>/dev/null)" ]; then
    echo "[register] ${table} is already registered"
    return 0
  fi
  until sql "CALL delta.system.register_table(schema_name => 'market', table_name => '${table}', table_location => '${location}')" 2>/tmp/register.err; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "[register] gave up on ${table}:"; cat /tmp/register.err
      return 1
    fi
    echo "[register] ${table} is not in the lake yet, retrying..."
    sleep 5
  done
  echo "[register] registered ${table} -> ${location}"
}

register bronze_market_ticks "${LAKE}/bronze/market_ticks" || exit 1
register silver_market_ticks "${LAKE}/silver/market_ticks" || exit 1
register gold_ohlc_1min      "${LAKE}/gold/ohlc_1min"      || exit 1

echo "[register] done:"
sql "SHOW TABLES FROM delta.market"
