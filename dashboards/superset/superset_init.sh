#!/bin/sh
# Start Superset: prepare its metadata database, create the admin user,
# add the Trino connection, then serve.
set -e

superset db upgrade

superset fab create-admin \
  --username "${SUPERSET_USER:-admin}" --firstname Pulse --lastname Admin \
  --email admin@example.com --password "${SUPERSET_PASSWORD:-admin}" || true

superset init

# So the lake's tables can be queried in SQL Lab straight away.
superset set-database-uri \
  --database_name "Trino Lakehouse" \
  --uri "trino://superset@trino:8080/delta"

exec /usr/bin/run-server.sh
