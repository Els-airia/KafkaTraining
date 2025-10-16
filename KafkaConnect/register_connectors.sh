#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL=${CONNECT_URL:-http://localhost:8083}
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "== Checking Kafka Connect at $CONNECT_URL =="
status_code=$(curl -s -o /dev/null -w "%{http_code}" "$CONNECT_URL/connectors") || true
if [[ "$status_code" != "200" ]]; then
  echo "Kafka Connect not reachable (HTTP $status_code). Make sure docker compose is up." >&2
  exit 1
fi

echo "== Deleting existing connectors if present =="
for c in csv-source-connector csv-sink-connector; do
  if curl -s -o /dev/null -w "%{http_code}" -X GET "$CONNECT_URL/connectors/$c" | grep -q '^200$'; then
    curl -s -X DELETE "$CONNECT_URL/connectors/$c" && echo "Deleted $c" || true
  fi
done

echo "== Creating source connector =="
curl -s -X POST -H 'Content-Type: application/json' \
  --data @"$DIR/connectors/csv-source.json" \
  "$CONNECT_URL/connectors" | jq . || true

echo "== Creating sink connector =="
curl -s -X POST -H 'Content-Type: application/json' \
  --data @"$DIR/connectors/csv-sink.json" \
  "$CONNECT_URL/connectors" | jq . || true

echo "== Connector statuses =="
for c in csv-source-connector csv-sink-connector; do
  echo "-- $c --"
  curl -s "$CONNECT_URL/connectors/$c/status" | jq . || true
done

echo "Done. Add lines to /data/input/orders.csv and watch /data/output/orders_output.csv"
