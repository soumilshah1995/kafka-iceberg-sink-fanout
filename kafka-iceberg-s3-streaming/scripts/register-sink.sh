#!/usr/bin/env bash
# Register the Iceberg sink (POST) to a Kafka Connect worker.
# Default matches docker-compose: connect service is localhost:8084
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONNECT_URL="${KAFKA_CONNECT_URL:-http://localhost:8084}"
JSON="${ROOT}/connectors/register-iceberg-sink.json"

if [[ ! -f "$JSON" ]]; then
  echo "Missing $JSON" >&2
  exit 1
fi

echo "Kafka Connect: $CONNECT_URL"
echo "Registering connector from $JSON"

# Re-register: delete if it already exists
if curl -fsS -o /dev/null "$CONNECT_URL/connectors/iceberg-sink" 2>/dev/null; then
  echo "Deleting existing connector iceberg-sink..."
  curl -sS -X DELETE "$CONNECT_URL/connectors/iceberg-sink"
  sleep 1
fi

echo "Creating connector..."
curl -sS -X POST \
  -H "Content-Type: application/json" \
  --data-binary "@$JSON" \
  "$CONNECT_URL/connectors"

echo
echo "Status (Connect may not expose status for a few seconds after create):"
for _ in 1 2 3 4 5 6 7 8 9 10; do
  if out="$(curl -fsS "$CONNECT_URL/connectors/iceberg-sink/status" 2>/dev/null)"; then
    echo "$out"
    exit 0
  fi
  sleep 1
done
echo "Still no /status for iceberg-sink after ~10s. Is Connect up at $CONNECT_URL ?" >&2
curl -sS "$CONNECT_URL/connectors/iceberg-sink/status" || true
echo
