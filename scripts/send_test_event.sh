#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# send_test_event.sh
#
# Sends a sample vehicle sales event to the API for quick smoke testing.
# Usage: ./scripts/send_test_event.sh
# -----------------------------------------------------------------------------

set -eu

API_URL="${API_URL:-http://localhost:8000}"

SALE_ID="$(cat /proc/sys/kernel/random/uuid 2>/dev/null || python3 -c 'import uuid; print(uuid.uuid4())')"
TIMESTAMP="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"

echo "Sending test sale event (sale_id=${SALE_ID}) to ${API_URL}/sales ..."

curl -s -w "\nHTTP Status: %{http_code}\n" \
  -X POST "${API_URL}/sales" \
  -H "Content-Type: application/json" \
  -d "{
    \"sale_id\": \"${SALE_ID}\",
    \"dealership_id\": 101,
    \"vin\": \"1HGCM82633A123456\",
    \"sale_price\": 28995.00,
    \"sale_timestamp\": \"${TIMESTAMP}\"
  }"
