#!/usr/bin/env bash
# Snapshot Binance exchangeInfo for the pipeline symbols into raw/, byte for byte.
# Usage: scripts/fetch_exchange_info.sh
# Writes s3://<bucket>/raw/ref/exchange_info/snapshot_date=<UTC day>/exchange_info.json and prints that URI.

set -euo pipefail

BUCKET="${BUCKET:-$(terraform -chdir=infra output -raw bucket_name)}"
DAY="$(date -u +%F)"
TARGET="s3://${BUCKET}/raw/ref/exchange_info/snapshot_date=${DAY}/exchange_info.json"

# Same rules as infra/ingest.tf: one symbol per line, blank lines and # comments skipped.
mapfile -t SYMBOLS < <(grep -v -e '^[[:space:]]*#' -e '^[[:space:]]*$' config/symbols.txt | tr -d ' \r')
QUERY="$(printf '"%s",' "${SYMBOLS[@]}")"
QUERY="[${QUERY%,}]"

TMP="$(mktemp)"
trap 'rm -f "$TMP"' EXIT

# Public market-data host: no API key, same payload as api.binance.com.
curl -fsS --get --data-urlencode "symbols=${QUERY}" "https://data-api.binance.vision/api/v3/exchangeInfo" -o "$TMP"

# Refuse a partial snapshot: every configured symbol must come back.
python3 - "$TMP" "${#SYMBOLS[@]}" <<'PY'
import json, sys
got = len(json.load(open(sys.argv[1]))["symbols"])
want = int(sys.argv[2])
if got != want:
    sys.exit(f"exchangeInfo returned {got} symbols, expected {want}")
print(f"{got} symbols")
PY

aws s3 cp "$TMP" "$TARGET" --only-show-errors
echo "$TARGET"
