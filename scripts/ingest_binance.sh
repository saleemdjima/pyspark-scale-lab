#!/usr/bin/env bash
# Download Binance trade archives, verify them and land the CSVs in S3 (idempotent).

set -euo pipefail

: "${BUCKET:?}" "${SYMBOLS:?}" "${PERIODS:?}"
GRANULARITY="${GRANULARITY:-monthly}"
PARALLEL="${PARALLEL:-4}"
WORKDIR="${WORKDIR:-/var/tmp/ingest}"
BASE_URL="https://data.binance.vision/data/spot/${GRANULARITY}/trades"

ingest_one() {
  local symbol="$1" period="$2"
  local name="${symbol}-trades-${period}"
  local key="raw/${GRANULARITY}/${symbol}/${name}.csv"
  local dir="${WORKDIR}/${name}"

  if aws s3api head-object --bucket "$BUCKET" --key "$key" >/dev/null 2>&1; then
    echo "SKIP $key"
    return 0
  fi

  rm -rf "$dir" && mkdir -p "$dir" && cd "$dir"
  curl -fsSL --retry 5 -O "${BASE_URL}/${symbol}/${name}.zip" -O "${BASE_URL}/${symbol}/${name}.zip.CHECKSUM"
  sha256sum -c --quiet "${name}.zip.CHECKSUM"
  unzip -q "${name}.zip"
  aws s3 cp "${name}.csv" "s3://${BUCKET}/${key}" --only-show-errors
  cd / && rm -rf "$dir"
  echo "DONE $key"
}
export -f ingest_one
export BUCKET GRANULARITY WORKDIR BASE_URL

for s in $SYMBOLS; do
  for p in $PERIODS; do
    echo "$s $p"
  done
done | xargs -P "$PARALLEL" -n 2 bash -euo pipefail -c 'ingest_one "$0" "$1"'
