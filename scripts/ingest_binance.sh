#!/usr/bin/env bash
# Download Binance trade archives, verify them and land the CSVs in S3 or in a local folder (idempotent).
# Same layout in both: raw/<granularity>/<symbol>/<symbol>-trades-<period>.csv

set -euo pipefail

: "${SYMBOLS:?}" "${PERIODS:?}"
if [ -z "${BUCKET:-}" ] && [ -z "${LOCAL_DIR:-}" ]; then
  echo "Set BUCKET (S3) or LOCAL_DIR (local folder)" >&2
  exit 1
fi
BUCKET="${BUCKET:-}"
LOCAL_DIR="${LOCAL_DIR:-}"
# Absolute path: ingest_one changes directory before landing the file.
if [ -n "$LOCAL_DIR" ]; then
  LOCAL_DIR="$(realpath -m "$LOCAL_DIR")"
fi
GRANULARITY="${GRANULARITY:-monthly}"
PARALLEL="${PARALLEL:-4}"
WORKDIR="${WORKDIR:-/var/tmp/ingest}"
BASE_URL="https://data.binance.vision/data/spot/${GRANULARITY}/trades"

# True if the CSV is already at its destination.
landed() {
  if [ -n "$LOCAL_DIR" ]; then
    [ -f "${LOCAL_DIR}/$1" ]
  else
    aws s3api head-object --bucket "$BUCKET" --key "$1" >/dev/null 2>&1
  fi
}

# Move or upload the CSV to its destination.
land() {
  if [ -n "$LOCAL_DIR" ]; then
    mkdir -p "$(dirname "${LOCAL_DIR}/$2")"
    mv "$1" "${LOCAL_DIR}/$2"
  else
    aws s3 cp "$1" "s3://${BUCKET}/$2" --only-show-errors
  fi
}

ingest_one() {
  local symbol="$1" period="$2"
  local name="${symbol}-trades-${period}"
  local key="raw/${GRANULARITY}/${symbol}/${name}.csv"
  local dir="${WORKDIR}/${name}"

  if landed "$key"; then
    echo "SKIP $key"
    return 0
  fi

  rm -rf "$dir" && mkdir -p "$dir" && cd "$dir"
  curl -fsSL --retry 5 -O "${BASE_URL}/${symbol}/${name}.zip" -O "${BASE_URL}/${symbol}/${name}.zip.CHECKSUM"
  sha256sum -c --quiet "${name}.zip.CHECKSUM"
  unzip -q "${name}.zip"
  land "${name}.csv" "$key"
  cd / && rm -rf "$dir"
  echo "DONE $key"
}
export -f landed land ingest_one
export BUCKET LOCAL_DIR GRANULARITY WORKDIR BASE_URL

for s in $SYMBOLS; do
  for p in $PERIODS; do
    echo "$s $p"
  done
done | xargs -P "$PARALLEL" -n 2 bash -euo pipefail -c 'ingest_one "$0" "$1"'
