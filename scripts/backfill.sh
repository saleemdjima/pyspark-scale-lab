#!/usr/bin/env bash
# Load a range of months into one layer, one EMR job per month, in order.
# Usage: scripts/backfill.sh silver|gold <first month> <last month>     e.g. scripts/backfill.sh gold 2025-02 2025-12
# silver: raw CSV of the month into lab.silver.trades (insert-only MERGE).
# gold:   rebuild the month's days in lab.gold.bars_1m, then run gold_checks on them; a failed check stops the loop.
# Stops at the first failed job. Rerunning a month is safe for both layers.

set -euo pipefail

LAYER="${1:?layer: silver or gold}"
FIRST="${2:?first month, e.g. 2025-02}"
LAST="${3:?last month, e.g. 2025-12}"
[[ "$LAYER" == silver || "$LAYER" == gold ]] || { echo "layer must be silver or gold" >&2; exit 1; }

BUCKET="${BUCKET:-$(terraform -chdir=infra output -raw bucket_name)}"
# 15 executors x 4 vCPU + a 4-vCPU driver = the 64-vCPU account quota.
SPARK_CONF="${SPARK_CONF:---conf spark.driver.cores=4 --conf spark.driver.memory=12g --conf spark.executor.cores=4 --conf spark.executor.memory=12g --conf spark.executor.instances=8 --conf spark.dynamicAllocation.initialExecutors=8 --conf spark.dynamicAllocation.maxExecutors=15}"
export BUCKET SPARK_CONF

# One job at a time: one job takes the whole vCPU quota, and concurrent commits on a table conflict.
month="$FIRST"
while [[ ! "$month" > "$LAST" ]]; do
  start="${month}-01"
  end="$(date -u -d "${start} +1 month -1 day" +%F)"
  echo "=== ${LAYER} ${month}"
  if [[ "$LAYER" == silver ]]; then
    NAME="silver-${month}" scripts/submit_emr.sh pipeline/silver --input "s3://${BUCKET}/raw/monthly/*/*-${month}.csv"
  else
    NAME="gold-${month}" scripts/submit_emr.sh pipeline/gold --start "$start" --end "$end"
    NAME="gold-checks-${month}" scripts/submit_emr.sh pipeline/gold_checks --start "$start" --end "$end"
  fi
  month="$(date -u -d "${start} +1 month" +%Y-%m)"
done
