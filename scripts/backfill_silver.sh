#!/usr/bin/env bash
# Load several months of raw CSV into lab.silver.trades, one EMR job per month, in order.
# Usage: scripts/backfill_silver.sh <first month> <last month>     e.g. scripts/backfill_silver.sh 2025-04 2025-12
# Stops at the first failed month. Rerunning a month is safe: the MERGE inserts only new trades.

set -euo pipefail

FIRST="${1:?first month, e.g. 2025-04}"
LAST="${2:?last month, e.g. 2025-12}"
BUCKET="${BUCKET:-$(terraform -chdir=infra output -raw bucket_name)}"
# 15 executors x 4 vCPU + a 4-vCPU driver = the 64-vCPU account quota.
SPARK_CONF="${SPARK_CONF:---conf spark.driver.cores=4 --conf spark.driver.memory=12g --conf spark.executor.cores=4 --conf spark.executor.memory=12g --conf spark.executor.instances=8 --conf spark.dynamicAllocation.initialExecutors=8 --conf spark.dynamicAllocation.maxExecutors=15}"

# One job at a time: concurrent MERGE commits on the same table would conflict and retry.
month="$FIRST"
while [[ ! "$month" > "$LAST" ]]; do
  echo "=== silver ${month}"
  NAME="silver-${month}" SPARK_CONF="$SPARK_CONF" BUCKET="$BUCKET" \
    scripts/submit_emr.sh silver --input "s3://${BUCKET}/raw/monthly/*/*-${month}.csv"
  month="$(date -u -d "${month}-01 +1 month" +%Y-%m)"
done
