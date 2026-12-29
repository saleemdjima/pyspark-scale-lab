#!/usr/bin/env bash
# Run one SQL query in the lab Athena workgroup and print bytes scanned, time and rows.
# Usage: scripts/athena.sh "SELECT ..."
set -euo pipefail

SQL=${1:?usage: scripts/athena.sh "SQL"}
WG=$(terraform -chdir="$(dirname "$0")/../infra" output -raw athena_workgroup)

# Glue database = Iceberg namespace; the catalog is AwsDataCatalog.
QID=$(aws athena start-query-execution --work-group "$WG" \
  --query-execution-context Catalog=AwsDataCatalog \
  --query-string "$SQL" --query QueryExecutionId --output text)

# Poll until the query leaves QUEUED/RUNNING.
while :; do
  STATE=$(aws athena get-query-execution --query-execution-id "$QID" \
    --query QueryExecution.Status.State --output text)
  [[ $STATE == QUEUED || $STATE == RUNNING ]] || break
  sleep 2
done

aws athena get-query-execution --query-execution-id "$QID" --query 'QueryExecution.{
  state: Status.State, reason: Status.StateChangeReason,
  scannedBytes: Statistics.DataScannedInBytes, engineMs: Statistics.EngineExecutionTimeInMillis}'

# One line per row, tab-separated; the first line is the header.
if [[ $STATE == SUCCEEDED ]]; then
  aws athena get-query-results --query-execution-id "$QID" --max-items 50 \
    --output text --query 'ResultSet.Rows[].[Data[].VarCharValue]'
fi
