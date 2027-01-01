#!/usr/bin/env bash
# Package pyspark_scale_lab, upload it under code/<git sha>/ and run one of its modules on EMR Serverless.
# Usage: scripts/submit_emr.sh <module> [module args...]     e.g. scripts/submit_emr.sh pipeline/smoke
# <module> is a path under src/pyspark_scale_lab/, without .py: pipeline/gold, bench/sort, ml/predict.
# The module gets --catalog glue --warehouse <iceberg warehouse> first, then the extra args.
# Optional: SPARK_CONF to size the job, NAME to label the run, PYTHON_ENV (build_ml_env.sh) to load the model.

set -euo pipefail

MODULE="${1:?module to run, e.g. pipeline/smoke, pipeline/gold, ml/predict}"
shift

APP="${APP:-$(terraform -chdir=infra output -raw emr_application_id)}"
ROLE="${ROLE:-$(terraform -chdir=infra output -raw emr_execution_role_arn)}"
BUCKET="${BUCKET:-$(terraform -chdir=infra output -raw bucket_name)}"
WAREHOUSE="${WAREHOUSE:-$(terraform -chdir=infra output -raw iceberg_warehouse)}"
SPARK_CONF="${SPARK_CONF:-}"
NAME="${NAME:-${MODULE##*/}}"
# Iceberg runtime shipped with the EMR release, not downloaded. On emr-spark-8.0.0 this alias points to
# iceberg-spark-runtime-4.0_2.13-1.10.1-amzn-0.jar (checked by listing /usr/share/aws/iceberg/lib on a worker).
ICEBERG_JAR="/usr/share/aws/iceberg/lib/iceberg-spark4-runtime.jar"
# The image's Python 3.13 (no numpy, no pandas), or the packed venv unpacked as ./environment.
PYTHON_ENV="${PYTHON_ENV:-}"
if [[ -n "$PYTHON_ENV" ]]; then
  PYTHON="./environment/bin/python"
  ARCHIVES="--conf spark.archives=${PYTHON_ENV}#environment"
else
  PYTHON="/usr/bin/python3.13"
  ARCHIVES=""
fi
PYTHON_CONF="${ARCHIVES} --conf spark.emr-serverless.driverEnv.PYSPARK_PYTHON=${PYTHON} --conf spark.emr-serverless.driverEnv.PYSPARK_DRIVER_PYTHON=${PYTHON} --conf spark.executorEnv.PYSPARK_PYTHON=${PYTHON}"

if [[ ! -f "src/pyspark_scale_lab/${MODULE}.py" ]]; then
  echo "No module src/pyspark_scale_lab/${MODULE}.py" >&2
  exit 1
fi

# Code is stored per commit, so every run can be traced back to the exact source.
REV="$(git rev-parse --short HEAD)"
if [[ -n "$(git status --porcelain -- src)" ]]; then
  REV="${REV}-dirty"
  echo "Warning: uncommitted changes in src/, uploading as ${REV}" >&2
fi
CODE="s3://${BUCKET}/code/${REV}"

BUILD="$(mktemp -d)"
trap 'rm -rf "$BUILD"' EXIT

# Zip the package (without bytecode caches) so the driver and executors can import it.
python3 - "$BUILD/pyspark_scale_lab.zip" <<'PYEOF'
import sys, zipfile
from pathlib import Path

with zipfile.ZipFile(sys.argv[1], "w", zipfile.ZIP_DEFLATED) as zf:
    for path in sorted(Path("src/pyspark_scale_lab").rglob("*.py")):
        zf.write(path, path.relative_to("src"))
PYEOF

aws s3 cp "$BUILD/pyspark_scale_lab.zip" "${CODE}/pyspark_scale_lab.zip" --only-show-errors
aws s3 cp "src/pyspark_scale_lab/${MODULE}.py" "${CODE}/entry/${MODULE}.py" --only-show-errors

# Job driver as JSON, built by Python so arguments are quoted correctly.
# spark.lab.code_rev lets a job record which commit produced its output.
python3 - "$BUILD/driver.json" "${CODE}/entry/${MODULE}.py" "--py-files ${CODE}/pyspark_scale_lab.zip --conf spark.jars=${ICEBERG_JAR} --conf spark.lab.code_rev=${REV} ${PYTHON_CONF} ${SPARK_CONF}" \
  --catalog glue --warehouse "$WAREHOUSE" "$@" <<'PYEOF'
import json, sys

out, entry, params, *args = sys.argv[1:]
driver = {"sparkSubmit": {"entryPoint": entry, "entryPointArguments": args, "sparkSubmitParameters": params.strip()}}
with open(out, "w") as f:
    json.dump(driver, f)
PYEOF

# Driver and executor logs are also copied to S3, so stdout can be read from the terminal.
LOGS="s3://${BUCKET}/runs/logs"
OVERRIDES="{\"monitoringConfiguration\": {\"s3MonitoringConfiguration\": {\"logUri\": \"${LOGS}/\"}}}"

RUN="$(aws emr-serverless start-job-run \
  --application-id "$APP" --execution-role-arn "$ROLE" \
  --name "${NAME}-${REV}" --job-driver "file://$BUILD/driver.json" \
  --configuration-overrides "$OVERRIDES" \
  --query jobRunId --output text)"
echo "job run ${RUN} (code ${CODE})"

# Wait for a terminal state, then print the outcome and the billed resources.
while true; do
  STATE="$(aws emr-serverless get-job-run --application-id "$APP" --job-run-id "$RUN" --query 'jobRun.state' --output text)"
  echo "$(date +%H:%M:%S) ${STATE}"
  case "$STATE" in
    SUCCESS | FAILED | CANCELLED) break ;;
  esac
  sleep 20
done

# Billing is filled in a few seconds after the terminal state: retry for up to a minute.
for _ in 1 2 3 4 5 6; do
  BILLED="$(aws emr-serverless get-job-run --application-id "$APP" --job-run-id "$RUN" \
    --query 'jobRun.billedResourceUtilization' --output text)"
  [[ "$BILLED" != "None" ]] && break
  sleep 10
done
aws emr-serverless get-job-run --application-id "$APP" --job-run-id "$RUN" \
  --query 'jobRun.{state: state, details: stateDetails, seconds: totalExecutionDurationSeconds, billed: billedResourceUtilization}' --output json
echo "driver stdout: aws s3 cp ${LOGS}/applications/${APP}/jobs/${RUN}/SPARK_DRIVER/stdout.gz - | gunzip"
echo "driver stderr: aws s3 cp ${LOGS}/applications/${APP}/jobs/${RUN}/SPARK_DRIVER/stderr.gz - | gunzip | tail -50"
[[ "$STATE" == "SUCCESS" ]]
