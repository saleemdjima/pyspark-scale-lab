#!/usr/bin/env bash
# Copy a registered model version and its HAR coefficients to S3, print the folder.
# Usage: scripts/publish_model.sh [alias]   (default: champion)

set -euo pipefail

BUCKET="${BUCKET:-$(terraform -chdir=infra output -raw bucket_name)}"
NAME="volatility-5m"
ALIAS="${1:-champion}"
export MLFLOW_TRACKING_URI="${MLFLOW_TRACKING_URI:-http://127.0.0.1:5000}"

# Alias resolved once: model and HAR come from the same run.
read -r VERSION RUN_ID < <(uv run --quiet python -c "
from mlflow.tracking import MlflowClient
v = MlflowClient().get_model_version_by_alias('${NAME}', '${ALIAS}')
print(v.version, v.run_id)" 2> /dev/null) || {
  echo "No version of ${NAME} has the alias ${ALIAS}, or MLflow is not running at ${MLFLOW_TRACKING_URI}" >&2
  exit 1
}

# One folder per version, never overwritten.
DEST="s3://${BUCKET}/ml/models/${NAME}/v${VERSION}"
if aws s3 ls "${DEST}/model/MLmodel" > /dev/null; then
  echo "$DEST"
  exit 0
fi

BUILD="build/models/${NAME}/v${VERSION}"
rm -rf "$BUILD"
mkdir -p "$BUILD"
uv run --quiet mlflow artifacts download -u "models:/${NAME}/${VERSION}" -d "$BUILD/model" > /dev/null
uv run --quiet mlflow artifacts download -r "$RUN_ID" -a har_coefficients.json -d "$BUILD" > /dev/null

aws s3 cp --recursive --only-show-errors "$BUILD" "$DEST"
echo "$DEST"
