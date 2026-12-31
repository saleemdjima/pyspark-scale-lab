#!/usr/bin/env bash
# Deploy the pipeline to MWAA, after terraform apply with enable_mwaa=true:
# publish the Spark code of HEAD and the champion model, point the DAG at them, upload the DAGs, create the emr pool.
# Usage: scripts/deploy_dags.sh

set -euo pipefail

DAGS_BUCKET="$(terraform -chdir=infra output -raw mwaa_dags_bucket)"
PREFIX="$(terraform -chdir=infra output -raw mwaa_variables_prefix)"
ENV_NAME="$(terraform -chdir=infra output -raw mwaa_environment_name)"

# The DAG runs code/<code_rev>/: one deploy = one commit.
REV="$(scripts/publish_code.sh)"
aws ssm put-parameter --name "${PREFIX}/code_rev" --type String --value "$REV" --overwrite >/dev/null
echo "code_rev = ${REV}"

# The model the DAG scores with, and its Python env: both published already, so these only print the URIs.
MODEL_ROOT="$(scripts/publish_model.sh)"
ML_ENV_URI="$(scripts/build_ml_env.sh)"
aws ssm put-parameter --name "${PREFIX}/model_root" --type String --value "$MODEL_ROOT" --overwrite >/dev/null
aws ssm put-parameter --name "${PREFIX}/ml_env_uri" --type String --value "$ML_ENV_URI" --overwrite >/dev/null
echo "model_root = ${MODEL_ROOT}, ml_env_uri = ${ML_ENV_URI}"

# aws s3 sync follows symlinks, so dags/symbols.txt is uploaded as a regular file.
aws s3 sync airflow/dags "s3://${DAGS_BUCKET}/dags" --delete --exclude "__pycache__/*" --only-show-errors
echo "DAGs synced to s3://${DAGS_BUCKET}/dags"

# One slot for all EMR tasks. include_deferred: a deferred task keeps its slot while Spark runs,
# otherwise a second job could start as soon as the first one is handed to the triggerer.
POOL='{"name": "emr", "slots": 1, "description": "One EMR Serverless job at a time", "include_deferred": true}'
if aws mwaa invoke-rest-api --name "$ENV_NAME" --path /pools/emr --method GET >/dev/null 2>&1; then
  aws mwaa invoke-rest-api --name "$ENV_NAME" --path /pools/emr --method PATCH --body "$POOL" >/dev/null
else
  aws mwaa invoke-rest-api --name "$ENV_NAME" --path /pools --method POST --body "$POOL" >/dev/null
fi
echo "pool emr: 1 slot, deferred tasks included"
