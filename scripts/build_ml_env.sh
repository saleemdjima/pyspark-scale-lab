#!/usr/bin/env bash
# Build the Python env of the EMR jobs that load the model, upload it, print its S3 URI.
# Usage: scripts/build_ml_env.sh [model requirements]

set -euo pipefail

BUCKET="${BUCKET:-$(terraform -chdir=infra output -raw bucket_name)}"
IMAGE="public.ecr.aws/emr-on-eks/spark/emr-spark-8.0.0:20261207-x86_64"
REQUIREMENTS="${1:-serving/model/requirements.txt}"
BUILD="build/ml-env"
mkdir -p "$BUILD"

# Model pins with the client-only MLflow, plus pyarrow (pandas UDFs) and boto3 (model on S3).
sed 's/^mlflow==/mlflow-skinny==/' "$REQUIREMENTS" > "$BUILD/requirements.txt"
{
  echo # MLflow's file has no final newline
  echo "pyarrow==27.0.0"
  echo "boto3==1.45.11"
} >> "$BUILD/requirements.txt"

# Named after its requirements: built and uploaded once.
HASH="$(sha256sum "$BUILD/requirements.txt" | cut -c1-12)"
URI="s3://${BUCKET}/ml/envs/ml-env-${HASH}.tar.gz"
if aws s3 ls "$URI" > /dev/null; then
  echo "$URI"
  exit 0
fi

# Built in the EMR image, so compiled wheels match the executors.
docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD/$BUILD:/out" --entrypoint bash "$IMAGE" -c '
  set -euo pipefail
  python3.13 -m venv --copies /tmp/env
  /tmp/env/bin/pip install --quiet --no-cache-dir --disable-pip-version-check -r /out/requirements.txt venv-pack==0.2.0
  /tmp/env/bin/venv-pack --quiet --prefix /tmp/env --output /out/ml-env.tar.gz --force'

aws s3 cp --only-show-errors "$BUILD/ml-env.tar.gz" "$URI"
echo "$URI"
