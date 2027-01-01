#!/usr/bin/env bash
# Publish the Spark code of the current commit to s3://<bucket>/code/<sha>/ for the Airflow DAG.
# Usage: scripts/publish_code.sh        prints the sha to set as the Airflow Variable code_rev.
# Refuses uncommitted changes in src/: a scheduled run must map to an exact commit.

set -euo pipefail

BUCKET="${BUCKET:-$(terraform -chdir=infra output -raw bucket_name)}"

if [[ -n "$(git status --porcelain -- src)" ]]; then
  echo "Uncommitted changes in src/: commit them before publishing" >&2
  exit 1
fi
REV="$(git rev-parse --short HEAD)"
CODE="s3://${BUCKET}/code/${REV}"

BUILD="$(mktemp -d)"
trap 'rm -rf "$BUILD"' EXIT

# Same package layout as scripts/submit_emr.sh: the zip on --py-files, one entry file per module.
python3 - "$BUILD/pyspark_scale_lab.zip" <<'PYEOF'
import sys, zipfile
from pathlib import Path

with zipfile.ZipFile(sys.argv[1], "w", zipfile.ZIP_DEFLATED) as zf:
    for path in sorted(Path("src/pyspark_scale_lab").rglob("*.py")):
        zf.write(path, path.relative_to("src"))
PYEOF

aws s3 cp "$BUILD/pyspark_scale_lab.zip" "${CODE}/pyspark_scale_lab.zip" --only-show-errors
for module in silver completeness gold gold_checks; do
  aws s3 cp "src/pyspark_scale_lab/pipeline/${module}.py" "${CODE}/entry/pipeline/${module}.py" --only-show-errors
done

echo "published ${CODE}" >&2
echo "$REV"
