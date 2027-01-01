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

# Same package layout as scripts/submit_emr.sh: the zip on --py-files, and an entry file for every
# runnable module (the ones with a __main__ guard), so no list has to follow the DAG.
python3 - "$BUILD" <<'PYEOF'
import shutil, sys, zipfile
from pathlib import Path

build = Path(sys.argv[1])
package = Path("src/pyspark_scale_lab")
with zipfile.ZipFile(build / "pyspark_scale_lab.zip", "w", zipfile.ZIP_DEFLATED) as zf:
    for path in sorted(package.rglob("*.py")):
        zf.write(path, path.relative_to("src"))
        if 'if __name__ == "__main__":' in path.read_text():
            entry = build / "entry" / path.relative_to(package)
            entry.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(path, entry)
PYEOF

aws s3 cp "$BUILD/pyspark_scale_lab.zip" "${CODE}/pyspark_scale_lab.zip" --only-show-errors
aws s3 cp --recursive "$BUILD/entry" "${CODE}/entry" --only-show-errors

echo "published ${CODE}" >&2
echo "$REV"
