#!/usr/bin/env bash
# Build the dashboard image for one extract and push it to ECR. Prints the tag to pass to Terraform.
# Usage: scripts/publish_dashboard.sh <ecr repository url> [extract id]
set -euo pipefail

REPO_URL="$1"
EXTRACT="${2:-$(basename "$(ls -d data/dashboard/dash_* | sort | tail -1)")}"
[[ -d "data/dashboard/$EXTRACT" ]] || { echo "no extract data/dashboard/$EXTRACT" >&2; exit 1; }

# Tag = commit + extract snapshot: the repository is immutable, so a tag is never reused.
REV="$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- dashboard pyproject.toml uv.lock || echo -dirty)"
SNAPSHOT="${EXTRACT#dash_}"
TAG="${REV}-${SNAPSHOT%%_*}"
REGISTRY="${REPO_URL%%/*}"
REGION="$(cut -d. -f4 <<<"$REGISTRY")"

aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "$REGISTRY"
# Lambda accepts a single-platform image manifest: no attestation index.
docker buildx build --platform linux/amd64 --provenance=false --sbom=false \
  -f dashboard/Dockerfile --build-arg EXTRACT="$EXTRACT" -t "$REPO_URL:$TAG" --push .

echo "image_tag = \"$TAG\""
