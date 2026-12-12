#!/usr/bin/env bash
# Create the S3 bucket that stores the Terraform state (run once per account).
set -euo pipefail
REGION="${REGION:-eu-central-1}"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
BUCKET="market-lab-tfstate-${ACCOUNT}"

aws s3api create-bucket --bucket "$BUCKET" --region "$REGION" \
  --create-bucket-configuration LocationConstraint="$REGION"
aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
# Versioning = every state write is kept, so a corrupted state can be rolled back.
aws s3api put-bucket-versioning --bucket "$BUCKET" --versioning-configuration Status=Enabled
aws s3api put-bucket-encryption --bucket "$BUCKET" --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
printf 'bucket = "%s"\nregion = "%s"\n' "$BUCKET" "$REGION" > infra/backend.hcl
echo "OK: $BUCKET, infra/backend.hcl written"
