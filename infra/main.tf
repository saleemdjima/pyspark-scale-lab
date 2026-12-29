resource "random_id" "suffix" {
  byte_length = 4
}

# Private bucket: S3
resource "aws_s3_bucket" "lab" {
  bucket        = "${var.project}-${random_id.suffix.hex}"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "lab" {
  bucket                  = aws_s3_bucket.lab.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lab" {
  bucket = aws_s3_bucket.lab.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.lab.arn
    }
    bucket_key_enabled = true
  }
}

# Refuse any request to the lab bucket that is not HTTPS with TLS 1.2 or newer.
data "aws_iam_policy_document" "lab_bucket" {
  statement {
    sid       = "DenyInsecureTransport"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.lab.arn, "${aws_s3_bucket.lab.arn}/*"]

    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
  statement {
    sid       = "DenyTlsOlderThan12"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.lab.arn, "${aws_s3_bucket.lab.arn}/*"]

    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "NumericLessThan"
      variable = "s3:TlsVersion"
      values   = ["1.2"]
    }
  }
}

resource "aws_s3_bucket_policy" "lab" {
  bucket = aws_s3_bucket.lab.id
  policy = data.aws_iam_policy_document.lab_bucket.json
}

# Every new EBS volume in this region is encrypted, whoever creates it.
resource "aws_ebs_encryption_by_default" "region" {
  enabled = true
}

# Glue configuration
resource "aws_glue_catalog_database" "lab" {
  name = "market_lab"
}

# One Glue database per Iceberg namespace: lab.silver.* and lab.gold.* live here.
resource "aws_glue_catalog_database" "silver" {
  name         = "silver"
  location_uri = "s3://${aws_s3_bucket.lab.id}/curated/warehouse/silver"
}

resource "aws_glue_catalog_database" "gold" {
  name         = "gold"
  location_uri = "s3://${aws_s3_bucket.lab.id}/curated/warehouse/gold"
}

# Reference data (lab.ref.*): small dimensions such as symbols, replaced as whole snapshots.
resource "aws_glue_catalog_database" "ref" {
  name         = "ref"
  location_uri = "s3://${aws_s3_bucket.lab.id}/curated/warehouse/ref"
}


# Athena workgroup SQL configuration
resource "aws_athena_workgroup" "lab" {
  name          = "${var.project}-wg"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 1073741824

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lab.id}/athena-result/"
      encryption_configuration {
        encryption_option = "SSE_KMS"
        kms_key_arn       = aws_kms_key.lab.arn
      }
    }
  }
}

# Keep previous versions of every object, so a bad delete or overwrite can be undone.
resource "aws_s3_bucket_versioning" "lab" {
  bucket = aws_s3_bucket.lab.id
  versioning_configuration {
    status = "Enabled"
  }
}

# Daily clean-up done by S3 itself: old versions, failed uploads and Athena results.
resource "aws_s3_bucket_lifecycle_configuration" "lab" {
  bucket     = aws_s3_bucket.lab.id
  depends_on = [aws_s3_bucket_versioning.lab]

  rule {
    id     = "expire-old-versions-and-failed-uploads"
    status = "Enabled"
    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 7
    }
    expiration {
      expired_object_delete_marker = true
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  rule {
    id     = "expire-athena-results"
    status = "Enabled"
    filter {
      prefix = "athena-result/"
    }
    expiration {
      days = 7
    }
  }
}
