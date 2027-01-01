# EMR Serverless application and execution role.

locals {
  # Glue databases the Spark job may read and write tables in.
  glue_databases = [
    aws_glue_catalog_database.lab.name,
    aws_glue_catalog_database.silver.name,
    aws_glue_catalog_database.gold.name,
    aws_glue_catalog_database.ref.name,
  ]
}

variable "emr_max_capacity" {
  description = "Ceiling for all running jobs of the Spark application (account quota is 64 vCPU)"
  type = object({
    cpu    = string
    memory = string
    disk   = string
  })
  default = {
    cpu    = "32 vCPU"
    memory = "128 GB"
    disk   = "1000 GB"
  }
}

variable "emr_release" {
  description = "EMR Serverless release label used by the Spark application"
  type        = string
  default     = "emr-spark-8.0.0"
}

# Allow the EMR Serverless service to assume the Spark execution role.
data "aws_iam_policy_document" "emr_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["emr-serverless.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "emr_exec" {
  name               = "${var.project}-emr-exec"
  assume_role_policy = data.aws_iam_policy_document.emr_assume.json
}

# Least privilege: read-only on inputs, read/write only where the job writes.
data "aws_iam_policy_document" "emr_exec_perms" {
  statement {
    sid       = "ListLabPrefixes"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lab.arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["raw/*", "code/*", "curated/*", "runs/*", "ml/*", "dashboard/*"]
    }
  }
  statement {
    sid       = "ReadInputs"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.lab.arn}/raw/*", "${aws_s3_bucket.lab.arn}/code/*"]
  }
  statement {
    sid     = "WriteOutputs"
    effect  = "Allow"
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = [
      "${aws_s3_bucket.lab.arn}/curated/*",
      "${aws_s3_bucket.lab.arn}/runs/*",
      "${aws_s3_bucket.lab.arn}/ml/*",
      # Extract of the public dashboard (pyspark_scale_lab/dashboard/extract.py).
      "${aws_s3_bucket.lab.arn}/dashboard/*",
    ]
  }
  statement {
    sid    = "WriteJobLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents", "logs:DescribeLogStreams",
    ]
    resources = [
      "arn:aws:logs:${var.region}:${var.aws_account_id}:log-group:/aws/emr-serverless/*",
      "arn:aws:logs:${var.region}:${var.aws_account_id}:log-group:/aws/emr-serverless/*:log-stream:*",
    ]
  }
  statement {
    sid       = "FindLogGroups"
    effect    = "Allow"
    actions   = ["logs:DescribeLogGroups"]
    resources = ["arn:aws:logs:${var.region}:${var.aws_account_id}:log-group:*"]
  }
  statement {
    sid    = "GlueLakehouse"
    effect = "Allow"
    actions = [
      "glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable",
      "glue:GetPartitions",
    ]
    # Tables only: databases are created by Terraform, never by the job.
    resources = concat(
      ["arn:aws:glue:${var.region}:${var.aws_account_id}:catalog"],
      [for db in local.glue_databases : "arn:aws:glue:${var.region}:${var.aws_account_id}:database/${db}"],
      [for db in local.glue_databases : "arn:aws:glue:${var.region}:${var.aws_account_id}:table/${db}/*"],
    )
  }
  statement {
    sid       = "UseLabKey"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
    resources = [aws_kms_key.lab.arn]
    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["s3.${var.region}.amazonaws.com"]
    }
  }
}

# Attach the execution permissions to the EMR Serverless role.
resource "aws_iam_role_policy" "emr_exec" {
  name   = "${var.project}-emr-exec-policy"
  role   = aws_iam_role.emr_exec.id
  policy = data.aws_iam_policy_document.emr_exec_perms.json
}

# Provision a Spark application that stops automatically after inactivity.
resource "aws_emrserverless_application" "spark" {
  name          = "${var.project}-spark"
  type          = "spark"
  release_label = var.emr_release

  # Avoid idle compute charges by stopping the application after 15 minutes.
  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 15
  }

  # Hard ceiling on what all running jobs of this application may use at once.
  maximum_capacity {
    cpu    = var.emr_max_capacity.cpu
    memory = var.emr_max_capacity.memory
    disk   = var.emr_max_capacity.disk
  }
}

# Application and role identifiers for job submission scripts.
output "emr_application_id" {
  description = "EMR Serverless Spark application ID"
  value       = aws_emrserverless_application.spark.id
}

output "emr_execution_role_arn" {
  description = "ARN of the IAM role used to execute Spark jobs"
  value       = aws_iam_role.emr_exec.arn
}
