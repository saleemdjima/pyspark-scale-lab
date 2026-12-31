# Amazon MWAA (Airflow 3.3.1): network, DAG bucket, Airflow Variables, execution role, environment.
# Everything here exists only while enable_mwaa = true. MWAA and the NAT gateway are billed per hour,
# so they are created for the demo and removed the same day by setting it back to false.

variable "enable_mwaa" {
  description = "Create the MWAA environment and its network (billed per hour while it exists)"
  type        = bool
  default     = false
}

locals {
  mwaa      = var.enable_mwaa ? 1 : 0
  mwaa_name = "${var.project}-airflow"
  mwaa_cidr = "10.20.0.0/16"
  # Two fixed zones, so the network never changes when AWS adds a zone to the region.
  mwaa_azs = ["${var.region}a", "${var.region}b"]
  # MWAA reads Variables from SSM Parameter Store under this path; code_rev is written at deploy time.
  mwaa_variables_prefix = "/${var.project}/airflow/variables"
  mwaa_variables = {
    lab_bucket             = aws_s3_bucket.lab.id
    emr_application_id     = aws_emrserverless_application.spark.id
    emr_execution_role_arn = aws_iam_role.emr_exec.arn
    iceberg_warehouse      = "s3://${aws_s3_bucket.lab.id}/curated/warehouse"
  }
  emr_application_arn = "arn:aws:emr-serverless:${var.region}:${var.aws_account_id}:/applications/${aws_emrserverless_application.spark.id}"
}

#
## Network: two private subnets (MWAA requirement), one NAT gateway for outbound traffic
#
resource "aws_vpc" "mwaa" {
  # checkov:skip=CKV2_AWS_11: Demo VPC that exists for a few hours; flow logs would add cost and no reviewer.
  count                = local.mwaa
  cidr_block           = local.mwaa_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = local.mwaa_name }
}

# The default security group of the VPC allows nothing.
resource "aws_default_security_group" "mwaa" {
  count  = local.mwaa
  vpc_id = aws_vpc.mwaa[0].id
}

resource "aws_subnet" "mwaa_private" {
  count             = var.enable_mwaa ? 2 : 0
  vpc_id            = aws_vpc.mwaa[0].id
  cidr_block        = cidrsubnet(local.mwaa_cidr, 8, count.index)
  availability_zone = local.mwaa_azs[count.index]
  tags              = { Name = "${local.mwaa_name}-private-${count.index}" }
}

# Public subnet that only holds the NAT gateway.
resource "aws_subnet" "mwaa_public" {
  count             = local.mwaa
  vpc_id            = aws_vpc.mwaa[0].id
  cidr_block        = cidrsubnet(local.mwaa_cidr, 8, 100)
  availability_zone = local.mwaa_azs[0]
  tags              = { Name = "${local.mwaa_name}-public" }
}

resource "aws_internet_gateway" "mwaa" {
  count  = local.mwaa
  vpc_id = aws_vpc.mwaa[0].id
}

resource "aws_eip" "mwaa_nat" {
  count  = local.mwaa
  domain = "vpc"
}

# One NAT gateway in one zone: enough for a demo; production would run one per zone.
resource "aws_nat_gateway" "mwaa" {
  count         = local.mwaa
  allocation_id = aws_eip.mwaa_nat[0].id
  subnet_id     = aws_subnet.mwaa_public[0].id
  depends_on    = [aws_internet_gateway.mwaa]
}

resource "aws_route_table" "mwaa_public" {
  count  = local.mwaa
  vpc_id = aws_vpc.mwaa[0].id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.mwaa[0].id
  }
}

resource "aws_route_table_association" "mwaa_public" {
  count          = local.mwaa
  subnet_id      = aws_subnet.mwaa_public[0].id
  route_table_id = aws_route_table.mwaa_public[0].id
}

resource "aws_route_table" "mwaa_private" {
  count  = local.mwaa
  vpc_id = aws_vpc.mwaa[0].id
  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.mwaa[0].id
  }
}

resource "aws_route_table_association" "mwaa_private" {
  count          = var.enable_mwaa ? 2 : 0
  subnet_id      = aws_subnet.mwaa_private[count.index].id
  route_table_id = aws_route_table.mwaa_private[0].id
}

# S3 traffic (DAGs, logs, sensor checks) skips the NAT gateway: gateway endpoints are free.
resource "aws_vpc_endpoint" "mwaa_s3" {
  count             = local.mwaa
  vpc_id            = aws_vpc.mwaa[0].id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.mwaa_private[0].id]
}

# MWAA components talk to each other inside the group; outbound is HTTPS to AWS APIs and PyPI.
resource "aws_security_group" "mwaa" {
  count       = local.mwaa
  name        = local.mwaa_name
  description = "MWAA scheduler, workers and web server"
  vpc_id      = aws_vpc.mwaa[0].id
}

resource "aws_vpc_security_group_ingress_rule" "mwaa_self" {
  count                        = local.mwaa
  security_group_id            = aws_security_group.mwaa[0].id
  description                  = "Traffic between MWAA components"
  ip_protocol                  = "-1"
  referenced_security_group_id = aws_security_group.mwaa[0].id
}

resource "aws_vpc_security_group_egress_rule" "mwaa_self" {
  count                        = local.mwaa
  security_group_id            = aws_security_group.mwaa[0].id
  description                  = "Traffic between MWAA components, including its metadata database"
  ip_protocol                  = "-1"
  referenced_security_group_id = aws_security_group.mwaa[0].id
}

resource "aws_vpc_security_group_egress_rule" "mwaa_https" {
  count             = local.mwaa
  security_group_id = aws_security_group.mwaa[0].id
  description       = "AWS APIs (EMR Serverless, SSM, CloudWatch, SQS) and PyPI over HTTPS"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = "0.0.0.0/0"
}

#
## DAG bucket: dags/, requirements.txt
#
resource "aws_s3_bucket" "mwaa" {
  # checkov:skip=CKV_AWS_144: DAGs and requirements are rebuilt from git; a cross-region copy adds nothing.
  # checkov:skip=CKV_AWS_145: SSE-S3 on purpose: the content is public code, and a customer key here must also encrypt the whole environment.
  count         = local.mwaa
  bucket        = "${local.mwaa_name}-${random_id.suffix.hex}"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "mwaa" {
  count                   = local.mwaa
  bucket                  = aws_s3_bucket.mwaa[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# MWAA requires versioning: it pins requirements.txt by object version.
resource "aws_s3_bucket_versioning" "mwaa" {
  count  = local.mwaa
  bucket = aws_s3_bucket.mwaa[0].id
  versioning_configuration {
    status = "Enabled"
  }
}

# SSE-S3: a customer key on this bucket would force MWAA to use it for its database, queue and logs too.
# The bucket only holds the DAG, symbols.txt and requirements.txt, all public on GitHub.
resource "aws_s3_bucket_server_side_encryption_configuration" "mwaa" {
  count  = local.mwaa
  bucket = aws_s3_bucket.mwaa[0].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "mwaa" {
  count  = local.mwaa
  bucket = aws_s3_bucket.mwaa[0].id
  rule {
    id     = "expire-old-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days = 7
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

data "aws_iam_policy_document" "mwaa_bucket" {
  count = local.mwaa
  statement {
    sid       = "DenyInsecureTransport"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.mwaa[0].arn, "${aws_s3_bucket.mwaa[0].arn}/*"]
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
}

resource "aws_s3_bucket_policy" "mwaa" {
  count  = local.mwaa
  bucket = aws_s3_bucket.mwaa[0].id
  policy = data.aws_iam_policy_document.mwaa_bucket[0].json
}

resource "aws_s3_bucket_logging" "mwaa" {
  count         = local.mwaa
  bucket        = aws_s3_bucket.mwaa[0].id
  target_bucket = aws_s3_bucket.logs.id
  target_prefix = "access/airflow/"
}

resource "aws_s3_bucket_notification" "mwaa" {
  count       = local.mwaa
  bucket      = aws_s3_bucket.mwaa[0].id
  eventbridge = true
}

# The environment pins this exact object version; a new requirements.txt means a new version.
resource "aws_s3_object" "mwaa_requirements" {
  count      = local.mwaa
  bucket     = aws_s3_bucket.mwaa[0].id
  key        = "requirements.txt"
  source     = "${path.module}/../airflow/requirements.txt"
  etag       = filemd5("${path.module}/../airflow/requirements.txt")
  depends_on = [aws_s3_bucket_versioning.mwaa]
}

#
## Airflow Variables in SSM Parameter Store (not secrets: plain String parameters, free tier)
#
resource "aws_ssm_parameter" "mwaa_variables" {
  # checkov:skip=CKV2_AWS_34: Resource identifiers, not secrets; SecureString would add a key for nothing.
  for_each = var.enable_mwaa ? local.mwaa_variables : {}
  name     = "${local.mwaa_variables_prefix}/${each.key}"
  type     = "String"
  value    = each.value
}

# Set at every deploy (scripts/deploy_dags.sh): Terraform creates them, so they are destroyed with
# the environment, and leaves their values alone afterwards.
resource "aws_ssm_parameter" "mwaa_deploy_variables" {
  # checkov:skip=CKV2_AWS_34: A commit hash and S3 URIs, not secrets.
  for_each = var.enable_mwaa ? toset(["code_rev", "model_root", "ml_env_uri"]) : toset([])
  name     = "${local.mwaa_variables_prefix}/${each.key}"
  type     = "String"
  value    = "unset"
  lifecycle {
    ignore_changes = [value]
  }
}

#
## Log groups created ahead of MWAA, so they get a retention and are deleted with the environment
#
resource "aws_cloudwatch_log_group" "mwaa" {
  # checkov:skip=CKV_AWS_158: Airflow logs hold no data values; the AWS-managed encryption is enough.
  # checkov:skip=CKV_AWS_338: Demo environment, deleted the same day; one week covers any debugging.
  for_each          = var.enable_mwaa ? toset(["DAGProcessing", "Scheduler", "Task", "WebServer", "Worker"]) : toset([])
  name              = "airflow-${local.mwaa_name}-${each.key}"
  retention_in_days = 7
}

#
## Execution role: run jobs on the Spark application, nothing else
#
data "aws_iam_policy_document" "mwaa_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["airflow.amazonaws.com", "airflow-env.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "mwaa" {
  count              = local.mwaa
  name               = "${local.mwaa_name}-exec"
  assume_role_policy = data.aws_iam_policy_document.mwaa_assume.json
}

data "aws_iam_policy_document" "mwaa_perms" {
  count = local.mwaa
  statement {
    sid       = "PublishMetrics"
    effect    = "Allow"
    actions   = ["airflow:PublishMetrics"]
    resources = ["arn:aws:airflow:${var.region}:${var.aws_account_id}:environment/${local.mwaa_name}"]
  }
  statement {
    sid       = "ReadDagBucket"
    effect    = "Allow"
    actions   = ["s3:GetObject*", "s3:GetBucket*", "s3:List*"]
    resources = [aws_s3_bucket.mwaa[0].arn, "${aws_s3_bucket.mwaa[0].arn}/*"]
  }
  statement {
    sid       = "CheckPublicAccessBlock"
    effect    = "Allow"
    actions   = ["s3:GetAccountPublicAccessBlock"]
    resources = ["*"]
  }
  statement {
    sid       = "SensorListRawMonthly"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lab.arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["raw/monthly/*", "ml/monitoring/*"]
    }
  }
  statement {
    # HeadObject, used by S3KeySensor, needs s3:GetObject; the retrain check reads the monitor status.
    sid       = "SensorHeadRawMonthly"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.lab.arn}/raw/monthly/*", "${aws_s3_bucket.lab.arn}/ml/monitoring/*"]
  }
  statement {
    sid       = "UseLabKeyThroughS3"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
    resources = [aws_kms_key.lab.arn]
    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["s3.${var.region}.amazonaws.com"]
    }
  }
  statement {
    sid       = "RunSparkJobs"
    effect    = "Allow"
    actions   = ["emr-serverless:GetApplication", "emr-serverless:StartApplication", "emr-serverless:StartJobRun"]
    resources = [local.emr_application_arn]
  }
  statement {
    sid       = "FollowSparkJobs"
    effect    = "Allow"
    actions   = ["emr-serverless:GetJobRun", "emr-serverless:CancelJobRun"]
    resources = ["${local.emr_application_arn}/jobruns/*"]
  }
  statement {
    sid       = "PassOnlyTheSparkRole"
    effect    = "Allow"
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.emr_exec.arn]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["emr-serverless.amazonaws.com"]
    }
  }
  statement {
    sid       = "ReadAirflowVariables"
    effect    = "Allow"
    actions   = ["ssm:GetParameter"]
    resources = ["arn:aws:ssm:${var.region}:${var.aws_account_id}:parameter${local.mwaa_variables_prefix}/*"]
  }
  statement {
    sid    = "WriteAirflowLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogStream", "logs:CreateLogGroup", "logs:PutLogEvents", "logs:GetLogEvents",
      "logs:GetLogRecord", "logs:GetLogGroupFields", "logs:GetQueryResults",
    ]
    resources = ["arn:aws:logs:${var.region}:${var.aws_account_id}:log-group:airflow-${local.mwaa_name}-*"]
  }
  statement {
    sid       = "FindLogGroups"
    effect    = "Allow"
    actions   = ["logs:DescribeLogGroups"]
    resources = ["arn:aws:logs:${var.region}:${var.aws_account_id}:log-group:*"]
  }
  statement {
    # checkov:skip=CKV_AWS_356: PutMetricData has no resource-level permissions in IAM.
    sid       = "PutMetrics"
    effect    = "Allow"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]
  }
  statement {
    # Celery task queue that MWAA creates in its own service account.
    sid    = "CeleryQueue"
    effect = "Allow"
    actions = [
      "sqs:ChangeMessageVisibility", "sqs:DeleteMessage", "sqs:GetQueueAttributes", "sqs:GetQueueUrl",
      "sqs:ReceiveMessage", "sqs:SendMessage",
    ]
    resources = ["arn:aws:sqs:${var.region}:*:airflow-celery-*"]
  }
  statement {
    # The Celery queue is encrypted with an AWS-owned key, used only through SQS.
    sid           = "CeleryQueueKey"
    effect        = "Allow"
    actions       = ["kms:Decrypt", "kms:DescribeKey", "kms:GenerateDataKey*", "kms:Encrypt"]
    not_resources = ["arn:aws:kms:*:${var.aws_account_id}:key/*"]
    condition {
      test     = "StringLike"
      variable = "kms:ViaService"
      values   = ["sqs.${var.region}.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "mwaa" {
  count  = local.mwaa
  name   = "${local.mwaa_name}-exec-policy"
  role   = aws_iam_role.mwaa[0].id
  policy = data.aws_iam_policy_document.mwaa_perms[0].json
}

#
## Environment
#
resource "aws_mwaa_environment" "this" {
  # checkov:skip=CKV2_AWS_66: The web server is public behind IAM authentication (no VPN for a demo); workers stay private.
  count             = local.mwaa
  name              = local.mwaa_name
  airflow_version   = "3.3.1"
  environment_class = "mw1.micro"

  execution_role_arn             = aws_iam_role.mwaa[0].arn
  source_bucket_arn              = aws_s3_bucket.mwaa[0].arn
  dag_s3_path                    = "dags/"
  requirements_s3_path           = aws_s3_object.mwaa_requirements[0].key
  requirements_s3_object_version = aws_s3_object.mwaa_requirements[0].version_id
  webserver_access_mode          = "PUBLIC_ONLY"

  # Variables come from SSM; connections stay on the default (the execution role), no lookup.
  airflow_configuration_options = {
    "secrets.backend" = "airflow.providers.amazon.aws.secrets.systems_manager.SystemsManagerParameterStoreBackend"
    "secrets.backend_kwargs" = jsonencode({
      variables_prefix   = local.mwaa_variables_prefix
      connections_prefix = null
    })
  }

  network_configuration {
    security_group_ids = [aws_security_group.mwaa[0].id]
    subnet_ids         = aws_subnet.mwaa_private[*].id
  }

  logging_configuration {
    dag_processing_logs {
      enabled   = true
      log_level = "INFO"
    }
    scheduler_logs {
      enabled   = true
      log_level = "INFO"
    }
    task_logs {
      enabled   = true
      log_level = "INFO"
    }
    webserver_logs {
      enabled   = true
      log_level = "WARNING"
    }
    worker_logs {
      enabled   = true
      log_level = "INFO"
    }
  }

  depends_on = [
    aws_iam_role_policy.mwaa,
    aws_route_table_association.mwaa_private,
    aws_cloudwatch_log_group.mwaa,
  ]
}

output "mwaa_dags_bucket" {
  description = "Bucket that holds dags/ and requirements.txt (empty when MWAA is off)"
  value       = one(aws_s3_bucket.mwaa[*].id)
}

output "mwaa_webserver_url" {
  description = "Airflow UI (empty when MWAA is off)"
  value       = one(aws_mwaa_environment.this[*].webserver_url)
}

output "mwaa_environment_name" {
  description = "MWAA environment name (empty when MWAA is off)"
  value       = one(aws_mwaa_environment.this[*].name)
}

output "mwaa_variables_prefix" {
  description = "SSM path of the Airflow Variables; code_rev is written there at deploy time"
  value       = local.mwaa_variables_prefix
}
