locals {
  name = "${var.project}-dashboard"
}

resource "aws_ecr_repository" "dashboard" {
  # checkov:skip=CKV_AWS_136: public image, default encryption
  name                 = local.name
  image_tag_mutability = "IMMUTABLE"
  force_delete         = true

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecr_lifecycle_policy" "dashboard" {
  repository = aws_ecr_repository.dashboard.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the last 3 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 3 }
      action       = { type = "expire" }
    }]
  })
}

data "aws_iam_policy_document" "assume_lambda" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "dashboard" {
  name               = local.name
  assume_role_policy = data.aws_iam_policy_document.assume_lambda.json
}

data "aws_iam_policy_document" "logs" {
  statement {
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.dashboard.arn}:*"]
  }
}

resource "aws_iam_role_policy" "logs" {
  role   = aws_iam_role.dashboard.id
  policy = data.aws_iam_policy_document.logs.json
}

resource "aws_cloudwatch_log_group" "dashboard" {
  # checkov:skip=CKV_AWS_158: no secrets, default encryption
  # checkov:skip=CKV_AWS_338: demo logs, 14 days
  name              = "/aws/lambda/${local.name}"
  retention_in_days = 14
}

resource "aws_lambda_function" "dashboard" {
  # checkov:skip=CKV_AWS_272: not supported for images
  # checkov:skip=CKV_AWS_117: calls no AWS service
  # checkov:skip=CKV_AWS_116: synchronous calls only
  # checkov:skip=CKV_AWS_50: single hop
  count = var.image_tag == "" ? 0 : 1

  function_name                  = local.name
  role                           = aws_iam_role.dashboard.arn
  package_type                   = "Image"
  image_uri                      = "${aws_ecr_repository.dashboard.repository_url}:${var.image_tag}"
  architectures                  = ["x86_64"]
  memory_size                    = var.memory_mb
  timeout                        = 30
  reserved_concurrent_executions = var.max_concurrency

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.dashboard.name
  }

  depends_on = [aws_iam_role_policy.logs]
}

resource "aws_lambda_function_url" "dashboard" {
  # checkov:skip=CKV_AWS_258: public page, capped by reserved concurrency
  count = var.image_tag == "" ? 0 : 1

  function_name      = aws_lambda_function.dashboard[0].function_name
  authorization_type = "NONE"
}
