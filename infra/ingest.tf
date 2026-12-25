# Let EC2 instances assume the ingestion role.
data "aws_iam_policy_document" "ingest_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

# Role used by the ingestion instance.
resource "aws_iam_role" "ingest" {
  name               = "${var.project}-ingest"
  assume_role_policy = data.aws_iam_policy_document.ingest_assume.json
}

# Write and check objects under raw/ only.
data "aws_iam_policy_document" "ingest_perms" {
  statement {
    sid       = "WriteRaw"
    effect    = "Allow"
    actions   = ["s3:PutObject", "s3:GetObject"]
    resources = ["${aws_s3_bucket.lab.arn}/raw/*"]
  }
  statement {
    sid       = "ListRaw"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lab.arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["raw/*"]
    }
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

# Attach the S3 permissions to the role.
resource "aws_iam_role_policy" "ingest" {
  name   = "${var.project}-ingest-policy"
  role   = aws_iam_role.ingest.id
  policy = data.aws_iam_policy_document.ingest_perms.json
}

# Shell access through SSM Session Manager instead of SSH.
resource "aws_iam_role_policy_attachment" "ingest_ssm" {
  role       = aws_iam_role.ingest.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

# Wrapper that attaches the role to the EC2 instance.
resource "aws_iam_instance_profile" "ingest" {
  name = "${var.project}-ingest"
  role = aws_iam_role.ingest.name
}


#
## Network and AMI
#


# Default VPC of the account.
data "aws_vpc" "default" {
  default = true
}

# Main route table of the default VPC, used by its default subnets.
data "aws_route_table" "default_main" {
  vpc_id = data.aws_vpc.default.id
  filter {
    name   = "association.main"
    values = ["true"]
  }
}

# Gateway endpoint: S3 traffic from the VPC stays on the AWS network instead of the internet. Free.
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = data.aws_vpc.default.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [data.aws_route_table.default_main.id]
}

# Default subnets: public, so the instance reaches Binance, S3 and SSM without a NAT gateway.
data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

# Latest Amazon Linux 2023 image for Graviton (arm64).
data "aws_ssm_parameter" "al2023_arm64" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

# No inbound traffic at all; outbound HTTPS only.
resource "aws_security_group" "ingest" {
  name        = "${var.project}-ingest"
  description = "Ingestion instance: no inbound, HTTPS outbound"
  vpc_id      = data.aws_vpc.default.id
}

resource "aws_vpc_security_group_egress_rule" "ingest_https" {
  security_group_id = aws_security_group.ingest.id
  description       = "Binance and SSM over HTTPS; S3 goes through the VPC endpoint"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = "0.0.0.0/0"
}


#
## Ingestion instance
#

variable "ingest_enabled" {
  description = "Create the one-shot ingestion instance"
  type        = bool
  default     = false
}

locals {
  # One symbol per line in config/symbols.txt; blank lines and # comments are skipped.
  ingest_symbols = [
    for line in split("\n", file("${path.module}/../config/symbols.txt")) : trimspace(line)
    if trimspace(line) != "" && !startswith(trimspace(line), "#")
  ]
  ingest_periods = [for m in range(1, 13) : format("2025-%02d", m)]
}

# One-shot instance: runs the ingestion at boot, uploads its log, then terminates itself.
resource "aws_instance" "ingest" {
  count = var.ingest_enabled ? 1 : 0

  ami                                  = data.aws_ssm_parameter.al2023_arm64.value
  instance_type                        = "c7g.xlarge"
  subnet_id                            = data.aws_subnets.default.ids[0]
  vpc_security_group_ids               = [aws_security_group.ingest.id]
  iam_instance_profile                 = aws_iam_instance_profile.ingest.name
  instance_initiated_shutdown_behavior = "terminate"

  root_block_device {
    volume_size = 100
    volume_type = "gp3"
    encrypted   = true
  }

  metadata_options {
    http_tokens = "required"
  }

  user_data = <<-EOT
    #!/bin/bash
    command -v unzip >/dev/null 2>&1 || dnf install -y unzip
    echo ${base64encode(file("${path.module}/../scripts/ingest_binance.sh"))} | base64 -d > /opt/ingest_binance.sh
    chmod +x /opt/ingest_binance.sh
    BUCKET=${aws_s3_bucket.lab.id} \
    SYMBOLS="${join(" ", local.ingest_symbols)}" \
    PERIODS="${join(" ", local.ingest_periods)}" \
    GRANULARITY=monthly PARALLEL=4 \
      /opt/ingest_binance.sh 2>&1 | tee /var/log/ingest.log
    aws s3 cp /var/log/ingest.log "s3://${aws_s3_bucket.lab.id}/raw/_logs/ingest-$(date +%Y%m%dT%H%M).log"
    shutdown -h now
  EOT
}

output "ingest_instance_id" {
  value = one(aws_instance.ingest[*].id)
}
