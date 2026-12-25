# Customer-managed key for lab data: S3 objects, Athena results and logs.
data "aws_iam_policy_document" "kms_lab" {
  # Delegate key permissions to IAM in this account
  statement {
    sid       = "AccountAdministration"
    effect    = "Allow"
    actions   = ["kms:*"]
    resources = ["*"]

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${var.aws_account_id}:root"]
    }
  }
}

resource "aws_kms_key" "lab" {
  description             = "${var.project} data key"
  enable_key_rotation     = true
  deletion_window_in_days = 7
  policy                  = data.aws_iam_policy_document.kms_lab.json
}

# Human-readable name for the key.
resource "aws_kms_alias" "lab" {
  name          = "alias/${var.project}"
  target_key_id = aws_kms_key.lab.key_id
}