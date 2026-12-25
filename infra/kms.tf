# Customer-managed key for lab data: S3 objects, Athena results and logs.
# Key policy: the account administers the key; usage is allowed only through S3 in this region,
# and each role still needs its own IAM permission (UseLabKey).
data "aws_iam_policy_document" "kms_lab" {
  # checkov:skip=CKV_AWS_109: Key policy: Resource "*" means this key only; Checkov evaluates it as an identity policy.
  # checkov:skip=CKV_AWS_111: Key policy: Resource "*" means this key only; Checkov evaluates it as an identity policy.
  # checkov:skip=CKV_AWS_356: Key policy: Resource "*" means this key only; Checkov evaluates it as an identity policy.
  statement {
    sid    = "KeyAdministration"
    effect = "Allow"
    actions = [
      "kms:Create*", "kms:Describe*", "kms:Enable*", "kms:List*", "kms:Put*", "kms:Update*",
      "kms:Revoke*", "kms:Disable*", "kms:Get*", "kms:Delete*", "kms:TagResource", "kms:UntagResource",
      "kms:ScheduleKeyDeletion", "kms:CancelKeyDeletion", "kms:RotateKeyOnDemand",
    ]
    resources = ["*"]

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${var.aws_account_id}:root"]
    }
  }
  statement {
    sid       = "UseThroughS3Only"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
    resources = ["*"]

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${var.aws_account_id}:root"]
    }
    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["s3.${var.region}.amazonaws.com"]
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
