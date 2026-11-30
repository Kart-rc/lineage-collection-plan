data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

locals {
  stores = {
    neptune = {
      description = "Customer-managed KMS key for Lineage Amazon Neptune cluster encryption"
      service     = "rds.${data.aws_region.current.name}.amazonaws.com"
    }
    msk = {
      description = "Customer-managed KMS key for Lineage Amazon MSK cluster encryption"
      service     = "kafka.${data.aws_region.current.name}.amazonaws.com"
    }
    aurora = {
      description = "Customer-managed KMS key for Lineage Amazon Aurora PostgreSQL encryption"
      service     = "rds.${data.aws_region.current.name}.amazonaws.com"
    }
    archive_s3_iceberg = {
      description = "Customer-managed KMS key for Lineage S3 evidence lake, Iceberg, and Firehose"
      service     = "s3.${data.aws_region.current.name}.amazonaws.com"
    }
    opensearch = {
      description = "Customer-managed KMS key for Lineage Amazon OpenSearch domain encryption"
      service     = "es.${data.aws_region.current.name}.amazonaws.com"
    }
    cloudwatch_logs = {
      description = "Customer-managed KMS key for Lineage CloudWatch log groups"
      service     = "logs.${data.aws_region.current.name}.amazonaws.com"
    }
    eks_secrets = {
      description = "Customer-managed KMS key for Lineage EKS Kubernetes secrets envelope encryption"
      service     = "eks.${data.aws_region.current.name}.amazonaws.com"
    }
    glue_catalog = {
      description = "Customer-managed KMS key for Lineage AWS Glue Data Catalog encryption"
      service     = "glue.${data.aws_region.current.name}.amazonaws.com"
    }
    secrets_manager = {
      description = "Customer-managed KMS key for Lineage Secrets Manager rotated credentials"
      service     = "secretsmanager.${data.aws_region.current.name}.amazonaws.com"
    }
  }
}

data "aws_iam_policy_document" "store_key_policy" {
  for_each = local.stores

  statement {
    sid    = "KeyAdministration"
    effect = "Allow"

    principals {
      type        = "AWS"
      identifiers = [var.kms_admin_role_arn]
    }

    actions = [
      "kms:Create*",
      "kms:Describe*",
      "kms:Enable*",
      "kms:List*",
      "kms:Put*",
      "kms:Update*",
      "kms:Revoke*",
      "kms:Disable*",
      "kms:Get*",
      "kms:Delete*",
      "kms:TagResource",
      "kms:UntagResource",
      "kms:ScheduleKeyDeletion",
      "kms:CancelKeyDeletion",
    ]

    resources = ["*"]
  }

  statement {
    sid    = "AllowScopedAccountCallerViaService"
    effect = "Allow"

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"]
    }

    actions = [
      "kms:Encrypt",
      "kms:Decrypt",
      "kms:ReEncrypt*",
      "kms:GenerateDataKey*",
      "kms:DescribeKey",
      "kms:CreateGrant",
    ]

    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "kms:CallerAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }

    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = [each.value.service]
    }
  }

  dynamic "statement" {
    for_each = each.key == "cloudwatch_logs" ? [1] : []
    content {
      sid    = "AllowCloudWatchLogsService"
      effect = "Allow"

      principals {
        type        = "Service"
        identifiers = ["logs.${data.aws_region.current.name}.amazonaws.com"]
      }

      actions = [
        "kms:Encrypt",
        "kms:Decrypt",
        "kms:ReEncrypt*",
        "kms:GenerateDataKey*",
        "kms:DescribeKey",
      ]

      resources = ["*"]

      condition {
        test     = "ArnLike"
        variable = "kms:EncryptionContext:aws:logs:arn"
        values   = ["arn:aws:logs:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:log-group:*"]
      }
    }
  }

  dynamic "statement" {
    for_each = each.key == "archive_s3_iceberg" ? [1] : []
    content {
      sid    = "AllowDeliveryServicesS3AndFirehose"
      effect = "Allow"

      principals {
        type        = "Service"
        identifiers = ["firehose.amazonaws.com", "delivery.logs.amazonaws.com"]
      }

      actions = [
        "kms:Encrypt",
        "kms:Decrypt",
        "kms:ReEncrypt*",
        "kms:GenerateDataKey*",
        "kms:DescribeKey",
      ]

      resources = ["*"]

      condition {
        test     = "StringEquals"
        variable = "aws:SourceAccount"
        values   = [data.aws_caller_identity.current.account_id]
      }
    }
  }
}

resource "aws_kms_key" "store" {
  for_each = local.stores

  description             = each.value.description
  deletion_window_in_days = var.deletion_window_in_days
  enable_key_rotation     = true
  multi_region            = false
  policy                  = data.aws_iam_policy_document.store_key_policy[each.key].json

  tags = merge(var.tags, {
    Name  = "${var.name_prefix}-kms-${replace(each.key, "_", "-")}"
    Store = each.key
  })
}

resource "aws_kms_alias" "store" {
  for_each = local.stores

  name          = "alias/${var.name_prefix}-${replace(each.key, "_", "-")}"
  target_key_id = aws_kms_key.store[each.key].key_id
}
