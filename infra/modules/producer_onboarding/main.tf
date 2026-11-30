data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

# --- CloudWatch Logs Subscription Filter -> Platform Firehose ---

data "aws_iam_policy_document" "cw_to_firehose_assume" {
  statement {
    sid     = "CloudWatchLogsAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["logs.${data.aws_region.current.name}.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

data "aws_iam_policy_document" "cw_to_firehose_policy" {
  statement {
    sid    = "PutToSinglePlatformFirehoseStreamOnly"
    effect = "Allow"
    actions = [
      "firehose:PutRecord",
      "firehose:PutRecordBatch",
    ]
    resources = [var.platform_firehose_destination_arn]
  }
}

resource "aws_iam_role" "cw_to_firehose" {
  name               = "${var.name_prefix}-cw-to-firehose-role"
  assume_role_policy = data.aws_iam_policy_document.cw_to_firehose_assume.json

  tags = var.tags
}

resource "aws_iam_role_policy" "cw_to_firehose" {
  name   = "${var.name_prefix}-cw-to-firehose-policy"
  role   = aws_iam_role.cw_to_firehose.id
  policy = data.aws_iam_policy_document.cw_to_firehose_policy.json
}

resource "aws_cloudwatch_log_subscription_filter" "gateway_access" {
  for_each = toset(var.log_group_names)

  name            = "${var.name_prefix}-${replace(each.key, "/", "-")}-lineage"
  log_group_name  = each.key
  filter_pattern  = var.log_filter_pattern
  destination_arn = var.platform_firehose_destination_arn
  role_arn        = aws_iam_role.cw_to_firehose.arn
}

# --- OpenLineage / Evidence Producer Role (Zero Static Keys, Zero Prod Store Access) ---

locals {
  msk_topic_prefix = replace(var.platform_msk_cluster_arn, ":cluster/", ":topic/")
}

data "aws_iam_policy_document" "openlineage_producer_assume" {
  statement {
    sid     = "AllowProducerOIDCAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [var.producer_oidc_provider_arn]
    }

    condition {
      test     = "StringEquals"
      variable = "${replace(var.producer_oidc_issuer_url, "https://", "")}:sub"
      values   = [var.producer_service_account_subject]
    }

    condition {
      test     = "StringEquals"
      variable = "${replace(var.producer_oidc_issuer_url, "https://", "")}:aud"
      values   = ["sts.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "openlineage_producer" {
  statement {
    sid       = "MSKConnectEvidenceIngressOnly"
    effect    = "Allow"
    actions   = ["kafka-cluster:Connect"]
    resources = [var.platform_msk_cluster_arn]
  }

  statement {
    sid    = "MSKWriteEvidenceAndOpenLineageTopicsOnly"
    effect = "Allow"
    actions = [
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:WriteData",
    ]
    resources = [
      "${local.msk_topic_prefix}/lineage.evidence",
      "${local.msk_topic_prefix}/lineage.ol.raw",
      "${local.msk_topic_prefix}/lineage.unit-snapshots",
    ]
  }

  statement {
    sid    = "DenyPlatformStoresSecretsAndBedrock"
    effect = "Deny"
    actions = [
      "neptune-db:*",
      "rds-db:*",
      "es:*",
      "s3:*",
      "secretsmanager:*",
      "bedrock:*",
      "kafka-cluster:ReadData",
    ]
    resources = [
      "arn:aws:neptune-db:${data.aws_region.current.name}:${var.platform_account_id}:*",
      "arn:aws:rds-db:${data.aws_region.current.name}:${var.platform_account_id}:dbuser:*",
      "arn:aws:es:${data.aws_region.current.name}:${var.platform_account_id}:domain/*",
      var.platform_evidence_lake_bucket_arn,
      "${var.platform_evidence_lake_bucket_arn}/*",
      "arn:aws:secretsmanager:${data.aws_region.current.name}:${var.platform_account_id}:secret:*",
      "arn:aws:bedrock:${data.aws_region.current.name}::foundation-model/*",
      "${local.msk_topic_prefix}/lineage.changes",
    ]
  }
}

resource "aws_iam_role" "openlineage_producer" {
  name               = "${var.name_prefix}-openlineage-producer-role"
  assume_role_policy = data.aws_iam_policy_document.openlineage_producer_assume.json

  tags = var.tags
}

resource "aws_iam_role_policy" "openlineage_producer" {
  name   = "${var.name_prefix}-openlineage-producer-policy"
  role   = aws_iam_role.openlineage_producer.id
  policy = data.aws_iam_policy_document.openlineage_producer.json
}

locals {
  otelcol_metadata_only_yaml = templatefile("${path.module}/templates/otelcol-metadata-only.yaml.tftpl", {
    platform_otlp_endpoint = var.platform_otlp_endpoint
    producer_name          = var.name_prefix
  })
}
