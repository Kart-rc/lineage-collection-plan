data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

locals {
  domain_name = "${var.name_prefix}-opensearch"
  domain_arn  = "arn:aws:es:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:domain/${local.domain_name}"
  allowed_role_arns = [
    "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${var.name_prefix}-irsa-read-api",
    "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${var.name_prefix}-irsa-catalog-projector",
    "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${var.name_prefix}-irsa-check-runner",
  ]
}

resource "aws_cloudwatch_log_group" "index_slow" {
  name              = "/aws/opensearch/${local.domain_name}/index-slow-logs"
  retention_in_days = 365
  kms_key_id        = var.logs_kms_key_arn

  tags = var.tags
}

resource "aws_cloudwatch_log_group" "search_slow" {
  name              = "/aws/opensearch/${local.domain_name}/search-slow-logs"
  retention_in_days = 365
  kms_key_id        = var.logs_kms_key_arn

  tags = var.tags
}

resource "aws_cloudwatch_log_group" "audit" {
  name              = "/aws/opensearch/${local.domain_name}/audit-logs"
  retention_in_days = 365
  kms_key_id        = var.logs_kms_key_arn

  tags = var.tags
}

data "aws_iam_policy_document" "opensearch_log_publishing" {
  statement {
    sid    = "AllowOpenSearchToPublishLogs"
    effect = "Allow"

    principals {
      type        = "Service"
      identifiers = ["es.amazonaws.com"]
    }

    actions = [
      "logs:PutLogEvents",
      "logs:PutLogEventsBatch",
      "logs:CreateLogStream",
    ]

    resources = [
      "${aws_cloudwatch_log_group.index_slow.arn}:*",
      "${aws_cloudwatch_log_group.search_slow.arn}:*",
      "${aws_cloudwatch_log_group.audit.arn}:*",
    ]

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_cloudwatch_log_resource_policy" "opensearch" {
  policy_name     = "${var.name_prefix}-opensearch-log-policy"
  policy_document = data.aws_iam_policy_document.opensearch_log_publishing.json
}

data "aws_iam_policy_document" "opensearch_access" {
  statement {
    sid    = "AllowScopedPlatformRolesOnly"
    effect = "Allow"

    principals {
      type        = "AWS"
      identifiers = local.allowed_role_arns
    }

    actions = [
      "es:ESHttpGet",
      "es:ESHttpPost",
      "es:ESHttpPut",
      "es:ESHttpHead",
    ]

    resources = ["${local.domain_arn}/*"]
  }
}

resource "aws_opensearch_domain" "this" {
  domain_name    = local.domain_name
  engine_version = var.engine_version

  cluster_config {
    instance_type            = var.instance_type
    instance_count           = var.instance_count
    zone_awareness_enabled   = true
    dedicated_master_enabled = true
    dedicated_master_type    = var.master_instance_type
    dedicated_master_count   = 3

    zone_awareness_config {
      availability_zone_count = 3
    }
  }

  ebs_options {
    ebs_enabled = true
    volume_type = "gp3"
    volume_size = var.ebs_volume_size
  }

  vpc_options {
    subnet_ids         = var.data_subnet_ids
    security_group_ids = [var.opensearch_sg_id]
  }

  encrypt_at_rest {
    enabled    = true
    kms_key_id = var.kms_key_arn
  }

  node_to_node_encryption {
    enabled = true
  }

  domain_endpoint_options {
    enforce_https       = true
    tls_security_policy = "Policy-Min-TLS-1-2-2019-07"
  }

  advanced_security_options {
    enabled                        = true
    internal_user_database_enabled = false

    master_user_options {
      master_user_arn = var.master_user_arn
    }
  }

  log_publishing_options {
    cloudwatch_log_group_arn = aws_cloudwatch_log_group.index_slow.arn
    log_type                 = "INDEX_SLOW_LOGS"
  }

  log_publishing_options {
    cloudwatch_log_group_arn = aws_cloudwatch_log_group.search_slow.arn
    log_type                 = "SEARCH_SLOW_LOGS"
  }

  log_publishing_options {
    cloudwatch_log_group_arn = aws_cloudwatch_log_group.audit.arn
    log_type                 = "AUDIT_LOGS"
  }

  access_policies = data.aws_iam_policy_document.opensearch_access.json

  depends_on = [aws_cloudwatch_log_resource_policy.opensearch]

  tags = merge(var.tags, {
    Name = local.domain_name
  })
}
