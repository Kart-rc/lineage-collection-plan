data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

locals {
  cluster_name        = "${var.name_prefix}-eks"
  msk_topic_prefix    = replace(var.msk_cluster_arn, ":cluster/", ":topic/")
  neptune_db_arn      = "arn:aws:neptune-db:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:${var.neptune_cluster_resource_id}/*"
  aurora_dbuser_base  = "arn:aws:rds-db:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:dbuser:${var.aurora_cluster_resource_id}"
  aurora_secret_arn   = "arn:aws:secretsmanager:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:secret:rds!cluster-*"
  bedrock_arn_pattern = "arn:aws:bedrock:${data.aws_region.current.name}::foundation-model/*"

  service_accounts = toset([
    "identity-resolver",
    "confidence-scorer",
    "graph-writer",
    "reconciler",
    "impact-service",
    "pr-bot",
    "contract-gate",
    "rca-service",
    "circuit-breaker",
    "read-api",
    "catalog-projector",
    "check-runner",
    "model-assisted-extractor",
    "collector-consumer",
  ])
}

resource "aws_cloudwatch_log_group" "eks_control_plane" {
  name              = "/aws/eks/${local.cluster_name}/cluster"
  retention_in_days = 365
  kms_key_id        = var.logs_kms_key_arn

  tags = merge(var.tags, {
    Name = "${local.cluster_name}-logs"
  })
}

data "aws_iam_policy_document" "eks_cluster_assume" {
  statement {
    sid     = "EKSClusterAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["eks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "eks_cluster" {
  name               = "${local.cluster_name}-role"
  assume_role_policy = data.aws_iam_policy_document.eks_cluster_assume.json

  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "eks_cluster" {
  role       = aws_iam_role.eks_cluster.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSClusterPolicy"
}

resource "aws_eks_cluster" "this" {
  name     = local.cluster_name
  version  = var.kubernetes_version
  role_arn = aws_iam_role.eks_cluster.arn

  vpc_config {
    subnet_ids              = var.private_subnet_ids
    endpoint_private_access = true
    endpoint_public_access  = false
    security_group_ids      = [var.eks_cluster_sg_id]
  }

  encryption_config {
    provider {
      key_arn = var.eks_secrets_kms_key_arn
    }
    resources = ["secrets"]
  }

  enabled_cluster_log_types = [
    "api",
    "audit",
    "authenticator",
    "controllerManager",
    "scheduler",
  ]

  depends_on = [
    aws_cloudwatch_log_group.eks_control_plane,
    aws_iam_role_policy_attachment.eks_cluster,
  ]

  tags = merge(var.tags, {
    Name = local.cluster_name
  })
}

resource "aws_iam_openid_connect_provider" "eks" {
  url             = aws_eks_cluster.this.identity[0].oidc[0].issuer
  client_id_list  = ["sts.amazonaws.com"]
  thumbprint_list = [var.oidc_thumbprint]

  tags = var.tags
}

locals {
  oidc_hostpath = replace(aws_iam_openid_connect_provider.eks.url, "https://", "")
}

data "aws_iam_policy_document" "irsa_assume" {
  for_each = local.service_accounts

  statement {
    sid     = "AllowIRSAWithWebIdentity"
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.eks.arn]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_hostpath}:sub"
      values   = ["system:serviceaccount:${var.kubernetes_namespace}:${each.key}"]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_hostpath}:aud"
      values   = ["sts.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "service" {
  for_each = local.service_accounts

  name               = "${var.name_prefix}-irsa-${each.key}"
  assume_role_policy = data.aws_iam_policy_document.irsa_assume[each.key].json

  tags = merge(var.tags, {
    Service = each.key
  })
}

# --- Per-Service Least-Privilege IAM Policies ---

# 1. identity-resolver
data "aws_iam_policy_document" "identity_resolver" {
  statement {
    sid       = "AuroraIAMConnect"
    effect    = "Allow"
    actions   = ["rds-db:connect"]
    resources = ["${local.aurora_dbuser_base}/lineage_resolver"]
  }

  statement {
    sid       = "MSKConnectEvidence"
    effect    = "Allow"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [var.msk_cluster_arn]
  }

  statement {
    sid       = "MSKReadEvidenceTopic"
    effect    = "Allow"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
    resources = ["${local.msk_topic_prefix}/lineage.evidence"]
  }

  statement {
    sid       = "KMSDecryptAuroraAndMSK"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [var.aurora_kms_key_arn, var.msk_kms_key_arn]
  }

  statement {
    sid       = "DenyUnownedStores"
    effect    = "Deny"
    actions   = ["neptune-db:*", "es:*", "secretsmanager:*", "bedrock:*"]
    resources = [local.neptune_db_arn, "${var.opensearch_domain_arn}/*", local.aurora_secret_arn, local.bedrock_arn_pattern]
  }
}

resource "aws_iam_role_policy" "identity_resolver" {
  name   = "${var.name_prefix}-identity-resolver-policy"
  role   = aws_iam_role.service["identity-resolver"].id
  policy = data.aws_iam_policy_document.identity_resolver.json
}

# 2. confidence-scorer
data "aws_iam_policy_document" "confidence_scorer" {
  statement {
    sid       = "MSKConnectEvidence"
    effect    = "Allow"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [var.msk_cluster_arn]
  }

  statement {
    sid       = "MSKReadEvidenceTopic"
    effect    = "Allow"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
    resources = ["${local.msk_topic_prefix}/lineage.evidence"]
  }

  statement {
    sid       = "S3ScoredPrefix"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["${var.evidence_lake_bucket_arn}/scored/*"]
  }

  statement {
    sid       = "KMSS3AndMSK"
    effect    = "Allow"
    actions   = ["kms:Encrypt", "kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
    resources = [var.s3_kms_key_arn, var.msk_kms_key_arn]
  }

  statement {
    sid       = "DenyUnownedStores"
    effect    = "Deny"
    actions   = ["neptune-db:*", "rds-db:*", "secretsmanager:*", "bedrock:*"]
    resources = [local.neptune_db_arn, "${local.aurora_dbuser_base}/*", local.aurora_secret_arn, local.bedrock_arn_pattern]
  }
}

resource "aws_iam_role_policy" "confidence_scorer" {
  name   = "${var.name_prefix}-confidence-scorer-policy"
  role   = aws_iam_role.service["confidence-scorer"].id
  policy = data.aws_iam_policy_document.confidence_scorer.json
}

# 3. graph-writer
data "aws_iam_policy_document" "graph_writer" {
  statement {
    sid    = "NeptuneReadWrite"
    effect = "Allow"
    actions = [
      "neptune-db:ReadDataViaQuery",
      "neptune-db:WriteDataViaQuery",
      "neptune-db:DeleteDataViaQuery",
    ]
    resources = [local.neptune_db_arn]
  }

  statement {
    sid       = "MSKConnect"
    effect    = "Allow"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [var.msk_cluster_arn]
  }

  statement {
    sid       = "MSKReadEvidenceAndSnapshots"
    effect    = "Allow"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
    resources = [
      "${local.msk_topic_prefix}/lineage.evidence",
      "${local.msk_topic_prefix}/lineage.unit-snapshots",
    ]
  }

  statement {
    sid       = "MSKWriteChanges"
    effect    = "Allow"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"]
    resources = ["${local.msk_topic_prefix}/lineage.changes"]
  }

  statement {
    sid       = "S3SnapshotsAndRaw"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = [
      "${var.evidence_lake_bucket_arn}/snapshots/*",
      "${var.evidence_lake_bucket_arn}/raw/*",
    ]
  }

  statement {
    sid       = "KMSNeptuneMSKS3"
    effect    = "Allow"
    actions   = ["kms:Encrypt", "kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
    resources = [var.neptune_kms_key_arn, var.msk_kms_key_arn, var.s3_kms_key_arn]
  }

  statement {
    sid       = "DenyUnownedStores"
    effect    = "Deny"
    actions   = ["rds-db:*", "secretsmanager:*", "bedrock:*"]
    resources = ["${local.aurora_dbuser_base}/*", local.aurora_secret_arn, local.bedrock_arn_pattern]
  }
}

resource "aws_iam_role_policy" "graph_writer" {
  name   = "${var.name_prefix}-graph-writer-policy"
  role   = aws_iam_role.service["graph-writer"].id
  policy = data.aws_iam_policy_document.graph_writer.json
}

# 4. reconciler
data "aws_iam_policy_document" "reconciler" {
  statement {
    sid       = "AuroraConnectReconciler"
    effect    = "Allow"
    actions   = ["rds-db:connect"]
    resources = ["${local.aurora_dbuser_base}/lineage_reconciler"]
  }

  statement {
    sid       = "NeptuneReadOnly"
    effect    = "Allow"
    actions   = ["neptune-db:ReadDataViaQuery"]
    resources = [local.neptune_db_arn]
  }

  statement {
    sid       = "S3ReadEvidenceLake"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${var.evidence_lake_bucket_arn}/*"]
  }

  statement {
    sid       = "KMSDecrypt"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [var.aurora_kms_key_arn, var.neptune_kms_key_arn, var.s3_kms_key_arn]
  }

  statement {
    sid       = "DenySecretsAndBedrock"
    effect    = "Deny"
    actions   = ["secretsmanager:*", "bedrock:*"]
    resources = [local.aurora_secret_arn, local.bedrock_arn_pattern]
  }
}

resource "aws_iam_role_policy" "reconciler" {
  name   = "${var.name_prefix}-reconciler-policy"
  role   = aws_iam_role.service["reconciler"].id
  policy = data.aws_iam_policy_document.reconciler.json
}

# 5. impact-service
data "aws_iam_policy_document" "impact_service" {
  statement {
    sid       = "NeptuneReadOnly"
    effect    = "Allow"
    actions   = ["neptune-db:ReadDataViaQuery"]
    resources = [local.neptune_db_arn]
  }

  statement {
    sid       = "AuroraOverlayConnect"
    effect    = "Allow"
    actions   = ["rds-db:connect"]
    resources = ["${local.aurora_dbuser_base}/lineage_impact"]
  }

  statement {
    sid       = "KMSDecrypt"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [var.neptune_kms_key_arn, var.aurora_kms_key_arn]
  }

  statement {
    sid       = "DenyUnownedStores"
    effect    = "Deny"
    actions   = ["neptune-db:WriteDataViaQuery", "secretsmanager:*", "bedrock:*"]
    resources = [local.neptune_db_arn, local.aurora_secret_arn, local.bedrock_arn_pattern]
  }
}

resource "aws_iam_role_policy" "impact_service" {
  name   = "${var.name_prefix}-impact-service-policy"
  role   = aws_iam_role.service["impact-service"].id
  policy = data.aws_iam_policy_document.impact_service.json
}

# 6. pr-bot
data "aws_iam_policy_document" "pr_bot" {
  statement {
    sid       = "AuroraPRBotConnect"
    effect    = "Allow"
    actions   = ["rds-db:connect"]
    resources = ["${local.aurora_dbuser_base}/lineage_pr_bot"]
  }

  statement {
    sid       = "ReadGitHubAppSecretOnly"
    effect    = "Allow"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [var.github_app_secret_arn]
  }

  statement {
    sid       = "KMSDecryptAuroraAndSecret"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [var.aurora_kms_key_arn, var.secrets_kms_key_arn]
  }

  statement {
    sid       = "DenyProdDataStoresAndDBSecrets"
    effect    = "Deny"
    actions   = ["neptune-db:*", "es:*", "bedrock:*", "secretsmanager:GetSecretValue"]
    resources = [local.neptune_db_arn, "${var.opensearch_domain_arn}/*", local.bedrock_arn_pattern, local.aurora_secret_arn]
  }
}

resource "aws_iam_role_policy" "pr_bot" {
  name   = "${var.name_prefix}-pr-bot-policy"
  role   = aws_iam_role.service["pr-bot"].id
  policy = data.aws_iam_policy_document.pr_bot.json
}

# 7. contract-gate
data "aws_iam_policy_document" "contract_gate" {
  statement {
    sid       = "NeptuneReadOnly"
    effect    = "Allow"
    actions   = ["neptune-db:ReadDataViaQuery"]
    resources = [local.neptune_db_arn]
  }

  statement {
    sid       = "MSKWriteEvidence"
    effect    = "Allow"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [var.msk_cluster_arn]
  }

  statement {
    sid       = "MSKWriteEvidenceTopic"
    effect    = "Allow"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"]
    resources = ["${local.msk_topic_prefix}/lineage.evidence"]
  }

  statement {
    sid       = "KMSDecrypt"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [var.neptune_kms_key_arn, var.msk_kms_key_arn]
  }

  statement {
    sid       = "DenySecretsAndBedrock"
    effect    = "Deny"
    actions   = ["secretsmanager:*", "bedrock:*", "neptune-db:WriteDataViaQuery"]
    resources = [local.aurora_secret_arn, local.bedrock_arn_pattern, local.neptune_db_arn]
  }
}

resource "aws_iam_role_policy" "contract_gate" {
  name   = "${var.name_prefix}-contract-gate-policy"
  role   = aws_iam_role.service["contract-gate"].id
  policy = data.aws_iam_policy_document.contract_gate.json
}

# 8. rca-service
data "aws_iam_policy_document" "rca_service" {
  statement {
    sid       = "NeptuneReadOnly"
    effect    = "Allow"
    actions   = ["neptune-db:ReadDataViaQuery"]
    resources = [local.neptune_db_arn]
  }

  statement {
    sid       = "AuroraRCAConnect"
    effect    = "Allow"
    actions   = ["rds-db:connect"]
    resources = ["${local.aurora_dbuser_base}/lineage_rca"]
  }

  statement {
    sid       = "KMSDecrypt"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [var.neptune_kms_key_arn, var.aurora_kms_key_arn]
  }

  statement {
    sid       = "DenyMutationsAndSecrets"
    effect    = "Deny"
    actions   = ["neptune-db:WriteDataViaQuery", "secretsmanager:*", "bedrock:*"]
    resources = [local.neptune_db_arn, local.aurora_secret_arn, local.bedrock_arn_pattern]
  }
}

resource "aws_iam_role_policy" "rca_service" {
  name   = "${var.name_prefix}-rca-service-policy"
  role   = aws_iam_role.service["rca-service"].id
  policy = data.aws_iam_policy_document.rca_service.json
}

# 9. circuit-breaker
data "aws_iam_policy_document" "circuit_breaker" {
  statement {
    sid       = "AuroraCircuitBreakerConnect"
    effect    = "Allow"
    actions   = ["rds-db:connect"]
    resources = ["${local.aurora_dbuser_base}/lineage_circuit_breaker"]
  }

  statement {
    sid       = "TriggerRemediationPauseOnly"
    effect    = "Allow"
    actions   = ["states:StartExecution"]
    resources = [var.remediation_pause_state_machine_arn]
  }

  statement {
    sid       = "KMSDecryptAurora"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [var.aurora_kms_key_arn]
  }

  statement {
    sid       = "DenyResumeAndProdSecrets"
    effect    = "Deny"
    actions   = ["secretsmanager:*", "bedrock:*", "neptune-db:DeleteDataViaQuery"]
    resources = [local.aurora_secret_arn, local.bedrock_arn_pattern, local.neptune_db_arn]
  }
}

resource "aws_iam_role_policy" "circuit_breaker" {
  name   = "${var.name_prefix}-circuit-breaker-policy"
  role   = aws_iam_role.service["circuit-breaker"].id
  policy = data.aws_iam_policy_document.circuit_breaker.json
}

# 10. read-api
data "aws_iam_policy_document" "read_api" {
  statement {
    sid       = "NeptuneReadOnly"
    effect    = "Allow"
    actions   = ["neptune-db:ReadDataViaQuery"]
    resources = [local.neptune_db_arn]
  }

  statement {
    sid       = "AuroraReadAPIConnect"
    effect    = "Allow"
    actions   = ["rds-db:connect"]
    resources = ["${local.aurora_dbuser_base}/lineage_read_api"]
  }

  statement {
    sid       = "OpenSearchRead"
    effect    = "Allow"
    actions   = ["es:ESHttpGet", "es:ESHttpPost"]
    resources = ["${var.opensearch_domain_arn}/*"]
  }

  statement {
    sid       = "S3ExplainRawRefRead"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${var.evidence_lake_bucket_arn}/raw/*"]
  }

  statement {
    sid       = "KMSDecrypt"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [var.neptune_kms_key_arn, var.aurora_kms_key_arn, var.opensearch_kms_key_arn, var.s3_kms_key_arn]
  }

  statement {
    sid       = "DenyWritesAndSecrets"
    effect    = "Deny"
    actions   = ["neptune-db:WriteDataViaQuery", "neptune-db:DeleteDataViaQuery", "s3:PutObject", "secretsmanager:*", "bedrock:*"]
    resources = [local.neptune_db_arn, "${var.evidence_lake_bucket_arn}/*", local.aurora_secret_arn, local.bedrock_arn_pattern]
  }
}

resource "aws_iam_role_policy" "read_api" {
  name   = "${var.name_prefix}-read-api-policy"
  role   = aws_iam_role.service["read-api"].id
  policy = data.aws_iam_policy_document.read_api.json
}

# 11. catalog-projector
data "aws_iam_policy_document" "catalog_projector" {
  statement {
    sid       = "MSKConnectChanges"
    effect    = "Allow"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [var.msk_cluster_arn]
  }

  statement {
    sid       = "MSKReadChangesTopic"
    effect    = "Allow"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
    resources = ["${local.msk_topic_prefix}/lineage.changes"]
  }

  statement {
    sid       = "S3ProjectionsPrefix"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["${var.evidence_lake_bucket_arn}/projections/*"]
  }

  statement {
    sid       = "OpenSearchIndexProjections"
    effect    = "Allow"
    actions   = ["es:ESHttpGet", "es:ESHttpPost", "es:ESHttpPut"]
    resources = ["${var.opensearch_domain_arn}/*"]
  }

  statement {
    sid       = "KMSAccess"
    effect    = "Allow"
    actions   = ["kms:Encrypt", "kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
    resources = [var.msk_kms_key_arn, var.s3_kms_key_arn, var.opensearch_kms_key_arn]
  }

  statement {
    sid       = "DenyUnownedStores"
    effect    = "Deny"
    actions   = ["neptune-db:*", "rds-db:*", "secretsmanager:*", "bedrock:*"]
    resources = [local.neptune_db_arn, "${local.aurora_dbuser_base}/*", local.aurora_secret_arn, local.bedrock_arn_pattern]
  }
}

resource "aws_iam_role_policy" "catalog_projector" {
  name   = "${var.name_prefix}-catalog-projector-policy"
  role   = aws_iam_role.service["catalog-projector"].id
  policy = data.aws_iam_policy_document.catalog_projector.json
}

# 12. check-runner
data "aws_iam_policy_document" "check_runner" {
  statement {
    sid       = "MSKConnectEvidence"
    effect    = "Allow"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [var.msk_cluster_arn]
  }

  statement {
    sid       = "MSKWriteEvidenceTopic"
    effect    = "Allow"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"]
    resources = ["${local.msk_topic_prefix}/lineage.evidence"]
  }

  statement {
    sid       = "OpenSearchReadMetrics"
    effect    = "Allow"
    actions   = ["es:ESHttpGet", "es:ESHttpPost"]
    resources = ["${var.opensearch_domain_arn}/*"]
  }

  statement {
    sid       = "S3ReadMetricSnapshots"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${var.evidence_lake_bucket_arn}/metrics/*"]
  }

  statement {
    sid       = "KMSDecrypt"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [var.msk_kms_key_arn, var.s3_kms_key_arn, var.opensearch_kms_key_arn]
  }

  statement {
    sid       = "DenyUnownedStores"
    effect    = "Deny"
    actions   = ["neptune-db:*", "rds-db:*", "secretsmanager:*", "bedrock:*"]
    resources = [local.neptune_db_arn, "${local.aurora_dbuser_base}/*", local.aurora_secret_arn, local.bedrock_arn_pattern]
  }
}

resource "aws_iam_role_policy" "check_runner" {
  name   = "${var.name_prefix}-check-runner-policy"
  role   = aws_iam_role.service["check-runner"].id
  policy = data.aws_iam_policy_document.check_runner.json
}

# 13. model-assisted-extractor (Bedrock Allow policy lives in bedrock_egress module; explicit Deny enforced here too)
data "aws_iam_policy_document" "model_assisted_extractor_deny" {
  statement {
    sid    = "DenyAllDatastoresAndSecrets"
    effect = "Deny"
    actions = [
      "neptune-db:*",
      "rds-db:*",
      "es:*",
      "secretsmanager:*",
      "kafka-cluster:*",
      "s3:*",
    ]
    resources = [
      local.neptune_db_arn,
      "${local.aurora_dbuser_base}/*",
      "${var.opensearch_domain_arn}/*",
      local.aurora_secret_arn,
      var.github_app_secret_arn,
      var.msk_cluster_arn,
      "${local.msk_topic_prefix}/*",
      var.evidence_lake_bucket_arn,
      "${var.evidence_lake_bucket_arn}/*",
    ]
  }
}

resource "aws_iam_role_policy" "model_assisted_extractor_deny" {
  name   = "${var.name_prefix}-model-extractor-datastore-deny"
  role   = aws_iam_role.service["model-assisted-extractor"].id
  policy = data.aws_iam_policy_document.model_assisted_extractor_deny.json
}

# 14. collector-consumer
data "aws_iam_policy_document" "collector_consumer" {
  statement {
    sid       = "MSKConnectEvidence"
    effect    = "Allow"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [var.msk_cluster_arn]
  }

  statement {
    sid       = "MSKWriteEvidenceTopic"
    effect    = "Allow"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"]
    resources = ["${local.msk_topic_prefix}/lineage.evidence"]
  }

  statement {
    sid       = "S3ReadGatewayAccessRaw"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${var.evidence_lake_bucket_arn}/gw_access_raw/*"]
  }

  statement {
    sid       = "GlueReadGatewayTable"
    effect    = "Allow"
    actions   = ["glue:GetTable", "glue:GetPartitions"]
    resources = [
      "arn:aws:glue:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:catalog",
      var.glue_database_arn,
      var.gw_access_raw_table_arn,
    ]
  }

  statement {
    sid       = "KMSDecrypt"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [var.msk_kms_key_arn, var.s3_kms_key_arn, var.glue_kms_key_arn]
  }

  statement {
    sid       = "DenyUnownedStores"
    effect    = "Deny"
    actions   = ["neptune-db:*", "rds-db:*", "secretsmanager:*", "bedrock:*"]
    resources = [local.neptune_db_arn, "${local.aurora_dbuser_base}/*", local.aurora_secret_arn, local.bedrock_arn_pattern]
  }
}

resource "aws_iam_role_policy" "collector_consumer" {
  name   = "${var.name_prefix}-collector-consumer-policy"
  role   = aws_iam_role.service["collector-consumer"].id
  policy = data.aws_iam_policy_document.collector_consumer.json
}

# --- OIDC-Federated CI / Agent Execution Role (Zero Static Keys, Zero Prod Data/Secrets) ---

resource "aws_iam_openid_connect_provider" "ci" {
  url             = var.ci_oidc_issuer_url
  client_id_list  = ["sts.amazonaws.com"]
  thumbprint_list = [var.ci_oidc_thumbprint]

  tags = var.tags
}

locals {
  ci_oidc_hostpath = replace(aws_iam_openid_connect_provider.ci.url, "https://", "")
}

data "aws_iam_policy_document" "ci_assume" {
  statement {
    sid     = "AllowCIOIDCWebIdentity"
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.ci.arn]
    }

    condition {
      test     = "StringLike"
      variable = "${local.ci_oidc_hostpath}:sub"
      values   = [var.ci_oidc_subject_pattern]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.ci_oidc_hostpath}:aud"
      values   = ["sts.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "ci_lineage_runner" {
  statement {
    sid       = "S3WriteCIProposedSnapshotsOnly"
    effect    = "Allow"
    actions   = ["s3:PutObject"]
    resources = ["${var.evidence_lake_bucket_arn}/ci-proposed/*"]
  }

  statement {
    sid       = "MSKConnectUnitSnapshots"
    effect    = "Allow"
    actions   = ["kafka-cluster:Connect"]
    resources = [var.msk_cluster_arn]
  }

  statement {
    sid       = "MSKWriteUnitSnapshotsOnly"
    effect    = "Allow"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"]
    resources = ["${local.msk_topic_prefix}/lineage.unit-snapshots"]
  }

  statement {
    sid       = "KMSEncryptCIProposed"
    effect    = "Allow"
    actions   = ["kms:GenerateDataKey", "kms:DescribeKey"]
    resources = [var.s3_kms_key_arn]
  }

  statement {
    sid    = "DenyAllProdStoresSecretsAndKeys"
    effect = "Deny"
    actions = [
      "neptune-db:*",
      "rds-db:*",
      "es:*",
      "secretsmanager:*",
      "bedrock:*",
      "s3:GetObject",
      "kms:Decrypt",
    ]
    resources = [
      local.neptune_db_arn,
      "${local.aurora_dbuser_base}/*",
      "${var.opensearch_domain_arn}/*",
      local.aurora_secret_arn,
      var.github_app_secret_arn,
      local.bedrock_arn_pattern,
      "${var.evidence_lake_bucket_arn}/raw/*",
      var.neptune_kms_key_arn,
      var.aurora_kms_key_arn,
      var.secrets_kms_key_arn,
    ]
  }
}

resource "aws_iam_role" "ci_lineage_runner" {
  name               = "${var.name_prefix}-ci-lineage-runner"
  assume_role_policy = data.aws_iam_policy_document.ci_assume.json

  tags = merge(var.tags, {
    Role = "ci-lineage-runner"
  })
}

resource "aws_iam_role_policy" "ci_lineage_runner" {
  name   = "${var.name_prefix}-ci-lineage-runner-policy"
  role   = aws_iam_role.ci_lineage_runner.id
  policy = data.aws_iam_policy_document.ci_lineage_runner.json
}
