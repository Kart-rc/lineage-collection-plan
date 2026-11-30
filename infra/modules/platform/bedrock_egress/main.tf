data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

resource "aws_security_group" "bedrock_vpce" {
  name        = "${var.name_prefix}-bedrock-vpce-sg"
  description = "Bedrock Runtime interface VPC endpoint SG allowing HTTPS only from model-assisted-extractor"
  vpc_id      = var.vpc_id

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-bedrock-vpce-sg"
  })
}

resource "aws_vpc_security_group_ingress_rule" "bedrock_from_model_extractor" {
  security_group_id            = aws_security_group.bedrock_vpce.id
  description                  = "Allow HTTPS (443) only from model-assisted-extractor SG"
  from_port                    = 443
  to_port                      = 443
  ip_protocol                  = "tcp"
  referenced_security_group_id = var.model_assisted_extractor_sg_id
}

resource "aws_vpc_security_group_egress_rule" "model_extractor_to_bedrock_vpce" {
  security_group_id            = var.model_assisted_extractor_sg_id
  description                  = "Allow model-assisted-extractor HTTPS egress only to Bedrock Runtime VPCE"
  from_port                    = 443
  to_port                      = 443
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.bedrock_vpce.id
}

data "aws_iam_policy_document" "bedrock_vpce" {
  statement {
    sid    = "AllowApprovedModelInvokeByExtractorOnly"
    effect = "Allow"

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"]
    }

    actions = [
      "bedrock:InvokeModel",
      "bedrock:InvokeModelWithResponseStream",
    ]

    resources = var.approved_bedrock_model_arns

    condition {
      test     = "StringEquals"
      variable = "aws:PrincipalArn"
      values   = [var.model_assisted_extractor_role_arn]
    }
  }

  statement {
    sid    = "DenyUnapprovedPrincipalsOrModels"
    effect = "Deny"

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    actions = [
      "bedrock:InvokeModel",
      "bedrock:InvokeModelWithResponseStream",
    ]

    resources = ["arn:aws:bedrock:${data.aws_region.current.name}::foundation-model/*"]

    condition {
      test     = "StringNotEquals"
      variable = "aws:PrincipalArn"
      values   = [var.model_assisted_extractor_role_arn]
    }
  }
}

resource "aws_vpc_endpoint" "bedrock_runtime" {
  vpc_id              = var.vpc_id
  service_name        = "com.amazonaws.${data.aws_region.current.name}.bedrock-runtime"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = var.private_subnet_ids
  security_group_ids  = [aws_security_group.bedrock_vpce.id]
  private_dns_enabled = true
  policy              = data.aws_iam_policy_document.bedrock_vpce.json

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-bedrock-runtime-vpce"
  })
}

data "aws_iam_policy_document" "model_assisted_extractor_bedrock" {
  statement {
    sid    = "AllowApprovedBedrockModelsViaEndpointOnly"
    effect = "Allow"
    actions = [
      "bedrock:InvokeModel",
      "bedrock:InvokeModelWithResponseStream",
    ]
    resources = var.approved_bedrock_model_arns

    condition {
      test     = "StringEquals"
      variable = "aws:SourceVpce"
      values   = [aws_vpc_endpoint.bedrock_runtime.id]
    }
  }

  statement {
    sid    = "DenyProdDatastoresAndSecretsXC6"
    effect = "Deny"
    actions = [
      "neptune-db:*",
      "rds-db:*",
      "secretsmanager:*",
      "s3:*",
      "kafka-cluster:*",
      "es:*",
    ]
    resources = [
      "arn:aws:neptune-db:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:${var.neptune_cluster_resource_id}/*",
      "arn:aws:rds-db:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:dbuser:${var.aurora_cluster_resource_id}/*",
      "arn:aws:secretsmanager:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:secret:*",
      var.evidence_lake_bucket_arn,
      "${var.evidence_lake_bucket_arn}/*",
      var.msk_cluster_arn,
      "${var.opensearch_domain_arn}/*",
    ]
  }
}

resource "aws_iam_role_policy" "model_assisted_extractor_bedrock" {
  name   = "${var.name_prefix}-model-extractor-bedrock-egress"
  role   = var.model_assisted_extractor_role_name
  policy = data.aws_iam_policy_document.model_assisted_extractor_bedrock.json
}
