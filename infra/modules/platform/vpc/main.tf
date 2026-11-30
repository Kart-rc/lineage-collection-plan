data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

resource "aws_vpc" "this" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-vpc"
  })
}

resource "aws_default_security_group" "this" {
  vpc_id = aws_vpc.this.id

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-default-locked-sg"
  })
}

resource "aws_subnet" "private" {
  count = length(var.availability_zones)

  vpc_id                  = aws_vpc.this.id
  cidr_block              = var.private_subnet_cidrs[count.index]
  availability_zone       = var.availability_zones[count.index]
  map_public_ip_on_launch = false

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-private-${var.availability_zones[count.index]}"
    Tier = "private-compute"
  })
}

resource "aws_subnet" "data" {
  count = length(var.availability_zones)

  vpc_id                  = aws_vpc.this.id
  cidr_block              = var.data_subnet_cidrs[count.index]
  availability_zone       = var.availability_zones[count.index]
  map_public_ip_on_launch = false

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-data-${var.availability_zones[count.index]}"
    Tier = "isolated-data"
  })
}

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.this.id

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-private-rt"
  })
}

resource "aws_route_table" "data" {
  vpc_id = aws_vpc.this.id

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-data-rt"
  })
}

resource "aws_route_table_association" "private" {
  count = length(aws_subnet.private)

  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}

resource "aws_route_table_association" "data" {
  count = length(aws_subnet.data)

  subnet_id      = aws_subnet.data[count.index].id
  route_table_id = aws_route_table.data.id
}

resource "aws_network_acl" "private" {
  vpc_id     = aws_vpc.this.id
  subnet_ids = aws_subnet.private[*].id

  ingress {
    protocol   = "tcp"
    rule_no    = 100
    action     = "allow"
    cidr_block = var.vpc_cidr
    from_port  = 1
    to_port    = 65535
  }

  egress {
    protocol   = "tcp"
    rule_no    = 100
    action     = "allow"
    cidr_block = var.vpc_cidr
    from_port  = 1
    to_port    = 65535
  }

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-private-nacl"
  })
}

resource "aws_network_acl" "data" {
  vpc_id     = aws_vpc.this.id
  subnet_ids = aws_subnet.data[*].id

  ingress {
    protocol   = "tcp"
    rule_no    = 100
    action     = "allow"
    cidr_block = var.vpc_cidr
    from_port  = 443
    to_port    = 65535
  }

  egress {
    protocol   = "tcp"
    rule_no    = 100
    action     = "allow"
    cidr_block = var.vpc_cidr
    from_port  = 443
    to_port    = 65535
  }

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-data-nacl"
  })
}

# --- KMS-Encrypted VPC Flow Logs ---

resource "aws_cloudwatch_log_group" "vpc_flow_logs" {
  name              = "/aws/vpc/${var.name_prefix}/flow-logs"
  retention_in_days = 365
  kms_key_id        = var.logs_kms_key_arn

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-vpc-flow-logs"
  })
}

data "aws_iam_policy_document" "flow_logs_assume" {
  statement {
    sid     = "VPCFlowLogsAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["vpc-flow-logs.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

data "aws_iam_policy_document" "flow_logs_policy" {
  statement {
    sid    = "WriteFlowLogsToEncryptedGroup"
    effect = "Allow"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
      "logs:DescribeLogGroups",
      "logs:DescribeLogStreams",
    ]
    resources = [
      aws_cloudwatch_log_group.vpc_flow_logs.arn,
      "${aws_cloudwatch_log_group.vpc_flow_logs.arn}:*",
    ]
  }
}

resource "aws_iam_role" "vpc_flow_logs" {
  name               = "${var.name_prefix}-vpc-flow-logs-role"
  assume_role_policy = data.aws_iam_policy_document.flow_logs_assume.json

  tags = var.tags
}

resource "aws_iam_role_policy" "vpc_flow_logs" {
  name   = "${var.name_prefix}-vpc-flow-logs-policy"
  role   = aws_iam_role.vpc_flow_logs.id
  policy = data.aws_iam_policy_document.flow_logs_policy.json
}

resource "aws_flow_log" "this" {
  iam_role_arn    = aws_iam_role.vpc_flow_logs.arn
  log_destination = aws_cloudwatch_log_group.vpc_flow_logs.arn
  traffic_type    = "ALL"
  vpc_id          = aws_vpc.this.id

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-vpc-flow-log"
  })
}

# --- Dedicated Security Groups (Zero 0.0.0.0/0 ingress) ---

resource "aws_security_group" "eks_cluster" {
  name        = "${var.name_prefix}-eks-cluster-sg"
  description = "EKS private control plane security group"
  vpc_id      = aws_vpc.this.id

  tags = merge(var.tags, { Name = "${var.name_prefix}-eks-cluster-sg" })
}

resource "aws_security_group" "eks_services" {
  name        = "${var.name_prefix}-eks-services-sg"
  description = "EKS platform microservices security group"
  vpc_id      = aws_vpc.this.id

  tags = merge(var.tags, { Name = "${var.name_prefix}-eks-services-sg" })
}

resource "aws_security_group" "model_assisted_extractor" {
  name        = "${var.name_prefix}-model-assisted-extractor-sg"
  description = "Isolated SG for model-assisted-extractor (Bedrock VPCE egress only, no datastore access)"
  vpc_id      = aws_vpc.this.id

  tags = merge(var.tags, { Name = "${var.name_prefix}-model-assisted-extractor-sg" })
}

resource "aws_security_group" "neptune" {
  name        = "${var.name_prefix}-neptune-sg"
  description = "Amazon Neptune openCypher Bolt security group"
  vpc_id      = aws_vpc.this.id

  tags = merge(var.tags, { Name = "${var.name_prefix}-neptune-sg" })
}

resource "aws_security_group" "msk" {
  name        = "${var.name_prefix}-msk-sg"
  description = "Amazon MSK TLS IAM security group"
  vpc_id      = aws_vpc.this.id

  tags = merge(var.tags, { Name = "${var.name_prefix}-msk-sg" })
}

resource "aws_security_group" "aurora" {
  name        = "${var.name_prefix}-aurora-sg"
  description = "Amazon Aurora PostgreSQL security group"
  vpc_id      = aws_vpc.this.id

  tags = merge(var.tags, { Name = "${var.name_prefix}-aurora-sg" })
}

resource "aws_security_group" "opensearch" {
  name        = "${var.name_prefix}-opensearch-sg"
  description = "Amazon OpenSearch VPC domain security group"
  vpc_id      = aws_vpc.this.id

  tags = merge(var.tags, { Name = "${var.name_prefix}-opensearch-sg" })
}

resource "aws_security_group" "vpc_endpoints" {
  name        = "${var.name_prefix}-vpc-endpoints-sg"
  description = "AWS PrivateLink interface VPC endpoints security group"
  vpc_id      = aws_vpc.this.id

  tags = merge(var.tags, { Name = "${var.name_prefix}-vpc-endpoints-sg" })
}

# Ingress rules
resource "aws_vpc_security_group_ingress_rule" "eks_cluster_from_services" {
  security_group_id            = aws_security_group.eks_cluster.id
  description                  = "Allow EKS worker services to reach private Kubernetes API"
  from_port                    = 443
  to_port                      = 443
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.eks_services.id
}

resource "aws_vpc_security_group_ingress_rule" "eks_services_from_cluster" {
  security_group_id            = aws_security_group.eks_services.id
  description                  = "Allow EKS control plane webhooks and kubelet calls"
  from_port                    = 443
  to_port                      = 10250
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.eks_cluster.id
}

resource "aws_vpc_security_group_ingress_rule" "neptune_from_eks_services" {
  security_group_id            = aws_security_group.neptune.id
  description                  = "Allow openCypher TLS Bolt (8182) only from platform EKS services"
  from_port                    = 8182
  to_port                      = 8182
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.eks_services.id
}

resource "aws_vpc_security_group_ingress_rule" "msk_from_eks_services" {
  security_group_id            = aws_security_group.msk.id
  description                  = "Allow MSK SASL/IAM TLS (9098) from platform EKS services"
  from_port                    = 9098
  to_port                      = 9098
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.eks_services.id
}

resource "aws_vpc_security_group_ingress_rule" "msk_from_producer_vpce" {
  for_each = toset(var.producer_vpce_sg_ids)

  security_group_id            = aws_security_group.msk.id
  description                  = "Allow MSK SASL/IAM TLS (9098) from authorized producer PrivateLink endpoint"
  from_port                    = 9098
  to_port                      = 9098
  ip_protocol                  = "tcp"
  referenced_security_group_id = each.value
}

resource "aws_vpc_security_group_ingress_rule" "aurora_from_eks_services" {
  security_group_id            = aws_security_group.aurora.id
  description                  = "Allow Aurora PostgreSQL TLS (5432) only from platform EKS services"
  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.eks_services.id
}

resource "aws_vpc_security_group_ingress_rule" "opensearch_from_eks_services" {
  security_group_id            = aws_security_group.opensearch.id
  description                  = "Allow OpenSearch HTTPS (443) only from platform EKS services"
  from_port                    = 443
  to_port                      = 443
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.eks_services.id
}

resource "aws_vpc_security_group_ingress_rule" "vpc_endpoints_from_vpc" {
  security_group_id = aws_security_group.vpc_endpoints.id
  description       = "Allow HTTPS (443) to AWS interface endpoints only from platform VPC CIDR"
  from_port         = 443
  to_port           = 443
  ip_protocol       = "tcp"
  cidr_ipv4         = var.vpc_cidr
}

# Egress rules (strictly scoped to VPC CIDR or target SG)
resource "aws_vpc_security_group_egress_rule" "eks_cluster_to_services" {
  security_group_id            = aws_security_group.eks_cluster.id
  description                  = "Allow EKS control plane egress to worker services"
  from_port                    = 443
  to_port                      = 10250
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.eks_services.id
}

data "aws_prefix_list" "s3" {
  name = "com.amazonaws.${data.aws_region.current.name}.s3"
}

resource "aws_vpc_security_group_egress_rule" "eks_services_to_vpc" {
  security_group_id = aws_security_group.eks_services.id
  description       = "Allow platform EKS services egress within VPC CIDR (stores and VPCEs)"
  from_port         = 443
  to_port           = 9098
  ip_protocol       = "tcp"
  cidr_ipv4         = var.vpc_cidr
}

resource "aws_vpc_security_group_egress_rule" "eks_services_to_s3_vpce" {
  security_group_id = aws_security_group.eks_services.id
  description       = "Allow platform EKS services HTTPS (443) egress to S3 Gateway VPCE prefix list"
  from_port         = 443
  to_port           = 443
  ip_protocol       = "tcp"
  prefix_list_id    = data.aws_prefix_list.s3.id
}

resource "aws_vpc_security_group_egress_rule" "model_extractor_to_vpce_only" {
  security_group_id            = aws_security_group.model_assisted_extractor.id
  description                  = "Allow model-assisted-extractor HTTPS egress only to VPC endpoints SG"
  from_port                    = 443
  to_port                      = 443
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.vpc_endpoints.id
}

resource "aws_vpc_security_group_egress_rule" "vpc_endpoints_to_vpc" {
  security_group_id = aws_security_group.vpc_endpoints.id
  description       = "Allow interface VPC endpoint responses within VPC CIDR"
  from_port         = 443
  to_port           = 443
  ip_protocol       = "tcp"
  cidr_ipv4         = var.vpc_cidr
}

# --- Private VPC Endpoints (Gateway S3 + Interface Endpoints) ---

data "aws_iam_policy_document" "s3_gateway_endpoint" {
  statement {
    sid    = "AllowPlatformAccountS3ViaGateway"
    effect = "Allow"

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"]
    }

    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:ListBucket",
      "s3:GetBucketLocation",
    ]

    resources = [
      "arn:aws:s3:::${var.name_prefix}-evidence-lake",
      "arn:aws:s3:::${var.name_prefix}-evidence-lake/*",
      "arn:aws:s3:::${var.name_prefix}-access-logs",
      "arn:aws:s3:::${var.name_prefix}-access-logs/*",
    ]

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.this.id
  service_name      = "com.amazonaws.${data.aws_region.current.name}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.private.id, aws_route_table.data.id]
  policy            = data.aws_iam_policy_document.s3_gateway_endpoint.json

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-s3-gateway-vpce"
  })
}

locals {
  interface_endpoints = toset([
    "kms",
    "sts",
    "logs",
    "secretsmanager",
    "glue",
    "monitoring",
    "ecr.api",
    "ecr.dkr",
  ])
}

resource "aws_vpc_endpoint" "interface" {
  for_each = local.interface_endpoints

  vpc_id              = aws_vpc.this.id
  service_name        = "com.amazonaws.${data.aws_region.current.name}.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = aws_subnet.private[*].id
  security_group_ids  = [aws_security_group.vpc_endpoints.id]
  private_dns_enabled = true

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-${replace(each.key, ".", "-")}-vpce"
  })
}
