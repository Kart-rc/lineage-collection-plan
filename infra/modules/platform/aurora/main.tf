data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

resource "aws_db_subnet_group" "this" {
  name        = "${var.name_prefix}-aurora-subnets"
  description = "Isolated data subnets for Lineage Aurora PostgreSQL"
  subnet_ids  = var.data_subnet_ids

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-aurora-subnets"
  })
}

resource "aws_rds_cluster_parameter_group" "this" {
  name        = "${var.name_prefix}-aurora-pg16-params"
  family      = "aurora-postgresql16"
  description = "Enforce SSL and connection audit logging on Aurora PostgreSQL"

  parameter {
    name  = "rds.force_ssl"
    value = "1"
  }

  parameter {
    name  = "log_connections"
    value = "1"
  }

  parameter {
    name  = "log_disconnections"
    value = "1"
  }

  tags = var.tags
}

resource "aws_cloudwatch_log_group" "postgresql" {
  name              = "/aws/rds/cluster/${var.name_prefix}-aurora/postgresql"
  retention_in_days = 365
  kms_key_id        = var.logs_kms_key_arn

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-aurora-postgresql-logs"
  })
}

data "aws_iam_policy_document" "rds_monitoring_assume" {
  statement {
    sid     = "RDSMonitoringAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["monitoring.rds.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

data "aws_iam_policy_document" "rds_monitoring_logs" {
  statement {
    sid    = "WriteRDSOSMetricsOnly"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents",
      "logs:DescribeLogStreams",
    ]
    resources = [
      "arn:aws:logs:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:log-group:RDSOSMetrics",
      "arn:aws:logs:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:log-group:RDSOSMetrics:*",
    ]
  }
}

resource "aws_iam_role" "rds_enhanced_monitoring" {
  name               = "${var.name_prefix}-aurora-monitoring-role"
  assume_role_policy = data.aws_iam_policy_document.rds_monitoring_assume.json

  tags = var.tags
}

resource "aws_iam_role_policy" "rds_enhanced_monitoring" {
  name   = "${var.name_prefix}-aurora-monitoring-policy"
  role   = aws_iam_role.rds_enhanced_monitoring.id
  policy = data.aws_iam_policy_document.rds_monitoring_logs.json
}

resource "aws_rds_cluster" "this" {
  cluster_identifier                  = "${var.name_prefix}-aurora"
  engine                              = "aurora-postgresql"
  engine_version                      = var.engine_version
  database_name                       = var.database_name
  master_username                     = var.master_username
  manage_master_user_password         = true
  master_user_secret_kms_key_id       = var.secrets_kms_key_arn
  db_subnet_group_name                = aws_db_subnet_group.this.name
  db_cluster_parameter_group_name     = aws_rds_cluster_parameter_group.this.name
  vpc_security_group_ids              = [var.aurora_sg_id]
  storage_encrypted                   = true
  kms_key_id                          = var.kms_key_arn
  iam_database_authentication_enabled = true
  deletion_protection                 = true
  skip_final_snapshot                 = false
  final_snapshot_identifier           = "${var.name_prefix}-aurora-final"
  backup_retention_period             = 14
  copy_tags_to_snapshot               = true
  enabled_cloudwatch_logs_exports     = ["postgresql"]
  apply_immediately                   = false

  depends_on = [aws_cloudwatch_log_group.postgresql]

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-aurora"
  })
}

resource "aws_rds_cluster_instance" "this" {
  count = var.instance_count

  identifier                    = "${var.name_prefix}-aurora-${count.index}"
  cluster_identifier            = aws_rds_cluster.this.id
  instance_class                = var.instance_class
  engine                        = aws_rds_cluster.this.engine
  engine_version                = aws_rds_cluster.this.engine_version
  db_subnet_group_name          = aws_db_subnet_group.this.name
  publicly_accessible           = false
  auto_minor_version_upgrade    = true
  performance_insights_enabled  = true
  performance_insights_kms_key_id = var.kms_key_arn
  monitoring_interval           = 60
  monitoring_role_arn           = aws_iam_role.rds_enhanced_monitoring.arn
  apply_immediately             = false

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-aurora-${count.index}"
  })
}
