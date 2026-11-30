resource "aws_neptune_subnet_group" "this" {
  name        = "${var.name_prefix}-neptune-subnets"
  description = "Isolated data subnets for Lineage Neptune cluster"
  subnet_ids  = var.data_subnet_ids

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-neptune-subnets"
  })
}

resource "aws_neptune_cluster_parameter_group" "this" {
  family      = "neptune1.3"
  name        = "${var.name_prefix}-neptune-params"
  description = "Enforce TLS and audit logging for Lineage Neptune cluster"

  parameter {
    name  = "neptune_enforce_ssl"
    value = "1"
  }

  parameter {
    name  = "neptune_enable_audit_log"
    value = "1"
  }

  tags = var.tags
}

resource "aws_cloudwatch_log_group" "audit" {
  name              = "/aws/neptune/${var.name_prefix}-neptune/audit"
  retention_in_days = 365
  kms_key_id        = var.logs_kms_key_arn

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-neptune-audit-logs"
  })
}

resource "aws_neptune_cluster" "this" {
  cluster_identifier                   = "${var.name_prefix}-neptune"
  engine                               = "neptune"
  engine_version                       = var.engine_version
  neptune_subnet_group_name            = aws_neptune_subnet_group.this.name
  neptune_cluster_parameter_group_name = aws_neptune_cluster_parameter_group.this.name
  vpc_security_group_ids               = [var.neptune_sg_id]
  storage_encrypted                    = true
  kms_key_arn                          = var.kms_key_arn
  iam_database_authentication_enabled  = true
  deletion_protection                  = true
  skip_final_snapshot                  = false
  final_snapshot_identifier            = "${var.name_prefix}-neptune-final"
  backup_retention_period              = 14
  copy_tags_to_snapshot                = true
  enable_cloudwatch_logs_exports       = ["audit"]
  apply_immediately                    = false

  depends_on = [aws_cloudwatch_log_group.audit]

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-neptune"
  })
}

resource "aws_neptune_cluster_instance" "this" {
  count = var.instance_count

  identifier                   = "${var.name_prefix}-neptune-${count.index}"
  cluster_identifier           = aws_neptune_cluster.this.id
  instance_class               = var.instance_class
  neptune_subnet_group_name    = aws_neptune_subnet_group.this.name
  publicly_accessible          = false
  auto_minor_version_upgrade   = true
  apply_immediately            = false

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-neptune-${count.index}"
    Role = count.index == 0 ? "writer" : "reader"
  })
}
