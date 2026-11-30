data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

# --- Access Logs Bucket (Separate AWS Provider v5 Resources) ---

resource "aws_s3_bucket" "access_logs" {
  bucket = "${var.name_prefix}-access-logs"

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-access-logs"
  })
}

resource "aws_s3_bucket_public_access_block" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_versioning" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = var.kms_key_arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id

  rule {
    id     = "access-logs-retention"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }

    noncurrent_version_expiration {
      noncurrent_days = 90
    }

    expiration {
      days = 365
    }
  }
}

data "aws_iam_policy_document" "access_logs_policy" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    resources = [
      aws_s3_bucket.access_logs.arn,
      "${aws_s3_bucket.access_logs.arn}/*",
    ]

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  statement {
    sid     = "AllowS3ServerAccessLogging"
    effect  = "Allow"
    actions = ["s3:PutObject"]

    principals {
      type        = "Service"
      identifiers = ["logging.s3.amazonaws.com"]
    }

    resources = ["${aws_s3_bucket.access_logs.arn}/*"]

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_s3_bucket_policy" "access_logs" {
  bucket = aws_s3_bucket.access_logs.id
  policy = data.aws_iam_policy_document.access_logs_policy.json
}

# --- Evidence Lake S3 Bucket (Separate AWS Provider v5 Resources) ---

resource "aws_s3_bucket" "evidence_lake" {
  bucket = "${var.name_prefix}-evidence-lake"

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-evidence-lake"
  })
}

resource "aws_s3_bucket_public_access_block" "evidence_lake" {
  bucket = aws_s3_bucket.evidence_lake.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "evidence_lake" {
  bucket = aws_s3_bucket.evidence_lake.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_versioning" "evidence_lake" {
  bucket = aws_s3_bucket.evidence_lake.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "evidence_lake" {
  bucket = aws_s3_bucket.evidence_lake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = var.kms_key_arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_logging" "evidence_lake" {
  bucket = aws_s3_bucket.evidence_lake.id

  target_bucket = aws_s3_bucket.access_logs.id
  target_prefix = "evidence-lake/"
}

resource "aws_s3_bucket_lifecycle_configuration" "evidence_lake" {
  bucket = aws_s3_bucket.evidence_lake.id

  rule {
    id     = "evidence-lake-lifecycle"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }

    transition {
      days          = 90
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = 365
      storage_class = "GLACIER"
    }

    noncurrent_version_expiration {
      noncurrent_days = 90
    }
  }
}

data "aws_iam_policy_document" "evidence_lake_policy" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    resources = [
      aws_s3_bucket.evidence_lake.arn,
      "${aws_s3_bucket.evidence_lake.arn}/*",
    ]

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  statement {
    sid     = "DenyUnencryptedOrNonKmsPut"
    effect  = "Deny"
    actions = ["s3:PutObject"]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    resources = ["${aws_s3_bucket.evidence_lake.arn}/*"]

    condition {
      test     = "StringNotEquals"
      variable = "s3:x-amz-server-side-encryption"
      values   = ["aws:kms"]
    }
  }
}

resource "aws_s3_bucket_policy" "evidence_lake" {
  bucket = aws_s3_bucket.evidence_lake.id
  policy = data.aws_iam_policy_document.evidence_lake_policy.json
}

# --- Glue Data Catalog (SSE-KMS) & Iceberg Tables ---

resource "aws_glue_data_catalog_encryption_settings" "this" {
  data_catalog_encryption_settings {
    encryption_at_rest {
      catalog_encryption_mode = "SSE-KMS"
      sse_aws_kms_key_id      = var.glue_kms_key_arn
    }

    connection_password_encryption {
      return_connection_password_encrypted = true
      aws_kms_key_id                       = var.glue_kms_key_arn
    }
  }
}

resource "aws_glue_catalog_database" "evidence_lake" {
  name        = replace("${var.name_prefix}_evidence_lake", "-", "_")
  description = "Lineage raw evidence lake and gateway access Iceberg tables"
}

resource "aws_glue_catalog_table" "raw_evidence" {
  name          = "raw_evidence"
  database_name = aws_glue_catalog_database.evidence_lake.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    table_type = "ICEBERG"
    format     = "parquet"
  }

  storage_descriptor {
    location = "s3://${aws_s3_bucket.evidence_lake.bucket}/iceberg/raw_evidence/"

    columns {
      name = "schema_version"
      type = "string"
    }
    columns {
      name = "event_type"
      type = "string"
    }
    columns {
      name = "event_time"
      type = "timestamp"
    }
    columns {
      name = "producer"
      type = "string"
    }
    columns {
      name = "raw_ref"
      type = "string"
    }
    columns {
      name = "payload_sha256"
      type = "string"
    }
  }
}

resource "aws_glue_catalog_table" "gw_access_raw" {
  name          = "gw_access_raw"
  database_name = aws_glue_catalog_database.evidence_lake.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    table_type = "ICEBERG"
    format     = "parquet"
  }

  storage_descriptor {
    location = "s3://${aws_s3_bucket.evidence_lake.bucket}/iceberg/gw_access_raw/"

    columns {
      name = "observed_at"
      type = "timestamp"
    }
    columns {
      name = "service_urn"
      type = "string"
    }
    columns {
      name = "route_template"
      type = "string"
    }
    columns {
      name = "status_code"
      type = "int"
    }
  }
}

# --- AWS Lake Formation Registration ---

data "aws_iam_policy_document" "lakeformation_assume" {
  statement {
    sid     = "LakeFormationAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lakeformation.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

data "aws_iam_policy_document" "lakeformation_data_access" {
  statement {
    sid    = "LakeFormationEvidenceLakeBucketAccess"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:ListBucket",
      "s3:GetBucketLocation",
    ]
    resources = [
      aws_s3_bucket.evidence_lake.arn,
      "${aws_s3_bucket.evidence_lake.arn}/*",
    ]
  }

  statement {
    sid    = "LakeFormationKMSAccess"
    effect = "Allow"
    actions = [
      "kms:Decrypt",
      "kms:Encrypt",
      "kms:GenerateDataKey*",
      "kms:DescribeKey",
    ]
    resources = [var.kms_key_arn]
  }
}

resource "aws_iam_role" "lakeformation_data_access" {
  name               = "${var.name_prefix}-lakeformation-access-role"
  assume_role_policy = data.aws_iam_policy_document.lakeformation_assume.json

  tags = var.tags
}

resource "aws_iam_role_policy" "lakeformation_data_access" {
  name   = "${var.name_prefix}-lakeformation-access-policy"
  role   = aws_iam_role.lakeformation_data_access.id
  policy = data.aws_iam_policy_document.lakeformation_data_access.json
}

resource "aws_lakeformation_data_lake_settings" "this" {
  admins = [var.lakeformation_admin_arn]
}

resource "aws_lakeformation_resource" "evidence_lake" {
  arn      = aws_s3_bucket.evidence_lake.arn
  role_arn = aws_iam_role.lakeformation_data_access.arn

  depends_on = [aws_lakeformation_data_lake_settings.this]
}

# --- Kinesis Data Firehose (CMK-Encrypted Log Delivery -> gw_access_raw) ---

resource "aws_cloudwatch_log_group" "firehose" {
  name              = "/aws/kinesisfirehose/${var.name_prefix}-gw-access-raw"
  retention_in_days = 365
  kms_key_id        = var.logs_kms_key_arn

  tags = var.tags
}

resource "aws_cloudwatch_log_stream" "firehose" {
  name           = "S3Delivery"
  log_group_name = aws_cloudwatch_log_group.firehose.name
}

data "aws_iam_policy_document" "firehose_assume" {
  statement {
    sid     = "FirehoseAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["firehose.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

data "aws_iam_policy_document" "firehose_delivery" {
  statement {
    sid    = "FirehoseWriteEvidenceLake"
    effect = "Allow"
    actions = [
      "s3:AbortMultipartUpload",
      "s3:GetBucketLocation",
      "s3:GetObject",
      "s3:ListBucket",
      "s3:ListBucketMultipartUploads",
      "s3:PutObject",
    ]
    resources = [
      aws_s3_bucket.evidence_lake.arn,
      "${aws_s3_bucket.evidence_lake.arn}/gw_access_raw/*",
      "${aws_s3_bucket.evidence_lake.arn}/gw_access_raw_errors/*",
    ]
  }

  statement {
    sid    = "FirehoseKMSAccess"
    effect = "Allow"
    actions = [
      "kms:Decrypt",
      "kms:GenerateDataKey",
      "kms:DescribeKey",
    ]
    resources = [var.kms_key_arn]
  }

  statement {
    sid    = "FirehoseGlueRead"
    effect = "Allow"
    actions = [
      "glue:GetTable",
      "glue:GetTableVersion",
      "glue:GetTableVersions",
    ]
    resources = [
      "arn:aws:glue:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:catalog",
      aws_glue_catalog_database.evidence_lake.arn,
      aws_glue_catalog_table.gw_access_raw.arn,
    ]
  }

  statement {
    sid    = "FirehoseErrorLogging"
    effect = "Allow"
    actions = [
      "logs:PutLogEvents",
    ]
    resources = [
      "${aws_cloudwatch_log_group.firehose.arn}:log-stream:${aws_cloudwatch_log_stream.firehose.name}",
    ]
  }
}

resource "aws_iam_role" "firehose" {
  name               = "${var.name_prefix}-firehose-gw-access-role"
  assume_role_policy = data.aws_iam_policy_document.firehose_assume.json

  tags = var.tags
}

resource "aws_iam_role_policy" "firehose" {
  name   = "${var.name_prefix}-firehose-gw-access-policy"
  role   = aws_iam_role.firehose.id
  policy = data.aws_iam_policy_document.firehose_delivery.json
}

resource "aws_kinesis_firehose_delivery_stream" "gw_access_raw" {
  name        = "${var.name_prefix}-gw-access-raw"
  destination = "extended_s3"

  server_side_encryption {
    enabled  = true
    key_type = "CUSTOMER_MANAGED_CMK"
    key_arn  = var.kms_key_arn
  }

  extended_s3_configuration {
    role_arn            = aws_iam_role.firehose.arn
    bucket_arn          = aws_s3_bucket.evidence_lake.arn
    prefix              = "gw_access_raw/dt=!{timestamp:yyyy-MM-dd}/"
    error_output_prefix = "gw_access_raw_errors/!{firehose:error-output-type}/dt=!{timestamp:yyyy-MM-dd}/"
    buffering_size      = 64
    buffering_interval  = 300
    compression_format  = "UNCOMPRESSED"
    kms_key_arn         = var.kms_key_arn

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = aws_cloudwatch_log_group.firehose.name
      log_stream_name = aws_cloudwatch_log_stream.firehose.name
    }
  }

  tags = merge(var.tags, {
    Name = "${var.name_prefix}-gw-access-raw"
  })
}
