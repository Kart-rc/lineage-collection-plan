output "evidence_lake_bucket_name" {
  description = "S3 bucket name for the raw evidence lake."
  value       = aws_s3_bucket.evidence_lake.bucket
}

output "evidence_lake_bucket_arn" {
  description = "S3 bucket ARN for the raw evidence lake."
  value       = aws_s3_bucket.evidence_lake.arn
}

output "access_logs_bucket_name" {
  description = "S3 bucket name for access logs."
  value       = aws_s3_bucket.access_logs.bucket
}

output "glue_database_name" {
  description = "Glue Data Catalog database name."
  value       = aws_glue_catalog_database.evidence_lake.name
}

output "glue_database_arn" {
  description = "Glue Data Catalog database ARN."
  value       = aws_glue_catalog_database.evidence_lake.arn
}

output "raw_evidence_table_arn" {
  description = "Glue Iceberg table ARN for raw_evidence."
  value       = aws_glue_catalog_table.raw_evidence.arn
}

output "gw_access_raw_table_arn" {
  description = "Glue Iceberg table ARN for gw_access_raw."
  value       = aws_glue_catalog_table.gw_access_raw.arn
}

output "firehose_delivery_stream_arn" {
  description = "Kinesis Data Firehose delivery stream ARN for gw_access_raw."
  value       = aws_kinesis_firehose_delivery_stream.gw_access_raw.arn
}
