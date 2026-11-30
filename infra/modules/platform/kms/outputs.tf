output "key_arns" {
  description = "Map of store identifier to KMS key ARN."
  value       = { for k, v in aws_kms_key.store : k => v.arn }
}

output "key_ids" {
  description = "Map of store identifier to KMS key ID."
  value       = { for k, v in aws_kms_key.store : k => v.key_id }
}

output "neptune_key_arn" {
  description = "KMS key ARN for Neptune."
  value       = aws_kms_key.store["neptune"].arn
}

output "msk_key_arn" {
  description = "KMS key ARN for MSK."
  value       = aws_kms_key.store["msk"].arn
}

output "aurora_key_arn" {
  description = "KMS key ARN for Aurora PostgreSQL."
  value       = aws_kms_key.store["aurora"].arn
}

output "archive_s3_iceberg_key_arn" {
  description = "KMS key ARN for S3 evidence lake, Iceberg, and Firehose."
  value       = aws_kms_key.store["archive_s3_iceberg"].arn
}

output "opensearch_key_arn" {
  description = "KMS key ARN for OpenSearch."
  value       = aws_kms_key.store["opensearch"].arn
}

output "cloudwatch_logs_key_arn" {
  description = "KMS key ARN for CloudWatch Logs."
  value       = aws_kms_key.store["cloudwatch_logs"].arn
}

output "eks_secrets_key_arn" {
  description = "KMS key ARN for EKS secrets encryption."
  value       = aws_kms_key.store["eks_secrets"].arn
}

output "glue_catalog_key_arn" {
  description = "KMS key ARN for Glue Data Catalog encryption."
  value       = aws_kms_key.store["glue_catalog"].arn
}

output "secrets_manager_key_arn" {
  description = "KMS key ARN for Secrets Manager."
  value       = aws_kms_key.store["secrets_manager"].arn
}
