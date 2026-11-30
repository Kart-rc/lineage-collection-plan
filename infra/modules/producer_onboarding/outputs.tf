output "cw_to_firehose_role_arn" {
  description = "IAM role ARN used by CloudWatch Logs subscription filters."
  value       = aws_iam_role.cw_to_firehose.arn
}

output "openlineage_producer_role_arn" {
  description = "Scoped OpenLineage producer IAM role ARN (zero prod store access)."
  value       = aws_iam_role.openlineage_producer.arn
}

output "otelcol_metadata_only_config" {
  description = "Rendered metadata-only, async droppable OTel Collector configuration (XC-1, XC-3, S-XC-08)."
  value       = local.otelcol_metadata_only_yaml
}
