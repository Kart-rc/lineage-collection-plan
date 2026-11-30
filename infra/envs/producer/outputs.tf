output "cw_to_firehose_role_arn" {
  description = "Producer CloudWatch Logs subscription role ARN."
  value       = module.producer_onboarding.cw_to_firehose_role_arn
}

output "openlineage_producer_role_arn" {
  description = "Scoped OpenLineage producer IAM role ARN."
  value       = module.producer_onboarding.openlineage_producer_role_arn
}

output "otelcol_metadata_only_config" {
  description = "Rendered metadata-only OTel Collector config."
  value       = module.producer_onboarding.otelcol_metadata_only_config
}
