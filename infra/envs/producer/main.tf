module "producer_onboarding" {
  source = "../../modules/producer_onboarding"

  name_prefix                      = "${var.producer_name}-${var.environment}"
  platform_account_id              = var.platform_account_id
  platform_firehose_destination_arn = var.platform_firehose_destination_arn
  platform_msk_cluster_arn         = var.platform_msk_cluster_arn
  platform_evidence_lake_bucket_arn = var.platform_evidence_lake_bucket_arn
  platform_otlp_endpoint           = var.platform_otlp_endpoint
  log_group_names                  = var.log_group_names
  producer_oidc_provider_arn       = var.producer_oidc_provider_arn
  producer_oidc_issuer_url         = var.producer_oidc_issuer_url
  producer_service_account_subject = var.producer_service_account_subject
}
